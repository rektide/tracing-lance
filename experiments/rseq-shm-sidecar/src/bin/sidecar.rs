//! Out-of-process Arrow sidecar binary that attaches to a single `MAP_SHARED`
//! $P$-CPU region, live-tails all `P` per-CPU arenas into typed Arrow
//! `RecordBatch`es (with `--workers W` parallel disjoint-arena workers),
//! survives host `SIGKILL`, completes crash-drain, and reports exact counts.

#![deny(unsafe_code)]

use arrow_array::{Array, DictionaryArray, StringArray, UInt64Array, types::UInt16Type};
use rseq_shm_sidecar::{DrainReport, ShmSidecarReader, SidecarArrowSink};
use std::{
    env,
    path::PathBuf,
    thread,
    time::{Duration, Instant},
};

fn parse_arg(args: &[String], flag: &str) -> Option<String> {
    args.iter()
        .position(|a| a == flag)
        .and_then(|i| args.get(i + 1))
        .cloned()
}

struct WorkerResult {
    report: DrainReport,
    arrow_batches: u64,
    arrow_rows: u64,
    resolved_sites: usize,
    parked_rows: u64,
    http_rows: u64,
    verified_route_rows: u64,
    status_ok: u64,
    status_err: u64,
    host_crashed: bool,
}

fn run_worker(
    mut reader: ShmSidecarReader,
    batch_size: usize,
    poll_us: u64,
    verify_batches: bool,
) -> WorkerResult {
    let mut parked_rows = 0u64;
    let mut http_rows = 0u64;
    let mut verified_route_rows = 0u64;
    let mut status_ok = 0u64;
    let mut status_err = 0u64;

    let mut sink = SidecarArrowSink::new(batch_size, |batch| {
        if verify_batches {
            let status_col = batch
                .column_by_name("status")
                .unwrap()
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            let route_col = batch
                .column_by_name("route")
                .unwrap()
                .as_any()
                .downcast_ref::<DictionaryArray<UInt16Type>>()
                .unwrap();
            let route_vals = route_col
                .values()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for r in 0..batch.num_rows() {
                if !route_col.is_null(r) {
                    let key = route_col.keys().value(r) as usize;
                    let route = route_vals.value(key);
                    verified_route_rows += 1;
                    if route == "/parked" {
                        parked_rows += 1;
                    } else if route.starts_with("/api/v1/") {
                        http_rows += 1;
                    }
                }
                if !status_col.is_null(r) {
                    match status_col.value(r) {
                        200 | 201 => status_ok += 1,
                        503 => status_err += 1,
                        _ => {}
                    }
                }
            }
        }
    });

    let mut total_report = DrainReport::default();
    let mut idle_spins = 0u32;

    loop {
        let rep = reader.drain_live(1024, |ev, spill, meta| {
            sink.push_event(ev, spill, meta);
        });
        total_report.accumulate(rep);

        if rep.committed_rows > 0 {
            idle_spins = 0;
            continue;
        }

        if reader.is_host_dead() {
            break;
        }

        idle_spins = idle_spins.saturating_add(1);
        if idle_spins < 16 {
            core::hint::spin_loop();
        } else if poll_us == 0 {
            thread::yield_now();
        } else {
            thread::sleep(Duration::from_micros(poll_us));
        }
    }

    let host_crashed = !reader.host_exited();
    let crash_rep = reader.drain_after_host_exit(|ev, spill, meta| {
        sink.push_event(ev, spill, meta);
    });
    total_report.accumulate(crash_rep);
    sink.flush();

    WorkerResult {
        report: total_report,
        arrow_batches: sink.total_batches(),
        arrow_rows: sink.total_rows(),
        resolved_sites: reader.resolved_site_count(),
        parked_rows,
        http_rows,
        verified_route_rows,
        status_ok,
        status_err,
        host_crashed,
    }
}

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() < 2 {
        eprintln!(
            "usage: sidecar <shm_path> [--batch-size B] [--workers W] [--wait-host-ms W] [--poll-us U] [--verify-batches]"
        );
        std::process::exit(2);
    }

    let shm_path = PathBuf::from(&args[1]);
    let batch_size: usize = parse_arg(&args, "--batch-size")
        .and_then(|s| s.parse().ok())
        .unwrap_or(4096);
    let workers: usize = parse_arg(&args, "--workers")
        .and_then(|s| s.parse().ok())
        .unwrap_or(1)
        .max(1);
    let wait_host_ms: u64 = parse_arg(&args, "--wait-host-ms")
        .and_then(|s| s.parse().ok())
        .unwrap_or(10_000);
    let poll_us: u64 = parse_arg(&args, "--poll-us")
        .and_then(|s| s.parse().ok())
        .unwrap_or(50);
    let verify_batches = args.iter().any(|a| a == "--verify-batches");

    let ctrl = ShmSidecarReader::open_file(&shm_path).expect("sidecar open shm file");
    let num_cpus = ctrl.layout().num_cpus;

    // Wait for host process to attach and register its PID.
    let wait_deadline = Instant::now() + Duration::from_millis(wait_host_ms);
    while !ctrl.host_ready() || ctrl.host_pid() == 0 {
        if Instant::now() >= wait_deadline {
            eprintln!("sidecar timed out waiting for host process to attach");
            std::process::exit(1);
        }
        thread::sleep(Duration::from_micros(200));
    }
    let host_pid = ctrl.host_pid();

    let t0 = Instant::now();
    let actual_workers = workers.min(num_cpus);

    let results: Vec<WorkerResult> = if actual_workers == 1 {
        vec![run_worker(ctrl, batch_size, poll_us, verify_batches)]
    } else {
        let mut ranges = Vec::with_capacity(actual_workers);
        let base = num_cpus / actual_workers;
        let rem = num_cpus % actual_workers;
        let mut start = 0usize;
        for i in 0..actual_workers {
            let len = base + usize::from(i < rem);
            ranges.push(start..start + len);
            start += len;
        }
        thread::scope(|s| {
            let mut handles = Vec::with_capacity(actual_workers);
            for r in ranges {
                let p = &shm_path;
                handles.push(s.spawn(move || {
                    let reader =
                        ShmSidecarReader::open_file_range(p, r).expect("open range reader");
                    run_worker(reader, batch_size, poll_us, verify_batches)
                }));
            }
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        })
    };

    let mut total_report = DrainReport::default();
    let mut arrow_batches = 0u64;
    let mut arrow_rows = 0u64;
    let mut resolved_sites = 0usize;
    let mut parked_rows = 0u64;
    let mut http_rows = 0u64;
    let mut verified_route_rows = 0u64;
    let mut status_ok = 0u64;
    let mut status_err = 0u64;
    let mut host_crashed = false;

    for r in results {
        total_report.accumulate(r.report);
        arrow_batches += r.arrow_batches;
        arrow_rows += r.arrow_rows;
        resolved_sites = resolved_sites.max(r.resolved_sites);
        parked_rows += r.parked_rows;
        http_rows += r.http_rows;
        verified_route_rows += r.verified_route_rows;
        status_ok += r.status_ok;
        status_err += r.status_err;
        host_crashed |= r.host_crashed;
    }

    let rseq_aborts = ShmSidecarReader::open_file(&shm_path)
        .map(|r| r.total_rseq_aborts())
        .unwrap_or(0);
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;

    println!(
        "SIDECAR_SUMMARY host_pid={} host_crashed={} num_cpus={} workers={} committed_rows={} \
         arrow_batches={} arrow_rows={} resolved_sites={} uncommitted_mid_kill={} \
         mid_write_slots={} checksum_errors={} site_errors={} torn_reads={} \
         corrupt_bounds={} rseq_aborts={} parked_rows={} http_rows={} \
         verified_route_rows={} status_ok={} status_err={} elapsed_ms={:.3}",
        host_pid,
        host_crashed,
        num_cpus,
        actual_workers,
        total_report.committed_rows,
        arrow_batches,
        arrow_rows,
        resolved_sites,
        total_report.uncommitted_mid_kill,
        total_report.mid_write_slots,
        total_report.checksum_errors,
        total_report.site_errors,
        total_report.torn_reads,
        total_report.corrupt_bounds,
        rseq_aborts,
        parked_rows,
        http_rows,
        verified_route_rows,
        status_ok,
        status_err,
        elapsed_ms,
    );
}
