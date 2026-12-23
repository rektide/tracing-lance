#![deny(unsafe_code)]

use std::{
    cell::RefCell,
    hint::black_box,
    path::PathBuf,
    rc::Rc,
    sync::{
        Arc, Barrier,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use trace_arrow::{ArrowProcessor, KnownKey};
use trace_capture::{DeliveryPolicy, TracingSite};
use trace_driver::{ParkedWake, ShardedDriver};
use trace_event::{DirectSite, EventSlot, Kind, NoClock, ScalarTag, direct_event_2};
use trace_lease::{Config, Cursor, Processor, ShardedPool};
use tracing_subscriber::prelude::*;
use zonal_compio_lanes::{
    compio_core::{
        CompioArrowWalProcessor, CompioRawWalProcessor, LocalWalQueue, PollBudget,
        create_compio_runtime, create_compio_runtime_with_diag, new_compio_core,
        run_compio_drain_loop, verify_wal_file, yield_now,
    },
    elastic::{ElasticConfig, ElasticZonePool},
    sys,
    topology::{HardwareTopology, RoutingMode, ZonalCursor, zonal_pool},
    tracing_frontend::{
        ZonalTracingLayer, ZonalTracingSubscriber, enter_compio_local_sink, reset_thread_state,
    },
};

static BENCH_SITE: DirectSite = DirectSite {
    target: "bench::zonal",
    name: "rpc_event",
    level: 2,
    fields: &["req_id", "latency_us"],
};

#[derive(Default)]
struct CountProc {
    rows: u64,
}
impl<T> Processor<T> for CountProc {
    #[inline]
    fn on_batch(&mut self, items: &[T], _spill_bytes: &[u8]) {
        self.rows += items.len() as u64;
    }
}

fn scratch_dir() -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(".test-agent/zonal-compio-lanes");
    std::fs::create_dir_all(&dir).expect("create scratch dir");
    dir
}

fn percentile_us(sorted_ns: &[u64], pct: f64) -> f64 {
    if sorted_ns.is_empty() {
        return 0.0;
    }
    let idx = (((sorted_ns.len() - 1) as f64) * pct / 100.0).round() as usize;
    sorted_ns[idx.min(sorted_ns.len() - 1)] as f64 / 1_000.0
}

fn busy_spin_us(target_us: u64) {
    let start = Instant::now();
    let dur = Duration::from_micros(target_us);
    let mut acc = 1u64;
    while start.elapsed() < dur {
        for _ in 0..32 {
            acc = acc.wrapping_mul(6364136223846793005).wrapping_add(1);
        }
        black_box(acc);
    }
}

fn bench_rseq_probe_overhead() {
    let probe = sys::probe_rseq();
    let ncpus = sys::num_logical_cpus();
    let topo = HardwareTopology::discover_linux();
    let (_rt, dt, uring_err) = create_compio_runtime_with_diag().expect("probe compio runtime");

    let iters = 10_000_000u64;
    let t0 = Instant::now();
    let mut acc = 0u64;
    for _ in 0..iters {
        acc = acc.wrapping_add(u64::from(sys::current_cpu_id()));
    }
    let elapsed = t0.elapsed();
    black_box(acc);
    let ns_per_read = elapsed.as_nanos() as f64 / iters as f64;

    println!("=== Environment & Hardware Probe ===");
    println!("Logical CPUs:            {ncpus}");
    println!(
        "glibc rseq probe:        active={} cpu_id={} node_id={} size={} offset={}",
        probe.active, probe.cpu_id, probe.node_id, probe.rseq_size, probe.rseq_offset
    );
    println!(
        "Discovered L3 topology:  {} zone(s) -> {:?}",
        topo.zone_count(),
        topo.zones()
            .iter()
            .map(|z| format!("Z{}(n={})", z.id, z.cpus.len()))
            .collect::<Vec<_>>()
    );
    println!(
        "compio active driver:    {dt:?}{}",
        uring_err
            .map(|e| format!(" (io_uring fallback reason: {e})"))
            .unwrap_or_default()
    );
    println!(
        "rseq current_cpu_id():   {ns_per_read:.2} ns/call ({:.5} ns/event amortized over 1024-slot grant)",
        ns_per_read / 1024.0
    );
    println!();
}

// =============================================================================
// Bench 1: Low-Rate Consolidation & Elastic Scaling (1 -> 4 -> 1)
// =============================================================================
fn bench_1_elastic_consolidation_and_scaling() {
    println!("=== Bench 1A: Low-Rate Flush Amplification (400 ms, 4 threads @ ~600 ev/s) ===");
    let ncpus = sys::num_logical_cpus();

    for (label, min_w, max_w) in [
        ("Elastic 1..=4 (active=1)", 1usize, 4usize),
        ("Permanent 4-Shard (4..=4)", 4usize, 4usize),
    ] {
        let topo = HardwareTopology::single_global(ncpus);
        let (zpool, readers) = zonal_pool::<EventSlot<&'static DirectSite>>(
            topo,
            4,
            Config::growable(2, 32, 1024, 4096),
            RoutingMode::PinnedZone(0),
        );
        struct IdleFlushingArrow<F>(ArrowProcessor<F>);
        impl<F: FnMut(arrow_array::RecordBatch), S: trace_event::SiteDescriptor>
            Processor<EventSlot<S>> for IdleFlushingArrow<F>
        {
            fn on_batch(&mut self, items: &[EventSlot<S>], spill: &[u8]) {
                self.0.on_batch(items, spill);
            }
            fn on_flush(&mut self) {
                Processor::<EventSlot<S>>::on_flush(&mut self.0);
            }
            fn on_idle(&mut self) {
                // Bounded-visibility WAL writer flushes partial Arrow batches on idle deadline.
                Processor::<EventSlot<S>>::on_flush(&mut self.0);
            }
        }

        let mut ecfg = ElasticConfig::elastic(max_w);
        ecfg.min_workers = min_w;
        ecfg.max_workers = max_w;
        ecfg.scale_up_leased_blocks = 12;
        ecfg.idle_flush_interval = Duration::from_millis(25);
        ecfg.max_park = Duration::from_millis(5);
        ecfg.pin_to_zone = false;

        let batches = Arc::new(AtomicU64::new(0));
        let rows = Arc::new(AtomicU64::new(0));
        let b_clone = batches.clone();
        let r_clone = rows.clone();

        let cluster = ElasticZonePool::spawn(zpool.clone(), readers, ecfg, move |_z, _l| {
            let bc = b_clone.clone();
            let rc = r_clone.clone();
            IdleFlushingArrow(ArrowProcessor::new(
                &[KnownKey::u64("req_id"), KnownKey::u64("latency_us")],
                4096,
                move |batch| {
                    bc.fetch_add(1, Ordering::Relaxed);
                    rc.fetch_add(batch.num_rows() as u64, Ordering::Relaxed);
                },
            ))
        });

        let bar = Arc::new(Barrier::new(4));
        let mut threads = Vec::new();
        for t in 0..4u64 {
            let zp = zpool.clone();
            let b = bar.clone();
            threads.push(thread::spawn(move || {
                let mut cur = ZonalCursor::default();
                b.wait();
                for i in 0..60u64 {
                    let ev = direct_event_2(
                        &BENCH_SITE,
                        &NoClock,
                        Kind::Event,
                        0,
                        (0, ScalarTag::U64, t * 1000 + i),
                        (1, ScalarTag::U64, 50),
                    );
                    zp.emit_blocking(&mut cur, ev, &[]).unwrap();
                    thread::sleep(Duration::from_millis(6));
                }
            }));
        }
        for h in threads {
            h.join().unwrap();
        }
        cluster.flush_all();
        let m = cluster.zone_metrics(0);
        let _ = cluster.shutdown_all();
        let total_b = batches.load(Ordering::Relaxed);
        let total_r = rows.load(Ordering::Relaxed);
        let avg_rows = if total_b > 0 {
            total_r as f64 / total_b as f64
        } else {
            0.0
        };
        println!(
            "  {label:<28} | active_lanes={} | idle_flushes={:>3} | arrow_batches={:>3} | avg_rows/batch={:>6.1} | rows={total_r}",
            m.active_lanes, m.idle_flushes, total_b, avg_rows
        );
    }

    println!();
    println!("=== Bench 1B: Burst Arrow Throughput & Elastic Scale-Up (12 threads, 2.4M rows) ===");
    for (label, min_w, max_w) in [
        ("Fixed 1 Consumer", 1usize, 1usize),
        ("Elastic 1..=4 Consumers", 1usize, 4usize),
        ("Fixed 4 Consumers", 4usize, 4usize),
    ] {
        let topo = HardwareTopology::single_global(ncpus);
        let (zpool, readers) = zonal_pool::<EventSlot<&'static DirectSite>>(
            topo,
            max_w,
            Config::growable(4, 64, 1024, 4096),
            RoutingMode::PinnedZone(0),
        );
        let mut ecfg = ElasticConfig::elastic(max_w);
        ecfg.min_workers = min_w;
        ecfg.max_workers = max_w;
        ecfg.scale_up_leased_blocks = 2;
        ecfg.scale_up_pressure_sweeps = 1;
        ecfg.scale_up_saturation_sweeps = 2;
        ecfg.scale_down_cooldown = Duration::from_millis(80);
        ecfg.pin_to_zone = false;

        let rows = Arc::new(AtomicU64::new(0));
        let r_clone = rows.clone();
        let cluster = ElasticZonePool::spawn(zpool.clone(), readers, ecfg, move |_z, _l| {
            let rc = r_clone.clone();
            ArrowProcessor::new(
                &[KnownKey::u64("req_id"), KnownKey::u64("latency_us")],
                4096,
                move |batch| {
                    rc.fetch_add(batch.num_rows() as u64, Ordering::Relaxed);
                },
            )
        });

        let nthreads = 12usize;
        let per_thread = 200_000u64;
        let total_expected = (nthreads as u64) * per_thread;
        let bar = Arc::new(Barrier::new(nthreads + 1));
        let mut handles = Vec::with_capacity(nthreads);
        for t in 0..nthreads {
            let zp = zpool.clone();
            let b = bar.clone();
            handles.push(thread::spawn(move || {
                let mut cur = ZonalCursor::default();
                b.wait();
                for i in 0..per_thread {
                    let ev = direct_event_2(
                        &BENCH_SITE,
                        &NoClock,
                        Kind::Event,
                        0,
                        (0, ScalarTag::U64, (t as u64) * 1_000_000 + i),
                        (1, ScalarTag::U64, i & 1023),
                    );
                    zp.emit_blocking(&mut cur, ev, &[]).unwrap();
                }
            }));
        }

        bar.wait();
        let t0 = Instant::now();
        let mut peak_lanes = min_w as u16;
        while handles.iter().any(|h| !h.is_finished()) {
            peak_lanes = peak_lanes.max(cluster.zone_metrics(0).active_lanes);
            thread::sleep(Duration::from_millis(1));
        }
        for h in handles {
            h.join().unwrap();
        }
        cluster.flush_all();
        let elapsed = t0.elapsed();
        peak_lanes = peak_lanes.max(cluster.zone_metrics(0).active_lanes);

        // If elastic, observe scale-down back to 1.
        if min_w < max_w {
            let dl = Instant::now() + Duration::from_secs(2);
            while cluster.zone_metrics(0).active_lanes > 1 && Instant::now() < dl {
                thread::sleep(Duration::from_millis(10));
            }
        }
        let m = cluster.zone_metrics(0);
        let _ = cluster.shutdown_all();
        let encoded = rows.load(Ordering::Relaxed);
        assert_eq!(encoded, total_expected);
        let mrows_s = (encoded as f64) / elapsed.as_secs_f64() / 1e6;
        println!(
            "  {label:<26} | {mrows_s:>6.2} M rows/s ({:>6.1} ms) | peak_lanes={peak_lanes} | scale_up={} scale_down={} final_lanes={}",
            elapsed.as_secs_f64() * 1000.0,
            m.scale_ups,
            m.scale_downs,
            m.active_lanes
        );
    }
    println!();
}

// =============================================================================
// Bench 2: Grant-Boundary rseq Routing & Migration (16 Threads, 4 Zones)
// =============================================================================
fn bench_2_grant_boundary_rseq_routing() {
    println!("=== Bench 2: Grant-Boundary rseq Routing & Migration (16T, 4 Zones × 4 CPUs, 16M rows) ===");
    let ncpus = sys::num_logical_cpus();
    let num_zones = if ncpus >= 4 { 4 } else { 1 };
    let nthreads = ncpus.min(16);
    let per_thread = 1_000_000u64;
    let migrate_every = 100_000u64;

    for (label, mode, do_migrate) in [
        ("Static TLS (Stationary)", RoutingMode::StaticTls, false),
        (
            "Grant-Boundary rseq (Stationary)",
            RoutingMode::GrantBoundaryRseq,
            false,
        ),
        ("Static TLS (Migrating /100k)", RoutingMode::StaticTls, true),
        (
            "Grant-Boundary rseq (Migrating /100k)",
            RoutingMode::GrantBoundaryRseq,
            true,
        ),
    ] {
        let topo = HardwareTopology::uniform_zones(ncpus, num_zones);
        let (zpool, readers) = zonal_pool::<EventSlot<&'static DirectSite>>(
            topo.clone(),
            1,
            Config::growable(8, 64, 1024, 0),
            mode,
        );
        let mut ecfg = ElasticConfig::fixed(1);
        ecfg.pin_to_zone = true;
        let cluster = ElasticZonePool::spawn(zpool.clone(), readers, ecfg, |_z, _l| {
            CountProc::default()
        });

        let bar = Arc::new(Barrier::new(nthreads + 1));
        let local_phases = Arc::new(AtomicU64::new(0));
        let total_phases = Arc::new(AtomicU64::new(0));
        let total_migrations = Arc::new(AtomicU64::new(0));
        let total_grants = Arc::new(AtomicU64::new(0));

        let mut handles = Vec::with_capacity(nthreads);
        for t in 0..nthreads {
            let zp = zpool.clone();
            let topo_c = topo.clone();
            let b = bar.clone();
            let lp = local_phases.clone();
            let tp = total_phases.clone();
            let tm = total_migrations.clone();
            let tg = total_grants.clone();
            handles.push(thread::spawn(move || {
                let mut cur = ZonalCursor::default();
                let mut zone_idx = t % num_zones;
                let _ = sys::pin_current_thread(&topo_c.zones()[zone_idx].cpus);
                b.wait();
                let mut remaining = per_thread;
                let mut seq = 0u64;
                let mut phase_idx = 0usize;
                while remaining > 0 {
                    let chunk = remaining.min(migrate_every);
                    for _ in 0..chunk {
                        let ev = direct_event_2(
                            &BENCH_SITE,
                            &NoClock,
                            Kind::Event,
                            0,
                            (0, ScalarTag::U64, seq),
                            (1, ScalarTag::U64, zone_idx as u64),
                        );
                        zp.emit_blocking(&mut cur, ev, &[]).unwrap();
                        seq += 1;
                    }
                    tp.fetch_add(1, Ordering::Relaxed);
                    if cur.current_zone() as usize == zone_idx {
                        lp.fetch_add(1, Ordering::Relaxed);
                    }
                    remaining -= chunk;
                    if do_migrate && remaining > 0 {
                        phase_idx += 1;
                        zone_idx = (t + phase_idx) % num_zones;
                        let _ = sys::pin_current_thread(&topo_c.zones()[zone_idx].cpus);
                    }
                }
                tm.fetch_add(cur.migrations, Ordering::Relaxed);
                tg.fetch_add(cur.grants, Ordering::Relaxed);
            }));
        }

        bar.wait();
        let t0 = Instant::now();
        for h in handles {
            h.join().unwrap();
        }
        let emit_elapsed = t0.elapsed();
        let procs = cluster.shutdown_all();
        let drained: u64 = procs.into_iter().flatten().map(|p| p.rows).sum();
        assert_eq!(drained, (nthreads as u64) * per_thread);

        let mrows_s = (drained as f64) / emit_elapsed.as_secs_f64() / 1e6;
        let ns_per_ev_thread =
            (emit_elapsed.as_nanos() as f64) / (per_thread as f64);
        let hit_pct = 100.0 * (local_phases.load(Ordering::Relaxed) as f64)
            / (total_phases.load(Ordering::Relaxed).max(1) as f64);
        let migs = total_migrations.load(Ordering::Relaxed);
        let grants = total_grants.load(Ordering::Relaxed);
        println!(
            "  {label:<38} | {mrows_s:>6.2} M rows/s | {ns_per_ev_thread:>5.1} ns/ev/T | local_zone_hit={hit_pct:>5.1}% | grants={grants} migs={migs}"
        );
    }
    println!();
}

// =============================================================================
// Bench 3: compio Thread-per-Core vs OS-Thread ShardedDriver
// =============================================================================
fn bench_3_compio_throughput_and_jitter() {
    println!("=== Bench 3A: compio !Send LocalBypass + Real compio::fs::File Async WAL ===");
    let dir = scratch_dir();

    // 3A-1: Direct LocalBypass + Raw WAL async file writes
    {
        let wal_path = dir.join("bench_3a_raw.rwal");
        let _ = std::fs::remove_file(&wal_path);
        let (rt, dt) = create_compio_runtime().unwrap();
        let p_run = wal_path.clone();
        let total = 1_000_000u64;

        let (elapsed, stats) = rt.block_on(async move {
            let bundle = new_compio_core::<EventSlot<&'static DirectSite>>(
                4096,
                64 * 1024,
                Config::growable(4, 16, 1024, 4096),
            );
            let wal_q = Rc::new(RefCell::new(LocalWalQueue::new(4, 64 * 1024, 64 * 1024)));
            let proc = CompioRawWalProcessor::new(wal_q.clone());
            let local_ep = bundle.local_endpoint.clone();
            let drain_local = bundle.local_endpoint.local_bypass().clone();
            let ctrl = bundle.control.clone();
            let reader = bundle.reader;
            let drain_task = compio::runtime::spawn(async move {
                run_compio_drain_loop(
                    dt,
                    drain_local,
                    reader,
                    proc,
                    wal_q,
                    &p_run,
                    PollBudget {
                        max_events_per_tick: 4096,
                        remote_poll_interval: Duration::from_micros(200),
                        wal_frame_target_bytes: 64 * 1024,
                    },
                    ctrl,
                )
                .await
            });

            let t0 = Instant::now();
            for i in 0..total {
                let ev = direct_event_2(
                    &BENCH_SITE,
                    &NoClock,
                    Kind::Event,
                    0,
                    (0, ScalarTag::U64, i),
                    (1, ScalarTag::U64, 42),
                );
                local_ep.emit_local_async(ev, &[]).await.unwrap();
                if i & 2047 == 2047 {
                    yield_now().await;
                }
            }
            bundle.control.request_stop();
            let (_proc, stats) = drain_task.await.unwrap().unwrap();
            (t0.elapsed(), stats)
        });

        let (frames, wal_rows) = verify_wal_file(&wal_path).unwrap();
        assert_eq!(wal_rows, total);
        let mrows_s = total as f64 / elapsed.as_secs_f64() / 1e6;
        let mb_s = (stats.wal_bytes_written as f64 / (1024.0 * 1024.0)) / elapsed.as_secs_f64();
        println!(
            "  Direct LocalBypass + Raw WAL ({:?}):   {:>6.2} M rows/s | {:>6.1} MB/s WAL | frames={frames} | IoBuf reuses={} (allocs={})",
            stats.driver_type, mrows_s, mb_s, stats.buf_reuses, stats.buf_allocations
        );
        let _ = std::fs::remove_file(&wal_path);
    }

    // 3A-2: Direct LocalBypass + ArrowProcessor + WAL async file writes
    {
        let wal_path = dir.join("bench_3a_arrow.rwal");
        let _ = std::fs::remove_file(&wal_path);
        let (rt, dt) = create_compio_runtime().unwrap();
        let p_run = wal_path.clone();
        let total = 1_000_000u64;

        let (elapsed, stats) = rt.block_on(async move {
            let bundle = new_compio_core::<EventSlot<&'static DirectSite>>(
                4096,
                64 * 1024,
                Config::growable(4, 16, 1024, 4096),
            );
            let wal_q = Rc::new(RefCell::new(LocalWalQueue::new(4, 32 * 1024, 16 * 1024)));
            let proc = CompioArrowWalProcessor::new(
                &[KnownKey::u64("req_id"), KnownKey::u64("latency_us")],
                4096,
                wal_q.clone(),
                false,
            );
            let local_ep = bundle.local_endpoint.clone();
            let drain_local = bundle.local_endpoint.local_bypass().clone();
            let ctrl = bundle.control.clone();
            let reader = bundle.reader;
            let drain_task = compio::runtime::spawn(async move {
                run_compio_drain_loop(
                    dt,
                    drain_local,
                    reader,
                    proc,
                    wal_q,
                    &p_run,
                    PollBudget {
                        max_events_per_tick: 4096,
                        remote_poll_interval: Duration::from_micros(200),
                        wal_frame_target_bytes: 16 * 1024,
                    },
                    ctrl,
                )
                .await
            });

            let t0 = Instant::now();
            for i in 0..total {
                let ev = direct_event_2(
                    &BENCH_SITE,
                    &NoClock,
                    Kind::Event,
                    0,
                    (0, ScalarTag::U64, i),
                    (1, ScalarTag::U64, 42),
                );
                local_ep.emit_local_async(ev, &[]).await.unwrap();
                if i & 2047 == 2047 {
                    yield_now().await;
                }
            }
            bundle.control.request_stop();
            let (p, stats) = drain_task.await.unwrap().unwrap();
            assert_eq!(p.rows_encoded(), total);
            (t0.elapsed(), stats)
        });

        let (frames, wal_rows) = verify_wal_file(&wal_path).unwrap();
        assert_eq!(wal_rows, total);
        let mrows_s = total as f64 / elapsed.as_secs_f64() / 1e6;
        println!(
            "  Direct LocalBypass + Arrow WAL ({:?}): {:>6.2} M rows/s | wal_bytes={} | frames={frames} | IoBuf reuses={}",
            stats.driver_type, mrows_s, stats.wal_bytes_written, stats.buf_reuses
        );
        let _ = std::fs::remove_file(&wal_path);
    }

    // 3A-3: Affixed tracing::info_span! + info! on !Send LocalBypass + Arrow WAL
    {
        reset_thread_state();
        let wal_path = dir.join("bench_3a_tracing.rwal");
        let _ = std::fs::remove_file(&wal_path);
        let (rt, dt) = create_compio_runtime().unwrap();
        let p_run = wal_path.clone();
        let iters = 150_000u64;
        let expected_rows = iters * 5;

        let (elapsed, stats) = rt.block_on(async move {
            let bundle = new_compio_core::<EventSlot<TracingSite>>(
                4096,
                128 * 1024,
                Config::growable(4, 16, 1024, 32 * 1024),
            );
            let wal_q = Rc::new(RefCell::new(LocalWalQueue::new(4, 32 * 1024, 16 * 1024)));
            let proc = CompioArrowWalProcessor::new(
                &[KnownKey::u64("req_id"), KnownKey::dict_str("route")],
                4096,
                wal_q.clone(),
                false,
            );
            let drain_local = bundle.local_endpoint.local_bypass().clone();
            let ctrl = bundle.control.clone();
            let reader = bundle.reader;
            let drain_task = compio::runtime::spawn(async move {
                run_compio_drain_loop(
                    dt,
                    drain_local,
                    reader,
                    proc,
                    wal_q,
                    &p_run,
                    PollBudget {
                        max_events_per_tick: 4096,
                        remote_poll_interval: Duration::from_micros(200),
                        wal_frame_target_bytes: 16 * 1024,
                    },
                    ctrl,
                )
                .await
            });

            let _sink_guard = enter_compio_local_sink(bundle.local_endpoint.clone());
            let sub = ZonalTracingSubscriber::compio_local_only(NoClock, false);
            let dispatch = tracing::Dispatch::new(sub);

            let t0 = Instant::now();
            for chunk_start in (0..iters).step_by(256) {
                while bundle.local_endpoint.local_bypass().pending_len() >= 2048 {
                    yield_now().await;
                }
                let chunk_end = (chunk_start + 256).min(iters);
                tracing::dispatcher::with_default(&dispatch, || {
                    for i in chunk_start..chunk_end {
                        let s = tracing::info_span!("rpc", req_id = i, route = "orders");
                        let _g = s.enter();
                        tracing::info!(rows = 42u64, status = "ok", "done");
                    }
                });
                yield_now().await;
            }
            bundle.control.request_stop();
            let (p, stats) = drain_task.await.unwrap().unwrap();
            assert_eq!(p.rows_encoded(), expected_rows);
            (t0.elapsed(), stats)
        });
        reset_thread_state();

        let (frames, wal_rows) = verify_wal_file(&wal_path).unwrap();
        assert_eq!(wal_rows, expected_rows);
        let mrows_s = expected_rows as f64 / elapsed.as_secs_f64() / 1e6;
        println!(
            "  Affixed tracing! + Arrow WAL ({:?}):   {:>6.2} M rows/s ({expected_rows} rows) | frames={frames} | local_rows={}",
            stats.driver_type, mrows_s, stats.local_rows
        );
        let _ = std::fs::remove_file(&wal_path);
    }

    println!();
    println!(
        "=== Bench 3B: 100 us Proactor RPC Tail-Latency Jitter Under Full 16-CPU Saturation ==="
    );
    let ncpus = sys::num_logical_cpus().min(16);
    let rpcs_per_core = 1_500usize;
    let events_per_rpc = 64usize;

    // Mode A: compio Thread-per-Core Cooperative (N cores = N OS threads, 0 extra OS threads!)
    {
        let bar = Arc::new(Barrier::new(ncpus));
        let total_encoded = Arc::new(AtomicU64::new(0));
        let mut handles = Vec::with_capacity(ncpus);
        for cpu in 0..ncpus {
            let b = bar.clone();
            let enc = total_encoded.clone();
            handles.push(thread::spawn(move || {
                let _ = sys::pin_current_thread(&[cpu]);
                let (rt, _dt) = create_compio_runtime().unwrap();
                let mut lats = Vec::with_capacity(rpcs_per_core);
                rt.block_on(async {
                    let bundle = new_compio_core::<EventSlot<&'static DirectSite>>(
                        4096,
                        64 * 1024,
                        Config::growable(2, 8, 512, 0),
                    );
                    let enc_c = enc.clone();
                    let mut arrow = ArrowProcessor::new(
                        &[KnownKey::u64("req_id"), KnownKey::u64("latency_us")],
                        4096,
                        move |batch| {
                            enc_c.fetch_add(batch.num_rows() as u64, Ordering::Relaxed);
                        },
                    );
                    let drain_local = bundle.local_endpoint.local_bypass().clone();
                    let stop = Rc::new(std::cell::Cell::new(false));
                    let stop_d = stop.clone();

                    let drain_task = compio::runtime::spawn(async move {
                        let mut slots = Vec::with_capacity(512);
                        let mut spill = Vec::new();
                        loop {
                            let n = drain_local.swap_drain(&mut slots, &mut spill);
                            if n > 0 {
                                Processor::<EventSlot<&'static DirectSite>>::on_batch(
                                    &mut arrow, &slots, &spill,
                                );
                            }
                            if stop_d.get() && drain_local.pending_len() == 0 {
                                break;
                            }
                            yield_now().await;
                        }
                        Processor::<EventSlot<&'static DirectSite>>::on_flush(&mut arrow);
                    });

                    let local_ep = bundle.local_endpoint.clone();
                    b.wait();
                    for r in 0..rpcs_per_core {
                        let t0 = Instant::now();
                        busy_spin_us(100);
                        for e in 0..events_per_rpc {
                            let ev = direct_event_2(
                                &BENCH_SITE,
                                &NoClock,
                                Kind::Event,
                                0,
                                (0, ScalarTag::U64, (r * events_per_rpc + e) as u64),
                                (1, ScalarTag::U64, 100),
                            );
                            local_ep.emit_local(ev, &[]).unwrap();
                        }
                        lats.push(t0.elapsed().as_nanos() as u64);
                        // Cooperative turn between RPCs lets the core-local Arrow drain run bounded.
                        yield_now().await;
                    }
                    stop.set(true);
                    drain_task.await.unwrap();
                });
                lats
            }));
        }

        let mut all_lats = Vec::with_capacity(ncpus * rpcs_per_core);
        for h in handles {
            all_lats.extend(h.join().unwrap());
        }
        all_lats.sort_unstable();
        println!(
            "  compio Cooperative ({ncpus}T, +0 OS threads)   | p50={:>6.1} us | p95={:>6.1} us | p99={:>6.1} us | p99.9={:>7.1} us | max={:>8.1} us | rows={}",
            percentile_us(&all_lats, 50.0),
            percentile_us(&all_lats, 95.0),
            percentile_us(&all_lats, 99.0),
            percentile_us(&all_lats, 99.9),
            *all_lats.last().unwrap() as f64 / 1_000.0,
            total_encoded.load(Ordering::Relaxed)
        );
    }

    // Mode B: OS-Thread ShardedDriver (N RPC cores + 4 dedicated OS Arrow driver threads = N+4 threads on N CPUs!)
    {
        let (sharded_pool, readers) = ShardedPool::<EventSlot<&'static DirectSite>>::new(
            4,
            Config::growable(4, 32, 512, 0),
        );
        let total_encoded = Arc::new(AtomicU64::new(0));
        let enc_c = total_encoded.clone();
        let driver = ShardedDriver::spawn(
            readers,
            move |_shard| {
                let ec = enc_c.clone();
                ArrowProcessor::new(
                    &[KnownKey::u64("req_id"), KnownKey::u64("latency_us")],
                    4096,
                    move |batch| {
                        ec.fetch_add(batch.num_rows() as u64, Ordering::Relaxed);
                    },
                )
            },
            ParkedWake {
                spin_iters: 16,
                max_park: Duration::from_millis(1),
            },
            512,
        );

        let bar = Arc::new(Barrier::new(ncpus));
        let mut handles = Vec::with_capacity(ncpus);
        for cpu in 0..ncpus {
            let b = bar.clone();
            let sp = sharded_pool.clone();
            handles.push(thread::spawn(move || {
                let _ = sys::pin_current_thread(&[cpu]);
                let mut cur = Cursor::default();
                let mut lats = Vec::with_capacity(rpcs_per_core);
                b.wait();
                for r in 0..rpcs_per_core {
                    let t0 = Instant::now();
                    busy_spin_us(100);
                    for e in 0..events_per_rpc {
                        let ev = direct_event_2(
                            &BENCH_SITE,
                            &NoClock,
                            Kind::Event,
                            0,
                            (0, ScalarTag::U64, (r * events_per_rpc + e) as u64),
                            (1, ScalarTag::U64, 100),
                        );
                        sp.current_thread_shard()
                            .emit_blocking(&mut cur, ev, &[])
                            .unwrap();
                    }
                    lats.push(t0.elapsed().as_nanos() as u64);
                }
                lats
            }));
        }

        let mut all_lats = Vec::with_capacity(ncpus * rpcs_per_core);
        for h in handles {
            all_lats.extend(h.join().unwrap());
        }
        let _ = driver.shutdown_all();
        all_lats.sort_unstable();
        println!(
            "  OS ShardedDriver  ({ncpus}T + 4 OS threads)    | p50={:>6.1} us | p95={:>6.1} us | p99={:>6.1} us | p99.9={:>7.1} us | max={:>8.1} us | rows={}",
            percentile_us(&all_lats, 50.0),
            percentile_us(&all_lats, 95.0),
            percentile_us(&all_lats, 99.0),
            percentile_us(&all_lats, 99.9),
            *all_lats.last().unwrap() as f64 / 1_000.0,
            total_encoded.load(Ordering::Relaxed)
        );
    }
    println!();
}

// =============================================================================
// Bench 4: Affixed `tracing` Front-End Matrix
// =============================================================================
fn bench_4_affixed_tracing_matrix() {
    println!("=== Bench 4: Affixed `tracing::info_span!` + `tracing::info!` Front-End Matrix ===");
    println!("(Workload: 1 span + enter + 1 info! event with scalar & str + exit + close = 5 rows/iter)");
    let ncpus = sys::num_logical_cpus();

    for &nthreads in &[1usize, 8usize.min(ncpus)] {
        let iters_per_t = 250_000u64;
        let expected_rows = (nthreads as u64) * iters_per_t * 5;

        // 4.1: ZonalTracingLayer + Registry (ZonalPool)
        {
            let topo = HardwareTopology::uniform_zones(ncpus, if nthreads > 1 { 2 } else { 1 });
            let (zpool, readers) = zonal_pool::<EventSlot<TracingSite>>(
                topo,
                1,
                Config::growable(8, 64, 1024, 32 * 1024),
                RoutingMode::GrantBoundaryRseq,
            );
            let cluster = ElasticZonePool::spawn(
                zpool.clone(),
                readers,
                ElasticConfig::fixed(1),
                |_z, _l| CountProc::default(),
            );
            let layer = ZonalTracingLayer::zonal(
                zpool.clone(),
                NoClock,
                DeliveryPolicy::Authoritative,
                false,
            );
            let drops = layer.drop_stats();
            let dispatch = Arc::new(tracing::Dispatch::new(
                tracing_subscriber::registry().with(layer),
            ));

            let bar = Arc::new(Barrier::new(nthreads + 1));
            let mut handles = Vec::with_capacity(nthreads);
            for t in 0..nthreads {
                let d = dispatch.clone();
                let b = bar.clone();
                handles.push(thread::spawn(move || {
                    reset_thread_state();
                    b.wait();
                    tracing::dispatcher::with_default(&d, || {
                        for i in 0..iters_per_t {
                            let s = tracing::info_span!(
                                "http_req",
                                req_id = (t as u64) * 1_000_000 + i,
                                route = "orders"
                            );
                            let _g = s.enter();
                            tracing::info!(rows = 42u64, status = "ok", "done");
                        }
                    });
                    reset_thread_state();
                }));
            }
            bar.wait();
            let t0 = Instant::now();
            for h in handles {
                h.join().unwrap();
            }
            let elapsed = t0.elapsed();
            let procs = cluster.shutdown_all();
            let drained: u64 = procs.into_iter().flatten().map(|p| p.rows).sum();
            assert_eq!(drops.total_dropped(), 0);
            assert_eq!(drained, expected_rows);
            let mrows_s = drained as f64 / elapsed.as_secs_f64() / 1e6;
            let ns_per_row = (elapsed.as_nanos() as f64) / ((iters_per_t * 5) as f64);
            println!(
                "  [{nthreads}T] ZonalTracingLayer + Registry       | {mrows_s:>6.2} M rows/s | {ns_per_row:>6.1} ns/row/T | drops=0"
            );
        }

        // 4.2: ZonalTracingSubscriber (Zero-Registry on ZonalPool)
        {
            let topo = HardwareTopology::uniform_zones(ncpus, if nthreads > 1 { 2 } else { 1 });
            let (zpool, readers) = zonal_pool::<EventSlot<TracingSite>>(
                topo,
                1,
                Config::growable(8, 64, 1024, 32 * 1024),
                RoutingMode::GrantBoundaryRseq,
            );
            let cluster = ElasticZonePool::spawn(
                zpool.clone(),
                readers,
                ElasticConfig::fixed(1),
                |_z, _l| CountProc::default(),
            );
            let sub = ZonalTracingSubscriber::zonal(
                zpool.clone(),
                NoClock,
                DeliveryPolicy::Authoritative,
                false,
            );
            let drops = sub.drop_stats();
            let dispatch = Arc::new(tracing::Dispatch::new(sub));

            let bar = Arc::new(Barrier::new(nthreads + 1));
            let mut handles = Vec::with_capacity(nthreads);
            for t in 0..nthreads {
                let d = dispatch.clone();
                let b = bar.clone();
                handles.push(thread::spawn(move || {
                    reset_thread_state();
                    b.wait();
                    tracing::dispatcher::with_default(&d, || {
                        for i in 0..iters_per_t {
                            let s = tracing::info_span!(
                                "http_req",
                                req_id = (t as u64) * 1_000_000 + i,
                                route = "orders"
                            );
                            let _g = s.enter();
                            tracing::info!(rows = 42u64, status = "ok", "done");
                        }
                    });
                    reset_thread_state();
                }));
            }
            bar.wait();
            let t0 = Instant::now();
            for h in handles {
                h.join().unwrap();
            }
            let elapsed = t0.elapsed();
            let procs = cluster.shutdown_all();
            let drained: u64 = procs.into_iter().flatten().map(|p| p.rows).sum();
            assert_eq!(drops.total_dropped(), 0);
            assert_eq!(drained, expected_rows);
            let mrows_s = drained as f64 / elapsed.as_secs_f64() / 1e6;
            let ns_per_row = (elapsed.as_nanos() as f64) / ((iters_per_t * 5) as f64);
            println!(
                "  [{nthreads}T] ZonalTracingSubscriber (ZonalPool) | {mrows_s:>6.2} M rows/s | {ns_per_row:>6.1} ns/row/T | drops=0"
            );
        }

        // 4.3: ZonalTracingSubscriber on !Send compio LocalBypass (nthreads independent compio cores)
        {
            let sub = ZonalTracingSubscriber::compio_local_only(NoClock, false);
            let drops = sub.drop_stats();
            let dispatch = Arc::new(tracing::Dispatch::new(sub));
            let bar = Arc::new(Barrier::new(nthreads + 1));
            let total_drained = Arc::new(AtomicU64::new(0));
            let done_flag = Arc::new(AtomicBool::new(false));
            let mut handles = Vec::with_capacity(nthreads);

            for t in 0..nthreads {
                let d = dispatch.clone();
                let b = bar.clone();
                let td = total_drained.clone();
                let _df = done_flag.clone();
                handles.push(thread::spawn(move || {
                    reset_thread_state();
                    let _ = sys::pin_current_thread(&[t % ncpus]);
                    let (rt, _dt) = create_compio_runtime().unwrap();
                    rt.block_on(async {
                        let bundle = new_compio_core::<EventSlot<TracingSite>>(
                            4096,
                            128 * 1024,
                            Config::growable(2, 8, 512, 32 * 1024),
                        );
                        let drain_local = bundle.local_endpoint.local_bypass().clone();
                        let stop = Rc::new(std::cell::Cell::new(false));
                        let stop_d = stop.clone();
                        let td_c = td.clone();

                        let drain_task = compio::runtime::spawn(async move {
                            let mut slots = Vec::with_capacity(4096);
                            let mut spill = Vec::with_capacity(128 * 1024);
                            let mut count = 0u64;
                            loop {
                                let n = drain_local.swap_drain(&mut slots, &mut spill);
                                count += n as u64;
                                if stop_d.get() && drain_local.pending_len() == 0 {
                                    break;
                                }
                                yield_now().await;
                            }
                            td_c.fetch_add(count, Ordering::Relaxed);
                        });

                        let _guard = enter_compio_local_sink(bundle.local_endpoint.clone());
                        b.wait();
                        for chunk_start in (0..iters_per_t).step_by(512) {
                            let chunk_end = (chunk_start + 512).min(iters_per_t);
                            tracing::dispatcher::with_default(&d, || {
                                for i in chunk_start..chunk_end {
                                    let s = tracing::info_span!(
                                        "http_req",
                                        req_id = (t as u64) * 1_000_000 + i,
                                        route = "orders"
                                    );
                                    let _g = s.enter();
                                    tracing::info!(rows = 42u64, status = "ok", "done");
                                }
                            });
                            yield_now().await;
                        }
                        stop.set(true);
                        drain_task.await.unwrap();
                    });
                    reset_thread_state();
                }));
            }

            bar.wait();
            let t0 = Instant::now();
            for h in handles {
                h.join().unwrap();
            }
            let elapsed = t0.elapsed();
            let drained = total_drained.load(Ordering::Relaxed);
            assert_eq!(drops.total_dropped(), 0);
            assert_eq!(drained, expected_rows);
            let mrows_s = drained as f64 / elapsed.as_secs_f64() / 1e6;
            let ns_per_row = (elapsed.as_nanos() as f64) / ((iters_per_t * 5) as f64);
            println!(
                "  [{nthreads}T] ZonalTracingSubscriber (Compio LB) | {mrows_s:>6.2} M rows/s | {ns_per_row:>6.1} ns/row/T | drops=0"
            );
        }
        println!();
    }
}

fn main() {
    bench_rseq_probe_overhead();
    bench_1_elastic_consolidation_and_scaling();
    bench_2_grant_boundary_rseq_routing();
    bench_3_compio_throughput_and_jitter();
    bench_4_affixed_tracing_matrix();
}
