#![deny(unsafe_code)]

use predecessor_free_and_flight_recorder::{
    flight_recorder::{FlightRecorder, FlightRecorderConfig, LEVEL_ERROR, LEVEL_TRACE},
    predecessor_free::{OrderedStream, PfCursor, pf_pool},
    shm::{ShmConfig, ShmEmitInput, ShmProducer},
};
use std::{
    env,
    fs,
    hint::black_box,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use trace_arrow::{ArrowProcessor, KnownKey};
use trace_clock_rdtsc::RdtscClock;
use trace_event::{Clock, DirectSite, EventSlot, Kind, NoClock, ScalarTag, direct_event_2};
use trace_lease::{Config, Cursor, Processor, pool};
use trace_metrics::MetricsProcessor;

static SITE_HEALTHY: DirectSite = DirectSite {
    target: "bench::svc",
    name: "request",
    level: LEVEL_TRACE,
    fields: &["latency_us", "ok"],
};

static SITE_ERROR: DirectSite = DirectSite {
    target: "bench::svc",
    name: "request_error",
    level: LEVEL_ERROR,
    fields: &["latency_us", "ok"],
};

#[inline]
fn make_event(
    site: &'static DirectSite,
    clock: &impl Clock,
    latency_us: u64,
    ok: bool,
) -> EventSlot<&'static DirectSite> {
    direct_event_2(
        site,
        clock,
        Kind::Event,
        0,
        (0, ScalarTag::U64, latency_us),
        (1, ScalarTag::Bool, u64::from(ok)),
    )
}

fn bench1_axis7_transport(rows_1t: usize, rows_16t: usize, cut_samples: usize) {
    println!("=========================================================================");
    println!("BENCH 1 (Axis 7): PfPool vs OrderedStream vs trace-lease::Pool + 16T Cut");
    println!("=========================================================================");

    let run_baseline = |threads: usize, total_rows: usize| -> (f64, f64, u64) {
        let per = total_rows / threads;
        let actual_total = per * threads;
        let (p, mut r) = pool::<EventSlot<&'static DirectSite>>(Config::fixed(64, 1024, 0));
        let done = AtomicUsize::new(0);
        let mut metrics = MetricsProcessor::new("latency_us", Some("ok"));

        let t0 = Instant::now();
        thread::scope(|s| {
            for tid in 0..threads {
                let (p, done) = (&p, &done);
                s.spawn(move || {
                    let mut c = Cursor::default();
                    for i in 0..per {
                        let ev = make_event(&SITE_HEALTHY, &NoClock, (tid as u64) + (i as u64 & 63), true);
                        p.emit_blocking(&mut c, ev, &[]).unwrap();
                    }
                    done.fetch_add(1, Ordering::Release);
                });
            }
            loop {
                let fin = done.load(Ordering::Acquire) == threads;
                let got = r.sweep_active(1024, fin, &mut metrics);
                if got == 0 && fin && p.free_blocks() == p.allocated_blocks() {
                    break;
                }
                if got == 0 {
                    thread::yield_now();
                }
            }
        });
        let dt = t0.elapsed();
        let snap = metrics.snapshot();
        assert_eq!(snap.matched_events as usize, actual_total);
        let mps = actual_total as f64 / dt.as_secs_f64() / 1e6;
        let ns_per = dt.as_nanos() as f64 / actual_total as f64;
        (mps, ns_per, snap.sum)
    };

    let run_pf = |threads: usize, total_rows: usize, ordered: bool| -> (f64, f64, u64, u64) {
        let per = total_rows / threads;
        let actual_total = per * threads;
        let (p, mut r) = pf_pool::<EventSlot<&'static DirectSite>>(Config::fixed(64, 1024, 0));
        let done = AtomicUsize::new(0);

        let t0 = Instant::now();
        let (matched, sum, parked) = if ordered {
            let mut proc = OrderedStream::unbounded(MetricsProcessor::new("latency_us", Some("ok")));
            thread::scope(|s| {
                for tid in 0..threads {
                    let (p, done) = (&p, &done);
                    s.spawn(move || {
                        let mut c = PfCursor::with_id(tid as u16);
                        for i in 0..per {
                            let ev = make_event(&SITE_HEALTHY, &NoClock, (tid as u64) + (i as u64 & 63), true);
                            p.emit_blocking(&mut c, ev, &[]).unwrap();
                        }
                        done.fetch_add(1, Ordering::Release);
                    });
                }
                loop {
                    let fin = done.load(Ordering::Acquire) == threads;
                    let got = r.sweep_active(1024, fin, &mut proc);
                    if got == 0 && fin && p.free_blocks() == p.allocated_blocks() {
                        break;
                    }
                    if got == 0 {
                        thread::yield_now();
                    }
                }
            });
            assert_eq!(proc.parked_count(), 0);
            let snap = proc.inner().snapshot();
            (snap.matched_events, snap.sum, proc.stats().parked_items)
        } else {
            let mut proc = MetricsProcessor::new("latency_us", Some("ok"));
            thread::scope(|s| {
                for tid in 0..threads {
                    let (p, done) = (&p, &done);
                    s.spawn(move || {
                        let mut c = PfCursor::with_id(tid as u16);
                        for i in 0..per {
                            let ev = make_event(&SITE_HEALTHY, &NoClock, (tid as u64) + (i as u64 & 63), true);
                            p.emit_blocking(&mut c, ev, &[]).unwrap();
                        }
                        done.fetch_add(1, Ordering::Release);
                    });
                }
                loop {
                    let fin = done.load(Ordering::Acquire) == threads;
                    let got = r.sweep_active(1024, fin, &mut proc);
                    if got == 0 && fin && p.free_blocks() == p.allocated_blocks() {
                        break;
                    }
                    if got == 0 {
                        thread::yield_now();
                    }
                }
            });
            let snap = proc.snapshot();
            (snap.matched_events, snap.sum, 0)
        };
        let dt = t0.elapsed();
        assert_eq!(matched as usize, actual_total);
        let mps = actual_total as f64 / dt.as_secs_f64() / 1e6;
        let ns_per = dt.as_nanos() as f64 / actual_total as f64;
        (mps, ns_per, sum, parked)
    };

    for &(threads, rows) in &[(1usize, rows_1t), (16usize, rows_16t)] {
        let (b_mps, b_ns, b_sum) = run_baseline(threads, rows);
        let (p_mps, p_ns, p_sum, _) = run_pf(threads, rows, false);
        let (o_mps, o_ns, o_sum, parked) = run_pf(threads, rows, true);
        assert_eq!(b_sum, p_sum);
        assert_eq!(b_sum, o_sum);
        println!("  [{threads:>2}T, {rows} rows]");
        println!("    trace-lease::Pool (baseline)      : {b_mps:7.2} M rows/s  ({b_ns:5.2} ns/row)");
        println!("    PfPool + raw MetricsProcessor     : {p_mps:7.2} M rows/s  ({p_ns:5.2} ns/row)");
        println!(
            "    PfPool + OrderedStream<Metrics>   : {o_mps:7.2} M rows/s  ({o_ns:5.2} ns/row, parked={parked})"
        );
    }

    // Measure PfCut latency under continuous 16-thread load.
    let (p, mut r) = pf_pool::<EventSlot<&'static DirectSite>>(Config::fixed(64, 1024, 0));
    let stop = AtomicBool::new(false);
    let mut cut_lat_us = Vec::with_capacity(cut_samples);
    let mut total_cut_rows = 0usize;

    thread::scope(|s| {
        for tid in 0..16usize {
            let (p, stop) = (&p, &stop);
            s.spawn(move || {
                let mut c = PfCursor::with_id(tid as u16);
                let mut i = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let ev = make_event(&SITE_HEALTHY, &NoClock, i & 255, true);
                    match p.try_emit(&mut c, ev, &[]) {
                        Ok(_) => i += 1,
                        Err(_) => thread::yield_now(),
                    }
                }
            });
        }

        let mut metrics = MetricsProcessor::new("latency_us", Some("ok"));
        // Brief warmup so all 16 emitters are actively filling blocks.
        let warm_until = Instant::now() + Duration::from_millis(10);
        while Instant::now() < warm_until {
            r.sweep_active(1024, false, &mut metrics);
        }

        for _ in 0..cut_samples {
            let ct0 = Instant::now();
            let mut cut = r.cut();
            let drained = cut.drain_all(1024, &mut metrics);
            let us = ct0.elapsed().as_secs_f64() * 1e6;
            cut_lat_us.push(us);
            total_cut_rows += drained;
            // Also sweep once to recycle blocks under load.
            r.sweep_active(1024, false, &mut metrics);
        }

        stop.store(true, Ordering::Release);
        while !r.try_seal() {
            r.sweep_active(1024, false, &mut metrics);
        }
        while r.sweep_active(1024, true, &mut metrics) > 0 {}
        black_box(metrics.snapshot());
    });

    cut_lat_us.sort_by(|a, b| a.total_cmp(b));
    let p50 = cut_lat_us[cut_lat_us.len() / 2];
    let p99 = cut_lat_us[(cut_lat_us.len() * 99) / 100];
    let max = *cut_lat_us.last().unwrap();
    println!(
        "  [16T Continuous Load PfCut ({cut_samples} cuts, {total_cut_rows} rows drained)]: p50={p50:.1} us, p99={p99:.1} us, max={max:.1} us (0 hangs!)"
    );
    println!();
}

fn bench2_axis6_flight_recorder(total_rows: usize) {
    println!("=========================================================================");
    println!("BENCH 2 (Axis 6): Continuous ArrowProcessor vs Circular FlightRecorder");
    println!("=========================================================================");

    let known = [KnownKey::u64("latency_us"), KnownKey::bool("ok")];
    let chunk_size = 1024usize;
    let num_chunks = total_rows / chunk_size;
    let actual_rows = num_chunks * chunk_size;

    // Pre-build one reusable healthy chunk and one error-injected chunk template per error rate.
    let healthy_chunk: Vec<EventSlot<&'static DirectSite>> = (0..chunk_size)
        .map(|i| make_event(&SITE_HEALTHY, &NoClock, 25 + (i as u64 & 127), true))
        .collect();

    // Baseline: 100% Continuous ArrowProcessor.
    let mut base_batches = 0usize;
    let mut base_batch_bytes = 0usize;
    let mut arrow = ArrowProcessor::new(&known, 4096, |b| {
        base_batches += 1;
        base_batch_bytes += b.get_array_memory_size();
        black_box(b);
    });
    let t0 = Instant::now();
    for _ in 0..num_chunks {
        arrow.on_batch(&healthy_chunk, &[]);
    }
    arrow.flush();
    let dt = t0.elapsed();
    let base_total_rows = arrow.total_rows();
    drop(arrow);
    let base_mps = actual_rows as f64 / dt.as_secs_f64() / 1e6;
    println!(
        "  Continuous ArrowProcessor (100% mat) : {base_mps:7.2} M rows/s | batches={base_batches:>5} | mat_rows={base_total_rows:>8} | arrow_alloc={:.2} MiB",
        base_batch_bytes as f64 / (1024.0 * 1024.0)
    );

    // FlightRecorder across 0%, 0.1%, and 1% block error rates (or per-event rates).
    // Note: 0.1% error rate = 1 error per 1,000 events (~1 per 1024-row block is ~100% of blocks
    // if uniform!). Let's model realistic bursty/sparse anomaly incidence:
    //   - 0.0% error (steady state)
    //   - 0.01% anomaly (1 error every 10,000 events, ~1 in 10 blocks)
    //   - 0.1% anomaly (1 error every 1,000 events, or 0.1% of blocks -> let's test BOTH clear labels!)
    // Actually prompt says: "0% error steady state, 0.1% error triggered window, 1% error triggered window".
    // Let's interpret 0.1% and 1% as **fraction of blocks triggering a window** (1 in 1,000 blocks for 0.1%,
    // 1 in 100 blocks for 1%, with W=4 pre-trigger + 1 post-trigger blocks so 0.1% => ~0.6% rows materialized
    // and 1% => ~6% rows materialized!). Let's print exact trigger interval so it's 100% transparent!
    let scenarios: &[(&str, Option<usize>)] = &[
        ("FlightRecorder 0.0% trigger (steady)", None),
        ("FlightRecorder 0.1% block triggers  ", Some(1000)),
        ("FlightRecorder 1.0% block triggers  ", Some(100)),
    ];

    for &(label, err_every_blocks) in scenarios {
        let cfg = FlightRecorderConfig {
            ring_blocks: 64,
            block_capacity: 1024,
            spill_bytes_per_block: 0,
            pre_trigger_blocks: 4,
            post_trigger_blocks: 1,
            error_level_threshold: LEVEL_ERROR,
            latency_field: Some("latency_us"),
            latency_threshold: None,
        };
        let mut batches = 0usize;
        let mut arrow_bytes = 0usize;
        let mut rec = FlightRecorder::new(cfg, &known, 4096, |b| {
            batches += 1;
            arrow_bytes += b.get_array_memory_size();
            black_box(b);
        });
        let mut err_chunk = healthy_chunk.clone();
        err_chunk[512] = make_event(&SITE_ERROR, &NoClock, 9999, false);

        let t0 = Instant::now();
        for blk in 0..num_chunks {
            let is_err = err_every_blocks.is_some_and(|step| blk % step == step / 2);
            if is_err {
                rec.on_batch(&err_chunk, &[]);
            } else {
                rec.on_batch(&healthy_chunk, &[]);
            }
        }
        rec.on_flush();
        let dt = t0.elapsed();
        let mps = actual_rows as f64 / dt.as_secs_f64() / 1e6;
        let st = rec.stats();
        drop(rec);
        println!(
            "  {label} : {mps:7.2} M rows/s | batches={batches:>5} | mat_rows={:>8} ({:5.2}%) | ring_mem={:.2} MiB | arrow_alloc={:.2} MiB",
            st.rows_materialized,
            (st.rows_materialized as f64 / actual_rows as f64) * 100.0,
            st.ring_memory_bytes as f64 / (1024.0 * 1024.0),
            arrow_bytes as f64 / (1024.0 * 1024.0),
        );
    }
    println!();
}

fn bench3_axis5_shm_vs_inprocess(events_1t: usize, events_16t: usize) {
    println!("=========================================================================");
    println!("BENCH 3 (Axis 5): MAP_SHARED SHM Producer Emit vs In-Process trace-lease");
    println!("=========================================================================");

    let clock = RdtscClock::new();
    let shm_path = std::env::temp_dir().join(format!("rw-bench-shm-{}.bin", std::process::id()));
    let cfg = ShmConfig {
        ring_slot_count: 65_536, // 4 MiB circular MAP_SHARED ring
        max_sites: 64,
        sym_arena_bytes: 16 * 1024,
    };
    let prod = Arc::new(ShmProducer::create_file(&shm_path, cfg).expect("create bench shm"));
    let site_id = prod
        .register_site("bench::shm", "emit", 2, &["latency_us", "ok"])
        .expect("register site");

    // 1T SHM SPSC (zero RMWs)
    {
        let mut next_seq = 0u64;
        let t0 = Instant::now();
        for i in 0..events_1t as u64 {
            let input = ShmEmitInput {
                timestamp: clock.now(),
                emitter_id: 1,
                emitter_seq: i,
                related: 0,
                v0: i & 255,
                v1: 1,
                site_id,
                kind: 4,
                level: 2,
                tag0: 1,
                tag1: 4,
                idx0: 0,
                idx1: 1,
                count: 2,
            };
            black_box(prod.emit_spsc(&mut next_seq, &input));
        }
        let dt = t0.elapsed();
        let mps = events_1t as f64 / dt.as_secs_f64() / 1e6;
        let ns = dt.as_nanos() as f64 / events_1t as f64;
        println!("  [ 1T] MAP_SHARED SHM emit_spsc (0 RMW) : {mps:7.2} M events/s ({ns:5.2} ns/event)");
    }

    // 1T SHM MPSC (fetch_add)
    {
        let t0 = Instant::now();
        for i in 0..events_1t as u64 {
            let input = ShmEmitInput {
                timestamp: clock.now(),
                emitter_id: 1,
                emitter_seq: i,
                related: 0,
                v0: i & 255,
                v1: 1,
                site_id,
                kind: 4,
                level: 2,
                tag0: 1,
                tag1: 4,
                idx0: 0,
                idx1: 1,
                count: 2,
            };
            black_box(prod.emit(&input));
        }
        let dt = t0.elapsed();
        let mps = events_1t as f64 / dt.as_secs_f64() / 1e6;
        let ns = dt.as_nanos() as f64 / events_1t as f64;
        println!("  [ 1T] MAP_SHARED SHM emit_mpsc         : {mps:7.2} M events/s ({ns:5.2} ns/event)");
    }

    // 1T In-process trace-lease::Pool (with consumer draining concurrently)
    {
        let (p, mut r) = pool::<EventSlot<&'static DirectSite>>(Config::fixed(64, 1024, 0));
        let done = AtomicBool::new(false);
        let t0 = Instant::now();
        thread::scope(|s| {
            let (p, done) = (&p, &done);
            s.spawn(move || {
                let mut c = Cursor::default();
                for i in 0..events_1t as u64 {
                    let ev = make_event(&SITE_HEALTHY, &clock, i & 255, true);
                    p.emit_blocking(&mut c, ev, &[]).unwrap();
                }
                done.store(true, Ordering::Release);
            });
            let mut count = 0usize;
            let mut proc = |items: &[EventSlot<&'static DirectSite>], _: &[u8]| {
                count += items.len();
            };
            loop {
                let fin = done.load(Ordering::Acquire);
                let got = r.sweep_active(1024, fin, &mut proc);
                if got == 0 && fin && p.free_blocks() == p.allocated_blocks() {
                    break;
                }
                if got == 0 {
                    thread::yield_now();
                }
            }
            assert_eq!(count, events_1t);
        });
        let dt = t0.elapsed();
        let mps = events_1t as f64 / dt.as_secs_f64() / 1e6;
        let ns = dt.as_nanos() as f64 / events_1t as f64;
        println!("  [ 1T] In-process trace-lease::Pool     : {mps:7.2} M events/s ({ns:5.2} ns/event)");
    }

    // 16T SHM MPSC (shared single ring) vs 16T per-thread SHM rings (16 SPSC rings) vs 16T trace-lease::Pool
    {
        let per = events_16t / 16;
        let actual = per * 16;
        let t0 = Instant::now();
        thread::scope(|s| {
            for tid in 0..16usize {
                let prod = prod.clone();
                s.spawn(move || {
                    for i in 0..per as u64 {
                        let input = ShmEmitInput {
                            timestamp: clock.now(),
                            emitter_id: (tid + 1) as u16,
                            emitter_seq: i,
                            related: 0,
                            v0: i & 255,
                            v1: 1,
                            site_id,
                            kind: 4,
                            level: 2,
                            tag0: 1,
                            tag1: 4,
                            idx0: 0,
                            idx1: 1,
                            count: 2,
                        };
                        black_box(prod.emit(&input));
                    }
                });
            }
        });
        let dt = t0.elapsed();
        let mps = actual as f64 / dt.as_secs_f64() / 1e6;
        let ns = dt.as_nanos() as f64 / actual as f64;
        println!("  [16T] MAP_SHARED SHM (1 shared MPSC)   : {mps:7.2} M events/s ({ns:5.2} ns/event agg)");
    }

    {
        // 16T sharded MAP_SHARED SHM (16 per-thread SPSC memfd rings — zero cross-core atomic contention!)
        let per = events_16t / 16;
        let actual = per * 16;
        let rings: Vec<(ShmProducer, u32)> = (0..16)
            .map(|i| {
                let p = ShmProducer::create_memfd(
                    &format!("rw-shard-{i}"),
                    ShmConfig {
                        ring_slot_count: 16_384,
                        max_sites: 32,
                        sym_arena_bytes: 4096,
                    },
                )
                .unwrap();
                let sid = p
                    .register_site("bench::shm", "emit", 2, &["latency_us", "ok"])
                    .unwrap();
                (p, sid)
            })
            .collect();
        let t0 = Instant::now();
        thread::scope(|s| {
            for (tid, (p, sid)) in rings.iter().enumerate() {
                let sid = *sid;
                s.spawn(move || {
                    let mut next_seq = 0u64;
                    for i in 0..per as u64 {
                        let input = ShmEmitInput {
                            timestamp: clock.now(),
                            emitter_id: (tid + 1) as u16,
                            emitter_seq: i,
                            related: 0,
                            v0: i & 255,
                            v1: 1,
                            site_id: sid,
                            kind: 4,
                            level: 2,
                            tag0: 1,
                            tag1: 4,
                            idx0: 0,
                            idx1: 1,
                            count: 2,
                        };
                        black_box(p.emit_spsc(&mut next_seq, &input));
                    }
                });
            }
        });
        let dt = t0.elapsed();
        let mps = actual as f64 / dt.as_secs_f64() / 1e6;
        let ns = dt.as_nanos() as f64 / actual as f64;
        println!("  [16T] MAP_SHARED SHM (16 SPSC memfds)  : {mps:7.2} M events/s ({ns:5.2} ns/event agg)");
    }

    {
        let per = events_16t / 16;
        let actual = per * 16;
        let (p, mut r) = pool::<EventSlot<&'static DirectSite>>(Config::fixed(64, 1024, 0));
        let done = AtomicUsize::new(0);
        let t0 = Instant::now();
        thread::scope(|s| {
            for _ in 0..16usize {
                let (p, done) = (&p, &done);
                s.spawn(move || {
                    let mut c = Cursor::default();
                    for i in 0..per as u64 {
                        let ev = make_event(&SITE_HEALTHY, &clock, i & 255, true);
                        p.emit_blocking(&mut c, ev, &[]).unwrap();
                    }
                    done.fetch_add(1, Ordering::Release);
                });
            }
            let mut count = 0usize;
            let mut proc = |items: &[EventSlot<&'static DirectSite>], _: &[u8]| {
                count += items.len();
            };
            loop {
                let fin = done.load(Ordering::Acquire) == 16;
                let got = r.sweep_active(1024, fin, &mut proc);
                if got == 0 && fin && p.free_blocks() == p.allocated_blocks() {
                    break;
                }
                if got == 0 {
                    thread::yield_now();
                }
            }
            assert_eq!(count, actual);
        });
        let dt = t0.elapsed();
        let mps = actual as f64 / dt.as_secs_f64() / 1e6;
        let ns = dt.as_nanos() as f64 / actual as f64;
        println!("  [16T] In-process trace-lease::Pool     : {mps:7.2} M events/s ({ns:5.2} ns/event agg)");
    }

    let _ = fs::remove_file(&shm_path);
}

fn main() {
    let quick = env::args().any(|a| a == "--quick");
    if quick {
        println!("Running Wave 1 Experiment 4 benchmark suite (--quick smoke mode)...");
        bench1_axis7_transport(500_000, 1_000_000, 50);
        bench2_axis6_flight_recorder(1_024_000);
        bench3_axis5_shm_vs_inprocess(500_000, 1_000_000);
    } else {
        println!("Running Wave 1 Experiment 4 benchmark suite (full mode)...");
        bench1_axis7_transport(8_000_000, 16_000_000, 200);
        bench2_axis6_flight_recorder(16_384_000);
        bench3_axis5_shm_vs_inprocess(8_000_000, 16_000_000);
    }
}
