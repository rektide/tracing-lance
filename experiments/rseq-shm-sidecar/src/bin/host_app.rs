//! Host application binary emitting unmodified `tracing::info_span!` + `tracing::info!`
//! (or direct `ShmEmitInput`) into a single `MAP_SHARED` $P$-CPU `rseq` region.

#![deny(unsafe_code)]

use rseq_shm_sidecar::{
    ArenaMode, DeliveryPolicy, ShmArenaProducer, ShmConfig, ShmEmitInput, ShmTracingLayer,
    ShmTracingSubscriber, num_possible_cpus,
};
use std::{
    env,
    path::PathBuf,
    sync::{
        Arc, Barrier, Condvar, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::Instant,
};
use trace_clock_rdtsc::RdtscClock;
use trace_event::{Clock, Kind, ScalarTag, SpillTag, next_stamp, push_spill_field};
use tracing_subscriber::layer::SubscriberExt;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Frontend {
    Subscriber,
    Layer,
    Direct,
}

fn parse_arg(args: &[String], flag: &str) -> Option<String> {
    args.iter()
        .position(|a| a == flag)
        .and_then(|i| args.get(i + 1))
        .cloned()
}

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() < 2 {
        eprintln!(
            "usage: host_app <shm_path> [--mode rseq|atomic] [--frontend subscriber|layer|direct] \
             [--threads T] [--events-per-thread N] [--parked K] [--yield-every Y] [--create]"
        );
        std::process::exit(2);
    }

    let shm_path = PathBuf::from(&args[1]);
    let mode = match parse_arg(&args, "--mode").as_deref() {
        Some("atomic") => ArenaMode::AtomicCpu,
        _ => ArenaMode::RseqCpu,
    };
    let frontend = match parse_arg(&args, "--frontend").as_deref() {
        Some("layer") => Frontend::Layer,
        Some("direct") => Frontend::Direct,
        _ => Frontend::Subscriber,
    };
    let threads: usize = parse_arg(&args, "--threads")
        .and_then(|s| s.parse().ok())
        .unwrap_or(16);
    let events_per_thread: u64 = parse_arg(&args, "--events-per-thread")
        .and_then(|s| s.parse().ok())
        .unwrap_or(10_000);
    let parked: usize = parse_arg(&args, "--parked")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let yield_every: u64 = parse_arg(&args, "--yield-every")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let create = args.iter().any(|a| a == "--create");

    let producer = Arc::new(if create {
        let cfg = ShmConfig {
            num_cpus: num_possible_cpus(),
            ..ShmConfig::default()
        };
        ShmArenaProducer::create_file(&shm_path, cfg, mode).expect("create shm file")
    } else {
        ShmArenaProducer::open_file(&shm_path, mode).expect("open shm file")
    });

    let clock = RdtscClock::new();
    match frontend {
        Frontend::Subscriber => {
            let sub = ShmTracingSubscriber::new(
                producer.clone(),
                clock,
                DeliveryPolicy::Authoritative,
                true,
            );
            tracing::subscriber::set_global_default(sub).expect("set global subscriber");
        }
        Frontend::Layer => {
            let layer = ShmTracingLayer::new(
                producer.clone(),
                clock,
                DeliveryPolicy::Authoritative,
                true,
            );
            let sub = tracing_subscriber::registry().with(layer);
            tracing::subscriber::set_global_default(sub).expect("set global registry+layer");
        }
        Frontend::Direct => {}
    }

    let direct_site = if frontend == Frontend::Direct {
        Some(
            producer
                .register_site(
                    2,
                    "host_app::direct",
                    "http_event",
                    "src/bin/host_app.rs",
                    100,
                    &["status", "ok", "route", "seq"],
                )
                .expect("register direct site"),
        )
    } else {
        None
    };

    const ROUTES: [&str; 4] = [
        "/api/v1/orders",
        "/api/v1/checkout",
        "/api/v1/inventory",
        "/api/v1/health",
    ];

    let parked_emitted = Arc::new(AtomicUsize::new(0));
    let release_parked = Arc::new((Mutex::new(false), Condvar::new()));
    let start_barrier = Arc::new(Barrier::new(threads + 1));

    let t0 = Instant::now();
    thread::scope(|s| {
        // Spawn K parked threads: each emits 1 tracing event and then parks on Condvar.
        for pid in 0..parked {
            let emitted = parked_emitted.clone();
            let gate = release_parked.clone();
            let prod = producer.clone();
            s.spawn(move || {
                match frontend {
                    Frontend::Subscriber | Frontend::Layer => {
                        tracing::info!(
                            status = 201u64,
                            ok = true,
                            route = "/parked",
                            worker_id = pid as u64,
                        );
                    }
                    Frontend::Direct => {
                        let mut spill = Vec::with_capacity(32);
                        let _ = push_spill_field(&mut spill, 2, SpillTag::Utf8, b"/parked");
                        let _ = push_spill_field(
                            &mut spill,
                            3,
                            SpillTag::U64,
                            &(pid as u64).to_le_bytes(),
                        );
                        let ev = ShmEmitInput {
                            timestamp: clock.now(),
                            stamp: next_stamp(),
                            related: 0,
                            v0: 201,
                            v1: 1,
                            site_id: direct_site.unwrap(),
                            kind: Kind::Event as u8,
                            level: 2,
                            tag0: ScalarTag::U64 as u8,
                            tag1: ScalarTag::Bool as u8,
                            idx0: 0,
                            idx1: 1,
                            count: 2,
                        };
                        prod.emit_blocking(&ev, &spill);
                    }
                }
                emitted.fetch_add(1, Ordering::Release);
                let (mu, cv) = &*gate;
                let mut done = mu.lock().unwrap();
                while !*done {
                    done = cv.wait(done).unwrap();
                }
            });
        }

        while parked_emitted.load(Ordering::Acquire) < parked {
            thread::yield_now();
        }
        producer.touch_heartbeat();

        // Spawn T active threads
        let mut active_handles = Vec::with_capacity(threads);
        for tid in 0..threads {
            let barrier = start_barrier.clone();
            let prod = producer.clone();
            active_handles.push(s.spawn(move || {
                barrier.wait();
                let mut seq = 0u64;
                let mut spill = Vec::with_capacity(64);
                while events_per_thread == 0 || seq < events_per_thread {
                    let route = ROUTES[(seq as usize + tid) & 3];
                    let status = if seq.is_multiple_of(32) { 503u64 } else { 200u64 };
                    let ok = status == 200;

                    match frontend {
                        Frontend::Subscriber | Frontend::Layer => {
                            let span = tracing::info_span!(
                                "http_req",
                                status = status,
                                route = route,
                            );
                            let _enter = span.enter();
                            tracing::info!(
                                status = status,
                                ok = ok,
                                route = route,
                                seq = seq,
                            );
                        }
                        Frontend::Direct => {
                            spill.clear();
                            let _ = push_spill_field(
                                &mut spill,
                                2,
                                SpillTag::Utf8,
                                route.as_bytes(),
                            );
                            let _ = push_spill_field(
                                &mut spill,
                                3,
                                SpillTag::U64,
                                &seq.to_le_bytes(),
                            );
                            let ev = ShmEmitInput {
                                timestamp: clock.now(),
                                stamp: next_stamp(),
                                related: 0,
                                v0: status,
                                v1: u64::from(ok),
                                site_id: direct_site.unwrap(),
                                kind: Kind::Event as u8,
                                level: 2,
                                tag0: ScalarTag::U64 as u8,
                                tag1: ScalarTag::Bool as u8,
                                idx0: 0,
                                idx1: 1,
                                count: 2,
                            };
                            prod.emit_blocking(&ev, &spill);
                        }
                    }

                    seq += 1;
                    if seq.is_multiple_of(1024) {
                        prod.touch_heartbeat();
                    }
                    if yield_every > 0 && seq.is_multiple_of(yield_every) {
                        thread::yield_now();
                    }
                }
            }));
        }

        start_barrier.wait();
        for h in active_handles {
            h.join().expect("active worker join");
        }
        // Release parked threads now that all active workers completed.
        let (mu, cv) = &*release_parked;
        *mu.lock().unwrap() = true;
        cv.notify_all();
    });

    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let stats = producer.stats();
    producer.mark_exited();
    println!(
        "HOST_DONE threads={} parked={} events_per_thread={} aborts={} full_retries={} sites={} elapsed_ms={:.3}",
        threads,
        parked,
        events_per_thread,
        stats.total_rseq_aborts,
        stats.total_full_retries,
        stats.registered_sites,
        elapsed_ms,
    );
}
