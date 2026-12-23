#![deny(unsafe_code)]

use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
    sync::{
        Arc, Barrier,
        atomic::{AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use trace_arrow::{ArrowProcessor, KnownKey};
use trace_capture::{DeliveryPolicy, TracingSite};
use trace_event::{
    DirectSite, EventSlot, Kind, NoClock, ScalarTag, SiteDescriptor, SpillTag, decode_spill_fields,
    direct_event_2,
};
use trace_lease::{Config, Cursor, Processor};
use tracing_subscriber::prelude::*;
use zonal_compio_lanes::{
    compio_core::{
        CompioArrowWalProcessor, LocalWalQueue, PollBudget, create_compio_runtime, new_compio_core,
        run_compio_drain_loop, verify_wal_file, yield_now,
    },
    elastic::{ElasticConfig, ElasticZonePool},
    sys,
    topology::{HardwareTopology, RoutingMode, ZonalCursor, zonal_pool},
    tracing_frontend::{
        ZonalTracingLayer, ZonalTracingSubscriber, enter_compio_local_sink, reset_thread_state,
    },
};

static DIRECT_SITE: DirectSite = DirectSite {
    target: "test::zonal",
    name: "direct_op",
    level: 2,
    fields: &["seq", "zone_hint"],
};

#[derive(Default)]
struct CountingProc {
    rows: u64,
    flushes: u64,
    idles: u64,
}

impl<T> Processor<T> for CountingProc {
    fn on_batch(&mut self, items: &[T], _spill_bytes: &[u8]) {
        self.rows += items.len() as u64;
    }
    fn on_flush(&mut self) {
        self.flushes += 1;
    }
    fn on_idle(&mut self) {
        self.idles += 1;
    }
}

#[derive(Clone, Debug)]
struct CapturedEvent {
    name: &'static str,
    kind: Kind,
    stamp: u64,
    related: u64,
    v0: u64,
    strings: Vec<String>,
}

#[derive(Default)]
struct RecordingProc {
    events: Vec<CapturedEvent>,
}

impl Processor<EventSlot<TracingSite>> for RecordingProc {
    fn on_batch(&mut self, items: &[EventSlot<TracingSite>], mut spill: &[u8]) {
        for slot in items {
            let spill_len = usize::from(slot.spill_bytes);
            let (ev_spill, rest) = spill.split_at(spill_len);
            spill = rest;

            let mut strings = Vec::new();
            decode_spill_fields(ev_spill, |_idx, tag, bytes| {
                if tag == SpillTag::Utf8
                    && let Ok(s) = std::str::from_utf8(bytes)
                {
                    strings.push(s.to_owned());
                }
            });
            self.events.push(CapturedEvent {
                name: slot.site.target_name().1,
                kind: slot.kind,
                stamp: slot.stamp,
                related: slot.related,
                v0: slot.v0,
                strings,
            });
        }
    }
}

fn scratch_dir() -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(".test-agent/zonal-compio-lanes");
    std::fs::create_dir_all(&dir).expect("create scratch dir");
    dir
}

#[test]
fn rseq_probe_and_affinity_migration_routes_to_new_zone() {
    let ncpus = sys::num_logical_cpus();
    let orig_affinity = sys::get_current_thread_affinity(ncpus).unwrap_or_default();
    let probe = sys::probe_rseq();
    assert!(
        probe.cpu_id < ncpus as u32,
        "rseq/fallback cpu_id out of range: {probe:?}"
    );

    if ncpus < 2 {
        return;
    }

    let topo = HardwareTopology::uniform_zones(ncpus, 2);
    let zone0_cpu = topo.zones()[0].cpus[0];
    let zone1_cpu = topo.zones()[1].cpus[0];

    let depth = 128usize;
    let cfg = Config::growable(4, 32, depth, 0);
    let (zpool, readers) = zonal_pool::<EventSlot<&'static DirectSite>>(
        topo,
        1,
        cfg,
        RoutingMode::GrantBoundaryRseq,
    );
    let cluster = ElasticZonePool::spawn(
        zpool.clone(),
        readers,
        ElasticConfig::fixed(1),
        |_z, _l| CountingProc::default(),
    );

    let per_phase = depth * 4;
    let mut cursor = ZonalCursor::default();

    // Phase 1: pin to Zone 0.
    sys::pin_current_thread(&[zone0_cpu]).expect("pin to zone 0");
    assert_eq!(sys::current_cpu_id() as usize, zone0_cpu);
    for i in 0..per_phase {
        let ev = direct_event_2(
            &DIRECT_SITE,
            &NoClock,
            Kind::Event,
            0,
            (0, ScalarTag::U64, i as u64),
            (1, ScalarTag::U64, 0),
        );
        zpool.emit_blocking(&mut cursor, ev, &[]).expect("emit z0");
    }
    assert_eq!(cursor.current_zone(), 0);

    // Phase 2: migrate SAME thread to Zone 1 via sched_setaffinity.
    sys::pin_current_thread(&[zone1_cpu]).expect("pin to zone 1");
    assert_eq!(sys::current_cpu_id() as usize, zone1_cpu);
    for i in 0..per_phase {
        let ev = direct_event_2(
            &DIRECT_SITE,
            &NoClock,
            Kind::Event,
            0,
            (0, ScalarTag::U64, (per_phase + i) as u64),
            (1, ScalarTag::U64, 1),
        );
        zpool.emit_blocking(&mut cursor, ev, &[]).expect("emit z1");
    }

    if !orig_affinity.is_empty() {
        let _ = sys::pin_current_thread(&orig_affinity);
    }

    assert_eq!(cursor.current_zone(), 1);
    assert!(
        cursor.migrations >= 1,
        "expected >= 1 zone migration, got {}",
        cursor.migrations
    );

    let procs = cluster.shutdown_all();
    let z0_rows = procs[0][0].rows;
    let z1_rows = procs[1][0].rows;
    assert_eq!(
        z0_rows + z1_rows,
        (per_phase * 2) as u64,
        "100% row conservation across migration"
    );
    assert!(z0_rows >= per_phase as u64, "zone 0 rows: {z0_rows}");
    assert!(
        z1_rows >= (per_phase - depth) as u64,
        "zone 1 rows after grant boundary: {z1_rows}"
    );
}

#[test]
fn elastic_scale_up_and_scale_down_with_low_rate_consolidation() {
    let ncpus = sys::num_logical_cpus();
    let topo = HardwareTopology::single_global(ncpus);
    let pool_cfg = Config::growable(2, 32, 256, 4096);
    let (zpool, readers) = zonal_pool::<EventSlot<&'static DirectSite>>(
        topo,
        4,
        pool_cfg,
        RoutingMode::PinnedZone(0),
    );

    let mut ecfg = ElasticConfig::elastic(4);
    ecfg.scale_up_leased_blocks = 2;
    ecfg.scale_up_pressure_sweeps = 1;
    ecfg.scale_up_saturation_sweeps = 2;
    ecfg.scale_down_cooldown = Duration::from_millis(60);
    ecfg.idle_flush_interval = Duration::from_millis(20);
    ecfg.max_park = Duration::from_millis(5);
    ecfg.pin_to_zone = false;

    let batches_per_lane: Vec<Arc<AtomicU64>> = (0..4).map(|_| Arc::new(AtomicU64::new(0))).collect();
    let rows_per_lane: Vec<Arc<AtomicU64>> = (0..4).map(|_| Arc::new(AtomicU64::new(0))).collect();
    let bpl = batches_per_lane.clone();
    let rpl = rows_per_lane.clone();

    let cluster = ElasticZonePool::spawn(zpool.clone(), readers, ecfg, move |_z, lane| {
        let bc = bpl[lane].clone();
        let rc = rpl[lane].clone();
        ArrowProcessor::new(
            &[KnownKey::u64("seq"), KnownKey::u64("zone_hint")],
            1024,
            move |batch| {
                bc.fetch_add(1, Ordering::Relaxed);
                rc.fetch_add(batch.num_rows() as u64, Ordering::Relaxed);
            },
        )
    });

    // Phase 1: Low-rate traffic — must consolidate 100% into Lane 0 with active_lanes == 1.
    let mut low_cursor = ZonalCursor::default();
    let low_rows = 200u64;
    for i in 0..low_rows {
        let ev = direct_event_2(
            &DIRECT_SITE,
            &NoClock,
            Kind::Event,
            0,
            (0, ScalarTag::U64, i),
            (1, ScalarTag::U64, 0),
        );
        zpool
            .emit_blocking(&mut low_cursor, ev, &[])
            .expect("low rate emit");
        if i % 40 == 0 {
            thread::sleep(Duration::from_millis(12));
        }
    }
    cluster.flush_all();
    assert_eq!(cluster.zone_metrics(0).active_lanes, 1);
    assert_eq!(rows_per_lane[0].load(Ordering::Relaxed), low_rows);
    for (l, counter) in rows_per_lane.iter().enumerate().skip(1) {
        assert_eq!(
            counter.load(Ordering::Relaxed),
            0,
            "dormant lane {l} must receive 0 rows at low rate"
        );
    }

    // Phase 2: Multi-threaded burst — must scale up beyond 1 active lane.
    let burst_threads = 6usize;
    let burst_per_thread = 60_000u64;
    let start_bar = Arc::new(Barrier::new(burst_threads));
    let mut handles = Vec::with_capacity(burst_threads);
    for t in 0..burst_threads {
        let zp = zpool.clone();
        let bar = start_bar.clone();
        handles.push(thread::spawn(move || {
            let mut cur = ZonalCursor::default();
            bar.wait();
            for i in 0..burst_per_thread {
                let ev = direct_event_2(
                    &DIRECT_SITE,
                    &NoClock,
                    Kind::Event,
                    0,
                    (0, ScalarTag::U64, (t as u64) * 1_000_000 + i),
                    (1, ScalarTag::U64, t as u64),
                );
                zp.emit_blocking(&mut cur, ev, &[]).expect("burst emit");
            }
        }));
    }
    let mut peak_active = 1u16;
    while handles.iter().any(|h| !h.is_finished()) {
        peak_active = peak_active.max(cluster.zone_metrics(0).active_lanes);
        thread::sleep(Duration::from_millis(2));
    }
    for h in handles {
        h.join().unwrap();
    }
    peak_active = peak_active.max(cluster.zone_metrics(0).active_lanes);
    assert!(
        peak_active >= 2,
        "expected elastic scale-up under burst (peak_active={peak_active})"
    );

    // Phase 3: Quiet return — must scale all the way back down to 1 active lane.
    let deadline = Instant::now() + Duration::from_secs(3);
    while cluster.zone_metrics(0).active_lanes > 1 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(15));
    }
    let m_after = cluster.zone_metrics(0);
    assert_eq!(
        m_after.active_lanes, 1,
        "expected scale-down back to 1 lane on quiet return, metrics={m_after:?}"
    );
    assert!(m_after.scale_ups >= 1);
    assert!(m_after.scale_downs >= 1);

    let _procs = cluster.shutdown_all();
    let total_encoded: u64 = rows_per_lane.iter().map(|c| c.load(Ordering::Relaxed)).sum();
    let expected = low_rows + (burst_threads as u64) * burst_per_thread;
    assert_eq!(
        total_encoded, expected,
        "0 lost/stranded rows across scale-up and scale-down"
    );
}

#[test]
fn compio_per_core_local_bypass_and_remote_mailbox_with_real_file() {
    let wal_path = scratch_dir().join("test_compio_local_remote.rwal");
    let _ = std::fs::remove_file(&wal_path);

    let (rt, driver_type) = create_compio_runtime().expect("create compio runtime");
    let wal_path_run = wal_path.clone();

    let stats = rt.block_on(async move {
        let bundle = new_compio_core::<EventSlot<&'static DirectSite>>(
            4096,
            64 * 1024,
            Config::growable(4, 32, 256, 4096),
        );
        let wal_queue = std::rc::Rc::new(std::cell::RefCell::new(LocalWalQueue::new(
            4,
            16 * 1024,
            1024,
        )));
        let proc = CompioArrowWalProcessor::new(
            &[KnownKey::u64("seq"), KnownKey::u64("zone_hint")],
            512,
            wal_queue.clone(),
            false,
        );

        let local_ep = bundle.local_endpoint.clone();
        let remote_mb = bundle.remote_mailbox.clone();
        let ctrl = bundle.control.clone();
        let reader = bundle.reader;
        let local_for_drain = bundle.local_endpoint.local_bypass().clone();
        let drain_path = wal_path_run.clone();

        // Spawn `!Send` cooperative drain task on the SAME compio runtime (0 extra OS threads!).
        let drain_task = compio::runtime::spawn(async move {
            run_compio_drain_loop(
                driver_type,
                local_for_drain,
                reader,
                proc,
                wal_queue,
                &drain_path,
                PollBudget {
                    max_events_per_tick: 512,
                    remote_poll_interval: Duration::from_micros(200),
                    wal_frame_target_bytes: 1024,
                },
                ctrl,
            )
            .await
        });

        // Spawn 2 remote OS threads emitting into the cross-core mailbox.
        let remote_threads: Vec<_> = (0..2)
            .map(|t| {
                let mb = remote_mb.clone();
                thread::spawn(move || {
                    let mut cur = Cursor::default();
                    for i in 0..2_000u64 {
                        let ev = direct_event_2(
                            &DIRECT_SITE,
                            &NoClock,
                            Kind::Event,
                            0,
                            (0, ScalarTag::U64, 100_000 + t * 10_000 + i),
                            (1, ScalarTag::U64, t),
                        );
                        mb.emit_blocking(&mut cur, ev, &[]).expect("remote emit");
                    }
                })
            })
            .collect();

        // Emit 4,000 events from the SAME compio core via 0-atomic LocalBypass.
        for i in 0..4_000u64 {
            let ev = direct_event_2(
                &DIRECT_SITE,
                &NoClock,
                Kind::Event,
                0,
                (0, ScalarTag::U64, i),
                (1, ScalarTag::U64, 99),
            );
            local_ep.emit_local(ev, &[]).expect("local emit");
            if i % 256 == 255 {
                yield_now().await;
            }
        }

        for h in remote_threads {
            h.join().unwrap();
        }
        bundle.control.flush().await;
        bundle.control.request_stop();

        let (finished_proc, stats) = drain_task.await.expect("join drain").expect("drain ok");
        assert_eq!(finished_proc.rows_encoded(), 8_000);
        stats
    });

    assert_eq!(stats.local_rows + stats.remote_rows, 8_000);
    assert!(stats.local_rows > 0, "expected same-core local bypass rows");
    assert!(
        stats.remote_rows >= 4_000,
        "expected >= 4,000 remote mailbox rows, got {}",
        stats.remote_rows
    );
    assert!(stats.wal_frames_written > 0);
    assert!(stats.wal_bytes_written > 0);

    let (frames, wal_rows) = verify_wal_file(&wal_path).expect("verify WAL file");
    assert!(frames > 0);
    assert_eq!(wal_rows, 8_000);

    let _ = std::fs::remove_file(&wal_path);
}

#[test]
fn affixed_tracing_subscriber_on_zonal_pool_preserves_rows_and_parents() {
    reset_thread_state();
    let ncpus = sys::num_logical_cpus();
    let orig_affinity = sys::get_current_thread_affinity(ncpus).unwrap_or_default();
    let num_zones = if ncpus >= 2 { 2 } else { 1 };
    let topo = HardwareTopology::uniform_zones(ncpus, num_zones);
    let zone0_cpu = topo.zones()[0].cpus[0];
    let zone1_cpu = topo.zones()[num_zones - 1].cpus[0];

    let (zpool, readers) = zonal_pool::<EventSlot<TracingSite>>(
        topo,
        1,
        Config::growable(4, 32, 128, 16 * 1024),
        RoutingMode::GrantBoundaryRseq,
    );
    let cluster = ElasticZonePool::spawn(
        zpool.clone(),
        readers,
        ElasticConfig::fixed(1),
        |_z, _l| RecordingProc::default(),
    );

    let sub = ZonalTracingSubscriber::zonal(zpool.clone(), NoClock, DeliveryPolicy::Authoritative, true);
    let drops = sub.drop_stats();

    let iterations = 60u64;
    tracing::subscriber::with_default(sub, || {
        let _ = sys::pin_current_thread(&[zone0_cpu]);
        for i in 0..iterations {
            if i == iterations / 2 {
                let _ = sys::pin_current_thread(&[zone1_cpu]);
            }
            let req = tracing::info_span!("http_req", req_id = i, route = "orders");
            let _req_g = req.enter();
            let db = tracing::info_span!("db_query", table = "items", shard = i % 4);
            let _db_g = db.enter();
            tracing::info!(rows = 42u64, status = "ok", "query_complete");
        }
    });

    if !orig_affinity.is_empty() {
        let _ = sys::pin_current_thread(&orig_affinity);
    }
    reset_thread_state();

    assert_eq!(drops.total_dropped(), 0);
    let procs = cluster.shutdown_all();
    let all_events: Vec<CapturedEvent> = procs
        .into_iter()
        .flatten()
        .flat_map(|p| p.events)
        .collect();

    // Per iteration:
    // req: Open, Enter, Exit, Close (4)
    // db:  Open, Enter, Exit, Close (4)
    // info!: Event (1)
    // Total = 9 rows / iteration.
    assert_eq!(all_events.len() as u64, iterations * 9);

    let req_opens: HashMap<u64, &CapturedEvent> = all_events
        .iter()
        .filter(|e| e.kind == Kind::Open && e.name == "http_req")
        .map(|e| (e.stamp, e))
        .collect();
    let db_opens: HashMap<u64, &CapturedEvent> = all_events
        .iter()
        .filter(|e| e.kind == Kind::Open && e.name == "db_query")
        .map(|e| (e.stamp, e))
        .collect();
    let leaf_events: Vec<&CapturedEvent> = all_events
        .iter()
        .filter(|e| e.kind == Kind::Event)
        .collect();

    assert_eq!(req_opens.len() as u64, iterations);
    assert_eq!(db_opens.len() as u64, iterations);
    assert_eq!(leaf_events.len() as u64, iterations);

    for ev in req_opens.values() {
        assert_eq!(ev.related, 0, "root span must have parent=0");
        assert!(ev.strings.iter().any(|s| s == "orders"));
    }
    for ev in db_opens.values() {
        assert!(
            req_opens.contains_key(&ev.related),
            "db_query parent must link to http_req Open stamp"
        );
        assert!(ev.strings.iter().any(|s| s == "items"));
    }
    for ev in &leaf_events {
        assert!(
            db_opens.contains_key(&ev.related),
            "leaf info! event must link to db_query Open stamp"
        );
        assert_eq!(ev.v0, 42);
        assert!(ev.strings.iter().any(|s| s == "ok"));
    }
}

#[test]
fn affixed_tracing_subscriber_on_compio_local_bypass_preserves_rows_and_parents() {
    reset_thread_state();
    let wal_path = scratch_dir().join("test_compio_tracing_affixed.rwal");
    let _ = std::fs::remove_file(&wal_path);

    let (rt, driver_type) = create_compio_runtime().expect("create compio runtime");
    let wal_path_run = wal_path.clone();

    let (stats, recorded) = rt.block_on(async move {
        let bundle = new_compio_core::<EventSlot<TracingSite>>(
            4096,
            64 * 1024,
            Config::growable(4, 16, 256, 16 * 1024),
        );
        let wal_queue = std::rc::Rc::new(std::cell::RefCell::new(LocalWalQueue::new(
            4,
            16 * 1024,
            1024,
        )));

        struct CombinedProc {
            arrow_wal: CompioArrowWalProcessor,
            recorder: RecordingProc,
        }
        impl Processor<EventSlot<TracingSite>> for CombinedProc {
            fn on_batch(&mut self, items: &[EventSlot<TracingSite>], spill: &[u8]) {
                self.recorder.on_batch(items, spill);
                self.arrow_wal.on_batch(items, spill);
            }
            fn on_flush(&mut self) {
                <CompioArrowWalProcessor as Processor<EventSlot<TracingSite>>>::on_flush(
                    &mut self.arrow_wal,
                );
            }
            fn on_idle(&mut self) {
                <CompioArrowWalProcessor as Processor<EventSlot<TracingSite>>>::on_idle(
                    &mut self.arrow_wal,
                );
            }
        }

        let proc = CombinedProc {
            arrow_wal: CompioArrowWalProcessor::new(
                &[KnownKey::u64("req_id"), KnownKey::dict_str("route")],
                256,
                wal_queue.clone(),
                false,
            ),
            recorder: RecordingProc::default(),
        };

        let local_for_drain = bundle.local_endpoint.local_bypass().clone();
        let ctrl = bundle.control.clone();
        let reader = bundle.reader;
        let drain_path = wal_path_run.clone();

        let drain_task = compio::runtime::spawn(async move {
            run_compio_drain_loop(
                driver_type,
                local_for_drain,
                reader,
                proc,
                wal_queue,
                &drain_path,
                PollBudget::default(),
                ctrl,
            )
            .await
        });

        let _sink_guard = enter_compio_local_sink(bundle.local_endpoint.clone());
        let sub = ZonalTracingSubscriber::compio_local_only(NoClock, true);
        let drops = sub.drop_stats();
        let dispatch = tracing::Dispatch::new(sub);

        let iterations = 40u64;
        for i in 0..iterations {
            tracing::dispatcher::with_default(&dispatch, || {
                let outer = tracing::info_span!("compio_rpc", req_id = i, route = "ingest");
                let _g = outer.enter();
                tracing::info!(bytes = 128u64, codec = "arrow", "rpc_handled");
            });
            if i % 8 == 7 {
                yield_now().await;
            }
        }

        assert_eq!(drops.total_dropped(), 0);
        bundle.control.flush().await;
        bundle.control.request_stop();

        let (finished, stats) = drain_task.await.expect("join").expect("drain ok");
        (stats, finished.recorder.events)
    });

    reset_thread_state();

    // 40 iterations × (Open + Enter + Event + Exit + Close = 5 rows) = 200 rows.
    assert_eq!(stats.local_rows, 200, "100% of tracing calls must hit 0-atomic LocalBypass");
    assert_eq!(stats.remote_rows, 0);
    assert_eq!(recorded.len(), 200);

    let opens: HashSet<u64> = recorded
        .iter()
        .filter(|e| e.kind == Kind::Open && e.name == "compio_rpc")
        .map(|e| e.stamp)
        .collect();
    let events: Vec<&CapturedEvent> = recorded.iter().filter(|e| e.kind == Kind::Event).collect();
    assert_eq!(opens.len(), 40);
    assert_eq!(events.len(), 40);
    for ev in events {
        assert!(opens.contains(&ev.related), "event parent must link to compio_rpc span");
        assert_eq!(ev.v0, 128);
        assert!(ev.strings.iter().any(|s| s == "arrow"));
    }

    let (frames, wal_rows) = verify_wal_file(&wal_path).expect("verify WAL");
    assert!(frames > 0);
    assert_eq!(wal_rows, 200);
    let _ = std::fs::remove_file(&wal_path);
}

#[test]
fn affixed_tracing_layer_with_registry_works_cleanly() {
    reset_thread_state();
    let topo = HardwareTopology::single_global(sys::num_logical_cpus());
    let (zpool, readers) = zonal_pool::<EventSlot<TracingSite>>(
        topo,
        1,
        Config::growable(4, 16, 128, 16 * 1024),
        RoutingMode::GrantBoundaryRseq,
    );
    let cluster = ElasticZonePool::spawn(
        zpool.clone(),
        readers,
        ElasticConfig::fixed(1),
        |_z, _l| RecordingProc::default(),
    );

    let layer = ZonalTracingLayer::zonal(zpool.clone(), NoClock, DeliveryPolicy::Authoritative, true);
    let drops = layer.drop_stats();
    let subscriber = tracing_subscriber::registry().with(layer);

    let iterations = 25u64;
    tracing::subscriber::with_default(subscriber, || {
        for i in 0..iterations {
            let parent = tracing::info_span!("registry_outer", id = i, env = "prod");
            let _pg = parent.enter();
            let child = tracing::info_span!("registry_inner", step = "encode");
            let _cg = child.enter();
            tracing::info!(ok = true, msg = "composed");
        }
    });

    reset_thread_state();
    assert_eq!(drops.total_dropped(), 0);
    let procs = cluster.shutdown_all();
    let all_events: Vec<CapturedEvent> = procs.into_iter().flatten().flat_map(|p| p.events).collect();
    assert_eq!(all_events.len() as u64, iterations * 9);

    let outer_opens: HashSet<u64> = all_events
        .iter()
        .filter(|e| e.kind == Kind::Open && e.name == "registry_outer")
        .map(|e| e.stamp)
        .collect();
    let inner_opens: HashMap<u64, u64> = all_events
        .iter()
        .filter(|e| e.kind == Kind::Open && e.name == "registry_inner")
        .map(|e| (e.stamp, e.related))
        .collect();
    let leaf_events: Vec<&CapturedEvent> = all_events
        .iter()
        .filter(|e| e.kind == Kind::Event)
        .collect();

    assert_eq!(outer_opens.len() as u64, iterations);
    assert_eq!(inner_opens.len() as u64, iterations);
    assert_eq!(leaf_events.len() as u64, iterations);
    for &parent_id in inner_opens.values() {
        assert!(outer_opens.contains(&parent_id));
    }
    for ev in leaf_events {
        assert!(inner_opens.contains_key(&ev.related));
        assert!(ev.strings.iter().any(|s| s == "composed"));
    }
}
