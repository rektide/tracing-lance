#![forbid(unsafe_code)]

use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, Barrier,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};
use trace_arrow::{ArrowProcessor, KnownKey};
use trace_capture::{DeliveryPolicy, TracingSite};
use trace_column::{
    DeliveryPolicy as ColumnDeliveryPolicy, SoaTilePool, SoaTracingSubscriber, spawn_arrow_consumer,
};
use trace_event::{
    ClockCalibration, DirectSite, EventSlot, Kind, NoClock, ScalarTag, SiteDescriptor, SpillTag,
    decode_spill_fields, direct_event_2,
};
use trace_lease::{Config, Cursor, Processor, SpillSized};
use trace_topology::{
    ElasticConfig, ElasticZonePool, HardwareTopology, RoutingMode, TopologyError, ZonalCursor,
    ZonalTracingLayer, ZonalTracingSubscriber, ZoneSpec,
    placement::{
        allowed_cpus, current_cpu_id, pin_current_thread, possible_cpus, probe_rseq,
    },
    reset_thread_state, zonal_pool,
};
use tracing_subscriber::prelude::*;

static DIRECT_SITE: DirectSite = DirectSite {
    target: "test::zonal",
    name: "direct_op",
    level: 2,
    fields: &["seq", "zone_hint"],
};

const WAIT: Duration = Duration::from_secs(2);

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

struct AffinityRestore {
    mask: Vec<usize>,
}

impl Drop for AffinityRestore {
    fn drop(&mut self) {
        if !self.mask.is_empty() {
            let _ = pin_current_thread(&self.mask);
        }
    }
}

#[test]
fn placement_map_works_independently_for_column_and_row() {
    let allowed = allowed_cpus().unwrap_or_else(|_| (0..possible_cpus()).collect());
    let _restore = AffinityRestore {
        mask: allowed.clone(),
    };

    // 1. Standalone HardwareTopology APIs (independent of trace-lease / elastic / compio).
    let single = HardwareTopology::single_global(possible_cpus());
    assert_eq!(single.zone_count(), 1);
    assert_eq!(single.zone_spec(0).id, 0);

    let synth = HardwareTopology::synthetic_zones(8, 2);
    assert_eq!(synth.zone_count(), 2);
    assert_eq!(synth.zone_spec(0).cpus, vec![0, 1, 2, 3]);
    assert_eq!(synth.zone_spec(1).cpus, vec![4, 5, 6, 7]);
    assert_eq!(synth.zone_for_cpu(0), 0);
    assert_eq!(synth.zone_for_cpu(7), 1);

    let zone_specs: Vec<ZoneSpec> = if allowed.len() >= 2 {
        vec![
            ZoneSpec {
                id: 0,
                cpus: vec![allowed[0]],
                numa_node: 0,
            },
            ZoneSpec {
                id: 1,
                cpus: vec![allowed[1]],
                numa_node: 0,
            },
        ]
    } else {
        vec![ZoneSpec {
            id: 0,
            cpus: vec![allowed[0]],
            numa_node: 0,
        }]
    };
    let topo = HardwareTopology::from_zones(zone_specs);
    let zone_count = topo.zone_count();

    // 2. Column (`trace-column`) per-zone routing using ONLY `placement::HardwareTopology`
    //    (zero trace-lease usage!).
    let col_pools: Vec<Arc<SoaTilePool>> = (0..zone_count)
        .map(|_| {
            SoaTilePool::new(
                possible_cpus(),
                2,
                8,
                ColumnDeliveryPolicy::Authoritative,
            )
        })
        .collect();
    let col_rows: Vec<Arc<AtomicUsize>> =
        (0..zone_count).map(|_| Arc::new(AtomicUsize::new(0))).collect();
    let col_handles: Vec<_> = col_pools
        .iter()
        .zip(&col_rows)
        .map(|(pool, count)| {
            let c = count.clone();
            spawn_arrow_consumer(pool.clone(), ClockCalibration::identity(0), move |batch| {
                c.fetch_add(batch.num_rows(), Ordering::Relaxed);
            })
        })
        .collect();

    for z in 0..zone_count {
        let target_cpu = topo.zone_spec(z).cpus[0];
        pin_current_thread(&[target_cpu]).expect("pin to zone cpu");
        let observed_zone = usize::from(topo.zone_for_cpu(current_cpu_id()));
        assert_eq!(observed_zone, z);
        let sub = SoaTracingSubscriber::new(col_pools[observed_zone].clone(), NoClock, false);
        tracing::subscriber::with_default(sub, || {
            tracing::info!(zone = z as u64, "column_placed_event");
        });
    }
    for pool in &col_pools {
        pool.flush_and_close();
    }
    for h in col_handles {
        h.join().expect("column arrow consumer thread panicked");
    }
    for (z, count) in col_rows.iter().enumerate() {
        assert_eq!(
            count.load(Ordering::Relaxed),
            1,
            "column zone {z} should receive its placed event"
        );
    }

    // 3. Row (`ZonalPool`) using the exact same `HardwareTopology`.
    let (zpool, readers) = zonal_pool::<EventSlot<&'static DirectSite>>(
        topo.clone(),
        1,
        Config::fixed(8, 1, 0),
        RoutingMode::GrantBoundaryRseq,
    );
    let cluster = ElasticZonePool::spawn(
        zpool.clone(),
        readers,
        ElasticConfig {
            pin_to_zone: false,
            ..ElasticConfig::fixed(1)
        },
        |_z, _l| CountingProc::default(),
    );
    let mut cursor = ZonalCursor::default();
    for z in 0..zone_count {
        let target_cpu = topo.zone_spec(z).cpus[0];
        pin_current_thread(&[target_cpu]).expect("pin to row zone cpu");
        let ev = direct_event_2(
            &DIRECT_SITE,
            &NoClock,
            Kind::Event,
            0,
            (0, ScalarTag::U64, z as u64),
            (1, ScalarTag::U64, z as u64),
        );
        zpool.emit_blocking(&mut cursor, ev, &[]).expect("row emit");
        assert_eq!(usize::from(cursor.current_zone()), z);
    }
    let procs = cluster.shutdown_all();
    for (z, zone_procs) in procs.iter().enumerate() {
        assert_eq!(zone_procs[0].rows, 1, "row zone {z} should receive 1 event");
    }
}

#[test]
fn rseq_probe_and_affinity_migration_routes_to_new_zone() {
    let ncpus = possible_cpus();
    let allowed = allowed_cpus().unwrap_or_default();
    let _restore = AffinityRestore {
        mask: allowed.clone(),
    };
    let probe = probe_rseq();
    assert!(
        probe.cpu_id < ncpus as u32,
        "rseq/fallback cpu_id out of range: {probe:?}"
    );

    if allowed.len() < 2 {
        return;
    }

    let topo = HardwareTopology::from_zones(vec![
        ZoneSpec {
            id: 0,
            cpus: vec![allowed[0]],
            numa_node: 0,
        },
        ZoneSpec {
            id: 1,
            cpus: vec![allowed[1]],
            numa_node: 0,
        },
    ]);
    let zone0_cpu = topo.zone_spec(0).cpus[0];
    let zone1_cpu = topo.zone_spec(1).cpus[0];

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
    pin_current_thread(&[zone0_cpu]).expect("pin to zone 0");
    assert_eq!(current_cpu_id() as usize, zone0_cpu);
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
    pin_current_thread(&[zone1_cpu]).expect("pin to zone 1");
    assert_eq!(current_cpu_id() as usize, zone1_cpu);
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
    let ncpus = possible_cpus();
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

    let batches_per_lane: Vec<Arc<AtomicU64>> =
        (0..4).map(|_| Arc::new(AtomicU64::new(0))).collect();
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
    assert_eq!(zpool.active_emitter_lanes(0), 1);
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

struct SpillItem;
impl SpillSized for SpillItem {
    fn spill_bytes(&self) -> usize {
        1
    }
}

#[test]
fn spill_rollover_after_migration() {
    let allowed = allowed_cpus().unwrap();
    let _restore = AffinityRestore {
        mask: allowed.clone(),
    };
    assert!(allowed.len() >= 2, "requires two allowed CPUs");
    let topology = HardwareTopology::from_zones(
        allowed[..2]
            .iter()
            .enumerate()
            .map(|(i, &cpu)| ZoneSpec {
                id: i as u16,
                cpus: vec![cpu],
                numa_node: 0,
            })
            .collect(),
    );
    let (p, _readers) = zonal_pool::<SpillItem>(
        topology,
        1,
        Config::fixed(16, 4, 1),
        RoutingMode::GrantBoundaryRseq,
    );
    let mut c = ZonalCursor::default();
    pin_current_thread(&[allowed[0]]).unwrap();
    p.try_emit(&mut c, SpillItem, &[0]).unwrap();
    assert_eq!(c.current_zone(), 0);
    pin_current_thread(&[allowed[1]]).unwrap();
    let mut zones = Vec::new();
    for _ in 0..10 {
        p.try_emit(&mut c, SpillItem, &[1]).unwrap();
        zones.push(c.current_zone());
    }
    assert_eq!(zones, [1; 10]);
}

struct Signals {
    rows: mpsc::Sender<u8>,
    idle: mpsc::Sender<()>,
    flush: mpsc::Sender<()>,
}
impl Processor<SpillItem> for Signals {
    fn on_batch(&mut self, _: &[SpillItem], spill: &[u8]) {
        for &value in spill {
            self.rows.send(value).unwrap();
        }
    }
    fn on_idle(&mut self) {
        let _ = self.idle.send(());
    }
    fn on_flush(&mut self) {
        let _ = self.flush.send(());
    }
}

#[test]
fn stale_cursor_after_shrink() {
    let (p, readers) = zonal_pool::<SpillItem>(
        HardwareTopology::single_global(1),
        2,
        Config::fixed(4, 4, 4),
        RoutingMode::PinnedZone(0),
    );
    let mut cfg = ElasticConfig::elastic(2);
    cfg.pin_to_zone = false;
    cfg.max_park = Duration::from_millis(1);
    cfg.idle_flush_interval = Duration::from_millis(5);
    cfg.scale_down_cooldown = Duration::from_secs(100);
    let (rows, delivered) = mpsc::channel();
    let (idle, active) = mpsc::channel();
    let (flush, retired) = mpsc::channel();
    let workers = ElasticZonePool::spawn(p.clone(), readers, cfg, |_, lane| Signals {
        rows: rows.clone(),
        idle: if lane == 1 {
            idle.clone()
        } else {
            mpsc::channel().0
        },
        flush: if lane == 1 {
            flush.clone()
        } else {
            mpsc::channel().0
        },
    });
    workers.force_active_lanes(0, 2);
    active.recv_timeout(WAIT).unwrap();
    // Spawn fresh threads until one acquires a cursor on lane 1.
    let mut cursor = (0..32)
        .find_map(|_| {
            let pool = p.clone();
            let c = thread::spawn(move || {
                let mut c = ZonalCursor::default();
                pool.emit_blocking(&mut c, SpillItem, &[1]).unwrap();
                c
            })
            .join()
            .unwrap();
            assert_eq!(delivered.recv_timeout(WAIT).unwrap(), 1);
            (c.current_lane() == 1).then_some(c)
        })
        .expect("need a cursor from lane 1");
    workers.force_active_lanes(0, 1);
    retired.recv_timeout(WAIT).unwrap();
    workers.flush_all();
    assert_eq!(p.lane_pool(0, 1).free_blocks(), 4);
    p.emit_blocking(&mut cursor, SpillItem, &[2]).unwrap();
    let before = delivered.recv_timeout(WAIT);
    workers.flush_all();
    let after = delivered.try_recv();
    workers.shutdown_all();
    assert_eq!(
        before,
        Ok(2),
        "lane={}, delivery after explicit flush: {after:?}",
        cursor.current_lane()
    );
}

struct GatedFlush {
    primary: bool,
    marked: bool,
    flushed: bool,
    entered: mpsc::Sender<()>,
    release: Option<mpsc::Receiver<()>>,
}

impl Processor<SpillItem> for GatedFlush {
    fn on_batch(&mut self, _: &[SpillItem], _: &[u8]) {
        self.marked = true;
    }
    fn on_flush(&mut self) {
        if !std::mem::take(&mut self.marked) {
            return;
        }
        if self.primary {
            self.entered.send(()).unwrap();
            self.release
                .as_ref()
                .unwrap()
                .recv_timeout(WAIT * 5)
                .unwrap();
        } else {
            self.flushed = true;
        }
    }
    fn on_idle(&mut self) {
        if std::mem::take(&mut self.flushed) {
            self.entered.send(()).unwrap();
        }
    }
}

#[test]
fn overlapping_flushes_wait_for_their_own_callbacks() {
    let (p, readers) = zonal_pool::<SpillItem>(
        HardwareTopology::single_global(1),
        2,
        Config::fixed(4, 4, 4),
        RoutingMode::PinnedZone(0),
    );
    let mut cfg = ElasticConfig::fixed(2);
    cfg.pin_to_zone = false;
    cfg.idle_flush_interval = Duration::from_millis(2);
    let (primary, entered) = mpsc::channel();
    let (secondary, acked) = mpsc::channel();
    let (release, go) = mpsc::channel();
    let mut go = Some(go);
    let workers = ElasticZonePool::spawn(p.clone(), readers, cfg, |_, lane| GatedFlush {
        primary: lane == 0,
        marked: false,
        flushed: false,
        entered: if lane == 0 {
            primary.clone()
        } else {
            secondary.clone()
        },
        release: if lane == 0 { go.take() } else { None },
    });
    let mark = || {
        for lane in 0..2 {
            p.lane_pool(0, lane)
                .try_emit(&mut Cursor::default(), SpillItem, &[1])
                .unwrap();
        }
    };
    let early = thread::scope(|scope| {
        mark();
        scope.spawn(|| workers.flush_all());
        entered.recv_timeout(WAIT).unwrap();
        acked.recv_timeout(WAIT).unwrap();
        mark();
        let (returned, observed) = mpsc::channel();
        let worker = &workers;
        scope.spawn(move || {
            worker.flush_all();
            returned.send(()).unwrap();
        });
        let _ = acked.recv_timeout(WAIT);
        release.send(()).unwrap();
        entered.recv_timeout(WAIT).unwrap();
        let early = observed.recv_timeout(Duration::from_millis(100)).is_ok();
        release.send(()).unwrap();
        if !early {
            observed.recv_timeout(WAIT).unwrap();
        }
        early
    });
    workers.shutdown_all();
    assert!(
        !early,
        "flush B returned while its primary callback was blocked"
    );
}

struct FlushCounter(Arc<AtomicUsize>);
impl Processor<SpillItem> for FlushCounter {
    fn on_batch(&mut self, _: &[SpillItem], _: &[u8]) {}
    fn on_flush(&mut self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn single_flush_callback() {
    let (p, readers) = zonal_pool::<SpillItem>(
        HardwareTopology::single_global(1),
        1,
        Config::fixed(2, 4, 4),
        RoutingMode::PinnedZone(0),
    );
    let mut cfg = ElasticConfig::fixed(1);
    cfg.pin_to_zone = false;
    let count = Arc::new(AtomicUsize::new(0));
    let workers = ElasticZonePool::spawn(p, readers, cfg, |_, _| FlushCounter(count.clone()));
    workers.flush_all();
    let calls = count.load(Ordering::Relaxed);
    workers.shutdown_all();
    assert_eq!(calls, 1);
}

#[derive(Clone, Copy)]
struct PanicRow {
    trigger_panic: bool,
}
impl SpillSized for PanicRow {}

struct PanickingElasticProc {
    panic_on_flush: Arc<AtomicBool>,
    is_target_lane: bool,
}

impl Processor<PanicRow> for PanickingElasticProc {
    fn on_batch(&mut self, items: &[PanicRow], _spill: &[u8]) {
        if self.is_target_lane && items.iter().any(|r| r.trigger_panic) {
            panic!("intentional elastic worker batch panic");
        }
    }

    fn on_flush(&mut self) {
        if self.is_target_lane && self.panic_on_flush.load(Ordering::Acquire) {
            panic!("intentional elastic worker flush panic");
        }
    }
}

#[test]
fn panicking_elastic_worker_fails_pending_flush_without_hanging() {
    // Case 1: Worker panics inside Processor::on_flush during an active try_flush_all().
    {
        let (p, readers) = zonal_pool::<PanicRow>(
            HardwareTopology::single_global(2),
            2,
            Config::fixed(4, 8, 0),
            RoutingMode::PinnedZone(0),
        );
        let mut cfg = ElasticConfig::fixed(2);
        cfg.pin_to_zone = false;
        let panic_on_flush = Arc::new(AtomicBool::new(true));
        let pof = panic_on_flush.clone();
        let workers = ElasticZonePool::spawn(p.clone(), readers, cfg, |_z, lane| {
            PanickingElasticProc {
                panic_on_flush: pof.clone(),
                is_target_lane: lane == 1,
            }
        });

        let (tx, rx) = mpsc::channel();
        let result = thread::scope(|scope| {
            let w = &workers;
            scope.spawn(move || {
                let res = w.try_flush_all();
                let _ = tx.send(res);
            });
            rx.recv_timeout(WAIT)
                .expect("try_flush_all hung instead of failing on worker panic")
        });
        assert_eq!(result, Err(TopologyError::WorkerPanicked));

        // Subsequent flushes fail immediately without hanging.
        assert_eq!(workers.try_flush_all(), Err(TopologyError::WorkerPanicked));

        // Graceful shutdown joins surviving workers and reports WorkerPanicked.
        assert!(matches!(
            workers.try_shutdown_all(),
            Err(TopologyError::WorkerPanicked)
        ));
    }

    // Case 2: Primary worker panics inside Processor::on_batch prior to try_flush_all().
    {
        let (p, readers) = zonal_pool::<PanicRow>(
            HardwareTopology::single_global(2),
            2,
            Config::fixed(4, 8, 0),
            RoutingMode::PinnedZone(0),
        );
        let mut cfg = ElasticConfig::fixed(2);
        cfg.pin_to_zone = false;
        let panic_on_flush = Arc::new(AtomicBool::new(false));
        let workers = ElasticZonePool::spawn(p.clone(), readers, cfg, |_z, lane| {
            PanickingElasticProc {
                panic_on_flush: panic_on_flush.clone(),
                is_target_lane: lane == 0,
            }
        });

        p.lane_pool(0, 0)
            .emit_blocking(&mut Cursor::default(), PanicRow { trigger_panic: true }, &[])
            .unwrap();

        let (tx, rx) = mpsc::channel();
        let res = thread::scope(|scope| {
            let w = &workers;
            scope.spawn(move || {
                let r = w.try_flush_all();
                let _ = tx.send(r);
            });
            rx.recv_timeout(WAIT)
                .expect("try_flush_all hung after on_batch panic")
        });
        assert_eq!(res, Err(TopologyError::WorkerPanicked));
        assert!(matches!(
            workers.try_shutdown_all(),
            Err(TopologyError::WorkerPanicked)
        ));
    }
}

#[test]
fn affixed_ringweave_subscriber_and_tracing_layer_on_zonal_pool() {
    reset_thread_state();
    let allowed = allowed_cpus().unwrap_or_else(|_| (0..possible_cpus()).collect());
    let _restore = AffinityRestore {
        mask: allowed.clone(),
    };

    let topo = if allowed.len() >= 2 {
        HardwareTopology::from_zones(vec![
            ZoneSpec {
                id: 0,
                cpus: vec![allowed[0]],
                numa_node: 0,
            },
            ZoneSpec {
                id: 1,
                cpus: vec![allowed[1]],
                numa_node: 0,
            },
        ])
    } else {
        HardwareTopology::single_global(possible_cpus())
    };
    let zone0_cpu = topo.zone_spec(0).cpus[0];
    let zone1_cpu = topo.zone_spec(topo.zone_count() - 1).cpus[0];

    // Part A: Zero-Registry RingweaveSubscriber via ZonalTracingSubscriber.
    {
        let (zpool, readers) = zonal_pool::<EventSlot<TracingSite>>(
            topo.clone(),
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

        let sub = ZonalTracingSubscriber::zonal(
            zpool.clone(),
            NoClock,
            DeliveryPolicy::Authoritative,
            true,
        );
        let drops = sub.drop_stats();

        let iterations = 60u64;
        tracing::subscriber::with_default(sub, || {
            let _ = pin_current_thread(&[zone0_cpu]);
            for i in 0..iterations {
                if i == iterations / 2 {
                    let _ = pin_current_thread(&[zone1_cpu]);
                }
                let req = tracing::info_span!("http_req", req_id = i, route = "orders");
                let _req_g = req.enter();
                let db = tracing::info_span!("db_query", table = "items", shard = i % 4);
                let _db_g = db.enter();
                tracing::info!(rows = 42u64, status = "ok", "query_complete");
            }
        });

        reset_thread_state();
        assert_eq!(drops.total_dropped(), 0);
        let procs = cluster.shutdown_all();
        let all_events: Vec<CapturedEvent> = procs
            .into_iter()
            .flatten()
            .flat_map(|p| p.events)
            .collect();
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
            assert!(req_opens.contains_key(&ev.related));
            assert!(ev.strings.iter().any(|s| s == "items"));
        }
        for ev in &leaf_events {
            assert!(db_opens.contains_key(&ev.related));
            assert_eq!(ev.v0, 42);
            assert!(ev.strings.iter().any(|s| s == "ok"));
        }
    }

    // Part B: Composable Registry + ZonalTracingLayer.
    {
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

        let layer =
            ZonalTracingLayer::zonal(zpool.clone(), NoClock, DeliveryPolicy::Authoritative, true);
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
        let all_events: Vec<CapturedEvent> = procs
            .into_iter()
            .flatten()
            .flat_map(|p| p.events)
            .collect();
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
}
