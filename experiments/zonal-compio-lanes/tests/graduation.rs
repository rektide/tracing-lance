//! Opt-in regression schedules for design/architecture/defects.md.
//! Run one test per process with nextest. Remove each ignore with its repair.
#![forbid(unsafe_code)]

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};
use trace_lease::{Config, Cursor, Processor, SpillSized};
use zonal_compio_lanes::{
    elastic::{ElasticConfig, ElasticZonePool},
    sys,
    topology::{HardwareTopology, RoutingMode, ZonalCursor, ZoneSpec, zonal_pool},
};

const WAIT: Duration = Duration::from_secs(1);

struct Item;
impl SpillSized for Item {
    fn spill_bytes(&self) -> usize {
        1
    }
}

#[test]
#[ignore = "Z1: spill-driven grants must resample the actual CPU"]
fn spill_rollover_after_migration() {
    let allowed = sys::get_current_thread_affinity(sys::num_logical_cpus()).unwrap();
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
    let (p, _readers) = zonal_pool::<Item>(topology, 1, Config::fixed(16, 4, 1), RoutingMode::GrantBoundaryRseq);
    let mut c = ZonalCursor::default();
    sys::pin_current_thread(&[allowed[0]]).unwrap();
    p.try_emit(&mut c, Item, &[0]).unwrap();
    assert_eq!(c.current_zone(), 0);
    sys::pin_current_thread(&[allowed[1]]).unwrap();
    let mut zones = Vec::new();
    for _ in 0..10 {
        p.try_emit(&mut c, Item, &[1]).unwrap();
        zones.push(c.current_zone());
    }
    assert_eq!(zones, [1; 10]);
}

struct Signals {
    rows: mpsc::Sender<u8>,
    idle: mpsc::Sender<()>,
    flush: mpsc::Sender<()>,
}
impl Processor<Item> for Signals {
    fn on_batch(&mut self, _: &[Item], spill: &[u8]) {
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
#[ignore = "Z2: no orphan grant on a retired lane"]
fn stale_cursor_after_shrink() {
    let (p, readers) = zonal_pool::<Item>(HardwareTopology::single_global(1), 2, Config::fixed(4, 4, 4), RoutingMode::PinnedZone(0));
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
        idle: if lane == 1 { idle.clone() } else { mpsc::channel().0 },
        flush: if lane == 1 { flush.clone() } else { mpsc::channel().0 },
    });
    workers.force_active_lanes(0, 2);
    active.recv_timeout(WAIT).unwrap();
    // Two fresh threads get consecutive TLS seeds; use the cursor on lane 1.
    let mut cursor = (0..2)
        .find_map(|_| {
            let pool = p.clone();
            let c = thread::spawn(move || {
                let mut c = ZonalCursor::default();
                pool.emit_blocking(&mut c, Item, &[1]).unwrap();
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
    p.emit_blocking(&mut cursor, Item, &[2]).unwrap();
    let before = delivered.recv_timeout(WAIT);
    workers.flush_all();
    let after = delivered.try_recv();
    workers.shutdown_all();
    assert_eq!(before, Ok(2), "lane={}, delivery after explicit flush: {after:?}", cursor.current_lane());
}

struct GatedFlush {
    primary: bool,
    marked: bool,
    flushed: bool,
    entered: mpsc::Sender<()>,
    release: Option<mpsc::Receiver<()>>,
}

impl Processor<Item> for GatedFlush {
    fn on_batch(&mut self, _: &[Item], _: &[u8]) {
        self.marked = true;
    }
    fn on_flush(&mut self) {
        // Gate once per marker, independently of duplicate on_flush calls.
        if !std::mem::take(&mut self.marked) {
            return;
        }
        if self.primary {
            self.entered.send(()).unwrap();
            self.release.as_ref().unwrap().recv_timeout(WAIT * 5).unwrap();
        } else {
            self.flushed = true;
        }
    }
    fn on_idle(&mut self) {
        // Secondary has now returned from on_flush and posted its acknowledgement.
        if std::mem::take(&mut self.flushed) {
            self.entered.send(()).unwrap();
        }
    }
}

#[test]
#[ignore = "Z3: an acknowledgement for A cannot satisfy flush B"]
fn overlapping_flushes_wait_for_their_own_callbacks() {
    let (p, readers) = zonal_pool::<Item>(HardwareTopology::single_global(1), 2, Config::fixed(4, 4, 4), RoutingMode::PinnedZone(0));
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
        entered: if lane == 0 { primary.clone() } else { secondary.clone() },
        release: if lane == 0 { go.take() } else { None },
    });
    let mark = || {
        for lane in 0..2 {
            p.lane_pool(0, lane).try_emit(&mut Cursor::default(), Item, &[1]).unwrap();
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
        // Serializing the calls is also correct; in that case B waits for A.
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
    assert!(!early, "flush B returned while its primary callback was blocked");
}

struct Counter(Arc<AtomicUsize>);
impl Processor<Item> for Counter {
    fn on_batch(&mut self, _: &[Item], _: &[u8]) {}
    fn on_flush(&mut self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
#[ignore = "Z4: one active lane should receive one flush callback per request"]
fn single_flush_callback() {
    let (p, readers) = zonal_pool::<Item>(HardwareTopology::single_global(1), 1, Config::fixed(2, 4, 4), RoutingMode::PinnedZone(0));
    let mut cfg = ElasticConfig::fixed(1);
    cfg.pin_to_zone = false;
    let count = Arc::new(AtomicUsize::new(0));
    let workers = ElasticZonePool::spawn(p, readers, cfg, |_, _| Counter(count.clone()));
    workers.flush_all();
    let calls = count.load(Ordering::Relaxed);
    workers.shutdown_all();
    assert_eq!(calls, 1);
}
