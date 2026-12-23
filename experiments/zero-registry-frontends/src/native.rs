//! Axis 4A & 4C: Native 16-byte stack-only [`WeaveSpan`], zero-`tracing`
//! direct typed emitters, and [`TapSite`] (`AtomicU8`) dormant probes.
//!
//! # Key Properties
//! - `size_of::<WeaveSpan>() == 16` (`stamp: u64` + `prev_parent: u64`): zero
//!   heap allocations, zero `tracing` dispatch, zero `dyn Visit`, zero slab or
//!   `RwLock` lookups.
//! - Direct typed emission writes `EventSlot<&'static DirectSite>` straight
//!   into `ShardedPool` / `Pool` using `RdtscClock`. Small string spills encode
//!   into a stack `[u8; 256]` buffer without touching TLS `RefCell<Vec<u8>>`.
//! - [`TapSite`] guards instrumentation sites behind a single relaxed
//!   `AtomicU8` load (~0.3 ns when dormant), short-circuiting before `RDTSC`,
//!   field capture, or TLS mutation.

use std::{
    cell::{Cell, RefCell},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU8, Ordering},
    },
};
use trace_capture::{DeliveryPolicy, DropStats};
use trace_clock_rdtsc::RdtscClock;
use trace_event::{
    Clock, DirectSite, EventSlot, Kind, ScalarTag, SpillTag, next_stamp, push_spill_field,
};
use trace_lease::{Cursor, Pool, Refusal, ShardedPool};

/// Static callsite descriptor used by [`WeaveSpan`]'s `Drop` when emitting
/// `Kind::Close` (downstream processors join `Close.related == Open.stamp`).
pub static WEAVE_CLOSE_SITE: DirectSite = DirectSite {
    target: "ringweave::native",
    name: "span_close",
    level: 2,
    fields: &[],
};

/// Axis 4C: Direct callsite paired with a 1-byte relaxed enablement bitmask
/// (e.g. bit 0 = metrics, bit 1 = flight-recorder, bit 2 = Arrow/Lance,
/// bit 3 = OTLP).
#[derive(Debug)]
pub struct TapSite {
    pub site: DirectSite,
    pub enabled_mask: AtomicU8,
}

impl TapSite {
    pub const fn new(
        target: &'static str,
        name: &'static str,
        level: u8,
        fields: &'static [&'static str],
        initial_mask: u8,
    ) -> Self {
        Self {
            site: DirectSite {
                target,
                name,
                level,
                fields,
            },
            enabled_mask: AtomicU8::new(initial_mask),
        }
    }

    #[inline(always)]
    pub fn is_enabled(&self) -> bool {
        self.enabled_mask.load(Ordering::Relaxed) != 0
    }

    #[inline]
    pub fn mask(&self) -> u8 {
        self.enabled_mask.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn set_mask(&self, mask: u8) {
        self.enabled_mask.store(mask, Ordering::Relaxed);
    }

    #[inline]
    pub fn enable_bits(&self, bits: u8) {
        self.enabled_mask.fetch_or(bits, Ordering::Relaxed);
    }

    #[inline]
    pub fn disable_bits(&self, bits: u8) {
        self.enabled_mask.fetch_and(!bits, Ordering::Relaxed);
    }
}

#[inline]
fn record_drop(stats: &DropStats, reason: Refusal) {
    match reason {
        Refusal::NoGrant => {
            stats.no_grant.fetch_add(1, Ordering::Relaxed);
        }
        Refusal::Busy => {
            stats.busy.fetch_add(1, Ordering::Relaxed);
        }
        Refusal::SpillTooLarge => {
            stats.spill_too_large.fetch_add(1, Ordering::Relaxed);
        }
        Refusal::Closed | Refusal::WrongRun => {
            stats.closed.fetch_add(1, Ordering::Relaxed);
        }
    }
}

enum DirectTargetPool {
    Single(Arc<Pool<EventSlot<&'static DirectSite>>>),
    Sharded(Arc<ShardedPool<EventSlot<&'static DirectSite>>>),
}

impl DirectTargetPool {
    #[inline]
    fn select(&self) -> &Arc<Pool<EventSlot<&'static DirectSite>>> {
        match self {
            Self::Single(p) => p,
            Self::Sharded(s) => s.current_thread_shard(),
        }
    }
}

/// Sink configuration bound globally via [`set_global_direct`] or per-thread
/// via [`with_local_direct`].
pub struct DirectSink {
    target: DirectTargetPool,
    clock: RdtscClock,
    policy: DeliveryPolicy,
    drops: Arc<DropStats>,
}

impl DirectSink {
    pub fn single(
        pool: Arc<Pool<EventSlot<&'static DirectSite>>>,
        clock: RdtscClock,
        policy: DeliveryPolicy,
    ) -> Self {
        Self {
            target: DirectTargetPool::Single(pool),
            clock,
            policy,
            drops: Arc::new(DropStats::default()),
        }
    }

    pub fn sharded(
        pool: Arc<ShardedPool<EventSlot<&'static DirectSite>>>,
        clock: RdtscClock,
        policy: DeliveryPolicy,
    ) -> Self {
        Self {
            target: DirectTargetPool::Sharded(pool),
            clock,
            policy,
            drops: Arc::new(DropStats::default()),
        }
    }

    pub fn drop_stats(&self) -> Arc<DropStats> {
        self.drops.clone()
    }

    #[inline]
    pub fn push_slot(&self, slot: EventSlot<&'static DirectSite>, spill: &[u8]) {
        let pool = self.target.select();
        WEAVE_CURSOR.with_borrow_mut(|cursor| {
            let res = match self.policy {
                DeliveryPolicy::Observability => pool.try_emit(cursor, slot, spill),
                DeliveryPolicy::Authoritative => pool.emit_blocking(cursor, slot, spill),
            };
            if let Err(reason) = res {
                if reason == Refusal::WrongRun {
                    *cursor = Cursor::default();
                    let retry = match self.policy {
                        DeliveryPolicy::Observability => pool.try_emit(cursor, slot, spill),
                        DeliveryPolicy::Authoritative => pool.emit_blocking(cursor, slot, spill),
                    };
                    if let Err(r2) = retry {
                        record_drop(&self.drops, r2);
                    }
                } else {
                    record_drop(&self.drops, reason);
                }
            }
        });
    }
}

static GLOBAL_DIRECT: OnceLock<DirectSink> = OnceLock::new();

thread_local! {
    static WEAVE_CURRENT_PARENT: Cell<u64> = const { Cell::new(0) };
    static WEAVE_CURSOR: RefCell<Cursor> = RefCell::default();
    static WEAVE_SPILL_SCRATCH: RefCell<Vec<u8>> = RefCell::new(Vec::with_capacity(512));
    static THREAD_DIRECT: RefCell<Option<Arc<DirectSink>>> = const { RefCell::new(None) };
}

/// Install a process-global [`DirectSink`] for zero-overhead dispatch
/// (single static check, zero `Arc` refcount traffic).
pub fn set_global_direct(sink: DirectSink) -> Result<(), &'static str> {
    GLOBAL_DIRECT
        .set(sink)
        .map_err(|_| "global DirectSink is already initialized")
}

/// Bind a thread-local [`DirectSink`] for the duration of `f` (ideal for
/// isolated parallel unit tests when no global sink is installed).
pub fn with_local_direct<R>(sink: Arc<DirectSink>, f: impl FnOnce() -> R) -> R {
    struct RestoreGuard {
        prev: Option<Arc<DirectSink>>,
        prev_parent: u64,
    }
    impl Drop for RestoreGuard {
        fn drop(&mut self) {
            THREAD_DIRECT.with_borrow_mut(|slot| *slot = self.prev.take());
            WEAVE_CURRENT_PARENT.with(|c| c.set(self.prev_parent));
            WEAVE_CURSOR.take();
        }
    }

    let prev = THREAD_DIRECT.with_borrow_mut(|slot| slot.replace(sink));
    let prev_parent = WEAVE_CURRENT_PARENT.with(|c| c.replace(0));
    WEAVE_CURSOR.take();
    let _guard = RestoreGuard { prev, prev_parent };
    f()
}

/// Reset the current thread's native cursor and active parent stamp.
pub fn reset_thread_state() {
    WEAVE_CURSOR.take();
    WEAVE_CURRENT_PARENT.with(|c| c.set(0));
}

/// Return the currently active [`WeaveSpan`] stamp on this thread (`0` if none).
#[inline]
pub fn current_parent() -> u64 {
    WEAVE_CURRENT_PARENT.with(Cell::get)
}

#[inline]
fn with_active_sink(f: impl FnOnce(&DirectSink)) {
    if let Some(global) = GLOBAL_DIRECT.get() {
        f(global);
    } else {
        THREAD_DIRECT.with_borrow(|slot| {
            if let Some(local) = slot.as_ref() {
                f(local);
            }
        });
    }
}

/// Axis 4A: 16-byte stack-only span handle.
///
/// Automatically attaches its `stamp` as the thread-local current parent on
/// construction and emits `Kind::Close` while restoring `prev_parent` on
/// `Drop`. When created from a dormant [`TapSite`], `stamp == 0` and `Drop`
/// is a single predicted branch with zero ring or TLS traffic.
#[derive(Debug)]
pub struct WeaveSpan {
    stamp: u64,
    prev_parent: u64,
}

const _: () = assert!(size_of::<WeaveSpan>() == 16);

impl WeaveSpan {
    /// Construct a disabled no-op span token (`Drop` does nothing).
    #[inline(always)]
    pub const fn disabled() -> Self {
        Self {
            stamp: 0,
            prev_parent: 0,
        }
    }

    #[inline(always)]
    pub const fn stamp(&self) -> u64 {
        self.stamp
    }

    #[inline(always)]
    pub const fn prev_parent(&self) -> u64 {
        self.prev_parent
    }

    #[inline(always)]
    pub const fn is_disabled(&self) -> bool {
        self.stamp == 0
    }

    /// Open a 0-field native span.
    #[inline]
    pub fn open_0(site: &'static DirectSite) -> Self {
        let stamp = next_stamp();
        let prev_parent = WEAVE_CURRENT_PARENT.with(|c| c.replace(stamp));
        with_active_sink(|sink| {
            let slot = EventSlot {
                site,
                timestamp: sink.clock.now(),
                stamp,
                related: prev_parent,
                v0: 0,
                v1: 0,
                spill_bytes: 0,
                spill_fields: 0,
                kind: Kind::Open,
                idx0: 0,
                tag0: ScalarTag::Empty,
                idx1: 0,
                tag1: ScalarTag::Empty,
                count: 0,
                _pad: [0; 7],
            };
            sink.push_slot(slot, &[]);
        });
        Self { stamp, prev_parent }
    }

    /// Open a 2-scalar native span with zero allocations and zero spill.
    #[inline]
    pub fn open_2(
        site: &'static DirectSite,
        (idx0, tag0, v0): (u8, ScalarTag, u64),
        (idx1, tag1, v1): (u8, ScalarTag, u64),
    ) -> Self {
        let stamp = next_stamp();
        let prev_parent = WEAVE_CURRENT_PARENT.with(|c| c.replace(stamp));
        with_active_sink(|sink| {
            let slot = EventSlot {
                site,
                timestamp: sink.clock.now(),
                stamp,
                related: prev_parent,
                v0,
                v1,
                spill_bytes: 0,
                spill_fields: 0,
                kind: Kind::Open,
                idx0,
                tag0,
                idx1,
                tag1,
                count: 2,
                _pad: [0; 7],
            };
            sink.push_slot(slot, &[]);
        });
        Self { stamp, prev_parent }
    }

    /// Open a span carrying one UTF-8 string spill field and one `u64` scalar
    /// field (e.g. `open(route = "/v1/pay", status = 200)`).
    #[inline]
    pub fn open_str_u64(
        site: &'static DirectSite,
        (str_idx, str_val): (u8, &str),
        (u64_idx, u64_val): (u8, u64),
    ) -> Self {
        let stamp = next_stamp();
        let prev_parent = WEAVE_CURRENT_PARENT.with(|c| c.replace(stamp));
        with_active_sink(|sink| {
            let timestamp = sink.clock.now();
            let mut stack = StackSpill::new();
            if stack.push_utf8(str_idx, str_val) {
                let spill = stack.as_slice();
                let slot = EventSlot {
                    site,
                    timestamp,
                    stamp,
                    related: prev_parent,
                    v0: u64_val,
                    v1: 0,
                    spill_bytes: spill.len() as u16,
                    spill_fields: 1,
                    kind: Kind::Open,
                    idx0: u64_idx,
                    tag0: ScalarTag::U64,
                    idx1: 0,
                    tag1: ScalarTag::Empty,
                    count: 1,
                    _pad: [0; 7],
                };
                sink.push_slot(slot, spill);
            } else {
                emit_str_u64_heap_spill(
                    sink,
                    site,
                    Kind::Open,
                    timestamp,
                    stamp,
                    prev_parent,
                    (str_idx, str_val),
                    (u64_idx, u64_val),
                );
            }
        });
        Self { stamp, prev_parent }
    }

    /// Axis 4C: Open a 2-scalar span gated behind a [`TapSite`] relaxed mask.
    /// When dormant, returns [`WeaveSpan::disabled`] without calling `RDTSC`
    /// or mutating TLS parent state.
    #[inline(always)]
    pub fn open_tap_2(
        tap: &'static TapSite,
        f0: (u8, ScalarTag, u64),
        f1: (u8, ScalarTag, u64),
    ) -> Self {
        if !tap.is_enabled() {
            return Self::disabled();
        }
        Self::open_2(&tap.site, f0, f1)
    }
}

impl Drop for WeaveSpan {
    #[inline]
    fn drop(&mut self) {
        if self.stamp == 0 {
            return;
        }
        WEAVE_CURRENT_PARENT.with(|c| c.set(self.prev_parent));
        let related = self.stamp;
        with_active_sink(|sink| {
            let slot = EventSlot {
                site: &WEAVE_CLOSE_SITE,
                timestamp: sink.clock.now(),
                stamp: next_stamp(),
                related,
                v0: 0,
                v1: 0,
                spill_bytes: 0,
                spill_fields: 0,
                kind: Kind::Close,
                idx0: 0,
                tag0: ScalarTag::Empty,
                idx1: 0,
                tag1: ScalarTag::Empty,
                count: 0,
                _pad: [0; 7],
            };
            sink.push_slot(slot, &[]);
        });
    }
}

/// Emit a 2-scalar native `Kind::Event` parented to [`current_parent`].
#[inline]
pub fn emit_event_2(
    site: &'static DirectSite,
    (idx0, tag0, v0): (u8, ScalarTag, u64),
    (idx1, tag1, v1): (u8, ScalarTag, u64),
) {
    let parent = WEAVE_CURRENT_PARENT.with(Cell::get);
    with_active_sink(|sink| {
        let slot = EventSlot {
            site,
            timestamp: sink.clock.now(),
            stamp: next_stamp(),
            related: parent,
            v0,
            v1,
            spill_bytes: 0,
            spill_fields: 0,
            kind: Kind::Event,
            idx0,
            tag0,
            idx1,
            tag1,
            count: 2,
            _pad: [0; 7],
        };
        sink.push_slot(slot, &[]);
    });
}

/// Emit a native `Kind::Event` carrying two UTF-8 string spill fields
/// (e.g. `event(user = "u_12345", msg = "ok")`), parented to [`current_parent`].
#[inline]
pub fn emit_event_str2(
    site: &'static DirectSite,
    (idx0, s0): (u8, &str),
    (idx1, s1): (u8, &str),
) {
    let parent = WEAVE_CURRENT_PARENT.with(Cell::get);
    with_active_sink(|sink| {
        let timestamp = sink.clock.now();
        let stamp = next_stamp();
        let mut stack = StackSpill::new();
        if stack.push_utf8(idx0, s0) && stack.push_utf8(idx1, s1) {
            let spill = stack.as_slice();
            let slot = EventSlot {
                site,
                timestamp,
                stamp,
                related: parent,
                v0: 0,
                v1: 0,
                spill_bytes: spill.len() as u16,
                spill_fields: 2,
                kind: Kind::Event,
                idx0: 0,
                tag0: ScalarTag::Empty,
                idx1: 0,
                tag1: ScalarTag::Empty,
                count: 0,
                _pad: [0; 7],
            };
            sink.push_slot(slot, spill);
        } else {
            emit_str2_heap_spill(sink, site, timestamp, stamp, parent, (idx0, s0), (idx1, s1));
        }
    });
}

/// Axis 4C: Emit a 2-scalar event gated behind a [`TapSite`] relaxed `AtomicU8`
/// load. When dormant, returns immediately without touching `RDTSC`, TLS, or
/// the pool.
#[inline(always)]
pub fn tap_event_2(
    tap: &'static TapSite,
    f0: (u8, ScalarTag, u64),
    f1: (u8, ScalarTag, u64),
) {
    if !tap.is_enabled() {
        return;
    }
    emit_event_2(&tap.site, f0, f1);
}

/// Axis 4C: Lazy-argument dormant probe — skips even evaluating `build_fields`
/// when the [`TapSite`] is disabled.
#[inline(always)]
pub fn tap_event_2_lazy(
    tap: &'static TapSite,
    build_fields: impl FnOnce() -> ((u8, ScalarTag, u64), (u8, ScalarTag, u64)),
) {
    if !tap.is_enabled() {
        return;
    }
    let (f0, f1) = build_fields();
    emit_event_2(&tap.site, f0, f1);
}

const STACK_SPILL_CAP: usize = 256;

struct StackSpill {
    buf: [u8; STACK_SPILL_CAP],
    len: usize,
}

impl StackSpill {
    #[inline]
    fn new() -> Self {
        Self {
            buf: [0; STACK_SPILL_CAP],
            len: 0,
        }
    }

    #[inline]
    fn push_utf8(&mut self, field_idx: u8, value: &str) -> bool {
        let bytes = value.as_bytes();
        let need = 4 + bytes.len();
        if self.len + need > STACK_SPILL_CAP {
            return false;
        }
        let len16 = bytes.len() as u16;
        let le = len16.to_le_bytes();
        let off = self.len;
        self.buf[off] = field_idx;
        self.buf[off + 1] = SpillTag::Utf8 as u8;
        self.buf[off + 2] = le[0];
        self.buf[off + 3] = le[1];
        self.buf[off + 4..off + need].copy_from_slice(bytes);
        self.len = off + need;
        true
    }

    #[inline]
    fn as_slice(&self) -> &[u8] {
        &self.buf[..self.len]
    }
}

#[cold]
#[allow(clippy::too_many_arguments)]
fn emit_str_u64_heap_spill(
    sink: &DirectSink,
    site: &'static DirectSite,
    kind: Kind,
    timestamp: u64,
    stamp: u64,
    related: u64,
    (str_idx, str_val): (u8, &str),
    (u64_idx, u64_val): (u8, u64),
) {
    WEAVE_SPILL_SCRATCH.with_borrow_mut(|buf| {
        buf.clear();
        let ok = push_spill_field(buf, str_idx, SpillTag::Utf8, str_val.as_bytes());
        let slot = EventSlot {
            site,
            timestamp,
            stamp,
            related,
            v0: u64_val,
            v1: 0,
            spill_bytes: buf.len() as u16,
            spill_fields: u8::from(ok),
            kind,
            idx0: u64_idx,
            tag0: ScalarTag::U64,
            idx1: 0,
            tag1: ScalarTag::Empty,
            count: 1,
            _pad: [0; 7],
        };
        sink.push_slot(slot, buf.as_slice());
    });
}

#[cold]
fn emit_str2_heap_spill(
    sink: &DirectSink,
    site: &'static DirectSite,
    timestamp: u64,
    stamp: u64,
    related: u64,
    (idx0, s0): (u8, &str),
    (idx1, s1): (u8, &str),
) {
    WEAVE_SPILL_SCRATCH.with_borrow_mut(|buf| {
        buf.clear();
        let mut fields = 0u8;
        if push_spill_field(buf, idx0, SpillTag::Utf8, s0.as_bytes()) {
            fields += 1;
        }
        if push_spill_field(buf, idx1, SpillTag::Utf8, s1.as_bytes()) {
            fields += 1;
        }
        let slot = EventSlot {
            site,
            timestamp,
            stamp,
            related,
            v0: 0,
            v1: 0,
            spill_bytes: buf.len() as u16,
            spill_fields: fields,
            kind: Kind::Event,
            idx0: 0,
            tag0: ScalarTag::Empty,
            idx1: 0,
            tag1: ScalarTag::Empty,
            count: 0,
            _pad: [0; 7],
        };
        sink.push_slot(slot, buf.as_slice());
    });
}
