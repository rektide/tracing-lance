//! Zero-schema, zero-alloc `tracing_subscriber::Layer` front-end feeding
//! `EventSlot<TracingSite>` + paired `rtrb<u8>` spill slices into a single
//! [`Pool`] or multi-shard [`ShardedPool`].
//!
//! Capture time does ZERO key matching, ZERO metadata copying, and ZERO heap
//! allocations for strings/bytes: everything defers behind `&'static Metadata`.

use std::{
    cell::{Cell, RefCell},
    fmt::{self, Write},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use trace_event::{
    Clock, EventSlot, Kind, ScalarTag, SiteDescriptor, SpillTag, next_stamp, push_spill_field,
};
use trace_lease::{Cursor, Pool, Refusal, ShardedPool};
use tracing::{
    Event, Level, Metadata, Subscriber,
    callsite::{DefaultCallsite, Identifier},
    field::{Field, FieldSet, Visit},
    metadata::Kind as MetaKind,
    span::{Attributes, Id, Record},
};
use tracing_subscriber::{
    Layer,
    layer::Context,
    registry::{LookupSpan, SpanRef},
};

/// 8-byte `Copy` wrapper around `&'static tracing::Metadata<'static>` implementing
/// [`SiteDescriptor`] so every downstream processor works uniformly over both
/// `tracing` and direct non-`tracing` emitters.
#[repr(transparent)]
#[derive(Clone, Copy, Debug)]
pub struct TracingSite(pub &'static Metadata<'static>);

const _: () = assert!(size_of::<EventSlot<TracingSite>>() == 64);

// Static metadata for `Layer::on_follows_from(span, follows)` links emitted as
// `Kind::Record` with `related = span_key` and inline `v0 = follows_key`.
static FOLLOWS_FROM_CALLSITE: DefaultCallsite = DefaultCallsite::new(&FOLLOWS_FROM_META);
static FOLLOWS_FROM_META: Metadata<'static> = Metadata::new(
    "follows_from",
    "trace_capture",
    Level::INFO,
    Some(file!()),
    Some(line!()),
    Some(module_path!()),
    FieldSet::new(&["follows_from"], Identifier(&FOLLOWS_FROM_CALLSITE)),
    MetaKind::SPAN,
);

/// Static metadata emitted by [`Layer::on_follows_from`].
#[inline]
pub fn follows_from_metadata() -> &'static Metadata<'static> {
    &FOLLOWS_FROM_META
}

impl SiteDescriptor for TracingSite {
    #[inline]
    fn ptr_key(self) -> usize {
        std::ptr::from_ref(self.0) as usize
    }

    #[inline]
    fn target_name(self) -> (&'static str, &'static str) {
        (self.0.target(), self.0.name())
    }

    #[inline]
    fn level_u8(self) -> u8 {
        match *self.0.level() {
            Level::TRACE => 0,
            Level::DEBUG => 1,
            Level::INFO => 2,
            Level::WARN => 3,
            Level::ERROR => 4,
        }
    }

    fn for_each_field(self, mut f: impl FnMut(usize, &'static str)) {
        for field in self.0.fields() {
            f(field.index(), field.name());
        }
    }

    #[inline]
    fn source_location(self) -> (Option<&'static str>, Option<u32>) {
        (self.0.file(), self.0.line())
    }
}

/// Delivery policy controlling what happens if the pool hits `max_blocks` saturation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeliveryPolicy {
    /// Non-blocking observability: shed on saturation and increment drop counters.
    Observability,
    /// Authoritative event sourcing: block on credit wakeup until admitted or closed.
    Authoritative,
}

#[derive(Default, Debug)]
pub struct DropStats {
    pub no_grant: AtomicU64,
    pub busy: AtomicU64,
    pub spill_too_large: AtomicU64,
    pub closed: AtomicU64,
}

impl DropStats {
    #[inline]
    fn record(&self, reason: Refusal) {
        match reason {
            Refusal::NoGrant => {
                self.no_grant.fetch_add(1, Ordering::Relaxed);
            }
            Refusal::Busy => {
                self.busy.fetch_add(1, Ordering::Relaxed);
            }
            Refusal::SpillTooLarge => {
                self.spill_too_large.fetch_add(1, Ordering::Relaxed);
            }
            Refusal::Closed | Refusal::WrongRun => {
                self.closed.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    pub fn total_dropped(&self) -> u64 {
        self.no_grant.load(Ordering::Relaxed)
            + self.busy.load(Ordering::Relaxed)
            + self.spill_too_large.load(Ordering::Relaxed)
            + self.closed.load(Ordering::Relaxed)
    }
}

enum TargetPool {
    Single(Arc<Pool<EventSlot<TracingSite>>>),
    Sharded(Arc<ShardedPool<EventSlot<TracingSite>>>),
}

impl TargetPool {
    #[inline]
    fn select(&self) -> &Arc<Pool<EventSlot<TracingSite>>> {
        match self {
            Self::Single(p) => p,
            Self::Sharded(s) => s.current_thread_shard(),
        }
    }
}

thread_local! {
    static ACTIVE: Cell<bool> = const { Cell::new(false) };
    static SPILL_SCRATCH: RefCell<Vec<u8>> = RefCell::new(Vec::with_capacity(512));
    static TLS_CURSOR: RefCell<Cursor> = RefCell::default();
}

/// Reset the current thread's cached TLS [`Cursor`] (useful in tests when
/// switching between pools on the same OS thread).
pub fn reset_thread_cursor() {
    TLS_CURSOR.take();
}

#[derive(Clone, Copy)]
struct Tracked {
    key: u64,
}

fn tracked<'a, S: LookupSpan<'a>>(span: &SpanRef<'a, S>) -> Option<Tracked> {
    span.extensions().get::<Tracked>().copied()
}

struct Guard;
impl Guard {
    #[inline]
    fn enter() -> Option<Self> {
        if ACTIVE.with(|f| f.replace(true)) {
            return None;
        }
        Some(Self)
    }
}
impl Drop for Guard {
    #[inline]
    fn drop(&mut self) {
        ACTIVE.with(|f| f.set(false));
    }
}

/// Zero-alloc `tracing_subscriber::Layer` feeding leased `rtrb` pools.
pub struct TracingLayer<C> {
    target: TargetPool,
    clock: C,
    policy: DeliveryPolicy,
    render_debug: bool,
    drops: Arc<DropStats>,
}

impl<C: Clock> TracingLayer<C> {
    pub fn single(
        pool: Arc<Pool<EventSlot<TracingSite>>>,
        clock: C,
        policy: DeliveryPolicy,
        render_debug: bool,
    ) -> Self {
        Self {
            target: TargetPool::Single(pool),
            clock,
            policy,
            render_debug,
            drops: Arc::new(DropStats::default()),
        }
    }

    pub fn sharded(
        pool: Arc<ShardedPool<EventSlot<TracingSite>>>,
        clock: C,
        policy: DeliveryPolicy,
        render_debug: bool,
    ) -> Self {
        Self {
            target: TargetPool::Sharded(pool),
            clock,
            policy,
            render_debug,
            drops: Arc::new(DropStats::default()),
        }
    }

    pub fn drop_stats(&self) -> Arc<DropStats> {
        self.drops.clone()
    }

    #[inline]
    fn push_slot(&self, slot: EventSlot<TracingSite>, spill: &[u8]) {
        let pool = self.target.select();
        TLS_CURSOR.with_borrow_mut(|cursor| {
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
                        self.drops.record(r2);
                    }
                } else {
                    self.drops.record(reason);
                }
            }
        });
    }

    #[inline]
    fn emit(
        &self,
        site: &'static Metadata<'static>,
        kind: Kind,
        stamp: u64,
        related: u64,
        record: impl FnOnce(&mut dyn Visit),
    ) {
        let timestamp = self.clock.now();
        SPILL_SCRATCH.with_borrow_mut(|spill_buf| {
            spill_buf.clear();
            let mut slot = EventSlot {
                site: TracingSite(site),
                timestamp,
                stamp,
                related,
                v0: 0,
                v1: 0,
                spill_bytes: 0,
                spill_fields: 0,
                kind,
                idx0: 0,
                tag0: ScalarTag::Empty,
                idx1: 0,
                tag1: ScalarTag::Empty,
                count: 0,
                _pad: [0; 7],
            };
            record(&mut SpillVisitor {
                slot: &mut slot,
                spill: spill_buf,
                render_debug: self.render_debug,
            });
            slot.spill_bytes = spill_buf.len() as u16;
            if kind == Kind::Record && slot.count == 0 && slot.spill_fields == 0 {
                return;
            }
            self.push_slot(slot, spill_buf.as_slice());
        });
    }

    #[inline]
    fn transition<S: Subscriber + for<'a> LookupSpan<'a>>(
        &self,
        id: &Id,
        ctx: Context<'_, S>,
        kind: Kind,
        record: impl FnOnce(&mut dyn Visit),
    ) {
        let _guard = Guard::enter();
        if _guard.is_none() && kind != Kind::Close {
            return;
        }
        let Some(span) = ctx.span(id) else { return };
        if let Some(t) = tracked(&span) {
            let stamp = next_stamp();
            self.emit(span.metadata(), kind, stamp, t.key, record);
        }
    }
}

impl<S, C> Layer<S> for TracingLayer<C>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    C: Clock,
{
    #[inline]
    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let Some(_guard) = Guard::enter() else { return };
        let stamp = next_stamp();
        let parent = ctx
            .event_span(event)
            .and_then(|s| tracked(&s))
            .map_or(0, |t| t.key);
        self.emit(event.metadata(), Kind::Event, stamp, parent, |v| {
            event.record(v)
        });
    }

    #[inline]
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let Some(_guard) = Guard::enter() else { return };
        let key = next_stamp();
        let Some(span) = ctx.span(id) else { return };
        let parent = span
            .parent()
            .and_then(|s| tracked(&s))
            .map_or(0, |s| s.key);
        span.extensions_mut().insert(Tracked { key });
        self.emit(attrs.metadata(), Kind::Open, key, parent, |v| {
            attrs.record(v)
        });
    }

    #[inline]
    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, S>) {
        self.transition(id, ctx, Kind::Record, |v| values.record(v));
    }

    #[inline]
    fn on_follows_from(&self, span: &Id, follows: &Id, ctx: Context<'_, S>) {
        let Some(_guard) = Guard::enter() else { return };
        let Some(span_key) = ctx.span(span).and_then(|s| tracked(&s)).map(|t| t.key) else {
            return;
        };
        let Some(follows_key) = ctx.span(follows).and_then(|s| tracked(&s)).map(|t| t.key) else {
            return;
        };
        let slot = EventSlot {
            site: TracingSite(&FOLLOWS_FROM_META),
            timestamp: self.clock.now(),
            stamp: next_stamp(),
            related: span_key,
            v0: follows_key,
            v1: 0,
            spill_bytes: 0,
            spill_fields: 0,
            kind: Kind::Record,
            idx0: 0,
            tag0: ScalarTag::U64,
            idx1: 0,
            tag1: ScalarTag::Empty,
            count: 1,
            _pad: [0; 7],
        };
        self.push_slot(slot, &[]);
    }

    #[inline]
    fn on_enter(&self, id: &Id, ctx: Context<'_, S>) {
        self.transition(id, ctx, Kind::Enter, |_| {});
    }

    #[inline]
    fn on_exit(&self, id: &Id, ctx: Context<'_, S>) {
        self.transition(id, ctx, Kind::Exit, |_| {});
    }

    #[inline]
    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        self.transition(&id, ctx, Kind::Close, |_| {});
    }
}

struct SpillVisitor<'a> {
    slot: &'a mut EventSlot<TracingSite>,
    spill: &'a mut Vec<u8>,
    render_debug: bool,
}

impl SpillVisitor<'_> {
    #[inline]
    fn put_scalar(&mut self, f: &Field, tag: ScalarTag, spill_tag: SpillTag, bits: u64) {
        let fidx = f.index();
        if fidx >= 255 {
            return;
        }
        match self.slot.count {
            0 => {
                self.slot.idx0 = fidx as u8;
                self.slot.tag0 = tag;
                self.slot.v0 = bits;
                self.slot.count = 1;
            }
            1 => {
                self.slot.idx1 = fidx as u8;
                self.slot.tag1 = tag;
                self.slot.v1 = bits;
                self.slot.count = 2;
            }
            _ => {
                if push_spill_field(self.spill, fidx as u8, spill_tag, &bits.to_le_bytes()) {
                    self.slot.spill_fields = self.slot.spill_fields.saturating_add(1);
                }
            }
        }
    }
}

impl Visit for SpillVisitor<'_> {
    #[inline]
    fn record_u64(&mut self, f: &Field, value: u64) {
        self.put_scalar(f, ScalarTag::U64, SpillTag::U64, value);
    }
    #[inline]
    fn record_i64(&mut self, f: &Field, value: i64) {
        self.put_scalar(f, ScalarTag::I64, SpillTag::I64, value as u64);
    }
    #[inline]
    fn record_f64(&mut self, f: &Field, value: f64) {
        self.put_scalar(f, ScalarTag::F64, SpillTag::F64, value.to_bits());
    }
    #[inline]
    fn record_bool(&mut self, f: &Field, value: bool) {
        self.put_scalar(f, ScalarTag::Bool, SpillTag::Bool, u64::from(value));
    }
    #[inline]
    fn record_str(&mut self, f: &Field, value: &str) {
        if f.index() < 255
            && push_spill_field(self.spill, f.index() as u8, SpillTag::Utf8, value.as_bytes())
        {
            self.slot.spill_fields = self.slot.spill_fields.saturating_add(1);
        }
    }
    #[inline]
    fn record_bytes(&mut self, f: &Field, value: &[u8]) {
        if f.index() < 255
            && push_spill_field(self.spill, f.index() as u8, SpillTag::Bytes, value)
        {
            self.slot.spill_fields = self.slot.spill_fields.saturating_add(1);
        }
    }
    fn record_debug(&mut self, f: &Field, value: &dyn fmt::Debug) {
        if !self.render_debug || f.index() >= 255 {
            return;
        }
        let start = self.spill.len();
        self.spill
            .extend_from_slice(&[f.index() as u8, SpillTag::Utf8 as u8, 0, 0]);
        let payload_start = self.spill.len();
        let mut w = VecFmt(self.spill);
        if write!(&mut w, "{value:?}").is_ok() {
            let len = self.spill.len() - payload_start;
            if let Ok(len16) = u16::try_from(len)
                && self.spill.len() <= usize::from(u16::MAX)
            {
                let le = len16.to_le_bytes();
                self.spill[start + 2] = le[0];
                self.spill[start + 3] = le[1];
                self.slot.spill_fields = self.slot.spill_fields.saturating_add(1);
                return;
            }
        }
        self.spill.truncate(start);
    }
}

struct VecFmt<'a>(&'a mut Vec<u8>);
impl Write for VecFmt<'_> {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        self.0.extend_from_slice(s.as_bytes());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use trace_event::NoClock;
    use trace_lease::{Config, Processor, pool};
    use tracing_subscriber::prelude::*;

    struct CollectSlots(Vec<EventSlot<TracingSite>>);
    impl Processor<EventSlot<TracingSite>> for CollectSlots {
        fn on_batch(&mut self, items: &[EventSlot<TracingSite>], _spill_bytes: &[u8]) {
            self.0.extend_from_slice(items);
        }
    }

    #[test]
    fn on_follows_from_emits_inline_u64_record() {
        let (p, mut reader) = pool(Config::fixed(2, 16, 256));
        let layer = TracingLayer::single(p, NoClock, DeliveryPolicy::Authoritative, false);
        let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));

        reset_thread_cursor();
        tracing::dispatcher::with_default(&dispatch, || {
            let req_a = tracing::info_span!(parent: None, "req_a");
            let req_b = tracing::info_span!(parent: None, "req_b");
            req_b.follows_from(&req_a);
            drop(req_b);
            drop(req_a);
        });
        reset_thread_cursor();

        let mut collector = CollectSlots(Vec::new());
        while !reader.try_seal() {
            reader.sweep_active(16, true, &mut collector);
        }
        while reader.sweep_active(16, true, &mut collector) > 0 {}

        let req_a_stamp = collector
            .0
            .iter()
            .find(|s| s.kind == Kind::Open && s.site.target_name().1 == "req_a")
            .expect("req_a Open emitted")
            .stamp;
        let req_b_stamp = collector
            .0
            .iter()
            .find(|s| s.kind == Kind::Open && s.site.target_name().1 == "req_b")
            .expect("req_b Open emitted")
            .stamp;

        let ff = collector
            .0
            .iter()
            .find(|s| s.site.ptr_key() == TracingSite(follows_from_metadata()).ptr_key())
            .expect("follows_from Record emitted");

        assert_eq!(ff.kind, Kind::Record);
        assert_eq!(ff.related, req_b_stamp);
        assert_eq!(ff.count, 1);
        assert_eq!(ff.idx0, 0);
        assert_eq!(ff.tag0, ScalarTag::U64);
        assert_eq!(ff.v0, req_a_stamp);
        assert_eq!(ff.spill_bytes, 0);
        assert_eq!(ff.spill_fields, 0);
        assert_eq!(ff.site.target_name(), ("trace_capture", "follows_from"));
        assert_eq!(ff.site.level_u8(), 2);
    }
}
