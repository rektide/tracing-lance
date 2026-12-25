//! Zero-schema, zero-alloc `tracing` front-ends feeding `EventSlot<TracingSite>`
//! and paired `rtrb<u8>` spill slices into any [`EmitSink`] backend (by default
//! [`PoolSink`], covering single [`Pool`] and multi-shard [`ShardedPool`]).
//!
//! Two front-ends share one emission/spill core:
//! - [`TracingLayer`]: `tracing_subscriber::Layer` for `Registry` composition.
//! - [`RingweaveSubscriber`]: direct zero-`Registry` `tracing::Subscriber`
//!   encoding `next_stamp()` into `tracing::Id` with zero heap allocations on
//!   the hot path.
//!
//! Capture time does ZERO key matching, ZERO metadata copying, and ZERO heap
//! allocations for strings/bytes: everything defers behind `&'static Metadata`.

pub mod subscriber;
pub use subscriber::RingweaveSubscriber;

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

// Static metadata for `Layer::on_follows_from` / `Subscriber::record_follows_from`
// links emitted as `Kind::Record` with `related = span_key` and inline
// `v0 = follows_key`.
static FOLLOWS_FROM_CALLSITE: DefaultCallsite = DefaultCallsite::new(&FOLLOWS_FROM_META);
pub(crate) static FOLLOWS_FROM_META: Metadata<'static> = Metadata::new(
    "follows_from",
    "trace_capture",
    Level::INFO,
    Some(file!()),
    Some(line!()),
    Some(module_path!()),
    FieldSet::new(&["follows_from"], Identifier(&FOLLOWS_FROM_CALLSITE)),
    MetaKind::SPAN,
);

/// Static metadata emitted by [`Layer::on_follows_from`] and
/// [`Subscriber::record_follows_from`].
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
    pub spill_omitted_fields: AtomicU64,
    pub closed: AtomicU64,
}

impl DropStats {
    #[inline]
    pub fn record(&self, reason: Refusal) {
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

    pub fn total_omissions(&self) -> u64 {
        self.spill_omitted_fields.load(Ordering::Relaxed)
    }
}

/// Zero-cost emission backend consumed by [`RingweaveSubscriber`] and
/// [`TracingLayer`].
///
/// Front-ends own span-ID/stack management, reentrancy guards, callsite lookup,
/// and the thread-local spill encoding scratch buffer, then hand each finished
/// 64-byte [`EventSlot<TracingSite>`] and its encoded spill slice to an
/// `EmitSink` implementation.
pub trait EmitSink: Send + Sync + 'static {
    /// Emit a populated slot together with its encoded spill bytes (`&[]` if none).
    fn emit_slot(&self, slot: EventSlot<TracingSite>, spill: &[u8]);

    /// Shared drop counter handle for this sink.
    fn drops(&self) -> &Arc<DropStats>;

    /// Fast path for 0-spill slots (`Kind::Enter`, `Kind::Exit`, `Kind::Close`,
    /// `follows_from`, and scalar-only events/opens). Defaults to
    /// `self.emit_slot(slot, &[])`.
    #[inline]
    fn emit_empty(&self, slot: EventSlot<TracingSite>) {
        self.emit_slot(slot, &[]);
    }
}

pub(crate) enum TargetPool {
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

/// Default [`EmitSink`] backed by a single [`Pool`] or multi-shard
/// [`ShardedPool`], caching a thread-local [`Cursor`].
pub struct PoolSink {
    target: TargetPool,
    policy: DeliveryPolicy,
    drops: Arc<DropStats>,
}

impl PoolSink {
    /// Construct a [`PoolSink`] targeting a single [`Pool`].
    pub fn single(pool: Arc<Pool<EventSlot<TracingSite>>>, policy: DeliveryPolicy) -> Self {
        Self {
            target: TargetPool::Single(pool),
            policy,
            drops: Arc::new(DropStats::default()),
        }
    }

    /// Construct a [`PoolSink`] targeting a multi-shard [`ShardedPool`].
    pub fn sharded(
        pool: Arc<ShardedPool<EventSlot<TracingSite>>>,
        policy: DeliveryPolicy,
    ) -> Self {
        Self {
            target: TargetPool::Sharded(pool),
            policy,
            drops: Arc::new(DropStats::default()),
        }
    }

    #[inline]
    fn push_with_cursor(&self, cursor: &mut Cursor, slot: EventSlot<TracingSite>, spill: &[u8]) {
        let pool = self.target.select();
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
    }
}

impl EmitSink for PoolSink {
    #[inline]
    fn emit_slot(&self, slot: EventSlot<TracingSite>, spill: &[u8]) {
        POOL_CURSOR.with_borrow_mut(|cursor| self.push_with_cursor(cursor, slot, spill));
    }

    #[inline]
    fn drops(&self) -> &Arc<DropStats> {
        &self.drops
    }
}

thread_local! {
    static ACTIVE: Cell<bool> = const { Cell::new(false) };
    static POOL_CURSOR: RefCell<Cursor> = RefCell::new(Cursor::default());
    static SPILL_SCRATCH: RefCell<Vec<u8>> = RefCell::new(Vec::with_capacity(512));
}

/// Reset the current thread's cached TLS [`Cursor`], spill scratch, and
/// [`RingweaveSubscriber`] span stack (useful in tests when switching between
/// subscribers or pools on the same OS thread).
pub fn reset_thread_cursor() {
    POOL_CURSOR.with_borrow_mut(|cursor| *cursor = Cursor::default());
    SPILL_SCRATCH.with_borrow_mut(Vec::clear);
    subscriber::reset_span_stack();
}

#[derive(Clone, Copy)]
struct Tracked {
    key: u64,
}

fn tracked<'a, S: LookupSpan<'a>>(span: &SpanRef<'a, S>) -> Option<Tracked> {
    span.extensions().get::<Tracked>().copied()
}

pub(crate) struct Guard;
impl Guard {
    #[inline]
    pub(crate) fn enter() -> Option<Self> {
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

/// Shared emission core used by both [`TracingLayer`] and [`RingweaveSubscriber`].
pub(crate) struct CaptureCore<C, S = PoolSink> {
    sink: S,
    clock: C,
    render_debug: bool,
}

impl<C: Clock, S: EmitSink> CaptureCore<C, S> {
    pub(crate) fn new(sink: S, clock: C, render_debug: bool) -> Self {
        Self {
            sink,
            clock,
            render_debug,
        }
    }

    #[inline]
    pub(crate) fn sink(&self) -> &S {
        &self.sink
    }

    #[inline]
    pub(crate) fn set_render_debug(&mut self, render_debug: bool) {
        self.render_debug = render_debug;
    }

    #[inline]
    pub(crate) fn drops(&self) -> &Arc<DropStats> {
        self.sink.drops()
    }

    #[inline]
    pub(crate) fn emit_empty(
        &self,
        site: &'static Metadata<'static>,
        kind: Kind,
        stamp: u64,
        related: u64,
    ) {
        let slot = EventSlot {
            site: TracingSite(site),
            timestamp: self.clock.now(),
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
        self.sink.emit_empty(slot);
    }

    #[inline]
    pub(crate) fn emit_follows_from(&self, span_key: u64, follows_key: u64) {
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
        self.sink.emit_empty(slot);
    }

    #[inline]
    pub(crate) fn emit_fields(
        &self,
        site: &'static Metadata<'static>,
        kind: Kind,
        stamp: u64,
        related: u64,
        record: impl FnOnce(&mut dyn Visit),
    ) {
        let _ = self.emit_fields_with_callsite(
            site,
            kind,
            stamp,
            related,
            None::<fn(&Identifier) -> Option<&'static Metadata<'static>>>,
            record,
        );
    }

    #[inline]
    pub(crate) fn emit_fields_with_callsite(
        &self,
        site: &'static Metadata<'static>,
        kind: Kind,
        stamp: u64,
        related: u64,
        resolve_callsite: Option<impl FnOnce(&Identifier) -> Option<&'static Metadata<'static>>>,
        record: impl FnOnce(&mut dyn Visit),
    ) -> Option<&'static Metadata<'static>> {
        let timestamp = self.clock.now();
        let capture_callsite = resolve_callsite.is_some();
        SPILL_SCRATCH.with_borrow_mut(|spill| {
            spill.clear();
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
            let (first_callsite, omitted_fields) = {
                let mut visitor = SpillVisitor {
                    slot: &mut slot,
                    spill,
                    render_debug: self.render_debug,
                    capture_callsite,
                    first_callsite: None,
                    omitted_fields: 0,
                    spilled_names: [""; 8],
                    spilled_name_count: 0,
                    spilled_names_overflow: false,
                };
                record(&mut visitor);
                (visitor.first_callsite, visitor.omitted_fields)
            };
            if omitted_fields > 0 {
                let drops = self.sink.drops();
                drops
                    .spill_omitted_fields
                    .fetch_add(omitted_fields, Ordering::Relaxed);
                drops.record(Refusal::SpillTooLarge);
                return None;
            }
            slot.spill_bytes = spill.len() as u16;
            if kind == Kind::Record && slot.count == 0 && slot.spill_fields == 0 {
                return None;
            }
            let mut resolved_meta = None;
            if let Some(resolve) = resolve_callsite
                && let Some(cs) = first_callsite
                && let Some(resolved) = resolve(&cs)
            {
                slot.site = TracingSite(resolved);
                resolved_meta = Some(resolved);
            }
            if spill.is_empty() {
                self.sink.emit_empty(slot);
            } else {
                self.sink.emit_slot(slot, spill.as_slice());
            }
            resolved_meta
        })
    }
}

/// Zero-alloc `tracing_subscriber::Layer` feeding any [`EmitSink`] backend
/// (by default [`PoolSink`] for leased `rtrb` pools).
pub struct TracingLayer<C, S = PoolSink> {
    core: CaptureCore<C, S>,
}

impl<C: Clock> TracingLayer<C, PoolSink> {
    pub fn single(
        pool: Arc<Pool<EventSlot<TracingSite>>>,
        clock: C,
        policy: DeliveryPolicy,
        render_debug: bool,
    ) -> Self {
        Self {
            core: CaptureCore::new(PoolSink::single(pool, policy), clock, render_debug),
        }
    }

    pub fn sharded(
        pool: Arc<ShardedPool<EventSlot<TracingSite>>>,
        clock: C,
        policy: DeliveryPolicy,
        render_debug: bool,
    ) -> Self {
        Self {
            core: CaptureCore::new(PoolSink::sharded(pool, policy), clock, render_debug),
        }
    }
}

impl<C: Clock, S: EmitSink> TracingLayer<C, S> {
    /// Construct a [`TracingLayer`] backed by an arbitrary [`EmitSink`].
    pub fn with_sink(sink: S, clock: C) -> Self {
        Self {
            core: CaptureCore::new(sink, clock, false),
        }
    }

    /// Control whether `record_debug` values (such as formatted `tracing`
    /// messages and `%`/`?` fields) are rendered into spill bytes (default `false`).
    pub fn with_render_debug(mut self, render_debug: bool) -> Self {
        self.core.set_render_debug(render_debug);
        self
    }

    /// Borrow the underlying [`EmitSink`].
    #[inline]
    pub fn sink(&self) -> &S {
        self.core.sink()
    }

    pub fn drop_stats(&self) -> Arc<DropStats> {
        self.core.drops().clone()
    }

    #[inline]
    fn transition_empty<Sub: Subscriber + for<'a> LookupSpan<'a>>(
        &self,
        id: &Id,
        ctx: Context<'_, Sub>,
        kind: Kind,
    ) {
        let Some(_guard) = Guard::enter() else { return };
        let Some(span) = ctx.span(id) else { return };
        if let Some(t) = tracked(&span) {
            self.core.emit_empty(span.metadata(), kind, next_stamp(), t.key);
        }
    }
}

impl<Sub, C, S> Layer<Sub> for TracingLayer<C, S>
where
    Sub: Subscriber + for<'a> LookupSpan<'a>,
    C: Clock,
    S: EmitSink,
{
    #[inline]
    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, Sub>) {
        let Some(_guard) = Guard::enter() else { return };
        let stamp = next_stamp();
        let parent = ctx
            .event_span(event)
            .and_then(|s| tracked(&s))
            .map_or(0, |t| t.key);
        self.core
            .emit_fields(event.metadata(), Kind::Event, stamp, parent, |v| {
                event.record(v)
            });
    }

    #[inline]
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, Sub>) {
        let Some(_guard) = Guard::enter() else { return };
        let key = next_stamp();
        let Some(span) = ctx.span(id) else { return };
        let parent = span
            .parent()
            .and_then(|s| tracked(&s))
            .map_or(0, |s| s.key);
        span.extensions_mut().insert(Tracked { key });
        self.core
            .emit_fields(attrs.metadata(), Kind::Open, key, parent, |v| {
                attrs.record(v)
            });
    }

    #[inline]
    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, Sub>) {
        let Some(_guard) = Guard::enter() else { return };
        let Some(span) = ctx.span(id) else { return };
        if let Some(t) = tracked(&span) {
            self.core
                .emit_fields(span.metadata(), Kind::Record, next_stamp(), t.key, |v| {
                    values.record(v)
                });
        }
    }

    #[inline]
    fn on_follows_from(&self, span: &Id, follows: &Id, ctx: Context<'_, Sub>) {
        let Some(_guard) = Guard::enter() else { return };
        let Some(span_key) = ctx.span(span).and_then(|s| tracked(&s)).map(|t| t.key) else {
            return;
        };
        let Some(follows_key) = ctx.span(follows).and_then(|s| tracked(&s)).map(|t| t.key) else {
            return;
        };
        self.core.emit_follows_from(span_key, follows_key);
    }

    #[inline]
    fn on_enter(&self, id: &Id, ctx: Context<'_, Sub>) {
        self.transition_empty(id, ctx, Kind::Enter);
    }

    #[inline]
    fn on_exit(&self, id: &Id, ctx: Context<'_, Sub>) {
        self.transition_empty(id, ctx, Kind::Exit);
    }

    #[inline]
    fn on_close(&self, id: Id, ctx: Context<'_, Sub>) {
        self.transition_empty(&id, ctx, Kind::Close);
    }
}

pub(crate) struct SpillVisitor<'a> {
    slot: &'a mut EventSlot<TracingSite>,
    spill: &'a mut Vec<u8>,
    render_debug: bool,
    capture_callsite: bool,
    first_callsite: Option<Identifier>,
    omitted_fields: u64,
    spilled_names: [&'static str; 8],
    spilled_name_count: usize,
    spilled_names_overflow: bool,
}

impl SpillVisitor<'_> {
    #[inline]
    fn note_field(&mut self, f: &Field) {
        if self.capture_callsite && self.first_callsite.is_none() {
            self.first_callsite = Some(f.callsite());
        }
    }

    #[inline]
    fn note_spilled_name(&mut self, name: &'static str) {
        if self.spilled_names_overflow {
            return;
        }
        if self.spilled_names[..self.spilled_name_count].contains(&name) {
            return;
        }
        if self.spilled_name_count < self.spilled_names.len() {
            self.spilled_names[self.spilled_name_count] = name;
            self.spilled_name_count += 1;
        } else {
            self.spilled_names_overflow = true;
        }
    }

    #[inline]
    fn has_spilled_name(&self, name: &str) -> bool {
        if self.spilled_names_overflow {
            return true;
        }
        if self.spilled_name_count == 0 {
            return false;
        }
        self.spilled_names[..self.spilled_name_count].contains(&name)
    }

    #[inline]
    fn put_scalar(&mut self, f: &Field, tag: ScalarTag, spill_tag: SpillTag, bits: u64) {
        self.note_field(f);
        let fidx = f.index();
        if fidx >= 255 {
            self.omitted_fields += 1;
            return;
        }
        // Once any occurrence of this field name has spilled on this row (or
        // the small spilled-name set overflowed), route subsequent occurrences
        // into `self.spill` too so inline values always strictly precede spill
        // values in exact per-field visitation order.
        if !self.has_spilled_name(f.name()) {
            match self.slot.count {
                0 => {
                    self.slot.idx0 = fidx as u8;
                    self.slot.tag0 = tag;
                    self.slot.v0 = bits;
                    self.slot.count = 1;
                    return;
                }
                1 => {
                    self.slot.idx1 = fidx as u8;
                    self.slot.tag1 = tag;
                    self.slot.v1 = bits;
                    self.slot.count = 2;
                    return;
                }
                _ => {}
            }
        }
        if push_spill_field(self.spill, fidx as u8, spill_tag, &bits.to_le_bytes()) {
            self.slot.spill_fields = self.slot.spill_fields.saturating_add(1);
            self.note_spilled_name(f.name());
        } else {
            self.omitted_fields += 1;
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
        self.note_field(f);
        if f.index() < 255
            && push_spill_field(self.spill, f.index() as u8, SpillTag::Utf8, value.as_bytes())
        {
            self.slot.spill_fields = self.slot.spill_fields.saturating_add(1);
            self.note_spilled_name(f.name());
        } else {
            self.omitted_fields += 1;
        }
    }
    #[inline]
    fn record_bytes(&mut self, f: &Field, value: &[u8]) {
        self.note_field(f);
        if f.index() < 255
            && push_spill_field(self.spill, f.index() as u8, SpillTag::Bytes, value)
        {
            self.slot.spill_fields = self.slot.spill_fields.saturating_add(1);
            self.note_spilled_name(f.name());
        } else {
            self.omitted_fields += 1;
        }
    }
    fn record_debug(&mut self, f: &Field, value: &dyn fmt::Debug) {
        self.note_field(f);
        if !self.render_debug {
            return;
        }
        if f.index() >= 255 {
            self.omitted_fields += 1;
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
                self.note_spilled_name(f.name());
                return;
            }
        }
        self.spill.truncate(start);
        self.omitted_fields += 1;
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

    type RecordedSlot = (EventSlot<TracingSite>, Vec<u8>);

    struct RecordingSink {
        rows: Arc<std::sync::Mutex<Vec<RecordedSlot>>>,
        empty_hits: Arc<AtomicU64>,
        drops: Arc<DropStats>,
    }

    impl RecordingSink {
        fn new() -> Self {
            Self {
                rows: Arc::new(std::sync::Mutex::new(Vec::new())),
                empty_hits: Arc::new(AtomicU64::new(0)),
                drops: Arc::new(DropStats::default()),
            }
        }
    }

    impl EmitSink for RecordingSink {
        fn emit_slot(&self, slot: EventSlot<TracingSite>, spill: &[u8]) {
            self.rows.lock().unwrap().push((slot, spill.to_vec()));
        }

        fn emit_empty(&self, slot: EventSlot<TracingSite>) {
            self.empty_hits.fetch_add(1, Ordering::Relaxed);
            self.emit_slot(slot, &[]);
        }

        fn drops(&self) -> &Arc<DropStats> {
            &self.drops
        }
    }

    #[test]
    fn custom_emit_sink_works_with_subscriber_and_layer() {
        let run_workload = |dispatch: &tracing::Dispatch| {
            reset_thread_cursor();
            tracing::dispatcher::with_default(dispatch, || {
                let outer = tracing::info_span!(parent: None, "custom_outer", req_id = 7_u64);
                let _g = outer.enter();
                let inner = tracing::info_span!("custom_inner", route = "/sink");
                inner.follows_from(&outer);
                tracing::info!(parent: &inner, code = 200_u64, note = "ok");
                drop(inner);
                drop(_g);
                drop(outer);
            });
            reset_thread_cursor();
        };

        let sub = RingweaveSubscriber::with_sink(RecordingSink::new(), NoClock);
        let sub_rows = sub.sink().rows.clone();
        let sub_empty = sub.sink().empty_hits.clone();
        let sub_dispatch = tracing::Dispatch::new(sub);
        run_workload(&sub_dispatch);

        let layer = TracingLayer::with_sink(RecordingSink::new(), NoClock);
        let layer_rows = layer.sink().rows.clone();
        let layer_empty = layer.sink().empty_hits.clone();
        let layer_dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));
        run_workload(&layer_dispatch);

        let sr = sub_rows.lock().unwrap();
        let lr = layer_rows.lock().unwrap();
        assert_eq!(sr.len(), 8);
        assert_eq!(lr.len(), 8);
        assert_eq!(sub_empty.load(Ordering::Relaxed), 6);
        assert_eq!(
            sub_empty.load(Ordering::Relaxed),
            layer_empty.load(Ordering::Relaxed)
        );

        let summarize = |rows: &[RecordedSlot]| {
            let outer_stamp = rows[0].0.stamp;
            let inner_stamp = rows[2].0.stamp;
            rows.iter()
                .map(|(s, spill)| {
                    let norm_related = if s.related == outer_stamp {
                        1
                    } else if s.related == inner_stamp {
                        2
                    } else {
                        0
                    };
                    let norm_v0 = if s.site.ptr_key() == TracingSite(&FOLLOWS_FROM_META).ptr_key() {
                        assert_eq!(s.v0, outer_stamp);
                        1
                    } else {
                        s.v0
                    };
                    (
                        s.kind,
                        s.site.target_name(),
                        norm_related,
                        s.count,
                        norm_v0,
                        s.spill_fields,
                        spill.clone(),
                    )
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(summarize(&sr), summarize(&lr));
    }

    #[test]
    fn oversized_row_spill_is_refused_and_counted_not_silently_dropped() {
        for use_subscriber in [true, false] {
            let (p, mut reader) = pool(Config::fixed(4, 32, 128 * 1024));
            let (dispatch, drops) = if use_subscriber {
                let sub = RingweaveSubscriber::new(p, NoClock, DeliveryPolicy::Authoritative)
                    .with_render_debug(true);
                let drops = sub.drops().clone();
                (tracing::Dispatch::new(sub), drops)
            } else {
                let layer = TracingLayer::single(p, NoClock, DeliveryPolicy::Authoritative, true);
                let drops = layer.drop_stats();
                (
                    tracing::Dispatch::new(tracing_subscriber::registry().with(layer)),
                    drops,
                )
            };

            let big_65536 = "x".repeat(65_536);
            let max_fit_65520 = "y".repeat(65_520);
            let half_a = "a".repeat(33_000);
            let half_b = "b".repeat(33_000);

            reset_thread_cursor();
            tracing::dispatcher::with_default(&dispatch, || {
                // 1. Single field exceeding u16::MAX (65,536 bytes): must be refused, NOT silently truncated.
                tracing::info!(status = 42_u64, payload = big_65536.as_str());
                assert_eq!(drops.spill_too_large.load(Ordering::Relaxed), 1);
                assert_eq!(drops.spill_omitted_fields.load(Ordering::Relaxed), 1);
                assert_eq!(drops.total_omissions(), 1);
                assert_eq!(drops.total_dropped(), 1);

                // 2. Max-fitting payload (65,520 bytes + 4-byte spill header <= 65,535): succeeds with 0 new drops.
                tracing::info!(status = 43_u64, payload = max_fit_65520.as_str());
                assert_eq!(drops.spill_too_large.load(Ordering::Relaxed), 1);
                assert_eq!(drops.spill_omitted_fields.load(Ordering::Relaxed), 1);
                assert_eq!(drops.total_dropped(), 1);

                // 3. Aggregate spill exceeding u16::MAX across two fields (33,000 + 33,000): also refused & counted.
                tracing::info!(a = half_a.as_str(), b = half_b.as_str());
                assert_eq!(drops.spill_too_large.load(Ordering::Relaxed), 2);
                assert_eq!(drops.spill_omitted_fields.load(Ordering::Relaxed), 2);
                assert_eq!(drops.total_omissions(), 2);
                assert_eq!(drops.total_dropped(), 2);
            });
            reset_thread_cursor();

            struct CollectWithSpill(Vec<(EventSlot<TracingSite>, Vec<u8>)>);
            impl Processor<EventSlot<TracingSite>> for CollectWithSpill {
                fn on_batch(&mut self, items: &[EventSlot<TracingSite>], spill_bytes: &[u8]) {
                    let mut off = 0usize;
                    for slot in items {
                        let sb = usize::from(slot.spill_bytes);
                        self.0.push((*slot, spill_bytes[off..off + sb].to_vec()));
                        off += sb;
                    }
                }
            }

            let mut collector = CollectWithSpill(Vec::new());
            while !reader.try_seal() {
                reader.sweep_active(32, true, &mut collector);
            }
            while reader.sweep_active(32, true, &mut collector) > 0 {}

            // Only the 65,520-byte valid event was admitted; neither incomplete oversized row leaked through.
            assert_eq!(
                collector.0.len(),
                1,
                "use_subscriber={use_subscriber}: only the complete fitting row may be admitted"
            );
            let (slot, spill) = &collector.0[0];
            assert_eq!(slot.count, 1);
            assert_eq!(slot.v0, 43);
            let mut decoded_payload = None;
            trace_event::decode_spill_fields(spill, |_idx, tag, bytes| {
                assert_eq!(tag, SpillTag::Utf8);
                decoded_payload = Some(std::str::from_utf8(bytes).unwrap().to_owned());
            });
            assert_eq!(decoded_payload.as_deref(), Some(max_fit_65520.as_str()));
        }
    }
}
