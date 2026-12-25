//! Zero-copy-paste [`trace_capture::EmitSink`] integration for [`ZonalPool`]
//! and (when the `compio` feature is enabled) thread-local `!Send` `compio`
//! `LocalBypass`.
//!
//! Rather than duplicating `tracing::Subscriber` and `tracing_subscriber::Layer`
//! machinery, [`ZonalEmitSink`] implements [`trace_capture::EmitSink`] and
//! delegates all span-stack, reentrancy, `follows_from`, and spill-encoding
//! logic directly to [`RingweaveSubscriber`] and [`TracingLayer`] in
//! `trace-capture`.
//!
//! When used in local-only mode (`ZonalEmitSink::local_only()`) on a thread
//! without an active thread-local `compio` binding, emissions do **not** drop
//! silently: [`ZonalEmitSink::missing_local_binding_drops`] and
//! [`DropStats::closed`] are both incremented, and [`ZonalEmitSink::try_emit_local`]
//! returns `Err(LocalEmitError::MissingBinding)`.

#[cfg(feature = "compio")]
use crate::compio_core::{CompioLocalEndpoint, LocalAdmitPath};
use crate::zonal::{ZonalCursor, ZonalPool};
use std::{
    cell::{Cell, RefCell},
    fmt,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
#[cfg(feature = "compio")]
use std::rc::Rc;
use trace_capture::{
    DeliveryPolicy, DropStats, EmitSink, RingweaveSubscriber, TracingLayer, TracingSite,
};
use trace_event::{Clock, EventSlot};
use trace_lease::Refusal;
use tracing::{
    Event, Metadata, Subscriber,
    level_filters::LevelFilter,
    span::{Attributes, Id, Record},
    subscriber::Interest,
};
use tracing_core::span::Current;
use tracing_subscriber::{Layer, layer::Context, registry::LookupSpan};

#[cfg(feature = "compio")]
type TracingCompioEndpoint = Rc<CompioLocalEndpoint<EventSlot<TracingSite>>>;

thread_local! {
    #[cfg(feature = "compio")]
    static HAS_COMPIO_SINK: Cell<bool> = const { Cell::new(false) };
    #[cfg(feature = "compio")]
    static COMPIO_SINK: RefCell<Option<TracingCompioEndpoint>> = const { RefCell::new(None) };
    static ZONAL_CURSOR: RefCell<ZonalCursor> = RefCell::new(ZonalCursor::default());
    static LOCAL_BYPASS_EMITS: Cell<u64> = const { Cell::new(0) };
    static REMOTE_POOL_EMITS: Cell<u64> = const { Cell::new(0) };
}

/// Explicit disposition returned by direct local emit attempts
/// (`LocalBypass::try_push`, `CompioLocalEndpoint::emit_local`, and
/// [`ZonalEmitSink::try_emit_local`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LocalEmitError {
    /// No thread-local `compio` `LocalBypass` sink is bound on this thread.
    MissingBinding,
    /// Both the local bypass ring and any fallback mailbox are currently full or busy.
    Full,
    /// The local bypass or fallback mailbox has been closed.
    Closed,
    /// The record's spill payload exceeds the configured spill capacity.
    SpillTooLarge,
}

impl fmt::Display for LocalEmitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingBinding => {
                f.write_str("no thread-local compio LocalBypass sink is bound on this thread")
            }
            Self::Full => f.write_str("local compio bypass and fallback mailbox are full"),
            Self::Closed => f.write_str("local compio bypass endpoint is closed"),
            Self::SpillTooLarge => f.write_str("record spill payload exceeds configured capacity"),
        }
    }
}

impl std::error::Error for LocalEmitError {}

/// Legacy unit error marker for a missing thread-local `compio` binding;
/// converts directly into [`LocalEmitError::MissingBinding`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MissingLocalBinding;

impl fmt::Display for MissingLocalBinding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        LocalEmitError::MissingBinding.fmt(f)
    }
}

impl std::error::Error for MissingLocalBinding {}

impl From<MissingLocalBinding> for LocalEmitError {
    fn from(_: MissingLocalBinding) -> Self {
        Self::MissingBinding
    }
}

/// Scoped RAII guard installing a `!Send` thread-local `compio` `LocalBypass`
/// sink on the current OS thread.
///
/// While this guard is alive on a `compio` core thread, [`ZonalEmitSink`] (and
/// therefore both [`ZonalTracingSubscriber`] and [`ZonalTracingLayer`]) routes
/// unmodified `tracing::info_span!` / `tracing::info!` calls straight into the
/// **0-atomic `!Send` `LocalBypass`** fast path.
#[cfg(feature = "compio")]
pub struct CompioLocalSinkGuard {
    prev: Option<TracingCompioEndpoint>,
}

/// Install a `!Send` [`CompioLocalEndpoint`] for `tracing` macros on the current thread.
#[cfg(feature = "compio")]
pub fn enter_compio_local_sink(
    endpoint: CompioLocalEndpoint<EventSlot<TracingSite>>,
) -> CompioLocalSinkGuard {
    let prev = COMPIO_SINK.with_borrow_mut(|slot| slot.replace(Rc::new(endpoint)));
    HAS_COMPIO_SINK.with(|f| f.set(true));
    CompioLocalSinkGuard { prev }
}

/// Returns `true` when the calling OS thread currently has an active
/// [`CompioLocalSinkGuard`] binding.
#[cfg(feature = "compio")]
#[inline]
pub fn is_compio_local_sink_bound() -> bool {
    HAS_COMPIO_SINK.with(Cell::get)
}

#[cfg(feature = "compio")]
impl Drop for CompioLocalSinkGuard {
    fn drop(&mut self) {
        let has_prev = self.prev.is_some();
        let prev = self.prev.take();
        COMPIO_SINK.with_borrow_mut(|slot| *slot = prev);
        HAS_COMPIO_SINK.with(|f| f.set(has_prev));
    }
}

/// Reset the current thread's cached [`ZonalCursor`], per-thread emit counters,
/// and graduated `trace-capture` TLS cursor / span stack.
pub fn reset_thread_state() {
    ZONAL_CURSOR.with_borrow_mut(ZonalCursor::reset);
    LOCAL_BYPASS_EMITS.with(|c| c.set(0));
    REMOTE_POOL_EMITS.with(|c| c.set(0));
    trace_capture::reset_thread_cursor();
}

/// [`trace_capture::EmitSink`] routing each [`EventSlot<TracingSite>`] either to:
/// 1. the thread-local `!Send` `compio` `LocalBypass` when `feature = "compio"`
///    is enabled and `enter_compio_local_sink` is active on the current thread, or
/// 2. an elastic [`ZonalPool`] via a thread-local [`ZonalCursor`] with
///    grant-boundary `trace-cpu-hint` CPU sampling.
///
/// When constructed via [`ZonalEmitSink::local_only`] and invoked without a
/// thread-local binding, emissions are explicitly counted in both
/// [`ZonalEmitSink::missing_local_binding_drops`] and `drops().closed` rather
/// than silently discarded.
pub struct ZonalEmitSink {
    zonal_pool: Option<Arc<ZonalPool<EventSlot<TracingSite>>>>,
    policy: DeliveryPolicy,
    drops: Arc<DropStats>,
    missing_local_binding: Arc<AtomicU64>,
}

impl ZonalEmitSink {
    /// Construct a sink backed by a [`ZonalPool`] (and auto-detecting any
    /// thread-local `compio` `LocalBypass` binding when `feature = "compio"` is
    /// enabled).
    pub fn zonal(
        zonal_pool: Arc<ZonalPool<EventSlot<TracingSite>>>,
        policy: DeliveryPolicy,
    ) -> Self {
        Self {
            zonal_pool: Some(zonal_pool),
            policy,
            drops: Arc::new(DropStats::default()),
            missing_local_binding: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Construct a local-only sink for thread-per-core `compio` deployments
    /// where every emitting thread binds a `CompioLocalSinkGuard`.
    ///
    /// Emitting on a thread without an active binding increments
    /// [`Self::missing_local_binding_drops`] and `drops().record(Refusal::Closed)`
    /// (or returns `Err(LocalEmitError::MissingBinding)` from [`Self::try_emit_local`]).
    pub fn local_only() -> Self {
        Self {
            zonal_pool: None,
            policy: DeliveryPolicy::Observability,
            drops: Arc::new(DropStats::default()),
            missing_local_binding: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Directly attempt to emit a slot to the current thread's bound local
    /// `compio` endpoint, returning an explicit [`LocalEmitError`] disposition
    /// (`MissingBinding`, `Full`, `Closed`, or `SpillTooLarge`) and recording
    /// every refusal into `drops()` **exactly once** (and never returning
    /// `Ok(())` when the slot was refused).
    #[inline]
    pub fn try_emit_local(
        &self,
        slot: EventSlot<TracingSite>,
        spill: &[u8],
    ) -> Result<(), LocalEmitError> {
        #[cfg(feature = "compio")]
        if HAS_COMPIO_SINK.with(Cell::get) {
            let res = COMPIO_SINK
                .with_borrow(|opt| opt.as_ref().map(|ep| ep.emit_local_classified(slot, spill)));
            if let Some(outcome) = res {
                return match outcome {
                    Ok(LocalAdmitPath::LocalBypass) => {
                        LOCAL_BYPASS_EMITS.with(|c| c.set(c.get().wrapping_add(1)));
                        Ok(())
                    }
                    Ok(LocalAdmitPath::RemoteMailbox) => {
                        REMOTE_POOL_EMITS.with(|c| c.set(c.get().wrapping_add(1)));
                        Ok(())
                    }
                    Err((err, refusal)) => {
                        self.drops.record(refusal);
                        Err(err)
                    }
                };
            }
        }
        #[cfg(not(feature = "compio"))]
        let _ = (slot, spill);

        self.record_missing_local_binding();
        Err(LocalEmitError::MissingBinding)
    }

    #[cold]
    #[inline(never)]
    fn record_missing_local_binding(&self) {
        self.missing_local_binding.fetch_add(1, Ordering::Relaxed);
        self.drops.record(Refusal::Closed);
    }

    /// Total number of slots dropped across all threads because a local-only
    /// sink was invoked without a bound thread-local `CompioLocalSink`.
    #[inline]
    pub fn missing_local_binding_drops(&self) -> u64 {
        self.missing_local_binding.load(Ordering::Relaxed)
    }

    /// Shared handle to the missing-local-binding drop counter.
    #[inline]
    pub fn missing_local_binding_counter(&self) -> Arc<AtomicU64> {
        self.missing_local_binding.clone()
    }

    /// Number of slots routed through the 0-atomic `compio` `LocalBypass` path
    /// on the current thread since the last [`reset_thread_state`].
    #[inline]
    pub fn local_bypass_emits(&self) -> u64 {
        LOCAL_BYPASS_EMITS.with(Cell::get)
    }

    /// Number of slots routed through the [`ZonalPool`] path on the current
    /// thread since the last [`reset_thread_state`].
    #[inline]
    pub fn remote_pool_emits(&self) -> u64 {
        REMOTE_POOL_EMITS.with(Cell::get)
    }
}

impl EmitSink for ZonalEmitSink {
    #[inline(always)]
    fn emit_slot(&self, slot: EventSlot<TracingSite>, spill: &[u8]) {
        // Fast path 1: Thread-local `!Send` compio LocalBypass (0 atomics!).
        #[cfg(feature = "compio")]
        if HAS_COMPIO_SINK.with(Cell::get) {
            let res = COMPIO_SINK
                .with_borrow(|opt| opt.as_ref().map(|ep| ep.emit_local_classified(slot, spill)));
            if let Some(outcome) = res {
                match outcome {
                    Ok(LocalAdmitPath::LocalBypass) => {
                        LOCAL_BYPASS_EMITS.with(|c| c.set(c.get().wrapping_add(1)));
                    }
                    Ok(LocalAdmitPath::RemoteMailbox) => {
                        REMOTE_POOL_EMITS.with(|c| c.set(c.get().wrapping_add(1)));
                    }
                    Err((_, refusal)) => {
                        self.drops.record(refusal);
                    }
                }
                return;
            }
        }

        // Fast path 2: Elastic ZonalPool with grant-boundary CPU sampling.
        let Some(zp) = self.zonal_pool.as_ref() else {
            self.record_missing_local_binding();
            return;
        };
        REMOTE_POOL_EMITS.with(|c| c.set(c.get().wrapping_add(1)));
        ZONAL_CURSOR.with_borrow_mut(|zonal_cursor| {
            let res = match self.policy {
                DeliveryPolicy::Observability => zp.try_emit(zonal_cursor, slot, spill),
                DeliveryPolicy::Authoritative => zp.emit_blocking(zonal_cursor, slot, spill),
            };
            if let Err(reason) = res {
                if reason == Refusal::WrongRun {
                    zonal_cursor.reset();
                    let retry = match self.policy {
                        DeliveryPolicy::Observability => zp.try_emit(zonal_cursor, slot, spill),
                        DeliveryPolicy::Authoritative => {
                            zp.emit_blocking(zonal_cursor, slot, spill)
                        }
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
    fn drops(&self) -> &Arc<DropStats> {
        &self.drops
    }
}

/// Zero-`Registry` [`tracing::Subscriber`] backed by [`RingweaveSubscriber`] +
/// [`ZonalEmitSink`].
pub struct ZonalTracingSubscriber<C> {
    inner: RingweaveSubscriber<C, ZonalEmitSink>,
}

impl<C: Clock> ZonalTracingSubscriber<C> {
    /// Construct a subscriber backed by a [`ZonalPool`].
    pub fn zonal(
        zonal_pool: Arc<ZonalPool<EventSlot<TracingSite>>>,
        clock: C,
        policy: DeliveryPolicy,
        render_debug: bool,
    ) -> Self {
        Self {
            inner: RingweaveSubscriber::with_sink(ZonalEmitSink::zonal(zonal_pool, policy), clock)
                .with_render_debug(render_debug),
        }
    }

    /// Construct a subscriber for pure thread-per-core `compio` deployments
    /// where every emitting thread binds a thread-local `CompioLocalSinkGuard`.
    pub fn local_only(clock: C, render_debug: bool) -> Self {
        Self {
            inner: RingweaveSubscriber::with_sink(ZonalEmitSink::local_only(), clock)
                .with_render_debug(render_debug),
        }
    }

    pub fn with_max_level(mut self, max_level: LevelFilter) -> Self {
        self.inner = self.inner.with_max_level(max_level);
        self
    }

    pub fn drop_stats(&self) -> Arc<DropStats> {
        self.inner.drops().clone()
    }

    pub fn missing_local_binding_drops(&self) -> u64 {
        self.inner.sink().missing_local_binding_drops()
    }

    pub fn missing_local_binding_counter(&self) -> Arc<AtomicU64> {
        self.inner.sink().missing_local_binding_counter()
    }

    #[inline]
    pub fn sink(&self) -> &ZonalEmitSink {
        self.inner.sink()
    }

    pub fn into_inner(self) -> RingweaveSubscriber<C, ZonalEmitSink> {
        self.inner
    }
}

impl<C: Clock + 'static> Subscriber for ZonalTracingSubscriber<C> {
    fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
        self.inner.register_callsite(metadata)
    }

    #[inline]
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        self.inner.enabled(metadata)
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        self.inner.max_level_hint()
    }

    #[inline]
    fn new_span(&self, attrs: &Attributes<'_>) -> Id {
        self.inner.new_span(attrs)
    }

    #[inline]
    fn record(&self, span: &Id, values: &Record<'_>) {
        self.inner.record(span, values)
    }

    #[inline]
    fn record_follows_from(&self, span: &Id, follows: &Id) {
        self.inner.record_follows_from(span, follows)
    }

    #[inline]
    fn event(&self, event: &Event<'_>) {
        self.inner.event(event)
    }

    #[inline]
    fn enter(&self, span: &Id) {
        self.inner.enter(span)
    }

    #[inline]
    fn exit(&self, span: &Id) {
        self.inner.exit(span)
    }

    #[inline]
    fn clone_span(&self, id: &Id) -> Id {
        self.inner.clone_span(id)
    }

    #[inline]
    fn try_close(&self, id: Id) -> bool {
        self.inner.try_close(id)
    }

    #[inline]
    fn current_span(&self) -> Current {
        self.inner.current_span()
    }
}

/// Thin [`tracing_subscriber::Layer`] backed by [`TracingLayer`] + [`ZonalEmitSink`],
/// supporting standard `Registry` composition over [`ZonalPool`] and (with
/// `feature = "compio"`) `!Send` `compio` `LocalBypass`.
pub struct ZonalTracingLayer<C> {
    inner: TracingLayer<C, ZonalEmitSink>,
}

impl<C: Clock> ZonalTracingLayer<C> {
    pub fn zonal(
        zonal_pool: Arc<ZonalPool<EventSlot<TracingSite>>>,
        clock: C,
        policy: DeliveryPolicy,
        render_debug: bool,
    ) -> Self {
        Self {
            inner: TracingLayer::with_sink(ZonalEmitSink::zonal(zonal_pool, policy), clock)
                .with_render_debug(render_debug),
        }
    }

    pub fn local_only(clock: C, render_debug: bool) -> Self {
        Self {
            inner: TracingLayer::with_sink(ZonalEmitSink::local_only(), clock)
                .with_render_debug(render_debug),
        }
    }

    pub fn drop_stats(&self) -> Arc<DropStats> {
        self.inner.drop_stats()
    }

    pub fn missing_local_binding_drops(&self) -> u64 {
        self.inner.sink().missing_local_binding_drops()
    }

    pub fn missing_local_binding_counter(&self) -> Arc<AtomicU64> {
        self.inner.sink().missing_local_binding_counter()
    }

    #[inline]
    pub fn sink(&self) -> &ZonalEmitSink {
        self.inner.sink()
    }

    pub fn into_inner(self) -> TracingLayer<C, ZonalEmitSink> {
        self.inner
    }
}

impl<S, C> Layer<S> for ZonalTracingLayer<C>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    C: Clock + 'static,
{
    #[inline]
    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        self.inner.on_event(event, ctx)
    }

    #[inline]
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        self.inner.on_new_span(attrs, id, ctx)
    }

    #[inline]
    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, S>) {
        self.inner.on_record(id, values, ctx)
    }

    #[inline]
    fn on_follows_from(&self, span: &Id, follows: &Id, ctx: Context<'_, S>) {
        self.inner.on_follows_from(span, follows, ctx)
    }

    #[inline]
    fn on_enter(&self, id: &Id, ctx: Context<'_, S>) {
        self.inner.on_enter(id, ctx)
    }

    #[inline]
    fn on_exit(&self, id: &Id, ctx: Context<'_, S>) {
        self.inner.on_exit(id, ctx)
    }

    #[inline]
    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        self.inner.on_close(id, ctx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use trace_event::NoClock;

    #[test]
    fn local_only_without_binding_records_explicit_drop_and_error() {
        let sink = ZonalEmitSink::local_only();
        let slot = EventSlot {
            site: TracingSite(trace_capture::follows_from_metadata()),
            timestamp: 0,
            stamp: 1,
            related: 0,
            v0: 0,
            v1: 0,
            spill_bytes: 0,
            spill_fields: 0,
            kind: trace_event::Kind::Event,
            idx0: 0,
            tag0: trace_event::ScalarTag::Empty,
            idx1: 0,
            tag1: trace_event::ScalarTag::Empty,
            count: 0,
            _pad: [0; 7],
        };
        assert_eq!(
            sink.try_emit_local(slot, &[]),
            Err(LocalEmitError::MissingBinding)
        );
        assert_eq!(sink.missing_local_binding_drops(), 1);
        assert_eq!(sink.drops().closed.load(Ordering::Relaxed), 1);
        assert_eq!(sink.drops().total_dropped(), 1);

        let sub = ZonalTracingSubscriber::local_only(NoClock, false);
        let missing = sub.missing_local_binding_counter();
        let drops = sub.drop_stats();
        tracing::subscriber::with_default(sub, || {
            tracing::info!(val = 7u64, "unbound_event");
        });
        assert_eq!(missing.load(Ordering::Relaxed), 1);
        assert_eq!(drops.total_dropped(), 1);
    }
}
