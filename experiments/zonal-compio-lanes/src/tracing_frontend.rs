//! Affixed `tracing` front-ends supporting BOTH elastic [`ZonalPool`] routing
//! (with grant-boundary `trace-cpu-hint` / `rseq` CPU sampling) AND `!Send`
//! thread-per-core `compio` proactor [`LocalBypass`](crate::compio_core::LocalBypass)
//! (0-atomic same-core fast path) — using completely unmodified
//! `tracing::info_span!` and `tracing::info!` macros.
//!
//! Instead of duplicating `tracing::Subscriber` and `tracing_subscriber::Layer`
//! machinery, this module implements a single zero-cost [`ZonalEmitSink`] for
//! [`trace_capture::EmitSink`] and delegates all span-stack, reentrancy,
//! `follows_from`, and spill-encoding logic directly to the graduated
//! [`RingweaveSubscriber`] and [`TracingLayer`] in `trace-capture`.
//!
//! 100% safe Rust (`#![forbid(unsafe_code)]` at crate root).

use crate::{
    compio_core::CompioLocalEndpoint,
    topology::{ZonalCursor, ZonalPool},
};
use std::{
    cell::{Cell, RefCell},
    rc::Rc,
    sync::Arc,
};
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

type TracingCompioEndpoint = Rc<CompioLocalEndpoint<EventSlot<TracingSite>>>;

thread_local! {
    static HAS_COMPIO_SINK: Cell<bool> = const { Cell::new(false) };
    static COMPIO_SINK: RefCell<Option<TracingCompioEndpoint>> = const { RefCell::new(None) };
    static ZONAL_CURSOR: RefCell<ZonalCursor> = RefCell::new(ZonalCursor::default());
    static LOCAL_BYPASS_EMITS: Cell<u64> = const { Cell::new(0) };
    static REMOTE_POOL_EMITS: Cell<u64> = const { Cell::new(0) };
}

/// Scoped RAII guard installing a `!Send` thread-local `compio` `LocalBypass`
/// sink on the current OS thread.
///
/// While this guard is alive on a `compio` core thread, [`ZonalEmitSink`] (and
/// therefore both [`ZonalTracingSubscriber`] and [`ZonalTracingLayer`])
/// automatically routes unmodified `tracing::info_span!` / `tracing::info!`
/// calls straight into the **0-atomic `!Send` `LocalBypass`** fast path.
pub struct CompioLocalSinkGuard {
    prev: Option<TracingCompioEndpoint>,
}

/// Install a `!Send` `CompioLocalEndpoint` for `tracing` macros on the current thread.
pub fn enter_compio_local_sink(
    endpoint: CompioLocalEndpoint<EventSlot<TracingSite>>,
) -> CompioLocalSinkGuard {
    let prev = COMPIO_SINK.with_borrow_mut(|slot| slot.replace(Rc::new(endpoint)));
    HAS_COMPIO_SINK.with(|f| f.set(true));
    CompioLocalSinkGuard { prev }
}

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
/// 1. the thread-local `!Send` `compio` [`LocalBypass`](crate::compio_core::LocalBypass)
///    when [`enter_compio_local_sink`] is active on the current OS thread (0 atomics), or
/// 2. an elastic [`ZonalPool`] via a thread-local [`ZonalCursor`] with grant-boundary
///    `trace-cpu-hint` CPU sampling.
pub struct ZonalEmitSink {
    zonal_pool: Option<Arc<ZonalPool<EventSlot<TracingSite>>>>,
    policy: DeliveryPolicy,
    drops: Arc<DropStats>,
}

impl ZonalEmitSink {
    /// Construct a sink backed by a [`ZonalPool`] while still auto-detecting any
    /// thread-local `compio` `LocalBypass` sink on `compio` worker threads.
    pub fn zonal(
        zonal_pool: Arc<ZonalPool<EventSlot<TracingSite>>>,
        policy: DeliveryPolicy,
    ) -> Self {
        Self {
            zonal_pool: Some(zonal_pool),
            policy,
            drops: Arc::new(DropStats::default()),
        }
    }

    /// Construct a sink for pure thread-per-core `compio` deployments where
    /// every emitting thread installs a [`CompioLocalSinkGuard`].
    pub fn compio_local_only() -> Self {
        Self {
            zonal_pool: None,
            policy: DeliveryPolicy::Observability,
            drops: Arc::new(DropStats::default()),
        }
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
        if HAS_COMPIO_SINK.with(Cell::get) {
            let res = COMPIO_SINK.with_borrow(|opt| opt.as_ref().map(|ep| ep.emit_local(slot, spill)));
            if let Some(r) = res {
                LOCAL_BYPASS_EMITS.with(|c| c.set(c.get().wrapping_add(1)));
                if let Err(reason) = r {
                    self.drops.record(reason);
                }
                return;
            }
        }

        // Fast path 2: Elastic ZonalPool with grant-boundary `trace-cpu-hint` sampling.
        let Some(zp) = self.zonal_pool.as_ref() else {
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
                        DeliveryPolicy::Authoritative => zp.emit_blocking(zonal_cursor, slot, spill),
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
    /// Construct a subscriber backed by a [`ZonalPool`] (also auto-detecting
    /// any thread-local `compio` `LocalBypass` sink on `compio` worker threads).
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
    /// where every emitting thread installs a [`CompioLocalSinkGuard`].
    pub fn compio_local_only(clock: C, render_debug: bool) -> Self {
        Self {
            inner: RingweaveSubscriber::with_sink(ZonalEmitSink::compio_local_only(), clock)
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
/// supporting standard `Registry` composition over BOTH [`ZonalPool`] AND
/// `!Send` `compio` `LocalBypass`.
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

    pub fn compio_local_only(clock: C, render_debug: bool) -> Self {
        Self {
            inner: TracingLayer::with_sink(ZonalEmitSink::compio_local_only(), clock)
                .with_render_debug(render_debug),
        }
    }

    pub fn drop_stats(&self) -> Arc<DropStats> {
        self.inner.drop_stats()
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
