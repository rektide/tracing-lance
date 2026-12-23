//! Affixed `tracing` front-ends supporting BOTH elastic [`ZonalPool`] routing
//! (with grant-boundary `rseq` CPU sampling) AND `!Send` thread-per-core
//! `compio` proactor [`LocalBypass`](crate::compio_core::LocalBypass) (0-atomic
//! same-core fast path) — using completely unmodified `tracing::info_span!` and
//! `tracing::info!` macros.
//!
//! Provides two front-end modes:
//! 1. [`ZonalTracingSubscriber`]: zero-`Registry` `tracing::Subscriber` encoding
//!    `next_stamp()` directly into `tracing::Id` (zero heap allocations, zero
//!    `sharded-slab` or `RwLock` contention).
//! 2. [`ZonalTracingLayer`]: thin `tracing_subscriber::Layer` proving standard
//!    ecosystem `Registry` composition works with zero blockers.
//!
//! 100% safe Rust (`#![deny(unsafe_code)]`).

use crate::{
    compio_core::CompioLocalEndpoint,
    topology::{ZonalCursor, ZonalPool},
};
use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    fmt::{self, Write},
    rc::Rc,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicUsize, Ordering},
    },
};
use trace_capture::{DeliveryPolicy, DropStats, TracingSite};
use trace_event::{
    Clock, EventSlot, Kind, ScalarTag, SpillTag, next_stamp, push_spill_field,
};
use trace_lease::Refusal;
use tracing::{
    Event, Level, Metadata, Subscriber,
    callsite::{DefaultCallsite, Identifier},
    field::{Field, FieldSet, Visit},
    level_filters::LevelFilter,
    metadata::Kind as MetaKind,
    span::{Attributes, Id, Record},
    subscriber::Interest,
};
use tracing_core::span::Current;
use tracing_subscriber::{
    Layer,
    layer::Context,
    registry::{LookupSpan, SpanRef},
};

static LIFECYCLE_CALLSITE: DefaultCallsite = DefaultCallsite::new(&LIFECYCLE_META);
static LIFECYCLE_META: Metadata<'static> = Metadata::new(
    "span_lifecycle",
    "ringweave::zonal",
    Level::INFO,
    Some(file!()),
    Some(line!()),
    Some(module_path!()),
    FieldSet::new(&[], tracing_core::identify_callsite!(&LIFECYCLE_CALLSITE)),
    MetaKind::SPAN,
);

const INLINE_STACK_CAP: usize = 64;
const RECENT_CACHE_CAP: usize = 16;

struct SpanStack {
    inline: [(u64, &'static Metadata<'static>); INLINE_STACK_CAP],
    len: usize,
    overflow: Vec<(u64, &'static Metadata<'static>)>,
    recent: [(u64, &'static Metadata<'static>); RECENT_CACHE_CAP],
    recent_cursor: usize,
    last_id: u64,
    last_meta: &'static Metadata<'static>,
}

impl SpanStack {
    fn new() -> Self {
        Self {
            inline: [(0, &LIFECYCLE_META); INLINE_STACK_CAP],
            len: 0,
            overflow: Vec::new(),
            recent: [(0, &LIFECYCLE_META); RECENT_CACHE_CAP],
            recent_cursor: 0,
            last_id: 0,
            last_meta: &LIFECYCLE_META,
        }
    }

    #[inline]
    fn current(&self) -> Option<(u64, &'static Metadata<'static>)> {
        if let Some(&top) = self.overflow.last() {
            Some(top)
        } else if self.len > 0 {
            Some(self.inline[self.len - 1])
        } else {
            None
        }
    }

    #[inline]
    fn current_id(&self) -> u64 {
        if !self.overflow.is_empty() {
            self.overflow[self.overflow.len() - 1].0
        } else if self.len > 0 {
            self.inline[self.len - 1].0
        } else {
            0
        }
    }

    #[inline]
    fn remember(&mut self, id: u64, meta: &'static Metadata<'static>) {
        self.last_id = id;
        self.last_meta = meta;
        let idx = self.recent_cursor;
        self.recent[idx] = (id, meta);
        self.recent_cursor = (idx + 1) & (RECENT_CACHE_CAP - 1);
    }

    #[inline]
    fn lookup_meta(&self, id: u64) -> Option<&'static Metadata<'static>> {
        if self.last_id == id {
            return Some(self.last_meta);
        }
        if self.len > 0 && self.inline[self.len - 1].0 == id {
            return Some(self.inline[self.len - 1].1);
        }
        for &(eid, meta) in &self.recent {
            if eid == id {
                return Some(meta);
            }
        }
        for &(eid, meta) in self.inline[..self.len].iter().rev() {
            if eid == id {
                return Some(meta);
            }
        }
        for &(eid, meta) in self.overflow.iter().rev() {
            if eid == id {
                return Some(meta);
            }
        }
        None
    }

    #[inline]
    fn push(&mut self, id: u64, meta: &'static Metadata<'static>) {
        self.last_id = id;
        self.last_meta = meta;
        if self.len < INLINE_STACK_CAP && self.overflow.is_empty() {
            self.inline[self.len] = (id, meta);
            self.len += 1;
        } else {
            self.overflow.push((id, meta));
        }
    }

    #[inline]
    fn pop(&mut self, id: u64) -> Option<&'static Metadata<'static>> {
        if self.overflow.is_empty() {
            if self.len > 0 && self.inline[self.len - 1].0 == id {
                self.len -= 1;
                let meta = self.inline[self.len].1;
                self.last_id = id;
                self.last_meta = meta;
                return Some(meta);
            }
        } else if let Some(&(top_id, top_meta)) = self.overflow.last()
            && top_id == id
        {
            self.overflow.pop();
            self.last_id = id;
            self.last_meta = top_meta;
            return Some(top_meta);
        }
        self.pop_out_of_order(id)
    }

    #[cold]
    fn pop_out_of_order(&mut self, id: u64) -> Option<&'static Metadata<'static>> {
        if let Some(pos) = self.overflow.iter().rposition(|&(eid, _)| eid == id) {
            let (_, meta) = self.overflow.remove(pos);
            self.last_id = id;
            self.last_meta = meta;
            return Some(meta);
        }
        if let Some(pos) = self.inline[..self.len]
            .iter()
            .rposition(|&(eid, _)| eid == id)
        {
            let (_, meta) = self.inline[pos];
            for i in pos..self.len - 1 {
                self.inline[i] = self.inline[i + 1];
            }
            self.len -= 1;
            if !self.overflow.is_empty() {
                let promoted = self.overflow.remove(0);
                self.inline[self.len] = promoted;
                self.len += 1;
            }
            self.last_id = id;
            self.last_meta = meta;
            return Some(meta);
        }
        None
    }

    fn clear(&mut self) {
        self.len = 0;
        self.overflow.clear();
        self.recent = [(0, &LIFECYCLE_META); RECENT_CACHE_CAP];
        self.recent_cursor = 0;
        self.last_id = 0;
        self.last_meta = &LIFECYCLE_META;
    }
}

struct EmitTls {
    zonal_cursor: ZonalCursor,
    spill: Vec<u8>,
}

impl EmitTls {
    fn new() -> Self {
        Self {
            zonal_cursor: ZonalCursor::default(),
            spill: Vec::with_capacity(512),
        }
    }
}

type TracingCompioEndpoint = Rc<CompioLocalEndpoint<EventSlot<TracingSite>>>;

thread_local! {
    static ACTIVE: Cell<bool> = const { Cell::new(false) };
    static HAS_COMPIO_SINK: Cell<bool> = const { Cell::new(false) };
    static COMPIO_SINK: RefCell<Option<TracingCompioEndpoint>> = const { RefCell::new(None) };
    static EMIT_TLS: RefCell<EmitTls> = RefCell::new(EmitTls::new());
    static SPAN_STACK: RefCell<SpanStack> = RefCell::new(SpanStack::new());
}

/// Scoped RAII guard installing a `!Send` thread-local `compio` `LocalBypass`
/// sink on the current OS thread.
///
/// While this guard is alive on a `compio` core thread, both
/// [`ZonalTracingSubscriber`] and [`ZonalTracingLayer`] automatically route
/// unmodified `tracing::info_span!` / `tracing::info!` calls straight into the
/// **0-atomic `!Send` `LocalBypass`** fast path!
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

/// Reset the current thread's cached [`ZonalCursor`] and span stack.
pub fn reset_thread_state() {
    EMIT_TLS.with_borrow_mut(|tls| {
        tls.zonal_cursor.reset();
        tls.spill.clear();
    });
    SPAN_STACK.with_borrow_mut(SpanStack::clear);
}

struct ReentrancyGuard;
impl ReentrancyGuard {
    #[inline(always)]
    fn enter() -> Option<Self> {
        if ACTIVE.with(|f| f.replace(true)) {
            return None;
        }
        Some(Self)
    }
}
impl Drop for ReentrancyGuard {
    #[inline(always)]
    fn drop(&mut self) {
        ACTIVE.with(|f| f.set(false));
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

#[inline(always)]
fn dispatch_slot(
    zonal_pool: Option<&Arc<ZonalPool<EventSlot<TracingSite>>>>,
    policy: DeliveryPolicy,
    drops: &DropStats,
    zonal_cursor: &mut ZonalCursor,
    slot: EventSlot<TracingSite>,
    spill: &[u8],
) {
    // Fast path 1: Thread-local `!Send` compio LocalBypass (0 atomics!).
    if HAS_COMPIO_SINK.with(Cell::get) {
        let res = COMPIO_SINK.with_borrow(|opt| {
            opt.as_ref()
                .map(|ep| ep.emit_local(slot, spill))
        });
        if let Some(r) = res {
            if let Err(reason) = r {
                record_drop(drops, reason);
            }
            return;
        }
    }

    // Fast path 2: Elastic ZonalPool with grant-boundary `rseq` CPU sampling.
    let Some(zp) = zonal_pool else {
        return;
    };
    let res = match policy {
        DeliveryPolicy::Observability => zp.try_emit(zonal_cursor, slot, spill),
        DeliveryPolicy::Authoritative => zp.emit_blocking(zonal_cursor, slot, spill),
    };
    if let Err(reason) = res {
        if reason == Refusal::WrongRun {
            zonal_cursor.reset();
            let retry = match policy {
                DeliveryPolicy::Observability => zp.try_emit(zonal_cursor, slot, spill),
                DeliveryPolicy::Authoritative => zp.emit_blocking(zonal_cursor, slot, spill),
            };
            if let Err(r2) = retry {
                record_drop(drops, r2);
            }
        } else {
            record_drop(drops, reason);
        }
    }
}

#[derive(Clone, Copy)]
struct CloneEntry {
    refs: u32,
    meta: &'static Metadata<'static>,
}

/// Zero-`Registry` [`tracing::Subscriber`] supporting BOTH:
/// - thread-local `!Send` `compio` [`LocalBypass`](crate::compio_core::LocalBypass) (auto-detected), and
/// - elastic [`ZonalPool`] with grant-boundary `rseq` CPU sampling.
pub struct ZonalTracingSubscriber<C> {
    zonal_pool: Option<Arc<ZonalPool<EventSlot<TracingSite>>>>,
    clock: C,
    policy: DeliveryPolicy,
    render_debug: bool,
    max_level: LevelFilter,
    drops: Arc<DropStats>,
    active_clones: AtomicUsize,
    clone_table: Mutex<HashMap<u64, CloneEntry>>,
    callsites: RwLock<HashMap<Identifier, &'static Metadata<'static>>>,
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
        Self::build(Some(zonal_pool), clock, policy, render_debug)
    }

    /// Construct a subscriber for pure thread-per-core `compio` deployments
    /// where every emitting thread installs a [`CompioLocalSinkGuard`].
    pub fn compio_local_only(clock: C, render_debug: bool) -> Self {
        Self::build(None, clock, DeliveryPolicy::Observability, render_debug)
    }

    fn build(
        zonal_pool: Option<Arc<ZonalPool<EventSlot<TracingSite>>>>,
        clock: C,
        policy: DeliveryPolicy,
        render_debug: bool,
    ) -> Self {
        Self {
            zonal_pool,
            clock,
            policy,
            render_debug,
            max_level: LevelFilter::TRACE,
            drops: Arc::new(DropStats::default()),
            active_clones: AtomicUsize::new(0),
            clone_table: Mutex::new(HashMap::new()),
            callsites: RwLock::new(HashMap::new()),
        }
    }

    pub fn with_max_level(mut self, max_level: LevelFilter) -> Self {
        self.max_level = max_level;
        self
    }

    pub fn drop_stats(&self) -> Arc<DropStats> {
        self.drops.clone()
    }

    #[inline(always)]
    fn push_empty(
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
        EMIT_TLS.with_borrow_mut(|tls| {
            dispatch_slot(
                self.zonal_pool.as_ref(),
                self.policy,
                &self.drops,
                &mut tls.zonal_cursor,
                slot,
                &[],
            );
        });
    }

    #[inline(always)]
    fn emit_with_fields(
        &self,
        site: &'static Metadata<'static>,
        kind: Kind,
        stamp: u64,
        related: u64,
        resolve_callsite_if_fallback: bool,
        record: impl FnOnce(&mut dyn Visit),
    ) {
        let timestamp = self.clock.now();
        EMIT_TLS.with_borrow_mut(|tls| {
            tls.spill.clear();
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
            let mut first_callsite = None;
            {
                let mut visitor = SpillVisitor {
                    slot: &mut slot,
                    spill: &mut tls.spill,
                    render_debug: self.render_debug,
                    capture_callsite: resolve_callsite_if_fallback,
                    first_callsite: &mut first_callsite,
                };
                record(&mut visitor);
            }
            slot.spill_bytes = tls.spill.len() as u16;
            if kind == Kind::Record && slot.count == 0 && slot.spill_fields == 0 {
                return;
            }
            if resolve_callsite_if_fallback
                && let Some(cs) = first_callsite
                && let Some(resolved) = self.lookup_callsite(&cs)
            {
                slot.site = TracingSite(resolved);
            }
            dispatch_slot(
                self.zonal_pool.as_ref(),
                self.policy,
                &self.drops,
                &mut tls.zonal_cursor,
                slot,
                tls.spill.as_slice(),
            );
        });
    }

    #[cold]
    fn lookup_clone_meta(&self, span_key: u64) -> Option<&'static Metadata<'static>> {
        let map = self.clone_table.lock().unwrap_or_else(|e| e.into_inner());
        map.get(&span_key).map(|e| e.meta)
    }

    #[cold]
    fn lookup_callsite(&self, cs: &Identifier) -> Option<&'static Metadata<'static>> {
        let map = self.callsites.read().unwrap_or_else(|e| e.into_inner());
        map.get(cs).copied()
    }

    #[inline]
    fn resolve_meta(&self, span_key: u64) -> (&'static Metadata<'static>, bool) {
        if let Some(meta) = SPAN_STACK.with_borrow(|s| s.lookup_meta(span_key)) {
            return (meta, false);
        }
        if self.active_clones.load(Ordering::Acquire) != 0
            && let Some(meta) = self.lookup_clone_meta(span_key)
        {
            return (meta, false);
        }
        (&LIFECYCLE_META, true)
    }

    #[cold]
    fn try_close_cloned(&self, span_key: u64) -> (bool, Option<&'static Metadata<'static>>) {
        let mut map = self.clone_table.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = map.get_mut(&span_key) {
            entry.refs -= 1;
            if entry.refs > 0 {
                return (false, None);
            }
            let meta = entry.meta;
            map.remove(&span_key);
            self.active_clones.fetch_sub(1, Ordering::Release);
            return (true, Some(meta));
        }
        (true, None)
    }
}

impl<C: Clock + 'static> Subscriber for ZonalTracingSubscriber<C> {
    fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
        if let Ok(mut map) = self.callsites.write() {
            map.entry(metadata.callsite()).or_insert(metadata);
        }
        if *metadata.level() > self.max_level {
            Interest::never()
        } else {
            Interest::always()
        }
    }

    #[inline]
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        *metadata.level() <= self.max_level
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(self.max_level)
    }

    #[inline]
    fn new_span(&self, attrs: &Attributes<'_>) -> Id {
        let key = next_stamp();
        let meta = attrs.metadata();
        let Some(_guard) = ReentrancyGuard::enter() else {
            return Id::from_u64(key);
        };
        let parent = SPAN_STACK.with_borrow_mut(|s| {
            let p = if attrs.is_root() {
                0
            } else if let Some(explicit) = attrs.parent() {
                explicit.into_u64()
            } else {
                s.current_id()
            };
            s.remember(key, meta);
            p
        });
        self.emit_with_fields(meta, Kind::Open, key, parent, false, |v| attrs.record(v));
        Id::from_u64(key)
    }

    #[inline]
    fn record(&self, span: &Id, values: &Record<'_>) {
        let Some(_guard) = ReentrancyGuard::enter() else {
            return;
        };
        let span_key = span.into_u64();
        let (meta, is_fallback) = self.resolve_meta(span_key);
        self.emit_with_fields(
            meta,
            Kind::Record,
            next_stamp(),
            span_key,
            is_fallback,
            |v| values.record(v),
        );
    }

    #[inline]
    fn record_follows_from(&self, span: &Id, follows: &Id) {
        let Some(_guard) = ReentrancyGuard::enter() else {
            return;
        };
        let slot = EventSlot {
            site: TracingSite(&LIFECYCLE_META),
            timestamp: self.clock.now(),
            stamp: next_stamp(),
            related: span.into_u64(),
            v0: follows.into_u64(),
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
        EMIT_TLS.with_borrow_mut(|tls| {
            dispatch_slot(
                self.zonal_pool.as_ref(),
                self.policy,
                &self.drops,
                &mut tls.zonal_cursor,
                slot,
                &[],
            );
        });
    }

    #[inline]
    fn event(&self, event: &Event<'_>) {
        let Some(_guard) = ReentrancyGuard::enter() else {
            return;
        };
        let stamp = next_stamp();
        let parent = if event.is_root() {
            0
        } else if let Some(explicit) = event.parent() {
            explicit.into_u64()
        } else {
            SPAN_STACK.with_borrow(SpanStack::current_id)
        };
        self.emit_with_fields(event.metadata(), Kind::Event, stamp, parent, false, |v| {
            event.record(v);
        });
    }

    #[inline]
    fn enter(&self, span: &Id) {
        let span_key = span.into_u64();
        let (meta, _) = self.resolve_meta(span_key);
        SPAN_STACK.with_borrow_mut(|s| s.push(span_key, meta));
        let Some(_guard) = ReentrancyGuard::enter() else {
            return;
        };
        self.push_empty(meta, Kind::Enter, next_stamp(), span_key);
    }

    #[inline]
    fn exit(&self, span: &Id) {
        let span_key = span.into_u64();
        let meta = SPAN_STACK
            .with_borrow_mut(|s| s.pop(span_key))
            .unwrap_or_else(|| self.resolve_meta(span_key).0);
        let Some(_guard) = ReentrancyGuard::enter() else {
            return;
        };
        self.push_empty(meta, Kind::Exit, next_stamp(), span_key);
    }

    #[cold]
    fn clone_span(&self, id: &Id) -> Id {
        let span_key = id.into_u64();
        let meta = SPAN_STACK
            .with_borrow(|s| s.lookup_meta(span_key))
            .unwrap_or(&LIFECYCLE_META);
        let mut map = self.clone_table.lock().unwrap_or_else(|e| e.into_inner());
        map.entry(span_key)
            .and_modify(|e| {
                e.refs = e.refs.saturating_add(1);
                if std::ptr::eq(e.meta, &LIFECYCLE_META) && !std::ptr::eq(meta, &LIFECYCLE_META) {
                    e.meta = meta;
                }
            })
            .or_insert_with(|| {
                self.active_clones.fetch_add(1, Ordering::Release);
                CloneEntry { refs: 2, meta }
            });
        id.clone()
    }

    #[inline]
    fn try_close(&self, id: Id) -> bool {
        let span_key = id.into_u64();
        let cloned_meta = if self.active_clones.load(Ordering::Acquire) != 0 {
            let (should_close, meta) = self.try_close_cloned(span_key);
            if !should_close {
                return false;
            }
            meta
        } else {
            None
        };
        let meta = cloned_meta
            .or_else(|| SPAN_STACK.with_borrow(|s| s.lookup_meta(span_key)))
            .unwrap_or(&LIFECYCLE_META);
        if let Some(_guard) = ReentrancyGuard::enter() {
            self.push_empty(meta, Kind::Close, next_stamp(), span_key);
        }
        true
    }

    #[inline]
    fn current_span(&self) -> Current {
        SPAN_STACK.with_borrow(|s| match s.current() {
            Some((id, meta)) => Current::new(Id::from_u64(id), meta),
            None => Current::none(),
        })
    }
}

// =============================================================================
// Thin `tracing_subscriber::Layer` for standard `Registry` ecosystem composition
// =============================================================================

#[derive(Clone, Copy)]
struct Tracked {
    key: u64,
}

fn tracked<'a, S: LookupSpan<'a>>(span: &SpanRef<'a, S>) -> Option<Tracked> {
    span.extensions().get::<Tracked>().copied()
}

/// Thin [`tracing_subscriber::Layer`] proving standard `Registry` composition
/// works cleanly on top of BOTH [`ZonalPool`] AND `!Send` `compio` `LocalBypass`.
pub struct ZonalTracingLayer<C> {
    zonal_pool: Option<Arc<ZonalPool<EventSlot<TracingSite>>>>,
    clock: C,
    policy: DeliveryPolicy,
    render_debug: bool,
    drops: Arc<DropStats>,
}

impl<C: Clock> ZonalTracingLayer<C> {
    pub fn zonal(
        zonal_pool: Arc<ZonalPool<EventSlot<TracingSite>>>,
        clock: C,
        policy: DeliveryPolicy,
        render_debug: bool,
    ) -> Self {
        Self {
            zonal_pool: Some(zonal_pool),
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
    fn emit(
        &self,
        site: &'static Metadata<'static>,
        kind: Kind,
        stamp: u64,
        related: u64,
        record: impl FnOnce(&mut dyn Visit),
    ) {
        let timestamp = self.clock.now();
        EMIT_TLS.with_borrow_mut(|tls| {
            tls.spill.clear();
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
            let mut unused_cs = None;
            {
                let mut visitor = SpillVisitor {
                    slot: &mut slot,
                    spill: &mut tls.spill,
                    render_debug: self.render_debug,
                    capture_callsite: false,
                    first_callsite: &mut unused_cs,
                };
                record(&mut visitor);
            }
            slot.spill_bytes = tls.spill.len() as u16;
            if kind == Kind::Record && slot.count == 0 && slot.spill_fields == 0 {
                return;
            }
            dispatch_slot(
                self.zonal_pool.as_ref(),
                self.policy,
                &self.drops,
                &mut tls.zonal_cursor,
                slot,
                tls.spill.as_slice(),
            );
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
        let _guard = ReentrancyGuard::enter();
        if _guard.is_none() && kind != Kind::Close {
            return;
        }
        let Some(span) = ctx.span(id) else { return };
        if let Some(t) = tracked(&span) {
            self.emit(span.metadata(), kind, next_stamp(), t.key, record);
        }
    }
}

impl<S, C> Layer<S> for ZonalTracingLayer<C>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    C: Clock + 'static,
{
    #[inline]
    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let Some(_guard) = ReentrancyGuard::enter() else {
            return;
        };
        let parent = ctx
            .event_span(event)
            .and_then(|s| tracked(&s))
            .map_or(0, |t| t.key);
        self.emit(event.metadata(), Kind::Event, next_stamp(), parent, |v| {
            event.record(v);
        });
    }

    #[inline]
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let Some(_guard) = ReentrancyGuard::enter() else {
            return;
        };
        let key = next_stamp();
        let Some(span) = ctx.span(id) else { return };
        let parent = span
            .parent()
            .and_then(|s| tracked(&s))
            .map_or(0, |s| s.key);
        span.extensions_mut().insert(Tracked { key });
        self.emit(attrs.metadata(), Kind::Open, key, parent, |v| {
            attrs.record(v);
        });
    }

    #[inline]
    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, S>) {
        self.transition(id, ctx, Kind::Record, |v| values.record(v));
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

// =============================================================================
// Shared Zero-Alloc Field Visitor
// =============================================================================

struct SpillVisitor<'a> {
    slot: &'a mut EventSlot<TracingSite>,
    spill: &'a mut Vec<u8>,
    render_debug: bool,
    capture_callsite: bool,
    first_callsite: &'a mut Option<Identifier>,
}

impl SpillVisitor<'_> {
    #[inline]
    fn note_field(&mut self, f: &Field) {
        if self.capture_callsite && self.first_callsite.is_none() {
            *self.first_callsite = Some(f.callsite());
        }
    }

    #[inline]
    fn put_scalar(&mut self, f: &Field, tag: ScalarTag, spill_tag: SpillTag, bits: u64) {
        self.note_field(f);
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
    fn record_u128(&mut self, f: &Field, value: u128) {
        self.put_scalar(f, ScalarTag::U64, SpillTag::U64, value as u64);
    }

    #[inline]
    fn record_i128(&mut self, f: &Field, value: i128) {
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
        let fidx = f.index();
        if fidx >= 255 {
            return;
        }
        if push_spill_field(self.spill, fidx as u8, SpillTag::Utf8, value.as_bytes()) {
            self.slot.spill_fields = self.slot.spill_fields.saturating_add(1);
        }
    }

    #[inline]
    fn record_bytes(&mut self, f: &Field, value: &[u8]) {
        self.note_field(f);
        let fidx = f.index();
        if fidx >= 255 {
            return;
        }
        if push_spill_field(self.spill, fidx as u8, SpillTag::Bytes, value) {
            self.slot.spill_fields = self.slot.spill_fields.saturating_add(1);
        }
    }

    #[inline]
    fn record_debug(&mut self, f: &Field, value: &dyn fmt::Debug) {
        self.note_field(f);
        if !self.render_debug {
            return;
        }
        let fidx = f.index();
        if fidx >= 255 {
            return;
        }
        let header_pos = self.spill.len();
        if header_pos + 4 > usize::from(u16::MAX) {
            return;
        }
        self.spill.push(fidx as u8);
        self.spill.push(SpillTag::Utf8 as u8);
        self.spill.extend_from_slice(&0u16.to_le_bytes());

        struct BufWriter<'a>(&'a mut Vec<u8>);
        impl Write for BufWriter<'_> {
            fn write_str(&mut self, s: &str) -> fmt::Result {
                let avail = usize::from(u16::MAX).saturating_sub(self.0.len());
                let take = s.len().min(avail);
                self.0.extend_from_slice(&s.as_bytes()[..take]);
                Ok(())
            }
        }
        let _ = write!(BufWriter(self.spill), "{value:?}");
        let payload_len = self.spill.len() - (header_pos + 4);
        if let Ok(len16) = u16::try_from(payload_len) {
            self.spill[header_pos + 2..header_pos + 4].copy_from_slice(&len16.to_le_bytes());
            self.slot.spill_fields = self.slot.spill_fields.saturating_add(1);
        } else {
            self.spill.truncate(header_pos);
        }
    }
}
