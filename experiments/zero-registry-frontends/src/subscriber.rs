//! Axis 4B: Zero-`Registry` [`tracing::Subscriber`] (`RingweaveSubscriber`).
//!
//! Eliminates `tracing_subscriber::Registry` (`sharded-slab`, per-span `RwLock`,
//! and per-span `Box<Tracked>` heap allocation) by encoding Ringweave's 64-bit
//! `(thread_idx << 48) | ordinal` stamp directly into [`tracing::span::Id`].
//!
//! # Hot-Path Properties
//! - `new_span`: generates `stamp = trace_event::next_stamp()` (always `>= 1`),
//!   resolves parent from explicit parent or a fixed 64-entry TLS stack, emits
//!   `Kind::Open`, and returns `Id::from_u64(stamp)` — **zero heap allocs,
//!   zero global locks, zero slab lookups**.
//! - `enter` / `exit` / `try_close`: emit compact 0-field `EventSlot`s without
//!   touching `SPILL_SCRATCH` or `dyn Visit`.
//! - `clone_span` / `try_close`: uses a single `Acquire` load of `active_clones`
//!   (`0` on uncloned sync spans -> zero locks/RMWs) and falls back to a cold
//!   reference-count map only when `clone_span` has actually been invoked.

use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    fmt::{self, Write},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicU8, AtomicUsize, Ordering},
    },
};
use trace_capture::{DeliveryPolicy, DropStats, TracingSite};
use trace_event::{
    Clock, EventSlot, Kind, ScalarTag, SpillTag, next_stamp, push_spill_field,
};
use trace_lease::{Cursor, Pool, Refusal, ShardedPool};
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

// Static fallback metadata used only when a span is moved (without cloning)
// across threads and closed/entered on a thread that did not create it.
static LIFECYCLE_CALLSITE: DefaultCallsite = DefaultCallsite::new(&LIFECYCLE_META);
static LIFECYCLE_META: Metadata<'static> = Metadata::new(
    "span_lifecycle",
    "ringweave::span",
    Level::INFO,
    Some(file!()),
    Some(line!()),
    Some(module_path!()),
    FieldSet::new(&[], tracing_core::identify_callsite!(&LIFECYCLE_CALLSITE)),
    MetaKind::SPAN,
);

// Static metadata for `record_follows_from(span, follows)` links emitted as
// `Kind::Record` with `v0 = follows.into_u64()`.
static FOLLOWS_FROM_CALLSITE: DefaultCallsite = DefaultCallsite::new(&FOLLOWS_FROM_META);
static FOLLOWS_FROM_META: Metadata<'static> = Metadata::new(
    "follows_from",
    "ringweave::span",
    Level::INFO,
    Some(file!()),
    Some(line!()),
    Some(module_path!()),
    FieldSet::new(
        &["follows_from"],
        tracing_core::identify_callsite!(&FOLLOWS_FROM_CALLSITE),
    ),
    MetaKind::SPAN,
);

/// Static fallback metadata emitted for cross-thread moved span transitions
/// when the original span metadata is not present in TLS or clone tracking.
#[inline]
pub fn lifecycle_fallback_metadata() -> &'static Metadata<'static> {
    &LIFECYCLE_META
}

/// Static metadata emitted by [`Subscriber::record_follows_from`].
#[inline]
pub fn follows_from_metadata() -> &'static Metadata<'static> {
    &FOLLOWS_FROM_META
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
        for &(entry_id, meta) in &self.recent {
            if entry_id == id {
                return Some(meta);
            }
        }
        for &(entry_id, meta) in self.inline[..self.len].iter().rev() {
            if entry_id == id {
                return Some(meta);
            }
        }
        for &(entry_id, meta) in self.overflow.iter().rev() {
            if entry_id == id {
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
        // Common LIFO fast path.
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
    cursor: Cursor,
    spill: Vec<u8>,
}

impl EmitTls {
    fn new() -> Self {
        Self {
            cursor: Cursor::default(),
            spill: Vec::with_capacity(512),
        }
    }
}

thread_local! {
    static ACTIVE: Cell<bool> = const { Cell::new(false) };
    static EMIT_TLS: RefCell<EmitTls> = RefCell::new(EmitTls::new());
    static SPAN_STACK: RefCell<SpanStack> = RefCell::new(SpanStack::new());
}

/// Reset the current thread's cached TLS [`Cursor`] and span stack (useful in
/// tests when switching between subscribers/pools on the same OS thread).
pub fn reset_thread_state() {
    EMIT_TLS.with_borrow_mut(|tls| {
        tls.cursor = Cursor::default();
        tls.spill.clear();
    });
    SPAN_STACK.with_borrow_mut(SpanStack::clear);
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

#[derive(Clone, Copy)]
struct CloneEntry {
    /// Total live handle count (original + clones; >= 1 while present in map).
    refs: u32,
    meta: &'static Metadata<'static>,
}

/// Zero-`Registry` [`tracing::Subscriber`] emitting `EventSlot<TracingSite>`
/// directly into a single [`Pool`] or multi-shard [`ShardedPool`].
pub struct RingweaveSubscriber<C> {
    target: TargetPool,
    clock: C,
    policy: DeliveryPolicy,
    render_debug: bool,
    max_level: LevelFilter,
    /// Optional dynamic dormant-probe tap gate (Axis 4C interop). When `Some`,
    /// `enabled()` returns `false` whenever the relaxed mask is `0`.
    tap_gate: Option<Arc<AtomicU8>>,
    drops: Arc<DropStats>,
    /// Number of currently live span IDs that have been cloned at least once.
    /// Zero on uncloned sync workloads so `try_close` skips locking completely.
    active_clones: AtomicUsize,
    clone_table: Mutex<HashMap<u64, CloneEntry>>,
    /// Cold callsite registry populated once per static callsite in
    /// `register_callsite`, used to recover exact metadata if a moved span
    /// records fields on another thread without being cloned.
    callsites: RwLock<HashMap<Identifier, &'static Metadata<'static>>>,
}

impl<C: Clock> RingweaveSubscriber<C> {
    pub fn single(
        pool: Arc<Pool<EventSlot<TracingSite>>>,
        clock: C,
        policy: DeliveryPolicy,
        render_debug: bool,
    ) -> Self {
        Self::build(TargetPool::Single(pool), clock, policy, render_debug)
    }

    pub fn sharded(
        pool: Arc<ShardedPool<EventSlot<TracingSite>>>,
        clock: C,
        policy: DeliveryPolicy,
        render_debug: bool,
    ) -> Self {
        Self::build(TargetPool::Sharded(pool), clock, policy, render_debug)
    }

    fn build(target: TargetPool, clock: C, policy: DeliveryPolicy, render_debug: bool) -> Self {
        Self {
            target,
            clock,
            policy,
            render_debug,
            max_level: LevelFilter::TRACE,
            tap_gate: None,
            drops: Arc::new(DropStats::default()),
            active_clones: AtomicUsize::new(0),
            clone_table: Mutex::new(HashMap::new()),
            callsites: RwLock::new(HashMap::new()),
        }
    }

    /// Set the maximum verbosity level enabled by this subscriber.
    pub fn with_max_level(mut self, max_level: LevelFilter) -> Self {
        self.max_level = max_level;
        self
    }

    /// Attach a dynamic `AtomicU8` tap gate checked by [`Subscriber::enabled`].
    ///
    /// When set, `register_callsite` returns `Interest::sometimes()` for sites
    /// within `max_level` so toggling the mask takes effect without rebuilding
    /// the global interest cache.
    pub fn with_tap_gate(mut self, gate: Arc<AtomicU8>) -> Self {
        self.tap_gate = Some(gate);
        self
    }

    pub fn drop_stats(&self) -> Arc<DropStats> {
        self.drops.clone()
    }

    pub fn active_cloned_spans(&self) -> usize {
        self.active_clones.load(Ordering::Acquire)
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
                    record_drop(&self.drops, r2);
                }
            } else {
                record_drop(&self.drops, reason);
            }
        }
    }

    #[inline]
    fn push_slot(&self, slot: EventSlot<TracingSite>, spill: &[u8]) {
        EMIT_TLS.with_borrow_mut(|tls| self.push_with_cursor(&mut tls.cursor, slot, spill));
    }

    #[inline]
    fn emit_empty(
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
        self.push_slot(slot, &[]);
    }

    #[inline]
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
            self.push_with_cursor(&mut tls.cursor, slot, tls.spill.as_slice());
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
        // Span was never cloned; another unrelated span happens to be cloned.
        (true, None)
    }
}

impl<C: Clock + 'static> Subscriber for RingweaveSubscriber<C> {
    fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
        if let Ok(mut map) = self.callsites.write() {
            map.entry(metadata.callsite()).or_insert(metadata);
        }
        if *metadata.level() > self.max_level {
            return Interest::never();
        }
        if self.tap_gate.is_some() {
            Interest::sometimes()
        } else {
            Interest::always()
        }
    }

    #[inline]
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        if *metadata.level() > self.max_level {
            return false;
        }
        if let Some(gate) = &self.tap_gate {
            return gate.load(Ordering::Relaxed) != 0;
        }
        true
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(self.max_level)
    }

    #[inline]
    fn new_span(&self, attrs: &Attributes<'_>) -> Id {
        let key = next_stamp();
        let meta = attrs.metadata();
        let Some(_guard) = Guard::enter() else {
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
        let Some(_guard) = Guard::enter() else {
            return;
        };
        let span_key = span.into_u64();
        let (meta, is_fallback) = self.resolve_meta(span_key);
        let stamp = next_stamp();
        self.emit_with_fields(meta, Kind::Record, stamp, span_key, is_fallback, |v| {
            values.record(v);
        });
    }

    #[inline]
    fn record_follows_from(&self, span: &Id, follows: &Id) {
        let Some(_guard) = Guard::enter() else {
            return;
        };
        let slot = EventSlot {
            site: TracingSite(&FOLLOWS_FROM_META),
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
        self.push_slot(slot, &[]);
    }

    #[inline]
    fn event(&self, event: &Event<'_>) {
        let Some(_guard) = Guard::enter() else {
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
        let Some(_guard) = Guard::enter() else {
            return;
        };
        self.emit_empty(meta, Kind::Enter, next_stamp(), span_key);
    }

    #[inline]
    fn exit(&self, span: &Id) {
        let span_key = span.into_u64();
        let meta = SPAN_STACK
            .with_borrow_mut(|s| s.pop(span_key))
            .unwrap_or_else(|| self.resolve_meta(span_key).0);
        let Some(_guard) = Guard::enter() else {
            return;
        };
        self.emit_empty(meta, Kind::Exit, next_stamp(), span_key);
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

        if let Some(_guard) = Guard::enter() {
            self.emit_empty(meta, Kind::Close, next_stamp(), span_key);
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
        }
    }

    #[inline]
    fn record_bytes(&mut self, f: &Field, value: &[u8]) {
        self.note_field(f);
        if f.index() < 255
            && push_spill_field(self.spill, f.index() as u8, SpillTag::Bytes, value)
        {
            self.slot.spill_fields = self.slot.spill_fields.saturating_add(1);
        }
    }

    fn record_debug(&mut self, f: &Field, value: &dyn fmt::Debug) {
        self.note_field(f);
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
