//! Zero-`Registry` [`tracing::Subscriber`] (`RingweaveSubscriber`).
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
//!   touching the spill scratch buffer or `dyn Visit`.
//! - `clone_span` / `try_close`: uses a single `Acquire` load of `active_clones`
//!   (`0` on uncloned sync spans -> zero locks/RMWs) and falls back to a cold
//!   reference-count map only when `clone_span` has actually been invoked.

use crate::{CaptureCore, DeliveryPolicy, DropStats, EmitSink, Guard, PoolSink, TracingSite};
use std::{
    cell::RefCell,
    collections::HashMap,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering},
    },
};
use trace_event::{Clock, EventSlot, Kind, next_stamp};
use trace_lease::{Pool, ShardedPool};
use tracing::{
    Event, Level, Metadata, Subscriber,
    callsite::{DefaultCallsite, Identifier},
    field::FieldSet,
    metadata::{Kind as MetaKind, LevelFilter},
    span::{Attributes, Id, Record},
    subscriber::Interest,
};
use tracing_core::span::Current;

// Static fallback metadata used only when a span is moved (without cloning)
// across threads and entered/exited/closed on a thread that did not create it.
static LIFECYCLE_CALLSITE: DefaultCallsite = DefaultCallsite::new(&LIFECYCLE_META);
static LIFECYCLE_META: Metadata<'static> = Metadata::new(
    "span_lifecycle",
    "trace_capture",
    Level::INFO,
    Some(file!()),
    Some(line!()),
    Some(module_path!()),
    FieldSet::new(&[], Identifier(&LIFECYCLE_CALLSITE)),
    MetaKind::SPAN,
);

/// Static fallback metadata emitted for cross-thread moved span transitions
/// when the original span metadata is not present in TLS or clone tracking.
#[inline]
pub fn lifecycle_fallback_metadata() -> &'static Metadata<'static> {
    &LIFECYCLE_META
}

static NEXT_SUBSCRIBER_ID: AtomicU64 = AtomicU64::new(1);

const INLINE_STACK_CAP: usize = 64;
const RECENT_CACHE_CAP: usize = 16;
const META_ID_CACHE_CAP: usize = 8;
const MAX_INLINE_META_ID: usize = 4094;
const META_ID_SHIFT: u32 = 36;
const META_ID_MASK: u64 = 0xFFF;
const OVERFLOW_META_TAG: u64 = 0xFFF;
const LOW36_MASK: u64 = (1u64 << META_ID_SHIFT) - 1;
const THREAD_PREFIX_MASK: u64 = 0xFFFF_u64 << 48;
const STAMP_MASK: u64 = THREAD_PREFIX_MASK | LOW36_MASK;
const ORDINAL_MASK: u64 = 0x0000_FFFF_FFFF_FFFF;

#[inline(always)]
fn is_overflow_id(raw_id: u64) -> bool {
    ((raw_id >> META_ID_SHIFT) & META_ID_MASK) == OVERFLOW_META_TAG
}

#[inline(always)]
fn unpack_stamp(packed_id: u64) -> u64 {
    packed_id & STAMP_MASK
}

#[derive(Clone, Copy)]
struct StackEntry {
    raw_id: u64,
    full_stamp: u64,
    meta: &'static Metadata<'static>,
}

const EMPTY_STACK_ENTRY: StackEntry = StackEntry {
    raw_id: 0,
    full_stamp: 0,
    meta: &LIFECYCLE_META,
};

struct SpanStack {
    inline: [StackEntry; INLINE_STACK_CAP],
    len: usize,
    overflow: Vec<StackEntry>,
    recent: [StackEntry; RECENT_CACHE_CAP],
    recent_cursor: usize,
    last: StackEntry,
}

impl SpanStack {
    fn new() -> Self {
        Self {
            inline: [EMPTY_STACK_ENTRY; INLINE_STACK_CAP],
            len: 0,
            overflow: Vec::new(),
            recent: [EMPTY_STACK_ENTRY; RECENT_CACHE_CAP],
            recent_cursor: 0,
            last: EMPTY_STACK_ENTRY,
        }
    }

    #[inline]
    fn current(&self) -> Option<(u64, &'static Metadata<'static>)> {
        if let Some(&top) = self.overflow.last() {
            Some((top.raw_id, top.meta))
        } else if self.len > 0 {
            let top = self.inline[self.len - 1];
            Some((top.raw_id, top.meta))
        } else {
            None
        }
    }

    #[inline]
    fn current_stamp(&self) -> u64 {
        if let Some(&top) = self.overflow.last() {
            top.full_stamp
        } else if self.len > 0 {
            self.inline[self.len - 1].full_stamp
        } else {
            0
        }
    }

    #[inline]
    fn remember(&mut self, raw_id: u64, full_stamp: u64, meta: &'static Metadata<'static>) {
        let entry = StackEntry {
            raw_id,
            full_stamp,
            meta,
        };
        self.last = entry;
        let idx = self.recent_cursor;
        self.recent[idx] = entry;
        self.recent_cursor = (idx + 1) & (RECENT_CACHE_CAP - 1);
    }

    #[inline]
    fn lookup_span(&self, raw_id: u64) -> Option<(u64, &'static Metadata<'static>)> {
        if self.last.raw_id == raw_id {
            return Some((self.last.full_stamp, self.last.meta));
        }
        if self.len > 0 && self.inline[self.len - 1].raw_id == raw_id {
            let e = self.inline[self.len - 1];
            return Some((e.full_stamp, e.meta));
        }
        for &e in &self.recent {
            if e.raw_id == raw_id {
                return Some((e.full_stamp, e.meta));
            }
        }
        for &e in self.inline[..self.len].iter().rev() {
            if e.raw_id == raw_id {
                return Some((e.full_stamp, e.meta));
            }
        }
        for &e in self.overflow.iter().rev() {
            if e.raw_id == raw_id {
                return Some((e.full_stamp, e.meta));
            }
        }
        None
    }

    #[inline]
    fn push(&mut self, raw_id: u64, full_stamp: u64, meta: &'static Metadata<'static>) {
        let entry = StackEntry {
            raw_id,
            full_stamp,
            meta,
        };
        self.last = entry;
        if self.len < INLINE_STACK_CAP && self.overflow.is_empty() {
            self.inline[self.len] = entry;
            self.len += 1;
        } else {
            self.overflow.push(entry);
        }
    }

    #[inline]
    fn pop(&mut self, raw_id: u64) -> Option<(u64, &'static Metadata<'static>)> {
        // Common LIFO fast path.
        if self.overflow.is_empty() {
            if self.len > 0 && self.inline[self.len - 1].raw_id == raw_id {
                self.len -= 1;
                let e = self.inline[self.len];
                self.last = e;
                return Some((e.full_stamp, e.meta));
            }
        } else if let Some(&top) = self.overflow.last()
            && top.raw_id == raw_id
        {
            self.overflow.pop();
            self.last = top;
            return Some((top.full_stamp, top.meta));
        }
        self.pop_out_of_order(raw_id)
    }

    #[cold]
    fn pop_out_of_order(&mut self, raw_id: u64) -> Option<(u64, &'static Metadata<'static>)> {
        if let Some(pos) = self.overflow.iter().rposition(|e| e.raw_id == raw_id) {
            let e = self.overflow.remove(pos);
            self.last = e;
            return Some((e.full_stamp, e.meta));
        }
        if let Some(pos) = self.inline[..self.len]
            .iter()
            .rposition(|e| e.raw_id == raw_id)
        {
            let e = self.inline[pos];
            for i in pos..self.len - 1 {
                self.inline[i] = self.inline[i + 1];
            }
            self.len -= 1;
            if !self.overflow.is_empty() {
                let promoted = self.overflow.remove(0);
                self.inline[self.len] = promoted;
                self.len += 1;
            }
            self.last = e;
            return Some((e.full_stamp, e.meta));
        }
        None
    }
}

struct SubscriberStacks {
    /// Per-subscriber entered-span stacks on this thread (typically 1–2 entries).
    entries: Vec<(u64, SpanStack)>,
    meta_ids: [(u64, usize, u16); META_ID_CACHE_CAP],
    meta_id_cursor: usize,
    last_meta_sub: u64,
    last_meta_ptr: usize,
    last_meta_id: u16,
}

impl SubscriberStacks {
    fn new() -> Self {
        Self {
            entries: Vec::new(),
            meta_ids: [(0, 0, 0); META_ID_CACHE_CAP],
            meta_id_cursor: 0,
            last_meta_sub: 0,
            last_meta_ptr: 0,
            last_meta_id: 0,
        }
    }

    #[inline]
    fn get(&self, sub_id: u64) -> Option<&SpanStack> {
        for (id, stack) in &self.entries {
            if *id == sub_id {
                return Some(stack);
            }
        }
        None
    }

    #[inline]
    fn get_mut_existing(&mut self, sub_id: u64) -> Option<&mut SpanStack> {
        for (id, stack) in &mut self.entries {
            if *id == sub_id {
                return Some(stack);
            }
        }
        None
    }

    #[inline]
    fn get_or_insert(&mut self, sub_id: u64) -> &mut SpanStack {
        if let Some(pos) = self.entries.iter().position(|(id, _)| *id == sub_id) {
            return &mut self.entries[pos].1;
        }
        self.entries.push((sub_id, SpanStack::new()));
        &mut self.entries.last_mut().unwrap().1
    }

    #[inline]
    fn lookup_meta_id(&mut self, sub_id: u64, meta_ptr: usize) -> Option<u16> {
        if self.last_meta_sub == sub_id && self.last_meta_ptr == meta_ptr {
            return Some(self.last_meta_id);
        }
        for &(s, ptr, id) in &self.meta_ids {
            if s == sub_id && ptr == meta_ptr {
                self.last_meta_sub = sub_id;
                self.last_meta_ptr = meta_ptr;
                self.last_meta_id = id;
                return Some(id);
            }
        }
        None
    }

    #[inline]
    fn remember_meta_id(&mut self, sub_id: u64, meta_ptr: usize, meta_id: u16) {
        self.last_meta_sub = sub_id;
        self.last_meta_ptr = meta_ptr;
        self.last_meta_id = meta_id;
        let idx = self.meta_id_cursor;
        self.meta_ids[idx] = (sub_id, meta_ptr, meta_id);
        self.meta_id_cursor = (idx + 1) & (META_ID_CACHE_CAP - 1);
    }

    #[inline]
    fn current(&self, sub_id: u64) -> Option<(u64, &'static Metadata<'static>)> {
        self.get(sub_id).and_then(SpanStack::current)
    }

    #[inline]
    fn current_stamp(&self, sub_id: u64) -> u64 {
        self.get(sub_id).map_or(0, SpanStack::current_stamp)
    }

    #[inline]
    fn lookup_span(&self, sub_id: u64, raw_id: u64) -> Option<(u64, &'static Metadata<'static>)> {
        self.get(sub_id).and_then(|s| s.lookup_span(raw_id))
    }

    #[inline]
    fn remember(
        &mut self,
        sub_id: u64,
        raw_id: u64,
        full_stamp: u64,
        meta: &'static Metadata<'static>,
    ) {
        self.get_or_insert(sub_id).remember(raw_id, full_stamp, meta);
    }

    #[inline]
    fn push(
        &mut self,
        sub_id: u64,
        raw_id: u64,
        full_stamp: u64,
        meta: &'static Metadata<'static>,
    ) {
        self.get_or_insert(sub_id).push(raw_id, full_stamp, meta);
    }

    #[inline]
    fn pop(&mut self, sub_id: u64, raw_id: u64) -> Option<(u64, &'static Metadata<'static>)> {
        self.get_mut_existing(sub_id).and_then(|s| s.pop(raw_id))
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.meta_ids = [(0, 0, 0); META_ID_CACHE_CAP];
        self.meta_id_cursor = 0;
        self.last_meta_sub = 0;
        self.last_meta_ptr = 0;
        self.last_meta_id = 0;
    }
}

thread_local! {
    static SPAN_STACKS: RefCell<SubscriberStacks> = RefCell::new(SubscriberStacks::new());
}

pub(crate) fn reset_span_stack() {
    SPAN_STACKS.with_borrow_mut(SubscriberStacks::clear);
}

#[derive(Clone, Copy)]
struct CloneEntry {
    /// Total live handle count (original + clones; >= 1 while present in map).
    refs: u32,
    meta: &'static Metadata<'static>,
}

#[derive(Clone, Copy)]
struct OverflowSpan {
    full_stamp: u64,
    meta: &'static Metadata<'static>,
}

/// Zero-`Registry` [`tracing::Subscriber`] emitting `EventSlot<TracingSite>`
/// directly into any [`EmitSink`] backend (by default [`PoolSink`], covering a
/// single [`Pool`] or multi-shard [`ShardedPool`]).
pub struct RingweaveSubscriber<C, S = PoolSink> {
    sub_id: u64,
    core: CaptureCore<C, S>,
    max_level: LevelFilter,
    /// Optional dynamic dormant-probe tap gate. When `Some`, `enabled()`
    /// returns `false` whenever the relaxed mask is `0`.
    tap_gate: Option<Arc<AtomicU8>>,
    /// Number of currently live span IDs that have been cloned at least once.
    /// Zero on uncloned sync workloads so `try_close` skips locking completely.
    active_clones: AtomicUsize,
    clone_table: Mutex<HashMap<u64, CloneEntry>>,
    /// Wait-free append-only table of span callsite metadata indexed by the
    /// 12-bit `meta_id` (`1..=4094`) packed into fast-path `tracing::Id`s (`bits 36..48`).
    span_metas: Arc<boxcar::Vec<&'static Metadata<'static>>>,
    /// Deduplicating metadata-pointer -> `meta_id` table populated once per
    /// distinct span callsite and shadowed in TLS for lock-free hot `new_span`.
    span_meta_ids: RwLock<HashMap<usize, u16>>,
    /// Monotonic handle allocator for cold overflow `tracing::Id`s (`ord >= 1 << 36`
    /// or `meta_id == 0`, tagged with `OVERFLOW_META_TAG` in bits `36..48`).
    next_overflow_handle: AtomicU64,
    /// Number of currently live overflow spans in `overflow_spans`.
    overflow_spans_active: AtomicUsize,
    /// Cold overflow map storing `(full_stamp, meta)` for spans whose 48-bit
    /// ordinal reached `>= 1 << 36` or whose callsite exceeded 4,094 inline metas.
    overflow_spans: RwLock<HashMap<u64, OverflowSpan>>,
    /// Cold callsite registry populated once per static callsite in
    /// `register_callsite`, used to recover exact metadata if a moved span
    /// records fields on another thread without being cloned.
    callsites: RwLock<HashMap<Identifier, &'static Metadata<'static>>>,
}

impl<C: Clock> RingweaveSubscriber<C, PoolSink> {
    /// Construct a `RingweaveSubscriber` feeding a single [`Pool`].
    pub fn new(
        pool: Arc<Pool<EventSlot<TracingSite>>>,
        clock: C,
        policy: DeliveryPolicy,
    ) -> Self {
        Self::with_sink(PoolSink::single(pool, policy), clock)
    }

    /// Construct a `RingweaveSubscriber` feeding a multi-shard [`ShardedPool`].
    pub fn sharded(
        pool: Arc<ShardedPool<EventSlot<TracingSite>>>,
        clock: C,
        policy: DeliveryPolicy,
    ) -> Self {
        Self::with_sink(PoolSink::sharded(pool, policy), clock)
    }
}

impl<C: Clock, S: EmitSink> RingweaveSubscriber<C, S> {
    /// Construct a `RingweaveSubscriber` backed by an arbitrary [`EmitSink`].
    pub fn with_sink(sink: S, clock: C) -> Self {
        Self {
            sub_id: NEXT_SUBSCRIBER_ID.fetch_add(1, Ordering::Relaxed),
            core: CaptureCore::new(sink, clock, false),
            max_level: LevelFilter::TRACE,
            tap_gate: None,
            active_clones: AtomicUsize::new(0),
            clone_table: Mutex::new(HashMap::new()),
            span_metas: Arc::new(boxcar::Vec::new()),
            span_meta_ids: RwLock::new(HashMap::new()),
            next_overflow_handle: AtomicU64::new(1),
            overflow_spans_active: AtomicUsize::new(0),
            overflow_spans: RwLock::new(HashMap::new()),
            callsites: RwLock::new(HashMap::new()),
        }
    }

    /// Borrow the underlying [`EmitSink`].
    #[inline]
    pub fn sink(&self) -> &S {
        self.core.sink()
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

    /// Control whether `record_debug` values (such as formatted `tracing` messages
    /// and `%`/`?` fields) are rendered into spill bytes (default `false`).
    pub fn with_render_debug(mut self, render_debug: bool) -> Self {
        self.core.set_render_debug(render_debug);
        self
    }

    /// Access the shared [`DropStats`] counter for this subscriber.
    #[inline]
    pub fn drops(&self) -> &Arc<DropStats> {
        self.core.drops()
    }

    /// Number of currently live span IDs tracked in the cold clone table.
    #[inline]
    pub fn active_cloned_spans(&self) -> usize {
        self.active_clones.load(Ordering::Acquire)
    }

    /// Number of currently live span IDs tracked in the cold overflow table.
    #[inline]
    pub fn active_overflow_spans(&self) -> usize {
        self.overflow_spans_active.load(Ordering::Acquire)
    }

    #[cold]
    fn register_span_meta(&self, meta: &'static Metadata<'static>) -> u16 {
        let meta_ptr = std::ptr::from_ref(meta) as usize;
        {
            let map = self.span_meta_ids.read().unwrap_or_else(|e| e.into_inner());
            if let Some(&id) = map.get(&meta_ptr) {
                return id;
            }
        }
        let mut map = self
            .span_meta_ids
            .write()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(&id) = map.get(&meta_ptr) {
            return id;
        }
        if map.len() < MAX_INLINE_META_ID {
            let idx = self.span_metas.push(meta);
            let id = (idx + 1) as u16;
            map.insert(meta_ptr, id);
            id
        } else {
            0
        }
    }

    #[inline]
    fn span_meta_id(&self, meta: &'static Metadata<'static>) -> u16 {
        let meta_ptr = std::ptr::from_ref(meta) as usize;
        if let Some(id) = SPAN_STACKS.with_borrow_mut(|s| s.lookup_meta_id(self.sub_id, meta_ptr)) {
            return id;
        }
        let id = self.register_span_meta(meta);
        SPAN_STACKS.with_borrow_mut(|s| s.remember_meta_id(self.sub_id, meta_ptr, id));
        id
    }

    #[cold]
    fn insert_overflow_span(&self, full_stamp: u64, meta: &'static Metadata<'static>) -> u64 {
        let handle = self.next_overflow_handle.fetch_add(1, Ordering::Relaxed);
        let overflow_id = ((handle >> META_ID_SHIFT) << 48)
            | (OVERFLOW_META_TAG << META_ID_SHIFT)
            | (handle & LOW36_MASK);
        let mut map = self
            .overflow_spans
            .write()
            .unwrap_or_else(|e| e.into_inner());
        if map
            .insert(overflow_id, OverflowSpan { full_stamp, meta })
            .is_none()
        {
            self.overflow_spans_active.fetch_add(1, Ordering::Release);
        }
        overflow_id
    }

    #[cold]
    fn lookup_overflow_span(&self, raw_id: u64) -> Option<OverflowSpan> {
        if self.overflow_spans_active.load(Ordering::Acquire) == 0 {
            return None;
        }
        let map = self
            .overflow_spans
            .read()
            .unwrap_or_else(|e| e.into_inner());
        map.get(&raw_id).copied()
    }

    #[cold]
    fn remove_overflow_span(&self, raw_id: u64) -> Option<OverflowSpan> {
        if self.overflow_spans_active.load(Ordering::Acquire) == 0 {
            return None;
        }
        let mut map = self
            .overflow_spans
            .write()
            .unwrap_or_else(|e| e.into_inner());
        let removed = map.remove(&raw_id);
        if removed.is_some() {
            self.overflow_spans_active.fetch_sub(1, Ordering::Release);
        }
        removed
    }

    #[inline]
    fn resolve_stamp(&self, raw_id: u64) -> u64 {
        if !is_overflow_id(raw_id) {
            return unpack_stamp(raw_id);
        }
        if let Some((full_stamp, _)) =
            SPAN_STACKS.with_borrow(|s| s.lookup_span(self.sub_id, raw_id))
        {
            return full_stamp;
        }
        self.lookup_overflow_span(raw_id)
            .map_or_else(|| unpack_stamp(raw_id), |e| e.full_stamp)
    }

    #[cold]
    fn lookup_clone_meta(&self, raw_id: u64) -> Option<&'static Metadata<'static>> {
        let map = self.clone_table.lock().unwrap_or_else(|e| e.into_inner());
        map.get(&raw_id).map(|e| e.meta)
    }

    #[cold]
    fn lookup_callsite(&self, cs: &Identifier) -> Option<&'static Metadata<'static>> {
        let map = self.callsites.read().unwrap_or_else(|e| e.into_inner());
        map.get(cs).copied()
    }

    #[inline]
    fn resolve_span(&self, raw_id: u64) -> (u64, &'static Metadata<'static>, bool) {
        if let Some((full_stamp, meta)) =
            SPAN_STACKS.with_borrow(|s| s.lookup_span(self.sub_id, raw_id))
        {
            return (full_stamp, meta, false);
        }
        if is_overflow_id(raw_id) {
            if let Some(entry) = self.lookup_overflow_span(raw_id) {
                return (entry.full_stamp, entry.meta, false);
            }
            let fallback_stamp = unpack_stamp(raw_id);
            if self.active_clones.load(Ordering::Acquire) != 0
                && let Some(meta) = self.lookup_clone_meta(raw_id)
            {
                return (fallback_stamp, meta, false);
            }
            return (fallback_stamp, &LIFECYCLE_META, true);
        }
        let full_stamp = unpack_stamp(raw_id);
        let meta_id = ((raw_id >> META_ID_SHIFT) & META_ID_MASK) as usize;
        if meta_id > 0
            && meta_id <= MAX_INLINE_META_ID
            && let Some(&meta) = self.span_metas.get(meta_id - 1)
        {
            return (full_stamp, meta, false);
        }
        if self.active_clones.load(Ordering::Acquire) != 0
            && let Some(meta) = self.lookup_clone_meta(raw_id)
        {
            return (full_stamp, meta, false);
        }
        (full_stamp, &LIFECYCLE_META, true)
    }

    #[cold]
    fn try_close_cloned(&self, raw_id: u64) -> (bool, Option<&'static Metadata<'static>>) {
        let mut map = self.clone_table.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = map.get_mut(&raw_id) {
            entry.refs -= 1;
            if entry.refs > 0 {
                return (false, None);
            }
            let meta = entry.meta;
            map.remove(&raw_id);
            self.active_clones.fetch_sub(1, Ordering::Release);
            return (true, Some(meta));
        }
        // Span was never cloned; another unrelated span happens to be cloned.
        (true, None)
    }
}

impl<C: Clock + 'static, S: EmitSink> Subscriber for RingweaveSubscriber<C, S> {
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
        let meta = attrs.metadata();
        let meta_id = self.span_meta_id(meta);
        let full_stamp = next_stamp();
        let ord = full_stamp & ORDINAL_MASK;
        let raw_id = if meta_id != 0 && ord <= LOW36_MASK {
            (full_stamp & THREAD_PREFIX_MASK)
                | ((u64::from(meta_id) & META_ID_MASK) << META_ID_SHIFT)
                | ord
        } else {
            self.insert_overflow_span(full_stamp, meta)
        };
        let Some(_guard) = Guard::enter() else {
            return Id::from_u64(raw_id);
        };
        let parent = if attrs.is_root() {
            0
        } else if let Some(explicit) = attrs.parent() {
            self.resolve_stamp(explicit.into_u64())
        } else {
            SPAN_STACKS.with_borrow(|s| s.current_stamp(self.sub_id))
        };
        SPAN_STACKS.with_borrow_mut(|s| s.remember(self.sub_id, raw_id, full_stamp, meta));
        self.core
            .emit_fields(meta, Kind::Open, full_stamp, parent, |v| attrs.record(v));
        Id::from_u64(raw_id)
    }

    #[inline]
    fn record(&self, span: &Id, values: &Record<'_>) {
        let Some(_guard) = Guard::enter() else {
            return;
        };
        let raw_id = span.into_u64();
        let (full_stamp, meta, is_fallback) = self.resolve_span(raw_id);
        let stamp = next_stamp();
        let resolved = self.core.emit_fields_with_callsite(
            meta,
            Kind::Record,
            stamp,
            full_stamp,
            is_fallback.then_some(|cs: &Identifier| self.lookup_callsite(cs)),
            |v| values.record(v),
        );
        if let Some(resolved_meta) = resolved {
            SPAN_STACKS
                .with_borrow_mut(|s| s.remember(self.sub_id, raw_id, full_stamp, resolved_meta));
        }
    }

    #[inline]
    fn record_follows_from(&self, span: &Id, follows: &Id) {
        let Some(_guard) = Guard::enter() else {
            return;
        };
        let span_stamp = self.resolve_stamp(span.into_u64());
        let follows_stamp = self.resolve_stamp(follows.into_u64());
        self.core.emit_follows_from(span_stamp, follows_stamp);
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
            self.resolve_stamp(explicit.into_u64())
        } else {
            SPAN_STACKS.with_borrow(|s| s.current_stamp(self.sub_id))
        };
        self.core
            .emit_fields(event.metadata(), Kind::Event, stamp, parent, |v| {
                event.record(v)
            });
    }

    #[inline]
    fn enter(&self, span: &Id) {
        let raw_id = span.into_u64();
        let (full_stamp, meta, _) = self.resolve_span(raw_id);
        SPAN_STACKS.with_borrow_mut(|s| s.push(self.sub_id, raw_id, full_stamp, meta));
        let Some(_guard) = Guard::enter() else {
            return;
        };
        self.core
            .emit_empty(meta, Kind::Enter, next_stamp(), full_stamp);
    }

    #[inline]
    fn exit(&self, span: &Id) {
        let raw_id = span.into_u64();
        let (full_stamp, meta) = SPAN_STACKS
            .with_borrow_mut(|s| s.pop(self.sub_id, raw_id))
            .unwrap_or_else(|| {
                let (stamp, meta, _) = self.resolve_span(raw_id);
                (stamp, meta)
            });
        let Some(_guard) = Guard::enter() else {
            return;
        };
        self.core
            .emit_empty(meta, Kind::Exit, next_stamp(), full_stamp);
    }

    #[cold]
    fn clone_span(&self, id: &Id) -> Id {
        let raw_id = id.into_u64();
        let (_, meta, _) = self.resolve_span(raw_id);
        let mut map = self.clone_table.lock().unwrap_or_else(|e| e.into_inner());
        map.entry(raw_id)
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
        let raw_id = id.into_u64();
        let cloned_meta = if self.active_clones.load(Ordering::Acquire) != 0 {
            let (should_close, meta) = self.try_close_cloned(raw_id);
            if !should_close {
                return false;
            }
            meta
        } else {
            None
        };

        let overflow_entry = if is_overflow_id(raw_id) {
            self.remove_overflow_span(raw_id)
        } else {
            None
        };

        let (full_stamp, meta) = match overflow_entry {
            Some(entry) => (entry.full_stamp, cloned_meta.unwrap_or(entry.meta)),
            None => {
                let (stamp, resolved_meta, _) = self.resolve_span(raw_id);
                (stamp, cloned_meta.unwrap_or(resolved_meta))
            }
        };

        if let Some(_guard) = Guard::enter() {
            self.core
                .emit_empty(meta, Kind::Close, next_stamp(), full_stamp);
        }
        true
    }

    #[inline]
    fn current_span(&self) -> Current {
        SPAN_STACKS.with_borrow(|s| match s.current(self.sub_id) {
            Some((raw_id, meta)) => Current::new(Id::from_u64(raw_id), meta),
            None => Current::none(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{TracingLayer, follows_from_metadata, reset_thread_cursor};
    use std::{
        sync::{Barrier, atomic::AtomicBool},
        thread,
    };
    use trace_event::{NoClock, ScalarTag, SiteDescriptor, SpillTag, decode_spill_fields};
    use trace_lease::{Config, Processor, Reader, pool};
    use tracing_subscriber::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct DecodedRow {
        kind: Kind,
        target: &'static str,
        name: &'static str,
        stamp: u64,
        related: u64,
        scalars: Vec<(u8, ScalarTag, u64)>,
        spills: Vec<(u8, SpillTag, Vec<u8>)>,
    }

    #[derive(Default)]
    struct Collector {
        rows: Vec<DecodedRow>,
    }

    impl Processor<EventSlot<TracingSite>> for Collector {
        fn on_batch(&mut self, items: &[EventSlot<TracingSite>], spill_bytes: &[u8]) {
            let mut off = 0usize;
            for slot in items {
                let sb = usize::from(slot.spill_bytes);
                let slice = &spill_bytes[off..off + sb];
                off += sb;

                let mut scalars = Vec::new();
                if slot.count >= 1 {
                    scalars.push((slot.idx0, slot.tag0, slot.v0));
                }
                if slot.count >= 2 {
                    scalars.push((slot.idx1, slot.tag1, slot.v1));
                }

                let mut spills = Vec::new();
                if !slice.is_empty() {
                    decode_spill_fields(slice, |idx, tag, bytes| {
                        spills.push((idx, tag, bytes.to_vec()));
                    });
                }

                let (target, name) = slot.site.target_name();
                self.rows.push(DecodedRow {
                    kind: slot.kind,
                    target,
                    name,
                    stamp: slot.stamp,
                    related: slot.related,
                    scalars,
                    spills,
                });
            }
        }
    }

    fn drain_reader(reader: &mut Reader<EventSlot<TracingSite>>) -> Vec<DecodedRow> {
        let mut col = Collector::default();
        while !reader.try_seal() {
            reader.sweep_active(128, true, &mut col);
        }
        while reader.sweep_active(128, true, &mut col) > 0 {}
        col.rows
    }

    fn spawn_sharded_drainers(
        readers: Vec<Reader<EventSlot<TracingSite>>>,
        stop: &Arc<AtomicBool>,
    ) -> Vec<thread::JoinHandle<Vec<DecodedRow>>> {
        readers
            .into_iter()
            .map(|mut reader| {
                let stop = stop.clone();
                thread::spawn(move || {
                    let mut col = Collector::default();
                    while !stop.load(Ordering::Acquire) {
                        if reader.sweep_active(256, true, &mut col) == 0 {
                            thread::yield_now();
                        }
                    }
                    while !reader.try_seal() {
                        if reader.sweep_active(256, true, &mut col) == 0 {
                            thread::yield_now();
                        }
                    }
                    while reader.sweep_active(256, true, &mut col) > 0 {}
                    col.rows
                })
            })
            .collect()
    }

    #[derive(Debug, PartialEq, Eq)]
    struct NormalizedRow {
        kind: Kind,
        target: &'static str,
        name: &'static str,
        logical_span: usize,
        logical_related: usize,
        scalars: Vec<(u8, ScalarTag, u64)>,
        spills: Vec<(u8, SpillTag, Vec<u8>)>,
    }

    fn normalize(rows: &[DecodedRow]) -> Vec<NormalizedRow> {
        let mut span_ids: HashMap<u64, usize> = HashMap::new();
        let mut next_id = 1usize;
        rows.iter()
            .map(|r| {
                let logical_span = if r.kind == Kind::Open {
                    let id = next_id;
                    next_id += 1;
                    span_ids.insert(r.stamp, id);
                    id
                } else {
                    0
                };
                let logical_related = if r.related == 0 {
                    0
                } else {
                    *span_ids
                        .get(&r.related)
                        .expect("related stamp must reference an opened span")
                };
                let scalars = if r.target == follows_from_metadata().target()
                    && r.name == follows_from_metadata().name()
                {
                    r.scalars
                        .iter()
                        .map(|&(idx, tag, val)| {
                            let logical_follows = *span_ids
                                .get(&val)
                                .expect("follows_from value must reference an opened span")
                                as u64;
                            (idx, tag, logical_follows)
                        })
                        .collect()
                } else {
                    r.scalars.clone()
                };
                NormalizedRow {
                    kind: r.kind,
                    target: r.target,
                    name: r.name,
                    logical_span,
                    logical_related,
                    scalars,
                    spills: r.spills.clone(),
                }
            })
            .collect()
    }

    fn run_nested_record_and_follows_from_scenario() {
        let parent = tracing::info_span!(
            parent: None,
            "parent_op",
            req_id = 42_u64,
            route = "/v1/pay",
            status = tracing::field::Empty,
            note = tracing::field::Empty
        );
        let _pg = parent.enter();
        assert_eq!(
            tracing::Span::current().metadata().map(|m| m.name()),
            Some("parent_op")
        );

        parent.record("status", 200_u64);
        parent.record("note", "ok_recorded");
        // Recording an unknown field produces an empty record that must be ignored.
        parent.record("nonexistent_field", 999_u64);

        let child = tracing::info_span!("child_op", ok = true, delta = -7_i64);
        child.follows_from(&parent);
        {
            let _cg = child.enter();
            assert_eq!(
                tracing::Span::current().metadata().map(|m| m.name()),
                Some("child_op")
            );
            tracing::info!(user = "u_12345", msg = "ok", bytes = 512_u64);
        }
        drop(child);

        assert_eq!(
            tracing::Span::current().metadata().map(|m| m.name()),
            Some("parent_op")
        );
        drop(_pg);
        assert!(tracing::Span::current().is_none());
        drop(parent);
    }

    #[test]
    fn nested_spans_current_record_follows_from_level_filter_and_tap_gate() {
        // 1. Exact semantic parity vs Registry + TracingLayer for nested spans,
        //    Span::current(), record(), and record_follows_from().
        let registry_rows = {
            let (p, mut r) = pool::<EventSlot<TracingSite>>(Config::fixed(8, 256, 16 * 1024));
            let layer = TracingLayer::single(p, NoClock, DeliveryPolicy::Authoritative, false);
            let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));
            reset_thread_cursor();
            tracing::dispatcher::with_default(&dispatch, run_nested_record_and_follows_from_scenario);
            reset_thread_cursor();
            drain_reader(&mut r)
        };

        let ringweave_rows = {
            let (p, mut r) = pool::<EventSlot<TracingSite>>(Config::fixed(8, 256, 16 * 1024));
            let sub = RingweaveSubscriber::new(p, NoClock, DeliveryPolicy::Authoritative);
            let drops = sub.drops().clone();
            let dispatch = tracing::Dispatch::new(sub);
            reset_thread_cursor();
            tracing::dispatcher::with_default(&dispatch, run_nested_record_and_follows_from_scenario);
            reset_thread_cursor();
            assert_eq!(drops.total_dropped(), 0);
            drain_reader(&mut r)
        };

        let norm_reg = normalize(&registry_rows);
        let norm_rw = normalize(&ringweave_rows);
        assert_eq!(norm_rw, norm_reg);

        let kinds: Vec<Kind> = norm_rw.iter().map(|r| r.kind).collect();
        assert_eq!(
            kinds,
            vec![
                Kind::Open,   // parent
                Kind::Enter,  // parent
                Kind::Record, // status
                Kind::Record, // note
                Kind::Open,   // child
                Kind::Record, // child follows_from parent
                Kind::Enter,  // child
                Kind::Event,  // info! inside child
                Kind::Exit,   // child
                Kind::Close,  // child
                Kind::Exit,   // parent
                Kind::Close,  // parent
            ]
        );
        assert_eq!(norm_rw[4].logical_related, 1);
        assert_eq!(norm_rw[5].target, follows_from_metadata().target());
        assert_eq!(norm_rw[5].name, follows_from_metadata().name());
        assert_eq!(norm_rw[5].logical_related, 2);
        assert_eq!(norm_rw[5].scalars, vec![(0, ScalarTag::U64, 1)]);
        assert!(norm_rw[5].spills.is_empty());
        assert_eq!(norm_rw[7].logical_related, 2);

        // 2. LevelFilter + dynamic AtomicU8 tap_gate gating.
        let (p, mut r) = pool::<EventSlot<TracingSite>>(Config::fixed(4, 64, 4096));
        let gate = Arc::new(AtomicU8::new(0));
        let sub = RingweaveSubscriber::new(p, NoClock, DeliveryPolicy::Authoritative)
            .with_max_level(LevelFilter::INFO)
            .with_tap_gate(gate.clone());
        let dispatch = tracing::Dispatch::new(sub);

        reset_thread_cursor();
        tracing::dispatcher::with_default(&dispatch, || {
            // Gate closed -> nothing emitted even at INFO.
            tracing::info!(v = 1_u64);
            tracing::trace!(v = 2_u64);

            // Gate opened -> INFO emitted, TRACE still filtered by max_level.
            gate.store(1, Ordering::Relaxed);
            tracing::info!(v = 3_u64);
            tracing::trace!(v = 4_u64);

            // Gate closed again -> suppressed again.
            gate.store(0, Ordering::Relaxed);
            tracing::info!(v = 5_u64);
        });
        reset_thread_cursor();

        let gated_rows = drain_reader(&mut r);
        assert_eq!(gated_rows.len(), 1);
        assert_eq!(gated_rows[0].scalars, vec![(0, ScalarTag::U64, 3)]);
    }

    #[test]
    fn cloned_spans_across_four_worker_threads_close_once() {
        const WORKERS: usize = 4;

        let (sharded, readers) =
            ShardedPool::<EventSlot<TracingSite>>::new(2, Config::growable(8, 32, 256, 8192));
        let stop = Arc::new(AtomicBool::new(false));
        let drainers = spawn_sharded_drainers(readers, &stop);

        let sub = Arc::new(RingweaveSubscriber::sharded(
            sharded,
            NoClock,
            DeliveryPolicy::Authoritative,
        ));
        let dispatch = tracing::Dispatch::from(sub.clone());
        let main_dropped = Arc::new(Barrier::new(WORKERS + 1));

        let clones: Vec<tracing::Span> = tracing::dispatcher::with_default(&dispatch, || {
            reset_thread_cursor();
            let root = tracing::info_span!(
                parent: None,
                "shared_async_span",
                req = 77_u64,
                worker_tag = tracing::field::Empty
            );
            let cs: Vec<_> = (0..WORKERS).map(|_| root.clone()).collect();
            let extra = root.clone();
            drop(extra);
            assert_eq!(sub.active_cloned_spans(), 1);
            // Drop original handle BEFORE workers enter or close.
            drop(root);
            reset_thread_cursor();
            cs
        });

        thread::scope(|s| {
            for (idx, span) in clones.into_iter().enumerate() {
                let d = dispatch.clone();
                let b = main_dropped.clone();
                s.spawn(move || {
                    tracing::dispatcher::with_default(&d, || {
                        reset_thread_cursor();
                        b.wait();
                        let _g = span.enter();
                        span.record("worker_tag", idx as u64);
                        tracing::info!(worker = idx as u64);
                        drop(_g);
                        drop(span);
                        reset_thread_cursor();
                    });
                });
            }
            main_dropped.wait();
        });

        assert_eq!(
            sub.active_cloned_spans(),
            0,
            "all cloned span entries must be cleaned up after final drop"
        );
        assert_eq!(sub.drops().total_dropped(), 0);
        drop(dispatch);
        drop(sub);

        stop.store(true, Ordering::Release);
        let all_rows: Vec<DecodedRow> = drainers
            .into_iter()
            .flat_map(|h| h.join().expect("drainer thread panicked"))
            .collect();

        let opens: Vec<_> = all_rows
            .iter()
            .filter(|r| r.kind == Kind::Open && r.name == "shared_async_span")
            .collect();
        assert_eq!(opens.len(), 1);
        let span_key = opens[0].stamp;

        let closes: Vec<_> = all_rows
            .iter()
            .filter(|r| r.kind == Kind::Close && r.related == span_key)
            .collect();
        assert_eq!(
            closes.len(),
            1,
            "cloned span must emit exactly ONE Kind::Close"
        );
        assert_eq!(closes[0].name, "shared_async_span");

        let events: Vec<_> = all_rows
            .iter()
            .filter(|r| r.kind == Kind::Event && r.related == span_key)
            .collect();
        assert_eq!(events.len(), WORKERS);

        let records: Vec<_> = all_rows
            .iter()
            .filter(|r| r.kind == Kind::Record && r.related == span_key)
            .collect();
        assert_eq!(records.len(), WORKERS);
        for rec in records {
            assert_eq!(rec.name, "shared_async_span");
        }
    }

    #[test]
    fn sixteen_thread_lossless_conservation_and_parent_linkage() {
        const THREADS: usize = 16;
        const CYCLES: usize = 1_000;
        let expected_rows = THREADS * CYCLES * 3;

        let (sharded, readers) =
            ShardedPool::<EventSlot<TracingSite>>::new(4, Config::growable(16, 64, 1024, 4096));
        let stop = Arc::new(AtomicBool::new(false));
        let drainers = spawn_sharded_drainers(readers, &stop);

        let sub = RingweaveSubscriber::sharded(sharded, NoClock, DeliveryPolicy::Authoritative);
        let drops = sub.drops().clone();
        let dispatch = tracing::Dispatch::new(sub);
        let go = Barrier::new(THREADS);

        thread::scope(|s| {
            for tid in 0..THREADS {
                let d = dispatch.clone();
                let go = &go;
                s.spawn(move || {
                    tracing::dispatcher::with_default(&d, || {
                        reset_thread_cursor();
                        go.wait();
                        for seq in 0..CYCLES as u64 {
                            let span = tracing::info_span!(
                                parent: None,
                                "stress_req",
                                worker = tid as u64,
                                ok = true
                            );
                            tracing::info!(parent: &span, seq = seq, delta = -1_i64);
                            drop(span);
                        }
                        reset_thread_cursor();
                    });
                });
            }
        });

        drop(dispatch);
        stop.store(true, Ordering::Release);
        let rows: Vec<DecodedRow> = drainers
            .into_iter()
            .flat_map(|h| h.join().expect("drainer thread panicked"))
            .collect();

        assert_eq!(drops.total_dropped(), 0);
        assert_eq!(rows.len(), expected_rows);

        let mut span_counts: HashMap<u64, (u8, u8, u8)> = HashMap::with_capacity(THREADS * CYCLES);
        for row in &rows {
            match row.kind {
                Kind::Open => {
                    assert_eq!(row.related, 0);
                    span_counts.entry(row.stamp).or_default().0 += 1;
                }
                Kind::Event => {
                    assert_ne!(row.related, 0);
                    span_counts.entry(row.related).or_default().1 += 1;
                }
                Kind::Close => {
                    assert_ne!(row.related, 0);
                    span_counts.entry(row.related).or_default().2 += 1;
                }
                other => panic!("unexpected kind {other:?}"),
            }
        }

        assert_eq!(span_counts.len(), THREADS * CYCLES);
        for (&stamp, &counts) in &span_counts {
            assert_eq!(
                counts,
                (1, 1, 1),
                "span {stamp:#x} expected (1 open, 1 event, 1 close), got {counts:?}"
            );
        }
    }

    #[test]
    fn moved_uncloned_span_entered_before_record_preserves_both_updates() {
        let (p, mut r) = pool::<EventSlot<TracingSite>>(Config::fixed(8, 64, 4096));
        let sub = RingweaveSubscriber::new(p, NoClock, DeliveryPolicy::Authoritative)
            .with_render_debug(true);
        let drops = sub.drops().clone();
        let dispatch = tracing::Dispatch::new(sub);

        reset_thread_cursor();
        let span = tracing::dispatcher::with_default(&dispatch, || {
            tracing::info_span!("checkout", stage = tracing::field::Empty)
        });
        thread::scope(|scope| {
            let d = dispatch.clone();
            scope.spawn(move || {
                tracing::dispatcher::with_default(&d, || {
                    reset_thread_cursor();
                    let _enter = span.enter();
                    assert_eq!(
                        tracing::Span::current().metadata().map(|m| m.name()),
                        Some("checkout")
                    );
                    tracing::Span::current().record("stage", "via_current");
                    span.record("stage", "via_handle");
                    drop(_enter);
                    drop(span);
                    reset_thread_cursor();
                });
            });
        });
        drop(dispatch);
        assert_eq!(drops.total_dropped(), 0);

        let rows = drain_reader(&mut r);
        let open = rows
            .iter()
            .find(|row| row.kind == Kind::Open && row.name == "checkout")
            .expect("checkout span open must be recorded");
        let records: Vec<&DecodedRow> = rows
            .iter()
            .filter(|row| row.kind == Kind::Record && row.related == open.stamp)
            .collect();
        assert_eq!(records.len(), 2, "both via_current and via_handle must be emitted");
        for rec in &records {
            assert_eq!(rec.name, "checkout");
        }
        let stages: Vec<String> = records
            .iter()
            .map(|rec| {
                assert_eq!(rec.spills.len(), 1);
                assert_eq!(rec.spills[0].1, SpillTag::Utf8);
                String::from_utf8(rec.spills[0].2.clone()).expect("valid utf8")
            })
            .collect();
        assert_eq!(stages, vec!["via_current", "via_handle"]);

        // Enter, exit, and close emitted on the worker thread must also keep real metadata.
        for kind in [Kind::Enter, Kind::Exit, Kind::Close] {
            let row = rows
                .iter()
                .find(|row| row.kind == kind && row.related == open.stamp)
                .unwrap_or_else(|| panic!("missing {kind:?} row for checkout"));
            assert_eq!(row.name, "checkout");
        }
    }

    #[test]
    fn per_subscriber_entered_span_stack_isolation_a_b_a() {
        let (pool_a, mut reader_a) = pool::<EventSlot<TracingSite>>(Config::fixed(4, 64, 4096));
        let (pool_b, mut reader_b) = pool::<EventSlot<TracingSite>>(Config::fixed(4, 64, 4096));
        let sub_a = RingweaveSubscriber::new(pool_a, NoClock, DeliveryPolicy::Authoritative);
        let sub_b = RingweaveSubscriber::new(pool_b, NoClock, DeliveryPolicy::Authoritative);
        let drops_a = sub_a.drops().clone();
        let drops_b = sub_b.drops().clone();
        let dispatch_a = tracing::Dispatch::new(sub_a);
        let dispatch_b = tracing::Dispatch::new(sub_b);

        reset_thread_cursor();
        tracing::dispatcher::with_default(&dispatch_a, || {
            let span_a = tracing::info_span!(parent: None, "span_a", owner = 1_u64);
            let _enter_a = span_a.enter();
            assert_eq!(
                tracing::Span::current().metadata().map(|m| m.name()),
                Some("span_a")
            );
            tracing::info!(phase = 1_u64);

            // Switch to independent Subscriber B on the SAME thread while A's span is entered.
            tracing::dispatcher::with_default(&dispatch_b, || {
                assert!(
                    tracing::Span::current().is_none(),
                    "Subscriber B must NOT observe Subscriber A's current_span"
                );
                // Implicit-parent event under B must export related == 0!
                tracing::info!(phase = 2_u64);

                let span_b = tracing::info_span!("span_b", owner = 2_u64);
                let _enter_b = span_b.enter();
                assert_eq!(
                    tracing::Span::current().metadata().map(|m| m.name()),
                    Some("span_b")
                );
                tracing::info!(phase = 3_u64);
                drop(_enter_b);
                assert!(tracing::Span::current().is_none());
                drop(span_b);
            });

            // Back under A: A's current_span and implicit parent must still be span_a!
            assert_eq!(
                tracing::Span::current().metadata().map(|m| m.name()),
                Some("span_a")
            );
            tracing::info!(phase = 4_u64);
            drop(_enter_a);
            assert!(tracing::Span::current().is_none());
            drop(span_a);
        });
        reset_thread_cursor();
        drop(dispatch_a);
        drop(dispatch_b);

        assert_eq!(drops_a.total_dropped(), 0);
        assert_eq!(drops_b.total_dropped(), 0);

        let rows_a = drain_reader(&mut reader_a);
        let rows_b = drain_reader(&mut reader_b);

        let open_a = rows_a
            .iter()
            .find(|r| r.kind == Kind::Open && r.name == "span_a")
            .expect("span_a Open");
        let events_a: Vec<&DecodedRow> = rows_a.iter().filter(|r| r.kind == Kind::Event).collect();
        assert_eq!(events_a.len(), 2);
        assert_eq!(events_a[0].related, open_a.stamp);
        assert_eq!(events_a[1].related, open_a.stamp);

        let open_b = rows_b
            .iter()
            .find(|r| r.kind == Kind::Open && r.name == "span_b")
            .expect("span_b Open");
        assert_eq!(
            open_b.related, 0,
            "Subscriber B's implicit-parent span must NOT borrow Subscriber A's span"
        );
        let events_b: Vec<&DecodedRow> = rows_b.iter().filter(|r| r.kind == Kind::Event).collect();
        assert_eq!(events_b.len(), 2);
        assert_eq!(
            events_b[0].related, 0,
            "Subscriber B's implicit-parent event must export related == 0"
        );
        assert_eq!(events_b[1].related, open_b.stamp);
    }

    #[test]
    fn ordinal_crossing_1_shl_36_preserves_distinct_stamps_and_live_spans() {
        let handle = thread::spawn(|| {
            let (p, mut r) = pool::<EventSlot<TracingSite>>(Config::fixed(8, 128, 16 * 1024));
            let sub = Arc::new(
                RingweaveSubscriber::new(p, NoClock, DeliveryPolicy::Authoritative)
                    .with_render_debug(true),
            );
            let drops = sub.drops().clone();
            let dispatch = tracing::Dispatch::from(sub.clone());

            reset_thread_cursor();
            tracing::dispatcher::with_default(&dispatch, || {
                // Span A at ordinal 0 -> ord == 1 (fast path), kept LIVE across 1 << 36!
                trace_event::set_thread_ordinal_for_test(0);
                let span_a = tracing::info_span!(
                    parent: None,
                    "request",
                    tag = "a",
                    note = tracing::field::Empty
                );

                // Span B at ordinal (1 << 36) - 2 -> ord == (1 << 36) - 1 (last fast-path ordinal), kept LIVE!
                trace_event::set_thread_ordinal_for_test((1u64 << 36) - 2);
                let span_b = tracing::info_span!(
                    parent: None,
                    "request",
                    tag = "b",
                    note = tracing::field::Empty
                );
                assert_eq!(sub.active_overflow_spans(), 0);

                // Next stamp crosses 1 << 36 -> Span C uses the overflow table!
                let span_c = tracing::info_span!(
                    parent: None,
                    "request",
                    tag = "c",
                    note = tracing::field::Empty
                );
                assert_eq!(sub.active_overflow_spans(), 1);

                // Emit updates, follows_from, enter/exit, and explicitly parented errors on A, B, and C.
                span_a.record("note", "upd_a");
                span_b.record("note", "upd_b");
                span_c.record("note", "upd_c");

                span_c.follows_from(&span_a);
                span_b.follows_from(&span_c);

                {
                    let _ga = span_a.enter();
                    assert_eq!(
                        tracing::Span::current().metadata().map(|m| m.name()),
                        Some("request")
                    );
                    let _gc = span_c.enter();
                    tracing::error!(err_for = "c_implicit");
                }

                tracing::error!(parent: &span_a, err_for = "a");
                tracing::error!(parent: &span_b, err_for = "b");
                tracing::error!(parent: &span_c, err_for = "c");

                drop(span_a);
                drop(span_b);
                drop(span_c);
                assert_eq!(
                    sub.active_overflow_spans(),
                    0,
                    "overflow span entry must be cleaned up on try_close"
                );
            });
            reset_thread_cursor();
            drop(dispatch);
            assert_eq!(drops.total_dropped(), 0);

            let rows = drain_reader(&mut r);
            let decode_str_spill = |row: &DecodedRow| -> String {
                assert_eq!(row.spills.len(), 1);
                String::from_utf8(row.spills[0].2.clone()).unwrap()
            };

            let opens: Vec<&DecodedRow> = rows
                .iter()
                .filter(|row| row.kind == Kind::Open && row.name == "request")
                .collect();
            assert_eq!(opens.len(), 3);
            let open_a = opens.iter().find(|o| decode_str_spill(o) == "a").unwrap();
            let open_b = opens.iter().find(|o| decode_str_spill(o) == "b").unwrap();
            let open_c = opens.iter().find(|o| decode_str_spill(o) == "c").unwrap();

            assert_ne!(open_a.stamp, open_b.stamp);
            assert_ne!(open_a.stamp, open_c.stamp);
            assert_ne!(open_b.stamp, open_c.stamp);
            assert_eq!(open_a.stamp & ORDINAL_MASK, 1);
            assert_eq!(open_b.stamp & ORDINAL_MASK, (1u64 << 36) - 1);
            assert_eq!(open_c.stamp & ORDINAL_MASK, 1u64 << 36);

            // Verify every explicit error, implicit error, record, follows_from, enter, exit, and close.
            for (label, expected_stamp) in [
                ("a", open_a.stamp),
                ("b", open_b.stamp),
                ("c", open_c.stamp),
                ("c_implicit", open_c.stamp),
            ] {
                let ev = rows
                    .iter()
                    .find(|row| row.kind == Kind::Event && decode_str_spill(row) == label)
                    .unwrap_or_else(|| panic!("missing error event `{label}`"));
                assert_eq!(ev.related, expected_stamp, "event `{label}` wrong parent");
            }

            for (upd, expected_stamp) in [
                ("upd_a", open_a.stamp),
                ("upd_b", open_b.stamp),
                ("upd_c", open_c.stamp),
            ] {
                let rec = rows
                    .iter()
                    .find(|row| {
                        row.kind == Kind::Record
                            && row.name == "request"
                            && decode_str_spill(row) == upd
                    })
                    .unwrap_or_else(|| panic!("missing record `{upd}`"));
                assert_eq!(rec.related, expected_stamp, "record `{upd}` wrong span");
            }

            let follows: Vec<(u64, u64)> = rows
                .iter()
                .filter(|row| row.kind == Kind::Record && row.name == "follows_from")
                .map(|row| (row.related, row.scalars[0].2))
                .collect();
            assert_eq!(
                follows,
                vec![(open_c.stamp, open_a.stamp), (open_b.stamp, open_c.stamp)]
            );

            for expected_stamp in [open_a.stamp, open_b.stamp, open_c.stamp] {
                let closes: Vec<_> = rows
                    .iter()
                    .filter(|row| row.kind == Kind::Close && row.related == expected_stamp)
                    .collect();
                assert_eq!(closes.len(), 1);
                assert_eq!(closes[0].name, "request");
            }
        });
        handle.join().expect("F8 RingweaveSubscriber thread panicked");
    }
}
