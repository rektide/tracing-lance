//! Affixed `tracing` front-ends over a single `MAP_SHARED` $P$-CPU `rseq` arena:
//!
//! 1. [`ShmTracingSubscriber`] — zero-`Registry` [`tracing::Subscriber`] encoding
//!    `next_stamp()` directly into [`tracing::span::Id`] with a 64-entry TLS span
//!    stack and cold-path clone refcounting.
//! 2. [`ShmTracingLayer`] — [`tracing_subscriber::Layer`] for composing onto
//!    `tracing_subscriber::registry()` alongside arbitrary third-party layers.
//!
//! Both front-ends share [`SiteCache`] (a 16-entry TLS MRU + process-local
//! `PtrMap<usize, u32>` registering each callsite into `ShmSymbolTable` exactly
//! once — **zero** SHM symbol-table touches thereafter!).

use crate::ring::{DeliveryPolicy, ShmArenaProducer, ShmEmitInput};
use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    fmt::{self, Write},
    hash::{BuildHasherDefault, Hasher},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
};
use trace_event::{Clock, Kind, ScalarTag, SpillTag, next_stamp, push_spill_field};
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

#[derive(Default)]
struct PtrHasher(u64);
impl Hasher for PtrHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }
    #[inline]
    fn write(&mut self, _bytes: &[u8]) {
        unreachable!()
    }
    #[inline]
    fn write_usize(&mut self, i: usize) {
        self.0 = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32;
    }
}
type PtrMap<V> = HashMap<usize, V, BuildHasherDefault<PtrHasher>>;

static LIFECYCLE_CALLSITE: DefaultCallsite = DefaultCallsite::new(&LIFECYCLE_META);
static LIFECYCLE_META: Metadata<'static> = Metadata::new(
    "span_lifecycle",
    "rseq_shm::span",
    Level::INFO,
    Some(file!()),
    Some(line!()),
    Some(module_path!()),
    FieldSet::new(&[], tracing_core::identify_callsite!(&LIFECYCLE_CALLSITE)),
    MetaKind::SPAN,
);

static FOLLOWS_FROM_CALLSITE: DefaultCallsite = DefaultCallsite::new(&FOLLOWS_FROM_META);
static FOLLOWS_FROM_META: Metadata<'static> = Metadata::new(
    "follows_from",
    "rseq_shm::span",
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

#[inline]
fn level_to_u8(level: &Level) -> u8 {
    match *level {
        Level::TRACE => 0,
        Level::DEBUG => 1,
        Level::INFO => 2,
        Level::WARN => 3,
        Level::ERROR => 4,
    }
}

const TLS_SITE_CACHE_CAP: usize = 16;

struct TlsSiteCache {
    producer_id: u64,
    entries: [(usize, u32); TLS_SITE_CACHE_CAP],
    cursor: usize,
}

impl TlsSiteCache {
    const fn new() -> Self {
        Self {
            producer_id: 0,
            entries: [(0, 0); TLS_SITE_CACHE_CAP],
            cursor: 0,
        }
    }

    #[inline(always)]
    fn lookup(&mut self, producer_id: u64, ptr: usize) -> Option<u32> {
        if self.producer_id != producer_id {
            self.producer_id = producer_id;
            self.entries = [(0, 0); TLS_SITE_CACHE_CAP];
            self.cursor = 0;
            return None;
        }
        // Check most recently inserted entry first.
        let last = self.cursor.wrapping_sub(1) & (TLS_SITE_CACHE_CAP - 1);
        if self.entries[last].0 == ptr {
            return Some(self.entries[last].1);
        }
        for &(k, v) in &self.entries {
            if k == ptr {
                return Some(v);
            }
        }
        None
    }

    #[inline]
    fn insert(&mut self, producer_id: u64, ptr: usize, site_id: u32) {
        if self.producer_id != producer_id {
            self.producer_id = producer_id;
            self.entries = [(0, 0); TLS_SITE_CACHE_CAP];
            self.cursor = 0;
        }
        let idx = self.cursor;
        self.entries[idx] = (ptr, site_id);
        self.cursor = (idx + 1) & (TLS_SITE_CACHE_CAP - 1);
    }
}

/// Process-local callsite-to-`site_id` cache backed by `ShmSymbolTable`.
///
/// Hot path hits a 16-entry TLS MRU cache (zero locks, zero atomics, zero SHM
/// symbol reads/writes). Cold path checks a `RwLock<PtrMap<u32>>` and registers
/// each `&'static Metadata` into SHM strictly once.
pub struct SiteCache {
    producer: Arc<ShmArenaProducer>,
    map: RwLock<PtrMap<u32>>,
}

impl SiteCache {
    pub fn new(producer: Arc<ShmArenaProducer>) -> Self {
        Self {
            producer,
            map: RwLock::new(PtrMap::default()),
        }
    }

    #[inline(always)]
    pub fn resolve(&self, meta: &'static Metadata<'static>) -> u32 {
        let ptr = std::ptr::from_ref(meta) as usize;
        let pid = self.producer.instance_id();
        if let Some(id) = TLS_SITES.with_borrow_mut(|c| c.lookup(pid, ptr)) {
            return id;
        }
        self.resolve_slow(meta, ptr, pid)
    }

    #[cold]
    fn resolve_slow(&self, meta: &'static Metadata<'static>, ptr: usize, pid: u64) -> u32 {
        if let Ok(guard) = self.map.read()
            && let Some(&id) = guard.get(&ptr)
        {
            TLS_SITES.with_borrow_mut(|c| c.insert(pid, ptr, id));
            return id;
        }

        let mut guard = self.map.write().unwrap_or_else(|e| e.into_inner());
        if let Some(&id) = guard.get(&ptr) {
            TLS_SITES.with_borrow_mut(|c| c.insert(pid, ptr, id));
            return id;
        }

        let mut fields: Vec<&'static str> = Vec::new();
        for f in meta.fields() {
            let idx = f.index();
            if idx >= fields.len() {
                fields.resize(idx + 1, "");
            }
            fields[idx] = f.name();
        }
        let site_id = self
            .producer
            .register_site(
                level_to_u8(meta.level()),
                meta.target(),
                meta.name(),
                meta.file().unwrap_or(""),
                meta.line().unwrap_or(0),
                &fields,
            )
            .unwrap_or(0);
        guard.insert(ptr, site_id);
        TLS_SITES.with_borrow_mut(|c| c.insert(pid, ptr, site_id));
        site_id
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

thread_local! {
    static ACTIVE: Cell<bool> = const { Cell::new(false) };
    static SPILL_SCRATCH: RefCell<Vec<u8>> = RefCell::new(Vec::with_capacity(512));
    static SPAN_STACK: RefCell<SpanStack> = RefCell::new(SpanStack::new());
    static TLS_SITES: RefCell<TlsSiteCache> = const { RefCell::new(TlsSiteCache::new()) };
}

/// Reset per-thread span stack & TLS site cache (useful between tests on the same thread).
pub fn reset_thread_state() {
    SPILL_SCRATCH.with_borrow_mut(Vec::clear);
    SPAN_STACK.with_borrow_mut(SpanStack::clear);
    TLS_SITES.with_borrow_mut(|c| {
        c.producer_id = 0;
        c.entries = [(0, 0); TLS_SITE_CACHE_CAP];
        c.cursor = 0;
    });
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

#[derive(Clone, Copy)]
struct CloneEntry {
    refs: u32,
    meta: &'static Metadata<'static>,
}

/// Zero-`Registry` [`tracing::Subscriber`] emitting unmodified `tracing` spans
/// and events straight into a single `MAP_SHARED` $P$-CPU `rseq` arena.
pub struct ShmTracingSubscriber<C> {
    producer: Arc<ShmArenaProducer>,
    sites: Arc<SiteCache>,
    clock: C,
    policy: DeliveryPolicy,
    render_debug: bool,
    max_level: LevelFilter,
    dropped: Arc<AtomicU64>,
    active_clones: AtomicUsize,
    clone_table: Mutex<HashMap<u64, CloneEntry>>,
    callsites: RwLock<HashMap<Identifier, &'static Metadata<'static>>>,
}

impl<C: Clock> ShmTracingSubscriber<C> {
    pub fn new(
        producer: Arc<ShmArenaProducer>,
        clock: C,
        policy: DeliveryPolicy,
        render_debug: bool,
    ) -> Self {
        let sites = Arc::new(SiteCache::new(producer.clone()));
        Self {
            producer,
            sites,
            clock,
            policy,
            render_debug,
            max_level: LevelFilter::TRACE,
            dropped: Arc::new(AtomicU64::new(0)),
            active_clones: AtomicUsize::new(0),
            clone_table: Mutex::new(HashMap::new()),
            callsites: RwLock::new(HashMap::new()),
        }
    }

    pub fn with_max_level(mut self, max_level: LevelFilter) -> Self {
        self.max_level = max_level;
        self
    }

    pub fn dropped_count(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    #[inline]
    fn emit_empty(
        &self,
        meta: &'static Metadata<'static>,
        kind: Kind,
        stamp: u64,
        related: u64,
    ) {
        let site_id = self.sites.resolve(meta);
        let ev = ShmEmitInput {
            timestamp: self.clock.now(),
            stamp,
            related,
            v0: 0,
            v1: 0,
            site_id,
            kind: kind as u8,
            level: level_to_u8(meta.level()),
            tag0: ScalarTag::Empty as u8,
            tag1: ScalarTag::Empty as u8,
            idx0: 0,
            idx1: 0,
            count: 0,
        };
        if !self.producer.emit_with_policy(self.policy, &ev, &[]) {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[inline]
    fn emit_with_fields(
        &self,
        meta: &'static Metadata<'static>,
        kind: Kind,
        stamp: u64,
        related: u64,
        resolve_callsite_if_fallback: bool,
        record: impl FnOnce(&mut dyn Visit),
    ) {
        let timestamp = self.clock.now();
        SPILL_SCRATCH.with_borrow_mut(|spill| {
            spill.clear();
            let mut ev = ShmEmitInput {
                timestamp,
                stamp,
                related,
                v0: 0,
                v1: 0,
                site_id: 0,
                kind: kind as u8,
                level: level_to_u8(meta.level()),
                tag0: ScalarTag::Empty as u8,
                tag1: ScalarTag::Empty as u8,
                idx0: 0,
                idx1: 0,
                count: 0,
            };
            let mut first_callsite = None;
            let mut spill_fields = 0u16;
            {
                let mut visitor = ShmSpillVisitor {
                    ev: &mut ev,
                    spill,
                    spill_fields: &mut spill_fields,
                    render_debug: self.render_debug,
                    capture_callsite: resolve_callsite_if_fallback,
                    first_callsite: &mut first_callsite,
                };
                record(&mut visitor);
            }
            if kind == Kind::Record && ev.count == 0 && spill_fields == 0 {
                return;
            }
            let effective_meta = if resolve_callsite_if_fallback
                && let Some(cs) = first_callsite
                && let Some(resolved) = self.lookup_callsite(&cs)
            {
                resolved
            } else {
                meta
            };
            ev.site_id = self.sites.resolve(effective_meta);
            ev.level = level_to_u8(effective_meta.level());
            if !self
                .producer
                .emit_with_policy(self.policy, &ev, spill.as_slice())
            {
                self.dropped.fetch_add(1, Ordering::Relaxed);
            }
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

impl<C: Clock + 'static> Subscriber for ShmTracingSubscriber<C> {
    fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
        if let Ok(mut map) = self.callsites.write() {
            map.entry(metadata.callsite()).or_insert(metadata);
        }
        if *metadata.level() > self.max_level {
            return Interest::never();
        }
        let _ = self.sites.resolve(metadata);
        Interest::always()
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
        let Some(_guard) = Guard::enter() else {
            return;
        };
        let site_id = self.sites.resolve(&FOLLOWS_FROM_META);
        let ev = ShmEmitInput {
            timestamp: self.clock.now(),
            stamp: next_stamp(),
            related: span.into_u64(),
            v0: follows.into_u64(),
            v1: 0,
            site_id,
            kind: Kind::Record as u8,
            level: level_to_u8(FOLLOWS_FROM_META.level()),
            tag0: ScalarTag::U64 as u8,
            tag1: ScalarTag::Empty as u8,
            idx0: 0,
            idx1: 0,
            count: 1,
        };
        if !self.producer.emit_with_policy(self.policy, &ev, &[]) {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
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

// =============================================================================
// ShmTracingLayer (tracing_subscriber::Layer for Registry composition)
// =============================================================================

#[derive(Clone, Copy)]
struct Tracked {
    key: u64,
}

fn tracked<'a, S: LookupSpan<'a>>(span: &SpanRef<'a, S>) -> Option<Tracked> {
    span.extensions().get::<Tracked>().copied()
}

/// [`tracing_subscriber::Layer`] affixing onto `tracing_subscriber::registry()`
/// and emitting into the exact same single `MAP_SHARED` $P$-CPU `rseq` arena.
pub struct ShmTracingLayer<C> {
    producer: Arc<ShmArenaProducer>,
    sites: Arc<SiteCache>,
    clock: C,
    policy: DeliveryPolicy,
    render_debug: bool,
    dropped: Arc<AtomicU64>,
}

impl<C: Clock> ShmTracingLayer<C> {
    pub fn new(
        producer: Arc<ShmArenaProducer>,
        clock: C,
        policy: DeliveryPolicy,
        render_debug: bool,
    ) -> Self {
        let sites = Arc::new(SiteCache::new(producer.clone()));
        Self {
            producer,
            sites,
            clock,
            policy,
            render_debug,
            dropped: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn dropped_count(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    #[inline]
    fn emit_fields(
        &self,
        meta: &'static Metadata<'static>,
        kind: Kind,
        stamp: u64,
        related: u64,
        record: impl FnOnce(&mut dyn Visit),
    ) {
        let timestamp = self.clock.now();
        let site_id = self.sites.resolve(meta);
        SPILL_SCRATCH.with_borrow_mut(|spill| {
            spill.clear();
            let mut ev = ShmEmitInput {
                timestamp,
                stamp,
                related,
                v0: 0,
                v1: 0,
                site_id,
                kind: kind as u8,
                level: level_to_u8(meta.level()),
                tag0: ScalarTag::Empty as u8,
                tag1: ScalarTag::Empty as u8,
                idx0: 0,
                idx1: 0,
                count: 0,
            };
            let mut first_cs = None;
            let mut spill_fields = 0u16;
            {
                let mut visitor = ShmSpillVisitor {
                    ev: &mut ev,
                    spill,
                    spill_fields: &mut spill_fields,
                    render_debug: self.render_debug,
                    capture_callsite: false,
                    first_callsite: &mut first_cs,
                };
                record(&mut visitor);
            }
            if kind == Kind::Record && ev.count == 0 && spill_fields == 0 {
                return;
            }
            if !self
                .producer
                .emit_with_policy(self.policy, &ev, spill.as_slice())
            {
                self.dropped.fetch_add(1, Ordering::Relaxed);
            }
        });
    }

    #[inline]
    fn emit_empty(
        &self,
        meta: &'static Metadata<'static>,
        kind: Kind,
        stamp: u64,
        related: u64,
    ) {
        let site_id = self.sites.resolve(meta);
        let ev = ShmEmitInput {
            timestamp: self.clock.now(),
            stamp,
            related,
            v0: 0,
            v1: 0,
            site_id,
            kind: kind as u8,
            level: level_to_u8(meta.level()),
            tag0: ScalarTag::Empty as u8,
            tag1: ScalarTag::Empty as u8,
            idx0: 0,
            idx1: 0,
            count: 0,
        };
        if !self.producer.emit_with_policy(self.policy, &ev, &[]) {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl<S, C> Layer<S> for ShmTracingLayer<C>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    C: Clock + 'static,
{
    fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
        let _ = self.sites.resolve(metadata);
        Interest::always()
    }

    #[inline]
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let Some(_guard) = Guard::enter() else {
            return;
        };
        let key = next_stamp();
        let Some(span) = ctx.span(id) else {
            return;
        };
        let parent = span
            .parent()
            .and_then(|s| tracked(&s))
            .map_or(0, |t| t.key);
        span.extensions_mut().insert(Tracked { key });
        self.emit_fields(attrs.metadata(), Kind::Open, key, parent, |v| {
            attrs.record(v)
        });
    }

    #[inline]
    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, S>) {
        let Some(_guard) = Guard::enter() else {
            return;
        };
        let Some(span) = ctx.span(id) else {
            return;
        };
        if let Some(t) = tracked(&span) {
            self.emit_fields(span.metadata(), Kind::Record, next_stamp(), t.key, |v| {
                values.record(v)
            });
        }
    }

    #[inline]
    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let Some(_guard) = Guard::enter() else {
            return;
        };
        let stamp = next_stamp();
        let parent = ctx
            .event_span(event)
            .and_then(|s| tracked(&s))
            .map_or(0, |t| t.key);
        self.emit_fields(event.metadata(), Kind::Event, stamp, parent, |v| {
            event.record(v)
        });
    }

    #[inline]
    fn on_enter(&self, id: &Id, ctx: Context<'_, S>) {
        let Some(_guard) = Guard::enter() else {
            return;
        };
        let Some(span) = ctx.span(id) else {
            return;
        };
        if let Some(t) = tracked(&span) {
            self.emit_empty(span.metadata(), Kind::Enter, next_stamp(), t.key);
        }
    }

    #[inline]
    fn on_exit(&self, id: &Id, ctx: Context<'_, S>) {
        let Some(_guard) = Guard::enter() else {
            return;
        };
        let Some(span) = ctx.span(id) else {
            return;
        };
        if let Some(t) = tracked(&span) {
            self.emit_empty(span.metadata(), Kind::Exit, next_stamp(), t.key);
        }
    }

    #[inline]
    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        let _guard = Guard::enter();
        let Some(span) = ctx.span(&id) else {
            return;
        };
        if let Some(t) = tracked(&span) {
            self.emit_empty(span.metadata(), Kind::Close, next_stamp(), t.key);
        }
    }
}

// =============================================================================
// Shared Visitor packing up to 2 scalars inline (idx < 64) + circular spill
// =============================================================================

struct ShmSpillVisitor<'a> {
    ev: &'a mut ShmEmitInput,
    spill: &'a mut Vec<u8>,
    spill_fields: &'a mut u16,
    render_debug: bool,
    capture_callsite: bool,
    first_callsite: &'a mut Option<Identifier>,
}

impl ShmSpillVisitor<'_> {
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
        // Inline slots carry 6-bit field index (0..63); >= 64 spills seamlessly.
        if fidx < 64 && self.ev.count == 0 {
            self.ev.idx0 = fidx as u8;
            self.ev.tag0 = tag as u8;
            self.ev.v0 = bits;
            self.ev.count = 1;
        } else if fidx < 64 && self.ev.count == 1 {
            self.ev.idx1 = fidx as u8;
            self.ev.tag1 = tag as u8;
            self.ev.v1 = bits;
            self.ev.count = 2;
        } else if push_spill_field(self.spill, fidx as u8, spill_tag, &bits.to_le_bytes()) {
            *self.spill_fields = self.spill_fields.saturating_add(1);
        }
    }
}

impl Visit for ShmSpillVisitor<'_> {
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
            && push_spill_field(
                self.spill,
                f.index() as u8,
                SpillTag::Utf8,
                value.as_bytes(),
            )
        {
            *self.spill_fields = self.spill_fields.saturating_add(1);
        }
    }

    #[inline]
    fn record_bytes(&mut self, f: &Field, value: &[u8]) {
        self.note_field(f);
        if f.index() < 255
            && push_spill_field(self.spill, f.index() as u8, SpillTag::Bytes, value)
        {
            *self.spill_fields = self.spill_fields.saturating_add(1);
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
                *self.spill_fields = self.spill_fields.saturating_add(1);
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
