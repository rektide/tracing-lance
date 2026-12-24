//! All three front-ends affixed cleanly onto [`SoaTilePool`]:
//!
//! - **Front-End A (`SoaTracingSubscriber`)**: Zero-`Registry` [`tracing::Subscriber`]
//!   encoding 64-bit stamps directly into `tracing::Id`, compiling each callsite
//!   once into a zero-atomic TLS `CallsitePlan`, and writing both known-key typed
//!   fields and dynamic unknown fields 1-pass directly into CPU `c`'s active SoA tile.
//! - **Front-End B (`SoaTracingLayer`)**: [`tracing_subscriber::Layer`] for full
//!   `Registry` composition alongside `tracing_subscriber::fmt` or any `LookupSpan` layer.
//! - **Front-End C (`SoaWeaveSpan` + direct typed emitters)**: 16-byte stack-only
//!   native span + direct typed emitters writing into the exact same [`SoaTilePool`].

use crate::soa_pool::{CallsitePlan, FieldTarget, RowWriter, SoaColumnType, SoaTilePool};
use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    fmt,
    marker::PhantomData,
    sync::{
        Arc, Mutex, OnceLock, RwLock,
        atomic::{AtomicUsize, Ordering},
    },
};
use trace_capture::TracingSite;
use trace_clock_rdtsc::RdtscClock;
use trace_event::{Clock, Kind, next_stamp};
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

// Static fallback metadata when a span is moved without cloning across threads.
static LIFECYCLE_CALLSITE: DefaultCallsite = DefaultCallsite::new(&LIFECYCLE_META);
static LIFECYCLE_META: Metadata<'static> = Metadata::new(
    "span_lifecycle",
    "ringweave::soa",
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
    "ringweave::soa",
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

// =============================================================================
// Zero-Atomic TLS CallsitePlan Cache & Re-entrancy Guard
// =============================================================================

struct TlsPlanCache {
    last_pool: u64,
    last_ptr: usize,
    last_idx: usize,
    by_key: HashMap<(u64, usize), usize>,
    plans: Vec<Arc<CallsitePlan>>,
}

impl TlsPlanCache {
    fn new() -> Self {
        Self {
            last_pool: 0,
            last_ptr: 0,
            last_idx: 0,
            by_key: HashMap::with_capacity(32),
            plans: Vec::with_capacity(32),
        }
    }

    #[inline]
    fn get_or_insert(
        &mut self,
        pool: &SoaTilePool,
        meta: &'static Metadata<'static>,
    ) -> &CallsitePlan {
        let pool_id = pool.pool_id();
        let ptr = std::ptr::from_ref(meta) as usize;
        if self.last_pool == pool_id && self.last_ptr == ptr {
            return &self.plans[self.last_idx];
        }
        if let Some(&idx) = self.by_key.get(&(pool_id, ptr)) {
            self.last_pool = pool_id;
            self.last_ptr = ptr;
            self.last_idx = idx;
            return &self.plans[idx];
        }
        let plan = pool.get_or_register_site(TracingSite(meta));
        let idx = self.plans.len();
        self.plans.push(plan);
        self.by_key.insert((pool_id, ptr), idx);
        self.last_pool = pool_id;
        self.last_ptr = ptr;
        self.last_idx = idx;
        &self.plans[idx]
    }

    fn clear(&mut self) {
        self.last_pool = 0;
        self.last_ptr = 0;
        self.last_idx = 0;
        self.by_key.clear();
        self.plans.clear();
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
    static TLS_PLANS: RefCell<TlsPlanCache> = RefCell::new(TlsPlanCache::new());
    static SPAN_STACK: RefCell<SpanStack> = RefCell::new(SpanStack::new());
    static WEAVE_CURRENT_PARENT: Cell<u64> = const { Cell::new(0) };
    static THREAD_DIRECT: RefCell<Option<Arc<SoaDirectSink>>> = const { RefCell::new(None) };
}

/// Reset current thread's cached span stack and plan cache (handy in tests).
pub fn reset_thread_state() {
    TLS_PLANS.with_borrow_mut(TlsPlanCache::clear);
    SPAN_STACK.with_borrow_mut(SpanStack::clear);
    WEAVE_CURRENT_PARENT.with(|c| c.set(0));
}

struct ReentrancyGuard;
impl ReentrancyGuard {
    #[inline]
    fn enter() -> Option<Self> {
        if ACTIVE.with(|f| f.replace(true)) {
            return None;
        }
        Some(Self)
    }
}
impl Drop for ReentrancyGuard {
    #[inline]
    fn drop(&mut self) {
        ACTIVE.with(|f| f.set(false));
    }
}

// =============================================================================
// Compile-Time Zero-Cost `ExtraPolicy`
// =============================================================================

/// Compile-time policy governing whether unknown or type-mismatched fields are
/// captured into the flat typed `extra` column or compiled away completely.
pub trait ExtraPolicy: Copy + Send + Sync + 'static {
    const CAPTURE_EXTRA: bool;
}

/// Default policy: losslessly capture all unknown and type-mismatched fields
/// into the unified typed `extra` column (`ExtraValueTag` + `Dictionary(UInt16, Utf8)`).
#[derive(Clone, Copy, Debug, Default)]
pub struct LosslessTypedExtra;
impl ExtraPolicy for LosslessTypedExtra {
    const CAPTURE_EXTRA: bool = true;
}

/// Opt-in zero-overhead policy: skip all unknown and type-mismatched fields
/// at compile time (`if !E::CAPTURE_EXTRA` folds away), leaving `extra` all-null.
#[derive(Clone, Copy, Debug, Default)]
pub struct DropUnknowns;
impl ExtraPolicy for DropUnknowns {
    const CAPTURE_EXTRA: bool = false;
}

// =============================================================================
// Shared 1-Pass `tracing::field::Visit` -> `RowWriter` Adapter
// =============================================================================

struct SoaFieldVisitor<'pool, 'p, 'w, 't, E: ExtraPolicy> {
    pool: &'pool SoaTilePool,
    plan: &'p CallsitePlan,
    writer: &'w mut RowWriter<'t>,
    render_debug: bool,
    _extra: PhantomData<E>,
}

impl<E: ExtraPolicy> SoaFieldVisitor<'_, '_, '_, '_, E> {
    #[inline(always)]
    fn target_for(&self, field: &Field) -> FieldTarget {
        let idx = field.index();
        if let Some(&t) = self.plan.targets.get(idx) {
            t
        } else {
            self.pool.classify_field(field.name())
        }
    }
}

impl<E: ExtraPolicy> Visit for SoaFieldVisitor<'_, '_, '_, '_, E> {
    #[inline]
    fn record_u64(&mut self, field: &Field, value: u64) {
        match self.target_for(field) {
            FieldTarget::Promoted {
                col_idx,
                ty: SoaColumnType::U64,
                ..
            } => self.writer.set_u64(usize::from(col_idx), value),
            FieldTarget::Promoted {
                fallback_key_id: key_id,
                ..
            }
            | FieldTarget::Extra(key_id) => {
                if E::CAPTURE_EXTRA {
                    self.writer.push_extra_u64(key_id, value);
                }
            }
        }
    }

    #[inline]
    fn record_i64(&mut self, field: &Field, value: i64) {
        match self.target_for(field) {
            FieldTarget::Promoted {
                col_idx,
                ty: SoaColumnType::I64,
                ..
            } => self.writer.set_i64(usize::from(col_idx), value),
            FieldTarget::Promoted {
                col_idx,
                ty: SoaColumnType::U64,
                fallback_key_id,
            } => {
                if let Ok(u) = u64::try_from(value) {
                    self.writer.set_u64(usize::from(col_idx), u);
                } else if E::CAPTURE_EXTRA {
                    self.writer.push_extra_i64(fallback_key_id, value);
                }
            }
            FieldTarget::Promoted {
                fallback_key_id: key_id,
                ..
            }
            | FieldTarget::Extra(key_id) => {
                if E::CAPTURE_EXTRA {
                    self.writer.push_extra_i64(key_id, value);
                }
            }
        }
    }

    #[inline]
    fn record_u128(&mut self, field: &Field, value: u128) {
        match self.target_for(field) {
            FieldTarget::Promoted {
                col_idx,
                ty: SoaColumnType::U64,
                fallback_key_id,
            } => {
                if let Ok(u) = u64::try_from(value) {
                    self.writer.set_u64(usize::from(col_idx), u);
                } else if E::CAPTURE_EXTRA {
                    self.writer.push_extra_display(fallback_key_id, &value);
                }
            }
            FieldTarget::Promoted {
                col_idx,
                ty: SoaColumnType::I64,
                fallback_key_id,
            } => {
                if let Ok(i) = i64::try_from(value) {
                    self.writer.set_i64(usize::from(col_idx), i);
                } else if E::CAPTURE_EXTRA {
                    self.writer.push_extra_display(fallback_key_id, &value);
                }
            }
            FieldTarget::Promoted {
                fallback_key_id: key_id,
                ..
            }
            | FieldTarget::Extra(key_id) => {
                if E::CAPTURE_EXTRA {
                    self.writer.push_extra_display(key_id, &value);
                }
            }
        }
    }

    #[inline]
    fn record_i128(&mut self, field: &Field, value: i128) {
        match self.target_for(field) {
            FieldTarget::Promoted {
                col_idx,
                ty: SoaColumnType::I64,
                fallback_key_id,
            } => {
                if let Ok(i) = i64::try_from(value) {
                    self.writer.set_i64(usize::from(col_idx), i);
                } else if E::CAPTURE_EXTRA {
                    self.writer.push_extra_display(fallback_key_id, &value);
                }
            }
            FieldTarget::Promoted {
                col_idx,
                ty: SoaColumnType::U64,
                fallback_key_id,
            } => {
                if let Ok(u) = u64::try_from(value) {
                    self.writer.set_u64(usize::from(col_idx), u);
                } else if E::CAPTURE_EXTRA {
                    self.writer.push_extra_display(fallback_key_id, &value);
                }
            }
            FieldTarget::Promoted {
                fallback_key_id: key_id,
                ..
            }
            | FieldTarget::Extra(key_id) => {
                if E::CAPTURE_EXTRA {
                    self.writer.push_extra_display(key_id, &value);
                }
            }
        }
    }

    #[inline]
    fn record_f64(&mut self, field: &Field, value: f64) {
        match self.target_for(field) {
            FieldTarget::Promoted {
                col_idx,
                ty: SoaColumnType::F64,
                ..
            } => self.writer.set_f64(usize::from(col_idx), value),
            FieldTarget::Promoted {
                fallback_key_id: key_id,
                ..
            }
            | FieldTarget::Extra(key_id) => {
                if E::CAPTURE_EXTRA {
                    self.writer.push_extra_f64(key_id, value);
                }
            }
        }
    }

    #[inline]
    fn record_bool(&mut self, field: &Field, value: bool) {
        match self.target_for(field) {
            FieldTarget::Promoted {
                col_idx,
                ty: SoaColumnType::Bool,
                ..
            } => self.writer.set_bool(usize::from(col_idx), value),
            FieldTarget::Promoted {
                fallback_key_id: key_id,
                ..
            }
            | FieldTarget::Extra(key_id) => {
                if E::CAPTURE_EXTRA {
                    self.writer.push_extra_bool(key_id, value);
                }
            }
        }
    }

    #[inline]
    fn record_str(&mut self, field: &Field, value: &str) {
        match self.target_for(field) {
            FieldTarget::Promoted {
                col_idx,
                ty: SoaColumnType::Utf8,
                ..
            } => self.writer.set_str(usize::from(col_idx), value),
            FieldTarget::Promoted {
                fallback_key_id: key_id,
                ..
            }
            | FieldTarget::Extra(key_id) => {
                if E::CAPTURE_EXTRA {
                    self.writer.push_extra_str(key_id, value);
                }
            }
        }
    }

    #[inline]
    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        match self.target_for(field) {
            FieldTarget::Promoted {
                col_idx,
                ty: SoaColumnType::Utf8,
                ..
            } => self
                .writer
                .set_fmt(usize::from(col_idx), format_args!("{value}")),
            FieldTarget::Promoted {
                fallback_key_id: key_id,
                ..
            }
            | FieldTarget::Extra(key_id) => {
                if E::CAPTURE_EXTRA {
                    self.writer.push_extra_display(key_id, value);
                }
            }
        }
    }

    #[inline]
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if !self.render_debug {
            return;
        }
        match self.target_for(field) {
            FieldTarget::Promoted {
                col_idx,
                ty: SoaColumnType::Utf8,
                ..
            } => self
                .writer
                .set_fmt(usize::from(col_idx), format_args!("{value:?}")),
            FieldTarget::Promoted {
                fallback_key_id: key_id,
                ..
            }
            | FieldTarget::Extra(key_id) => {
                if E::CAPTURE_EXTRA {
                    self.writer.push_extra_debug(key_id, value);
                }
            }
        }
    }
}

#[inline]
fn emit_tracing_empty(
    pool: &SoaTilePool,
    clock: &impl Clock,
    meta: &'static Metadata<'static>,
    kind: Kind,
    stamp: u64,
    related: u64,
) {
    let ts = clock.now();
    TLS_PLANS.with_borrow_mut(|cache| {
        let plan = cache.get_or_insert(pool, meta);
        let _ = pool.emit_row(ts, stamp, related, kind, plan.level, plan.site_id, false, |_| {});
    });
}

#[inline]
#[allow(clippy::too_many_arguments)]
fn emit_tracing_fields<E: ExtraPolicy>(
    pool: &SoaTilePool,
    clock: &impl Clock,
    meta: &'static Metadata<'static>,
    kind: Kind,
    stamp: u64,
    related: u64,
    render_debug: bool,
    skip_if_empty: bool,
    record: impl FnOnce(&mut dyn Visit),
) {
    let ts = clock.now();
    TLS_PLANS.with_borrow_mut(|cache| {
        let plan = cache.get_or_insert(pool, meta);
        let _ = pool.emit_row(
            ts,
            stamp,
            related,
            kind,
            plan.level,
            plan.site_id,
            skip_if_empty,
            |writer| {
                let mut visitor = SoaFieldVisitor::<E> {
                    pool,
                    plan,
                    writer,
                    render_debug,
                    _extra: PhantomData,
                };
                record(&mut visitor);
            },
        );
    });
}

#[inline]
fn emit_follows_from_row<E: ExtraPolicy>(
    pool: &SoaTilePool,
    clock: &impl Clock,
    subject_key: u64,
    follows_key: u64,
) {
    let ts = clock.now();
    let stamp = next_stamp();
    TLS_PLANS.with_borrow_mut(|cache| {
        let plan = cache.get_or_insert(pool, &FOLLOWS_FROM_META);
        let target = plan
            .targets
            .first()
            .copied()
            .unwrap_or_else(|| pool.classify_field("follows_from"));
        let _ = pool.emit_row(
            ts,
            stamp,
            subject_key,
            Kind::Record,
            plan.level,
            plan.site_id,
            false,
            |writer| match target {
                FieldTarget::Promoted {
                    col_idx,
                    ty: SoaColumnType::U64,
                    ..
                } => writer.set_u64(usize::from(col_idx), follows_key),
                FieldTarget::Promoted {
                    fallback_key_id: key_id,
                    ..
                }
                | FieldTarget::Extra(key_id) => {
                    if E::CAPTURE_EXTRA {
                        writer.push_extra_u64(key_id, follows_key);
                    }
                }
            },
        );
    });
}

// =============================================================================
// Front-End A: `SoaTracingSubscriber` (Zero-`Registry` `tracing::Subscriber`)
// =============================================================================

#[derive(Clone, Copy)]
struct CloneEntry {
    refs: u32,
    meta: &'static Metadata<'static>,
}

/// Zero-`Registry` [`tracing::Subscriber`] writing directly into a per-CPU
/// [`SoaTilePool`].
///
/// Parameterized over compile-time [`ExtraPolicy`] `E` (defaults to
/// [`LosslessTypedExtra`]; opt into [`DropUnknowns`] via
/// [`Self::with_extra_policy`]).
pub struct SoaTracingSubscriber<C, E: ExtraPolicy = LosslessTypedExtra> {
    pool: Arc<SoaTilePool>,
    clock: C,
    render_debug: bool,
    max_level: LevelFilter,
    active_clones: AtomicUsize,
    clone_table: Mutex<HashMap<u64, CloneEntry>>,
    callsites: RwLock<HashMap<Identifier, &'static Metadata<'static>>>,
    _extra: PhantomData<E>,
}

impl<C: Clock> SoaTracingSubscriber<C, LosslessTypedExtra> {
    pub fn new(pool: Arc<SoaTilePool>, clock: C, render_debug: bool) -> Self {
        Self::new_with_extra_policy(pool, clock, render_debug)
    }
}

impl<C: Clock, E: ExtraPolicy> SoaTracingSubscriber<C, E> {
    pub fn new_with_extra_policy(pool: Arc<SoaTilePool>, clock: C, render_debug: bool) -> Self {
        Self {
            pool,
            clock,
            render_debug,
            max_level: LevelFilter::TRACE,
            active_clones: AtomicUsize::new(0),
            clone_table: Mutex::new(HashMap::new()),
            callsites: RwLock::new(HashMap::new()),
            _extra: PhantomData,
        }
    }

    /// Switch compile-time [`ExtraPolicy`] (e.g. `.with_extra_policy::<DropUnknowns>()`).
    pub fn with_extra_policy<E2: ExtraPolicy>(self) -> SoaTracingSubscriber<C, E2> {
        SoaTracingSubscriber {
            pool: self.pool,
            clock: self.clock,
            render_debug: self.render_debug,
            max_level: self.max_level,
            active_clones: self.active_clones,
            clone_table: self.clone_table,
            callsites: self.callsites,
            _extra: PhantomData,
        }
    }

    pub fn with_max_level(mut self, max_level: LevelFilter) -> Self {
        self.max_level = max_level;
        self
    }

    pub fn pool(&self) -> &Arc<SoaTilePool> {
        &self.pool
    }

    #[cold]
    fn lookup_clone_meta(&self, span_key: u64) -> Option<&'static Metadata<'static>> {
        let map = self.clone_table.lock().unwrap_or_else(|e| e.into_inner());
        map.get(&span_key).map(|e| e.meta)
    }

    #[inline]
    fn resolve_meta(&self, span_key: u64) -> &'static Metadata<'static> {
        if let Some(meta) = SPAN_STACK.with_borrow(|s| s.lookup_meta(span_key)) {
            return meta;
        }
        if self.active_clones.load(Ordering::Acquire) != 0
            && let Some(meta) = self.lookup_clone_meta(span_key)
        {
            return meta;
        }
        &LIFECYCLE_META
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

impl<C: Clock + 'static, E: ExtraPolicy> Subscriber for SoaTracingSubscriber<C, E> {
    fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
        let _ = self.pool.get_or_register_site(TracingSite(metadata));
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
        emit_tracing_fields::<E>(
            &self.pool,
            &self.clock,
            meta,
            Kind::Open,
            key,
            parent,
            self.render_debug,
            false,
            |v| attrs.record(v),
        );
        Id::from_u64(key)
    }

    #[inline]
    fn record(&self, span: &Id, values: &Record<'_>) {
        let Some(_guard) = ReentrancyGuard::enter() else {
            return;
        };
        let span_key = span.into_u64();
        let meta = self.resolve_meta(span_key);
        let stamp = next_stamp();
        emit_tracing_fields::<E>(
            &self.pool,
            &self.clock,
            meta,
            Kind::Record,
            stamp,
            span_key,
            self.render_debug,
            true,
            |v| values.record(v),
        );
    }

    #[inline]
    fn record_follows_from(&self, span: &Id, follows: &Id) {
        let Some(_guard) = ReentrancyGuard::enter() else {
            return;
        };
        emit_follows_from_row::<E>(&self.pool, &self.clock, span.into_u64(), follows.into_u64());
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
        emit_tracing_fields::<E>(
            &self.pool,
            &self.clock,
            event.metadata(),
            Kind::Event,
            stamp,
            parent,
            self.render_debug,
            false,
            |v| event.record(v),
        );
    }

    #[inline]
    fn enter(&self, span: &Id) {
        let span_key = span.into_u64();
        let meta = self.resolve_meta(span_key);
        SPAN_STACK.with_borrow_mut(|s| s.push(span_key, meta));
        let Some(_guard) = ReentrancyGuard::enter() else {
            return;
        };
        emit_tracing_empty(&self.pool, &self.clock, meta, Kind::Enter, next_stamp(), span_key);
    }

    #[inline]
    fn exit(&self, span: &Id) {
        let span_key = span.into_u64();
        let meta = SPAN_STACK
            .with_borrow_mut(|s| s.pop(span_key))
            .unwrap_or_else(|| self.resolve_meta(span_key));
        let Some(_guard) = ReentrancyGuard::enter() else {
            return;
        };
        emit_tracing_empty(&self.pool, &self.clock, meta, Kind::Exit, next_stamp(), span_key);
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
            emit_tracing_empty(&self.pool, &self.clock, meta, Kind::Close, next_stamp(), span_key);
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
// Front-End B: `SoaTracingLayer` (`tracing_subscriber::Layer` for `Registry`)
// =============================================================================

#[derive(Clone, Copy)]
struct Tracked {
    key: u64,
}

#[inline]
fn tracked<'a, S: LookupSpan<'a>>(span: &SpanRef<'a, S>) -> Option<Tracked> {
    span.extensions().get::<Tracked>().copied()
}

/// [`tracing_subscriber::Layer`] affixing `tracing_subscriber::Registry`
/// composition directly onto [`SoaTilePool`].
///
/// Parameterized over compile-time [`ExtraPolicy`] `E` (defaults to
/// [`LosslessTypedExtra`]; opt into [`DropUnknowns`] via
/// [`Self::with_extra_policy`]).
pub struct SoaTracingLayer<C, E: ExtraPolicy = LosslessTypedExtra> {
    pool: Arc<SoaTilePool>,
    clock: C,
    render_debug: bool,
    _extra: PhantomData<E>,
}

impl<C: Clock> SoaTracingLayer<C, LosslessTypedExtra> {
    pub fn new(pool: Arc<SoaTilePool>, clock: C, render_debug: bool) -> Self {
        Self::new_with_extra_policy(pool, clock, render_debug)
    }
}

impl<C: Clock, E: ExtraPolicy> SoaTracingLayer<C, E> {
    pub fn new_with_extra_policy(pool: Arc<SoaTilePool>, clock: C, render_debug: bool) -> Self {
        Self {
            pool,
            clock,
            render_debug,
            _extra: PhantomData,
        }
    }

    /// Switch compile-time [`ExtraPolicy`] (e.g. `.with_extra_policy::<DropUnknowns>()`).
    pub fn with_extra_policy<E2: ExtraPolicy>(self) -> SoaTracingLayer<C, E2> {
        SoaTracingLayer {
            pool: self.pool,
            clock: self.clock,
            render_debug: self.render_debug,
            _extra: PhantomData,
        }
    }

    pub fn pool(&self) -> &Arc<SoaTilePool> {
        &self.pool
    }
}

impl<S, C, E> Layer<S> for SoaTracingLayer<C, E>
where
    S: Subscriber + for<'lookup> LookupSpan<'lookup>,
    C: Clock + 'static,
    E: ExtraPolicy,
{
    fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
        let _ = self.pool.get_or_register_site(TracingSite(metadata));
        Interest::always()
    }

    #[inline]
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let Some(_guard) = ReentrancyGuard::enter() else {
            return;
        };
        let key = next_stamp();
        let parent = if attrs.is_root() {
            0
        } else if let Some(explicit) = attrs.parent() {
            ctx.span(explicit)
                .and_then(|s| tracked(&s))
                .map_or(0, |t| t.key)
        } else {
            ctx.lookup_current()
                .and_then(|s| tracked(&s))
                .map_or(0, |t| t.key)
        };
        if let Some(span) = ctx.span(id) {
            span.extensions_mut().insert(Tracked { key });
        }
        emit_tracing_fields::<E>(
            &self.pool,
            &self.clock,
            attrs.metadata(),
            Kind::Open,
            key,
            parent,
            self.render_debug,
            false,
            |v| attrs.record(v),
        );
    }

    #[inline]
    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, S>) {
        let Some(_guard) = ReentrancyGuard::enter() else {
            return;
        };
        let Some(span) = ctx.span(id) else {
            return;
        };
        let Some(t) = tracked(&span) else {
            return;
        };
        let meta = span.metadata();
        emit_tracing_fields::<E>(
            &self.pool,
            &self.clock,
            meta,
            Kind::Record,
            next_stamp(),
            t.key,
            self.render_debug,
            true,
            |v| values.record(v),
        );
    }

    #[inline]
    fn on_follows_from(&self, id: &Id, follows: &Id, ctx: Context<'_, S>) {
        let Some(_guard) = ReentrancyGuard::enter() else {
            return;
        };
        let Some(span) = ctx.span(id) else {
            return;
        };
        let Some(t) = tracked(&span) else {
            return;
        };
        let Some(follows_span) = ctx.span(follows) else {
            return;
        };
        let Some(ft) = tracked(&follows_span) else {
            return;
        };
        emit_follows_from_row::<E>(&self.pool, &self.clock, t.key, ft.key);
    }

    #[inline]
    fn on_enter(&self, id: &Id, ctx: Context<'_, S>) {
        let Some(_guard) = ReentrancyGuard::enter() else {
            return;
        };
        let Some(span) = ctx.span(id) else {
            return;
        };
        let Some(t) = tracked(&span) else {
            return;
        };
        emit_tracing_empty(
            &self.pool,
            &self.clock,
            span.metadata(),
            Kind::Enter,
            next_stamp(),
            t.key,
        );
    }

    #[inline]
    fn on_exit(&self, id: &Id, ctx: Context<'_, S>) {
        let Some(_guard) = ReentrancyGuard::enter() else {
            return;
        };
        let Some(span) = ctx.span(id) else {
            return;
        };
        let Some(t) = tracked(&span) else {
            return;
        };
        emit_tracing_empty(
            &self.pool,
            &self.clock,
            span.metadata(),
            Kind::Exit,
            next_stamp(),
            t.key,
        );
    }

    #[inline]
    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let Some(_guard) = ReentrancyGuard::enter() else {
            return;
        };
        let parent = if event.is_root() {
            0
        } else if let Some(explicit) = event.parent() {
            ctx.span(explicit)
                .and_then(|s| tracked(&s))
                .map_or(0, |t| t.key)
        } else {
            ctx.lookup_current()
                .and_then(|s| tracked(&s))
                .map_or(0, |t| t.key)
        };
        emit_tracing_fields::<E>(
            &self.pool,
            &self.clock,
            event.metadata(),
            Kind::Event,
            next_stamp(),
            parent,
            self.render_debug,
            false,
            |v| event.record(v),
        );
    }

    #[inline]
    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        let Some(_guard) = ReentrancyGuard::enter() else {
            return;
        };
        let Some(span) = ctx.span(&id) else {
            return;
        };
        let Some(t) = tracked(&span) else {
            return;
        };
        emit_tracing_empty(
            &self.pool,
            &self.clock,
            span.metadata(),
            Kind::Close,
            next_stamp(),
            t.key,
        );
    }
}

// =============================================================================
// Front-End C: `SoaWeaveSpan` (16B Stack Span) + Direct Typed Emitters
// =============================================================================

/// Direct sink binding a [`SoaTilePool`] and [`RdtscClock`] for Front-End C.
pub struct SoaDirectSink {
    pool: Arc<SoaTilePool>,
    clock: RdtscClock,
    close_site_id: u16,
    region_key_id: u16,
    retries_key_id: u16,
    msg_key_id: u16,
}

impl SoaDirectSink {
    pub fn new(pool: Arc<SoaTilePool>, clock: RdtscClock) -> Self {
        let close_site_id = pool.register_direct_site("ringweave::native", "span_close", 2);
        let region_key_id = pool.intern_extra_key("region");
        let retries_key_id = pool.intern_extra_key("retries");
        let msg_key_id = pool.intern_extra_key("msg");
        Self {
            pool,
            clock,
            close_site_id,
            region_key_id,
            retries_key_id,
            msg_key_id,
        }
    }

    pub fn pool(&self) -> &Arc<SoaTilePool> {
        &self.pool
    }

    pub fn register_site(&self, target: &'static str, name: &'static str, level: u8) -> u16 {
        self.pool.register_direct_site(target, name, level)
    }

    #[inline]
    pub fn now(&self) -> u64 {
        self.clock.now()
    }
}

static GLOBAL_SOA_DIRECT: OnceLock<SoaDirectSink> = OnceLock::new();

/// Install a process-global [`SoaDirectSink`].
pub fn set_global_soa_direct(sink: SoaDirectSink) -> Result<(), &'static str> {
    GLOBAL_SOA_DIRECT
        .set(sink)
        .map_err(|_| "global SoaDirectSink already initialized")
}

/// Bind a thread-local [`SoaDirectSink`] for the duration of `f` (zero `Arc`
/// traffic on hot calls inside `f`).
pub fn with_local_soa_direct<R>(sink: Arc<SoaDirectSink>, f: impl FnOnce() -> R) -> R {
    struct Restore {
        prev: Option<Arc<SoaDirectSink>>,
        prev_parent: u64,
    }
    impl Drop for Restore {
        fn drop(&mut self) {
            THREAD_DIRECT.with_borrow_mut(|slot| *slot = self.prev.take());
            WEAVE_CURRENT_PARENT.with(|c| c.set(self.prev_parent));
        }
    }
    let prev = THREAD_DIRECT.with_borrow_mut(|slot| slot.replace(sink));
    let prev_parent = WEAVE_CURRENT_PARENT.with(|c| c.replace(0));
    let _guard = Restore { prev, prev_parent };
    f()
}

#[inline(always)]
fn with_active_direct<R>(f: impl FnOnce(&SoaDirectSink) -> R) -> Option<R> {
    if let Some(global) = GLOBAL_SOA_DIRECT.get() {
        return Some(f(global));
    }
    THREAD_DIRECT.with_borrow(|slot| slot.as_deref().map(f))
}

/// 16-byte stack-only native span writing directly into [`SoaTilePool`].
#[derive(Debug)]
pub struct SoaWeaveSpan {
    stamp: u64,
    prev_parent: u64,
}

const _: () = assert!(std::mem::size_of::<SoaWeaveSpan>() == 16);

impl SoaWeaveSpan {
    #[inline(always)]
    pub const fn stamp(&self) -> u64 {
        self.stamp
    }

    #[inline(always)]
    pub const fn prev_parent(&self) -> u64 {
        self.prev_parent
    }

    /// Open a 0-field native span.
    #[inline]
    pub fn open_0(site_id: u16, level: u8) -> Self {
        let stamp = next_stamp();
        let prev_parent = WEAVE_CURRENT_PARENT.with(|c| c.replace(stamp));
        with_active_direct(|sink| {
            let ts = sink.now();
            let _ = sink.pool.emit_row(
                ts,
                stamp,
                prev_parent,
                Kind::Open,
                level,
                site_id,
                false,
                |_| {},
            );
        });
        Self { stamp, prev_parent }
    }

    /// Open a native HTTP span with `route` + `status` written directly to SoA columns.
    #[inline]
    pub fn open_http(site_id: u16, level: u8, route: &str, status: u64) -> Self {
        let stamp = next_stamp();
        let prev_parent = WEAVE_CURRENT_PARENT.with(|c| c.replace(stamp));
        with_active_direct(|sink| {
            let ts = sink.now();
            let _ = sink.pool.emit_row(
                ts,
                stamp,
                prev_parent,
                Kind::Open,
                level,
                site_id,
                false,
                |w| {
                    w.set_route(route);
                    w.set_status(status);
                },
            );
        });
        Self { stamp, prev_parent }
    }

    /// Open a native mixed span with known (`route`, `status`) + unknown (`region`) fields.
    #[inline]
    pub fn open_mixed(
        site_id: u16,
        level: u8,
        route: &str,
        status: u64,
        region: &str,
    ) -> Self {
        let stamp = next_stamp();
        let prev_parent = WEAVE_CURRENT_PARENT.with(|c| c.replace(stamp));
        with_active_direct(|sink| {
            let ts = sink.now();
            let _ = sink.pool.emit_row(
                ts,
                stamp,
                prev_parent,
                Kind::Open,
                level,
                site_id,
                false,
                |w| {
                    w.set_route(route);
                    w.set_status(status);
                    w.push_extra_str(sink.region_key_id, region);
                },
            );
        });
        Self { stamp, prev_parent }
    }
}

impl Drop for SoaWeaveSpan {
    #[inline]
    fn drop(&mut self) {
        if self.stamp == 0 {
            return;
        }
        WEAVE_CURRENT_PARENT.with(|c| c.set(self.prev_parent));
        let related = self.stamp;
        with_active_direct(|sink| {
            let ts = sink.now();
            let _ = sink.pool.emit_row(
                ts,
                next_stamp(),
                related,
                Kind::Close,
                2,
                sink.close_site_id,
                false,
                |_| {},
            );
        });
    }
}

/// Direct fieldless poll/lifecycle event.
#[inline]
pub fn emit_direct_poll(site_id: u16, level: u8, kind: Kind) {
    let parent = WEAVE_CURRENT_PARENT.with(Cell::get);
    with_active_direct(|sink| {
        let ts = sink.now();
        let _ = sink.pool.emit_row(
            ts,
            next_stamp(),
            parent,
            kind,
            level,
            site_id,
            false,
            |_| {},
        );
    });
}

/// Direct known-scalar event (`status`, `latency_us`, `ok`).
#[inline]
pub fn emit_direct_scalar(site_id: u16, level: u8, status: u64, latency_us: u64, ok: bool) {
    let parent = WEAVE_CURRENT_PARENT.with(Cell::get);
    with_active_direct(|sink| {
        let ts = sink.now();
        let _ = sink.pool.emit_row(
            ts,
            next_stamp(),
            parent,
            Kind::Event,
            level,
            site_id,
            false,
            |w| {
                w.set_status(status);
                w.set_latency_us(latency_us);
                w.set_ok(ok);
            },
        );
    });
}

/// Direct known-key HTTP event (`status`, `latency_us`, `ok`, `route`, `user`).
#[inline]
pub fn emit_direct_http(
    site_id: u16,
    level: u8,
    status: u64,
    latency_us: u64,
    ok: bool,
    route: &str,
    user: &str,
) {
    let parent = WEAVE_CURRENT_PARENT.with(Cell::get);
    with_active_direct(|sink| {
        let ts = sink.now();
        let _ = sink.pool.emit_row(
            ts,
            next_stamp(),
            parent,
            Kind::Event,
            level,
            site_id,
            false,
            |w| {
                w.set_status(status);
                w.set_latency_us(latency_us);
                w.set_ok(ok);
                w.set_route(route);
                w.set_user(user);
            },
        );
    });
}

/// Direct mixed known + unknown dynamic-field event.
#[inline]
#[allow(clippy::too_many_arguments)]
pub fn emit_direct_mixed(
    site_id: u16,
    level: u8,
    status: u64,
    latency_us: u64,
    ok: bool,
    route: &str,
    user: &str,
    region: &str,
    retries: u64,
    msg: &str,
) {
    let parent = WEAVE_CURRENT_PARENT.with(Cell::get);
    with_active_direct(|sink| {
        let ts = sink.now();
        let _ = sink.pool.emit_row(
            ts,
            next_stamp(),
            parent,
            Kind::Event,
            level,
            site_id,
            false,
            |w| {
                w.set_status(status);
                w.set_latency_us(latency_us);
                w.set_ok(ok);
                w.set_route(route);
                w.set_user(user);
                w.push_extra_str(sink.region_key_id, region);
                w.push_extra_u64(sink.retries_key_id, retries);
                w.push_extra_str(sink.msg_key_id, msg);
            },
        );
    });
}
