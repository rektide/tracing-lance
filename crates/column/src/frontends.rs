//! All three front-ends affixed cleanly onto [`SoaTilePool`]:
//!
//! - **Front-End A (`SoaTracingSubscriber`)**: Zero-`Registry` [`tracing::Subscriber`]
//!   encoding 64-bit stamps directly into `tracing::Id`, compiling each callsite
//!   once into a zero-atomic TLS `CallsitePlan`, and writing both known-key typed
//!   fields and dynamic unknown fields 1-pass directly into CPU `c`'s active SoA tile.
//! - **Front-End B (`SoaTracingLayer`)**: [`tracing_subscriber::Layer`] for full
//!   `Registry` composition alongside `tracing_subscriber::fmt` or any `LookupSpan` layer.
//! - **Front-End C (`SoaWeaveSpan` + direct emitters)**: 16-byte stack-only
//!   native span + schema-agnostic and typed direct emitters writing into the
//!   exact same [`SoaTilePool`].

use crate::pool::{
    CallsitePlan, FieldTarget, LEVEL_INFO, RowWriter, SoaColumnType, SoaTilePool,
};
use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    fmt,
    marker::PhantomData,
    sync::{
        Arc, Mutex, OnceLock, RwLock,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
};
use trace_capture::TracingSite;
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
    static ACTIVE: Cell<bool> = const { Cell::new(false) };
    static TLS_PLANS: RefCell<TlsPlanCache> = RefCell::new(TlsPlanCache::new());
    static SPAN_STACKS: RefCell<SubscriberStacks> = RefCell::new(SubscriberStacks::new());
    static WEAVE_CURRENT_PARENT: Cell<u64> = const { Cell::new(0) };
    static THREAD_DIRECT: RefCell<Option<Arc<SoaDirectSink>>> = const { RefCell::new(None) };
}

/// Reset current thread's cached span stack and plan cache (handy in tests).
pub fn reset_thread_state() {
    TLS_PLANS.with_borrow_mut(TlsPlanCache::clear);
    SPAN_STACKS.with_borrow_mut(SubscriberStacks::clear);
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
// Compile-Time Zero-Cost Policies (`ExtraPolicy`, `IntPolicy`, `BytesPolicy`)
// =============================================================================

/// Compile-time projection policy governing whether user payload unknown or
/// type-mismatched fields are written into the flat typed `extra` column.
pub trait ExtraPolicy: Copy + Send + Sync + 'static {
    const CAPTURE_EXTRA: bool;
}

/// Default policy: losslessly capture all unknown and type-mismatched user
/// payload fields into the unified typed `extra` column
/// (`ExtraValueTag` + `Dictionary(UInt16, Utf8)`).
#[derive(Clone, Copy, Debug, Default)]
pub struct LosslessTypedExtra;
impl ExtraPolicy for LosslessTypedExtra {
    const CAPTURE_EXTRA: bool = true;
}

/// Opt-in projection policy: skips user payload extra writes (unknown and
/// type-mismatched fields) at compile time (`if !E::CAPTURE_EXTRA` folds away)
/// while keeping the tile schema, tile storage, and callsite key interning
/// uniform across consumers.
///
/// Structural causal graph edges emitted by `record_follows_from` /
/// `on_follows_from` are preserved independently of this payload projection.
#[derive(Clone, Copy, Debug, Default)]
pub struct DropUnknowns;
impl ExtraPolicy for DropUnknowns {
    const CAPTURE_EXTRA: bool = false;
}

/// Compile-time policy governing whether non-negative signed `i64` values are
/// widened into promoted `U64` columns or preserved strictly as `I64` in `extra`.
pub trait IntPolicy: Copy + Send + Sync + 'static {
    const WIDEN_NON_NEGATIVE_I64: bool;
}

/// Default policy: preserve signed `i64` type strictly — leave promoted `U64`
/// columns `NULL` and spill `(key, value, ExtraValueTag::I64)` into `extra`.
#[derive(Clone, Copy, Debug, Default)]
pub struct StrictInts;
impl IntPolicy for StrictInts {
    const WIDEN_NON_NEGATIVE_I64: bool = false;
}

/// Opt-in policy: promote non-negative `i64` values (`>= 0`) into promoted `U64`
/// columns, while still spilling negative `i64` values into `extra` with `ExtraValueTag::I64`.
#[derive(Clone, Copy, Debug, Default)]
pub struct WidenNonNegativeI64;
impl IntPolicy for WidenNonNegativeI64 {
    const WIDEN_NON_NEGATIVE_I64: bool = true;
}

/// Compile-time policy governing whether `Visit::record_bytes` slices are
/// captured into `extra` with `ExtraValueTag::Bytes` or compiled away.
pub trait BytesPolicy: Copy + Send + Sync + 'static {
    const CAPTURE_BYTES: bool;
}

/// Default policy: capture byte slices into `extra` with `ExtraValueTag::Bytes`.
#[derive(Clone, Copy, Debug, Default)]
pub struct CaptureBytes;
impl BytesPolicy for CaptureBytes {
    const CAPTURE_BYTES: bool = true;
}

/// Opt-out zero-overhead policy: compile away `Visit::record_bytes`.
#[derive(Clone, Copy, Debug, Default)]
pub struct DropBytes;
impl BytesPolicy for DropBytes {
    const CAPTURE_BYTES: bool = false;
}

// =============================================================================
// Shared 1-Pass `tracing::field::Visit` -> `RowWriter` Adapter
// =============================================================================

struct SoaFieldVisitor<'pool, 'p, 'w, 't, E: ExtraPolicy, I: IntPolicy, B: BytesPolicy> {
    pool: &'pool SoaTilePool,
    plan: &'p CallsitePlan,
    writer: &'w mut RowWriter<'t>,
    render_debug: bool,
    _policies: PhantomData<(E, I, B)>,
}

impl<E: ExtraPolicy, I: IntPolicy, B: BytesPolicy> SoaFieldVisitor<'_, '_, '_, '_, E, I, B> {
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

impl<E: ExtraPolicy, I: IntPolicy, B: BytesPolicy> Visit
    for SoaFieldVisitor<'_, '_, '_, '_, E, I, B>
{
    #[inline]
    fn record_u64(&mut self, field: &Field, value: u64) {
        match self.target_for(field) {
            FieldTarget::Promoted {
                col_idx,
                ty: SoaColumnType::U64,
                fallback_key_id,
            } => {
                let c = usize::from(col_idx);
                if self.writer.can_write_promoted(c) {
                    self.writer.set_u64(c, value);
                } else {
                    self.writer.mark_promoted_spilled(c);
                    if E::CAPTURE_EXTRA {
                        self.writer.push_extra_u64(fallback_key_id, value);
                    }
                }
            }
            FieldTarget::Promoted {
                col_idx,
                fallback_key_id: key_id,
                ..
            } => {
                self.writer.mark_promoted_spilled(usize::from(col_idx));
                if E::CAPTURE_EXTRA {
                    self.writer.push_extra_u64(key_id, value);
                }
            }
            FieldTarget::Extra(key_id) => {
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
                fallback_key_id,
            } => {
                let c = usize::from(col_idx);
                if self.writer.can_write_promoted(c) {
                    self.writer.set_i64(c, value);
                } else {
                    self.writer.mark_promoted_spilled(c);
                    if E::CAPTURE_EXTRA {
                        self.writer.push_extra_i64(fallback_key_id, value);
                    }
                }
            }
            FieldTarget::Promoted {
                col_idx,
                ty: SoaColumnType::U64,
                fallback_key_id,
            } => {
                let c = usize::from(col_idx);
                if I::WIDEN_NON_NEGATIVE_I64
                    && let Ok(u) = u64::try_from(value)
                    && self.writer.can_write_promoted(c)
                {
                    self.writer.set_u64(c, u);
                } else {
                    self.writer.mark_promoted_spilled(c);
                    if E::CAPTURE_EXTRA {
                        self.writer.push_extra_i64(fallback_key_id, value);
                    }
                }
            }
            FieldTarget::Promoted {
                col_idx,
                fallback_key_id: key_id,
                ..
            } => {
                self.writer.mark_promoted_spilled(usize::from(col_idx));
                if E::CAPTURE_EXTRA {
                    self.writer.push_extra_i64(key_id, value);
                }
            }
            FieldTarget::Extra(key_id) => {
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
                let c = usize::from(col_idx);
                if let Ok(u) = u64::try_from(value)
                    && self.writer.can_write_promoted(c)
                {
                    self.writer.set_u64(c, u);
                } else {
                    self.writer.mark_promoted_spilled(c);
                    if E::CAPTURE_EXTRA {
                        self.writer.push_extra_display(fallback_key_id, &value);
                    }
                }
            }
            FieldTarget::Promoted {
                col_idx,
                ty: SoaColumnType::I64,
                fallback_key_id,
            } => {
                let c = usize::from(col_idx);
                if I::WIDEN_NON_NEGATIVE_I64
                    && let Ok(i) = i64::try_from(value)
                    && self.writer.can_write_promoted(c)
                {
                    self.writer.set_i64(c, i);
                } else {
                    self.writer.mark_promoted_spilled(c);
                    if E::CAPTURE_EXTRA {
                        self.writer.push_extra_display(fallback_key_id, &value);
                    }
                }
            }
            FieldTarget::Promoted {
                col_idx,
                fallback_key_id: key_id,
                ..
            } => {
                self.writer.mark_promoted_spilled(usize::from(col_idx));
                if E::CAPTURE_EXTRA {
                    self.writer.push_extra_display(key_id, &value);
                }
            }
            FieldTarget::Extra(key_id) => {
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
                let c = usize::from(col_idx);
                if let Ok(i) = i64::try_from(value)
                    && self.writer.can_write_promoted(c)
                {
                    self.writer.set_i64(c, i);
                } else {
                    self.writer.mark_promoted_spilled(c);
                    if E::CAPTURE_EXTRA {
                        self.writer.push_extra_display(fallback_key_id, &value);
                    }
                }
            }
            FieldTarget::Promoted {
                col_idx,
                ty: SoaColumnType::U64,
                fallback_key_id,
            } => {
                let c = usize::from(col_idx);
                if I::WIDEN_NON_NEGATIVE_I64
                    && let Ok(u) = u64::try_from(value)
                    && self.writer.can_write_promoted(c)
                {
                    self.writer.set_u64(c, u);
                } else {
                    self.writer.mark_promoted_spilled(c);
                    if E::CAPTURE_EXTRA {
                        self.writer.push_extra_display(fallback_key_id, &value);
                    }
                }
            }
            FieldTarget::Promoted {
                col_idx,
                fallback_key_id: key_id,
                ..
            } => {
                self.writer.mark_promoted_spilled(usize::from(col_idx));
                if E::CAPTURE_EXTRA {
                    self.writer.push_extra_display(key_id, &value);
                }
            }
            FieldTarget::Extra(key_id) => {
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
                fallback_key_id,
            } => {
                let c = usize::from(col_idx);
                if self.writer.can_write_promoted(c) {
                    self.writer.set_f64(c, value);
                } else {
                    self.writer.mark_promoted_spilled(c);
                    if E::CAPTURE_EXTRA {
                        self.writer.push_extra_f64(fallback_key_id, value);
                    }
                }
            }
            FieldTarget::Promoted {
                col_idx,
                fallback_key_id: key_id,
                ..
            } => {
                self.writer.mark_promoted_spilled(usize::from(col_idx));
                if E::CAPTURE_EXTRA {
                    self.writer.push_extra_f64(key_id, value);
                }
            }
            FieldTarget::Extra(key_id) => {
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
                fallback_key_id,
            } => {
                let c = usize::from(col_idx);
                if self.writer.can_write_promoted(c) {
                    self.writer.set_bool(c, value);
                } else {
                    self.writer.mark_promoted_spilled(c);
                    if E::CAPTURE_EXTRA {
                        self.writer.push_extra_bool(fallback_key_id, value);
                    }
                }
            }
            FieldTarget::Promoted {
                col_idx,
                fallback_key_id: key_id,
                ..
            } => {
                self.writer.mark_promoted_spilled(usize::from(col_idx));
                if E::CAPTURE_EXTRA {
                    self.writer.push_extra_bool(key_id, value);
                }
            }
            FieldTarget::Extra(key_id) => {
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
                fallback_key_id,
            } => {
                let c = usize::from(col_idx);
                if self.writer.can_write_promoted(c) {
                    self.writer.set_str(c, value);
                } else {
                    self.writer.mark_promoted_spilled(c);
                    if E::CAPTURE_EXTRA {
                        self.writer.push_extra_str(fallback_key_id, value);
                    }
                }
            }
            FieldTarget::Promoted {
                col_idx,
                fallback_key_id: key_id,
                ..
            } => {
                self.writer.mark_promoted_spilled(usize::from(col_idx));
                if E::CAPTURE_EXTRA {
                    self.writer.push_extra_str(key_id, value);
                }
            }
            FieldTarget::Extra(key_id) => {
                if E::CAPTURE_EXTRA {
                    self.writer.push_extra_str(key_id, value);
                }
            }
        }
    }

    #[inline]
    fn record_bytes(&mut self, field: &Field, value: &[u8]) {
        if !B::CAPTURE_BYTES || !E::CAPTURE_EXTRA {
            return;
        }
        match self.target_for(field) {
            FieldTarget::Promoted {
                col_idx,
                fallback_key_id: key_id,
                ..
            } => {
                self.writer.mark_promoted_spilled(usize::from(col_idx));
                self.writer.push_extra_bytes(key_id, value);
            }
            FieldTarget::Extra(key_id) => {
                self.writer.push_extra_bytes(key_id, value);
            }
        }
    }

    #[inline]
    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        match self.target_for(field) {
            FieldTarget::Promoted {
                col_idx,
                ty: SoaColumnType::Utf8,
                fallback_key_id,
            } => {
                let c = usize::from(col_idx);
                if self.writer.can_write_promoted(c) {
                    self.writer.set_fmt(c, format_args!("{value}"));
                } else {
                    self.writer.mark_promoted_spilled(c);
                    if E::CAPTURE_EXTRA {
                        self.writer.push_extra_display(fallback_key_id, value);
                    }
                }
            }
            FieldTarget::Promoted {
                col_idx,
                fallback_key_id: key_id,
                ..
            } => {
                self.writer.mark_promoted_spilled(usize::from(col_idx));
                if E::CAPTURE_EXTRA {
                    self.writer.push_extra_display(key_id, value);
                }
            }
            FieldTarget::Extra(key_id) => {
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
                fallback_key_id,
            } => {
                let c = usize::from(col_idx);
                if self.writer.can_write_promoted(c) {
                    self.writer.set_fmt(c, format_args!("{value:?}"));
                } else {
                    self.writer.mark_promoted_spilled(c);
                    if E::CAPTURE_EXTRA {
                        self.writer.push_extra_debug(fallback_key_id, value);
                    }
                }
            }
            FieldTarget::Promoted {
                col_idx,
                fallback_key_id: key_id,
                ..
            } => {
                self.writer.mark_promoted_spilled(usize::from(col_idx));
                if E::CAPTURE_EXTRA {
                    self.writer.push_extra_debug(key_id, value);
                }
            }
            FieldTarget::Extra(key_id) => {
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
fn emit_tracing_fields<E: ExtraPolicy, I: IntPolicy, B: BytesPolicy>(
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
                let mut visitor = SoaFieldVisitor::<E, I, B> {
                    pool,
                    plan,
                    writer,
                    render_debug,
                    _policies: PhantomData,
                };
                record(&mut visitor);
            },
        );
    });
}

/// Always emit the structural `follows_from` causal graph edge independently of
/// [`ExtraPolicy`] (even when [`DropUnknowns`] is selected for payload fields).
#[inline]
fn emit_follows_from_row(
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
                    writer.push_extra_u64(key_id, follows_key);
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

#[derive(Clone, Copy)]
struct OverflowSpan {
    full_stamp: u64,
    meta: &'static Metadata<'static>,
}

/// Zero-`Registry` [`tracing::Subscriber`] writing directly into a per-CPU
/// [`SoaTilePool`].
///
/// Parameterized over compile-time policies:
/// - [`ExtraPolicy`] `E` (default [`LosslessTypedExtra`]; opt into [`DropUnknowns`] via [`Self::with_extra_policy`])
/// - [`IntPolicy`] `I` (default [`StrictInts`]; opt into [`WidenNonNegativeI64`] via [`Self::with_int_policy`])
/// - [`BytesPolicy`] `B` (default [`CaptureBytes`]; opt into [`DropBytes`] via [`Self::with_bytes_policy`])
pub struct SoaTracingSubscriber<
    C,
    E: ExtraPolicy = LosslessTypedExtra,
    I: IntPolicy = StrictInts,
    B: BytesPolicy = CaptureBytes,
> {
    sub_id: u64,
    pool: Arc<SoaTilePool>,
    clock: C,
    render_debug: bool,
    max_level: LevelFilter,
    active_clones: AtomicUsize,
    clone_table: Mutex<HashMap<u64, CloneEntry>>,
    span_metas: Arc<boxcar::Vec<&'static Metadata<'static>>>,
    span_meta_ids: RwLock<HashMap<usize, u16>>,
    next_overflow_handle: AtomicU64,
    overflow_spans_active: AtomicUsize,
    overflow_spans: RwLock<HashMap<u64, OverflowSpan>>,
    callsites: RwLock<HashMap<Identifier, &'static Metadata<'static>>>,
    _policies: PhantomData<(E, I, B)>,
}

impl<C: Clock> SoaTracingSubscriber<C, LosslessTypedExtra, StrictInts, CaptureBytes> {
    pub fn new(pool: Arc<SoaTilePool>, clock: C, render_debug: bool) -> Self {
        Self::new_with_policies(pool, clock, render_debug)
    }
}

impl<C: Clock, E: ExtraPolicy> SoaTracingSubscriber<C, E, StrictInts, CaptureBytes> {
    pub fn new_with_extra_policy(pool: Arc<SoaTilePool>, clock: C, render_debug: bool) -> Self {
        Self::new_with_policies(pool, clock, render_debug)
    }
}

impl<C: Clock, E: ExtraPolicy, I: IntPolicy, B: BytesPolicy> SoaTracingSubscriber<C, E, I, B> {
    pub fn new_with_policies(pool: Arc<SoaTilePool>, clock: C, render_debug: bool) -> Self {
        Self {
            sub_id: NEXT_SUBSCRIBER_ID.fetch_add(1, Ordering::Relaxed),
            pool,
            clock,
            render_debug,
            max_level: LevelFilter::TRACE,
            active_clones: AtomicUsize::new(0),
            clone_table: Mutex::new(HashMap::new()),
            span_metas: Arc::new(boxcar::Vec::new()),
            span_meta_ids: RwLock::new(HashMap::new()),
            next_overflow_handle: AtomicU64::new(1),
            overflow_spans_active: AtomicUsize::new(0),
            overflow_spans: RwLock::new(HashMap::new()),
            callsites: RwLock::new(HashMap::new()),
            _policies: PhantomData,
        }
    }

    /// Switch compile-time [`ExtraPolicy`] (e.g. `.with_extra_policy::<DropUnknowns>()`).
    pub fn with_extra_policy<E2: ExtraPolicy>(self) -> SoaTracingSubscriber<C, E2, I, B> {
        SoaTracingSubscriber {
            sub_id: self.sub_id,
            pool: self.pool,
            clock: self.clock,
            render_debug: self.render_debug,
            max_level: self.max_level,
            active_clones: self.active_clones,
            clone_table: self.clone_table,
            span_metas: self.span_metas,
            span_meta_ids: self.span_meta_ids,
            next_overflow_handle: self.next_overflow_handle,
            overflow_spans_active: self.overflow_spans_active,
            overflow_spans: self.overflow_spans,
            callsites: self.callsites,
            _policies: PhantomData,
        }
    }

    /// Switch compile-time [`IntPolicy`] (e.g. `.with_int_policy::<WidenNonNegativeI64>()`).
    pub fn with_int_policy<I2: IntPolicy>(self) -> SoaTracingSubscriber<C, E, I2, B> {
        SoaTracingSubscriber {
            sub_id: self.sub_id,
            pool: self.pool,
            clock: self.clock,
            render_debug: self.render_debug,
            max_level: self.max_level,
            active_clones: self.active_clones,
            clone_table: self.clone_table,
            span_metas: self.span_metas,
            span_meta_ids: self.span_meta_ids,
            next_overflow_handle: self.next_overflow_handle,
            overflow_spans_active: self.overflow_spans_active,
            overflow_spans: self.overflow_spans,
            callsites: self.callsites,
            _policies: PhantomData,
        }
    }

    /// Switch compile-time [`BytesPolicy`] (e.g. `.with_bytes_policy::<DropBytes>()`).
    pub fn with_bytes_policy<B2: BytesPolicy>(self) -> SoaTracingSubscriber<C, E, I, B2> {
        SoaTracingSubscriber {
            sub_id: self.sub_id,
            pool: self.pool,
            clock: self.clock,
            render_debug: self.render_debug,
            max_level: self.max_level,
            active_clones: self.active_clones,
            clone_table: self.clone_table,
            span_metas: self.span_metas,
            span_meta_ids: self.span_meta_ids,
            next_overflow_handle: self.next_overflow_handle,
            overflow_spans_active: self.overflow_spans_active,
            overflow_spans: self.overflow_spans,
            callsites: self.callsites,
            _policies: PhantomData,
        }
    }

    pub fn with_max_level(mut self, max_level: LevelFilter) -> Self {
        self.max_level = max_level;
        self
    }

    pub fn pool(&self) -> &Arc<SoaTilePool> {
        &self.pool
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

    #[inline]
    fn resolve_span(&self, raw_id: u64) -> (u64, &'static Metadata<'static>) {
        if let Some((full_stamp, meta)) =
            SPAN_STACKS.with_borrow(|s| s.lookup_span(self.sub_id, raw_id))
        {
            return (full_stamp, meta);
        }
        if is_overflow_id(raw_id) {
            if let Some(entry) = self.lookup_overflow_span(raw_id) {
                return (entry.full_stamp, entry.meta);
            }
            let fallback_stamp = unpack_stamp(raw_id);
            if self.active_clones.load(Ordering::Acquire) != 0
                && let Some(meta) = self.lookup_clone_meta(raw_id)
            {
                return (fallback_stamp, meta);
            }
            return (fallback_stamp, &LIFECYCLE_META);
        }
        let full_stamp = unpack_stamp(raw_id);
        let meta_id = ((raw_id >> META_ID_SHIFT) & META_ID_MASK) as usize;
        if meta_id > 0
            && meta_id <= MAX_INLINE_META_ID
            && let Some(&meta) = self.span_metas.get(meta_id - 1)
        {
            return (full_stamp, meta);
        }
        if self.active_clones.load(Ordering::Acquire) != 0
            && let Some(meta) = self.lookup_clone_meta(raw_id)
        {
            return (full_stamp, meta);
        }
        (full_stamp, &LIFECYCLE_META)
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
        (true, None)
    }
}

impl<C: Clock + 'static, E: ExtraPolicy, I: IntPolicy, B: BytesPolicy> Subscriber
    for SoaTracingSubscriber<C, E, I, B>
{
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
        let Some(_guard) = ReentrancyGuard::enter() else {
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
        emit_tracing_fields::<E, I, B>(
            &self.pool,
            &self.clock,
            meta,
            Kind::Open,
            full_stamp,
            parent,
            self.render_debug,
            false,
            |v| attrs.record(v),
        );
        Id::from_u64(raw_id)
    }

    #[inline]
    fn record(&self, span: &Id, values: &Record<'_>) {
        let Some(_guard) = ReentrancyGuard::enter() else {
            return;
        };
        let raw_id = span.into_u64();
        let (span_stamp, meta) = self.resolve_span(raw_id);
        let stamp = next_stamp();
        emit_tracing_fields::<E, I, B>(
            &self.pool,
            &self.clock,
            meta,
            Kind::Record,
            stamp,
            span_stamp,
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
        emit_follows_from_row(
            &self.pool,
            &self.clock,
            self.resolve_stamp(span.into_u64()),
            self.resolve_stamp(follows.into_u64()),
        );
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
            self.resolve_stamp(explicit.into_u64())
        } else {
            SPAN_STACKS.with_borrow(|s| s.current_stamp(self.sub_id))
        };
        emit_tracing_fields::<E, I, B>(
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
        let raw_id = span.into_u64();
        let (full_stamp, meta) = self.resolve_span(raw_id);
        SPAN_STACKS.with_borrow_mut(|s| s.push(self.sub_id, raw_id, full_stamp, meta));
        let Some(_guard) = ReentrancyGuard::enter() else {
            return;
        };
        emit_tracing_empty(
            &self.pool,
            &self.clock,
            meta,
            Kind::Enter,
            next_stamp(),
            full_stamp,
        );
    }

    #[inline]
    fn exit(&self, span: &Id) {
        let raw_id = span.into_u64();
        let (full_stamp, meta) = SPAN_STACKS
            .with_borrow_mut(|s| s.pop(self.sub_id, raw_id))
            .unwrap_or_else(|| self.resolve_span(raw_id));
        let Some(_guard) = ReentrancyGuard::enter() else {
            return;
        };
        emit_tracing_empty(
            &self.pool,
            &self.clock,
            meta,
            Kind::Exit,
            next_stamp(),
            full_stamp,
        );
    }

    #[cold]
    fn clone_span(&self, id: &Id) -> Id {
        let raw_id = id.into_u64();
        let (_, meta) = self.resolve_span(raw_id);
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
                let (stamp, resolved_meta) = self.resolve_span(raw_id);
                (stamp, cloned_meta.unwrap_or(resolved_meta))
            }
        };

        if let Some(_guard) = ReentrancyGuard::enter() {
            emit_tracing_empty(
                &self.pool,
                &self.clock,
                meta,
                Kind::Close,
                next_stamp(),
                full_stamp,
            );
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
/// Parameterized over compile-time policies:
/// - [`ExtraPolicy`] `E` (default [`LosslessTypedExtra`]; opt into [`DropUnknowns`] via [`Self::with_extra_policy`])
/// - [`IntPolicy`] `I` (default [`StrictInts`]; opt into [`WidenNonNegativeI64`] via [`Self::with_int_policy`])
/// - [`BytesPolicy`] `B` (default [`CaptureBytes`]; opt into [`DropBytes`] via [`Self::with_bytes_policy`])
pub struct SoaTracingLayer<
    C,
    E: ExtraPolicy = LosslessTypedExtra,
    I: IntPolicy = StrictInts,
    B: BytesPolicy = CaptureBytes,
> {
    pool: Arc<SoaTilePool>,
    clock: C,
    render_debug: bool,
    _policies: PhantomData<(E, I, B)>,
}

impl<C: Clock> SoaTracingLayer<C, LosslessTypedExtra, StrictInts, CaptureBytes> {
    pub fn new(pool: Arc<SoaTilePool>, clock: C, render_debug: bool) -> Self {
        Self::new_with_policies(pool, clock, render_debug)
    }
}

impl<C: Clock, E: ExtraPolicy> SoaTracingLayer<C, E, StrictInts, CaptureBytes> {
    pub fn new_with_extra_policy(pool: Arc<SoaTilePool>, clock: C, render_debug: bool) -> Self {
        Self::new_with_policies(pool, clock, render_debug)
    }
}

impl<C: Clock, E: ExtraPolicy, I: IntPolicy, B: BytesPolicy> SoaTracingLayer<C, E, I, B> {
    pub fn new_with_policies(pool: Arc<SoaTilePool>, clock: C, render_debug: bool) -> Self {
        Self {
            pool,
            clock,
            render_debug,
            _policies: PhantomData,
        }
    }

    /// Switch compile-time [`ExtraPolicy`] (e.g. `.with_extra_policy::<DropUnknowns>()`).
    pub fn with_extra_policy<E2: ExtraPolicy>(self) -> SoaTracingLayer<C, E2, I, B> {
        SoaTracingLayer {
            pool: self.pool,
            clock: self.clock,
            render_debug: self.render_debug,
            _policies: PhantomData,
        }
    }

    /// Switch compile-time [`IntPolicy`] (e.g. `.with_int_policy::<WidenNonNegativeI64>()`).
    pub fn with_int_policy<I2: IntPolicy>(self) -> SoaTracingLayer<C, E, I2, B> {
        SoaTracingLayer {
            pool: self.pool,
            clock: self.clock,
            render_debug: self.render_debug,
            _policies: PhantomData,
        }
    }

    /// Switch compile-time [`BytesPolicy`] (e.g. `.with_bytes_policy::<DropBytes>()`).
    pub fn with_bytes_policy<B2: BytesPolicy>(self) -> SoaTracingLayer<C, E, I, B2> {
        SoaTracingLayer {
            pool: self.pool,
            clock: self.clock,
            render_debug: self.render_debug,
            _policies: PhantomData,
        }
    }

    pub fn pool(&self) -> &Arc<SoaTilePool> {
        &self.pool
    }
}

impl<S, C, E, I, B> Layer<S> for SoaTracingLayer<C, E, I, B>
where
    S: Subscriber + for<'lookup> LookupSpan<'lookup>,
    C: Clock + 'static,
    E: ExtraPolicy,
    I: IntPolicy,
    B: BytesPolicy,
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
        emit_tracing_fields::<E, I, B>(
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
        emit_tracing_fields::<E, I, B>(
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
        emit_follows_from_row(&self.pool, &self.clock, t.key, ft.key);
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
        emit_tracing_fields::<E, I, B>(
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
// Front-End C: `SoaWeaveSpan` (16B Stack Span) + Direct Emitters
// =============================================================================

/// Direct sink binding any [`SoaTilePool`] schema and [`Clock`] for Front-End C.
pub struct SoaDirectSink {
    pool: Arc<SoaTilePool>,
    clock: Box<dyn Clock>,
    close_site_id: u16,
    region_key_id: u16,
    retries_key_id: u16,
    msg_key_id: u16,
}

impl SoaDirectSink {
    pub fn new(pool: Arc<SoaTilePool>, clock: impl Clock) -> Self {
        let close_site_id = pool.register_direct_site("ringweave::native", "span_close", LEVEL_INFO);
        let region_key_id = pool.intern_extra_key("region");
        let retries_key_id = pool.intern_extra_key("retries");
        let msg_key_id = pool.intern_extra_key("msg");
        Self {
            pool,
            clock: Box::new(clock),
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

    pub fn intern_extra_key(&self, name: &str) -> u16 {
        self.pool.intern_extra_key(name)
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

/// 16-byte stack-only native span writing directly into any [`SoaTilePool`] schema.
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

    /// Open a 0-field native span (works with any [`SoaTilePool`] schema).
    #[inline]
    pub fn open_0(site_id: u16, level: u8) -> Self {
        Self::open_with(site_id, level, |_| {})
    }

    /// Open a native span populating arbitrary promoted or `extra` columns via
    /// [`RowWriter`] (works with any [`SoaTilePool`] schema).
    #[inline]
    pub fn open_with(site_id: u16, level: u8, fill: impl FnOnce(&mut RowWriter<'_>)) -> Self {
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
                fill,
            );
        });
        Self { stamp, prev_parent }
    }

    /// Open a native HTTP span with `route` + `status` written directly to SoA columns
    /// (no-ops on absent columns if the pool uses a custom schema).
    #[inline]
    pub fn open_http(site_id: u16, level: u8, route: &str, status: u64) -> Self {
        Self::open_with(site_id, level, |w| {
            w.set_route(route);
            w.set_status(status);
        })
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
                LEVEL_INFO,
                sink.close_site_id,
                false,
                |_| {},
            );
        });
    }
}

/// Direct schema-agnostic event populating arbitrary promoted or `extra` fields
/// via [`RowWriter`].
#[inline]
pub fn emit_direct_event(site_id: u16, level: u8, fill: impl FnOnce(&mut RowWriter<'_>)) {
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
            fill,
        );
    });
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
    emit_direct_event(site_id, level, |w| {
        w.set_status(status);
        w.set_latency_us(latency_us);
        w.set_ok(ok);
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
    emit_direct_event(site_id, level, |w| {
        w.set_status(status);
        w.set_latency_us(latency_us);
        w.set_ok(ok);
        w.set_route(route);
        w.set_user(user);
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
