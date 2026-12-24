//! Per-CPU Direct SoA Micro-Tile Engine (`100% safe Rust` under `#![deny(unsafe_code)]`).
//!
//! # Architecture
//! - **Per-CPU Active Tile Slots**: Pre-allocates `P` (`trace_cpu_hint::possible_cpus()`)
//!   cache-line-isolated (`#[repr(align(128))]`) slots holding
//!   `TryLock<Option<Box<SoaTileData>>>`, starting lazily empty (`None`) so idle
//!   CPUs strand `0` tiles.
//! - **Sub-Nanosecond Routing**: Each emit probes `trace_cpu_hint::current_cpu_id()`
//!   (glibc `rseq.cpu_id` fast path) and grabs CPU `c`'s `TryLock`. Preemption
//!   or a slow formatter mid-row falls back to neighbor slots and non-blocking
//!   spare tiles so unrelated peers never stall.
//! - **Zero Parked-Thread Stranding**: Active tiles remain strictly bounded by
//!   `P` regardless of thread count.
//! - **Origin-Bound Lifecycle & Clean Shutdown**: Every tile carries its
//!   originating `pool_id` and armed `Drop` credit recovery. [`SoaTilePool::flush_and_close`]
//!   fences all in-flight writes across 32 rollover stripes and all `P` CPU slots
//!   before signaling consumer EOF; [`SoaTilePool::abort`] marks the pool aborted
//!   and immediately wakes all blocked [`DeliveryPolicy::Authoritative`] writers
//!   and consumers if a reader fails unexpectedly.

use crate::convert::soa_schema_for;
use arrow_array::StringArray;
use arrow_schema::{DataType, SchemaRef};
use std::{
    collections::{HashMap, VecDeque},
    fmt::{self, Write as _},
    panic::AssertUnwindSafe,
    sync::{
        Arc, Condvar, Mutex, RwLock,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use trace_arrow::{ExtraValueTag, SymbolDict};
use trace_event::{Kind, SiteDescriptor};
use try_lock::TryLock;

/// Fixed row capacity of each SoA columnar micro-tile.
pub const TILE_ROWS: usize = 1024;
pub(crate) const BITMAP_BYTES: usize = TILE_ROWS / 8; // 128 bytes = 1,024 bits

/// Default contiguous UTF-8 byte capacities per promoted string column and `extra`.
pub const PROMOTED_STR_CAP: usize = 32 * 1024;
pub const EXTRA_STR_CAP: usize = 64 * 1024;
const EXTRA_DEFAULT_ENTRIES_CAP: usize = 256;

/// Soft rotation watermarks (leave headroom for an entire row before sealing).
const PROMOTED_STR_ROTATE_MARK: usize = PROMOTED_STR_CAP - 1024;
const EXTRA_ROTATE_MARK: usize = EXTRA_STR_CAP - 2048;

/// Numeric severity levels stored in `SoaTileData::levels`.
pub const LEVEL_TRACE: u8 = 0;
pub const LEVEL_DEBUG: u8 = 1;
pub const LEVEL_INFO: u8 = 2;
pub const LEVEL_WARN: u8 = 3;
pub const LEVEL_ERROR: u8 = 4;

static NEXT_POOL_ID: AtomicU64 = AtomicU64::new(1);

const GATE_STRIPES: usize = 32;
const CLOSED_BIT: usize = 1usize << (usize::BITS - 1);
const ACTIVE_MASK: usize = CLOSED_BIT - 1;

static GATE_SHARD_SEED: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static THREAD_GATE_STRIPE: usize =
        GATE_SHARD_SEED.fetch_add(1, Ordering::Relaxed) & (GATE_STRIPES - 1);
}

#[repr(align(128))]
struct GateStripe(AtomicUsize);

#[repr(align(128))]
struct ClosedFlag(AtomicBool);

struct RolloverGateGuard<'a> {
    stripe: &'a GateStripe,
}

impl Drop for RolloverGateGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        self.stripe.0.fetch_sub(1, Ordering::Release);
    }
}

pub(crate) struct AtomicCounterGuard<'a>(&'a AtomicUsize);

impl<'a> AtomicCounterGuard<'a> {
    #[inline]
    pub(crate) fn enter(counter: &'a AtomicUsize) -> Self {
        counter.fetch_add(1, Ordering::AcqRel);
        Self(counter)
    }
}

impl Drop for AtomicCounterGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

/// Reason an emit into [`SoaTilePool`] was refused without writing a row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// Pool admission has been closed cleanly (via [`SoaTilePool::flush_and_close`]).
    Closed,
    /// Pool was aborted (via [`SoaTilePool::abort`]), e.g. after reader failure.
    Aborted,
    /// Pool is at capacity in [`DeliveryPolicy::Observability`] mode with no writable tile.
    Full,
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed => f.write_str("SoaTilePool admission is closed"),
            Self::Aborted => f.write_str("SoaTilePool was aborted"),
            Self::Full => f.write_str("SoaTilePool is full in Observability mode"),
        }
    }
}

impl std::error::Error for Refusal {}

/// Error returned when a [`SoaTileData`] from one [`SoaTilePool`] is passed to
/// a converter or recycler bound to a different pool.
#[derive(Debug)]
pub struct TileOriginMismatch {
    pub expected_pool_id: u64,
    pub actual_pool_id: u64,
    pub tile: Box<SoaTileData>,
}

impl fmt::Display for TileOriginMismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "SoaTileData (tile_id={}) originated from pool_id {}, expected pool_id {}",
            self.tile.tile_id(),
            self.actual_pool_id,
            self.expected_pool_id,
        )
    }
}

impl std::error::Error for TileOriginMismatch {}

/// Pool tile-allocation capacity mode.
///
/// [`CapacityMode::Capped`] enforces an exact maximum tile count (`>= 1`)
/// without silently inflating above the caller's budget.
/// [`CapacityMode::Uncapped`] starts with `initial_tiles` and grows on demand
/// whenever the free recycler is empty, always reusing recycled tiles before
/// allocating new ones.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CapacityMode {
    /// Strict maximum number of allocated tiles (`>= 1`).
    Capped(usize),
    /// Grow dynamically on demand without an upfront tile ceiling.
    Uncapped,
}

/// Delivery policy when all `max_tiles` are in flight (in [`CapacityMode::Capped`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeliveryPolicy {
    /// Non-blocking observability: drop events on saturation and count drops.
    Observability,
    /// Authoritative lossless delivery: block on credit Condvar until a tile recycles.
    Authoritative,
}

/// Promoted column Arrow scalar/string type for a caller-configured [`SoaColumnSpec`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SoaColumnType {
    U64,
    I64,
    F64,
    Bool,
    Utf8,
}

impl SoaColumnType {
    /// Corresponding Arrow [`DataType`] for this promoted column type.
    pub fn arrow_type(self) -> DataType {
        match self {
            Self::U64 => DataType::UInt64,
            Self::I64 => DataType::Int64,
            Self::F64 => DataType::Float64,
            Self::Bool => DataType::Boolean,
            Self::Utf8 => DataType::Utf8,
        }
    }
}

/// Caller-configured promoted column specification for [`SoaTilePool::with_columns`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SoaColumnSpec {
    pub name: &'static str,
    pub ty: SoaColumnType,
}

const HTTP_DEFAULT_COLUMNS: [SoaColumnSpec; 5] = [
    SoaColumnSpec::u64("status"),
    SoaColumnSpec::u64("latency_us"),
    SoaColumnSpec::bool("ok"),
    SoaColumnSpec::utf8("route"),
    SoaColumnSpec::utf8("user"),
];

impl SoaColumnSpec {
    pub const fn u64(name: &'static str) -> Self {
        Self {
            name,
            ty: SoaColumnType::U64,
        }
    }

    pub const fn i64(name: &'static str) -> Self {
        Self {
            name,
            ty: SoaColumnType::I64,
        }
    }

    pub const fn f64(name: &'static str) -> Self {
        Self {
            name,
            ty: SoaColumnType::F64,
        }
    }

    pub const fn bool(name: &'static str) -> Self {
        Self {
            name,
            ty: SoaColumnType::Bool,
        }
    }

    pub const fn utf8(name: &'static str) -> Self {
        Self {
            name,
            ty: SoaColumnType::Utf8,
        }
    }

    /// Optional convenience 5-column HTTP schema (`status`, `latency_us`, `ok`, `route`, `user`).
    pub fn http_default() -> &'static [SoaColumnSpec] {
        &HTTP_DEFAULT_COLUMNS
    }
}

/// Cached indices of the optional HTTP convenience columns when present in a pool's schema.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct HttpColIndices {
    pub(crate) status: Option<u16>,
    pub(crate) latency_us: Option<u16>,
    pub(crate) ok: Option<u16>,
    pub(crate) route: Option<u16>,
    pub(crate) user: Option<u16>,
}

impl HttpColIndices {
    fn from_columns(columns: &[SoaColumnSpec]) -> Self {
        let mut out = Self::default();
        for (i, spec) in columns.iter().enumerate() {
            let idx = Some(i as u16);
            match (spec.name, spec.ty) {
                ("status", SoaColumnType::U64) => out.status = idx,
                ("latency_us", SoaColumnType::U64) => out.latency_us = idx,
                ("ok", SoaColumnType::Bool) => out.ok = idx,
                ("route", SoaColumnType::Utf8) => out.route = idx,
                ("user", SoaColumnType::Utf8) => out.user = idx,
                _ => {}
            }
        }
        out
    }
}

/// Compile-once target column classification for a callsite field.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FieldTarget {
    /// Promote directly into `SoaTileData::promoted[col_idx]`; on runtime type
    /// mismatch (e.g. negative `i64` into `U64`), fall back to `extra` under
    /// pre-interned `fallback_key_id` with zero hashing on the hot path.
    Promoted {
        col_idx: u16,
        ty: SoaColumnType,
        fallback_key_id: u16,
    },
    /// Route directly into the flat typed `extra` column under pre-interned `u16` key ID.
    Extra(u16),
}

/// Pre-compiled per-callsite plan mapping `tracing::Field::index()` -> [`FieldTarget`]
/// with zero string matching or symbol interning on the hot path.
#[derive(Debug)]
pub struct CallsitePlan {
    pub site_id: u16,
    pub level: u8,
    pub targets: Box<[FieldTarget]>,
}

struct ExtraKeyTable {
    dict: RwLock<SymbolDict>,
    version: AtomicU64,
}

impl ExtraKeyTable {
    fn new() -> Self {
        Self {
            dict: RwLock::new(SymbolDict::default()),
            version: AtomicU64::new(0),
        }
    }

    fn intern(&self, name: &str) -> u16 {
        let mut dict = self.dict.write().unwrap_or_else(|e| e.into_inner());
        let prev_len = dict.len();
        let id = dict.intern(name);
        if dict.len() != prev_len {
            self.version.fetch_add(1, Ordering::Release);
        }
        id
    }

    fn version(&self) -> u64 {
        self.version.load(Ordering::Acquire)
    }

    fn snapshot_values(&self) -> (u64, Arc<StringArray>) {
        let dict = self.dict.read().unwrap_or_else(|e| e.into_inner());
        let ver = self.version.load(Ordering::Acquire);
        let arr = Arc::new(StringArray::from_iter_values(
            (0..dict.len()).map(|i| dict.lookup(i as u16).expect("dense extra key symbol id")),
        ));
        (ver, arr)
    }
}

struct CallsiteRegistryState {
    by_ptr: HashMap<usize, Arc<CallsitePlan>>,
    labels: Vec<String>,
}

struct CallsiteTable {
    mu: Mutex<CallsiteRegistryState>,
    version: AtomicU64,
}

impl CallsiteTable {
    fn new() -> Self {
        Self {
            mu: Mutex::new(CallsiteRegistryState {
                by_ptr: HashMap::with_capacity(64),
                labels: Vec::with_capacity(64),
            }),
            version: AtomicU64::new(0),
        }
    }

    fn get_or_register_site<S: SiteDescriptor>(
        &self,
        site: S,
        promoted: &HashMap<&'static str, (u16, SoaColumnType, u16)>,
        extra_keys: &ExtraKeyTable,
    ) -> Arc<CallsitePlan> {
        let key = site.ptr_key();
        let mut guard = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(plan) = guard.by_ptr.get(&key) {
            return Arc::clone(plan);
        }
        let site_id = u16::try_from(guard.labels.len()).expect("callsite table exceeded u16::MAX");
        let (target, name) = site.target_name();
        guard.labels.push(format!("{target}::{name}"));

        let mut max_idx = 0usize;
        let mut pairs = Vec::new();
        site.for_each_field(|idx, fname| {
            max_idx = max_idx.max(idx + 1);
            pairs.push((idx, fname));
        });
        let mut slots: Vec<Option<FieldTarget>> = vec![None; max_idx];
        for (idx, fname) in pairs {
            slots[idx] = Some(
                if let Some(&(col_idx, ty, fallback_key_id)) = promoted.get(fname) {
                    FieldTarget::Promoted {
                        col_idx,
                        ty,
                        fallback_key_id,
                    }
                } else {
                    FieldTarget::Extra(extra_keys.intern(fname))
                },
            );
        }
        let targets: Vec<FieldTarget> = slots
            .into_iter()
            .map(|slot| slot.unwrap_or_else(|| FieldTarget::Extra(extra_keys.intern("unknown"))))
            .collect();
        let plan = Arc::new(CallsitePlan {
            site_id,
            level: site.level_u8(),
            targets: targets.into_boxed_slice(),
        });
        guard.by_ptr.insert(key, Arc::clone(&plan));
        self.version.fetch_add(1, Ordering::Release);
        plan
    }

    fn register_direct(&self, target: &'static str, name: &'static str, level: u8) -> u16 {
        let mut guard = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        let label = format!("{target}::{name}");
        if let Some(pos) = guard.labels.iter().position(|l| l == &label) {
            return pos as u16;
        }
        let site_id = u16::try_from(guard.labels.len()).expect("callsite table exceeded u16::MAX");
        let _ = level;
        guard.labels.push(label);
        self.version.fetch_add(1, Ordering::Release);
        site_id
    }

    fn version(&self) -> u64 {
        self.version.load(Ordering::Acquire)
    }

    fn snapshot_labels(&self) -> (u64, Arc<StringArray>) {
        let guard = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        let ver = self.version.load(Ordering::Acquire);
        let arr = Arc::new(StringArray::from_iter_values(
            guard.labels.iter().map(String::as_str),
        ));
        (ver, arr)
    }
}

#[repr(C, align(64))]
pub(crate) struct Aligned<T, const N: usize>(pub(crate) [T; N]);

#[inline(always)]
fn set_bit(bitmap: &mut [u8; BITMAP_BYTES], row: usize) {
    bitmap[row >> 3] |= 1u8 << (row & 7);
}

#[inline(always)]
fn clear_bit(bitmap: &mut [u8; BITMAP_BYTES], row: usize) {
    bitmap[row >> 3] &= !(1u8 << (row & 7));
}

#[inline(always)]
fn is_bit_set(bitmap: &[u8; BITMAP_BYTES], row: usize) -> bool {
    (bitmap[row >> 3] & (1u8 << (row & 7))) != 0
}

/// 64B-aligned Arrow-ready UTF-8 string column (`i32` offsets + contiguous bytes + validity bitmap).
#[repr(C, align(64))]
pub struct StringCol {
    pub(crate) offsets: Aligned<i32, { TILE_ROWS + 1 }>,
    pub(crate) valid: Aligned<u8, BITMAP_BYTES>,
    pub(crate) bytes: Vec<u8>,
    pub(crate) count: usize,
    pub(crate) rows_filled: usize,
    pub(crate) dirty: bool,
}

impl StringCol {
    fn new(cap: usize) -> Self {
        Self {
            offsets: Aligned([0; TILE_ROWS + 1]),
            valid: Aligned([0; BITMAP_BYTES]),
            bytes: Vec::with_capacity(cap),
            count: 0,
            rows_filled: 0,
            dirty: false,
        }
    }

    #[inline]
    fn reset(&mut self, default_cap: usize) {
        self.bytes.clear();
        if self.bytes.capacity() > default_cap * 2 {
            self.bytes.shrink_to(default_cap);
        }
        if self.dirty {
            self.valid.0.fill(0);
            self.dirty = false;
        }
        self.offsets.0[0] = 0;
        self.count = 0;
        self.rows_filled = 0;
    }

    #[inline]
    fn backfill_to(&mut self, row: usize) {
        if self.rows_filled < row {
            let cur = self.bytes.len() as i32;
            self.offsets.0[self.rows_filled + 1..=row].fill(cur);
            self.rows_filled = row;
        }
    }

    #[inline]
    fn write_str_row(&mut self, row: usize, value: &str) {
        self.backfill_to(row);
        if is_bit_set(&self.valid.0, row) {
            let row_start = self.offsets.0[row] as usize;
            self.bytes.truncate(row_start);
        } else {
            set_bit(&mut self.valid.0, row);
            self.count += 1;
        }
        self.bytes.extend_from_slice(value.as_bytes());
        let end = i32::try_from(self.bytes.len()).expect("string tile exceeded 2 GiB");
        self.offsets.0[row + 1] = end;
        self.rows_filled = row + 1;
        self.dirty = true;
    }

    #[inline]
    fn write_fmt_row(&mut self, row: usize, args: fmt::Arguments<'_>) {
        self.backfill_to(row);
        if is_bit_set(&self.valid.0, row) {
            let row_start = self.offsets.0[row] as usize;
            self.bytes.truncate(row_start);
        } else {
            set_bit(&mut self.valid.0, row);
            self.count += 1;
        }
        let mut w = Utf8VecWriter(&mut self.bytes);
        let _ = w.write_fmt(args);
        let end = i32::try_from(self.bytes.len()).expect("string tile exceeded 2 GiB");
        self.offsets.0[row + 1] = end;
        self.rows_filled = row + 1;
        self.dirty = true;
    }

    #[inline]
    fn finalize(&mut self, len: usize) {
        if self.count > 0 && self.rows_filled < len {
            let cur = self.bytes.len() as i32;
            self.offsets.0[self.rows_filled + 1..=len].fill(cur);
            self.rows_filled = len;
        }
    }

    #[inline]
    pub fn byte_len(&self) -> usize {
        self.bytes.len()
    }
}

struct Utf8VecWriter<'a>(&'a mut Vec<u8>);

impl fmt::Write for Utf8VecWriter<'_> {
    #[inline]
    fn write_str(&mut self, s: &str) -> fmt::Result {
        self.0.extend_from_slice(s.as_bytes());
        Ok(())
    }
}

#[inline]
fn append_u64_decimal(out: &mut Vec<u8>, mut v: u64) {
    if v == 0 {
        out.push(b'0');
        return;
    }
    let mut buf = [0u8; 20];
    let mut i = 20;
    while v > 0 {
        i -= 1;
        buf[i] = b'0' + (v % 10) as u8;
        v /= 10;
    }
    out.extend_from_slice(&buf[i..]);
}

#[inline]
fn append_i64_decimal(out: &mut Vec<u8>, v: i64) {
    if v < 0 {
        out.push(b'-');
        append_u64_decimal(out, v.unsigned_abs());
    } else {
        append_u64_decimal(out, v as u64);
    }
}

/// Typed columnar buffer for one caller-configured promoted column in [`SoaTileData`].
pub(crate) enum SoaColumnBuf {
    U64 {
        values: Box<Aligned<u64, TILE_ROWS>>,
        valid: Aligned<u8, BITMAP_BYTES>,
        count: usize,
        dirty: bool,
    },
    I64 {
        values: Box<Aligned<i64, TILE_ROWS>>,
        valid: Aligned<u8, BITMAP_BYTES>,
        count: usize,
        dirty: bool,
    },
    F64 {
        values: Box<Aligned<f64, TILE_ROWS>>,
        valid: Aligned<u8, BITMAP_BYTES>,
        count: usize,
        dirty: bool,
    },
    Bool {
        values: Aligned<u8, BITMAP_BYTES>,
        valid: Aligned<u8, BITMAP_BYTES>,
        count: usize,
        dirty: bool,
    },
    Utf8(Box<StringCol>),
}

impl SoaColumnBuf {
    fn new(ty: SoaColumnType) -> Self {
        match ty {
            SoaColumnType::U64 => Self::U64 {
                values: Box::new(Aligned([0; TILE_ROWS])),
                valid: Aligned([0; BITMAP_BYTES]),
                count: 0,
                dirty: false,
            },
            SoaColumnType::I64 => Self::I64 {
                values: Box::new(Aligned([0; TILE_ROWS])),
                valid: Aligned([0; BITMAP_BYTES]),
                count: 0,
                dirty: false,
            },
            SoaColumnType::F64 => Self::F64 {
                values: Box::new(Aligned([0.0; TILE_ROWS])),
                valid: Aligned([0; BITMAP_BYTES]),
                count: 0,
                dirty: false,
            },
            SoaColumnType::Bool => Self::Bool {
                values: Aligned([0; BITMAP_BYTES]),
                valid: Aligned([0; BITMAP_BYTES]),
                count: 0,
                dirty: false,
            },
            SoaColumnType::Utf8 => Self::Utf8(Box::new(StringCol::new(PROMOTED_STR_CAP))),
        }
    }

    fn per_tile_bytes_estimate(ty: SoaColumnType) -> usize {
        std::mem::size_of::<Self>()
            + match ty {
                SoaColumnType::U64 => std::mem::size_of::<Aligned<u64, TILE_ROWS>>(),
                SoaColumnType::I64 => std::mem::size_of::<Aligned<i64, TILE_ROWS>>(),
                SoaColumnType::F64 => std::mem::size_of::<Aligned<f64, TILE_ROWS>>(),
                SoaColumnType::Bool => 0,
                SoaColumnType::Utf8 => std::mem::size_of::<StringCol>() + PROMOTED_STR_CAP,
            }
    }

    fn resident_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + match self {
                Self::U64 { .. } => std::mem::size_of::<Aligned<u64, TILE_ROWS>>(),
                Self::I64 { .. } => std::mem::size_of::<Aligned<i64, TILE_ROWS>>(),
                Self::F64 { .. } => std::mem::size_of::<Aligned<f64, TILE_ROWS>>(),
                Self::Bool { .. } => 0,
                Self::Utf8(s) => std::mem::size_of::<StringCol>() + s.bytes.capacity(),
            }
    }

    fn active_bytes(&self, len: usize) -> usize {
        match self {
            Self::U64 { count, .. } | Self::I64 { count, .. } | Self::F64 { count, .. } => {
                if *count > 0 {
                    len * 8 + BITMAP_BYTES
                } else {
                    0
                }
            }
            Self::Bool { count, .. } => {
                if *count > 0 {
                    BITMAP_BYTES * 2
                } else {
                    0
                }
            }
            Self::Utf8(s) => {
                if s.count > 0 {
                    s.bytes.len() + (len + 1) * 4 + BITMAP_BYTES
                } else {
                    0
                }
            }
        }
    }

    #[inline]
    fn needs_rotate(&self) -> bool {
        matches!(self, Self::Utf8(s) if s.bytes.len() >= PROMOTED_STR_ROTATE_MARK)
    }

    fn reset(&mut self) {
        match self {
            Self::U64 {
                valid,
                count,
                dirty,
                ..
            }
            | Self::I64 {
                valid,
                count,
                dirty,
                ..
            }
            | Self::F64 {
                valid,
                count,
                dirty,
                ..
            } => {
                *count = 0;
                if *dirty {
                    valid.0.fill(0);
                    *dirty = false;
                }
            }
            Self::Bool {
                values,
                valid,
                count,
                dirty,
            } => {
                *count = 0;
                if *dirty {
                    values.0.fill(0);
                    valid.0.fill(0);
                    *dirty = false;
                }
            }
            Self::Utf8(s) => s.reset(PROMOTED_STR_CAP),
        }
    }

    fn finalize(&mut self, len: usize) {
        if let Self::Utf8(s) = self {
            s.finalize(len);
        }
    }

    fn rollback_row(&mut self, row: usize) {
        match self {
            Self::U64 { valid, count, .. }
            | Self::I64 { valid, count, .. }
            | Self::F64 { valid, count, .. } => {
                if is_bit_set(&valid.0, row) {
                    clear_bit(&mut valid.0, row);
                    *count -= 1;
                }
            }
            Self::Bool {
                values,
                valid,
                count,
                ..
            } => {
                if is_bit_set(&valid.0, row) {
                    clear_bit(&mut valid.0, row);
                    clear_bit(&mut values.0, row);
                    *count -= 1;
                }
            }
            Self::Utf8(s) => {
                if is_bit_set(&s.valid.0, row) {
                    clear_bit(&mut s.valid.0, row);
                    let row_start = s.offsets.0[row] as usize;
                    s.bytes.truncate(row_start);
                    s.count -= 1;
                    s.rows_filled = row;
                }
            }
        }
    }
}

/// Flat typed `extra` storage matching `crates/arrow`'s unified
/// `List<Struct<key_sym: Dictionary(UInt16, Utf8), val: Utf8, tag: UInt8>>` schema
/// with zero JSON escaping or serialization.
pub(crate) struct ExtraCol {
    pub(crate) key_ids: Vec<u16>,
    pub(crate) val_offsets: Vec<i32>,
    pub(crate) val_bytes: Vec<u8>,
    pub(crate) tags: Vec<u8>,
    pub(crate) row_offsets: Box<Aligned<i32, { TILE_ROWS + 1 }>>,
    pub(crate) row_valid: Aligned<u8, BITMAP_BYTES>,
    pub(crate) row_count: usize,
    pub(crate) rows_filled: usize,
    pub(crate) dirty: bool,
}

impl ExtraCol {
    fn new() -> Self {
        let mut val_offsets = Vec::with_capacity(EXTRA_DEFAULT_ENTRIES_CAP + 1);
        val_offsets.push(0);
        Self {
            key_ids: Vec::with_capacity(EXTRA_DEFAULT_ENTRIES_CAP),
            val_offsets,
            val_bytes: Vec::with_capacity(EXTRA_STR_CAP),
            tags: Vec::with_capacity(EXTRA_DEFAULT_ENTRIES_CAP),
            row_offsets: Box::new(Aligned([0; TILE_ROWS + 1])),
            row_valid: Aligned([0; BITMAP_BYTES]),
            row_count: 0,
            rows_filled: 0,
            dirty: false,
        }
    }

    fn per_tile_bytes_estimate() -> usize {
        std::mem::size_of::<Aligned<i32, { TILE_ROWS + 1 }>>()
            + EXTRA_STR_CAP
            + EXTRA_DEFAULT_ENTRIES_CAP * (2 + 4 + 1)
            + 4
    }

    fn resident_bytes(&self) -> usize {
        std::mem::size_of::<Aligned<i32, { TILE_ROWS + 1 }>>()
            + self.key_ids.capacity() * std::mem::size_of::<u16>()
            + self.val_offsets.capacity() * std::mem::size_of::<i32>()
            + self.val_bytes.capacity()
            + self.tags.capacity()
    }

    fn active_bytes(&self, len: usize) -> usize {
        if self.key_ids.is_empty() {
            0
        } else {
            self.key_ids.len() * 2
                + self.val_offsets.len() * 4
                + self.val_bytes.len()
                + self.tags.len()
                + (len + 1) * 4
                + BITMAP_BYTES
        }
    }

    #[inline]
    fn needs_rotate(&self) -> bool {
        self.val_bytes.len() >= EXTRA_ROTATE_MARK
    }

    fn reset(&mut self) {
        self.key_ids.clear();
        if self.key_ids.capacity() > EXTRA_DEFAULT_ENTRIES_CAP * 16 {
            self.key_ids.shrink_to(EXTRA_DEFAULT_ENTRIES_CAP);
        }
        self.val_offsets.clear();
        self.val_offsets.push(0);
        if self.val_offsets.capacity() > EXTRA_DEFAULT_ENTRIES_CAP * 16 + 1 {
            self.val_offsets.shrink_to(EXTRA_DEFAULT_ENTRIES_CAP + 1);
        }
        self.val_bytes.clear();
        if self.val_bytes.capacity() > EXTRA_STR_CAP * 2 {
            self.val_bytes.shrink_to(EXTRA_STR_CAP);
        }
        self.tags.clear();
        if self.tags.capacity() > EXTRA_DEFAULT_ENTRIES_CAP * 16 {
            self.tags.shrink_to(EXTRA_DEFAULT_ENTRIES_CAP);
        }
        if self.dirty {
            self.row_valid.0.fill(0);
            self.dirty = false;
        }
        self.row_offsets.0[0] = 0;
        self.row_count = 0;
        self.rows_filled = 0;
    }

    #[inline]
    fn backfill_to(&mut self, row: usize) {
        if self.rows_filled < row {
            let cur = self.key_ids.len() as i32;
            self.row_offsets.0[self.rows_filled + 1..=row].fill(cur);
            self.rows_filled = row;
        }
    }

    #[inline]
    fn finalize(&mut self, len: usize) {
        if !self.key_ids.is_empty() && self.rows_filled < len {
            let cur = self.key_ids.len() as i32;
            self.row_offsets.0[self.rows_filled + 1..=len].fill(cur);
            self.rows_filled = len;
        }
    }
}

/// 64-byte-aligned columnar SoA micro-tile (`N = 1024` rows).
#[repr(C, align(64))]
pub struct SoaTileData {
    tile_id: usize,
    pool_id: u64,

    // Core envelope columns (64B-aligned)
    pub(crate) timestamps: Aligned<u64, TILE_ROWS>,
    pub(crate) stamps: Aligned<u64, TILE_ROWS>,
    pub(crate) related: Aligned<u64, TILE_ROWS>,
    pub(crate) kinds: Aligned<u8, TILE_ROWS>,
    pub(crate) levels: Aligned<u8, TILE_ROWS>,
    pub(crate) site_ids: Aligned<u16, TILE_ROWS>,

    // Caller-configured promoted columns (zero-copy Arrow buffers over Arc<TileGuard>)
    pub(crate) promoted: Box<[SoaColumnBuf]>,
    pub(crate) http_indices: HttpColIndices,

    // Flat typed `extra` column (matching `crates/arrow`'s self-contained List<Struct>)
    pub(crate) extra: ExtraCol,

    // Occupancy metadata
    pub(crate) len: usize,
    pub(crate) first_row_at: Option<Instant>,

    // Armed while checked out / in slot / in ready queue; disarmed while parked
    // in `free.tiles` or owned by `TileGuard`. Dropping an armed tile releases
    // its allocated credit and wakes any parked Authoritative writer.
    credit_owner: Option<Arc<FreePoolBox>>,
}

impl Drop for SoaTileData {
    fn drop(&mut self) {
        if let Some(free) = self.credit_owner.take() {
            let mut guard = free.mu.lock().unwrap_or_else(|e| e.into_inner());
            guard.allocated = guard.allocated.saturating_sub(1);
            drop(guard);
            free.cv.notify_one();
        }
    }
}

impl fmt::Debug for SoaTileData {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SoaTileData")
            .field("tile_id", &self.tile_id)
            .field("pool_id", &self.pool_id)
            .field("len", &self.len)
            .finish()
    }
}

impl SoaTileData {
    fn new_boxed(
        tile_id: usize,
        pool_id: u64,
        columns: &[SoaColumnSpec],
        http_indices: HttpColIndices,
        credit_owner: Option<Arc<FreePoolBox>>,
    ) -> Box<Self> {
        let promoted: Vec<SoaColumnBuf> =
            columns.iter().map(|spec| SoaColumnBuf::new(spec.ty)).collect();
        Box::new(Self {
            tile_id,
            pool_id,
            timestamps: Aligned([0; TILE_ROWS]),
            stamps: Aligned([0; TILE_ROWS]),
            related: Aligned([0; TILE_ROWS]),
            kinds: Aligned([0; TILE_ROWS]),
            levels: Aligned([0; TILE_ROWS]),
            site_ids: Aligned([0; TILE_ROWS]),
            promoted: promoted.into_boxed_slice(),
            http_indices,
            extra: ExtraCol::new(),
            len: 0,
            first_row_at: None,
            credit_owner,
        })
    }

    #[inline]
    fn arm_credit(&mut self, free: Arc<FreePoolBox>) {
        self.credit_owner = Some(free);
    }

    #[inline]
    pub(crate) fn disarm_credit(&mut self) {
        self.credit_owner = None;
    }

    #[inline]
    pub fn tile_id(&self) -> usize {
        self.tile_id
    }

    #[inline]
    pub fn pool_id(&self) -> u64 {
        self.pool_id
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Non-sliding timestamp captured when the first row (`0 -> 1`) was committed
    /// into this tile, or `None` if empty.
    #[inline]
    pub fn first_row_at(&self) -> Option<Instant> {
        self.first_row_at
    }

    #[inline]
    pub fn stamps(&self) -> &[u64] {
        &self.stamps.0[..self.len]
    }

    #[inline]
    pub fn related(&self) -> &[u64] {
        &self.related.0[..self.len]
    }

    #[inline]
    pub fn kinds(&self) -> &[u8] {
        &self.kinds.0[..self.len]
    }

    #[inline]
    pub fn levels(&self) -> &[u8] {
        &self.levels.0[..self.len]
    }

    /// Contiguous slice of the `latency_us` `U64` promoted column if configured
    /// in this pool's schema, or `(&[], &[], 0)` when absent.
    #[inline]
    pub fn latency_us_slice(&self) -> (&[u64], &[u8], usize) {
        if let Some(idx) = self.http_indices.latency_us
            && let SoaColumnBuf::U64 {
                values,
                valid,
                count,
                ..
            } = &self.promoted[usize::from(idx)]
        {
            return (&values.0[..self.len], &valid.0, *count);
        }
        (&[], &[], 0)
    }

    /// Total resident heap size of one allocated tile (struct + promoted buffers + extra arenas).
    pub fn resident_bytes(&self) -> usize {
        let promoted_bytes: usize = self.promoted.iter().map(SoaColumnBuf::resident_bytes).sum();
        std::mem::size_of::<Self>() + promoted_bytes + self.extra.resident_bytes()
    }

    /// Active written column bytes in this tile (for memory-density reporting).
    pub fn active_bytes(&self) -> usize {
        let env = self.len * (8 + 8 + 8 + 1 + 1 + 2);
        let promoted: usize = self
            .promoted
            .iter()
            .map(|c| c.active_bytes(self.len))
            .sum();
        env + promoted + self.extra.active_bytes(self.len)
    }

    #[inline]
    fn needs_rotate(&self) -> bool {
        self.len >= TILE_ROWS
            || self.extra.needs_rotate()
            || self.promoted.iter().any(SoaColumnBuf::needs_rotate)
    }

    fn reset(&mut self) {
        self.len = 0;
        self.first_row_at = None;
        for col in &mut self.promoted {
            col.reset();
        }
        self.extra.reset();
    }

    pub(crate) fn finalize_offsets(&mut self) {
        let len = self.len;
        for col in &mut self.promoted {
            col.finalize(len);
        }
        self.extra.finalize(len);
    }
}

/// Panic-safe 1-pass row writer mutating a locked [`SoaTileData`] directly.
///
/// If dropped without calling [`RowWriter::commit`] (e.g., on empty `Kind::Record`
/// or panic inside a user's `Debug` impl), all partial writes for this row are
/// rolled back cleanly.
pub struct RowWriter<'a> {
    tile: &'a mut SoaTileData,
    row: usize,
    fields_written: usize,
    promoted_written: u64,
    promoted_spilled: u64,
    promoted_ext: Option<Box<[u8]>>,
    extra_started: bool,
    orig_extra_entries: usize,
    orig_extra_val_bytes: usize,
    orig_extra_row_count: usize,
    orig_extra_rows_filled: usize,
    committed: bool,
}

impl<'a> RowWriter<'a> {
    #[inline]
    fn begin(
        tile: &'a mut SoaTileData,
        timestamp: u64,
        stamp: u64,
        related: u64,
        kind: Kind,
        level: u8,
        site_id: u16,
    ) -> Self {
        let row = tile.len;
        tile.timestamps.0[row] = timestamp;
        tile.stamps.0[row] = stamp;
        tile.related.0[row] = related;
        tile.kinds.0[row] = kind as u8;
        tile.levels.0[row] = level;
        tile.site_ids.0[row] = site_id;

        Self {
            orig_extra_entries: tile.extra.key_ids.len(),
            orig_extra_val_bytes: tile.extra.val_bytes.len(),
            orig_extra_row_count: tile.extra.row_count,
            orig_extra_rows_filled: tile.extra.rows_filled,
            tile,
            row,
            fields_written: 0,
            promoted_written: 0,
            promoted_spilled: 0,
            promoted_ext: None,
            extra_started: false,
            committed: false,
        }
    }

    #[inline(always)]
    pub fn can_write_promoted(&self, col_idx: usize) -> bool {
        if col_idx < 64 {
            ((self.promoted_written | self.promoted_spilled) & (1u64 << col_idx)) == 0
        } else {
            self.can_write_promoted_ext(col_idx)
        }
    }

    #[inline(always)]
    pub fn mark_promoted_written(&mut self, col_idx: usize) {
        if col_idx < 64 {
            self.promoted_written |= 1u64 << col_idx;
        } else {
            self.mark_promoted_ext(col_idx, 0x01);
        }
    }

    #[inline(always)]
    pub fn mark_promoted_spilled(&mut self, col_idx: usize) {
        if col_idx < 64 {
            self.promoted_spilled |= 1u64 << col_idx;
        } else {
            self.mark_promoted_ext(col_idx, 0x02);
        }
    }

    #[cold]
    fn can_write_promoted_ext(&self, col_idx: usize) -> bool {
        let Some(ext) = self.promoted_ext.as_deref() else {
            return true;
        };
        ext.get(col_idx - 64).copied().unwrap_or(0) == 0
    }

    #[cold]
    fn mark_promoted_ext(&mut self, col_idx: usize, bit: u8) {
        let ext_idx = col_idx - 64;
        let ext = self.promoted_ext.get_or_insert_with(|| {
            vec![0u8; self.tile.promoted.len().saturating_sub(64)].into_boxed_slice()
        });
        if let Some(slot) = ext.get_mut(ext_idx) {
            *slot |= bit;
        }
    }

    #[inline]
    pub fn fields_written(&self) -> usize {
        self.fields_written
    }

    #[inline]
    pub fn set_u64(&mut self, col_idx: usize, value: u64) {
        self.fields_written += 1;
        self.mark_promoted_written(col_idx);
        let r = self.row;
        if let Some(SoaColumnBuf::U64 {
            values,
            valid,
            count,
            dirty,
        }) = self.tile.promoted.get_mut(col_idx)
        {
            values.0[r] = value;
            if !is_bit_set(&valid.0, r) {
                set_bit(&mut valid.0, r);
                *count += 1;
                *dirty = true;
            }
        }
    }

    #[inline]
    pub fn set_i64(&mut self, col_idx: usize, value: i64) {
        self.fields_written += 1;
        self.mark_promoted_written(col_idx);
        let r = self.row;
        if let Some(SoaColumnBuf::I64 {
            values,
            valid,
            count,
            dirty,
        }) = self.tile.promoted.get_mut(col_idx)
        {
            values.0[r] = value;
            if !is_bit_set(&valid.0, r) {
                set_bit(&mut valid.0, r);
                *count += 1;
                *dirty = true;
            }
        }
    }

    #[inline]
    pub fn set_f64(&mut self, col_idx: usize, value: f64) {
        self.fields_written += 1;
        self.mark_promoted_written(col_idx);
        let r = self.row;
        if let Some(SoaColumnBuf::F64 {
            values,
            valid,
            count,
            dirty,
        }) = self.tile.promoted.get_mut(col_idx)
        {
            values.0[r] = value;
            if !is_bit_set(&valid.0, r) {
                set_bit(&mut valid.0, r);
                *count += 1;
                *dirty = true;
            }
        }
    }

    #[inline]
    pub fn set_bool(&mut self, col_idx: usize, value: bool) {
        self.fields_written += 1;
        self.mark_promoted_written(col_idx);
        let r = self.row;
        if let Some(SoaColumnBuf::Bool {
            values,
            valid,
            count,
            dirty,
        }) = self.tile.promoted.get_mut(col_idx)
        {
            if value {
                set_bit(&mut values.0, r);
            } else {
                clear_bit(&mut values.0, r);
            }
            if !is_bit_set(&valid.0, r) {
                set_bit(&mut valid.0, r);
                *count += 1;
                *dirty = true;
            }
        }
    }

    #[inline]
    pub fn set_str(&mut self, col_idx: usize, value: &str) {
        self.fields_written += 1;
        self.mark_promoted_written(col_idx);
        if let Some(SoaColumnBuf::Utf8(s)) = self.tile.promoted.get_mut(col_idx) {
            s.write_str_row(self.row, value);
        }
    }

    #[inline]
    pub fn set_fmt(&mut self, col_idx: usize, args: fmt::Arguments<'_>) {
        self.fields_written += 1;
        self.mark_promoted_written(col_idx);
        if let Some(SoaColumnBuf::Utf8(s)) = self.tile.promoted.get_mut(col_idx) {
            s.write_fmt_row(self.row, args);
        }
    }

    #[inline]
    pub fn set_status(&mut self, value: u64) {
        if let Some(idx) = self.tile.http_indices.status {
            self.set_u64(usize::from(idx), value);
        }
    }

    #[inline]
    pub fn set_latency_us(&mut self, value: u64) {
        if let Some(idx) = self.tile.http_indices.latency_us {
            self.set_u64(usize::from(idx), value);
        }
    }

    #[inline]
    pub fn set_ok(&mut self, value: bool) {
        if let Some(idx) = self.tile.http_indices.ok {
            self.set_bool(usize::from(idx), value);
        }
    }

    #[inline]
    pub fn set_route(&mut self, value: &str) {
        if let Some(idx) = self.tile.http_indices.route {
            self.set_str(usize::from(idx), value);
        }
    }

    #[inline]
    pub fn set_route_fmt(&mut self, args: fmt::Arguments<'_>) {
        if let Some(idx) = self.tile.http_indices.route {
            self.set_fmt(usize::from(idx), args);
        }
    }

    #[inline]
    pub fn set_user(&mut self, value: &str) {
        if let Some(idx) = self.tile.http_indices.user {
            self.set_str(usize::from(idx), value);
        }
    }

    #[inline]
    pub fn set_user_fmt(&mut self, args: fmt::Arguments<'_>) {
        if let Some(idx) = self.tile.http_indices.user {
            self.set_fmt(usize::from(idx), args);
        }
    }

    #[inline]
    fn prepare_extra_row(&mut self) {
        self.fields_written += 1;
        if !self.extra_started {
            self.tile.extra.backfill_to(self.row);
            self.extra_started = true;
        }
    }

    #[inline]
    fn finish_extra_entry(&mut self, key_id: u16, tag: ExtraValueTag) {
        let extra = &mut self.tile.extra;
        let end = i32::try_from(extra.val_bytes.len()).expect("extra tile exceeded 2 GiB");
        extra.key_ids.push(key_id);
        extra.val_offsets.push(end);
        extra.tags.push(tag as u8);
    }

    #[inline]
    pub fn push_extra_u64(&mut self, key_id: u16, value: u64) {
        self.prepare_extra_row();
        append_u64_decimal(&mut self.tile.extra.val_bytes, value);
        self.finish_extra_entry(key_id, ExtraValueTag::U64);
    }

    #[inline]
    pub fn push_extra_i64(&mut self, key_id: u16, value: i64) {
        self.prepare_extra_row();
        append_i64_decimal(&mut self.tile.extra.val_bytes, value);
        self.finish_extra_entry(key_id, ExtraValueTag::I64);
    }

    #[inline]
    pub fn push_extra_f64(&mut self, key_id: u16, value: f64) {
        self.prepare_extra_row();
        let mut w = Utf8VecWriter(&mut self.tile.extra.val_bytes);
        let _ = write!(w, "{value}");
        self.finish_extra_entry(key_id, ExtraValueTag::F64);
    }

    #[inline]
    pub fn push_extra_bool(&mut self, key_id: u16, value: bool) {
        self.prepare_extra_row();
        if value {
            self.tile.extra.val_bytes.extend_from_slice(b"true");
        } else {
            self.tile.extra.val_bytes.extend_from_slice(b"false");
        }
        self.finish_extra_entry(key_id, ExtraValueTag::Bool);
    }

    #[inline]
    pub fn push_extra_str(&mut self, key_id: u16, value: &str) {
        self.prepare_extra_row();
        self.tile.extra.val_bytes.extend_from_slice(value.as_bytes());
        self.finish_extra_entry(key_id, ExtraValueTag::Utf8);
    }

    #[inline]
    pub fn push_extra_debug(&mut self, key_id: u16, value: &dyn fmt::Debug) {
        self.prepare_extra_row();
        let mut w = Utf8VecWriter(&mut self.tile.extra.val_bytes);
        let _ = write!(w, "{value:?}");
        self.finish_extra_entry(key_id, ExtraValueTag::Utf8);
    }

    #[inline]
    pub fn push_extra_display(&mut self, key_id: u16, value: &dyn fmt::Display) {
        self.prepare_extra_row();
        let mut w = Utf8VecWriter(&mut self.tile.extra.val_bytes);
        let _ = write!(w, "{value}");
        self.finish_extra_entry(key_id, ExtraValueTag::Utf8);
    }

    #[inline]
    pub fn push_extra_bytes(&mut self, key_id: u16, value: &[u8]) {
        self.prepare_extra_row();
        let mut w = Utf8VecWriter(&mut self.tile.extra.val_bytes);
        let _ = write!(w, "{value:02x?}");
        self.finish_extra_entry(key_id, ExtraValueTag::Bytes);
    }

    #[inline]
    fn commit(mut self, skip_if_empty: bool) {
        if skip_if_empty && self.fields_written == 0 {
            return;
        }
        if self.extra_started && self.tile.extra.key_ids.len() > self.orig_extra_entries {
            let extra = &mut self.tile.extra;
            let end = i32::try_from(extra.key_ids.len()).expect("extra entries exceeded i32::MAX");
            extra.row_offsets.0[self.row + 1] = end;
            extra.rows_filled = self.row + 1;
            set_bit(&mut extra.row_valid.0, self.row);
            extra.row_count += 1;
            extra.dirty = true;
        }
        if self.row == 0 {
            self.tile.first_row_at = Some(Instant::now());
        }
        self.tile.len = self.row + 1;
        self.committed = true;
    }
}

impl Drop for RowWriter<'_> {
    #[inline]
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        let r = self.row;
        for col in &mut self.tile.promoted {
            col.rollback_row(r);
        }
        clear_bit(&mut self.tile.extra.row_valid.0, r);
        self.tile.extra.key_ids.truncate(self.orig_extra_entries);
        self.tile
            .extra
            .val_offsets
            .truncate(self.orig_extra_entries + 1);
        self.tile
            .extra
            .val_bytes
            .truncate(self.orig_extra_val_bytes);
        self.tile.extra.tags.truncate(self.orig_extra_entries);
        self.tile.extra.row_count = self.orig_extra_row_count;
        self.tile.extra.rows_filled = self.orig_extra_rows_filled;
    }
}

/// Cache-line-isolated per-CPU active tile slot (`128B` aligned to eliminate
/// false sharing across neighboring logical CPUs and L2 adjacent-line prefetcher).
#[repr(align(128))]
struct PerCpuSlot {
    tile: TryLock<Option<Box<SoaTileData>>>,
}

impl PerCpuSlot {
    fn new() -> Self {
        Self {
            tile: TryLock::new(None),
        }
    }
}

#[repr(align(128))]
struct FreePoolBox {
    mu: Mutex<FreePoolState>,
    cv: Condvar,
    count: AtomicUsize,
    credit_waiters: AtomicUsize,
}

struct FreePoolState {
    tiles: Vec<Box<SoaTileData>>,
    allocated: usize,
    next_tile_id: usize,
    capacity: CapacityMode,
    closed: bool,
}

impl FreePoolState {
    #[inline]
    fn can_grow(&self) -> bool {
        match self.capacity {
            CapacityMode::Capped(max_tiles) => self.allocated < max_tiles,
            CapacityMode::Uncapped => true,
        }
    }

    #[inline]
    fn has_credit(&self) -> bool {
        !self.tiles.is_empty() || self.can_grow()
    }
}

#[repr(align(128))]
struct ReadyQueueBox {
    mu: Mutex<ReadyQueueState>,
    cv: Condvar,
    count: AtomicUsize,
}

struct ReadyQueueState {
    queue: VecDeque<Box<SoaTileData>>,
    closed: bool,
    aborted: bool,
}

/// Result of a non-blocking quiet-lane partial tile sweep across all per-CPU slots.
pub struct QuietSweep {
    /// Non-empty partial tiles removed from unlocked per-CPU slots (leaving those
    /// slots lazily `None`).
    pub tiles: Vec<Box<SoaTileData>>,
    /// Number of per-CPU slots actively locked by a producer during the sweep.
    pub busy_slots: usize,
}

/// Result of a timed consumer receive via [`SoaTilePool::recv_tile_timeout`].
pub enum RecvTileResult {
    /// A sealed tile was dequeued from the ready queue.
    Tile(Box<SoaTileData>),
    /// The wait timed out with no sealed tile ready while the pool remains open.
    Timeout,
    /// The pool has been closed or aborted and drained.
    Closed,
}

/// Per-CPU Direct SoA Micro-Tile Pool & Zero-Copy Arrow Recycler.
pub struct SoaTilePool {
    pool_id: u64,
    columns: Box<[SoaColumnSpec]>,
    schema: SchemaRef,
    http_indices: HttpColIndices,
    promoted_by_name: HashMap<&'static str, (u16, SoaColumnType, u16)>,
    closed: ClosedFlag,
    aborted: AtomicBool,
    gates: [GateStripe; GATE_STRIPES],
    slots: Box<[PerCpuSlot]>,
    free: Arc<FreePoolBox>,
    ready: ReadyQueueBox,
    callsites: CallsiteTable,
    extra_keys: ExtraKeyTable,
    policy: DeliveryPolicy,
    in_flight_batches: AtomicUsize,
    converting_tiles: AtomicUsize,
    recycled_tiles: AtomicUsize,
    published_tiles: AtomicUsize,
    dropped_events: AtomicU64,
    slot_contention_fallbacks: AtomicU64,
}

impl SoaTilePool {
    /// Create a new per-CPU SoA tile pool with caller-configured promoted
    /// `columns` (supporting `&[]` envelope-only tiles or any custom
    /// `U64`/`I64`/`F64`/`Bool`/`Utf8` schema), sized for `num_cpus` logical
    /// CPUs with an explicit [`CapacityMode`].
    ///
    /// All `num_cpus` per-CPU active slots start lazily empty (`None`) so idle
    /// CPUs strand `0` tiles; `initial_tiles` are placed directly into the
    /// shared free recycler and claimed on demand by active CPUs.
    pub fn with_columns(
        columns: &[SoaColumnSpec],
        num_cpus: usize,
        initial_tiles: usize,
        capacity: CapacityMode,
        policy: DeliveryPolicy,
    ) -> Arc<Self> {
        assert!(
            columns.len() <= u16::MAX as usize,
            "SoaTilePool supports at most {} promoted columns",
            u16::MAX
        );
        let extra_keys = ExtraKeyTable::new();
        let mut promoted_by_name = HashMap::with_capacity(columns.len());
        for (i, spec) in columns.iter().enumerate() {
            assert!(
                !matches!(
                    spec.name,
                    "timestamp" | "stamp" | "related" | "kind" | "level" | "callsite" | "extra"
                ),
                "promoted column `{}` collides with reserved envelope/extra column",
                spec.name
            );
            let fallback_key_id = extra_keys.intern(spec.name);
            let prev = promoted_by_name.insert(spec.name, (i as u16, spec.ty, fallback_key_id));
            assert!(
                prev.is_none(),
                "duplicate promoted column `{}` in SoaTilePool::with_columns",
                spec.name
            );
        }

        let http_indices = HttpColIndices::from_columns(columns);
        let schema = soa_schema_for(columns);

        let p = num_cpus.max(1);
        let (capacity, initial, reserve) = match capacity {
            CapacityMode::Capped(max_tiles) => {
                let max = max_tiles.max(1);
                let initial = initial_tiles.min(max);
                let reserve = initial.max(max.min(64));
                (CapacityMode::Capped(max), initial, reserve)
            }
            CapacityMode::Uncapped => {
                let reserve = initial_tiles.max(16);
                (CapacityMode::Uncapped, initial_tiles, reserve)
            }
        };

        let pool_id = NEXT_POOL_ID.fetch_add(1, Ordering::Relaxed);
        let mut free_tiles = Vec::with_capacity(reserve);
        for id in 0..initial {
            free_tiles.push(SoaTileData::new_boxed(
                id,
                pool_id,
                columns,
                http_indices,
                None,
            ));
        }

        let mut slots = Vec::with_capacity(p);
        for _ in 0..p {
            slots.push(PerCpuSlot::new());
        }

        Arc::new(Self {
            pool_id,
            columns: columns.to_vec().into_boxed_slice(),
            schema,
            http_indices,
            promoted_by_name,
            closed: ClosedFlag(AtomicBool::new(false)),
            aborted: AtomicBool::new(false),
            gates: std::array::from_fn(|_| GateStripe(AtomicUsize::new(0))),
            slots: slots.into_boxed_slice(),
            free: Arc::new(FreePoolBox {
                mu: Mutex::new(FreePoolState {
                    tiles: free_tiles,
                    allocated: initial,
                    next_tile_id: initial,
                    capacity,
                    closed: false,
                }),
                cv: Condvar::new(),
                count: AtomicUsize::new(initial),
                credit_waiters: AtomicUsize::new(0),
            }),
            ready: ReadyQueueBox {
                mu: Mutex::new(ReadyQueueState {
                    queue: VecDeque::with_capacity(reserve),
                    closed: false,
                    aborted: false,
                }),
                cv: Condvar::new(),
                count: AtomicUsize::new(0),
            },
            callsites: CallsiteTable::new(),
            extra_keys,
            policy,
            in_flight_batches: AtomicUsize::new(0),
            converting_tiles: AtomicUsize::new(0),
            recycled_tiles: AtomicUsize::new(0),
            published_tiles: AtomicUsize::new(0),
            dropped_events: AtomicU64::new(0),
            slot_contention_fallbacks: AtomicU64::new(0),
        })
    }

    /// Create an envelope-only per-CPU SoA tile pool (zero promoted columns;
    /// all event/span fields route to the flat typed `extra` column).
    pub fn envelope_only(
        num_cpus: usize,
        initial_tiles: usize,
        capacity: CapacityMode,
        policy: DeliveryPolicy,
    ) -> Arc<Self> {
        Self::with_columns(&[], num_cpus, initial_tiles, capacity, policy)
    }

    /// Create a new per-CPU SoA tile pool with the optional HTTP convenience
    /// columns ([`SoaColumnSpec::http_default`]), sized for `num_cpus` logical
    /// CPUs with an explicit [`CapacityMode`].
    pub fn with_capacity_mode(
        num_cpus: usize,
        initial_tiles: usize,
        capacity: CapacityMode,
        policy: DeliveryPolicy,
    ) -> Arc<Self> {
        Self::with_columns(
            SoaColumnSpec::http_default(),
            num_cpus,
            initial_tiles,
            capacity,
            policy,
        )
    }

    /// Create a new bounded per-CPU SoA tile pool with [`SoaColumnSpec::http_default`],
    /// sized for `num_cpus` logical CPUs with exact maximum tile ceiling `max_tiles.max(1)`.
    pub fn new(
        num_cpus: usize,
        initial_tiles: usize,
        max_tiles: usize,
        policy: DeliveryPolicy,
    ) -> Arc<Self> {
        Self::with_capacity_mode(
            num_cpus,
            initial_tiles,
            CapacityMode::Capped(max_tiles),
            policy,
        )
    }

    /// Create an explicitly uncapped per-CPU SoA tile pool with
    /// [`SoaColumnSpec::http_default`] that reserves `initial_tiles` up front
    /// and allocates additional tiles on demand when the free recycler is empty.
    pub fn new_uncapped(
        num_cpus: usize,
        initial_tiles: usize,
        policy: DeliveryPolicy,
    ) -> Arc<Self> {
        Self::with_capacity_mode(num_cpus, initial_tiles, CapacityMode::Uncapped, policy)
    }

    /// Create a bounded pool automatically sized for the host's logical CPU count.
    pub fn for_host(initial_tiles: usize, max_tiles: usize, policy: DeliveryPolicy) -> Arc<Self> {
        Self::new(
            trace_cpu_hint::possible_cpus(),
            initial_tiles,
            max_tiles,
            policy,
        )
    }

    /// Create an uncapped pool automatically sized for the host's logical CPU count.
    pub fn for_host_uncapped(initial_tiles: usize, policy: DeliveryPolicy) -> Arc<Self> {
        Self::new_uncapped(trace_cpu_hint::possible_cpus(), initial_tiles, policy)
    }

    pub fn capacity_mode(&self) -> CapacityMode {
        self.free
            .mu
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .capacity
    }

    pub fn max_tiles(&self) -> Option<usize> {
        match self.capacity_mode() {
            CapacityMode::Capped(max) => Some(max),
            CapacityMode::Uncapped => None,
        }
    }

    #[inline]
    pub fn pool_id(&self) -> u64 {
        self.pool_id
    }

    /// Returns `true` once admission has been closed via [`Self::flush_and_close`]
    /// or [`Self::abort`].
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.closed.0.load(Ordering::Acquire)
    }

    /// Returns `true` if the pool was aborted via [`Self::abort`].
    #[inline]
    pub fn is_aborted(&self) -> bool {
        self.aborted.load(Ordering::Acquire)
    }

    #[inline]
    fn is_closed_relaxed(&self) -> bool {
        self.closed.0.load(Ordering::Relaxed)
    }

    #[inline]
    fn closed_refusal(&self) -> Refusal {
        if self.is_aborted() {
            Refusal::Aborted
        } else {
            Refusal::Closed
        }
    }

    #[inline]
    fn enter_rollover_gate(&self) -> Option<RolloverGateGuard<'_>> {
        let idx = THREAD_GATE_STRIPE.with(|&s| s);
        let stripe = &self.gates[idx];
        stripe
            .0
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                if (cur & CLOSED_BIT) != 0 {
                    None
                } else {
                    Some(cur + 1)
                }
            })
            .ok()?;
        Some(RolloverGateGuard { stripe })
    }

    #[inline]
    pub(crate) fn enter_converting(&self) -> AtomicCounterGuard<'_> {
        AtomicCounterGuard::enter(&self.converting_tiles)
    }

    #[inline]
    pub fn num_cpu_slots(&self) -> usize {
        self.slots.len()
    }

    /// Count of per-CPU slots currently holding an active tile (always `<= num_cpu_slots()`).
    pub fn active_slot_count(&self) -> usize {
        let mut active = 0usize;
        for slot in &self.slots {
            loop {
                if let Some(g) = slot.tile.try_lock() {
                    if g.is_some() {
                        active += 1;
                    }
                    break;
                }
                std::hint::spin_loop();
            }
        }
        active
    }

    pub fn in_flight_batches(&self) -> usize {
        self.in_flight_batches.load(Ordering::Acquire)
    }

    pub fn recycled_tiles(&self) -> usize {
        self.recycled_tiles.load(Ordering::Acquire)
    }

    pub fn published_tiles(&self) -> usize {
        self.published_tiles.load(Ordering::Acquire)
    }

    pub fn dropped_events(&self) -> u64 {
        self.dropped_events.load(Ordering::Relaxed)
    }

    pub fn slot_contention_fallbacks(&self) -> u64 {
        self.slot_contention_fallbacks.load(Ordering::Relaxed)
    }

    pub fn allocated_tiles(&self) -> usize {
        self.free.mu.lock().unwrap_or_else(|e| e.into_inner()).allocated
    }

    pub fn free_tiles(&self) -> usize {
        self.free
            .mu
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .tiles
            .len()
    }

    /// Number of sealed tiles currently queued in the ready queue waiting for a
    /// consumer to dequeue them.
    #[inline]
    pub fn ready_tile_count(&self) -> usize {
        self.ready.count.load(Ordering::Acquire)
    }

    /// Number of [`DeliveryPolicy::Authoritative`] writers currently blocked
    /// waiting for tile credit to be recycled.
    #[inline]
    pub fn credit_waiter_count(&self) -> usize {
        self.free.credit_waiters.load(Ordering::Acquire)
    }

    /// Number of tiles currently free in the recycler plus any additional tiles
    /// still allocatable up to the configured cap.
    ///
    /// Returns [`usize::MAX`] in [`CapacityMode::Uncapped`].
    pub fn available_write_tiles(&self) -> usize {
        let guard = self.free.mu.lock().unwrap_or_else(|e| e.into_inner());
        match guard.capacity {
            CapacityMode::Uncapped => usize::MAX,
            CapacityMode::Capped(cap) => guard.tiles.len() + cap.saturating_sub(guard.allocated),
        }
    }

    /// Returns `true` when at least `min_write_headroom` writable tiles remain
    /// free or allocatable in this pool.
    #[inline]
    pub fn has_write_headroom(&self, min_write_headroom: usize) -> bool {
        self.available_write_tiles() >= min_write_headroom
    }

    /// Promoted column specifications configured on this pool.
    #[inline]
    pub fn columns(&self) -> &[SoaColumnSpec] {
        &self.columns
    }

    /// Arrow [`SchemaRef`] emitted by [`crate::SoaTileArrowConverter`] for this pool.
    #[inline]
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Approximate total heap memory currently allocated across all tiles in the pool.
    pub fn allocated_memory_bytes(&self) -> usize {
        let allocated = self.allocated_tiles();
        let promoted_per_tile: usize = self
            .columns
            .iter()
            .map(|spec| SoaColumnBuf::per_tile_bytes_estimate(spec.ty))
            .sum();
        let per_tile = std::mem::size_of::<SoaTileData>()
            + promoted_per_tile
            + ExtraCol::per_tile_bytes_estimate();
        allocated * per_tile + self.slots.len() * std::mem::size_of::<PerCpuSlot>()
    }

    /// Compile and register a callsite plan once per unique [`SiteDescriptor`] pointer.
    pub fn get_or_register_site<S: SiteDescriptor>(&self, site: S) -> Arc<CallsitePlan> {
        self.callsites
            .get_or_register_site(site, &self.promoted_by_name, &self.extra_keys)
    }

    /// Classify a dynamic field name against this pool's promoted columns or
    /// intern it into the shared `extra` key dictionary.
    #[inline]
    pub fn classify_field(&self, name: &str) -> FieldTarget {
        if let Some(&(col_idx, ty, fallback_key_id)) = self.promoted_by_name.get(name) {
            FieldTarget::Promoted {
                col_idx,
                ty,
                fallback_key_id,
            }
        } else {
            FieldTarget::Extra(self.extra_keys.intern(name))
        }
    }

    /// Intern an `extra` field name into this pool's shared key dictionary,
    /// returning its compact `u16` symbol ID.
    #[inline]
    pub fn intern_extra_key(&self, name: &str) -> u16 {
        self.extra_keys.intern(name)
    }

    /// Register a direct (non-`tracing`) callsite label into the shared callsite dictionary.
    pub fn register_direct_site(&self, target: &'static str, name: &'static str, level: u8) -> u16 {
        self.callsites.register_direct(target, name, level)
    }

    pub(crate) fn callsite_version(&self) -> u64 {
        self.callsites.version()
    }

    pub(crate) fn callsite_labels_snapshot(&self) -> (u64, Arc<StringArray>) {
        self.callsites.snapshot_labels()
    }

    pub(crate) fn extra_keys_version(&self) -> u64 {
        self.extra_keys.version()
    }

    pub(crate) fn extra_keys_snapshot(&self) -> (u64, Arc<StringArray>) {
        self.extra_keys.snapshot_values()
    }

    /// Attempt to acquire a writable tile without ever blocking on `free.cv`.
    fn try_acquire_tile_nonblocking(&self) -> Result<Box<SoaTileData>, Refusal> {
        let mut guard = self.free.mu.lock().unwrap_or_else(|e| e.into_inner());
        if guard.closed {
            return Err(self.closed_refusal());
        }
        if let Some(mut tile) = guard.tiles.pop() {
            self.free.count.store(guard.tiles.len(), Ordering::Release);
            drop(guard);
            tile.arm_credit(Arc::clone(&self.free));
            return Ok(tile);
        }
        if guard.can_grow() {
            let id = guard.next_tile_id;
            guard.next_tile_id += 1;
            guard.allocated += 1;
            drop(guard);
            return Ok(SoaTileData::new_boxed(
                id,
                self.pool_id,
                &self.columns,
                self.http_indices,
                Some(Arc::clone(&self.free)),
            ));
        }
        Err(Refusal::Full)
    }

    /// Acquire a fresh tile according to [`CapacityMode`] and [`DeliveryPolicy`]
    /// (never called while holding `TryLock`).
    fn acquire_tile<'a>(
        &'a self,
        mut gate: RolloverGateGuard<'a>,
    ) -> Result<(RolloverGateGuard<'a>, Box<SoaTileData>), Refusal> {
        loop {
            match self.try_acquire_tile_nonblocking() {
                Ok(tile) => return Ok((gate, tile)),
                Err(r @ (Refusal::Closed | Refusal::Aborted)) => return Err(r),
                Err(Refusal::Full) => {
                    if self.policy == DeliveryPolicy::Observability {
                        return Err(Refusal::Full);
                    }
                }
            }

            let _waiter = AtomicCounterGuard::enter(&self.free.credit_waiters);
            drop(gate);

            loop {
                let fg = self.free.mu.lock().unwrap_or_else(|e| e.into_inner());
                if fg.closed {
                    return Err(self.closed_refusal());
                }
                if fg.has_credit() {
                    break;
                }
                if self.ready_tile_count() == 0
                    && self.converting_tiles.load(Ordering::Acquire) == 0
                {
                    drop(fg);
                    self.rotate_partials_for_credit();
                    let fg = self.free.mu.lock().unwrap_or_else(|e| e.into_inner());
                    if fg.closed {
                        return Err(self.closed_refusal());
                    }
                    if fg.has_credit() {
                        break;
                    }
                    let (g, _) = self
                        .free
                        .cv
                        .wait_timeout(fg, Duration::from_millis(1))
                        .unwrap_or_else(|e| e.into_inner());
                    if g.closed {
                        return Err(self.closed_refusal());
                    }
                    if g.has_credit() {
                        break;
                    }
                } else {
                    let (g, _) = self
                        .free
                        .cv
                        .wait_timeout(fg, Duration::from_millis(1))
                        .unwrap_or_else(|e| e.into_inner());
                    if g.closed {
                        return Err(self.closed_refusal());
                    }
                    if g.has_credit() {
                        break;
                    }
                }
            }
            drop(_waiter);

            gate = self
                .enter_rollover_gate()
                .ok_or_else(|| self.closed_refusal())?;
        }
    }

    #[inline]
    fn needs_credit_rotation(&self) -> bool {
        self.free.credit_waiters.load(Ordering::Acquire) > 0
            && self.free.count.load(Ordering::Acquire) == 0
            && self.ready.count.load(Ordering::Acquire) == 0
            && self.converting_tiles.load(Ordering::Acquire) == 0
    }

    fn rotate_partials_for_credit(&self) -> usize {
        let mut rotated = 0usize;
        for slot in &self.slots {
            if self.free.count.load(Ordering::Acquire) > 0
                || self.ready_tile_count() > 0
                || self.converting_tiles.load(Ordering::Acquire) > 0
            {
                break;
            }
            if let Some(mut guard) = slot.tile.try_lock() {
                let has_rows = guard.as_ref().is_some_and(|tile| tile.len > 0);
                if has_rows && let Some(tile) = guard.take() {
                    self.publish_tile(tile);
                    rotated += 1;
                    break;
                }
            }
        }
        rotated
    }

    /// Return a tile recycled from an Arrow `TileGuard::drop`.
    pub(crate) fn return_recycled_tile(&self, mut tile: Box<SoaTileData>) {
        debug_assert_eq!(tile.pool_id(), self.pool_id);
        tile.disarm_credit();
        tile.reset();
        let mut guard = self.free.mu.lock().unwrap_or_else(|e| e.into_inner());
        guard.tiles.push(tile);
        self.free.count.store(guard.tiles.len(), Ordering::Release);
        drop(guard);
        self.recycled_tiles.fetch_add(1, Ordering::Release);
        self.in_flight_batches.fetch_sub(1, Ordering::Release);
        self.free.cv.notify_one();
    }

    /// Checked version of [`Self::return_healthy_tile`] verifying tile origin.
    pub fn try_return_healthy_tile(
        &self,
        mut tile: Box<SoaTileData>,
    ) -> Result<(), TileOriginMismatch> {
        if tile.pool_id() != self.pool_id {
            return Err(TileOriginMismatch {
                expected_pool_id: self.pool_id,
                actual_pool_id: tile.pool_id(),
                tile,
            });
        }
        tile.disarm_credit();
        tile.reset();
        let mut guard = self.free.mu.lock().unwrap_or_else(|e| e.into_inner());
        guard.tiles.push(tile);
        self.free.count.store(guard.tiles.len(), Ordering::Release);
        drop(guard);
        self.recycled_tiles.fetch_add(1, Ordering::Release);
        self.free.cv.notify_one();
        Ok(())
    }

    /// Return an unmaterialized tile directly to the recycler without touching
    /// `in_flight_batches` or `Arc<TileGuard>`.
    ///
    /// # Panics
    /// Panics if `tile` originated from a different [`SoaTilePool`].
    pub fn return_healthy_tile(&self, tile: Box<SoaTileData>) {
        self.try_return_healthy_tile(tile)
            .expect("SoaTileData origin mismatch in SoaTilePool::return_healthy_tile");
    }

    fn return_unused_tile(&self, mut tile: Box<SoaTileData>) {
        debug_assert_eq!(tile.pool_id(), self.pool_id);
        tile.disarm_credit();
        tile.reset();
        let mut guard = self.free.mu.lock().unwrap_or_else(|e| e.into_inner());
        guard.tiles.push(tile);
        self.free.count.store(guard.tiles.len(), Ordering::Release);
        drop(guard);
        self.free.cv.notify_one();
    }

    fn publish_tile(&self, tile: Box<SoaTileData>) {
        debug_assert!(tile.len > 0);
        let mut guard = self.ready.mu.lock().unwrap_or_else(|e| e.into_inner());
        if guard.aborted {
            drop(guard);
            self.return_unused_tile(tile);
            return;
        }
        guard.queue.push_back(tile);
        self.ready.count.store(guard.queue.len(), Ordering::Release);
        drop(guard);
        self.published_tiles.fetch_add(1, Ordering::Release);
        self.ready.cv.notify_one();
    }

    /// Non-blocking scan of all `P` per-CPU slots: seals and publishes any
    /// unlocked non-empty partial tile whose non-sliding [`SoaTileData::first_row_at`]
    /// has elapsed at least `max_age`.
    pub fn rotate_aged_tiles(&self, max_age: Duration) -> usize {
        let mut rotated = 0usize;
        for slot in &self.slots {
            if let Some(mut guard) = slot.tile.try_lock() {
                let expired = guard.as_ref().is_some_and(|tile| {
                    tile.len > 0 && tile.first_row_at.is_some_and(|t| t.elapsed() >= max_age)
                });
                if expired && let Some(tile) = guard.take() {
                    self.publish_tile(tile);
                    rotated += 1;
                }
            }
        }
        rotated
    }

    /// Non-blocking sweep of all `P` per-CPU slots, taking any unlocked
    /// non-empty partial tiles directly (leaving those slots lazily `None`).
    pub fn take_quiet_partial_tiles(&self) -> QuietSweep {
        let mut tiles = Vec::new();
        let mut busy_slots = 0usize;
        for slot in &self.slots {
            if let Some(mut guard) = slot.tile.try_lock() {
                let has_rows = guard.as_ref().is_some_and(|tile| tile.len > 0);
                if has_rows && let Some(tile) = guard.take() {
                    drop(guard);
                    tiles.push(tile);
                }
            } else {
                busy_slots += 1;
            }
        }
        QuietSweep { tiles, busy_slots }
    }

    /// Flush all non-empty partial tiles across all `P` per-CPU slots to the consumer.
    pub fn flush_all(&self) {
        for slot in &self.slots {
            loop {
                if let Some(mut g) = slot.tile.try_lock() {
                    if let Some(tile) = g.take() {
                        if tile.len > 0 {
                            self.publish_tile(tile);
                        } else {
                            self.return_unused_tile(tile);
                        }
                    }
                    break;
                }
                std::hint::spin_loop();
            }
        }
    }

    /// Close admission across all 32 rollover stripes, fence all in-flight
    /// cold-path and fast-path writes (including active `Debug` formatters),
    /// clear and flush all partial per-CPU tiles, and ONLY THEN signal consumer
    /// EOF.
    ///
    /// Once `flush_and_close()` returns, zero post-close writes can succeed (they
    /// return `Err(Refusal::Closed)` and count drops) and zero rows can appear
    /// after EOF.
    pub fn flush_and_close(&self) {
        self.closed.0.store(true, Ordering::Release);
        for stripe in &self.gates {
            stripe.0.fetch_or(CLOSED_BIT, Ordering::SeqCst);
        }
        {
            let mut fg = self.free.mu.lock().unwrap_or_else(|e| e.into_inner());
            fg.closed = true;
            drop(fg);
            self.free.cv.notify_all();
        }

        let mut spins = 0u32;
        loop {
            let mut any_active = false;
            for stripe in &self.gates {
                if (stripe.0.load(Ordering::Acquire) & ACTIVE_MASK) != 0 {
                    any_active = true;
                    break;
                }
            }
            if !any_active {
                break;
            }
            spins = spins.saturating_add(1);
            if spins < 64 {
                std::hint::spin_loop();
            } else if spins < 256 {
                thread::yield_now();
            } else {
                thread::sleep(Duration::from_micros(50));
            }
        }

        for slot in &self.slots {
            let mut slot_spins = 0u32;
            loop {
                if let Some(mut g) = slot.tile.try_lock() {
                    if let Some(tile) = g.take() {
                        if tile.len > 0 {
                            self.publish_tile(tile);
                        } else {
                            self.return_unused_tile(tile);
                        }
                    }
                    break;
                }
                slot_spins = slot_spins.saturating_add(1);
                if slot_spins < 64 {
                    std::hint::spin_loop();
                } else if slot_spins < 256 {
                    thread::yield_now();
                } else {
                    thread::sleep(Duration::from_micros(50));
                }
            }
        }

        {
            let mut rg = self.ready.mu.lock().unwrap_or_else(|e| e.into_inner());
            rg.closed = true;
            drop(rg);
            self.ready.cv.notify_all();
        }
    }

    /// Abort the pool immediately after a reader failure or unexpected drop.
    ///
    /// Marks the pool both aborted ([`Self::is_aborted`]) and closed
    /// ([`Self::is_closed`]), refuses all subsequent writes with
    /// `Err(Refusal::Aborted)`, wakes every blocked
    /// [`DeliveryPolicy::Authoritative`] producer immediately without waiting
    /// on slow formatters, drains unconsumed queued tiles back to the recycler,
    /// and signals EOF to any waiting consumers.
    pub fn abort(&self) {
        self.aborted.store(true, Ordering::Release);
        self.closed.0.store(true, Ordering::Release);
        for stripe in &self.gates {
            stripe.0.fetch_or(CLOSED_BIT, Ordering::SeqCst);
        }
        {
            let mut fg = self.free.mu.lock().unwrap_or_else(|e| e.into_inner());
            fg.closed = true;
            drop(fg);
            self.free.cv.notify_all();
        }
        let drained: Vec<Box<SoaTileData>> = {
            let mut rg = self.ready.mu.lock().unwrap_or_else(|e| e.into_inner());
            rg.aborted = true;
            rg.closed = true;
            let tiles = rg.queue.drain(..).collect();
            self.ready.count.store(0, Ordering::Release);
            drop(rg);
            self.ready.cv.notify_all();
            tiles
        };
        for tile in drained {
            self.return_unused_tile(tile);
        }
        for slot in &self.slots {
            if let Some(mut g) = slot.tile.try_lock()
                && let Some(tile) = g.take()
            {
                drop(g);
                self.return_unused_tile(tile);
            }
        }
    }

    /// Blocking pop of the next sealed tile for the consumer thread.
    pub fn recv_tile(&self) -> Option<Box<SoaTileData>> {
        let mut guard = self.ready.mu.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(tile) = guard.queue.pop_front() {
                self.ready.count.store(guard.queue.len(), Ordering::Release);
                return Some(tile);
            }
            if guard.closed {
                return None;
            }
            guard = self.ready.cv.wait(guard).unwrap_or_else(|e| e.into_inner());
        }
    }

    /// Wait up to `timeout` for the next sealed tile from the consumer queue.
    pub fn recv_tile_timeout(&self, timeout: Duration) -> RecvTileResult {
        let mut guard = self.ready.mu.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(tile) = guard.queue.pop_front() {
            self.ready.count.store(guard.queue.len(), Ordering::Release);
            return RecvTileResult::Tile(tile);
        }
        if guard.closed {
            return RecvTileResult::Closed;
        }
        if timeout.is_zero() {
            return RecvTileResult::Timeout;
        }
        let deadline = Instant::now() + timeout;
        loop {
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return RecvTileResult::Timeout;
            };
            let (g, wait_res) = self
                .ready
                .cv
                .wait_timeout(guard, remaining)
                .unwrap_or_else(|e| e.into_inner());
            guard = g;
            if let Some(tile) = guard.queue.pop_front() {
                self.ready.count.store(guard.queue.len(), Ordering::Release);
                return RecvTileResult::Tile(tile);
            }
            if guard.closed {
                return RecvTileResult::Closed;
            }
            if wait_res.timed_out() {
                return RecvTileResult::Timeout;
            }
        }
    }

    /// Non-blocking pop of the next sealed tile.
    pub fn try_recv_tile(&self) -> Option<Box<SoaTileData>> {
        let mut guard = self.ready.mu.lock().unwrap_or_else(|e| e.into_inner());
        let tile = guard.queue.pop_front();
        if tile.is_some() {
            self.ready.count.store(guard.queue.len(), Ordering::Release);
        }
        tile
    }

    /// Core hot-path row emission directly into the current CPU's active SoA tile.
    ///
    /// Returns `Err(Refusal::Closed)` once admission is closed,
    /// `Err(Refusal::Aborted)` if aborted via [`Self::abort`], or
    /// `Err(Refusal::Full)` if all tiles are in use under
    /// [`DeliveryPolicy::Observability`], incrementing [`Self::dropped_events`]
    /// on every refusal.
    #[inline]
    #[allow(clippy::too_many_arguments)]
    pub fn emit_row<F>(
        &self,
        timestamp: u64,
        stamp: u64,
        related: u64,
        kind: Kind,
        level: u8,
        site_id: u16,
        skip_if_empty: bool,
        fill: F,
    ) -> Result<(), Refusal>
    where
        F: FnOnce(&mut RowWriter<'_>),
    {
        if self.is_closed_relaxed() {
            self.dropped_events.fetch_add(1, Ordering::Relaxed);
            return Err(self.closed_refusal());
        }

        let n = self.slots.len();
        let cpu = trace_cpu_hint::current_cpu_id() % n;

        if let Some(guard) = self.slots[cpu].tile.try_lock() {
            return self.emit_in_locked_slot(
                guard,
                timestamp,
                stamp,
                related,
                kind,
                level,
                site_id,
                skip_if_empty,
                fill,
            );
        }

        self.emit_contended(
            cpu,
            timestamp,
            stamp,
            related,
            kind,
            level,
            site_id,
            skip_if_empty,
            fill,
        )
    }

    #[inline]
    #[allow(clippy::too_many_arguments)]
    fn emit_in_locked_slot<F>(
        &self,
        mut guard: try_lock::Locked<'_, Option<Box<SoaTileData>>>,
        timestamp: u64,
        stamp: u64,
        related: u64,
        kind: Kind,
        level: u8,
        site_id: u16,
        skip_if_empty: bool,
        fill: F,
    ) -> Result<(), Refusal>
    where
        F: FnOnce(&mut RowWriter<'_>),
    {
        if self.is_closed() {
            drop(guard);
            self.dropped_events.fetch_add(1, Ordering::Relaxed);
            return Err(self.closed_refusal());
        }
        if let Some(tile) = guard.as_mut()
            && !tile.needs_rotate()
        {
            let mut writer =
                RowWriter::begin(tile, timestamp, stamp, related, kind, level, site_id);
            fill(&mut writer);
            writer.commit(skip_if_empty);
            if tile.needs_rotate() || (tile.len > 0 && self.needs_credit_rotation()) {
                let full = guard.take().unwrap();
                self.publish_tile(full);
            }
            return Ok(());
        }
        if let Some(prev) = guard.take() {
            if prev.len > 0 {
                self.publish_tile(prev);
            } else {
                self.return_unused_tile(prev);
            }
        }
        drop(guard);
        self.emit_after_rotate(
            timestamp,
            stamp,
            related,
            kind,
            level,
            site_id,
            skip_if_empty,
            fill,
        )
    }

    #[cold]
    #[allow(clippy::too_many_arguments)]
    fn emit_contended<F>(
        &self,
        start_cpu: usize,
        timestamp: u64,
        stamp: u64,
        related: u64,
        kind: Kind,
        level: u8,
        site_id: u16,
        skip_if_empty: bool,
        fill: F,
    ) -> Result<(), Refusal>
    where
        F: FnOnce(&mut RowWriter<'_>),
    {
        self.slot_contention_fallbacks
            .fetch_add(1, Ordering::Relaxed);
        let n = self.slots.len();

        for _ in 0..8 {
            std::hint::spin_loop();
            if self.is_closed_relaxed() {
                self.dropped_events.fetch_add(1, Ordering::Relaxed);
                return Err(self.closed_refusal());
            }
            if let Some(guard) = self.slots[start_cpu].tile.try_lock() {
                return self.emit_in_locked_slot(
                    guard,
                    timestamp,
                    stamp,
                    related,
                    kind,
                    level,
                    site_id,
                    skip_if_empty,
                    fill,
                );
            }
        }

        let mut spins = 0u32;
        loop {
            if self.is_closed_relaxed() {
                self.dropped_events.fetch_add(1, Ordering::Relaxed);
                return Err(self.closed_refusal());
            }
            let range = if spins == 0 { 1..n } else { 0..n };
            for step in range {
                let idx = (start_cpu + step) % n;
                if let Some(guard) = self.slots[idx].tile.try_lock() {
                    return self.emit_in_locked_slot(
                        guard,
                        timestamp,
                        stamp,
                        related,
                        kind,
                        level,
                        site_id,
                        skip_if_empty,
                        fill,
                    );
                }
            }

            let Some(gate) = self.enter_rollover_gate() else {
                self.dropped_events.fetch_add(1, Ordering::Relaxed);
                return Err(self.closed_refusal());
            };
            match self.try_acquire_tile_nonblocking() {
                Ok(tile) => {
                    return self.emit_into_checked_out_tile(
                        gate,
                        tile,
                        timestamp,
                        stamp,
                        related,
                        kind,
                        level,
                        site_id,
                        skip_if_empty,
                        fill,
                    );
                }
                Err(r @ (Refusal::Closed | Refusal::Aborted)) => {
                    drop(gate);
                    self.dropped_events.fetch_add(1, Ordering::Relaxed);
                    return Err(r);
                }
                Err(Refusal::Full) => {
                    drop(gate);
                    if self.policy == DeliveryPolicy::Observability && spins >= 4 {
                        self.dropped_events.fetch_add(1, Ordering::Relaxed);
                        return Err(Refusal::Full);
                    }
                }
            }

            spins = spins.saturating_add(1);
            if spins < 8 {
                std::hint::spin_loop();
            } else {
                thread::yield_now();
            }
        }
    }

    #[cold]
    #[allow(clippy::too_many_arguments)]
    fn emit_after_rotate<F>(
        &self,
        timestamp: u64,
        stamp: u64,
        related: u64,
        kind: Kind,
        level: u8,
        site_id: u16,
        skip_if_empty: bool,
        fill: F,
    ) -> Result<(), Refusal>
    where
        F: FnOnce(&mut RowWriter<'_>),
    {
        let Some(gate) = self.enter_rollover_gate() else {
            self.dropped_events.fetch_add(1, Ordering::Relaxed);
            return Err(self.closed_refusal());
        };

        let (gate, tile) = match self.acquire_tile(gate) {
            Ok(pair) => pair,
            Err(refusal) => {
                self.dropped_events.fetch_add(1, Ordering::Relaxed);
                return Err(refusal);
            }
        };

        self.emit_into_checked_out_tile(
            gate,
            tile,
            timestamp,
            stamp,
            related,
            kind,
            level,
            site_id,
            skip_if_empty,
            fill,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_into_checked_out_tile<F>(
        &self,
        _gate: RolloverGateGuard<'_>,
        tile: Box<SoaTileData>,
        timestamp: u64,
        stamp: u64,
        related: u64,
        kind: Kind,
        level: u8,
        site_id: u16,
        skip_if_empty: bool,
        fill: F,
    ) -> Result<(), Refusal>
    where
        F: FnOnce(&mut RowWriter<'_>),
    {
        let install_slot = trace_cpu_hint::current_cpu_id() % self.slots.len();
        let mut checked_out = CheckedOutTile::new(self, install_slot, tile);
        {
            let mut writer = RowWriter::begin(
                checked_out.tile_mut(),
                timestamp,
                stamp,
                related,
                kind,
                level,
                site_id,
            );
            fill(&mut writer);
            writer.commit(skip_if_empty);
        }

        let tile = checked_out.into_inner();
        if tile.len == 0 {
            self.return_unused_tile(tile);
            return Ok(());
        }
        if tile.needs_rotate() || self.is_closed() || self.needs_credit_rotation() {
            self.publish_tile(tile);
            return Ok(());
        }
        self.install_or_publish(install_slot, tile);
        Ok(())
    }

    fn install_or_publish(&self, preferred_slot: usize, tile: Box<SoaTileData>) {
        if self.is_closed() || self.needs_credit_rotation() {
            self.publish_tile(tile);
            return;
        }
        let n = self.slots.len();
        for step in 0..n {
            let idx = (preferred_slot + step) % n;
            if let Some(mut g) = self.slots[idx].tile.try_lock()
                && g.is_none()
            {
                if self.is_closed() {
                    drop(g);
                    self.publish_tile(tile);
                    return;
                }
                *g = Some(tile);
                return;
            }
        }
        self.publish_tile(tile);
    }
}

/// Unwind-safe RAII checkout guard for a [`SoaTileData`] held outside any CPU
/// slot lock during cold-path row formatting.
struct CheckedOutTile<'a> {
    pool: &'a SoaTilePool,
    preferred_slot: usize,
    tile: Option<Box<SoaTileData>>,
}

impl<'a> CheckedOutTile<'a> {
    #[inline]
    fn new(pool: &'a SoaTilePool, preferred_slot: usize, tile: Box<SoaTileData>) -> Self {
        Self {
            pool,
            preferred_slot,
            tile: Some(tile),
        }
    }

    #[inline]
    fn tile_mut(&mut self) -> &mut SoaTileData {
        self.tile.as_deref_mut().expect("checked-out tile present")
    }

    #[inline]
    fn into_inner(mut self) -> Box<SoaTileData> {
        self.tile.take().expect("checked-out tile present")
    }
}

impl Drop for CheckedOutTile<'_> {
    fn drop(&mut self) {
        if let Some(tile) = self.tile.take() {
            if tile.len == 0 {
                self.pool.return_unused_tile(tile);
            } else if self.pool.is_closed() || tile.needs_rotate() {
                self.pool.publish_tile(tile);
            } else {
                self.pool.install_or_publish(self.preferred_slot, tile);
            }
        }
    }
}

/// Ownership guard pinned inside every zero-copy Arrow `Buffer` created from a
/// sealed [`SoaTileData`].
pub(crate) struct TileGuard {
    tile: Option<Box<SoaTileData>>,
    pool: AssertUnwindSafe<Arc<SoaTilePool>>,
}

impl TileGuard {
    pub(crate) fn new(mut tile: Box<SoaTileData>, pool: Arc<SoaTilePool>) -> Arc<Self> {
        tile.disarm_credit();
        pool.in_flight_batches.fetch_add(1, Ordering::AcqRel);
        Arc::new(Self {
            tile: Some(tile),
            pool: AssertUnwindSafe(pool),
        })
    }

    #[inline]
    pub(crate) fn tile_ref(&self) -> &SoaTileData {
        self.tile
            .as_deref()
            .expect("tile present while TileGuard alive")
    }
}

impl Drop for TileGuard {
    fn drop(&mut self) {
        if let Some(tile) = self.tile.take() {
            self.pool.0.return_recycled_tile(tile);
        }
    }
}
