#![forbid(unsafe_code)]

//! Zero-copy Arrow `RecordBatch` processor with lazy `CallsitePlan` compilation,
//! known-key typed column promotion, callsite dictionary interning, and
//! symbol-encoded `extra` fallback for unrecognized keys.
//!
//! Feeds any Arrow-native downstream sink (Lance MemWAL, Parquet, Arrow Flight,
//! DataFusion) via the `on_batch: impl FnMut(RecordBatch)` callback.

pub mod tap;
pub use tap::{
    BatchTap, BatchTapHandle, BatchTapLease, BatchTapReceiver, BatchTapSender, BatchTapStats,
    BatchTapStatsSnapshot, batch_tap, wrap_batch_tap,
};

use arrow_array::{
    Array, ArrayRef, DictionaryArray, ListArray, RecordBatch, StringArray, StructArray, UInt8Array,
    builder::{
        ArrayBuilder, BooleanBuilder, Float64Builder, Int64Builder, NullBufferBuilder,
        StringBuilder, StringDictionaryBuilder, UInt8Builder, UInt16Builder, UInt64Builder,
    },
    new_null_array,
    types::UInt16Type,
};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use std::{
    collections::HashMap,
    fmt::Write as _,
    hash::{BuildHasherDefault, Hasher},
    sync::Arc,
    time::{Duration, Instant},
};
use trace_event::{
    EventSlot, ScalarTag, SiteDescriptor, SpillTag, decode_spill_fields, stamp_thread_idx,
};
use trace_lease::Processor;

/// Arrow `Schema` metadata key carrying the logical capture run identifier
/// scoping 64-bit `stamp` / `related` join keys across restarts and writer
/// epochs without adding per-row bytes.
pub const CAPTURE_RUN_METADATA_KEY: &str = "ringweave:capture_run_id";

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KnownType {
    U64,
    I64,
    F64,
    Bool,
    DictStr,
}

impl KnownType {
    fn arrow_type(self) -> DataType {
        match self {
            Self::U64 => DataType::UInt64,
            Self::I64 => DataType::Int64,
            Self::F64 => DataType::Float64,
            Self::Bool => DataType::Boolean,
            Self::DictStr => {
                DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8))
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct KnownKey {
    pub name: &'static str,
    pub ty: KnownType,
}

impl KnownKey {
    pub const fn u64(name: &'static str) -> Self {
        Self { name, ty: KnownType::U64 }
    }
    pub const fn i64(name: &'static str) -> Self {
        Self { name, ty: KnownType::I64 }
    }
    pub const fn f64(name: &'static str) -> Self {
        Self { name, ty: KnownType::F64 }
    }
    pub const fn bool(name: &'static str) -> Self {
        Self { name, ty: KnownType::Bool }
    }
    pub const fn dict_str(name: &'static str) -> Self {
        Self { name, ty: KnownType::DictStr }
    }
}

/// Interned symbol dictionary mapping names to compact `u16` IDs.
#[derive(Default, Debug)]
pub struct SymbolDict {
    by_name: HashMap<String, u16>,
    names: Vec<String>,
}

impl SymbolDict {
    pub fn intern(&mut self, name: &str) -> u16 {
        if let Some(&id) = self.by_name.get(name) {
            return id;
        }
        let id = u16::try_from(self.names.len()).expect("symbol table exceeded u16::MAX");
        self.names.push(name.to_owned());
        self.by_name.insert(name.to_owned(), id);
        id
    }

    pub fn lookup(&self, id: u16) -> Option<&str> {
        self.names.get(usize::from(id)).map(String::as_str)
    }

    pub fn len(&self) -> usize {
        self.names.len()
    }

    pub fn is_empty(&self) -> bool {
        self.names.is_empty()
    }

    fn as_string_array(&self) -> Arc<StringArray> {
        Arc::new(StringArray::from_iter_values(
            self.names.iter().map(String::as_str),
        ))
    }
}

#[derive(Clone, Copy, Debug)]
enum FieldRoute {
    Known { col_idx: u16, ty: KnownType },
    Extra { key_sym: u16 },
    None,
}

struct CallsitePlan {
    callsite_id: u16,
    level: u8,
    routes: Box<[FieldRoute]>,
}

enum KnownBuilder {
    U64(UInt64Builder),
    I64(Int64Builder),
    F64(Float64Builder),
    Bool(BooleanBuilder),
    DictStr(StringDictionaryBuilder<UInt16Type>),
}

impl KnownBuilder {
    fn new(ty: KnownType, cap: usize) -> Self {
        match ty {
            KnownType::U64 => Self::U64(UInt64Builder::with_capacity(cap)),
            KnownType::I64 => Self::I64(Int64Builder::with_capacity(cap)),
            KnownType::F64 => Self::F64(Float64Builder::with_capacity(cap)),
            KnownType::Bool => Self::Bool(BooleanBuilder::with_capacity(cap)),
            KnownType::DictStr => {
                Self::DictStr(StringDictionaryBuilder::with_capacity(cap, 64, 1024))
            }
        }
    }

    #[inline]
    fn append_null(&mut self) {
        match self {
            Self::U64(b) => b.append_null(),
            Self::I64(b) => b.append_null(),
            Self::F64(b) => b.append_null(),
            Self::Bool(b) => b.append_null(),
            Self::DictStr(b) => b.append_null(),
        }
    }

    fn finish(&mut self) -> ArrayRef {
        match self {
            Self::U64(b) => Arc::new(b.finish()),
            Self::I64(b) => Arc::new(b.finish()),
            Self::F64(b) => Arc::new(b.finish()),
            Self::Bool(b) => Arc::new(b.finish()),
            Self::DictStr(b) => Arc::new(b.finish()),
        }
    }
}

/// Lossless value type tag recorded alongside each `extra` occurrence so an
/// independent reader can distinguish typed scalars from strings (e.g. `-3_i64`
/// vs `"-3"`, `true` vs `"true"`) using only the emitted `RecordBatch`.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExtraValueTag {
    U64 = 1,
    I64 = 2,
    F64 = 3,
    Bool = 4,
    Utf8 = 5,
    Bytes = 6,
}

impl ExtraValueTag {
    #[inline]
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::U64),
            2 => Some(Self::I64),
            3 => Some(Self::F64),
            4 => Some(Self::Bool),
            5 => Some(Self::Utf8),
            6 => Some(Self::Bytes),
            _ => None,
        }
    }
}

/// Decode all `(key_name, raw_val, ExtraValueTag)` occurrences for `row`
/// directly from an `extra` column
/// (`List<Struct<key_sym: Dictionary(UInt16, Utf8), val: Utf8, tag: UInt8>>`)
/// without needing [`ArrowProcessor`] or [`SymbolDict`].
///
/// Preserves exact insertion order, including repeated occurrences of the same
/// field name. Returns an empty `Vec` when `row` is null or out of range.
pub fn decode_extra_row(extra_col: &ArrayRef, row: usize) -> Vec<(&str, &str, ExtraValueTag)> {
    let list = extra_col
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("extra column must be ListArray");
    if row >= list.len() || list.is_null(row) {
        return Vec::new();
    }
    let offsets = list.value_offsets();
    let start = usize::try_from(offsets[row]).expect("non-negative list start offset");
    let end = usize::try_from(offsets[row + 1]).expect("non-negative list end offset");
    if start == end {
        return Vec::new();
    }
    let structs = list
        .values()
        .as_any()
        .downcast_ref::<StructArray>()
        .expect("extra list values must be StructArray");
    let key_dict = structs
        .column(0)
        .as_any()
        .downcast_ref::<DictionaryArray<UInt16Type>>()
        .expect("extra.key_sym must be DictionaryArray<UInt16Type>");
    let key_names = key_dict
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("extra.key_sym values must be StringArray");
    let key_ids = key_dict.keys();
    let vals = structs
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("extra.val must be StringArray");
    let tags = structs
        .column(2)
        .as_any()
        .downcast_ref::<UInt8Array>()
        .expect("extra.tag must be UInt8Array");

    let mut out = Vec::with_capacity(end - start);
    for idx in start..end {
        if structs.is_null(idx) {
            continue;
        }
        let key_name = key_names.value(usize::from(key_ids.value(idx)));
        let val = vals.value(idx);
        let tag = ExtraValueTag::from_u8(tags.value(idx)).expect("valid ExtraValueTag");
        out.push((key_name, val, tag));
    }
    out
}

fn extra_struct_fields() -> Fields {
    Fields::from(vec![
        Field::new(
            "key_sym",
            DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)),
            false,
        ),
        Field::new("val", DataType::Utf8, false),
        Field::new("tag", DataType::UInt8, false),
    ])
}

struct ExtraBuilder {
    key_ids: UInt16Builder,
    vals: StringBuilder,
    tags: UInt8Builder,
    offsets: Vec<i32>,
    nulls: NullBufferBuilder,
}

impl ExtraBuilder {
    fn new(cap: usize, pending_nulls: usize) -> Self {
        let mut offsets = Vec::with_capacity(cap + 1);
        offsets.resize(pending_nulls + 1, 0);
        let mut nulls = NullBufferBuilder::new(cap);
        nulls.append_n_nulls(pending_nulls);
        Self {
            key_ids: UInt16Builder::with_capacity(cap / 4),
            vals: StringBuilder::with_capacity(cap / 4, cap * 4),
            tags: UInt8Builder::with_capacity(cap / 4),
            offsets,
            nulls,
        }
    }

    #[inline]
    fn append_entry(&mut self, key_sym: u16, val_str: &str, tag: ExtraValueTag) {
        self.key_ids.append_value(key_sym);
        self.vals.append_value(val_str);
        self.tags.append_value(tag as u8);
    }

    #[inline]
    fn finish_row(&mut self, has_extra: bool) {
        let next_offset =
            i32::try_from(self.key_ids.len()).expect("extra entry count exceeded i32::MAX");
        self.offsets.push(next_offset);
        self.nulls.append(has_extra);
    }

    fn finish(
        mut self,
        extra_keys: &SymbolDict,
        struct_fields: Fields,
        item_field: Arc<Field>,
    ) -> ListArray {
        let key_dict = DictionaryArray::<UInt16Type>::try_new(
            self.key_ids.finish(),
            extra_keys.as_string_array(),
        )
        .expect("valid extra key dictionary");
        let struct_arr = StructArray::try_new(
            struct_fields,
            vec![
                Arc::new(key_dict),
                Arc::new(self.vals.finish()),
                Arc::new(self.tags.finish()),
            ],
            None,
        )
        .expect("valid extra struct");
        ListArray::try_new(
            item_field,
            OffsetBuffer::new(ScalarBuffer::from(self.offsets)),
            Arc::new(struct_arr),
            self.nulls.finish(),
        )
        .expect("valid extra list")
    }
}

/// Zero-copy Arrow `RecordBatch` processor over any [`SiteDescriptor`].
pub struct ArrowProcessor<F> {
    schema: SchemaRef,
    batch_size: usize,
    known_keys: Vec<KnownKey>,
    known_lookup: HashMap<&'static str, (u16, KnownType)>,

    callsites: SymbolDict,
    extra_keys: SymbolDict,
    plans: Vec<CallsitePlan>,
    plan_by_ptr: PtrMap<usize>,
    mru0: (usize, usize),
    mru1: (usize, usize),

    timestamp: UInt64Builder,
    stamp: UInt64Builder,
    related: UInt64Builder,
    origin_thread: UInt16Builder,
    kind: UInt8Builder,
    callsite_keys: UInt16Builder,
    level: UInt8Builder,
    known_builders: Vec<KnownBuilder>,
    all_known_mask: u64,
    extra: Option<ExtraBuilder>,
    extra_struct_fields: Fields,
    extra_item_field: Arc<Field>,
    extra_type: DataType,
    scratch_val: String,

    pending_rows: usize,
    max_batch_age: Option<Duration>,
    first_row_at: Option<Instant>,
    total_rows: usize,
    total_batches: usize,
    on_batch: F,
}

impl<F: FnMut(RecordBatch)> ArrowProcessor<F> {
    pub fn new(known_keys: &[KnownKey], batch_size: usize, on_batch: F) -> Self {
        assert!(batch_size > 0 && known_keys.len() <= 64);
        let mut fields = vec![
            Field::new("timestamp", DataType::UInt64, false),
            Field::new("stamp", DataType::UInt64, false),
            Field::new("related", DataType::UInt64, false),
            Field::new("origin_thread", DataType::UInt16, false),
            Field::new("kind", DataType::UInt8, false),
            Field::new(
                "callsite",
                DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)),
                false,
            ),
            Field::new("level", DataType::UInt8, false),
        ];

        let mut known_lookup = HashMap::with_capacity(known_keys.len());
        let mut known_builders = Vec::with_capacity(known_keys.len());
        for (i, k) in known_keys.iter().enumerate() {
            known_lookup.insert(k.name, (i as u16, k.ty));
            fields.push(Field::new(k.name, k.ty.arrow_type(), true));
            known_builders.push(KnownBuilder::new(k.ty, batch_size));
        }

        let extra_struct_fields = extra_struct_fields();
        let extra_item_field = Arc::new(Field::new(
            "item",
            DataType::Struct(extra_struct_fields.clone()),
            true,
        ));
        let extra_type = DataType::List(extra_item_field.clone());
        fields.push(Field::new("extra", extra_type.clone(), true));

        let all_known_mask = if known_keys.len() == 64 {
            u64::MAX
        } else {
            (1_u64 << known_keys.len()) - 1
        };

        Self {
            schema: Arc::new(Schema::new(fields)),
            batch_size,
            known_keys: known_keys.to_vec(),
            known_lookup,
            callsites: SymbolDict::default(),
            extra_keys: SymbolDict::default(),
            plans: Vec::new(),
            plan_by_ptr: PtrMap::default(),
            mru0: (0, 0),
            mru1: (0, 0),
            timestamp: UInt64Builder::with_capacity(batch_size),
            stamp: UInt64Builder::with_capacity(batch_size),
            related: UInt64Builder::with_capacity(batch_size),
            origin_thread: UInt16Builder::with_capacity(batch_size),
            kind: UInt8Builder::with_capacity(batch_size),
            callsite_keys: UInt16Builder::with_capacity(batch_size),
            level: UInt8Builder::with_capacity(batch_size),
            known_builders,
            all_known_mask,
            extra: None,
            extra_struct_fields,
            extra_item_field,
            extra_type,
            scratch_val: String::with_capacity(64),
            pending_rows: 0,
            max_batch_age: None,
            first_row_at: None,
            total_rows: 0,
            total_batches: 0,
            on_batch,
        }
    }

    /// Configure an opt-in non-sliding maximum age for buffered partial batches.
    ///
    /// When set, [`Processor::on_idle`] flushes a partial batch once the age of
    /// its oldest buffered row reaches `max_age`.
    pub fn with_max_batch_age(mut self, max_age: Duration) -> Self {
        self.max_batch_age = Some(max_age);
        self
    }

    /// Configure or clear the opt-in non-sliding maximum age for buffered
    /// partial batches.
    pub fn with_optional_max_batch_age(mut self, max_age: Option<Duration>) -> Self {
        self.max_batch_age = max_age;
        self
    }

    /// Stamp a logical capture run identifier onto emitted `RecordBatch` schema
    /// metadata under [`CAPTURE_RUN_METADATA_KEY`] (zero extra per-row bytes).
    pub fn with_capture_run_id(mut self, id: impl Into<String>) -> Self {
        let mut metadata = self.schema.metadata().clone();
        metadata.insert(CAPTURE_RUN_METADATA_KEY.to_owned(), id.into());
        self.schema = Arc::new(Schema::new_with_metadata(
            self.schema.fields().clone(),
            metadata,
        ));
        self
    }

    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub fn callsites(&self) -> &SymbolDict {
        &self.callsites
    }

    pub fn extra_keys(&self) -> &SymbolDict {
        &self.extra_keys
    }

    pub fn total_rows(&self) -> usize {
        self.total_rows
    }

    pub fn total_batches(&self) -> usize {
        self.total_batches
    }

    #[cold]
    fn compile_plan<S: SiteDescriptor>(&mut self, site: S) -> CallsitePlan {
        let (target, name) = site.target_name();
        let label = format!("{target}::{name}");
        let callsite_id = self.callsites.intern(&label);
        let mut routes = Vec::new();
        site.for_each_field(|idx, fname| {
            if idx >= routes.len() {
                routes.resize(idx + 1, FieldRoute::None);
            }
            routes[idx] = if let Some(&(col_idx, ty)) = self.known_lookup.get(fname) {
                FieldRoute::Known { col_idx, ty }
            } else {
                FieldRoute::Extra {
                    key_sym: self.extra_keys.intern(fname),
                }
            };
        });
        CallsitePlan {
            callsite_id,
            level: site.level_u8(),
            routes: routes.into_boxed_slice(),
        }
    }

    #[inline]
    fn plan_idx_for<S: SiteDescriptor>(&mut self, site: S) -> usize {
        let addr = site.ptr_key();
        if self.mru0.0 == addr {
            return self.mru0.1;
        }
        if self.mru1.0 == addr {
            let idx = self.mru1.1;
            self.mru1 = std::mem::replace(&mut self.mru0, (addr, idx));
            return idx;
        }
        let idx = if let Some(&i) = self.plan_by_ptr.get(&addr) {
            i
        } else {
            let compiled = self.compile_plan(site);
            let i = self.plans.len();
            self.plans.push(compiled);
            self.plan_by_ptr.insert(addr, i);
            i
        };
        self.mru1 = std::mem::replace(&mut self.mru0, (addr, idx));
        idx
    }

    #[cold]
    fn ensure_extra_builder(&mut self) -> &mut ExtraBuilder {
        let cap = self.batch_size;
        let pending = self.pending_rows;
        self.extra
            .get_or_insert_with(|| ExtraBuilder::new(cap, pending))
    }

    #[inline]
    fn append_extra(&mut self, key_sym: u16, val_str: &str, tag: ExtraValueTag) {
        self.ensure_extra_builder()
            .append_entry(key_sym, val_str, tag);
    }

    #[inline]
    fn append_scalar_extra(
        &mut self,
        key_sym: u16,
        tag: ScalarTag,
        bits: u64,
        row_has_extra: &mut bool,
    ) {
        self.scratch_val.clear();
        let extra_tag = match tag {
            ScalarTag::U64 => {
                let _ = write!(&mut self.scratch_val, "{bits}");
                ExtraValueTag::U64
            }
            ScalarTag::I64 => {
                let _ = write!(&mut self.scratch_val, "{}", bits as i64);
                ExtraValueTag::I64
            }
            ScalarTag::F64 => {
                let _ = write!(&mut self.scratch_val, "{}", f64::from_bits(bits));
                ExtraValueTag::F64
            }
            ScalarTag::Bool => {
                let _ = write!(&mut self.scratch_val, "{}", bits != 0);
                ExtraValueTag::Bool
            }
            ScalarTag::Empty => return,
        };
        let val = std::mem::take(&mut self.scratch_val);
        self.append_extra(key_sym, &val, extra_tag);
        self.scratch_val = val;
        *row_has_extra = true;
    }

    #[inline]
    fn route_scalar(
        &mut self,
        route: FieldRoute,
        tag: ScalarTag,
        bits: u64,
        written_mask: &mut u64,
        spilled_known_mask: &mut u64,
        row_has_extra: &mut bool,
    ) {
        match (route, tag) {
            (FieldRoute::Known { col_idx, ty: KnownType::U64 }, ScalarTag::U64)
                if (*written_mask | *spilled_known_mask) & (1_u64 << col_idx) == 0 =>
            {
                if let KnownBuilder::U64(b) = &mut self.known_builders[usize::from(col_idx)] {
                    b.append_value(bits);
                }
                *written_mask |= 1_u64 << col_idx;
            }
            (FieldRoute::Known { col_idx, ty: KnownType::I64 }, ScalarTag::I64)
                if (*written_mask | *spilled_known_mask) & (1_u64 << col_idx) == 0 =>
            {
                if let KnownBuilder::I64(b) = &mut self.known_builders[usize::from(col_idx)] {
                    b.append_value(bits as i64);
                }
                *written_mask |= 1_u64 << col_idx;
            }
            (FieldRoute::Known { col_idx, ty: KnownType::F64 }, ScalarTag::F64)
                if (*written_mask | *spilled_known_mask) & (1_u64 << col_idx) == 0 =>
            {
                if let KnownBuilder::F64(b) = &mut self.known_builders[usize::from(col_idx)] {
                    b.append_value(f64::from_bits(bits));
                }
                *written_mask |= 1_u64 << col_idx;
            }
            (FieldRoute::Known { col_idx, ty: KnownType::Bool }, ScalarTag::Bool)
                if (*written_mask | *spilled_known_mask) & (1_u64 << col_idx) == 0 =>
            {
                if let KnownBuilder::Bool(b) = &mut self.known_builders[usize::from(col_idx)] {
                    b.append_value(bits != 0);
                }
                *written_mask |= 1_u64 << col_idx;
            }
            (FieldRoute::Extra { key_sym }, tag) => {
                self.append_scalar_extra(key_sym, tag, bits, row_has_extra);
            }
            (FieldRoute::Known { col_idx, .. }, tag) => {
                if tag == ScalarTag::Empty {
                    return;
                }
                *spilled_known_mask |= 1_u64 << col_idx;
                let name = self.known_keys[usize::from(col_idx)].name;
                let key_sym = self.extra_keys.intern(name);
                self.append_scalar_extra(key_sym, tag, bits, row_has_extra);
            }
            (FieldRoute::None, _) => {}
        }
    }

    pub fn flush(&mut self) {
        if self.pending_rows == 0 {
            return;
        }
        let rows = self.pending_rows;
        self.pending_rows = 0;
        self.first_row_at = None;

        let keys_arr = self.callsite_keys.finish();
        let dict_vals = self.callsites.as_string_array();
        let callsite_dict =
            DictionaryArray::<UInt16Type>::try_new(keys_arr, dict_vals).expect("valid dict");

        let mut cols: Vec<ArrayRef> = Vec::with_capacity(8 + self.known_builders.len());
        cols.push(Arc::new(self.timestamp.finish()));
        cols.push(Arc::new(self.stamp.finish()));
        cols.push(Arc::new(self.related.finish()));
        cols.push(Arc::new(self.origin_thread.finish()));
        cols.push(Arc::new(self.kind.finish()));
        cols.push(Arc::new(callsite_dict));
        cols.push(Arc::new(self.level.finish()));
        for b in &mut self.known_builders {
            cols.push(b.finish());
        }
        let extra_col: ArrayRef = match self.extra.take() {
            Some(b) => Arc::new(b.finish(
                &self.extra_keys,
                self.extra_struct_fields.clone(),
                self.extra_item_field.clone(),
            )),
            None => new_null_array(&self.extra_type, rows),
        };
        cols.push(extra_col);

        let batch = RecordBatch::try_new(self.schema.clone(), cols).expect("valid batch");
        self.total_rows += rows;
        self.total_batches += 1;
        (self.on_batch)(batch);
    }
}

impl<S: SiteDescriptor, F: FnMut(RecordBatch)> Processor<EventSlot<S>> for ArrowProcessor<F> {
    fn on_batch(&mut self, events: &[EventSlot<S>], spill_bytes: &[u8]) {
        let mut spill_off = 0usize;
        for ev in events {
            let plan_idx = self.plan_idx_for(ev.site);
            let callsite_id = self.plans[plan_idx].callsite_id;
            let level = self.plans[plan_idx].level;

            self.timestamp.append_value(ev.timestamp);
            self.stamp.append_value(ev.stamp);
            self.related.append_value(ev.related);
            self.origin_thread.append_value(stamp_thread_idx(if ev.related != 0 {
                ev.related
            } else {
                ev.stamp
            }));
            self.kind.append_value(ev.kind as u8);
            self.callsite_keys.append_value(callsite_id);
            self.level.append_value(level);

            let mut written_mask = 0_u64;
            let mut spilled_known_mask = 0_u64;
            let mut row_has_extra = false;

            if ev.count >= 1
                && let Some(&route) = self.plans[plan_idx].routes.get(usize::from(ev.idx0))
            {
                self.route_scalar(
                    route,
                    ev.tag0,
                    ev.v0,
                    &mut written_mask,
                    &mut spilled_known_mask,
                    &mut row_has_extra,
                );
            }
            if ev.count >= 2
                && let Some(&route) = self.plans[plan_idx].routes.get(usize::from(ev.idx1))
            {
                self.route_scalar(
                    route,
                    ev.tag1,
                    ev.v1,
                    &mut written_mask,
                    &mut spilled_known_mask,
                    &mut row_has_extra,
                );
            }

            let sb_len = usize::from(ev.spill_bytes);
            if sb_len > 0 {
                let slice = &spill_bytes[spill_off..spill_off + sb_len];
                spill_off += sb_len;
                decode_spill_fields(slice, |fidx, tag, val_bytes| {
                    let Some(&route) = self.plans[plan_idx].routes.get(usize::from(fidx)) else {
                        return;
                    };
                    match (route, tag) {
                        (
                            FieldRoute::Known {
                                col_idx,
                                ty: KnownType::DictStr,
                            },
                            SpillTag::Utf8,
                        ) if (written_mask | spilled_known_mask) & (1_u64 << col_idx) == 0
                            && std::str::from_utf8(val_bytes).is_ok() =>
                        {
                            if let Ok(s) = std::str::from_utf8(val_bytes) {
                                if let KnownBuilder::DictStr(b) =
                                    &mut self.known_builders[usize::from(col_idx)]
                                {
                                    b.append_value(s);
                                }
                                written_mask |= 1_u64 << col_idx;
                            }
                        }
                        (
                            FieldRoute::Known {
                                col_idx,
                                ty: KnownType::U64,
                            },
                            SpillTag::U64,
                        ) if (written_mask | spilled_known_mask) & (1_u64 << col_idx) == 0
                            && val_bytes.len() == 8 =>
                        {
                            if let KnownBuilder::U64(b) =
                                &mut self.known_builders[usize::from(col_idx)]
                            {
                                b.append_value(u64::from_le_bytes(val_bytes.try_into().unwrap()));
                            }
                            written_mask |= 1_u64 << col_idx;
                        }
                        (
                            FieldRoute::Known {
                                col_idx,
                                ty: KnownType::I64,
                            },
                            SpillTag::I64,
                        ) if (written_mask | spilled_known_mask) & (1_u64 << col_idx) == 0
                            && val_bytes.len() == 8 =>
                        {
                            if let KnownBuilder::I64(b) =
                                &mut self.known_builders[usize::from(col_idx)]
                            {
                                b.append_value(i64::from_le_bytes(val_bytes.try_into().unwrap()));
                            }
                            written_mask |= 1_u64 << col_idx;
                        }
                        (
                            FieldRoute::Known {
                                col_idx,
                                ty: KnownType::F64,
                            },
                            SpillTag::F64,
                        ) if (written_mask | spilled_known_mask) & (1_u64 << col_idx) == 0
                            && val_bytes.len() == 8 =>
                        {
                            if let KnownBuilder::F64(b) =
                                &mut self.known_builders[usize::from(col_idx)]
                            {
                                b.append_value(f64::from_le_bytes(val_bytes.try_into().unwrap()));
                            }
                            written_mask |= 1_u64 << col_idx;
                        }
                        (
                            FieldRoute::Known {
                                col_idx,
                                ty: KnownType::Bool,
                            },
                            SpillTag::Bool,
                        ) if (written_mask | spilled_known_mask) & (1_u64 << col_idx) == 0
                            && val_bytes.len() == 8 =>
                        {
                            if let KnownBuilder::Bool(b) =
                                &mut self.known_builders[usize::from(col_idx)]
                            {
                                b.append_value(
                                    u64::from_le_bytes(val_bytes.try_into().unwrap()) != 0,
                                );
                            }
                            written_mask |= 1_u64 << col_idx;
                        }
                        (route, tag) => {
                            let key_sym = match route {
                                FieldRoute::Extra { key_sym } => key_sym,
                                FieldRoute::Known { col_idx, .. } => {
                                    spilled_known_mask |= 1_u64 << col_idx;
                                    let name = self.known_keys[usize::from(col_idx)].name;
                                    self.extra_keys.intern(name)
                                }
                                FieldRoute::None => return,
                            };
                            if tag == SpillTag::Utf8
                                && let Ok(s) = std::str::from_utf8(val_bytes)
                            {
                                self.append_extra(key_sym, s, ExtraValueTag::Utf8);
                                row_has_extra = true;
                                return;
                            }
                            self.scratch_val.clear();
                            let extra_tag = match tag {
                                SpillTag::Utf8 => {
                                    self.scratch_val
                                        .push_str(&String::from_utf8_lossy(val_bytes));
                                    ExtraValueTag::Utf8
                                }
                                SpillTag::U64 if val_bytes.len() == 8 => {
                                    let _ = write!(
                                        &mut self.scratch_val,
                                        "{}",
                                        u64::from_le_bytes(val_bytes.try_into().unwrap())
                                    );
                                    ExtraValueTag::U64
                                }
                                SpillTag::I64 if val_bytes.len() == 8 => {
                                    let _ = write!(
                                        &mut self.scratch_val,
                                        "{}",
                                        i64::from_le_bytes(val_bytes.try_into().unwrap())
                                    );
                                    ExtraValueTag::I64
                                }
                                SpillTag::F64 if val_bytes.len() == 8 => {
                                    let _ = write!(
                                        &mut self.scratch_val,
                                        "{}",
                                        f64::from_le_bytes(val_bytes.try_into().unwrap())
                                    );
                                    ExtraValueTag::F64
                                }
                                SpillTag::Bool if val_bytes.len() == 8 => {
                                    let _ = write!(
                                        &mut self.scratch_val,
                                        "{}",
                                        u64::from_le_bytes(val_bytes.try_into().unwrap()) != 0
                                    );
                                    ExtraValueTag::Bool
                                }
                                _ => {
                                    let _ = write!(&mut self.scratch_val, "{val_bytes:02x?}");
                                    ExtraValueTag::Bytes
                                }
                            };
                            let val_s = std::mem::take(&mut self.scratch_val);
                            self.append_extra(key_sym, &val_s, extra_tag);
                            self.scratch_val = val_s;
                            row_has_extra = true;
                        }
                    }
                });
            }

            let mut missing = self.all_known_mask & !written_mask;
            while missing != 0 {
                let idx = missing.trailing_zeros() as usize;
                missing &= missing - 1;
                self.known_builders[idx].append_null();
            }

            debug_assert!(!row_has_extra || self.extra.is_some());
            if let Some(extra) = self.extra.as_mut() {
                extra.finish_row(row_has_extra);
            }

            let was_empty = self.pending_rows == 0;
            self.pending_rows += 1;
            if self.pending_rows >= self.batch_size {
                self.flush();
            } else if was_empty && self.max_batch_age.is_some() {
                self.first_row_at = Some(Instant::now());
            }
        }
        debug_assert_eq!(spill_off, spill_bytes.len());
    }

    fn on_flush(&mut self) {
        self.flush();
    }

    fn on_idle(&mut self) {
        if self.pending_rows > 0
            && let (Some(max_age), Some(first)) = (self.max_batch_age, self.first_row_at)
            && first.elapsed() >= max_age
        {
            self.flush();
        }
    }
}
