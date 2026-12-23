//! Zero-copy Arrow `RecordBatch` processor with lazy `CallsitePlan` compilation
//! and known-key symbol encoding.
//!
//! How it works:
//! 1. At startup, callers register **known keys** (e.g. `worker: u64`, `ok: bool`,
//!    `route: dict_str`). Each known key becomes a dedicated typed Arrow column.
//! 2. On first sight of a `site: &'static Metadata` pointer, the processor
//!    compiles a `CallsitePlan`:
//!    - Interns `target::name` into a compact `callsite_id: u16` (stored as an
//!      Arrow `Dictionary(UInt16, Utf8)` column in O(1) per row!).
//!    - Walks `site.fields()` **once** to map each `field_idx: u8` directly to
//!      either `FieldRoute::Known(col_idx)` or `FieldRoute::Extra(key_sym: u16)`.
//! 3. On every subsequent event from that callsite, a 2-entry MRU cache (backed
//!    by a fast pointer-hashed `HashMap`) resolves the plan in ~1–2 ns and
//!    scatters `v0`/`v1` directly into Arrow column builders—zero string hashing
//!    or field-name comparisons per row!

use crate::{
    event::{CompactEvent, ScalarTag, SpillValue},
    pool::Processor,
};
use arrow_array::{
    ArrayRef, DictionaryArray, RecordBatch, StringArray,
    builder::{
        BooleanBuilder, Float64Builder, Int64Builder, ListBuilder, StringBuilder,
        StringDictionaryBuilder, StructBuilder, UInt8Builder, UInt16Builder, UInt64Builder,
    },
    new_null_array,
    types::UInt16Type,
};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use std::{
    collections::HashMap,
    fmt::Write as _,
    hash::{BuildHasherDefault, Hasher},
    sync::Arc,
};
use tracing::{Level, Metadata};

/// Fast non-cryptographic pointer hasher for `&'static Metadata` addresses.
#[derive(Default)]
pub struct PtrHasher(u64);

impl Hasher for PtrHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }
    #[inline]
    fn write(&mut self, _bytes: &[u8]) {
        unreachable!("PtrHasher only hashes usize/u64 pointers")
    }
    #[inline]
    fn write_usize(&mut self, i: usize) {
        // Fibonacci hash mix for aligned static pointers
        self.0 = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32;
    }
}

pub type PtrMap<V> = HashMap<usize, V, BuildHasherDefault<PtrHasher>>;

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
            Self::DictStr => DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)),
        }
    }
}

#[derive(Clone, Debug)]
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

/// Interned symbol dictionary for unrecognized/ad-hoc field keys and callsites.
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
        let id = u16::try_from(self.names.len()).expect("symbol dictionary exceeded u16::MAX");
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
}

#[derive(Clone, Debug)]
struct CallsitePlan {
    callsite_id: u16,
    level: u8,
    /// Indexed directly by `field.index()` (`u8`).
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
            KnownType::DictStr => Self::DictStr(StringDictionaryBuilder::with_capacity(cap, 32, 256)),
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

fn level_to_u8(level: &Level) -> u8 {
    match *level {
        Level::TRACE => 0,
        Level::DEBUG => 1,
        Level::INFO => 2,
        Level::WARN => 3,
        Level::ERROR => 4,
    }
}

fn extra_struct_fields() -> Fields {
    Fields::from(vec![
        Field::new("key_sym", DataType::UInt16, false),
        Field::new("val", DataType::Utf8, false),
    ])
}

fn new_extra_builder(cap: usize) -> ListBuilder<StructBuilder> {
    let fields = extra_struct_fields();
    let struct_builder = StructBuilder::new(
        fields,
        vec![
            Box::new(UInt16Builder::with_capacity(cap / 4)),
            Box::new(StringBuilder::with_capacity(cap / 4, cap * 4)),
        ],
    );
    ListBuilder::with_capacity(struct_builder, cap)
}

/// Arrow processor that consumes `&[CompactEvent]` zero-copy and emits
/// `RecordBatch`es to a caller-supplied callback `F`.
pub struct ArrowProcessor<F> {
    schema: SchemaRef,
    batch_size: usize,
    known_keys: Vec<KnownKey>,
    known_lookup: HashMap<&'static str, (u16, KnownType)>,

    // Lazy callsite symbol table & plan cache (with 2-entry MRU fast cache)
    callsites: SymbolDict,
    extra_keys: SymbolDict,
    plans: Vec<CallsitePlan>,
    plan_by_ptr: PtrMap<usize>,
    mru0: (usize, usize),
    mru1: (usize, usize),

    // Core fixed columns
    stamp: UInt64Builder,
    subject: UInt64Builder,
    parent: UInt64Builder,
    kind: UInt8Builder,
    callsite_keys: UInt16Builder,
    level: UInt8Builder,
    // Promoted typed columns for registered known keys (up to 64 in bitmask fast path)
    known_builders: Vec<KnownBuilder>,
    all_known_mask: u64,
    // Nullable fallback column for unrecognized keys / type mismatches (allocated lazily per batch!)
    extra: Option<ListBuilder<StructBuilder>>,
    extra_type: DataType,
    scratch_val: String,

    pending_rows: usize,
    total_rows: usize,
    total_batches: usize,
    on_batch: F,
}

impl<F: FnMut(RecordBatch)> ArrowProcessor<F> {
    pub fn new(known_keys: Vec<KnownKey>, batch_size: usize, on_batch: F) -> Self {
        assert!(batch_size > 0 && known_keys.len() <= 64);
        let mut fields = vec![
            Field::new("stamp", DataType::UInt64, false),
            Field::new("subject", DataType::UInt64, false),
            Field::new("parent", DataType::UInt64, false),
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
            let col_idx = u16::try_from(i).expect("too many known keys");
            known_lookup.insert(k.name, (col_idx, k.ty));
            fields.push(Field::new(k.name, k.ty.arrow_type(), true));
            known_builders.push(KnownBuilder::new(k.ty, batch_size));
        }

        let extra_item = Field::new("item", DataType::Struct(extra_struct_fields()), true);
        let extra_type = DataType::List(Arc::new(extra_item));
        fields.push(Field::new("extra", extra_type.clone(), true));

        let schema = Arc::new(Schema::new(fields));
        let all_known_mask = if known_keys.len() == 64 {
            u64::MAX
        } else {
            (1_u64 << known_keys.len()) - 1
        };

        Self {
            schema,
            batch_size,
            known_keys,
            known_lookup,
            callsites: SymbolDict::default(),
            extra_keys: SymbolDict::default(),
            plans: Vec::new(),
            plan_by_ptr: PtrMap::default(),
            mru0: (0, 0),
            mru1: (0, 0),
            stamp: UInt64Builder::with_capacity(batch_size),
            subject: UInt64Builder::with_capacity(batch_size),
            parent: UInt64Builder::with_capacity(batch_size),
            kind: UInt8Builder::with_capacity(batch_size),
            callsite_keys: UInt16Builder::with_capacity(batch_size),
            level: UInt8Builder::with_capacity(batch_size),
            known_builders,
            all_known_mask,
            extra: None,
            extra_type,
            scratch_val: String::with_capacity(64),
            pending_rows: 0,
            total_rows: 0,
            total_batches: 0,
            on_batch,
        }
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
    fn compile_plan(&mut self, site: &'static Metadata<'static>) -> CallsitePlan {
        let label = format!("{}::{}", site.target(), site.name());
        let callsite_id = self.callsites.intern(&label);
        let level = level_to_u8(site.level());
        let mut routes = Vec::with_capacity(site.fields().len());
        for field in site.fields() {
            if let Some(&(col_idx, ty)) = self.known_lookup.get(field.name()) {
                routes.push(FieldRoute::Known { col_idx, ty });
            } else {
                let key_sym = self.extra_keys.intern(field.name());
                routes.push(FieldRoute::Extra { key_sym });
            }
        }
        CallsitePlan {
            callsite_id,
            level,
            routes: routes.into_boxed_slice(),
        }
    }

    #[inline]
    fn plan_idx_for(&mut self, site: &'static Metadata<'static>) -> usize {
        let addr = std::ptr::from_ref(site) as usize;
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
    fn ensure_extra_builder(&mut self) -> &mut ListBuilder<StructBuilder> {
        let cap = self.batch_size;
        let pending = self.pending_rows;
        self.extra.get_or_insert_with(|| {
            let mut b = new_extra_builder(cap);
            for _ in 0..pending {
                b.append_null();
            }
            b
        })
    }

    #[inline]
    fn append_extra_entry(&mut self, key_sym: u16, val_str: &str) {
        let extra = self.ensure_extra_builder();
        let sb = extra.values();
        sb.field_builder::<UInt16Builder>(0)
            .unwrap()
            .append_value(key_sym);
        sb.field_builder::<StringBuilder>(1)
            .unwrap()
            .append_value(val_str);
        sb.append(true);
    }

    #[inline]
    fn route_scalar(
        &mut self,
        route: FieldRoute,
        tag: ScalarTag,
        bits: u64,
        written_mask: &mut u64,
        row_has_extra: &mut bool,
    ) {
        match (route, tag) {
            (FieldRoute::Known { col_idx, ty: KnownType::U64 }, ScalarTag::U64) => {
                let bit = 1_u64 << col_idx;
                if *written_mask & bit == 0 {
                    if let KnownBuilder::U64(b) = &mut self.known_builders[usize::from(col_idx)] {
                        b.append_value(bits);
                    }
                    *written_mask |= bit;
                }
            }
            (FieldRoute::Known { col_idx, ty: KnownType::I64 }, ScalarTag::I64) => {
                let bit = 1_u64 << col_idx;
                if *written_mask & bit == 0 {
                    if let KnownBuilder::I64(b) = &mut self.known_builders[usize::from(col_idx)] {
                        b.append_value(bits as i64);
                    }
                    *written_mask |= bit;
                }
            }
            (FieldRoute::Known { col_idx, ty: KnownType::F64 }, ScalarTag::F64) => {
                let bit = 1_u64 << col_idx;
                if *written_mask & bit == 0 {
                    if let KnownBuilder::F64(b) = &mut self.known_builders[usize::from(col_idx)] {
                        b.append_value(f64::from_bits(bits));
                    }
                    *written_mask |= bit;
                }
            }
            (FieldRoute::Known { col_idx, ty: KnownType::Bool }, ScalarTag::Bool) => {
                let bit = 1_u64 << col_idx;
                if *written_mask & bit == 0 {
                    if let KnownBuilder::Bool(b) = &mut self.known_builders[usize::from(col_idx)] {
                        b.append_value(bits != 0);
                    }
                    *written_mask |= bit;
                }
            }
            (FieldRoute::Extra { key_sym }, _) => {
                self.scratch_val.clear();
                match tag {
                    ScalarTag::U64 => {
                        let _ = write!(&mut self.scratch_val, "{bits}");
                    }
                    ScalarTag::I64 => {
                        let _ = write!(&mut self.scratch_val, "{}", bits as i64);
                    }
                    ScalarTag::F64 => {
                        let _ = write!(&mut self.scratch_val, "{}", f64::from_bits(bits));
                    }
                    ScalarTag::Bool => {
                        let _ = write!(&mut self.scratch_val, "{}", bits != 0);
                    }
                    ScalarTag::Empty => return,
                }
                let val = std::mem::take(&mut self.scratch_val);
                self.append_extra_entry(key_sym, &val);
                self.scratch_val = val;
                *row_has_extra = true;
            }
            (FieldRoute::Known { col_idx, .. }, _) => {
                let name = self.known_keys[usize::from(col_idx)].name;
                let key_sym = self.extra_keys.intern(name);
                self.scratch_val.clear();
                let _ = write!(&mut self.scratch_val, "{bits}");
                let val = std::mem::take(&mut self.scratch_val);
                self.append_extra_entry(key_sym, &val);
                self.scratch_val = val;
                *row_has_extra = true;
            }
        }
    }

    #[cold]
    fn route_spill(
        &mut self,
        plan_idx: usize,
        spill: &crate::event::Spill,
        written_mask: &mut u64,
        row_has_extra: &mut bool,
    ) {
        for (fidx, val) in &spill.fields {
            let Some(&route) = self.plans[plan_idx].routes.get(usize::from(*fidx)) else {
                continue;
            };
            match (route, val) {
                (FieldRoute::Known { col_idx, ty: KnownType::DictStr }, SpillValue::Text(s)) => {
                    let bit = 1_u64 << col_idx;
                    if *written_mask & bit == 0 {
                        if let KnownBuilder::DictStr(b) = &mut self.known_builders[usize::from(col_idx)] {
                            b.append_value(s.as_str());
                        }
                        *written_mask |= bit;
                    }
                }
                (FieldRoute::Known { col_idx, ty: KnownType::U64 }, SpillValue::U64(v)) => {
                    let bit = 1_u64 << col_idx;
                    if *written_mask & bit == 0 {
                        if let KnownBuilder::U64(b) = &mut self.known_builders[usize::from(col_idx)] {
                            b.append_value(*v);
                        }
                        *written_mask |= bit;
                    }
                }
                (FieldRoute::Known { col_idx, ty: KnownType::I64 }, SpillValue::I64(v)) => {
                    let bit = 1_u64 << col_idx;
                    if *written_mask & bit == 0 {
                        if let KnownBuilder::I64(b) = &mut self.known_builders[usize::from(col_idx)] {
                            b.append_value(*v);
                        }
                        *written_mask |= bit;
                    }
                }
                (FieldRoute::Known { col_idx, ty: KnownType::F64 }, SpillValue::F64(v)) => {
                    let bit = 1_u64 << col_idx;
                    if *written_mask & bit == 0 {
                        if let KnownBuilder::F64(b) = &mut self.known_builders[usize::from(col_idx)] {
                            b.append_value(*v);
                        }
                        *written_mask |= bit;
                    }
                }
                (FieldRoute::Known { col_idx, ty: KnownType::Bool }, SpillValue::Bool(v)) => {
                    let bit = 1_u64 << col_idx;
                    if *written_mask & bit == 0 {
                        if let KnownBuilder::Bool(b) = &mut self.known_builders[usize::from(col_idx)] {
                            b.append_value(*v);
                        }
                        *written_mask |= bit;
                    }
                }
                (route, other) => {
                    let key_sym = match route {
                        FieldRoute::Extra { key_sym } => key_sym,
                        FieldRoute::Known { col_idx, .. } => {
                            let name = self.known_keys[usize::from(col_idx)].name;
                            self.extra_keys.intern(name)
                        }
                    };
                    self.scratch_val.clear();
                    match other {
                        SpillValue::Text(s) => self.scratch_val.push_str(s),
                        SpillValue::U64(v) => {
                            let _ = write!(&mut self.scratch_val, "{v}");
                        }
                        SpillValue::I64(v) => {
                            let _ = write!(&mut self.scratch_val, "{v}");
                        }
                        SpillValue::F64(v) => {
                            let _ = write!(&mut self.scratch_val, "{v}");
                        }
                        SpillValue::Bool(v) => {
                            let _ = write!(&mut self.scratch_val, "{v}");
                        }
                        SpillValue::U128(v) => {
                            let _ = write!(&mut self.scratch_val, "{v}");
                        }
                        SpillValue::I128(v) => {
                            let _ = write!(&mut self.scratch_val, "{v}");
                        }
                        SpillValue::Bytes(b) => {
                            let _ = write!(&mut self.scratch_val, "{b:02x?}");
                        }
                    }
                    let val_s = std::mem::take(&mut self.scratch_val);
                    self.append_extra_entry(key_sym, &val_s);
                    self.scratch_val = val_s;
                    *row_has_extra = true;
                }
            }
        }
    }

    #[inline]
    fn ingest_one(&mut self, ev: &CompactEvent) {
        let plan_idx = self.plan_idx_for(ev.site);
        let callsite_id = self.plans[plan_idx].callsite_id;
        let level = self.plans[plan_idx].level;

        self.stamp.append_value(ev.stamp);
        self.subject.append_value(ev.subject);
        self.parent.append_value(ev.parent);
        self.kind.append_value(ev.kind as u8);
        self.callsite_keys.append_value(callsite_id);
        self.level.append_value(level);

        let mut written_mask = 0_u64;
        let mut row_has_extra = false;

        if ev.count >= 1
            && let Some(&route) = self.plans[plan_idx].routes.get(usize::from(ev.idx0))
        {
            self.route_scalar(route, ev.tag0, ev.v0, &mut written_mask, &mut row_has_extra);
        }
        if ev.count >= 2
            && let Some(&route) = self.plans[plan_idx].routes.get(usize::from(ev.idx1))
        {
            self.route_scalar(route, ev.tag1, ev.v1, &mut written_mask, &mut row_has_extra);
        }
        if let Some(ref spill) = ev.spill {
            self.route_spill(plan_idx, spill, &mut written_mask, &mut row_has_extra);
        }

        // Pad any unwritten known columns via bitmask `trailing_zeros()`.
        let mut missing = self.all_known_mask & !written_mask;
        while missing != 0 {
            let idx = missing.trailing_zeros() as usize;
            missing &= missing - 1;
            self.known_builders[idx].append_null();
        }

        if row_has_extra {
            self.extra.as_mut().unwrap().append(true);
        } else if let Some(extra) = self.extra.as_mut() {
            extra.append_null();
        }

        self.pending_rows += 1;
        if self.pending_rows >= self.batch_size {
            self.flush();
        }
    }

    /// Materialize all pending rows into an Arrow `RecordBatch` and pass to `on_batch`.
    pub fn flush(&mut self) {
        if self.pending_rows == 0 {
            return;
        }
        let rows = self.pending_rows;
        self.pending_rows = 0;

        let keys_arr = self.callsite_keys.finish();
        let dict_vals = self.callsites.as_string_array();
        let callsite_dict =
            DictionaryArray::<UInt16Type>::try_new(keys_arr, dict_vals).expect("valid callsite dict");

        let mut cols: Vec<ArrayRef> = Vec::with_capacity(7 + self.known_builders.len());
        cols.push(Arc::new(self.stamp.finish()));
        cols.push(Arc::new(self.subject.finish()));
        cols.push(Arc::new(self.parent.finish()));
        cols.push(Arc::new(self.kind.finish()));
        cols.push(Arc::new(callsite_dict));
        cols.push(Arc::new(self.level.finish()));
        for b in &mut self.known_builders {
            cols.push(b.finish());
        }
        let extra_col = match self.extra.take() {
            Some(mut b) => Arc::new(b.finish()),
            None => new_null_array(&self.extra_type, rows),
        };
        cols.push(extra_col);

        let batch = RecordBatch::try_new(self.schema.clone(), cols).expect("schema matches builders");
        self.total_rows += rows;
        self.total_batches += 1;
        (self.on_batch)(batch);
    }
}

impl<F: FnMut(RecordBatch)> Processor<CompactEvent> for ArrowProcessor<F> {
    #[inline]
    fn on_slice(&mut self, slice: &[CompactEvent]) {
        for ev in slice {
            self.ingest_one(ev);
        }
    }
}
