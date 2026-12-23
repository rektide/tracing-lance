//! Zero-copy Arrow `RecordBatch` processor decoding paired `rtrb<u8>` spill
//! slices directly into typed/dictionary columns via lazy `CallsitePlan`s.
//!
//! Works identically over BOTH `tracing::Metadata` and `DirectSite` via `SiteDescriptor`!

use crate::{
    event::{EventSlot, ScalarTag, SiteDescriptor, SpillTag, decode_spill_fields, stamp_thread_idx},
    pool::SpillProcessor,
};
use arrow_array::{
    ArrayRef, DictionaryArray, RecordBatch, StringArray,
    builder::{
        BooleanBuilder, Float64Builder, Int64Builder, StringDictionaryBuilder, UInt8Builder,
        UInt16Builder, UInt64Builder,
    },
    types::UInt16Type,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use std::{
    collections::HashMap,
    hash::{BuildHasherDefault, Hasher},
    sync::Arc,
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
    pub const fn bool(name: &'static str) -> Self {
        Self { name, ty: KnownType::Bool }
    }
    pub const fn dict_str(name: &'static str) -> Self {
        Self { name, ty: KnownType::DictStr }
    }
}

#[derive(Clone, Copy, Debug)]
enum FieldRoute {
    Known { col_idx: u16, ty: KnownType },
    Ignore,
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

pub struct ArrowSpillProcessor<F> {
    schema: SchemaRef,
    batch_size: usize,
    known_lookup: HashMap<&'static str, (u16, KnownType)>,
    callsites_by_name: HashMap<String, u16>,
    callsite_names: Vec<String>,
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

    pending_rows: usize,
    total_rows: usize,
    total_batches: usize,
    on_batch: F,
}

impl<F: FnMut(RecordBatch)> ArrowSpillProcessor<F> {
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

        let all_known_mask = if known_keys.len() == 64 {
            u64::MAX
        } else {
            (1_u64 << known_keys.len()) - 1
        };

        Self {
            schema: Arc::new(Schema::new(fields)),
            batch_size,
            known_lookup,
            callsites_by_name: HashMap::new(),
            callsite_names: Vec::new(),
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
            pending_rows: 0,
            total_rows: 0,
            total_batches: 0,
            on_batch,
        }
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
        let callsite_id = if let Some(&id) = self.callsites_by_name.get(&label) {
            id
        } else {
            let id = u16::try_from(self.callsite_names.len()).expect("u16 callsite cap");
            self.callsite_names.push(label.clone());
            self.callsites_by_name.insert(label, id);
            id
        };
        let mut routes = Vec::new();
        site.for_each_field(|idx, fname| {
            if idx >= routes.len() {
                routes.resize(idx + 1, FieldRoute::Ignore);
            }
            if let Some(&(col_idx, ty)) = self.known_lookup.get(fname) {
                routes[idx] = FieldRoute::Known { col_idx, ty };
            }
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

    #[inline]
    fn apply_scalar(
        known_builders: &mut [KnownBuilder],
        route: FieldRoute,
        tag: ScalarTag,
        bits: u64,
        written_mask: &mut u64,
    ) {
        if let FieldRoute::Known { col_idx, ty } = route {
            let bit = 1_u64 << col_idx;
            if *written_mask & bit != 0 {
                return;
            }
            match (ty, tag, &mut known_builders[usize::from(col_idx)]) {
                (KnownType::U64, ScalarTag::U64, KnownBuilder::U64(b)) => {
                    b.append_value(bits);
                    *written_mask |= bit;
                }
                (KnownType::I64, ScalarTag::I64, KnownBuilder::I64(b)) => {
                    b.append_value(bits as i64);
                    *written_mask |= bit;
                }
                (KnownType::F64, ScalarTag::F64, KnownBuilder::F64(b)) => {
                    b.append_value(f64::from_bits(bits));
                    *written_mask |= bit;
                }
                (KnownType::Bool, ScalarTag::Bool, KnownBuilder::Bool(b)) => {
                    b.append_value(bits != 0);
                    *written_mask |= bit;
                }
                _ => {}
            }
        }
    }

    pub fn flush(&mut self) {
        if self.pending_rows == 0 {
            return;
        }
        let rows = self.pending_rows;
        self.pending_rows = 0;

        let keys_arr = self.callsite_keys.finish();
        let dict_vals = Arc::new(StringArray::from_iter_values(
            self.callsite_names.iter().map(String::as_str),
        ));
        let callsite_dict =
            DictionaryArray::<UInt16Type>::try_new(keys_arr, dict_vals).expect("valid dict");

        let mut cols: Vec<ArrayRef> = Vec::with_capacity(7 + self.known_builders.len());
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

        let batch = RecordBatch::try_new(self.schema.clone(), cols).expect("valid batch");
        self.total_rows += rows;
        self.total_batches += 1;
        (self.on_batch)(batch);
    }
}

impl<S: SiteDescriptor, F: FnMut(RecordBatch)> SpillProcessor<S> for ArrowSpillProcessor<F> {
    fn on_batch(&mut self, events: &[EventSlot<S>], spill_bytes: &[u8]) {
        let mut spill_off = 0usize;
        for ev in events {
            let plan_idx = self.plan_idx_for(ev.site);
            let callsite_id = self.plans[plan_idx].callsite_id;
            let level = self.plans[plan_idx].level;

            self.timestamp.append_value(ev.timestamp);
            self.stamp.append_value(ev.stamp);
            self.related.append_value(ev.related);
            self.origin_thread
                .append_value(stamp_thread_idx(if ev.related != 0 { ev.related } else { ev.stamp }));
            self.kind.append_value(ev.kind as u8);
            self.callsite_keys.append_value(callsite_id);
            self.level.append_value(level);

            let mut written_mask = 0_u64;
            let routes = &self.plans[plan_idx].routes;

            if ev.count >= 1
                && let Some(&route) = routes.get(usize::from(ev.idx0))
            {
                Self::apply_scalar(
                    &mut self.known_builders,
                    route,
                    ev.tag0,
                    ev.v0,
                    &mut written_mask,
                );
            }
            if ev.count >= 2
                && let Some(&route) = routes.get(usize::from(ev.idx1))
            {
                Self::apply_scalar(
                    &mut self.known_builders,
                    route,
                    ev.tag1,
                    ev.v1,
                    &mut written_mask,
                );
            }

            let sb_len = usize::from(ev.spill_bytes);
            if sb_len > 0 {
                let slice = &spill_bytes[spill_off..spill_off + sb_len];
                spill_off += sb_len;
                decode_spill_fields(slice, |fidx, tag, val_bytes| {
                    if let Some(&FieldRoute::Known { col_idx, ty }) = routes.get(usize::from(fidx))
                    {
                        let bit = 1_u64 << col_idx;
                        if written_mask & bit != 0 {
                            return;
                        }
                        match (ty, tag, &mut self.known_builders[usize::from(col_idx)]) {
                            (KnownType::DictStr, SpillTag::Utf8, KnownBuilder::DictStr(b)) => {
                                if let Ok(s) = std::str::from_utf8(val_bytes) {
                                    b.append_value(s);
                                    written_mask |= bit;
                                }
                            }
                            (KnownType::U64, SpillTag::U64, KnownBuilder::U64(b))
                                if val_bytes.len() == 8 =>
                            {
                                b.append_value(u64::from_le_bytes(val_bytes.try_into().unwrap()));
                                written_mask |= bit;
                            }
                            (KnownType::Bool, SpillTag::Bool, KnownBuilder::Bool(b))
                                if val_bytes.len() == 8 =>
                            {
                                b.append_value(
                                    u64::from_le_bytes(val_bytes.try_into().unwrap()) != 0,
                                );
                                written_mask |= bit;
                            }
                            _ => {}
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

            self.pending_rows += 1;
            if self.pending_rows >= self.batch_size {
                self.flush();
            }
        }
        debug_assert_eq!(spill_off, spill_bytes.len());
    }

    fn on_flush(&mut self) {
        self.flush();
    }
}
