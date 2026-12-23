//! Out-of-process Arrow `RecordBatch` builder (`SidecarArrowSink`) consuming
//! validated [`DecodedShmEvent`]s + [`ShmSiteMeta`] resolved from `ShmSymbolTable`.
//!
//! Produces typed Arrow `RecordBatch`es with schema:
//! `(timestamp, stamp, related, kind, level, target, name, status, ok, route, extra)`.
//!
//! Zero per-row heap allocations: `FieldRoute` is a `Copy` 4-byte enum referencing
//! interned extra field names, and `scratch_extra` is reused across rows.

use crate::ring::{DecodedShmEvent, ShmSiteMeta};
use arrow_array::{
    ArrayRef, DictionaryArray, RecordBatch, StringArray,
    builder::{
        BooleanBuilder, StringBuilder, StringDictionaryBuilder, UInt8Builder, UInt16Builder,
        UInt64Builder,
    },
    new_null_array,
    types::UInt16Type,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use std::{collections::HashMap, fmt::Write as _, sync::Arc};
use trace_event::{ScalarTag, SpillTag, decode_spill_fields};

#[derive(Default, Debug)]
struct LocalDict {
    by_name: HashMap<String, u16>,
    names: Vec<String>,
}

impl LocalDict {
    fn intern(&mut self, s: &str) -> u16 {
        if let Some(&id) = self.by_name.get(s) {
            return id;
        }
        let id = u16::try_from(self.names.len()).expect("dictionary exceeded u16::MAX");
        self.names.push(s.to_owned());
        self.by_name.insert(s.to_owned(), id);
        id
    }

    #[inline]
    fn get(&self, id: u16) -> &str {
        &self.names[usize::from(id)]
    }

    fn as_string_array(&self) -> Arc<StringArray> {
        Arc::new(StringArray::from_iter_values(
            self.names.iter().map(String::as_str),
        ))
    }
}

#[derive(Clone, Copy, Debug)]
enum FieldRoute {
    Status,
    Ok,
    Route,
    Extra(u16),
}

struct SitePlan {
    target_key: u16,
    name_key: u16,
    routes: Box<[FieldRoute]>,
}

#[inline]
fn decode_scalar_tag(v: u8) -> ScalarTag {
    match v {
        1 => ScalarTag::U64,
        2 => ScalarTag::I64,
        3 => ScalarTag::F64,
        4 => ScalarTag::Bool,
        _ => ScalarTag::Empty,
    }
}

/// Typed Arrow `RecordBatch` sink for the out-of-process SHM sidecar.
pub struct SidecarArrowSink<F> {
    schema: SchemaRef,
    batch_size: usize,

    targets: LocalDict,
    names: LocalDict,
    extra_keys: LocalDict,
    plans: Vec<Option<SitePlan>>,

    timestamp: UInt64Builder,
    stamp: UInt64Builder,
    related: UInt64Builder,
    kind: UInt8Builder,
    level: UInt8Builder,
    target_keys: UInt16Builder,
    name_keys: UInt16Builder,
    status: UInt64Builder,
    ok: BooleanBuilder,
    route: StringDictionaryBuilder<UInt16Type>,
    extra: Option<StringBuilder>,

    scratch_extra: String,
    pending_rows: usize,
    total_rows: u64,
    total_batches: u64,
    on_batch: F,
}

impl<F: FnMut(RecordBatch)> SidecarArrowSink<F> {
    pub fn new(batch_size: usize, on_batch: F) -> Self {
        assert!(batch_size > 0, "batch_size must be > 0");
        let dict_type = DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8));
        let schema = Arc::new(Schema::new(vec![
            Field::new("timestamp", DataType::UInt64, false),
            Field::new("stamp", DataType::UInt64, false),
            Field::new("related", DataType::UInt64, false),
            Field::new("kind", DataType::UInt8, false),
            Field::new("level", DataType::UInt8, false),
            Field::new("target", dict_type.clone(), false),
            Field::new("name", dict_type.clone(), false),
            Field::new("status", DataType::UInt64, true),
            Field::new("ok", DataType::Boolean, true),
            Field::new("route", dict_type, true),
            Field::new("extra", DataType::Utf8, true),
        ]));

        Self {
            schema,
            batch_size,
            targets: LocalDict::default(),
            names: LocalDict::default(),
            extra_keys: LocalDict::default(),
            plans: Vec::new(),
            timestamp: UInt64Builder::with_capacity(batch_size),
            stamp: UInt64Builder::with_capacity(batch_size),
            related: UInt64Builder::with_capacity(batch_size),
            kind: UInt8Builder::with_capacity(batch_size),
            level: UInt8Builder::with_capacity(batch_size),
            target_keys: UInt16Builder::with_capacity(batch_size),
            name_keys: UInt16Builder::with_capacity(batch_size),
            status: UInt64Builder::with_capacity(batch_size),
            ok: BooleanBuilder::with_capacity(batch_size),
            route: StringDictionaryBuilder::with_capacity(batch_size, 64, 1024),
            extra: None,
            scratch_extra: String::with_capacity(128),
            pending_rows: 0,
            total_rows: 0,
            total_batches: 0,
            on_batch,
        }
    }

    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub fn total_rows(&self) -> u64 {
        self.total_rows
    }

    pub fn total_batches(&self) -> u64 {
        self.total_batches
    }

    #[cold]
    fn compile_plan(&mut self, meta: &ShmSiteMeta) -> SitePlan {
        let target_key = self.targets.intern(&meta.target);
        let name_key = self.names.intern(&meta.name);
        let routes = meta
            .field_names
            .iter()
            .map(|fname| match fname.as_str() {
                "status" => FieldRoute::Status,
                "ok" => FieldRoute::Ok,
                "route" => FieldRoute::Route,
                other => FieldRoute::Extra(self.extra_keys.intern(other)),
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();
        SitePlan {
            target_key,
            name_key,
            routes,
        }
    }

    #[inline]
    fn ensure_plan(&mut self, meta: &ShmSiteMeta) -> usize {
        let idx = meta.site_id as usize;
        if idx >= self.plans.len() {
            self.plans.resize_with(idx + 1, || None);
        }
        if self.plans[idx].is_none() {
            let plan = self.compile_plan(meta);
            self.plans[idx] = Some(plan);
        }
        idx
    }

    #[inline]
    fn write_extra_key_prefix(&mut self, route: FieldRoute) {
        if !self.scratch_extra.is_empty() {
            self.scratch_extra.push(';');
        }
        let key_name = match route {
            FieldRoute::Status => "status",
            FieldRoute::Ok => "ok",
            FieldRoute::Route => "route",
            FieldRoute::Extra(sym) => self.extra_keys.get(sym),
        };
        self.scratch_extra.push_str(key_name);
        self.scratch_extra.push('=');
    }

    #[cold]
    fn ensure_extra_builder(&mut self) -> &mut StringBuilder {
        let cap = self.batch_size;
        let pending = self.pending_rows;
        self.extra.get_or_insert_with(|| {
            let mut b = StringBuilder::with_capacity(cap, cap * 16);
            for _ in 0..pending {
                b.append_null();
            }
            b
        })
    }

    /// Ingest a single validated SHM event + spill slice + resolved callsite metadata.
    #[inline]
    pub fn push_event(&mut self, ev: &DecodedShmEvent, spill: &[u8], meta: &ShmSiteMeta) {
        let plan_idx = self.ensure_plan(meta);
        let (target_key, name_key) = {
            let p = self.plans[plan_idx].as_ref().unwrap();
            (p.target_key, p.name_key)
        };

        self.timestamp.append_value(ev.timestamp);
        self.stamp.append_value(ev.stamp);
        self.related.append_value(ev.related);
        self.kind.append_value(ev.kind);
        self.level.append_value(ev.level);
        self.target_keys.append_value(target_key);
        self.name_keys.append_value(name_key);

        let mut status_val: Option<u64> = None;
        let mut ok_val: Option<bool> = None;
        let mut route_written = false;
        self.scratch_extra.clear();

        if ev.count >= 1 {
            self.route_inline_scalar(
                plan_idx,
                ev.idx0,
                decode_scalar_tag(ev.tag0),
                ev.v0,
                &mut status_val,
                &mut ok_val,
            );
        }
        if ev.count >= 2 {
            self.route_inline_scalar(
                plan_idx,
                ev.idx1,
                decode_scalar_tag(ev.tag1),
                ev.v1,
                &mut status_val,
                &mut ok_val,
            );
        }

        if !spill.is_empty() {
            decode_spill_fields(spill, |fidx, tag, bytes| {
                let Some(&route) = self.plans[plan_idx]
                    .as_ref()
                    .and_then(|p| p.routes.get(usize::from(fidx)))
                else {
                    return;
                };
                match (route, tag) {
                    (FieldRoute::Route, SpillTag::Utf8) => {
                        if !route_written
                            && let Ok(s) = std::str::from_utf8(bytes)
                        {
                            self.route.append_value(s);
                            route_written = true;
                        }
                    }
                    (FieldRoute::Status, SpillTag::U64) if bytes.len() == 8 => {
                        if status_val.is_none() {
                            status_val = Some(u64::from_le_bytes(bytes.try_into().unwrap()));
                        }
                    }
                    (FieldRoute::Status, SpillTag::I64) if bytes.len() == 8 => {
                        let v = i64::from_le_bytes(bytes.try_into().unwrap());
                        if status_val.is_none() && v >= 0 {
                            status_val = Some(v as u64);
                        }
                    }
                    (FieldRoute::Ok, SpillTag::Bool) if bytes.len() == 8 => {
                        if ok_val.is_none() {
                            ok_val = Some(u64::from_le_bytes(bytes.try_into().unwrap()) != 0);
                        }
                    }
                    (route_other, tag) => {
                        self.write_extra_key_prefix(route_other);
                        match tag {
                            SpillTag::Utf8 => {
                                if let Ok(s) = std::str::from_utf8(bytes) {
                                    self.scratch_extra.push_str(s);
                                } else {
                                    self.scratch_extra
                                        .push_str(&String::from_utf8_lossy(bytes));
                                }
                            }
                            SpillTag::U64 if bytes.len() == 8 => {
                                let _ = write!(
                                    &mut self.scratch_extra,
                                    "{}",
                                    u64::from_le_bytes(bytes.try_into().unwrap())
                                );
                            }
                            SpillTag::I64 if bytes.len() == 8 => {
                                let _ = write!(
                                    &mut self.scratch_extra,
                                    "{}",
                                    i64::from_le_bytes(bytes.try_into().unwrap())
                                );
                            }
                            SpillTag::F64 if bytes.len() == 8 => {
                                let _ = write!(
                                    &mut self.scratch_extra,
                                    "{}",
                                    f64::from_le_bytes(bytes.try_into().unwrap())
                                );
                            }
                            SpillTag::Bool if bytes.len() == 8 => {
                                let _ = write!(
                                    &mut self.scratch_extra,
                                    "{}",
                                    u64::from_le_bytes(bytes.try_into().unwrap()) != 0
                                );
                            }
                            _ => {
                                let _ = write!(&mut self.scratch_extra, "{bytes:02x?}");
                            }
                        }
                    }
                }
            });
        }

        match status_val {
            Some(v) => self.status.append_value(v),
            None => self.status.append_null(),
        }
        match ok_val {
            Some(v) => self.ok.append_value(v),
            None => self.ok.append_null(),
        }
        if !route_written {
            self.route.append_null();
        }
        if !self.scratch_extra.is_empty() {
            let val = std::mem::take(&mut self.scratch_extra);
            self.ensure_extra_builder().append_value(&val);
            self.scratch_extra = val;
        } else if let Some(eb) = self.extra.as_mut() {
            eb.append_null();
        }

        self.pending_rows += 1;
        if self.pending_rows >= self.batch_size {
            self.flush();
        }
    }

    #[inline]
    fn route_inline_scalar(
        &mut self,
        plan_idx: usize,
        fidx: u8,
        tag: ScalarTag,
        bits: u64,
        status_val: &mut Option<u64>,
        ok_val: &mut Option<bool>,
    ) {
        if tag == ScalarTag::Empty {
            return;
        }
        let Some(&route) = self.plans[plan_idx]
            .as_ref()
            .and_then(|p| p.routes.get(usize::from(fidx)))
        else {
            return;
        };
        match (route, tag) {
            (FieldRoute::Status, ScalarTag::U64) => {
                if status_val.is_none() {
                    *status_val = Some(bits);
                }
            }
            (FieldRoute::Status, ScalarTag::I64) if (bits as i64) >= 0 => {
                if status_val.is_none() {
                    *status_val = Some(bits);
                }
            }
            (FieldRoute::Ok, ScalarTag::Bool) => {
                if ok_val.is_none() {
                    *ok_val = Some(bits != 0);
                }
            }
            (other, tag) => {
                self.write_extra_key_prefix(other);
                match tag {
                    ScalarTag::U64 => {
                        let _ = write!(&mut self.scratch_extra, "{bits}");
                    }
                    ScalarTag::I64 => {
                        let _ = write!(&mut self.scratch_extra, "{}", bits as i64);
                    }
                    ScalarTag::F64 => {
                        let _ = write!(&mut self.scratch_extra, "{}", f64::from_bits(bits));
                    }
                    ScalarTag::Bool => {
                        let _ = write!(&mut self.scratch_extra, "{}", bits != 0);
                    }
                    ScalarTag::Empty => {}
                }
            }
        }
    }

    /// Flush any pending rows into a typed Arrow [`RecordBatch`].
    pub fn flush(&mut self) {
        if self.pending_rows == 0 {
            return;
        }
        let rows = self.pending_rows;
        self.pending_rows = 0;

        let target_dict = DictionaryArray::<UInt16Type>::try_new(
            self.target_keys.finish(),
            self.targets.as_string_array(),
        )
        .expect("valid target dictionary");
        let name_dict = DictionaryArray::<UInt16Type>::try_new(
            self.name_keys.finish(),
            self.names.as_string_array(),
        )
        .expect("valid name dictionary");

        let extra_col: ArrayRef = match self.extra.take() {
            Some(mut b) => Arc::new(b.finish()),
            None => new_null_array(&DataType::Utf8, rows),
        };

        let cols: Vec<ArrayRef> = vec![
            Arc::new(self.timestamp.finish()),
            Arc::new(self.stamp.finish()),
            Arc::new(self.related.finish()),
            Arc::new(self.kind.finish()),
            Arc::new(self.level.finish()),
            Arc::new(target_dict),
            Arc::new(name_dict),
            Arc::new(self.status.finish()),
            Arc::new(self.ok.finish()),
            Arc::new(self.route.finish()),
            extra_col,
        ];

        let batch = RecordBatch::try_new(self.schema.clone(), cols).expect("valid RecordBatch");
        self.total_rows += rows as u64;
        self.total_batches += 1;
        (self.on_batch)(batch);
    }
}
