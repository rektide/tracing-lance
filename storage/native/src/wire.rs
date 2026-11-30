use crate::{CaptureId, Occurrence, Result, SpanKey, integrity, invalid};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Decimal128Array, Float64Array, Int64Array, LargeBinaryArray, ListArray, RecordBatch, StringArray, StructArray,
    UInt32Array, UInt64Array,
};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType as T, Field, FieldRef, Fields, Schema, SchemaRef};
use lance_arrow::json::{JsonArray, json_field};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::HashSet, num::NonZeroU64, sync::Arc};

pub const MAX_FIELDS: usize = 16;
pub const MAX_FIELD_NAME: usize = 128;
pub const MAX_TEXT: usize = 1024;
pub const MAX_BYTES: usize = 256;
pub const MAX_PAYLOAD: usize = 64 * 1024;

#[derive(Clone, Debug, Default)]
pub struct Observation {
    pub captured_us: u64,
    pub kind: String,
    pub level: Option<String>,
    pub target: Option<String>,
    pub name: Option<String>,
    pub module_path: Option<String>,
    pub file: Option<String>,
    pub line: Option<u32>,
    pub span_id: Option<NonZeroU64>,
    pub parent_id: Option<NonZeroU64>,
    pub related: Option<SpanKey>,
    pub thread_id: Option<NonZeroU64>,
    pub fields: Vec<FieldItem>,
}

#[derive(Clone, Debug)]
pub struct FieldItem {
    pub name: String,
    pub slot: String,
    pub value: FieldValue,
}

#[derive(Clone, Debug)]
pub enum FieldValue {
    Text(String),
    Bool(bool),
    I64(i64),
    U64(u64),
    F64(f64),
    Bytes(Vec<u8>),
    I128(i128),
    U128(u128),
    Decimal128(i128, u8, i8),
    Omitted(String),
}

impl FieldValue {
    pub fn stock_slot(&self) -> &str {
        match self {
            Self::Text(_) => "text",
            Self::Bool(_) => "bool",
            Self::I64(_) => "i64",
            Self::U64(_) => "u64",
            Self::F64(_) => "f64",
            Self::Bytes(_) => "bytes",
            Self::I128(_) => "i128",
            Self::U128(_) => "u128",
            Self::Decimal128(..) => "decimal128",
            Self::Omitted(_) => "omitted",
        }
    }

    pub fn data_type(&self) -> T {
        match self {
            Self::Text(_) | Self::I128(_) | Self::U128(_) | Self::Omitted(_) => T::Utf8,
            Self::Bool(_) => T::Boolean,
            Self::I64(_) => T::Int64,
            Self::U64(_) => T::UInt64,
            Self::F64(_) => T::Float64,
            Self::Bytes(_) => T::Binary,
            Self::Decimal128(_, p, s) => T::Decimal128(*p, *s),
        }
    }

    pub fn within_bounds(&self) -> bool {
        match self {
            Self::Text(s) | Self::Omitted(s) => s.len() <= MAX_TEXT,
            Self::Bytes(v) => v.len() <= MAX_BYTES,
            _ => true,
        }
    }
}

const STOCK: [(&str, T); 9] = [
    ("text", T::Utf8),
    ("bool", T::Boolean),
    ("i64", T::Int64),
    ("u64", T::UInt64),
    ("f64", T::Float64),
    ("bytes", T::Binary),
    ("i128", T::Utf8),
    ("u128", T::Utf8),
    ("omitted", T::Utf8),
];

/// The field codec is selected once, when the source is created.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FieldLayout {
    ListStruct(Fields),
    TaggedJsonb,
}

impl FieldLayout {
    pub fn slots(&self) -> impl Iterator<Item = (&str, &T)> {
        let (native, tagged) = match self {
            Self::ListStruct(children) => (Some(children.iter().skip(1)), None),
            Self::TaggedJsonb => (None, Some(STOCK.iter())),
        };
        native
            .into_iter()
            .flatten()
            .map(|f| (f.name().as_str(), f.data_type()))
            .chain(tagged.into_iter().flatten().map(|(name, ty)| (*name, ty)))
    }

    pub fn slot_type(&self, name: &str) -> Option<&T> {
        self.slots().find_map(|(slot, ty)| (slot == name).then_some(ty))
    }

    pub fn require_slot(&self, name: &str, expected: &T) -> Result<()> {
        let actual = self.slot_type(name);
        if actual == Some(expected) {
            Ok(())
        } else {
            Err(invalid(format!("fields.{name}: expected {expected:?}, found {actual:?}")))
        }
    }

    pub fn accepts(&self, slot: &str, value: &FieldValue) -> bool {
        self.matches_slot_type(slot, value)
            && match value {
                FieldValue::Decimal128(n, p, _) => 10_u128.checked_pow(u32::from(*p)).is_some_and(|limit| n.unsigned_abs() < limit),
                _ => true,
            }
    }

    /// Check slot/type compatibility without testing the decimal coefficient's precision.
    pub fn matches_slot_type(&self, slot: &str, value: &FieldValue) -> bool {
        let correct_tag = match (slot, value) {
            ("i128", FieldValue::I128(_)) | ("u128", FieldValue::U128(_)) | ("omitted", FieldValue::Omitted(_)) => true,
            ("i128" | "u128" | "omitted", _) | (_, FieldValue::I128(_) | FieldValue::U128(_) | FieldValue::Omitted(_)) => false,
            _ => true,
        };
        correct_tag && self.slot_type(slot) == Some(&value.data_type())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableLayout(FieldLayout);

impl Default for TableLayout {
    fn default() -> Self {
        Self::list_struct([]).expect("stock layout")
    }
}

const CORE: [(&str, T, bool); 15] = [
    ("capture_id", T::Utf8, false),
    ("producer_seq", T::UInt64, false),
    ("captured_us", T::UInt64, false),
    ("kind", T::Utf8, false),
    ("level", T::Utf8, true),
    ("target", T::Utf8, true),
    ("name", T::Utf8, true),
    ("module_path", T::Utf8, true),
    ("file", T::Utf8, true),
    ("line", T::UInt32, true),
    ("span_id", T::UInt64, true),
    ("parent_id", T::UInt64, true),
    ("related_capture_id", T::Utf8, true),
    ("related_span_id", T::UInt64, true),
    ("thread_id", T::UInt64, true),
];
const FIELDS: usize = CORE.len();

impl TableLayout {
    /// The stock slots plus any custom typed slots.
    pub fn list_struct(custom: impl IntoIterator<Item = Field>) -> Result<Self> {
        Self::list_struct_slots(STOCK.into_iter().map(|(name, ty)| Field::new(name, ty, true)).chain(custom))
    }

    /// Exactly the given nullable value slots, in order, after the required `name`.
    /// No stock slots (including `omitted`) are added implicitly.
    pub fn list_struct_slots(slots: impl IntoIterator<Item = Field>) -> Result<Self> {
        let mut children = vec![Field::new("name", T::Utf8, false)];
        for f in slots {
            if children.len() == 32 {
                return Err(invalid("more than 32 field-layout children"));
            }
            children.push(f);
        }
        let children = Fields::from(children);
        Self::validate_children(&children)?;
        Ok(Self(FieldLayout::ListStruct(children)))
    }

    pub fn tagged_jsonb() -> Self {
        Self(FieldLayout::TaggedJsonb)
    }

    pub fn fields(&self) -> &FieldLayout {
        &self.0
    }

    pub(crate) fn codec(&self) -> &'static str {
        match self.0 {
            FieldLayout::ListStruct(_) => "list-struct/1",
            FieldLayout::TaggedJsonb => "tagged-jsonb/1",
        }
    }

    pub fn schema(&self) -> Schema {
        let mut fields: Vec<Field> = CORE.into_iter().map(|(name, ty, nullable)| Field::new(name, ty, nullable)).collect();
        fields.push(self.fields_column());
        Schema::new(fields)
    }

    fn fields_column(&self) -> Field {
        match &self.0 {
            FieldLayout::ListStruct(children) => Field::new_list("fields", Field::new("item", T::Struct(children.clone()), false), false),
            FieldLayout::TaggedJsonb => json_field("fields", false),
        }
    }

    fn validate_children(children: &Fields) -> Result<()> {
        if !(2..=32).contains(&children.len()) || *children[0] != Field::new("name", T::Utf8, false) {
            return Err(invalid("fields.item.name or child count"));
        }
        let mut names = HashSet::new();
        for child in children {
            let name = child.name();
            if !names.insert(name) || name.is_empty() || name.len() > MAX_FIELD_NAME || !child.metadata().is_empty() {
                return Err(invalid("duplicate or invalid field-layout child"));
            }
            if name == "name" {
                continue;
            }
            let ty = child.data_type();
            if STOCK.iter().any(|(stock, stock_ty)| stock == name && stock_ty != ty) {
                return Err(invalid(format!("incompatible fields.{name}")));
            }
            if !child.is_nullable()
                || !match ty {
                    T::Utf8 | T::Boolean | T::Int64 | T::UInt64 | T::Float64 | T::Binary => true,
                    T::Decimal128(p, s) => (1..=38).contains(p) && *s <= *p as i8 && *s >= -38,
                    _ => false,
                }
            {
                return Err(invalid(format!("unsupported fields.{name}: {ty:?}")));
            }
        }
        Ok(())
    }

    pub fn bind(schema: &Schema) -> Result<Self> {
        if schema.fields.len() != FIELDS + 1 {
            return Err(invalid("trace column count"));
        }
        for (f, (name, ty, nullable)) in schema.fields.iter().zip(CORE) {
            if **f != Field::new(name, ty, nullable) {
                return Err(invalid(format!("incompatible {name}")));
            }
        }
        let f = schema.field(FIELDS);
        if f.name() != "fields" || f.is_nullable() {
            return Err(invalid("incompatible fields column"));
        }
        if *f == json_field("fields", false) {
            return Ok(Self::tagged_jsonb());
        }
        match f.data_type() {
            T::List(item) if item.name() == "item" && !item.is_nullable() && item.metadata().is_empty() && f.metadata().is_empty() => {
                if let T::Struct(children) = item.data_type() {
                    Self::validate_children(children)?;
                    return Ok(Self(FieldLayout::ListStruct(children.clone())));
                }
            }
            _ => {}
        }
        Err(invalid("unknown fields encoding"))
    }

    pub fn validate_payload(&self, row: &Observation) -> Result<usize> {
        if row.kind.is_empty()
            || row.kind.len() > 128
            || row.fields.len() > MAX_FIELDS
            || [&row.level, &row.target, &row.name, &row.module_path, &row.file]
                .into_iter()
                .zip([16, 256, 512, MAX_TEXT, MAX_TEXT])
                .any(|(s, max)| s.as_ref().is_some_and(|s| s.len() > max))
            || row
                .fields
                .iter()
                .any(|f| f.name.len() > MAX_FIELD_NAME || !f.value.within_bounds() || !self.0.accepts(&f.slot, &f.value))
        {
            return Err(invalid("observation value or bounds"));
        }
        let mut bytes = row_bytes(
            Occurrence {
                capture_id: CaptureId(uuid::Uuid::nil()),
                producer_seq: NonZeroU64::MIN,
            },
            row,
        )
        .len();
        if matches!(self.0, FieldLayout::TaggedJsonb) {
            let doc = tagged_json(row);
            let jsonb = JsonArray::try_from_iter([Some(doc.as_str())])?.into_inner();
            bytes += jsonb.value(0).len();
        }
        if bytes > MAX_PAYLOAD {
            return Err(invalid("observation exceeds 64 KiB"));
        }
        Ok(bytes)
    }

    pub fn encode(&self, schema: SchemaRef, run: CaptureId, first: NonZeroU64, rows: &[Observation]) -> Result<RecordBatch> {
        if !schema.fields.get(FIELDS).is_some_and(|field| **field == self.fields_column()) {
            return Err(invalid("fields array schema"));
        }
        // Avoid encoding an unknown slot as an all-null item, or coercing a
        // mismatched logical tag through a shared physical representation.
        if rows.iter().flat_map(|row| &row.fields).any(|f| !self.0.accepts(&f.slot, &f.value)) {
            return Err(invalid("observation field slot"));
        }
        let seq = (0..rows.len())
            .map(|offset| first.get().checked_add(offset as u64).ok_or_else(|| invalid("sequence overflow")))
            .collect::<Result<Vec<_>>>()?;
        let id = run.to_string();
        macro_rules! strings {
            ($f:ident) => {
                Arc::new(StringArray::from_iter(rows.iter().map(|r| r.$f.as_deref())))
            };
        }
        macro_rules! nums {
            ($ty:ident, $map:expr) => {
                Arc::new($ty::from_iter(rows.iter().map($map)))
            };
        }
        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from_iter_values(rows.iter().map(|_| &id))),
            Arc::new(UInt64Array::from(seq)),
            Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.captured_us))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| &r.kind))),
            strings!(level),
            strings!(target),
            strings!(name),
            strings!(module_path),
            strings!(file),
            nums!(UInt32Array, |r| r.line),
            nums!(UInt64Array, |r| r.span_id.map(NonZeroU64::get)),
            nums!(UInt64Array, |r| r.parent_id.map(NonZeroU64::get)),
            Arc::new(StringArray::from_iter(rows.iter().map(|r| r.related.map(|s| s.capture_id.to_string())))),
            nums!(UInt64Array, |r| r.related.map(|s| s.span_id.get())),
            nums!(UInt64Array, |r| r.thread_id.map(NonZeroU64::get)),
            match &self.0 {
                FieldLayout::TaggedJsonb => Arc::new(JsonArray::try_from_iter(rows.iter().map(|r| Some(tagged_json(r))))?.into_inner()),
                FieldLayout::ListStruct(children) => {
                    let T::List(item) = schema.field(FIELDS).data_type() else {
                        return Err(invalid("fields array schema"));
                    };
                    encode_list(item, children, rows)?
                }
            },
        ];
        Ok(RecordBatch::try_new(schema, columns)?)
    }

    pub fn decode(&self, batch: &RecordBatch) -> Result<Vec<(Occurrence, Observation)>> {
        let schema = batch.schema();
        // Lance scans may expose JSON as the arrow.json text extension.
        let layout = if self.0 == FieldLayout::TaggedJsonb
            && schema.fields.len() == FIELDS + 1
            && schema.field(FIELDS).name() == "fields"
            && !schema.field(FIELDS).is_nullable()
            && schema.field(FIELDS).metadata().get("ARROW:extension:name").is_some_and(|s| s == "arrow.json")
            && matches!(schema.field(FIELDS).data_type(), T::Utf8 | T::LargeUtf8 | T::Utf8View)
        {
            let mut fields = schema.fields.to_vec();
            fields[FIELDS] = Arc::new(json_field("fields", false));
            Self::bind(&Schema::new(fields))?
        } else {
            Self::bind(&schema)?
        };
        if &layout != self {
            return Err(integrity("observation field layout changed"));
        }
        macro_rules! col {
            ($i:literal, $array:ty) => {
                down::<$array>(batch.column($i).as_ref())?
            };
        }
        let capture = col!(0, StringArray);
        let seq = col!(1, UInt64Array);
        let time = col!(2, UInt64Array);
        let kind = col!(3, StringArray);
        let texts = [
            col!(4, StringArray),
            col!(5, StringArray),
            col!(6, StringArray),
            col!(7, StringArray),
            col!(8, StringArray),
        ];
        let line = col!(9, UInt32Array);
        let span = col!(10, UInt64Array);
        let parent = col!(11, UInt64Array);
        let related_run = col!(12, StringArray);
        let related_span = col!(13, UInt64Array);
        let thread = col!(14, UInt64Array);
        (0..batch.num_rows())
            .map(|i| {
                if capture.is_null(i) || seq.is_null(i) || time.is_null(i) || kind.is_null(i) || batch.column(FIELDS).is_null(i) {
                    return Err(integrity("null required column"));
                }
                let capture_id = canonical_run(capture.value(i))?;
                let get_text = |index: usize| (!texts[index].is_null(i)).then(|| texts[index].value(i).to_owned());
                let key = |array: &UInt64Array| (!array.is_null(i)).then(|| positive(array.value(i))).transpose();
                let related = match (related_run.is_null(i), key(related_span)?) {
                    (true, None) => None,
                    (false, Some(span_id)) => Some(SpanKey {
                        capture_id: canonical_run(related_run.value(i))?,
                        span_id,
                    }),
                    _ => return Err(integrity("partial related endpoint")),
                };
                let fields = match &self.0 {
                    FieldLayout::ListStruct(children) => decode_list(down::<ListArray>(batch.column(FIELDS).as_ref())?, children, i)?,
                    FieldLayout::TaggedJsonb => {
                        let a = batch.column(FIELDS).as_ref();
                        let decoded;
                        let doc = match a.data_type() {
                            T::LargeBinary => {
                                let bytes = down::<LargeBinaryArray>(a)?.value(i);
                                if bytes.len() > MAX_PAYLOAD {
                                    return Err(integrity("invalid JSONB size"));
                                }
                                decoded = serde_json::to_string(&lance_jsonb::RawJsonb::new(bytes)).map_err(|_| integrity("invalid JSONB"))?;
                                decoded.as_str()
                            }
                            T::Utf8 => down::<StringArray>(a)?.value(i),
                            T::LargeUtf8 => down::<arrow_array::LargeStringArray>(a)?.value(i),
                            T::Utf8View => down::<arrow_array::StringViewArray>(a)?.value(i),
                            _ => return Err(integrity("incompatible JSON array")),
                        };
                        decode_tagged(doc)?
                    }
                };
                let row = Observation {
                    captured_us: time.value(i),
                    kind: kind.value(i).to_owned(),
                    level: get_text(0),
                    target: get_text(1),
                    name: get_text(2),
                    module_path: get_text(3),
                    file: get_text(4),
                    line: (!line.is_null(i)).then(|| line.value(i)),
                    span_id: key(span)?,
                    parent_id: key(parent)?,
                    related,
                    thread_id: key(thread)?,
                    fields,
                };
                self.validate_payload(&row).map_err(|_| integrity("invalid observation payload"))?;
                Ok((
                    Occurrence {
                        capture_id,
                        producer_seq: positive(seq.value(i))?,
                    },
                    row,
                ))
            })
            .collect()
    }
}

fn down<A: Array + 'static>(a: &dyn Array) -> Result<&A> {
    a.as_any().downcast_ref().ok_or_else(|| integrity("unexpected Arrow array"))
}

fn canonical_run(s: &str) -> Result<CaptureId> {
    let run: CaptureId = s.parse().map_err(|_| integrity("invalid capture UUID"))?;
    if run.to_string() != s || run.0.get_version_num() != 4 {
        return Err(integrity("noncanonical run UUID"));
    }
    Ok(run)
}

fn positive(seq: u64) -> Result<NonZeroU64> {
    NonZeroU64::new(seq).ok_or_else(|| integrity("zero sequence or span/thread key"))
}

fn encode_list(item: &FieldRef, children: &Fields, rows: &[Observation]) -> Result<ArrayRef> {
    let values: Vec<_> = rows.iter().flat_map(|r| &r.fields).collect();
    let mut columns: Vec<ArrayRef> = vec![Arc::new(StringArray::from_iter_values(values.iter().map(|f| &f.name)))];
    for child in children.iter().skip(1) {
        let cells = || values.iter().map(|field| (&field.slot == child.name()).then_some(&field.value));
        macro_rules! make {
            ($array:ident, $tag:ident) => {
                Arc::new($array::from_iter(cells().map(|v| match v {
                    Some(FieldValue::$tag(n)) => Some(*n),
                    _ => None,
                })))
            };
        }
        columns.push(match child.data_type() {
            T::Boolean => make!(BooleanArray, Bool),
            T::Int64 => make!(Int64Array, I64),
            T::UInt64 => make!(UInt64Array, U64),
            T::Float64 => make!(Float64Array, F64),
            T::Utf8 => Arc::new(StringArray::from_iter(cells().map(|v| match v {
                Some(FieldValue::Text(s) | FieldValue::Omitted(s)) => Some(std::borrow::Cow::Borrowed(s.as_str())),
                Some(FieldValue::I128(n)) => Some(std::borrow::Cow::Owned(n.to_string())),
                Some(FieldValue::U128(n)) => Some(std::borrow::Cow::Owned(n.to_string())),
                _ => None,
            }))),
            T::Binary => Arc::new(BinaryArray::from_iter(cells().map(|v| match v {
                Some(FieldValue::Bytes(b)) => Some(b.as_slice()),
                _ => None,
            }))),
            T::Decimal128(p, s) => Arc::new(
                Decimal128Array::from_iter(cells().map(|v| match v {
                    Some(FieldValue::Decimal128(n, ..)) => Some(*n),
                    _ => None,
                }))
                .with_precision_and_scale(*p, *s)?,
            ),
            _ => return Err(invalid("unsupported field layout")),
        });
    }
    let mut offsets = vec![0_i32];
    for row in rows {
        offsets.push(
            offsets
                .last()
                .unwrap()
                .checked_add(i32::try_from(row.fields.len()).map_err(|_| invalid("list length"))?)
                .ok_or_else(|| invalid("list offset"))?,
        );
    }
    let items = Arc::new(StructArray::try_new(children.clone(), columns, None)?);
    Ok(Arc::new(ListArray::try_new(
        item.clone(),
        OffsetBuffer::new(ScalarBuffer::from(offsets)),
        items,
        None,
    )?))
}

fn decode_list(array: &ListArray, children: &Fields, i: usize) -> Result<Vec<FieldItem>> {
    let value = array.value(i);
    let items = down::<StructArray>(value.as_ref())?;
    let names = down::<StringArray>(items.column(0).as_ref())?;
    if items.len() > MAX_FIELDS {
        return Err(integrity("too many field occurrences"));
    }
    (0..items.len())
        .map(|i| {
            if items.is_null(i) || names.is_null(i) {
                return Err(integrity("null field item/name"));
            }
            let mut present = children.iter().zip(items.columns()).skip(1).filter(|(_, array)| !array.is_null(i));
            let (field, array) = present.next().ok_or_else(|| integrity("no active field value slot"))?;
            if present.next().is_some() {
                return Err(integrity("multiple active field value slots"));
            }
            let a = array.as_ref();
            let slot = field.name();
            let bad = || integrity("invalid tagged field value");
            let value = match field.data_type() {
                T::Utf8 => {
                    let s = down::<StringArray>(a)?.value(i);
                    match slot.as_str() {
                        "i128" => FieldValue::I128(canonical_num(s)?),
                        "u128" => FieldValue::U128(canonical_num(s)?),
                        "omitted" => FieldValue::Omitted(s.to_owned()),
                        _ => FieldValue::Text(s.to_owned()),
                    }
                }
                T::Boolean => FieldValue::Bool(down::<BooleanArray>(a)?.value(i)),
                T::Int64 => FieldValue::I64(down::<Int64Array>(a)?.value(i)),
                T::UInt64 => FieldValue::U64(down::<UInt64Array>(a)?.value(i)),
                T::Float64 => FieldValue::F64(down::<Float64Array>(a)?.value(i)),
                T::Binary => FieldValue::Bytes(down::<BinaryArray>(a)?.value(i).to_vec()),
                T::Decimal128(p, s) => FieldValue::Decimal128(down::<Decimal128Array>(a)?.value(i), *p, *s),
                _ => return Err(bad()),
            };
            Ok(FieldItem {
                name: names.value(i).to_owned(),
                slot: slot.clone(),
                value,
            })
        })
        .collect()
}

fn canonical_num<T: std::str::FromStr + ToString>(s: &str) -> Result<T> {
    let n: T = s.parse().map_err(|_| integrity("invalid wide integer"))?;
    if n.to_string() != s {
        return Err(integrity("noncanonical wide integer"));
    }
    Ok(n)
}

fn tagged_json(row: &Observation) -> String {
    Value::Array(
        row.fields
            .iter()
            .map(|f| {
                let v = match &f.value {
                    FieldValue::Text(s) | FieldValue::Omitted(s) => json!(s),
                    FieldValue::Bool(v) => json!(v),
                    FieldValue::I64(v) => json!(v),
                    FieldValue::U64(v) => json!(v),
                    FieldValue::F64(v) if v.is_finite() && v.to_bits() != (-0.0_f64).to_bits() => json!(v),
                    FieldValue::F64(v) => json!(format!("{:016x}", v.to_bits())),
                    FieldValue::Bytes(v) => json!(hex::encode(v)),
                    FieldValue::I128(v) => json!(v.to_string()),
                    FieldValue::U128(v) => json!(v.to_string()),
                    FieldValue::Decimal128(..) => Value::Null, // layout rejects this before publication
                };
                json!([f.name, f.slot, v])
            })
            .collect(),
    )
    .to_string()
}

fn decode_tagged(doc: &str) -> Result<Vec<FieldItem>> {
    if doc.len() > 6 * MAX_PAYLOAD {
        return Err(integrity("oversized tagged fields"));
    }
    let items: Vec<(String, String, Value)> = serde_json::from_str(doc).map_err(|_| integrity("invalid tagged fields"))?;
    if items.len() > MAX_FIELDS {
        return Err(integrity("too many tagged fields"));
    }
    items
        .into_iter()
        .map(|(name, slot, v)| {
            let bad = || integrity("invalid tagged field value");
            let text = || v.as_str().ok_or_else(bad);
            let value = match slot.as_str() {
                "text" => FieldValue::Text(text()?.to_owned()),
                "omitted" => FieldValue::Omitted(text()?.to_owned()),
                "bool" => FieldValue::Bool(v.as_bool().ok_or_else(bad)?),
                "i64" => FieldValue::I64(v.as_i64().ok_or_else(bad)?),
                "u64" => FieldValue::U64(v.as_u64().ok_or_else(bad)?),
                "i128" => FieldValue::I128(canonical_num(text()?)?),
                "u128" => FieldValue::U128(canonical_num(text()?)?),
                "bytes" => {
                    let s = text()?;
                    let b = hex::decode(s).map_err(|_| bad())?;
                    if hex::encode(&b) != s {
                        return Err(bad());
                    }
                    FieldValue::Bytes(b)
                }
                "f64" => {
                    let n = if let Some(s) = v.as_str() {
                        let bits = u64::from_str_radix(s, 16).map_err(|_| bad())?;
                        let n = f64::from_bits(bits);
                        if format!("{bits:016x}") != s || (n.is_finite() && bits != (-0.0_f64).to_bits()) {
                            return Err(bad());
                        }
                        n
                    } else {
                        v.as_f64().ok_or_else(bad)?
                    };
                    FieldValue::F64(n)
                }
                _ => return Err(bad()),
            };
            Ok(FieldItem { name, slot, value })
        })
        .collect()
}

/// Canonical logical representation, independent of field codec and scan batch boundaries.
pub(crate) fn digest_rows(rows: &[(Occurrence, Observation)]) -> String {
    let mut hash = Sha256::new();
    hash.update(b"tracing-lance/logical-observations/2\0");
    for (key, row) in rows {
        let bytes = row_bytes(*key, row);
        hash.update((bytes.len() as u64).to_le_bytes());
        hash.update(bytes);
    }
    hex::encode(hash.finalize())
}

pub(crate) fn row_bytes(key: Occurrence, row: &Observation) -> Vec<u8> {
    let mut bytes = Vec::new();
    fn chunk(out: &mut Vec<u8>, bytes: &[u8]) {
        out.extend((bytes.len() as u64).to_le_bytes());
        out.extend(bytes);
    }
    macro_rules! opt {
        ($v:expr, $map:expr) => {
            if let Some(v) = $v {
                bytes.push(1);
                bytes.extend(($map)(v));
            } else {
                bytes.push(0);
            }
        };
    }
    bytes.extend(key.capture_id.0.as_bytes());
    bytes.extend(key.producer_seq.get().to_le_bytes());
    bytes.extend(row.captured_us.to_le_bytes());
    chunk(&mut bytes, row.kind.as_bytes());
    for text in [&row.level, &row.target, &row.name, &row.module_path, &row.file] {
        bytes.push(u8::from(text.is_some()));
        if let Some(s) = text {
            chunk(&mut bytes, s.as_bytes());
        }
    }
    opt!(row.line, u32::to_le_bytes);
    let token = |n: NonZeroU64| n.get().to_le_bytes();
    opt!(row.span_id, token);
    opt!(row.parent_id, token);
    bytes.push(u8::from(row.related.is_some()));
    if let Some(key) = row.related {
        bytes.extend(key.capture_id.0.as_bytes());
        bytes.extend(token(key.span_id));
    }
    opt!(row.thread_id, token);
    bytes.extend((row.fields.len() as u64).to_le_bytes());
    for field in &row.fields {
        chunk(&mut bytes, field.name.as_bytes());
        chunk(&mut bytes, field.slot.as_bytes());
        match &field.value {
            FieldValue::Text(v) | FieldValue::Omitted(v) => chunk(&mut bytes, v.as_bytes()),
            FieldValue::Bool(v) => bytes.push(u8::from(*v)),
            FieldValue::I64(v) => bytes.extend(v.to_le_bytes()),
            FieldValue::U64(v) => bytes.extend(v.to_le_bytes()),
            FieldValue::F64(v) => bytes.extend(v.to_bits().to_le_bytes()),
            FieldValue::Bytes(v) => chunk(&mut bytes, v),
            FieldValue::I128(v) => bytes.extend(v.to_le_bytes()),
            FieldValue::U128(v) => bytes.extend(v.to_le_bytes()),
            FieldValue::Decimal128(v, p, s) => {
                bytes.extend(v.to_le_bytes());
                bytes.extend([*p, *s as u8]);
            }
        }
    }
    bytes
}
