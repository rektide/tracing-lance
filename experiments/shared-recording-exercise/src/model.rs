//! Common producer-free verification model normalizing Row (`trace-arrow`) and
//! Column (`per-cpu-soa-pipeline`) Arrow `RecordBatch` outputs into a strictly
//! typed [`NormalizedObservation`] stream without forcing a shared internal
//! batch type or borrowing any producer-side dictionaries.

use arrow_array::{
    Array, BooleanArray, DictionaryArray, Float64Array, Int64Array, ListArray, RecordBatch,
    StringArray, StructArray, UInt8Array, UInt64Array, types::UInt16Type,
};
use arrow_schema::DataType;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fmt,
};
use trace_arrow::{ExtraValueTag, decode_extra_row};
use trace_event::Kind;

/// Lifecycle / observation kind matching `trace_event::Kind`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum NormalizedKind {
    Open,
    Record,
    Enter,
    Exit,
    Event,
    Close,
}

impl NormalizedKind {
    pub fn try_from_u8(v: u8) -> Result<Self, DecodeError> {
        match v {
            0 => Ok(Self::Open),
            1 => Ok(Self::Record),
            2 => Ok(Self::Enter),
            3 => Ok(Self::Exit),
            4 => Ok(Self::Event),
            5 => Ok(Self::Close),
            other => Err(DecodeError::UnknownKind(other)),
        }
    }

    pub fn from_u8(v: u8) -> Self {
        Self::try_from_u8(v).expect("unknown observation kind discriminant")
    }

    pub fn from_kind(k: Kind) -> Self {
        match k {
            Kind::Open => Self::Open,
            Kind::Record => Self::Record,
            Kind::Enter => Self::Enter,
            Kind::Exit => Self::Exit,
            Kind::Event => Self::Event,
            Kind::Close => Self::Close,
        }
    }
}

/// Strictly typed field value distinguishing unsigned, signed, float, bool, string, and bytes.
#[derive(Clone, Debug)]
pub enum TypedValue {
    U64(u64),
    I64(i64),
    F64(f64),
    Bool(bool),
    Str(String),
    Bytes(Vec<u8>),
}

impl PartialEq for TypedValue {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::U64(a), Self::U64(b)) => a == b,
            (Self::I64(a), Self::I64(b)) => a == b,
            (Self::F64(a), Self::F64(b)) => a.to_bits() == b.to_bits(),
            (Self::Bool(a), Self::Bool(b)) => a == b,
            (Self::Str(a), Self::Str(b)) => a == b,
            (Self::Bytes(a), Self::Bytes(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for TypedValue {}

/// Errors returned by producer-free independent Arrow `RecordBatch` decoders.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DecodeError {
    MissingColumn(&'static str),
    UnexpectedColumnType {
        column: &'static str,
        expected: &'static str,
        actual: String,
    },
    /// `extra.key_sym` is bare `UInt16` (or non-dictionary) instead of a self-contained
    /// `Dictionary(UInt16, Utf8)` traveling with the `RecordBatch`.
    MissingExtraDictionary {
        actual: String,
    },
    InvalidExtraValue {
        key: String,
        raw: String,
        tag: u8,
    },
    UnknownExtraTag(u8),
    UnknownKind(u8),
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingColumn(col) => write!(f, "missing required column `{col}`"),
            Self::UnexpectedColumnType {
                column,
                expected,
                actual,
            } => write!(
                f,
                "column `{column}` had type `{actual}`, expected `{expected}`"
            ),
            Self::MissingExtraDictionary { actual } => write!(
                f,
                "extra.key_sym is missing self-contained Dictionary(UInt16, Utf8) (got `{actual}`)"
            ),
            Self::InvalidExtraValue { key, raw, tag } => write!(
                f,
                "extra field `{key}` failed to parse `{raw}` for tag {tag}"
            ),
            Self::UnknownExtraTag(t) => write!(f, "unknown ExtraValueTag discriminant {t}"),
            Self::UnknownKind(k) => write!(f, "unknown observation kind discriminant {k}"),
        }
    }
}

impl std::error::Error for DecodeError {}

/// Decoded, schema-neutral observation produced from either assembly's Arrow batches.
///
/// Field occurrences are stored as an ordered `Vec<(String, TypedValue)>` so
/// repeated occurrences of the same field name are preserved verbatim rather
/// than silently collapsed by a map.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NormalizedObservation {
    pub kind: NormalizedKind,
    pub level: u8,
    pub target: String,
    pub name: String,
    pub stamp: u64,
    pub related: u64,
    pub fields: Vec<(String, TypedValue)>,
}

impl NormalizedObservation {
    /// Convenience lookup returning the last recorded value for `name`, if any.
    pub fn field(&self, name: &str) -> Option<&TypedValue> {
        self.fields
            .iter()
            .rev()
            .find_map(|(k, v)| (k == name).then_some(v))
    }

    /// Return all recorded values for `name` in exact occurrence order.
    pub fn fields_named(&self, name: &str) -> Vec<&TypedValue> {
        self.fields
            .iter()
            .filter_map(|(k, v)| (k == name).then_some(v))
            .collect()
    }

    /// Convenience projection collapsing occurrences into a `BTreeMap` (last wins).
    pub fn fields_map(&self) -> BTreeMap<String, TypedValue> {
        self.fields.iter().cloned().collect()
    }
}

/// Expected observation specification used by [`verify_completeness`].
#[derive(Clone, Debug)]
pub struct ExpectedObservation {
    /// Optional unique identity key field (e.g. `("seq", TypedValue::U64(42))`)
    /// used to match observations out of order across lanes/CPUs.
    pub match_key: Option<(String, TypedValue)>,
    pub kind: NormalizedKind,
    pub level: u8,
    pub fields: Vec<(String, TypedValue)>,
}

/// Expected parent/subject span link (`related`) for [`SymbolicExpected`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExpectedLink {
    /// Root observation: `related` MUST be `0`.
    None,
    /// Must reference the exact `stamp` of the `Open` observation bound to this symbolic ID.
    Span(&'static str),
}

/// Hardened expected observation specification with symbolic span identity,
/// exact parent/subject edge verification, optional `follows_from` edge,
/// and exact ordered/counted field occurrence checking.
#[derive(Clone, Debug)]
pub struct SymbolicExpected {
    /// Optional symbolic span identifier bound when `kind == NormalizedKind::Open`.
    pub sym_id: Option<&'static str>,
    pub kind: NormalizedKind,
    pub level: u8,
    /// Optional expected callsite name (e.g. `Some("request")`).
    pub name: Option<&'static str>,
    /// Optional unique identity field used to locate this observation out of order.
    pub match_key: Option<(String, TypedValue)>,
    /// Exact expected parent/subject span link (`related`).
    pub parent_or_subject: ExpectedLink,
    /// Optional symbolic span ID that this observation's `follows_from` field must equal.
    pub follows_from: Option<&'static str>,
    /// Exact expected field occurrences (multiplicity & per-key order preserved).
    pub fields: Vec<(String, TypedValue)>,
    /// When `true`, any observed field occurrence beyond `fields` (excluding
    /// `follows_from` when `self.follows_from.is_some()`) increments `unexpected_fields`.
    pub reject_unexpected_fields: bool,
}

/// Completeness and fidelity verdict over a normalized recording.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompletenessReport {
    pub expected_count: usize,
    pub observed_count: usize,
    pub missing_events: usize,
    pub duplicate_events: usize,
    pub broken_parent_links: usize,
    pub wrong_parent_links: usize,
    pub missing_fields: usize,
    pub unexpected_fields: usize,
    pub field_mismatches: usize,
    pub mismatch_details: Vec<String>,
    pub refused_or_dropped: u64,
    pub complete: bool,
}

fn split_callsite(label: &str) -> (String, String) {
    if let Some((target, name)) = label.rsplit_once("::") {
        (target.to_owned(), name.to_owned())
    } else {
        (String::new(), label.to_owned())
    }
}

fn parse_hex_bytes_list(raw: &str) -> Option<Vec<u8>> {
    let inner = raw.strip_prefix('[')?.strip_suffix(']')?.trim();
    if inner.is_empty() {
        return Some(Vec::new());
    }
    let mut out = Vec::new();
    for part in inner.split(',') {
        let hex = part.trim();
        out.push(u8::from_str_radix(hex, 16).ok()?);
    }
    Some(out)
}

fn decode_tagged_extra_value(
    key: &str,
    raw: &str,
    tag: ExtraValueTag,
) -> Result<TypedValue, DecodeError> {
    let err = || DecodeError::InvalidExtraValue {
        key: key.to_owned(),
        raw: raw.to_owned(),
        tag: tag as u8,
    };
    match tag {
        ExtraValueTag::U64 => raw.parse::<u64>().map(TypedValue::U64).map_err(|_| err()),
        ExtraValueTag::I64 => raw.parse::<i64>().map(TypedValue::I64).map_err(|_| err()),
        ExtraValueTag::F64 => raw.parse::<f64>().map(TypedValue::F64).map_err(|_| err()),
        ExtraValueTag::Bool => raw.parse::<bool>().map(TypedValue::Bool).map_err(|_| err()),
        ExtraValueTag::Utf8 => Ok(TypedValue::Str(raw.to_owned())),
        ExtraValueTag::Bytes => parse_hex_bytes_list(raw)
            .map(TypedValue::Bytes)
            .ok_or_else(err),
    }
}

/// Fallible, producer-free normalizer for Row (`trace-arrow::ArrowProcessor`)
/// Arrow `RecordBatch`es.
///
/// Requires NO `SymbolDict` or `ArrowProcessor`: decodes `extra` strictly from
/// each batch's self-contained `Dictionary(UInt16, Utf8)` + `ExtraValueTag`
/// via [`trace_arrow::decode_extra_row`]. Returns
/// [`DecodeError::MissingExtraDictionary`] if `extra.key_sym` is bare `UInt16`
/// (or non-dictionary).
pub fn try_normalize_row_batches(
    batches: &[RecordBatch],
) -> Result<Vec<NormalizedObservation>, DecodeError> {
    let mut out = Vec::new();
    for batch in batches {
        let schema = batch.schema();
        let stamps = batch
            .column_by_name("stamp")
            .ok_or(DecodeError::MissingColumn("stamp"))?
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| DecodeError::UnexpectedColumnType {
                column: "stamp",
                expected: "UInt64",
                actual: format!("{:?}", batch.column_by_name("stamp").unwrap().data_type()),
            })?;
        let relateds = batch
            .column_by_name("related")
            .ok_or(DecodeError::MissingColumn("related"))?
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| DecodeError::UnexpectedColumnType {
                column: "related",
                expected: "UInt64",
                actual: format!("{:?}", batch.column_by_name("related").unwrap().data_type()),
            })?;
        let kinds = batch
            .column_by_name("kind")
            .ok_or(DecodeError::MissingColumn("kind"))?
            .as_any()
            .downcast_ref::<UInt8Array>()
            .ok_or_else(|| DecodeError::UnexpectedColumnType {
                column: "kind",
                expected: "UInt8",
                actual: format!("{:?}", batch.column_by_name("kind").unwrap().data_type()),
            })?;
        let levels = batch
            .column_by_name("level")
            .ok_or(DecodeError::MissingColumn("level"))?
            .as_any()
            .downcast_ref::<UInt8Array>()
            .ok_or_else(|| DecodeError::UnexpectedColumnType {
                column: "level",
                expected: "UInt8",
                actual: format!("{:?}", batch.column_by_name("level").unwrap().data_type()),
            })?;
        let callsite_col = batch
            .column_by_name("callsite")
            .ok_or(DecodeError::MissingColumn("callsite"))?;
        let callsite_dict = callsite_col
            .as_any()
            .downcast_ref::<DictionaryArray<UInt16Type>>()
            .ok_or_else(|| DecodeError::UnexpectedColumnType {
                column: "callsite",
                expected: "Dictionary(UInt16, Utf8)",
                actual: format!("{:?}", callsite_col.data_type()),
            })?;
        let callsite_vals = callsite_dict
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DecodeError::UnexpectedColumnType {
                column: "callsite.values",
                expected: "Utf8",
                actual: format!("{:?}", callsite_dict.values().data_type()),
            })?;

        let extra_col = batch.column_by_name("extra");
        if let Some(extra) = extra_col {
            let list = extra
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| DecodeError::UnexpectedColumnType {
                    column: "extra",
                    expected: "List<Struct<key_sym: Dictionary(UInt16, Utf8), val: Utf8, tag: UInt8>>",
                    actual: format!("{:?}", extra.data_type()),
                })?;
            let structs = list
                .values()
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| DecodeError::UnexpectedColumnType {
                    column: "extra.item",
                    expected: "Struct<key_sym: Dictionary(UInt16, Utf8), val: Utf8, tag: UInt8>",
                    actual: format!("{:?}", list.values().data_type()),
                })?;
            if structs.num_columns() < 1 {
                return Err(DecodeError::UnexpectedColumnType {
                    column: "extra.item",
                    expected: "Struct with (key_sym, val, tag)",
                    actual: format!("{:?}", structs.data_type()),
                });
            }
            let key_col = structs.column(0);
            let valid_dict = matches!(
                key_col.data_type(),
                DataType::Dictionary(k, v) if **k == DataType::UInt16 && **v == DataType::Utf8
            ) && key_col
                .as_any()
                .downcast_ref::<DictionaryArray<UInt16Type>>()
                .and_then(|d| d.values().as_any().downcast_ref::<StringArray>())
                .is_some();
            if !valid_dict {
                return Err(DecodeError::MissingExtraDictionary {
                    actual: format!("{:?}", key_col.data_type()),
                });
            }
            if structs.num_columns() < 3 {
                return Err(DecodeError::UnexpectedColumnType {
                    column: "extra.item",
                    expected: "Struct with 3 fields (key_sym, val, tag)",
                    actual: format!("{:?}", structs.data_type()),
                });
            }
            if structs
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .is_none()
            {
                return Err(DecodeError::UnexpectedColumnType {
                    column: "extra.val",
                    expected: "Utf8",
                    actual: format!("{:?}", structs.column(1).data_type()),
                });
            }
            let tags = structs
                .column(2)
                .as_any()
                .downcast_ref::<UInt8Array>()
                .ok_or_else(|| DecodeError::UnexpectedColumnType {
                    column: "extra.tag",
                    expected: "UInt8",
                    actual: format!("{:?}", structs.column(2).data_type()),
                })?;
            for idx in 0..structs.len() {
                if !structs.is_null(idx) {
                    let raw_tag = tags.value(idx);
                    if ExtraValueTag::from_u8(raw_tag).is_none() {
                        return Err(DecodeError::UnknownExtraTag(raw_tag));
                    }
                }
            }
        }

        // Collect indices of promoted known-key columns (anything outside core envelope + extra).
        let promoted_cols: Vec<(usize, &str, &DataType)> = schema
            .fields()
            .iter()
            .enumerate()
            .filter_map(|(idx, f)| match f.name().as_str() {
                "timestamp" | "stamp" | "related" | "origin_thread" | "kind" | "callsite"
                | "level" | "extra" => None,
                name => Some((idx, name, f.data_type())),
            })
            .collect();

        for row in 0..batch.num_rows() {
            let cs_key = usize::from(callsite_dict.keys().value(row));
            let (target, name) = split_callsite(callsite_vals.value(cs_key));
            let mut fields = Vec::new();

            for &(col_idx, col_name, dtype) in &promoted_cols {
                let arr = batch.column(col_idx);
                if arr.is_null(row) {
                    continue;
                }
                let val = match dtype {
                    DataType::UInt64 => {
                        let a = arr.as_any().downcast_ref::<UInt64Array>().unwrap();
                        TypedValue::U64(a.value(row))
                    }
                    DataType::Int64 => {
                        let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
                        TypedValue::I64(a.value(row))
                    }
                    DataType::Float64 => {
                        let a = arr.as_any().downcast_ref::<Float64Array>().unwrap();
                        TypedValue::F64(a.value(row))
                    }
                    DataType::Boolean => {
                        let a = arr.as_any().downcast_ref::<BooleanArray>().unwrap();
                        TypedValue::Bool(a.value(row))
                    }
                    DataType::Utf8 => {
                        let a = arr.as_any().downcast_ref::<StringArray>().unwrap();
                        TypedValue::Str(a.value(row).to_owned())
                    }
                    DataType::Dictionary(k, v)
                        if **k == DataType::UInt16 && **v == DataType::Utf8 =>
                    {
                        let d = arr
                            .as_any()
                            .downcast_ref::<DictionaryArray<UInt16Type>>()
                            .unwrap();
                        let vals = d.values().as_any().downcast_ref::<StringArray>().unwrap();
                        let idx = usize::from(d.keys().value(row));
                        TypedValue::Str(vals.value(idx).to_owned())
                    }
                    other => {
                        return Err(DecodeError::UnexpectedColumnType {
                            column: "promoted",
                            expected: "UInt64|Int64|Float64|Boolean|Utf8|Dictionary(UInt16, Utf8)",
                            actual: format!("{col_name}: {other:?}"),
                        });
                    }
                };
                fields.push((col_name.to_owned(), val));
            }

            if let Some(extra) = extra_col {
                for (key_name, raw_val, tag) in decode_extra_row(extra, row) {
                    let typed = decode_tagged_extra_value(key_name, raw_val, tag)?;
                    fields.push((key_name.to_owned(), typed));
                }
            }

            out.push(NormalizedObservation {
                kind: NormalizedKind::try_from_u8(kinds.value(row))?,
                level: levels.value(row),
                target,
                name,
                stamp: stamps.value(row),
                related: relateds.value(row),
                fields,
            });
        }
    }
    Ok(out)
}

/// Normalize Arrow `RecordBatch`es produced by the Row assembly
/// (`trace-arrow::ArrowProcessor`) using ONLY the self-contained batches
/// (zero producer or `SymbolDict` references).
pub fn normalize_row_batches(batches: &[RecordBatch]) -> Vec<NormalizedObservation> {
    try_normalize_row_batches(batches).expect("valid self-contained row RecordBatches")
}

/// Normalize Arrow `RecordBatch`es produced by the Column assembly
/// (`per-cpu-soa-pipeline`) using ONLY the exported batches.
pub fn normalize_column_batches(batches: &[RecordBatch]) -> Vec<NormalizedObservation> {
    let mut out = Vec::new();
    for batch in batches {
        let stamps = batch
            .column_by_name("stamp")
            .expect("column batch has stamp")
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("stamp is UInt64");
        let relateds = batch
            .column_by_name("related")
            .expect("column batch has related")
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("related is UInt64");
        let kinds = batch
            .column_by_name("kind")
            .expect("column batch has kind")
            .as_any()
            .downcast_ref::<UInt8Array>()
            .expect("kind is UInt8");
        let levels = batch
            .column_by_name("level")
            .expect("column batch has level")
            .as_any()
            .downcast_ref::<UInt8Array>()
            .expect("level is UInt8");
        let callsite_dict = batch
            .column_by_name("callsite")
            .expect("column batch has callsite")
            .as_any()
            .downcast_ref::<DictionaryArray<UInt16Type>>()
            .expect("callsite is Dictionary<UInt16, Utf8>");
        let callsite_vals = callsite_dict
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("callsite dict values are Utf8");

        let status = batch
            .column_by_name("status")
            .expect("column batch has status")
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("status is UInt64");
        let latency_us = batch
            .column_by_name("latency_us")
            .expect("column batch has latency_us")
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("latency_us is UInt64");
        let ok = batch
            .column_by_name("ok")
            .expect("column batch has ok")
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("ok is Boolean");
        let route = batch
            .column_by_name("route")
            .expect("column batch has route")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("route is Utf8");
        let user = batch
            .column_by_name("user")
            .expect("column batch has user")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("user is Utf8");
        let extra = batch
            .column_by_name("extra")
            .expect("column batch has extra")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("extra is Utf8");

        for row in 0..batch.num_rows() {
            let cs_key = usize::from(callsite_dict.keys().value(row));
            let (target, name) = split_callsite(callsite_vals.value(cs_key));
            let mut fields = Vec::new();

            if !status.is_null(row) {
                fields.push(("status".to_owned(), TypedValue::U64(status.value(row))));
            }
            if !latency_us.is_null(row) {
                fields.push((
                    "latency_us".to_owned(),
                    TypedValue::U64(latency_us.value(row)),
                ));
            }
            if !ok.is_null(row) {
                fields.push(("ok".to_owned(), TypedValue::Bool(ok.value(row))));
            }
            if !route.is_null(row) {
                fields.push((
                    "route".to_owned(),
                    TypedValue::Str(route.value(row).to_owned()),
                ));
            }
            if !user.is_null(row) {
                fields.push((
                    "user".to_owned(),
                    TypedValue::Str(user.value(row).to_owned()),
                ));
            }
            if !extra.is_null(row) {
                parse_flat_json_object(extra.value(row), &mut fields);
            }

            out.push(NormalizedObservation {
                kind: NormalizedKind::from_u8(kinds.value(row)),
                level: levels.value(row),
                target,
                name,
                stamp: stamps.value(row),
                related: relateds.value(row),
                fields,
            });
        }
    }
    out
}

/// Minimal, zero-dependency, 100%-safe parser for `per-cpu-soa-pipeline`'s flat
/// JSON `extra` column (`{"k":val,...}`), preserving repeated key occurrences
/// in exact order and accurately unescaping `\uXXXX` control characters.
fn parse_flat_json_object(input: &str, out: &mut Vec<(String, TypedValue)>) {
    let bytes = input.as_bytes();
    let mut i = 0;

    let skip_ws = |idx: &mut usize| {
        while *idx < bytes.len() && bytes[*idx].is_ascii_whitespace() {
            *idx += 1;
        }
    };

    skip_ws(&mut i);
    if i >= bytes.len() || bytes[i] != b'{' {
        return;
    }
    i += 1;

    loop {
        skip_ws(&mut i);
        if i >= bytes.len() || bytes[i] == b'}' {
            break;
        }
        let Some(key) = parse_json_string(bytes, &mut i) else {
            break;
        };
        skip_ws(&mut i);
        if i >= bytes.len() || bytes[i] != b':' {
            break;
        }
        i += 1;
        skip_ws(&mut i);
        if i >= bytes.len() {
            break;
        }

        let val = match bytes[i] {
            b'"' => {
                let Some(s) = parse_json_string(bytes, &mut i) else {
                    break;
                };
                Some(TypedValue::Str(s))
            }
            b't' if input[i..].starts_with("true") => {
                i += 4;
                Some(TypedValue::Bool(true))
            }
            b'f' if input[i..].starts_with("false") => {
                i += 5;
                Some(TypedValue::Bool(false))
            }
            b'n' if input[i..].starts_with("null") => {
                i += 4;
                None
            }
            b'-' | b'0'..=b'9' => {
                let start = i;
                while i < bytes.len()
                    && !matches!(bytes[i], b',' | b'}' | b' ' | b'\t' | b'\r' | b'\n')
                {
                    i += 1;
                }
                let raw = &input[start..i];
                if raw.contains('.') || raw.contains('e') || raw.contains('E') {
                    raw.parse::<f64>().ok().map(TypedValue::F64)
                } else if raw.starts_with('-') {
                    raw.parse::<i64>().ok().map(TypedValue::I64)
                } else {
                    raw.parse::<u64>().ok().map(TypedValue::U64)
                }
            }
            _ => break,
        };

        if let Some(v) = val {
            out.push((key, v));
        }

        skip_ws(&mut i);
        if i < bytes.len() && bytes[i] == b',' {
            i += 1;
        } else {
            break;
        }
    }
}

fn parse_json_string(bytes: &[u8], i: &mut usize) -> Option<String> {
    if *i >= bytes.len() || bytes[*i] != b'"' {
        return None;
    }
    *i += 1;
    let mut out = String::new();
    while *i < bytes.len() {
        let b = bytes[*i];
        *i += 1;
        match b {
            b'"' => return Some(out),
            b'\\' => {
                if *i >= bytes.len() {
                    return None;
                }
                let esc = bytes[*i];
                *i += 1;
                match esc {
                    b'"' => out.push('"'),
                    b'\\' => out.push('\\'),
                    b'/' => out.push('/'),
                    b'b' => out.push('\u{0008}'),
                    b'f' => out.push('\u{000C}'),
                    b'n' => out.push('\n'),
                    b'r' => out.push('\r'),
                    b't' => out.push('\t'),
                    b'u' => {
                        if *i + 4 > bytes.len() {
                            return None;
                        }
                        let hex = std::str::from_utf8(&bytes[*i..*i + 4]).ok()?;
                        let code = u16::from_str_radix(hex, 16).ok()?;
                        *i += 4;
                        if (0xD800..=0xDBFF).contains(&code) {
                            if *i + 6 <= bytes.len()
                                && bytes[*i] == b'\\'
                                && bytes[*i + 1] == b'u'
                            {
                                let low_hex =
                                    std::str::from_utf8(&bytes[*i + 2..*i + 6]).ok()?;
                                let low = u16::from_str_radix(low_hex, 16).ok()?;
                                if (0xDC00..=0xDFFF).contains(&low) {
                                    *i += 6;
                                    let cp = 0x10000
                                        + (((u32::from(code) - 0xD800) << 10)
                                            | (u32::from(low) - 0xDC00));
                                    out.push(char::from_u32(cp)?);
                                    continue;
                                }
                            }
                            return None;
                        }
                        out.push(char::from_u32(u32::from(code))?);
                    }
                    other => out.push(other as char),
                }
            }
            other => {
                // Valid UTF-8 slice up to the next quote or backslash.
                let start = *i - 1;
                while *i < bytes.len() && bytes[*i] != b'"' && bytes[*i] != b'\\' {
                    *i += 1;
                }
                if let Ok(chunk) = std::str::from_utf8(&bytes[start..*i]) {
                    out.push_str(chunk);
                } else {
                    out.push(other as char);
                }
            }
        }
    }
    None
}

/// Count parent/subject references (`related != 0`) whose `Open` stamp is absent
/// from `observations`.
pub fn count_broken_parent_links(observations: &[NormalizedObservation]) -> usize {
    let open_stamps: HashSet<u64> = observations
        .iter()
        .filter(|o| o.kind == NormalizedKind::Open)
        .map(|o| o.stamp)
        .collect();
    observations
        .iter()
        .filter(|o| o.related != 0 && !open_stamps.contains(&o.related))
        .count()
}

/// Compare expected field occurrences against observed field occurrences,
/// preserving exact multiplicity and per-key order.
#[allow(clippy::too_many_arguments)]
fn check_field_occurrences(
    label: &str,
    expected_fields: &[(String, TypedValue)],
    observed_fields: &[(String, TypedValue)],
    reject_unexpected: bool,
    missing_fields: &mut usize,
    unexpected_fields: &mut usize,
    field_mismatches: &mut usize,
    mismatch_details: &mut Vec<String>,
) {
    let mut consumed = vec![false; observed_fields.len()];
    // Track per-key matched indices to verify repeated occurrences appear in expected order.
    let mut last_idx_for_key: HashMap<&str, usize> = HashMap::new();
    let mut unmatched_expected: Vec<usize> = Vec::new();

    // Pass 1: exact (key, value) match preferring monotonically increasing positions per key.
    for (exp_idx, (ek, ev)) in expected_fields.iter().enumerate() {
        let min_pos = last_idx_for_key.get(ek.as_str()).map_or(0, |&p| p + 1);
        let forward_match = (min_pos..observed_fields.len())
            .find(|&i| !consumed[i] && observed_fields[i].0 == *ek && observed_fields[i].1 == *ev);
        if let Some(pos) = forward_match {
            consumed[pos] = true;
            last_idx_for_key.insert(ek.as_str(), pos);
            continue;
        }
        // Check if an exact match exists earlier (out of order for repeated key).
        let earlier_match = (0..min_pos)
            .find(|&i| !consumed[i] && observed_fields[i].0 == *ek && observed_fields[i].1 == *ev);
        if let Some(pos) = earlier_match {
            consumed[pos] = true;
            *field_mismatches += 1;
            mismatch_details.push(format!(
                "{label} field `{ek}`: value {ev:?} appeared out of expected occurrence order"
            ));
            continue;
        }
        unmatched_expected.push(exp_idx);
    }

    // Pass 2: classify remaining expected fields as value/type mismatch vs missing occurrence.
    for exp_idx in unmatched_expected {
        let (ek, ev) = &expected_fields[exp_idx];
        let same_key = (0..observed_fields.len())
            .find(|&i| !consumed[i] && observed_fields[i].0 == *ek);
        if let Some(pos) = same_key {
            consumed[pos] = true;
            *field_mismatches += 1;
            mismatch_details.push(format!(
                "{label} field `{ek}`: expected {ev:?}, got {:?}",
                observed_fields[pos].1
            ));
        } else {
            *missing_fields += 1;
            mismatch_details.push(format!("{label} field `{ek}`: expected {ev:?}, missing"));
        }
    }

    // Pass 3: optionally flag unexpected extra field occurrences.
    if reject_unexpected {
        for (idx, (ok, ov)) in observed_fields.iter().enumerate() {
            if !consumed[idx] {
                *unexpected_fields += 1;
                mismatch_details.push(format!("{label}: unexpected field `{ok}` = {ov:?}"));
            }
        }
    }
}

/// Verify completeness, uniqueness, parent links, and strict typed field fidelity
/// of `observed` against an expected observation list.
pub fn verify_completeness(
    expected: &[ExpectedObservation],
    observed: &[NormalizedObservation],
    refused_or_dropped: u64,
) -> CompletenessReport {
    let expected_count = expected.len();
    let observed_count = observed.len();

    // 1. Check duplicate stamps (ignoring 0 if ever emitted).
    let mut seen_stamps: HashSet<u64> = HashSet::with_capacity(observed_count);
    let mut duplicate_events = 0usize;
    for obs in observed {
        if obs.stamp != 0 && !seen_stamps.insert(obs.stamp) {
            duplicate_events += 1;
        }
    }

    // 2. Check parent/subject span links.
    let broken_parent_links = count_broken_parent_links(observed);

    // 3. Match expected observations to observed observations.
    let mut missing_events = 0usize;
    let mut missing_fields = 0usize;
    let mut unexpected_fields = 0usize;
    let mut field_mismatches = 0usize;
    let mut mismatch_details = Vec::new();

    let all_have_keys = expected.iter().all(|e| e.match_key.is_some());
    if all_have_keys && !expected.is_empty() {
        // Group observed indices by match key value.
        let key_name = expected[0].match_key.as_ref().unwrap().0.as_str();
        let mut by_key: HashMap<String, Vec<usize>> = HashMap::with_capacity(observed_count);
        for (idx, obs) in observed.iter().enumerate() {
            if let Some(v) = obs.field(key_name) {
                by_key.entry(format!("{v:?}")).or_default().push(idx);
            }
        }

        let mut matched_obs = vec![false; observed_count];
        for exp in expected {
            let (kname, kval) = exp.match_key.as_ref().unwrap();
            let lookup = format!("{kval:?}");
            let candidate_idx = by_key
                .get(&lookup)
                .and_then(|v| v.iter().copied().find(|&idx| !matched_obs[idx]));

            let Some(obs_idx) = candidate_idx else {
                missing_events += 1;
                continue;
            };
            matched_obs[obs_idx] = true;
            let obs = &observed[obs_idx];
            let label = format!("{kname}={kval:?}");
            if obs.kind != exp.kind {
                field_mismatches += 1;
                mismatch_details.push(format!(
                    "{label}: kind mismatch (expected {:?}, got {:?})",
                    exp.kind, obs.kind
                ));
            }
            if obs.level != exp.level {
                field_mismatches += 1;
                mismatch_details.push(format!(
                    "{label}: level mismatch (expected {}, got {})",
                    exp.level, obs.level
                ));
            }
            check_field_occurrences(
                &label,
                &exp.fields,
                &obs.fields,
                false,
                &mut missing_fields,
                &mut unexpected_fields,
                &mut field_mismatches,
                &mut mismatch_details,
            );
        }
        // Any extra duplicate entries for the same match key count as duplicates.
        for indices in by_key.values() {
            if indices.len() > 1 {
                duplicate_events += indices.len() - 1;
            }
        }
    } else {
        // Positional matching when observations have no unique sequence key
        // (e.g., single-event fidelity probe or small ordered sequence).
        let common = expected_count.min(observed_count);
        missing_events = expected_count.saturating_sub(observed_count);
        for idx in 0..common {
            let exp = &expected[idx];
            let obs = &observed[idx];
            let label = format!("row {idx}");
            if obs.kind != exp.kind {
                field_mismatches += 1;
                mismatch_details.push(format!(
                    "{label}: kind mismatch (expected {:?}, got {:?})",
                    exp.kind, obs.kind
                ));
            }
            if obs.level != exp.level {
                field_mismatches += 1;
                mismatch_details.push(format!(
                    "{label}: level mismatch (expected {}, got {})",
                    exp.level, obs.level
                ));
            }
            check_field_occurrences(
                &label,
                &exp.fields,
                &obs.fields,
                false,
                &mut missing_fields,
                &mut unexpected_fields,
                &mut field_mismatches,
                &mut mismatch_details,
            );
        }
    }

    let complete = expected_count == observed_count
        && missing_events == 0
        && duplicate_events == 0
        && broken_parent_links == 0
        && missing_fields == 0
        && unexpected_fields == 0
        && field_mismatches == 0
        && refused_or_dropped == 0;

    CompletenessReport {
        expected_count,
        observed_count,
        missing_events,
        duplicate_events,
        broken_parent_links,
        wrong_parent_links: 0,
        missing_fields,
        unexpected_fields,
        field_mismatches,
        mismatch_details,
        refused_or_dropped,
        complete,
    }
}

fn score_candidate(
    exp: &SymbolicExpected,
    obs: &NormalizedObservation,
    sym_to_stamp: &HashMap<&'static str, u64>,
) -> Option<i32> {
    if obs.kind != exp.kind {
        return None;
    }
    let mut score = 1i32;

    if let Some((ref k, ref v)) = exp.match_key {
        if obs.fields.iter().any(|(ok, ov)| ok == k && ov == v) {
            score += 1000;
        } else if obs.fields.iter().any(|(ok, _)| ok == k) {
            score += 50;
        } else {
            return None;
        }
    }

    if let Some(exp_name) = exp.name {
        if obs.name == exp_name {
            score += 200;
        } else {
            score -= 50;
        }
    }

    if obs.level == exp.level {
        score += 100;
    } else {
        score -= 100;
    }

    if exp.follows_from.is_some() {
        let has_ff = obs.fields.iter().any(|(k, _)| k == "follows_from");
        if has_ff {
            score += 300;
        } else {
            return None;
        }
    } else if obs.fields.iter().any(|(k, _)| k == "follows_from") {
        score -= 300;
    }

    match exp.parent_or_subject {
        ExpectedLink::None => {
            if obs.related == 0 {
                score += 60;
            }
        }
        ExpectedLink::Span(sym) => {
            if let Some(&expected_stamp) = sym_to_stamp.get(sym)
                && obs.related == expected_stamp
            {
                score += 60;
            }
        }
    }

    // Score field overlap so multi-record sequences on the same span pair accurately
    // even when one field is omitted in a negative verifier proof.
    let mut used = vec![false; obs.fields.len()];
    for (ek, ev) in &exp.fields {
        if let Some(pos) = obs
            .fields
            .iter()
            .enumerate()
            .find_map(|(i, (ok, ov))| (!used[i] && ok == ek && ov == ev).then_some(i))
        {
            used[pos] = true;
            score += 20;
        } else if let Some(pos) = obs
            .fields
            .iter()
            .enumerate()
            .find_map(|(i, (ok, _))| (!used[i] && ok == ek).then_some(i))
        {
            used[pos] = true;
            score += 5;
        }
    }

    // Prefer exact field count match as a tiebreaker.
    let obs_non_ff = obs
        .fields
        .iter()
        .filter(|(k, _)| !(exp.follows_from.is_some() && k == "follows_from"))
        .count();
    if obs_non_ff == exp.fields.len() {
        score += 10;
    }

    Some(score)
}

/// Hardened order-independent symbolic completeness verifier (`toolkit-review0` §4).
///
/// 1. Binds `Open` spans to their symbolic IDs (`sym_id -> stamp`) independently
///    of arrival order.
/// 2. Matches all remaining expected observations independently of arrival order.
/// 3. Verifies EVERY observation's `related` stamp against the exact expected
///    symbolic span's stamp (catching both substituted parents AND cleared `0`
///    parents!).
/// 4. Verifies `follows_from` edges where specified.
/// 5. Rejects missing, duplicated/omitted, out-of-order, or unexpected field
///    occurrences.
pub fn verify_symbolic_completeness(
    expected: &[SymbolicExpected],
    observed: &[NormalizedObservation],
    refused_or_dropped: u64,
) -> CompletenessReport {
    let expected_count = expected.len();
    let observed_count = observed.len();

    let mut seen_stamps: HashSet<u64> = HashSet::with_capacity(observed_count);
    let mut duplicate_events = 0usize;
    for obs in observed {
        if obs.stamp != 0 && !seen_stamps.insert(obs.stamp) {
            duplicate_events += 1;
        }
    }

    let broken_parent_links = count_broken_parent_links(observed);
    let mut wrong_parent_links = 0usize;
    let mut missing_events = 0usize;
    let mut missing_fields = 0usize;
    let mut unexpected_fields = 0usize;
    let mut field_mismatches = 0usize;
    let mut mismatch_details = Vec::new();

    let mut matched_exp_to_obs: Vec<Option<usize>> = vec![None; expected_count];
    let mut matched_obs = vec![false; observed_count];
    let mut sym_to_stamp: HashMap<&'static str, u64> = HashMap::new();

    // Pass 1: match symbolic `Open` spans first to bind `sym_id -> stamp`.
    for (exp_idx, exp) in expected.iter().enumerate() {
        if exp.kind != NormalizedKind::Open || exp.sym_id.is_none() {
            continue;
        }
        let best = observed
            .iter()
            .enumerate()
            .filter(|&(obs_idx, _)| !matched_obs[obs_idx])
            .filter_map(|(obs_idx, obs)| {
                score_candidate(exp, obs, &sym_to_stamp).map(|s| (obs_idx, s))
            })
            .max_by(|(idx_a, score_a), (idx_b, score_b)| {
                score_a.cmp(score_b).then_with(|| idx_b.cmp(idx_a))
            });

        if let Some((obs_idx, _)) = best {
            matched_exp_to_obs[exp_idx] = Some(obs_idx);
            matched_obs[obs_idx] = true;
            if let Some(sym) = exp.sym_id {
                sym_to_stamp.insert(sym, observed[obs_idx].stamp);
            }
        } else {
            missing_events += 1;
            mismatch_details.push(format!(
                "missing symbolic Open span `{}`",
                exp.sym_id.unwrap_or("unnamed")
            ));
        }
    }

    // Pass 2: match remaining expected observations independently of arrival order.
    // Match rows with `match_key` or `follows_from` first, then the rest by highest score.
    let mut remaining_exp: Vec<usize> = (0..expected_count)
        .filter(|&i| {
            !(expected[i].kind == NormalizedKind::Open && expected[i].sym_id.is_some())
        })
        .collect();
    remaining_exp.sort_by_key(|&i| {
        let e = &expected[i];
        let prio = if e.match_key.is_some() {
            0
        } else if e.follows_from.is_some() {
            1
        } else if !e.fields.is_empty() {
            2
        } else {
            3
        };
        (prio, i)
    });

    for exp_idx in remaining_exp {
        let exp = &expected[exp_idx];
        let best = observed
            .iter()
            .enumerate()
            .filter(|&(obs_idx, _)| !matched_obs[obs_idx])
            .filter_map(|(obs_idx, obs)| {
                score_candidate(exp, obs, &sym_to_stamp).map(|s| (obs_idx, s))
            })
            .max_by(|(idx_a, score_a), (idx_b, score_b)| {
                score_a.cmp(score_b).then_with(|| idx_b.cmp(idx_a))
            });

        if let Some((obs_idx, _)) = best {
            matched_exp_to_obs[exp_idx] = Some(obs_idx);
            matched_obs[obs_idx] = true;
        } else {
            missing_events += 1;
            mismatch_details.push(format!(
                "missing expected {:?} (level={}, parent={:?}, follows_from={:?})",
                exp.kind, exp.level, exp.parent_or_subject, exp.follows_from
            ));
        }
    }

    // Pass 3: strict verification of every matched observation's links, edges, and fields.
    for (exp_idx, exp) in expected.iter().enumerate() {
        let Some(obs_idx) = matched_exp_to_obs[exp_idx] else {
            continue;
        };
        let obs = &observed[obs_idx];
        let label = exp
            .sym_id
            .map(|s| format!("sym:{s}({:?})", exp.kind))
            .unwrap_or_else(|| format!("exp[{exp_idx}]({:?})", exp.kind));

        if obs.kind != exp.kind {
            field_mismatches += 1;
            mismatch_details.push(format!(
                "{label}: kind mismatch (expected {:?}, got {:?})",
                exp.kind, obs.kind
            ));
        }
        if obs.level != exp.level {
            field_mismatches += 1;
            mismatch_details.push(format!(
                "{label}: level mismatch (expected {}, got {})",
                exp.level, obs.level
            ));
        }
        if let Some(exp_name) = exp.name
            && obs.name != exp_name
        {
            field_mismatches += 1;
            mismatch_details.push(format!(
                "{label}: callsite name mismatch (expected `{exp_name}`, got `{}`)",
                obs.name
            ));
        }

        // Exact parent / subject edge verification.
        match exp.parent_or_subject {
            ExpectedLink::None => {
                if obs.related != 0 {
                    wrong_parent_links += 1;
                    mismatch_details.push(format!(
                        "{label}: expected root (related=0), got related={}",
                        obs.related
                    ));
                }
            }
            ExpectedLink::Span(sym) => match sym_to_stamp.get(sym) {
                Some(&expected_stamp) => {
                    if obs.related != expected_stamp {
                        wrong_parent_links += 1;
                        mismatch_details.push(format!(
                            "{label}: wrong parent/subject link (expected `{sym}` stamp={expected_stamp}, got related={})",
                            obs.related
                        ));
                    }
                }
                None => {
                    wrong_parent_links += 1;
                    mismatch_details.push(format!(
                        "{label}: expected parent/subject `{sym}` was never observed"
                    ));
                }
            },
        }

        // Exact `follows_from` edge verification when expected.
        if let Some(target_sym) = exp.follows_from {
            let expected_target = sym_to_stamp.get(target_sym).copied();
            let got_ff = obs.field("follows_from");
            match (expected_target, got_ff) {
                (Some(exp_stamp), Some(TypedValue::U64(got_stamp))) if *got_stamp == exp_stamp => {}
                (Some(exp_stamp), Some(other)) => {
                    wrong_parent_links += 1;
                    field_mismatches += 1;
                    mismatch_details.push(format!(
                        "{label}: wrong follows_from edge (expected `{target_sym}` U64({exp_stamp}), got {other:?})"
                    ));
                }
                (Some(exp_stamp), None) => {
                    wrong_parent_links += 1;
                    missing_fields += 1;
                    mismatch_details.push(format!(
                        "{label}: missing follows_from edge to `{target_sym}` (stamp={exp_stamp})"
                    ));
                }
                (None, _) => {
                    wrong_parent_links += 1;
                    mismatch_details.push(format!(
                        "{label}: follows_from target `{target_sym}` was never observed"
                    ));
                }
            }
        }

        // Filter out the verified `follows_from` synthetic field if it wasn't explicitly listed in `exp.fields`.
        let exp_explicitly_checks_ff = exp.fields.iter().any(|(k, _)| k == "follows_from");
        let obs_fields_for_check: Vec<(String, TypedValue)> = if exp.follows_from.is_some()
            && !exp_explicitly_checks_ff
        {
            obs.fields
                .iter()
                .filter(|(k, _)| k != "follows_from")
                .cloned()
                .collect()
        } else {
            obs.fields.clone()
        };

        check_field_occurrences(
            &label,
            &exp.fields,
            &obs_fields_for_check,
            exp.reject_unexpected_fields,
            &mut missing_fields,
            &mut unexpected_fields,
            &mut field_mismatches,
            &mut mismatch_details,
        );
    }

    for (obs_idx, &was_matched) in matched_obs.iter().enumerate() {
        if !was_matched {
            let obs = &observed[obs_idx];
            mismatch_details.push(format!(
                "unexpected extra observation[{obs_idx}]: kind={:?} name=`{}` level={} related={}",
                obs.kind, obs.name, obs.level, obs.related
            ));
        }
    }

    let complete = expected_count == observed_count
        && missing_events == 0
        && duplicate_events == 0
        && broken_parent_links == 0
        && wrong_parent_links == 0
        && missing_fields == 0
        && unexpected_fields == 0
        && field_mismatches == 0
        && refused_or_dropped == 0;

    CompletenessReport {
        expected_count,
        observed_count,
        missing_events,
        duplicate_events,
        broken_parent_links,
        wrong_parent_links,
        missing_fields,
        unexpected_fields,
        field_mismatches,
        mismatch_details,
        refused_or_dropped,
        complete,
    }
}
