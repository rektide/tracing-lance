//! Producer-free symbolic verifier decoding self-contained Row (`trace-arrow`)
//! and Column (`per-cpu-soa-pipeline`) Arrow `RecordBatch`es with zero external
//! dictionaries or producer state.

use arrow_array::{
    Array, BooleanArray, DictionaryArray, Float64Array, Int64Array, ListArray, RecordBatch,
    StringArray, StructArray, UInt8Array, UInt64Array, types::UInt16Type,
};
use arrow_schema::DataType;
use std::{
    collections::{HashMap, HashSet},
    fmt,
};
use trace_arrow::{ExtraValueTag, decode_extra_row};

pub const LEVEL_INFO_U8: u8 = 2;
pub const LEVEL_ERROR_U8: u8 = 4;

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
}

/// Strictly typed field value preserving unsigned, signed, float, bool, string, and bytes.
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

/// Errors returned by producer-free Arrow `RecordBatch` decoders.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DecodeError {
    MissingColumn(&'static str),
    UnexpectedColumnType {
        column: &'static str,
        expected: &'static str,
        actual: String,
    },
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
                "extra.key_sym missing self-contained Dictionary(UInt16, Utf8) (got `{actual}`)"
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

/// Schema-neutral observation decoded purely from self-contained Arrow batches.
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
    pub fn field(&self, name: &str) -> Option<&TypedValue> {
        self.fields
            .iter()
            .rev()
            .find_map(|(k, v)| (k == name).then_some(v))
    }
}

/// Expected parent/subject span link (`related`) for [`SymbolicExpected`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExpectedLink {
    None,
    Span(&'static str),
}

/// Hardened symbolic expectation with exact parent/subject and `follows_from` edge checks.
#[derive(Clone, Debug)]
pub struct SymbolicExpected {
    pub sym_id: Option<&'static str>,
    pub kind: NormalizedKind,
    pub level: u8,
    pub name: Option<&'static str>,
    pub match_key: Option<(String, TypedValue)>,
    pub parent_or_subject: ExpectedLink,
    pub follows_from: Option<&'static str>,
    pub fields: Vec<(String, TypedValue)>,
    pub reject_unexpected_fields: bool,
}

/// Completeness and symbolic edge fidelity report.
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
        out.push(u8::from_str_radix(part.trim(), 16).ok()?);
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

/// Producer-free decoder for self-contained Row (`ArrowProcessor`) Arrow batches.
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
            if structs.num_columns() < 3 {
                return Err(DecodeError::UnexpectedColumnType {
                    column: "extra.item",
                    expected: "Struct with 3 fields (key_sym, val, tag)",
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

/// Convenience wrapper for panicking on invalid Row batches in tests.
pub fn normalize_row_batches(batches: &[RecordBatch]) -> Vec<NormalizedObservation> {
    try_normalize_row_batches(batches).expect("valid self-contained Row RecordBatches")
}

/// Producer-free decoder for Column (`per-cpu-soa-pipeline`) Arrow batches.
pub fn normalize_column_batches(batches: &[RecordBatch]) -> Vec<NormalizedObservation> {
    let mut out = Vec::new();
    for batch in batches {
        let stamps = batch
            .column_by_name("stamp")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let relateds = batch
            .column_by_name("related")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let kinds = batch
            .column_by_name("kind")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt8Array>()
            .unwrap();
        let levels = batch
            .column_by_name("level")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt8Array>()
            .unwrap();
        let callsite_dict = batch
            .column_by_name("callsite")
            .unwrap()
            .as_any()
            .downcast_ref::<DictionaryArray<UInt16Type>>()
            .unwrap();
        let callsite_vals = callsite_dict
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let status = batch
            .column_by_name("status")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let latency_us = batch
            .column_by_name("latency_us")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let ok = batch
            .column_by_name("ok")
            .unwrap()
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        let route = batch
            .column_by_name("route")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let user = batch
            .column_by_name("user")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let extra = batch
            .column_by_name("extra")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();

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
                fields.push(("route".to_owned(), TypedValue::Str(route.value(row).to_owned())));
            }
            if !user.is_null(row) {
                fields.push(("user".to_owned(), TypedValue::Str(user.value(row).to_owned())));
            }
            if !extra.is_null(row) {
                parse_flat_json_object(extra.value(row), &mut fields);
            }
            out.push(NormalizedObservation {
                kind: NormalizedKind::try_from_u8(kinds.value(row)).unwrap(),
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
            b'"' => parse_json_string(bytes, &mut i).map(TypedValue::Str),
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
                        out.push(char::from_u32(u32::from(code))?);
                    }
                    other => out.push(other as char),
                }
            }
            other => {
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
    let mut last_idx_for_key: HashMap<&str, usize> = HashMap::new();
    let mut unmatched_expected: Vec<usize> = Vec::new();

    for (exp_idx, (ek, ev)) in expected_fields.iter().enumerate() {
        let min_pos = last_idx_for_key.get(ek.as_str()).map_or(0, |&p| p + 1);
        let forward_match = (min_pos..observed_fields.len())
            .find(|&i| !consumed[i] && observed_fields[i].0 == *ek && observed_fields[i].1 == *ev);
        if let Some(pos) = forward_match {
            consumed[pos] = true;
            last_idx_for_key.insert(ek.as_str(), pos);
            continue;
        }
        let earlier_match = (0..min_pos)
            .find(|&i| !consumed[i] && observed_fields[i].0 == *ek && observed_fields[i].1 == *ev);
        if let Some(pos) = earlier_match {
            consumed[pos] = true;
            *field_mismatches += 1;
            mismatch_details.push(format!(
                "{label} field `{ek}`: value {ev:?} out of expected order"
            ));
            continue;
        }
        unmatched_expected.push(exp_idx);
    }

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

    if reject_unexpected {
        for (idx, (ok, ov)) in observed_fields.iter().enumerate() {
            if !consumed[idx] {
                *unexpected_fields += 1;
                mismatch_details.push(format!("{label}: unexpected field `{ok}` = {ov:?}"));
            }
        }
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
        if obs.fields.iter().any(|(k, _)| k == "follows_from") {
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

/// Hardened order-independent symbolic completeness verifier (`8/8` Exercise 5 &
/// `3/3` Epoch 2 `req_c`).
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

    // Pass 1: bind symbolic Open spans.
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

    // Pass 2: match remaining expectations.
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

    // Pass 3: strict link, follows_from, and field verification.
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
            mismatch_details.push(format!("{label}: kind mismatch"));
        }
        if obs.level != exp.level {
            field_mismatches += 1;
            mismatch_details.push(format!("{label}: level mismatch"));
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

        match exp.parent_or_subject {
            ExpectedLink::None => {
                if obs.related != 0 {
                    wrong_parent_links += 1;
                    mismatch_details.push(format!("{label}: expected root (related=0)"));
                }
            }
            ExpectedLink::Span(sym) => match sym_to_stamp.get(sym) {
                Some(&expected_stamp) => {
                    if obs.related != expected_stamp {
                        wrong_parent_links += 1;
                        mismatch_details.push(format!(
                            "{label}: wrong parent/subject link (expected `{sym}`={expected_stamp}, got {})",
                            obs.related
                        ));
                    }
                }
                None => {
                    wrong_parent_links += 1;
                    mismatch_details.push(format!("{label}: parent `{sym}` never observed"));
                }
            },
        }

        if let Some(target_sym) = exp.follows_from {
            let expected_target = sym_to_stamp.get(target_sym).copied();
            let got_ff = obs.field("follows_from");
            match (expected_target, got_ff) {
                (Some(exp_stamp), Some(TypedValue::U64(got_stamp))) if *got_stamp == exp_stamp => {}
                (Some(exp_stamp), Some(other)) => {
                    wrong_parent_links += 1;
                    field_mismatches += 1;
                    mismatch_details.push(format!(
                        "{label}: wrong follows_from edge (expected U64({exp_stamp}), got {other:?})"
                    ));
                }
                (Some(exp_stamp), None) => {
                    wrong_parent_links += 1;
                    missing_fields += 1;
                    mismatch_details.push(format!(
                        "{label}: missing follows_from edge to `{target_sym}` ({exp_stamp})"
                    ));
                }
                (None, _) => {
                    wrong_parent_links += 1;
                    mismatch_details.push(format!("{label}: follows_from target `{target_sym}` missing"));
                }
            }
        }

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
                "unexpected extra observation[{obs_idx}]: kind={:?} name=`{}` level={}",
                obs.kind, obs.name, obs.level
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

/// Exact 8-observation Exercise 5 specification:
/// `req_a` Open, `req_b` Open, `req_b.follows_from(&req_a)`, cross-worker
/// `req_a` Record `stage="parsed"`, repeated `req_a` Record `stage="routed"`,
/// quiet `ERROR` on `req_a` with `status = I64(-3)` + `payload = "a\u{0001}b"`,
/// and closes for both spans.
pub fn ex5_expected_observations() -> Vec<SymbolicExpected> {
    vec![
        SymbolicExpected {
            sym_id: Some("req_a"),
            kind: NormalizedKind::Open,
            level: LEVEL_INFO_U8,
            name: Some("request"),
            match_key: Some(("req_id".to_owned(), TypedValue::Str("req_a".to_owned()))),
            parent_or_subject: ExpectedLink::None,
            follows_from: None,
            fields: vec![("req_id".to_owned(), TypedValue::Str("req_a".to_owned()))],
            reject_unexpected_fields: true,
        },
        SymbolicExpected {
            sym_id: Some("req_b"),
            kind: NormalizedKind::Open,
            level: LEVEL_INFO_U8,
            name: Some("request"),
            match_key: Some(("req_id".to_owned(), TypedValue::Str("req_b".to_owned()))),
            parent_or_subject: ExpectedLink::None,
            follows_from: None,
            fields: vec![("req_id".to_owned(), TypedValue::Str("req_b".to_owned()))],
            reject_unexpected_fields: true,
        },
        SymbolicExpected {
            sym_id: None,
            kind: NormalizedKind::Record,
            level: LEVEL_INFO_U8,
            name: None,
            match_key: None,
            parent_or_subject: ExpectedLink::Span("req_b"),
            follows_from: Some("req_a"),
            fields: Vec::new(),
            reject_unexpected_fields: true,
        },
        SymbolicExpected {
            sym_id: None,
            kind: NormalizedKind::Record,
            level: LEVEL_INFO_U8,
            name: None,
            match_key: Some(("stage".to_owned(), TypedValue::Str("parsed".to_owned()))),
            parent_or_subject: ExpectedLink::Span("req_a"),
            follows_from: None,
            fields: vec![("stage".to_owned(), TypedValue::Str("parsed".to_owned()))],
            reject_unexpected_fields: true,
        },
        SymbolicExpected {
            sym_id: None,
            kind: NormalizedKind::Record,
            level: LEVEL_INFO_U8,
            name: None,
            match_key: Some(("stage".to_owned(), TypedValue::Str("routed".to_owned()))),
            parent_or_subject: ExpectedLink::Span("req_a"),
            follows_from: None,
            fields: vec![("stage".to_owned(), TypedValue::Str("routed".to_owned()))],
            reject_unexpected_fields: true,
        },
        SymbolicExpected {
            sym_id: None,
            kind: NormalizedKind::Event,
            level: LEVEL_ERROR_U8,
            name: None,
            match_key: None,
            parent_or_subject: ExpectedLink::Span("req_a"),
            follows_from: None,
            fields: vec![
                ("status".to_owned(), TypedValue::I64(-3)),
                (
                    "payload".to_owned(),
                    TypedValue::Str("a\u{0001}b".to_owned()),
                ),
            ],
            reject_unexpected_fields: true,
        },
        SymbolicExpected {
            sym_id: None,
            kind: NormalizedKind::Close,
            level: LEVEL_INFO_U8,
            name: None,
            match_key: None,
            parent_or_subject: ExpectedLink::Span("req_a"),
            follows_from: None,
            fields: Vec::new(),
            reject_unexpected_fields: true,
        },
        SymbolicExpected {
            sym_id: None,
            kind: NormalizedKind::Close,
            level: LEVEL_INFO_U8,
            name: None,
            match_key: None,
            parent_or_subject: ExpectedLink::Span("req_b"),
            follows_from: None,
            fields: Vec::new(),
            reject_unexpected_fields: true,
        },
    ]
}

/// Exact 3-observation Epoch 2 specification (`req_c`: Open, Event, Close).
pub fn req_c_expected_observations() -> Vec<SymbolicExpected> {
    vec![
        SymbolicExpected {
            sym_id: Some("req_c"),
            kind: NormalizedKind::Open,
            level: LEVEL_INFO_U8,
            name: Some("request"),
            match_key: Some(("req_id".to_owned(), TypedValue::Str("req_c".to_owned()))),
            parent_or_subject: ExpectedLink::None,
            follows_from: None,
            fields: vec![("req_id".to_owned(), TypedValue::Str("req_c".to_owned()))],
            reject_unexpected_fields: true,
        },
        SymbolicExpected {
            sym_id: None,
            kind: NormalizedKind::Event,
            level: LEVEL_INFO_U8,
            name: None,
            match_key: None,
            parent_or_subject: ExpectedLink::Span("req_c"),
            follows_from: None,
            fields: vec![
                ("status".to_owned(), TypedValue::U64(201)),
                ("route".to_owned(), TypedValue::Str("/epoch2".to_owned())),
                ("note".to_owned(), TypedValue::Str("resumed".to_owned())),
            ],
            reject_unexpected_fields: true,
        },
        SymbolicExpected {
            sym_id: None,
            kind: NormalizedKind::Close,
            level: LEVEL_INFO_U8,
            name: None,
            match_key: None,
            parent_or_subject: ExpectedLink::Span("req_c"),
            follows_from: None,
            fields: Vec::new(),
            reject_unexpected_fields: true,
        },
    ]
}

/// Verify that every committed post-receipt burst observation decodes cleanly
/// with monotonic `burst_seq` and `route = "/burst"`.
pub fn verify_burst_tail(burst_obs: &[NormalizedObservation]) -> bool {
    let mut prev: Option<u64> = None;
    for obs in burst_obs {
        if obs.kind != NormalizedKind::Event || obs.related != 0 {
            return false;
        }
        if obs.field("route") != Some(&TypedValue::Str("/burst".to_owned())) {
            return false;
        }
        let Some(TypedValue::U64(seq)) = obs.field("burst_seq") else {
            return false;
        };
        if let Some(p) = prev
            && *seq <= p
        {
            return false;
        }
        prev = Some(*seq);
    }
    true
}
