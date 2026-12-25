//! Unified producer-free decoder for self-contained Row (`trace-arrow`) and
//! Column (`trace-column`) Arrow `RecordBatch`es recovered from the Lance WAL.
//!
//! Both backends share the exact same typed `extra` schema
//! (`List<Struct<key_sym: Dictionary(UInt16, Utf8), val: Utf8, tag: UInt8>>`)
//! decoded exclusively through [`trace_arrow::decode_extra_row`] and
//! [`trace_arrow::ExtraValueTag`]. No producer-side dictionaries or legacy
//! string-encoded `extra` parsers are used.

use arrow_array::{
    Array, BooleanArray, DictionaryArray, Float64Array, Int64Array, ListArray, RecordBatch,
    StringArray, StructArray, UInt8Array, UInt64Array, types::UInt16Type,
};
use arrow_schema::DataType;
use std::fmt;
use trace_arrow::{CAPTURE_RUN_METADATA_KEY, ExtraValueTag, decode_extra_row};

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

/// Strictly typed field value preserving unsigned, signed, float, bool, string,
/// and raw bytes without lossy string coercion.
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

/// Errors returned by [`try_decode_batches`].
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

/// Schema-neutral observation decoded purely from self-contained Row or Column
/// Arrow `RecordBatch`es.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NormalizedObservation {
    pub capture_run_id: String,
    pub kind: NormalizedKind,
    pub level: u8,
    pub target: String,
    pub name: String,
    pub stamp: u64,
    pub related: u64,
    pub fields: Vec<(String, TypedValue)>,
}

/// Alias for [`NormalizedObservation`].
pub type DecodedObservation = NormalizedObservation;

/// Find all matching parent `Open` observations for `target` within the same
/// logical capture run, joining strictly on
/// `(o.capture_run_id, o.stamp) == (target.capture_run_id, target.related)`.
///
/// Returns an empty `Vec` when `target.related == 0` (root span / root event).
pub fn join_parent_in_run<'a>(
    obs: &'a [NormalizedObservation],
    target: &NormalizedObservation,
) -> Vec<&'a NormalizedObservation> {
    if target.related == 0 {
        return Vec::new();
    }
    obs.iter()
        .filter(|o| {
            o.kind == NormalizedKind::Open
                && o.capture_run_id == target.capture_run_id
                && o.stamp == target.related
        })
        .collect()
}

/// Verify that every observation with `related != 0` resolves to **exactly one**
/// parent `Open` observation within its own `capture_run_id`.
pub fn verify_scoped_parent_links(obs: &[NormalizedObservation]) -> Result<(), String> {
    for (idx, item) in obs.iter().enumerate() {
        if item.related == 0 {
            continue;
        }
        let matches = join_parent_in_run(obs, item);
        if matches.len() != 1 {
            return Err(format!(
                "observation #{idx} ({:?} {}::{} run=`{}` related={}) matched {} parent Open(s) in run",
                item.kind,
                item.target,
                item.name,
                item.capture_run_id,
                item.related,
                matches.len()
            ));
        }
    }
    Ok(())
}

impl NormalizedObservation {
    /// Return the last occurrence of field `name`, if present.
    pub fn field(&self, name: &str) -> Option<&TypedValue> {
        self.fields
            .iter()
            .rev()
            .find_map(|(k, v)| (k == name).then_some(v))
    }

    /// Return all occurrences of field `name` in recorded order.
    pub fn field_values(&self, name: &str) -> Vec<&TypedValue> {
        self.fields
            .iter()
            .filter_map(|(k, v)| (k == name).then_some(v))
            .collect()
    }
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

/// Unified producer-free decoder for both Row (`trace-arrow`) and Column
/// (`trace-column`) Arrow `RecordBatch`es.
///
/// Validates all envelope columns and the typed `extra` column (`key_sym`
/// dictionary + `val` + `ExtraValueTag`) before decoding each row in order.
pub fn try_decode_batches(
    batches: &[RecordBatch],
) -> Result<Vec<NormalizedObservation>, DecodeError> {
    let mut out = Vec::new();
    for batch in batches {
        let schema = batch.schema();
        let capture_run_id = schema
            .metadata()
            .get(CAPTURE_RUN_METADATA_KEY)
            .cloned()
            .unwrap_or_default();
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
        let kind_idx = schema
            .index_of("kind")
            .map_err(|_| DecodeError::MissingColumn("kind"))?;
        let kinds = batch
            .column(kind_idx)
            .as_any()
            .downcast_ref::<UInt8Array>()
            .ok_or_else(|| DecodeError::UnexpectedColumnType {
                column: "kind",
                expected: "UInt8",
                actual: format!("{:?}", batch.column(kind_idx).data_type()),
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

        // Row (`ArrowProcessor`) places a fixed system `origin_thread` column
        // before `kind`; Column (`trace-column`) has no system `origin_thread`
        // envelope column, so any `origin_thread` column appearing after `kind`
        // is preserved as a user-promoted application field.
        let promoted_cols: Vec<(usize, &str, &DataType)> = schema
            .fields()
            .iter()
            .enumerate()
            .filter_map(|(idx, f)| match f.name().as_str() {
                "timestamp" | "stamp" | "related" | "kind" | "callsite" | "level" | "extra" => None,
                "origin_thread" if idx < kind_idx => None,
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
                capture_run_id: capture_run_id.clone(),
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

/// Convenience wrapper around [`try_decode_batches`] for tests.
pub fn decode_batches(batches: &[RecordBatch]) -> Vec<NormalizedObservation> {
    try_decode_batches(batches).expect("valid self-contained Row or Column RecordBatches")
}
