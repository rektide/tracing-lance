use serde::Serialize;
use std::{
    io::{self, Write},
    num::NonZeroU64,
};
use tracing_lance_reader::{FieldItem, FieldValue, Observation, Record, SpanKey};

#[derive(Serialize)]
struct Frame<'a> {
    v: u8,
    advance: AdvanceFrame,
    row: RowFrame<'a>,
}

#[derive(Serialize)]
struct AdvanceFrame {
    source_id: String,
    capture_id: String,
    producer_seq: String,
}

#[derive(Serialize)]
struct RowFrame<'a> {
    captured_us: String,
    kind: &'a str,
    level: Option<&'a str>,
    target: Option<&'a str>,
    name: Option<&'a str>,
    module_path: Option<&'a str>,
    file: Option<&'a str>,
    line: Option<u32>,
    span_id: Option<String>,
    parent_id: Option<String>,
    related: Option<RelatedFrame>,
    thread_id: Option<String>,
    fields: Vec<FieldFrame<'a>>,
}

impl<'a> From<&'a Observation> for RowFrame<'a> {
    fn from(row: &'a Observation) -> Self {
        let id = |id: NonZeroU64| id.to_string();
        Self {
            captured_us: row.captured_us.to_string(),
            kind: &row.kind,
            level: row.level.as_deref(),
            target: row.target.as_deref(),
            name: row.name.as_deref(),
            module_path: row.module_path.as_deref(),
            file: row.file.as_deref(),
            line: row.line,
            span_id: row.span_id.map(id),
            parent_id: row.parent_id.map(id),
            related: row.related.map(|SpanKey { capture_id, span_id }| RelatedFrame {
                capture_id: capture_id.to_string(),
                span_id: id(span_id),
            }),
            thread_id: row.thread_id.map(id),
            fields: row.fields.iter().map(FieldFrame::from).collect(),
        }
    }
}

#[derive(Serialize)]
struct RelatedFrame {
    capture_id: String,
    span_id: String,
}

#[derive(Serialize)]
struct FieldFrame<'a> {
    name: &'a str,
    slot: &'a str,
    #[serde(flatten)]
    value: ValueFrame<'a>,
}

impl<'a> From<&'a FieldItem> for FieldFrame<'a> {
    fn from(field: &'a FieldItem) -> Self {
        let value = match &field.value {
            FieldValue::Text(v) => ValueFrame::Text(v),
            FieldValue::Bool(v) => ValueFrame::Bool(*v),
            FieldValue::I64(v) => ValueFrame::I64(v.to_string()),
            FieldValue::U64(v) => ValueFrame::U64(v.to_string()),
            FieldValue::F64(v) => ValueFrame::F64(format!("{:016x}", v.to_bits())),
            FieldValue::Bytes(v) => ValueFrame::Bytes(hex::encode(v)),
            FieldValue::I128(v) => ValueFrame::I128(v.to_string()),
            FieldValue::U128(v) => ValueFrame::U128(v.to_string()),
            FieldValue::Decimal128(coefficient, precision, scale) => ValueFrame::Decimal128 {
                coefficient: coefficient.to_string(),
                precision: *precision,
                scale: *scale,
            },
            FieldValue::Omitted(v) => ValueFrame::Omitted(v),
        };
        Self {
            name: &field.name,
            slot: &field.slot,
            value,
        }
    }
}

#[derive(Serialize)]
#[serde(tag = "type", content = "value", rename_all = "lowercase")]
enum ValueFrame<'a> {
    Text(&'a str),
    Bool(bool),
    I64(String),
    U64(String),
    F64(String),
    Bytes(String),
    I128(String),
    U128(String),
    Decimal128 { coefficient: String, precision: u8, scale: i8 },
    Omitted(&'a str),
}

pub(super) fn write_row(out: &mut impl Write, record: &Record) -> Result<(), &'static str> {
    let advance = record.advance;
    let mut frame = serde_json::to_vec(&Frame {
        v: 1,
        advance: AdvanceFrame {
            source_id: advance.source_id.to_string(),
            capture_id: advance.occurrence.capture_id.to_string(),
            producer_seq: advance.occurrence.producer_seq.to_string(),
        },
        row: RowFrame::from(&record.row),
    })
    .map_err(|_| "output_encoding")?;
    frame.push(b'\n');
    write_frame(out, &frame).map_err(|_| "output_io")
}

pub(super) fn write_frame(out: &mut impl Write, frame: &[u8]) -> io::Result<()> {
    out.write_all(frame)?;
    out.flush()
}

#[cfg(test)]
mod tests;
