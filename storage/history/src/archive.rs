//! Shared Lance schema, receipt rules and bounded ordered range reads.

use crate::{Error, MAX_SEGMENT_ROWS, Point, Result, Seal, TraceRow};
use arrow_array::{Array, ArrayRef, RecordBatch, StringArray, UInt64Array};
use arrow_schema::{DataType as T, Field, Schema};
use lance::dataset::{Dataset, transaction::Operation};
use std::sync::{Arc, LazyLock};
use uuid::Uuid;

pub const RECEIPT_KEY: &str = "tracing-lance/seal/1";
pub const TABLE_NAME: &str = "events.lance";

static SCHEMA: LazyLock<Arc<Schema>> = LazyLock::new(|| {
    Arc::new(Schema::new(vec![
        Field::new("generation", T::Utf8, false),
        Field::new("segment", T::UInt64, false),
        Field::new("ordinal", T::UInt64, false),
        Field::new("captured_us", T::UInt64, false),
        Field::new("capture_id", T::Utf8, false),
        Field::new("kind", T::Utf8, false),
        Field::new("level", T::Utf8, false),
        Field::new("target", T::Utf8, false),
        Field::new("name", T::Utf8, false),
        Field::new("span_id", T::UInt64, true),
        Field::new("parent_id", T::UInt64, true),
        Field::new("fields_json", T::Utf8, false),
    ]))
});

fn strings<'a>(it: impl Iterator<Item = &'a str>) -> ArrayRef {
    Arc::new(StringArray::from_iter_values(it))
}
fn uints(it: impl Iterator<Item = u64>) -> ArrayRef {
    Arc::new(UInt64Array::from_iter_values(it))
}
pub fn batch(s: Seal, rows: &[TraceRow]) -> Result<RecordBatch> {
    let id = s.generation.to_string();
    let n = rows.len();
    if s.end.checked_sub(s.previous) != Some(n as u64) || n > MAX_SEGMENT_ROWS {
        return Err(Error::Archive);
    }
    let cols = vec![
        strings(std::iter::repeat_n(id.as_str(), n)),
        uints(std::iter::repeat_n(s.seq, n)),
        uints((s.previous..s.end).map(|i| i + 1)),
        uints(rows.iter().map(|r| r.captured_us)),
        strings(rows.iter().map(|r| r.capture_id.as_str())),
        strings(rows.iter().map(|r| r.kind.as_str())),
        strings(rows.iter().map(|r| r.level.as_str())),
        strings(rows.iter().map(|r| r.target.as_str())),
        strings(rows.iter().map(|r| r.name.as_str())),
        Arc::new(UInt64Array::from_iter(rows.iter().map(|r| r.span_id))),
        Arc::new(UInt64Array::from_iter(rows.iter().map(|r| r.parent_id))),
        strings(rows.iter().map(|r| r.fields_json.as_str())),
    ];
    RecordBatch::try_new(SCHEMA.clone(), cols).map_err(|_| Error::Archive)
}

pub fn genesis(id: Uuid) -> Seal {
    Seal {
        generation: id,
        seq: 0,
        previous: 0,
        end: 0,
        sealed_us: 0,
    }
}

pub async fn receipt(ds: &Dataset, id: Uuid) -> Result<Seal> {
    let tx = ds.read_transaction().await.map_err(|_| Error::Archive)?.ok_or(Error::Archive)?;
    let encoded = tx.transaction_properties.as_ref().and_then(|m| m.get(RECEIPT_KEY)).ok_or(Error::Archive)?;
    if encoded.len() > 16384 {
        return Err(Error::Archive);
    }
    let s: Seal = serde_json::from_str(encoded).map_err(|_| Error::Archive)?;
    let schema = Schema::from(ds.schema());
    if s.seq.checked_add(1) != Some(ds.version().version)
        || tx.read_version != s.seq
        || !(if s.seq == 0 {
            s == genesis(id) && matches!(tx.operation, Operation::Overwrite { .. })
        } else {
            matches!(tx.operation, Operation::Append { .. }) && s.check(id, s.seq).is_ok()
        })
        || schema.fields() != SCHEMA.fields()
        || ds.count_rows(None).await.map_err(|_| Error::Archive)? as u64 != s.end
    {
        return Err(Error::Archive);
    }
    Ok(s)
}

pub async fn checkout(ds: &Dataset, seq: u64, id: Uuid) -> Result<(Dataset, Seal)> {
    let version = seq.checked_add(1).ok_or(Error::Archive)?;
    if version > ds.version().version {
        return Err(Error::Archive);
    }
    let version = if version == ds.version().version {
        ds.clone()
    } else {
        ds.checkout_version(version).await.map_err(|_| Error::Archive)?
    };
    let seal = receipt(&version, id).await?;
    // Also validate the selector result against the version we asked for.
    if seal.seq != seq {
        return Err(Error::Archive);
    }
    Ok((version, seal))
}

pub async fn predecessor(ds: &Dataset, s: Seal) -> Result<Point> {
    let p = s.predecessor().map_err(|_| Error::Archive)?;
    if checkout(ds, p.seq, s.generation).await?.1.point() != p {
        return Err(Error::Archive);
    }
    Ok(p)
}

async fn take(ds: &Dataset, first: u64, last: u64) -> Result<RecordBatch> {
    let start = first.checked_sub(1).ok_or(Error::Archive)?;
    let len = last
        .checked_sub(start)
        .filter(|n| (1..=MAX_SEGMENT_ROWS as u64).contains(n))
        .ok_or(Error::Archive)?;
    let indices = (start..last).collect::<Vec<_>>();
    let b = ds.take(&indices, ds.schema().clone()).await.map_err(|_| Error::Archive)?;
    if b.num_rows() as u64 != len
        || b.schema().fields() != SCHEMA.fields()
        || SCHEMA.fields().iter().zip(b.columns()).any(|(f, a)| !f.is_nullable() && a.null_count() != 0)
    {
        return Err(Error::Archive);
    }
    Ok(b)
}

fn column<'a, A: Array + 'static>(b: &'a RecordBatch, name: &str) -> Result<&'a A> {
    b.column_by_name(name).and_then(|column| column.as_any().downcast_ref()).ok_or(Error::Archive)
}

/// Locate the segment of a cold ordinal in a pinned floor version.
pub async fn segment_at(ds: &Dataset, id: Uuid, ordinal: u64) -> Result<u64> {
    let b = take(ds, ordinal, ordinal).await?;
    if column::<StringArray>(&b, "generation")?.value(0) != id.to_string() || column::<UInt64Array>(&b, "ordinal")?.value(0) != ordinal {
        return Err(Error::Archive);
    }
    Ok(column::<UInt64Array>(&b, "segment")?.value(0))
}

pub async fn rows(ds: &Dataset, s: Seal, first: u64, last: u64) -> Result<Vec<TraceRow>> {
    if first <= s.previous || last > s.end {
        return Err(Error::Archive);
    }
    let b = take(ds, first, last).await?;
    let generation = column::<StringArray>(&b, "generation")?;
    let segment = column::<UInt64Array>(&b, "segment")?;
    let ordinal = column::<UInt64Array>(&b, "ordinal")?;
    let captured_us = column::<UInt64Array>(&b, "captured_us")?;
    let capture_id = column::<StringArray>(&b, "capture_id")?;
    let kind = column::<StringArray>(&b, "kind")?;
    let level = column::<StringArray>(&b, "level")?;
    let target = column::<StringArray>(&b, "target")?;
    let name = column::<StringArray>(&b, "name")?;
    let span_id = column::<UInt64Array>(&b, "span_id")?;
    let parent_id = column::<UInt64Array>(&b, "parent_id")?;
    let fields_json = column::<StringArray>(&b, "fields_json")?;
    let id = s.generation.to_string();
    (0..b.num_rows())
        .map(|i| {
            if generation.value(i) != id || segment.value(i) != s.seq || ordinal.value(i) != first + i as u64 {
                return Err(Error::Archive);
            }
            let row = TraceRow {
                captured_us: captured_us.value(i),
                capture_id: capture_id.value(i).into(),
                kind: kind.value(i).into(),
                level: level.value(i).into(),
                target: target.value(i).into(),
                name: name.value(i).into(),
                span_id: span_id.is_valid(i).then(|| span_id.value(i)),
                parent_id: parent_id.is_valid(i).then(|| parent_id.value(i)),
                fields_json: fields_json.value(i).into(),
            };
            crate::encode_row(&row).map_err(|_| Error::Archive)?;
            Ok(row)
        })
        .collect()
}

/// Compare full typed data in the pinned latest version against the expected
/// batch. The returned segment commit is for capture's subsequent durability
/// sync; read-only callers never perform that sync.
pub async fn verify(ds: &Dataset, s: Seal, expected: &RecordBatch) -> Result<Dataset> {
    let (version, committed) = checkout(ds, s.seq, s.generation).await?;
    if committed != s {
        return Err(Error::Archive);
    }
    predecessor(ds, s).await?;
    let actual = take(ds, s.previous.checked_add(1).ok_or(Error::Archive)?, s.end).await?;
    if actual.schema().fields() != expected.schema().fields() || actual.columns() != expected.columns() {
        return Err(Error::Archive);
    }
    Ok(version)
}
