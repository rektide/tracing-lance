//! Private storage framing. Nothing here assigns meaning to the payload.

use std::sync::{Arc, LazyLock};

use arrow_array::builder::{BinaryBuilder, FixedSizeBinaryBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{Array, RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};

use crate::{Entry, Error, Feed, Head, Result};

pub const MAX_ROW_BYTES: usize = 1024 * 1024;
pub const MAX_BATCH_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_BATCH_ROWS: usize = 1024;
pub const MAX_ENTRY_BYTES: u64 = 5 * 1024 * 1024;

// Genesis declares tlwal/1. The fixed schema and bounded row count leave
// much less than 1 MiB of offsets, identity/ordinal columns and IPC overhead.
static SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
    Arc::new(Schema::new(vec![
        Field::new("generation", DataType::FixedSizeBinary(16), false),
        Field::new("segment", DataType::FixedSizeBinary(16), false),
        Field::new("ordinal", DataType::UInt64, false),
        Field::new("payload", DataType::Binary, false),
    ]))
});

fn admit_bytes(total: usize, row: &[u8]) -> Result<usize> {
    if row.len() > MAX_ROW_BYTES || row.len() > MAX_BATCH_BYTES - total {
        return Err(Error::LimitExceeded);
    }
    Ok(total + row.len())
}

pub(crate) fn encode(feed: Feed, head: &Head, rows: &[&[u8]]) -> Result<RecordBatch> {
    let n = rows.len();
    if n == 0 {
        return Err(Error::EmptyBatch);
    }
    if n > MAX_BATCH_ROWS {
        return Err(Error::LimitExceeded);
    }
    let end = head.ordinal.checked_add(n as u64).ok_or(Error::LimitExceeded)?;
    let bytes = rows.iter().copied().try_fold(0, admit_bytes)?;
    let mut generation = FixedSizeBinaryBuilder::with_capacity(n, 16);
    let mut segment = FixedSizeBinaryBuilder::with_capacity(n, 16);
    let mut payload = BinaryBuilder::with_capacity(n, bytes);
    for row in rows {
        generation.append_value(feed.generation.as_bytes()).map_err(|_| Error::InvalidEnvelope)?;
        segment.append_value(feed.segment.as_bytes()).map_err(|_| Error::InvalidEnvelope)?;
        payload.append_value(row);
    }
    let ordinals = UInt64Array::from_iter_values(head.ordinal + 1..=end);
    RecordBatch::try_new(
        SCHEMA.clone(),
        vec![
            Arc::new(generation.finish()),
            Arc::new(segment.finish()),
            Arc::new(ordinals),
            Arc::new(payload.finish()),
        ],
    )
    .map_err(|_| Error::InvalidEnvelope)
}

pub(crate) fn decode<'a>(feed: Feed, head: &Head, position: u64, batches: &'a [RecordBatch]) -> Result<Entry<'a>> {
    let [batch] = batches else { return Err(Error::InvalidEnvelope) };
    let n = batch.num_rows();
    if n == 0 || n > MAX_BATCH_ROWS || batch.schema_ref() != &*SCHEMA || batch.columns().iter().any(|c| c.null_count() != 0) {
        return Err(Error::InvalidEnvelope);
    }
    let end = head.ordinal.checked_add(n as u64).ok_or(Error::InvalidEnvelope)?;
    let generation = batch.column(0).as_fixed_size_binary();
    let segment = batch.column(1).as_fixed_size_binary();
    let ordinals = batch.column(2).as_primitive::<UInt64Type>();
    let payloads = batch.column(3).as_binary::<i32>();
    let mut total = 0;
    for (i, expected) in (head.ordinal + 1..=end).enumerate() {
        if generation.value(i) != feed.generation.as_bytes() || segment.value(i) != feed.segment.as_bytes() || ordinals.value(i) != expected {
            return Err(Error::InvalidEnvelope);
        }
        total = admit_bytes(total, payloads.value(i))?;
    }
    Ok(Entry {
        entry_position: position,
        first_ordinal: head.ordinal + 1,
        payloads,
    })
}
