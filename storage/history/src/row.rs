use crate::{Error, Result};
use serde::{Deserialize, Serialize};

pub const MAX_ROW_BYTES: usize = 64 * 1024;
pub const MAX_SEGMENT_ROWS: usize = 64;

/// Original stored capture row, without the table address columns.
#[derive(Serialize, Deserialize, PartialEq, Eq)]
pub struct TraceRow {
    pub capture_id: String,
    pub captured_us: u64,
    pub kind: String,
    pub level: String,
    pub target: String,
    pub name: String,
    pub span_id: Option<u64>,
    pub parent_id: Option<u64>,
    pub fields_json: String,
}

pub fn encode_row(row: &TraceRow) -> Result<Vec<u8>> {
    let bytes = serde_json::to_vec(row).map_err(|_| Error::History)?;
    if bytes.len() > MAX_ROW_BYTES {
        return Err(Error::History);
    }
    Ok(bytes)
}

pub fn decode_rows(payloads: &[Vec<u8>]) -> Result<Vec<TraceRow>> {
    payloads.iter().map(|bytes| serde_json::from_slice(bytes).map_err(|_| Error::History)).collect()
}
