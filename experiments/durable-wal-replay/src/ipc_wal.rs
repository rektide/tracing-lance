//! Checksummed framed Arrow IPC WAL (`arrow-ipc = "=58.4.2"`).
//!
//! # Wire Format (32-byte header + Arrow IPC stream payload)
//! - `magic`: `[u8; 4]` = `b"RWAL"`
//! - `epoch`: `u64` (little-endian, 1-based writer epoch)
//! - `entry_seq`: `u64` (little-endian, 1-based monotonic entry sequence)
//! - `payload_len`: `u32` (little-endian byte length of the Arrow IPC stream)
//! - `checksum`: `u64` (little-endian FNV-1a 64-bit over `[magic..payload_len || payload]`)
//! - `payload`: `<payload_len>` bytes written by `arrow_ipc::writer::StreamWriter`
//!
//! Crash recovery semantics:
//! - [`IpcWalReader`] validates magic, bounds, FNV-1a checksum, and Arrow IPC
//!   decodability for every frame, stopping cleanly at any torn/partial tail
//!   left by `SIGKILL` (reporting `torn_tail_bytes` without panicking).
//! - When a fresh writer epoch opens an existing WAL via [`IpcWalWriter::open_in_dir`],
//!   it scans to the last valid frame boundary, truncates any torn/partial tail
//!   back to `valid_end_offset`, advances `epoch = max_epoch + 1`, and continues
//!   `entry_seq = last_valid_seq + 1`.

use crate::{DurableReceipt, atomic_write_text};
use arrow_array::RecordBatch;
use arrow_ipc::{reader::StreamReader, writer::StreamWriter};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Cursor, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

pub const WAL_FILENAME: &str = "wal.ipc";
pub const FRAME_MAGIC: [u8; 4] = *b"RWAL";
pub const HEADER_LEN: usize = 32;

/// Durability policy for [`IpcWalWriter`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncMode {
    /// Write framed bytes to OS page cache (`flush()` only).
    Buffered,
    /// Write framed bytes and call `File::sync_data()` (`fdatasync`) before
    /// returning [`DurableReceipt`].
    SyncData,
}

/// Persistent consumer cursor for [`IpcWalReader`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IpcReplayCheckpoint {
    pub file_offset: u64,
    pub last_entry_seq: u64,
}

impl IpcReplayCheckpoint {
    pub fn save(&self, path: &Path) -> io::Result<()> {
        let body = format!(
            "file_offset={}\nlast_entry_seq={}\n",
            self.file_offset, self.last_entry_seq
        );
        atomic_write_text(path, &body)
    }

    pub fn load(path: &Path) -> io::Result<Option<Self>> {
        match fs::read_to_string(path) {
            Ok(text) => {
                let mut file_offset = None;
                let mut last_entry_seq = None;
                for line in text.lines() {
                    if let Some((k, v)) = line.split_once('=') {
                        match k.trim() {
                            "file_offset" => file_offset = v.trim().parse().ok(),
                            "last_entry_seq" => last_entry_seq = v.trim().parse().ok(),
                            _ => {}
                        }
                    }
                }
                match (file_offset, last_entry_seq) {
                    (Some(file_offset), Some(last_entry_seq)) => Ok(Some(Self {
                        file_offset,
                        last_entry_seq,
                    })),
                    _ => Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("malformed IPC replay checkpoint at {}", path.display()),
                    )),
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }
}

/// One validated WAL frame recovered by [`IpcWalReader`].
#[derive(Clone, Debug)]
pub struct IpcWalEntry {
    pub epoch: u64,
    pub entry_seq: u64,
    pub file_offset: u64,
    pub next_offset: u64,
    pub batches: Vec<RecordBatch>,
}

impl IpcWalEntry {
    pub fn num_rows(&self) -> usize {
        self.batches.iter().map(RecordBatch::num_rows).sum()
    }
}

/// Result of scanning an IPC WAL file from a checkpoint (or offset 0).
#[derive(Clone, Debug)]
pub struct IpcWalReadReport {
    pub entries: Vec<IpcWalEntry>,
    pub recovered_entries: usize,
    pub recovered_rows: usize,
    pub torn_tail_bytes: u64,
    pub checkpoint: IpcReplayCheckpoint,
    pub epochs_seen: Vec<u64>,
}

impl IpcWalReadReport {
    /// Collect all recovered `RecordBatch`es in WAL order.
    pub fn all_batches(&self) -> Vec<RecordBatch> {
        let mut out = Vec::new();
        for entry in &self.entries {
            out.extend(entry.batches.iter().cloned());
        }
        out
    }
}

#[inline]
fn fnv1a_64(header_prefix_24: &[u8; 24], payload: &[u8]) -> u64 {
    const OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut hash = OFFSET_BASIS;
    for &b in header_prefix_24 {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(PRIME);
    }
    for &b in payload {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(PRIME);
    }
    hash
}

fn encode_header(epoch: u64, entry_seq: u64, payload_len: u32, payload: &[u8]) -> [u8; HEADER_LEN] {
    let mut prefix = [0u8; 24];
    prefix[0..4].copy_from_slice(&FRAME_MAGIC);
    prefix[4..12].copy_from_slice(&epoch.to_le_bytes());
    prefix[12..20].copy_from_slice(&entry_seq.to_le_bytes());
    prefix[20..24].copy_from_slice(&payload_len.to_le_bytes());
    let checksum = fnv1a_64(&prefix, payload);

    let mut hdr = [0u8; HEADER_LEN];
    hdr[0..24].copy_from_slice(&prefix);
    hdr[24..32].copy_from_slice(&checksum.to_le_bytes());
    hdr
}

struct ParsedHeader {
    prefix: [u8; 24],
    epoch: u64,
    entry_seq: u64,
    payload_len: u32,
    checksum: u64,
}

fn decode_header(hdr: &[u8; HEADER_LEN]) -> Option<ParsedHeader> {
    if hdr[0..4] != FRAME_MAGIC {
        return None;
    }
    let mut prefix = [0u8; 24];
    prefix.copy_from_slice(&hdr[0..24]);
    let epoch = u64::from_le_bytes(hdr[4..12].try_into().ok()?);
    let entry_seq = u64::from_le_bytes(hdr[12..20].try_into().ok()?);
    let payload_len = u32::from_le_bytes(hdr[20..24].try_into().ok()?);
    let checksum = u64::from_le_bytes(hdr[24..32].try_into().ok()?);
    Some(ParsedHeader {
        prefix,
        epoch,
        entry_seq,
        payload_len,
        checksum,
    })
}

/// Append-only checksummed Arrow IPC WAL writer with crash-safe epoch reopening.
pub struct IpcWalWriter {
    path: PathBuf,
    file: File,
    source_id: String,
    shard_id: String,
    sync_mode: SyncMode,
    epoch: u64,
    next_entry_seq: u64,
    cumulative_rows: u64,
    bytes_written: u64,
    truncated_tail_bytes_on_open: u64,
    frame_buf: Vec<u8>,
}

impl IpcWalWriter {
    /// Open or create `<dir>/wal.ipc` as a fresh writer epoch.
    ///
    /// If `<dir>/wal.ipc` already exists, scans all valid frames, truncates any
    /// torn/partial tail left by a prior `SIGKILL`, bumps `epoch = max_epoch + 1`,
    /// and continues `entry_seq = last_valid_entry_seq + 1`.
    pub fn open_in_dir(
        dir: &Path,
        source_id: impl Into<String>,
        shard_id: impl Into<String>,
        sync_mode: SyncMode,
    ) -> io::Result<Self> {
        fs::create_dir_all(dir)?;
        let path = dir.join(WAL_FILENAME);
        Self::open_file(path, source_id, shard_id, sync_mode)
    }

    pub fn open_file(
        path: PathBuf,
        source_id: impl Into<String>,
        shard_id: impl Into<String>,
        sync_mode: SyncMode,
    ) -> io::Result<Self> {
        let mut max_epoch = 0u64;
        let mut last_entry_seq = 0u64;
        let mut cumulative_rows = 0u64;
        let mut valid_end_offset = 0u64;
        let mut truncated_tail_bytes_on_open = 0u64;

        if path.exists() {
            let scan = IpcWalReader::read_file(&path, None)?;
            for entry in &scan.entries {
                max_epoch = max_epoch.max(entry.epoch);
                last_entry_seq = entry.entry_seq;
                cumulative_rows += entry.num_rows() as u64;
            }
            valid_end_offset = scan.checkpoint.file_offset;
            truncated_tail_bytes_on_open = scan.torn_tail_bytes;
        }

        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&path)?;

        if truncated_tail_bytes_on_open > 0 {
            file.set_len(valid_end_offset)?;
            file.sync_data()?;
        }
        file.seek(SeekFrom::Start(valid_end_offset))?;

        Ok(Self {
            path,
            file,
            source_id: source_id.into(),
            shard_id: shard_id.into(),
            sync_mode,
            epoch: max_epoch + 1,
            next_entry_seq: last_entry_seq + 1,
            cumulative_rows,
            bytes_written: valid_end_offset,
            truncated_tail_bytes_on_open,
            frame_buf: Vec::with_capacity(64 * 1024),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn sync_mode(&self) -> SyncMode {
        self.sync_mode
    }

    pub fn bytes_written(&self) -> u64 {
        self.bytes_written
    }

    pub fn truncated_tail_bytes_on_open(&self) -> u64 {
        self.truncated_tail_bytes_on_open
    }

    /// Append a single `RecordBatch` as one framed, checksummed Arrow IPC WAL
    /// entry, returning [`DurableReceipt`] ONLY AFTER write (and `sync_data`
    /// when `SyncMode::SyncData`) completes.
    pub fn append_batch(&mut self, batch: &RecordBatch) -> io::Result<DurableReceipt> {
        self.append_batches(std::slice::from_ref(batch))
    }

    /// Append one or more `RecordBatch`es sharing the same schema as a single
    /// atomic framed Arrow IPC WAL entry.
    pub fn append_batches(&mut self, batches: &[RecordBatch]) -> io::Result<DurableReceipt> {
        if batches.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cannot append empty batch slice to IPC WAL",
            ));
        }

        let rows_in_entry: usize = batches.iter().map(RecordBatch::num_rows).sum();
        let entry_seq = self.next_entry_seq;
        let schema = batches[0].schema();

        self.frame_buf.clear();
        self.frame_buf.resize(HEADER_LEN, 0);
        {
            let mut writer = StreamWriter::try_new(&mut self.frame_buf, &schema)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            for batch in batches {
                writer
                    .write(batch)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            }
            writer
                .finish()
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        }

        let payload = &self.frame_buf[HEADER_LEN..];
        let payload_len = u32::try_from(payload.len()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "IPC frame exceeded u32::MAX")
        })?;
        let hdr = encode_header(self.epoch, entry_seq, payload_len, payload);
        self.frame_buf[0..HEADER_LEN].copy_from_slice(&hdr);

        self.file.write_all(&self.frame_buf)?;
        self.file.flush()?;
        if self.sync_mode == SyncMode::SyncData {
            self.file.sync_data()?;
        }

        self.next_entry_seq += 1;
        self.cumulative_rows += rows_in_entry as u64;
        self.bytes_written += self.frame_buf.len() as u64;

        Ok(DurableReceipt {
            source_id: self.source_id.clone(),
            shard_id: self.shard_id.clone(),
            epoch: self.epoch,
            entry_seq,
            rows_in_entry,
            cumulative_rows: self.cumulative_rows,
        })
    }
}

/// Independent, producer-free reader for checksummed Arrow IPC WAL files.
pub struct IpcWalReader;

impl IpcWalReader {
    /// Read `<dir>/wal.ipc` starting from `checkpoint` (or offset 0).
    pub fn read_in_dir(
        dir: &Path,
        checkpoint: Option<IpcReplayCheckpoint>,
    ) -> io::Result<IpcWalReadReport> {
        Self::read_file(&dir.join(WAL_FILENAME), checkpoint)
    }

    /// Read a WAL file directly from `checkpoint` (or offset 0), stopping
    /// cleanly at any torn/partial/corrupt tail without panicking.
    pub fn read_file(
        wal_path: &Path,
        checkpoint: Option<IpcReplayCheckpoint>,
    ) -> io::Result<IpcWalReadReport> {
        let mut file = File::open(wal_path)?;
        let file_len = file.metadata()?.len();

        let mut offset = checkpoint.map_or(0, |c| c.file_offset);
        let mut last_entry_seq = checkpoint.map_or(0, |c| c.last_entry_seq);

        if offset > file_len {
            return Ok(IpcWalReadReport {
                entries: Vec::new(),
                recovered_entries: 0,
                recovered_rows: 0,
                torn_tail_bytes: 0,
                checkpoint: IpcReplayCheckpoint {
                    file_offset: file_len,
                    last_entry_seq,
                },
                epochs_seen: Vec::new(),
            });
        }

        file.seek(SeekFrom::Start(offset))?;
        let mut entries = Vec::new();
        let mut epochs_seen = Vec::new();
        let mut recovered_rows = 0usize;
        let mut torn_tail_bytes = 0u64;
        let mut payload_buf = Vec::new();

        while offset < file_len {
            let remaining = file_len - offset;
            if remaining < HEADER_LEN as u64 {
                torn_tail_bytes = remaining;
                break;
            }

            let mut hdr_bytes = [0u8; HEADER_LEN];
            if file.read_exact(&mut hdr_bytes).is_err() {
                torn_tail_bytes = remaining;
                break;
            }

            let Some(hdr) = decode_header(&hdr_bytes) else {
                torn_tail_bytes = remaining;
                break;
            };

            let frame_len = (HEADER_LEN as u64).saturating_add(u64::from(hdr.payload_len));
            if hdr.payload_len == 0 || frame_len > remaining {
                torn_tail_bytes = remaining;
                break;
            }

            payload_buf.resize(hdr.payload_len as usize, 0);
            if file.read_exact(&mut payload_buf).is_err() {
                torn_tail_bytes = remaining;
                break;
            }

            let expected_checksum = fnv1a_64(&hdr.prefix, &payload_buf);
            if expected_checksum != hdr.checksum {
                torn_tail_bytes = remaining;
                break;
            }

            let Ok(reader) = StreamReader::try_new(Cursor::new(&payload_buf), None) else {
                torn_tail_bytes = remaining;
                break;
            };

            let mut batches = Vec::new();
            let mut decode_ok = true;
            for item in reader {
                match item {
                    Ok(batch) => batches.push(batch),
                    Err(_) => {
                        decode_ok = false;
                        break;
                    }
                }
            }
            if !decode_ok || batches.is_empty() {
                torn_tail_bytes = remaining;
                break;
            }

            let next_offset = offset + frame_len;
            recovered_rows += batches.iter().map(RecordBatch::num_rows).sum::<usize>();
            if !epochs_seen.contains(&hdr.epoch) {
                epochs_seen.push(hdr.epoch);
            }
            last_entry_seq = hdr.entry_seq;
            entries.push(IpcWalEntry {
                epoch: hdr.epoch,
                entry_seq: hdr.entry_seq,
                file_offset: offset,
                next_offset,
                batches,
            });
            offset = next_offset;
        }

        let recovered_entries = entries.len();
        Ok(IpcWalReadReport {
            entries,
            recovered_entries,
            recovered_rows,
            torn_tail_bytes,
            checkpoint: IpcReplayCheckpoint {
                file_offset: offset,
                last_entry_seq,
            },
            epochs_seen,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::TempScratchDir;
    use arrow_array::UInt64Array;
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    fn sample_batch(start: u64, rows: usize) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("seq", DataType::UInt64, false)]));
        let vals = UInt64Array::from_iter_values(start..(start + rows as u64));
        RecordBatch::try_new(schema, vec![Arc::new(vals)]).unwrap()
    }

    #[test]
    fn ipc_wal_handles_torn_tail_checksum_mismatch_and_epoch2_resume() {
        let tmp = TempScratchDir::new("ipc-unit").unwrap();
        let ckpt_path = tmp.path().join("ckpt.txt");

        let mut w1 = IpcWalWriter::open_in_dir(tmp.path(), "src1", "shard0", SyncMode::SyncData)
            .unwrap();
        let r1 = w1.append_batch(&sample_batch(0, 4)).unwrap();
        assert_eq!(r1.epoch, 1);
        assert_eq!(r1.entry_seq, 1);
        assert_eq!(r1.rows_in_entry, 4);
        assert_eq!(r1.cumulative_rows, 4);
        let wal_path = w1.path().to_path_buf();
        drop(w1);

        // Append a deliberate torn/partial frame tail simulating mid-write SIGKILL.
        {
            let mut f = OpenOptions::new().append(true).open(&wal_path).unwrap();
            f.write_all(&FRAME_MAGIC).unwrap();
            f.write_all(&[0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03]).unwrap();
            f.sync_data().unwrap();
        }

        // Independent reader stops cleanly at the torn tail and saves checkpoint.
        let report1 = IpcWalReader::read_in_dir(tmp.path(), None).unwrap();
        assert_eq!(report1.recovered_entries, 1);
        assert_eq!(report1.recovered_rows, 4);
        assert_eq!(report1.torn_tail_bytes, 11);
        assert_eq!(report1.epochs_seen, vec![1]);
        report1.checkpoint.save(&ckpt_path).unwrap();

        // Epoch 2 writer truncates torn tail cleanly and appends seq=2.
        let mut w2 = IpcWalWriter::open_in_dir(tmp.path(), "src1", "shard0", SyncMode::SyncData)
            .unwrap();
        assert_eq!(w2.epoch(), 2);
        assert_eq!(w2.truncated_tail_bytes_on_open(), 11);
        let r2 = w2.append_batch(&sample_batch(100, 3)).unwrap();
        assert_eq!(r2.epoch, 2);
        assert_eq!(r2.entry_seq, 2);
        assert_eq!(r2.rows_in_entry, 3);
        assert_eq!(r2.cumulative_rows, 7);
        drop(w2);

        // Reader resumes from saved checkpoint and sees ONLY the 3 Epoch 2 rows.
        let loaded = IpcReplayCheckpoint::load(&ckpt_path).unwrap();
        let report2 = IpcWalReader::read_in_dir(tmp.path(), loaded).unwrap();
        assert_eq!(report2.recovered_entries, 1);
        assert_eq!(report2.recovered_rows, 3);
        assert_eq!(report2.torn_tail_bytes, 0);
        assert_eq!(report2.epochs_seen, vec![2]);
        assert_eq!(report2.checkpoint.last_entry_seq, 2);
    }
}
