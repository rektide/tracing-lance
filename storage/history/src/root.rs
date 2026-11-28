use crate::{Error, MAX_ROW_BYTES, MAX_SEGMENT_ROWS, Result, TraceRow, decode_rows};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::fs::{self, File, Metadata, OpenOptions, TryLockError};
use std::io::Read;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use tracing_lance_memwal as wal;
use uuid::Uuid;

const FORMAT: &str = "tracing-lance/1";
const REGISTER_BYTES: u64 = 16384;

fn regular(path: &Path) -> Result<(File, Metadata)> {
    let f = OpenOptions::new()
        .read(true)
        .custom_flags((rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32)
        .open(path)?;
    let m = f.metadata()?;
    if !m.is_file() {
        return Err(Error::History);
    }
    Ok((f, m))
}

fn read<T: DeserializeOwned>(path: &Path) -> Result<T> {
    let (file, meta) = regular(path)?;
    if meta.len() > REGISTER_BYTES {
        return Err(Error::History);
    }
    let mut buf = Vec::new();
    file.take(REGISTER_BYTES + 1).read_to_end(&mut buf)?;
    if buf.len() as u64 > REGISTER_BYTES {
        return Err(Error::History);
    }
    serde_json::from_slice(&buf).map_err(|_| Error::History)
}

#[derive(Serialize, Deserialize, PartialEq, Eq, Clone)]
pub struct Descriptor {
    format: String,
    id: Uuid,
    path: PathBuf,
    dev: u64,
    ino: u64,
    gate_ino: u64,
}
impl Descriptor {
    /// Inspect the newly-created local root and gate for capture initialization.
    pub fn inspect(path: &Path, id: Uuid) -> Result<Self> {
        Self::with_metadata(path, id, &Self::root_metadata(path, id)?)
    }

    fn root_metadata(path: &Path, id: Uuid) -> Result<Metadata> {
        if id.is_nil() || !path.is_absolute() || path.to_str().is_none() {
            return Err(Error::InvalidRoot);
        }
        let m = fs::symlink_metadata(path)?;
        if !m.is_dir() || m.uid() != rustix::process::geteuid().as_raw() || m.mode() & 0o077 != 0 || path.canonicalize()?.as_os_str() != path.as_os_str() {
            return Err(Error::InvalidRoot);
        }
        Ok(m)
    }

    fn with_metadata(path: &Path, id: Uuid, m: &Metadata) -> Result<Self> {
        let g = fs::symlink_metadata(path.join("read-gate")).map_err(|e| match e.kind() {
            std::io::ErrorKind::NotFound => Error::Binding,
            _ => e.into(),
        })?;
        if !g.is_file() || g.dev() != m.dev() {
            return Err(Error::Binding);
        }
        Ok(Self {
            format: FORMAT.into(),
            id,
            path: path.to_owned(),
            dev: m.dev(),
            ino: m.ino(),
            gate_ino: g.ino(),
        })
    }
}

#[derive(Default, Debug, Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
pub struct Point {
    pub seq: u64,
    pub end: u64,
}
impl Point {
    pub const ZERO: Self = Self { seq: 0, end: 0 };

    /// Check both coordinates, including the minimum and maximum ordinal
    /// distance implied by the number of segments.
    pub fn through(self, later: Self) -> Result<()> {
        let segments = later.seq.checked_sub(self.seq).ok_or(Error::History)?;
        let rows = later.end.checked_sub(self.end).ok_or(Error::History)?;
        if rows < segments || rows > segments.saturating_mul(MAX_SEGMENT_ROWS as u64) {
            return Err(Error::History);
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize, Default, PartialEq, Eq)]
pub enum Phase {
    #[default]
    Idle,
    Preparing,
    Ready,
}
#[derive(Serialize, Deserialize, Default)]
pub struct Head {
    pub tip: Point,
    pub phase: Phase,
}
#[derive(Serialize, Deserialize, Default)]
pub struct Floor {
    pub point: Point,
    pub deleting: bool,
}
#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
pub struct Seal {
    pub generation: Uuid,
    pub seq: u64,
    pub previous: u64,
    pub end: u64,
    pub sealed_us: u64,
}
impl Seal {
    pub fn point(self) -> Point {
        Point { seq: self.seq, end: self.end }
    }
    pub fn predecessor(self) -> Result<Point> {
        Ok(Point {
            seq: self.seq.checked_sub(1).ok_or(Error::History)?,
            end: self.previous,
        })
    }
    pub fn check(self, id: Uuid, seq: u64) -> Result<()> {
        if self.seq != seq || self.generation != id {
            return Err(Error::History);
        }
        let prev = self.predecessor()?;
        Point::ZERO.through(prev)?;
        prev.through(self.point())
    }
}

#[derive(Clone)]
pub struct Root(Descriptor);

pub enum GateRead {
    Contended,
    Observed {
        floor: Point,
        head: Point,
        /// `None` only if the requested sequence is already logically retired.
        seal: Option<Seal>,
        /// An owned WAL copy, only when the requested ordinal is in `seal`.
        payloads: Option<Vec<Vec<u8>>>,
    },
}

impl Root {
    pub fn open(path: &Path, id: Uuid) -> Result<Self> {
        let meta = Descriptor::root_metadata(path, id)?;
        let stored: Descriptor = read(&path.join("identity"))?;
        if stored.format != FORMAT {
            return Err(Error::History);
        }
        if stored.id != id {
            return Err(Error::Generation);
        }
        let expected = Descriptor::with_metadata(path, id, &meta)?;
        if stored != expected {
            return Err(Error::Binding);
        }
        let root = Self(expected);
        root.gate()?;
        Ok(root)
    }
    pub fn path(&self) -> &Path {
        &self.0.path
    }
    pub fn generation(&self) -> Uuid {
        self.0.id
    }
    pub fn recheck(&self) -> Result<()> {
        let actual = Self::open(self.path(), self.generation()).map_err(|e| match e {
            Error::InvalidRoot | Error::Missing => Error::Binding,
            other => other,
        })?;
        if self.0 != actual.0 {
            return Err(Error::Binding);
        }
        Ok(())
    }
    fn gate(&self) -> Result<File> {
        let (gate, m) = regular(&self.path().join("read-gate"))?;
        if (m.dev(), m.ino()) != (self.0.dev, self.0.gate_ino) {
            return Err(Error::Binding);
        }
        Ok(gate)
    }
    pub fn head(&self) -> Result<Head> {
        let h: Head = read(&self.path().join("head"))?;
        Point::ZERO.through(h.tip)?;
        Ok(h)
    }
    pub fn floor(&self) -> Result<Floor> {
        let f: Floor = read(&self.path().join("floor"))?;
        Point::ZERO.through(f.point)?;
        if f.deleting && f.point == Point::ZERO {
            return Err(Error::History);
        }
        Ok(f)
    }
    pub fn segment_dir(&self, seq: u64) -> PathBuf {
        self.path().join(format!("segment-{seq:016x}"))
    }
    pub fn feed(&self, seq: u64) -> Result<wal::Feed> {
        let id = self.generation();
        let bits = id.as_u128() ^ (1u128 << 127 | u128::from(seq));
        Ok(wal::Feed::new(id, Uuid::from_u128(if bits == 0 { 1u128 << 126 } else { bits }))?)
    }
    /// Caller must exclude retirement or otherwise guarantee retention.
    pub fn seal(&self, seq: u64) -> Result<Seal> {
        let s: Seal = read(&self.segment_dir(seq).join("seal"))?;
        s.check(self.generation(), seq)?;
        Ok(s)
    }
    fn payloads(&self, seal: Seal) -> Result<Vec<Vec<u8>>> {
        seal.check(self.generation(), seal.seq)?;
        let count = (seal.end - seal.previous) as usize;
        let mut rows = None;
        let classify = |e| if e == wal::Error::Storage { Error::Io } else { Error::Wal(e) };
        let head = wal::Reader::open(&self.segment_dir(seal.seq).join("data"), self.feed(seal.seq)?)
            .map_err(classify)?
            .scan_single(|entry| {
                if entry.first_ordinal == 1 && entry.rows().len() == count && entry.rows().all(|row| row.len() <= MAX_ROW_BYTES) {
                    rows = Some(entry.rows().map(<[u8]>::to_vec).collect());
                }
            })
            .map_err(classify)?;
        if head.ordinal() != count as u64 {
            return Err(wal::Error::InvalidEnvelope.into());
        }
        rows.ok_or_else(|| wal::Error::InvalidEnvelope.into())
    }
    /// Caller must exclude retirement or otherwise guarantee retention.
    pub fn rows_with_bytes(&self, seal: Seal) -> Result<(Vec<TraceRow>, u64)> {
        let rows = self.payloads(seal)?;
        let bytes = rows.iter().map(|r| r.len() as u64).sum();
        Ok((decode_rows(&rows)?, bytes))
    }
    pub fn rows(&self, seal: Seal) -> Result<Vec<TraceRow>> {
        Ok(self.rows_with_bytes(seal)?.0)
    }
    /// Exactly one nonblocking gate acquisition, checking the candidate against
    /// the current floor and head. No table I/O, JSON decoding, or caller code
    /// runs while the gate is held.
    pub fn try_hot(&self, seq: u64, ordinal: Option<u64>) -> Result<GateRead> {
        self.recheck()?;
        let gate = self.gate()?;
        match gate.try_lock_shared() {
            Ok(()) => (),
            Err(TryLockError::WouldBlock) => return Ok(GateRead::Contended),
            Err(TryLockError::Error(e)) => return Err(e.into()),
        }
        let floor = self.floor()?.point;
        let head = self.head()?.tip;
        floor.through(head)?;
        let mut seal = None;
        let mut payloads = None;
        if seq > floor.seq {
            if seq > head.seq {
                return Err(Error::History);
            }
            let s = self
                .seal(seq)
                .map_err(|e| if e == Error::Missing { Error::Wal(wal::Error::WalGap) } else { e })?;
            floor.through(s.predecessor()?)?;
            s.point().through(head)?;
            if ordinal.is_some_and(|n| s.previous < n && n <= s.end) {
                payloads = Some(self.payloads(s)?);
            }
            seal = Some(s);
        }
        drop(gate);
        Ok(GateRead::Observed { floor, head, seal, payloads })
    }
}

pub struct HotBatch {
    pub segment: u64,
    pub first_ordinal: u64,
    pub rows: Vec<TraceRow>,
}
/// Copy one complete sealed segment after `after_segment`. A retired range
/// returns `Gap`; use `tracing-lance-reader` to read a contiguous suffix.
pub fn read_hot(path: &Path, id: Uuid, after_segment: u64) -> Result<Option<HotBatch>> {
    let root = Root::open(path, id)?;
    let gate = root.gate()?;
    gate.lock_shared()?;
    let floor = root.floor()?.point;
    let head = root.head()?.tip;
    floor.through(head)?;
    if after_segment < floor.seq {
        return Err(Error::Gap(floor.seq));
    }
    if after_segment > head.seq {
        return Err(Error::History);
    }
    if after_segment == head.seq {
        return Ok(None);
    }
    let s = root.seal(after_segment + 1)?;
    floor.through(s.predecessor()?)?;
    s.point().through(head)?;
    let payloads = root.payloads(s)?;
    drop(gate);
    Ok(Some(HotBatch {
        segment: s.seq,
        first_ordinal: s.previous + 1,
        rows: decode_rows(&payloads)?,
    }))
}
