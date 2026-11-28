use crate::{Error, Result, TraceRow, Uuid, archive, now_us};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use tracing_lance_memwal as wal;

fn write<T: Serialize>(dir: &Path, name: &str, state: &T) -> Result<()> {
    // Each named register has exactly one mutator. A crash before rename
    // leaves only a disposable staging file for that register.
    let tmp = dir.join(format!("{name}.stage"));
    let mut file = OpenOptions::new().create(true).mode(0o600).truncate(true).write(true).open(&tmp)?;
    file.write_all(&serde_json::to_vec(state).map_err(|_| Error::History)?)?;
    file.sync_all()?;
    fs::rename(tmp, dir.join(name))?;
    File::open(dir)?.sync_all()?;
    Ok(())
}
fn read<T: DeserializeOwned>(path: PathBuf) -> Result<T> {
    if !fs::symlink_metadata(&path)?.is_file() || fs::metadata(&path)?.len() > 16384 {
        return Err(Error::History);
    }
    serde_json::from_slice(&fs::read(path)?).map_err(|_| Error::History)
}
fn mkdir(path: &Path) -> Result<()> {
    fs::DirBuilder::new().mode(0o700).create(path)?;
    Ok(())
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct Descriptor {
    format: String,
    id: Uuid,
    path: PathBuf,
    dev: u64,
    ino: u64,
    gate_ino: u64,
}
#[derive(Clone)]
pub(crate) struct Root {
    pub path: PathBuf,
    pub id: Uuid,
}
#[derive(Serialize, Deserialize, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Point {
    pub seq: u64,
    pub end: u64,
}
#[derive(Serialize, Deserialize, Default, PartialEq, Eq)]
enum Phase {
    #[default]
    Idle,
    Preparing,
    Ready,
}
#[derive(Serialize, Deserialize, Default)]
pub(crate) struct Head {
    pub tip: Point,
    phase: Phase,
}
#[derive(Serialize, Deserialize, Default)]
pub(crate) struct Floor {
    pub point: Point,
    pub deleting: bool,
}
#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Seal {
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
}

/// Create an exclusive new capture root, including an empty queryable Lance table.
pub fn initialize(path: &Path, id: Uuid) -> Result<()> {
    let parent = path.parent().ok_or(Error::Invalid)?;
    let p = fs::metadata(parent)?;
    if id.is_nil()
        || parent.canonicalize()?.as_os_str() != parent.as_os_str()
        || path.file_name().is_none()
        || parent.join(path.file_name().unwrap()).as_os_str() != path.as_os_str()
        || p.uid() != rustix::process::geteuid().as_raw()
        || p.mode() & 0o022 != 0
        || path.to_str().is_none()
        || tokio::runtime::Handle::try_current().is_ok()
    {
        return Err(Error::Invalid);
    }
    mkdir(path)?;
    let guard = File::open(path)?;
    guard.try_lock().map_err(|_| Error::Busy)?;
    File::create_new(path.join("read-gate"))?.sync_all()?;
    let root = Root { path: path.to_owned(), id };
    write(path, "head", &Head::default())?;
    write(path, "floor", &Floor::default())?;
    archive::Table::new(&root)?.create()?;
    write(path, "identity", &root.descriptor()?)?;
    File::open(parent)?.sync_all()?;
    Ok(())
}

impl Root {
    fn descriptor(&self) -> Result<Descriptor> {
        let m = fs::symlink_metadata(&self.path)?;
        if !m.is_dir()
            || m.uid() != rustix::process::geteuid().as_raw()
            || m.mode() & 0o077 != 0
            || self.path.canonicalize()?.as_os_str() != self.path.as_os_str()
        {
            return Err(Error::Invalid);
        }
        let g = fs::symlink_metadata(self.path.join("read-gate"))?;
        if !g.is_file() || g.dev() != m.dev() {
            return Err(Error::History);
        }
        Ok(Descriptor {
            format: "tracing-lance/1".into(),
            id: self.id,
            path: self.path.clone(),
            dev: m.dev(),
            ino: m.ino(),
            gate_ino: g.ino(),
        })
    }
    pub fn open(path: &Path, id: Uuid) -> Result<Self> {
        let r = Root { path: path.to_owned(), id };
        if r.descriptor()? != read(r.path.join("identity"))? {
            return Err(Error::History);
        }
        Ok(r)
    }
    pub fn owner(&self) -> Result<File> {
        let f = File::open(&self.path)?;
        f.try_lock().map_err(|_| Error::Busy)?;
        Ok(f)
    }
    pub fn head(&self) -> Result<Head> {
        read(self.path.join("head"))
    }
    pub fn floor(&self) -> Result<Floor> {
        read(self.path.join("floor"))
    }
    fn dir(&self, seq: u64) -> PathBuf {
        self.path.join(format!("segment-{seq:016x}"))
    }
    fn feed(&self, seq: u64) -> Result<wal::Feed> {
        // Version-4 generation is not required; ensure derived shard is never nil.
        let bits = self.id.as_u128() ^ (1u128 << 127 | u128::from(seq));
        Ok(wal::Feed::new(self.id, Uuid::from_u128(if bits == 0 { 1u128 << 126 } else { bits }))?)
    }
    pub fn seal(&self, seq: u64) -> Result<Seal> {
        let s: Seal = read(self.dir(seq).join("seal"))?;
        if s.seq != seq || s.generation != self.id || s.end.checked_sub(s.previous).is_none_or(|n| !(1..=64).contains(&n)) {
            return Err(Error::History);
        }
        Ok(s)
    }
    fn prepare(&self, h: &mut Head) -> Result<()> {
        let seq = h.tip.seq.checked_add(1).ok_or(Error::History)?;
        let dir = self.dir(seq);
        if h.phase == Phase::Idle {
            if dir.try_exists()? {
                return Err(Error::History);
            }
            h.phase = Phase::Preparing;
            write(&self.path, "head", h)?;
        }
        if h.phase == Phase::Preparing {
            // Ready was never published: no append was permitted in this exact
            // reserved directory, even if the creator died inside genesis.
            if dir.try_exists()? {
                fs::remove_dir_all(&dir)?;
            }
            mkdir(&dir)?;
            File::open(&self.path)?.sync_all()?;
            wal::initialize(&dir.join("data"), self.feed(seq)?)?;
            h.phase = Phase::Ready;
            write(&self.path, "head", h)?;
        }
        Ok(())
    }
    fn finish(&self, h: &mut Head, count: u64) -> Result<()> {
        if !(1..=64).contains(&count) {
            return Err(Error::History);
        }
        let seq = h.tip.seq.checked_add(1).ok_or(Error::History)?;
        let s = Seal {
            generation: self.id,
            seq,
            previous: h.tip.end,
            end: h.tip.end.checked_add(count).ok_or(Error::History)?,
            sealed_us: now_us()?,
        };
        write(&self.dir(seq), "seal", &s)?;
        h.tip = s.point();
        h.phase = Phase::Idle;
        write(&self.path, "head", h)
    }
    pub fn recover_active(&self) -> Result<Head> {
        let mut h = self.head()?;
        if h.phase != Phase::Idle {
            self.prepare(&mut h)?;
            let seq = h.tip.seq + 1;
            // Open under the genuine appender guard, verify and sync an entry
            // which may have become visible before any successful return.
            let w = wal::Writer::open(&self.dir(seq).join("data"), self.feed(seq)?)?;
            match w.head()?.entry_position() {
                0 => (),
                1 => self.finish(&mut h, w.head()?.ordinal())?,
                _ => return Err(Error::History),
            }
        }
        Ok(h)
    }
    // Reconstruct the byte trigger during the already-required retained-prefix
    // check, using the original payload lengths, not reserialized JSON or IPC size.
    pub fn verify_retained(&self, tip: Point, archived: Point) -> Result<u64> {
        let f = self.floor()?.point;
        if f.seq > tip.seq || f.end > tip.end {
            return Err(Error::History);
        }
        let mut p = f;
        let mut pending_bytes = 0u64;
        while p.seq < tip.seq {
            let s = self.seal(p.seq + 1)?;
            if s.previous != p.end {
                return Err(Error::History);
            }
            let (_, bytes) = self.rows_with_bytes(s)?;
            if s.seq > archived.seq {
                pending_bytes = pending_bytes.checked_add(bytes).ok_or(Error::History)?;
            }
            p = s.point();
        }
        if p != tip {
            return Err(Error::History);
        }
        Ok(pending_bytes)
    }
    pub fn append(&self, h: &mut Head, rows: &[Vec<u8>]) -> Result<()> {
        self.prepare(h)?;
        let seq = h.tip.seq + 1;
        let mut w = wal::Writer::open(&self.dir(seq).join("data"), self.feed(seq)?)?;
        if w.head()?.entry_position() != 0 {
            return Err(Error::History);
        }
        let count = w.append(&rows.iter().map(Vec::as_slice).collect::<Vec<_>>())?.ordinal();
        #[cfg(test)]
        crate::qualification::cut(&self.path, "wal");
        self.finish(h, count)
    }
    pub fn rows(&self, seal: Seal) -> Result<Vec<TraceRow>> {
        Ok(self.rows_with_bytes(seal)?.0)
    }
    pub fn rows_with_bytes(&self, seal: Seal) -> Result<(Vec<TraceRow>, u64)> {
        let mut rows = Ok(Vec::new());
        let mut entries = 0;
        let mut bytes = 0;
        let head = wal::Reader::open(&self.dir(seal.seq).join("data"), self.feed(seal.seq)?)?.scan(|entry| {
            entries += 1;
            if entries == 1 && entry.first_ordinal == 1 {
                rows = entry
                    .rows()
                    .map(|b| {
                        bytes += b.len() as u64;
                        serde_json::from_slice(b).map_err(|_| Error::History)
                    })
                    .collect();
            }
        })?;
        if entries != 1 || head.ordinal() != seal.end - seal.previous {
            return Err(Error::History);
        }
        Ok((rows?, bytes))
    }
    // Single maintenance mutator only. Publish the new floor before touching any
    // bytes, while racing read_hot callers are excluded. Replay intent after death.
    pub fn retire(&self, seal: Seal) -> Result<bool> {
        let gate = File::open(self.path.join("read-gate"))?;
        match gate.try_lock() {
            Ok(()) => (),
            Err(std::fs::TryLockError::WouldBlock) => return Ok(false),
            Err(_) => return Err(Error::Io),
        }
        let f = self.floor()?;
        if f.deleting || seal.seq != f.point.seq + 1 || seal.previous != f.point.end {
            return Err(Error::History);
        }
        write(
            &self.path,
            "floor",
            &Floor {
                point: seal.point(),
                deleting: true,
            },
        )?;
        drop(gate);
        #[cfg(test)]
        crate::qualification::cut(&self.path, "retire");
        self.finish_delete(seal.point())?;
        Ok(true)
    }
    pub fn finish_delete(&self, p: Point) -> Result<()> {
        let dir = self.dir(p.seq);
        if p.seq == 0 {
            return Err(Error::History);
        }
        if dir.try_exists()? {
            fs::remove_dir_all(dir)?;
        }
        File::open(&self.path)?.sync_all()?;
        write(&self.path, "floor", &Floor { point: p, deleting: false })
    }
}

pub struct HotBatch {
    pub segment: u64,
    pub first_ordinal: u64,
    pub rows: Vec<TraceRow>,
}
/// Read one sealed segment after `after_segment`. On `Gap`, the requested
/// prefix has retired to the table; never silently jump to the hot floor.
pub fn read_hot(path: &Path, id: Uuid, after_segment: u64) -> Result<Option<HotBatch>> {
    let r = Root::open(path, id)?;
    let gate = File::open(r.path.join("read-gate"))?;
    gate.lock_shared()?;
    let floor = r.floor()?.point.seq;
    if after_segment < floor {
        return Err(Error::Gap(floor));
    }
    let tip = r.head()?.tip.seq;
    if after_segment > tip {
        return Err(Error::History);
    }
    if after_segment == tip {
        return Ok(None);
    }
    let s = r.seal(after_segment + 1)?;
    Ok(Some(HotBatch {
        segment: s.seq,
        first_ordinal: s.previous + 1,
        rows: r.rows(s)?,
    }))
}
