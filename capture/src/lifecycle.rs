use crate::{Error, Result, Uuid, archive, now_us};
use serde::Serialize;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::ops::Deref;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::Path;
use tracing_lance_history::{Descriptor, Floor, Head, MAX_SEGMENT_ROWS, Phase, Point, Root as HistoryRoot, Seal};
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
fn mkdir(path: &Path) -> Result<()> {
    fs::DirBuilder::new().mode(0o700).create(path)?;
    Ok(())
}

/// Create an exclusive new capture root, including an empty queryable Lance table.
/// Call on a blocking thread outside a Tokio runtime. Save the non-nil generation
/// UUID in operator configuration for subsequent starts and reads.
pub fn initialize(path: &Path, id: Uuid) -> Result<()> {
    let result = initialize_inner(path, id);
    #[cfg(feature = "diagnostics")]
    crate::diagnostic::initialize(&result);
    result
}

fn initialize_inner(path: &Path, id: Uuid) -> Result<()> {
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
    write(path, "head", &Head::default())?;
    write(path, "floor", &Floor::default())?;
    archive::Table::new(path, id)?.create()?;
    write(path, "identity", &Descriptor::inspect(path, id)?)?;
    File::open(parent)?.sync_all()?;
    Ok(())
}

#[derive(Clone)]
pub(crate) struct Root(HistoryRoot);

impl Deref for Root {
    type Target = HistoryRoot;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Root {
    pub fn open(path: &Path, id: Uuid) -> Result<Self> {
        Ok(Self(HistoryRoot::open(path, id)?))
    }
    pub fn owner(&self) -> Result<File> {
        let f = File::open(self.path())?;
        f.try_lock().map_err(|_| Error::Busy)?;
        Ok(f)
    }
    fn prepare(&self, h: &mut Head) -> Result<()> {
        let seq = h.tip.seq.checked_add(1).ok_or(Error::History)?;
        let dir = self.segment_dir(seq);
        if h.phase == Phase::Idle {
            if dir.try_exists()? {
                return Err(Error::History);
            }
            h.phase = Phase::Preparing;
            write(self.path(), "head", h)?;
            #[cfg(test)]
            crate::qualification::cut(self.path(), "preparing");
        }
        if h.phase == Phase::Preparing {
            // Ready was never published: no append was permitted in this exact
            // reserved directory, even if the creator died inside genesis.
            if dir.try_exists()? {
                fs::remove_dir_all(&dir)?;
            }
            mkdir(&dir)?;
            File::open(self.path())?.sync_all()?;
            wal::initialize(&dir.join("data"), self.feed(seq)?)?;
            h.phase = Phase::Ready;
            write(self.path(), "head", h)?;
            #[cfg(test)]
            crate::qualification::cut(self.path(), "ready");
        }
        Ok(())
    }
    fn finish(&self, h: &mut Head, count: u64) -> Result<()> {
        if !(1..=MAX_SEGMENT_ROWS as u64).contains(&count) {
            return Err(Error::History);
        }
        let seq = h.tip.seq.checked_add(1).ok_or(Error::History)?;
        let s = Seal {
            generation: self.generation(),
            seq,
            previous: h.tip.end,
            end: h.tip.end.checked_add(count).ok_or(Error::History)?,
            sealed_us: now_us()?,
        };
        write(&self.segment_dir(seq), "seal", &s)?;
        #[cfg(test)]
        crate::qualification::cut(self.path(), "seal");
        h.tip = s.point();
        h.phase = Phase::Idle;
        write(self.path(), "head", h)
    }
    pub fn recover_active(&self) -> Result<Head> {
        let mut h = self.head()?;
        if h.phase != Phase::Idle {
            self.prepare(&mut h)?;
            let seq = h.tip.seq + 1;
            // Open under the genuine appender guard, verify and sync an entry
            // which may have become visible before any successful return.
            let w = wal::Writer::open(&self.segment_dir(seq).join("data"), self.feed(seq)?)?;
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
        let mut w = wal::Writer::open(&self.segment_dir(seq).join("data"), self.feed(seq)?)?;
        if w.head()?.entry_position() != 0 {
            return Err(Error::History);
        }
        let count = w.append(&rows.iter().map(Vec::as_slice).collect::<Vec<_>>())?.ordinal();
        #[cfg(test)]
        crate::qualification::cut(self.path(), "wal");
        self.finish(h, count)
    }
    // Single maintenance mutator only. Publish the new floor before touching any
    // bytes, while racing readers are excluded. Replay intent after death.
    pub fn retire(&self, seal: Seal) -> Result<bool> {
        let gate = File::open(self.path().join("read-gate"))?;
        match gate.try_lock() {
            Ok(()) => (),
            Err(std::fs::TryLockError::WouldBlock) => return Ok(false),
            Err(_) => return Err(Error::Io),
        }
        let f = self.floor()?;
        if f.deleting || f.point.seq.checked_add(1) != Some(seal.seq) || seal.previous != f.point.end {
            return Err(Error::History);
        }
        write(
            self.path(),
            "floor",
            &Floor {
                point: seal.point(),
                deleting: true,
            },
        )?;
        drop(gate);
        #[cfg(test)]
        crate::qualification::cut(self.path(), "retire");
        self.finish_delete(seal.point())?;
        Ok(true)
    }
    pub fn finish_delete(&self, p: Point) -> Result<()> {
        let dir = self.segment_dir(p.seq);
        if p.seq == 0 {
            return Err(Error::History);
        }
        if dir.try_exists()? {
            fs::remove_dir_all(dir)?;
        }
        File::open(self.path())?.sync_all()?;
        write(self.path(), "floor", &Floor { point: p, deleting: false })
    }
}
