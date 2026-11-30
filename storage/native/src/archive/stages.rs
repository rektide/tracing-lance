//! Local Lance 14.0.3 `put_if_absent` staging aliases, never occurrences.
use super::{ArchiveShardError, ArchiveView, Result, integrity, quiesced_suffix_is_empty, rotate, sync_commit, try_exclusive};
use crate::{
    CaptureId, RunRegistration, Source,
    wal::{physical_position, same_object, wal_dir, wal_dir_present, wal_object},
};
use rustix::fs::{AtFlags, Mode, OFlags, openat, statat, unlinkat};
use std::{
    collections::VecDeque,
    fs::{self, OpenOptions},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    time::{Duration, Instant},
};
use uuid::Uuid;

#[derive(Default)]
pub(super) struct Sweep {
    queue: VecDeque<CaptureId>,
    // Run-local deferrals; no file-descriptor cache across steps.
    wake: std::collections::BTreeMap<CaptureId, Instant>,
}

impl Sweep {
    pub(super) fn add(&mut self, run: CaptureId) {
        self.queue.push_back(run);
    }

    pub(super) async fn step(&mut self, source: &Source, view: &ArchiveView, budget: usize) -> Vec<std::result::Result<(), ArchiveShardError>> {
        let mut result = Vec::new();
        for _ in 0..budget.min(self.queue.len()) {
            let run = rotate(&mut self.queue);
            if self.wake.get(&run).is_some_and(|next| Instant::now() < *next) {
                continue;
            }
            let (delay, settled) = match collect(source, view, run).await {
                Ok(Status::Removed) => {
                    result.push(Ok(()));
                    (Duration::ZERO, false)
                }
                Ok(Status::Settled) => (Duration::ZERO, true),
                Ok(Status::Deferred) => (super::IDLE_POLL, false),
                Err(error) => {
                    result.push(Err(ArchiveShardError { run, error }));
                    (super::RETRY_BACKOFF, false)
                }
            };
            if settled {
                // No cooperative writer can ever claim this UUID again.
                self.queue.pop_back();
                self.wake.remove(&run);
            } else {
                self.wake.insert(run, Instant::now() + delay);
            }
        }
        result
    }
}

enum Status {
    Removed,
    Settled,
    Deferred,
}

async fn collect(source: &Source, view: &ArchiveView, run: CaptureId) -> Result<Status> {
    let guard = source.open_run(run)?;
    if !try_exclusive(&guard)? {
        return Ok(Status::Deferred);
    }
    source.original_guard(run, &guard)?;
    if source.run_registration(run).await? != RunRegistration::Registered {
        // Do not touch any files without an established native registration.
        return Ok(Status::Deferred);
    }
    let sample = source.wal_file(run, 1);
    let dirname = wal_dir(&sample);
    if !wal_dir_present(source, dirname)? {
        return Ok(Status::Settled);
    }
    let dir = OpenOptions::new()
        .read(true)
        .custom_flags((OFlags::NOFOLLOW | OFlags::DIRECTORY).bits() as i32)
        .open(dirname)?;
    let directory = dir.metadata()?;
    let through = view.coverage(run);
    let mut candidate = None;
    for item in fs::read_dir(dirname)? {
        let item = item?;
        let name = item.file_name();
        let Some(stage) = name.to_str().and_then(stage_position) else {
            continue;
        };
        candidate = Some((name, stage));
        break;
    }
    let Some((name, (entry, upload))) = candidate else {
        return Ok(Status::Settled);
    };
    // Do not delete with uncovered canonical work or a known hole. This
    // includes nonempty runs not yet archived, but permits stage-only slot 1.
    if !quiesced_suffix_is_empty(source, run, through)? {
        return Ok(Status::Deferred);
    }
    if entry > through.through_entry.saturating_add(1) {
        return Err(integrity("WAL stage beyond next possible entry"));
    }
    let file =
        fs::File::from(openat(&dir, name.as_os_str(), OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK, Mode::empty()).map_err(std::io::Error::from)?);
    let staged = file.metadata()?;
    if !staged.is_file() {
        return Err(integrity("non-regular WAL stage"));
    }
    let canonical = wal_object(source, run, entry)?;
    match (upload, canonical) {
        (true, _) if staged.nlink() == 1 => (), // Pre-rename file; never a canonical alias.
        (false, Some(ref m)) if same_object(&staged, m) && staged.nlink() == 2 && m.nlink() == 2 => (),
        (false, None) if staged.nlink() == 1 => {
            if entry <= through.through_entry {
                // The last alias may outlive canonical retirement. Check and
                // sync the covered range before losing even that possible copy.
                let commit = view.commit_at_entry(run, entry).ok_or_else(|| integrity("WAL stage has no covering receipt"))?;
                let (at, _) = view.reverify(commit).await?;
                sync_commit(source, &at, commit)?;
            }
        }
        _ => return Err(integrity("unexpected WAL stage link identity")),
    }
    source.original_guard(run, &guard)?;
    let at = fs::symlink_metadata(dirname)?;
    let current = statat(&dir, name.as_os_str(), AtFlags::SYMLINK_NOFOLLOW).map_err(std::io::Error::from)?;
    if !at.is_dir()
        || (at.dev(), at.ino()) != (directory.dev(), directory.ino())
        || rustix::fs::FileType::from_raw_mode(current.st_mode) != rustix::fs::FileType::RegularFile
        || current.st_dev != staged.dev()
        || current.st_ino != staged.ino()
        || current.st_nlink != staged.nlink()
        || current.st_size as u64 != staged.len()
        || current.st_mtime as i128 != i128::from(staged.mtime())
        || current.st_mtime_nsec as i128 != i128::from(staged.mtime_nsec())
    {
        return Err(integrity("WAL stage changed before unlink"));
    }
    unlinkat(&dir, name.as_os_str(), AtFlags::empty()).map_err(std::io::Error::from)?;
    dir.sync_all()?;
    Ok(Status::Removed)
}

/// Boolean is ObjectStore's inner upload (before it renames to Lance's stage).
pub(super) fn stage_position(name: &str) -> Option<(u64, bool)> {
    let (canonical, suffix) = name.split_once(".tmp.")?;
    let entry = physical_position(canonical)?;
    let (id, upload) = match suffix.split_once('#') {
        Some((id, n)) if n.parse::<i32>().ok().is_some_and(|i| i > 0 && i.to_string() == n) => (id, true),
        Some(_) => return None,
        None => (suffix, false),
    };
    let uuid = Uuid::parse_str(id).ok()?;
    (uuid.get_version_num() == 4 && uuid.simple().to_string() == id).then_some((entry, upload))
}
