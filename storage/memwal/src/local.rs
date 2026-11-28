use std::fs::{self, File, Metadata, OpenOptions, TryLockError};
use std::io::{ErrorKind, Read, Write};
use std::os::unix::fs::{DirBuilderExt, FileExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use lance_io::object_store::ObjectStore;
use object_store::local::LocalFileSystem;
use rustix::process::geteuid;
use sha2::{Digest, Sha256};
use tokio::runtime::Runtime;

use crate::{Error, Feed, MAX_ENTRY_BYTES, Result, backend};

const DESCRIPTOR: &str = "genesis";
const MAGIC: &[u8; 8] = b"tlwal/1\0";
// Protocol, feed UUID, segment UUID, hash of canonical root path,
// then the inode of each directory in the layout.
const DESCRIPTOR_BYTES: usize = 8 + 16 + 16 + 32 + 5 * 8;

fn existing_root(path: &Path) -> Result<PathBuf> {
    let canonical = fs::canonicalize(path).map_err(|e| match e.kind() {
        ErrorKind::NotFound => Error::NotInitialized,
        _ => Error::InvalidRoot,
    })?;
    if canonical.as_os_str() != path.as_os_str() {
        return Err(Error::InvalidRoot);
    }
    Ok(canonical)
}

fn private_dir(path: &Path) -> Result<Metadata> {
    let meta = fs::symlink_metadata(path).map_err(|e| match e.kind() {
        ErrorKind::NotFound => Error::NotInitialized,
        _ => Error::Storage,
    })?;
    if !meta.is_dir() || meta.uid() != geteuid().as_raw() || meta.mode() & 0o077 != 0 {
        return Err(Error::InvalidRoot);
    }
    Ok(meta)
}

fn try_lock(file: &File) -> Result<()> {
    file.try_lock().map_err(|e| match e {
        TryLockError::WouldBlock => Error::WriterBusy,
        _ => Error::Storage,
    })
}

pub(crate) fn lock(root: &Path) -> Result<File> {
    let path = existing_root(root)?;
    let expected = private_dir(&path)?;
    let guard = File::open(path).map_err(|_| Error::Storage)?;
    let actual = guard.metadata().map_err(|_| Error::Storage)?;
    if (actual.dev(), actual.ino()) != (expected.dev(), expected.ino()) {
        return Err(Error::InvalidRoot);
    }
    try_lock(&guard)?;
    Ok(guard)
}

pub(crate) fn initialize(path: &Path, feed: Feed) -> Result<()> {
    let parent = path.parent().ok_or(Error::InvalidRoot)?;
    let canonical_parent = existing_root(parent)?;
    let name = path.file_name().ok_or(Error::InvalidRoot)?;
    let parent_meta = fs::metadata(&canonical_parent).map_err(|_| Error::InvalidRoot)?;
    if !parent_meta.is_dir()
        || parent_meta.uid() != geteuid().as_raw()
        || parent_meta.mode() & 0o022 != 0
        || canonical_parent.join(name).as_os_str() != path.as_os_str()
    {
        return Err(Error::InvalidRoot);
    }
    let mut builder = fs::DirBuilder::new();
    builder.mode(0o700);
    builder.create(path).map_err(|e| match e.kind() {
        ErrorKind::AlreadyExists => Error::AlreadyInitialized,
        _ => Error::Storage,
    })?;
    let guard = lock(path)?;
    let layout = Root::layout(path, feed);
    for dir in &layout.dirs[1..] {
        builder.create(dir).map_err(|_| Error::Storage)?;
    }
    let bytes = layout.descriptor(feed)?;
    for dir in layout.dirs[1..].iter().rev() {
        sync_dir(dir)?;
    }
    let pending = path.join("genesis-pending");
    let mut file = OpenOptions::new()
        .mode(0o600)
        .create_new(true)
        .write(true)
        .open(&pending)
        .map_err(|_| Error::Storage)?;
    file.write_all(&bytes).map_err(|_| Error::Storage)?;
    file.sync_all().map_err(|_| Error::Storage)?;
    fs::rename(pending, path.join(DESCRIPTOR)).map_err(|_| Error::Storage)?;
    guard.sync_all().map_err(|_| Error::Storage)?;
    sync_dir(parent)
}

fn sync_dir(path: &Path) -> Result<()> {
    File::open(path).and_then(|dir| dir.sync_all()).map_err(|_| Error::Storage)
}

pub(crate) struct Root {
    // Rooted object-store paths and native audit paths must refer to the same
    // local directories. They cannot be moved/replaced while in use.
    dirs: [PathBuf; 5],
}

impl Root {
    fn layout(root: &Path, feed: Feed) -> Self {
        let mem_wal = root.join("_mem_wal");
        let shard = mem_wal.join(feed.segment.as_hyphenated().to_string());
        let wal = shard.join("wal");
        let manifest = shard.join("manifest");
        Self {
            dirs: [root.to_owned(), mem_wal, shard, wal, manifest],
        }
    }

    pub(crate) fn open(path: &Path, feed: Feed) -> Result<Self> {
        let root = Self::layout(&existing_root(path)?, feed);
        root.validate(feed)?;
        Ok(root)
    }

    fn descriptor(&self, feed: Feed) -> Result<[u8; DESCRIPTOR_BYTES]> {
        let mut bytes = [0; DESCRIPTOR_BYTES];
        bytes[..8].copy_from_slice(MAGIC);
        bytes[8..24].copy_from_slice(feed.generation.as_bytes());
        bytes[24..40].copy_from_slice(feed.segment.as_bytes());
        let mut root_hash = Sha256::new();
        root_hash.update(b"tracing-lance:tlwal/1:root\0");
        root_hash.update(self.dirs[0].as_os_str().as_encoded_bytes());
        bytes[40..72].copy_from_slice(&root_hash.finalize());
        let device = private_dir(&self.dirs[0])?.dev();
        for (dst, dir) in bytes[72..].as_chunks_mut::<8>().0.iter_mut().zip(&self.dirs) {
            let meta = private_dir(dir)?;
            if meta.dev() != device {
                return Err(Error::InvalidRoot);
            }
            dst.copy_from_slice(&meta.ino().to_be_bytes());
        }
        Ok(bytes)
    }

    fn validate(&self, feed: Feed) -> Result<()> {
        private_dir(&self.dirs[0])?;
        let path = self.dirs[0].join(DESCRIPTOR);
        let meta = fs::symlink_metadata(&path).map_err(|e| match e.kind() {
            ErrorKind::NotFound => Error::NotInitialized,
            _ => Error::Storage,
        })?;
        if !meta.is_file() || meta.len() != DESCRIPTOR_BYTES as u64 || meta.nlink() != 1 || meta.uid() != geteuid().as_raw() || meta.mode() & 0o077 != 0 {
            return Err(Error::InvalidRoot);
        }
        let mut actual = [0; DESCRIPTOR_BYTES];
        File::open(path).and_then(|mut f| f.read_exact(&mut actual)).map_err(|_| Error::Storage)?;
        // Compare the caller's identity before inspecting a shard path supplied
        // by that caller. In particular an unknown UUID isn't a new shard.
        if &actual[..8] != MAGIC || &actual[8..24] != feed.generation.as_bytes() || &actual[24..40] != feed.segment.as_bytes() {
            return Err(Error::FeedMismatch);
        }
        let expected = self.descriptor(feed).map_err(|e| match e {
            Error::NotInitialized => Error::WalGap,
            other => other,
        })?;
        if actual[40..72] != expected[40..72] {
            return Err(Error::InvalidRoot);
        }
        if actual[72..] != expected[72..] {
            return Err(Error::WalGap);
        }
        require_names(&self.dirs[0], &[Path::new(DESCRIPTOR), Path::new("_mem_wal")])?;
        require_names(&self.dirs[1], &[Path::new(self.dirs[2].file_name().ok_or(Error::InvalidRoot)?)])?;
        require_names(&self.dirs[2], &[Path::new("wal"), Path::new("manifest")])?;
        Ok(())
    }

    pub(crate) fn store(&self, rt: &Runtime) -> Result<Arc<ObjectStore>> {
        let rooted = LocalFileSystem::new_with_prefix(&self.dirs[0])
            .map_err(|_| Error::InvalidRoot)?
            .with_fsync(true);
        // Use Lance's registered generic file-store scheme, not `file:///`.
        // The latter stages a visible <slot>.arrow.tmp.<uuid>, which Lance
        // 14.0.3's own position discovery can mistake for an accepted slot
        // after process death. Here the actual backend is still the pinned
        // LocalFileSystem, using its fsync-enabled PutMode::Create and hidden
        // #N staging names instead of the extra Lance staging object.
        let (store, base) = backend(rt, ObjectStore::from_uri("file-object-store:///")).map_err(|_| Error::Storage)?;
        if store.is_local() || base != object_store::path::Path::default() {
            return Err(Error::Storage);
        }
        let mut store = Arc::try_unwrap(store).map_err(|_| Error::Storage)?;
        store.inner = Arc::new(rooted);
        Ok(Arc::new(store))
    }

    pub(crate) fn sync_wal(&self) -> Result<()> {
        sync_dir(&self.dirs[3])
    }

    pub(crate) fn tip(&self, feed: Feed) -> Result<u64> {
        self.validate(feed)?;
        let mut max = 0;
        let mut count = 0;
        for item in fs::read_dir(&self.dirs[3]).map_err(|_| Error::Storage)? {
            let item = item.map_err(|_| Error::Storage)?;
            let name = item.file_name();
            let name = name.to_str().ok_or(Error::InvalidEnvelope)?;
            let (name, staging) = match name.split_once('#') {
                Some((name, suffix)) if !suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_digit()) => (name, true),
                Some(_) => return Err(Error::InvalidEnvelope),
                None => (name, false),
            };
            let position = slot_position(name)?;
            // A killed conditional PUT can leave a staging name. It never
            // occupied a slot, even if the corresponding final link exists.
            if staging {
                continue;
            }
            max = max.max(position);
            count += 1;
        }
        // Filenames have exactly one encoding per positive position, so max
        // == count proves the listing contains every slot, in constant space.
        if max != count {
            return Err(Error::WalGap);
        }
        Ok(max)
    }

    pub(crate) fn check_entry(&self, position: u64) -> Result<()> {
        let path = self.dirs[3].join(format!("{:064b}.arrow", position.reverse_bits()));
        let meta = fs::symlink_metadata(&path).map_err(|e| match e.kind() {
            ErrorKind::NotFound => Error::WalGap,
            _ => Error::Storage,
        })?;
        if !meta.is_file() || meta.uid() != geteuid().as_raw() {
            return Err(Error::InvalidEnvelope);
        }
        if meta.len() > MAX_ENTRY_BYTES {
            return Err(Error::LimitExceeded);
        }
        // Arrow's stream reader can also accept bare EOF; require the modern
        // IPC EOS marker actually written by the pinned raw appender.
        let end = meta.len().checked_sub(8).ok_or(Error::InvalidEnvelope)?;
        let mut eos = [0; 8];
        File::open(path).and_then(|f| f.read_exact_at(&mut eos, end)).map_err(|_| Error::Storage)?;
        if eos != [0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0] {
            return Err(Error::InvalidEnvelope);
        }
        Ok(())
    }
}

fn require_names(dir: &Path, allowed: &[&Path]) -> Result<()> {
    for entry in fs::read_dir(dir).map_err(|_| Error::Storage)? {
        let entry = entry.map_err(|_| Error::Storage)?;
        if !allowed.contains(&Path::new(&entry.file_name())) {
            return Err(Error::InvalidRoot);
        }
    }
    Ok(())
}

fn slot_position(name: &str) -> Result<u64> {
    let stem = name.strip_suffix(".arrow").ok_or(Error::InvalidEnvelope)?;
    if stem.len() != 64 || !stem.bytes().all(|b| matches!(b, b'0' | b'1')) {
        return Err(Error::InvalidEnvelope);
    }
    match u64::from_str_radix(stem, 2).map(u64::reverse_bits) {
        Ok(position) if position > 0 => Ok(position),
        _ => Err(Error::InvalidEnvelope),
    }
}
