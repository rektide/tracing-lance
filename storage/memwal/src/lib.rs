//! Store bounded batches of opaque bytes in one private local Lance MemWAL shard.
//!
//! Use and drop on a blocking owner thread. The writer keeps the process guard
//! across all storage work. After `UnresolvedWrite`, check the stored prefix
//! before deciding what is missing. See the crate README for filesystem assumptions.

mod envelope;
mod local;

#[cfg(test)]
mod qualification;

use std::fmt;
use std::fs::File;
use std::future::Future;
use std::path::Path;
use std::sync::Arc;

use arrow_array::{Array, BinaryArray};
use lance::dataset::mem_wal::{ShardManifestStore, WalAppender, WalTailer};
use lance_io::object_store::ObjectStore;
use object_store::path::Path as ObjectPath;
use tokio::runtime::Runtime;
use tracing::instrument::WithSubscriber;
pub use uuid::Uuid;

pub use envelope::{MAX_BATCH_BYTES, MAX_BATCH_ROWS, MAX_ENTRY_BYTES, MAX_ROW_BYTES};

/// Safe classifications only. No path, payload, or backend error
/// chain is stored here. `UnresolvedWrite` never licenses an append retry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    InvalidRoot,
    NotInitialized,
    AlreadyInitialized,
    WriterBusy,
    FeedMismatch,
    EmptyBatch,
    LimitExceeded,
    InvalidEnvelope,
    WalGap,
    Storage,
    UnresolvedWrite,
}

impl Error {
    pub fn code(self) -> &'static str {
        match self {
            Self::InvalidRoot => "invalid_root",
            Self::NotInitialized => "not_initialized",
            Self::AlreadyInitialized => "already_initialized",
            Self::WriterBusy => "writer_busy",
            Self::FeedMismatch => "feed_mismatch",
            Self::EmptyBatch => "empty_batch",
            Self::LimitExceeded => "limit_exceeded",
            Self::InvalidEnvelope => "invalid_envelope",
            Self::WalGap => "wal_gap",
            Self::Storage => "storage_error",
            Self::UnresolvedWrite => "unresolved_write",
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code())
    }
}

impl std::error::Error for Error {}

type Result<T> = std::result::Result<T, Error>;

/// One operator-created feed generation and its only segment (also its shard).
/// Both UUIDs must be non-nil; the caller supplies identity even at reopen.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Feed {
    generation: Uuid,
    segment: Uuid,
}

impl Feed {
    pub fn new(generation: Uuid, segment: Uuid) -> Result<Self> {
        if generation.is_nil() || segment.is_nil() || generation == segment {
            return Err(Error::FeedMismatch);
        }
        Ok(Self { generation, segment })
    }
}

/// Last verified or acknowledged complete entry. Zero coordinates mean empty
/// explicit genesis. Empty is meaningful only for the intact append-only root.
#[derive(Default)]
pub struct Head {
    entry_position: u64,
    ordinal: u64,
    writer_epoch: u64,
}

impl Head {
    pub fn entry_position(&self) -> u64 {
        self.entry_position
    }
    pub fn ordinal(&self) -> u64 {
        self.ordinal
    }
}

/// One verified, complete replay unit. Bytes are borrowed for this callback.
pub struct Entry<'a> {
    pub entry_position: u64,
    pub first_ordinal: u64,
    payloads: &'a BinaryArray,
}

impl Entry<'_> {
    /// Opaque payloads in storage ordinal order, including repeats.
    pub fn rows(&self) -> impl ExactSizeIterator<Item = &[u8]> {
        (0..self.payloads.len()).map(|i| self.payloads.value(i))
    }
}

/// Explicit genesis only. `root` must not exist, and its existing parent must
/// be controlled by the operator. Interrupted genesis is not resumed in place.
pub fn initialize(root: &Path, feed: Feed) -> Result<()> {
    local::initialize(root, feed)
}

/// Check-only reader. It never claims an epoch or modifies storage.
pub struct Reader {
    root: local::Root,
    feed: Feed,
}

impl Reader {
    pub fn open(root: &Path, feed: Feed) -> Result<Self> {
        Ok(Self {
            root: local::Root::open(root, feed)?,
            feed,
        })
    }

    pub fn verify(&self) -> Result<Head> {
        self.scan(|_| {})
    }

    /// Scan an observed prefix from genesis with a fresh read-only `WalTailer`.
    /// At most one entry is decoded at a time. Calls made before any later
    /// error have received complete entries, not proof of a complete snapshot.
    /// This API is not the live follower loop or a consumer checkpoint store.
    pub fn scan(&self, on_entry: impl FnMut(&Entry)) -> Result<Head> {
        let rt = runtime()?;
        let store = self.root.store(&rt)?;
        self.scan_with(&rt, store, on_entry)
    }

    /// Verify exactly one observed final entry, refusing any other slot tip
    /// before decoding or calling `on_entry`. For immutable, sealed shards.
    pub fn scan_single(&self, on_entry: impl FnMut(&Entry)) -> Result<Head> {
        let rt = runtime()?;
        if self.root.tip(self.feed)? != 1 {
            return Err(Error::WalGap);
        }
        self.scan_through(&rt, self.root.store(&rt)?, 1, on_entry)
    }

    fn scan_with(&self, rt: &Runtime, store: Arc<ObjectStore>, on_entry: impl FnMut(&Entry)) -> Result<Head> {
        let tip = self.root.tip(self.feed)?;
        self.scan_through(rt, store, tip, on_entry)
    }

    fn scan_through(&self, rt: &Runtime, store: Arc<ObjectStore>, tip: u64, mut on_entry: impl FnMut(&Entry)) -> Result<Head> {
        let tailer = WalTailer::new(store, ObjectPath::default(), self.feed.segment);
        let mut head = Head::default();
        for position in 1..=tip {
            self.root.check_entry(position)?;
            let raw = backend(rt, tailer.read_entry(position))
                .map_err(|_| Error::InvalidEnvelope)?
                .ok_or(Error::WalGap)?;
            if raw.entry_position != position || raw.shard_id != self.feed.segment || raw.writer_epoch == 0 || raw.writer_epoch < head.writer_epoch {
                return Err(Error::InvalidEnvelope);
            }
            let entry = envelope::decode(self.feed, &head, position, &raw.batches)?;
            on_entry(&entry);
            head = Head {
                entry_position: position,
                ordinal: head.ordinal + entry.rows().len() as u64,
                writer_epoch: raw.writer_epoch,
            };
        }
        Ok(head)
    }
}

/// Exclusive process-owned writer. Do not fork with a live writer or bypass
/// the guard via raw Lance/FS operations. Dropping it settles the runtime
/// (including blocking filesystem work) before the guard file is closed.
pub struct Writer {
    appender: WalAppender,
    rt: Runtime,
    head: Head,
    feed: Feed,
    unresolved: bool,
    _guard: File, // Keep last: Rust drops fields in declaration order.
}

impl Writer {
    /// Lock the feed before checking its descriptor or reading any WAL. Verify
    /// the whole observed prefix before claiming an appender epoch.
    pub fn open(root: &Path, feed: Feed) -> Result<Self> {
        Self::open_with(root, feed, Ok)
    }

    fn open_with(root: &Path, feed: Feed, store_for_appender: impl FnOnce(Arc<ObjectStore>) -> Result<Arc<ObjectStore>>) -> Result<Self> {
        let guard = local::lock(root)?;
        let reader = Reader::open(root, feed)?;
        let rt = runtime()?;
        let head = reader.scan_with(&rt, reader.root.store(&rt)?, |_| {})?;
        let store = store_for_appender(reader.root.store(&rt)?)?;
        let base = ObjectPath::default();
        let manifests = ShardManifestStore::new(store.clone(), &base, feed.segment, 2);
        let latest = backend(&rt, manifests.refresh_latest()).map_err(|_| Error::Storage)?;
        if head.writer_epoch > latest.as_ref().map_or(0, |m| m.writer_epoch)
            || latest.is_some_and(|m| {
                m.shard_id != feed.segment
                    || m.shard_spec_id != 0
                    || m.writer_epoch == 0
                    || m.writer_epoch == u64::MAX
                    || m.version != m.writer_epoch
                    || m.current_generation != 1
                    || !m.sstables.is_empty()
                    || !m.shard_field_values.is_empty()
                    || m.replay_after_wal_entry_position != 0
                    || m.wal_entry_position_last_seen != 0
            })
        {
            return Err(Error::WalGap);
        }
        // A predecessor may have died after link but before directory fsync.
        // Adopt only the verified prefix, and sync that directory before resuming.
        reader.root.sync_wal()?;
        let appender = backend(&rt, WalAppender::open(store, base, feed.segment, 0)).map_err(|_| Error::Storage)?;
        Ok(Self {
            appender,
            rt,
            head,
            feed,
            unresolved: false,
            _guard: guard,
        })
    }

    /// Current verified/acknowledged head. Unavailable after an uncertain write.
    pub fn head(&self) -> Result<&Head> {
        if self.unresolved { Err(Error::UnresolvedWrite) } else { Ok(&self.head) }
    }

    /// Admit one nonempty bounded batch of byte strings in caller order. A validation
    /// error does not consume a slot; after an uncertain PUT this writer stays
    /// stopped until physically excluded and reopened against verified storage.
    pub fn append(&mut self, rows: &[&[u8]]) -> Result<&Head> {
        if self.unresolved {
            return Err(Error::UnresolvedWrite);
        }
        if tokio::runtime::Handle::try_current().is_ok() {
            return Err(Error::Storage);
        }
        let batch = envelope::encode(self.feed, &self.head, rows)?;
        let position = self.head.entry_position.checked_add(1).ok_or(Error::LimitExceeded)?;
        // Set this before effecting storage, including in case of unwinding.
        self.unresolved = true;
        let result = backend(&self.rt, self.appender.append(vec![batch]));
        match result {
            Ok(ack)
                if ack.shard_id == self.feed.segment
                    && ack.entry_position == position
                    && ack.num_batches == 1
                    && ack.num_rows == rows.len()
                    && ack.wal_bytes as u64 <= MAX_ENTRY_BYTES => {}
            _ => {
                tracing::warn!(code = Error::UnresolvedWrite.code(), "MemWAL writer stopped");
                return Err(Error::UnresolvedWrite);
            }
        }
        self.head = Head {
            entry_position: position,
            ordinal: self.head.ordinal + rows.len() as u64,
            writer_epoch: self.appender.writer_epoch(),
        };
        self.unresolved = false;
        tracing::debug!(position, ordinal = self.head.ordinal, "MemWAL entry accepted");
        Ok(&self.head)
    }
}

fn runtime() -> Result<Runtime> {
    if tokio::runtime::Handle::try_current().is_ok() {
        return Err(Error::Storage);
    }
    tokio::runtime::Builder::new_current_thread().enable_time().build().map_err(|_| Error::Storage)
}

fn backend<F: Future>(rt: &Runtime, future: F) -> F::Output {
    // Upstream spans and errors may carry paths, shard IDs, or backend text.
    // Raw MemWAL polls these operations inline; local blocking workers do not
    // themselves emit tracing events in the pinned object_store backend.
    rt.block_on(future.with_subscriber(tracing::subscriber::NoSubscriber::default()))
}
