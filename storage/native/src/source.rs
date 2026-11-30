use crate::{CaptureId, Error, Result, SourceId, TableLayout, integrity, invalid};
use arrow_array::{RecordBatch, RecordBatchIterator};
use arrow_schema::{Schema, SchemaRef};
use lance::{
    dataset::{
        Dataset, WriteParams,
        mem_wal::{DatasetMemWalExt, WalAppender, WalTailer, util::wal_entry_filename},
        transaction::Operation,
    },
    index::DatasetIndexExt,
};
use lance_io::object_store::{ObjectStore, ObjectStoreParams, WrappingObjectStore};
use lance_table::system_index::mem_wal::{MEM_WAL_INDEX_NAME, load_mem_wal_index_details};
use rustix::fs::{FlockOperation, flock};
use std::{
    fs::{self, DirBuilder, File, OpenOptions},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::runtime::{Builder, Handle, Runtime};
use uuid::Uuid;

pub(crate) const GENESIS_VERSION: u64 = 2;
const CONTROL: &str = "_tracing_lance";
const FORMAT: &str = "tracing-lance.format";
const SOURCE: &str = "tracing-lance.source-id";
const CODEC: &str = "tracing-lance.fields-codec";
const LOCATION: &str = "tracing-lance.canonical-location";
const FORMAT_VALUE: &str = "native/2";

/// Advisory directory-change sample. Equality does not prove unchanged storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChangeProbe {
    archive: DirStamp,
    membership: Option<DirStamp>,
    run: Option<RunProbe>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RunProbe {
    id: CaptureId,
    manifest: Option<DirStamp>,
    wal: Option<DirStamp>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DirStamp {
    dev: u64,
    ino: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}

/// A previously provisioned table, bound to its expected incarnation and schema.
#[derive(Clone, Debug)]
pub struct Source {
    path: PathBuf,
    id: SourceId,
    layout: TableLayout,
    schema: SchemaRef,
    root: (u64, u64),
    #[cfg(feature = "read-diagnostics")]
    pub(crate) reads: Arc<crate::read_metrics::Counters>,
}

impl Source {
    /// Provision an empty table, refusing every preexisting final directory.
    pub fn create(path: impl AsRef<Path>, layout: TableLayout) -> Result<Self> {
        let rt = local_runtime()?;
        let path = path.as_ref();
        let name = path.file_name().ok_or_else(|| invalid("table directory name"))?;
        let parent = path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or_else(|| Path::new("."));
        let parent = parent.canonicalize()?;
        let path = parent.join(name);
        let location = path_str(&path)?;
        let id = SourceId(Uuid::new_v4());
        let schema = Arc::new(
            layout.schema().with_metadata(
                [
                    (FORMAT.into(), FORMAT_VALUE.into()),
                    (SOURCE.into(), id.to_string()),
                    (CODEC.into(), layout.codec().into()),
                    (LOCATION.into(), location.to_owned()),
                ]
                .into(),
            ),
        );
        make_private_dir(&path)?;
        let root = root_identity(&path)?;
        let source = Self {
            path,
            id,
            layout,
            schema,
            root,
            #[cfg(feature = "read-diagnostics")]
            reads: Arc::default(),
        };
        make_private_dir(&source.control())?;
        make_private_dir(&source.control().join("runs"))?;
        create_file(&source.control().join("maintenance.lock"))?.sync_all()?;
        sync_dir(&source.control())?;
        sync_dir(&source.path)?;
        sync_dir(&parent)?;
        rt.block_on(async {
            let schema = source.schema.clone();
            let reader = RecordBatchIterator::new([Ok(RecordBatch::new_empty(schema.clone()))], schema);
            let mut dataset = Dataset::write(
                reader,
                source.uri(),
                Some(WriteParams {
                    skip_auto_cleanup: true,
                    ..Default::default()
                }),
            )
            .await?;
            dataset.initialize_mem_wal().maintained_indexes(std::iter::empty::<&str>()).execute().await?;
            // Reopen before declaring setup complete; no independent completion log.
            let dataset = source.open_dataset().await?;
            source.validate_genesis(&dataset).await?;
            Ok::<_, Error>(())
        })?;
        Ok(source)
    }

    pub fn open(path: impl AsRef<Path>, expected: SourceId) -> Result<Self> {
        let rt = local_runtime()?;
        rt.block_on(Self::open_async(path.as_ref(), expected))
    }

    pub async fn open_async(path: &Path, expected: SourceId) -> Result<Self> {
        let path = path.canonicalize()?;
        let root = root_identity(&path)?;
        let dataset = Dataset::open(path_str(&path)?).await?;
        let schema = Arc::new(Schema::from(dataset.schema()));
        let layout = TableLayout::bind(&schema)?;
        let source = Self {
            path,
            id: expected,
            layout,
            schema,
            root,
            #[cfg(feature = "read-diagnostics")]
            reads: Arc::default(),
        };
        source.ensure_dataset(&dataset)?;
        check_private_dir(&source.control())?;
        check_private_dir(&source.control().join("runs"))?;
        open_file(&source.control().join("maintenance.lock"))?;
        source.validate_genesis(&dataset).await?;
        Ok(source)
    }

    pub fn id(&self) -> SourceId {
        self.id
    }

    #[cfg(feature = "read-diagnostics")]
    pub fn read_metrics(&self) -> crate::ReadMetrics {
        self.reads.snapshot()
    }

    /// Check shared namespace/binding after a potentially run-local error.
    /// An absent (never initialized) shard namespace is permitted.
    pub fn check_read_namespace(&self) -> Result<()> {
        self.check_bound_root()?;
        self.check_registration_root()?;
        self.membership_stamp()?;
        Ok(())
    }
    pub fn path(&self) -> &Path {
        &self.path
    }
    pub fn layout(&self) -> &TableLayout {
        &self.layout
    }
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub(crate) fn uri(&self) -> &str {
        self.path.to_str().expect("checked local path")
    }
    fn control(&self) -> PathBuf {
        self.path.join(CONTROL)
    }
    fn run_path(&self, run: CaptureId) -> PathBuf {
        self.control().join("runs").join(run.to_string())
    }

    pub async fn open_dataset(&self) -> Result<Dataset> {
        self.check_bound_root()?;
        if self.path.canonicalize()? != self.path {
            return Err(invalid("table moved"));
        }
        let dataset = Dataset::open(self.uri()).await?;
        self.ensure_dataset(&dataset)?;
        Ok(dataset)
    }

    pub(crate) fn check_bound_root(&self) -> Result<()> {
        if root_identity(&self.path)? != self.root {
            return Err(invalid("source root replaced"));
        }
        Ok(())
    }

    /// Cheap, advisory poll (constant directory stats). Periodically refresh
    /// the archive and registrations authoritatively even on equal samples.
    pub fn probe_changes(&self, run: Option<CaptureId>) -> Result<ChangeProbe> {
        let archive = self.archive_stamp()?;
        let membership = self.membership_stamp()?;
        let run = run.map(|id| self.run_probe(id, membership)).transpose()?;
        Ok(ChangeProbe { archive, membership, run })
    }

    pub(crate) fn run_probe(&self, id: CaptureId, membership: Option<DirStamp>) -> Result<RunProbe> {
        let shard = self.shard_dir(id);
        let (manifest, wal) = if membership.is_some() && dir_stamp(&shard)?.is_some() {
            (dir_stamp(&shard.join("manifest"))?, dir_stamp(&shard.join("wal"))?)
        } else {
            (None, None)
        };
        Ok(RunProbe { id, manifest, wal })
    }

    pub(crate) fn archive_stamp(&self) -> Result<DirStamp> {
        self.check_bound_root()?;
        dir_stamp(&self.path.join("_versions"))?.ok_or_else(|| integrity("missing archive version directory"))
    }

    pub(crate) fn membership_stamp(&self) -> Result<Option<DirStamp>> {
        self.check_bound_root()?;
        dir_stamp(&self.path.join("_mem_wal"))
    }

    pub(crate) fn ensure_dataset(&self, dataset: &Dataset) -> Result<()> {
        let schema = Schema::from(dataset.schema());
        let metadata = schema.metadata();
        let is = |k, v: &str| metadata.get(k).is_some_and(|s| s == v);
        if !is(FORMAT, FORMAT_VALUE)
            || !is(SOURCE, &self.id.to_string())
            || !is(LOCATION, self.uri())
            || !is(CODEC, self.layout.codec())
            || self.id.0.get_version_num() != 4
            || dataset.branch_location().branch.is_some()
            || schema != *self.schema
            || !dataset.schema().unenforced_primary_key().is_empty()
        {
            return Err(invalid("source ID, location, format, branch or schema changed"));
        }
        Ok(())
    }

    pub(crate) async fn validate_genesis(&self, dataset: &Dataset) -> Result<()> {
        if dataset.manifest().version < GENESIS_VERSION {
            return Err(integrity("MemWAL setup incomplete"));
        }
        let empty = dataset.checkout_version(1).await?;
        let configured = dataset.checkout_version(GENESIS_VERSION).await?;
        self.ensure_dataset(&empty)?;
        self.ensure_dataset(&configured)?;
        if !empty.manifest().fragments.is_empty() || !configured.manifest().fragments.is_empty() || !empty.load_indices().await?.is_empty() {
            return Err(integrity("nonempty genesis"));
        }
        let tx = empty.read_transaction().await?.ok_or_else(|| integrity("missing creation transaction"))?;
        match tx.operation {
            Operation::Overwrite { fragments, .. } if tx.read_version == 0 && fragments.is_empty() => {}
            _ => return Err(integrity("invalid creation transaction")),
        }
        let tx = configured
            .read_transaction()
            .await?
            .ok_or_else(|| integrity("missing MemWAL setup transaction"))?;
        let indices = configured.load_indices().await?;
        match tx.operation {
            Operation::CreateIndex { new_indices, removed_indices }
                if tx.read_version == 1
                    && removed_indices.is_empty()
                    && new_indices.len() == 1
                    && indices.len() == 1
                    && new_indices[0].uuid == indices[0].uuid
                    && indices[0].name == MEM_WAL_INDEX_NAME => {}
            _ => return Err(integrity("invalid MemWAL setup transaction")),
        }
        let detail = load_mem_wal_index_details(indices[0].clone())?;
        if detail.num_shards != 0
            || !detail.sharding_specs.is_empty()
            || detail.maintain_all_indexes
            || !detail.maintained_indexes.is_empty()
            || detail.inline_snapshots.is_some()
            || !detail.compacted_sstables.is_empty()
            || !detail.index_catchup.is_empty()
            || !detail.writer_config_defaults.is_empty()
        {
            return Err(integrity("not a keyless manual-routing MemWAL index"));
        }
        Ok(())
    }

    /// Raw native diagnostic handle; not a verified reader interface.
    #[doc(hidden)]
    pub async fn wal_tailer(&self, run: CaptureId) -> Result<WalTailer> {
        let (store, base) = ObjectStore::from_uri(self.uri()).await?;
        Ok(WalTailer::new(store, base, run.0))
    }

    /// Fresh native shard registration for the capture worker. The reservation guards all effects.
    #[doc(hidden)]
    pub async fn claim_writer(&self, guard_slot: &mut Option<File>, wrapper: Option<Arc<dyn WrappingObjectStore>>) -> Result<(CaptureId, WalAppender)> {
        let ds = self.open_dataset().await?;
        self.validate_genesis(&ds).await?;
        let index = ds.load_indices().await?;
        if index.len() != 1 || index[0].name != MEM_WAL_INDEX_NAME {
            return Err(integrity("unexpected base indices"));
        }
        let genesis = ds.checkout_version(GENESIS_VERSION).await?;
        if genesis.load_indices().await? != index {
            return Err(integrity("MemWAL index replaced"));
        }
        let (run, guard) = loop {
            let run = CaptureId(Uuid::new_v4());
            match create_file(&self.run_path(run)) {
                Ok(guard) => {
                    if !try_exclusive(&guard)? {
                        return Err(integrity("new run reservation busy"));
                    }
                    guard.sync_all()?;
                    sync_dir(&self.control().join("runs"))?;
                    break (run, guard);
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e.into()),
            }
        };
        match self.path.join("_mem_wal").join(run.to_string()).symlink_metadata() {
            Ok(_) => return Err(integrity("preexisting native shard at fresh reservation")),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        // Caller holds this outside the runtime, so even unwinding settles
        // native local blocking I/O before unlocking. No native flush task.
        *guard_slot = Some(guard);
        let (store, base) = if wrapper.is_some() {
            ObjectStore::from_uri_and_params_uncached(
                Arc::new(Default::default()),
                self.uri(),
                &ObjectStoreParams {
                    object_store_wrapper: wrapper,
                    ..Default::default()
                },
            )
            .await?
        } else {
            (ds.object_store(None).await?, ds.branch_location().path)
        };
        let writer = WalAppender::open(store, base, run.0, 0).await?;
        if writer.writer_epoch() != 1 {
            return Err(integrity("fresh shard epoch is not 1"));
        }
        Ok((run, writer))
    }

    pub(crate) fn open_run(&self, run: CaptureId) -> Result<File> {
        if run.0.get_version_num() != 4 {
            return Err(integrity("native shard is not a v4 run ID"));
        }
        self.check_registration_root()?;
        open_file(&self.run_path(run)).map_err(|e| match e {
            Error::Io(e) if e.kind() == std::io::ErrorKind::NotFound => integrity("native shard has no permanent reservation"),
            e => e,
        })
    }

    pub(crate) fn check_registration_root(&self) -> Result<()> {
        check_private_dir(&self.control())?;
        check_private_dir(&self.control().join("runs"))
    }

    pub(crate) fn maintenance_lock(&self) -> Result<File> {
        self.check_bound_root()?;
        check_private_dir(&self.control())?;
        let file = open_file(&self.control().join("maintenance.lock"))?;
        if try_exclusive(&file)? { Ok(file) } else { Err(Error::Busy) }
    }

    pub(crate) fn wal_file(&self, run: CaptureId, entry: u64) -> PathBuf {
        self.shard_dir(run).join("wal").join(wal_entry_filename(entry))
    }

    pub(crate) fn shard_dir(&self, run: CaptureId) -> PathBuf {
        self.path.join("_mem_wal").join(run.to_string())
    }
}

fn path_str(path: &Path) -> Result<&str> {
    path.to_str()
        .filter(|s| !s.contains("://") && !s.contains(['?', '#', '%']))
        .ok_or_else(|| invalid("unsupported local table path"))
}

fn make_private_dir(path: &Path) -> std::io::Result<()> {
    DirBuilder::new().mode(0o700).create(path)
}

fn check_private_dir(path: &Path) -> Result<()> {
    root_identity(path).map(|_| ())
}

fn root_identity(path: &Path) -> Result<(u64, u64)> {
    let info = fs::symlink_metadata(path)?;
    if !info.is_dir() || info.mode() & 0o077 != 0 {
        return Err(invalid("table/control directory is not private"));
    }
    Ok((info.dev(), info.ino()))
}

fn dir_stamp(path: &Path) -> Result<Option<DirStamp>> {
    match fs::symlink_metadata(path) {
        Ok(m) if m.is_dir() => Ok(Some(DirStamp {
            dev: m.dev(),
            ino: m.ino(),
            modified: (m.mtime(), m.mtime_nsec()),
            changed: (m.ctime(), m.ctime_nsec()),
        })),
        Ok(_) => Err(integrity("non-directory in native change probe")),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

fn create_file(path: &Path) -> std::io::Result<File> {
    OpenOptions::new().read(true).write(true).create_new(true).mode(0o600).open(path)
}

fn open_file(path: &Path) -> Result<File> {
    use rustix::fs::OFlags;
    let file = OpenOptions::new()
        .read(true)
        .custom_flags((OFlags::NOFOLLOW | OFlags::NONBLOCK).bits() as i32)
        .open(path)?;
    let info = file.metadata()?;
    if !info.is_file() || info.nlink() != 1 || info.mode() & 0o077 != 0 || info.len() != 0 {
        return Err(integrity("invalid exclusion file"));
    }
    Ok(file)
}

pub(crate) fn try_exclusive(file: &File) -> Result<bool> {
    match flock(file, FlockOperation::NonBlockingLockExclusive) {
        Ok(()) => Ok(true),
        Err(rustix::io::Errno::WOULDBLOCK) => Ok(false),
        Err(e) => Err(std::io::Error::from(e).into()),
    }
}

pub(crate) fn sync_dir(dir: &Path) -> Result<()> {
    Ok(File::open(dir)?.sync_all()?)
}

pub(crate) fn local_runtime() -> Result<Runtime> {
    if Handle::try_current().is_ok() {
        return Err(invalid("blocking control operation inside Tokio runtime"));
    }
    Ok(Builder::new_multi_thread().worker_threads(2).enable_all().build()?)
}
