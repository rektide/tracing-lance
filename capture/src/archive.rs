use crate::{Error, Result, Uuid, lifecycle::Root};
use arrow_array::{RecordBatch, RecordBatchIterator};
use lance::dataset::{Dataset, WriteParams, transaction::Operation};
use std::{collections::HashMap, path::Path};
use tokio::runtime::Runtime;
use tracing_lance_history::{
    Point, Seal,
    archive::{self, RECEIPT_KEY, TABLE_NAME, batch, checkout, genesis, receipt},
};

pub(crate) struct Table {
    uri: String,
    id: Uuid,
    rt: Runtime,
}
fn params(s: Seal) -> Result<WriteParams> {
    Ok(WriteParams {
        skip_auto_cleanup: true,
        ..Default::default()
    }
    .with_transaction_properties(HashMap::from([(RECEIPT_KEY.into(), serde_json::to_string(&s).map_err(|_| Error::History)?)])))
}
fn stream(b: RecordBatch) -> impl arrow_array::RecordBatchReader + Send {
    let schema = b.schema();
    RecordBatchIterator::new([Ok(b)], schema)
}
// Sync the immutable local objects referenced by this particular commit. No
// recursive sync of unrelated tables, and no assumption that Dataset::append
// returning success alone makes it safe to remove the durable WAL copy.
async fn sync_commit(uri: &str, ds: &Dataset) -> Result<()> {
    use std::{fs::File, path::Path};
    let root = Path::new(uri);
    let sync_file = |dir: &str, name: &str| -> Result<()> {
        if Path::new(name).file_name().and_then(|n| n.to_str()) != Some(name) {
            return Err(Error::Archive);
        }
        File::open(root.join(dir).join(name))?.sync_all()?;
        Ok(())
    };
    let tx = ds.read_transaction().await.map_err(|_| Error::Archive)?.ok_or(Error::Archive)?;
    let fragments = match tx.operation {
        Operation::Append { fragments } | Operation::Overwrite { fragments, .. } => fragments,
        _ => return Err(Error::Archive),
    };
    for f in &fragments {
        for file in &f.files {
            if file.base_id.is_some() {
                return Err(Error::Archive);
            }
            sync_file("data", &file.path)?;
        }
    }
    if !fragments.is_empty() {
        File::open(root.join("data"))?.sync_all()?;
    }
    if let Some(name) = ds.manifest().transaction_file.as_deref().filter(|n| !n.is_empty()) {
        sync_file("_transactions", name)?;
        File::open(root.join("_transactions"))?.sync_all()?;
    }
    sync_file("_versions", ds.manifest_location().path.filename().ok_or(Error::Archive)?)?;
    File::open(root.join("_versions"))?.sync_all()?;
    File::open(root)?.sync_all()?;
    Ok(())
}
impl Table {
    pub fn new(path: &Path, id: Uuid) -> Result<Self> {
        Ok(Self {
            uri: path.join(TABLE_NAME).to_str().ok_or(Error::Invalid)?.into(),
            id,
            rt: tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build()?,
        })
    }
    pub fn create(&self) -> Result<()> {
        let s = genesis(self.id);
        self.rt.block_on(async {
            let ds = Dataset::write(stream(batch(s, &[])?), self.uri.as_str(), Some(params(s)?))
                .await
                .map_err(|_| Error::Archive)?;
            sync_commit(&self.uri, &ds).await
        })
    }
    pub fn head(&self) -> Result<Seal> {
        self.rt.block_on(async {
            let ds = Dataset::open(&self.uri).await.map_err(|_| Error::Archive)?;
            Ok(receipt(&ds, self.id).await?)
        })
    }
    pub fn at(&self, p: Point) -> Result<()> {
        self.rt.block_on(async {
            let ds = Dataset::open(&self.uri).await.map_err(|_| Error::Archive)?;
            if checkout(&ds, p.seq, self.id).await?.1.point() != p {
                return Err(Error::Archive);
            }
            Ok(())
        })
    }
    pub fn verify(&self, s: Seal, expected: &RecordBatch) -> Result<()> {
        self.rt.block_on(async {
            let latest = Dataset::open(&self.uri).await.map_err(|_| Error::Archive)?;
            if receipt(&latest, self.id).await?.seq < s.seq {
                return Err(Error::Archive);
            }
            let version = archive::verify(&latest, s, expected).await?;
            sync_commit(&self.uri, &version).await
        })
    }
    pub fn checked_head(&self, root: &Root) -> Result<Point> {
        let s = self.head()?;
        let floor = root.floor()?.point;
        let tip = root.head()?.tip;
        if s.seq < floor.seq || s.seq > tip.seq || s.end > tip.end || s.end < floor.end {
            return Err(Error::Archive);
        }
        if s.seq == floor.seq {
            if s.point() != floor {
                return Err(Error::Archive);
            }
        } else {
            if root.seal(s.seq)? != s {
                return Err(Error::Archive);
            }
            self.verify(s, &batch(s, &root.rows(s)?)?)?;
        }
        Ok(s.point())
    }
    pub fn append(&self, root: &Root, s: Seal) -> Result<u64> {
        let (rows, bytes) = root.rows_with_bytes(s)?;
        let b = batch(s, &rows)?;
        #[cfg(test)]
        let submitted = if root.path().join("fixture-wrong-row").exists() {
            let mut wrong = root.rows(s)?;
            wrong[0].fields_json = "[]".into();
            batch(s, &wrong)?
        } else {
            b.clone()
        };
        #[cfg(not(test))]
        let submitted = b.clone();
        // Never retry an append based on its return value. Check the manifest
        // on every attempt, including the cadence after any storage error.
        self.rt.block_on(async {
            let mut ds = Dataset::open(&self.uri).await.map_err(|_| Error::Archive)?;
            let h = receipt(&ds, self.id).await?;
            if h == s {
                return Ok(());
            }
            if h.seq.checked_add(1) != Some(s.seq) || h.end != s.previous {
                return Err(Error::Archive);
            }
            ds.append(stream(submitted), Some(params(s)?)).await.map_err(|_| Error::Archive)?;
            #[cfg(test)]
            if root.path().join("fixture-lose-reply").exists() {
                return Err(Error::Archive);
            }
            Ok(())
        })?;
        #[cfg(test)]
        crate::qualification::cut(root.path(), "table");
        self.verify(s, &b)?;
        Ok(bytes)
    }
    pub fn prove(&self, root: &Root, s: Seal) -> Result<()> {
        self.verify(s, &batch(s, &root.rows(s)?)?)
    }
}
