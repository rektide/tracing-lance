use crate::{
    Error, Result, TraceRow, Uuid,
    lifecycle::{Point, Root, Seal},
};
use arrow_array::{ArrayRef, RecordBatch, RecordBatchIterator, StringArray, UInt64Array};
use arrow_schema::{DataType as T, Field, Schema};
use lance::dataset::{Dataset, WriteParams, transaction::Operation};
use std::{collections::HashMap, sync::Arc};
use tokio::runtime::Runtime;

const KEY: &str = "tracing-lance/seal/1";
pub(crate) struct Table {
    uri: String,
    id: Uuid,
    rt: Runtime,
}
fn strings<'a>(it: impl Iterator<Item = &'a str>) -> ArrayRef {
    Arc::new(StringArray::from_iter_values(it))
}
fn uints(it: impl Iterator<Item = u64>) -> ArrayRef {
    Arc::new(UInt64Array::from_iter_values(it))
}
fn batch(s: Seal, rows: &[TraceRow]) -> Result<RecordBatch> {
    let id = s.generation.to_string();
    let n = rows.len();
    let cols: Vec<(&str, T, bool, ArrayRef)> = vec![
        ("generation", T::Utf8, false, strings(std::iter::repeat_n(id.as_str(), n))),
        ("segment", T::UInt64, false, uints(std::iter::repeat_n(s.seq, n))),
        ("ordinal", T::UInt64, false, uints((0..n).map(|i| s.previous + 1 + i as u64))),
        ("captured_us", T::UInt64, false, uints(rows.iter().map(|r| r.captured_us))),
        ("capture_id", T::Utf8, false, strings(rows.iter().map(|r| r.capture_id.as_str()))),
        ("kind", T::Utf8, false, strings(rows.iter().map(|r| r.kind.as_str()))),
        ("level", T::Utf8, false, strings(rows.iter().map(|r| r.level.as_str()))),
        ("target", T::Utf8, false, strings(rows.iter().map(|r| r.target.as_str()))),
        ("name", T::Utf8, false, strings(rows.iter().map(|r| r.name.as_str()))),
        ("span_id", T::UInt64, true, Arc::new(UInt64Array::from_iter(rows.iter().map(|r| r.span_id)))),
        ("parent_id", T::UInt64, true, Arc::new(UInt64Array::from_iter(rows.iter().map(|r| r.parent_id)))),
        ("fields_json", T::Utf8, false, strings(rows.iter().map(|r| r.fields_json.as_str()))),
    ];
    let schema = Schema::new(cols.iter().map(|(name, ty, null, _)| Field::new(*name, ty.clone(), *null)).collect::<Vec<_>>());
    RecordBatch::try_new(Arc::new(schema), cols.into_iter().map(|c| c.3).collect()).map_err(|_| Error::Archive)
}
fn params(s: Seal) -> Result<WriteParams> {
    Ok(WriteParams {
        skip_auto_cleanup: true,
        ..Default::default()
    }
    .with_transaction_properties(HashMap::from([(KEY.into(), serde_json::to_string(&s).map_err(|_| Error::History)?)])))
}
fn stream(b: RecordBatch) -> impl arrow_array::RecordBatchReader + Send {
    let schema = b.schema();
    RecordBatchIterator::new([Ok(b)], schema)
}
fn genesis(id: Uuid) -> Seal {
    Seal {
        generation: id,
        seq: 0,
        previous: 0,
        end: 0,
        sealed_us: 0,
    }
}

async fn receipt(ds: &Dataset, id: Uuid) -> Result<Seal> {
    let tx = ds.read_transaction().await.map_err(|_| Error::Archive)?.ok_or(Error::Archive)?;
    let s: Seal = serde_json::from_str(tx.transaction_properties.as_ref().and_then(|m| m.get(KEY)).ok_or(Error::Archive)?).map_err(|_| Error::Archive)?;
    if s.generation != id
        || s.seq.checked_add(1) != Some(ds.version().version)
        || tx.read_version != s.seq
        || !(if s.seq == 0 {
            s == genesis(id) && matches!(tx.operation, Operation::Overwrite { .. })
        } else {
            matches!(tx.operation, Operation::Append { .. }) && s.end.checked_sub(s.previous).is_some_and(|n| (1..=64).contains(&n))
        })
        || ds.count_rows(None).await.map_err(|_| Error::Archive)? as u64 != s.end
    {
        return Err(Error::Archive);
    }
    Ok(s)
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
    pub fn new(r: &Root) -> Result<Self> {
        Ok(Self {
            uri: r.path.join("events.lance").to_str().ok_or(Error::Invalid)?.into(),
            id: r.id,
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
            receipt(&ds, self.id).await
        })
    }
    pub fn at(&self, p: Point) -> Result<()> {
        self.rt.block_on(async {
            let ds = Dataset::open(&self.uri)
                .await
                .map_err(|_| Error::Archive)?
                .checkout_version(p.seq + 1)
                .await
                .map_err(|_| Error::Archive)?;
            if receipt(&ds, self.id).await?.point() != p {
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
            let version = latest.checkout_version(s.seq + 1).await.map_err(|_| Error::Archive)?;
            if receipt(&version, self.id).await? != s {
                return Err(Error::Archive);
            }
            let indices = (s.previous..s.end).collect::<Vec<_>>();
            let actual = latest.take(&indices, latest.schema().clone()).await.map_err(|_| Error::Archive)?;
            // Compare every typed value and field in ordinal order, including nullable IDs.
            if actual.schema().fields() != expected.schema().fields() || actual.columns() != expected.columns() {
                return Err(Error::Archive);
            }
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
        let submitted = if root.path.join("fixture-wrong-row").exists() {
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
            if h.seq + 1 != s.seq || h.end != s.previous {
                return Err(Error::Archive);
            }
            ds.append(stream(submitted), Some(params(s)?)).await.map_err(|_| Error::Archive)?;
            #[cfg(test)]
            if root.path.join("fixture-lose-reply").exists() {
                return Err(Error::Archive);
            }
            Ok(())
        })?;
        #[cfg(test)]
        crate::qualification::cut(&root.path, "table");
        self.verify(s, &b)?;
        Ok(bytes)
    }
    pub fn prove(&self, root: &Root, s: Seal) -> Result<()> {
        self.verify(s, &batch(s, &root.rows(s)?)?)
    }
}
