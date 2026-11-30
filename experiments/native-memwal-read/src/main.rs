use std::{collections::HashMap, error::Error, sync::Arc};

use arrow_array::{Int32Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use lance::dataset::mem_wal::{LsmScanner, ShardManifestStore, ShardSnapshot, ShardWriter, ShardWriterConfig, WalTailer};
use lance_io::object_store::ObjectStore;
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("occurrence", DataType::Int32, false).with_metadata(HashMap::from([("lance-schema:unenforced-primary-key".into(), "true".into())])),
        Field::new("payload", DataType::Utf8, true),
    ]))
}

fn batch(id: i32) -> Result<RecordBatch> {
    Ok(RecordBatch::try_new(
        schema(),
        vec![Arc::new(Int32Array::from(vec![id])), Arc::new(StringArray::from(vec!["identical"]))],
    )?)
}

fn rows(batch: &RecordBatch) -> Vec<(i32, String)> {
    let ids = batch.column_by_name("occurrence").unwrap().as_any().downcast_ref::<Int32Array>().unwrap();
    let payloads = batch.column_by_name("payload").unwrap().as_any().downcast_ref::<StringArray>().unwrap();
    (0..batch.num_rows()).map(|i| (ids.value(i), payloads.value(i).to_string())).collect()
}

fn scanner(uri: &str, snapshot: ShardSnapshot) -> LsmScanner {
    LsmScanner::without_base_table(schema(), uri.to_owned(), vec![snapshot], vec!["occurrence".into()])
}

async fn raw_reader(uri: &str, shard: Uuid) -> Result<()> {
    let (store, path) = ObjectStore::from_uri(uri).await?;
    let manifest = ShardManifestStore::new(store.clone(), &path, shard, 2)
        .latest()
        .await?
        .expect("persisted manifest");
    assert!(manifest.sstables.is_empty());
    let snapshot = ShardSnapshot::new(shard).with_current_generation(manifest.current_generation);
    let external = scanner(uri, snapshot).filter("payload = 'identical'")?.try_into_batch().await?;
    assert_eq!(external.num_rows(), 0);
    println!("external process manifest-only LSM: 0; SSTables: 0");
    let tailer = WalTailer::new(store, path, shard);
    let first = tailer.first_position().await?;
    let next = tailer.next_position().await?;
    let mut found = Vec::new();
    for pos in first..next {
        if let Some(entry) = tailer.read_entry(pos).await? {
            for b in entry.batches {
                found.extend(rows(&b));
            }
        }
    }
    found.sort();
    assert_eq!(found, vec![(1, "identical".into()), (2, "identical".into())]);
    println!("external process raw WAL positions {first}..{next}: {found:?}");
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("raw") {
        return raw_reader(&args[2], Uuid::parse_str(&args[3])?).await;
    }
    // TMPDIR must point to a disk-backed location; see README.
    let dir = tempfile::Builder::new().prefix("native-memwal-read-").tempdir()?;
    let uri = format!("file://{}", dir.path().display());
    let (store, path) = ObjectStore::from_uri(&uri).await?;
    let shard = Uuid::new_v4();
    let config = ShardWriterConfig::new(shard).with_durable_write(true).with_max_memtable_rows(1_000_000);
    let writer = ShardWriter::open(store, path, uri.clone(), config, schema(), vec![]).await?;
    writer.put(vec![batch(1)?]).await?;
    writer.put(vec![batch(2)?]).await?; // final put; no later writes or forced flush
    let manifest = writer.manifest().await?.expect("writer manifest");
    assert!(manifest.sstables.is_empty(), "must observe before SSTable materialization");
    let snapshot = ShardSnapshot::new(shard).with_current_generation(manifest.current_generation);
    let memtables = writer.in_memory_memtable_refs().await?;
    let live = scanner(&uri, snapshot)
        .with_in_memory_memtables(shard, memtables)
        .filter("payload = 'identical'")?
        .try_into_batch()
        .await?;
    let mut found = rows(&live);
    found.sort();
    assert_eq!(found, vec![(1, "identical".into()), (2, "identical".into())]);
    println!("live LSM: {found:?}; SSTables: 0");
    let status = std::process::Command::new(std::env::current_exe()?)
        .arg("raw")
        .arg(&uri)
        .arg(shard.to_string())
        .status()?;
    assert!(status.success(), "external raw reader failed: {status}");
    writer.abort().await?;
    Ok(())
}
