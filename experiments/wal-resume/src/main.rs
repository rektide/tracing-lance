//! Bounded, local-file experiment. Never accepts an external path to trim.
use std::{collections::HashMap, error::Error, fs, path::Path, process::Command, sync::Arc};

use arrow_array::{ArrayRef, Int32Array, RecordBatch, RecordBatchIterator, StringArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use lance::dataset::mem_wal::{DatasetMemWalExt, ShardManifestStore, ShardWriterConfig, WalTailer};
use lance::dataset::transaction::Operation;
use lance::dataset::{CommitBuilder, Dataset, InsertBuilder, MergeInsertBuilder, WhenMatched, WhenNotMatched, WriteMode, WriteParams};
use lance_index::mem_wal::CompactedSsTable;
use lance_io::object_store::ObjectStore;
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

fn schema(keyed: bool) -> SchemaRef {
    let mut fields = vec![Field::new("payload", DataType::Utf8, false)];
    if keyed {
        fields.push(Field::new("key", DataType::Int32, false).with_metadata(HashMap::from([("lance-schema:unenforced-primary-key".into(), "true".into())])));
    }
    Arc::new(Schema::new(fields))
}

fn batch(schema: &SchemaRef, keys: &[i32], seed: bool) -> RecordBatch {
    let mut cols: Vec<ArrayRef> = vec![Arc::new(StringArray::from_iter_values(keys.iter().map(|k| {
        if seed {
            "base"
        } else if *k == 9 {
            "end"
        } else {
            "x"
        }
    })))];
    if schema.fields.len() == 2 {
        cols.push(Arc::new(Int32Array::from(keys.to_vec())));
    }
    RecordBatch::try_new(schema.clone(), cols).unwrap()
}

fn rows(b: &RecordBatch) -> Vec<String> {
    let payload = b.column_by_name("payload").unwrap().as_any().downcast_ref::<StringArray>().unwrap();
    let keys = b.column_by_name("key").map(|a| a.as_any().downcast_ref::<Int32Array>().unwrap());
    (0..b.num_rows())
        .map(|i| match keys {
            Some(k) => format!("{}:{}", k.value(i), payload.value(i)),
            None => payload.value(i).to_owned(),
        })
        .collect()
}

fn child(action: &str, uri: &str, checkpoint: &Path) -> Result<String> {
    let output = Command::new(std::env::current_exe()?).args([action, uri]).arg(checkpoint).output()?;
    assert!(output.status.success(), "{action}: {}", String::from_utf8_lossy(&output.stderr));
    Ok(String::from_utf8(output.stdout)?.trim().to_owned())
}

async fn reader(action: &str, uri: &str, cp: &Path) -> Result<()> {
    let ds = Dataset::open(uri).await?;
    let ids = ds.list_mem_wal_latest_shard_ids().await?;
    let [id] = ids.as_slice() else {
        panic!("expected one discovered shard: {ids:?}")
    };
    let (store, path) = ObjectStore::from_uri(uri).await?;
    let m = ShardManifestStore::new(store.clone(), &path, *id, 2).latest().await?.unwrap();
    let tail = WalTailer::new(store, path, *id);
    if action == "cut" {
        assert!(m.sstables.is_empty());
        let first = tail.first_position().await?;
        let p = first + 1;
        let prefix = tail.read_entry(first).await?.unwrap().batches.iter().map(RecordBatch::num_rows).sum::<usize>();
        let e = tail.read_entry(p).await?.unwrap();
        // Accept the entire first batch here, and only row 0 of the next. Store the next unread row.
        let (bi, ri) = (1, 1);
        assert!(e.batches[bi].num_rows() > ri);
        assert!(tail.read_entry(p + 1).await?.is_some()); // read ahead, do not accept
        fs::write(cp, format!("{id} {} {p} {bi} {ri}", e.writer_epoch))?;
        // Separate control: count from the *known start* of the sole generation. Not from WalTailer metadata.
        fs::write(cp.with_extension("offset"), (prefix + e.batches[0].num_rows() + ri).to_string())?;
        return Ok(());
    }
    let saved = fs::read_to_string(cp)?;
    let mut parts = saved.split_whitespace();
    assert_eq!(Uuid::parse_str(parts.next().unwrap())?, *id);
    let epoch: u64 = parts.next().unwrap().parse()?;
    let p: u64 = parts.next().unwrap().parse()?;
    let bi: usize = parts.next().unwrap().parse()?;
    let ri: usize = parts.next().unwrap().parse()?;
    let [sst] = m.sstables.as_slice() else { panic!("expected published SSTable") };
    assert_eq!(m.replay_after_wal_entry_position, 3);
    if action == "resume" {
        let mut found = Vec::new();
        for i in p..tail.next_position().await? {
            let e = tail.read_entry(i).await?.expect("retained object");
            if i == p {
                assert_eq!(e.writer_epoch, epoch);
            }
            for (j, b) in e.batches.iter().enumerate() {
                if i == p && j < bi {
                    continue;
                }
                found.extend(rows(b).into_iter().skip(if i == p && j == bi { ri } else { 0 }));
            }
        }
        println!("{}", found.join(","));
    } else if action == "trimmed" || action == "physical" {
        assert!(tail.read_entry(p).await?.is_none());
        assert_eq!(tail.first_position().await?, 3);
        assert_eq!(tail.next_position().await?, 5);
        let fence = tail.read_entry(4).await?.unwrap();
        assert!(fence.batches.is_empty() && fence.writer_epoch > epoch);
        let offset: u64 = fs::read_to_string(cp.with_extension("offset"))?.parse()?;
        let sst = Dataset::open(&format!("{uri}/_mem_wal/{id}/{}", sst.path)).await?;
        let mut scan = sst.scan();
        scan.with_row_address().scan_in_order(true);
        if action == "physical" {
            scan.with_row_id().include_deleted_rows();
        }
        let b = scan.try_into_batch().await?;
        let addrs = b.column_by_name("_rowaddr").unwrap().as_any().downcast_ref::<UInt64Array>().unwrap();
        let selected = rows(&b)
            .into_iter()
            .zip(addrs.values())
            .filter(|(_, a)| **a >= offset)
            .map(|(r, _)| r)
            .collect::<Vec<_>>();
        println!("{}", selected.join(","));
    } else if action == "base" {
        assert_eq!(
            ds.mem_wal_index_details().await?.unwrap().compacted_sstables,
            vec![CompactedSsTable::new(*id, sst.generation)]
        );
        let b = ds.scan().with_row_id().with_row_address().try_into_batch().await?;
        let ids = b.column_by_name("_rowid").unwrap().as_any().downcast_ref::<UInt64Array>().unwrap();
        let mut found = rows(&b);
        if b.column_by_name("key").is_none() {
            let t = ds.read_transaction().await?.unwrap();
            let Operation::Update {
                new_fragments,
                compacted_sstables,
                ..
            } = &t.operation
            else {
                panic!("wrong commit")
            };
            assert_eq!(new_fragments.len(), 1);
            assert_eq!(compacted_sstables, &[CompactedSsTable::new(*id, sst.generation)]);
            // Conditional bridge: a single order-preserving pure append, alone in this commit.
            let start = ds.checkout_version(t.read_version).await?.manifest().next_row_id;
            let offset: u64 = fs::read_to_string(cp.with_extension("offset"))?.parse()?;
            let mut ordered = ids.values().iter().copied().zip(found).collect::<Vec<_>>();
            ordered.sort_by_key(|(id, _)| *id);
            assert_eq!(ordered.len(), 9);
            println!(
                "{}",
                ordered
                    .into_iter()
                    .filter(|(id, _)| *id >= start + offset)
                    .map(|(_, r)| r)
                    .collect::<Vec<_>>()
                    .join(",")
            );
            return Ok(());
        }
        let index = found.iter().position(|r| r == "9:end").unwrap();
        assert_eq!(ids.value(index), 0, "merge updates the original base row 0");
        found.sort(); // verify base contents, never use this order to resume
        println!("{}", found.join(","));
    } else {
        panic!("unknown action: {action}");
    }
    Ok(())
}

async fn run(keyed: bool, later_cut: bool, repeat_key: bool) -> Result<()> {
    let dir = tempfile::Builder::new().prefix("wal-resume-").tempdir()?;
    let table = dir.path().join("table");
    let uri = format!("file://{}", table.display());
    let cp = dir.path().join("accepted");
    let schema = schema(keyed);
    let seed = batch(&schema, &[9], true);
    let mut ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(seed)], schema.clone()),
        uri.as_str(),
        Some(WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        }),
    )
    .await?;
    ds.initialize_mem_wal().unsharded().execute().await?;
    let id = Uuid::new_v4();
    let config = ShardWriterConfig::new(id).with_durable_write(true).with_max_memtable_rows(1000);
    let writer = ds.mem_wal_writer(id, config.clone()).await?;
    let changed = if repeat_key { 2 } else { 6 };
    let batches = [&[8][..], &[5, 1], &[7, 2], &[4, changed], &[9]].map(|keys| batch(&schema, keys, false));
    let split = if later_cut { 2 } else { 1 };
    for slice in [&batches[..split], &batches[split..4], &batches[4..]] {
        writer.put(slice.to_vec()).await?;
    }
    child("cut", &uri, &cp)?;
    writer.force_freeze_active().await?.wait().await?;
    writer.close().await?;
    ds.mem_wal_writer(id, config).await?.close().await?; // data-less epoch-2 sentinel
    let expected = batches.iter().flat_map(rows).collect::<Vec<_>>();
    let skip = if later_cut { 6 } else { 4 };
    let suffix = expected[skip..].join(",");
    let retained = child("resume", &uri, &cp)?;
    assert_eq!(retained, suffix);

    let (store, path) = ObjectStore::from_uri(&uri).await?;
    let m = ShardManifestStore::new(store, &path, id, 2).latest().await?.unwrap();
    let [sst] = m.sstables.as_slice() else { panic!("expected one SSTable") };
    assert_eq!(sst.physical_rows, Some(8));
    let sstds = Dataset::open(&format!("{uri}/_mem_wal/{id}/{}", sst.path)).await?;
    let cols: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    let data = sstds.scan().project(&cols)?.try_into_batch().await?;
    let mut visible = expected.clone();
    if repeat_key {
        visible.remove(4);
    } // the first 2:x in the required suffix was masked
    assert_eq!(rows(&data), visible);
    let ds = Arc::new(ds);
    if keyed {
        MergeInsertBuilder::try_new(ds, vec!["key".into()])?
            .when_matched(WhenMatched::UpdateAll)
            .when_not_matched(WhenNotMatched::InsertAll)
            .mark_sstables_as_compacted(vec![CompactedSsTable::new(id, sst.generation)])
            .try_build()?
            .execute_batches(vec![data])
            .await?;
    } else {
        // Caller-controlled append-only compactor: stage real fragments, then publish their contents and marker in ONE Update.
        let mut tx = InsertBuilder::new(ds.clone())
            .with_params(&WriteParams {
                mode: WriteMode::Append,
                ..Default::default()
            })
            .execute_uncommitted(vec![data])
            .await?;
        let Operation::Append { fragments } = tx.operation else {
            panic!("expected staged append")
        };
        tx.operation = Operation::Update {
            removed_fragment_ids: vec![],
            updated_fragments: vec![],
            new_fragments: fragments,
            fields_modified: vec![],
            compacted_sstables: vec![CompactedSsTable::new(id, sst.generation)],
            fields_for_preserving_frag_bitmap: vec![],
            update_mode: None,
            inserted_rows_filter: None,
            updated_fragment_offsets: None,
        };
        CommitBuilder::new(ds).execute(tx).await?;
    }
    // Controlled retention fault, after writers closed. Leave entry 3, the sentinel, every manifest and the SSTable.
    for p in [1u64, 2] {
        fs::remove_file(table.join(format!("_mem_wal/{id}/wal/{:064b}.arrow", p.reverse_bits())))?;
    }
    let mapped = child("trimmed", &uri, &cp)?;
    if repeat_key {
        assert_ne!(mapped, suffix);
        assert_eq!(mapped, expected[skip + 1..].join(","));
    } else {
        assert_eq!(mapped, suffix);
    }
    let physical = child("physical", &uri, &cp)?;
    assert_eq!(physical, suffix);
    // Remove the run from this disposable table to prove the base check cannot read it (simulated SSTable GC).
    fs::remove_dir_all(table.join(format!("_mem_wal/{id}/{}", sst.path)))?;
    let base = child("base", &uri, &cp)?;
    if keyed {
        visible.sort();
        assert_eq!(base, visible.join(","));
    } else {
        assert_eq!(base, suffix);
    }
    println!(
        "keyed={keyed} split={split} reused_key={repeat_key}: wal={retained} sst_offset={} visible_suffix={mapped} physical_suffix={physical}; base={base}",
        fs::read_to_string(cp.with_extension("offset"))?
    );
    Ok(())
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if let [action, uri, cp] = args.as_slice() {
        return reader(action, uri, Path::new(cp)).await;
    }
    assert!(args.is_empty());
    for (keyed, later, repeat) in [(false, false, false), (false, true, false), (true, false, false), (true, false, true)] {
        run(keyed, later, repeat).await?;
    }
    Ok(())
}
