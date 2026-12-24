//! A retained recording and a separately maintained Lance table, side by side.
//! Pass a NEW directory; the example leaves the files there for inspection.
//! Single owner, single ordered item, no retries or crash recovery of the view.

use arrow_array::{ArrayRef, Int64Array, RecordBatch, RecordBatchIterator, UInt64Array};
use lance::{Dataset, dataset::WriteParams};
use std::{error::Error, path::PathBuf, sync::Arc};
use trace_arrow::{ArrowProcessor, KnownKey};
use trace_capture::{DeliveryPolicy, RingweaveSubscriber, reset_thread_cursor};
use trace_event::InstantClock;
use trace_lance::{LanceCheckpoint, LanceWalReader, LanceWalWriter, TypedValue, try_decode_batches};
use trace_lease::{Config, pool};

const INPUT: &str = "stock-demo/input-through/1";

// A finite fixture small enough to drain on the same thread after capture.
fn capture() -> Vec<RecordBatch> {
    let (pool, mut reader) = pool(Config::fixed(2, 16, 4096));
    let sub = RingweaveSubscriber::new(pool, InstantClock::new(), DeliveryPolicy::Observability);
    let drops = sub.drops().clone();
    tracing::subscriber::with_default(sub, || {
        for (revision, delta) in [(1_u64, 10_i64), (2, -4), (3, -4)] {
            tracing::info!(revision, delta, item = "bolt");
        }
    });
    reset_thread_cursor();
    assert_eq!(drops.total_dropped(), 0);

    let mut batches = Vec::new();
    let keys = [KnownKey::u64("revision"), KnownKey::i64("delta")];
    let mut arrow = ArrowProcessor::new(&keys, 2, |batch| batches.push(batch));
    assert_eq!(reader.cut().drain_all(16, &mut arrow), 3);
    arrow.flush();
    batches
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let root = PathBuf::from(std::env::args_os().nth(1).ok_or("pass a new directory")?);
    std::fs::create_dir(&root)?;
    let wal = root.join("recording");
    let checkpoint = root.join("stock.cursor");
    let view = root.join("stock.lance");
    let uri = view.to_str().ok_or("use a UTF-8 path")?;

    let batches = capture();
    let mut writer = LanceWalWriter::open(&wal, "shop", batches[0].schema(), Default::default()).await?;
    let reader = LanceWalReader::open(&wal).await?;
    let mut balance = 0_i64;
    let mut next_revision = 1;
    for batch in batches {
        let receipt = writer.put_batch(batch).await?;
        println!("{}", receipt.to_kv_line());
        let cursor = LanceCheckpoint::load(&checkpoint)?;
        let replay = reader.replay_covering(cursor.as_ref(), &receipt).await?;
        println!("new rows from disk: {}", replay.recovered_rows);

        // The adapter stops at replay. This application defines a new table.
        let mut revisions = Vec::new();
        let mut balances = Vec::new();
        for row in try_decode_batches(&replay.batches)? {
            let (Some(TypedValue::U64(rev)), Some(TypedValue::I64(delta))) = (row.field("revision"), row.field("delta")) else {
                return Err("missing stock change".into());
            };
            assert!(matches!(row.field("item"), Some(TypedValue::Str(s)) if s == "bolt"));
            assert_eq!(*rev, next_revision);
            next_revision += 1;
            balance += delta;
            println!("bolt revision {rev}: {delta:+} → {balance} in stock");
            revisions.push(*rev);
            balances.push(balance);
        }
        let stock = RecordBatch::try_from_iter([
            ("revision", Arc::new(UInt64Array::from(revisions)) as ArrayRef),
            ("balance", Arc::new(Int64Array::from(balances)) as ArrayRef),
        ])?;
        let schema = stock.schema();
        let stream = RecordBatchIterator::new([Ok(stock)].into_iter(), schema);
        // Attach the proposed input boundary to the *table* commit. Lance stores
        // the claim; it doesn't check the projection or know our source.
        let end = &replay.next_checkpoint;
        let through = format!("{}:{}:{}:{}", end.source_id, end.shard_id, end.last_entry_seq, end.last_row_in_entry);
        let params = WriteParams::default().with_transaction_properties([(INPUT.into(), through.clone())].into());
        if cursor.is_none() {
            assert!(matches!(Dataset::open(writer.uri()).await, Err(lance::Error::DatasetNotFound { .. })));
            println!("Dataset::open(recording): DatasetNotFound");
            Dataset::write(stream, uri, Some(params)).await?;
        } else {
            let mut table = Dataset::open(uri).await?;
            let prior_rows = table.count_rows(None).await?;
            assert_eq!(prior_rows, 2);
            println!("before append: {prior_rows} table rows");
            table.append(stream, Some(params)).await?;
        }

        let table = Dataset::open(uri).await?;
        let tx = table.read_transaction().await?.ok_or("missing table transaction")?;
        let props = tx.transaction_properties.ok_or("missing transaction properties")?;
        assert_eq!(props.get(INPUT), Some(&through));
        println!("table input through {through}");
        let rows = table.count_rows(None).await?;
        let low = table.scan().filter("balance < 3")?.try_into_batch().await?;
        println!("table v{}: {rows} rows, {} below reserve", table.version_id(), low.num_rows());
        assert_eq!(rows as u64, next_revision - 1);
        if cursor.is_none() {
            assert_eq!(low.num_rows(), 0);
        } else {
            assert_eq!(low.column(0).as_ref(), &UInt64Array::from(vec![3]));
            assert_eq!(low.column(1).as_ref(), &Int64Array::from(vec![2]));
        }
        // A separate file, NOT an atomic transaction with the table append.
        end.save_atomic(&checkpoint)?;
    }
    writer.close().await?;
    let saved = LanceCheckpoint::load(&checkpoint)?;
    assert_eq!(reader.replay_from(saved.as_ref()).await?.recovered_rows, 0);
    assert_eq!(balance, 2);
    Ok(())
}
