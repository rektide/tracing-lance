//! One disposable file:// table and four child processes (two writers, two reader incarnations).
use std::{
    collections::{BTreeMap, HashSet},
    error::Error,
    fmt::Write as _,
    fs,
    path::Path,
    process::{Child, Command, id},
    sync::Arc,
    time::Duration,
};

use arrow_array::{Array, RecordBatch, RecordBatchIterator, StringArray, UInt32Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use lance::dataset::Dataset;
use lance::dataset::mem_wal::{DatasetMemWalExt, ShardManifestStore, ShardWriter, ShardWriterConfig, WalTailer};
use lance_io::object_store::ObjectStore;
use tokio::time::{sleep, timeout};
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const POLL: Duration = Duration::from_millis(20);
const LIMIT: Duration = Duration::from_secs(20);
const PAYLOADS: [&str; 6] = ["first", "equal", "equal", "cut", "equal", "last"];
const CUT: usize = 4;

fn uri(dir: &Path) -> String {
    format!("file://{}", dir.join("table").display())
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("producer", DataType::Utf8, false),
        Field::new("seq", DataType::UInt32, false),
        Field::new("payload", DataType::Utf8, false),
    ]))
}

fn batch(producer: &str, range: std::ops::Range<usize>) -> RecordBatch {
    let payload = if producer == "base" { &["base"][..] } else { &PAYLOADS[range.clone()] };
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(StringArray::from_iter_values((0..range.len()).map(|_| producer))),
            Arc::new(UInt32Array::from_iter_values(range.map(|i| i as u32))),
            Arc::new(StringArray::from_iter_values(payload.iter().copied())),
        ],
    )
    .unwrap()
}

async fn gate(dir: &Path, name: &str) -> Result<()> {
    timeout(LIMIT, async {
        while !dir.join(name).try_exists()? {
            sleep(POLL).await;
        }
        Ok::<_, std::io::Error>(())
    })
    .await
    .map_err(|_| format!("timeout waiting for {name}"))??;
    Ok(())
}

async fn put(writer: &ShardWriter, name: &str, start: usize) -> Result<()> {
    writer.put(vec![batch(name, start..start + 2), batch(name, start + 2..start + 3)]).await?;
    println!("writer {name} pid={} WAL-acked seq {}..{}", id(), start, start + 2);
    Ok(())
}

async fn writer(dir: &Path, name: &str) -> Result<()> {
    let ds = Dataset::open(&uri(dir)).await?;
    let shard = Uuid::new_v4();
    let config = ShardWriterConfig::new(shard).with_durable_write(true).with_max_memtable_rows(1000);
    let writer = ds.mem_wal_writer(shard, config).await?;
    fs::write(dir.join(format!("{name}.shard")), shard.to_string())?;
    println!("writer {name} pid={} claimed {shard} epoch={}", id(), writer.epoch());
    fs::write(dir.join(format!("{name}.claimed")), [])?;
    if name == "A" {
        put(&writer, name, 0).await?;
    }
    gate(dir, "both-claimed").await?;
    if name == "B" {
        put(&writer, name, 0).await?;
    }
    put(&writer, name, 3).await?;
    fs::write(dir.join(format!("{name}.written")), [])?;
    gate(dir, "reader-done").await?;
    writer.abort().await?; // Don't publish an SSTable on shutdown.
    Ok(())
}

#[derive(Debug)]
struct Cursor {
    entry: u64,
    skip: usize, // zero-based row index flattened across this entry's batches
    epoch: u64,  // checked when resuming inside an entry, not at a boundary
}

struct Follow {
    tail: WalTailer,
    next: Cursor,
    accepted: usize,
}

impl Follow {
    async fn poll(&mut self, out: &mut String, limit: usize) -> Result<bool> {
        if self.accepted >= limit {
            return Ok(false);
        }
        let c = &mut self.next;
        let Some(entry) = self.tail.read_entry(c.entry).await? else {
            assert_eq!(c.skip, 0, "checkpoint needs a retained entry: {c:?}");
            return Ok(false); // At the tip? Retry this position; never jump over it.
        };
        if c.skip != 0 {
            assert_eq!(c.epoch, entry.writer_epoch, "saved WAL object changed epoch");
        }
        let len: usize = entry.batches.iter().map(RecordBatch::num_rows).sum();
        assert!(c.skip == 0 || c.skip < len, "invalid mid-entry cursor: {c:?}");
        let mut offset = 0;
        for b in &entry.batches {
            for i in 0..b.num_rows() {
                if offset == c.skip && self.accepted < limit {
                    let producer = b["producer"].as_any().downcast_ref::<StringArray>().unwrap().value(i);
                    let seq = b["seq"].as_any().downcast_ref::<UInt32Array>().unwrap().value(i);
                    let payload = b["payload"].as_any().downcast_ref::<StringArray>().unwrap().value(i);
                    writeln!(out, "{} {} {} {producer} {seq} {payload}", entry.shard_id, c.entry, offset)?;
                    c.skip += 1;
                    self.accepted += 1;
                }
                offset += 1;
            }
        }
        if c.skip == len {
            // Includes present, data-less fence entries.
            *c = Cursor {
                entry: c.entry + 1,
                skip: 0,
                epoch: 0,
            };
        } else {
            c.epoch = entry.writer_epoch;
        }
        Ok(true)
    }
}

async fn reader(dir: &Path, phase: &str) -> Result<()> {
    let uri = uri(dir);
    let ds = Dataset::open(&uri).await?;
    let (store, path) = ObjectStore::from_uri(&uri).await?;
    let resume = phase == "suffix";
    let mut saved = BTreeMap::new();
    let checkpoint = dir.join("checkpoint");
    if resume {
        let data = fs::read_to_string(&checkpoint)?;
        let mut lines = data.lines();
        assert_eq!(lines.next(), Some(uri.as_str()));
        for line in lines {
            let parts: Vec<_> = line.split_whitespace().collect();
            let [shard, entry, skip, epoch] = parts.as_slice() else {
                panic!("bad checkpoint: {line}")
            };
            saved.insert(
                Uuid::parse_str(shard)?,
                Cursor {
                    entry: entry.parse()?,
                    skip: skip.parse()?,
                    epoch: epoch.parse()?,
                },
            );
        }
        assert_eq!(saved.len(), 2);
    }

    let mut out = String::new();
    let mut follows = BTreeMap::<Uuid, Follow>::new();
    let limit = if resume { usize::MAX } else { CUT };
    let mut saw_one = false;
    // One entry per shard per pass; directory discovery uses the same open table
    // handle every time. No writer UUIDs are passed to the reader.
    loop {
        for shard in ds.list_mem_wal_latest_shard_ids().await? {
            if follows.contains_key(&shard) {
                continue;
            }
            let next = if resume {
                saved.remove(&shard).expect("each discovered shard must have its saved cursor")
            } else {
                Cursor { entry: 1, skip: 0, epoch: 0 } // fixture starts with a fresh retained WAL
            };
            println!("reader {phase} pid={} discovered {shard} at {next:?}", id());
            follows.insert(
                shard,
                Follow {
                    tail: WalTailer::new(store.clone(), path.clone(), shard),
                    next,
                    accepted: 0,
                },
            );
        }
        assert!(follows.len() <= 2);
        let mut advanced = false;
        for follow in follows.values_mut() {
            advanced |= follow.poll(&mut out, limit).await?;
        }
        if !resume && !saw_one && follows.len() == 1 && !out.is_empty() {
            println!("reader {phase} pid={} accepted from sole shard; starting B is now permitted", id());
            fs::write(dir.join("only-a"), [])?;
            saw_one = true;
        }
        // Supervisor starts suffix only after both writers report all durable
        // puts complete. Drain to a quiescent pass, not to the expected count.
        if follows.len() == 2 && if resume { !advanced } else { follows.values().all(|f| f.accepted == CUT) } {
            break;
        }
        sleep(POLL).await;
    }
    if !resume {
        assert!(saw_one);
        let mut data = format!("{uri}\n");
        for (id, follow) in &follows {
            let c = &follow.next;
            assert_ne!(c.skip, 0, "fixture must cut within a retained entry");
            writeln!(data, "{id} {} {} {}", c.entry, c.skip, c.epoch)?;
        }
        fs::write(checkpoint, data)?;
    }
    for (shard, follow) in follows {
        let manifest = ShardManifestStore::new(store.clone(), &path, shard, 2).latest().await?.unwrap();
        assert_eq!(manifest.shard_spec_id, 0);
        assert!(manifest.sstables.is_empty());
        assert_eq!(manifest.replay_after_wal_entry_position, 0);
        println!(
            "reader {phase} pid={} {shard}: accepted {}, next {:?}, SSTables=0",
            id(),
            follow.accepted,
            follow.next
        );
    }
    fs::write(dir.join(phase), out)?;
    Ok(())
}

struct Proc(Child);

impl Proc {
    fn start(role: &str, dir: &Path) -> Result<Self> {
        Ok(Self(Command::new(std::env::current_exe()?).arg(role).arg(dir).spawn()?))
    }

    async fn join(&mut self) -> Result<()> {
        loop {
            if let Some(status) = self.0.try_wait()? {
                assert!(status.success(), "child {} failed: {status}", self.0.id());
                return Ok(());
            }
            sleep(POLL).await;
        }
    }
}

impl Drop for Proc {
    fn drop(&mut self) {
        if matches!(self.0.try_wait(), Ok(None)) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

async fn run() -> Result<()> {
    let temp = tempfile::Builder::new().prefix("multi-memwal-").tempdir()?;
    let dir = &temp.path().canonicalize()?;
    let uri = uri(dir);
    let seed = RecordBatchIterator::new([Ok(batch("base", 0..1))], schema());
    let mut ds = Dataset::write(seed, &uri, None).await?;
    ds.initialize_mem_wal().execute().await?; // default manual routing, spec id 0
    let initial_version = ds.manifest().version;
    assert!(ds.list_mem_wal_latest_shard_ids().await?.is_empty());

    let [mut a, mut prefix] = [Proc::start("A", dir)?, Proc::start("prefix", dir)?];
    gate(dir, "only-a").await?;
    let mut b = Proc::start("B", dir)?;
    gate(dir, "A.claimed").await?;
    gate(dir, "B.claimed").await?;
    let mut both_alive = |at| -> Result<()> {
        assert!(a.0.try_wait()?.is_none() && b.0.try_wait()?.is_none());
        println!("{at}: both writers still live (pids {} and {})", a.0.id(), b.0.id());
        Ok(())
    };
    both_alive("after both shard claims, before releasing concurrent puts")?;
    fs::write(dir.join("both-claimed"), [])?;
    prefix.join().await?;
    both_alive("after independent live reader accepted from both shards and exited")?;
    gate(dir, "A.written").await?;
    gate(dir, "B.written").await?;
    Proc::start("suffix", dir)?.join().await?;
    both_alive("after reopened reader drained retained suffixes")?;

    let [a_shard, b_shard] = [fs::read_to_string(dir.join("A.shard"))?, fs::read_to_string(dir.join("B.shard"))?];
    assert_ne!(a_shard, b_shard);
    let mut addresses = HashSet::new();
    for (phase, expected) in [("prefix", 0..CUT), ("suffix", CUT..PAYLOADS.len())] {
        let text = fs::read_to_string(dir.join(phase))?;
        let mut got = BTreeMap::<&str, Vec<(usize, &str)>>::new();
        let mut arrival = Vec::new();
        for line in text.lines() {
            let cols: Vec<_> = line.split_whitespace().collect();
            let [shard, entry, row, name, seq, payload] = cols.as_slice() else {
                panic!("bad receipt: {line}")
            };
            assert_eq!(*shard, if *name == "A" { &a_shard } else { &b_shard });
            assert!(
                addresses.insert((Uuid::parse_str(shard)?, entry.parse::<u64>()?, row.parse::<usize>()?)),
                "duplicate {line}"
            );
            got.entry(name).or_default().push((seq.parse()?, payload));
            arrival.push(format!("{name}{seq}"));
        }
        let want: Vec<_> = expected.map(|i| (i, PAYLOADS[i])).collect();
        assert_eq!(got, BTreeMap::from([("A", want.clone()), ("B", want)]));
        println!("{phase} verified delivery: {}", arrival.join(" "));
    }
    let reopened = Dataset::open(&uri).await?;
    assert_eq!(reopened.manifest().version, initial_version);
    assert_eq!(reopened.count_rows(None).await?, 1);
    fs::write(dir.join("reader-done"), [])?;
    a.join().await?;
    b.join().await?;
    println!("PASS: 12 distinct WAL coordinates, 6 rows per writer, base still v{initial_version} with only its seed row");
    Ok(())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    timeout(LIMIT * 2, async {
        match args.as_slice() {
            [] => run().await,
            [role, dir] if role == "A" || role == "B" => writer(Path::new(dir), role).await,
            [role, dir] if role == "prefix" || role == "suffix" => reader(Path::new(dir), role).await,
            _ => Err("run without arguments; child roles are used internally".into()),
        }
    })
    .await
    .map_err(|_| format!("deadline expired: {args:?}"))?
}
