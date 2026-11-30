//! Pin the base and inspect a final row published on the idle batch deadline.
use std::{
    path::PathBuf,
    thread,
    time::{Duration, Instant},
};
use tracing_lance::{ProducerConfig, Source, TableLayout};
use tracing_subscriber::prelude::*;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = PathBuf::from(std::env::args_os().nth(1).ok_or("supply a new table path")?);
    let source = Source::create(path, TableLayout::tagged_jsonb())?;
    let mut config = ProducerConfig::for_target_root("demo");
    config.batch_delay = Duration::from_millis(25);
    let (layer, control) = source.start(config)?;
    tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || tracing::info!(target: "demo", job = 7_u64));
    let end = Instant::now() + Duration::from_secs(10);
    while control.progress().through_seq == 0 {
        if Instant::now() >= end {
            return Err("WAL deadline exceeded".into());
        }
        thread::sleep(Duration::from_millis(5));
    }
    tokio::runtime::Runtime::new()?.block_on(async {
        let table = source.open_dataset().await?;
        assert_eq!(table.count_rows(None).await?, 0);
        let tail = source.wal_tailer(control.capture_id()).await?;
        let entry = tail.read_entry(1).await?.ok_or("missing first WAL entry")?;
        for batch in entry.batches {
            for (key, row) in source.layout().decode(&batch)? {
                println!("{key:?} {} {:?}", row.kind, row.fields);
            }
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    })?;
    control.shutdown()?;
    Ok(())
}
