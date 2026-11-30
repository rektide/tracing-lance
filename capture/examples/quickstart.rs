//! cargo run -p tracing-lance --example quickstart -- /path/to/new-table
use std::path::PathBuf;
use tracing_lance::{ArchiveOwner, ArchivePolicy, ProducerConfig, Source, TableLayout};
use tracing_subscriber::prelude::*;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = PathBuf::from(std::env::args_os().nth(1).ok_or("supply a new table path")?);
    let provisioned = Source::create(&path, TableLayout::default())?;
    println!("source={}", provisioned.id());
    let source = Source::open(&path, provisioned.id())?;
    let (layer, control) = source.start(ProducerConfig::for_target_root("my_app"))?;
    tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
        tracing::info!(target: "my_app", job = 7_u64, "finished");
    });
    let durable = control.flush_wal()?;
    let drops = control.drop_counts();
    let fields = control.field_counts();
    control.shutdown()?;
    println!("durable={durable:?} drops={drops:?} fields={fields:?}");

    let mut archive = ArchiveOwner::open(&source, ArchivePolicy::default())?;
    let step = archive.step()?;
    assert!(step.shard_errors.is_empty());
    let count = tokio::runtime::Runtime::new()?.block_on(async {
        // Plain Lance: no tracing reader, catalog or WAL overlay in this query.
        let base = lance::Dataset::open(path.to_str().ok_or("UTF-8 path required")?).await?;
        let filter = format!("capture_id = '{}' AND kind = 'event'", durable.capture_id);
        Ok::<_, Box<dyn std::error::Error>>(base.count_rows(Some(filter)).await?)
    })?;
    println!("base_events={count}");
    // This run contains only events. A callback dropped at admission never
    // received a sequence, so compare with the barrier, not the emit count.
    assert_eq!(count as u64, durable.through_seq);
    Ok(())
}
