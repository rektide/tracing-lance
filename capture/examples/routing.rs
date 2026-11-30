//! Capture selected target roots, without disabling other subscribers' events.
use std::path::PathBuf;
use tracing_lance::{ProducerConfig, Source, TableLayout};
use tracing_subscriber::prelude::*;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = PathBuf::from(std::env::args_os().nth(1).ok_or("supply a new table path")?);
    let source = Source::create(path, TableLayout::default())?;
    let mut config = ProducerConfig::for_target_root("frontend");
    config.target_roots.push("jobs".into());
    let (layer, control) = source.start(config)?;
    tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || -> tracing_lance::Result<()> {
        tracing::info!(target: "frontend", code = 200_u64);
        control.flush_wal()?;
        tracing::info!(target: "frontend_extra", "not selected");
        tracing::info!(target: "jobs::runner", completed = true);
        Ok(())
    })?;
    let progress = control.shutdown()?;
    assert_eq!(progress.through_seq, 2);
    println!("selected={}", progress.through_seq);
    Ok(())
}
