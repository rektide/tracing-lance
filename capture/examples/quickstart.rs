//! Usage: cargo run -p tracing-lance --example quickstart -- /absolute/new/private-root
use std::path::PathBuf;
use tracing_lance::{Config, initialize, start};
use tracing_lance_reader::{Mode, Reader, Start, Step};
use tracing_subscriber::prelude::*;
use uuid::Uuid;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = PathBuf::from(std::env::args_os().nth(1).ok_or("supply a new absolute root under an owned directory")?);

    // Provision a fresh demo history. In an application, take both values from operator configuration.
    let generation = Uuid::new_v4();
    initialize(&root, generation)?;

    // Run setup, blocking controls and readback outside Tokio.
    let (layer, control) = start(&root, generation, Config::for_target_root("my_app"))?;
    tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
        let job = 7_u64;
        tracing::info!(target: "my_app", job, "finished job {job}");
    });
    let wal_ordinal = control.flush_wal()?;
    let progress = control.shutdown()?;
    if progress.dropped != 0 {
        eprintln!("capture dropped {} rows: {:?}", progress.dropped, progress.drop_reasons);
        return Err("capture dropped the demo event".into());
    }
    println!("wal_ordinal={wal_ordinal} table_ordinal={}", progress.table_ordinal);

    // The stopped history can be read even if the table is behind the WAL.
    let mut reader = Reader::open(&root, generation, Start::Beginning, Mode::Once)?;
    loop {
        match reader.poll()? {
            Step::Rows(page) => {
                for record in page {
                    println!("{} {} {} {}", record.ordinal(), record.row.kind, record.row.target, record.row.fields_json);
                }
            }
            Step::Done(_) => return Ok(()),
            Step::Progress => continue,
            Step::Contended | Step::AtTip(_) => return Err("unexpected reader state for a private, stopped history".into()),
        }
    }
}
