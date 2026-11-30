//! Usage: cargo run -p tracing-lance --example timed -- /absolute/new/private-root
use std::{
    path::PathBuf,
    thread,
    time::{Duration, Instant},
};
use tracing_lance::{Config, Error, initialize, start};
use tracing_lance_history::{Error as HistoryError, read_hot};
use tracing_subscriber::prelude::*;
use uuid::Uuid;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = PathBuf::from(std::env::args_os().nth(1).ok_or("supply a new absolute root under an owned directory")?);
    let id = Uuid::new_v4();
    initialize(&path, id)?;
    let mut cfg = Config::for_target_roots(["demo", "jobs"]);
    cfg.wal_flush_interval = Duration::from_millis(25);
    cfg.table_write_interval = Duration::from_secs(1);
    cfg.cleanup_interval = Duration::from_millis(100);
    cfg.wal_retention = Duration::from_secs(2);
    let (layer, control) = start(&path, id, cfg)?;
    tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
        let span = tracing::info_span!(target:"demo","job", job=7_u64, status=tracing::field::Empty);
        let _entered = span.enter();
        tracing::info!(target:"jobs::dispatch", message="finished", ok=true);
        span.record("status", "done");
    });
    let deadline = Instant::now() + Duration::from_secs(45);
    let wait = |predicate: &dyn Fn() -> bool| -> Result<(), Error> {
        while !predicate() {
            if Instant::now() >= deadline {
                return Err(Error::Stopped);
            }
            thread::sleep(Duration::from_millis(5));
        }
        Ok(())
    };
    wait(&|| control.progress().wal_ordinal == 4)?;
    let hot = read_hot(&path, id, 0)?.ok_or("missing WAL entry")?;
    println!("generation={id} first_ordinal={} hot_rows={}", hot.first_ordinal, hot.rows.len());
    wait(&|| control.progress().table_ordinal == 4)?;
    let rt = tokio::runtime::Runtime::new()?;
    let count = rt.block_on(async {
        let ds = lance::Dataset::open(path.join("events.lance").to_str().unwrap()).await?;
        ds.count_rows(Some("kind = 'event'".into())).await
    })?;
    println!("table_events={count}");
    assert_eq!(count, 1);
    wait(&|| control.progress().retired_segment >= hot.segment)?;
    assert!(matches!(read_hot(&path, id, 0), Err(HistoryError::Gap(_))));
    println!("{:?}", control.shutdown()?);
    Ok(())
}
