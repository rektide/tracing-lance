//! Interactive synthetic writer: one flushed row per input line; no background archive/retire.
use std::{
    io::{BufRead, Write},
    path::PathBuf,
    time::Duration,
};
use tracing_lance::{Config, initialize, start};
use tracing_subscriber::prelude::*;
use uuid::Uuid;

fn main() {
    let root = PathBuf::from(std::env::args_os().nth(1).unwrap());
    let id = Uuid::new_v4();
    initialize(&root, id).unwrap();
    let mut c = Config::for_target_root("sparse");
    c.wal_flush_interval = Duration::from_secs(3600);
    c.table_write_interval = c.wal_flush_interval;
    c.cleanup_interval = c.wal_flush_interval;
    c.table_write_bytes = None;
    let (layer, ctl) = start(&root, id, c).unwrap();
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));
    println!("{id}");
    std::io::stdout().flush().unwrap();
    for (i, cmd) in std::io::stdin().lock().lines().enumerate() {
        assert_eq!(cmd.unwrap(), "seal");
        let n = (i + 1) as u64;
        tracing::dispatcher::with_default(&dispatch, || tracing::info!(target: "sparse", n));
        assert_eq!(ctl.flush_wal().unwrap(), n);
        println!("{n}");
        std::io::stdout().flush().unwrap();
    }
    ctl.shutdown().unwrap();
}
