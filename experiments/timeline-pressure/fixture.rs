use std::{
    path::PathBuf,
    thread,
    time::{Duration, Instant},
};
use tracing_lance::{Config, initialize, start};
use tracing_subscriber::prelude::*;
use uuid::Uuid;

fn main() {
    let args: Vec<_> = std::env::args().collect();
    let root = PathBuf::from(&args[2]);
    let gen_id = Uuid::parse_str(&args[3]).unwrap();
    let mut cfg = Config::for_target_root("timeline");
    let hour = Duration::from_secs(3600);
    cfg.wal_flush_interval = hour;
    cfg.table_write_interval = hour;
    cfg.cleanup_interval = hour;
    cfg.wal_retention = hour;
    cfg.table_write_bytes = None;
    match args[1].as_str() {
        "seed" => {
            initialize(&root, gen_id).unwrap();
            let (layer, ctl) = start(&root, gen_id, cfg).unwrap();
            tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
                let a = tracing::info_span!(target:"timeline", "A");
                let b = tracing::info_span!(target:"timeline", "B");
                for n in 3..193u64 {
                    if n == 72 || n == 73 {
                        let (abc, d) = if n == 72 {
                            ("x".repeat(928), "x".repeat(925))
                        } else {
                            ("\"".repeat(1024), "\"".repeat(1024))
                        };
                        tracing::event!(name:"mark", target:"timeline", parent:&a, tracing::Level::INFO, a=abc.as_str(), b=abc.as_str(), c=abc.as_str(), d=d.as_str());
                    } else {
                        tracing::event!(name:"mark", target:"timeline", parent:&a, tracing::Level::INFO, n, message="x".repeat(840).as_str());
                    }
                }
                drop(a);
                assert_eq!(ctl.flush_wal().unwrap(), 193);
                let p = ctl.shutdown().unwrap();
                println!("seed {p:?}");
                assert_eq!((p.enqueued, p.dropped, p.wal_ordinal, p.table_ordinal, p.retired_segment), (193, 0, 193, 0, 0));
                drop(b); // receiver already closed; B has no observed close in the captured prefix
            });
        }
        "retire" => {
            cfg.table_write_interval = Duration::from_millis(25);
            cfg.cleanup_interval = Duration::from_millis(25);
            cfg.wal_retention = Duration::ZERO;
            let (_, ctl) = start(&root, gen_id, cfg).unwrap();
            let deadline = Instant::now() + Duration::from_secs(40);
            while ctl.progress().retired_segment < 4 {
                assert!(Instant::now() < deadline, "{:?}", ctl.progress());
                thread::sleep(Duration::from_millis(5));
            }
            let p = ctl.shutdown().unwrap();
            println!("retire {p:?}");
            assert_eq!(
                (p.enqueued, p.dropped, p.wal_ordinal, p.table_ordinal, p.retired_segment, p.maintenance_errors),
                (0, 0, 193, 193, 4, 0)
            );
        }
        _ => panic!("seed or retire"),
    }
}
