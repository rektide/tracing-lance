#![deny(unsafe_code)]

use predecessor_free_and_flight_recorder::shm::{ShmEmitInput, ShmProducer};
use std::{env, path::PathBuf, sync::Arc, thread};

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() < 4 {
        eprintln!("usage: shm-emitter <shm_path> <threads> <events_per_thread> [yield_every]");
        std::process::exit(2);
    }
    let path = PathBuf::from(&args[1]);
    let threads: usize = args[2].parse().expect("valid threads");
    let events_per_thread: u64 = args[3].parse().expect("valid events_per_thread");
    let yield_every: u64 = args
        .get(4)
        .map(|s| s.parse().expect("valid yield_every"))
        .unwrap_or(512);

    let prod = Arc::new(ShmProducer::open_file(&path).expect("open shm file"));
    let site_ok = prod
        .register_site("child::emitter", "work_step", 2, &["seq", "tag"])
        .expect("register site_ok");
    let site_err = prod
        .register_site("child::emitter", "fault_signal", 4, &["seq", "code"])
        .expect("register site_err");

    thread::scope(|s| {
        for tid in 0..threads {
            let prod = prod.clone();
            let emitter_id = (tid + 1) as u16;
            s.spawn(move || {
                let mut seq = 0u64;
                while events_per_thread == 0 || seq < events_per_thread {
                    let is_err = seq > 0 && seq.is_multiple_of(4096);
                    prod.emit(&ShmEmitInput {
                        timestamp: 100_000 + seq,
                        emitter_id,
                        emitter_seq: seq,
                        related: 0,
                        v0: seq,
                        v1: u64::from(emitter_id) * 10_000 + (seq & 0xFFF),
                        site_id: if is_err { site_err } else { site_ok },
                        kind: 4,
                        level: if is_err { 4 } else { 2 },
                        tag0: 1,
                        tag1: 1,
                        idx0: 0,
                        idx1: 1,
                        count: 2,
                    });
                    seq += 1;
                    if yield_every > 0 && seq.is_multiple_of(yield_every) {
                        thread::yield_now();
                    }
                }
            });
        }
    });
}
