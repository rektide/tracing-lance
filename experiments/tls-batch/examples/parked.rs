//! Run a real layer, leave the source thread parked, print the silent tail.
use std::{sync::mpsc, thread, time::Duration};
use tls_batch::{Capture, Geometry, Kind, Opaque, pool};
use tracing_subscriber::prelude::*;

fn main() {
    let geometry = Geometry {
        blocks: 8,
        rows_per_block: 16,
        probes: 4,
        quantum: 4,
    };
    let (tx, mut reader) = pool(geometry);
    let subscriber = tracing_subscriber::registry().with(Capture::new(Opaque::Render, move |row| tx.offer(row).unwrap()));
    // Only the reader can send. There is no wake signal from the emitter.
    let (release, parked) = mpsc::channel();
    let emitter = thread::spawn(move || {
        tracing::subscriber::with_default(subscriber, || {
            let label = String::from("green");
            let span = tracing::info_span!("request", label = label.as_str(), status = tracing::field::Empty);
            span.in_scope(|| tracing::info!(bytes = 183_u64, "color = {label}"));
            span.record("status", 200_u64);
            drop(span);
            drop(label);
            parked.recv().unwrap();
        });
    });

    let mut batch = Vec::with_capacity(geometry.quantum);
    let mut through = 0;
    let mut idle = 0;
    while through < 6 {
        if reader.visit(&mut batch).rows == 0 {
            idle += 1;
            if idle == geometry.blocks {
                assert!(!emitter.is_finished(), "emitter stopped before the tail was observed");
                thread::sleep(Duration::from_millis(1));
                idle = 0;
            }
            continue;
        }
        idle = 0;
        for row in batch.drain(..) {
            through += 1;
            println!(
                "{through}: {:?} {} {:?} {:?}",
                row.kind,
                row.site.name(),
                row.subject.or(row.parent),
                row.fields
            );
            if through == 6 {
                assert_eq!(row.kind, Kind::Close);
            }
        }
    }
    // The sixth publication can become visible just before loan release.
    while !reader.try_seal() {
        thread::yield_now();
    }
    assert_eq!(reader.cut().remaining(), 0);
    release.send(()).unwrap();
    emitter.join().unwrap();
}
