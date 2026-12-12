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
    let (ready, emitted) = mpsc::channel();
    let (release, parked) = mpsc::channel();
    let emitter = thread::spawn(move || {
        tracing::subscriber::with_default(subscriber, || {
            let label = String::from("green");
            let span = tracing::info_span!("request", label = label.as_str(), status = tracing::field::Empty);
            span.in_scope(|| tracing::info!(bytes = 183_u64, "color = {label}"));
            span.record("status", 200_u64);
            drop(span);
            drop(label);
            ready.send(()).unwrap(); // test gate only; no queue operation
            parked.recv().unwrap();
        });
    });

    emitted.recv().unwrap();
    let mut batch = Vec::with_capacity(geometry.quantum);
    let mut through = 0;
    let mut idle = 0;
    while through < 6 {
        if reader.visit(&mut batch).rows == 0 {
            idle += 1;
            if idle == geometry.blocks {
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
    assert!(reader.try_seal());
    assert_eq!(reader.cut().remaining(), 0);
    release.send(()).unwrap();
    emitter.join().unwrap();
}
