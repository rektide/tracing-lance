//! Run from the repository root: cargo run -p trace-arrow --example requests
use arrow_array::{Array, UInt64Array};
use trace_arrow::{ArrowProcessor, KnownKey, decode_extra_row};
use trace_capture::{DeliveryPolicy, RingweaveSubscriber};
use trace_driver::{DriverHandle, ParkedWake};
use trace_event::InstantClock;
use trace_lease::{Config, FanOut, pool};
use trace_metrics::MetricsProcessor;

fn main() -> Result<(), trace_driver::DriverError> {
    let (tx, rx) = pool(Config::fixed(4, 64, 4096));
    let sub = RingweaveSubscriber::new(tx, InstantClock::new(), DeliveryPolicy::Authoritative);
    let drops = sub.drops().clone();

    // One reader, two required outputs. Only the Arrow branch builds columns.
    let keys = [KnownKey::u64("status"), KnownKey::dict_str("route")];
    let arrow = ArrowProcessor::new(&keys, 128, |batch| {
        println!("Arrow: {} rows", batch.num_rows());
        let status = batch["status"].as_any().downcast_ref::<UInt64Array>().unwrap();
        for row in 0..batch.num_rows() {
            if status.is_valid(row) {
                println!("  {} {:?}", status.value(row), decode_extra_row(&batch["extra"], row));
            }
        }
    });
    let outputs = FanOut {
        first: arrow,
        second: MetricsProcessor::new("latency_us", Some("ok")),
    };
    let worker = DriverHandle::spawn(rx, outputs, ParkedWake::default(), 64);

    tracing::subscriber::with_default(sub, || {
        for (status, latency_us) in [(200_u64, 140_u64), (503, 860)] {
            let request = tracing::info_span!("request", route = "/orders");
            tracing::info!(parent: &request, status, latency_us, ok = status < 400);
        }
    });

    // Shutdown drains and flushes the partial batch before returning the processors.
    let outputs = worker.try_shutdown()?;
    let stats = outputs.second.snapshot();
    println!(
        "{} replies, {} failed, {} us total, {} dropped",
        stats.matched_events,
        stats.ok_false,
        stats.sum,
        drops.total_dropped()
    );
    Ok(())
}
