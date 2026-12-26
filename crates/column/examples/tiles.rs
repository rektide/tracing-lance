//! Run from the repository root: cargo run -p trace-column --example tiles
use arrow_array::UInt64Array;
use trace_column::{DeliveryPolicy, SoaTileArrowConverter, SoaTilePool, SoaTracingSubscriber, detach_record_batch};
use trace_event::{Clock, InstantClock};

fn main() {
    // One slot and one tile make ownership visible. No concurrent reader is needed
    // for this single event; a live blocking producer would need one.
    let pool = SoaTilePool::new(1, 1, 1, DeliveryPolicy::Observability);
    let clock = InstantClock::new();
    let mut converter = SoaTileArrowConverter::new(pool.clone(), clock.calibration().unwrap());
    let sub = SoaTracingSubscriber::new(pool.clone(), clock, false);
    tracing::subscriber::with_default(sub, || {
        tracing::info!(status = 503_u64, route = "/orders");
    });
    pool.flush_all();
    let tile = pool.try_recv_tile().expect("one published tile");
    let batch = converter.try_convert(tile).unwrap();
    let saved = detach_record_batch(&batch);
    let status = batch["status"].clone();
    drop(batch);
    println!("holding status: {} writable tiles", pool.available_write_tiles());
    drop(status);
    println!("after release: {} writable tiles", pool.available_write_tiles());
    let values = saved["status"].as_any().downcast_ref::<UInt64Array>().unwrap();
    println!("detached status: {}", values.value(0));
    pool.flush_and_close();
}
