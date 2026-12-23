//! Shared Exercise 5 and Epoch 2 `req_c` workloads emitted through unmodified
//! `tracing` macros.

use std::thread;
use trace_capture::reset_thread_cursor;

/// Emit the exact 8-observation Exercise 5 workload:
/// - `req_a` Open (`req_id = "req_a"`, `stage = Empty`)
/// - `req_b` Open (`req_id = "req_b"`)
/// - `req_b.follows_from(&req_a)`
/// - Cross-worker move of `req_a`:
///   - `req_a.record("stage", "parsed")`
///   - `req_a.record("stage", "routed")`
///   - quiet `tracing::error!(parent: &req_a, status = -3_i64, payload = "a\u{0001}b")`
///   - `drop(req_a)` (Close)
/// - `drop(req_b)` (Close on origin thread)
pub fn emit_exercise_5_workload(dispatch: &tracing::Dispatch) {
    reset_thread_cursor();

    let (req_a, req_b) = tracing::dispatcher::with_default(dispatch, || {
        let req_a = tracing::info_span!(
            parent: None,
            "request",
            req_id = "req_a",
            stage = tracing::field::Empty,
        );
        let req_b = tracing::info_span!(
            parent: None,
            "request",
            req_id = "req_b",
        );
        req_b.follows_from(&req_a);
        (req_a, req_b)
    });

    let d_worker = dispatch.clone();
    let worker = thread::spawn(move || {
        reset_thread_cursor();
        tracing::dispatcher::with_default(&d_worker, || {
            req_a.record("stage", "parsed");
            req_a.record("stage", "routed");
            tracing::error!(
                parent: &req_a,
                status = -3_i64,
                payload = "a\u{0001}b"
            );
            drop(req_a);
        });
        reset_thread_cursor();
    });
    worker.join().expect("exercise 5 worker thread panicked");

    tracing::dispatcher::with_default(dispatch, || {
        drop(req_b);
    });
    reset_thread_cursor();
}

/// Emit the exact 3-observation Epoch 2 workload (`req_c`: Open, Event, Close).
pub fn emit_epoch2_req_c_workload(dispatch: &tracing::Dispatch) {
    reset_thread_cursor();
    tracing::dispatcher::with_default(dispatch, || {
        let req_c = tracing::info_span!(
            parent: None,
            "request",
            req_id = "req_c",
        );
        tracing::info!(
            parent: &req_c,
            status = 201_u64,
            route = "/epoch2",
            note = "resumed",
        );
        drop(req_c);
    });
    reset_thread_cursor();
}

/// Emit `count` un-receipted burst events starting at `start_seq`.
pub fn emit_burst_events(dispatch: &tracing::Dispatch, start_seq: u64, count: u64) {
    tracing::dispatcher::with_default(dispatch, || {
        for seq in start_seq..(start_seq + count) {
            tracing::info!(
                parent: None,
                burst_seq = seq,
                route = "/burst",
                delta = -(seq as i64),
            );
        }
    });
}
