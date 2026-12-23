//! Baseline Geometry: Current `(EventSlot<64B>, paired rtrb<u8>)` via
//! `trace-lease` + `trace-event` + `trace-driver` + `trace-arrow`.
//!
//! Mirrors the production `trace-capture` path, including TLS `SPILL_SCRATCH`
//! double-copying on Workload C (3-string HTTP events).

use crate::{KNOWN_KEYS, SITE_HTTP, SITE_POLL, SITE_RPC, SyntheticEvent};
use arrow_array::RecordBatch;
use std::cell::RefCell;
use std::sync::Arc;
use trace_arrow::ArrowProcessor;
use trace_driver::{DriverHandle, ParkedWake};
use trace_event::{
    ClockCalibration, DirectSite, EventSlot, Kind, ScalarTag, SpillTag, push_spill_field,
};
use trace_lease::{Config, Cursor, Pool, Processor, Reader};

thread_local! {
    /// Thread-local spill staging buffer, reproducing `trace-capture`'s
    /// 2-copy path (`&str` -> `SPILL_SCRATCH` -> paired `rtrb<u8>`).
    static SPILL_SCRATCH: RefCell<Vec<u8>> = RefCell::new(Vec::with_capacity(512));
}

/// Thin consumer wrapper around [`trace_arrow::ArrowProcessor`] that applies
/// deferred [`ClockCalibration`] timestamp conversion (matching `RdtscClock`
/// consumer conversion) and accounts for total wire bytes transported.
pub struct CalibratedArrowProcessor<F> {
    calibration: ClockCalibration,
    inner: ArrowProcessor<F>,
    scratch: Vec<EventSlot<&'static DirectSite>>,
    wire_bytes: usize,
}

impl<F: FnMut(RecordBatch)> CalibratedArrowProcessor<F> {
    pub fn new(calibration: ClockCalibration, batch_size: usize, on_batch: F) -> Self {
        Self {
            calibration,
            inner: ArrowProcessor::new(KNOWN_KEYS, batch_size, on_batch),
            scratch: Vec::new(),
            wire_bytes: 0,
        }
    }

    pub fn total_rows(&self) -> usize {
        self.inner.total_rows()
    }

    pub fn total_batches(&self) -> usize {
        self.inner.total_batches()
    }

    pub fn wire_bytes(&self) -> usize {
        self.wire_bytes
    }

    pub fn flush(&mut self) {
        self.inner.flush();
    }
}

impl<F: FnMut(RecordBatch)> Processor<EventSlot<&'static DirectSite>>
    for CalibratedArrowProcessor<F>
{
    fn on_batch(&mut self, events: &[EventSlot<&'static DirectSite>], spill_bytes: &[u8]) {
        self.wire_bytes +=
            std::mem::size_of_val(events) + spill_bytes.len();
        if self.calibration.is_identity_mono_ns() {
            self.inner.on_batch(events, spill_bytes);
        } else {
            self.scratch.clear();
            self.scratch.extend_from_slice(events);
            for ev in &mut self.scratch {
                ev.timestamp = self.calibration.ticks_to_mono_ns(ev.timestamp);
            }
            self.inner.on_batch(&self.scratch, spill_bytes);
        }
    }

    fn on_flush(&mut self) {
        self.inner.flush();
    }
}

/// Construct a baseline `(Pool, Reader)` pair sized for high-throughput lossless emission.
pub fn create_pool(
    initial_blocks: usize,
    max_blocks: usize,
    depth: usize,
    spill_bytes_per_block: usize,
) -> (
    Arc<Pool<EventSlot<&'static DirectSite>>>,
    Reader<EventSlot<&'static DirectSite>>,
) {
    let cfg = Config::growable(initial_blocks, max_blocks, depth, spill_bytes_per_block);
    trace_lease::pool(cfg)
}

/// Spawn the baseline OS-thread consumer driver feeding [`CalibratedArrowProcessor`].
pub fn spawn_driver<F>(
    reader: Reader<EventSlot<&'static DirectSite>>,
    calibration: ClockCalibration,
    batch_size: usize,
    on_batch: F,
) -> DriverHandle<CalibratedArrowProcessor<F>>
where
    F: FnMut(RecordBatch) + Send + 'static,
{
    let proc = CalibratedArrowProcessor::new(calibration, batch_size, on_batch);
    DriverHandle::spawn(reader, proc, ParkedWake::default(), 4096)
}

/// Workload A: Emit a fieldless `Enter`/`Exit`/`Close` event (64-byte `EventSlot`).
#[inline]
pub fn emit_poll(
    pool: &Pool<EventSlot<&'static DirectSite>>,
    cursor: &mut Cursor,
    raw_tsc: u64,
    span_stamp: u64,
    kind: Kind,
) {
    let slot = EventSlot {
        site: &SITE_POLL,
        timestamp: raw_tsc,
        stamp: span_stamp,
        related: span_stamp,
        v0: 0,
        v1: 0,
        spill_bytes: 0,
        spill_fields: 0,
        kind,
        idx0: 0,
        tag0: ScalarTag::Empty,
        idx1: 0,
        tag1: ScalarTag::Empty,
        count: 0,
        _pad: [0; 7],
    };
    pool.emit_blocking(cursor, slot, &[])
        .expect("baseline poll emit");
}

/// Workload B: Emit a 2-scalar (`status: u64`, `ok: bool`) event (64-byte `EventSlot`).
#[inline]
pub fn emit_scalar(
    pool: &Pool<EventSlot<&'static DirectSite>>,
    cursor: &mut Cursor,
    raw_tsc: u64,
    stamp: u64,
    related: u64,
    status: u64,
    ok: bool,
) {
    let slot = EventSlot {
        site: &SITE_RPC,
        timestamp: raw_tsc,
        stamp,
        related,
        v0: status,
        v1: u64::from(ok),
        spill_bytes: 0,
        spill_fields: 0,
        kind: Kind::Event,
        idx0: 0,
        tag0: ScalarTag::U64,
        idx1: 1,
        tag1: ScalarTag::Bool,
        count: 2,
        _pad: [0; 7],
    };
    pool.emit_blocking(cursor, slot, &[])
        .expect("baseline scalar emit");
}

/// Workload C: Emit a 3-string HTTP event (`route`, `method`, `user_agent`).
/// Copies strings into TLS `SPILL_SCRATCH` first, then into paired `rtrb<u8>` (2 copies).
#[inline]
#[allow(clippy::too_many_arguments)]
pub fn emit_http(
    pool: &Pool<EventSlot<&'static DirectSite>>,
    cursor: &mut Cursor,
    raw_tsc: u64,
    stamp: u64,
    related: u64,
    route: &str,
    method: &str,
    user_agent: &str,
) {
    SPILL_SCRATCH.with_borrow_mut(|buf| {
        buf.clear();
        let ok0 = push_spill_field(buf, 0, SpillTag::Utf8, route.as_bytes());
        let ok1 = push_spill_field(buf, 1, SpillTag::Utf8, method.as_bytes());
        let ok2 = push_spill_field(buf, 2, SpillTag::Utf8, user_agent.as_bytes());
        debug_assert!(ok0 && ok1 && ok2);

        let slot = EventSlot {
            site: &SITE_HTTP,
            timestamp: raw_tsc,
            stamp,
            related,
            v0: 0,
            v1: 0,
            spill_bytes: buf.len() as u16,
            spill_fields: 3,
            kind: Kind::Event,
            idx0: 0,
            tag0: ScalarTag::Empty,
            idx1: 0,
            tag1: ScalarTag::Empty,
            count: 0,
            _pad: [0; 7],
        };
        pool.emit_blocking(cursor, slot, buf.as_slice())
            .expect("baseline http emit");
    });
}

/// Emit any [`SyntheticEvent`] through the baseline pipeline.
pub fn emit_synthetic(
    pool: &Pool<EventSlot<&'static DirectSite>>,
    cursor: &mut Cursor,
    ev: &SyntheticEvent,
) {
    match *ev {
        SyntheticEvent::Poll {
            raw_tsc,
            span_stamp,
            kind,
        } => emit_poll(pool, cursor, raw_tsc, span_stamp, kind),
        SyntheticEvent::Scalar {
            raw_tsc,
            stamp,
            related,
            status,
            ok,
        } => emit_scalar(pool, cursor, raw_tsc, stamp, related, status, ok),
        SyntheticEvent::Http {
            raw_tsc,
            stamp,
            related,
            route,
            method,
            user_agent,
        } => emit_http(pool, cursor, raw_tsc, stamp, related, route, method, user_agent),
    }
}
