//! Axis 3A: Unified Contiguous Byte-Slab (Block Arena, 100% Safe Rust).
//!
//! Replaces the paired `(rtrb<EventSlot<64B>>, rtrb<u8>)` transport and TLS
//! `SPILL_SCRATCH` double-copy with leased 64 KiB contiguous `Box<[u8]>` slabs:
//!
//! 1. **16-byte compact records (`FRAME_COMPACT_16`)** for fieldless
//!    `Enter`/`Exit`/`Close` async poll events:
//!    `[tag_and_kind: u8, site_id: u16, _pad: u8, delta_tsc: u32, span_stamp: u64]`
//!    — **4× denser** than 64-byte `EventSlot` (4 events per cache line!).
//! 2. **29-byte compact scalar records (`FRAME_SCALAR_2`)** for 2-scalar
//!    `(status: u64, ok: bool)` events (over **2.2× denser** than 64B `EventSlot`).
//! 3. **Single-pass variable-length framing (`FRAME_VAR_FIELDS`)** where strings
//!    (`route`, `method`, `user_agent`) are copied **directly into the leased
//!    slab in 1 pass** with zero `SPILL_SCRATCH` staging buffer and a single
//!    SPSC write cursor.
//!
//! Consumer decodes each contiguous byte-slab linearly into the **exact same
//! Arrow `RecordBatch` schema** as [`trace_arrow::ArrowProcessor`].

use crate::{
    CALLSITE_LABELS, KNOWN_KEYS, SITE_ID_HTTP, SITE_ID_POLL, SITE_ID_RPC, SITE_LEVELS,
    SyntheticEvent,
};
use arrow_array::{
    ArrayRef, DictionaryArray, RecordBatch, StringArray,
    builder::{
        BooleanBuilder, StringDictionaryBuilder, UInt8Builder, UInt16Builder, UInt64Builder,
    },
    new_null_array,
    types::UInt16Type,
};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use std::{
    collections::VecDeque,
    sync::{Arc, Condvar, Mutex},
    thread::{self, JoinHandle},
};
use trace_event::{ClockCalibration, Kind, ScalarTag, SpillTag, stamp_thread_idx};

/// Size of each leased byte-slab (64 KiB).
pub const SLAB_BYTES: usize = 64 * 1024;

/// Compact 16-byte frame for fieldless `Enter`/`Exit`/`Close` events:
/// `[tag_and_kind: u8, site_id: u16 LE, _pad: u8, delta_tsc: u32 LE, span_stamp: u64 LE]`.
pub const COMPACT_POLL_FRAME_BYTES: usize = 16;

const FRAME_COMPACT_16: u8 = 0;
const FRAME_SCALAR_2: u8 = 1;
const FRAME_VAR_FIELDS: u8 = 2;

const FLAG_HAS_RELATED: u8 = 1 << 0;
const FLAG_FULL_TS: u8 = 1 << 1;

/// A sealed 64 KiB byte-slab handed from producer to consumer.
pub struct SealedSlab {
    pub buf: Box<[u8]>,
    pub len: usize,
    pub base_tsc: u64,
    pub row_count: u32,
}

struct FreeState {
    slabs: Vec<Box<[u8]>>,
    allocated: usize,
    max_slabs: usize,
}

struct ReadyState {
    queue: VecDeque<SealedSlab>,
    closed: bool,
}

/// Bounded pool of reusable 64 KiB contiguous byte-slabs with credit backpressure.
pub struct ByteSlabPool {
    free_mu: Mutex<FreeState>,
    free_cv: Condvar,
    ready_mu: Mutex<ReadyState>,
    ready_cv: Condvar,
}

impl ByteSlabPool {
    pub fn new(initial_slabs: usize, max_slabs: usize) -> Arc<Self> {
        let initial = initial_slabs.max(1).min(max_slabs.max(1));
        let max = max_slabs.max(initial);
        let mut slabs = Vec::with_capacity(max);
        for _ in 0..initial {
            slabs.push(vec![0u8; SLAB_BYTES].into_boxed_slice());
        }
        Arc::new(Self {
            free_mu: Mutex::new(FreeState {
                slabs,
                allocated: initial,
                max_slabs: max,
            }),
            free_cv: Condvar::new(),
            ready_mu: Mutex::new(ReadyState {
                queue: VecDeque::with_capacity(max),
                closed: false,
            }),
            ready_cv: Condvar::new(),
        })
    }

    /// Acquire a 64 KiB byte-slab, growing up to `max_slabs` or blocking until
    /// the consumer recycles a slab.
    fn acquire_slab(&self) -> Box<[u8]> {
        let mut guard = self.free_mu.lock().unwrap();
        loop {
            if let Some(buf) = guard.slabs.pop() {
                return buf;
            }
            if guard.allocated < guard.max_slabs {
                guard.allocated += 1;
                drop(guard);
                return vec![0u8; SLAB_BYTES].into_boxed_slice();
            }
            guard = self.free_cv.wait(guard).unwrap();
        }
    }

    /// Return a consumed slab back into the free pool and wake any waiting producer.
    pub fn recycle_slab(&self, buf: Box<[u8]>) {
        let mut guard = self.free_mu.lock().unwrap();
        guard.slabs.push(buf);
        drop(guard);
        self.free_cv.notify_one();
    }

    /// Publish a sealed slab to the consumer queue.
    fn publish_slab(&self, slab: SealedSlab) {
        let mut guard = self.ready_mu.lock().unwrap();
        guard.queue.push_back(slab);
        drop(guard);
        self.ready_cv.notify_one();
    }

    /// Signal that all producers have flushed and finished.
    pub fn close(&self) {
        let mut guard = self.ready_mu.lock().unwrap();
        guard.closed = true;
        drop(guard);
        self.ready_cv.notify_all();
    }

    /// Wait for and pop the next ready slab, or `None` once closed and drained.
    pub fn recv_slab(&self) -> Option<SealedSlab> {
        let mut guard = self.ready_mu.lock().unwrap();
        loop {
            if let Some(slab) = guard.queue.pop_front() {
                return Some(slab);
            }
            if guard.closed {
                return None;
            }
            guard = self.ready_cv.wait(guard).unwrap();
        }
    }

    /// Non-blocking pop of a ready slab (for synchronous test draining).
    pub fn try_recv_slab(&self) -> Option<SealedSlab> {
        self.ready_mu.lock().unwrap().queue.pop_front()
    }

    /// Create an exclusive producer write cursor over this pool.
    pub fn cursor(self: &Arc<Self>) -> ByteSlabCursor {
        ByteSlabCursor {
            pool: Arc::clone(self),
            active: None,
        }
    }
}

struct ActiveSlab {
    buf: Box<[u8]>,
    pos: usize,
    base_tsc: u64,
    row_count: u32,
}

/// Exclusive per-thread / per-stream write cursor into a leased 64 KiB byte-slab.
///
/// Hot-path writes touch only `&mut active.buf[pos..]` — zero atomics, zero locks,
/// zero `SPILL_SCRATCH` double-copying.
pub struct ByteSlabCursor {
    pool: Arc<ByteSlabPool>,
    active: Option<ActiveSlab>,
}

impl ByteSlabCursor {
    #[inline]
    fn ensure_room(&mut self, needed: usize, first_tsc: u64) -> &mut ActiveSlab {
        debug_assert!(needed <= SLAB_BYTES, "record exceeds 64 KiB slab size");
        let must_rotate = match &self.active {
            Some(a) => a.pos + needed > a.buf.len(),
            None => true,
        };
        if must_rotate {
            self.rotate(first_tsc);
        }
        let active = self.active.as_mut().unwrap();
        if active.row_count == 0 {
            active.base_tsc = first_tsc;
        }
        active
    }

    #[cold]
    fn rotate(&mut self, next_base_tsc: u64) {
        if let Some(prev) = self.active.take()
            && prev.pos > 0
        {
            self.pool.publish_slab(SealedSlab {
                buf: prev.buf,
                len: prev.pos,
                base_tsc: prev.base_tsc,
                row_count: prev.row_count,
            });
        } else if let Some(prev) = self.active.take() {
            self.pool.recycle_slab(prev.buf);
        }
        let buf = self.pool.acquire_slab();
        self.active = Some(ActiveSlab {
            buf,
            pos: 0,
            base_tsc: next_base_tsc,
            row_count: 0,
        });
    }

    /// Seal and publish the current partial slab (if non-empty).
    pub fn flush(&mut self) {
        if let Some(prev) = self.active.take() {
            if prev.pos > 0 {
                self.pool.publish_slab(SealedSlab {
                    buf: prev.buf,
                    len: prev.pos,
                    base_tsc: prev.base_tsc,
                    row_count: prev.row_count,
                });
            } else {
                self.pool.recycle_slab(prev.buf);
            }
        }
    }

    /// Workload A: Emit a fieldless `Enter`/`Exit`/`Close` event.
    ///
    /// Uses the **16-byte compact record** whenever `raw_tsc - base_tsc <= u32::MAX`
    /// (the 99.999% fast path — 4× denser than 64-byte `EventSlot`!).
    #[inline]
    pub fn emit_poll(&mut self, raw_tsc: u64, span_stamp: u64, kind: Kind) {
        // Check if we fit in the 16-byte compact record on the current slab.
        let can_compact = match &self.active {
            Some(a) if a.row_count > 0 => {
                raw_tsc >= a.base_tsc && (raw_tsc - a.base_tsc) <= u64::from(u32::MAX)
            }
            _ => true,
        };

        if can_compact {
            let active = self.ensure_room(COMPACT_POLL_FRAME_BYTES, raw_tsc);
            let delta = (raw_tsc - active.base_tsc) as u32;
            let pos = active.pos;
            let dst = &mut active.buf[pos..pos + COMPACT_POLL_FRAME_BYTES];
            dst[0] = (FRAME_COMPACT_16 << 4) | (kind as u8 & 0x0F);
            dst[1..3].copy_from_slice(&SITE_ID_POLL.to_le_bytes());
            dst[3] = 0;
            dst[4..8].copy_from_slice(&delta.to_le_bytes());
            dst[8..16].copy_from_slice(&span_stamp.to_le_bytes());
            active.pos = pos + COMPACT_POLL_FRAME_BYTES;
            active.row_count += 1;
        } else {
            // Clock jump / long idle gap: rotate slab so base_tsc resets and stays 16B!
            self.rotate(raw_tsc);
            let active = self.active.as_mut().unwrap();
            let dst = &mut active.buf[0..COMPACT_POLL_FRAME_BYTES];
            dst[0] = (FRAME_COMPACT_16 << 4) | (kind as u8 & 0x0F);
            dst[1..3].copy_from_slice(&SITE_ID_POLL.to_le_bytes());
            dst[3] = 0;
            dst[4..8].copy_from_slice(&0u32.to_le_bytes());
            dst[8..16].copy_from_slice(&span_stamp.to_le_bytes());
            active.pos = COMPACT_POLL_FRAME_BYTES;
            active.row_count = 1;
        }
    }

    /// Workload B: Emit a 2-scalar (`status: u64`, `ok: bool`) event in 29 bytes
    /// (or 37 bytes if `related != 0`).
    #[inline]
    pub fn emit_scalar(
        &mut self,
        raw_tsc: u64,
        stamp: u64,
        related: u64,
        status: u64,
        ok: bool,
    ) {
        let has_related = related != 0;
        let full_ts = match &self.active {
            Some(a) if a.row_count > 0 => {
                raw_tsc < a.base_tsc || (raw_tsc - a.base_tsc) > u64::from(u32::MAX)
            }
            _ => false,
        };
        let ts_len = if full_ts { 8 } else { 4 };
        let rel_len = if has_related { 8 } else { 0 };
        // Header (4) + ts (4|8) + stamp (8) + rel (0|8) + u64 field (10) + bool field (3)
        let frame_len = 4 + ts_len + 8 + rel_len + 10 + 3;

        let active = self.ensure_room(frame_len, raw_tsc);
        // Re-evaluate full_ts if ensure_room rotated to a fresh slab
        let actual_full_ts =
            raw_tsc < active.base_tsc || (raw_tsc - active.base_tsc) > u64::from(u32::MAX);
        let actual_ts_len = if actual_full_ts { 8 } else { 4 };
        let actual_len = 4 + actual_ts_len + 8 + rel_len + 10 + 3;

        let mut flags = 2u8 << 2; // scalar_count = 2
        if has_related {
            flags |= FLAG_HAS_RELATED;
        }
        if actual_full_ts {
            flags |= FLAG_FULL_TS;
        }

        let pos = active.pos;
        let dst = &mut active.buf[pos..pos + actual_len];
        dst[0] = (FRAME_SCALAR_2 << 4) | (Kind::Event as u8 & 0x0F);
        dst[1..3].copy_from_slice(&SITE_ID_RPC.to_le_bytes());
        dst[3] = flags;
        let mut p = 4;
        if actual_full_ts {
            dst[p..p + 8].copy_from_slice(&raw_tsc.to_le_bytes());
            p += 8;
        } else {
            let delta = (raw_tsc - active.base_tsc) as u32;
            dst[p..p + 4].copy_from_slice(&delta.to_le_bytes());
            p += 4;
        }
        dst[p..p + 8].copy_from_slice(&stamp.to_le_bytes());
        p += 8;
        if has_related {
            dst[p..p + 8].copy_from_slice(&related.to_le_bytes());
            p += 8;
        }
        // Field 0: status: u64
        dst[p] = 0;
        dst[p + 1] = ScalarTag::U64 as u8;
        dst[p + 2..p + 10].copy_from_slice(&status.to_le_bytes());
        p += 10;
        // Field 1: ok: bool
        dst[p] = 1;
        dst[p + 1] = ScalarTag::Bool as u8;
        dst[p + 2] = u8::from(ok);
        p += 3;
        debug_assert_eq!(p, actual_len);

        active.pos = pos + actual_len;
        active.row_count += 1;
    }

    /// Workload C: Emit a 3-string HTTP event (`route`, `method`, `user_agent`)
    /// **directly into the leased byte-slab in 1 single pass** — zero `SPILL_SCRATCH`
    /// double-copy!
    #[inline]
    pub fn emit_http(
        &mut self,
        raw_tsc: u64,
        stamp: u64,
        related: u64,
        route: &str,
        method: &str,
        user_agent: &str,
    ) {
        let rb = route.as_bytes();
        let mb = method.as_bytes();
        let ub = user_agent.as_bytes();
        let fields_bytes = (4 + rb.len()) + (4 + mb.len()) + (4 + ub.len());

        let has_related = related != 0;
        let rel_len = if has_related { 8 } else { 0 };
        let worst_len = 5 + 8 + 8 + rel_len + fields_bytes;

        let active = self.ensure_room(worst_len, raw_tsc);
        let full_ts =
            raw_tsc < active.base_tsc || (raw_tsc - active.base_tsc) > u64::from(u32::MAX);
        let ts_len = if full_ts { 8 } else { 4 };
        let actual_len = 5 + ts_len + 8 + rel_len + fields_bytes;

        let mut flags = 0u8;
        if has_related {
            flags |= FLAG_HAS_RELATED;
        }
        if full_ts {
            flags |= FLAG_FULL_TS;
        }

        let pos = active.pos;
        let dst = &mut active.buf[pos..pos + actual_len];
        dst[0] = (FRAME_VAR_FIELDS << 4) | (Kind::Event as u8 & 0x0F);
        dst[1..3].copy_from_slice(&SITE_ID_HTTP.to_le_bytes());
        dst[3] = flags;
        dst[4] = 3; // 3 fields
        let mut p = 5;
        if full_ts {
            dst[p..p + 8].copy_from_slice(&raw_tsc.to_le_bytes());
            p += 8;
        } else {
            let delta = (raw_tsc - active.base_tsc) as u32;
            dst[p..p + 4].copy_from_slice(&delta.to_le_bytes());
            p += 4;
        }
        dst[p..p + 8].copy_from_slice(&stamp.to_le_bytes());
        p += 8;
        if has_related {
            dst[p..p + 8].copy_from_slice(&related.to_le_bytes());
            p += 8;
        }

        // Single-pass direct copy of all 3 strings straight into leased slab memory!
        for (idx, bytes) in [(0u8, rb), (1u8, mb), (2u8, ub)] {
            dst[p] = idx;
            dst[p + 1] = SpillTag::Utf8 as u8;
            dst[p + 2..p + 4].copy_from_slice(&(bytes.len() as u16).to_le_bytes());
            p += 4;
            dst[p..p + bytes.len()].copy_from_slice(bytes);
            p += bytes.len();
        }
        debug_assert_eq!(p, actual_len);

        active.pos = pos + actual_len;
        active.row_count += 1;
    }

    /// Emit any [`SyntheticEvent`] into the unified byte-slab.
    pub fn emit_synthetic(&mut self, ev: &SyntheticEvent) {
        match *ev {
            SyntheticEvent::Poll {
                raw_tsc,
                span_stamp,
                kind,
            } => self.emit_poll(raw_tsc, span_stamp, kind),
            SyntheticEvent::Scalar {
                raw_tsc,
                stamp,
                related,
                status,
                ok,
            } => self.emit_scalar(raw_tsc, stamp, related, status, ok),
            SyntheticEvent::Http {
                raw_tsc,
                stamp,
                related,
                route,
                method,
                user_agent,
            } => self.emit_http(raw_tsc, stamp, related, route, method, user_agent),
        }
    }
}

impl Drop for ByteSlabCursor {
    fn drop(&mut self) {
        self.flush();
    }
}

/// Build the exact same Arrow `Schema` as [`trace_arrow::ArrowProcessor`] with [`KNOWN_KEYS`].
pub fn arrow_processor_schema() -> (SchemaRef, DataType) {
    let extra_fields = Fields::from(vec![
        Field::new(
            "key_sym",
            DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)),
            false,
        ),
        Field::new("val", DataType::Utf8, false),
        Field::new("tag", DataType::UInt8, false),
    ]);
    let extra_item = Field::new("item", DataType::Struct(extra_fields), true);
    let extra_type = DataType::List(Arc::new(extra_item));

    let mut fields = vec![
        Field::new("timestamp", DataType::UInt64, false),
        Field::new("stamp", DataType::UInt64, false),
        Field::new("related", DataType::UInt64, false),
        Field::new("origin_thread", DataType::UInt16, false),
        Field::new("kind", DataType::UInt8, false),
        Field::new(
            "callsite",
            DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)),
            false,
        ),
        Field::new("level", DataType::UInt8, false),
    ];
    for k in KNOWN_KEYS {
        let dt = match k.ty {
            trace_arrow::KnownType::U64 => DataType::UInt64,
            trace_arrow::KnownType::I64 => DataType::Int64,
            trace_arrow::KnownType::F64 => DataType::Float64,
            trace_arrow::KnownType::Bool => DataType::Boolean,
            trace_arrow::KnownType::DictStr => {
                DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8))
            }
        };
        fields.push(Field::new(k.name, dt, true));
    }
    fields.push(Field::new("extra", extra_type.clone(), true));

    (Arc::new(Schema::new(fields)), extra_type)
}

/// Linear consumer decoding contiguous 64 KiB [`SealedSlab`]s directly into
/// Arrow [`RecordBatch`]es matching [`trace_arrow::ArrowProcessor`]'s schema.
pub struct ByteSlabArrowDecoder<F> {
    schema: SchemaRef,
    extra_type: DataType,
    callsite_values: Arc<StringArray>,
    calibration: ClockCalibration,
    batch_size: usize,

    timestamp: UInt64Builder,
    stamp: UInt64Builder,
    related: UInt64Builder,
    origin_thread: UInt16Builder,
    kind: UInt8Builder,
    callsite_keys: UInt16Builder,
    level: UInt8Builder,

    status: UInt64Builder,
    ok: BooleanBuilder,
    route: StringDictionaryBuilder<UInt16Type>,
    method: StringDictionaryBuilder<UInt16Type>,
    user_agent: StringDictionaryBuilder<UInt16Type>,

    pending_rows: usize,
    total_rows: usize,
    total_batches: usize,
    wire_bytes: usize,
    slabs_decoded: usize,
    on_batch: F,
}

impl<F: FnMut(RecordBatch)> ByteSlabArrowDecoder<F> {
    pub fn new(calibration: ClockCalibration, batch_size: usize, on_batch: F) -> Self {
        let (schema, extra_type) = arrow_processor_schema();
        let callsite_values = Arc::new(StringArray::from_iter_values(CALLSITE_LABELS));
        Self {
            schema,
            extra_type,
            callsite_values,
            calibration,
            batch_size,
            timestamp: UInt64Builder::with_capacity(batch_size),
            stamp: UInt64Builder::with_capacity(batch_size),
            related: UInt64Builder::with_capacity(batch_size),
            origin_thread: UInt16Builder::with_capacity(batch_size),
            kind: UInt8Builder::with_capacity(batch_size),
            callsite_keys: UInt16Builder::with_capacity(batch_size),
            level: UInt8Builder::with_capacity(batch_size),
            status: UInt64Builder::with_capacity(batch_size),
            ok: BooleanBuilder::with_capacity(batch_size),
            route: StringDictionaryBuilder::with_capacity(batch_size, 32, 1024),
            method: StringDictionaryBuilder::with_capacity(batch_size, 16, 256),
            user_agent: StringDictionaryBuilder::with_capacity(batch_size, 32, 2048),
            pending_rows: 0,
            total_rows: 0,
            total_batches: 0,
            wire_bytes: 0,
            slabs_decoded: 0,
            on_batch,
        }
    }

    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub fn total_rows(&self) -> usize {
        self.total_rows
    }

    pub fn total_batches(&self) -> usize {
        self.total_batches
    }

    pub fn wire_bytes(&self) -> usize {
        self.wire_bytes
    }

    pub fn slabs_decoded(&self) -> usize {
        self.slabs_decoded
    }

    #[inline]
    fn convert_ts(&self, raw_tsc: u64) -> u64 {
        if self.calibration.is_identity_mono_ns() {
            raw_tsc
        } else {
            self.calibration.ticks_to_mono_ns(raw_tsc)
        }
    }

    /// Decode every frame inside a contiguous [`SealedSlab`] linearly.
    pub fn decode_slab(&mut self, slab: &SealedSlab) {
        self.wire_bytes += slab.len;
        self.slabs_decoded += 1;

        let data = &slab.buf[..slab.len];
        let base_tsc = slab.base_tsc;
        let mut p = 0usize;

        while p < data.len() {
            let tag_kind = data[p];
            let frame_tag = tag_kind >> 4;
            let kind_u8 = tag_kind & 0x0F;
            let site_id = u16::from_le_bytes([data[p + 1], data[p + 2]]);
            let level = SITE_LEVELS[usize::from(site_id)];

            match frame_tag {
                FRAME_COMPACT_16 => {
                    let delta = u32::from_le_bytes(data[p + 4..p + 8].try_into().unwrap());
                    let span_stamp = u64::from_le_bytes(data[p + 8..p + 16].try_into().unwrap());
                    p += COMPACT_POLL_FRAME_BYTES;

                    let ts = self.convert_ts(base_tsc.wrapping_add(u64::from(delta)));
                    self.timestamp.append_value(ts);
                    self.stamp.append_value(span_stamp);
                    self.related.append_value(span_stamp);
                    self.origin_thread.append_value(stamp_thread_idx(span_stamp));
                    self.kind.append_value(kind_u8);
                    self.callsite_keys.append_value(site_id);
                    self.level.append_value(level);

                    self.status.append_null();
                    self.ok.append_null();
                    self.route.append_null();
                    self.method.append_null();
                    self.user_agent.append_null();
                }
                FRAME_SCALAR_2 => {
                    let flags = data[p + 3];
                    let has_related = (flags & FLAG_HAS_RELATED) != 0;
                    let full_ts = (flags & FLAG_FULL_TS) != 0;
                    let scalar_count = (flags >> 2) & 0x07;
                    p += 4;

                    let raw_tsc = if full_ts {
                        let v = u64::from_le_bytes(data[p..p + 8].try_into().unwrap());
                        p += 8;
                        v
                    } else {
                        let delta = u32::from_le_bytes(data[p..p + 4].try_into().unwrap());
                        p += 4;
                        base_tsc.wrapping_add(u64::from(delta))
                    };
                    let stamp = u64::from_le_bytes(data[p..p + 8].try_into().unwrap());
                    p += 8;
                    let related = if has_related {
                        let v = u64::from_le_bytes(data[p..p + 8].try_into().unwrap());
                        p += 8;
                        v
                    } else {
                        0
                    };

                    let mut status_val = None;
                    let mut ok_val = None;
                    for _ in 0..scalar_count {
                        let fidx = data[p];
                        let stag = data[p + 1];
                        p += 2;
                        if stag == ScalarTag::Bool as u8 {
                            let b = data[p] != 0;
                            p += 1;
                            if fidx == 1 {
                                ok_val = Some(b);
                            }
                        } else {
                            let bits = u64::from_le_bytes(data[p..p + 8].try_into().unwrap());
                            p += 8;
                            if fidx == 0 && stag == ScalarTag::U64 as u8 {
                                status_val = Some(bits);
                            }
                        }
                    }

                    self.timestamp.append_value(self.convert_ts(raw_tsc));
                    self.stamp.append_value(stamp);
                    self.related.append_value(related);
                    self.origin_thread
                        .append_value(stamp_thread_idx(if related != 0 { related } else { stamp }));
                    self.kind.append_value(kind_u8);
                    self.callsite_keys.append_value(site_id);
                    self.level.append_value(level);

                    match status_val {
                        Some(v) => self.status.append_value(v),
                        None => self.status.append_null(),
                    }
                    match ok_val {
                        Some(v) => self.ok.append_value(v),
                        None => self.ok.append_null(),
                    }
                    self.route.append_null();
                    self.method.append_null();
                    self.user_agent.append_null();
                }
                FRAME_VAR_FIELDS => {
                    let flags = data[p + 3];
                    let field_count = data[p + 4];
                    let has_related = (flags & FLAG_HAS_RELATED) != 0;
                    let full_ts = (flags & FLAG_FULL_TS) != 0;
                    p += 5;

                    let raw_tsc = if full_ts {
                        let v = u64::from_le_bytes(data[p..p + 8].try_into().unwrap());
                        p += 8;
                        v
                    } else {
                        let delta = u32::from_le_bytes(data[p..p + 4].try_into().unwrap());
                        p += 4;
                        base_tsc.wrapping_add(u64::from(delta))
                    };
                    let stamp = u64::from_le_bytes(data[p..p + 8].try_into().unwrap());
                    p += 8;
                    let related = if has_related {
                        let v = u64::from_le_bytes(data[p..p + 8].try_into().unwrap());
                        p += 8;
                        v
                    } else {
                        0
                    };

                    let mut route_s: Option<&str> = None;
                    let mut method_s: Option<&str> = None;
                    let mut ua_s: Option<&str> = None;
                    for _ in 0..field_count {
                        let fidx = data[p];
                        let stag = data[p + 1];
                        let flen = usize::from(u16::from_le_bytes([data[p + 2], data[p + 3]]));
                        p += 4;
                        let val_bytes = &data[p..p + flen];
                        p += flen;
                        if stag == SpillTag::Utf8 as u8
                            && let Ok(s) = std::str::from_utf8(val_bytes)
                        {
                            match fidx {
                                0 => route_s = Some(s),
                                1 => method_s = Some(s),
                                2 => ua_s = Some(s),
                                _ => {}
                            }
                        }
                    }

                    self.timestamp.append_value(self.convert_ts(raw_tsc));
                    self.stamp.append_value(stamp);
                    self.related.append_value(related);
                    self.origin_thread
                        .append_value(stamp_thread_idx(if related != 0 { related } else { stamp }));
                    self.kind.append_value(kind_u8);
                    self.callsite_keys.append_value(site_id);
                    self.level.append_value(level);

                    self.status.append_null();
                    self.ok.append_null();
                    match route_s {
                        Some(s) => self.route.append_value(s),
                        None => self.route.append_null(),
                    }
                    match method_s {
                        Some(s) => self.method.append_value(s),
                        None => self.method.append_null(),
                    }
                    match ua_s {
                        Some(s) => self.user_agent.append_value(s),
                        None => self.user_agent.append_null(),
                    }
                }
                other => panic!("corrupt byte-slab frame tag: {other}"),
            }

            self.pending_rows += 1;
            if self.pending_rows >= self.batch_size {
                self.flush();
            }
        }
    }

    pub fn flush(&mut self) {
        if self.pending_rows == 0 {
            return;
        }
        let rows = self.pending_rows;
        self.pending_rows = 0;

        let keys_arr = self.callsite_keys.finish();
        let callsite_dict = DictionaryArray::<UInt16Type>::try_new(
            keys_arr,
            Arc::clone(&self.callsite_values) as ArrayRef,
        )
        .expect("valid callsite dict");

        let cols: Vec<ArrayRef> = vec![
            Arc::new(self.timestamp.finish()),
            Arc::new(self.stamp.finish()),
            Arc::new(self.related.finish()),
            Arc::new(self.origin_thread.finish()),
            Arc::new(self.kind.finish()),
            Arc::new(callsite_dict),
            Arc::new(self.level.finish()),
            Arc::new(self.status.finish()),
            Arc::new(self.ok.finish()),
            Arc::new(self.route.finish()),
            Arc::new(self.method.finish()),
            Arc::new(self.user_agent.finish()),
            new_null_array(&self.extra_type, rows),
        ];

        let batch = RecordBatch::try_new(self.schema.clone(), cols).expect("valid byte-slab batch");
        self.total_rows += rows;
        self.total_batches += 1;
        (self.on_batch)(batch);
    }
}

/// Statistics returned when the background byte-slab consumer thread finishes.
#[derive(Clone, Copy, Debug)]
pub struct ByteSlabConsumerStats {
    pub total_rows: usize,
    pub total_batches: usize,
    pub wire_bytes: usize,
    pub slabs_decoded: usize,
}

/// Spawn a dedicated OS consumer thread draining [`ByteSlabPool`] into Arrow `RecordBatch`es.
pub fn spawn_consumer<F>(
    pool: Arc<ByteSlabPool>,
    calibration: ClockCalibration,
    batch_size: usize,
    on_batch: F,
) -> JoinHandle<ByteSlabConsumerStats>
where
    F: FnMut(RecordBatch) + Send + 'static,
{
    thread::spawn(move || {
        let mut decoder = ByteSlabArrowDecoder::new(calibration, batch_size, on_batch);
        while let Some(slab) = pool.recv_slab() {
            decoder.decode_slab(&slab);
            pool.recycle_slab(slab.buf);
        }
        decoder.flush();
        ByteSlabConsumerStats {
            total_rows: decoder.total_rows(),
            total_batches: decoder.total_batches(),
            wire_bytes: decoder.wire_bytes(),
            slabs_decoded: decoder.slabs_decoded(),
        }
    })
}
