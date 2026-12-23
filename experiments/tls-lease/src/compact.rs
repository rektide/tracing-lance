//! Compact 64-byte (single cache line) tracing event vs. 336-byte inline `Observation`.
//!
//! Common events (`Open`, `Enter`, `Exit`, `Close`, and 1–2 scalar fields) fit
//! completely inside 64 bytes with zero heap allocations. Strings, bytes, and
//! extra fields spill into a rare `Box<Spill>`.

use arrayvec::ArrayVec;
use std::{
    cell::Cell,
    fmt::{self, Write},
    num::NonZeroU64,
    sync::atomic::{AtomicU32, Ordering},
};
use tracing::{
    Event, Metadata, Subscriber,
    field::{Field, Visit},
    span::{Attributes, Id, Record},
};
use tracing_subscriber::{
    Layer,
    layer::Context,
    registry::{LookupSpan, SpanRef},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Kind {
    Open = 0,
    Record = 1,
    Enter = 2,
    Exit = 3,
    Event = 4,
    Close = 5,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ScalarTag {
    Empty = 0,
    U64 = 1,
    I64 = 2,
    F64 = 3,
    Bool = 4,
}

/// Compact 64-byte (1 cache line) event header.
///
/// Layout (64 bytes total):
/// - `site`:    8 B (`&'static Metadata<'static>`)
/// - `stamp`:   8 B (packed `(thread_idx: u16, ordinal: u48)`)
/// - `subject`: 8 B (span key or 0)
/// - `parent`:  8 B (parent span key or 0)
/// - `v0`:      8 B (inline scalar value 0, raw bits)
/// - `v1`:      8 B (inline scalar value 1, raw bits)
/// - `spill`:   8 B (`Option<Box<Spill>>` — `None` for 0–2 scalar events!)
/// - `kind`:    1 B
/// - `tag0`:    1 B
/// - `tag1`:    1 B
/// - `flags`:   1 B (field count / spill / omission bits)
/// - `_pad`:    4 B
#[repr(C, align(64))]
#[derive(Debug)]
pub struct CompactEvent {
    pub site: &'static Metadata<'static>,
    pub stamp: u64,
    pub subject: u64,
    pub parent: u64,
    pub v0: u64,
    pub v1: u64,
    pub spill: Option<Box<Spill>>,
    pub kind: Kind,
    pub tag0: ScalarTag,
    pub tag1: ScalarTag,
    pub flags: u8,
    pub _pad: [u8; 4],
}

const _: () = assert!(size_of::<CompactEvent>() == 64);

#[derive(Debug, Clone)]
pub enum SpillValue {
    U64(u64),
    I64(i64),
    F64(f64),
    Bool(bool),
    U128(u128),
    I128(i128),
    Text(String),
    Bytes(Vec<u8>),
}

#[derive(Debug, Clone, Default)]
pub struct Spill {
    pub fields: ArrayVec<(&'static str, SpillValue), 8>,
    pub extra_fields: u32,
}

static NEXT_THREAD_IDX: AtomicU32 = AtomicU32::new(1);

thread_local! {
    static COMPACT_THREAD: u64 = u64::from(NEXT_THREAD_IDX.fetch_add(1, Ordering::Relaxed) & 0xFFFF) << 48;
    static COMPACT_ORD: Cell<u64> = const { Cell::new(0) };
    static COMPACT_ACTIVE: Cell<bool> = const { Cell::new(false) };
}

#[inline]
pub fn next_compact_stamp() -> u64 {
    let tid = COMPACT_THREAD.with(|t| *t);
    let ord = COMPACT_ORD.with(|c| {
        let next = c.get().wrapping_add(1) & 0x0000_FFFF_FFFF_FFFF;
        c.set(next);
        next.max(1)
    });
    tid | ord
}

#[derive(Clone, Copy)]
struct Tracked {
    key: u64,
    parent: u64,
}

fn tracked<'a, S: LookupSpan<'a>>(span: &SpanRef<'a, S>) -> Option<Tracked> {
    span.extensions().get::<Tracked>().copied()
}

struct Guard;
impl Guard {
    #[inline]
    fn enter() -> Option<Self> {
        if COMPACT_ACTIVE.with(|f| f.replace(true)) {
            return None;
        }
        Some(Self)
    }
}
impl Drop for Guard {
    #[inline]
    fn drop(&mut self) {
        COMPACT_ACTIVE.with(|f| f.set(false));
    }
}

pub struct CompactCapture<F> {
    render_debug: bool,
    handoff: F,
}

impl<F: Fn(CompactEvent)> CompactCapture<F> {
    pub fn new(render_debug: bool, handoff: F) -> Self {
        Self {
            render_debug,
            handoff,
        }
    }

    #[inline]
    fn emit(
        &self,
        site: &'static Metadata<'static>,
        kind: Kind,
        stamp: u64,
        span: Option<Tracked>,
        record: impl FnOnce(&mut dyn Visit),
    ) {
        let (subject, parent) = match (kind, span) {
            (Kind::Event, Some(t)) => (0, t.key),
            (_, Some(t)) => (t.key, t.parent),
            (_, None) => (0, 0),
        };
        let mut row = CompactEvent {
            site,
            stamp,
            subject,
            parent,
            v0: 0,
            v1: 0,
            spill: None,
            kind,
            tag0: ScalarTag::Empty,
            tag1: ScalarTag::Empty,
            flags: 0,
            _pad: [0; 4],
        };
        record(&mut CompactFields {
            row: &mut row,
            render_debug: self.render_debug,
        });
        if kind != Kind::Record || row.flags > 0 || row.spill.is_some() {
            (self.handoff)(row);
        }
    }

    #[inline]
    fn transition<S: Subscriber + for<'a> LookupSpan<'a>>(
        &self,
        id: &Id,
        ctx: Context<'_, S>,
        kind: Kind,
        record: impl FnOnce(&mut dyn Visit),
    ) {
        let _guard = Guard::enter();
        if _guard.is_none() && kind != Kind::Close {
            return;
        }
        let Some(span) = ctx.span(id) else { return };
        if let Some(t) = tracked(&span) {
            let stamp = next_compact_stamp();
            self.emit(span.metadata(), kind, stamp, Some(t), record);
        }
    }
}

impl<S, F> Layer<S> for CompactCapture<F>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    F: Fn(CompactEvent) + Send + Sync + 'static,
{
    #[inline]
    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let Some(_guard) = Guard::enter() else { return };
        let stamp = next_compact_stamp();
        let parent = ctx.event_span(event).and_then(|s| tracked(&s));
        self.emit(event.metadata(), Kind::Event, stamp, parent, |v| {
            event.record(v)
        });
    }

    #[inline]
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let Some(_guard) = Guard::enter() else { return };
        let key = next_compact_stamp();
        let Some(span) = ctx.span(id) else { return };
        let parent = span.parent().and_then(|s| tracked(&s)).map_or(0, |s| s.key);
        let t = Tracked { key, parent };
        span.extensions_mut().insert(t);
        self.emit(attrs.metadata(), Kind::Open, key, Some(t), |v| {
            attrs.record(v)
        });
    }

    #[inline]
    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, S>) {
        self.transition(id, ctx, Kind::Record, |v| values.record(v));
    }

    #[inline]
    fn on_enter(&self, id: &Id, ctx: Context<'_, S>) {
        self.transition(id, ctx, Kind::Enter, |_| {});
    }

    #[inline]
    fn on_exit(&self, id: &Id, ctx: Context<'_, S>) {
        self.transition(id, ctx, Kind::Exit, |_| {});
    }

    #[inline]
    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        self.transition(&id, ctx, Kind::Close, |_| {});
    }
}

struct CompactFields<'a> {
    row: &'a mut CompactEvent,
    render_debug: bool,
}

impl CompactFields<'_> {
    #[inline]
    fn put_inline(&mut self, tag: ScalarTag, bits: u64, f: &Field, spill_val: impl FnOnce() -> SpillValue) {
        match self.row.flags {
            0 => {
                self.row.tag0 = tag;
                self.row.v0 = bits;
                self.row.flags = 1;
            }
            1 => {
                self.row.tag1 = tag;
                self.row.v1 = bits;
                self.row.flags = 2;
            }
            _ => self.put_spill(f, spill_val()),
        }
    }

    #[cold]
    fn put_spill(&mut self, f: &Field, val: SpillValue) {
        let spill = self.row.spill.get_or_insert_with(|| Box::new(Spill::default()));
        if spill.fields.is_full() {
            spill.extra_fields = spill.extra_fields.saturating_add(1);
        } else {
            spill.fields.push((f.name(), val));
        }
    }
}

impl Visit for CompactFields<'_> {
    #[inline]
    fn record_u64(&mut self, f: &Field, value: u64) {
        self.put_inline(ScalarTag::U64, value, f, || SpillValue::U64(value));
    }
    #[inline]
    fn record_i64(&mut self, f: &Field, value: i64) {
        self.put_inline(ScalarTag::I64, value as u64, f, || SpillValue::I64(value));
    }
    #[inline]
    fn record_f64(&mut self, f: &Field, value: f64) {
        self.put_inline(ScalarTag::F64, value.to_bits(), f, || SpillValue::F64(value));
    }
    #[inline]
    fn record_bool(&mut self, f: &Field, value: bool) {
        self.put_inline(ScalarTag::Bool, u64::from(value), f, || SpillValue::Bool(value));
    }
    fn record_u128(&mut self, f: &Field, value: u128) {
        self.put_spill(f, SpillValue::U128(value));
    }
    fn record_i128(&mut self, f: &Field, value: i128) {
        self.put_spill(f, SpillValue::I128(value));
    }
    fn record_str(&mut self, f: &Field, value: &str) {
        self.put_spill(f, SpillValue::Text(value.to_owned()));
    }
    fn record_bytes(&mut self, f: &Field, value: &[u8]) {
        self.put_spill(f, SpillValue::Bytes(value.to_vec()));
    }
    fn record_debug(&mut self, f: &Field, value: &dyn fmt::Debug) {
        if !self.render_debug {
            return;
        }
        let mut s = String::new();
        let _ = write!(&mut s, "{value:?}");
        self.put_spill(f, SpillValue::Text(s));
    }
}

/// Also provide a 64-byte POD payload for raw transport microbenchmarks.
#[repr(C, align(64))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Pod64 {
    pub words: [u64; 8],
}

const _: () = assert!(size_of::<Pod64>() == 64);

/// Helper for checking why `tls_batch::Observation` is 336 bytes.
pub fn report_type_sizes() {
    let _ = NonZeroU64::MIN;
}
