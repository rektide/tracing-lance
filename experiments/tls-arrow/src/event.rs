//! Deferred-work 64-byte `CompactEvent` and zero-schema `tracing_subscriber::Layer`.
//!
//! Capture time does ZERO key matching, ZERO schema lookup, and ZERO metadata
//! copying: it stores only the static `site: &'static Metadata<'static>` pointer
//! and each visited field's 1-byte `field.index()` into `site.fields()`.
//! Every downstream processor lazily compiles its own `CallsitePlan` on first
//! sight of a `site` pointer.

use arrayvec::ArrayVec;
use std::{
    cell::Cell,
    fmt::{self, Write},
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

/// Compact 64-byte (exact 1 cache line) event header.
///
/// Stores ONLY the static `site` pointer and 1-byte `field.index()` values
/// (`idx0`, `idx1`) rather than field name strings. Common 0–2 scalar events
/// allocate zero heap memory (`spill == None`).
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
    pub idx0: u8,
    pub tag0: ScalarTag,
    pub idx1: u8,
    pub tag1: ScalarTag,
    pub count: u8,
    pub _pad: [u8; 2],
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

/// Out-of-line spill for strings, bytes, wide integers, or >2 fields.
/// Still stores only `field_idx: u8` — field names are resolved lazily via `site.fields()`.
#[derive(Debug, Clone, Default)]
pub struct Spill {
    pub fields: ArrayVec<(u8, SpillValue), 8>,
    pub extra_fields: u32,
}

static NEXT_THREAD_IDX: AtomicU32 = AtomicU32::new(1);

thread_local! {
    static THREAD_PREFIX: u64 = u64::from(NEXT_THREAD_IDX.fetch_add(1, Ordering::Relaxed) & 0xFFFF) << 48;
    static ORDINAL: Cell<u64> = const { Cell::new(0) };
    static ACTIVE: Cell<bool> = const { Cell::new(false) };
}

#[inline]
pub fn next_stamp() -> u64 {
    let tid = THREAD_PREFIX.with(|t| *t);
    let ord = ORDINAL.with(|c| {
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
        if ACTIVE.with(|f| f.replace(true)) {
            return None;
        }
        Some(Self)
    }
}
impl Drop for Guard {
    #[inline]
    fn drop(&mut self) {
        ACTIVE.with(|f| f.set(false));
    }
}

/// Minimal `tracing_subscriber::Layer` that defers all metadata, schema, and
/// symbol-encoding work to downstream processors.
pub struct Capture<F> {
    render_debug: bool,
    handoff: F,
}

impl<F: Fn(CompactEvent)> Capture<F> {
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
            idx0: 0,
            tag0: ScalarTag::Empty,
            idx1: 0,
            tag1: ScalarTag::Empty,
            count: 0,
            _pad: [0; 2],
        };
        record(&mut FieldVisitor {
            row: &mut row,
            render_debug: self.render_debug,
        });
        if kind != Kind::Record || row.count > 0 || row.spill.is_some() {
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
            let stamp = next_stamp();
            self.emit(span.metadata(), kind, stamp, Some(t), record);
        }
    }
}

impl<S, F> Layer<S> for Capture<F>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    F: Fn(CompactEvent) + Send + Sync + 'static,
{
    #[inline]
    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let Some(_guard) = Guard::enter() else { return };
        let stamp = next_stamp();
        let parent = ctx.event_span(event).and_then(|s| tracked(&s));
        self.emit(event.metadata(), Kind::Event, stamp, parent, |v| {
            event.record(v)
        });
    }

    #[inline]
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let Some(_guard) = Guard::enter() else { return };
        let key = next_stamp();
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

struct FieldVisitor<'a> {
    row: &'a mut CompactEvent,
    render_debug: bool,
}

impl FieldVisitor<'_> {
    #[inline]
    fn put_inline(
        &mut self,
        f: &Field,
        tag: ScalarTag,
        bits: u64,
        spill_val: impl FnOnce() -> SpillValue,
    ) {
        let fidx = f.index();
        if fidx < 255 {
            match self.row.count {
                0 => {
                    self.row.idx0 = fidx as u8;
                    self.row.tag0 = tag;
                    self.row.v0 = bits;
                    self.row.count = 1;
                    return;
                }
                1 => {
                    self.row.idx1 = fidx as u8;
                    self.row.tag1 = tag;
                    self.row.v1 = bits;
                    self.row.count = 2;
                    return;
                }
                _ => {}
            }
        }
        self.put_spill(f, spill_val());
    }

    #[cold]
    fn put_spill(&mut self, f: &Field, val: SpillValue) {
        let spill = self
            .row
            .spill
            .get_or_insert_with(|| Box::new(Spill::default()));
        if spill.fields.is_full() || f.index() >= 255 {
            spill.extra_fields = spill.extra_fields.saturating_add(1);
        } else {
            spill.fields.push((f.index() as u8, val));
        }
    }
}

impl Visit for FieldVisitor<'_> {
    #[inline]
    fn record_u64(&mut self, f: &Field, value: u64) {
        self.put_inline(f, ScalarTag::U64, value, || SpillValue::U64(value));
    }
    #[inline]
    fn record_i64(&mut self, f: &Field, value: i64) {
        self.put_inline(f, ScalarTag::I64, value as u64, || SpillValue::I64(value));
    }
    #[inline]
    fn record_f64(&mut self, f: &Field, value: f64) {
        self.put_inline(f, ScalarTag::F64, value.to_bits(), || {
            SpillValue::F64(value)
        });
    }
    #[inline]
    fn record_bool(&mut self, f: &Field, value: bool) {
        self.put_inline(f, ScalarTag::Bool, u64::from(value), || {
            SpillValue::Bool(value)
        });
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
