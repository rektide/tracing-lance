//! Exact 64-byte `Copy` `EventSlot<S>` (with timestamp + paired `rtrb<u8>` spill
//! header) plus BOTH front-ends:
//! 1. `TracingCapture`: standard `tracing_subscriber::Layer` (zero key matching,
//!    zero heap allocations — strings/bytes/extra fields stage into a thread-local
//!    scratch buffer and copy directly into the leased block's paired `rtrb<u8>`!).
//! 2. `DirectEmitter`: zero-`Registry` direct typed emitter using `&'static DirectSite`.

use crate::clock::Clock;
use std::{
    cell::{Cell, RefCell},
    fmt::{self, Write},
    sync::atomic::{AtomicU32, Ordering},
};
use tracing::{
    Event, Level, Metadata, Subscriber,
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

/// Tag byte stored in the paired `rtrb<u8>` spill stream for each spilled field:
/// `[field_idx: u8, SpillTag: u8, len_lo: u8, len_hi: u8, <len bytes...>]`
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum SpillTag {
    U64 = 1,
    I64 = 2,
    F64 = 3,
    Bool = 4,
    Utf8 = 5,
    Bytes = 6,
}

impl SpillTag {
    #[inline]
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::U64),
            2 => Some(Self::I64),
            3 => Some(Self::F64),
            4 => Some(Self::Bool),
            5 => Some(Self::Utf8),
            6 => Some(Self::Bytes),
            _ => None,
        }
    }
}

/// Exact 64-byte (`Copy`, zero-drop, 1-cache-line) event slot.
///
/// Generic over static descriptor pointer `S` (8 bytes):
/// - `&'static tracing::Metadata<'static>` for `tracing`
/// - `&'static DirectSite` for direct non-`tracing` emitters
///
/// `stamp` packs `(originating_thread_idx: u16 << 48) | ordinal: u48`, so the
/// originating thread of any span (`related >> 48`) is available to every
/// processor with zero cross-thread coordination.
#[repr(C, align(64))]
#[derive(Clone, Copy, Debug)]
pub struct EventSlot<S: Copy> {
    pub site: S,
    pub timestamp: u64,
    pub stamp: u64,
    /// `parent` span key on `Open`/`Event`; `subject` span key on `Record`/`Enter`/`Exit`/`Close`.
    pub related: u64,
    pub v0: u64,
    pub v1: u64,
    /// Exact number of bytes committed into the block's paired `rtrb<u8>` spill ring.
    pub spill_bytes: u16,
    pub spill_fields: u8,
    pub kind: Kind,
    pub idx0: u8,
    pub tag0: ScalarTag,
    pub idx1: u8,
    pub tag1: ScalarTag,
    pub count: u8,
    pub _pad: [u8; 7],
}

const _: () = assert!(size_of::<EventSlot<&'static Metadata<'static>>>() == 64);
const _: () = assert!(size_of::<EventSlot<&'static DirectSite>>() == 64);

/// Common read-only trait so downstream processors (`Arrow`, `Metrics`, etc.)
/// work identically over BOTH `tracing::Metadata` and `DirectSite`!
pub trait SiteDescriptor: Copy + Send + Sync + 'static {
    fn ptr_key(self) -> usize;
    fn target_name(self) -> (&'static str, &'static str);
    fn level_u8(self) -> u8;
    fn for_each_field(self, f: impl FnMut(usize, &'static str));
}

impl SiteDescriptor for &'static Metadata<'static> {
    #[inline]
    fn ptr_key(self) -> usize {
        std::ptr::from_ref(self) as usize
    }
    #[inline]
    fn target_name(self) -> (&'static str, &'static str) {
        (self.target(), self.name())
    }
    #[inline]
    fn level_u8(self) -> u8 {
        match *self.level() {
            Level::TRACE => 0,
            Level::DEBUG => 1,
            Level::INFO => 2,
            Level::WARN => 3,
            Level::ERROR => 4,
        }
    }
    fn for_each_field(self, mut f: impl FnMut(usize, &'static str)) {
        for field in self.fields() {
            f(field.index(), field.name());
        }
    }
}

/// Static callsite descriptor for direct non-`tracing` emitters (zero `Registry`!).
#[derive(Debug)]
pub struct DirectSite {
    pub target: &'static str,
    pub name: &'static str,
    pub level: u8,
    pub fields: &'static [&'static str],
}

impl SiteDescriptor for &'static DirectSite {
    #[inline]
    fn ptr_key(self) -> usize {
        std::ptr::from_ref(self) as usize
    }
    #[inline]
    fn target_name(self) -> (&'static str, &'static str) {
        (self.target, self.name)
    }
    #[inline]
    fn level_u8(self) -> u8 {
        self.level
    }
    fn for_each_field(self, mut f: impl FnMut(usize, &'static str)) {
        for (idx, &name) in self.fields.iter().enumerate() {
            f(idx, name);
        }
    }
}

/// Encode one spilled field into a caller-reused byte scratch buffer:
/// `[field_idx: u8, tag: u8, len: u16 LE, payload bytes...]`
#[inline]
pub fn push_spill_field(buf: &mut Vec<u8>, field_idx: u8, tag: SpillTag, payload: &[u8]) -> bool {
    let Ok(len) = u16::try_from(payload.len()) else {
        return false;
    };
    if buf.len() + 4 + payload.len() > usize::from(u16::MAX) {
        return false;
    }
    buf.push(field_idx);
    buf.push(tag as u8);
    buf.extend_from_slice(&len.to_le_bytes());
    buf.extend_from_slice(payload);
    true
}

/// Iterate decoded fields from one event's slice of the paired `rtrb<u8>` spill stream.
#[inline]
pub fn decode_spill_fields<'a>(
    mut bytes: &'a [u8],
    mut f: impl FnMut(u8, SpillTag, &'a [u8]),
) {
    while bytes.len() >= 4 {
        let field_idx = bytes[0];
        let Some(tag) = SpillTag::from_u8(bytes[1]) else {
            break;
        };
        let len = usize::from(u16::from_le_bytes([bytes[2], bytes[3]]));
        bytes = &bytes[4..];
        if bytes.len() < len {
            break;
        }
        let (val, rest) = bytes.split_at(len);
        bytes = rest;
        f(field_idx, tag, val);
    }
}

static NEXT_THREAD_IDX: AtomicU32 = AtomicU32::new(1);

thread_local! {
    static THREAD_PREFIX: u64 = u64::from(NEXT_THREAD_IDX.fetch_add(1, Ordering::Relaxed) & 0xFFFF) << 48;
    static ORDINAL: Cell<u64> = const { Cell::new(0) };
    static ACTIVE: Cell<bool> = const { Cell::new(false) };
    /// Thread-local reusable spill staging buffer: ZERO heap allocation per string event!
    static SPILL_SCRATCH: RefCell<Vec<u8>> = RefCell::new(Vec::with_capacity(512));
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

#[inline]
pub fn stamp_thread_idx(stamp: u64) -> u16 {
    (stamp >> 48) as u16
}

#[derive(Clone, Copy)]
struct Tracked {
    key: u64,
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

/// Zero-alloc `tracing_subscriber::Layer` feeding `(EventSlot, &[u8] spill)` to `handoff`.
pub struct TracingCapture<C, F> {
    clock: C,
    render_debug: bool,
    handoff: F,
}

impl<C: Clock, F: Fn(EventSlot<&'static Metadata<'static>>, &[u8])> TracingCapture<C, F> {
    pub fn new(clock: C, render_debug: bool, handoff: F) -> Self {
        Self {
            clock,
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
        related: u64,
        record: impl FnOnce(&mut dyn Visit),
    ) {
        let timestamp = self.clock.now();
        SPILL_SCRATCH.with_borrow_mut(|spill_buf| {
            spill_buf.clear();
            let mut slot = EventSlot {
                site,
                timestamp,
                stamp,
                related,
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
            record(&mut SpillVisitor {
                slot: &mut slot,
                spill: spill_buf,
                render_debug: self.render_debug,
            });
            slot.spill_bytes = spill_buf.len() as u16;
            if kind != Kind::Record || slot.count > 0 || slot.spill_fields > 0 {
                (self.handoff)(slot, spill_buf.as_slice());
            }
        });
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
            self.emit(span.metadata(), kind, stamp, t.key, record);
        }
    }
}

impl<S, C, F> Layer<S> for TracingCapture<C, F>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    C: Clock,
    F: Fn(EventSlot<&'static Metadata<'static>>, &[u8]) + Send + Sync + 'static,
{
    #[inline]
    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let Some(_guard) = Guard::enter() else { return };
        let stamp = next_stamp();
        let parent = ctx.event_span(event).and_then(|s| tracked(&s)).map_or(0, |t| t.key);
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
        span.extensions_mut().insert(Tracked { key });
        self.emit(attrs.metadata(), Kind::Open, key, parent, |v| {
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

struct SpillVisitor<'a> {
    slot: &'a mut EventSlot<&'static Metadata<'static>>,
    spill: &'a mut Vec<u8>,
    render_debug: bool,
}

impl SpillVisitor<'_> {
    #[inline]
    fn put_scalar(&mut self, f: &Field, tag: ScalarTag, spill_tag: SpillTag, bits: u64) {
        let fidx = f.index();
        if fidx >= 255 {
            return;
        }
        match self.slot.count {
            0 => {
                self.slot.idx0 = fidx as u8;
                self.slot.tag0 = tag;
                self.slot.v0 = bits;
                self.slot.count = 1;
            }
            1 => {
                self.slot.idx1 = fidx as u8;
                self.slot.tag1 = tag;
                self.slot.v1 = bits;
                self.slot.count = 2;
            }
            _ => {
                if push_spill_field(self.spill, fidx as u8, spill_tag, &bits.to_le_bytes()) {
                    self.slot.spill_fields = self.slot.spill_fields.saturating_add(1);
                }
            }
        }
    }
}

impl Visit for SpillVisitor<'_> {
    #[inline]
    fn record_u64(&mut self, f: &Field, value: u64) {
        self.put_scalar(f, ScalarTag::U64, SpillTag::U64, value);
    }
    #[inline]
    fn record_i64(&mut self, f: &Field, value: i64) {
        self.put_scalar(f, ScalarTag::I64, SpillTag::I64, value as u64);
    }
    #[inline]
    fn record_f64(&mut self, f: &Field, value: f64) {
        self.put_scalar(f, ScalarTag::F64, SpillTag::F64, value.to_bits());
    }
    #[inline]
    fn record_bool(&mut self, f: &Field, value: bool) {
        self.put_scalar(f, ScalarTag::Bool, SpillTag::Bool, u64::from(value));
    }
    #[inline]
    fn record_str(&mut self, f: &Field, value: &str) {
        if f.index() < 255 && push_spill_field(self.spill, f.index() as u8, SpillTag::Utf8, value.as_bytes()) {
            self.slot.spill_fields = self.slot.spill_fields.saturating_add(1);
        }
    }
    #[inline]
    fn record_bytes(&mut self, f: &Field, value: &[u8]) {
        if f.index() < 255 && push_spill_field(self.spill, f.index() as u8, SpillTag::Bytes, value) {
            self.slot.spill_fields = self.slot.spill_fields.saturating_add(1);
        }
    }
    fn record_debug(&mut self, f: &Field, value: &dyn fmt::Debug) {
        if !self.render_debug || f.index() >= 255 {
            return;
        }
        let start = self.spill.len();
        self.spill.extend_from_slice(&[f.index() as u8, SpillTag::Utf8 as u8, 0, 0]);
        let payload_start = self.spill.len();
        let mut w = VecFmt(self.spill);
        if write!(&mut w, "{value:?}").is_ok() {
            let len = self.spill.len() - payload_start;
            if let Ok(len16) = u16::try_from(len) && self.spill.len() <= usize::from(u16::MAX) {
                let le = len16.to_le_bytes();
                self.spill[start + 2] = le[0];
                self.spill[start + 3] = le[1];
                self.slot.spill_fields = self.slot.spill_fields.saturating_add(1);
                return;
            }
        }
        self.spill.truncate(start);
    }
}

struct VecFmt<'a>(&'a mut Vec<u8>);
impl Write for VecFmt<'_> {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        self.0.extend_from_slice(s.as_bytes());
        Ok(())
    }
}

/// Direct non-`tracing` emitter helper: builds a 64-byte `EventSlot<&'static DirectSite>`
/// with zero `Registry`, zero `Arc` dispatch, and zero allocations.
#[inline]
pub fn direct_event_2(
    site: &'static DirectSite,
    clock: &impl Clock,
    kind: Kind,
    related: u64,
    (idx0, tag0, v0): (u8, ScalarTag, u64),
    (idx1, tag1, v1): (u8, ScalarTag, u64),
) -> EventSlot<&'static DirectSite> {
    EventSlot {
        site,
        timestamp: clock.now(),
        stamp: next_stamp(),
        related,
        v0,
        v1,
        spill_bytes: 0,
        spill_fields: 0,
        kind,
        idx0,
        tag0,
        idx1,
        tag1,
        count: 2,
        _pad: [0; 7],
    }
}
