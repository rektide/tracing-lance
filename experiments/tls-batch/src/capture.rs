//! An actual tracing boundary, intentionally narrower than the native schema.
use arrayvec::{ArrayString, ArrayVec};
use std::{
    cell::Cell,
    fmt::{self, Write},
    num::NonZeroU64,
    thread::{self, ThreadId},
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

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Opaque {
    /// Never call Debug / Display.
    Omit,
    /// Synchronously render into bounded space. Does not bound formatter cost.
    Render,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Open,
    Record,
    Enter,
    Exit,
    Event,
    Close,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Omission {
    Opaque,
    TooLong,
    FormatError,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    U64(u64),
    I64(i64),
    F64(f64),
    Bool(bool),
    U128(u128),
    I128(i128),
    Text(ArrayString<32>),
    Bytes(ArrayVec<u8, 32>),
    Rendered(ArrayString<32>),
    Omitted(Omission),
}

/// Process-local callback identity. An open's stamp doubles as its span key,
/// even on another thread. Not a wire identifier or a publication sequence.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Stamp {
    pub thread: ThreadId,
    pub ordinal: NonZeroU64,
}

#[derive(Debug, Clone)]
pub struct Observation {
    pub site: &'static Metadata<'static>,
    pub stamp: Stamp,
    pub kind: Kind,
    pub subject: Option<Stamp>,
    pub parent: Option<Stamp>,
    pub fields: ArrayVec<(&'static str, Value), 4>,
    pub extra_fields: u32,
}

thread_local! {
    static THREAD: ThreadId = thread::current().id();
    static NEXT: Cell<u64> = const { Cell::new(0) };
    static ACTIVE: Cell<bool> = const { Cell::new(false) };
}

impl Stamp {
    fn next() -> Option<Self> {
        let thread = THREAD.try_with(|id| *id).ok()?;
        let ordinal = NEXT
            .try_with(|counter| {
                let next = counter.get().checked_add(1)?;
                counter.set(next);
                NonZeroU64::new(next)
            })
            .ok()??;
        Some(Self { thread, ordinal })
    }
}

#[derive(Clone, Copy)]
struct Tracked {
    key: Stamp,
    parent: Option<Stamp>,
}

fn tracked<'a, S: LookupSpan<'a>>(span: &SpanRef<'a, S>) -> Option<Tracked> {
    span.extensions().get::<Tracked>().copied()
}

struct Recording;

impl Recording {
    fn enter() -> Option<Self> {
        if ACTIVE.try_with(|flag| flag.replace(true)).ok()? {
            return None;
        }
        Some(Self)
    }
}

impl Drop for Recording {
    fn drop(&mut self) {
        let _ = ACTIVE.try_with(|flag| flag.set(false));
    }
}

/// One instance per Registry. The handoff function consumes a wholly owned
/// row; normal use is `move |row| { let _ = ingress.offer(row); }`.
pub struct Capture<F> {
    policy: Opaque,
    handoff: F,
}

impl<F: Fn(Observation)> Capture<F> {
    pub fn new(policy: Opaque, handoff: F) -> Self {
        Self { policy, handoff }
    }

    fn emit(&self, site: &'static Metadata<'static>, kind: Kind, stamp: Stamp, span: Option<Tracked>, record: impl FnOnce(&mut dyn Visit)) {
        let mut row = Observation {
            site,
            stamp,
            kind,
            subject: span.map(|s| s.key),
            parent: span.and_then(|s| s.parent),
            fields: ArrayVec::new(),
            extra_fields: 0,
        };
        if kind == Kind::Event {
            row.parent = row.subject.take();
        }
        record(&mut Fields {
            row: &mut row,
            policy: self.policy,
        });
        if kind != Kind::Record || !row.fields.is_empty() {
            (self.handoff)(row);
        }
    }

    fn transition<S: Subscriber + for<'a> LookupSpan<'a>>(&self, id: &Id, ctx: Context<'_, S>, kind: Kind, record: impl FnOnce(&mut dyn Visit)) {
        let _guard = Recording::enter();
        // A formatter may release the last reference to a tracked span.
        // Preserve this fieldless close without invoking the formatter again.
        if _guard.is_none() && kind != Kind::Close {
            return;
        }
        let Some(span) = ctx.span(id) else { return };
        if let (Some(span_key), Some(stamp)) = (tracked(&span), Stamp::next()) {
            self.emit(span.metadata(), kind, stamp, Some(span_key), record);
        }
    }
}

impl<S, F> Layer<S> for Capture<F>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    F: Fn(Observation) + Send + Sync + 'static,
{
    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let Some(_guard) = Recording::enter() else { return };
        let Some(stamp) = Stamp::next() else { return };
        let parent = ctx.event_span(event).and_then(|s| tracked(&s));
        self.emit(event.metadata(), Kind::Event, stamp, parent, |v| event.record(v));
    }

    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let Some(_guard) = Recording::enter() else { return };
        let Some(key) = Stamp::next() else { return };
        let Some(span) = ctx.span(id) else { return };
        let parent = span.parent().and_then(|s| tracked(&s)).map(|s| s.key);
        let tracked = Tracked { key, parent };
        span.extensions_mut().insert(tracked);
        self.emit(attrs.metadata(), Kind::Open, key, Some(tracked), |v| attrs.record(v));
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, S>) {
        self.transition(id, ctx, Kind::Record, |v| values.record(v));
    }

    fn on_enter(&self, id: &Id, ctx: Context<'_, S>) {
        self.transition(id, ctx, Kind::Enter, |_| {});
    }

    fn on_exit(&self, id: &Id, ctx: Context<'_, S>) {
        self.transition(id, ctx, Kind::Exit, |_| {});
    }

    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        self.transition(&id, ctx, Kind::Close, |_| {});
    }
}

struct Fields<'a> {
    row: &'a mut Observation,
    policy: Opaque,
}

impl Fields<'_> {
    fn put(&mut self, field: &Field, make: impl FnOnce() -> Value) {
        if self.row.fields.is_full() {
            self.row.extra_fields = self.row.extra_fields.saturating_add(1);
        } else {
            self.row.fields.push((field.name(), make()));
        }
    }
}

macro_rules! scalar {
    ($method:ident, $ty:ty, $variant:ident) => {
        fn $method(&mut self, f: &Field, value: $ty) {
            self.put(f, || Value::$variant(value));
        }
    };
}

impl Visit for Fields<'_> {
    scalar!(record_u64, u64, U64);
    scalar!(record_i64, i64, I64);
    scalar!(record_f64, f64, F64);
    scalar!(record_bool, bool, Bool);
    scalar!(record_u128, u128, U128);
    scalar!(record_i128, i128, I128);

    fn record_str(&mut self, f: &Field, value: &str) {
        self.put(f, || ArrayString::from(value).map_or(Value::Omitted(Omission::TooLong), Value::Text));
    }

    fn record_bytes(&mut self, f: &Field, value: &[u8]) {
        self.put(f, || {
            let mut bytes = ArrayVec::new();
            if bytes.try_extend_from_slice(value).is_ok() {
                Value::Bytes(bytes)
            } else {
                Value::Omitted(Omission::TooLong)
            }
        });
    }

    fn record_debug(&mut self, f: &Field, value: &dyn fmt::Debug) {
        let policy = self.policy;
        self.put(f, || {
            if policy == Opaque::Omit {
                return Value::Omitted(Omission::Opaque);
            }
            let mut text = Render::default();
            let result = write!(&mut text, "{value:?}");
            if text.overflow {
                Value::Omitted(Omission::TooLong)
            } else if result.is_err() {
                Value::Omitted(Omission::FormatError)
            } else {
                Value::Rendered(text.text)
            }
        });
    }
}

#[derive(Default)]
struct Render {
    text: ArrayString<32>,
    overflow: bool,
}

impl Write for Render {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        self.text.try_push_str(s).map_err(|_| {
            self.overflow = true;
            fmt::Error
        })
    }
}
