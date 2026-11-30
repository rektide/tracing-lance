use crate::{
    MessageMode, Uuid, now_us,
    worker::{DropReason, MAX_TARGET_ROOT_BYTES, Sink},
};
use serde_json::{Value, json};
use std::{
    cell::Cell,
    fmt,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use tracing::{
    Event, Metadata, Subscriber,
    field::{Field, Visit},
    span::{Attributes, Id, Record},
};
use tracing_lance_history::{TraceRow, encode_row};
use tracing_subscriber::{
    Layer,
    layer::Context,
    registry::{LookupSpan, SpanRef},
};

const MAX_STRING_BYTES: usize = 1024;

pub(crate) type OpaqueFieldFormatter = dyn Fn(&Field, &dyn fmt::Debug, &mut dyn fmt::Write) -> fmt::Result + Send + Sync;

/// Capture's built-in opaque-field formatter, usable as a fallback in an override.
///
/// This formats the representation supplied by `tracing`: `%` and native errors
/// use `Display`, `?` uses `Debug`, and format arguments render as message text.
/// The caller provides the writer; inside capture it enforces the output limit.
pub fn default_opaque_field_formatter(_: &Field, value: &dyn fmt::Debug, out: &mut dyn fmt::Write) -> fmt::Result {
    write!(out, "{value:?}")
}

#[derive(Default)]
struct Fields {
    pairs: Vec<(&'static str, Value)>,
    bad: bool,
    defer_opaque: bool,
    pending: Vec<usize>,
}
impl Fields {
    fn put(&mut self, f: &Field, v: impl FnOnce() -> Value) {
        if self.bad {
            return;
        }
        if self.pairs.len() >= 16 || f.name().len() > 128 {
            self.bad = true;
        } else {
            self.pairs.push((f.name(), v()));
        }
    }
}
impl Visit for Fields {
    fn record_str(&mut self, f: &Field, v: &str) {
        if v.len() > MAX_STRING_BYTES {
            self.bad = true;
        } else {
            self.put(f, || json!(v));
        }
    }
    fn record_i64(&mut self, f: &Field, v: i64) {
        self.put(f, || json!(v));
    }
    fn record_u64(&mut self, f: &Field, v: u64) {
        self.put(f, || json!(v));
    }
    fn record_f64(&mut self, f: &Field, v: f64) {
        self.put(f, || if v.is_finite() { json!(v) } else { json!({"float":v.to_string()}) });
    }
    fn record_bool(&mut self, f: &Field, v: bool) {
        self.put(f, || json!(v));
    }
    fn record_i128(&mut self, f: &Field, v: i128) {
        self.put(f, || json!({"i128":v.to_string()}));
    }
    fn record_u128(&mut self, f: &Field, v: u128) {
        self.put(f, || json!({"u128":v.to_string()}));
    }
    fn record_bytes(&mut self, f: &Field, v: &[u8]) {
        if v.len() > 256 {
            self.bad = true;
        } else {
            self.put(f, || json!({"bytes":v}));
        }
    }
    fn record_debug(&mut self, f: &Field, _: &dyn fmt::Debug) {
        if self.defer_opaque {
            let index = self.pairs.len();
            // The empty string is the smallest possible rendered value. It
            // lets the caller reject a row already over budget before rendering.
            self.put(f, || Value::String(String::new()));
            if !self.bad {
                self.pending.push(index);
            }
        } else {
            self.put(f, || json!({"omitted":"debug"}));
        }
    }
}

// Values borrowed by Visit can't be kept. Revisit only after preflight and
// match opaque fields by occurrence, not by name. Both visitors use tracing's
// default record_error, which forwards a Display wrapper to record_debug.
struct RenderOpaque<'a> {
    pairs: &'a mut [(&'static str, Value)],
    pending: std::slice::Iter<'a, usize>,
    formatter: &'a OpaqueFieldFormatter,
    bad: bool,
}
impl Visit for RenderOpaque<'_> {
    // Visit defaults would forward typed values to record_debug. Ignore them
    // on this pass; the first visit already captured them.
    fn record_str(&mut self, _: &Field, _: &str) {}
    fn record_i64(&mut self, _: &Field, _: i64) {}
    fn record_u64(&mut self, _: &Field, _: u64) {}
    fn record_f64(&mut self, _: &Field, _: f64) {}
    fn record_bool(&mut self, _: &Field, _: bool) {}
    fn record_i128(&mut self, _: &Field, _: i128) {}
    fn record_u128(&mut self, _: &Field, _: u128) {}
    fn record_bytes(&mut self, _: &Field, _: &[u8]) {}
    fn record_debug(&mut self, f: &Field, v: &dyn fmt::Debug) {
        if !self.bad {
            if let Some(&index) = self.pending.next()
                && self.pairs[index].0 == f.name()
            {
                self.pairs[index].1 = render_field(self.formatter, f, v);
            } else {
                self.bad = true;
            }
        }
    }
}

thread_local! {
    static RENDERING_OPAQUE: Cell<bool> = const { Cell::new(false) };
}

struct RenderingOpaque(bool);
impl RenderingOpaque {
    fn enter() -> Self {
        Self(RENDERING_OPAQUE.replace(true))
    }
}
impl Drop for RenderingOpaque {
    fn drop(&mut self) {
        RENDERING_OPAQUE.set(self.0);
    }
}

struct OpaqueBuffer {
    text: String,
    over_limit: bool,
}
impl fmt::Write for OpaqueBuffer {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        if self.over_limit || s.len() > MAX_STRING_BYTES - self.text.len() {
            // Some application formatters ignore write errors. Overflow must
            // still discard the field text even if the formatter returns Ok.
            self.over_limit = true;
            return Err(fmt::Error);
        }
        self.text.push_str(s);
        Ok(())
    }
}

fn render_field(formatter: &OpaqueFieldFormatter, field: &Field, value: &dyn fmt::Debug) -> Value {
    let mut out = OpaqueBuffer {
        text: String::with_capacity(MAX_STRING_BYTES),
        over_limit: false,
    };
    let result = formatter(field, value, &mut out);
    if out.over_limit {
        json!({"omitted":"too_long"})
    } else if result.is_err() {
        json!({"omitted":"format_error"})
    } else {
        Value::String(out.text)
    }
}

pub struct CaptureLayer {
    // Validated, sorted, and deduplicated by start.
    pub(crate) target_roots: Vec<String>,
    pub(crate) message_mode: MessageMode,
    pub(crate) opaque_field_formatter: Option<Arc<OpaqueFieldFormatter>>,
    pub(crate) sink: Arc<Sink>,
    pub(crate) run: Uuid,
    pub(crate) next: AtomicU64,
}
struct SpanKey {
    run: Uuid,
    key: u64,
}
impl CaptureLayer {
    fn wanted(&self, m: &Metadata<'_>) -> bool {
        let target = m.target();
        if let [root] = self.target_roots.as_slice() {
            return target == root || target.strip_prefix(root).is_some_and(|s| s.starts_with("::"));
        }
        // Look for a delimiter only as far as a valid root could reach. The
        // ASCII delimiter starts at a UTF-8 boundary, even for a foreign target.
        let prefix = &target.as_bytes()[..target.len().min(MAX_TARGET_ROOT_BYTES + 2)];
        let end = prefix.windows(2).position(|pair| pair == b"::").unwrap_or(target.len());
        end <= MAX_TARGET_ROOT_BYTES && self.target_roots.binary_search_by(|root| root.as_str().cmp(&target[..end])).is_ok()
    }
    fn emit(&self, m: &Metadata<'_>, kind: &str, span: Option<u64>, parent: Option<u64>, record: impl Fn(&mut dyn Visit)) {
        if m.fields().len() > 16 || m.name().len() > 512 || m.target().len() > 256 {
            self.sink.reject(DropReason::RejectedPayload);
            return;
        }
        let mut f = Fields {
            defer_opaque: self.message_mode == MessageMode::Render,
            ..Fields::default()
        };
        record(&mut f);
        if f.bad {
            self.sink.reject(DropReason::RejectedPayload);
            return;
        }
        if kind == "span_update" && f.pairs.is_empty() {
            return;
        }
        let Ok(ts) = now_us() else {
            self.sink.reject(DropReason::ClockUnavailable);
            return;
        };
        let mut row = TraceRow {
            capture_id: self.run.to_string(),
            captured_us: ts,
            kind: kind.into(),
            level: m.level().to_string(),
            target: m.target().into(),
            name: m.name().into(),
            span_id: span,
            parent_id: parent,
            fields_json: serde_json::to_string(&f.pairs).expect("JSON primitives"),
        };
        let Ok(bytes) = encode_row(&row) else {
            self.sink.reject(DropReason::RejectedPayload);
            return;
        };
        if f.pending.is_empty() {
            self.sink.offer(bytes);
            return;
        }
        drop(bytes);
        if let Err(reason) = self.sink.check_submission() {
            self.sink.reject(reason);
            return;
        }
        let visit_failed = {
            let mut render = RenderOpaque {
                pairs: &mut f.pairs,
                pending: f.pending.iter(),
                formatter: self.opaque_field_formatter.as_deref().unwrap_or(&default_opaque_field_formatter),
                bad: false,
            };
            let _guard = RenderingOpaque::enter();
            record(&mut render);
            render.bad || render.pending.len() != 0
        };
        if visit_failed {
            self.sink.reject(DropReason::RejectedPayload);
            return;
        }
        row.fields_json = serde_json::to_string(&f.pairs).expect("JSON primitives");
        match encode_row(&row) {
            Ok(bytes) => self.sink.offer(bytes),
            Err(_) => self.sink.reject(DropReason::RejectedPayload),
        }
    }
    fn key<'a, S: LookupSpan<'a>>(&self, s: Option<&SpanRef<'a, S>>) -> Option<u64> {
        s.and_then(|s| s.extensions().get::<SpanKey>().filter(|k| k.run == self.run).map(|k| k.key))
    }
}
impl<S: Subscriber + for<'a> LookupSpan<'a>> Layer<S> for CaptureLayer {
    fn on_event(&self, e: &Event<'_>, ctx: Context<'_, S>) {
        // Macro dispatch may already suppress reentry, but an explicit Dispatch
        // can deliver an event here from inside an application's formatter.
        if !RENDERING_OPAQUE.get() && self.wanted(e.metadata()) {
            self.emit(e.metadata(), "event", None, self.key(ctx.event_span(e).as_ref()), |v| e.record(v));
        }
    }
    fn on_new_span(&self, a: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        if RENDERING_OPAQUE.get() || !self.wanted(a.metadata()) {
            return;
        }
        let (key, parent) = {
            let Some(span) = ctx.span(id) else {
                return;
            };
            let parent = self.key(span.parent().as_ref());
            let key = self.next.fetch_add(1, Ordering::Relaxed);
            span.extensions_mut().replace(SpanKey { run: self.run, key });
            (key, parent)
        };
        self.emit(a.metadata(), "span_open", Some(key), parent, |v| a.record(v));
    }
    fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, S>) {
        if RENDERING_OPAQUE.get() {
            return;
        }
        // Keep neither the registry span reference nor an extension guard
        // across a hook that can dispatch back into this very registry.
        let Some((metadata, key, parent)) = ctx
            .span(id)
            .and_then(|span| Some((span.metadata(), self.key(Some(&span))?, self.key(span.parent().as_ref()))))
        else {
            return;
        };
        self.emit(metadata, "span_update", Some(key), parent, |v| values.record(v));
    }
    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        // No application formatting on close. Preserve closes of tracked spans
        // even during formatting, but never synthesize one for a suppressed open.
        if let Some(s) = ctx.span(&id)
            && let Some(key) = self.key(Some(&s))
        {
            self.emit(s.metadata(), "span_close", Some(key), self.key(s.parent().as_ref()), |_| {});
        }
    }
}
