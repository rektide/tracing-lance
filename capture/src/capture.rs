use crate::{Uuid, now_us, worker::Sink};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    fmt,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use tracing::{
    Event, Metadata, Subscriber,
    field::{Field, Visit},
    span::{Attributes, Id},
};
use tracing_subscriber::{
    Layer,
    layer::Context,
    registry::{LookupSpan, SpanRef},
};

#[derive(Serialize, Deserialize, PartialEq, Eq)]
pub struct TraceRow {
    pub capture_id: String,
    pub captured_us: u64,
    pub kind: String,
    pub level: String,
    pub target: String,
    pub name: String,
    pub span_id: Option<u64>,
    pub parent_id: Option<u64>,
    pub fields_json: String,
}

#[derive(Default)]
struct Fields {
    pairs: Vec<(&'static str, Value)>,
    bad: bool,
}
impl Fields {
    fn put(&mut self, f: &Field, v: Value) {
        if self.pairs.len() >= 16 || f.name().len() > 128 {
            self.bad = true;
        } else {
            self.pairs.push((f.name(), v));
        }
    }
}
impl Visit for Fields {
    fn record_str(&mut self, f: &Field, v: &str) {
        if v.len() > 1024 {
            self.bad = true;
        } else {
            self.put(f, json!(v));
        }
    }
    fn record_i64(&mut self, f: &Field, v: i64) {
        self.put(f, json!(v));
    }
    fn record_u64(&mut self, f: &Field, v: u64) {
        self.put(f, json!(v));
    }
    fn record_f64(&mut self, f: &Field, v: f64) {
        if v.is_finite() {
            self.put(f, json!(v));
        } else {
            self.put(f, json!({"float":v.to_string()}));
        }
    }
    fn record_bool(&mut self, f: &Field, v: bool) {
        self.put(f, json!(v));
    }
    fn record_i128(&mut self, f: &Field, v: i128) {
        self.put(f, json!({"i128":v.to_string()}));
    }
    fn record_u128(&mut self, f: &Field, v: u128) {
        self.put(f, json!({"u128":v.to_string()}));
    }
    fn record_bytes(&mut self, f: &Field, v: &[u8]) {
        if v.len() > 256 {
            self.bad = true;
        } else {
            self.put(f, json!({"bytes":v}));
        }
    }
    fn record_debug(&mut self, f: &Field, _: &dyn fmt::Debug) {
        self.put(f, json!({"omitted":"debug"}));
    }
}

pub struct CaptureLayer {
    pub(crate) target: String,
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
        m.target() == self.target || m.target().strip_prefix(self.target.as_str()).is_some_and(|s| s.starts_with("::"))
    }
    fn emit(&self, m: &Metadata<'_>, kind: &str, span: Option<u64>, parent: Option<u64>, record: impl FnOnce(&mut Fields)) {
        if m.fields().len() > 16 || m.name().len() > 512 || m.target().len() > 256 {
            self.sink.reject();
            return;
        }
        let mut f = Fields::default();
        record(&mut f);
        let Ok(ts) = now_us() else {
            self.sink.reject();
            return;
        };
        if f.bad {
            self.sink.reject();
            return;
        }
        let row = TraceRow {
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
        let bytes = serde_json::to_vec(&row).expect("fixed trace row");
        if bytes.len() > 64 * 1024 {
            self.sink.reject();
        } else {
            self.sink.offer(bytes);
        }
    }
    fn key<'a, S: LookupSpan<'a>>(&self, s: Option<SpanRef<'a, S>>) -> Option<u64> {
        s.and_then(|s| s.extensions().get::<SpanKey>().filter(|k| k.run == self.run).map(|k| k.key))
    }
}
impl<S: Subscriber + for<'a> LookupSpan<'a>> Layer<S> for CaptureLayer {
    fn on_event(&self, e: &Event<'_>, ctx: Context<'_, S>) {
        if self.wanted(e.metadata()) {
            self.emit(e.metadata(), "event", None, self.key(ctx.event_span(e)), |v| e.record(v));
        }
    }
    fn on_new_span(&self, a: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        if !self.wanted(a.metadata()) {
            return;
        }
        let Some(span) = ctx.span(id) else {
            return;
        };
        let parent = self.key(span.parent());
        let key = self.next.fetch_add(1, Ordering::Relaxed);
        span.extensions_mut().replace(SpanKey { run: self.run, key });
        self.emit(a.metadata(), "span_open", Some(key), parent, |v| a.record(v));
    }
    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        if let Some(s) = ctx.span(&id)
            && self.wanted(s.metadata())
        {
            self.emit(s.metadata(), "span_close", self.key(ctx.span(&id)), self.key(s.parent()), |_| {});
        }
    }
}
