use crate::mapping::{FieldWriter, Inputs, ObservationView, default_opaque_field_formatter};
use crate::worker::{DropReason, MAX_TARGET_ROOT_BYTES, Sink};
use crate::{CaptureId, Observation, ProducerConfig, SpanKey, TableLayout};
use std::{
    cell::Cell,
    num::NonZeroU64,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use tracing::{
    Event, Metadata, Subscriber,
    field::Visit,
    span::{Attributes, Id, Record},
};
use tracing_lance_native::{MAX_FIELDS, MAX_TEXT};
use tracing_subscriber::{
    Layer,
    layer::Context,
    registry::{LookupSpan, SpanRef},
};

static NEXT_THREAD: AtomicU64 = AtomicU64::new(0);

fn next(counter: &AtomicU64) -> Option<NonZeroU64> {
    let last = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |v| v.checked_add(1)).ok()?;
    NonZeroU64::new(last + 1)
}

thread_local! {
    static ACTIVE: Cell<Option<CaptureId>> = const { Cell::new(None) };
    static THREAD: Option<NonZeroU64> = next(&NEXT_THREAD);
}

struct Guard(Option<CaptureId>);
impl Guard {
    fn enter(run: CaptureId) -> Self {
        Self(ACTIVE.replace(Some(run)))
    }
}
impl Drop for Guard {
    fn drop(&mut self) {
        let _ = ACTIVE.try_with(|active| active.set(self.0));
    }
}

/// Subscriber layer emitting complete, per-callback native observations.
pub struct CaptureLayer {
    run: CaptureId,
    config: Arc<ProducerConfig>,
    layout: TableLayout,
    sink: Arc<Sink>,
    span_ids: AtomicU64,
}

#[derive(Clone, Copy)]
struct Tracked {
    key: SpanKey,
    parent: Option<NonZeroU64>,
}

impl CaptureLayer {
    pub(crate) fn new(run: CaptureId, config: Arc<ProducerConfig>, layout: TableLayout, sink: Arc<Sink>) -> Self {
        Self {
            run,
            config,
            layout,
            sink,
            span_ids: AtomicU64::new(0),
        }
    }

    fn suppressed(&self) -> bool {
        // One layer per Registry; suppress across explicitly nested Registry
        // dispatches as well, which prevents an A->B->A formatter cycle.
        ACTIVE.try_with(|v| v.get().is_some()).unwrap_or(true)
    }

    fn wanted(&self, metadata: &Metadata<'_>) -> bool {
        let target = metadata.target();
        if let [root] = self.config.target_roots.as_slice() {
            return target == root || target.strip_prefix(root).is_some_and(|s| s.starts_with("::"));
        }
        let prefix = &target.as_bytes()[..target.len().min(MAX_TARGET_ROOT_BYTES + 2)];
        let end = prefix.windows(2).position(|pair| pair == b"::").unwrap_or(target.len());
        end <= MAX_TARGET_ROOT_BYTES && self.config.target_roots.binary_search_by(|root| root.as_str().cmp(&target[..end])).is_ok()
    }

    fn observation(
        &self,
        metadata: &'static Metadata<'static>,
        kind: &str,
        subject: Option<Tracked>,
        parent: Option<NonZeroU64>,
        related: Option<SpanKey>,
        record: impl Fn(&mut dyn Visit),
    ) {
        let reentrant_close = self.suppressed();
        if reentrant_close && kind != "span_close" {
            return;
        }
        if metadata.fields().len() > MAX_FIELDS
            || metadata.name().len() > 512
            || metadata.target().len() > 256
            || (self.config.include_source_location && [metadata.module_path(), metadata.file()].into_iter().flatten().any(|s| s.len() > MAX_TEXT))
        {
            return self.sink.reject(DropReason::RejectedPayload);
        }
        let _guard = Guard::enter(self.run);
        let mut inputs = Inputs::default();
        record(&mut inputs);
        if inputs.bad {
            return self.sink.reject(DropReason::RejectedPayload);
        }
        if kind == "span_update" && inputs.fields.is_empty() {
            return;
        }
        // Avoid invoking arbitrary application hooks again when dispatching a
        // tracked close from inside the mapper/formatter/clock.
        let Some(captured_us) = (if reentrant_close { crate::now_us() } else { (self.config.clock)() }) else {
            return self.sink.reject(DropReason::ClockUnavailable);
        };
        let Some(thread_id) = THREAD.try_with(|v| *v).ok().flatten() else {
            return self.sink.reject(DropReason::Unavailable);
        };
        let mut row = Observation {
            captured_us,
            kind: kind.into(),
            level: Some(metadata.level().to_string()),
            target: Some(metadata.target().into()),
            name: Some(metadata.name().into()),
            span_id: subject.map(|s| s.key.span_id),
            parent_id: parent,
            related,
            thread_id: Some(thread_id),
            ..Default::default()
        };
        if self.config.include_source_location {
            row.module_path = metadata.module_path().map(str::to_owned);
            row.file = metadata.file().map(str::to_owned);
            row.line = metadata.line();
        }
        if !reentrant_close {
            let mapper = self.config.mapper.as_ref();
            let label = mapper.map_or("default", |(label, _)| label);
            let mut out = FieldWriter::new(&inputs.fields, self.layout.fields(), &self.sink, label, self.config.diagnostics.as_deref());
            if let Some((_, mapper)) = mapper {
                mapper(
                    &ObservationView {
                        capture_id: self.run,
                        context: &row,
                        metadata,
                        inputs: &inputs.fields,
                    },
                    &mut out,
                );
            } else {
                for input in &inputs.fields {
                    out.copy(input.index);
                }
            }
            let Some(fields) = out.finish(
                self.config.message_mode,
                self.config.formatter.as_deref().unwrap_or(&default_opaque_field_formatter),
                record,
            ) else {
                return self.sink.reject(DropReason::RejectedPayload);
            };
            row.fields = fields;
        }
        match self.layout.validate_payload(&row) {
            Ok(bytes) => self.sink.offer(row, bytes),
            Err(_) => self.sink.reject(DropReason::RejectedPayload),
        }
    }

    fn tracked<'a, S: LookupSpan<'a>>(&self, span: &SpanRef<'a, S>) -> Option<Tracked> {
        span.extensions().get::<Tracked>().copied().filter(|s| s.key.capture_id == self.run)
    }

    fn info<S: Subscriber + for<'a> LookupSpan<'a>>(&self, ctx: &Context<'_, S>, id: &Id) -> Option<(&'static Metadata<'static>, Tracked)> {
        let span = ctx.span(id)?;
        Some((span.metadata(), self.tracked(&span)?))
    }

    fn transition<S: Subscriber + for<'a> LookupSpan<'a>>(&self, ctx: Context<'_, S>, id: &Id, kind: &str) {
        if self.suppressed() {
            return;
        }
        if let Some((metadata, span)) = self.info(&ctx, id) {
            self.observation(metadata, kind, Some(span), span.parent, None, |_| {});
        }
    }
}

impl<S: Subscriber + for<'a> LookupSpan<'a>> Layer<S> for CaptureLayer {
    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        if self.suppressed() || !self.wanted(event.metadata()) {
            return;
        }
        let parent = ctx.event_span(event).and_then(|span| self.tracked(&span)).map(|s| s.key.span_id);
        self.observation(event.metadata(), "event", None, parent, None, |v| event.record(v));
    }

    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        if self.suppressed() || !self.wanted(attrs.metadata()) {
            return;
        }
        let tracked = {
            let Some(span) = ctx.span(id) else {
                return;
            };
            let structural = if attrs.is_root() {
                None
            } else if let Some(id) = attrs.parent() {
                ctx.span(id)
            } else {
                span.parent()
            };
            let parent = structural.and_then(|s| self.tracked(&s)).map(|s| s.key.span_id);
            let Some(span_id) = next(&self.span_ids) else {
                return self.sink.reject(DropReason::Unavailable);
            };
            let tracked = Tracked {
                key: SpanKey { capture_id: self.run, span_id },
                parent,
            };
            span.extensions_mut().replace(tracked);
            tracked
        };
        self.observation(attrs.metadata(), "span_open", Some(tracked), tracked.parent, None, |v| attrs.record(v));
    }

    fn on_record(&self, id: &Id, record: &Record<'_>, ctx: Context<'_, S>) {
        if self.suppressed() {
            return;
        }
        if let Some((metadata, span)) = self.info(&ctx, id) {
            self.observation(metadata, "span_update", Some(span), span.parent, None, |v| record.record(v));
        }
    }

    fn on_enter(&self, id: &Id, ctx: Context<'_, S>) {
        self.transition(ctx, id, "span_enter");
    }
    fn on_exit(&self, id: &Id, ctx: Context<'_, S>) {
        self.transition(ctx, id, "span_exit");
    }

    fn on_follows_from(&self, id: &Id, follows: &Id, ctx: Context<'_, S>) {
        if self.suppressed() {
            return;
        }
        if let Some((metadata, span)) = self.info(&ctx, id) {
            let related = self.info(&ctx, follows).map(|(_, s)| s.key);
            self.observation(metadata, "span_follows_from", Some(span), span.parent, related, |_| {});
        }
    }

    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        if let Some((metadata, span)) = self.info(&ctx, &id) {
            self.observation(metadata, "span_close", Some(span), span.parent, None, |_| {});
        }
    }

    fn on_id_change(&self, old: &Id, new: &Id, ctx: Context<'_, S>) {
        if old != new
            && let Some((_, tracked)) = self.info(&ctx, old)
            && let Some(new) = ctx.span(new)
        {
            new.extensions_mut().replace(tracked);
        }
    }
}
