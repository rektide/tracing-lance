use serde_json::{Map, Value, json};
use std::{
    error::Error,
    fmt,
    fs::{self, File, OpenOptions, Permissions},
    io::{self, Write},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use tracing::{Event, Level, Metadata, Subscriber, field};
use tracing_lance::{CaptureLayer, Config, Control, DIAGNOSTIC_TARGET, Progress, initialize, start};
use tracing_lance_reader::{Mode, Reader, Record, Start, Step};
use tracing_subscriber::{Layer, filter::filter_fn, layer::Context, prelude::*, registry};
use uuid::Uuid;

pub const RECORD_TARGET: &str = "journallogue::record";
pub const JOURNAL_OPS: &str = "journallogue::diagnostic";
const PRIVATE_SPAN: &str = "routing_example::private";

pub fn is_record(m: &Metadata<'_>) -> bool {
    m.is_event() && m.target() == RECORD_TARGET
}

fn is_lance_op(m: &Metadata<'_>) -> bool {
    m.is_event() && m.target() == DIAGNOSTIC_TARGET
}

pub fn scratch(parent: &Path) -> io::Result<tempfile::TempDir> {
    fs::create_dir_all(parent)?;
    tempfile::Builder::new()
        .permissions(Permissions::from_mode(0o700))
        .tempdir_in(parent.canonicalize()?)
}

// This example's terminal sink copies event fields only, never ambient spans.
// Do not use demo sinks as exporters, or write into a source being observed.
#[derive(Clone)]
pub struct Output(Arc<Mutex<File>>);

impl Output {
    pub fn create(path: &Path) -> io::Result<Self> {
        Ok(Self(Arc::new(Mutex::new(
            OpenOptions::new().write(true).create_new(true).mode(0o600).open(path)?,
        ))))
    }
}

#[derive(Default)]
struct Fields(Map<String, Value>);
impl field::Visit for Fields {
    fn record_str(&mut self, field: &field::Field, value: &str) {
        self.0.insert(field.name().into(), json!(value));
    }
    fn record_u64(&mut self, field: &field::Field, value: u64) {
        self.0.insert(field.name().into(), json!(value));
    }
    fn record_bool(&mut self, field: &field::Field, value: bool) {
        self.0.insert(field.name().into(), json!(value));
    }
    fn record_debug(&mut self, _: &field::Field, _: &dyn fmt::Debug) {
        // This witness only renders the primitive types in the v1 projection
        // and diagnostics; it deliberately does not invoke user formatters.
    }
}

impl<S: Subscriber> Layer<S> for Output {
    fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        let m = event.metadata();
        let line = json!({"target": m.target(), "name": m.name(), "level": m.level().as_str(), "root": event.is_root(), "fields": fields.0});
        writeln!(self.0.lock().unwrap(), "{line}").expect("write private demo output");
    }
}

fn private_context<S: Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>>() -> impl Layer<S> {
    // Enable an ambient span to exercise the explicit-root callsites. The
    // output and capture layers do not select this span.
    tracing_subscriber::layer::Identity::new().with_filter(filter_fn(|m| m.is_span() && m.target() == PRIVATE_SPAN))
}

fn in_private_span<T>(run: impl FnOnce() -> T) -> T {
    let span = tracing::info_span!(target: PRIVATE_SPAN, "private", secret = "not-in-any-output");
    debug_assert!(!span.is_disabled());
    span.in_scope(run)
}

// Keep the 16 *declared* fields in lockstep with upstream's emit_record v1.
// `None` fields are declared by the callsite but don't visit the sink.
pub fn record(journal_message: Option<&str>) {
    tracing::event!(name: "journal.record", target: RECORD_TARGET, parent: None, Level::INFO,
        schema_version = 1u64,
        journal_realtime_usec = 2u64,
        journal_monotonic_usec = 1u64,
        journal_boot_id = "00000000000000000000000000000000",
        producer_target = JOURNAL_OPS, // Producer data is not routing metadata.
        journal_priority = 3u64,
        journal_message,
        message_id = None::<&str>,
        jl_span_version = None::<u64>,
        jl_span_phase = None::<&str>,
        jl_trace_id = None::<&str>,
        jl_span_id = None::<&str>,
        jl_parent_span_id = None::<&str>,
        jl_span_name = None::<&str>,
        jl_start_unix_usec = None::<u64>,
        jl_elapsed_usec = None::<u64>,
    );
}

fn traffic() {
    record(None);
    let _foreign = tracing::info_span!(target: RECORD_TARGET, "not_a_record", secret = "omit");
    let _looks_like_op = tracing::info_span!(target: DIAGNOSTIC_TARGET, "not_an_op", secret = "omit");
    tracing::info!(target: JOURNAL_OPS, secret = "omit");
    tracing::info!(target: "journallogue::record::other", secret = "omit");
    tracing::info!(target: "tracing_lance::diagnostic::other", secret = "omit");
    tracing::warn!(target: "tracing_lance", secret = "omit");
    tracing::info!(target: "not_journallogue", secret = "omit");
}

pub struct Run {
    pub progress: Progress,
    pub rows: Vec<Record>,
}

type Result<T> = std::result::Result<T, Box<dyn Error>>;

pub fn shared(root: &Path, both: Output) -> Result<Run> {
    let output = both.with_filter(filter_fn(|m| is_record(m) || is_lance_op(m)));
    tracing::subscriber::with_default(registry().with(output).with(private_context()), || in_private_span(|| external(root)))
}

pub fn external_split(root: &Path, records: Output, ops: Output) -> Result<Run> {
    let subscriber = registry()
        .with(records.with_filter(filter_fn(is_record)))
        .with(ops.with_filter(filter_fn(is_lance_op)))
        .with(private_context());
    tracing::subscriber::with_default(subscriber, || in_private_span(|| external(root)))
}

fn external(root: &Path) -> Result<Run> {
    drive(root, |layer, control| {
        // Start an empty source to exercise the real operation callsites, but
        // attach no capture layer in either external route.
        drop(layer);
        traffic();
        report(control);
    })
}

pub fn split(root: &Path, ops: Option<Output>) -> Result<Run> {
    store(root, ops, is_record, traffic)
}

pub fn store(root: &Path, ops: Option<Output>, select: fn(&Metadata<'_>) -> bool, emit: impl FnOnce()) -> Result<Run> {
    let caller = registry()
        .with(ops.clone().map(|out| out.with_filter(filter_fn(is_lance_op))))
        .with(private_context());
    tracing::subscriber::with_default(caller, || {
        in_private_span(|| {
            drive(root, |layer, control| {
                // Use a fresh Registry, not two capture layers in one Registry.
                let capture = registry()
                    .with(layer.with_filter(filter_fn(select)))
                    .with(ops.map(|out| out.with_filter(filter_fn(is_lance_op))))
                    .with(private_context());
                tracing::subscriber::with_default(capture, || {
                    in_private_span(|| {
                        emit();
                        report(control);
                    })
                });
            })
        })
    })
}

fn report(_control: &Control) {
    #[cfg(feature = "diagnostics")]
    _control.progress().emit_diagnostic();
}

fn drive(root: &Path, emit: impl FnOnce(CaptureLayer, &Control)) -> Result<Run> {
    let generation = Uuid::new_v4();
    initialize(root, generation)?;
    let mut config = Config::for_target_root("journallogue");
    let hour = Duration::from_secs(3600);
    config.wal_flush_interval = hour;
    config.table_write_bytes = None;
    config.table_write_interval = hour;
    config.cleanup_interval = hour;
    let (layer, control) = start(root, generation, config)?;
    emit(layer, &control); // Close the layer before sealing enqueued rows.
    let cut = control.flush_wal()?;
    let progress = control.shutdown()?;
    let mut reader = Reader::open(root, generation, Start::Beginning, Mode::Once)?;
    let mut rows = Vec::new();
    for _ in 0..64 {
        match reader.poll()? {
            Step::Rows(page) => rows.extend(page),
            Step::Progress => (),
            Step::Done(end) if end == cut => return Ok(Run { progress, rows }),
            _ => break,
        }
    }
    Err(io::Error::other("unexpected reader state while replaying demo cut").into())
}
