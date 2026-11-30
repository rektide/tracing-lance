use crate::worker::{FieldReason, Sink};
use crate::{CaptureId, FieldItem, FieldLayout, FieldValue, Observation};
use arrow_schema::DataType;
use std::fmt;
use tracing::{
    Metadata,
    field::{Field, Visit},
};
use tracing_lance_native::{MAX_BYTES, MAX_FIELD_NAME, MAX_FIELDS, MAX_TEXT};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum MessageMode {
    /// Render only requested opaque occurrences, on the callback thread.
    #[default]
    Render,
    /// Requested opaque values become omissions; never call a formatter.
    Strict,
}

/// A supplied field occurrence (`None` means deferred opaque representation).
#[derive(Debug)]
pub struct InputField {
    pub index: usize,
    pub name: &'static str,
    pub value: Option<FieldValue>,
}

/// The complete, bounded input to one mapper invocation.
pub struct ObservationView<'a> {
    pub capture_id: CaptureId,
    /// Fixed row context; `fields` is empty here, see `inputs` instead.
    pub context: &'a Observation,
    pub metadata: &'static Metadata<'static>,
    pub inputs: &'a [InputField],
}

#[derive(Debug)]
pub struct FieldDiagnostic {
    pub mapper: String,
    pub input: Option<(&'static str, usize)>,
    pub output_name: String,
    pub attempted_slot: String,
    pub attempted_type: DataType,
    pub reason: SlotError,
    pub available: Vec<(String, DataType)>,
}

/// Why a typed emission was omitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotError {
    Incompatible,
    Overflow,
}

pub(crate) type DiagnosticSink = dyn Fn(&FieldDiagnostic) + Send + Sync;
pub(crate) type Mapper = dyn for<'a, 'b> Fn(&ObservationView<'a>, &mut FieldWriter<'b>) + Send + Sync;
pub(crate) type OpaqueFieldFormatter = dyn Fn(&Field, &dyn fmt::Debug, &mut dyn fmt::Write) -> fmt::Result + Send + Sync;

pub fn default_opaque_field_formatter(_: &Field, value: &dyn fmt::Debug, out: &mut dyn fmt::Write) -> fmt::Result {
    write!(out, "{value:?}")
}

enum Output {
    Item(FieldItem),
    Render(usize),
}

/// Bounded typed output for one observation. This cannot write fixed columns.
pub struct FieldWriter<'a> {
    inputs: &'a [InputField],
    layout: &'a FieldLayout,
    sink: &'a Sink,
    label: &'a str,
    diagnostic: Option<&'a DiagnosticSink>,
    items: Vec<Output>,
    attempts: usize,
    bad: bool,
}

impl<'a> FieldWriter<'a> {
    pub(crate) fn new(inputs: &'a [InputField], layout: &'a FieldLayout, sink: &'a Sink, label: &'a str, diagnostic: Option<&'a DiagnosticSink>) -> Self {
        Self {
            inputs,
            layout,
            sink,
            label,
            diagnostic,
            items: Vec::new(),
            attempts: 0,
            bad: false,
        }
    }

    /// Copy a typed input in its stock slot, or request opaque rendering.
    pub fn copy(&mut self, index: usize) {
        if let Some(input) = self.inputs.get(index) {
            if let Some(v) = &input.value {
                self.emit_inner(input.name, v.stock_slot(), v.clone(), Some(index));
            } else {
                self.push(input.name, Output::Render(index));
            }
        }
    }

    /// Output one owned value using its stock representation.
    pub fn emit(&mut self, name: &str, value: FieldValue) {
        let slot = value.stock_slot().to_owned();
        self.emit_inner(name, &slot, value, None);
    }

    /// Output a value to a table slot, without an implicit numeric conversion.
    pub fn emit_to(&mut self, name: &str, slot: &str, value: FieldValue) {
        self.emit_inner(name, slot, value, None);
    }

    /// Output a mapped value and identify the corresponding input for diagnostics.
    pub fn emit_from(&mut self, index: usize, name: &str, slot: &str, value: FieldValue) {
        self.emit_inner(name, slot, value, Some(index));
    }

    /// Request bounded rendering of an opaque occurrence at this output position.
    /// Repeated requests for one input share one rendering.
    pub fn render(&mut self, index: usize) {
        if let Some(input) = self.inputs.get(index).filter(|f| f.value.is_none()) {
            self.push(input.name, Output::Render(index));
        }
    }

    /// Explicit checked conversion for a runtime-selected signed slot.
    pub fn u64_as_i64(&mut self, name: &str, slot: &str, value: u64) {
        match i64::try_from(value) {
            Ok(v) => self.emit_to(name, slot, FieldValue::I64(v)),
            Err(_) => self.conversion_overflow(name, slot, DataType::Int64),
        }
    }

    /// Explicit checked conversion for a runtime-selected unsigned slot.
    pub fn i64_as_u64(&mut self, name: &str, slot: &str, value: i64) {
        match u64::try_from(value) {
            Ok(v) => self.emit_to(name, slot, FieldValue::U64(v)),
            Err(_) => self.conversion_overflow(name, slot, DataType::UInt64),
        }
    }

    fn has_room(&mut self, name: &str) -> bool {
        self.bad |= self.attempts >= MAX_FIELDS || name.len() > MAX_FIELD_NAME;
        if !self.bad {
            self.attempts += 1;
        }
        !self.bad
    }

    fn push(&mut self, name: &str, item: Output) {
        if self.has_room(name) {
            self.items.push(item);
        }
    }

    fn omitted(&self, name: &str, reason: &str, count: FieldReason) -> Option<FieldItem> {
        self.sink.field_omission(count);
        (self.layout.slot_type("omitted") == Some(&DataType::Utf8)).then(|| FieldItem {
            name: name.into(),
            slot: "omitted".into(),
            value: FieldValue::Omitted(reason.into()),
        })
    }

    fn checked_omission(&self, name: &str, slot: &str, ty: DataType, input: Option<usize>, reason: SlotError) -> Option<FieldItem> {
        if let Some(diagnostic) = self.diagnostic {
            diagnostic(&FieldDiagnostic {
                mapper: self.label.into(),
                input: input.and_then(|i| self.inputs.get(i)).map(|f| (f.name, f.index)),
                output_name: name.into(),
                attempted_slot: slot.into(),
                attempted_type: ty,
                reason,
                available: self.layout.slots().map(|(s, t)| (s.into(), t.clone())).collect(),
            });
        }
        match reason {
            SlotError::Incompatible => self.omitted(name, "incompatible_slot", FieldReason::Incompatible),
            SlotError::Overflow => self.omitted(name, "overflow", FieldReason::Overflow),
        }
    }

    fn conversion_overflow(&mut self, name: &str, slot: &str, ty: DataType) {
        if self.has_room(name) {
            if slot.len() > MAX_FIELD_NAME {
                self.bad = true;
                return;
            }
            let reason = if self.layout.slot_type(slot) == Some(&ty) {
                SlotError::Overflow
            } else {
                SlotError::Incompatible
            };
            self.items.extend(self.checked_omission(name, slot, ty, None, reason).map(Output::Item));
        }
    }

    fn emit_inner(&mut self, name: &str, slot: &str, value: FieldValue, input: Option<usize>) {
        if !self.has_room(name) {
            return;
        }
        if !value.within_bounds() || slot.len() > MAX_FIELD_NAME {
            self.bad = true;
            return;
        }
        if !self.layout.accepts(slot, &value) {
            let reason = if self.layout.matches_slot_type(slot, &value) {
                SlotError::Overflow
            } else {
                SlotError::Incompatible
            };
            self.items
                .extend(self.checked_omission(name, slot, value.data_type(), input, reason).map(Output::Item));
        } else {
            // A mapper can hand us a short String/Vec retaining an oversized
            // allocation. Keep only a compact copy in the admitted row.
            let value = match value {
                FieldValue::Text(s) => FieldValue::Text(s.into_boxed_str().into_string()),
                FieldValue::Omitted(s) => FieldValue::Omitted(s.into_boxed_str().into_string()),
                FieldValue::Bytes(v) => FieldValue::Bytes(v.into_boxed_slice().into_vec()),
                other => other,
            };
            self.items.push(Output::Item(FieldItem {
                name: name.into(),
                slot: slot.into(),
                value,
            }));
        }
    }

    pub(crate) fn finish(self, mode: MessageMode, formatter: &OpaqueFieldFormatter, record: impl Fn(&mut dyn Visit)) -> Option<Vec<FieldItem>> {
        if self.bad {
            return None;
        }
        let mut requested = [false; MAX_FIELDS];
        for item in &self.items {
            if let Output::Render(index) = item {
                requested[*index] = true;
            }
        }
        let mut render = Render {
            inputs: self.inputs,
            requested,
            formatter,
            seen: 0,
            rendered: Default::default(),
            bad: false,
        };
        let has_text = self.layout.slot_type("text") == Some(&DataType::Utf8);
        if mode == MessageMode::Render && has_text && requested.iter().any(|x| *x) {
            record(&mut render);
            if render.bad || render.seen != self.inputs.len() {
                return None;
            }
        }
        let mut fields = Vec::with_capacity(self.items.len());
        // Keep access to the omission/diagnostic helpers while consuming output.
        let mut this = self;
        for item in std::mem::take(&mut this.items) {
            let item = match item {
                Output::Item(item) => Some(item),
                Output::Render(index) => {
                    let name = this.inputs[index].name;
                    if mode == MessageMode::Strict {
                        this.omitted(name, "debug", FieldReason::Debug)
                    } else if !has_text {
                        this.checked_omission(name, "text", DataType::Utf8, Some(index), SlotError::Incompatible)
                    } else {
                        let (value, reason) = render.rendered[index].as_ref()?;
                        match (value, reason) {
                            (FieldValue::Omitted(why), Some(reason)) => this.omitted(name, why, *reason),
                            _ => Some(FieldItem {
                                name: name.into(),
                                slot: "text".into(),
                                value: value.clone(),
                            }),
                        }
                    }
                }
            };
            fields.extend(item);
        }
        Some(fields)
    }
}

#[derive(Default)]
pub(crate) struct Inputs {
    pub fields: Vec<InputField>,
    pub bad: bool,
}

impl Inputs {
    fn push(&mut self, f: &Field, value: impl FnOnce() -> Option<FieldValue>) {
        self.bad |= self.fields.len() >= MAX_FIELDS || f.name().len() > MAX_FIELD_NAME;
        if !self.bad {
            self.fields.push(InputField {
                index: self.fields.len(),
                name: f.name(),
                value: value(),
            });
        }
    }
}

macro_rules! typed_visits {
    ($inner:ident) => {
        $inner!(record_i64, i64, I64);
        $inner!(record_u64, u64, U64);
        $inner!(record_f64, f64, F64);
        $inner!(record_bool, bool, Bool);
        $inner!(record_i128, i128, I128);
        $inner!(record_u128, u128, U128);
    };
}
macro_rules! typed_input {
    ($method:ident, $ty:ty, $variant:ident) => {
        fn $method(&mut self, f: &Field, value: $ty) {
            self.push(f, || Some(FieldValue::$variant(value)));
        }
    };
}
impl Visit for Inputs {
    typed_visits!(typed_input);
    fn record_str(&mut self, f: &Field, value: &str) {
        self.bad |= value.len() > MAX_TEXT;
        self.push(f, || Some(FieldValue::Text(value.into())));
    }
    fn record_bytes(&mut self, f: &Field, value: &[u8]) {
        self.bad |= value.len() > MAX_BYTES;
        self.push(f, || Some(FieldValue::Bytes(value.into())));
    }
    fn record_debug(&mut self, f: &Field, _: &dyn fmt::Debug) {
        self.push(f, || None);
    }
}

struct Render<'a> {
    inputs: &'a [InputField],
    requested: [bool; MAX_FIELDS],
    formatter: &'a OpaqueFieldFormatter,
    seen: usize,
    rendered: [Option<(FieldValue, Option<FieldReason>)>; MAX_FIELDS],
    bad: bool,
}

impl Render<'_> {
    fn next(&mut self, f: &Field, opaque: bool) -> Option<usize> {
        if self.bad {
            return None;
        }
        let i = self.seen;
        if self
            .inputs
            .get(i)
            .is_some_and(|found| found.name == f.name() && found.value.is_none() == opaque)
        {
            self.seen += 1;
            self.requested[i].then_some(i)
        } else {
            self.bad = true;
            None
        }
    }
}

macro_rules! typed_skip {
    ($method:ident, $ty:ty, $variant:ident) => {
        fn $method(&mut self, f: &Field, _: $ty) {
            self.next(f, false);
        }
    };
}

impl Visit for Render<'_> {
    typed_visits!(typed_skip);
    fn record_str(&mut self, f: &Field, _: &str) {
        self.next(f, false);
    }
    fn record_bytes(&mut self, f: &Field, _: &[u8]) {
        self.next(f, false);
    }
    fn record_debug(&mut self, f: &Field, v: &dyn fmt::Debug) {
        if let Some(i) = self.next(f, true) {
            let mut buffer = RenderBuffer::default();
            let result = (self.formatter)(f, v, &mut buffer);
            self.rendered[i] = Some(if buffer.over {
                (FieldValue::Omitted("too_long".into()), Some(FieldReason::TooLong))
            } else if result.is_err() {
                (FieldValue::Omitted("format_error".into()), Some(FieldReason::FormatError))
            } else {
                (FieldValue::Text(buffer.text), None)
            });
        }
    }
}

#[derive(Default)]
struct RenderBuffer {
    text: String,
    over: bool,
}

impl fmt::Write for RenderBuffer {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        self.over |= s.len() > MAX_TEXT - self.text.len();
        if self.over {
            return Err(fmt::Error);
        }
        self.text.push_str(s);
        Ok(())
    }
}
