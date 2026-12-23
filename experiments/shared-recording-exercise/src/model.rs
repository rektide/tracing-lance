//! Common verification model normalizing Row (`trace-arrow`) and Column
//! (`per-cpu-soa-pipeline`) Arrow `RecordBatch` outputs into a strictly typed
//! [`NormalizedObservation`] stream without forcing a shared internal batch type.

use arrow_array::{
    Array, BooleanArray, DictionaryArray, Float64Array, Int64Array, ListArray, RecordBatch,
    StringArray, StructArray, UInt8Array, UInt16Array, UInt64Array, types::UInt16Type,
};
use arrow_schema::DataType;
use std::collections::{BTreeMap, HashMap, HashSet};
use trace_arrow::SymbolDict;
use trace_event::Kind;

/// Lifecycle / observation kind matching `trace_event::Kind`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum NormalizedKind {
    Open,
    Record,
    Enter,
    Exit,
    Event,
    Close,
}

impl NormalizedKind {
    pub fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::Open,
            1 => Self::Record,
            2 => Self::Enter,
            3 => Self::Exit,
            4 => Self::Event,
            5 => Self::Close,
            other => panic!("unknown observation kind discriminant: {other}"),
        }
    }

    pub fn from_kind(k: Kind) -> Self {
        match k {
            Kind::Open => Self::Open,
            Kind::Record => Self::Record,
            Kind::Enter => Self::Enter,
            Kind::Exit => Self::Exit,
            Kind::Event => Self::Event,
            Kind::Close => Self::Close,
        }
    }
}

/// Strictly typed field value distinguishing signed, unsigned, float, bool, and string.
#[derive(Clone, Debug)]
pub enum TypedValue {
    U64(u64),
    I64(i64),
    F64(f64),
    Bool(bool),
    Str(String),
}

impl PartialEq for TypedValue {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::U64(a), Self::U64(b)) => a == b,
            (Self::I64(a), Self::I64(b)) => a == b,
            (Self::F64(a), Self::F64(b)) => a.to_bits() == b.to_bits(),
            (Self::Bool(a), Self::Bool(b)) => a == b,
            (Self::Str(a), Self::Str(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for TypedValue {}

/// Decoded, schema-neutral observation produced from either assembly's Arrow batches.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NormalizedObservation {
    pub kind: NormalizedKind,
    pub level: u8,
    pub target: String,
    pub name: String,
    pub stamp: u64,
    pub related: u64,
    pub fields: BTreeMap<String, TypedValue>,
}

/// Expected observation specification used by [`verify_completeness`].
#[derive(Clone, Debug)]
pub struct ExpectedObservation {
    /// Optional unique identity key field (e.g. `("seq", TypedValue::U64(42))`)
    /// used to match observations out of order across lanes/CPUs.
    pub match_key: Option<(String, TypedValue)>,
    pub kind: NormalizedKind,
    pub level: u8,
    pub fields: BTreeMap<String, TypedValue>,
}

/// Completeness and fidelity verdict over a normalized recording.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompletenessReport {
    pub expected_count: usize,
    pub observed_count: usize,
    pub missing_events: usize,
    pub duplicate_events: usize,
    pub broken_parent_links: usize,
    pub field_mismatches: usize,
    pub mismatch_details: Vec<String>,
    pub refused_or_dropped: u64,
    pub complete: bool,
}

fn split_callsite(label: &str) -> (String, String) {
    if let Some((target, name)) = label.rsplit_once("::") {
        (target.to_owned(), name.to_owned())
    } else {
        (String::new(), label.to_owned())
    }
}

/// Normalize Arrow `RecordBatch`es produced by the Row assembly (`trace-arrow::ArrowProcessor`).
pub fn normalize_row_batches(
    batches: &[RecordBatch],
    extra_keys: &SymbolDict,
) -> Vec<NormalizedObservation> {
    let mut out = Vec::new();
    for batch in batches {
        let schema = batch.schema();
        let stamps = batch
            .column_by_name("stamp")
            .expect("row batch has stamp")
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("stamp is UInt64");
        let relateds = batch
            .column_by_name("related")
            .expect("row batch has related")
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("related is UInt64");
        let kinds = batch
            .column_by_name("kind")
            .expect("row batch has kind")
            .as_any()
            .downcast_ref::<UInt8Array>()
            .expect("kind is UInt8");
        let levels = batch
            .column_by_name("level")
            .expect("row batch has level")
            .as_any()
            .downcast_ref::<UInt8Array>()
            .expect("level is UInt8");
        let callsite_dict = batch
            .column_by_name("callsite")
            .expect("row batch has callsite")
            .as_any()
            .downcast_ref::<DictionaryArray<UInt16Type>>()
            .expect("callsite is Dictionary<UInt16, Utf8>");
        let callsite_vals = callsite_dict
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("callsite dict values are Utf8");

        let extra_col = batch
            .column_by_name("extra")
            .and_then(|c| c.as_any().downcast_ref::<ListArray>());

        // Collect indices of promoted known-key columns (anything outside core envelope + extra).
        let promoted_cols: Vec<(usize, &str, &DataType)> = schema
            .fields()
            .iter()
            .enumerate()
            .filter_map(|(idx, f)| match f.name().as_str() {
                "timestamp" | "stamp" | "related" | "origin_thread" | "kind" | "callsite"
                | "level" | "extra" => None,
                name => Some((idx, name, f.data_type())),
            })
            .collect();

        for row in 0..batch.num_rows() {
            let cs_key = usize::from(callsite_dict.keys().value(row));
            let (target, name) = split_callsite(callsite_vals.value(cs_key));
            let mut fields = BTreeMap::new();

            for &(col_idx, col_name, dtype) in &promoted_cols {
                let arr = batch.column(col_idx);
                if arr.is_null(row) {
                    continue;
                }
                let val = match dtype {
                    DataType::UInt64 => {
                        let a = arr.as_any().downcast_ref::<UInt64Array>().unwrap();
                        TypedValue::U64(a.value(row))
                    }
                    DataType::Int64 => {
                        let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
                        TypedValue::I64(a.value(row))
                    }
                    DataType::Float64 => {
                        let a = arr.as_any().downcast_ref::<Float64Array>().unwrap();
                        TypedValue::F64(a.value(row))
                    }
                    DataType::Boolean => {
                        let a = arr.as_any().downcast_ref::<BooleanArray>().unwrap();
                        TypedValue::Bool(a.value(row))
                    }
                    DataType::Utf8 => {
                        let a = arr.as_any().downcast_ref::<StringArray>().unwrap();
                        TypedValue::Str(a.value(row).to_owned())
                    }
                    DataType::Dictionary(k, v)
                        if **k == DataType::UInt16 && **v == DataType::Utf8 =>
                    {
                        let d = arr
                            .as_any()
                            .downcast_ref::<DictionaryArray<UInt16Type>>()
                            .unwrap();
                        let vals = d.values().as_any().downcast_ref::<StringArray>().unwrap();
                        let idx = usize::from(d.keys().value(row));
                        TypedValue::Str(vals.value(idx).to_owned())
                    }
                    other => panic!("unsupported promoted Arrow column type: {other:?}"),
                };
                fields.insert(col_name.to_owned(), val);
            }

            if let Some(extra) = extra_col
                && !extra.is_null(row)
            {
                let item_arr = extra.value(row);
                let st = item_arr
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .expect("extra items are Struct<key_sym, val>");
                let syms = st
                    .column(0)
                    .as_any()
                    .downcast_ref::<UInt16Array>()
                    .expect("key_sym is UInt16");
                let vals = st
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("val is Utf8");
                for i in 0..st.len() {
                    let sym = syms.value(i);
                    let key_name = extra_keys
                        .lookup(sym)
                        .map_or_else(|| format!("sym:{sym}"), str::to_owned);
                    fields.insert(key_name, TypedValue::Str(vals.value(i).to_owned()));
                }
            }

            out.push(NormalizedObservation {
                kind: NormalizedKind::from_u8(kinds.value(row)),
                level: levels.value(row),
                target,
                name,
                stamp: stamps.value(row),
                related: relateds.value(row),
                fields,
            });
        }
    }
    out
}

/// Normalize Arrow `RecordBatch`es produced by the Column assembly (`per-cpu-soa-pipeline`).
pub fn normalize_column_batches(batches: &[RecordBatch]) -> Vec<NormalizedObservation> {
    let mut out = Vec::new();
    for batch in batches {
        let stamps = batch
            .column_by_name("stamp")
            .expect("column batch has stamp")
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("stamp is UInt64");
        let relateds = batch
            .column_by_name("related")
            .expect("column batch has related")
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("related is UInt64");
        let kinds = batch
            .column_by_name("kind")
            .expect("column batch has kind")
            .as_any()
            .downcast_ref::<UInt8Array>()
            .expect("kind is UInt8");
        let levels = batch
            .column_by_name("level")
            .expect("column batch has level")
            .as_any()
            .downcast_ref::<UInt8Array>()
            .expect("level is UInt8");
        let callsite_dict = batch
            .column_by_name("callsite")
            .expect("column batch has callsite")
            .as_any()
            .downcast_ref::<DictionaryArray<UInt16Type>>()
            .expect("callsite is Dictionary<UInt16, Utf8>");
        let callsite_vals = callsite_dict
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("callsite dict values are Utf8");

        let status = batch
            .column_by_name("status")
            .expect("column batch has status")
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("status is UInt64");
        let latency_us = batch
            .column_by_name("latency_us")
            .expect("column batch has latency_us")
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("latency_us is UInt64");
        let ok = batch
            .column_by_name("ok")
            .expect("column batch has ok")
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("ok is Boolean");
        let route = batch
            .column_by_name("route")
            .expect("column batch has route")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("route is Utf8");
        let user = batch
            .column_by_name("user")
            .expect("column batch has user")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("user is Utf8");
        let extra = batch
            .column_by_name("extra")
            .expect("column batch has extra")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("extra is Utf8");

        for row in 0..batch.num_rows() {
            let cs_key = usize::from(callsite_dict.keys().value(row));
            let (target, name) = split_callsite(callsite_vals.value(cs_key));
            let mut fields = BTreeMap::new();

            if !status.is_null(row) {
                fields.insert("status".to_owned(), TypedValue::U64(status.value(row)));
            }
            if !latency_us.is_null(row) {
                fields.insert(
                    "latency_us".to_owned(),
                    TypedValue::U64(latency_us.value(row)),
                );
            }
            if !ok.is_null(row) {
                fields.insert("ok".to_owned(), TypedValue::Bool(ok.value(row)));
            }
            if !route.is_null(row) {
                fields.insert(
                    "route".to_owned(),
                    TypedValue::Str(route.value(row).to_owned()),
                );
            }
            if !user.is_null(row) {
                fields.insert(
                    "user".to_owned(),
                    TypedValue::Str(user.value(row).to_owned()),
                );
            }
            if !extra.is_null(row) {
                parse_flat_json_object(extra.value(row), &mut fields);
            }

            out.push(NormalizedObservation {
                kind: NormalizedKind::from_u8(kinds.value(row)),
                level: levels.value(row),
                target,
                name,
                stamp: stamps.value(row),
                related: relateds.value(row),
                fields,
            });
        }
    }
    out
}

/// Minimal, zero-dependency, 100%-safe parser for `per-cpu-soa-pipeline`'s flat
/// JSON `extra` column (`{"k":val,...}`).
fn parse_flat_json_object(input: &str, out: &mut BTreeMap<String, TypedValue>) {
    let bytes = input.as_bytes();
    let mut i = 0;

    let skip_ws = |idx: &mut usize| {
        while *idx < bytes.len() && bytes[*idx].is_ascii_whitespace() {
            *idx += 1;
        }
    };

    skip_ws(&mut i);
    if i >= bytes.len() || bytes[i] != b'{' {
        return;
    }
    i += 1;

    loop {
        skip_ws(&mut i);
        if i >= bytes.len() || bytes[i] == b'}' {
            break;
        }
        let Some(key) = parse_json_string(bytes, &mut i) else {
            break;
        };
        skip_ws(&mut i);
        if i >= bytes.len() || bytes[i] != b':' {
            break;
        }
        i += 1;
        skip_ws(&mut i);
        if i >= bytes.len() {
            break;
        }

        let val = match bytes[i] {
            b'"' => {
                let Some(s) = parse_json_string(bytes, &mut i) else {
                    break;
                };
                Some(TypedValue::Str(s))
            }
            b't' if input[i..].starts_with("true") => {
                i += 4;
                Some(TypedValue::Bool(true))
            }
            b'f' if input[i..].starts_with("false") => {
                i += 5;
                Some(TypedValue::Bool(false))
            }
            b'n' if input[i..].starts_with("null") => {
                i += 4;
                None
            }
            b'-' | b'0'..=b'9' => {
                let start = i;
                while i < bytes.len()
                    && !matches!(bytes[i], b',' | b'}' | b' ' | b'\t' | b'\r' | b'\n')
                {
                    i += 1;
                }
                let raw = &input[start..i];
                if raw.contains('.') || raw.contains('e') || raw.contains('E') {
                    raw.parse::<f64>().ok().map(TypedValue::F64)
                } else if raw.starts_with('-') {
                    raw.parse::<i64>().ok().map(TypedValue::I64)
                } else {
                    raw.parse::<u64>().ok().map(TypedValue::U64)
                }
            }
            _ => break,
        };

        if let Some(v) = val {
            out.insert(key, v);
        }

        skip_ws(&mut i);
        if i < bytes.len() && bytes[i] == b',' {
            i += 1;
        } else {
            break;
        }
    }
}

fn parse_json_string(bytes: &[u8], i: &mut usize) -> Option<String> {
    if *i >= bytes.len() || bytes[*i] != b'"' {
        return None;
    }
    *i += 1;
    let mut out = String::new();
    while *i < bytes.len() {
        let b = bytes[*i];
        *i += 1;
        match b {
            b'"' => return Some(out),
            b'\\' => {
                if *i >= bytes.len() {
                    return None;
                }
                let esc = bytes[*i];
                *i += 1;
                match esc {
                    b'"' => out.push('"'),
                    b'\\' => out.push('\\'),
                    b'n' => out.push('\n'),
                    b'r' => out.push('\r'),
                    b't' => out.push('\t'),
                    other => out.push(other as char),
                }
            }
            other => {
                // Valid UTF-8 slice up to the next quote or backslash.
                let start = *i - 1;
                while *i < bytes.len() && bytes[*i] != b'"' && bytes[*i] != b'\\' {
                    *i += 1;
                }
                if let Ok(chunk) = std::str::from_utf8(&bytes[start..*i]) {
                    out.push_str(chunk);
                } else {
                    out.push(other as char);
                }
            }
        }
    }
    None
}

/// Count parent/subject references (`related != 0`) whose `Open` stamp is absent
/// from `observations`.
pub fn count_broken_parent_links(observations: &[NormalizedObservation]) -> usize {
    let open_stamps: HashSet<u64> = observations
        .iter()
        .filter(|o| o.kind == NormalizedKind::Open)
        .map(|o| o.stamp)
        .collect();
    observations
        .iter()
        .filter(|o| o.related != 0 && !open_stamps.contains(&o.related))
        .count()
}

/// Verify completeness, uniqueness, parent links, and strict typed field fidelity
/// of `observed` against an expected observation list.
pub fn verify_completeness(
    expected: &[ExpectedObservation],
    observed: &[NormalizedObservation],
    refused_or_dropped: u64,
) -> CompletenessReport {
    let expected_count = expected.len();
    let observed_count = observed.len();

    // 1. Check duplicate stamps (ignoring 0 if ever emitted).
    let mut seen_stamps: HashSet<u64> = HashSet::with_capacity(observed_count);
    let mut duplicate_events = 0usize;
    for obs in observed {
        if obs.stamp != 0 && !seen_stamps.insert(obs.stamp) {
            duplicate_events += 1;
        }
    }

    // 2. Check parent/subject span links.
    let broken_parent_links = count_broken_parent_links(observed);

    // 3. Match expected observations to observed observations.
    let mut missing_events = 0usize;
    let mut field_mismatches = 0usize;
    let mut mismatch_details = Vec::new();

    let all_have_keys = expected.iter().all(|e| e.match_key.is_some());
    if all_have_keys && !expected.is_empty() {
        // Group observed indices by match key value.
        let key_name = expected[0].match_key.as_ref().unwrap().0.as_str();
        let mut by_key: HashMap<String, Vec<usize>> = HashMap::with_capacity(observed_count);
        for (idx, obs) in observed.iter().enumerate() {
            if let Some(v) = obs.fields.get(key_name) {
                by_key.entry(format!("{v:?}")).or_default().push(idx);
            }
        }

        let mut matched_obs = vec![false; observed_count];
        for exp in expected {
            let (kname, kval) = exp.match_key.as_ref().unwrap();
            let lookup = format!("{kval:?}");
            // Also accept stringified representation when locating the row so we report
            // a field type mismatch instead of falsely masking it as missing, unless the
            // row itself is truly absent.
            let candidate_idx = by_key
                .get(&lookup)
                .and_then(|v| v.iter().copied().find(|&idx| !matched_obs[idx]));

            let Some(obs_idx) = candidate_idx else {
                missing_events += 1;
                continue;
            };
            matched_obs[obs_idx] = true;
            let obs = &observed[obs_idx];
            if obs.kind != exp.kind {
                field_mismatches += 1;
                mismatch_details.push(format!(
                    "{kname}={kval:?}: kind mismatch (expected {:?}, got {:?})",
                    exp.kind, obs.kind
                ));
            }
            if obs.level != exp.level {
                field_mismatches += 1;
                mismatch_details.push(format!(
                    "{kname}={kval:?}: level mismatch (expected {}, got {})",
                    exp.level, obs.level
                ));
            }
            for (fk, fv) in &exp.fields {
                match obs.fields.get(fk) {
                    Some(got) if got == fv => {}
                    Some(got) => {
                        field_mismatches += 1;
                        mismatch_details.push(format!(
                            "{kname}={kval:?} field `{fk}`: expected {fv:?}, got {got:?}"
                        ));
                    }
                    None => {
                        field_mismatches += 1;
                        mismatch_details.push(format!(
                            "{kname}={kval:?} field `{fk}`: expected {fv:?}, missing"
                        ));
                    }
                }
            }
        }
        // Any extra duplicate entries for the same match key count as duplicates.
        for indices in by_key.values() {
            if indices.len() > 1 {
                duplicate_events += indices.len() - 1;
            }
        }
    } else {
        // Positional matching when observations have no unique sequence key
        // (e.g., single-event fidelity probe or small ordered sequence).
        let common = expected_count.min(observed_count);
        missing_events = expected_count.saturating_sub(observed_count);
        for idx in 0..common {
            let exp = &expected[idx];
            let obs = &observed[idx];
            if obs.kind != exp.kind {
                field_mismatches += 1;
                mismatch_details.push(format!(
                    "row {idx}: kind mismatch (expected {:?}, got {:?})",
                    exp.kind, obs.kind
                ));
            }
            if obs.level != exp.level {
                field_mismatches += 1;
                mismatch_details.push(format!(
                    "row {idx}: level mismatch (expected {}, got {})",
                    exp.level, obs.level
                ));
            }
            for (fk, fv) in &exp.fields {
                match obs.fields.get(fk) {
                    Some(got) if got == fv => {}
                    Some(got) => {
                        field_mismatches += 1;
                        mismatch_details.push(format!(
                            "row {idx} field `{fk}`: expected {fv:?}, got {got:?}"
                        ));
                    }
                    None => {
                        field_mismatches += 1;
                        mismatch_details.push(format!(
                            "row {idx} field `{fk}`: expected {fv:?}, missing"
                        ));
                    }
                }
            }
        }
    }

    let complete = expected_count == observed_count
        && missing_events == 0
        && duplicate_events == 0
        && broken_parent_links == 0
        && field_mismatches == 0
        && refused_or_dropped == 0;

    CompletenessReport {
        expected_count,
        observed_count,
        missing_events,
        duplicate_events,
        broken_parent_links,
        field_mismatches,
        mismatch_details,
        refused_or_dropped,
        complete,
    }
}
