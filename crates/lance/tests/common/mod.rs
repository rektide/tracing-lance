#![allow(dead_code)]

//! Shared test utilities for `trace-lance` qualification suites:
//! - RAII [`TempScratchDir`] rooted strictly under `<repo_root>/.test-agent/trace-lance/`
//!   (never touching `/tmp` or `/tmp/opencode`).
//! - Shared Exercise 5 (`8/8`), Epoch 2 `req_c` (`3/3`), and burst workloads.
//! - Order-independent symbolic completeness verifier over [`NormalizedObservation`].

use std::{
    collections::{HashMap, HashSet},
    fs, io,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    thread,
};
use trace_arrow::KnownKey;
use trace_capture::reset_thread_cursor;
use trace_lance::{NormalizedKind, NormalizedObservation, TypedValue};
use uuid::Uuid;

pub const LEVEL_INFO_U8: u8 = 2;
pub const LEVEL_ERROR_U8: u8 = 4;

/// Exact 5 promoted known keys yielding the self-contained 13-column Row schema.
pub fn standard_known_keys() -> [KnownKey; 5] {
    [
        KnownKey::u64("status"),
        KnownKey::i64("delta"),
        KnownKey::f64("latency_ms"),
        KnownKey::bool("ok"),
        KnownKey::dict_str("route"),
    ]
}

/// RAII scratch directory under `<repo_root>/.test-agent/trace-lance/<unique>/`.
#[derive(Debug)]
pub struct TempScratchDir {
    path: PathBuf,
    parent_root: PathBuf,
}

impl TempScratchDir {
    pub fn new(prefix: &str) -> io::Result<Self> {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let repo_root = manifest_dir
            .parent()
            .and_then(Path::parent)
            .unwrap_or(manifest_dir);
        let parent_root = repo_root.join(".test-agent").join("trace-lance");
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let uid = Uuid::new_v4().simple().to_string();
        let dir_name = format!("{prefix}-{}-{n}-{}", std::process::id(), &uid[..8]);
        let path = parent_root.join(dir_name);
        fs::create_dir_all(&path)?;
        Ok(Self { path, parent_root })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempScratchDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
        let _ = fs::remove_dir(&self.parent_root);
    }
}

/// Locate a specific WAL filename recursively inside `dir`.
pub fn find_entry_file(dir: &Path, name: &str) -> Option<PathBuf> {
    for item in fs::read_dir(dir).ok()? {
        let item = item.ok()?;
        if item.file_name() == name {
            return Some(item.path());
        }
        if item.file_type().ok()?.is_dir()
            && let Some(found) = find_entry_file(&item.path(), name)
        {
            return Some(found);
        }
    }
    None
}

/// Lance 15.0.0 stores WAL entries as bit-reversed 64-bit binary filenames.
pub fn lance_wal_entry_filename(entry_seq: u64) -> String {
    format!("{:064b}.arrow", entry_seq.reverse_bits())
}

/// Count `.arrow` WAL entry files present anywhere under `dir`.
pub fn count_wal_arrow_files(dir: &Path) -> usize {
    let mut count = 0usize;
    let Ok(entries) = fs::read_dir(dir) else {
        return 0;
    };
    for entry in entries.flatten() {
        let Ok(ft) = entry.file_type() else {
            continue;
        };
        if ft.is_dir() {
            count += count_wal_arrow_files(&entry.path());
        } else if ft.is_file()
            && entry
                .file_name()
                .to_str()
                .is_some_and(|n| n.ends_with(".arrow"))
        {
            count += 1;
        }
    }
    count
}

/// Emit the exact 8-observation Exercise 5 workload through unmodified `tracing` macros.
pub fn emit_exercise_5_workload(dispatch: &tracing::Dispatch) {
    reset_thread_cursor();
    trace_column::reset_thread_state();

    let (req_a, req_b) = tracing::dispatcher::with_default(dispatch, || {
        let req_a = tracing::info_span!(
            parent: None,
            "request",
            req_id = "req_a",
            stage = tracing::field::Empty,
        );
        let req_b = tracing::info_span!(
            parent: None,
            "request",
            req_id = "req_b",
        );
        req_b.follows_from(&req_a);
        (req_a, req_b)
    });

    let d_worker = dispatch.clone();
    let worker = thread::spawn(move || {
        reset_thread_cursor();
        trace_column::reset_thread_state();
        tracing::dispatcher::with_default(&d_worker, || {
            req_a.record("stage", "parsed");
            req_a.record("stage", "routed");
            tracing::error!(
                parent: &req_a,
                status = -3_i64,
                payload = "a\u{0001}b"
            );
            drop(req_a);
        });
        reset_thread_cursor();
        trace_column::reset_thread_state();
    });
    worker.join().expect("exercise 5 worker thread panicked");

    tracing::dispatcher::with_default(dispatch, || {
        drop(req_b);
    });
    reset_thread_cursor();
    trace_column::reset_thread_state();
}

/// Emit the exact 3-observation Epoch 2 workload (`req_c`: Open, Event, Close).
pub fn emit_epoch2_req_c_workload(dispatch: &tracing::Dispatch) {
    reset_thread_cursor();
    trace_column::reset_thread_state();
    tracing::dispatcher::with_default(dispatch, || {
        let req_c = tracing::info_span!(
            parent: None,
            "request",
            req_id = "req_c",
        );
        tracing::info!(
            parent: &req_c,
            status = 201_u64,
            route = "/epoch2",
            note = "resumed",
        );
        drop(req_c);
    });
    reset_thread_cursor();
    trace_column::reset_thread_state();
}

/// Emit `count` burst events starting at `start_seq`.
pub fn emit_burst_events(dispatch: &tracing::Dispatch, start_seq: u64, count: u64) {
    tracing::dispatcher::with_default(dispatch, || {
        for seq in start_seq..(start_seq + count) {
            tracing::info!(
                parent: None,
                burst_seq = seq,
                route = "/burst",
                delta = -(seq as i64),
            );
        }
    });
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExpectedLink {
    None,
    Span(&'static str),
}

#[derive(Clone, Debug)]
pub struct SymbolicExpected {
    pub sym_id: Option<&'static str>,
    pub kind: NormalizedKind,
    pub level: u8,
    pub name: Option<&'static str>,
    pub match_key: Option<(String, TypedValue)>,
    pub parent_or_subject: ExpectedLink,
    pub follows_from: Option<&'static str>,
    pub fields: Vec<(String, TypedValue)>,
    pub reject_unexpected_fields: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompletenessReport {
    pub expected_count: usize,
    pub observed_count: usize,
    pub missing_events: usize,
    pub duplicate_events: usize,
    pub broken_parent_links: usize,
    pub wrong_parent_links: usize,
    pub missing_fields: usize,
    pub unexpected_fields: usize,
    pub field_mismatches: usize,
    pub mismatch_details: Vec<String>,
    pub complete: bool,
}

fn count_broken_parent_links(observations: &[NormalizedObservation]) -> usize {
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

#[allow(clippy::too_many_arguments)]
fn check_field_occurrences(
    label: &str,
    expected_fields: &[(String, TypedValue)],
    observed_fields: &[(String, TypedValue)],
    reject_unexpected: bool,
    missing_fields: &mut usize,
    unexpected_fields: &mut usize,
    field_mismatches: &mut usize,
    mismatch_details: &mut Vec<String>,
) {
    let mut consumed = vec![false; observed_fields.len()];
    let mut last_idx_for_key: HashMap<&str, usize> = HashMap::new();
    let mut unmatched_expected: Vec<usize> = Vec::new();

    for (exp_idx, (ek, ev)) in expected_fields.iter().enumerate() {
        let min_pos = last_idx_for_key.get(ek.as_str()).map_or(0, |&p| p + 1);
        let forward_match = (min_pos..observed_fields.len())
            .find(|&i| !consumed[i] && observed_fields[i].0 == *ek && observed_fields[i].1 == *ev);
        if let Some(pos) = forward_match {
            consumed[pos] = true;
            last_idx_for_key.insert(ek.as_str(), pos);
            continue;
        }
        let earlier_match = (0..min_pos)
            .find(|&i| !consumed[i] && observed_fields[i].0 == *ek && observed_fields[i].1 == *ev);
        if let Some(pos) = earlier_match {
            consumed[pos] = true;
            *field_mismatches += 1;
            mismatch_details.push(format!(
                "{label} field `{ek}`: value {ev:?} out of expected order"
            ));
            continue;
        }
        unmatched_expected.push(exp_idx);
    }

    for exp_idx in unmatched_expected {
        let (ek, ev) = &expected_fields[exp_idx];
        let same_key = (0..observed_fields.len())
            .find(|&i| !consumed[i] && observed_fields[i].0 == *ek);
        if let Some(pos) = same_key {
            consumed[pos] = true;
            *field_mismatches += 1;
            mismatch_details.push(format!(
                "{label} field `{ek}`: expected {ev:?}, got {:?}",
                observed_fields[pos].1
            ));
        } else {
            *missing_fields += 1;
            mismatch_details.push(format!("{label} field `{ek}`: expected {ev:?}, missing"));
        }
    }

    if reject_unexpected {
        for (idx, (ok, ov)) in observed_fields.iter().enumerate() {
            if !consumed[idx] {
                *unexpected_fields += 1;
                mismatch_details.push(format!("{label}: unexpected field `{ok}` = {ov:?}"));
            }
        }
    }
}

fn score_candidate(
    exp: &SymbolicExpected,
    obs: &NormalizedObservation,
    sym_to_stamp: &HashMap<&'static str, u64>,
) -> Option<i32> {
    if obs.kind != exp.kind {
        return None;
    }
    let mut score = 1i32;

    if let Some((ref k, ref v)) = exp.match_key {
        if obs.fields.iter().any(|(ok, ov)| ok == k && ov == v) {
            score += 1000;
        } else if obs.fields.iter().any(|(ok, _)| ok == k) {
            score += 50;
        } else {
            return None;
        }
    }

    if let Some(exp_name) = exp.name {
        if obs.name == exp_name {
            score += 200;
        } else {
            score -= 50;
        }
    }

    if obs.level == exp.level {
        score += 100;
    } else {
        score -= 100;
    }

    if exp.follows_from.is_some() {
        if obs.fields.iter().any(|(k, _)| k == "follows_from") {
            score += 300;
        } else {
            return None;
        }
    } else if obs.fields.iter().any(|(k, _)| k == "follows_from") {
        score -= 300;
    }

    match exp.parent_or_subject {
        ExpectedLink::None => {
            if obs.related == 0 {
                score += 60;
            }
        }
        ExpectedLink::Span(sym) => {
            if let Some(&expected_stamp) = sym_to_stamp.get(sym)
                && obs.related == expected_stamp
            {
                score += 60;
            }
        }
    }

    let mut used = vec![false; obs.fields.len()];
    for (ek, ev) in &exp.fields {
        if let Some(pos) = obs
            .fields
            .iter()
            .enumerate()
            .find_map(|(i, (ok, ov))| (!used[i] && ok == ek && ov == ev).then_some(i))
        {
            used[pos] = true;
            score += 20;
        } else if let Some(pos) = obs
            .fields
            .iter()
            .enumerate()
            .find_map(|(i, (ok, _))| (!used[i] && ok == ek).then_some(i))
        {
            used[pos] = true;
            score += 5;
        }
    }

    let obs_non_ff = obs
        .fields
        .iter()
        .filter(|(k, _)| !(exp.follows_from.is_some() && k == "follows_from"))
        .count();
    if obs_non_ff == exp.fields.len() {
        score += 10;
    }

    Some(score)
}

pub fn verify_symbolic_completeness(
    expected: &[SymbolicExpected],
    observed: &[NormalizedObservation],
) -> CompletenessReport {
    let expected_count = expected.len();
    let observed_count = observed.len();

    let mut seen_stamps: HashSet<u64> = HashSet::with_capacity(observed_count);
    let mut duplicate_events = 0usize;
    for obs in observed {
        if obs.stamp != 0 && !seen_stamps.insert(obs.stamp) {
            duplicate_events += 1;
        }
    }

    let broken_parent_links = count_broken_parent_links(observed);
    let mut wrong_parent_links = 0usize;
    let mut missing_events = 0usize;
    let mut missing_fields = 0usize;
    let mut unexpected_fields = 0usize;
    let mut field_mismatches = 0usize;
    let mut mismatch_details = Vec::new();

    let mut matched_exp_to_obs: Vec<Option<usize>> = vec![None; expected_count];
    let mut matched_obs = vec![false; observed_count];
    let mut sym_to_stamp: HashMap<&'static str, u64> = HashMap::new();

    for (exp_idx, exp) in expected.iter().enumerate() {
        if exp.kind != NormalizedKind::Open || exp.sym_id.is_none() {
            continue;
        }
        let best = observed
            .iter()
            .enumerate()
            .filter(|&(obs_idx, _)| !matched_obs[obs_idx])
            .filter_map(|(obs_idx, obs)| {
                score_candidate(exp, obs, &sym_to_stamp).map(|s| (obs_idx, s))
            })
            .max_by(|(idx_a, score_a), (idx_b, score_b)| {
                score_a.cmp(score_b).then_with(|| idx_b.cmp(idx_a))
            });

        if let Some((obs_idx, _)) = best {
            matched_exp_to_obs[exp_idx] = Some(obs_idx);
            matched_obs[obs_idx] = true;
            if let Some(sym) = exp.sym_id {
                sym_to_stamp.insert(sym, observed[obs_idx].stamp);
            }
        } else {
            missing_events += 1;
            mismatch_details.push(format!(
                "missing symbolic Open span `{}`",
                exp.sym_id.unwrap_or("unnamed")
            ));
        }
    }

    let mut remaining_exp: Vec<usize> = (0..expected_count)
        .filter(|&i| {
            !(expected[i].kind == NormalizedKind::Open && expected[i].sym_id.is_some())
        })
        .collect();
    remaining_exp.sort_by_key(|&i| {
        let e = &expected[i];
        let prio = if e.match_key.is_some() {
            0
        } else if e.follows_from.is_some() {
            1
        } else if !e.fields.is_empty() {
            2
        } else {
            3
        };
        (prio, i)
    });

    for exp_idx in remaining_exp {
        let exp = &expected[exp_idx];
        let best = observed
            .iter()
            .enumerate()
            .filter(|&(obs_idx, _)| !matched_obs[obs_idx])
            .filter_map(|(obs_idx, obs)| {
                score_candidate(exp, obs, &sym_to_stamp).map(|s| (obs_idx, s))
            })
            .max_by(|(idx_a, score_a), (idx_b, score_b)| {
                score_a.cmp(score_b).then_with(|| idx_b.cmp(idx_a))
            });

        if let Some((obs_idx, _)) = best {
            matched_exp_to_obs[exp_idx] = Some(obs_idx);
            matched_obs[obs_idx] = true;
        } else {
            missing_events += 1;
            mismatch_details.push(format!(
                "missing expected {:?} (level={}, parent={:?}, follows_from={:?})",
                exp.kind, exp.level, exp.parent_or_subject, exp.follows_from
            ));
        }
    }

    for (exp_idx, exp) in expected.iter().enumerate() {
        let Some(obs_idx) = matched_exp_to_obs[exp_idx] else {
            continue;
        };
        let obs = &observed[obs_idx];
        let label = exp
            .sym_id
            .map(|s| format!("sym:{s}({:?})", exp.kind))
            .unwrap_or_else(|| format!("exp[{exp_idx}]({:?})", exp.kind));

        if obs.kind != exp.kind {
            field_mismatches += 1;
            mismatch_details.push(format!("{label}: kind mismatch"));
        }
        if obs.level != exp.level {
            field_mismatches += 1;
            mismatch_details.push(format!("{label}: level mismatch"));
        }
        if let Some(exp_name) = exp.name
            && obs.name != exp_name
        {
            field_mismatches += 1;
            mismatch_details.push(format!(
                "{label}: callsite name mismatch (expected `{exp_name}`, got `{}`)",
                obs.name
            ));
        }

        match exp.parent_or_subject {
            ExpectedLink::None => {
                if obs.related != 0 {
                    wrong_parent_links += 1;
                    mismatch_details.push(format!("{label}: expected root (related=0)"));
                }
            }
            ExpectedLink::Span(sym) => match sym_to_stamp.get(sym) {
                Some(&expected_stamp) => {
                    if obs.related != expected_stamp {
                        wrong_parent_links += 1;
                        mismatch_details.push(format!(
                            "{label}: wrong parent/subject link (expected `{sym}`={expected_stamp}, got {})",
                            obs.related
                        ));
                    }
                }
                None => {
                    wrong_parent_links += 1;
                    mismatch_details.push(format!("{label}: parent `{sym}` never observed"));
                }
            },
        }

        if let Some(target_sym) = exp.follows_from {
            let expected_target = sym_to_stamp.get(target_sym).copied();
            let got_ff = obs.field("follows_from");
            match (expected_target, got_ff) {
                (Some(exp_stamp), Some(TypedValue::U64(got_stamp))) if *got_stamp == exp_stamp => {}
                (Some(exp_stamp), Some(other)) => {
                    wrong_parent_links += 1;
                    field_mismatches += 1;
                    mismatch_details.push(format!(
                        "{label}: wrong follows_from edge (expected U64({exp_stamp}), got {other:?})"
                    ));
                }
                (Some(exp_stamp), None) => {
                    wrong_parent_links += 1;
                    missing_fields += 1;
                    mismatch_details.push(format!(
                        "{label}: missing follows_from edge to `{target_sym}` ({exp_stamp})"
                    ));
                }
                (None, _) => {
                    wrong_parent_links += 1;
                    mismatch_details.push(format!(
                        "{label}: follows_from target `{target_sym}` missing"
                    ));
                }
            }
        }

        let exp_explicitly_checks_ff = exp.fields.iter().any(|(k, _)| k == "follows_from");
        let obs_fields_for_check: Vec<(String, TypedValue)> = if exp.follows_from.is_some()
            && !exp_explicitly_checks_ff
        {
            obs.fields
                .iter()
                .filter(|(k, _)| k != "follows_from")
                .cloned()
                .collect()
        } else {
            obs.fields.clone()
        };

        check_field_occurrences(
            &label,
            &exp.fields,
            &obs_fields_for_check,
            exp.reject_unexpected_fields,
            &mut missing_fields,
            &mut unexpected_fields,
            &mut field_mismatches,
            &mut mismatch_details,
        );
    }

    for (obs_idx, &was_matched) in matched_obs.iter().enumerate() {
        if !was_matched {
            let obs = &observed[obs_idx];
            mismatch_details.push(format!(
                "unexpected extra observation[{obs_idx}]: kind={:?} name=`{}` level={}",
                obs.kind, obs.name, obs.level
            ));
        }
    }

    let complete = expected_count == observed_count
        && missing_events == 0
        && duplicate_events == 0
        && broken_parent_links == 0
        && wrong_parent_links == 0
        && missing_fields == 0
        && unexpected_fields == 0
        && field_mismatches == 0;

    CompletenessReport {
        expected_count,
        observed_count,
        missing_events,
        duplicate_events,
        broken_parent_links,
        wrong_parent_links,
        missing_fields,
        unexpected_fields,
        field_mismatches,
        mismatch_details,
        complete,
    }
}

pub fn ex5_expected_observations() -> Vec<SymbolicExpected> {
    vec![
        SymbolicExpected {
            sym_id: Some("req_a"),
            kind: NormalizedKind::Open,
            level: LEVEL_INFO_U8,
            name: Some("request"),
            match_key: Some(("req_id".to_owned(), TypedValue::Str("req_a".to_owned()))),
            parent_or_subject: ExpectedLink::None,
            follows_from: None,
            fields: vec![("req_id".to_owned(), TypedValue::Str("req_a".to_owned()))],
            reject_unexpected_fields: true,
        },
        SymbolicExpected {
            sym_id: Some("req_b"),
            kind: NormalizedKind::Open,
            level: LEVEL_INFO_U8,
            name: Some("request"),
            match_key: Some(("req_id".to_owned(), TypedValue::Str("req_b".to_owned()))),
            parent_or_subject: ExpectedLink::None,
            follows_from: None,
            fields: vec![("req_id".to_owned(), TypedValue::Str("req_b".to_owned()))],
            reject_unexpected_fields: true,
        },
        SymbolicExpected {
            sym_id: None,
            kind: NormalizedKind::Record,
            level: LEVEL_INFO_U8,
            name: None,
            match_key: None,
            parent_or_subject: ExpectedLink::Span("req_b"),
            follows_from: Some("req_a"),
            fields: Vec::new(),
            reject_unexpected_fields: true,
        },
        SymbolicExpected {
            sym_id: None,
            kind: NormalizedKind::Record,
            level: LEVEL_INFO_U8,
            name: None,
            match_key: Some(("stage".to_owned(), TypedValue::Str("parsed".to_owned()))),
            parent_or_subject: ExpectedLink::Span("req_a"),
            follows_from: None,
            fields: vec![("stage".to_owned(), TypedValue::Str("parsed".to_owned()))],
            reject_unexpected_fields: true,
        },
        SymbolicExpected {
            sym_id: None,
            kind: NormalizedKind::Record,
            level: LEVEL_INFO_U8,
            name: None,
            match_key: Some(("stage".to_owned(), TypedValue::Str("routed".to_owned()))),
            parent_or_subject: ExpectedLink::Span("req_a"),
            follows_from: None,
            fields: vec![("stage".to_owned(), TypedValue::Str("routed".to_owned()))],
            reject_unexpected_fields: true,
        },
        SymbolicExpected {
            sym_id: None,
            kind: NormalizedKind::Event,
            level: LEVEL_ERROR_U8,
            name: None,
            match_key: None,
            parent_or_subject: ExpectedLink::Span("req_a"),
            follows_from: None,
            fields: vec![
                ("status".to_owned(), TypedValue::I64(-3)),
                (
                    "payload".to_owned(),
                    TypedValue::Str("a\u{0001}b".to_owned()),
                ),
            ],
            reject_unexpected_fields: true,
        },
        SymbolicExpected {
            sym_id: None,
            kind: NormalizedKind::Close,
            level: LEVEL_INFO_U8,
            name: None,
            match_key: None,
            parent_or_subject: ExpectedLink::Span("req_a"),
            follows_from: None,
            fields: Vec::new(),
            reject_unexpected_fields: true,
        },
        SymbolicExpected {
            sym_id: None,
            kind: NormalizedKind::Close,
            level: LEVEL_INFO_U8,
            name: None,
            match_key: None,
            parent_or_subject: ExpectedLink::Span("req_b"),
            follows_from: None,
            fields: Vec::new(),
            reject_unexpected_fields: true,
        },
    ]
}

pub fn req_c_expected_observations() -> Vec<SymbolicExpected> {
    vec![
        SymbolicExpected {
            sym_id: Some("req_c"),
            kind: NormalizedKind::Open,
            level: LEVEL_INFO_U8,
            name: Some("request"),
            match_key: Some(("req_id".to_owned(), TypedValue::Str("req_c".to_owned()))),
            parent_or_subject: ExpectedLink::None,
            follows_from: None,
            fields: vec![("req_id".to_owned(), TypedValue::Str("req_c".to_owned()))],
            reject_unexpected_fields: true,
        },
        SymbolicExpected {
            sym_id: None,
            kind: NormalizedKind::Event,
            level: LEVEL_INFO_U8,
            name: None,
            match_key: None,
            parent_or_subject: ExpectedLink::Span("req_c"),
            follows_from: None,
            fields: vec![
                ("status".to_owned(), TypedValue::U64(201)),
                ("route".to_owned(), TypedValue::Str("/epoch2".to_owned())),
                ("note".to_owned(), TypedValue::Str("resumed".to_owned())),
            ],
            reject_unexpected_fields: true,
        },
        SymbolicExpected {
            sym_id: None,
            kind: NormalizedKind::Close,
            level: LEVEL_INFO_U8,
            name: None,
            match_key: None,
            parent_or_subject: ExpectedLink::Span("req_c"),
            follows_from: None,
            fields: Vec::new(),
            reject_unexpected_fields: true,
        },
    ]
}

/// Strictly verify that every committed post-receipt burst observation decodes
/// cleanly with contiguous `burst_seq = 1, 2, 3, ...`, `route = "/burst"`, and
/// `delta = -(burst_seq as i64)` (zero jumps, zero duplicates).
pub fn verify_contiguous_burst_tail(burst_obs: &[NormalizedObservation]) -> bool {
    for (expected_seq, obs) in (1u64..).zip(burst_obs.iter()) {
        if obs.kind != NormalizedKind::Event || obs.related != 0 {
            return false;
        }
        if obs.field("route") != Some(&TypedValue::Str("/burst".to_owned())) {
            return false;
        }
        if obs.field("burst_seq") != Some(&TypedValue::U64(expected_seq)) {
            return false;
        }
        if obs.field("delta") != Some(&TypedValue::I64(-(expected_seq as i64))) {
            return false;
        }
    }
    true
}
