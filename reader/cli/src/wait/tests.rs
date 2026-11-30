use super::*;
use crate::{Command, CommandLine, Tail, run};
use clap::Parser;
use std::{
    collections::BTreeSet,
    fs::{self, File},
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::PathBuf,
    thread,
};
use tracing_lance::{Config, initialize, start};
use tracing_subscriber::prelude::*;
use uuid::Uuid;

struct Clock<F> {
    epoch: Instant,
    elapsed: Duration,
    sleeps: Vec<Duration>,
    wake: F,
}

impl<F: FnMut(Duration, Duration) -> Duration> Clock<F> {
    fn new(wake: F) -> Self {
        Self {
            epoch: Instant::now(),
            elapsed: Duration::ZERO,
            sleeps: Vec::new(),
            wake,
        }
    }
}

impl<F: FnMut(Duration, Duration) -> Duration> Timer for Clock<F> {
    fn now(&self) -> Instant {
        self.epoch + self.elapsed
    }

    fn sleep(&mut self, requested: Duration) {
        self.sleeps.push(requested);
        assert!(self.sleeps.len() < 400, "loop failed to reach its deadline or work");
        self.elapsed += (self.wake)(self.elapsed, requested);
    }
}

#[test]
fn unchanged_probes_and_early_wakes_cannot_defer_the_full_poll() {
    for (strict, full_ms, expected_probes) in [(false, 2000, 39), (true, 250, 4)] {
        let mut waiter = Waiter::new(Mode::Follow, WaitMode::Probe, strict);
        // Simulate repeated early returns from a wait (e.g. an interruption).
        let mut timer = Clock::new(|_, requested: Duration| requested.min(Duration::from_millis(13)));
        let mut probes = 0;
        waiter
            .idle(&mut timer, || {
                probes += 1;
                Ok(false)
            })
            .unwrap();
        assert_eq!(probes, expected_probes);
        assert_eq!(timer.elapsed, Duration::from_millis(full_ms));

        // A delayed wake crosses both timers: it must bypass the probe.
        let mut timer = Clock::new(|_, _| Duration::from_millis(full_ms + 1));
        waiter.idle(&mut timer, || panic!("probe ran past full deadline")).unwrap();
    }
}

fn source() -> (tempfile::TempDir, PathBuf, Uuid, Config) {
    let scratch = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../.test-agent/reader");
    fs::create_dir_all(&scratch).unwrap();
    let d = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in(scratch.canonicalize().unwrap())
        .unwrap();
    let root = d.path().join("root");
    let id = Uuid::new_v4();
    initialize(&root, id).unwrap();
    let mut cfg = Config::for_target_root("demo");
    cfg.wal_flush_interval = Duration::from_secs(3600);
    cfg.table_write_interval = cfg.wal_flush_interval;
    cfg.cleanup_interval = cfg.wal_flush_interval;
    cfg.table_write_bytes = None;
    (d, root, id, cfg)
}

fn tail(root: PathBuf, generation: Uuid, once: bool, wait: Option<WaitMode>, strict: bool) -> Tail {
    Tail {
        root,
        generation,
        since: None,
        after: None,
        once,
        wait,
        check_archive_predecessors: strict,
        no_reobserve_newer_head: false,
    }
}

#[test]
fn run_probes_final_seal_then_retries_gate_without_another_write() {
    let (_dir, root, id, cfg) = source();
    let (layer, ctrl) = start(&root, id, cfg).unwrap();
    tracing::subscriber::with_default(
        tracing_subscriber::registry().with(layer),
        || tracing::info!(target:"demo", message="only seal"),
    );
    let mut ctrl = Some(ctrl);
    let mut gate = None;
    let gate_path = root.join("read-gate");
    let saved_gate = root.join("saved-gate");
    let mut timer = Clock::new(|elapsed: Duration, delay: Duration| {
        match elapsed.as_millis() {
            // Past the first unchanged probe, publish the only seal. Keep the
            // endpoint validation contended through ten retry intervals.
            50 => {
                assert_eq!(ctrl.take().unwrap().shutdown().unwrap().wal_ordinal, 1);
                let file = File::open(&gate_path).unwrap();
                file.lock().unwrap();
                gate = Some(file);
            }
            605 => drop(gate.take().unwrap()),
            855 => {
                // First idle wait after draining. End via an otherwise
                // silent binding loss, not EOF or an extra source append.
                fs::rename(&gate_path, &saved_gate).unwrap();
            }
            _ => (),
        }
        delay
    });
    let mut frames = Vec::new();
    assert_eq!(
        run(tail(root.clone(), id, false, Some(WaitMode::Probe), false), &mut frames, &mut timer),
        Err("root_binding".into())
    );
    assert_eq!(timer.sleeps, [50, 50, 1, 2, 4, 8, 16, 32, 64, 128, 250, 250, 50].map(Duration::from_millis));
    fs::rename(saved_gate, gate_path).unwrap();

    let mut reference = Vec::new();
    run(
        tail(root, id, true, None, false),
        &mut reference,
        &mut Clock::new(|_, _| panic!("waited while draining")),
    )
    .unwrap();
    assert!(!reference.is_empty());
    assert_eq!(frames, reference);
}

#[test]
fn run_checks_unhinted_damage_at_the_policy_deadline() {
    for (wait, strict, full_ms, tick_count) in [
        (None, false, 250, 1),
        (Some(WaitMode::Probe), false, 2000, 40),
        (Some(WaitMode::Probe), true, 250, 5),
    ] {
        let (_dir, root, id, cfg) = source();
        let (layer, ctrl) = start(&root, id, cfg).unwrap();
        tracing::subscriber::with_default(
            tracing_subscriber::registry().with(layer),
            || tracing::info!(target:"demo", message="stopped tip"),
        );
        assert_eq!(ctrl.shutdown().unwrap().wal_ordinal, 1);
        let seal = root.join("segment-0000000000000001/seal");

        let gate = File::open(root.join("read-gate")).unwrap();
        gate.lock().unwrap();
        let mut timer = Clock::new(|_, delay| delay);
        assert_eq!(
            run(tail(root.clone(), id, true, None, strict), Vec::new(), &mut timer),
            Err("source_busy".into())
        );
        assert_eq!(timer.sleeps, [Duration::from_millis(250); 7]);
        drop(gate);

        let mut timer = Clock::new(|elapsed: Duration, delay| {
            if elapsed.is_zero() {
                // No hint: the head, floor and source bindings are unchanged.
                fs::remove_file(&seal).unwrap();
            }
            delay
        });
        let mut frames = Vec::new();
        assert_eq!(
            run(tail(root.clone(), id, false, wait, strict), &mut frames, &mut timer),
            Err("invalid_wal".into())
        );
        assert_eq!(timer.elapsed, Duration::from_millis(full_ms));
        assert_eq!(timer.sleeps.len(), tick_count);
        let frame: serde_json::Value = serde_json::from_slice(&frames).unwrap();
        assert_eq!(frame["ordinal"], 1);
        assert_eq!(frame["generation"], id.to_string());
    }
}

#[test]
fn strict_probe_flag_checks_archive_predecessor_at_watchdog() {
    let (dir, root, id, mut cfg) = source();
    cfg.table_write_bytes = Some(1);
    let archive = root.join("events.lance");
    let versions = || {
        fs::read_dir(archive.join("_versions"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect::<BTreeSet<_>>()
    };
    let genesis = versions();
    let (layer, control) = start(&root, id, cfg).unwrap();
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(layer));
    let commit = |ordinal| {
        tracing::dispatcher::with_default(&dispatch, || tracing::info!(target: "demo", ordinal));
        assert_eq!(control.flush_wal().unwrap(), ordinal);
        let deadline = Instant::now() + Duration::from_secs(30);
        while control.progress().table_ordinal < ordinal {
            assert!(Instant::now() < deadline, "archive did not reach the requested ordinal");
            thread::sleep(Duration::from_millis(10));
        }
    };
    commit(1);
    let first = versions();
    commit(2);
    assert_eq!(control.shutdown().unwrap().retired_segment, 0);

    // Drop just the predecessor's manifest, not the current or floor version.
    // Discover its path from the real first append rather than encoding Lance's
    // version naming or duplicating capture's malformed-transaction fixture.
    let added: Vec<_> = first.difference(&genesis).collect();
    let [predecessor] = added.as_slice() else {
        panic!("expected one added version")
    };
    let saved = dir.path().join("saved-version");
    let head = fs::read(root.join("head")).unwrap();
    let floor = fs::read(root.join("floor")).unwrap();
    let archive_id = || {
        let m = fs::symlink_metadata(&archive).unwrap();
        (m.dev(), m.ino())
    };
    let original_archive_id = archive_id();
    let gate = root.join("read-gate");
    let saved_gate = dir.path().join("saved-gate");
    let resume = format!("tl1:{id}:2");
    let generation = id.to_string();
    for (strict, stop_ms, error) in [(true, 250, "invalid_archive"), (false, 2050, "root_binding")] {
        let args = [
            "tracing-lance",
            "tail",
            "--root",
            root.to_str().unwrap(),
            "--generation",
            &generation,
            "--after",
            &resume,
            "--wait=probe",
        ];
        let flags = strict.then_some("--check-archive-predecessors");
        let Command::Tail(tail) = CommandLine::try_parse_from(args.into_iter().chain(flags)).unwrap().command;
        let mut timer = Clock::new(|elapsed: Duration, delay| {
            if elapsed.is_zero() {
                // The first sleep follows a successful AtTip on the intact archive.
                fs::rename(predecessor, &saved).unwrap();
                assert_eq!(fs::read(root.join("head")).unwrap(), head);
                assert_eq!(fs::read(root.join("floor")).unwrap(), floor);
                assert_eq!(archive_id(), original_archive_id);
            } else if elapsed == Duration::from_secs(2) && !strict {
                // The ordinary full refresh accepted the same archive. Stop
                // the follow loop by removing the gate before its next probe.
                fs::rename(&gate, &saved_gate).unwrap();
            }
            delay
        });
        let mut frames = Vec::new();
        assert_eq!(run(tail, &mut frames, &mut timer), Err(error.into()));
        assert!(frames.is_empty());
        assert_eq!(timer.elapsed, Duration::from_millis(stop_ms));
        assert_eq!(timer.sleeps, vec![Duration::from_millis(50); (stop_ms / 50) as usize]);
        fs::rename(&saved, predecessor).unwrap();
        if !strict {
            fs::rename(&saved_gate, &gate).unwrap();
        }
    }
}
