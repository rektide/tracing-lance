#![deny(unsafe_code)]

use predecessor_free_and_flight_recorder::shm::{
    ShmConfig, ShmProducer, ShmReader, send_sigkill,
};
use std::{
    collections::BTreeMap,
    fs,
    os::unix::process::ExitStatusExt,
    path::PathBuf,
    process::Command,
    thread,
    time::{Duration, Instant},
};

fn unique_shm_path(tag: &str) -> PathBuf {
    let pid = std::process::id();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("rw-shm-{tag}-{pid}-{nanos}.bin"))
}

struct TempFileGuard(PathBuf);
impl Drop for TempFileGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

#[test]
fn sigkill_mid_burst_single_emitter_recovers_100_percent_contiguous_prefix() {
    let path = unique_shm_path("single");
    let _cleanup = TempFileGuard(path.clone());

    let cfg = ShmConfig {
        ring_slot_count: 262_144, // 16 MiB ring — zero wrap during burst
        max_sites: 64,
        sym_arena_bytes: 16 * 1024,
    };
    let _init = ShmProducer::create_file(&path, cfg).expect("create shm file");
    let mut reader = ShmReader::open_file(&path).expect("open shm reader");

    let bin = env!("CARGO_BIN_EXE_shm-emitter");
    let mut child = Command::new(bin)
        .arg(&path)
        .arg("1") // 1 emitter thread
        .arg("200000") // plenty of runway so SIGKILL hits mid-burst
        .arg("256") // yield every 256 events so parent observes cleanly mid-burst
        .spawn()
        .expect("spawn shm-emitter");

    let deadline = Instant::now() + Duration::from_secs(10);
    while reader.live_committed_hint() < 15_000 {
        assert!(
            Instant::now() < deadline,
            "child failed to commit 15,000 events in time (committed={})",
            reader.live_committed_hint()
        );
        thread::sleep(Duration::from_micros(200));
    }

    // Deliver real OS SIGKILL mid-burst!
    send_sigkill(child.id()).expect("send SIGKILL");
    let status = child.wait().expect("waitpid child");
    assert_eq!(
        status.signal(),
        Some(libc::SIGKILL),
        "child must have been terminated by SIGKILL (status={status:?})"
    );

    // Recover 100% of committed events from MAP_SHARED after child death.
    let mut recovered = Vec::new();
    let report = reader.drain_after_crash(&mut recovered);

    eprintln!(
        "[SIGKILL 1T] observed_write_seq={} recovered={} mid_write_crashed={} uncommitted={} corrupt_cksum={}",
        report.observed_write_seq,
        report.drained_events,
        report.mid_write_crashed_slots,
        report.uncommitted_slots,
        report.corrupted_checksums,
    );

    assert!(
        recovered.len() >= 15_000,
        "expected >= 15,000 recovered events, got {}",
        recovered.len()
    );
    assert_eq!(report.overwritten_before_read, 0);
    assert_eq!(report.corrupted_checksums, 0);
    assert_eq!(report.corrupted_site_ids, 0);
    assert_eq!(report.torn_reads, 0);

    // Verify symbols survived in the append-only SymbolSegment (zero raw pointers).
    let s0 = reader.read_site(0).unwrap().expect("site 0 present");
    let s1 = reader.read_site(1).unwrap().expect("site 1 present");
    assert_eq!(s0.target, "child::emitter");
    assert_eq!(s0.name, "work_step");
    assert_eq!(s0.fields, vec!["seq", "tag"]);
    assert_eq!(s1.name, "fault_signal");
    assert_eq!(s1.level, 4);

    // Verify exact gap-free contiguous prefix 0..N with matching payloads.
    for (expected_seq, ev) in recovered.iter().enumerate() {
        assert_eq!(ev.emitter_id(), 1);
        assert_eq!(ev.emitter_seq(), expected_seq as u64);
        assert_eq!(ev.v0, expected_seq as u64);
        assert_eq!(ev.v1, 10_000 + ((expected_seq as u64) & 0xFFF));
    }
}

#[test]
fn sigkill_mid_burst_4_threads_recovers_exact_per_emitter_prefixes() {
    let path = unique_shm_path("mt4");
    let _cleanup = TempFileGuard(path.clone());

    let cfg = ShmConfig {
        ring_slot_count: 524_288, // 32 MiB ring
        max_sites: 64,
        sym_arena_bytes: 16 * 1024,
    };
    let _init = ShmProducer::create_file(&path, cfg).expect("create shm file");
    let mut reader = ShmReader::open_file(&path).expect("open shm reader");

    let bin = env!("CARGO_BIN_EXE_shm-emitter");
    let mut child = Command::new(bin)
        .arg(&path)
        .arg("4") // 4 concurrent emitter threads
        .arg("100000") // 4 * 100k = 400k < 524,288 (zero wrap-around)
        .arg("256")
        .spawn()
        .expect("spawn 4-thread shm-emitter");

    let deadline = Instant::now() + Duration::from_secs(10);
    while reader.live_committed_hint() < 20_000 {
        assert!(
            Instant::now() < deadline,
            "4T child failed to commit 20,000 events in time (committed={})",
            reader.live_committed_hint()
        );
        thread::sleep(Duration::from_micros(200));
    }

    send_sigkill(child.id()).expect("send SIGKILL");
    let status = child.wait().expect("waitpid 4T child");
    assert_eq!(status.signal(), Some(libc::SIGKILL));

    let mut recovered = Vec::new();
    let report = reader.drain_after_crash(&mut recovered);

    eprintln!(
        "[SIGKILL 4T] observed_write_seq={} recovered={} mid_write_crashed={} uncommitted={} corrupt_cksum={}",
        report.observed_write_seq,
        report.drained_events,
        report.mid_write_crashed_slots,
        report.uncommitted_slots,
        report.corrupted_checksums,
    );

    assert!(recovered.len() >= 20_000);
    assert_eq!(report.overwritten_before_read, 0);
    assert_eq!(report.corrupted_checksums, 0);
    assert_eq!(report.corrupted_site_ids, 0);

    // Group by emitter_id and prove every emitter thread's committed events form
    // an exact gap-free contiguous prefix `0..N_t` up to its exact crash point!
    let mut per_emitter: BTreeMap<u16, Vec<u64>> = BTreeMap::new();
    for ev in &recovered {
        assert!(
            (1..=4).contains(&ev.emitter_id()),
            "unexpected emitter_id {}",
            ev.emitter_id()
        );
        assert_eq!(ev.v0, ev.emitter_seq());
        assert_eq!(
            ev.v1,
            u64::from(ev.emitter_id()) * 10_000 + (ev.emitter_seq() & 0xFFF)
        );
        per_emitter
            .entry(ev.emitter_id())
            .or_default()
            .push(ev.emitter_seq());
    }

    assert!(!per_emitter.is_empty());
    for (eid, mut seqs) in per_emitter {
        seqs.sort_unstable();
        for (idx, &seq) in seqs.iter().enumerate() {
            assert_eq!(
                seq, idx as u64,
                "emitter {eid} had gap/duplicate at index {idx} (got seq {seq})"
            );
        }
    }
}
