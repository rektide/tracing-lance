//! Real OS multi-process `SIGKILL` integration tests proving:
//! 1. 16-thread `host_app` emitting unmodified `tracing::info_span!` + `tracing::info!`
//!    over `RseqCpu` in ONE single `MAP_SHARED` 16-arena file + live `sidecar` process:
//!    survives real `SIGKILL` mid-burst and recovers **100% of committed events**
//!    into typed Arrow `RecordBatch`es with exact `committed + uncommitted_mid_kill == total_head`.
//! 2. 256-thread parked host (240 parked threads + 16 active `tracing` threads) inside
//!    the **exact same fixed $P$-arena `MAP_SHARED` file** ($O(\text{CPUs})$ SHM, never
//!    256 `memfd`s!), killed mid-burst by `SIGKILL`: all 240 parked-thread events AND
//!    all committed active events recover cleanly into Arrow `RecordBatch`es!

#![deny(unsafe_code)]

use rseq_shm_sidecar::{
    ShmArenaProducer, ShmConfig, ShmSidecarReader, kill_sigkill, num_possible_cpus,
};
use std::{
    collections::HashMap,
    fs,
    os::unix::process::ExitStatusExt,
    path::PathBuf,
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

fn scratch_shm_path(tag: &str) -> PathBuf {
    // Store scratch SHM files inside workspace `.test-agent/rseq-shm-sidecar/` (never /tmp/opencode).
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join(".test-agent")
        .join("rseq-shm-sidecar");
    fs::create_dir_all(&root).expect("create .test-agent/rseq-shm-sidecar");
    let pid = std::process::id();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    root.join(format!("sigkill-{tag}-{pid}-{nanos}.shm"))
}

struct TempShmGuard(PathBuf);
impl Drop for TempShmGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

fn parse_kv_line(output: &str, prefix: &str) -> HashMap<String, String> {
    let line = output
        .lines()
        .find(|l| l.starts_with(prefix))
        .unwrap_or_else(|| panic!("missing '{prefix}' in output:\n{output}"));
    let mut map = HashMap::new();
    for tok in line.split_whitespace().skip(1) {
        if let Some((k, v)) = tok.split_once('=') {
            map.insert(k.to_owned(), v.to_owned());
        }
    }
    map
}

fn get_u64(map: &HashMap<String, String>, key: &str) -> u64 {
    map.get(key)
        .unwrap_or_else(|| panic!("missing key '{key}' in {map:?}"))
        .parse()
        .unwrap_or_else(|e| panic!("invalid u64 for '{key}': {e}"))
}

#[test]
fn sigkill_16_thread_tracing_host_recovers_all_committed_into_arrow() {
    let path = scratch_shm_path("16t-tracing");
    let _guard = TempShmGuard(path.clone());

    let p_cpus = num_possible_cpus();
    let cfg = ShmConfig {
        num_cpus: p_cpus,
        slots_per_cpu: 4096,
        spill_bytes_per_cpu: 256 * 1024,
        sym_max_sites: 256,
        sym_arena_capacity: 64 * 1024,
    };
    let layout = ShmArenaProducer::init_file(&path, cfg).expect("init single MAP_SHARED file");
    let monitor = ShmSidecarReader::open_file(&path).expect("open monitor");

    let sidecar_bin = env!("CARGO_BIN_EXE_sidecar");
    let host_bin = env!("CARGO_BIN_EXE_host_app");

    // 1. Start independent live Arrow sidecar OS process.
    let sidecar = Command::new(sidecar_bin)
        .arg(&path)
        .arg("--batch-size")
        .arg("2048")
        .arg("--poll-us")
        .arg("20")
        .arg("--verify-batches")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn sidecar");

    // 2. Start independent 16-thread host_app running unmodified tracing macros over RseqCpu.
    let mut host = Command::new(host_bin)
        .arg(&path)
        .arg("--mode")
        .arg("rseq")
        .arg("--frontend")
        .arg("subscriber")
        .arg("--threads")
        .arg("16")
        .arg("--events-per-thread")
        .arg("0") // continuous burst until SIGKILL!
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn host_app");

    // 3. Wait until >50,000 events are committed & drained live by the sidecar!
    let deadline = Instant::now() + Duration::from_secs(15);
    while monitor.total_tail_seq() < 50_000 {
        assert!(
            Instant::now() < deadline,
            "host+sidecar failed to commit >50k live events in time (head={}, tail={})",
            monitor.total_head_seq(),
            monitor.total_tail_seq(),
        );
        thread::sleep(Duration::from_millis(1));
    }

    // 4. Send real OS SIGKILL to host_app mid-burst!
    kill_sigkill(host.id()).expect("send SIGKILL to host_app");
    let host_status = host.wait().expect("waitpid host_app");
    assert_eq!(
        host_status.signal(),
        Some(libc::SIGKILL),
        "host_app must be terminated by SIGKILL, got {host_status:?}"
    );

    // 5. Wait for sidecar to detect host death, complete crash-drain, and flush Arrow batches.
    let sidecar_out = sidecar.wait_with_output().expect("wait sidecar");
    assert!(
        sidecar_out.status.success(),
        "sidecar exited with error {:?}: stderr={}",
        sidecar_out.status,
        String::from_utf8_lossy(&sidecar_out.stderr)
    );
    let stdout = String::from_utf8_lossy(&sidecar_out.stdout);
    eprintln!("[SIGKILL 16T] SHM={:.2} MiB ({} arenas) | {}", layout.total_size as f64 / (1024.0 * 1024.0), p_cpus, stdout.trim());

    let kv = parse_kv_line(&stdout, "SIDECAR_SUMMARY");
    let final_head = monitor.total_head_seq();
    let final_tail = monitor.total_tail_seq();

    assert_eq!(kv.get("host_crashed").map(String::as_str), Some("true"));
    assert_eq!(get_u64(&kv, "num_cpus"), p_cpus as u64);

    let committed = get_u64(&kv, "committed_rows");
    let arrow_rows = get_u64(&kv, "arrow_rows");
    let arrow_batches = get_u64(&kv, "arrow_batches");
    let resolved_sites = get_u64(&kv, "resolved_sites");
    let uncommitted_mid_kill = get_u64(&kv, "uncommitted_mid_kill");

    assert!(committed >= 50_000, "committed={committed} < 50_000");
    assert_eq!(arrow_rows, committed, "every committed row must land in Arrow");
    assert!(arrow_batches >= 1, "expected >= 1 Arrow RecordBatch");
    assert!(resolved_sites >= 2, "expected >= 2 tracing callsites resolved");
    assert_eq!(get_u64(&kv, "checksum_errors"), 0);
    assert_eq!(get_u64(&kv, "site_errors"), 0);
    assert_eq!(get_u64(&kv, "torn_reads"), 0);
    assert_eq!(get_u64(&kv, "corrupt_bounds"), 0);
    assert!(get_u64(&kv, "http_rows") > 0, "expected verified /api/v1/* route strings");
    assert!(get_u64(&kv, "status_ok") > 0);
    assert!(get_u64(&kv, "status_err") > 0);

    // Mathematical proof: 100% of reserved slots across all P arenas accounted for!
    assert_eq!(
        final_tail, final_head,
        "sidecar must drain every arena up to exact crash head"
    );
    assert_eq!(
        committed + uncommitted_mid_kill,
        final_head,
        "committed ({committed}) + uncommitted_mid_kill ({uncommitted_mid_kill}) != final_head ({final_head})"
    );
}

#[test]
fn sigkill_256_thread_parked_host_fixed_p_arenas() {
    let path = scratch_shm_path("256t-parked");
    let _guard = TempShmGuard(path.clone());

    let p_cpus = num_possible_cpus();
    let cfg = ShmConfig {
        num_cpus: p_cpus,
        slots_per_cpu: 4096,
        spill_bytes_per_cpu: 256 * 1024,
        sym_max_sites: 256,
        sym_arena_capacity: 64 * 1024,
    };
    let layout = ShmArenaProducer::init_file(&path, cfg).expect("init single MAP_SHARED file");
    let monitor = ShmSidecarReader::open_file(&path).expect("open monitor");

    let sidecar_bin = env!("CARGO_BIN_EXE_sidecar");
    let host_bin = env!("CARGO_BIN_EXE_host_app");

    let sidecar = Command::new(sidecar_bin)
        .arg(&path)
        .arg("--batch-size")
        .arg("2048")
        .arg("--poll-us")
        .arg("20")
        .arg("--verify-batches")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn sidecar");

    // 240 parked threads + 16 active tracing threads = 256 threads in ONE fixed P-arena SHM file!
    let mut host = Command::new(host_bin)
        .arg(&path)
        .arg("--mode")
        .arg("rseq")
        .arg("--frontend")
        .arg("subscriber")
        .arg("--parked")
        .arg("240")
        .arg("--threads")
        .arg("16")
        .arg("--events-per-thread")
        .arg("0")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn 256T host_app");

    // Wait until all 240 parked events + >50,000 active events are drained live.
    let deadline = Instant::now() + Duration::from_secs(15);
    while monitor.total_tail_seq() < 50_240 {
        assert!(
            Instant::now() < deadline,
            "256T host+sidecar failed to commit >50,240 live events (head={}, tail={})",
            monitor.total_head_seq(),
            monitor.total_tail_seq(),
        );
        thread::sleep(Duration::from_millis(1));
    }

    kill_sigkill(host.id()).expect("send SIGKILL to 256T host_app");
    let host_status = host.wait().expect("waitpid 256T host_app");
    assert_eq!(host_status.signal(), Some(libc::SIGKILL));

    let sidecar_out = sidecar.wait_with_output().expect("wait sidecar");
    assert!(
        sidecar_out.status.success(),
        "sidecar failed {:?}: {}",
        sidecar_out.status,
        String::from_utf8_lossy(&sidecar_out.stderr)
    );
    let stdout = String::from_utf8_lossy(&sidecar_out.stdout);
    eprintln!(
        "[SIGKILL 256T parked] SHM={:.2} MiB (strictly {} arenas, 1 file) | {}",
        layout.total_size as f64 / (1024.0 * 1024.0),
        p_cpus,
        stdout.trim()
    );

    let kv = parse_kv_line(&stdout, "SIDECAR_SUMMARY");
    let final_head = monitor.total_head_seq();
    let final_tail = monitor.total_tail_seq();

    assert_eq!(kv.get("host_crashed").map(String::as_str), Some("true"));
    assert_eq!(get_u64(&kv, "num_cpus"), p_cpus as u64);

    let committed = get_u64(&kv, "committed_rows");
    let arrow_rows = get_u64(&kv, "arrow_rows");
    let parked_rows = get_u64(&kv, "parked_rows");
    let uncommitted_mid_kill = get_u64(&kv, "uncommitted_mid_kill");

    assert_eq!(
        parked_rows, 240,
        "ALL 240 parked-thread tracing events must survive SIGKILL and land in Arrow!"
    );
    assert!(committed >= 50_240);
    assert_eq!(arrow_rows, committed);
    assert_eq!(get_u64(&kv, "checksum_errors"), 0);
    assert_eq!(get_u64(&kv, "site_errors"), 0);
    assert_eq!(get_u64(&kv, "torn_reads"), 0);
    assert_eq!(get_u64(&kv, "corrupt_bounds"), 0);
    assert_eq!(final_tail, final_head);
    assert_eq!(committed + uncommitted_mid_kill, final_head);
}
