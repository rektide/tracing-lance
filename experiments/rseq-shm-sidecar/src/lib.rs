//! Wave 2 Experiment 3: Fused Linux `rseq(2)` Per-CPU Arenas + Single-Region
//! `MAP_SHARED` Crash-Surviving Arrow Sidecar + Affixed `tracing` Front-Ends.
//!
//! # Architecture
//! - **Isolated `unsafe` boundary**: `#![deny(unsafe_code)]` at crate root; all
//!   `mmap`/`munmap`/`memfd_create`/atomic-volatile raw pointers, x86_64 Linux
//!   `rseq(2)` `global_asm!`, and `SIGKILL` live strictly in `#[allow(unsafe_code)] mod shm_sys`.
//! - **Single-Region $P$-CPU `MAP_SHARED`**: Strictly $P$ per-CPU arenas (never
//!   $O(\text{threads})$ `memfd`s!) + offset-addressed `ShmSymbolTable` (zero
//!   raw pointers) + per-CPU circular byte-spill rings coupled atomically inside
//!   the single `rseq` committing store.
//! - **Affixed `tracing` Front-Ends**: Both [`ShmTracingSubscriber`] (zero-`Registry`)
//!   and [`ShmTracingLayer`] (`Registry`-composable) emit unmodified
//!   `tracing::info_span!` / `tracing::info!` directly into the single `MAP_SHARED`
//!   region while an out-of-process Arrow sidecar live-tails into typed Arrow
//!   `RecordBatch`es and survives real `SIGKILL`.

#![deny(unsafe_code)]

#[allow(unsafe_code)]
pub mod shm_sys;

pub mod arrow_sink;
pub mod layout;
pub mod ring;
pub mod tracing_frontend;

pub use arrow_sink::SidecarArrowSink;
pub use layout::{ShmConfig, ShmError, ShmLayout};
pub use ring::{
    ArenaMode, DecodedShmEvent, DeliveryPolicy, DrainReport, ProducerStats, ShmArenaProducer,
    ShmEmitInput, ShmSidecarReader, ShmSiteMeta,
};
pub use shm_sys::{RseqProbe, is_pid_alive, kill_sigkill, num_possible_cpus, rseq_probe};
pub use tracing_frontend::{ShmTracingLayer, ShmTracingSubscriber, SiteCache, reset_thread_state};

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{
        Array, BooleanArray, DictionaryArray, RecordBatch, StringArray, UInt8Array, UInt64Array,
        types::UInt16Type,
    };
    use std::sync::Arc;
    use trace_event::{InstantClock, Kind, ScalarTag, SpillTag, push_spill_field};
    use tracing_subscriber::layer::SubscriberExt;

    fn dict_str_at(batch: &RecordBatch, col_name: &str, row: usize) -> Option<String> {
        let col = batch.column_by_name(col_name)?;
        let dict = col.as_any().downcast_ref::<DictionaryArray<UInt16Type>>()?;
        if dict.is_null(row) {
            return None;
        }
        let key = dict.keys().value(row) as usize;
        let vals = dict.values().as_any().downcast_ref::<StringArray>()?;
        Some(vals.value(key).to_owned())
    }

    #[test]
    fn memfd_rseq_per_cpu_roundtrip_and_symbols() {
        let probe = rseq_probe();
        assert!(probe.active, "Linux rseq(2) must be active: {probe:?}");

        for mode in [ArenaMode::RseqCpu, ArenaMode::AtomicCpu] {
            let cfg = ShmConfig {
                num_cpus: num_possible_cpus(),
                slots_per_cpu: 1024,
                spill_bytes_per_cpu: 64 * 1024,
                sym_max_sites: 64,
                sym_arena_capacity: 16 * 1024,
            };
            let producer = ShmArenaProducer::create_memfd("rseq_shm_test", cfg, mode)
                .expect("create memfd producer");
            let fd = producer.raw_fd().expect("memfd exposes raw fd");
            let mut reader = ShmSidecarReader::from_borrowed_fd(fd).expect("attach reader");

            let site0 = producer
                .register_site(
                    2,
                    "svc::http",
                    "request_done",
                    "src/http.rs",
                    42,
                    &["status", "ok", "route", "seq"],
                )
                .expect("register site0");
            let site1 = producer
                .register_site(
                    4,
                    "svc::db",
                    "query_err",
                    "src/db.rs",
                    99,
                    &["status", "route"],
                )
                .expect("register site1");
            assert_eq!(site0, 0);
            assert_eq!(site1, 1);

            let count = 200u64;
            let mut spill = Vec::new();
            for i in 0..count {
                spill.clear();
                let route = if i % 2 == 0 { "/orders" } else { "/health" };
                assert!(push_spill_field(
                    &mut spill,
                    2,
                    SpillTag::Utf8,
                    route.as_bytes()
                ));
                assert!(push_spill_field(
                    &mut spill,
                    3,
                    SpillTag::U64,
                    &i.to_le_bytes()
                ));
                let ev = ShmEmitInput {
                    timestamp: 10_000 + i,
                    stamp: (1u64 << 48) | (i + 1),
                    related: 0,
                    v0: 200 + (i % 5),
                    v1: u64::from(i % 2 == 0),
                    site_id: site0,
                    kind: Kind::Event as u8,
                    level: 2,
                    tag0: ScalarTag::U64 as u8,
                    tag1: ScalarTag::Bool as u8,
                    idx0: 0,
                    idx1: 1,
                    count: 2,
                };
                producer.emit_blocking(&ev, &spill);
            }

            // Also emit 10 events on site1
            for i in 0..10u64 {
                spill.clear();
                assert!(push_spill_field(
                    &mut spill,
                    1,
                    SpillTag::Utf8,
                    b"/db/timeout"
                ));
                let ev = ShmEmitInput {
                    timestamp: 20_000 + i,
                    stamp: (2u64 << 48) | (i + 1),
                    related: 0,
                    v0: 503,
                    v1: 0,
                    site_id: site1,
                    kind: Kind::Event as u8,
                    level: 4,
                    tag0: ScalarTag::U64 as u8,
                    tag1: ScalarTag::Empty as u8,
                    idx0: 0,
                    idx1: 0,
                    count: 1,
                };
                producer.emit_blocking(&ev, &spill);
            }

            let mut batches = Vec::new();
            let mut sink = SidecarArrowSink::new(64, |b| batches.push(b));
            let report = reader.drain_live(1024, |ev, sp, meta| {
                sink.push_event(ev, sp, meta);
            });
            sink.flush();

            assert_eq!(report.committed_rows, 210);
            assert_eq!(report.checksum_errors, 0);
            assert_eq!(report.site_errors, 0);
            assert_eq!(report.torn_reads, 0);
            assert_eq!(sink.total_rows(), 210);
            assert_eq!(reader.resolved_site_count(), 2);

            let meta0 = reader.cached_site(0).expect("site 0 cached");
            assert_eq!(meta0.target, "svc::http");
            assert_eq!(meta0.name, "request_done");
            assert_eq!(meta0.file, "src/http.rs");
            assert_eq!(meta0.line, 42);
            assert_eq!(meta0.field_names, vec!["status", "ok", "route", "seq"]);

            let mut seen_orders = 0u64;
            let mut seen_health = 0u64;
            let mut seen_db_err = 0u64;
            for b in &batches {
                let status_col = b
                    .column_by_name("status")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap();
                let ok_col = b
                    .column_by_name("ok")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .unwrap();
                for r in 0..b.num_rows() {
                    let route = dict_str_at(b, "route", r).unwrap();
                    let name = dict_str_at(b, "name", r).unwrap();
                    if name == "request_done" {
                        if route == "/orders" {
                            assert!(ok_col.value(r));
                            seen_orders += 1;
                        } else {
                            assert_eq!(route, "/health");
                            assert!(!ok_col.value(r));
                            seen_health += 1;
                        }
                        assert!((200..205).contains(&status_col.value(r)));
                    } else {
                        assert_eq!(name, "query_err");
                        assert_eq!(route, "/db/timeout");
                        assert_eq!(status_col.value(r), 503);
                        seen_db_err += 1;
                    }
                }
            }
            assert_eq!(seen_orders, 100);
            assert_eq!(seen_health, 100);
            assert_eq!(seen_db_err, 10);
        }
    }

    fn verify_tracing_batches(batches: &[RecordBatch], label: &str) {
        let mut outer_open_stamp = None;
        let mut inner_open_stamp = None;
        let mut inner_open_parent = None;
        let mut event_parent = None;
        let mut event_status = None;
        let mut event_ok = None;
        let mut event_route = None;
        let mut event_extra = None;
        let mut total_rows = 0usize;

        for b in batches {
            total_rows += b.num_rows();
            let stamp_col = b
                .column_by_name("stamp")
                .unwrap()
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            let rel_col = b
                .column_by_name("related")
                .unwrap()
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            let kind_col = b
                .column_by_name("kind")
                .unwrap()
                .as_any()
                .downcast_ref::<UInt8Array>()
                .unwrap();
            let status_col = b
                .column_by_name("status")
                .unwrap()
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            let ok_col = b
                .column_by_name("ok")
                .unwrap()
                .as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap();
            let extra_col = b
                .column_by_name("extra")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();

            for r in 0..b.num_rows() {
                let name = dict_str_at(b, "name", r).unwrap();
                let kind = kind_col.value(r);
                if name == "outer_http" && kind == Kind::Open as u8 {
                    outer_open_stamp = Some(stamp_col.value(r));
                    assert_eq!(rel_col.value(r), 0, "{label}: outer span must be root");
                    assert_eq!(
                        dict_str_at(b, "route", r).as_deref(),
                        Some("/api/v2/checkout"),
                        "{label}: outer span route mismatch"
                    );
                } else if name == "inner_db" && kind == Kind::Open as u8 {
                    inner_open_stamp = Some(stamp_col.value(r));
                    inner_open_parent = Some(rel_col.value(r));
                } else if kind == Kind::Event as u8 {
                    event_parent = Some(rel_col.value(r));
                    if !status_col.is_null(r) {
                        event_status = Some(status_col.value(r));
                    }
                    if !ok_col.is_null(r) {
                        event_ok = Some(ok_col.value(r));
                    }
                    event_route = dict_str_at(b, "route", r);
                    if !extra_col.is_null(r) {
                        event_extra = Some(extra_col.value(r).to_owned());
                    }
                }
            }
        }

        // outer: Open + Enter + Exit + Close (4)
        // inner: Open + Enter + Exit + Close (4)
        // event: Event (1)
        // total = 9
        assert_eq!(total_rows, 9, "{label}: expected 9 tracing lifecycle+event rows");
        let outer = outer_open_stamp.expect("outer_http Open row");
        let inner = inner_open_stamp.expect("inner_db Open row");
        assert_eq!(inner_open_parent, Some(outer), "{label}: inner parent != outer");
        assert_eq!(event_parent, Some(inner), "{label}: event parent != inner");
        assert_eq!(event_status, Some(200), "{label}: event status");
        assert_eq!(event_ok, Some(true), "{label}: event ok");
        assert_eq!(
            event_route.as_deref(),
            Some("/api/v2/checkout"),
            "{label}: event route"
        );
        let extra = event_extra.expect("extra column with req_id");
        assert!(
            extra.contains("req_id=4242"),
            "{label}: extra missing req_id=4242: {extra}"
        );
    }

    #[test]
    fn tracing_subscriber_and_layer_shm_arrow_fidelity() {
        let cfg = ShmConfig {
            num_cpus: num_possible_cpus(),
            slots_per_cpu: 512,
            spill_bytes_per_cpu: 64 * 1024,
            sym_max_sites: 128,
            sym_arena_capacity: 32 * 1024,
        };

        // 1. ShmTracingSubscriber (zero-Registry)
        {
            reset_thread_state();
            let prod = Arc::new(
                ShmArenaProducer::create_memfd("shm_sub_test", cfg, ArenaMode::RseqCpu)
                    .expect("create memfd"),
            );
            let mut reader =
                ShmSidecarReader::from_borrowed_fd(prod.raw_fd().unwrap()).expect("attach reader");
            let sub = ShmTracingSubscriber::new(
                prod.clone(),
                InstantClock::new(),
                DeliveryPolicy::Authoritative,
                true,
            );
            tracing::subscriber::with_default(sub, || {
                let outer = tracing::info_span!(
                    "outer_http",
                    route = "/api/v2/checkout",
                    status = 200u64
                );
                let _g1 = outer.enter();
                let inner = tracing::info_span!("inner_db", table = "orders");
                let _g2 = inner.enter();
                tracing::info!(
                    status = 200,
                    ok = true,
                    route = "/api/v2/checkout",
                    req_id = 4242u64,
                    "checkout complete"
                );
            });

            let mut batches = Vec::new();
            let mut sink = SidecarArrowSink::new(128, |b| batches.push(b));
            let report = reader.drain_live(512, |ev, sp, meta| sink.push_event(ev, sp, meta));
            sink.flush();
            assert_eq!(report.checksum_errors, 0);
            assert_eq!(report.site_errors, 0);
            verify_tracing_batches(&batches, "ShmTracingSubscriber");
        }

        // 2. ShmTracingLayer + tracing_subscriber::Registry
        {
            reset_thread_state();
            let prod = Arc::new(
                ShmArenaProducer::create_memfd("shm_layer_test", cfg, ArenaMode::RseqCpu)
                    .expect("create memfd"),
            );
            let mut reader =
                ShmSidecarReader::from_borrowed_fd(prod.raw_fd().unwrap()).expect("attach reader");
            let layer = ShmTracingLayer::new(
                prod.clone(),
                InstantClock::new(),
                DeliveryPolicy::Authoritative,
                true,
            );
            let sub = tracing_subscriber::registry().with(layer);
            tracing::subscriber::with_default(sub, || {
                let outer = tracing::info_span!(
                    "outer_http",
                    route = "/api/v2/checkout",
                    status = 200u64
                );
                let _g1 = outer.enter();
                let inner = tracing::info_span!("inner_db", table = "orders");
                let _g2 = inner.enter();
                tracing::info!(
                    status = 200,
                    ok = true,
                    route = "/api/v2/checkout",
                    req_id = 4242u64,
                    "checkout complete"
                );
            });

            let mut batches = Vec::new();
            let mut sink = SidecarArrowSink::new(128, |b| batches.push(b));
            let report = reader.drain_live(512, |ev, sp, meta| sink.push_event(ev, sp, meta));
            sink.flush();
            assert_eq!(report.checksum_errors, 0);
            assert_eq!(report.site_errors, 0);
            verify_tracing_batches(&batches, "ShmTracingLayer+Registry");
        }
    }

    #[test]
    fn hardened_reader_survives_corrupted_shm_and_mid_write_slots() {
        let cfg = ShmConfig {
            num_cpus: num_possible_cpus(),
            slots_per_cpu: 256,
            spill_bytes_per_cpu: 32 * 1024,
            sym_max_sites: 32,
            sym_arena_capacity: 8 * 1024,
        };
        let prod = ShmArenaProducer::create_memfd("shm_corrupt_test", cfg, ArenaMode::RseqCpu)
            .expect("create memfd");
        let mut reader =
            ShmSidecarReader::from_borrowed_fd(prod.raw_fd().unwrap()).expect("attach reader");
        let layout = prod.layout();

        let valid_site = prod
            .register_site(2, "hardened", "ok_ev", "lib.rs", 1, &["status"])
            .expect("register site");

        let make_ev = |site_id: u32, val: u64| ShmEmitInput {
            timestamp: 100 + val,
            stamp: (1u64 << 48) | (val + 1),
            related: 0,
            v0: val,
            v1: 0,
            site_id,
            kind: Kind::Event as u8,
            level: 2,
            tag0: ScalarTag::U64 as u8,
            tag1: ScalarTag::Empty as u8,
            idx0: 0,
            idx1: 0,
            count: 1,
        };

        // 1. Valid slot A
        let _a = prod.emit_blocking(&make_ev(valid_site, 1), &[]);

        // 2. Inject a mid-write (WRITING_BIT) slot simulating SIGKILL mid-emit!
        let _mid = prod
            .debug_inject_mid_write_slot(0)
            .expect("inject mid-write");

        // 3. Valid slot B (committed AFTER the mid-write slot!)
        let _b = prod.emit_blocking(&make_ev(valid_site, 2), &[]);

        // 4. Slot C with corrupted checksum (flip a bit in v0 after commit!)
        let (c_cpu, c_seq) = prod.emit_blocking(&make_ev(valid_site, 3), &[]);
        let c_slot_off = layout.slot_offset(c_cpu, (c_seq as usize) & (layout.slots_per_cpu - 1));
        let orig_v0 = prod.debug_read_u64(c_slot_off + 32).unwrap();
        prod.debug_corrupt_u64(c_slot_off + 32, orig_v0 ^ 0xDEAD_BEEF);

        // 5. Slot D with unregistered/out-of-bounds site_id (valid checksum, bad site_id!)
        let _d = prod.emit_blocking(&make_ev(999, 4), &[]);

        // 6. Slot E with corrupted spill_len exceeding spill_bytes_per_cpu!
        let (e_cpu, e_seq) = prod.emit_blocking(&make_ev(valid_site, 5), &[]);
        let e_slot_off = layout.slot_offset(e_cpu, (e_seq as usize) & (layout.slots_per_cpu - 1));
        let orig_meta0 = prod.debug_read_u64(e_slot_off + 48).unwrap();
        // Set spill_len (top 16 bits of meta0) to 65535 > 32768 (spill_bytes_per_cpu)
        prod.debug_corrupt_u64(e_slot_off + 48, orig_meta0 | (0xFFFF_u64 << 48));

        // 7. Valid slot F
        let _f = prod.emit_blocking(&make_ev(valid_site, 6), &[]);

        // While host is alive, live drain pauses on the mid-write slot without crashing.
        let mut live_seen = Vec::new();
        let live_rep = reader.drain_live(256, |ev, _, _| live_seen.push(ev.v0));
        assert_eq!(live_rep.uncommitted_mid_kill, 0);

        // Once host exits / crashes, crash-drain recovers ALL valid slots (A, B, F)
        // and cleanly counts every injected fault with ZERO panics!
        let mut crash_seen = Vec::new();
        let crash_rep = reader.drain_after_host_exit(|ev, _, _| crash_seen.push(ev.v0));

        let mut all_valid: Vec<u64> = live_seen.into_iter().chain(crash_seen).collect();
        all_valid.sort_unstable();
        assert_eq!(
            all_valid,
            vec![1, 2, 6],
            "must recover exact valid slots [1, 2, 6] around corrupted & mid-write slots"
        );
        assert_eq!(crash_rep.mid_write_slots, 1);
        assert_eq!(crash_rep.uncommitted_mid_kill, 1);
        assert_eq!(crash_rep.checksum_errors, 1);
        assert_eq!(crash_rep.site_errors, 1);
        assert_eq!(crash_rep.corrupt_bounds, 1);
    }
}
