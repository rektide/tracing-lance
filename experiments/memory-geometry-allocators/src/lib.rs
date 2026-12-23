//! Wave 1 Experiment 3: Memory & Wire Geometry (Axis 3A Unified Byte-Slabs vs.
//! Axis 3B Direct SoA Columnar Micro-Tiles) + Rust 1.101+ `std::alloc::Allocator`
//! & `bumpalo` / `mimalloc` / `jemalloc` on Arrow `RecordBatch` construction.
//!
//! # Safety Boundary
//! The entire crate runs under `#![deny(unsafe_code)]`. `#[allow(unsafe_code)]`
//! is strictly isolated to:
//! 1. [`alloc_probe`] — our custom `std::alloc::Allocator` implementation (`SlabAlloc`).
//! 2. [`soa_tile`] — the single `zero_copy_buffer` wrapper calling
//!    `arrow_buffer::Buffer::from_custom_allocation` backed by `Arc<TileGuard>`.
//!
//! All baseline transport, unified byte-slab framing/decoding, pool lifecycle,
//! and test/benchmark harness code is 100% safe Rust.

#![deny(unsafe_code)]

pub mod alloc_probe;
pub mod baseline;
pub mod byte_slab;
pub mod harness;
pub mod soa_tile;

use arrow_array::{
    Array, BooleanArray, DictionaryArray, RecordBatch, StringArray, UInt8Array, UInt16Array,
    UInt64Array, types::UInt16Type,
};
use arrow_schema::DataType;
use trace_arrow::KnownKey;
use trace_event::{DirectSite, Kind};

/// Static callsite ID for Workload A (fieldless async `Enter` / `Exit` / `Close`).
pub const SITE_ID_POLL: u16 = 0;
/// Static callsite ID for Workload B (2-scalar `status: u64`, `ok: bool`).
pub const SITE_ID_RPC: u16 = 1;
/// Static callsite ID for Workload C (3-string HTTP `route`, `method`, `user_agent`).
pub const SITE_ID_HTTP: u16 = 2;

pub static SITE_POLL: DirectSite = DirectSite {
    target: "async::task",
    name: "poll",
    level: 1,
    fields: &[],
};

pub static SITE_RPC: DirectSite = DirectSite {
    target: "rpc::handler",
    name: "complete",
    level: 3,
    fields: &["status", "ok"],
};

pub static SITE_HTTP: DirectSite = DirectSite {
    target: "http::server",
    name: "request",
    level: 3,
    fields: &["route", "method", "user_agent"],
};

pub static SITES: [&DirectSite; 3] = [&SITE_POLL, &SITE_RPC, &SITE_HTTP];

pub const CALLSITE_LABELS: [&str; 3] = [
    "async::task::poll",
    "rpc::handler::complete",
    "http::server::request",
];

pub const SITE_LEVELS: [u8; 3] = [1, 3, 3];

/// Known-key columns shared across Baseline (`ArrowProcessor`), Axis 3A (`ByteSlab`),
/// and Axis 3B (`SoaTile`).
pub const KNOWN_KEYS: &[KnownKey] = &[
    KnownKey::u64("status"),
    KnownKey::bool("ok"),
    KnownKey::dict_str("route"),
    KnownKey::dict_str("method"),
    KnownKey::dict_str("user_agent"),
];

/// Realistic HTTP routes for Workload C.
pub const SAMPLE_ROUTES: &[&str] = &[
    "/api/v1/orders/checkout",
    "/api/v1/users/profile",
    "/api/v1/inventory/reserve",
    "/api/v1/payments/authorize",
    "/api/v2/search/autocomplete",
    "/healthz/ready",
    "/api/v1/sessions/refresh",
    "/api/v1/metrics/ingest",
];

/// Realistic HTTP methods for Workload C.
pub const SAMPLE_METHODS: &[&str] = &["GET", "POST", "PUT", "DELETE"];

/// Realistic HTTP user-agent strings for Workload C.
pub const SAMPLE_USER_AGENTS: &[&str] = &[
    "Mozilla/5.0 (X11; Linux x86_64) RingweaveBench/1.0",
    "grpc-rust/0.12.3 tonic/0.12",
    "curl/8.7.1",
    "okhttp/4.12.0 (Android 14; Pixel 8)",
];

/// Workload selector shared across benchmarks and tests.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Workload {
    /// Workload A: Async poll storm (`Enter` / `Exit` / `Close` with 0 fields).
    AsyncPoll,
    /// Workload B: 2-scalar known-key events (`status: u64`, `ok: bool`).
    TwoScalar,
    /// Workload C: 3-string HTTP events (`route`, `method`, `user_agent`).
    ThreeStringHttp,
}

impl Workload {
    pub const ALL: [Self; 3] = [Self::AsyncPoll, Self::TwoScalar, Self::ThreeStringHttp];

    pub const fn label(self) -> &'static str {
        match self {
            Self::AsyncPoll => "A: Async Poll (0 fields)",
            Self::TwoScalar => "B: 2-Scalar (status, ok)",
            Self::ThreeStringHttp => "C: 3-String HTTP",
        }
    }

    pub const fn short_name(self) -> &'static str {
        match self {
            Self::AsyncPoll => "a",
            Self::TwoScalar => "b",
            Self::ThreeStringHttp => "c",
        }
    }
}

/// Deterministic event input for equivalence testing across all 3 geometries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SyntheticEvent {
    Poll {
        raw_tsc: u64,
        span_stamp: u64,
        kind: Kind,
    },
    Scalar {
        raw_tsc: u64,
        stamp: u64,
        related: u64,
        status: u64,
        ok: bool,
    },
    Http {
        raw_tsc: u64,
        stamp: u64,
        related: u64,
        route: &'static str,
        method: &'static str,
        user_agent: &'static str,
    },
}

/// Canonical extracted row from any Arrow `RecordBatch` emitted by Baseline,
/// Axis 3A (`ByteSlab`), or Axis 3B (`SoaTile`), used to assert bit-exact
/// equivalence of values regardless of dictionary vs plain UTF-8 string encoding.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct CanonicalRow {
    pub timestamp: u64,
    pub stamp: u64,
    pub related: u64,
    pub origin_thread: u16,
    pub kind: u8,
    pub callsite: String,
    pub level: u8,
    pub status: Option<u64>,
    pub ok: Option<bool>,
    pub route: Option<String>,
    pub method: Option<String>,
    pub user_agent: Option<String>,
}

fn extract_opt_string(col: &dyn Array, row: usize) -> Option<String> {
    if col.is_null(row) {
        return None;
    }
    match col.data_type() {
        DataType::Utf8 => {
            let arr = col.as_any().downcast_ref::<StringArray>().unwrap();
            Some(arr.value(row).to_owned())
        }
        DataType::Dictionary(_, _) => {
            let dict = col
                .as_any()
                .downcast_ref::<DictionaryArray<UInt16Type>>()
                .unwrap();
            let key = dict.keys().value(row) as usize;
            let vals = dict
                .values()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            Some(vals.value(key).to_owned())
        }
        other => panic!("unexpected string column type: {other:?}"),
    }
}

/// Extract all rows from a slice of Arrow `RecordBatch`es into [`CanonicalRow`]s
/// for strict equivalence verification across all 3 memory geometries.
pub fn extract_canonical_rows(batches: &[RecordBatch]) -> Vec<CanonicalRow> {
    let total: usize = batches.iter().map(RecordBatch::num_rows).sum();
    let mut out = Vec::with_capacity(total);

    for batch in batches {
        let ts = batch
            .column_by_name("timestamp")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let stamp = batch
            .column_by_name("stamp")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let related = batch
            .column_by_name("related")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let origin_thread = batch
            .column_by_name("origin_thread")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt16Array>()
            .unwrap();
        let kind = batch
            .column_by_name("kind")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt8Array>()
            .unwrap();
        let callsite = batch.column_by_name("callsite").unwrap();
        let level = batch
            .column_by_name("level")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt8Array>()
            .unwrap();
        let status = batch
            .column_by_name("status")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let ok = batch
            .column_by_name("ok")
            .unwrap()
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        let route = batch.column_by_name("route").unwrap();
        let method = batch.column_by_name("method").unwrap();
        let user_agent = batch.column_by_name("user_agent").unwrap();

        for r in 0..batch.num_rows() {
            out.push(CanonicalRow {
                timestamp: ts.value(r),
                stamp: stamp.value(r),
                related: related.value(r),
                origin_thread: origin_thread.value(r),
                kind: kind.value(r),
                callsite: extract_opt_string(callsite.as_ref(), r).unwrap(),
                level: level.value(r),
                status: (!status.is_null(r)).then(|| status.value(r)),
                ok: (!ok.is_null(r)).then(|| ok.value(r)),
                route: extract_opt_string(route.as_ref(), r),
                method: extract_opt_string(method.as_ref(), r),
                user_agent: extract_opt_string(user_agent.as_ref(), r),
            });
        }
    }
    out
}
