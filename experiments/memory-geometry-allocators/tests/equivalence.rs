use arrow_array::{Array, RecordBatch, StringArray};
use memory_geometry_allocators::{
    CanonicalRow, SAMPLE_METHODS, SAMPLE_ROUTES, SAMPLE_USER_AGENTS, SyntheticEvent, Workload,
    alloc_probe::{SlabAlloc, run_staging_probe},
    baseline,
    byte_slab::{self, ByteSlabArrowDecoder, ByteSlabPool, COMPACT_POLL_FRAME_BYTES},
    extract_canonical_rows,
    soa_tile::{self, SoaTileArrowConverter, SoaTilePool, TILE_ROWS},
};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use trace_event::{ClockCalibration, Kind};
use trace_lease::Cursor;

fn test_calibration() -> ClockCalibration {
    ClockCalibration::from_freq_hz(3_100_000_000, 1_000_000, 50_000, 1_700_000_000_000_000_000, 1, 0)
}

struct ThreeGeomOutput {
    base_rows: Vec<CanonicalRow>,
    base_wire: usize,
    slab_rows: Vec<CanonicalRow>,
    slab_wire: usize,
    soa_rows: Vec<CanonicalRow>,
}

fn run_all_three_geometries(
    events: &[SyntheticEvent],
    cal: ClockCalibration,
) -> ThreeGeomOutput {
    // 1. Baseline: (EventSlot<64B>, paired rtrb<u8>) + ArrowProcessor
    let (base_rows, base_wire) = {
        let (pool, reader) = baseline::create_pool(8, 32, 1024, 128 * 1024);
        let batches = Arc::new(Mutex::new(Vec::<RecordBatch>::new()));
        let batches_c = Arc::clone(&batches);
        let driver = baseline::spawn_driver(reader, cal, 512, move |b| {
            batches_c.lock().unwrap().push(b);
        });
        let mut cursor = Cursor::default();
        for ev in events {
            baseline::emit_synthetic(&pool, &mut cursor, ev);
        }
        let proc = driver.shutdown();
        let collected = batches.lock().unwrap();
        (extract_canonical_rows(&collected), proc.wire_bytes())
    };

    // 2. Axis 3A: Unified 64 KiB Byte-Slab + ByteSlabArrowDecoder
    let (slab_rows, slab_wire) = {
        let pool = ByteSlabPool::new(8, 32);
        let batches = Arc::new(Mutex::new(Vec::<RecordBatch>::new()));
        let batches_c = Arc::clone(&batches);
        let consumer = byte_slab::spawn_consumer(Arc::clone(&pool), cal, 512, move |b| {
            batches_c.lock().unwrap().push(b);
        });
        {
            let mut cursor = pool.cursor();
            for ev in events {
                cursor.emit_synthetic(ev);
            }
            cursor.flush();
        }
        pool.close();
        let stats = consumer.join().unwrap();
        let collected = batches.lock().unwrap();
        (extract_canonical_rows(&collected), stats.wire_bytes)
    };

    // 3. Axis 3B: Direct Columnar Micro-Tiles (SoA) -> Zero-Copy Arrow Buffers
    let soa_rows = {
        let pool = SoaTilePool::new(8, 32);
        let batches = Arc::new(Mutex::new(Vec::<RecordBatch>::new()));
        let batches_c = Arc::clone(&batches);
        let consumer = soa_tile::spawn_consumer(Arc::clone(&pool), cal, move |b| {
            batches_c.lock().unwrap().push(b);
        });
        {
            let mut cursor = pool.cursor();
            for ev in events {
                cursor.emit_synthetic(ev);
            }
            cursor.flush();
        }
        pool.close();
        let stats = consumer.join().unwrap();
        let rows = {
            let collected = batches.lock().unwrap();
            extract_canonical_rows(&collected)
        };
        // Drop collected batches and verify all tiles recycled cleanly!
        batches.lock().unwrap().clear();
        assert_eq!(pool.in_flight_batches(), 0);
        assert_eq!(pool.recycled_count(), stats.total_batches);
        rows
    };

    ThreeGeomOutput {
        base_rows,
        base_wire,
        slab_rows,
        slab_wire,
        soa_rows,
    }
}

#[test]
fn equivalence_workload_a_poll_storm_and_density() {
    let cal = test_calibration();
    let mut events = Vec::with_capacity(3000);
    let mut tsc = cal.tsc_base + 10_000;
    for i in 0..3000usize {
        // Inject a >u32::MAX TSC jump mid-stream to verify ByteSlab delta overflow handling.
        if i == 1500 {
            tsc += u64::from(u32::MAX) + 777;
        } else {
            tsc += 45;
        }
        let kind = match i % 3 {
            0 => Kind::Enter,
            1 => Kind::Exit,
            _ => Kind::Close,
        };
        let span_stamp = (3u64 << 48) | ((i as u64 / 3) + 1);
        events.push(SyntheticEvent::Poll {
            raw_tsc: tsc,
            span_stamp,
            kind,
        });
    }

    let out = run_all_three_geometries(&events, cal);

    assert_eq!(out.base_rows.len(), 3000);
    assert_eq!(out.base_rows, out.slab_rows, "ByteSlab must match Baseline on Workload A");
    assert_eq!(out.base_rows, out.soa_rows, "SoaTile must match Baseline on Workload A");

    // Verify 4x wire density win of Axis 3A (16B compact record vs 64B EventSlot)!
    assert_eq!(out.base_wire, 3000 * 64);
    assert_eq!(out.slab_wire, 3000 * COMPACT_POLL_FRAME_BYTES);
    assert_eq!(out.base_wire / out.slab_wire, 4);
}

#[test]
fn equivalence_workload_b_two_scalar() {
    let cal = test_calibration();
    let mut events = Vec::with_capacity(2500);
    let mut tsc = cal.tsc_base + 50_000;
    for i in 0..2500usize {
        if i == 1200 {
            tsc += u64::from(u32::MAX) + 1234;
        } else {
            tsc += 120;
        }
        let stamp = (7u64 << 48) | ((i as u64) + 1);
        let related = if i % 5 == 0 {
            (2u64 << 48) | ((i as u64) + 100)
        } else {
            0
        };
        let status = match i % 4 {
            0 => 200,
            1 => 201,
            2 => 404,
            _ => 503,
        };
        events.push(SyntheticEvent::Scalar {
            raw_tsc: tsc,
            stamp,
            related,
            status,
            ok: status < 400,
        });
    }

    let out = run_all_three_geometries(&events, cal);

    assert_eq!(out.base_rows.len(), 2500);
    assert_eq!(out.base_rows, out.slab_rows, "ByteSlab must match Baseline on Workload B");
    assert_eq!(out.base_rows, out.soa_rows, "SoaTile must match Baseline on Workload B");
    assert!(
        out.slab_wire < out.base_wire / 2,
        "ByteSlab ({}B) should be >2x denser than Baseline ({}B) on 2-scalar",
        out.slab_wire,
        out.base_wire
    );
}

#[test]
fn equivalence_workload_c_three_string_http_including_utf8_and_empty() {
    let cal = test_calibration();
    let extra_routes = [
        "",
        "/api/v1/café/🚀/order",
        "/very/long/path/segment/with/many/characters/to/exercise/slab/rotation/and/string/arena/capacity/check",
    ];
    let mut events = Vec::with_capacity(2500);
    let mut tsc = cal.tsc_base + 90_000;
    for i in 0..2500usize {
        if i == 999 {
            tsc += u64::from(u32::MAX) + 42;
        } else {
            tsc += 200;
        }
        let stamp = (5u64 << 48) | ((i as u64) + 1);
        let related = if i % 7 == 0 { (1u64 << 48) | 99 } else { 0 };
        let route = if i % 11 == 0 {
            extra_routes[i % extra_routes.len()]
        } else {
            SAMPLE_ROUTES[i % SAMPLE_ROUTES.len()]
        };
        let method = SAMPLE_METHODS[i % SAMPLE_METHODS.len()];
        let user_agent = if i % 13 == 0 {
            ""
        } else {
            SAMPLE_USER_AGENTS[i % SAMPLE_USER_AGENTS.len()]
        };
        events.push(SyntheticEvent::Http {
            raw_tsc: tsc,
            stamp,
            related,
            route,
            method,
            user_agent,
        });
    }

    let out = run_all_three_geometries(&events, cal);

    assert_eq!(out.base_rows.len(), 2500);
    assert_eq!(out.base_rows, out.slab_rows, "ByteSlab must match Baseline on Workload C");
    assert_eq!(out.base_rows, out.soa_rows, "SoaTile must match Baseline on Workload C");
}

#[test]
fn equivalence_mixed_workloads_a_b_c_interleaved() {
    let cal = test_calibration();
    let mut events = Vec::with_capacity(2400);
    let mut tsc = cal.tsc_base + 1_000;
    for i in 0..2400usize {
        tsc += 75;
        let stamp = (4u64 << 48) | ((i as u64) + 1);
        match i % 3 {
            0 => events.push(SyntheticEvent::Poll {
                raw_tsc: tsc,
                span_stamp: stamp,
                kind: if i % 6 == 0 { Kind::Enter } else { Kind::Exit },
            }),
            1 => events.push(SyntheticEvent::Scalar {
                raw_tsc: tsc,
                stamp,
                related: 0,
                status: 200 + (i as u64 % 5),
                ok: i % 2 == 0,
            }),
            _ => events.push(SyntheticEvent::Http {
                raw_tsc: tsc,
                stamp,
                related: (9u64 << 48) | 42,
                route: SAMPLE_ROUTES[i % SAMPLE_ROUTES.len()],
                method: SAMPLE_METHODS[i % SAMPLE_METHODS.len()],
                user_agent: SAMPLE_USER_AGENTS[i % SAMPLE_USER_AGENTS.len()],
            }),
        }
    }

    let out = run_all_three_geometries(&events, cal);
    assert_eq!(out.base_rows.len(), 2400);
    assert_eq!(out.base_rows, out.slab_rows, "ByteSlab must match Baseline on mixed A+B+C");
    assert_eq!(out.base_rows, out.soa_rows, "SoaTile must match Baseline on mixed A+B+C");
}

/// CRITICAL SAFETY INVARIANT TEST:
/// Proves a zero-copy SoA `RecordBatch` (and even a single cloned `Array` from it)
/// can outlive the producer cursor AND consumer converter while retaining 100%
/// intact data, and the pool strictly refuses to recycle/reuse the backing tile
/// until the very last Arrow `Buffer` referencing `TileGuard` drops!
#[test]
fn soa_tile_arc_lifecycle_safety_blocks_reuse_until_last_buffer_drops() {
    let cal = test_calibration();
    let pool = SoaTilePool::new(1, 1);
    assert_eq!(pool.free_count(), 1);
    assert_eq!(pool.in_flight_batches(), 0);
    assert_eq!(pool.recycled_count(), 0);

    // 1. Producer emits 1,024 Workload C rows into the single tile, then drops.
    let batch: RecordBatch = {
        {
            let mut cursor = pool.cursor();
            for i in 0..TILE_ROWS {
                let tsc = cal.tsc_base + 1_000 + (i as u64) * 50;
                let stamp = (1u64 << 48) | ((i as u64) + 1);
                cursor.emit_http(
                    tsc,
                    stamp,
                    0,
                    SAMPLE_ROUTES[i % SAMPLE_ROUTES.len()],
                    SAMPLE_METHODS[i % SAMPLE_METHODS.len()],
                    SAMPLE_USER_AGENTS[i % SAMPLE_USER_AGENTS.len()],
                );
            }
            cursor.flush();
        }
        // Producer cursor is now dropped!
        let tile = pool.try_recv_tile().expect("sealed tile ready");
        assert_eq!(tile.tile_id(), 0);

        let mut converter = SoaTileArrowConverter::new(Arc::clone(&pool), cal);
        converter.seal_to_record_batch(tile)
        // Converter is now dropped too!
    };

    // 2. While `batch` is alive, tile #0 MUST remain pinned & un-recyclable!
    assert_eq!(pool.in_flight_batches(), 1);
    assert_eq!(pool.recycled_count(), 0);
    assert_eq!(pool.free_count(), 0);
    assert!(
        pool.try_acquire_tile().is_none(),
        "pool MUST NOT reuse a tile while RecordBatch holds zero-copy Arrow Buffers!"
    );

    // 3. Verify data inside `batch` is 100% intact.
    assert_eq!(batch.num_rows(), TILE_ROWS);
    let cloned_route = batch.column_by_name("route").unwrap().clone();

    // 4. Drop `batch`, keeping ONLY `cloned_route` alive!
    drop(batch);
    assert_eq!(
        pool.in_flight_batches(),
        1,
        "tile must stay pinned while even a single cloned Arrow Array still holds a Buffer"
    );
    assert_eq!(pool.recycled_count(), 0);
    assert!(pool.try_acquire_tile().is_none());

    // Read every string out of the surviving cloned column to prove memory is still valid!
    let route_arr = cloned_route.as_any().downcast_ref::<StringArray>().unwrap();
    for i in 0..TILE_ROWS {
        assert_eq!(route_arr.value(i), SAMPLE_ROUTES[i % SAMPLE_ROUTES.len()]);
    }

    // 5. Drop the final surviving Arrow Array -> TileGuard::drop MUST fire immediately!
    drop(cloned_route);
    assert_eq!(pool.in_flight_batches(), 0);
    assert_eq!(pool.recycled_count(), 1);
    assert_eq!(pool.free_count(), 1);

    // 6. Pool can now safely reuse physical tile #0 for a completely different workload
    //    with zero stale data leaking from the previous HTTP batch!
    let recycled = pool.try_acquire_tile().expect("recycled tile available");
    assert_eq!(recycled.tile_id(), 0, "must recycle the exact same physical tile #0");
    drop(recycled);

    // Actually reuse tile #0 for a fresh Workload A batch via a cursor:
    let pool2 = SoaTilePool::new(1, 1);
    {
        let mut cursor = pool2.cursor();
        cursor.emit_scalar(cal.tsc_base + 100, (1u64 << 48) | 1, 0, 500, true);
        cursor.flush();
    }
    let b1 = {
        let mut conv = SoaTileArrowConverter::new(Arc::clone(&pool2), cal);
        conv.seal_to_record_batch(pool2.try_recv_tile().unwrap())
    };
    assert_eq!(extract_canonical_rows(&[b1])[0].status, Some(500));
    assert_eq!(pool2.recycled_count(), 1);

    // Second generation on the exact same recycled tile #0 (now fieldless Poll):
    {
        let mut cursor = pool2.cursor();
        cursor.emit_poll(cal.tsc_base + 200, (2u64 << 48) | 9, Kind::Enter);
        cursor.flush();
    }
    let tile2 = pool2.try_recv_tile().unwrap();
    assert_eq!(tile2.tile_id(), 0);
    let b2 = {
        let mut conv = SoaTileArrowConverter::new(Arc::clone(&pool2), cal);
        conv.seal_to_record_batch(tile2)
    };
    let rows2 = extract_canonical_rows(&[b2]);
    assert_eq!(rows2.len(), 1);
    assert_eq!(rows2[0].status, None, "recycled tile must not leak old scalar values");
    assert_eq!(rows2[0].ok, None, "recycled tile must not leak old bool bits");
    assert_eq!(rows2[0].route, None, "recycled tile must not leak old string values");
    assert_eq!(pool2.recycled_count(), 2);
}

#[test]
fn concurrent_16_threads_lossless_all_three_geometries() {
    const THREADS: usize = 16;
    const EVENTS_PER_THREAD: usize = 5_000;
    const EXPECTED_TOTAL: usize = THREADS * EVENTS_PER_THREAD;
    let cal = test_calibration();

    for workload in Workload::ALL {
        // --- 1. Baseline ---
        let base_rows = {
            let spill = if workload == Workload::ThreeStringHttp {
                128 * 1024
            } else {
                0
            };
            let (pool, reader) = baseline::create_pool(32, 128, 1024, spill);
            let batches = Arc::new(Mutex::new(Vec::<RecordBatch>::new()));
            let batches_c = Arc::clone(&batches);
            let driver = baseline::spawn_driver(reader, cal, 1024, move |b| {
                batches_c.lock().unwrap().push(b);
            });
            let barrier = Arc::new(Barrier::new(THREADS));
            let handles: Vec<_> = (0..THREADS)
                .map(|tid| {
                    let pool = Arc::clone(&pool);
                    let barrier = Arc::clone(&barrier);
                    thread::spawn(move || {
                        let mut cursor = Cursor::default();
                        let prefix = ((tid as u64) + 1) << 48;
                        barrier.wait();
                        for i in 0..EVENTS_PER_THREAD {
                            let tsc = cal.tsc_base + 1_000 + (i as u64) * 10;
                            let stamp = prefix | ((i as u64) + 1);
                            match workload {
                                Workload::AsyncPoll => baseline::emit_poll(
                                    &pool,
                                    &mut cursor,
                                    tsc,
                                    stamp,
                                    Kind::Enter,
                                ),
                                Workload::TwoScalar => baseline::emit_scalar(
                                    &pool,
                                    &mut cursor,
                                    tsc,
                                    stamp,
                                    0,
                                    200 + (tid as u64),
                                    i % 2 == 0,
                                ),
                                Workload::ThreeStringHttp => baseline::emit_http(
                                    &pool,
                                    &mut cursor,
                                    tsc,
                                    stamp,
                                    0,
                                    SAMPLE_ROUTES[i % SAMPLE_ROUTES.len()],
                                    SAMPLE_METHODS[tid % SAMPLE_METHODS.len()],
                                    SAMPLE_USER_AGENTS[i % SAMPLE_USER_AGENTS.len()],
                                ),
                            }
                        }
                    })
                })
                .collect();
            for h in handles {
                h.join().unwrap();
            }
            let proc = driver.shutdown();
            assert_eq!(proc.total_rows(), EXPECTED_TOTAL);
            let collected = batches.lock().unwrap();
            extract_canonical_rows(&collected)
        };

        // --- 2. Axis 3A: ByteSlab ---
        let slab_rows = {
            let pool = ByteSlabPool::new(32, 128);
            let batches = Arc::new(Mutex::new(Vec::<RecordBatch>::new()));
            let batches_c = Arc::clone(&batches);
            let consumer = byte_slab::spawn_consumer(Arc::clone(&pool), cal, 1024, move |b| {
                batches_c.lock().unwrap().push(b);
            });
            let barrier = Arc::new(Barrier::new(THREADS));
            let handles: Vec<_> = (0..THREADS)
                .map(|tid| {
                    let pool = Arc::clone(&pool);
                    let barrier = Arc::clone(&barrier);
                    thread::spawn(move || {
                        let mut cursor = pool.cursor();
                        let prefix = ((tid as u64) + 1) << 48;
                        barrier.wait();
                        for i in 0..EVENTS_PER_THREAD {
                            let tsc = cal.tsc_base + 1_000 + (i as u64) * 10;
                            let stamp = prefix | ((i as u64) + 1);
                            match workload {
                                Workload::AsyncPoll => cursor.emit_poll(tsc, stamp, Kind::Enter),
                                Workload::TwoScalar => cursor.emit_scalar(
                                    tsc,
                                    stamp,
                                    0,
                                    200 + (tid as u64),
                                    i % 2 == 0,
                                ),
                                Workload::ThreeStringHttp => cursor.emit_http(
                                    tsc,
                                    stamp,
                                    0,
                                    SAMPLE_ROUTES[i % SAMPLE_ROUTES.len()],
                                    SAMPLE_METHODS[tid % SAMPLE_METHODS.len()],
                                    SAMPLE_USER_AGENTS[i % SAMPLE_USER_AGENTS.len()],
                                ),
                            }
                        }
                        cursor.flush();
                    })
                })
                .collect();
            for h in handles {
                h.join().unwrap();
            }
            pool.close();
            let stats = consumer.join().unwrap();
            assert_eq!(stats.total_rows, EXPECTED_TOTAL);
            let collected = batches.lock().unwrap();
            extract_canonical_rows(&collected)
        };

        // --- 3. Axis 3B: SoaTile ---
        let soa_rows = {
            let pool = SoaTilePool::new(32, 128);
            let batches = Arc::new(Mutex::new(Vec::<RecordBatch>::new()));
            let batches_c = Arc::clone(&batches);
            let consumer = soa_tile::spawn_consumer(Arc::clone(&pool), cal, move |b| {
                batches_c.lock().unwrap().push(b);
            });
            let barrier = Arc::new(Barrier::new(THREADS));
            let handles: Vec<_> = (0..THREADS)
                .map(|tid| {
                    let pool = Arc::clone(&pool);
                    let barrier = Arc::clone(&barrier);
                    thread::spawn(move || {
                        let mut cursor = pool.cursor();
                        let prefix = ((tid as u64) + 1) << 48;
                        barrier.wait();
                        for i in 0..EVENTS_PER_THREAD {
                            let tsc = cal.tsc_base + 1_000 + (i as u64) * 10;
                            let stamp = prefix | ((i as u64) + 1);
                            match workload {
                                Workload::AsyncPoll => cursor.emit_poll(tsc, stamp, Kind::Enter),
                                Workload::TwoScalar => cursor.emit_scalar(
                                    tsc,
                                    stamp,
                                    0,
                                    200 + (tid as u64),
                                    i % 2 == 0,
                                ),
                                Workload::ThreeStringHttp => cursor.emit_http(
                                    tsc,
                                    stamp,
                                    0,
                                    SAMPLE_ROUTES[i % SAMPLE_ROUTES.len()],
                                    SAMPLE_METHODS[tid % SAMPLE_METHODS.len()],
                                    SAMPLE_USER_AGENTS[i % SAMPLE_USER_AGENTS.len()],
                                ),
                            }
                        }
                        cursor.flush();
                    })
                })
                .collect();
            for h in handles {
                h.join().unwrap();
            }
            pool.close();
            let stats = consumer.join().unwrap();
            assert_eq!(stats.total_rows, EXPECTED_TOTAL);
            let rows = {
                let collected = batches.lock().unwrap();
                extract_canonical_rows(&collected)
            };
            batches.lock().unwrap().clear();
            assert_eq!(pool.in_flight_batches(), 0);
            assert_eq!(pool.recycled_count(), stats.total_batches);
            rows
        };

        // Sort by (stamp, timestamp) since 16 concurrent threads interleave arbitrarily,
        // then assert ALL 80,000 rows are 100% identical across all 3 geometries!
        let mut base_sorted = base_rows;
        let mut slab_sorted = slab_rows;
        let mut soa_sorted = soa_rows;
        base_sorted.sort_unstable();
        slab_sorted.sort_unstable();
        soa_sorted.sort_unstable();

        assert_eq!(base_sorted.len(), EXPECTED_TOTAL);
        assert_eq!(
            base_sorted, slab_sorted,
            "16T lossless mismatch: ByteSlab vs Baseline on {workload:?}"
        );
        assert_eq!(
            base_sorted, soa_sorted,
            "16T lossless mismatch: SoaTile vs Baseline on {workload:?}"
        );
    }
}

#[test]
fn rust_1101_std_allocator_slab_and_bumpalo_staging() {
    // 1. Exercise SlabAlloc: Vec::new_in, in-place grow, Box::new_in, overflow fallback, reset!
    let mut slab = SlabAlloc::new(512);
    {
        let mut v: Vec<u8, &SlabAlloc> = Vec::with_capacity_in(16, &slab);
        for i in 0u8..128 {
            v.push(i);
        }
        assert_eq!(v.len(), 128);
        assert!(slab.stats().in_place_grows > 0, "expected zero-copy in-place grow");

        let boxed: Box<[u64; 4], &SlabAlloc> = Box::new_in([10, 20, 30, 40], &slab);
        assert_eq!(*boxed, [10, 20, 30, 40]);

        // Trigger Global fallback by requesting more than the 512B slab capacity!
        let mut big: Vec<u8, &SlabAlloc> = Vec::with_capacity_in(1024, &slab);
        big.resize(1024, 0xAB);
        assert_eq!(big[1023], 0xAB);
        assert_eq!(slab.stats().global_fallbacks, 1);
    }
    slab.reset();
    assert_eq!(slab.used_bytes(), 0);

    // 2. Verify all 6 staging probe strategies produce identical byte counts & checksums!
    let probe = run_staging_probe(4_096);
    assert_eq!(probe.len(), 6);
    let expected_bytes = probe[0].total_bytes;
    let expected_checksum = probe[0].checksum;
    for r in &probe {
        assert_eq!(
            r.total_bytes, expected_bytes,
            "byte count mismatch in {}",
            r.name
        );
        assert_eq!(
            r.checksum, expected_checksum,
            "checksum mismatch in {}",
            r.name
        );
    }
}

#[test]
fn byte_slab_schema_matches_arrow_processor_schema_exactly() {
    let cal = ClockCalibration::identity(0);
    let arrow_proc = trace_arrow::ArrowProcessor::new(
        memory_geometry_allocators::KNOWN_KEYS,
        1024,
        |_| {},
    );
    let slab_dec = ByteSlabArrowDecoder::new(cal, 1024, |_| {});
    assert_eq!(
        arrow_proc.schema().as_ref(),
        slab_dec.schema().as_ref(),
        "ByteSlabArrowDecoder schema must match ArrowProcessor schema field-for-field"
    );
}
