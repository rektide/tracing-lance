//! Zero-copy Arrow `RecordBatch` materialization, background consumer helpers,
//! headroom-gated batch tap adapters, and safe buffer detachment (`100% safe Rust`).

use crate::{
    pool::{SoaColumnBuf, SoaColumnSpec, SoaTileData, SoaTilePool, TILE_ROWS, TileGuard, TileOriginMismatch},
    zero_copy,
};
use arrow_array::{
    Array, ArrayRef, BooleanArray, DictionaryArray, Float64Array, Int64Array, ListArray,
    RecordBatch, StringArray, StructArray, UInt8Array, UInt16Array, UInt64Array, make_array,
    new_null_array, types::UInt16Type,
};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_data::ArrayData;
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use std::{
    sync::Arc,
    thread::{self, JoinHandle},
};
use trace_arrow::BatchTapSender;
use trace_event::ClockCalibration;

fn extra_struct_fields() -> Fields {
    Fields::from(vec![
        Field::new(
            "key_sym",
            DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)),
            false,
        ),
        Field::new("val", DataType::Utf8, false),
        Field::new("tag", DataType::UInt8, false),
    ])
}

/// Arrow schema for Per-CPU Direct SoA Micro-Tiles with caller-configured
/// promoted `columns` and the unified flat typed `extra` column
/// (`List<Struct<key_sym: Dictionary(UInt16, Utf8), val: Utf8, tag: UInt8>>`).
pub fn soa_schema_for(columns: &[SoaColumnSpec]) -> SchemaRef {
    let mut fields = Vec::with_capacity(7 + columns.len());
    fields.push(Field::new("timestamp", DataType::UInt64, false));
    fields.push(Field::new("stamp", DataType::UInt64, false));
    fields.push(Field::new("related", DataType::UInt64, false));
    fields.push(Field::new("kind", DataType::UInt8, false));
    fields.push(Field::new("level", DataType::UInt8, false));
    fields.push(Field::new(
        "callsite",
        DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)),
        false,
    ));
    for spec in columns {
        fields.push(Field::new(spec.name, spec.ty.arrow_type(), true));
    }
    let extra_item_field = Arc::new(Field::new(
        "item",
        DataType::Struct(extra_struct_fields()),
        true,
    ));
    fields.push(Field::new("extra", DataType::List(extra_item_field), true));
    Arc::new(Schema::new(fields))
}

/// Optional HTTP convenience Arrow schema for Per-CPU Direct SoA Micro-Tiles
/// (`SoaColumnSpec::http_default()` + unified flat typed `extra`).
pub fn soa_schema() -> SchemaRef {
    soa_schema_for(SoaColumnSpec::http_default())
}

/// Zero-copy consumer converting sealed [`SoaTileData`] directly into Arrow
/// [`RecordBatch`]es without copying any column buffers.
pub struct SoaTileArrowConverter {
    schema: SchemaRef,
    extra_struct_fields: Fields,
    extra_item_field: Arc<Field>,
    extra_type: DataType,
    calibration: ClockCalibration,
    pool: Arc<SoaTilePool>,
    cached_callsite_ver: u64,
    cached_callsite_values: Arc<StringArray>,
    cached_extra_keys_ver: u64,
    cached_extra_keys_values: Arc<StringArray>,
    total_rows: usize,
    total_batches: usize,
    active_wire_bytes: usize,
}

impl SoaTileArrowConverter {
    pub fn new(pool: Arc<SoaTilePool>, calibration: ClockCalibration) -> Self {
        let (cs_ver, cs_values) = pool.callsite_labels_snapshot();
        let (ek_ver, ek_values) = pool.extra_keys_snapshot();
        let extra_struct_fields = extra_struct_fields();
        let extra_item_field = Arc::new(Field::new(
            "item",
            DataType::Struct(extra_struct_fields.clone()),
            true,
        ));
        let extra_type = DataType::List(extra_item_field.clone());
        let schema = pool.schema().clone();
        Self {
            schema,
            extra_struct_fields,
            extra_item_field,
            extra_type,
            calibration,
            pool,
            cached_callsite_ver: cs_ver,
            cached_callsite_values: cs_values,
            cached_extra_keys_ver: ek_ver,
            cached_extra_keys_values: ek_values,
            total_rows: 0,
            total_batches: 0,
            active_wire_bytes: 0,
        }
    }

    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Stamp a logical capture run identifier onto emitted `RecordBatch` schema
    /// metadata under [`trace_arrow::CAPTURE_RUN_METADATA_KEY`] (zero extra per-row bytes).
    pub fn with_capture_run_id(mut self, id: impl Into<String>) -> Self {
        let mut metadata = self.schema.metadata().clone();
        metadata.insert(
            trace_arrow::CAPTURE_RUN_METADATA_KEY.to_owned(),
            id.into(),
        );
        self.schema = Arc::new(Schema::new_with_metadata(
            self.schema.fields().clone(),
            metadata,
        ));
        self
    }

    pub fn total_rows(&self) -> usize {
        self.total_rows
    }

    pub fn total_batches(&self) -> usize {
        self.total_batches
    }

    pub fn active_wire_bytes(&self) -> usize {
        self.active_wire_bytes
    }

    #[inline]
    fn current_callsite_values(&mut self) -> Arc<StringArray> {
        let ver = self.pool.callsite_version();
        if ver != self.cached_callsite_ver {
            let (new_ver, values) = self.pool.callsite_labels_snapshot();
            self.cached_callsite_ver = new_ver;
            self.cached_callsite_values = values;
        }
        Arc::clone(&self.cached_callsite_values)
    }

    #[inline]
    fn current_extra_key_values(&mut self) -> Arc<StringArray> {
        let ver = self.pool.extra_keys_version();
        if ver != self.cached_extra_keys_ver {
            let (new_ver, values) = self.pool.extra_keys_snapshot();
            self.cached_extra_keys_ver = new_ver;
            self.cached_extra_keys_values = values;
        }
        Arc::clone(&self.cached_extra_keys_values)
    }

    /// Checked zero-copy conversion verifying `tile.pool_id() == self.pool.pool_id()`
    /// BEFORE interpreting `site_ids` or binding tile recycling to this converter's pool.
    pub fn try_convert(
        &mut self,
        mut tile: Box<SoaTileData>,
    ) -> Result<RecordBatch, TileOriginMismatch> {
        if tile.pool_id() != self.pool.pool_id() {
            return Err(TileOriginMismatch {
                expected_pool_id: self.pool.pool_id(),
                actual_pool_id: tile.pool_id(),
                tile,
            });
        }
        let pool = Arc::clone(&self.pool);
        let _converting = pool.enter_converting();

        let len = tile.len;
        assert!(len > 0 && len <= TILE_ROWS);

        tile.finalize_offsets();
        self.active_wire_bytes += tile.active_bytes();

        // In-place auto-vectorizable raw ticks -> monotonic ns while `&mut`.
        self.calibration
            .convert_in_place_mono_ns(&mut tile.timestamps.0[..len]);

        let extra_entry_count = tile.extra.key_ids.len();
        let extra_row_count = tile.extra.row_count;
        let promoted_count = tile.promoted.len();

        let callsite_values = self.current_callsite_values();
        let extra_key_values = if extra_entry_count > 0 {
            Some(self.current_extra_key_values())
        } else {
            None
        };

        // Freeze tile into immutable Arc<TileGuard>; all Arrow Buffers share this owner!
        let guard = TileGuard::new(tile, Arc::clone(&pool));
        drop(_converting);
        let bitmap_byte_len = len.div_ceil(8);

        let mut cols: Vec<ArrayRef> = Vec::with_capacity(7 + promoted_count);

        // 1. Core envelope columns (100% zero-copy, owner-projected)
        cols.push(Arc::new(UInt64Array::new(
            ScalarBuffer::new(
                zero_copy::project_slice_buffer(&guard, |t| &t.timestamps.0[..len]),
                0,
                len,
            ),
            None,
        )));
        cols.push(Arc::new(UInt64Array::new(
            ScalarBuffer::new(
                zero_copy::project_slice_buffer(&guard, |t| &t.stamps.0[..len]),
                0,
                len,
            ),
            None,
        )));
        cols.push(Arc::new(UInt64Array::new(
            ScalarBuffer::new(
                zero_copy::project_slice_buffer(&guard, |t| &t.related.0[..len]),
                0,
                len,
            ),
            None,
        )));
        cols.push(Arc::new(UInt8Array::new(
            ScalarBuffer::new(
                zero_copy::project_slice_buffer(&guard, |t| &t.kinds.0[..len]),
                0,
                len,
            ),
            None,
        )));
        cols.push(Arc::new(UInt8Array::new(
            ScalarBuffer::new(
                zero_copy::project_slice_buffer(&guard, |t| &t.levels.0[..len]),
                0,
                len,
            ),
            None,
        )));
        let site_keys = UInt16Array::new(
            ScalarBuffer::new(
                zero_copy::project_slice_buffer(&guard, |t| &t.site_ids.0[..len]),
                0,
                len,
            ),
            None,
        );
        let callsite_arr =
            DictionaryArray::<UInt16Type>::try_new(site_keys, callsite_values as ArrayRef)
                .expect("valid zero-copy callsite dict");
        cols.push(Arc::new(callsite_arr));

        // 2. Caller-configured promoted columns (100% zero-copy, owner-projected)
        for col_idx in 0..promoted_count {
            cols.push(build_zero_copy_promoted_col(
                &guard,
                col_idx,
                len,
                bitmap_byte_len,
            ));
        }

        // 3. Unified flat typed `extra` column (100% zero-copy; 0 allocs when empty)
        let extra_col: ArrayRef = if let Some(key_values) = extra_key_values {
            let key_ids_arr = UInt16Array::new(
                ScalarBuffer::new(
                    zero_copy::project_slice_buffer(&guard, |t| {
                        &t.extra.key_ids[..extra_entry_count]
                    }),
                    0,
                    extra_entry_count,
                ),
                None,
            );
            let key_dict =
                DictionaryArray::<UInt16Type>::try_new(key_ids_arr, key_values as ArrayRef)
                    .expect("valid zero-copy extra key dict");

            let val_off_buf = zero_copy::project_slice_buffer(&guard, |t| {
                &t.extra.val_offsets[..=extra_entry_count]
            });
            let val_offsets = OffsetBuffer::new(ScalarBuffer::<i32>::new(
                val_off_buf,
                0,
                extra_entry_count + 1,
            ));
            let val_bytes = zero_copy::project_byte_buffer(&guard, |t| &t.extra.val_bytes);
            let val_arr = StringArray::try_new(val_offsets, val_bytes, None)
                .expect("valid zero-copy extra val StringArray");

            let tag_arr = UInt8Array::new(
                ScalarBuffer::new(
                    zero_copy::project_slice_buffer(&guard, |t| &t.extra.tags[..extra_entry_count]),
                    0,
                    extra_entry_count,
                ),
                None,
            );

            let struct_arr = StructArray::try_new(
                self.extra_struct_fields.clone(),
                vec![Arc::new(key_dict), Arc::new(val_arr), Arc::new(tag_arr)],
                None,
            )
            .expect("valid zero-copy extra StructArray");

            let row_off_buf =
                zero_copy::project_slice_buffer(&guard, |t| &t.extra.row_offsets.0[..=len]);
            let row_offsets =
                OffsetBuffer::new(ScalarBuffer::<i32>::new(row_off_buf, 0, len + 1));
            let nulls = if extra_row_count == len {
                None
            } else {
                let valid_buf = zero_copy::project_byte_buffer(&guard, |t| {
                    &t.extra.row_valid.0[..bitmap_byte_len]
                });
                Some(NullBuffer::new(BooleanBuffer::new(valid_buf, 0, len)))
            };
            Arc::new(
                ListArray::try_new(
                    self.extra_item_field.clone(),
                    row_offsets,
                    Arc::new(struct_arr),
                    nulls,
                )
                .expect("valid zero-copy extra ListArray"),
            )
        } else {
            new_null_array(&self.extra_type, len)
        };
        cols.push(extra_col);

        // Drop local guard; only Arrow Buffers inside `batch` now pin `TileGuard`.
        drop(guard);

        let batch = RecordBatch::try_new(self.schema.clone(), cols).expect("valid zero-copy batch");
        self.total_rows += len;
        self.total_batches += 1;
        Ok(batch)
    }

    /// Convert a sealed tile into a zero-copy Arrow [`RecordBatch`].
    ///
    /// # Panics
    /// Panics if `tile` originated from a different [`SoaTilePool`].
    pub fn convert(&mut self, tile: Box<SoaTileData>) -> RecordBatch {
        self.try_convert(tile)
            .expect("SoaTileData origin mismatch in SoaTileArrowConverter")
    }

    /// Alias for [`Self::convert`]: convert a sealed tile into a zero-copy Arrow [`RecordBatch`].
    pub fn seal_to_record_batch(&mut self, tile: Box<SoaTileData>) -> RecordBatch {
        self.convert(tile)
    }
}

fn build_zero_copy_promoted_col(
    guard: &Arc<TileGuard>,
    col_idx: usize,
    len: usize,
    bitmap_byte_len: usize,
) -> ArrayRef {
    match &guard.tile_ref().promoted[col_idx] {
        SoaColumnBuf::U64 { count, .. } => {
            if *count == 0 {
                return new_null_array(&DataType::UInt64, len);
            }
            let nulls = if *count == len {
                None
            } else {
                let valid_buf = zero_copy::project_byte_buffer(guard, |t| match &t.promoted[col_idx] {
                    SoaColumnBuf::U64 { valid, .. } => &valid.0[..bitmap_byte_len],
                    _ => unreachable!(),
                });
                Some(NullBuffer::new(BooleanBuffer::new(valid_buf, 0, len)))
            };
            let values_buf = zero_copy::project_slice_buffer(guard, |t| match &t.promoted[col_idx] {
                SoaColumnBuf::U64 { values, .. } => &values.0[..len],
                _ => unreachable!(),
            });
            Arc::new(UInt64Array::new(ScalarBuffer::new(values_buf, 0, len), nulls))
        }
        SoaColumnBuf::I64 { count, .. } => {
            if *count == 0 {
                return new_null_array(&DataType::Int64, len);
            }
            let nulls = if *count == len {
                None
            } else {
                let valid_buf = zero_copy::project_byte_buffer(guard, |t| match &t.promoted[col_idx] {
                    SoaColumnBuf::I64 { valid, .. } => &valid.0[..bitmap_byte_len],
                    _ => unreachable!(),
                });
                Some(NullBuffer::new(BooleanBuffer::new(valid_buf, 0, len)))
            };
            let values_buf = zero_copy::project_slice_buffer(guard, |t| match &t.promoted[col_idx] {
                SoaColumnBuf::I64 { values, .. } => &values.0[..len],
                _ => unreachable!(),
            });
            Arc::new(Int64Array::new(ScalarBuffer::new(values_buf, 0, len), nulls))
        }
        SoaColumnBuf::F64 { count, .. } => {
            if *count == 0 {
                return new_null_array(&DataType::Float64, len);
            }
            let nulls = if *count == len {
                None
            } else {
                let valid_buf = zero_copy::project_byte_buffer(guard, |t| match &t.promoted[col_idx] {
                    SoaColumnBuf::F64 { valid, .. } => &valid.0[..bitmap_byte_len],
                    _ => unreachable!(),
                });
                Some(NullBuffer::new(BooleanBuffer::new(valid_buf, 0, len)))
            };
            let values_buf = zero_copy::project_slice_buffer(guard, |t| match &t.promoted[col_idx] {
                SoaColumnBuf::F64 { values, .. } => &values.0[..len],
                _ => unreachable!(),
            });
            Arc::new(Float64Array::new(
                ScalarBuffer::new(values_buf, 0, len),
                nulls,
            ))
        }
        SoaColumnBuf::Bool { count, .. } => {
            if *count == 0 {
                return new_null_array(&DataType::Boolean, len);
            }
            let nulls = if *count == len {
                None
            } else {
                let valid_buf = zero_copy::project_byte_buffer(guard, |t| match &t.promoted[col_idx] {
                    SoaColumnBuf::Bool { valid, .. } => &valid.0[..bitmap_byte_len],
                    _ => unreachable!(),
                });
                Some(NullBuffer::new(BooleanBuffer::new(valid_buf, 0, len)))
            };
            let bits_buf = zero_copy::project_byte_buffer(guard, |t| match &t.promoted[col_idx] {
                SoaColumnBuf::Bool { values, .. } => &values.0[..bitmap_byte_len],
                _ => unreachable!(),
            });
            Arc::new(BooleanArray::new(BooleanBuffer::new(bits_buf, 0, len), nulls))
        }
        SoaColumnBuf::Utf8(s) => {
            if s.count == 0 {
                return new_null_array(&DataType::Utf8, len);
            }
            let off_buf = zero_copy::project_slice_buffer(guard, |t| match &t.promoted[col_idx] {
                SoaColumnBuf::Utf8(col) => &col.offsets.0[..=len],
                _ => unreachable!(),
            });
            let offsets = OffsetBuffer::new(ScalarBuffer::<i32>::new(off_buf, 0, len + 1));
            let values = zero_copy::project_byte_buffer(guard, |t| match &t.promoted[col_idx] {
                SoaColumnBuf::Utf8(col) => &col.bytes,
                _ => unreachable!(),
            });
            let nulls = if s.count == len {
                None
            } else {
                let valid_buf = zero_copy::project_byte_buffer(guard, |t| match &t.promoted[col_idx] {
                    SoaColumnBuf::Utf8(col) => &col.valid.0[..bitmap_byte_len],
                    _ => unreachable!(),
                });
                Some(NullBuffer::new(BooleanBuffer::new(valid_buf, 0, len)))
            };
            Arc::new(
                StringArray::try_new(offsets, values, nulls).expect("valid zero-copy StringArray"),
            )
        }
    }
}

/// Deep-copy all Arrow buffers inside `data` into standalone heap-allocated
/// Arrow [`Buffer`]s, severing any custom-allocation `Arc<TileGuard>` pins.
fn detach_array_data(data: &ArrayData) -> ArrayData {
    let buffers: Vec<Buffer> = data
        .buffers()
        .iter()
        .map(|b| Buffer::from_slice_ref(b.as_slice()))
        .collect();
    let nulls = data.nulls().map(|n| {
        let copied = Buffer::from_slice_ref(n.buffer().as_slice());
        NullBuffer::new(BooleanBuffer::new(copied, n.offset(), n.len()))
    });
    let child_data: Vec<ArrayData> = data.child_data().iter().map(detach_array_data).collect();
    ArrayData::builder(data.data_type().clone())
        .len(data.len())
        .offset(data.offset())
        .buffers(buffers)
        .nulls(nulls)
        .child_data(child_data)
        .build()
        .expect("detached ArrayData remains valid")
}

/// Deep-copy all Arrow buffers in `batch` into standalone owned Arrow buffers,
/// severing any zero-copy [`SoaTilePool`] `TileGuard` pins immediately once the
/// source batch drops.
///
/// Intended for retaining sinks (such as Lance's active `MemTable`) that hold
/// batches past bounded write-pool budgets.
pub fn detach_record_batch(batch: &RecordBatch) -> RecordBatch {
    let cols: Vec<ArrayRef> = batch
        .columns()
        .iter()
        .map(|col| make_array(detach_array_data(&col.to_data())))
        .collect();
    RecordBatch::try_new(batch.schema(), cols).expect("detached RecordBatch matches schema")
}

/// Statistics returned when the continuous zero-copy Arrow consumer exits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ArrowConsumerStats {
    pub total_rows: usize,
    pub total_batches: usize,
    pub active_wire_bytes: usize,
    pub recycled_tiles: usize,
}

/// Alias for [`ArrowConsumerStats`].
pub type SoaConsumerStats = ArrowConsumerStats;

/// Handle to a background zero-copy Arrow consumer thread spawned by
/// [`spawn_arrow_consumer`].
pub struct ArrowConsumerHandle {
    handle: JoinHandle<ArrowConsumerStats>,
}

impl ArrowConsumerHandle {
    /// Wait for the background consumer thread to drain and exit.
    pub fn join(self) -> thread::Result<ArrowConsumerStats> {
        self.handle.join()
    }

    /// Return a reference to the underlying OS thread handle.
    pub fn thread(&self) -> &thread::Thread {
        self.handle.thread()
    }

    /// Returns `true` if the consumer thread has finished running.
    pub fn is_finished(&self) -> bool {
        self.handle.is_finished()
    }
}

/// Combine a required `Arc<RecordBatch>` consumer with a headroom-gated
/// optional [`BatchTapSender`] for use with [`spawn_arrow_consumer`] or
/// [`SoaTileArrowConverter`].
pub fn headroom_batch_tap<Req: FnMut(Arc<RecordBatch>)>(
    pool: Arc<SoaTilePool>,
    min_write_headroom: usize,
    mut required: Req,
    tap: BatchTapSender,
) -> impl FnMut(RecordBatch) {
    move |batch: RecordBatch| {
        let arc_batch = Arc::new(batch);
        required(Arc::clone(&arc_batch));
        tap.try_tap_if(&arc_batch, || pool.has_write_headroom(min_write_headroom));
    }
}

/// Combine a required owned-`RecordBatch` consumer with a headroom-gated
/// optional [`BatchTapSender`] for use with [`spawn_arrow_consumer`] or
/// [`SoaTileArrowConverter`].
pub fn headroom_owned_batch_tap<Req: FnMut(RecordBatch)>(
    pool: Arc<SoaTilePool>,
    min_write_headroom: usize,
    mut required: Req,
    tap: BatchTapSender,
) -> impl FnMut(RecordBatch) {
    move |batch: RecordBatch| {
        let arc_batch = Arc::new(batch);
        required((*arc_batch).clone());
        tap.try_tap_if(&arc_batch, || pool.has_write_headroom(min_write_headroom));
    }
}

struct AbortOnUnwind<'a> {
    pool: &'a SoaTilePool,
    armed: bool,
}

impl Drop for AbortOnUnwind<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.pool.abort();
        }
    }
}

/// Spawn a dedicated 1-core OS consumer thread converting sealed [`SoaTileData`]
/// tiles zero-copy into Arrow [`RecordBatch`]es.
///
/// If `on_batch` panics, the consumer automatically invokes [`SoaTilePool::abort`]
/// while unwinding so any blocked [`crate::DeliveryPolicy::Authoritative`]
/// producers wake up cleanly instead of stalling indefinitely.
pub fn spawn_arrow_consumer<F>(
    pool: Arc<SoaTilePool>,
    calibration: ClockCalibration,
    mut on_batch: F,
) -> ArrowConsumerHandle
where
    F: FnMut(RecordBatch) + Send + 'static,
{
    let handle = thread::spawn(move || {
        let mut abort_guard = AbortOnUnwind {
            pool: &pool,
            armed: true,
        };
        let mut converter = SoaTileArrowConverter::new(Arc::clone(&pool), calibration);
        while let Some(tile) = pool.recv_tile() {
            let batch = converter.seal_to_record_batch(tile);
            on_batch(batch);
        }
        abort_guard.armed = false;
        ArrowConsumerStats {
            total_rows: converter.total_rows(),
            total_batches: converter.total_batches(),
            active_wire_bytes: converter.active_wire_bytes(),
            recycled_tiles: pool.recycled_tiles(),
        }
    });
    ArrowConsumerHandle { handle }
}
