//! Isolated zero-copy Arrow `Buffer` construction over an immutable `Arc<TileGuard>`.

use crate::soa_pool::TileGuard;
use arrow_buffer::{Buffer, alloc::Allocation};
use std::{ptr::NonNull, sync::Arc};

/// Construct a zero-copy Arrow [`Buffer`] referencing an immutable slice inside
/// `guard`, retaining an `Arc<dyn Allocation>` clone so the backing
/// [`SoaTileData`](crate::soa_pool::SoaTileData) cannot be recycled until every
/// Arrow `Buffer`, `Array`, and `RecordBatch` referencing it has dropped.
#[inline]
pub(crate) fn slice_buffer<T>(guard: &Arc<TileGuard>, slice: &[T]) -> Buffer {
    let byte_len = std::mem::size_of_val(slice);
    let owner: Arc<dyn Allocation> = Arc::clone(guard) as Arc<dyn Allocation>;
    if byte_len == 0 {
        let ptr = NonNull::<u8>::dangling();
        // SAFETY: `byte_len == 0` requires no dereference; `owner` still pins
        // `TileGuard` for consistent lifecycle tracking.
        return unsafe { Buffer::from_custom_allocation(ptr, 0, owner) };
    }
    let ptr = NonNull::new(slice.as_ptr().cast::<u8>().cast_mut())
        .expect("non-empty slice has non-null pointer");
    // SAFETY:
    // 1. `slice` points to initialized, heap-backed memory inside `guard`'s
    //    `Box<SoaTileData>` spanning `byte_len` bytes.
    // 2. While any `Arc<TileGuard>` exists, `Box<SoaTileData>` is strictly
    //    immutable and never mutated or reallocated.
    // 3. `owner` holds a strong `Arc` ref to `TileGuard`, so `TileGuard::drop`
    //    (which resets and returns the tile to `SoaTilePool`) runs only after
    //    the final Arrow `Buffer` drops.
    unsafe { Buffer::from_custom_allocation(ptr, byte_len, owner) }
}
