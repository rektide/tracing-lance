//! Isolated owner-projected zero-copy Arrow `Buffer` construction over an
//! immutable `Arc<TileGuard>`.

use crate::pool::{SoaTileData, TileGuard};
use arrow_buffer::{ArrowNativeType, Buffer, alloc::Allocation};
use std::{ptr::NonNull, sync::Arc};

/// Construct a zero-copy Arrow [`Buffer`] over an initialized primitive slice
/// projected directly from `guard`'s owned [`SoaTileData`].
///
/// The higher-ranked projection `for<'a> FnOnce(&'a SoaTileData) -> &'a [T]`
/// structurally prevents pairing a slice from another tile or stack frame with
/// `guard`. The returned `Buffer` retains an `Arc<dyn Allocation>` clone so the
/// backing tile cannot be recycled until every Arrow `Buffer`, `Array`, and
/// `RecordBatch` referencing it has dropped.
#[inline]
pub(crate) fn project_slice_buffer<T: ArrowNativeType>(
    guard: &Arc<TileGuard>,
    project: impl for<'a> FnOnce(&'a SoaTileData) -> &'a [T],
) -> Buffer {
    let slice = project(guard.tile_ref());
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
    // 1. `slice` is projected directly from `guard.tile_ref()` (an immutable
    //    `Box<SoaTileData>`) and `T: ArrowNativeType` is initialized plain data.
    // 2. While any `Arc<TileGuard>` exists, `Box<SoaTileData>` and its owned
    //    heap allocations (`Vec` buffers, boxed arrays) are strictly immutable.
    // 3. `owner` holds a strong `Arc` ref to `TileGuard`, so `TileGuard::drop`
    //    runs only after the final Arrow `Buffer` drops.
    unsafe { Buffer::from_custom_allocation(ptr, byte_len, owner) }
}

/// Construct a zero-copy Arrow [`Buffer`] over a byte slice (bitmaps or UTF-8
/// arenas) projected directly from `guard`'s owned [`SoaTileData`].
#[inline]
pub(crate) fn project_byte_buffer(
    guard: &Arc<TileGuard>,
    project: impl for<'a> FnOnce(&'a SoaTileData) -> &'a [u8],
) -> Buffer {
    project_slice_buffer(guard, project)
}
