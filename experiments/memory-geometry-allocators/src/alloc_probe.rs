//! Rust 1.101+ mainline `std::alloc::Allocator` & `bumpalo` spill/staging probe.
//!
//! # Rust 1.101+ Stability Finding (Empirically Verified on `rustc 1.102.0-nightly`)
//! This module compiles with **ZERO `#![feature(...)]` attributes**:
//! `std::alloc::{Allocator, AllocError, Global}`, `Vec::new_in`,
//! `Vec::with_capacity_in`, `Box::new_in`, and `Vec::into_boxed_slice` are all
//! stable on this toolchain (enabling `#![feature(allocator_api)]` emits a
//! `stable_features` warning noting partial stabilization since 1.100.0).
//!
//! Compares 6 string-spill staging strategies on Workload C (3-string HTTP):
//! 1. Fresh `std::vec::Vec<u8>` (global allocator per event)
//! 2. Reused TLS-style `std::vec::Vec<u8>` (`SPILL_SCRATCH` 2-copy baseline)
//! 3. `Vec::new_in(&SlabAlloc)` (Rust 1.101+ mainline `std::alloc::Allocator`)
//! 4. `Vec::new_in(&bumpalo::Bump)` (`std::vec::Vec` + `bumpalo`'s `Allocator` impl)
//! 5. `bumpalo::collections::Vec::new_in(&bump)`
//! 6. Zero-staging single-pass direct write into 64 KiB unified [`ByteSlab`]

use crate::{SAMPLE_METHODS, SAMPLE_ROUTES, SAMPLE_USER_AGENTS};
use bumpalo::Bump;
use std::hint::black_box;
use std::time::Instant;
use trace_event::SpillTag;

pub use slab_impl::{SlabAlloc, SlabAllocStats};

#[allow(unsafe_code)]
mod slab_impl {
    use std::alloc::{AllocError, Allocator, Global, Layout};
    use std::cell::Cell;
    use std::num::NonZeroUsize;
    use std::ptr::{self, NonNull};

    /// Runtime statistics for [`SlabAlloc`].
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    pub struct SlabAllocStats {
        pub slab_allocs: usize,
        pub global_fallbacks: usize,
        pub in_place_grows: usize,
        pub peak_bytes: usize,
    }

    /// Reusable per-batch bump-arena allocator implementing Rust 1.101+
    /// mainline [`std::alloc::Allocator`] with zero `#![feature(...)]` gates.
    ///
    /// - Fast path: O(1) pointer bump inside a pre-allocated 64-byte-aligned slab.
    /// - Supports zero-copy in-place `grow` when extending the top-of-bump `Vec`.
    /// - Overflow path: cleanly falls back to [`std::alloc::Global`] and frees
    ///   fallback allocations accurately on `deallocate`.
    /// - Safety: `reset(&mut self)` requires `&mut self`, so Rust's borrow checker
    ///   statically prevents resetting while any `Vec<T, &SlabAlloc>` or
    ///   `Box<T, &SlabAlloc>` still borrows the arena.
    pub struct SlabAlloc {
        base: NonNull<u8>,
        cap: usize,
        backing_layout: Layout,
        offset: Cell<usize>,
        slab_allocs: Cell<usize>,
        global_fallbacks: Cell<usize>,
        in_place_grows: Cell<usize>,
        peak_bytes: Cell<usize>,
    }

    impl SlabAlloc {
        /// Allocate a reusable 64-byte-aligned slab of `capacity` bytes.
        pub fn new(capacity: usize) -> Self {
            let cap = capacity.max(64);
            let backing_layout = Layout::from_size_align(cap, 64).expect("valid slab layout");
            let raw = Global
                .allocate(backing_layout)
                .expect("SlabAlloc backing allocation failed");
            Self {
                base: raw.cast::<u8>(),
                cap,
                backing_layout,
                offset: Cell::new(0),
                slab_allocs: Cell::new(0),
                global_fallbacks: Cell::new(0),
                in_place_grows: Cell::new(0),
                peak_bytes: Cell::new(0),
            }
        }

        /// Reset the bump pointer to 0 in O(1).
        ///
        /// Taking `&mut self` statically guarantees no live containers borrowing
        /// `&SlabAlloc` exist when the arena is rewound.
        #[inline]
        pub fn reset(&mut self) {
            self.offset.set(0);
        }

        /// Current bytes consumed in the slab.
        #[inline]
        pub fn used_bytes(&self) -> usize {
            self.offset.get()
        }

        /// Capacity of the backing slab in bytes.
        #[inline]
        pub fn capacity(&self) -> usize {
            self.cap
        }

        /// Snapshot allocation statistics.
        pub fn stats(&self) -> SlabAllocStats {
            SlabAllocStats {
                slab_allocs: self.slab_allocs.get(),
                global_fallbacks: self.global_fallbacks.get(),
                in_place_grows: self.in_place_grows.get(),
                peak_bytes: self.peak_bytes.get(),
            }
        }

        #[inline]
        fn contains(&self, ptr: NonNull<u8>) -> bool {
            let start = self.base.addr().get();
            let p = ptr.addr().get();
            p >= start && p < start + self.cap
        }

        #[inline]
        fn alloc_from_slab(&self, layout: Layout) -> Option<NonNull<[u8]>> {
            let cur = self.offset.get();
            let align = layout.align();
            let aligned = (cur + align - 1) & !(align - 1);
            let end = aligned.checked_add(layout.size())?;
            if end > self.cap {
                return None;
            }
            self.offset.set(end);
            self.slab_allocs.set(self.slab_allocs.get() + 1);
            if end > self.peak_bytes.get() {
                self.peak_bytes.set(end);
            }
            // SAFETY: `aligned + layout.size() <= self.cap` and `self.base` is
            // 64-byte aligned (if `align > 64`, we verify pointer alignment below).
            let ptr = unsafe { self.base.add(aligned) };
            if !ptr.addr().get().is_multiple_of(align) {
                // Rare >64B alignment fallback.
                self.offset.set(cur);
                return None;
            }
            Some(NonNull::slice_from_raw_parts(ptr, layout.size()))
        }
    }

    impl Drop for SlabAlloc {
        fn drop(&mut self) {
            // SAFETY: `self.base` was allocated via `Global.allocate(self.backing_layout)`.
            unsafe {
                Global.deallocate(self.base, self.backing_layout);
            }
        }
    }

    // SAFETY:
    // - `allocate` returns valid, aligned, non-overlapping slices either within
    //   `self.base..self.base+self.cap` (valid until `&mut self` reset/drop) or
    //   via `Global`.
    // - `deallocate` / `grow` / `shrink` accurately distinguish slab pointers
    //   from `Global` fallback pointers via `self.contains(ptr)`.
    unsafe impl Allocator for &SlabAlloc {
        #[inline]
        fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
            if layout.size() == 0 {
                let ptr = NonNull::without_provenance(
                    NonZeroUsize::new(layout.align()).expect("layout align is non-zero"),
                );
                return Ok(NonNull::slice_from_raw_parts(ptr, 0));
            }
            if let Some(slice) = self.alloc_from_slab(layout) {
                return Ok(slice);
            }
            self.global_fallbacks.set(self.global_fallbacks.get() + 1);
            Global.allocate(layout)
        }

        #[inline]
        unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
            if layout.size() == 0 {
                return;
            }
            if self.contains(ptr) {
                // Rewind bump pointer if deallocating the top-most allocation (LIFO).
                let start = self.base.addr().get();
                let rel_end = (ptr.addr().get() - start) + layout.size();
                if rel_end == self.offset.get() {
                    self.offset.set(ptr.addr().get() - start);
                }
            } else {
                // SAFETY: `ptr` was allocated via `Global` fallback with `layout`.
                unsafe { Global.deallocate(ptr, layout) };
            }
        }

        #[inline]
        unsafe fn grow(
            &self,
            ptr: NonNull<u8>,
            old_layout: Layout,
            new_layout: Layout,
        ) -> Result<NonNull<[u8]>, AllocError> {
            debug_assert!(new_layout.size() >= old_layout.size());
            if old_layout.size() == 0 {
                return self.allocate(new_layout);
            }
            // Fast path: extend the top-of-bump allocation in-place with zero copy!
            if self.contains(ptr) && ptr.addr().get().is_multiple_of(new_layout.align()) {
                let start = self.base.addr().get();
                let rel_start = ptr.addr().get() - start;
                let rel_old_end = rel_start + old_layout.size();
                if rel_old_end == self.offset.get()
                    && let Some(rel_new_end) = rel_start.checked_add(new_layout.size())
                    && rel_new_end <= self.cap
                {
                    self.offset.set(rel_new_end);
                    self.in_place_grows.set(self.in_place_grows.get() + 1);
                    if rel_new_end > self.peak_bytes.get() {
                        self.peak_bytes.set(rel_new_end);
                    }
                    return Ok(NonNull::slice_from_raw_parts(ptr, new_layout.size()));
                }
            }
            let new_ptr = self.allocate(new_layout)?;
            // SAFETY: Both pointers are valid for `old_layout.size()` bytes and non-overlapping.
            unsafe {
                ptr::copy_nonoverlapping(ptr.as_ptr(), new_ptr.as_ptr().cast::<u8>(), old_layout.size());
                self.deallocate(ptr, old_layout);
            }
            Ok(new_ptr)
        }

        #[inline]
        unsafe fn shrink(
            &self,
            ptr: NonNull<u8>,
            old_layout: Layout,
            new_layout: Layout,
        ) -> Result<NonNull<[u8]>, AllocError> {
            debug_assert!(new_layout.size() <= old_layout.size());
            if new_layout.size() == 0 {
                // SAFETY: caller guarantees `ptr` matches `old_layout`.
                unsafe { self.deallocate(ptr, old_layout) };
                return self.allocate(new_layout);
            }
            if self.contains(ptr) && ptr.addr().get().is_multiple_of(new_layout.align()) {
                let start = self.base.addr().get();
                let rel_start = ptr.addr().get() - start;
                if rel_start + old_layout.size() == self.offset.get() {
                    self.offset.set(rel_start + new_layout.size());
                }
                return Ok(NonNull::slice_from_raw_parts(ptr, new_layout.size()));
            }
            // SAFETY: `ptr` came from `Global` fallback or needs realignment.
            unsafe { Global.shrink(ptr, old_layout, new_layout) }
        }
    }
}

/// Measured result for one spill-staging strategy.
#[derive(Clone, Debug)]
pub struct StagingProbeResult {
    pub name: &'static str,
    pub events: usize,
    pub elapsed_ns: u64,
    pub ns_per_event: f64,
    pub total_bytes: usize,
    pub checksum: u64,
    pub note: String,
}

#[inline]
fn encode_three_strings_into_std_vec<A: std::alloc::Allocator>(
    buf: &mut Vec<u8, A>,
    route: &str,
    method: &str,
    ua: &str,
) {
    for (idx, s) in [(0u8, route), (1u8, method), (2u8, ua)] {
        let b = s.as_bytes();
        let len = b.len() as u16;
        buf.push(idx);
        buf.push(SpillTag::Utf8 as u8);
        buf.extend_from_slice(&len.to_le_bytes());
        buf.extend_from_slice(b);
    }
}

#[inline]
fn encode_three_strings_into_bump_vec(
    buf: &mut bumpalo::collections::Vec<'_, u8>,
    route: &str,
    method: &str,
    ua: &str,
) {
    for (idx, s) in [(0u8, route), (1u8, method), (2u8, ua)] {
        let b = s.as_bytes();
        let len = b.len() as u16;
        buf.push(idx);
        buf.push(SpillTag::Utf8 as u8);
        buf.extend_from_slice(&len.to_le_bytes());
        buf.extend_from_slice(b);
    }
}

#[inline]
fn write_three_strings_direct(dst: &mut [u8], pos: usize, route: &str, method: &str, ua: &str) -> usize {
    let mut p = pos;
    for (idx, s) in [(0u8, route), (1u8, method), (2u8, ua)] {
        let b = s.as_bytes();
        let len = b.len() as u16;
        dst[p] = idx;
        dst[p + 1] = SpillTag::Utf8 as u8;
        dst[p + 2..p + 4].copy_from_slice(&len.to_le_bytes());
        p += 4;
        dst[p..p + b.len()].copy_from_slice(b);
        p += b.len();
    }
    p
}

#[inline]
fn http_sample(i: usize) -> (&'static str, &'static str, &'static str) {
    (
        SAMPLE_ROUTES[i & (SAMPLE_ROUTES.len() - 1)],
        SAMPLE_METHODS[i & (SAMPLE_METHODS.len() - 1)],
        SAMPLE_USER_AGENTS[i & (SAMPLE_USER_AGENTS.len() - 1)],
    )
}

/// Run all 6 spill-staging allocator strategies over `total_events` Workload C events
/// (grouped into `batch_size = 1024` batches, copying staged bytes into a 64 KiB
/// simulated destination slab for strategies 1-5 vs. writing directly in 1 pass for strategy 6).
pub fn run_staging_probe(total_events: usize) -> Vec<StagingProbeResult> {
    const BATCH: usize = 1024;
    const DST_CAP: usize = 256 * 1024;
    let mut dst_ring = vec![0u8; DST_CAP];
    let mut results = Vec::with_capacity(6);

    // 1. Fresh std::vec::Vec<u8> (global allocator per event) + copy to ring
    {
        let start = Instant::now();
        let mut total_bytes = 0usize;
        let mut checksum = 0u64;
        let mut dst_pos = 0usize;
        for i in 0..total_events {
            let (r, m, u) = http_sample(i);
            let mut v = Vec::with_capacity(128);
            encode_three_strings_into_std_vec(&mut v, r, m, u);
            if dst_pos + v.len() > dst_ring.len() {
                checksum = checksum.wrapping_add(u64::from(dst_ring[dst_pos.saturating_sub(1)]));
                dst_pos = 0;
            }
            dst_ring[dst_pos..dst_pos + v.len()].copy_from_slice(&v);
            dst_pos += v.len();
            total_bytes += v.len();
        }
        checksum = checksum.wrapping_add(u64::from(dst_ring[dst_pos.saturating_sub(1)]));
        let elapsed_ns = start.elapsed().as_nanos() as u64;
        results.push(StagingProbeResult {
            name: "1. Vec<u8> fresh (Global alloc)",
            events: total_events,
            elapsed_ns,
            ns_per_event: elapsed_ns as f64 / total_events as f64,
            total_bytes: black_box(total_bytes),
            checksum: black_box(checksum),
            note: "1 malloc+free + 2 copies / event".to_owned(),
        });
    }

    // 2. Reused TLS-style Vec<u8> (current SPILL_SCRATCH 2-copy baseline)
    {
        let start = Instant::now();
        let mut total_bytes = 0usize;
        let mut checksum = 0u64;
        let mut dst_pos = 0usize;
        let mut scratch = Vec::with_capacity(512);
        for i in 0..total_events {
            let (r, m, u) = http_sample(i);
            scratch.clear();
            encode_three_strings_into_std_vec(&mut scratch, r, m, u);
            if dst_pos + scratch.len() > dst_ring.len() {
                checksum = checksum.wrapping_add(u64::from(dst_ring[dst_pos.saturating_sub(1)]));
                dst_pos = 0;
            }
            dst_ring[dst_pos..dst_pos + scratch.len()].copy_from_slice(&scratch);
            dst_pos += scratch.len();
            total_bytes += scratch.len();
        }
        checksum = checksum.wrapping_add(u64::from(dst_ring[dst_pos.saturating_sub(1)]));
        let elapsed_ns = start.elapsed().as_nanos() as u64;
        results.push(StagingProbeResult {
            name: "2. Vec<u8> reused (SPILL_SCRATCH)",
            events: total_events,
            elapsed_ns,
            ns_per_event: elapsed_ns as f64 / total_events as f64,
            total_bytes: black_box(total_bytes),
            checksum: black_box(checksum),
            note: "0 mallocs, 2 copies / event".to_owned(),
        });
    }

    // 3. Rust 1.101+ mainline std::alloc::Allocator: Vec::with_capacity_in(&slab)
    {
        let mut slab = SlabAlloc::new(256 * 1024);
        let start = Instant::now();
        let mut total_bytes = 0usize;
        let mut checksum = 0u64;
        let mut dst_pos = 0usize;
        let mut idx = 0usize;
        while idx < total_events {
            let end = (idx + BATCH).min(total_events);
            {
                let mut staged: Vec<Box<[u8], &SlabAlloc>, &SlabAlloc> =
                    Vec::with_capacity_in(end - idx, &slab);
                for i in idx..end {
                    let (r, m, u) = http_sample(i);
                    let mut v: Vec<u8, &SlabAlloc> = Vec::with_capacity_in(128, &slab);
                    encode_three_strings_into_std_vec(&mut v, r, m, u);
                    staged.push(v.into_boxed_slice());
                }
                for item in &staged {
                    if dst_pos + item.len() > dst_ring.len() {
                        checksum =
                            checksum.wrapping_add(u64::from(dst_ring[dst_pos.saturating_sub(1)]));
                        dst_pos = 0;
                    }
                    dst_ring[dst_pos..dst_pos + item.len()].copy_from_slice(item);
                    dst_pos += item.len();
                    total_bytes += item.len();
                }
            }
            slab.reset();
            idx = end;
        }
        checksum = checksum.wrapping_add(u64::from(dst_ring[dst_pos.saturating_sub(1)]));
        let elapsed_ns = start.elapsed().as_nanos() as u64;
        let st = slab.stats();
        results.push(StagingProbeResult {
            name: "3. Vec::new_in(&SlabAlloc) [1.101+]",
            events: total_events,
            elapsed_ns,
            ns_per_event: elapsed_ns as f64 / total_events as f64,
            total_bytes: black_box(total_bytes),
            checksum: black_box(checksum),
            note: format!(
                "slab_allocs={} fallbacks={} peak={}B",
                st.slab_allocs, st.global_fallbacks, st.peak_bytes
            ),
        });
    }

    // 4. bumpalo::Bump via std::alloc::Allocator (Vec::with_capacity_in(&bump))
    {
        let mut bump = Bump::with_capacity(256 * 1024);
        let start = Instant::now();
        let mut total_bytes = 0usize;
        let mut checksum = 0u64;
        let mut dst_pos = 0usize;
        let mut idx = 0usize;
        while idx < total_events {
            let end = (idx + BATCH).min(total_events);
            {
                let mut staged: Vec<Box<[u8], &Bump>, &Bump> =
                    Vec::with_capacity_in(end - idx, &bump);
                for i in idx..end {
                    let (r, m, u) = http_sample(i);
                    let mut v: Vec<u8, &Bump> = Vec::with_capacity_in(128, &bump);
                    encode_three_strings_into_std_vec(&mut v, r, m, u);
                    staged.push(v.into_boxed_slice());
                }
                for item in &staged {
                    if dst_pos + item.len() > dst_ring.len() {
                        checksum =
                            checksum.wrapping_add(u64::from(dst_ring[dst_pos.saturating_sub(1)]));
                        dst_pos = 0;
                    }
                    dst_ring[dst_pos..dst_pos + item.len()].copy_from_slice(item);
                    dst_pos += item.len();
                    total_bytes += item.len();
                }
            }
            bump.reset();
            idx = end;
        }
        checksum = checksum.wrapping_add(u64::from(dst_ring[dst_pos.saturating_sub(1)]));
        let elapsed_ns = start.elapsed().as_nanos() as u64;
        results.push(StagingProbeResult {
            name: "4. Vec::new_in(&bumpalo::Bump)",
            events: total_events,
            elapsed_ns,
            ns_per_event: elapsed_ns as f64 / total_events as f64,
            total_bytes: black_box(total_bytes),
            checksum: black_box(checksum),
            note: "std Vec via bumpalo allocator_api".to_owned(),
        });
    }

    // 5. bumpalo::collections::Vec::with_capacity_in
    {
        let mut bump = Bump::with_capacity(256 * 1024);
        let start = Instant::now();
        let mut total_bytes = 0usize;
        let mut checksum = 0u64;
        let mut dst_pos = 0usize;
        let mut idx = 0usize;
        while idx < total_events {
            let end = (idx + BATCH).min(total_events);
            {
                let mut staged = bumpalo::collections::Vec::with_capacity_in(end - idx, &bump);
                for i in idx..end {
                    let (r, m, u) = http_sample(i);
                    let mut v = bumpalo::collections::Vec::with_capacity_in(128, &bump);
                    encode_three_strings_into_bump_vec(&mut v, r, m, u);
                    staged.push(v.into_bump_slice());
                }
                for item in &staged {
                    if dst_pos + item.len() > dst_ring.len() {
                        checksum =
                            checksum.wrapping_add(u64::from(dst_ring[dst_pos.saturating_sub(1)]));
                        dst_pos = 0;
                    }
                    dst_ring[dst_pos..dst_pos + item.len()].copy_from_slice(item);
                    dst_pos += item.len();
                    total_bytes += item.len();
                }
            }
            bump.reset();
            idx = end;
        }
        checksum = checksum.wrapping_add(u64::from(dst_ring[dst_pos.saturating_sub(1)]));
        let elapsed_ns = start.elapsed().as_nanos() as u64;
        results.push(StagingProbeResult {
            name: "5. bumpalo::collections::Vec",
            events: total_events,
            elapsed_ns,
            ns_per_event: elapsed_ns as f64 / total_events as f64,
            total_bytes: black_box(total_bytes),
            checksum: black_box(checksum),
            note: "bumpalo Vec + into_bump_slice".to_owned(),
        });
    }

    // 6. Zero-staging single-pass write directly into unified Byte-Slab!
    {
        let start = Instant::now();
        let mut total_bytes = 0usize;
        let mut checksum = 0u64;
        let mut dst_pos = 0usize;
        for i in 0..total_events {
            let (r, m, u) = http_sample(i);
            let needed = (4 + r.len()) + (4 + m.len()) + (4 + u.len());
            if dst_pos + needed > dst_ring.len() {
                checksum = checksum.wrapping_add(u64::from(dst_ring[dst_pos.saturating_sub(1)]));
                dst_pos = 0;
            }
            dst_pos = write_three_strings_direct(&mut dst_ring, dst_pos, r, m, u);
            total_bytes += needed;
        }
        checksum = checksum.wrapping_add(u64::from(dst_ring[dst_pos.saturating_sub(1)]));
        let elapsed_ns = start.elapsed().as_nanos() as u64;
        results.push(StagingProbeResult {
            name: "6. ByteSlab 1-pass (zero staging)",
            events: total_events,
            elapsed_ns,
            ns_per_event: elapsed_ns as f64 / total_events as f64,
            total_bytes: black_box(total_bytes),
            checksum: black_box(checksum),
            note: "0 mallocs, 0 staging, 1 copy / event".to_owned(),
        });
    }

    results
}
