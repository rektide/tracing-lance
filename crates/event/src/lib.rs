//! Deferred-work 64-byte `Copy` event model (`EventSlot<S>`), pluggable
//! [`Clock`], paired `rtrb<u8>` spill encoding/decoding, and zero-`Registry`
//! [`DirectSite`] descriptors.
//!
//! Zero dependency on `tracing` or `arrow` — both `trace-capture` (`tracing`
//! front-end) and direct emitters implement [`SiteDescriptor`] so every
//! downstream processor works uniformly over both!

pub mod clock;

pub use clock::{Clock, ClockCalibration, ClockUnit, InstantClock, NoClock, WallClock};
use std::{
    cell::Cell,
    sync::atomic::{AtomicU32, Ordering},
};
use trace_lease::SpillSized;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Kind {
    Open = 0,
    Record = 1,
    Enter = 2,
    Exit = 3,
    Event = 4,
    Close = 5,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ScalarTag {
    Empty = 0,
    U64 = 1,
    I64 = 2,
    F64 = 3,
    Bool = 4,
}

/// Wire tag inside the paired `rtrb<u8>` spill stream:
/// `[field_idx: u8, SpillTag: u8, len_lo: u8, len_hi: u8, <len bytes...>]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum SpillTag {
    U64 = 1,
    I64 = 2,
    F64 = 3,
    Bool = 4,
    Utf8 = 5,
    Bytes = 6,
}

impl SpillTag {
    #[inline]
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::U64),
            2 => Some(Self::I64),
            3 => Some(Self::F64),
            4 => Some(Self::Bool),
            5 => Some(Self::Utf8),
            6 => Some(Self::Bytes),
            _ => None,
        }
    }
}

/// Exact 64-byte (`Copy`, zero-drop, 1 cache line) event slot.
///
/// `stamp` packs `(originating_thread_idx: u16 << 48) | ordinal: u48`, making
/// the originating thread of any span (`related >> 48`) available to downstream
/// processors with zero coordination.
#[repr(C, align(64))]
#[derive(Clone, Copy, Debug)]
pub struct EventSlot<S: Copy> {
    pub site: S,
    pub timestamp: u64,
    pub stamp: u64,
    /// `parent` span key on `Open`/`Event`; `subject` span key on `Record`/`Enter`/`Exit`/`Close`.
    pub related: u64,
    pub v0: u64,
    pub v1: u64,
    pub spill_bytes: u16,
    pub spill_fields: u8,
    pub kind: Kind,
    pub idx0: u8,
    pub tag0: ScalarTag,
    pub idx1: u8,
    pub tag1: ScalarTag,
    pub count: u8,
    pub _pad: [u8; 7],
}

const _: () = assert!(size_of::<EventSlot<&'static DirectSite>>() == 64);

impl<S: Copy> SpillSized for EventSlot<S> {
    #[inline]
    fn spill_bytes(&self) -> usize {
        usize::from(self.spill_bytes)
    }
}

/// Read-only static callsite descriptor implemented by both `tracing::Metadata`
/// (in `trace-capture`) and [`DirectSite`] (for direct non-`tracing` emitters).
pub trait SiteDescriptor: Copy + Send + Sync + 'static {
    fn ptr_key(self) -> usize;
    fn target_name(self) -> (&'static str, &'static str);
    fn level_u8(self) -> u8;
    fn for_each_field(self, f: impl FnMut(usize, &'static str));
    #[inline]
    fn source_location(self) -> (Option<&'static str>, Option<u32>) {
        (None, None)
    }
}

/// Static descriptor for ultra-low-latency direct non-`tracing` emitters.
#[derive(Debug)]
pub struct DirectSite {
    pub target: &'static str,
    pub name: &'static str,
    pub level: u8,
    pub fields: &'static [&'static str],
}

impl SiteDescriptor for &'static DirectSite {
    #[inline]
    fn ptr_key(self) -> usize {
        std::ptr::from_ref(self) as usize
    }
    #[inline]
    fn target_name(self) -> (&'static str, &'static str) {
        (self.target, self.name)
    }
    #[inline]
    fn level_u8(self) -> u8 {
        self.level
    }
    fn for_each_field(self, mut f: impl FnMut(usize, &'static str)) {
        for (idx, &name) in self.fields.iter().enumerate() {
            f(idx, name);
        }
    }
}

#[inline]
pub fn push_spill_field(buf: &mut Vec<u8>, field_idx: u8, tag: SpillTag, payload: &[u8]) -> bool {
    let Ok(len) = u16::try_from(payload.len()) else {
        return false;
    };
    if buf.len() + 4 + payload.len() > usize::from(u16::MAX) {
        return false;
    }
    buf.push(field_idx);
    buf.push(tag as u8);
    buf.extend_from_slice(&len.to_le_bytes());
    buf.extend_from_slice(payload);
    true
}

#[inline]
pub fn decode_spill_fields<'a>(
    mut bytes: &'a [u8],
    mut f: impl FnMut(u8, SpillTag, &'a [u8]),
) {
    while bytes.len() >= 4 {
        let field_idx = bytes[0];
        let Some(tag) = SpillTag::from_u8(bytes[1]) else {
            break;
        };
        let len = usize::from(u16::from_le_bytes([bytes[2], bytes[3]]));
        bytes = &bytes[4..];
        if bytes.len() < len {
            break;
        }
        let (val, rest) = bytes.split_at(len);
        bytes = rest;
        f(field_idx, tag, val);
    }
}

static NEXT_THREAD_IDX: AtomicU32 = AtomicU32::new(1);

const ORDINAL_MASK: u64 = 0x0000_FFFF_FFFF_FFFF;

#[cold]
fn alloc_thread_prefix() -> u64 {
    loop {
        let raw = NEXT_THREAD_IDX.fetch_add(1, Ordering::Relaxed) & 0xFFFF;
        if raw != 0 {
            return u64::from(raw) << 48;
        }
    }
}

thread_local! {
    static THREAD_PREFIX: Cell<u64> = Cell::new(alloc_thread_prefix());
    static ORDINAL: Cell<u64> = const { Cell::new(0) };
}

#[inline]
pub fn next_stamp() -> u64 {
    ORDINAL.with(|c| {
        let cur = c.get();
        let (tid, ord) = if cur < ORDINAL_MASK {
            let next = cur + 1;
            c.set(next);
            (THREAD_PREFIX.with(Cell::get), next)
        } else {
            let fresh_tid = alloc_thread_prefix();
            THREAD_PREFIX.with(|t| t.set(fresh_tid));
            c.set(1);
            (fresh_tid, 1)
        };
        tid | ord
    })
}

/// Test-only helper to jump the current thread's 48-bit stamp ordinal to a
/// deterministic boundary (e.g. `0`, `(1 << 36) - 1`, `1 << 36`, or `0xFFFF_FFFF_FFFF`).
#[doc(hidden)]
pub fn set_thread_ordinal_for_test(ordinal: u64) {
    ORDINAL.with(|c| c.set(ordinal & ORDINAL_MASK));
}

#[inline]
pub fn stamp_thread_idx(stamp: u64) -> u16 {
    (stamp >> 48) as u16
}

/// Construct a direct 2-scalar `EventSlot<&'static DirectSite>` with zero allocations.
#[inline]
pub fn direct_event_2(
    site: &'static DirectSite,
    clock: &impl Clock,
    kind: Kind,
    related: u64,
    (idx0, tag0, v0): (u8, ScalarTag, u64),
    (idx1, tag1, v1): (u8, ScalarTag, u64),
) -> EventSlot<&'static DirectSite> {
    EventSlot {
        site,
        timestamp: clock.now(),
        stamp: next_stamp(),
        related,
        v0,
        v1,
        spill_bytes: 0,
        spill_fields: 0,
        kind,
        idx0,
        tag0,
        idx1,
        tag1,
        count: 2,
        _pad: [0; 7],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn next_stamp_rotates_thread_prefix_at_48_bit_ordinal_boundary() {
        let handle = std::thread::spawn(|| {
            set_thread_ordinal_for_test(0);
            let s1 = next_stamp();
            let tid1 = stamp_thread_idx(s1);
            assert_eq!(s1 & ORDINAL_MASK, 1);
            assert_ne!(tid1, 0);

            set_thread_ordinal_for_test((1u64 << 36) - 1);
            let s_hi = next_stamp();
            assert_eq!(stamp_thread_idx(s_hi), tid1);
            assert_eq!(s_hi & ORDINAL_MASK, 1u64 << 36);

            set_thread_ordinal_for_test(ORDINAL_MASK - 1);
            let s_max = next_stamp();
            assert_eq!(stamp_thread_idx(s_max), tid1);
            assert_eq!(s_max & ORDINAL_MASK, ORDINAL_MASK);

            let s_rot = next_stamp();
            let tid2 = stamp_thread_idx(s_rot);
            assert_ne!(tid2, 0);
            assert_ne!(
                tid2, tid1,
                "reaching 48-bit ordinal ceiling must rotate to a fresh thread prefix"
            );
            assert_eq!(s_rot & ORDINAL_MASK, 1);
            assert_ne!(s_rot, s1);
        });
        handle.join().expect("thread panicked");
    }
}
