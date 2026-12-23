//! Isolated `unsafe` boundary for `MAP_SHARED` / `memfd_create` shared-memory
//! mappings, bounds-checked volatile/atomic primitives, and `SIGKILL` delivery.
//!
//! # Soundness Model
//! Shared memory may be concurrently mutated (or corrupted/truncated during a
//! crash) by another OS process. Therefore this module **never** constructs
//! `&[u8]` or `&mut [u8]` references into mapped memory; every cross-process
//! read and write goes through bounds-checked atomic operations or
//! `ptr::read_volatile` / `ptr::write_volatile` on raw pointers into private
//! caller buffers, eliminating both Rust aliasing UB and TOCTOU double-reads.

use std::{
    ffi::CString,
    fs::{File, OpenOptions},
    io,
    os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
    path::Path,
    ptr::{self, NonNull},
    sync::atomic::{AtomicU64, Ordering, fence},
};

/// Owned `MAP_SHARED` virtual memory mapping backed by a file or `memfd`.
pub(crate) struct ShmMapping {
    ptr: NonNull<u8>,
    len: usize,
    _fd: Option<OwnedFd>,
}

// SAFETY: Every access to `self.ptr` is bounds-checked and performed via
// atomic or volatile raw-pointer operations with no Rust aliasing references.
unsafe impl Send for ShmMapping {}
unsafe impl Sync for ShmMapping {}

impl ShmMapping {
    /// Create (or truncate) a file at `path` of size `len` and map it `MAP_SHARED`.
    pub(crate) fn create_file(path: &Path, len: usize) -> io::Result<Self> {
        if len == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "shm length must be > 0",
            ));
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)?;
        file.set_len(len as u64)?;
        Self::mmap_file(file, len, true)
    }

    /// Open an existing file at `path` and map its entire length `MAP_SHARED`.
    pub(crate) fn open_file(path: &Path, writable: bool) -> io::Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(writable)
            .open(path)?;
        let len = usize::try_from(file.metadata()?.len()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "shm file size overflows usize")
        })?;
        if len == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "shm file is empty",
            ));
        }
        Self::mmap_file(file, len, writable)
    }

    /// Create an anonymous Linux `memfd_create` shared-memory region of size `len`.
    pub(crate) fn create_memfd(name: &str, len: usize) -> io::Result<Self> {
        if len == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "memfd length must be > 0",
            ));
        }
        let c_name = CString::new(name).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "memfd name contains NUL")
        })?;
        // SAFETY: `c_name` is a valid NUL-terminated string; flags=0 creates an inheritable memfd.
        let raw_fd = unsafe { libc::memfd_create(c_name.as_ptr(), 0) };
        if raw_fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `raw_fd` is a newly created valid file descriptor owned by us.
        let owned = unsafe { OwnedFd::from_raw_fd(raw_fd) };
        let rc = unsafe { libc::ftruncate(owned.as_raw_fd(), len as libc::off_t) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        Self::mmap_owned_fd(owned, len, true)
    }

    /// Map an existing raw FD (e.g., an inherited `memfd` in a child process).
    pub(crate) fn mmap_borrowed_fd(fd: RawFd, writable: bool) -> io::Result<Self> {
        let mut st: libc::stat = unsafe { std::mem::zeroed() };
        let rc = unsafe { libc::fstat(fd, &mut st) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        let len = usize::try_from(st.st_size).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "invalid fd length")
        })?;
        if len == 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "empty fd"));
        }
        let ptr = Self::raw_mmap(fd, len, writable)?;
        Ok(Self {
            ptr,
            len,
            _fd: None,
        })
    }

    fn mmap_file(file: File, len: usize, writable: bool) -> io::Result<Self> {
        let owned: OwnedFd = file.into();
        Self::mmap_owned_fd(owned, len, writable)
    }

    fn mmap_owned_fd(owned: OwnedFd, len: usize, writable: bool) -> io::Result<Self> {
        let ptr = Self::raw_mmap(owned.as_raw_fd(), len, writable)?;
        Ok(Self {
            ptr,
            len,
            _fd: Some(owned),
        })
    }

    fn raw_mmap(fd: RawFd, len: usize, writable: bool) -> io::Result<NonNull<u8>> {
        let prot = if writable {
            libc::PROT_READ | libc::PROT_WRITE
        } else {
            libc::PROT_READ
        };
        // SAFETY: `fd` is valid, `len > 0`, `MAP_SHARED` maps the backing object.
        let addr = unsafe { libc::mmap(ptr::null_mut(), len, prot, libc::MAP_SHARED, fd, 0) };
        if addr == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        NonNull::new(addr.cast::<u8>()).ok_or_else(|| {
            io::Error::other("mmap returned null pointer")
        })
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub(crate) fn raw_fd(&self) -> Option<RawFd> {
        self._fd.as_ref().map(AsRawFd::as_raw_fd)
    }

    #[inline]
    pub(crate) fn acquire_fence() {
        fence(Ordering::Acquire);
    }

    #[inline]
    pub(crate) fn atomic_load_u64(&self, offset: usize, order: Ordering) -> Option<u64> {
        if offset % 8 != 0 || offset.checked_add(8)? > self.len {
            return None;
        }
        // SAFETY: Alignment and bounds checked; `AtomicU64` has identical layout to `u64`.
        let atom = unsafe { &*(self.ptr.as_ptr().add(offset).cast::<AtomicU64>()) };
        Some(atom.load(order))
    }

    #[inline]
    pub(crate) fn atomic_store_u64(&self, offset: usize, val: u64, order: Ordering) -> bool {
        if offset % 8 != 0 || offset.checked_add(8).is_none_or(|end| end > self.len) {
            return false;
        }
        // SAFETY: Alignment and bounds checked.
        let atom = unsafe { &*(self.ptr.as_ptr().add(offset).cast::<AtomicU64>()) };
        atom.store(val, order);
        true
    }

    #[inline]
    pub(crate) fn atomic_fetch_add_u64(
        &self,
        offset: usize,
        delta: u64,
        order: Ordering,
    ) -> Option<u64> {
        if offset % 8 != 0 || offset.checked_add(8)? > self.len {
            return None;
        }
        // SAFETY: Alignment and bounds checked.
        let atom = unsafe { &*(self.ptr.as_ptr().add(offset).cast::<AtomicU64>()) };
        Some(atom.fetch_add(delta, order))
    }

    /// Volatile copy of `dst.len()` bytes from SHM at `offset` into private `dst`.
    /// Each byte is read strictly once (zero TOCTOU).
    #[inline]
    pub(crate) fn volatile_read_bytes(&self, offset: usize, dst: &mut [u8]) -> bool {
        let Some(end) = offset.checked_add(dst.len()) else {
            return false;
        };
        if end > self.len {
            return false;
        }
        // SAFETY: `[offset, offset + dst.len())` is strictly inside the mapping.
        let base = unsafe { self.ptr.as_ptr().add(offset) };
        for (i, slot) in dst.iter_mut().enumerate() {
            *slot = unsafe { ptr::read_volatile(base.add(i)) };
        }
        true
    }

    /// Volatile copy of `src` bytes into SHM at `offset`.
    #[inline]
    pub(crate) fn volatile_write_bytes(&self, offset: usize, src: &[u8]) -> bool {
        let Some(end) = offset.checked_add(src.len()) else {
            return false;
        };
        if end > self.len {
            return false;
        }
        // SAFETY: `[offset, offset + src.len())` is strictly inside the mapping.
        let base = unsafe { self.ptr.as_ptr().add(offset) };
        for (i, &b) in src.iter().enumerate() {
            unsafe { ptr::write_volatile(base.add(i), b) };
        }
        true
    }

    /// Fast 8-byte aligned volatile read of `dst.len()` `u64` words from SHM.
    #[inline]
    pub(crate) fn volatile_read_u64_words(&self, offset: usize, dst: &mut [u64]) -> bool {
        let Some(bytes) = dst.len().checked_mul(8) else {
            return false;
        };
        let Some(end) = offset.checked_add(bytes) else {
            return false;
        };
        if offset % 8 != 0 || end > self.len {
            return false;
        }
        // SAFETY: 8-byte aligned and strictly within `[0, self.len)`.
        let base = unsafe { self.ptr.as_ptr().add(offset).cast::<u64>() };
        for (i, slot) in dst.iter_mut().enumerate() {
            *slot = unsafe { ptr::read_volatile(base.add(i)) };
        }
        true
    }

    /// Fast 8-byte aligned volatile write of `src.len()` `u64` words into SHM.
    #[inline]
    pub(crate) fn volatile_write_u64_words(&self, offset: usize, src: &[u64]) -> bool {
        let Some(bytes) = src.len().checked_mul(8) else {
            return false;
        };
        let Some(end) = offset.checked_add(bytes) else {
            return false;
        };
        if offset % 8 != 0 || end > self.len {
            return false;
        }
        // SAFETY: 8-byte aligned and strictly within `[0, self.len)`.
        let base = unsafe { self.ptr.as_ptr().add(offset).cast::<u64>() };
        for (i, &word) in src.iter().enumerate() {
            unsafe { ptr::write_volatile(base.add(i), word) };
        }
        true
    }
}

impl Drop for ShmMapping {
    fn drop(&mut self) {
        // SAFETY: `self.ptr` and `self.len` came from a successful `libc::mmap`.
        unsafe {
            libc::munmap(self.ptr.as_ptr().cast::<libc::c_void>(), self.len);
        }
    }
}

/// Deliver a real OS `SIGKILL` to `pid`.
pub(crate) fn send_sigkill(pid: u32) -> io::Result<()> {
    let rc = unsafe { libc::kill(pid as libc::pid_t, libc::SIGKILL) };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}
