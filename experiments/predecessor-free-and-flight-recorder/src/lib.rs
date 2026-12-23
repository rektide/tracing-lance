//! Wave 1 Experiment 4: Predecessor-Free Drain + `OrderedStream<P>` (Axis 7),
//! Circular Flight-Recorder + Triggered Pinning (Axis 6), and `MAP_SHARED` /
//! `memfd` Out-of-Process Crash-Survival Recorder (Axis 5).
//!
//! # Safety Boundary
//! - `#![deny(unsafe_code)]` is enforced at the crate root.
//! - Part A (`predecessor_free`) and Part B (`flight_recorder`) are 100% safe Rust.
//! - Part C (`shm`) isolates all `mmap` / `memfd_create` / volatile-read /
//!   `SIGKILL` FFI calls strictly inside `#[allow(unsafe_code)] mod shm_mmap`.

#![deny(unsafe_code)]

pub mod flight_recorder;
pub mod predecessor_free;
pub mod shm;

#[allow(unsafe_code)]
mod shm_mmap;
