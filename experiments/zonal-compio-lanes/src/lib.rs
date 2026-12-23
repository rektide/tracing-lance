//! Wave 2 Experiment 1: Zonal Affinity, Elastic Virtual Lanes, `!Send`
//! Thread-per-Core `compio` Proactors, and Affixed `tracing` Front-Ends.
//!
//! Crate root enforces `#![deny(unsafe_code)]`; all OS/hardware primitives
//! (`rseq` TLS probe + `sched_setaffinity`) are strictly isolated inside `sys`.

#![deny(unsafe_code)]

#[allow(unsafe_code)]
pub mod sys;

pub mod compio_core;
pub mod elastic;
pub mod topology;
pub mod tracing_frontend;
