//! Wave 2 Experiment 1: Zonal Affinity, Elastic Virtual Lanes, `!Send`
//! Thread-per-Core `compio` Proactors, and Affixed `tracing` Front-Ends.
//!
//! Crate root enforces `#![forbid(unsafe_code)]`; OS/hardware CPU-hint and
//! thread-pinning primitives are delegated to the workspace `trace-cpu-hint`
//! leaf crate via [`sys`].

#![forbid(unsafe_code)]

pub mod sys;

pub mod compio_core;
pub mod elastic;
pub mod topology;
pub mod tracing_frontend;
