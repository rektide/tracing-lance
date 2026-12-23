//! Shared adversarial recording exercise comparing unmodified Row (`crates/*`)
//! and Column (`experiments/per-cpu-soa-pipeline`) embedded assemblies under
//! identical ordinary `tracing` workloads and strict completeness checks.
//!
//! No common internal batch type is forced: each assembly emits its native
//! Arrow `RecordBatch` representation, which [`model`] normalizes into
//! [`model::NormalizedObservation`] for apples-to-apples verification.

#![deny(unsafe_code)]

pub mod exercises;
pub mod model;

use zonal_compio_lanes::sys::{get_current_thread_affinity, pin_current_thread};

/// RAII guard that restores the calling thread's CPU affinity mask on drop.
pub struct AffinityGuard {
    original: Vec<usize>,
}

impl AffinityGuard {
    pub fn capture() -> Self {
        let original = get_current_thread_affinity(1024).unwrap_or_else(|_| vec![0]);
        Self { original }
    }

    pub fn available_cpus(&self) -> &[usize] {
        &self.original
    }

    pub fn pin_to(&self, cpu: usize) {
        pin_current_thread(&[cpu]).expect("pin_current_thread failed");
    }
}

impl Drop for AffinityGuard {
    fn drop(&mut self) {
        if !self.original.is_empty() {
            let _ = pin_current_thread(&self.original);
        }
    }
}
