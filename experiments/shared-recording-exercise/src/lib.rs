//! Shared adversarial recording exercise comparing Row
//! (`crates/{lease,event,capture,arrow,driver,flight-recorder}`) and Column
//! (`crates/{column,flight-recorder,topology,cpu-hint}`) graduated workspace
//! assemblies under identical ordinary `tracing` workloads and strict
//! completeness checks.
//!
//! No common internal batch type is forced: each assembly emits its native
//! Arrow `RecordBatch` representation, which [`model`] normalizes independently
//! (with zero producer or dictionary handles) into [`model::NormalizedObservation`]
//! for apples-to-apples verification.

#![deny(unsafe_code)]

pub mod exercises;
pub mod model;

use trace_topology::placement::{allowed_cpus, pin_current_thread};

/// Parse a Linux CPU list (e.g. `"0-3,8-11"`, `"4"`) into sorted unique CPU IDs.
pub fn parse_cpu_list(list: &str) -> Option<Vec<usize>> {
    let mut cpus = Vec::new();
    for part in list.trim().split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        match part.split_once('-') {
            Some((lo, hi)) => {
                let lo = lo.trim().parse::<usize>().ok()?;
                let hi = hi.trim().parse::<usize>().ok()?;
                if lo > hi {
                    return None;
                }
                cpus.extend(lo..=hi);
            }
            None => {
                cpus.push(part.parse::<usize>().ok()?);
            }
        }
    }
    if cpus.is_empty() {
        return None;
    }
    cpus.sort_unstable();
    cpus.dedup();
    Some(cpus)
}

/// Read the calling thread's allowed CPUs via [`trace_topology::placement::allowed_cpus`].
pub fn current_thread_allowed_cpus() -> Vec<usize> {
    allowed_cpus().unwrap_or_else(|_| vec![0])
}

/// RAII guard that restores the calling thread's CPU affinity mask on drop.
pub struct AffinityGuard {
    original: Vec<usize>,
}

impl AffinityGuard {
    pub fn capture() -> Self {
        let original = current_thread_allowed_cpus();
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
