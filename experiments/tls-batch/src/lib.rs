//! Pooled, reusable blocks with a separately published prefix per block.
//! TLS is a routing hint; the reader never has to ask for it back.

mod capture;
mod pool;
pub use capture::{Capture, Kind, Observation, Omission, Opaque, Stamp, Value};
pub use pool::{Cut, Geometry, Ingress, Probes, Reader, Reject, Turn, pool};
