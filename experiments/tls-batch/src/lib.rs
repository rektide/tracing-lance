//! Pooled, reusable blocks with a separately published prefix per block.
//! TLS is a routing hint; the reader never has to ask for it back.

mod pool;
pub use pool::{Cut, Geometry, Ingress, Reader, Reject, Turn, pool};
