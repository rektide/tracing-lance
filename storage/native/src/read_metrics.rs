#[cfg(feature = "read-diagnostics")]
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

#[cfg(feature = "read-diagnostics")]
macro_rules! counters {
    ($($name:ident),* $(,)?) => {
        #[derive(Clone, Copy, Debug, Default)]
        pub struct ReadMetrics { $(pub $name: u64,)* }
        #[derive(Debug, Default)]
        pub(crate) struct Counters { $(pub $name: AtomicU64,)* }
        impl Counters {
            pub(crate) fn snapshot(&self) -> ReadMetrics {
                ReadMetrics { $($name: self.$name.load(Relaxed),)* }
            }
        }
    };
}
#[cfg(feature = "read-diagnostics")]
counters!(
    registration_checks,
    discoveries,
    inventories,
    extent_samples,
    hot_attempts,
    hot_entries,
    cold_reads,
    archive_body_reads,
    strict_opens,
    archive_refreshes
);

macro_rules! count {
    ($source:expr, $event:ident) => {
        #[cfg(feature = "read-diagnostics")]
        $source.reads.$event.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    };
}
pub(crate) use count;
