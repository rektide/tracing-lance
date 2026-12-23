//! Benchmark binary using `tikv-jemallocator` as the global allocator.

#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

fn main() {
    zero_registry_frontends::bench_harness::run_cli("jemalloc");
}
