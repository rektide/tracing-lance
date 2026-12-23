//! Benchmark binary using `mimalloc` as the global allocator.

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() {
    zero_registry_frontends::bench_harness::run_cli("mimalloc");
}
