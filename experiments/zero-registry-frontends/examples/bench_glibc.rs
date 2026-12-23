//! Benchmark binary using the default system glibc allocator.

fn main() {
    zero_registry_frontends::bench_harness::run_cli("glibc");
}
