//! Release benchmark binary using `tikv-jemallocator` as the global allocator.

#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

fn main() {
    memory_geometry_allocators::harness::run_cli("jemalloc");
}
