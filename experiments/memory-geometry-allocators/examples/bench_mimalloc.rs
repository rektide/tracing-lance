//! Release benchmark binary using `mimalloc` as the global allocator.

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() {
    memory_geometry_allocators::harness::run_cli("mimalloc");
}
