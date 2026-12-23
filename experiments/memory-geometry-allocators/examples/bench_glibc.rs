//! Release benchmark binary using the default system allocator (glibc).

fn main() {
    memory_geometry_allocators::harness::run_cli("glibc");
}
