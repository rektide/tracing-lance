// The Criterion binary has harness = false. Compile its pure tests here without opening a PMU.
#[allow(dead_code)]
#[path = "../benches/local_io/perf.rs"]
mod perf;
