// The measurement is opt-in; ordinary workspace builds compile only this stub.
#[cfg(feature = "diagnostics")]
#[path = "../../experiments/native-tail-checks/perf/witness.rs"]
mod witness;

#[cfg(feature = "diagnostics")]
fn main() {
    witness::run();
}

#[cfg(not(feature = "diagnostics"))]
fn main() {
    eprintln!("run experiments/native-tail-checks/perf/run.sh to enable diagnostics");
}
