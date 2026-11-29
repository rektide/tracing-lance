// A normal main is needed: libtest starts a thread before running the test body.
#[allow(dead_code)]
#[path = "perf.rs"]
mod perf;

fn main() -> Result<(), String> {
    let event = std::env::args_os().nth(1);
    let event = perf::select(event.as_deref())?.ok_or("usage: local_io_perf_probe instructions|cycles")?;
    #[cfg(all(
        target_os = "linux",
        any(
            target_arch = "aarch64",
            target_arch = "loongarch64",
            target_arch = "powerpc64",
            target_arch = "riscv64",
            target_arch = "x86",
            target_arch = "x86_64"
        )
    ))]
    {
        probe::run(event)
    }
    #[cfg(not(all(
        target_os = "linux",
        any(
            target_arch = "aarch64",
            target_arch = "loongarch64",
            target_arch = "powerpc64",
            target_arch = "riscv64",
            target_arch = "x86",
            target_arch = "x86_64"
        )
    )))]
    Err(format!("{}: perf counters are not supported on this target", event.name()))
}

#[cfg(all(
    target_os = "linux",
    any(
        target_arch = "aarch64",
        target_arch = "loongarch64",
        target_arch = "powerpc64",
        target_arch = "riscv64",
        target_arch = "x86",
        target_arch = "x86_64"
    )
))]
mod probe {
    use crate::perf::{Event, linux::Meter};
    use criterion::measurement::Measurement;
    use std::{hint::black_box, sync::mpsc, thread};

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Work {
        Alive,
        Joined,
        Outside,
    }

    fn busy() {
        let mut state = 1u64;
        for _ in 0..1_000_000 {
            state = black_box(state).wrapping_mul(6364136223846793005).wrapping_add(1);
        }
        black_box(state);
    }

    fn window(meter: &Meter, work: Work) -> u64 {
        let (resume, pause) = mpsc::channel();
        let (ready, wait) = mpsc::channel();
        let worker = thread::spawn(move || {
            if work == Work::Outside {
                busy();
            }
            ready.send(()).unwrap();
            pause.recv().unwrap();
            if work != Work::Outside {
                busy();
            }
            if work != Work::Joined {
                ready.send(()).unwrap();
                pause.recv().unwrap();
            }
            if work == Work::Outside {
                busy();
            }
        });
        wait.recv().unwrap(); // worker exists and any before-window work is complete
        let start = meter.start();
        resume.send(()).unwrap();
        if work == Work::Joined {
            worker.join().unwrap();
            return meter.end(start);
        }
        wait.recv().unwrap(); // worker remains alive until we allow it to resume
        let count = meter.end(start);
        resume.send(()).unwrap();
        worker.join().unwrap();
        count
    }

    pub fn run(event: Event) -> Result<(), String> {
        let meter = Meter::open(event)?;
        let alive = window(&meter, Work::Alive);
        let joined = window(&meter, Work::Joined);
        let outside = window(&meter, Work::Outside);
        println!("{}: alive={alive}, joined={joined}, outside={outside}", event.name());
        // A scope check, not a benchmark: the busy loop should dwarf synchronization work.
        assert!(alive.min(joined) > outside.saturating_mul(10), "worker work was not isolated by the snapshots");
        Ok(())
    }
}
