use super::{Event, WALL_COMMAND};
use criterion::{
    Throughput,
    measurement::{Measurement, ValueFormatter},
};
use perf_event::{Builder, CountAndTime, Counter, ReadFormat, events::Hardware};
use std::{cell::RefCell, fs};

pub struct Meter {
    event: Event,
    counter: RefCell<Counter>,
}

impl Meter {
    pub fn open(event: Event) -> Result<Self, String> {
        let name = event.name();
        let coverage_error = |err| format!("{name}: cannot verify perf thread coverage via /proc/self/task: {err}. {WALL_COMMAND}");
        let mut tasks = fs::read_dir("/proc/self/task").map_err(coverage_error)?;
        let leader = std::process::id().to_string();
        let first = tasks.next().transpose().map_err(coverage_error)?;
        let second = tasks.next().transpose().map_err(coverage_error)?;
        if !first.is_some_and(|task| task.file_name() == leader.as_str()) || second.is_some() {
            return Err(format!(
                "{name}: perf requires only the initial thread at attachment; cannot verify complete thread coverage. {WALL_COMMAND}"
            ));
        }

        let mut builder = Builder::new().observe_self().any_cpu().kind(match event {
            Event::Instructions => Hardware::INSTRUCTIONS,
            Event::Cycles => Hardware::CPU_CYCLES,
        });
        builder
            .enabled(true)
            .inherit(true)
            .inherit_thread(true)
            .exclude_kernel(true)
            .exclude_hv(true)
            .read_format(ReadFormat::TOTAL_TIME_ENABLED | ReadFormat::TOTAL_TIME_RUNNING);
        let counter = builder.build().map_err(|err| {
            format!("{name}: perf_event_open or event-ID ioctl failed: {err}. Check PMU availability, Linux 5.13+ thread inheritance, perf_event_paranoid, and container seccomp/capabilities. {WALL_COMMAND}")
        })?;
        Ok(Self {
            event,
            counter: RefCell::new(counter),
        })
    }

    fn snapshot(&self) -> CountAndTime {
        self.counter.borrow_mut().read_count_and_time().unwrap_or_else(|err| {
            panic!("{}: perf counter read failed: {err}. {WALL_COMMAND}", self.event.name());
        })
    }
}

fn delta(before: &CountAndTime, after: &CountAndTime) -> Result<u64, &'static str> {
    let count = after.count.checked_sub(before.count).ok_or("count moved backward")?;
    let enabled = after.time_enabled.checked_sub(before.time_enabled).ok_or("time_enabled moved backward")?;
    let running = after.time_running.checked_sub(before.time_running).ok_or("time_running moved backward")?;
    if enabled == 0 || running != enabled {
        return Err("counter did not run for the entire enabled interval");
    }
    if count == 0 {
        return Err("zero events in the interval");
    }
    Ok(count)
}

// Criterion and the checked iterations both hold a reference to this one counter.
impl Measurement for &Meter {
    type Intermediate = CountAndTime;
    type Value = u64;

    fn start(&self) -> Self::Intermediate {
        self.snapshot()
    }

    fn end(&self, before: Self::Intermediate) -> Self::Value {
        let after = self.snapshot();
        delta(&before, &after).unwrap_or_else(|err| {
            panic!(
                "{}: invalid perf interval: {err}; (count, enabled, running) {:?} -> {:?}. {WALL_COMMAND}",
                self.event.name(),
                (before.count, before.time_enabled, before.time_running),
                (after.count, after.time_enabled, after.time_running),
            );
        })
    }

    fn add(&self, left: &u64, right: &u64) -> u64 {
        left.checked_add(*right)
            .unwrap_or_else(|| panic!("{}: perf sample sum overflowed u64", self.event.name()))
    }

    fn zero(&self) -> u64 {
        0
    }

    fn to_f64(&self, value: &u64) -> f64 {
        *value as f64
    }

    fn formatter(&self) -> &dyn ValueFormatter {
        &self.event
    }
}

impl ValueFormatter for Event {
    fn scale_values(&self, _: f64, _: &mut [f64]) -> &'static str {
        self.name()
    }

    fn scale_throughputs(&self, _: f64, throughput: &Throughput, values: &mut [f64]) -> &'static str {
        let (units_per_op, unit) = match (self, throughput) {
            (Self::Instructions, Throughput::Elements(rows)) => (*rows, "instructions/row"),
            (Self::Instructions, Throughput::Bytes(bytes)) => (*bytes, "instructions/input byte"),
            (Self::Cycles, Throughput::Elements(rows)) => (*rows, "cycles/row"),
            (Self::Cycles, Throughput::Bytes(bytes)) => (*bytes, "cycles/input byte"),
            _ => unreachable!("local_io uses only row and input byte throughput"),
        };
        for value in values {
            *value /= units_per_op as f64;
        }
        unit
    }

    fn scale_for_machines(&self, _: &mut [f64]) -> &'static str {
        self.name()
    }
}

#[cfg(test)]
#[allow(dead_code, unused_imports)] // Cargo also sets cfg(test) on the harness-free bench binary.
mod tests {
    use super::*;

    #[test]
    fn refuses_attachment_with_a_preexisting_helper_without_probing_the_pmu() {
        let (release, wait) = std::sync::mpsc::channel::<()>();
        let helper = std::thread::spawn(move || {
            let _ = wait.recv();
        });
        let result = Meter::open(Event::Instructions);
        drop(release);
        helper.join().unwrap();
        let error = result.err().expect("attached in a multithreaded process");
        assert!(error.contains("requires only the initial thread"), "{error}");
    }

    fn snapshot(count: u64, time_enabled: u64, time_running: u64) -> CountAndTime {
        CountAndTime {
            count,
            time_enabled,
            time_running,
        }
    }

    #[test]
    fn requires_positive_count_and_fully_running_interval() {
        // Only the deltas must agree: scheduling before the window does not matter.
        let before = snapshot(100, 20, 15);
        assert_eq!(delta(&before, &snapshot(105, 23, 18)), Ok(5));
        for (after, error) in [
            (snapshot(99, 23, 18), "count moved backward"),
            (snapshot(105, 19, 18), "time_enabled moved backward"),
            (snapshot(105, 23, 14), "time_running moved backward"),
            (snapshot(105, 23, 17), "counter did not run for the entire enabled interval"),
            (snapshot(105, 23, 19), "counter did not run for the entire enabled interval"),
            (snapshot(105, 20, 15), "counter did not run for the entire enabled interval"),
            (snapshot(100, 23, 18), "zero events in the interval"),
        ] {
            assert_eq!(delta(&before, &after), Err(error));
        }
    }

    #[test]
    fn formats_raw_counts_and_cost_per_row_or_input_byte() {
        for (event, row_unit, byte_unit) in [
            (Event::Instructions, "instructions/row", "instructions/input byte"),
            (Event::Cycles, "cycles/row", "cycles/input byte"),
        ] {
            let mut raw = [32.0, 64.0];
            assert_eq!(event.scale_values(raw[0], &mut raw), event.name());
            assert_eq!(event.scale_for_machines(&mut raw), event.name());
            assert_eq!(raw, [32.0, 64.0]);
            for (rate, units, expected_unit) in [
                (Throughput::Elements(32), 32.0, row_unit),
                (Throughput::Elements(127), 127.0, row_unit),
                (Throughput::Bytes(8192), 8192.0, byte_unit),
            ] {
                let mut values = [3.0 * units, 4.0 * units];
                assert_eq!(event.scale_throughputs(values[0], &rate, &mut values), expected_unit);
                assert_eq!(values, [3.0, 4.0]);
            }
        }
    }
}
