use std::ffi::OsStr;

pub const SELECTOR: &str = "TRACING_LANCE_PERF";
pub const WALL_COMMAND: &str = "For wall time, run: env -u TRACING_LANCE_PERF cargo +stable bench --locked -p tracing-lance --bench local_io";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event {
    Instructions,
    Cycles,
}

impl Event {
    pub fn name(self) -> &'static str {
        match self {
            Self::Instructions => "instructions",
            Self::Cycles => "cycles",
        }
    }
}

pub fn select(value: Option<&OsStr>) -> Result<Option<Event>, String> {
    match value {
        None => Ok(None),
        Some(value) if value == Event::Instructions.name() => Ok(Some(Event::Instructions)),
        Some(value) if value == Event::Cycles.name() => Ok(Some(Event::Cycles)),
        Some(value) => Err(format!(
            "invalid {SELECTOR}={value:?}; expected instructions or cycles (or unset for wall time)"
        )),
    }
}

// Match the target-specific dev-dependency in Cargo.toml.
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
#[path = "perf/linux.rs"]
pub mod linux;

#[cfg(test)]
#[allow(unused_imports)] // Cargo also sets cfg(test) on the harness-free bench binary.
mod tests {
    use super::*;

    #[test]
    fn selects_exactly_one_event_or_wall_time() {
        assert_eq!(select(None).unwrap(), None);
        assert_eq!(select(Some(OsStr::new("instructions"))).unwrap(), Some(Event::Instructions));
        assert_eq!(select(Some(OsStr::new("cycles"))).unwrap(), Some(Event::Cycles));
        for invalid in ["", "Cycles", "instructions ", "cycles,instructions", "wall"] {
            assert!(select(Some(OsStr::new(invalid))).is_err(), "accepted {invalid:?}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn non_unicode_is_not_unset() {
        use std::os::unix::ffi::OsStrExt;
        assert!(select(Some(OsStr::from_bytes(b"\xff"))).is_err());
    }
}
