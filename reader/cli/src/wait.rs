use std::{
    thread,
    time::{Duration, Instant},
};
use tracing_lance_reader::{Mode, ReadError};

#[cfg(test)]
mod tests;

const POLL_INTERVAL: Duration = Duration::from_millis(250);
const PROBE_INTERVAL: Duration = Duration::from_millis(50);
const PROBE_VALIDATION_INTERVAL: Duration = Duration::from_secs(2);
const FIRST_RETRY: Duration = Duration::from_millis(1);
const FINITE_ATTEMPTS: u8 = 8;

#[derive(Clone, Copy, Default, clap::ValueEnum)]
pub(super) enum WaitMode {
    #[default]
    Poll,
    Probe,
}

pub(super) trait Timer {
    fn now(&self) -> Instant;
    fn sleep(&mut self, delay: Duration);
}

pub(super) struct Monotonic;

impl Timer for Monotonic {
    fn now(&self) -> Instant {
        Instant::now()
    }

    fn sleep(&mut self, delay: Duration) {
        thread::sleep(delay);
    }
}

pub(super) struct Waiter {
    mode: Mode,
    choice: WaitMode,
    full_interval: Duration,
    busy: u8,
    retry_delay: Duration,
}

impl Waiter {
    pub(super) fn new(mode: Mode, choice: WaitMode, strict: bool) -> Self {
        Self {
            mode,
            choice,
            full_interval: match choice {
                WaitMode::Probe if !strict => PROBE_VALIDATION_INTERVAL,
                // Keep the poll cadence for strict predecessor checks: a
                // receipt can change without a register hint.
                _ => POLL_INTERVAL,
            },
            busy: 0,
            retry_delay: FIRST_RETRY,
        }
    }

    pub(super) fn reset_retry(&mut self) {
        self.busy = 0;
        self.retry_delay = FIRST_RETRY;
    }

    pub(super) fn contended(&mut self, timer: &mut impl Timer) -> Result<(), ReadError> {
        let delay = match (self.mode, self.choice) {
            (Mode::Once, _) => {
                self.busy += 1;
                if self.busy >= FINITE_ATTEMPTS {
                    return Err(ReadError::SourceBusy);
                }
                POLL_INTERVAL
            }
            (Mode::Follow, WaitMode::Poll) => POLL_INTERVAL,
            (Mode::Follow, WaitMode::Probe) => {
                let delay = self.retry_delay;
                self.retry_delay = (delay * 2).min(POLL_INTERVAL);
                delay
            }
        };
        let retry_at = timer.now() + delay;
        loop {
            let remaining = retry_at.saturating_duration_since(timer.now());
            if remaining.is_zero() {
                return Ok(());
            }
            timer.sleep(remaining);
        }
    }

    /// Called only after a successful full idle observation. Return to the
    /// ordinary poll loop on a positive hint or the independent full deadline.
    pub(super) fn idle(&mut self, timer: &mut impl Timer, mut needs_poll: impl FnMut() -> Result<bool, ReadError>) -> Result<(), ReadError> {
        self.reset_retry();
        let now = timer.now();
        let full_at = now + self.full_interval;
        let mut probe_at = match self.choice {
            WaitMode::Poll => full_at,
            WaitMode::Probe => now + PROBE_INTERVAL,
        };
        loop {
            let now = timer.now();
            // A coincident or late wake owes a full poll, not another probe.
            if now >= full_at {
                return Ok(());
            }
            if now >= probe_at {
                if needs_poll()? {
                    return Ok(());
                }
                // Don't catch up missed probe ticks; keep the original full deadline.
                probe_at = timer.now() + PROBE_INTERVAL;
            } else {
                timer.sleep(probe_at.min(full_at).duration_since(now));
            }
        }
    }
}
