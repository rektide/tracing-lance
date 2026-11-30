use crate::{Advance, CaptureId, MAX_PAGE_ROWS, Mode, Observation, Occurrence, ReadError, Record, RunFailureClass, namespace};
use std::num::NonZeroU64;
use tracing_lance_native::{ArchiveView, ChangeProbe, Error as NativeError, HotRead, RunRegistration, Source};

#[derive(Default)]
pub(super) struct ExtentMeter {
    #[cfg(feature = "diagnostics")]
    live: std::cell::Cell<u64>,
    #[cfg(feature = "diagnostics")]
    peak: std::cell::Cell<u64>,
}

impl ExtentMeter {
    fn track<T>(&self, extent: T) -> Extent<'_, T> {
        #[cfg(feature = "diagnostics")]
        {
            self.live.set(self.live.get() + 1);
            self.peak.set(self.peak.get().max(self.live.get()));
        }
        Extent { extent, _lease: Lease(self) }
    }

    #[cfg(feature = "diagnostics")]
    pub(super) fn peak(&self) -> u64 {
        self.peak.get()
    }
}

struct Lease<'a>(#[allow(dead_code)] &'a ExtentMeter);

#[cfg(feature = "diagnostics")]
impl Drop for Lease<'_> {
    fn drop(&mut self) {
        self.0.live.set(self.0.live.get() - 1);
    }
}

struct Extent<'a, T> {
    extent: T,
    // Field order drops the extent before its lease when seeking without
    // offering. When moving it out, the lease covers the rest of the visit.
    _lease: Lease<'a>,
}

#[derive(Clone, Copy)]
struct Physical {
    entry: NonZeroU64,
    before: u64,
}

impl Physical {
    fn successor(entry: u64, before: u64) -> Option<Self> {
        Some(Self {
            entry: NonZeroU64::new(entry.checked_add(1)?)?,
            before,
        })
    }
}

pub(super) struct Cursor {
    pub(super) offered: u64,
    opening: Option<u64>,
    pub(super) registered: bool,
    // None at the start and when physical space is exhausted. In the latter
    // case an archived u64::MAX or the validated last hot position is known.
    next: Option<Physical>,
    exhausted: bool,
    witnessed: u64,
    pub(super) parked: bool,
    pub(super) probe: Option<ChangeProbe>,
}

pub(super) enum Visit {
    Page(Vec<Record>),
    Progress,
    Idle,
    Finished,
    Failed(RunFailureClass),
}

impl Cursor {
    pub(super) fn new(offered: u64, opening: Option<u64>, registered: bool) -> Self {
        Self {
            offered,
            opening,
            registered,
            next: None,
            exhausted: false,
            witnessed: opening.unwrap_or(0),
            parked: false,
            probe: None,
        }
    }

    pub(super) async fn visit(&mut self, source: &Source, pin: &mut ArchiveView, run: CaptureId, mode: Mode, meter: &ExtentMeter) -> Result<Visit, ReadError> {
        if self.opening.is_none() && mode == Mode::Once {
            return Ok(Visit::Finished);
        }
        let coverage = pin.coverage(run);
        let eligible = match self.opening {
            Some(entry) if entry <= coverage.through_entry => {
                // Once must stop at its actual receipt even if a newer pin
                // has moved far past it by the time we reach this run.
                let boundary = pin.coverage_at_entry(run, entry).ok_or(ReadError::Archive)?;
                if self.offered > boundary.through_seq {
                    return Ok(Visit::Failed(RunFailureClass::AheadOfCut));
                }
                if self.offered == boundary.through_seq {
                    self.opening = None;
                    return Ok(if mode == Mode::Once { Visit::Finished } else { Visit::Progress });
                }
                boundary
            }
            _ => coverage,
        };
        if self.offered < eligible.through_seq {
            let seq = NonZeroU64::new(self.offered + 1).expect("strictly below verified bound");
            let receipt = meter.track(pin.read_cold(run, seq).await.map_err(|_| ReadError::Archive)?.ok_or(ReadError::Archive)?);
            // The receipt has exactly one slot and cannot straddle the
            // eligible physical boundary. Never accept data beyond it.
            if receipt.extent.is_empty() || receipt.extent.last().is_some_and(|(key, _)| key.producer_seq.get() > eligible.through_seq) {
                return Err(ReadError::Archive);
            }
            return Ok(self.offer(source, receipt.extent, 0));
        }

        // Jump the physical seek over a newly verified prefix, without
        // moving the logical offered cursor. Clamp was already handled above.
        if !self.exhausted && self.next.is_none_or(|next| next.entry.get() <= coverage.through_entry) {
            self.advance_slot(coverage.through_entry, coverage.through_seq);
        }
        let Some(next) = self.next else {
            return Ok(Visit::Idle);
        };
        let entry = next.entry.get();
        let expected = entry <= self.witnessed;
        // In particular a mid-entry bookmark is NOT `next.before`.
        let read = if expected {
            source.read_hot_expected(run, next.entry, next.before).await
        } else {
            source.read_hot(run, next.entry, next.before).await
        };
        match read {
            Ok(HotRead::Entry(wal)) => {
                let wal = meter.track(wal);
                let p = wal.extent.position();
                if p.entry != entry || p.row_count == 0 {
                    return Ok(Visit::Failed(RunFailureClass::HotReadFailed));
                }
                let Some(end) = next.before.checked_add(p.row_count) else {
                    return Ok(Visit::Failed(RunFailureClass::HotReadFailed));
                };
                self.registered = true;
                self.witnessed = self.witnessed.max(entry);
                if end <= self.offered {
                    // Seek, not delivery. In particular, do not step into a
                    // later slot to validate a bookmark that was ahead at E.
                    return Ok(self.finish_slot(entry, end));
                }
                let Some(skip) = self.offered.checked_sub(next.before) else {
                    return Ok(Visit::Failed(RunFailureClass::HotReadFailed));
                };
                let page = self.offer(source, wal.extent.into_rows(), skip as usize);
                if self.offered == end {
                    self.finish_slot(entry, end);
                }
                Ok(page)
            }
            Ok(HotRead::IdleTip) if !expected => Ok(Visit::Idle),
            Ok(HotRead::Unregistered(RunRegistration::Absent)) if !self.registered && !expected => Ok(Visit::Idle),
            Ok(HotRead::Unregistered(_)) => {
                source.check_read_namespace().map_err(namespace)?;
                *pin = pin.refresh().await.map_err(|_| ReadError::Archive)?;
                Ok(Visit::Failed(if self.registered {
                    RunFailureClass::RegistrationRegressed
                } else {
                    RunFailureClass::RunUnavailable
                }))
            }
            Ok(HotRead::IdleTip | HotRead::SuccessorEvidence { .. }) => {
                if let Ok(HotRead::SuccessorEvidence { observed_through_entry }) = read {
                    self.witnessed = self.witnessed.max(observed_through_entry);
                }
                // Confirmed same-slot misses, not arbitrary provider or
                // decoding errors. Retention may now make the slot cold.
                source.check_read_namespace().map_err(namespace)?;
                *pin = pin.refresh().await.map_err(|_| ReadError::Archive)?;
                Ok(if pin.coverage(run).through_entry >= entry {
                    Visit::Progress
                } else {
                    Visit::Failed(RunFailureClass::UncoveredSlot)
                })
            }
            Err(e) => {
                source.check_read_namespace().map_err(namespace)?;
                Ok(Visit::Failed(if matches!(e, NativeError::SampleLimit) {
                    RunFailureClass::SampleLimit
                } else {
                    RunFailureClass::HotReadFailed
                }))
            }
        }
    }

    fn advance_slot(&mut self, entry: u64, end: u64) {
        self.next = Physical::successor(entry, end);
        self.exhausted = self.next.is_none();
    }

    fn finish_slot(&mut self, entry: u64, end: u64) -> Visit {
        self.advance_slot(entry, end);
        if self.opening == Some(entry) {
            if self.offered != end {
                return Visit::Failed(RunFailureClass::AheadOfCut);
            }
            self.opening = None;
        }
        Visit::Progress
    }

    fn offer(&mut self, source: &Source, rows: Vec<(Occurrence, Observation)>, skip: usize) -> Visit {
        let n = (rows.len() - skip).min(MAX_PAGE_ROWS);
        let mut page = Vec::with_capacity(n);
        // The iterator and its full backing buffer are destroyed here (even
        // for a split extent) before the scheduler can rotate to another run.
        for (occurrence, row) in rows.into_iter().skip(skip).take(n) {
            page.push(Record {
                advance: Advance {
                    source_id: source.id(),
                    occurrence,
                },
                row,
            });
        }
        self.offered = page.last().expect("nonempty verified page").advance.occurrence.producer_seq.get();
        Visit::Page(page)
    }
}
