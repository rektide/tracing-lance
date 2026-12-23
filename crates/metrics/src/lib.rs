//! Zero-allocation `Plan::Skip` in-place metrics processor over any
//! [`SiteDescriptor`] (`tracing` or direct emitters).

use std::{
    collections::HashMap,
    hash::{BuildHasherDefault, Hasher},
};
use trace_event::{EventSlot, ScalarTag, SiteDescriptor, SpillTag, decode_spill_fields};
use trace_lease::Processor;

#[derive(Default)]
struct PtrHasher(u64);
impl Hasher for PtrHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }
    #[inline]
    fn write(&mut self, _bytes: &[u8]) {
        unreachable!()
    }
    #[inline]
    fn write_usize(&mut self, i: usize) {
        self.0 = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32;
    }
}
type PtrMap<V> = HashMap<usize, V, BuildHasherDefault<PtrHasher>>;

#[derive(Clone, Copy, Debug)]
enum MetricPlan {
    Skip,
    Observe {
        value_idx: u8,
        ok_idx: Option<u8>,
    },
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct MetricSnapshot {
    pub matched_events: u64,
    pub skipped_events: u64,
    pub sum: u64,
    pub min: u64,
    pub max: u64,
    pub ok_true: u64,
    pub ok_false: u64,
}

/// Aggregates a `u64` metric field (and optional `bool` `ok` field) directly
/// from `&[EventSlot<S>]`, skipping non-matching callsites in ~1–2 ns.
pub struct MetricsProcessor {
    value_field: &'static str,
    ok_field: Option<&'static str>,
    plans: PtrMap<MetricPlan>,
    mru: (usize, MetricPlan),
    stats: MetricSnapshot,
}

impl MetricsProcessor {
    pub fn new(value_field: &'static str, ok_field: Option<&'static str>) -> Self {
        Self {
            value_field,
            ok_field,
            plans: PtrMap::default(),
            mru: (0, MetricPlan::Skip),
            stats: MetricSnapshot {
                min: u64::MAX,
                ..MetricSnapshot::default()
            },
        }
    }

    pub fn snapshot(&self) -> MetricSnapshot {
        let mut s = self.stats;
        if s.matched_events == 0 {
            s.min = 0;
        }
        s
    }

    #[cold]
    fn compile<S: SiteDescriptor>(&self, site: S) -> MetricPlan {
        let mut value_idx = None;
        let mut ok_idx = None;
        site.for_each_field(|idx, name| {
            if idx < 255 {
                if name == self.value_field {
                    value_idx = Some(idx as u8);
                } else if Some(name) == self.ok_field {
                    ok_idx = Some(idx as u8);
                }
            }
        });
        match value_idx {
            Some(v) => MetricPlan::Observe {
                value_idx: v,
                ok_idx,
            },
            None => MetricPlan::Skip,
        }
    }

    #[inline]
    fn plan_for<S: SiteDescriptor>(&mut self, site: S) -> MetricPlan {
        let addr = site.ptr_key();
        if self.mru.0 == addr {
            return self.mru.1;
        }
        let plan = if let Some(&p) = self.plans.get(&addr) {
            p
        } else {
            let compiled = self.compile(site);
            self.plans.insert(addr, compiled);
            compiled
        };
        self.mru = (addr, plan);
        plan
    }
}

impl<S: SiteDescriptor> Processor<EventSlot<S>> for MetricsProcessor {
    #[inline]
    fn on_batch(&mut self, events: &[EventSlot<S>], spill_bytes: &[u8]) {
        let mut spill_off = 0usize;
        for ev in events {
            let sb_len = usize::from(ev.spill_bytes);
            let spill_slice = &spill_bytes[spill_off..spill_off + sb_len];
            spill_off += sb_len;

            match self.plan_for(ev.site) {
                MetricPlan::Skip => {
                    self.stats.skipped_events += 1;
                }
                MetricPlan::Observe { value_idx, ok_idx } => {
                    let mut val = None;
                    let mut ok = None;
                    if ev.count >= 1 {
                        if ev.idx0 == value_idx && ev.tag0 == ScalarTag::U64 {
                            val = Some(ev.v0);
                        } else if Some(ev.idx0) == ok_idx && ev.tag0 == ScalarTag::Bool {
                            ok = Some(ev.v0 != 0);
                        }
                    }
                    if ev.count >= 2 {
                        if ev.idx1 == value_idx && ev.tag1 == ScalarTag::U64 {
                            val = Some(ev.v1);
                        } else if Some(ev.idx1) == ok_idx && ev.tag1 == ScalarTag::Bool {
                            ok = Some(ev.v1 != 0);
                        }
                    }
                    if (val.is_none() || (ok_idx.is_some() && ok.is_none())) && !spill_slice.is_empty()
                    {
                        decode_spill_fields(spill_slice, |fidx, tag, bytes| {
                            if fidx == value_idx && tag == SpillTag::U64 && bytes.len() == 8 {
                                val = Some(u64::from_le_bytes(bytes.try_into().unwrap()));
                            } else if Some(fidx) == ok_idx
                                && tag == SpillTag::Bool
                                && bytes.len() == 8
                            {
                                ok = Some(u64::from_le_bytes(bytes.try_into().unwrap()) != 0);
                            }
                        });
                    }
                    if let Some(v) = val {
                        self.stats.matched_events += 1;
                        self.stats.sum += v;
                        if v < self.stats.min {
                            self.stats.min = v;
                        }
                        if v > self.stats.max {
                            self.stats.max = v;
                        }
                        if let Some(b) = ok {
                            if b {
                                self.stats.ok_true += 1;
                            } else {
                                self.stats.ok_false += 1;
                            }
                        }
                    } else {
                        self.stats.skipped_events += 1;
                    }
                }
            }
        }
    }
}
