//! Second independent processor running on the *exact same* `&[CompactEvent]`
//! slice pass as `ArrowProcessor`.
//!
//! Compiles its own lazy `MetricPlan` per `&'static Metadata` pointer:
//! - Callsites without the target metric field compile to `MetricPlan::Skip`
//!   (instant skip on every subsequent event!).
//! - Matching callsites accumulate `count`, `sum`, `min`, `max`, and boolean
//!   `ok` tallies in place with zero allocations.

use crate::{
    arrow_proc::PtrMap,
    event::{CompactEvent, ScalarTag},
    pool::Processor,
};
use tracing::Metadata;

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
    fn compile(&self, site: &'static Metadata<'static>) -> MetricPlan {
        let mut value_idx = None;
        let mut ok_idx = None;
        for f in site.fields() {
            if f.name() == self.value_field && f.index() < 255 {
                value_idx = Some(f.index() as u8);
            } else if Some(f.name()) == self.ok_field && f.index() < 255 {
                ok_idx = Some(f.index() as u8);
            }
        }
        match value_idx {
            Some(v) => MetricPlan::Observe {
                value_idx: v,
                ok_idx,
            },
            None => MetricPlan::Skip,
        }
    }

    #[inline]
    fn plan_for(&mut self, site: &'static Metadata<'static>) -> MetricPlan {
        let addr = std::ptr::from_ref(site) as usize;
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

impl Processor<CompactEvent> for MetricsProcessor {
    #[inline]
    fn on_slice(&mut self, slice: &[CompactEvent]) {
        for ev in slice {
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
