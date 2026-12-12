use rtrb::{Consumer, Producer, RingBuffer};
use std::{
    cell::Cell,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};
use try_lock::TryLock;

#[derive(Clone, Copy, Debug)]
pub struct Geometry {
    pub blocks: usize,
    pub rows_per_block: usize,
    /// Distinct writer endpoints to try per offer, including the preferred one.
    pub probes: usize,
    /// Maximum rows taken in a single visit to one block.
    pub quantum: usize,
}

impl Geometry {
    /// Requested heap payload model for the pinned implementation. Includes
    /// ring headers, endpoints, backing slots, shared state and two Arc counts.
    /// Excludes allocator granularity, TLS, inline handles and worker output.
    pub fn heap_bytes<T>(self) -> usize {
        let block = size_of::<Loan<T>>() + size_of::<Head<T>>() + size_of::<RingBuffer<T>>() + self.rows_per_block * size_of::<T>();
        self.blocks * block + size_of::<Shared<T>>() + 2 * size_of::<usize>()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reject {
    /// Every block observed full in a complete pass (not an atomic snapshot).
    FullPass,
    /// Every probed block observed full, but didn't try the whole pool.
    FullWindow,
    /// At least one loan busy; none of the other probes succeeded.
    Busy,
    Closed,
    TlsUnavailable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Turn {
    pub block: usize,
    pub rows: usize,
}

/// Local observations for one opt-in search, including probes before a hit.
/// No shared counters. `accepted` is the successful block, not a reservation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Probes {
    pub busy: usize,
    pub full: usize,
    pub accepted: Option<usize>,
}

#[derive(Clone, Copy)]
struct Route {
    hint: usize,
    stride: usize,
}

static SEED: AtomicUsize = AtomicUsize::new(0);
thread_local! {
    static ROUTE: Cell<Route> = {
        let seed = SEED.fetch_add(1, Ordering::Relaxed);
        // An odd stride visits every block of a power-of-two pool once.
        Cell::new(Route {hint: seed, stride: seed.wrapping_mul(2) | 1})
    };
}

// Keep neighboring loans off each other's cache lines. The worker only needs
// these lines for the terminal fence. Ring cursors have their own padding.
#[repr(align(128))]
struct Loan<T>(TryLock<Producer<T>>);

struct Shared<T> {
    closed: AtomicBool,
    geometry: Geometry,
    loans: Box<[Loan<T>]>,
}

pub struct Ingress<T>(Arc<Shared<T>>);

impl<T> Clone for Ingress<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

struct Head<T> {
    rx: Consumer<T>,
    owed: usize,
    sealed: bool,
}

/// The only owner of all consumer endpoints, the rotation and the cut scratch.
pub struct Reader<T> {
    shared: Arc<Shared<T>>,
    heads: Box<[Head<T>]>,
    next: usize,
}

/// Allocate once. Panics for invalid geometry or unrepresentable capacities.
pub fn pool<T>(geometry: Geometry) -> (Ingress<T>, Reader<T>) {
    let Geometry {
        blocks,
        rows_per_block,
        probes,
        quantum,
    } = geometry;
    assert!(blocks.is_power_of_two() && (1..=blocks).contains(&probes));
    assert!(rows_per_block > 0 && quantum > 0);
    blocks.checked_mul(rows_per_block).expect("row count overflow");
    let mut loans = Vec::with_capacity(blocks);
    let mut heads = Vec::with_capacity(blocks);
    for _ in 0..blocks {
        let (tx, rx) = RingBuffer::new(rows_per_block);
        loans.push(Loan(TryLock::new(tx)));
        heads.push(Head { rx, owed: 0, sealed: false });
    }
    let shared = Arc::new(Shared {
        closed: AtomicBool::new(false),
        geometry,
        loans: loans.into_boxed_slice(),
    });
    (
        Ingress(shared.clone()),
        Reader {
            shared,
            heads: heads.into_boxed_slice(),
            next: 0,
        },
    )
}

impl<T> Ingress<T> {
    /// One nonwaiting attempt per probe. Build the value *before* borrowing a
    /// loan. Rejected values are dropped outside the guard; prefer inline data
    /// without user destructors. Successful order is FIFO within a block only.
    pub fn offer(&self, row: T) -> Result<(), Reject> {
        self.route::<false>(row, &mut Probes::default())
    }

    /// Same path as `offer`, plus a stack-local description of this search.
    /// Count only after returning from each loan. No callbacks under the loan.
    pub fn offer_profiled(&self, row: T) -> (Result<(), Reject>, Probes) {
        let mut probes = Probes::default();
        let result = self.route::<true>(row, &mut probes);
        (result, probes)
    }

    #[inline]
    fn route<const PROFILE: bool>(&self, row: T, counts: &mut Probes) -> Result<(), Reject> {
        // Keep post-close traffic away from the seal attempts. This hint
        // cannot replace the check made while owning a loan.
        if self.0.closed.load(Ordering::Relaxed) {
            return Err(Reject::Closed);
        }
        ROUTE
            .try_with(|route| self.search::<PROFILE>(route, row, counts))
            .unwrap_or(Err(Reject::TlsUnavailable))
    }

    #[cfg(test)]
    fn offer_at(&self, route: &Cell<Route>, row: T) -> Result<(), Reject> {
        self.search::<false>(route, row, &mut Probes::default())
    }

    #[inline]
    fn search<const PROFILE: bool>(&self, route: &Cell<Route>, row: T, counts: &mut Probes) -> Result<(), Reject> {
        let pool = &*self.0;
        let Route { mut hint, stride } = route.get();
        let Geometry { blocks, probes, .. } = pool.geometry;
        let mut miss = if blocks == probes { Reject::FullPass } else { Reject::FullWindow };
        for _ in 0..probes {
            hint &= blocks - 1;
            if let Some(mut tx) = pool.loans[hint].0.try_lock() {
                // Inside the loan: a post-seal borrower must see closed.
                if pool.closed.load(Ordering::Acquire) {
                    return Err(Reject::Closed);
                }
                if !tx.is_full() {
                    // No second producer can consume this space. push writes
                    // the entire T before releasing the tail to the reader.
                    assert!(tx.push(row).is_ok());
                    drop(tx);
                    route.set(Route { hint, stride });
                    if PROFILE {
                        counts.accepted = Some(hint);
                    }
                    return Ok(());
                }
                drop(tx);
                if PROFILE {
                    counts.full += 1;
                }
            } else {
                miss = Reject::Busy;
                if PROFILE {
                    counts.busy += 1;
                }
            }
            hint = hint.wrapping_add(stride);
        }
        route.set(Route { hint, stride });
        Err(miss)
    }
}

impl<T> Reader<T> {
    /// Append to a preallocated output batch without growing it. Always move
    /// the read head, including on an empty block. Requires at least one free
    /// output slot. The caller controls pacing and retirement of the batch.
    pub fn visit(&mut self, out: &mut Vec<T>) -> Turn {
        self.take(out, usize::MAX).0
    }

    /// Return the pre-take visibility count from the same tail load used for
    /// the transfer. Not a simultaneous occupancy reading across the pool.
    pub fn visit_profiled(&mut self, out: &mut Vec<T>) -> (Turn, usize) {
        self.take(out, usize::MAX)
    }

    #[inline]
    fn take(&mut self, out: &mut Vec<T>, limit: usize) -> (Turn, usize) {
        let room = out.capacity() - out.len();
        assert!(room > 0, "retire the full batch before visiting");
        let block = self.next;
        self.next = (block + 1) & (self.heads.len() - 1);
        let rx = &mut self.heads[block].rx;
        let visible = rx.slots();
        let rows = visible.min(self.shared.geometry.quantum).min(room).min(limit);
        if rows != 0 {
            // Exactly one consumer. Concurrent pushes can only extend this
            // prefix. Dropping the exhausted iterator releases these slots.
            out.extend(rx.read_chunk(rows).expect("committed prefix"));
        }
        (Turn { block, rows }, visible)
    }

    /// Freeze a vector of committed prefixes. Covers every offer completed
    /// before the request; racing offers can fall on either side, by block.
    /// Does not freeze admission, wait on a writer or acknowledge persistence.
    pub fn cut(&mut self) -> Cut<'_, T> {
        let mut remaining = 0;
        for head in &mut self.heads {
            head.owed = head.rx.slots();
            remaining += head.owed;
        }
        Cut { reader: self, remaining }
    }

    /// Initiate or advance permanent shutdown. A true return fences all
    /// possible admissions. Drain a final cut *after* true. On false keep
    /// visiting committed prefixes; an unfinished push can still commit.
    pub fn try_seal(&mut self) -> bool {
        self.shared.closed.store(true, Ordering::Release);
        let mut done = true;
        for (head, loan) in self.heads.iter_mut().zip(&self.shared.loans) {
            if !head.sealed {
                if let Some(_fence) = loan.0.try_lock() {
                    // Pre-close borrowers have released this loan. Through
                    // its unlock, later borrowers must observe closed=true.
                    head.sealed = true;
                } else {
                    done = false;
                }
            }
        }
        done
    }
}

impl<T> Drop for Reader<T> {
    fn drop(&mut self) {
        // Abandonment / failure: stop new work, no success receipt. Producers
        // already past their check can still publish to an abandoned ring.
        self.shared.closed.store(true, Ordering::Release);
    }
}

/// Dropping a partial cut cancels its remaining targeting, not the rows.
pub struct Cut<'a, T> {
    reader: &'a mut Reader<T>,
    remaining: usize,
}

impl<T> Cut<'_, T> {
    pub fn remaining(&self) -> usize {
        self.remaining
    }

    /// Same budget as an ordinary turn. Only `None` exhausts the cut.
    pub fn visit(&mut self, out: &mut Vec<T>) -> Option<Turn> {
        if self.remaining == 0 {
            return None;
        }
        let owed = self.reader.heads[self.reader.next].owed;
        let (turn, _) = self.reader.take(out, owed);
        self.reader.heads[turn.block].owed -= turn.rows;
        self.remaining -= turn.rows;
        Some(turn)
    }
}

#[cfg(test)]
mod tests;
