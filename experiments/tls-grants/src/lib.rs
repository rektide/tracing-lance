//! A single reader lends block IDs, never payload buffers. One cursor per
//! ordered emitting stream. No worker, I/O, tracing calls or waits in offer.
use rtrb::{Consumer, Producer, RingBuffer};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use try_lock::TryLock;

#[cfg(test)]
mod tests;

// A predecessor is (generation << 6) | block. Generation zero is reserved.
const FREE: u64 = 0;
const ROOT: u64 = 1;
const MAX_GENERATION: u64 = u64::MAX >> 6;
static RUN: AtomicU64 = AtomicU64::new(0);

/// Store in TLS or in the application's stream owner. Move it across threads
/// to continue that stream. No pointer, cleanup duty or private row storage.
#[derive(Default)]
pub struct Cursor {
    run: u64,
    last: u64,
    left: usize,
}

impl Cursor {
    pub fn block(&self) -> Option<usize> {
        (self.last != 0).then_some((self.last & 63) as usize)
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Refusal {
    /// No entire block available. Partial blocks may still have unused space.
    NoGrant,
    /// Lost a race to revoke an old lease or claim a free ID.
    Busy,
    Closed,
    WrongRun,
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Admission {
    Granted(usize),
    Continued(usize),
}

struct WriteEnd<T> {
    generation: u64,
    tx: Producer<T>,
}

#[repr(align(128))]
struct Block<T> {
    loan: TryLock<WriteEnd<T>>,
    // Sole reader follows this link before taking any rows. It is installed
    // before the first push, stays fixed, and is cleared only by the reader.
    previous: AtomicU64,
}

#[repr(align(128))]
struct Directory(AtomicU64);

pub struct Pool<T> {
    free: Directory,
    blocks: Box<[Block<T>]>,
    run: u64,
    depth: usize,
    closed: AtomicBool,
}

struct Head<T> {
    rx: Consumer<T>,
    completed: u64,
    extracted: usize,
}

pub struct Reader<T> {
    pool: Arc<Pool<T>>,
    heads: Box<[Head<T>]>,
    next: usize,
}

pub fn pool<T>(blocks: usize, depth: usize) -> (Arc<Pool<T>>, Reader<T>) {
    assert!((1..=64).contains(&blocks) && depth > 0);
    let mut slots = Vec::with_capacity(blocks);
    let mut heads = Vec::with_capacity(blocks);
    for _ in 0..blocks {
        let (tx, rx) = RingBuffer::new(depth);
        slots.push(Block {
            loan: TryLock::new(WriteEnd { generation: 0, tx }),
            previous: AtomicU64::new(FREE),
        });
        heads.push(Head {
            rx,
            completed: 0,
            extracted: 0,
        });
    }
    let run = RUN
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
        .expect("run exhausted")
        + 1;
    let pool = Arc::new(Pool {
        free: Directory(AtomicU64::new(u64::MAX >> (64 - blocks))),
        blocks: slots.into_boxed_slice(),
        run,
        depth,
        closed: AtomicBool::new(false),
    });
    let reader = Reader {
        pool: pool.clone(),
        heads: heads.into_boxed_slice(),
        next: 0,
    };
    (pool, reader)
}

impl<T> Pool<T> {
    pub fn free_blocks(&self) -> u32 {
        self.free.0.load(Ordering::Acquire).count_ones()
    }

    fn grant(&self) -> Result<usize, Refusal> {
        let mut bits = self.free.0.load(Ordering::Acquire);
        // Retry changes to the *directory*, never probe arbitrary blocks.
        for _ in 0..64 {
            if bits == 0 {
                return Err(Refusal::NoGrant);
            }
            match self.free.0.compare_exchange(bits, bits & (bits - 1), Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return Ok(bits.trailing_zeros() as usize),
                Err(new) => bits = new,
            }
        }
        Err(Refusal::Busy)
    }

    fn release(&self, id: usize) {
        let bit = 1_u64 << id;
        let old = self.free.0.fetch_or(bit, Ordering::Release);
        assert_eq!(old & bit, 0, "double return");
    }

    /// A rejection returns the original value. A successful push transfers
    /// ownership to memory only; never use it as an event-store receipt.
    pub fn offer(&self, cursor: &mut Cursor, row: T) -> Result<Admission, (Refusal, T)> {
        if self.closed.load(Ordering::Acquire) {
            return Err((Refusal::Closed, row));
        }
        if cursor.run != 0 && cursor.run != self.run {
            return Err((Refusal::WrongRun, row));
        }
        if cursor.left > 0 {
            let id = cursor.block().unwrap();
            let block = &self.blocks[id];
            let Some(mut end) = block.loan.try_lock() else {
                return Err((Refusal::Busy, row));
            };
            if end.generation == cursor.last >> 6 && block.previous.load(Ordering::Acquire) != FREE {
                assert!(end.tx.push(row).is_ok());
                cursor.left -= 1;
                return Ok(Admission::Continued(id));
            }
            // The reader reclaimed this partial lease while we were silent.
            // An old ticket is never allowed to append to a new incarnation.
            cursor.left = 0;
        }

        let id = match self.grant() {
            Ok(id) => id,
            Err(e) => return Err((e, row)),
        };
        let block = &self.blocks[id];
        let Some(mut end) = block.loan.try_lock() else {
            // An old cursor can still be checking its ticket under this lock.
            self.release(id);
            return Err((Refusal::Busy, row));
        };
        debug_assert_eq!(block.previous.load(Ordering::Relaxed), FREE);
        end.generation += 1; // Reader withholds the last incarnation from reuse.
        let ticket = (end.generation << 6) | id as u64;
        block.previous.store(cursor.last.max(ROOT), Ordering::Release);
        assert!(end.tx.push(row).is_ok());
        *cursor = Cursor {
            run: self.run,
            last: ticket,
            left: self.depth - 1,
        };
        Ok(Admission::Granted(id))
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Turn {
    pub block: usize,
    pub rows: usize,
    pub waiting_for_prior: bool,
    pub retired: bool,
}

impl<T> Reader<T> {
    /// Visit exactly one block. Set `recall` on a periodic sweep to return
    /// drained partial blocks without their emitter's participation.
    pub fn visit(&mut self, out: &mut Vec<T>, quantum: usize, recall: bool) -> Turn {
        assert!(out.len() < out.capacity() && quantum > 0);
        let id = self.next;
        self.next = (id + 1) % self.heads.len();
        let mut turn = Turn {
            block: id,
            rows: 0,
            waiting_for_prior: false,
            retired: false,
        };
        let block = &self.pool.blocks[id];
        let prev = block.previous.load(Ordering::Acquire);
        if prev == FREE {
            return turn;
        }
        if prev != ROOT {
            let earlier = &self.heads[(prev & 63) as usize];
            // A full prefix has already left the ring, even if a stale
            // writer inspecting its lease delays physical recycling. The
            // reader sees every generation; none can be skipped or reused.
            let through = earlier.completed + u64::from(earlier.extracted == self.pool.depth);
            if through < prev >> 6 {
                turn.waiting_for_prior = true;
                return turn;
            }
        }
        let head = &mut self.heads[id];
        let take = head.rx.slots().min(quantum).min(out.capacity() - out.len());
        if take != 0 {
            out.extend(head.rx.read_chunk(take).expect("sole reader"));
            head.extracted += take;
            turn.rows = take;
        }
        // This loan is needed only for reuse, never for reading a prefix.
        if (head.extracted == self.pool.depth || recall)
            && head.rx.is_empty()
            && let Some(end) = block.loan.try_lock()
            && head.rx.is_empty()
        {
            head.completed = end.generation;
            head.extracted = 0;
            block.previous.store(FREE, Ordering::Release);
            drop(end);
            if head.completed < MAX_GENERATION {
                self.pool.release(id);
            }
            turn.retired = true;
        }
        turn
    }
}

impl<T> Drop for Reader<T> {
    fn drop(&mut self) {
        // Abandonment is NOT a shutdown fence. Join emitters and drain first.
        self.pool.closed.store(true, Ordering::Release);
    }
}
