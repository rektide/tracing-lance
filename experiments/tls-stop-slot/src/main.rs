#![forbid(unsafe_code)]
//! One-block cut witness for design/tracing/tls-batch-stop-slot0.gpt63a.md.
//! A turn splits take from swap. After a stop, the two sides no longer
//! compete for that slot, so restoration is folded into the losing turn.
use arc_swap::ArcSwapOption;
use crossbeam_utils::atomic::AtomicCell;
use std::sync::{Arc, Barrier};

const N: usize = 4;
#[derive(PartialEq, Debug)]
enum Packet {
    Empty,
    Data(usize, String),
    Stop,
}
type Carrier = Box<Packet>;
type Cell = AtomicCell<Option<Carrier>>;
type Block = [Cell; N];
fn parcel(p: Packet) -> Option<Carrier> {
    Some(Box::new(p))
}
fn block() -> Block {
    std::array::from_fn(|_| Cell::new(parcel(Packet::Empty)))
}
fn data(n: usize) -> Packet {
    Packet::Data(n, format!("row{n}"))
}

struct Writer {
    at: usize,
    hand: Option<Carrier>,
    prepared: [Option<Packet>; N],
    lost: bool,
}
impl Writer {
    fn new() -> Self {
        Self {
            at: 0,
            hand: None,
            prepared: std::array::from_fn(|i| Some(data(i))),
            lost: false,
        }
    }

    fn turn(&mut self, b: &Block) {
        let i = self.at;
        if self.lost || i == N {
            return;
        }
        let Some(mut mine) = self.hand.take() else {
            let p = b[i].take().unwrap();
            if *p == Packet::Stop {
                self.lost = true;
                b[i].store(Some(p));
            } else {
                assert_eq!(*p, Packet::Empty);
                self.hand = Some(p);
            }
            return;
        };
        *mine = self.prepared[i].take().unwrap();
        match b[i].swap(Some(mine)) {
            None => self.at += 1,
            Some(stop) => {
                assert_eq!(*stop, Packet::Stop);
                let mine = b[i].take().unwrap();
                assert_eq!(*mine, data(i));
                self.hand = Some(mine);
                b[i].store(Some(stop));
                self.lost = true;
            }
        }
    }
}
// Count the original carriers, not just their unboxed contents.
#[allow(clippy::vec_box)]
struct Head {
    rows: Vec<Carrier>,
    spare: Option<Carrier>,
    ended: bool,
}
impl Head {
    fn new() -> Self {
        Self {
            rows: Vec::with_capacity(N),
            spare: parcel(Packet::Stop),
            ended: false,
        }
    }
    fn turn(&mut self, b: &Block) {
        if self.ended {
            return;
        }
        let i = self.rows.len();
        if self.spare.is_none() {
            self.spare = b[i - 1].take();
            assert_eq!(self.spare.as_deref(), Some(&Packet::Stop));
            self.ended = i == N;
            return;
        }
        self.spare = b[i].swap(self.spare.take());
        if self.spare.as_deref().is_none_or(|p| *p == Packet::Empty) {
            self.ended = true;
            return;
        }
        let p = self.spare.take().unwrap();
        assert_eq!(*p, data(i));
        self.rows.push(p);
    }
    fn check(&self, w: &Writer, b: &Block) {
        assert!(self.ended);
        assert_eq!(self.rows.len(), w.at);
        let mut count = self.rows.len() + usize::from(self.spare.is_some()) + usize::from(w.hand.is_some());
        for slot in b {
            if let Some(left) = slot.take() {
                assert!(!matches!(*left, Packet::Data(..)));
                count += 1;
            }
        }
        assert_eq!(count, N + 1);
    }
}
fn main() {
    assert!(Cell::is_lock_free());
    let mut counts = [0usize; N + 1];
    for script in (0u32..(1 << (4 * N))).filter(|s| s.count_ones() == 2 * N as u32) {
        let (b, mut w, mut r) = (block(), Writer::new(), Head::new());
        for k in 0..4 * N {
            if script & (1 << k) == 0 { w.turn(&b) } else { r.turn(&b) }
        }
        r.check(&w, &b);
        counts[w.at] += 1;
    }
    println!("schedules by accepted prefix: {counts:?}");
    for pause in [4, 5, 6] {
        let shared = ArcSwapOption::from(Some(Arc::new(block())));
        let gate = Barrier::new(2);
        std::thread::scope(|s| {
            let p = s.spawn(|| {
                let old = shared.load();
                let b = old.as_ref().unwrap();
                let mut w = Writer::new();
                for _ in 0..pause {
                    w.turn(b)
                }
                gate.wait();
                gate.wait();
                for _ in pause..2 * N {
                    w.turn(b)
                }
                w
            });
            gate.wait();
            let mut old = shared.swap(Some(Arc::new(block()))).unwrap();
            let mut r = Head::new();
            while !r.ended {
                r.turn(&old)
            }
            assert_eq!(r.rows.len(), pause / 2);
            assert!(Arc::get_mut(&mut old).is_none());
            gate.wait();
            let w = p.join().unwrap();
            let b = Arc::get_mut(&mut old).unwrap();
            r.check(&w, b);
            println!("pause {pause}, drained {} before resume; regained exclusivity after release", w.at);
        });
    }
}
