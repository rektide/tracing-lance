use super::{
    DEADLINE, IDLE_READ,
    fixture::{A_HOT, A_PREFIX, check_a, check_b},
    pipe::{Gate, reply},
    runtime,
};
use lance::dataset::mem_wal::WalTailer;
use std::collections::BTreeMap;
use tracing_lance::{CaptureId, FieldLayout, Observation, Source};

pub(super) struct Follow {
    run: CaptureId,
    tail: WalTailer,
    next: u64,
    pub(super) rows: Vec<Observation>,
}

impl Follow {
    pub(super) async fn open(source: &Source, run: CaptureId) -> Self {
        Self {
            run,
            tail: source.wal_tailer(run).await.unwrap(),
            next: 1,
            rows: vec![],
        }
    }

    pub(super) fn last_entry(&self) -> u64 {
        self.next - 1
    }

    // Read at most one entry per shard per sweep, in physical position order.
    // `None` does not advance the cursor. Inspect every batch in each entry.
    pub(super) async fn poll(&mut self, source: &Source) -> bool {
        let Some(entry) = self.tail.read_entry(self.next).await.unwrap() else {
            return false;
        };
        assert_eq!((entry.shard_id, entry.entry_position, entry.writer_epoch), (self.run.0, self.next, 1));
        self.next += 1;
        for batch in entry.batches {
            if matches!(source.layout().fields(), FieldLayout::TaggedJsonb) {
                let schema = batch.schema();
                let field = schema.field_with_name("fields").unwrap();
                assert_eq!(field.data_type(), &arrow_schema::DataType::LargeBinary);
                assert_eq!(field.metadata().get("ARROW:extension:name").map(String::as_str), Some("lance.json"));
            }
            for (occurrence, row) in source.layout().decode(&batch).unwrap() {
                assert_eq!(occurrence.capture_id, self.run, "observation in the wrong shard");
                assert_eq!(occurrence.producer_seq.get(), self.rows.len() as u64 + 1, "gap or duplicate producer sequence");
                self.rows.push(row);
            }
        }
        true
    }
}

#[derive(Default)]
struct Witness(BTreeMap<CaptureId, Follow>);

impl Witness {
    async fn accept(&mut self, source: &Source, prior_a: Option<CaptureId>, a_len: usize, b_len: usize, hot: bool) -> (CaptureId, Option<CaptureId>) {
        let expected_runs = if b_len == 0 { 1 } else { 2 };
        loop {
            let discovered = source.discover_runs().await.unwrap();
            assert!(discovered.issues.is_empty());
            for run in discovered.runs {
                if let std::collections::btree_map::Entry::Vacant(entry) = self.0.entry(run) {
                    entry.insert(Follow::open(source, run).await);
                }
            }
            assert!(self.0.len() <= expected_runs, "unexpected native run");
            let mut advanced = false;
            for follow in self.0.values_mut() {
                advanced |= follow.poll(source).await;
            }
            if self.0.len() == expected_runs {
                let a = prior_a.unwrap_or_else(|| *self.0.keys().next().unwrap());
                let b = self.0.keys().copied().find(|&run| run != a);
                let a_seen = self.0[&a].rows.len();
                let b_seen = b.map_or(0, |run| self.0[&run].rows.len());
                assert!((hot || a_seen <= a_len) && b_seen <= b_len, "unexpected extra rows: A={a_seen} B={b_seen}");
                if a_seen >= a_len && b_seen == b_len && (hot || !advanced) {
                    assert_base_empty(source).await;
                    return (a, b);
                }
            }
            if !advanced {
                tokio::time::sleep(IDLE_READ).await;
            }
        }
    }
}

pub(super) async fn assert_base_empty(source: &Source) {
    let base = source.open_dataset().await.unwrap();
    assert_eq!(
        base.count_rows(None).await.unwrap(),
        0,
        "native WAL must not appear in a base scan before archive"
    );
}

pub(super) fn observe_fan_in(source: &Source, gate: &mut Gate) {
    let rt = runtime();
    let mut witness = Witness::default();
    let mut a = None;
    let mut a_final = 0;
    for (cmd, b_len) in [("a-only", 0), ("both", 1), ("a-paused", 2), ("a-killed", 3), ("b-stopped", 3)] {
        gate.expect(cmd);
        if cmd == "a-paused" {
            a_final = gate.read().parse().unwrap();
        }
        let a_len = match cmd {
            "a-only" => A_PREFIX,
            "both" => A_HOT,
            _ => a_final,
        };
        let (run_a, b) = rt.block_on(async {
            tokio::time::timeout(DEADLINE, witness.accept(source, a, a_len, b_len, cmd == "both"))
                .await
                .unwrap_or_else(|_| panic!("WAL observation deadline at {cmd}"))
        });
        a = Some(run_a);
        check_a(run_a, &witness.0[&run_a].rows);
        if let Some(run_b) = b {
            check_b(&witness.0[&run_b].rows);
        }
        let value = match cmd {
            "a-only" => run_a.to_string(),
            "both" => b.unwrap().to_string(),
            _ => String::new(),
        };
        reply(cmd, &value);
    }
}
