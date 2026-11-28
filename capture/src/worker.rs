use crate::{
    CaptureLayer, Error, Result, Uuid,
    archive::Table,
    lifecycle::{Head, Root},
    now_us,
};
use std::{
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
        mpsc::{self, Receiver, RecvTimeoutError, SyncSender},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

#[derive(Clone)]
pub struct Config {
    pub target: String,
    pub queue_capacity: usize,
    pub batch_rows: usize,
    pub wal_flush_interval: Duration,
    pub table_write_interval: Duration,
    pub cleanup_interval: Duration,
    pub wal_retention: Duration,
}
impl Config {
    pub fn new(application_target: impl Into<String>) -> Self {
        Self {
            target: application_target.into(),
            queue_capacity: 256,
            batch_rows: 64,
            wal_flush_interval: Duration::from_millis(100),
            table_write_interval: Duration::from_secs(30),
            cleanup_interval: Duration::from_secs(60),
            wal_retention: Duration::from_secs(3600),
        }
    }
    fn check(&self) -> Result<()> {
        let t = &self.target;
        if t.is_empty()
            || t.len() > 128
            || !t.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
            || ["tracing_lance", "lance", "datafusion", "object_store", "tokio", "arrow"]
                .iter()
                .any(|p| t == p || t.strip_prefix(p).is_some_and(|s| s.starts_with('_')))
            || !(1..=64).contains(&self.batch_rows)
            || !(1..=4096).contains(&self.queue_capacity)
            || [self.wal_flush_interval, self.table_write_interval, self.cleanup_interval]
                .iter()
                .any(|d| d.is_zero() || Instant::now().checked_add(*d).is_none())
        {
            return Err(Error::Invalid);
        }
        Ok(())
    }
}
#[derive(Default)]
struct Stats {
    enqueued: AtomicU64,
    dropped: AtomicU64,
    wal: AtomicU64,
    table: AtomicU64,
    floor: AtomicU64,
    errors: AtomicU64,
    failed: AtomicBool,
}
#[derive(Debug, Clone, Copy)]
pub struct Progress {
    pub enqueued: u64,
    pub dropped: u64,
    pub wal_ordinal: u64,
    pub table_ordinal: u64,
    pub retired_segment: u64,
    pub maintenance_errors: u64,
    pub wal_failed: bool,
}
impl Progress {
    pub fn unmaterialized_rows(self) -> u64 {
        self.wal_ordinal.saturating_sub(self.table_ordinal)
    }
}
enum Message {
    Row(Vec<u8>),
    Flush(mpsc::Sender<u64>),
}
pub(crate) struct Sink {
    tx: Mutex<Option<SyncSender<Message>>>,
    stats: Arc<Stats>,
}
impl Sink {
    pub fn reject(&self) {
        self.stats.dropped.fetch_add(1, Relaxed);
    }
    pub fn offer(&self, b: Vec<u8>) {
        if let Ok(tx) = self.tx.try_lock()
            && let Some(tx) = tx.as_ref()
            && tx.try_send(Message::Row(b)).is_ok()
        {
            self.stats.enqueued.fetch_add(1, Relaxed);
        } else {
            self.reject();
        }
    }
}
/// Blocking controls. Dropping drains queued WAL work and joins both owners;
/// use shutdown to observe the result. Neither forces table materialization.
pub struct Control {
    sink: Arc<Sink>,
    wal: Option<JoinHandle<Result<()>>>,
    maint: Option<JoinHandle<()>>,
    stop: Option<mpsc::Sender<()>>,
}
impl Control {
    pub fn progress(&self) -> Progress {
        let s = &self.sink.stats;
        Progress {
            enqueued: s.enqueued.load(Relaxed),
            dropped: s.dropped.load(Relaxed),
            table_ordinal: s.table.load(Relaxed),
            wal_ordinal: s.wal.load(Relaxed),
            retired_segment: s.floor.load(Relaxed),
            maintenance_errors: s.errors.load(Relaxed),
            wal_failed: s.failed.load(Relaxed),
        }
    }
    /// FIFO barrier: seal all previously enqueued rows and return the WAL ordinal.
    pub fn flush(&self) -> Result<u64> {
        let (reply, rx) = mpsc::channel();
        self.sink
            .tx
            .lock()
            .map_err(|_| Error::Stopped)?
            .as_ref()
            .ok_or(Error::Stopped)?
            .send(Message::Flush(reply))
            .map_err(|_| Error::Stopped)?;
        rx.recv().map_err(|_| Error::Stopped)
    }
    fn stop(&mut self) -> Result<()> {
        self.sink.tx.lock().unwrap().take();
        let a = self.wal.take().map(|t| t.join().unwrap_or(Err(Error::Stopped))).transpose();
        self.stop.take();
        let b = self.maint.take().map(|t| t.join().map_err(|_| Error::Stopped)).transpose();
        a?;
        b?;
        Ok(())
    }
    pub fn shutdown(mut self) -> Result<Progress> {
        self.stop()?;
        Ok(self.progress())
    }
}
impl Drop for Control {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

fn write_wal(root: Root, mut h: Head, cfg: &Config, stats: &Stats, rx: Receiver<Message>) -> Result<()> {
    let mut rows = Vec::new();
    let mut deadline = Instant::now();
    let mut flush = |rows: &mut Vec<Vec<u8>>| -> Result<()> {
        if !rows.is_empty() {
            root.append(&mut h, rows)?;
            stats.wal.store(h.tip.end, Relaxed);
            rows.clear();
        }
        Ok(())
    };
    loop {
        if !rows.is_empty() && Instant::now() >= deadline {
            flush(&mut rows)?;
        }
        let msg = if rows.is_empty() {
            rx.recv().map_err(|_| RecvTimeoutError::Disconnected)
        } else {
            rx.recv_timeout(deadline.saturating_duration_since(Instant::now()))
        };
        match msg {
            Ok(Message::Row(b)) => {
                if rows.is_empty() {
                    deadline = Instant::now() + cfg.wal_flush_interval;
                }
                rows.push(b);
                if rows.len() >= cfg.batch_rows {
                    flush(&mut rows)?;
                }
            }
            Ok(Message::Flush(tx)) => {
                flush(&mut rows)?;
                let _ = tx.send(stats.wal.load(Relaxed));
            }
            Err(RecvTimeoutError::Timeout) => flush(&mut rows)?,
            Err(RecvTimeoutError::Disconnected) => return flush(&mut rows),
        }
    }
}

fn maintain(root: Root, table: Table, cfg: &Config, stats: &Stats, stop: Receiver<()>) {
    let mut table_due = Instant::now() + cfg.table_write_interval;
    let mut clean_due = Instant::now() + cfg.cleanup_interval;
    let mut archive_through = 0;
    let mut cleaning = false;
    loop {
        let timeout = if archive_through > 0 || cleaning {
            Duration::ZERO
        } else {
            table_due.min(clean_due).saturating_duration_since(Instant::now())
        };
        if !matches!(stop.recv_timeout(timeout), Err(RecvTimeoutError::Timeout)) {
            return;
        }
        let now = Instant::now();
        let table_tick = now >= table_due;
        if table_tick {
            table_due = now + cfg.table_write_interval;
        }
        if now >= clean_due {
            clean_due = now + cfg.cleanup_interval;
            cleaning = true;
        }
        let a = (|| -> Result<()> {
            if table_tick {
                archive_through = root.head()?.tip.seq;
            }
            if archive_through > 0 {
                let p = table.checked_head(&root)?;
                stats.table.store(p.end, Relaxed);
                if p.seq < archive_through {
                    let s = root.seal(p.seq + 1)?;
                    table.append(&root, s)?;
                    stats.table.store(s.end, Relaxed);
                    if s.seq == archive_through {
                        archive_through = 0;
                    }
                } else {
                    archive_through = 0;
                }
            }
            Ok(())
        })();
        if a.is_err() {
            archive_through = 0;
            stats.errors.fetch_add(1, Relaxed);
            tracing::warn!(target:"tracing_lance", "table write not verified; retaining backlog");
        }
        let c = (|| -> Result<bool> {
            if !cleaning {
                return Ok(false);
            }
            let f = root.floor()?;
            if f.deleting {
                table.at(f.point)?;
                root.finish_delete(f.point)?;
            }
            let h = root.head()?.tip;
            if f.point.seq == h.seq {
                return Ok(false);
            }
            let s = root.seal(f.point.seq + 1)?;
            if now_us()?
                .checked_sub(s.sealed_us)
                .is_none_or(|us| Duration::from_micros(us) < cfg.wal_retention)
            {
                return Ok(false);
            }
            if table.head()?.seq < s.seq {
                return Ok(false);
            }
            table.prove(&root, s)?;
            if !root.retire(s)? {
                return Ok(false);
            }
            stats.floor.store(s.seq, Relaxed);
            Ok(true)
        })();
        cleaning = c.unwrap_or_else(|_| {
            stats.errors.fetch_add(1, Relaxed);
            tracing::warn!(target:"tracing_lance","cleanup not verified; retaining WAL");
            false
        });
    }
}

/// Open a previously initialized capture root. Call outside a Tokio runtime.
pub fn start(path: &Path, id: Uuid, cfg: Config) -> Result<(CaptureLayer, Control)> {
    cfg.check()?;
    if tokio::runtime::Handle::try_current().is_ok() {
        return Err(Error::Invalid);
    }
    let root = Root::open(path, id)?;
    let guard = Arc::new(root.owner()?);
    let h = root.recover()?;
    let table = Table::new(&root)?;
    let archived = table.checked_head(&root)?;
    let floor = root.floor()?;
    table.at(floor.point)?;
    if floor.deleting {
        root.finish_delete(floor.point)?;
    }
    let stats = Arc::new(Stats::default());
    stats.wal.store(h.tip.end, Relaxed);
    stats.table.store(archived.end, Relaxed);
    stats.floor.store(floor.point.seq, Relaxed);
    let (tx, rx) = mpsc::sync_channel(cfg.queue_capacity);
    let (stop, stopped) = mpsc::channel();
    let sink = Arc::new(Sink {
        tx: Mutex::new(Some(tx)),
        stats: stats.clone(),
    });
    let layer = CaptureLayer {
        target: cfg.target.clone(),
        sink: sink.clone(),
        run: Uuid::new_v4(),
        next: AtomicU64::new(1),
    };
    let wal = {
        let r = root.clone();
        let s = stats.clone();
        let c = cfg.clone();
        let g = guard.clone();
        thread::Builder::new().name("tracing-lance-wal".into()).spawn(move || {
            let _guard = g;
            let result = write_wal(r, h, &c, &s, rx);
            if result.is_err() {
                s.failed.store(true, Relaxed);
            }
            result
        })?
    };
    let maint = thread::Builder::new().name("tracing-lance-table".into()).spawn(move || {
        let _guard = guard;
        maintain(root, table, &cfg, &stats, stopped)
    })?;
    Ok((
        layer,
        Control {
            sink,
            wal: Some(wal),
            maint: Some(maint),
            stop: Some(stop),
        },
    ))
}
