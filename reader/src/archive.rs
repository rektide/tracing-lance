use crate::{ReadError, Result};
use lance::Dataset;
use std::{fs, future::Future, io::ErrorKind, os::unix::fs::MetadataExt, path::PathBuf};
use tokio::runtime::{Builder, Runtime};
use tracing_lance_history::{Point, Root, Seal, TraceRow, archive};
use uuid::Uuid;

pub(crate) struct Archive {
    path: PathBuf,
    inode: (u64, u64),
    generation: Uuid,
    runtime: Option<Runtime>,
}
pub(crate) struct View {
    pub floor: Point,
    pub latest: Seal,
    pub predecessors: [Option<Point>; 2],
    cold: Dataset,
    visible: Dataset,
}

impl Archive {
    pub fn new(root: &Root) -> Result<Self> {
        let path = root.path().join(archive::TABLE_NAME);
        let inode = Self::inode(&path)?;
        if inode.0 != fs::metadata(root.path()).map_err(|_| ReadError::SourceIo)?.dev() {
            return Err(ReadError::RootBinding);
        }
        let runtime = Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(4)
            .build()
            .map_err(|_| ReadError::SourceIo)?;
        Ok(Self {
            path,
            inode,
            generation: root.generation(),
            runtime: Some(runtime),
        })
    }

    fn inode(path: &PathBuf) -> Result<(u64, u64)> {
        let m = fs::symlink_metadata(path).map_err(|e| match e.kind() {
            ErrorKind::NotFound => ReadError::SourceMissing,
            _ => ReadError::SourceIo,
        })?;
        if !m.is_dir() {
            return Err(ReadError::RootBinding);
        }
        Ok((m.dev(), m.ino()))
    }

    pub fn recheck(&self) -> Result<()> {
        if Self::inode(&self.path)? != self.inode {
            return Err(ReadError::RootBinding);
        }
        Ok(())
    }

    fn run<T>(&self, f: impl Future<Output = Result<T>>) -> Result<T> {
        // No gate in these operations. Scope tracing for synchronous work on
        // this thread; upstream logging/worker threads aren't a privacy API.
        let quiet = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
        tracing::dispatcher::with_default(&quiet, || self.runtime.as_ref().unwrap().block_on(f))
    }

    pub fn observe(&self, floor: Point, opening: bool, check_predecessors: bool) -> Result<View> {
        #[cfg(test)]
        crate::tests::archive_observed();
        self.recheck()?;
        self.run(async {
            let visible = Dataset::open(self.path.to_str().ok_or(ReadError::InvalidRoot)?)
                .await
                .map_err(|_| ReadError::InvalidArchive)?;
            let latest = archive::receipt(&visible, self.generation).await?;
            floor.through(latest.point())?;
            if opening && floor.seq != 0 {
                archive::checkout(&visible, 0, self.generation).await?;
            }
            let (cold, receipt) = archive::checkout(&visible, floor.seq, self.generation).await?;
            if receipt.point() != floor {
                return Err(ReadError::InvalidArchive);
            }
            let mut predecessors = [None; 2];
            if check_predecessors {
                if latest.seq != 0 {
                    predecessors[0] = Some(archive::predecessor(&visible, latest).await?);
                }
                if receipt.seq != 0 && receipt.seq != latest.seq {
                    predecessors[1] = Some(archive::predecessor(&cold, receipt).await?);
                }
            }
            Ok(View {
                floor,
                latest,
                predecessors,
                cold,
                visible,
            })
        })
    }

    pub fn visible_point(&self, view: &View, point: Point) -> Result<()> {
        self.run(async {
            let (_, s) = archive::checkout(&view.visible, point.seq, self.generation).await?;
            if s.point() != point {
                return Err(ReadError::InvalidArchive);
            }
            Ok(())
        })
    }

    pub fn cold_page(&self, view: &View, first: u64, cut: u64, boundary: Option<Point>) -> Result<(Seal, Vec<TraceRow>)> {
        self.run(async {
            let seq = archive::segment_at(&view.cold, self.generation, first).await?;
            if seq == 0 || seq > view.floor.seq {
                return Err(ReadError::InvalidArchive);
            }
            let (_, s) = archive::checkout(&view.cold, seq, self.generation).await?;
            let previous = archive::predecessor(&view.cold, s).await?;
            if boundary.is_some_and(|p| p != previous) {
                return Err(ReadError::InconsistentHistory);
            }
            s.point().through(view.floor)?;
            let rows = archive::rows(&view.cold, s, first, s.end.min(cut)).await?;
            Ok((s, rows))
        })
    }

    pub fn compare_overlap(&self, view: &View, s: Seal, rows: &[TraceRow]) -> Result<()> {
        self.run(async {
            archive::verify(&view.visible, s, &archive::batch(s, rows)?).await?;
            Ok(())
        })
    }
}

impl Drop for Archive {
    fn drop(&mut self) {
        // Avoid Tokio's runtime-drop panic even if this handle is mistakenly
        // dropped inside an executor. No capture worker belongs to this runtime.
        if tokio::runtime::Handle::try_current().is_ok()
            && let Some(runtime) = self.runtime.take()
        {
            runtime.shutdown_background();
        }
    }
}
