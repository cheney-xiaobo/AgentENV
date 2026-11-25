//! Mirror-on-write: write the memory layer locally and stream the same bytes
//! to a second destination (shared filesystem) on a dedicated thread, hashing
//! them in order as they arrive.
//!
//! The local write is authoritative: any mirror failure only disables the
//! direct-publish fast path, and the caller falls back to the regular
//! copy+hash path during publish.

use std::any::Any;
use std::fs::OpenOptions;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use anyhow::{anyhow, bail, Context, Result};
use async_trait::async_trait;
use bytes::Bytes;
use overlaybd::virtual_file::VirtualFile;
use sha2::{Digest, Sha256};
use tokio::sync::{mpsc, oneshot};

pub(crate) struct Chunk {
    pub offset: u64,
    pub bytes: Bytes,
}

pub(crate) struct MirrorOutcome {
    /// Present only when the stream was complete and ordered.
    pub digest: Option<String>,
    pub size: u64,
}

#[derive(Default)]
pub(crate) struct MirrorStats {
    /// Pure local pwrite time accumulated by the producer.
    pub local_ns: AtomicU64,
    /// Time the producer blocked in `tx.send`.
    pub send_wait_ns: AtomicU64,
    /// Peak real channel depth (`max_capacity - capacity`).
    pub queue_max: AtomicUsize,
}

pub(crate) struct MirrorFile {
    local: Arc<dyn VirtualFile>,
    tx: Option<mpsc::Sender<Chunk>>,
    failed: Arc<AtomicBool>,
    stats: Arc<MirrorStats>,
}

impl MirrorFile {
    /// Wrap a local writer and start the pusher thread.
    pub(crate) fn create(
        local: Arc<dyn VirtualFile>,
        remote_path: &Path,
        queue_depth: usize,
        fsync: bool,
    ) -> Result<(Arc<dyn VirtualFile>, MirrorHandle)> {
        if let Some(parent) = remote_path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("create mirror dir {}", parent.display()))?;
        }
        let (tx, rx) = mpsc::channel::<Chunk>(queue_depth.max(1));
        let (done_tx, done_rx) = oneshot::channel();
        let failed = Arc::new(AtomicBool::new(false));
        let stats = Arc::new(MirrorStats::default());
        let path = remote_path.to_path_buf();

        let failed_thread = Arc::clone(&failed);
        std::thread::Builder::new()
            .name("aenv-mirror".into())
            .spawn(move || {
                let outcome = run_pusher(&path, rx, &failed_thread, fsync);
                let _ = done_tx.send(outcome);
            })
            .context("spawn mirror thread")?;

        let file = MirrorFile {
            local,
            tx: Some(tx),
            failed: Arc::clone(&failed),
            stats: Arc::clone(&stats),
        };
        Ok((
            Arc::new(file),
            MirrorHandle {
                done: done_rx,
                remote_path: remote_path.to_path_buf(),
                stats,
            },
        ))
    }
}

#[async_trait]
impl VirtualFile for MirrorFile {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.local.read_at(offset, len).await
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        let t0 = std::time::Instant::now();
        let n = self.local.write_at(offset, data).await?;
        self.stats
            .local_ns
            .fetch_add(t0.elapsed().as_nanos() as u64, Ordering::Relaxed);
        if n != data.len() {
            bail!("mirror: short local write at {offset}: {n}/{}", data.len());
        }
        if let Some(tx) = &self.tx {
            if !self.failed.load(Ordering::Acquire) {
                let depth = tx.max_capacity().saturating_sub(tx.capacity());
                self.stats.queue_max.fetch_max(depth, Ordering::AcqRel);

                let t1 = std::time::Instant::now();
                if tx
                    .send(Chunk {
                        offset,
                        bytes: Bytes::copy_from_slice(data),
                    })
                    .await
                    .is_err()
                {
                    self.failed.store(true, Ordering::Release);
                }
                self.stats
                    .send_wait_ns
                    .fetch_add(t1.elapsed().as_nanos() as u64, Ordering::Relaxed);
            }
        }
        Ok(n)
    }

    async fn size(&self) -> Result<u64> {
        self.local.size().await
    }

    async fn sync(&self) -> Result<()> {
        self.local.sync().await
    }

    /// Must stay `None`: exposing the inner `LocalFile` would let ZFile take
    /// its synchronous-pwrite fast path and bypass `write_at` above.
    fn as_any(&self) -> Option<&dyn Any> {
        None
    }
}

pub(crate) struct MirrorHandle {
    done: oneshot::Receiver<Result<MirrorOutcome>>,
    remote_path: PathBuf,
    stats: Arc<MirrorStats>,
}

impl MirrorHandle {
    /// Wait for the pusher to drain and finish. On failure the half-written
    /// remote file is removed so publish cannot accidentally reuse it.
    pub(crate) async fn finish(self) -> Result<MirrorOutcome> {
        let stats = Arc::clone(&self.stats);
        let outcome = self.done.await;
        crate::observability::stage_probe::emit(
            "capture.mem.mirror.local_pwrite",
            stats.local_ns.load(Ordering::Relaxed) / 1000,
            "",
        );
        crate::observability::stage_probe::emit(
            "capture.mem.mirror.send_wait",
            stats.send_wait_ns.load(Ordering::Relaxed) / 1000,
            "",
        );
        let qm = stats.queue_max.load(Ordering::Acquire);
        crate::observability::stage_probe::emit(
            "capture.mem.mirror.queue_max",
            qm as u64,
            format!("depth={qm}"),
        );
        match outcome {
            Ok(Ok(outcome)) => Ok(outcome),
            Ok(Err(err)) => {
                let _ = std::fs::remove_file(&self.remote_path);
                Err(err)
            }
            Err(_) => {
                let _ = std::fs::remove_file(&self.remote_path);
                Err(anyhow!("mirror thread panicked"))
            }
        }
    }
}

fn run_pusher(
    path: &Path,
    mut rx: mpsc::Receiver<Chunk>,
    failed: &AtomicBool,
    fsync: bool,
) -> Result<MirrorOutcome> {
    if std::env::var("AENV_MIRROR_FORCE_FAIL").is_ok() {
        return Err(anyhow!("forced mirror failure (test)"));
    }
    let _p_push = crate::observability::stage_probe::StageProbe::start(
        "capture.mem.mirror.push",
        format!("path={}", path.display()),
    );
    let file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(path)
        .with_context(|| format!("open mirror file {}", path.display()))?;

    let mut hasher = Sha256::new();
    let mut next = 0u64;
    let mut ordered = true;
    let mut hash_ns = 0u128;
    let mut write_ns = 0u128;
    let mut write_count = 0u64;
    let mut write_bytes = 0u64;

    while let Some(chunk) = rx.blocking_recv() {
        if chunk.offset != next {
            ordered = false;
        }
        let t_w = std::time::Instant::now();
        file.write_all_at(&chunk.bytes, chunk.offset)
            .with_context(|| format!("mirror pwrite at {}", chunk.offset))?;
        write_ns += t_w.elapsed().as_nanos();
        write_count += 1;
        write_bytes += chunk.bytes.len() as u64;
        if ordered {
            let t = std::time::Instant::now();
            hasher.update(&chunk.bytes);
            hash_ns += t.elapsed().as_nanos();
        }
        next = chunk.offset + chunk.bytes.len() as u64;
    }

    let t_fsync = std::time::Instant::now();
    if fsync {
        file.sync_all().context("mirror fsync")?;
    }
    crate::observability::stage_probe::emit(
        "capture.mem.mirror.fsync",
        t_fsync.elapsed().as_micros() as u64,
        format!("enabled={fsync}"),
    );

    crate::observability::stage_probe::emit(
        "capture.mem.mirror.write",
        (write_ns / 1000) as u64,
        format!("count={write_count}"),
    );
    crate::observability::stage_probe::emit(
        "capture.mem.mirror.hash",
        (hash_ns / 1000) as u64,
        format!("bytes={next}"),
    );
    crate::observability::stage_probe::emit(
        "capture.mem.mirror.write_count",
        write_count,
        format!("bytes={write_bytes}"),
    );
    crate::observability::stage_probe::emit(
        "capture.mem.mirror.write_avg_bytes",
        if write_count == 0 {
            0
        } else {
            write_bytes / write_count
        },
        "",
    );

    if !ordered || failed.load(Ordering::Acquire) {
        return Err(anyhow!("mirror stream not ordered or failed"));
    }

    Ok(MirrorOutcome {
        digest: Some(format!("sha256:{:x}", hasher.finalize())),
        size: next,
    })
}
