//! Mirror-on-write: write the memory layer locally and stream the same bytes
//! to a second destination on a dedicated thread, hashing them in order as they
//! arrive.
//!
//! Three destinations are supported:
//! - a local path (shared filesystem, `MirrorFile::create`),
//! - a hash-only side channel (`MirrorFile::create_hash_only`),
//! - a remote object-store temp key (`MirrorFile::create_oss`), which is
//!   promoted to its content-addressed key with a server-side copy.
//!
//! The local write is authoritative: any side-channel failure only disables the
//! fast path, and the caller falls back to the regular copy+hash path during
//! publish.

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
use uuid::Uuid;

use crate::snapshot::repository::interfaces::CaptureUploadSink;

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

enum MirrorTarget {
    Local(PathBuf),
    HashOnly,
    Oss,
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
                let outcome = run_pusher(Some(&path), rx, &failed_thread, fsync);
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
                target: MirrorTarget::Local(remote_path.to_path_buf()),
                stats,
            },
        ))
    }

    /// Wrap a local writer and hash the same byte stream on a dedicated
    /// thread, without writing a second copy. Used by backends that keep the
    /// layer local (OSS) but want the digest available at publish time.
    pub(crate) fn create_hash_only(
        local: Arc<dyn VirtualFile>,
        queue_depth: usize,
    ) -> Result<(Arc<dyn VirtualFile>, MirrorHandle)> {
        let (tx, rx) = mpsc::channel::<Chunk>(queue_depth.max(1));
        let (done_tx, done_rx) = oneshot::channel();
        let failed = Arc::new(AtomicBool::new(false));
        let stats = Arc::new(MirrorStats::default());

        let failed_thread = Arc::clone(&failed);
        std::thread::Builder::new()
            .name("aenv-hash".into())
            .spawn(move || {
                let outcome = run_pusher(None, rx, &failed_thread, false);
                let _ = done_tx.send(outcome);
            })
            .context("spawn memory hash thread")?;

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
                target: MirrorTarget::HashOnly,
                stats,
            },
        ))
    }

    /// Wrap a local writer and stream the same bytes to a remote temp key.
    /// On success the temp object is copied to `managed-layers/<digest>` and
    /// the temp object is removed; on failure the temp object is removed and
    /// the caller falls back to the normal publish upload.
    pub(crate) fn create_oss(
        local: Arc<dyn VirtualFile>,
        sink: CaptureUploadSink,
        queue_depth: usize,
    ) -> Result<(Arc<dyn VirtualFile>, MirrorHandle)> {
        let (tx, rx) = mpsc::channel::<Chunk>(queue_depth.max(1));
        let (done_tx, done_rx) = oneshot::channel();
        let failed = Arc::new(AtomicBool::new(false));
        let stats = Arc::new(MirrorStats::default());
        let temp_key = format!("{}{}", sink.temp_key_prefix, Uuid::now_v7());

        let failed_task = Arc::clone(&failed);
        tokio::spawn(run_oss_pusher(sink, temp_key, rx, failed_task, done_tx));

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
                target: MirrorTarget::Oss,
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
    target: MirrorTarget,
    stats: Arc<MirrorStats>,
}

impl MirrorHandle {
    pub(crate) fn is_hash_only(&self) -> bool {
        matches!(self.target, MirrorTarget::HashOnly)
    }

    pub(crate) fn is_oss(&self) -> bool {
        matches!(self.target, MirrorTarget::Oss)
    }

    /// Wait for the pusher to drain and finish. On failure the half-written
    /// remote file is removed so publish cannot accidentally reuse it.
    pub(crate) async fn finish(self) -> Result<MirrorOutcome> {
        let stats = Arc::clone(&self.stats);
        let (local_label, send_label, queue_label) = match &self.target {
            MirrorTarget::Local(_) => (
                "capture.mem.mirror.local_pwrite",
                "capture.mem.mirror.send_wait",
                "capture.mem.mirror.queue_max",
            ),
            MirrorTarget::HashOnly => (
                "capture.mem.hash.local_pwrite",
                "capture.mem.hash.send_wait",
                "capture.mem.hash.queue_max",
            ),
            MirrorTarget::Oss => (
                "capture.mem.oss.local_pwrite",
                "capture.mem.oss.send_wait",
                "capture.mem.oss.queue_max",
            ),
        };
        let outcome = self.done.await;
        crate::observability::stage_probe::emit(
            local_label,
            stats.local_ns.load(Ordering::Relaxed) / 1000,
            "",
        );
        crate::observability::stage_probe::emit(
            send_label,
            stats.send_wait_ns.load(Ordering::Relaxed) / 1000,
            "",
        );
        let qm = stats.queue_max.load(Ordering::Acquire);
        crate::observability::stage_probe::emit(queue_label, qm as u64, format!("depth={qm}"));
        match outcome {
            Ok(Ok(outcome)) => Ok(outcome),
            Ok(Err(err)) => {
                if let MirrorTarget::Local(path) = &self.target {
                    let _ = std::fs::remove_file(path);
                }
                Err(err)
            }
            Err(_) => {
                if let MirrorTarget::Local(path) = &self.target {
                    let _ = std::fs::remove_file(path);
                }
                Err(anyhow!("mirror thread panicked"))
            }
        }
    }
}

struct ProbeLabels {
    push: &'static str,
    fsync: &'static str,
    write: &'static str,
    hash: &'static str,
    write_count: &'static str,
    write_avg_bytes: &'static str,
}

const MIRROR_LABELS: ProbeLabels = ProbeLabels {
    push: "capture.mem.mirror.push",
    fsync: "capture.mem.mirror.fsync",
    write: "capture.mem.mirror.write",
    hash: "capture.mem.mirror.hash",
    write_count: "capture.mem.mirror.write_count",
    write_avg_bytes: "capture.mem.mirror.write_avg_bytes",
};

const HASH_LABELS: ProbeLabels = ProbeLabels {
    push: "capture.mem.hash.push",
    fsync: "capture.mem.hash.fsync",
    write: "capture.mem.hash.write",
    hash: "capture.mem.hash.hash",
    write_count: "capture.mem.hash.write_count",
    write_avg_bytes: "capture.mem.hash.write_avg_bytes",
};

const OSS_LABELS: ProbeLabels = ProbeLabels {
    push: "capture.mem.oss.push",
    fsync: "capture.mem.oss.fsync",
    write: "capture.mem.oss.write",
    hash: "capture.mem.oss.hash",
    write_count: "capture.mem.oss.write_count",
    write_avg_bytes: "capture.mem.oss.write_avg_bytes",
};

fn run_pusher(
    path: Option<&Path>,
    mut rx: mpsc::Receiver<Chunk>,
    failed: &AtomicBool,
    fsync: bool,
) -> Result<MirrorOutcome> {
    if std::env::var("AENV_MIRROR_FORCE_FAIL").is_ok() {
        return Err(anyhow!("forced mirror failure (test)"));
    }
    let labels = if path.is_some() {
        &MIRROR_LABELS
    } else {
        &HASH_LABELS
    };
    let _p_push = crate::observability::stage_probe::StageProbe::start(
        labels.push,
        match path {
            Some(path) => format!("path={}", path.display()),
            None => "hash_only=true".to_string(),
        },
    );
    let file = match path {
        Some(path) => Some(
            OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(path)
                .with_context(|| format!("open mirror file {}", path.display()))?,
        ),
        None => None,
    };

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
        if let Some(file) = &file {
            let t_w = std::time::Instant::now();
            file.write_all_at(&chunk.bytes, chunk.offset)
                .with_context(|| format!("mirror pwrite at {}", chunk.offset))?;
            write_ns += t_w.elapsed().as_nanos();
            write_count += 1;
            write_bytes += chunk.bytes.len() as u64;
        }
        if ordered {
            let t = std::time::Instant::now();
            hasher.update(&chunk.bytes);
            hash_ns += t.elapsed().as_nanos();
        }
        next = chunk.offset + chunk.bytes.len() as u64;
    }

    let t_fsync = std::time::Instant::now();
    if fsync {
        if let Some(file) = &file {
            file.sync_all().context("mirror fsync")?;
        }
    }
    crate::observability::stage_probe::emit(
        labels.fsync,
        t_fsync.elapsed().as_micros() as u64,
        format!("enabled={fsync}"),
    );

    crate::observability::stage_probe::emit(
        labels.write,
        (write_ns / 1000) as u64,
        format!("count={write_count}"),
    );
    crate::observability::stage_probe::emit(
        labels.hash,
        (hash_ns / 1000) as u64,
        format!("bytes={next}"),
    );
    crate::observability::stage_probe::emit(
        labels.write_count,
        write_count,
        format!("bytes={write_bytes}"),
    );
    crate::observability::stage_probe::emit(
        labels.write_avg_bytes,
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

async fn run_oss_pusher(
    sink: CaptureUploadSink,
    temp_key: String,
    mut rx: mpsc::Receiver<Chunk>,
    failed: Arc<AtomicBool>,
    done_tx: oneshot::Sender<Result<MirrorOutcome>>,
) {
    let client = Arc::clone(&sink.client);
    let final_key_prefix = sink.final_key_prefix.clone();
    let result = async {
        let _p_push = crate::observability::stage_probe::StageProbe::start(
            OSS_LABELS.push,
            format!("key={temp_key}"),
        );
        let mut writer = client.open_writer(&temp_key).await?;

        let mut hasher = Sha256::new();
        let mut next = 0u64;
        let mut ordered = true;
        let mut hash_ns = 0u128;
        let mut write_ns = 0u128;
        let mut write_count = 0u64;
        let mut write_bytes = 0u64;

        while let Some(chunk) = rx.recv().await {
            if chunk.offset != next {
                ordered = false;
            }
            if ordered {
                let t = std::time::Instant::now();
                hasher.update(&chunk.bytes);
                hash_ns += t.elapsed().as_nanos();
            }
            let t_w = std::time::Instant::now();
            let chunk_len = chunk.bytes.len() as u64;
            write_bytes += chunk_len;
            writer.write_chunk(chunk.bytes).await?;
            write_ns += t_w.elapsed().as_nanos();
            write_count += 1;
            next = chunk.offset + chunk_len;
        }

        writer.close().await?;

        crate::observability::stage_probe::emit(OSS_LABELS.fsync, 0, "enabled=false");
        crate::observability::stage_probe::emit(
            OSS_LABELS.write,
            (write_ns / 1000) as u64,
            format!("count={write_count}"),
        );
        crate::observability::stage_probe::emit(
            OSS_LABELS.hash,
            (hash_ns / 1000) as u64,
            format!("bytes={next}"),
        );
        crate::observability::stage_probe::emit(
            OSS_LABELS.write_count,
            write_count,
            format!("bytes={write_bytes}"),
        );
        crate::observability::stage_probe::emit(
            OSS_LABELS.write_avg_bytes,
            if write_count == 0 {
                0
            } else {
                write_bytes / write_count
            },
            "",
        );

        if !ordered || failed.load(Ordering::Acquire) {
            bail!("oss capture stream not ordered or failed");
        }

        let digest = format!("sha256:{:x}", hasher.finalize());
        let final_key = format!("{final_key_prefix}{digest}");
        client.copy_object(&temp_key, &final_key).await?;
        client.delete_object(&temp_key).await.ok();
        Ok(MirrorOutcome {
            digest: Some(digest),
            size: next,
        })
    }
    .await;

    if result.is_err() {
        let _ = client.delete_object(&temp_key).await;
    }
    let _ = done_tx.send(result);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Mutex;

    use overlaybd::backend::local::LocalFile;
    use tempfile::tempdir;

    use crate::snapshot::repository::interfaces::{CaptureUploadClient, CaptureUploadWriter};

    #[derive(Default)]
    struct MockStore {
        objects: Mutex<HashMap<String, Vec<u8>>>,
    }

    struct MockClient {
        store: Arc<MockStore>,
    }

    struct MockWriter {
        store: Arc<MockStore>,
        key: String,
        buf: Vec<u8>,
    }

    #[async_trait]
    impl CaptureUploadWriter for MockWriter {
        async fn write_chunk(&mut self, data: Bytes) -> Result<()> {
            self.buf.extend_from_slice(&data);
            Ok(())
        }

        async fn close(mut self: Box<Self>) -> Result<()> {
            self.store
                .objects
                .lock()
                .unwrap()
                .insert(self.key.clone(), std::mem::take(&mut self.buf));
            Ok(())
        }
    }

    #[async_trait]
    impl CaptureUploadClient for MockClient {
        async fn open_writer(&self, key: &str) -> Result<Box<dyn CaptureUploadWriter>> {
            Ok(Box::new(MockWriter {
                store: Arc::clone(&self.store),
                key: key.to_string(),
                buf: Vec::new(),
            }))
        }

        async fn copy_object(&self, src: &str, dst: &str) -> Result<()> {
            let mut objects = self.store.objects.lock().unwrap();
            let bytes = objects
                .get(src)
                .cloned()
                .ok_or_else(|| anyhow!("mock copy source '{src}' missing"))?;
            objects.insert(dst.to_string(), bytes);
            Ok(())
        }

        async fn delete_object(&self, key: &str) -> Result<()> {
            self.store.objects.lock().unwrap().remove(key);
            Ok(())
        }
    }

    #[tokio::test]
    async fn oss_sink_promotes_temp_object_to_digest_key() {
        let dir = tempdir().expect("tempdir");
        let path = dir.path().join("layer");
        let local: Arc<dyn VirtualFile> = Arc::new(LocalFile::new(&path).expect("local file"));
        let store = Arc::new(MockStore::default());
        let sink = CaptureUploadSink {
            temp_key_prefix: "capture-tmp/test/".to_string(),
            final_key_prefix: "managed-layers/".to_string(),
            client: Arc::new(MockClient {
                store: Arc::clone(&store),
            }),
        };
        let (wrapped, handle) = MirrorFile::create_oss(local, sink, 4).expect("oss sink");

        let data = vec![9u8; 1024 * 1024];
        wrapped.write_at(0, &data).await.expect("write");
        drop(wrapped);
        let outcome = handle.finish().await.expect("finish");

        let expected = format!("sha256:{:x}", Sha256::digest(&data));
        assert_eq!(outcome.digest.as_deref(), Some(expected.as_str()));
        assert_eq!(outcome.size, data.len() as u64);

        let objects = store.objects.lock().unwrap();
        assert_eq!(
            objects.get(&format!("managed-layers/{expected}")),
            Some(&data)
        );
        assert!(
            objects.keys().all(|key| !key.starts_with("capture-tmp/")),
            "temp object must be removed after promotion: {:?}",
            objects.keys().collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn hash_only_matches_written_bytes() {
        let dir = tempdir().expect("tempdir");
        let path = dir.path().join("layer");
        let local: Arc<dyn VirtualFile> = Arc::new(LocalFile::new(&path).expect("local file"));
        let (wrapped, handle) = MirrorFile::create_hash_only(local, 4).expect("hash-only file");

        let data = vec![7u8; 1024 * 1024];
        wrapped.write_at(0, &data).await.expect("write");
        // The pusher exits only after every sender is dropped; production
        // drops the writer when compact returns, so mirror the same order.
        drop(wrapped);
        let outcome = handle.finish().await.expect("finish");

        let expected = format!("sha256:{:x}", Sha256::digest(&data));
        assert_eq!(outcome.digest.as_deref(), Some(expected.as_str()));
        assert_eq!(outcome.size, data.len() as u64);
        assert_eq!(std::fs::read(&path).expect("read back"), data);
    }
}
