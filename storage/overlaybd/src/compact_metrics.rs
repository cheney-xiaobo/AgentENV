//! 只读的 compact 分阶段累计计数器（S0 探针用）。
//! 只做累加，不改变任何业务路径。
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

pub static READ_NS: AtomicU64 = AtomicU64::new(0);
pub static COMPRESS_NS: AtomicU64 = AtomicU64::new(0);
pub static WRITE_NS: AtomicU64 = AtomicU64::new(0);

pub fn reset() {
    READ_NS.store(0, Ordering::Relaxed);
    COMPRESS_NS.store(0, Ordering::Relaxed);
    WRITE_NS.store(0, Ordering::Relaxed);
}

/// 返回 (read_ns, compress_ns, write_ns)
pub fn snapshot() -> (u64, u64, u64) {
    (
        READ_NS.load(Ordering::Relaxed),
        COMPRESS_NS.load(Ordering::Relaxed),
        WRITE_NS.load(Ordering::Relaxed),
    )
}

pub fn add_read(d: Duration) {
    READ_NS.fetch_add(d.as_nanos() as u64, Ordering::Relaxed);
}
pub fn add_compress(d: Duration) {
    COMPRESS_NS.fetch_add(d.as_nanos() as u64, Ordering::Relaxed);
}
pub fn add_write(d: Duration) {
    WRITE_NS.fetch_add(d.as_nanos() as u64, Ordering::Relaxed);
}
