//! Temporary, opt-in stage timing probe used for create-path profiling.
//!
//! Enabled only when `AENV_STAGE_PROBE_FILE` is set. Each probe appends one
//! tab-separated line on drop:
//!
//! ```text
//! PROBE\t<label>\t<micros>\t<context>
//! ```
//!
//! When the env var is unset every probe is a no-op, so this is safe to leave
//! compiled in.

use std::io::Write;
use std::sync::OnceLock;
use std::time::Instant;

fn probe_path() -> Option<&'static str> {
    static PATH: OnceLock<Option<String>> = OnceLock::new();
    PATH.get_or_init(|| std::env::var("AENV_STAGE_PROBE_FILE").ok())
        .as_deref()
}

pub struct StageProbe {
    label: &'static str,
    context: String,
    start: Option<Instant>,
}

impl StageProbe {
    pub fn start(label: &'static str, context: impl Into<String>) -> Self {
        let start = probe_path().map(|_| Instant::now());
        Self {
            label,
            context: context.into(),
            start,
        }
    }
}

impl Drop for StageProbe {
    fn drop(&mut self) {
        let (Some(start), Some(path)) = (self.start, probe_path()) else {
            return;
        };
        let micros = start.elapsed().as_micros();
        if let Ok(mut file) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
        {
            let line = format!("PROBE\t{}\t{}\t{}\n", self.label, micros, self.context);
            let _ = file.write_all(line.as_bytes());
        }
    }
}

/// 直接输出一条累计值（micros 由调用方给出），用于“累计计数器”型探针。
pub fn emit(label: &'static str, micros: u64, context: impl Into<String>) {
    let Some(path) = probe_path() else {
        return;
    };
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
    {
        let line = format!("PROBE\t{}\t{}\t{}\n", label, micros, context.into());
        let _ = file.write_all(line.as_bytes());
    }
}
