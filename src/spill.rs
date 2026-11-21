//! Output spill (§spill.md): keep long tool output on disk behind a plain
//! path, so the model can read it back with the ordinary `read` / `grep`.
//!
//! Two seams, one directory:
//! - `SpillStore::save_text` for formatted results (`glob` / `grep`), and
//! - `OutputCollector` for raw bash streams.
//!
//! Files live under `<workspace>/.weftic/spill`; the locator is an ordinary
//! absolute path inside the workspace, so no new resolver seam is introduced.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result, bail};

const MAX_NAME_CHARS: usize = 40;
static NEXT_ID: AtomicU64 = AtomicU64::new(0);

/// A spilled artefact: where it is and how many bytes were written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpillRef {
    pub locator: PathBuf,
    pub bytes: usize,
}

/// Persistent configuration for the spill seams.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpillSettings {
    pub enabled: bool,
    pub cleanup_days: u64,
    pub stream_dir: String,
}

impl Default for SpillSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            cleanup_days: 7,
            stream_dir: "stream".to_owned(),
        }
    }
}

impl SpillSettings {
    pub fn ttl(&self) -> Duration {
        Duration::from_secs(self.cleanup_days.saturating_mul(24 * 60 * 60))
    }
}

#[derive(Debug, Clone)]
pub struct SpillStore {
    root: PathBuf,
    stream_dir: String,
    enabled: bool,
}

impl SpillStore {
    /// Build the store and lazily prune expired files. Creation is cheap: the
    /// directory is only made when the first spill actually happens.
    pub fn new(root: impl Into<PathBuf>, settings: &SpillSettings) -> Self {
        let store = Self {
            root: root.into(),
            stream_dir: settings.stream_dir.clone(),
            enabled: settings.enabled,
        };
        if store.enabled {
            let _ = store.prune(settings.ttl());
        }
        store
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn stream_root(&self) -> PathBuf {
        if self.stream_dir.is_empty() {
            self.root.clone()
        } else {
            self.root.join(&self.stream_dir)
        }
    }

    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// Write `content` under a new file and return its locator. A disabled
    /// store fails like an unwritable one: callers keep their inline output.
    pub fn save_text(
        &self,
        prefix: &str,
        suggested_name: &str,
        content: &[u8],
    ) -> Result<SpillRef> {
        if !self.enabled {
            bail!("spill is disabled");
        }
        fs::create_dir_all(&self.root)
            .with_context(|| format!("creating {}", self.root.display()))?;
        let safe = safe_segment(suggested_name);
        let name = format!("{}-{}-{}", prefix, unique_id(), safe);
        let locator = self.root.join(name);
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&locator)
            .with_context(|| format!("creating {}", locator.display()))?;
        file.write_all(content)
            .with_context(|| format!("writing {}", locator.display()))?;
        Ok(SpillRef {
            locator,
            bytes: content.len(),
        })
    }

    /// Remove files older than `ttl`; returns how many were removed.
    pub fn prune(&self, ttl: Duration) -> usize {
        if ttl.is_zero() {
            return 0;
        }
        let mut removed = prune_files(&self.root, ttl);
        let stream = self.stream_root();
        if stream != self.root {
            removed += prune_files(&stream, ttl);
        }
        removed
    }
}

fn prune_files(root: &Path, ttl: Duration) -> usize {
    let Ok(entries) = fs::read_dir(root) else {
        return 0;
    };
    let now = SystemTime::now();
    let mut removed = 0;
    for entry in entries.flatten() {
        let path = entry.path();
        if !entry
            .file_type()
            .map(|kind| kind.is_file())
            .unwrap_or(false)
        {
            continue;
        }
        let Ok(modified) = entry.metadata().and_then(|meta| meta.modified()) else {
            continue;
        };
        let expired = now
            .duration_since(modified)
            .map(|age| age > ttl)
            .unwrap_or(false);
        if expired && fs::remove_file(&path).is_ok() {
            removed += 1;
        }
    }
    removed
}

/// Collapse an arbitrary label into one safe path segment. It is only a hint:
/// separators, dots-only names and control characters are dropped.
fn safe_segment(raw: &str) -> String {
    let mut out = String::new();
    for ch in raw.chars() {
        if out.chars().count() >= MAX_NAME_CHARS {
            break;
        }
        if ch.is_alphanumeric() || ch == '-' || ch == '_' {
            out.push(ch);
        } else if !out.ends_with('_') {
            out.push('_');
        }
    }
    let trimmed = out.trim_matches('_');
    if trimmed.is_empty() {
        "text".to_owned()
    } else {
        trimmed.to_owned()
    }
}

fn unique_id() -> String {
    let stamp = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos())
        .unwrap_or(0);
    let counter = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    format!("{stamp}-{}-{counter}", std::process::id())
}

/// The raw-stream seam. Today bash hands over the complete stream in one go and
/// this keeps only the tail in memory; when bash becomes streaming, only the
/// internals here change.
#[derive(Debug)]
pub struct OutputCollector {
    spill: Option<SpillStore>,
    max_bytes: usize,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

#[derive(Debug)]
pub struct CollectedOutput {
    pub stdout_tail: String,
    pub stderr_tail: String,
    pub stdout_truncated: bool,
    pub stderr_truncated: bool,
    pub stdout_spill: Option<PathBuf>,
    pub stderr_spill: Option<PathBuf>,
}

impl OutputCollector {
    pub fn new(spill: Option<SpillStore>, max_bytes: usize) -> Self {
        Self {
            spill,
            max_bytes,
            stdout: Vec::new(),
            stderr: Vec::new(),
        }
    }

    pub fn write_stdout(&mut self, chunk: &[u8]) {
        self.stdout.extend_from_slice(chunk);
    }

    pub fn write_stderr(&mut self, chunk: &[u8]) {
        self.stderr.extend_from_slice(chunk);
    }

    pub fn finish(self) -> CollectedOutput {
        let (stdout_tail, stdout_truncated, stdout_spill) =
            self.finish_stream(&self.stdout, "stdout");
        let (stderr_tail, stderr_truncated, stderr_spill) =
            self.finish_stream(&self.stderr, "stderr");
        CollectedOutput {
            stdout_tail,
            stderr_tail,
            stdout_truncated,
            stderr_truncated,
            stdout_spill,
            stderr_spill,
        }
    }

    fn finish_stream(&self, bytes: &[u8], name: &str) -> (String, bool, Option<PathBuf>) {
        if bytes.len() <= self.max_bytes {
            return (String::from_utf8_lossy(bytes).into_owned(), false, None);
        }
        let tail = String::from_utf8_lossy(&bytes[bytes.len() - self.max_bytes..]).into_owned();
        let spilled = self
            .spill
            .as_ref()
            .and_then(|store| store.save_text("stream", name, bytes).ok())
            .map(|spilled| spilled.locator);
        (tail, true, spilled)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings(name: &str) -> (SpillStore, PathBuf) {
        let root = crate::workspace::temp_base(name);
        let store = SpillStore::new(&root, &SpillSettings::default());
        (store, root)
    }

    #[test]
    fn saves_content_under_an_opaque_name() {
        let (store, root) = settings("spill-save");
        let spilled = store
            .save_text("text", "../../etc/passwd", b"hello")
            .unwrap();
        assert!(spilled.locator.starts_with(&root));
        assert_eq!(spilled.bytes, 5);
        let name = spilled
            .locator
            .file_name()
            .unwrap()
            .to_string_lossy()
            .into_owned();
        assert!(!name.contains(".."));
        assert!(!name.contains('/'));
        assert_eq!(fs::read(&spilled.locator).unwrap(), b"hello");
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn a_disabled_store_keeps_the_inline_result() {
        let root = crate::workspace::temp_base("spill-disabled");
        let store = SpillStore::new(
            &root,
            &SpillSettings {
                enabled: false,
                ..SpillSettings::default()
            },
        );
        let error = store
            .save_text("text", "chunk", b"x")
            .unwrap_err()
            .to_string();
        assert_eq!(error, "spill is disabled");
        assert!(!root.exists());
    }

    #[test]
    fn prune_removes_only_expired_files() {
        let (store, root) = settings("spill-prune");
        let spilled = store.save_text("text", "old", b"x").unwrap();
        assert_eq!(store.prune(Duration::from_secs(3600)), 0);
        assert_eq!(store.prune(Duration::ZERO), 0);
        let removed = store.prune(Duration::from_nanos(1));
        assert_eq!(removed, 1);
        assert!(!spilled.locator.exists());
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn prune_also_sweeps_stream_output() {
        let (store, root) = settings("spill-prune-stream");
        let mut collector = OutputCollector::new(Some(store.clone()), 4);
        collector.write_stdout(b"0123456789");
        let finished = collector.finish();
        let path = finished.stdout_spill.expect("stream output is spilled");
        assert!(path.exists());

        let removed = store.prune(Duration::from_nanos(1));
        assert_eq!(removed, 1);
        assert!(!path.exists());
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn the_collector_spills_the_full_stream_and_keeps_the_tail() {
        let (store, root) = settings("spill-collector");
        let mut collector = OutputCollector::new(Some(store), 4);
        collector.write_stdout(b"0123456789");
        collector.write_stderr(b"warn");
        let finished = collector.finish();

        assert_eq!(finished.stdout_tail, "6789");
        assert!(finished.stdout_truncated);
        assert!(!finished.stderr_truncated);
        let path = finished.stdout_spill.expect("overflow is spilled");
        assert_eq!(fs::read(&path).unwrap(), b"0123456789");
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn the_collector_degrades_when_spill_is_disabled() {
        let mut collector = OutputCollector::new(None, 2);
        collector.write_stdout(b"abcdef");
        let finished = collector.finish();
        assert_eq!(finished.stdout_tail, "ef");
        assert!(finished.stdout_truncated);
        assert_eq!(finished.stdout_spill, None);
    }
}
