//! Output spill (§spill.md): keep long tool output on disk behind a plain
//! path, so the model can read it back with the ordinary `read` / `grep`.
//!
//! Two seams, one directory:
//! - `SpillStore::save_text` for formatted results (`glob` / `grep`), and
//! - `OutputCollector` for raw bash streams.
//!
//! Files live under `<workspace>/.weftic/spill`; the locator is an ordinary
//! absolute path inside the workspace, so no new resolver seam is introduced.

use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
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

    /// Open a fresh file in the stream directory and hand back the handle, so
    /// a running command can write as it produces output instead of buffering
    /// the whole stream first.
    pub fn create_stream(&self, prefix: &str) -> Result<(File, PathBuf)> {
        if !self.enabled {
            bail!("spill is disabled");
        }
        fs::create_dir_all(self.stream_root())
            .with_context(|| format!("creating {}", self.stream_root().display()))?;
        let name = format!("{}-{}.log", safe_segment(prefix), unique_id());
        let locator = self.stream_root().join(name);
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&locator)
            .with_context(|| format!("creating {}", locator.display()))?;
        Ok((file, locator))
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

/// Prune every workspace under `base` (depth-limited walk). Used at startup
/// so directories of sessions that are never opened again do not keep their
/// spill files forever.
pub fn sweep_workspaces(base: &Path, settings: &SpillSettings) -> usize {
    if !settings.enabled {
        return 0;
    }
    let ttl = settings.ttl();
    if ttl.is_zero() {
        return 0;
    }
    let mut removed = 0;
    let mut frontier = vec![(base.to_path_buf(), 0usize)];
    while let Some((dir, depth)) = frontier.pop() {
        if depth > 4 {
            continue;
        }
        let root = dir.join(".weftic").join("spill");
        if root.is_dir() {
            let store = SpillStore {
                root,
                stream_dir: settings.stream_dir.clone(),
                enabled: true,
            };
            removed += store.prune(ttl);
            continue;
        }
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            if entry.file_type().map(|kind| kind.is_dir()).unwrap_or(false) {
                frontier.push((entry.path(), depth + 1));
            }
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

/// One output stream (stdout or stderr). It keeps the last `max_bytes` in
/// memory and writes every chunk to disk as soon as the tail overflows, so a
/// running command never has to be buffered in full.
#[derive(Debug)]
pub struct StreamTail {
    spill: Option<SpillStore>,
    max_bytes: usize,
    prefix: String,
    tail: Vec<u8>,
    sink: Option<BufWriter<File>>,
    locator: Option<PathBuf>,
    truncated: bool,
    spill_off: bool,
}

impl StreamTail {
    pub fn new(spill: Option<SpillStore>, max_bytes: usize, prefix: &str) -> Self {
        Self {
            spill,
            max_bytes,
            prefix: prefix.to_owned(),
            tail: Vec::with_capacity(max_bytes.min(8192)),
            sink: None,
            locator: None,
            truncated: false,
            spill_off: false,
        }
    }

    pub fn push(&mut self, chunk: &[u8]) {
        if chunk.is_empty() {
            return;
        }
        if self.sink.is_none() && !self.spill_off && self.tail.len() + chunk.len() > self.max_bytes
        {
            self.open_sink();
        }
        if let Some(sink) = self.sink.as_mut()
            && sink.write_all(chunk).is_err()
        {
            self.sink = None;
            self.locator = None;
            self.spill_off = true;
        }
        self.tail.extend_from_slice(chunk);
        if self.tail.len() > self.max_bytes {
            self.truncated = true;
            let excess = self.tail.len() - self.max_bytes;
            self.tail.drain(..excess);
        }
    }

    fn open_sink(&mut self) {
        self.truncated = true;
        let Some(store) = &self.spill else {
            self.spill_off = true;
            return;
        };
        match store.create_stream(&self.prefix) {
            Ok((file, path)) => {
                let mut sink = BufWriter::new(file);
                if sink.write_all(&self.tail).is_ok() {
                    self.sink = Some(sink);
                    self.locator = Some(path);
                } else {
                    self.spill_off = true;
                }
            }
            Err(_) => self.spill_off = true,
        }
    }

    pub fn finish(mut self) -> (String, bool, Option<PathBuf>) {
        if let Some(mut sink) = self.sink.take() {
            let _ = sink.flush();
        }
        (
            String::from_utf8_lossy(&self.tail).into_owned(),
            self.truncated,
            self.locator,
        )
    }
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

/// The tests and any non-streaming caller get both streams behind one type.
#[derive(Debug)]
pub struct OutputCollector {
    stdout: StreamTail,
    stderr: StreamTail,
}

impl OutputCollector {
    pub fn new(spill: Option<SpillStore>, max_bytes: usize) -> Self {
        Self {
            stdout: StreamTail::new(spill.clone(), max_bytes, "stdout"),
            stderr: StreamTail::new(spill, max_bytes, "stderr"),
        }
    }

    pub fn write_stdout(&mut self, chunk: &[u8]) {
        self.stdout.push(chunk);
    }

    pub fn write_stderr(&mut self, chunk: &[u8]) {
        self.stderr.push(chunk);
    }

    pub fn finish(self) -> CollectedOutput {
        let (stdout_tail, stdout_truncated, stdout_spill) = self.stdout.finish();
        let (stderr_tail, stderr_truncated, stderr_spill) = self.stderr.finish();
        CollectedOutput {
            stdout_tail,
            stderr_tail,
            stdout_truncated,
            stderr_truncated,
            stdout_spill,
            stderr_spill,
        }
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
    fn the_stream_tail_writes_as_chunks_arrive() {
        let (store, root) = settings("spill-stream-tail");
        let mut tail = StreamTail::new(Some(store), 4, "stdout");
        for chunk in [b"0123".as_slice(), b"4567", b"89"] {
            tail.push(chunk);
        }
        let (text, truncated, path) = tail.finish();

        assert_eq!(text, "6789");
        assert!(truncated);
        let path = path.expect("the stream is spilled");
        assert_eq!(fs::read(&path).unwrap(), b"0123456789");
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn sweep_prunes_old_files_in_nested_workspaces() {
        let root = crate::workspace::temp_base("spill-sweep");
        let workspace = root.join("base/telegram/group/-100");
        fs::create_dir_all(workspace.join(".weftic")).unwrap();
        let store = SpillStore::new(workspace.join(".weftic/spill"), &SpillSettings::default());
        let old = store.save_text("text", "old", b"x").unwrap();
        let fresh = store.save_text("text", "fresh", b"y").unwrap();
        let file = OpenOptions::new().write(true).open(&old.locator).unwrap();
        file.set_times(
            fs::FileTimes::new()
                .set_modified(SystemTime::now() - Duration::from_secs(10 * 24 * 60 * 60)),
        )
        .unwrap();
        drop(file);

        let removed = sweep_workspaces(&root.join("base"), &SpillSettings::default());

        assert_eq!(removed, 1);
        assert!(!old.locator.exists());
        assert!(fresh.locator.exists());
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
