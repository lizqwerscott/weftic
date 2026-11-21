//! Jobs: every bash call is a job. A foreground call waits and, when the wait
//! expires, promotes the job to the background instead of killing it. Output is
//! a bounded ring addressed by absolute byte offsets; job_output reads deltas.

use std::collections::HashMap;
use std::io::Write as _;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use anyhow::Result;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::Command;
use tokio::sync::{broadcast, oneshot};

use crate::spill::SpillStore;

const RING_BYTES: usize = 256 * 1024;
const NOTICE_BYTES: usize = 4096;
pub const DEFAULT_WAIT_MS: u64 = 30_000;
pub const MAX_WAIT_MS: u64 = 600_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Running,
    Stopping,
    Completed,
    Killed,
    Failed,
}

impl Status {
    pub fn as_str(self) -> &'static str {
        match self {
            Status::Running => "running",
            Status::Stopping => "stopping",
            Status::Completed => "completed",
            Status::Killed => "killed",
            Status::Failed => "failed",
        }
    }
    pub fn settled(self) -> bool {
        !matches!(self, Status::Running | Status::Stopping)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Channel {
    Stdout,
    Stderr,
}

#[derive(Debug, Clone)]
struct Chunk {
    channel: Channel,
    at: u64,
    text: String,
}

#[derive(Default)]
struct Ring {
    chunks: Vec<Chunk>,
    next: u64,
    base: u64,
    bytes: usize,
}

impl Ring {
    fn append(&mut self, channel: Channel, text: &str) {
        if text.is_empty() {
            return;
        }
        let at = self.next;
        self.next += text.len() as u64;
        self.bytes += text.len();
        self.chunks.push(Chunk {
            channel,
            at,
            text: text.to_owned(),
        });
        while self.bytes > RING_BYTES && self.chunks.len() > 1 {
            let drop = self.chunks.remove(0);
            self.bytes -= drop.text.len();
            self.base = drop.at + drop.text.len() as u64;
        }
    }

    fn read(&self, from: u64) -> (String, u64, bool) {
        let (start, lossy) = if from < self.base {
            (self.base, true)
        } else {
            (from, false)
        };
        let mut out = String::new();
        let mut err = String::new();
        for chunk in &self.chunks {
            if chunk.at + chunk.text.len() as u64 <= start {
                continue;
            }
            match chunk.channel {
                Channel::Stdout => out.push_str(&chunk.text),
                Channel::Stderr => err.push_str(&chunk.text),
            }
        }
        let text = if err.is_empty() {
            out
        } else if out.is_empty() {
            format!("[stderr]\n{err}")
        } else {
            let sep = if out.ends_with('\n') { "" } else { "\n" };
            format!("{out}{sep}[stderr]\n{err}")
        };
        (text, self.next, lossy)
    }
    fn next(&self) -> u64 {
        self.next
    }
    fn pending(&self, cursor: u64) -> bool {
        self.next > cursor
    }
}

#[derive(Debug, Clone)]
pub struct JobView {
    pub id: String,
    pub owner: String,
    pub label: String,
    pub status: Status,
    pub detail: Option<String>,
    pub started_at: u64,
    pub finished_at: Option<u64>,
}

pub struct Job {
    view: Mutex<JobView>,
    ring: Mutex<Ring>,
    cursor: AtomicU64,
    notice: AtomicBool,
    kill: Mutex<Option<oneshot::Sender<String>>>,
    spill: Mutex<Vec<PathBuf>>,
}

impl Job {
    fn snapshot(&self) -> JobView {
        self.view.lock().unwrap().clone()
    }

    fn set_status(&self, status: Status, detail: Option<String>) {
        let mut view = self.view.lock().unwrap();
        view.status = status;
        view.detail = detail;
        if status.settled() {
            view.finished_at = Some(now_ms());
        }
    }

    fn append(&self, channel: Channel, text: &str) {
        self.ring.lock().unwrap().append(channel, text);
    }

    fn read(&self) -> (String, bool, u64) {
        let from = self.cursor.load(Ordering::SeqCst);
        let (text, next, lossy) = self.ring.lock().unwrap().read(from);
        self.cursor.store(next, Ordering::SeqCst);
        (text, lossy, next)
    }

    fn has_pending_output(&self) -> bool {
        let cursor = self.cursor.load(Ordering::SeqCst);
        self.ring.lock().unwrap().pending(cursor)
    }

    fn end_offset(&self) -> u64 {
        self.ring.lock().unwrap().next()
    }

    async fn wait_settled(&self, budget: Option<Duration>) -> JobView {
        let deadline = budget.map(|budget| tokio::time::Instant::now() + budget);
        loop {
            if self.snapshot().status.settled() {
                return self.snapshot();
            }
            match deadline {
                Some(deadline) if tokio::time::Instant::now() >= deadline => {
                    return self.snapshot();
                }
                _ => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        }
    }

    async fn wait_growth(&self, budget: Duration) {
        let deadline = tokio::time::Instant::now() + budget;
        loop {
            if self.snapshot().status.settled() || self.has_pending_output() {
                return;
            }
            if tokio::time::Instant::now() >= deadline {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

#[derive(Debug, Clone)]
pub struct JobEvent {
    pub session_key: String,
    pub job_id: String,
    pub text: String,
}

pub struct JobRegistry {
    tx: broadcast::Sender<JobEvent>,
    seq: AtomicU64,
    jobs: Mutex<HashMap<String, Arc<Job>>>,
}

impl Default for JobRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl JobRegistry {
    pub fn new() -> Self {
        let (tx, _) = broadcast::channel(64);
        Self {
            tx,
            seq: AtomicU64::new(0),
            jobs: Mutex::new(HashMap::new()),
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<JobEvent> {
        self.tx.subscribe()
    }

    pub fn start(
        &self,
        command: &str,
        workdir: PathBuf,
        spill: Option<SpillStore>,
        session_key: String,
    ) -> Result<String> {
        let id = format!("job-{}", self.seq.fetch_add(1, Ordering::Relaxed) + 1);
        let (kill_tx, kill_rx) = oneshot::channel();
        let job = Arc::new(Job {
            view: Mutex::new(JobView {
                id: id.clone(),
                owner: session_key,
                label: command.to_owned(),
                status: Status::Running,
                detail: None,
                started_at: now_ms(),
                finished_at: None,
            }),
            ring: Mutex::new(Ring::default()),
            cursor: AtomicU64::new(0),
            notice: AtomicBool::new(false),
            kill: Mutex::new(Some(kill_tx)),
            spill: Mutex::new(Vec::new()),
        });
        self.jobs
            .lock()
            .unwrap()
            .insert(id.clone(), Arc::clone(&job));
        let tx = self.tx.clone();
        let job_id = id.clone();
        let command = command.to_owned();
        tokio::spawn(async move {
            run_process(job.clone(), command, workdir, spill, kill_rx).await;
            let view = job.snapshot();
            if job.notice.swap(false, Ordering::SeqCst) {
                let text = notice_text(&job);
                let _ = tx.send(JobEvent {
                    session_key: view.owner.clone(),
                    job_id: job_id.clone(),
                    text,
                });
            }
        });
        Ok(id)
    }

    pub fn view(&self, id: &str, owner: &str) -> Option<JobView> {
        let job = self.jobs.lock().unwrap().get(id).cloned()?;
        let view = job.snapshot();
        (view.owner == owner).then_some(view)
    }

    pub fn list(&self, owner: &str) -> Vec<JobView> {
        let jobs: Vec<Arc<Job>> = self.jobs.lock().unwrap().values().cloned().collect();
        let mut views: Vec<JobView> = jobs
            .iter()
            .map(|job| job.snapshot())
            .filter(|view| view.owner == owner)
            .collect();
        views.sort_by_key(|a| a.started_at);
        views
    }

    pub fn arm_notice(&self, id: &str, owner: &str) -> bool {
        if let Some(job) = self.jobs.lock().unwrap().get(id).cloned()
            && job.snapshot().owner == owner
        {
            job.notice.store(true, Ordering::SeqCst);
            return true;
        }
        false
    }

    pub async fn wait(&self, id: &str, owner: &str, budget: Option<Duration>) -> Option<JobView> {
        let job = self.jobs.lock().unwrap().get(id).cloned()?;
        if job.snapshot().owner != owner {
            return None;
        }
        Some(job.wait_settled(budget).await)
    }

    pub async fn read(
        &self,
        id: &str,
        owner: &str,
        wait: bool,
        budget: Duration,
    ) -> Option<(JobView, String, bool, bool, Vec<PathBuf>)> {
        let job = self.jobs.lock().unwrap().get(id).cloned()?;
        if job.snapshot().owner != owner {
            return None;
        }
        if wait {
            job.wait_growth(budget).await;
        }
        job.notice.store(false, Ordering::SeqCst);
        let (delta, lossy, next) = job.read();
        let view = job.snapshot();
        let spilled = job.spill.lock().unwrap().clone();
        let collected = view.status.settled() && next >= job.end_offset();
        if collected {
            self.jobs.lock().unwrap().remove(id);
        }
        Some((view, delta, lossy, collected, spilled))
    }

    pub fn remove(&self, id: &str) {
        self.jobs.lock().unwrap().remove(id);
    }

    pub fn stop(&self, id: &str, owner: &str, reason: &str) -> Result<String, String> {
        let job = self
            .jobs
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .ok_or_else(|| format!("{id} is not running"))?;
        if job.snapshot().owner != owner {
            return Err(format!("{id} belongs to another session"));
        }
        let sender = job.kill.lock().unwrap().take();
        match sender {
            Some(kill) => {
                job.notice.store(false, Ordering::SeqCst);
                let _ = kill.send(reason.to_owned());
                job.set_status(Status::Stopping, Some(reason.to_owned()));
                Ok(format!("stopping {id}"))
            }
            None => Err(format!("{id} is not running")),
        }
    }
}

pub fn global() -> &'static JobRegistry {
    static REGISTRY: OnceLock<JobRegistry> = OnceLock::new();
    REGISTRY.get_or_init(JobRegistry::new)
}

async fn run_process(
    job: Arc<Job>,
    command: String,
    workdir: PathBuf,
    spill: Option<SpillStore>,
    mut kill_rx: oneshot::Receiver<String>,
) {
    let mut cmd = Command::new("bash");
    cmd.arg("-c")
        .arg(&command)
        .current_dir(&workdir)
        .kill_on_drop(true)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(error) => {
            job.set_status(Status::Failed, Some(format!("spawn failed: {error}")));
            return;
        }
    };
    let stdout = child.stdout.take().expect("stdout is piped");
    let stderr = child.stderr.take().expect("stderr is piped");

    let (out_file, out_path) = stream_file(&spill, "job-stdout");
    let (err_file, err_path) = stream_file(&spill, "job-stderr");
    if let Some(path) = out_path {
        job.spill.lock().unwrap().push(path);
    }
    if let Some(path) = err_path {
        job.spill.lock().unwrap().push(path);
    }

    let out_job = Arc::clone(&job);
    let err_job = Arc::clone(&job);
    let pumps = tokio::spawn(async move {
        let _ = tokio::join!(
            pump(stdout, out_job, Channel::Stdout, out_file),
            pump(stderr, err_job, Channel::Stderr, err_file),
        );
    });

    let killed = tokio::select! {
        reason = &mut kill_rx => {
            let _ = child.kill().await;
            Some(reason.unwrap_or_else(|_| "killed".to_owned()))
        }
        _ = child.wait() => None,
    };
    if killed.is_some() {
        let _ = child.wait().await;
    }
    let _ = pumps.await;
    let code = child
        .try_wait()
        .ok()
        .flatten()
        .and_then(|status| status.code());
    match killed {
        Some(reason) => job.set_status(Status::Killed, Some(reason)),
        None => job.set_status(
            Status::Completed,
            Some(
                code.map(|code| format!("exit code: {code}"))
                    .unwrap_or_else(|| "exit code: unknown".to_owned()),
            ),
        ),
    }
    job.kill.lock().unwrap().take();
}

fn stream_file(
    spill: &Option<SpillStore>,
    prefix: &str,
) -> (Option<std::fs::File>, Option<PathBuf>) {
    let Some(store) = spill else {
        return (None, None);
    };
    match store.create_stream(prefix) {
        Ok((file, path)) => (Some(file), Some(path)),
        Err(_) => (None, None),
    }
}

async fn pump<R>(
    mut reader: R,
    job: Arc<Job>,
    channel: Channel,
    mut file: Option<std::fs::File>,
) -> std::io::Result<()>
where
    R: AsyncRead + Unpin,
{
    let mut buffer = [0u8; 16 * 1024];
    loop {
        let read = reader.read(&mut buffer).await?;
        if read == 0 {
            return Ok(());
        }
        if let Some(file) = file.as_mut() {
            let _ = file.write_all(&buffer[..read]);
        }
        job.append(channel, &String::from_utf8_lossy(&buffer[..read]));
    }
}

fn notice_text(job: &Arc<Job>) -> String {
    let view = job.snapshot();
    let (delta, lossy, _) = job.read();
    let mut text = format!(
        "[job {} {} · {}]",
        view.id,
        view.status.as_str(),
        view.detail.as_deref().unwrap_or("no detail")
    );
    if !delta.is_empty() && delta.len() <= NOTICE_BYTES && !lossy {
        text.push('\n');
        text.push_str(delta.trim_end());
    } else if !delta.is_empty() || lossy {
        text.push_str(&format!(
            "\noutput is held; read it with job_output {}",
            view.id
        ));
    }
    text
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or_default()
}
