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

use crate::database::{Database, jobs::JobRecord};
use crate::spill::SpillStore;

const RING_BYTES: usize = 256 * 1024;
const NOTICE_BYTES: usize = 4096;
/// How much of the ring is copied into the jobs table when the job settles.
const RING_PERSIST_BYTES: usize = 64 * 1024;
/// Grace between SIGTERM and SIGKILL when a job is stopped or lives too long.
const KILL_GRACE: Duration = Duration::from_secs(5);
/// Hard cap on a job's lifetime, promoted or backgrounded.
const JOB_MAX_LIFETIME: Duration = Duration::from_secs(60 * 60);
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

    /// Wait for the job to settle, for the caller's budget to expire, or for
    /// the job to fall silent for `quiet`; the flag is true only in the last
    /// case, and only while the job is still running.
    async fn wait_quiet(&self, quiet: Duration, budget: Option<Duration>) -> (JobView, bool) {
        let deadline = budget.map(|budget| tokio::time::Instant::now() + budget);
        let mut quiet_since = tokio::time::Instant::now();
        // Growth is measured on the output offset, not on unread bytes: the
        // caller has not drained the ring yet, so `has_pending_output` stays
        // true for the whole run and would hide the silence.
        let mut seen = self.end_offset();
        loop {
            let view = self.snapshot();
            if view.status.settled() {
                return (view, false);
            }
            let written = self.end_offset();
            if written != seen {
                seen = written;
                quiet_since = tokio::time::Instant::now();
            } else if quiet_since.elapsed() >= quiet {
                return (view, true);
            }
            if let Some(deadline) = deadline
                && tokio::time::Instant::now() >= deadline
            {
                return (view, false);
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
    db: Mutex<Option<Database>>,
    /// Identifies this process in the jobs table; a startup only interrupts
    /// rows left by another instance.
    instance: String,
    max_lifetime: Duration,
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
            db: Mutex::new(None),
            instance: format!("{:x}{:04x}", std::process::id(), now_ms() & 0xffff),
            max_lifetime: JOB_MAX_LIFETIME,
        }
    }

    /// Override the hard lifetime cap (tests use a short one).
    pub fn with_max_lifetime(mut self, max_lifetime: Duration) -> Self {
        self.max_lifetime = max_lifetime;
        self
    }

    pub fn subscribe(&self) -> broadcast::Receiver<JobEvent> {
        self.tx.subscribe()
    }

    pub async fn start(
        &self,
        command: &str,
        workdir: PathBuf,
        spill: Option<SpillStore>,
        session_key: String,
        sandbox: Option<crate::sandbox::Sandbox>,
    ) -> Result<String> {
        let id = format!(
            "job-{}-{}",
            self.instance,
            self.seq.fetch_add(1, Ordering::Relaxed) + 1
        );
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
        let db = self.db.lock().unwrap().clone();
        if let Some(db) = db.clone() {
            let view = job.snapshot();
            db.record_job_started(
                &view.id,
                &view.owner,
                &view.label,
                view.started_at,
                &self.instance,
            )
            .await?;
        }
        let max_lifetime = self.max_lifetime;
        tokio::spawn(async move {
            run_process(
                job.clone(),
                command,
                workdir,
                spill,
                kill_rx,
                db,
                max_lifetime,
                sandbox,
            )
            .await;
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

    pub async fn attach(&self, db: Database) -> Result<()> {
        *self.db.lock().unwrap() = Some(db.clone());
        let now = now_ms();
        let _ = db
            .interrupt_running_jobs(&self.instance.clone(), now)
            .await?;
        let _ = db.prune_jobs(now.saturating_sub(JOB_RETENTION_MS)).await?;
        Ok(())
    }

    pub async fn list_with_persisted(&self, owner: &str) -> Vec<JobView> {
        let mut views = self.list(owner);
        let Some(db) = self.db.lock().unwrap().clone() else {
            return views;
        };
        let Ok(rows) = db.persisted_jobs(owner).await else {
            return views;
        };
        for row in rows {
            if !views.iter().any(|view| view.id == row.id) {
                views.push(view_from_record(&row));
            }
        }
        views.sort_by_key(|view| view.started_at);
        views
    }

    /// Read a job from an earlier run. The row is kept: the same job can be
    /// read again until retention prunes it.
    pub async fn read_persisted(
        &self,
        id: &str,
        owner: &str,
    ) -> Option<(JobView, String, Vec<PathBuf>)> {
        let db = self.db.lock().unwrap().clone()?;
        let row = db.persisted_job(id, owner).await.ok()??;
        let view = view_from_record(&row);
        let spill = row.spill;
        Some((view, row.ring, spill))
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
        let Some(job) = self.jobs.lock().unwrap().get(id).cloned() else {
            return false;
        };
        let view = job.snapshot();
        if view.owner != owner {
            return false;
        }
        job.notice.store(true, Ordering::SeqCst);
        // The job may have settled between the caller's check and this line; the
        // runner would have swapped the flag before we set it, so fire the
        // notice here instead of dropping it.
        if view.status.settled() && job.notice.swap(false, Ordering::SeqCst) {
            let _ = self.tx.send(JobEvent {
                session_key: view.owner,
                job_id: view.id,
                text: notice_text(&job),
            });
        }
        true
    }

    pub fn has_live(&self, owner: &str) -> bool {
        self.jobs.lock().unwrap().values().any(|job| {
            let view = job.snapshot();
            view.owner == owner && !view.status.settled()
        })
    }

    pub async fn wait(&self, id: &str, owner: &str, budget: Option<Duration>) -> Option<JobView> {
        let job = self.jobs.lock().unwrap().get(id).cloned()?;
        if job.snapshot().owner != owner {
            return None;
        }
        Some(job.wait_settled(budget).await)
    }

    /// Like [`Self::wait`], but also returns early when the job stops
    /// producing output while it is still running: `(view, quiet)`.
    pub async fn wait_quiet(
        &self,
        id: &str,
        owner: &str,
        quiet: Duration,
        budget: Option<Duration>,
    ) -> Option<(JobView, bool)> {
        let job = self.jobs.lock().unwrap().get(id).cloned()?;
        if job.snapshot().owner != owner {
            return None;
        }
        Some(job.wait_quiet(quiet, budget).await)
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
            // Drop the in-memory copy but keep the persisted row, so the model
            // can come back for the tail after a restart (retention prunes it).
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

#[allow(clippy::too_many_arguments)]
async fn run_process(
    job: Arc<Job>,
    command: String,
    workdir: PathBuf,
    spill: Option<SpillStore>,
    mut kill_rx: oneshot::Receiver<String>,
    db: Option<Database>,
    max_lifetime: Duration,
    sandbox: Option<crate::sandbox::Sandbox>,
) {
    let mut cmd = match &sandbox {
        Some(sandbox) => {
            let mut cmd = Command::new(sandbox.program());
            cmd.args(sandbox.arguments(&workdir));
            cmd.arg("bash");
            cmd
        }
        None => Command::new("bash"),
    };
    cmd.arg("-c")
        .arg(&command)
        .current_dir(&workdir)
        .kill_on_drop(true)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.as_std_mut().process_group(0);
    }
    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(error) => {
            job.set_status(Status::Failed, Some(format!("spawn failed: {error}")));
            persist_settled(db, &job).await;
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

    let pid = child.id();
    let lifetime = tokio::time::sleep(max_lifetime);
    tokio::pin!(lifetime);
    let mut exit: Option<std::process::ExitStatus> = None;
    let mut killed: Option<String> = None;
    tokio::select! {
        reason = &mut kill_rx => {
            killed = Some(reason.unwrap_or_else(|_| "killed".to_owned()));
        }
        _ = &mut lifetime => {
            killed = Some(format!(
                "exceeded the {}s lifetime cap",
                max_lifetime.as_secs()
            ));
        }
        status = child.wait() => {
            exit = status.ok();
        }
    }
    if let Some(reason) = killed {
        // Ask politely first; a build or a child process may need a moment to
        // release its locks. Only escalate after the grace period.
        #[cfg(unix)]
        if let Some(pid) = pid {
            unsafe {
                libc::kill(-(pid as i32), libc::SIGTERM);
            }
        }
        match tokio::time::timeout(KILL_GRACE, child.wait()).await {
            Ok(_) => {}
            Err(_) => {
                #[cfg(unix)]
                if let Some(pid) = pid {
                    unsafe {
                        libc::kill(-(pid as i32), libc::SIGKILL);
                    }
                }
                let _ = child.kill().await;
                let _ = child.wait().await;
            }
        }
        job.set_status(Status::Killed, Some(reason));
    } else {
        let code = exit.and_then(|status| status.code());
        job.set_status(
            Status::Completed,
            Some(
                code.map(|code| format!("exit code: {code}"))
                    .unwrap_or_else(|| "exit code: unknown".to_owned()),
            ),
        );
    }
    let _ = pumps.await;
    job.kill.lock().unwrap().take();
    persist_settled(db, &job).await;
}

const JOB_RETENTION_MS: u64 = 7 * 24 * 60 * 60 * 1000;

fn view_from_record(row: &JobRecord) -> JobView {
    let status = match row.status.as_str() {
        "running" => Status::Running,
        "stopping" => Status::Stopping,
        "completed" => Status::Completed,
        "killed" => Status::Killed,
        _ => Status::Failed,
    };
    JobView {
        id: row.id.clone(),
        owner: row.owner.clone(),
        label: row.label.clone(),
        status,
        detail: row.detail.clone(),
        started_at: row.started_at,
        finished_at: row.finished_at,
    }
}

async fn persist_settled(db: Option<Database>, job: &Arc<Job>) {
    let Some(db) = db else { return };
    let view = job.snapshot();
    let spill: Vec<PathBuf> = job.spill.lock().unwrap().clone();
    // Keep the tail of the ring so a restart can still answer job_output with
    // something better than a path to a file.
    let (mut ring, _, _) = job.ring.lock().unwrap().read(0);
    if ring.len() > RING_PERSIST_BYTES {
        let mut cut = ring.len() - RING_PERSIST_BYTES;
        while cut < ring.len() && !ring.is_char_boundary(cut) {
            cut += 1;
        }
        ring = format!("[earlier output was evicted]\n{}", &ring[cut..]);
    }
    let _ = db
        .record_job_settled(
            &view.id,
            view.status.as_str(),
            view.detail.as_deref(),
            view.finished_at.unwrap_or_else(now_ms),
            &spill,
            &ring,
        )
        .await;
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn alive(pid: i32) -> bool {
        unsafe { libc::kill(pid, 0) == 0 }
    }

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("weftic-jobs-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    async fn settled(registry: &JobRegistry, id: &str) -> bool {
        for _ in 0..200 {
            if registry
                .view(id, "s1")
                .map(|view| view.status.settled())
                .unwrap_or(false)
            {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        false
    }

    #[tokio::test]
    async fn a_settled_job_survives_a_restart() {
        let db = Database::in_memory().await.unwrap();
        let registry = JobRegistry::new();
        registry.attach(db.clone()).await.unwrap();
        let dir = scratch("restart");
        let id = registry
            .start("echo persisted", dir.clone(), None, "s1".to_owned(), None)
            .await
            .unwrap();
        assert!(settled(&registry, &id).await);

        for _ in 0..200 {
            if db
                .persisted_job(&id, "s1")
                .await
                .unwrap()
                .is_some_and(|row| row.status == "completed")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let restarted = JobRegistry::new();
        restarted.attach(db.clone()).await.unwrap();
        let views = restarted.list_with_persisted("s1").await;
        assert!(
            views
                .iter()
                .any(|view| view.id == id && view.status == Status::Completed),
            "the settled job disappeared after the restart: {views:?}"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn attach_marks_orphaned_jobs_as_interrupted() {
        let db = Database::in_memory().await.unwrap();
        db.record_job_started("job-9", "s1", "sleep 30", 1, "other")
            .await
            .unwrap();
        let registry = JobRegistry::new();
        registry.attach(db.clone()).await.unwrap();

        let rows = db.persisted_jobs("s1").await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].status, "failed");
        assert_eq!(
            rows[0].detail.as_deref(),
            Some("interrupted by gateway restart")
        );
        let _ = db.delete_job("job-9").await;
    }

    #[tokio::test]
    async fn persisted_ring_survives_a_restart() {
        let db = Database::in_memory().await.unwrap();
        let registry = JobRegistry::new();
        registry.attach(db.clone()).await.unwrap();
        let dir = scratch("ring");
        let id = registry
            .start(
                "printf 'hello ring'",
                dir.clone(),
                None,
                "s1".to_owned(),
                None,
            )
            .await
            .unwrap();
        assert!(settled(&registry, &id).await);
        for _ in 0..200 {
            if db
                .persisted_job(&id, "s1")
                .await
                .unwrap()
                .is_some_and(|row| row.status == "completed")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let restarted = JobRegistry::new();
        restarted.attach(db.clone()).await.unwrap();
        let (view, ring, _) = restarted
            .read_persisted(&id, "s1")
            .await
            .expect("the persisted job");
        assert_eq!(view.status, Status::Completed);
        assert!(ring.contains("hello ring"), "{ring}");
        assert!(
            restarted.read_persisted(&id, "s1").await.is_some(),
            "reading a persisted job must not delete it"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_job_is_killed_when_it_outlives_the_cap() {
        let dir = scratch("cap");
        let registry = JobRegistry::new().with_max_lifetime(Duration::from_millis(200));
        let id = registry
            .start("sleep 30", dir.clone(), None, "s1".to_owned(), None)
            .await
            .unwrap();
        assert!(settled(&registry, &id).await);
        let view = registry.view(&id, "s1").expect("the job");
        assert_eq!(view.status, Status::Killed);
        assert!(
            view.detail
                .as_deref()
                .unwrap_or("")
                .contains("lifetime cap"),
            "{:?}",
            view.detail
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn stop_terminates_before_it_escalates() {
        let dir = scratch("grace");
        let registry = JobRegistry::new();
        let id = registry
            .start(
                "trap 'exit 0' TERM; sleep 30 & wait",
                dir.clone(),
                None,
                "s1".to_owned(),
                None,
            )
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        registry.stop(&id, "s1", "test stop").unwrap();
        assert!(settled(&registry, &id).await);
        let view = registry.view(&id, "s1").expect("the job");
        assert_eq!(view.status, Status::Killed);
        assert_eq!(view.detail.as_deref(), Some("test stop"));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn interrupt_leaves_a_live_peer_instance_alone() {
        let db = Database::in_memory().await.unwrap();
        db.record_job_started("job-a", "s1", "a", 1, "A")
            .await
            .unwrap();
        db.record_job_started("job-b", "s1", "b", 1, "B")
            .await
            .unwrap();
        db.interrupt_running_jobs("A", 2).await.unwrap();

        let a = db.persisted_job("job-a", "s1").await.unwrap().unwrap();
        let b = db.persisted_job("job-b", "s1").await.unwrap().unwrap();
        assert_eq!(a.status, "running");
        assert_eq!(b.status, "failed");
        let _ = db.delete_job("job-a").await;
        let _ = db.delete_job("job-b").await;
    }

    #[tokio::test]
    async fn kill_takes_the_whole_process_group() {
        let dir = scratch("group");
        let pid_file = dir.join("child.pid");
        let registry = JobRegistry::new();
        let command = format!("sleep 30 & echo $! > {}; wait", pid_file.display());
        let id = registry
            .start(&command, dir.clone(), None, "s1".to_owned(), None)
            .await
            .unwrap();

        for _ in 0..200 {
            if pid_file.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let pid: i32 = std::fs::read_to_string(&pid_file)
            .expect("the child wrote its pid")
            .trim()
            .parse()
            .unwrap();
        assert!(alive(pid), "the child started");

        registry.stop(&id, "s1", "test").unwrap();
        let mut gone = false;
        for _ in 0..200 {
            if !alive(pid) {
                gone = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(gone, "grandchild {pid} survived the group kill");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn arming_after_settlement_still_notifies() {
        let registry = JobRegistry::new();
        let mut events = registry.subscribe();
        let dir = scratch("arm");
        let id = registry
            .start("printf armed", dir.clone(), None, "s1".to_owned(), None)
            .await
            .unwrap();
        assert!(settled(&registry, &id).await);
        assert!(registry.arm_notice(&id, "s1"));

        let event = tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .expect("a notice arrives")
            .expect("the channel is alive");
        assert_eq!(event.job_id, id);
        assert!(event.text.contains("completed"), "{}", event.text);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn has_live_tracks_settlement() {
        let registry = JobRegistry::new();
        let dir = scratch("live");
        let id = registry
            .start("sleep 5", dir.clone(), None, "s1".to_owned(), None)
            .await
            .unwrap();
        assert!(registry.has_live("s1"));
        assert!(!registry.has_live("s2"));

        registry.stop(&id, "s1", "test").unwrap();
        for _ in 0..200 {
            if !registry.has_live("s1") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(!registry.has_live("s1"));
        let _ = std::fs::remove_dir_all(dir);
    }
}
