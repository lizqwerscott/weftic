//! Background commands: a job keeps running after the turn that started it
//! ends. Its completion is broadcast back to the session that owns it, so the
//! worker wakes up with a new turn instead of blocking on `wait`.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::Command;
use tokio::sync::{broadcast, oneshot};

use crate::spill::{SpillStore, StreamTail};

const JOB_TAIL_BYTES: usize = 2048;
pub const JOB_MAX_TIMEOUT_MS: u64 = 600_000;

#[derive(Debug, Clone)]
pub struct JobEvent {
    pub session_key: String,
    pub job_id: String,
    pub text: String,
}

pub struct JobRegistry {
    tx: broadcast::Sender<JobEvent>,
    seq: AtomicU64,
    running: Arc<Mutex<HashMap<String, oneshot::Sender<()>>>>,
}

impl JobRegistry {
    pub fn new() -> Self {
        let (tx, _) = broadcast::channel(64);
        Self {
            tx,
            seq: AtomicU64::new(0),
            running: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<JobEvent> {
        self.tx.subscribe()
    }

    /// Start `command` and return its id immediately. The process keeps running
    /// on its own task; `stop` sends a kill signal through the stored handle.
    pub fn spawn(
        &self,
        command: &str,
        workdir: PathBuf,
        spill: Option<SpillStore>,
        session_key: String,
        timeout_ms: u64,
    ) -> String {
        let id = format!("job-{}", self.seq.fetch_add(1, Ordering::Relaxed) + 1);
        let (kill_tx, kill_rx) = oneshot::channel();
        self.running.lock().unwrap().insert(id.clone(), kill_tx);
        let running = Arc::clone(&self.running);
        let tx = self.tx.clone();
        let job_id = id.clone();
        let command = command.to_owned();
        tokio::spawn(async move {
            let text = run_command(
                &job_id,
                &command,
                workdir,
                spill,
                timeout_ms.min(JOB_MAX_TIMEOUT_MS),
                kill_rx,
            )
            .await;
            running.lock().unwrap().remove(&job_id);
            let _ = tx.send(JobEvent {
                session_key,
                job_id,
                text,
            });
        });
        id
    }

    pub fn stop(&self, job_id: &str) -> Result<String, String> {
        match self.running.lock().unwrap().remove(job_id) {
            Some(kill) => {
                let _ = kill.send(());
                Ok(format!("stopping {job_id}"))
            }
            None => Err(format!("{job_id} is not running")),
        }
    }
}

impl Default for JobRegistry {
    fn default() -> Self {
        Self::new()
    }
}

pub fn global() -> &'static JobRegistry {
    static REGISTRY: OnceLock<JobRegistry> = OnceLock::new();
    REGISTRY.get_or_init(JobRegistry::new)
}

async fn run_command(
    job_id: &str,
    command: &str,
    workdir: PathBuf,
    spill: Option<SpillStore>,
    timeout_ms: u64,
    kill_rx: oneshot::Receiver<()>,
) -> String {
    let mut cmd = Command::new("bash");
    cmd.arg("-c")
        .arg(command)
        .current_dir(&workdir)
        .kill_on_drop(true)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(error) => return format!("[job {job_id} failed to start: {error}]"),
    };
    let mut child_stdout = child.stdout.take().expect("stdout is piped");
    let mut child_stderr = child.stderr.take().expect("stderr is piped");
    let mut stdout = StreamTail::new(spill.clone(), JOB_TAIL_BYTES, "job-stdout");
    let mut stderr = StreamTail::new(spill, JOB_TAIL_BYTES, "job-stderr");

    let pump = async {
        let (out, err) = tokio::join!(
            pump_stream(&mut child_stdout, &mut stdout),
            pump_stream(&mut child_stderr, &mut stderr),
        );
        out?;
        err?;
        Ok::<(), std::io::Error>(())
    };

    let mut killed = false;
    let mut timed_out = false;
    tokio::select! {
        _ = kill_rx => killed = true,
        result = tokio::time::timeout(Duration::from_millis(timeout_ms), pump) => {
            match result {
                Ok(Ok(())) => {}
                Ok(Err(error)) => return format!("[job {job_id} output failed: {error}]"),
                Err(_) => timed_out = true,
            }
        }
    };
    if killed || timed_out {
        let _ = child.kill().await;
    }
    let status = child.wait().await.ok();
    let (stdout_tail, stdout_truncated, stdout_spill) = stdout.finish();
    let (stderr_tail, stderr_truncated, stderr_spill) = stderr.finish();

    let mut body = format!("[job {job_id} finished");
    if killed {
        body.push_str(" · killed");
    } else if timed_out {
        body.push_str(&format!(" · timed out after {timeout_ms}ms"));
    } else if let Some(status) = status {
        match status.code() {
            Some(code) => body.push_str(&format!(" · exit {code}")),
            None => body.push_str(" · signal"),
        }
    }
    body.push(']');
    if !stdout_tail.is_empty() {
        body.push('\n');
        body.push_str(&stdout_tail);
    }
    if !stderr_tail.is_empty() {
        body.push_str("\n[stderr]\n");
        body.push_str(&stderr_tail);
    }
    let mut paths = Vec::new();
    if stdout_truncated && let Some(path) = stdout_spill {
        paths.push(path.display().to_string());
    }
    if stderr_truncated && let Some(path) = stderr_spill {
        paths.push(path.display().to_string());
    }
    if paths.is_empty() {
        if stdout_truncated || stderr_truncated {
            body.push_str("\n[output truncated; full output unavailable]");
        }
    } else {
        body.push_str(&format!("\n[full output: {}]", paths.join(", ")));
    }
    body
}

async fn pump_stream<R>(reader: &mut R, sink: &mut StreamTail) -> std::io::Result<()>
where
    R: AsyncRead + Unpin,
{
    let mut buffer = [0u8; 16 * 1024];
    loop {
        let read = reader.read(&mut buffer).await?;
        if read == 0 {
            return Ok(());
        }
        sink.push(&buffer[..read]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    async fn next_event(rx: &mut broadcast::Receiver<JobEvent>, job_id: &str) -> JobEvent {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match rx.recv().await {
                    Ok(event) if event.job_id == job_id => return event,
                    Ok(_) => continue,
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(error) => panic!("job channel closed: {error}"),
                }
            }
        })
        .await
        .expect("job event arrives")
    }

    #[tokio::test]
    async fn a_job_reports_its_output_and_exit_code() {
        let registry = JobRegistry::new();
        let mut events = registry.subscribe();
        let id = registry.spawn(
            "printf 'hello\\n'; exit 3",
            std::env::temp_dir(),
            None,
            "agent:main:worker:w1".to_owned(),
            30_000,
        );
        let event = next_event(&mut events, &id).await;
        assert_eq!(event.session_key, "agent:main:worker:w1");
        assert!(event.text.contains("finished"));
        assert!(event.text.contains("exit 3"), "{}", event.text);
        assert!(event.text.contains("hello"), "{}", event.text);
    }

    #[tokio::test]
    async fn stop_kills_the_process_and_reports_it() {
        let registry = JobRegistry::new();
        let mut events = registry.subscribe();
        let id = registry.spawn(
            "sleep 30",
            std::env::temp_dir(),
            None,
            "agent:main:worker:w2".to_owned(),
            30_000,
        );
        assert_eq!(registry.stop(&id).unwrap(), format!("stopping {id}"));
        let event = next_event(&mut events, &id).await;
        assert!(event.text.contains("killed"), "{}", event.text);
        assert!(registry.stop(&id).is_err());
    }
}
