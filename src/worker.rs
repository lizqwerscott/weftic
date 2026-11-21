//! Task workers: the router's hands, never its mouth.
//!
//! A task worker is dispatched for one job, runs with file/exec tools plus
//! `report`, and returns a report to the router. It has no message tool, no
//! character, and no access to the thread's history beyond its brief.

use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use anyhow::{Result, anyhow, bail};
use genai::chat::ChatMessage;
use tracing::{info, warn};

use crate::agent_engine::AgentEngine;
use crate::channel::SessionKey;
use crate::channel::capabilities::{ChannelCapabilities, ReplyMode, StreamMode};
use crate::clock::Clock;
use crate::database::Database;
use crate::database::workers::WorkerRecord;
use crate::event::Timestamp;
use crate::output::{NullSink, OutputSink};
use crate::permissions::{Mode, Role, ToolGroup};
use crate::router::RouterHandle;
use crate::session::{ChannelBinding, Session, SessionSpec};
use crate::thread::ThreadId;
use crate::workspace::WorkspacePolicy;

/// Spawns, runs, and collects task workers. One instance is shared by the
/// dispatch/report tools and the router.
pub struct WorkerManager {
    database: Arc<Database>,
    base: PathBuf,
    template: String,
    max_workers: usize,
    clock: Clock,
    seq: AtomicU64,
    engine: std::sync::OnceLock<Arc<AgentEngine>>,
    router: std::sync::OnceLock<RouterHandle>,
}

impl WorkerManager {
    pub fn new(
        database: Arc<Database>,
        base: PathBuf,
        template: String,
        max_workers: usize,
        clock: Clock,
    ) -> Arc<Self> {
        Arc::new(Self {
            database,
            base,
            template,
            max_workers,
            clock,
            seq: AtomicU64::new(0),
            engine: std::sync::OnceLock::new(),
            router: std::sync::OnceLock::new(),
        })
    }

    /// Wire the engine the workers run on. Called once, right after the engine
    /// is built (the engine itself owns the dispatch/report tools).
    pub fn attach_engine(&self, engine: Arc<AgentEngine>) -> Result<()> {
        self.engine
            .set(engine)
            .map_err(|_| anyhow!("worker engine is already attached"))
    }

    /// Wire the router that reports wake up. Called once, after the router is
    /// spawned.
    pub fn attach_router(&self, router: RouterHandle) -> Result<()> {
        self.router
            .set(router)
            .map_err(|_| anyhow!("worker router is already attached"))
    }

    pub async fn spawn_task(
        self: &Arc<Self>,
        thread: ThreadId,
        brief: String,
        name: String,
    ) -> Result<String> {
        if brief.trim().is_empty() {
            bail!("a task worker needs a brief");
        }
        let running = self.database.running_task_count().await?;
        if running >= self.max_workers {
            bail!(
                "too many running task workers ({running} of {})",
                self.max_workers
            );
        }
        if self.database.thread_target(&thread).await?.is_none() {
            bail!("unknown thread `{thread}`");
        }
        let engine = self
            .engine
            .get()
            .cloned()
            .ok_or_else(|| anyhow!("worker engine is not attached"))?;

        let n = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
        let id = format!("w{n}");
        let session_key = format!("agent:main:worker:{id}");
        let now = Timestamp::from_millis(self.clock.now().unix_timestamp() * 1000);
        self.database
            .create_worker(&WorkerRecord {
                finished_at: None,
                id: id.clone(),
                kind: "task".to_string(),
                thread_id: thread.as_str().to_string(),
                session_key: session_key.clone(),
                role: "ops".to_string(),
                status: "running".to_string(),
                brief: brief.clone(),
                name: short_name(&name, &brief),
                created_at: now.as_millis(),
            })
            .await?;
        self.database.subscribe(&thread, &id, "task").await?;

        let me = Arc::clone(self);
        let worker_id = id.clone();
        tokio::spawn(async move {
            me.run_worker(engine, worker_id, thread, brief).await;
        });

        Ok(id)
    }

    /// Record a worker's report and wake the router.
    pub async fn report(
        &self,
        session_key: &SessionKey,
        intent: &str,
        digest: &str,
        refs: &[String],
    ) -> Result<String> {
        let worker = self
            .database
            .worker_by_session(session_key)
            .await?
            .ok_or_else(|| anyhow!("session `{session_key}` is not a worker"))?;
        if digest.trim().is_empty() {
            bail!("a report needs a digest");
        }

        let thread = ThreadId::from(worker.thread_id.clone());
        let now = Timestamp::from_millis(self.clock.now().unix_timestamp() * 1000);
        let report = self
            .database
            .append_worker_report(&worker.id, &thread, intent, digest, refs, now)
            .await?;

        match self.router.get() {
            Some(router) => router.submit_report(report).await?,
            None => warn!(target: "worker", "report persisted but no router is attached"),
        }

        Ok(worker.id)
    }

    async fn run_worker(
        &self,
        engine: Arc<AgentEngine>,
        id: String,
        thread: ThreadId,
        brief: String,
    ) {
        let key = SessionKey::from(format!("agent:main:worker:{id}"));
        let spec = SessionSpec {
            key: key.clone(),
            workspace_policy: WorkspacePolicy::new(
                self.base.join("workers").join(&id),
                Role::Owner,
            ),
            template: self.template.clone(),
            mode: Mode::Chat,
            role: Role::Owner,
            binding: ChannelBinding {
                capabilities: ChannelCapabilities::new(StreamMode::Off, ReplyMode::Automatic),
                sender: None,
            },
            groups: vec![ToolGroup::File, ToolGroup::Exec, ToolGroup::Report],
            speaker: false,
            outbound: None,
        };

        let history = match self.database.load_history(&key).await {
            Ok(history) => history,
            Err(error) => {
                warn!(target: "worker", "loading worker {id} history failed: {error:#}");
                Default::default()
            }
        };
        let mut session = match Session::new_with_history(spec, history) {
            Ok(session) => session,
            Err(error) => {
                warn!(target: "worker", "building worker {id} session failed: {error:#}");
                self.finish(&id, "failed").await;
                return;
            }
        };

        let sink: Arc<dyn OutputSink> = Arc::new(NullSink);
        let now = Timestamp::from_millis(self.clock.now().unix_timestamp() * 1000);
        info!(target: "worker", "worker {id} started for thread {thread}");
        let result = engine
            .run_turn(&session, ChatMessage::user(brief), None, None, &sink, now)
            .await;

        match result {
            Ok(turn) => {
                let turn_idx = session.turn_count();
                if let Err(error) = self.database.append_turn(&key, turn_idx, &turn).await {
                    warn!(target: "worker", "persisting worker {id} turn failed: {error:#}");
                }
                if let Err(error) = self.database.append_turn_meta(&key, turn_idx, &turn).await {
                    warn!(target: "worker", "persisting worker {id} trace failed: {error:#}");
                }
                if let Err(error) = self
                    .database
                    .append_call_metrics(&key, turn_idx, turn.call_metrics())
                    .await
                {
                    warn!(target: "worker", "persisting worker {id} usage failed: {error:#}");
                }
                session.append_turn(turn);
                self.finish(&id, "done").await;
            }
            Err(error) => {
                warn!(target: "worker", "worker {id} failed: {error}");
                self.finish(&id, "failed").await;
            }
        }

        if let Err(error) = self.database.unsubscribe(&thread, &id).await {
            warn!(target: "worker", "unsubscribing worker {id} failed: {error:#}");
        }
    }

    async fn finish(&self, id: &str, status: &str) {
        if let Err(error) = self.database.finish_worker(id, status).await {
            warn!(target: "worker", "marking worker {id} {status} failed: {error:#}");
        }
    }
}
/// A worker's display name: the router's short label, or the head of the brief.
fn short_name(name: &str, brief: &str) -> String {
    let raw = if name.trim().is_empty() { brief } else { name };
    let one = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    one.chars().take(40).collect()
}
