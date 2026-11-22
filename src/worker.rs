//! Task workers: the router's hands, never its mouth.
//!
//! A task worker is dispatched for one job, runs with file/exec tools plus
//! `report`, and returns a report to the router. It has no message tool, no
//! character, and no access to the thread's history beyond its brief.

use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::{Result, anyhow, bail};
use genai::chat::ChatMessage;
use tokio::sync::mpsc;
use tracing::{info, warn};

use crate::agent_engine::AgentEngine;
use crate::channel::SessionKey;
use crate::channel::capabilities::{ChannelCapabilities, ReplyMode, StreamMode};
use crate::clock::Clock;
use crate::database::Database;
use crate::database::workers::WorkerRecord;
use crate::event::{EventId, EventOrigin, PlatformEvent, Timestamp};
use crate::output::{NullSink, OutputSink};
use crate::permissions::{Mode, Role, ToolGroup};
use crate::router::{RouterHandle, RouterRegistry};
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
    router: std::sync::OnceLock<Arc<RouterRegistry>>,
    /// Live worker inboxes: the fast path enqueues thread events here.
    inboxes: Mutex<HashMap<String, mpsc::Sender<WorkerInput>>>,
    /// How long a worker waits for a follow-up before it stops.
    idle_timeout: Duration,
}

/// What a worker's session may do. A worker is the session that actually does
/// the looking-up, so it gets the web tools; the router keeps the decision and
/// never sees them.
pub(crate) const WORKER_TOOL_GROUPS: &[ToolGroup] = &[
    ToolGroup::File,
    ToolGroup::Exec,
    ToolGroup::Report,
    ToolGroup::Media,
    ToolGroup::Web,
];

impl WorkerManager {
    pub fn new(
        database: Arc<Database>,
        base: PathBuf,
        template: String,
        max_workers: usize,
        clock: Clock,
        idle_timeout: Duration,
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
            inboxes: Mutex::new(HashMap::new()),
            idle_timeout,
        })
    }

    /// Wire the engine the workers run on. Called once, right after the engine
    /// is built (the engine itself owns the dispatch/report tools).
    pub fn attach_engine(&self, engine: Arc<AgentEngine>) -> Result<()> {
        self.engine
            .set(engine)
            .map_err(|_| anyhow!("worker engine is already attached"))
    }

    /// Wire the routers that reports wake up. Called once, after the registry
    /// is built; each report goes to the router of its own scope.
    pub fn attach_router(&self, router: Arc<RouterRegistry>) -> Result<()> {
        self.router
            .set(router)
            .map_err(|_| anyhow!("worker router is already attached"))
    }

    /// The live name of a thread's scope: the chat's recorded scope with the
    /// operator's merges folded in. A thread nobody observed yet falls back to
    /// the owner scope, exactly like a runtime event does.
    pub async fn scope_of(&self, thread: &ThreadId) -> Result<String> {
        let chat = crate::thread::ChatId::from_thread(thread);
        let Some(record) = self.database.chat_scope(chat.as_str()).await? else {
            return Ok(crate::scope::OWNER_SCOPE.to_string());
        };

        self.database.resolve_scope(&record.scope).await
    }

    /// The router that owns a thread's scope. A report is always about one
    /// thread, so it always wakes exactly one router.
    async fn router_for(&self, thread: &ThreadId) -> Option<RouterHandle> {
        let registry = self.router.get()?;
        match self.scope_of(thread).await {
            Ok(scope) => Some(registry.handle(&scope)),
            Err(error) => {
                warn!(target: "worker", "reading the scope of {thread} failed: {error:#}");
                Some(registry.handle(crate::scope::OWNER_SCOPE))
            }
        }
    }

    /// Subscribe a worker to a thread. A worker may follow several threads, but
    /// only ones inside its own scope: its history must never span two
    /// audiences.
    pub async fn subscribe(&self, worker_id: &str, thread: &ThreadId) -> Result<()> {
        let worker = self
            .database
            .worker(worker_id)
            .await?
            .ok_or_else(|| anyhow!("worker {worker_id} does not exist"))?;
        let home = ThreadId::from(worker.thread_id.clone());
        let home_scope = self.scope_of(&home).await?;
        let thread_scope = self.scope_of(thread).await?;
        if home_scope != thread_scope {
            bail!(
                "worker {worker_id} cannot follow {thread}: that thread is in scope {thread_scope}, not {home_scope}"
            );
        }

        self.database.subscribe(thread, worker_id, "task").await
    }

    /// Dispatch a task worker, reusing a live worker that already runs the
    /// same brief on this thread. Returns `(id, reused)`.
    pub async fn dispatch_task(
        self: &Arc<Self>,
        thread: ThreadId,
        trigger: EventId,
        note: String,
        name: String,
    ) -> Result<(String, bool)> {
        let note = note.trim().to_string();
        if let Some(id) = self
            .database
            .live_worker_for_trigger(&thread, trigger.0 as i64)
            .await?
        {
            return Ok((id, true));
        }
        let stored = self
            .database
            .get_event(trigger)
            .await?
            .ok_or_else(|| anyhow!("no message #{} to dispatch", trigger.0))?;
        if crate::thread::thread_of(&stored.event).as_ref() != Some(&thread) {
            bail!("message #{} is not on thread {thread}", trigger.0);
        }
        let EventOrigin::Platform(platform) = &stored.event.origin else {
            bail!("message #{} is not a platform message", trigger.0);
        };
        let sender = platform.envelope.sender.clone();
        let names = self
            .database
            .current_names(std::slice::from_ref(&sender))
            .await?;
        let who = names
            .get(&sender)
            .map(String::as_str)
            .or(platform.envelope.sender_name.as_deref());
        // The same renderer the projection uses: a forwarded file keeps its
        // `media://` handle in the brief instead of collapsing to a file name.
        let source = source_block(
            trigger.0,
            platform,
            &crate::projection::event_text(&stored.event),
            who,
            &self.clock,
        );
        let first = if note.is_empty() {
            source
        } else {
            format!("{source}\n\n## 路由注记\n{note}")
        };
        let id = self.spawn_task(thread, first, note, name, trigger).await?;
        Ok((id, false))
    }

    /// The next free worker id. The counter is per process while the rows are
    /// persisted, so a restart seeds it from the database first: a fresh pool
    /// over a database that already holds `w1` hands out `w2`, not a second
    /// `w1` that would fail the unique `session_key`.
    async fn next_worker_id(&self) -> Result<String> {
        let floor = self.database.worker_seq_floor().await?;
        self.seq.fetch_max(floor, Ordering::Relaxed);
        let n = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
        Ok(format!("w{n}"))
    }

    pub async fn spawn_task(
        self: &Arc<Self>,
        thread: ThreadId,
        first_message: String,
        brief: String,
        name: String,
        trigger: EventId,
    ) -> Result<String> {
        if first_message.trim().is_empty() {
            bail!("a task worker needs a message");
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

        let id = self.next_worker_id().await?;
        let session_key = format!("agent:main:worker:{id}");
        let now = Timestamp::from_millis(self.clock.now().unix_timestamp() * 1000);
        // Register the inbox before the row becomes visible: `deliver` looks the
        // worker up in the database, and a row without an inbox would silently
        // drop the event for that worker.
        let (tx, rx) = mpsc::channel::<WorkerInput>(32);
        self.inboxes.lock().unwrap().insert(id.clone(), tx);
        if let Err(error) = self
            .database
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
                trigger_event_id: Some(trigger.0 as i64),
                created_at: now.as_millis(),
            })
            .await
        {
            self.inboxes.lock().unwrap().remove(&id);
            return Err(error);
        }
        if let Err(error) = self.subscribe(&id, &thread).await {
            self.inboxes.lock().unwrap().remove(&id);
            return Err(error);
        }

        let me = Arc::clone(self);
        let worker_id = id.clone();
        tokio::spawn(async move {
            me.run_worker(engine, worker_id, thread, first_message, rx)
                .await;
        });

        Ok(id)
    }

    /// A test inbox that records what the fast path broadcasts, without a
    /// worker turn or a second model script.
    #[cfg(test)]
    pub(crate) fn probe_inbox(&self, id: &str) -> mpsc::Receiver<WorkerInput> {
        let (tx, rx) = mpsc::channel(8);
        self.inboxes.lock().unwrap().insert(id.to_string(), tx);
        rx
    }

    /// The fast path: a thread with live workers skips the router and every
    /// live worker sees the event. Returns false when nothing could be
    /// enqueued, so the caller falls back to the router queue.
    pub async fn deliver(&self, thread: &ThreadId, text: String, event_id: EventId) -> bool {
        let workers = match self.database.live_workers_for(thread).await {
            Ok(workers) => workers,
            Err(error) => {
                warn!(target: "worker", "looking up live workers for {thread} failed: {error:#}");
                return false;
            }
        };
        let mut delivered = 0;
        for worker in workers {
            let sender = self.inboxes.lock().unwrap().get(&worker.id).cloned();
            let Some(sender) = sender else { continue };
            if sender
                .try_send(WorkerInput {
                    text: text.clone(),
                    event_id: Some(event_id),
                })
                .is_ok()
            {
                delivered += 1;
                if let Err(error) = self.database.set_worker_status(&worker.id, "running").await {
                    warn!(target: "worker", "marking worker {} running failed: {error:#}", worker.id);
                }
            }
        }
        delivered > 0
    }

    /// A worker decides a thread event is outside its scope: it stops
    /// listening, tells the router, and the thread falls back to the router.
    pub async fn handback(&self, session_key: &SessionKey, reason: &str) -> Result<String> {
        let worker = self
            .database
            .worker_by_session(session_key)
            .await?
            .ok_or_else(|| anyhow!("session `{session_key}` is not a worker"))?;
        let thread = ThreadId::from(worker.thread_id.clone());
        let reason = reason.trim();
        let digest = if reason.is_empty() {
            "handing the thread back to the router"
        } else {
            reason
        };
        let now = Timestamp::from_millis(self.clock.now().unix_timestamp() * 1000);
        let report = self
            .database
            .append_worker_report(&worker.id, &thread, "handback", digest, &[], now)
            .await?;
        if let Some(router) = self.router_for(&thread).await {
            router.submit_report(report).await?;
        }
        // A worker may follow several threads; hand back all of them.
        self.database.unsubscribe_all(&worker.id).await?;
        self.finish(&worker.id, "handed_back").await;
        self.inboxes.lock().unwrap().remove(&worker.id);
        Ok(worker.id)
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

        match self.router_for(&thread).await {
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
        first_message: String,
        mut rx: mpsc::Receiver<WorkerInput>,
    ) {
        let key = SessionKey::from(format!("agent:main:worker:{id}"));
        let spec = SessionSpec {
            key: key.clone(),
            // Workers share the router's root: the router delivers what a
            // worker produces, so both must see the same paths.
            workspace_policy: WorkspacePolicy::new(self.base.clone(), Role::Owner),
            template: self.template.clone(),
            mode: Mode::Chat,
            role: Role::Owner,
            binding: ChannelBinding {
                capabilities: ChannelCapabilities::new(StreamMode::Off, ReplyMode::Automatic),
                sender: None,
            },
            groups: WORKER_TOOL_GROUPS.to_vec(),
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
                self.inboxes.lock().unwrap().remove(&id);
                let _ = self.database.unsubscribe(&thread, &id).await;
                return;
            }
        };

        let sink: Arc<dyn OutputSink> = Arc::new(NullSink);
        info!(target: "worker", "worker {id} started for thread {thread}");

        let mut next = Some(WorkerInput {
            text: first_message,
            event_id: None,
        });
        let mut jobs = crate::jobs::global().subscribe();
        let worker_session = key.as_str().to_owned();
        let mut status = "done";
        loop {
            let input = match next.take() {
                Some(input) => input,
                None => {
                    let wait = async {
                        loop {
                            tokio::select! {
                                maybe = rx.recv() => return maybe,
                                event = jobs.recv() => match event {
                                    Ok(event) if event.session_key == worker_session => {
                                        return Some(WorkerInput { text: event.text, event_id: None });
                                    }
                                    Ok(_) => continue,
                                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                                    Err(_) => return None,
                                },
                            }
                        }
                    };
                    match tokio::time::timeout(self.idle_timeout, wait).await {
                        Ok(Some(input)) => input,
                        Ok(None) => break,
                        Err(_) => {
                            if crate::jobs::global().has_live(&worker_session) {
                                continue;
                            }
                            info!(target: "worker", "worker {id} idle for {:?}, stopping", self.idle_timeout);
                            break;
                        }
                    }
                }
            };
            if let Err(error) = self.database.set_worker_status(&id, "running").await {
                warn!(target: "worker", "marking worker {id} running failed: {error:#}");
            }
            let now = Timestamp::from_millis(self.clock.now().unix_timestamp() * 1000);
            let result = engine
                .run_turn(
                    &session,
                    ChatMessage::user(input.render()),
                    None,
                    None,
                    &sink,
                    now,
                )
                .await;
            match result {
                Ok(turn) => {
                    let turn_idx = session.turn_count();
                    if let Err(error) = self.database.append_turn(&key, turn_idx, &turn).await {
                        warn!(target: "worker", "persisting worker {id} turn failed: {error:#}");
                    }
                    if let Err(error) = self.database.append_turn_meta(&key, turn_idx, &turn).await
                    {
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
                }
                Err(error) => {
                    warn!(target: "worker", "worker {id} failed: {error}");
                    status = "failed";
                    break;
                }
            }
            match self.database.worker_status(&id).await {
                Ok(Some(current)) if current == "handed_back" => {
                    status = "handed_back";
                    break;
                }
                Ok(_) => {}
                Err(error) => {
                    warn!(target: "worker", "reading worker {id} status failed: {error:#}");
                }
            }
            if let Err(error) = self.database.set_worker_status(&id, "idle").await {
                warn!(target: "worker", "marking worker {id} idle failed: {error:#}");
            }
        }

        // Flip the status before dropping the inbox: a delivery that races us
        // must see `done` and fall back to the router, not into a dead channel.
        self.finish(&id, status).await;
        self.inboxes.lock().unwrap().remove(&id);
        if let Err(error) = self.database.unsubscribe_all(&id).await {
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
/// The worker's first message: the original trigger, not a rewritten brief.
fn source_block(
    id: u64,
    platform: &PlatformEvent,
    text: &str,
    sender: Option<&str>,
    clock: &Clock,
) -> String {
    let who = sender.unwrap_or("unknown");
    let when = clock.format_stamp(platform.envelope.date.as_millis());
    format!("## 来源\n消息 #{id} · {who} · {when}\n\n{}\n", text.trim())
}

/// One unit of work for a live worker: the brief first, then direct events.
pub(crate) struct WorkerInput {
    pub(crate) text: String,
    pub(crate) event_id: Option<EventId>,
}

impl WorkerInput {
    fn render(&self) -> String {
        match self.event_id {
            Some(id) => format!("[thread event #{}] {}", id.0, self.text),
            None => self.text.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_worker_sees_the_web_tools_but_not_the_router_ones() {
        use crate::channel::capabilities::ReplyMode;
        use crate::config::web::WebConfig;
        use crate::tools::ToolRouter;
        use crate::tools::web::{WebClient, WebFetchTool, WebSearchTool};

        let mut catalog = ToolRouter::new();
        catalog.register_builtin_tools().unwrap();
        let web = Arc::new(WebClient::new(&WebConfig::default()).unwrap());
        catalog.register(WebSearchTool::new(web.clone())).unwrap();
        catalog.register(WebFetchTool::new(web)).unwrap();

        let view = catalog.for_session(WORKER_TOOL_GROUPS, ReplyMode::Automatic, None, false, None);
        let names = view.names();

        assert!(names.contains(&"web_search"), "worker tools: {names:?}");
        assert!(names.contains(&"web_fetch"), "worker tools: {names:?}");
        assert!(names.contains(&"bash"), "worker tools: {names:?}");
        assert!(!names.contains(&"dispatch"), "worker tools: {names:?}");
        assert!(!names.contains(&"message"), "worker tools: {names:?}");
    }

    #[tokio::test]
    async fn a_second_dispatch_of_the_same_trigger_reuses_the_live_worker() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let workers = WorkerManager::new(
            database.clone(),
            crate::workspace::temp_base("dedupe-workers"),
            "worker_task".to_string(),
            4,
            Clock::utc(),
            Duration::from_secs(5),
        );
        let thread = ThreadId::from("telegram:direct:default:1:dm");
        database
            .create_worker(&WorkerRecord {
                id: "w1".to_string(),
                kind: "task".to_string(),
                thread_id: thread.to_string(),
                session_key: "agent:main:worker:w1".to_string(),
                role: "ops".to_string(),
                status: "running".to_string(),
                brief: "修复 CI".to_string(),
                name: "修 CI".to_string(),
                trigger_event_id: Some(7),
                created_at: 0,
                finished_at: None,
            })
            .await
            .unwrap();

        let live = workers
            .database
            .live_worker_for_trigger(&thread, 7)
            .await
            .unwrap();
        assert_eq!(live.as_deref(), Some("w1"));

        let (id, reused) = workers
            .dispatch_task(
                thread,
                EventId(7),
                " 修复 CI ".to_string(),
                "修 CI".to_string(),
            )
            .await
            .unwrap();
        assert!(reused);
        assert_eq!(id, "w1");
    }

    #[tokio::test]
    async fn a_restarted_pool_allocates_above_the_persisted_worker_ids() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let thread = ThreadId::from("telegram:direct:default:1:dm");
        for id in ["w1", "w2"] {
            database
                .create_worker(&WorkerRecord {
                    finished_at: None,
                    id: id.to_string(),
                    kind: "task".to_string(),
                    thread_id: thread.to_string(),
                    session_key: format!("agent:main:worker:{id}"),
                    role: "ops".to_string(),
                    status: "done".to_string(),
                    brief: "修复 CI".to_string(),
                    name: "修 CI".to_string(),
                    trigger_event_id: Some(7),
                    created_at: 0,
                })
                .await
                .unwrap();
        }

        // A restart forgets the in-memory counter but keeps the rows.
        let workers = WorkerManager::new(
            database.clone(),
            crate::workspace::temp_base("restart-workers"),
            "worker_task".to_string(),
            4,
            Clock::utc(),
            Duration::from_secs(5),
        );
        assert_eq!(workers.next_worker_id().await.unwrap(), "w3");
        assert_eq!(workers.next_worker_id().await.unwrap(), "w4");
    }

    #[tokio::test]
    async fn a_worker_cannot_follow_a_thread_of_another_scope() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let workers = WorkerManager::new(
            database.clone(),
            crate::workspace::temp_base("scope-workers"),
            "worker_task".to_string(),
            4,
            Clock::utc(),
            Duration::from_secs(5),
        );
        let home = ThreadId::from("telegram:group:default:-100:group");
        let other = ThreadId::from("telegram:group:default:-200:group");
        database
            .record_chat_scope("telegram:group:default:-100", "chat:-100", "chat")
            .await
            .unwrap();
        database
            .record_chat_scope("telegram:group:default:-200", "chat:-200", "chat")
            .await
            .unwrap();
        database
            .create_worker(&WorkerRecord {
                id: "w1".to_string(),
                kind: "task".to_string(),
                thread_id: home.to_string(),
                session_key: "agent:main:worker:w1".to_string(),
                role: "ops".to_string(),
                status: "running".to_string(),
                brief: "修复 CI".to_string(),
                name: "修 CI".to_string(),
                trigger_event_id: Some(7),
                created_at: 0,
                finished_at: None,
            })
            .await
            .unwrap();

        let error = workers.subscribe("w1", &other).await.unwrap_err();
        assert_eq!(
            format!("{error:#}"),
            "worker w1 cannot follow telegram:group:default:-200:group: that thread is in scope chat:-200, not chat:-100"
        );

        // Its own scope is fine, and subscribing twice is idempotent.
        workers.subscribe("w1", &home).await.unwrap();
        workers.subscribe("w1", &home).await.unwrap();
    }
}
