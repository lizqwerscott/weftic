//! The Slow Path consumer: one Router model call per scope batch.
//!
//! `router_pending` is the durable queue written by ingest and report relay.
//! This service drains it: it reads one batch for a scope, renders the batch
//! for the model, lets each action tool apply its decision immediately, and
//! checks batch coverage at finish. A scope that fails stays queued and is
//! retried with exponential backoff.

use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::StreamExt;

use crate::llm::ChatMessage;
use anyhow::{Context, Result, anyhow, bail};
use tracing::{error, info, warn};

use crate::agent_engine::AgentEngine;
use crate::channel::SessionKey;
use crate::channel::capabilities::{ChannelCapabilities, ReplyMode, StreamMode};
use crate::config::memory::MemoryConfig;
use crate::database::Database;
use crate::event::Timestamp;
use crate::output::{NullSink, OutputSink};
use crate::permissions::{Mode, Role, ToolGroup};
use crate::session::history::{SessionStep, SessionTurn, TurnStatus};
use crate::session::inbox::SharedInbox;
use crate::session::{ChannelBinding, Session, SessionSpec};
use crate::ticket::{
    AppliedBatch, ConversationContext, DecisionSet, RouterBatch, RouterBoard, RouterOutbound,
    RouterTurn, ScopeContext, action_tools, apply_decisions, flush_pending_acks,
    render_router_batch_with_scope,
};
use crate::tools::DynTool;
use crate::tools::memory::MemoryRecallTool;
use crate::workspace::{Room, WorkspaceResolver};

/// How many open Tickets one scope sends to the Router for context.
const OPEN_TICKET_LIMIT: usize = 50;
/// Recently ended conversation Tickets offered to the Router so it can resume
/// finished work instead of dispatching a duplicate.
const ENDED_TICKET_LIMIT: usize = 10;
/// Re-alert about dead deliveries at most once an hour while they stay dead.
const DEAD_OUTBOUND_ALERT_INTERVAL_MS: i64 = 60 * 60 * 1000;
/// A slow model turn for one scope must not block every other scope.
const MAX_CONCURRENT_SCOPES: usize = 4;
/// Open Questions offered to the Router so a reply can close the right one.
const OPEN_QUESTION_LIMIT: usize = 20;

/// Keep tool results in the persistent transcript, but cap them: the trace
/// still has the full result, and the model can read again if needed.
const MAX_STORED_TOOL_RESULT: usize = 4_000;

/// How many earlier turns of each Conversation the Router sees.
const CONTEXT_TURNS: usize = 12;

/// How long a Router owns a claimed batch. Long enough for one model turn;
/// short enough that a crashed Router does not strand the scope for long.
const ROUTER_LEASE_MS: i64 = 120_000;
/// Renew a live Router claim before its lease expires.
const ROUTER_LEASE_HEARTBEAT_MS: u64 = 30_000;

static NEXT_OWNER: AtomicU64 = AtomicU64::new(0);

pub type DecisionFuture<'a> = Pin<Box<dyn Future<Output = Result<DecisionResult>> + Send + 'a>>;

/// What a Router turn produced. Test makers still return decisions for the
/// service to apply; the production maker applies them through action tools.
pub enum DecisionResult {
    Decisions(String),
    Applied {
        outcome: AppliedBatch,
        finished: bool,
    },
}

/// Turns one rendered batch into applied Router decisions.
pub trait DecisionMaker: Send + Sync {
    fn decide<'a>(
        &'a self,
        batch: &'a RouterBatch,
        prompt: &'a str,
        outbound: Arc<dyn RouterOutbound>,
        now: i64,
    ) -> DecisionFuture<'a>;
}

/// The persistent Router session for one scope. Every batch loads this key's
/// transcript, so the Router keeps one history per scope as the design
/// requires; traces remain the per-batch audit of how a prompt was assembled.
pub fn ticket_router_session_key(scope: &str) -> SessionKey {
    SessionKey::from(format!("agent:main:ticket_router:{scope}"))
}

/// The scope encoded in a Ticket Router session key.
pub fn ticket_router_scope(key: &str) -> Option<&str> {
    key.strip_prefix("agent:main:ticket_router:")
}

/// The production decision maker: one persistent Router transcript per scope.
/// The model acts through the batch's action tools; the maker returns the
/// applied/failed summary and whether `finish_batch` was called.
pub struct AgentDecisionMaker {
    engine: Arc<AgentEngine>,
    workspaces: WorkspaceResolver,
    database: Arc<Database>,
    template: String,
}

impl AgentDecisionMaker {
    pub fn new(
        engine: Arc<AgentEngine>,
        base: impl Into<std::path::PathBuf>,
        database: Arc<Database>,
    ) -> Self {
        Self {
            engine,
            workspaces: WorkspaceResolver::new(base, database.clone()),
            database,
            template: "ticket_router".to_string(),
        }
    }

    pub fn with_template(mut self, template: impl Into<String>) -> Self {
        self.template = template.into();
        self
    }
}

impl DecisionMaker for AgentDecisionMaker {
    fn decide<'a>(
        &'a self,
        batch: &'a RouterBatch,
        prompt: &'a str,
        outbound: Arc<dyn RouterOutbound>,
        now: i64,
    ) -> DecisionFuture<'a> {
        Box::pin(async move {
            let scope = batch.scope.as_str();
            let draft = Arc::new(RouterTurn::new(
                batch.clone(),
                self.database.clone(),
                outbound,
                now,
            ));
            let mut extra_tools = action_tools(draft.clone());
            // The Router owns the scope-wide view: let it query folded memory
            // instead of treating the current batch as the whole history.
            extra_tools
                .push(Arc::new(MemoryRecallTool::new(self.database.clone())) as Arc<dyn DynTool>);
            let view = self
                .workspaces
                .for_scope(scope, Room::Router)
                .await
                .with_context(|| format!("resolving the workspace of scope {scope}"))?;
            let key = ticket_router_session_key(scope);
            let spec = SessionSpec {
                key: key.clone(),
                workspace_policy: view.policy(),
                template: self.template.clone(),
                mode: Mode::Chat,
                role: Role::Owner,
                binding: ChannelBinding {
                    capabilities: ChannelCapabilities::new(StreamMode::Off, ReplyMode::Automatic),
                    sender: None,
                },
                // Media rides along with the read-only tools: an event body
                // keeps `[media: media://…]` handles, and `read_media` is the
                // only way the Router can see what the attachment shows.
                // Schedule rides along so a plain "remind me at eight" is one
                // turn, not a Ticket. The tool itself refuses shell/task for a
                // session without Exec or a Worker assignment.
                groups: vec![
                    ToolGroup::Router,
                    ToolGroup::Schedule,
                    ToolGroup::Media,
                    ToolGroup::Diagnostics,
                ],
                speaker: false,
                outbound: None,
                extra_tools,
            };
            let history = match self.database.load_history(&key).await {
                Ok(history) => history,
                Err(error) => {
                    warn!(target: "ticket_router", "loading router history for scope {scope} failed: {error:#}");
                    Default::default()
                }
            };
            let session = Session::new_with_history(spec, history)?;
            session.set_scope(scope);
            let sink: Arc<dyn OutputSink> = Arc::new(NullSink);
            let inbox = SharedInbox::new(self.database.clone(), key.as_str());
            let turn = match self
                .engine
                .run_turn_with_inbox(
                    &session,
                    ChatMessage::user(prompt),
                    None,
                    None,
                    &sink,
                    Timestamp::now(),
                    Some(inbox.as_ref()),
                )
                .await
            {
                Ok(turn) => turn,
                Err(error) => {
                    if let Err(restore) = inbox.restore().await {
                        warn!(target: "ticket_router", "restoring router inbox for scope {scope} failed: {restore:#}");
                    }
                    return Err(anyhow!("ticket router turn failed: {error}"));
                }
            };
            let text = turn
                .steps()
                .iter()
                .rev()
                .find(|step| step.data().role.to_string() == "Assistant")
                .map(|step| step.data().content.texts().join(""))
                .unwrap_or_default();
            if batch.is_empty() && text.trim().is_empty() {
                bail!("ticket router returned no text for scope {scope}");
            }
            // Persist the real tool-call turn: the next batch sees the calls and
            // their results, not a JSON re-rendering of the decisions. Long tool
            // results are capped here; the trace keeps the full payload.
            let stored = transcript_turn(&turn);
            let failed = matches!(turn.status(), TurnStatus::Failed(_));
            let turn_idx = if failed {
                // A failed turn is not replayable history: it can stop on a tool
                // call whose result never arrived, and sending that back is what
                // providers reject. Keep the trace, skip the transcript; the
                // batch stays queued and is retried.
                self.database.next_turn_idx(&key).await.unwrap_or(0)
            } else {
                match self.database.append_turn(&key, &stored).await {
                    Ok(turn_idx) => turn_idx,
                    Err(error) => {
                        warn!(target: "ticket_router", "persisting router turn for scope {scope} failed: {error:#}");
                        self.database.next_turn_idx(&key).await.unwrap_or(0)
                    }
                }
            };
            if let Err(error) = self.database.append_turn_meta(&key, turn_idx, &turn).await {
                warn!(target: "ticket_router", "persisting router trace for scope {scope} failed: {error:#}");
            }
            if let Err(error) = self
                .database
                .append_call_metrics(&key, turn_idx, turn.call_metrics())
                .await
            {
                warn!(target: "ticket_router", "persisting router usage for scope {scope} failed: {error:#}");
            }
            // A failed turn still returns `Ok` from the engine so the partial
            // trace is persisted; the batch itself did not get decided, so keep
            // it queued for the backoff retry instead of treating it as applied.
            if let TurnStatus::Failed(error) = turn.status() {
                if let Err(restore) = inbox.restore().await {
                    warn!(target: "ticket_router", "restoring router inbox for scope {scope} failed: {restore:#}");
                }
                bail!("ticket router turn failed: {error}");
            }
            if let Err(error) = inbox.commit().await {
                warn!(target: "ticket_router", "committing router inbox for scope {scope} failed: {error:#}");
            }
            if batch.is_empty() {
                return Ok(DecisionResult::Decisions(text));
            }
            let (outcome, finished) = draft.outcome().await;
            Ok(DecisionResult::Applied { outcome, finished })
        })
    }
}

fn transcript_turn(turn: &SessionTurn) -> SessionTurn {
    let steps = turn
        .steps()
        .iter()
        .map(|step| {
            let responses = step.data().content.tool_responses();
            if responses.is_empty() {
                SessionStep::new(step.data().clone(), step.source_event_id())
            } else {
                let capped: Vec<_> = responses
                    .iter()
                    .map(|response| {
                        let mut response = (*response).clone();
                        if response.content.chars().count() > MAX_STORED_TOOL_RESULT {
                            response.content = response
                                .content
                                .chars()
                                .take(MAX_STORED_TOOL_RESULT)
                                .collect();
                            response.content.push_str(
                                "\n… (tool result truncated in transcript; full result is in the trace)",
                            );
                        }
                        response
                    })
                    .collect();
                SessionStep::new(ChatMessage::from(capped), step.source_event_id())
            }
        })
        .collect();
    SessionTurn::from_steps_with_metrics(steps, turn.call_metrics().to_vec())
}

/// How many decisions in one batch applied and how many failed. A partial
/// failure still leaves work queued, so the scope must back off.
#[derive(Clone, Copy, Debug, Default)]
struct BatchProgress {
    applied: usize,
    failed: usize,
    /// Decisions applied but the batch was not explicitly finished.
    partial: bool,
}

/// How a scope that failed a batch is retried.
#[derive(Clone, Copy, Debug)]
struct ScopeRetry {
    failures: u32,
    retry_at: i64,
}

/// Drains `router_pending` scope by scope.
pub struct TicketRouterService {
    database: Arc<Database>,
    outbound: Arc<dyn RouterOutbound>,
    maker: Arc<dyn DecisionMaker>,
    /// Limits for the `[memory]` and `[people]` blocks of each prompt.
    memory: MemoryConfig,
    batch_limit: usize,
    interval: Duration,
    retry_base: Duration,
    retry_max: Duration,
    retries: Mutex<HashMap<String, ScopeRetry>>,
    wake: Arc<crate::ticket::wake::TicketWake>,
    owner: String,
    /// Last dead-outbound count and alert time, so the aggregate alert is not
    /// repeated on every one-second tick.
    dead_alert: Mutex<(i64, i64)>,
}

impl TicketRouterService {
    pub fn new(
        database: Arc<Database>,
        outbound: Arc<dyn RouterOutbound>,
        maker: Arc<dyn DecisionMaker>,
        batch_limit: usize,
        interval: Duration,
    ) -> Self {
        Self {
            database,
            outbound,
            maker,
            memory: MemoryConfig::default(),
            batch_limit: batch_limit.max(1),
            interval,
            retry_base: Duration::from_secs(2),
            retry_max: Duration::from_secs(300),
            retries: Mutex::new(HashMap::new()),
            wake: crate::ticket::wake::router_wake(),
            dead_alert: Mutex::new((0, 0)),
            owner: format!(
                "router:{}:{}:{}",
                std::process::id(),
                now(),
                NEXT_OWNER.fetch_add(1, Ordering::Relaxed)
            ),
        }
    }

    /// Replace the process-wide wake, for a test or an embedded scheduler.
    pub fn with_wake(mut self, wake: Arc<crate::ticket::wake::TicketWake>) -> Self {
        self.wake = wake;
        self
    }

    /// The folded-memory limits carried into each Router prompt. Zero on
    /// either count disables that block; the batch itself is unaffected.
    pub fn with_memory(mut self, memory: MemoryConfig) -> Self {
        self.memory = memory;
        self
    }

    /// Set the exponential backoff used when a scope fails a batch.
    pub fn with_scope_retry(mut self, base: Duration, max: Duration) -> Self {
        self.retry_base = base.max(Duration::from_millis(1));
        self.retry_max = max.max(self.retry_base);
        self
    }

    /// Drain every scope that has work once. Returns how many decisions were
    /// applied. A per-scope failure is logged and leaves that scope queued with
    /// exponential backoff; only a database failure escapes.
    pub async fn run_once(&self) -> Result<usize> {
        self.run_once_at(now()).await
    }

    /// `run_once` with an explicit clock, for tests and schedulers.
    pub async fn run_once_at(&self, now: i64) -> Result<usize> {
        if let Err(error) =
            flush_pending_acks(&self.database, self.outbound.as_ref(), 20, now).await
        {
            warn!(
                target: "ticket_router",
                "could not flush pending acknowledgements: {error:#}"
            );
        }
        if let Err(error) =
            crate::ticket::outbox::flush(&self.database, self.outbound.as_ref(), 10, now).await
        {
            warn!(
                target: "ticket_router",
                "could not retry queued deliveries: {error:#}"
            );
        }
        if let Err(error) = self.database.expire_questions(now).await {
            warn!(target: "ticket_router", "could not expire questions: {error:#}");
        }
        if let Err(error) = self.alert_dead_outbound(now).await {
            warn!(target: "ticket_router", "checking dead outbound deliveries failed: {error:#}");
        }
        let scopes = self.database.pending_router_scopes().await?;
        let results = futures::stream::iter(scopes)
            .map(|scope| async move {
                if self.retry_at(&scope).is_some_and(|retry_at| retry_at > now) {
                    return (scope, None);
                }
                let result = self.route_scope(&scope, now).await;
                (scope, Some(result))
            })
            .buffer_unordered(MAX_CONCURRENT_SCOPES)
            .collect::<Vec<_>>()
            .await;
        let mut applied = 0;
        for (scope, result) in results {
            let Some(result) = result else {
                continue;
            };
            match result {
                Ok(progress) => {
                    applied += progress.applied;
                    if progress.failed == 0 && !progress.partial {
                        self.retries.lock().unwrap().remove(&scope);
                    } else {
                        let retry = self.record_failure(&scope, now);
                        if progress.partial {
                            warn!(
                                target: "ticket_router",
                                "scope {scope} applied {} decision(s) without finishing its batch, next retry in {}s",
                                progress.applied,
                                (retry.retry_at - now) / 1000
                            );
                        } else {
                            warn!(
                                target: "ticket_router",
                                "scope {scope} left {} decision(s) queued after {} failure(s), next retry in {}s",
                                progress.failed,
                                retry.failures,
                                (retry.retry_at - now) / 1000
                            );
                        }
                    }
                }
                Err(error) => {
                    if let Err(release_error) = self
                        .database
                        .release_router_claim(&scope, &self.owner)
                        .await
                    {
                        warn!(
                            target: "ticket_router",
                            "could not release scope {scope} after a failed batch: {release_error:#}"
                        );
                    }
                    let retry = self.record_failure(&scope, now);
                    warn!(
                        target: "ticket_router",
                        "scope {scope} stayed queued after {} failure(s), next retry in {}s: {error:#}",
                        retry.failures,
                        (retry.retry_at - now) / 1000
                    );
                }
            }
        }
        Ok(applied)
    }

    /// A dead delivery is user-visible output that will never be sent. Log one
    /// aggregate error when the count grows (or once an hour while it stays
    /// non-zero); the operator APIs are the recovery path, not an automatic
    /// resend of a possibly stale message.
    async fn alert_dead_outbound(&self, now: i64) -> Result<()> {
        let count = self.database.dead_outbound_count().await?;
        let mut state = self
            .dead_alert
            .lock()
            .map_err(|_| anyhow!("dead outbound alert state is poisoned"))?;
        if count == 0 {
            *state = (0, 0);
            return Ok(());
        }
        if count > state.0 || now.saturating_sub(state.1) >= DEAD_OUTBOUND_ALERT_INTERVAL_MS {
            error!(
                target: "outbound",
                "{count} dead outbound deliver(ies) need attention; inspect GET /api/ticket/outbox/dead and requeue with POST /api/ticket/outbox/dead/{{id}}/requeue or POST /api/ticket/outbox/dead/requeue"
            );
            *state = (count, now);
        }
        Ok(())
    }

    fn retry_at(&self, scope: &str) -> Option<i64> {
        self.retries
            .lock()
            .unwrap()
            .get(scope)
            .map(|retry| retry.retry_at)
    }

    fn record_failure(&self, scope: &str, now: i64) -> ScopeRetry {
        let mut retries = self.retries.lock().unwrap();
        let retry = retries.entry(scope.to_string()).or_insert(ScopeRetry {
            failures: 0,
            retry_at: now,
        });
        retry.failures = retry.failures.saturating_add(1);
        let delay = backoff(self.retry_base, self.retry_max, retry.failures);
        retry.retry_at = now.saturating_add(delay);
        *retry
    }

    /// Run forever. Intended to be spawned by the gateway once the new Router
    /// replaces the legacy one.
    pub async fn run(self: Arc<Self>) {
        loop {
            match self.run_once().await {
                Ok(0) => {}
                Ok(count) => {
                    info!(target: "ticket_router", "applied {count} router decision(s)")
                }
                Err(error) => {
                    warn!(target: "ticket_router", "router batch sweep failed: {error:#}")
                }
            }
            tokio::select! {
                _ = self.wake.notified() => {}
                _ = tokio::time::sleep(self.interval) => {}
            }
        }
    }

    async fn route_scope(&self, scope: &str, now: i64) -> Result<BatchProgress> {
        let batch = self
            .database
            .claim_router_batch(
                scope,
                self.batch_limit,
                &self.owner,
                now,
                now.saturating_add(ROUTER_LEASE_MS),
            )
            .await?;
        if batch.is_empty() {
            return Ok(BatchProgress::default());
        }
        // A model turn can run longer than the initial lease. Renew while this
        // task owns the batch; a second Router must not claim the same rows.
        let heartbeat = self.spawn_router_heartbeat(scope);
        let result = self.route_claimed_scope(scope, now, &batch).await;
        heartbeat.abort();
        result
    }

    fn spawn_router_heartbeat(&self, scope: &str) -> tokio::task::JoinHandle<()> {
        let database = self.database.clone();
        let scope = scope.to_string();
        let owner = self.owner.clone();
        tokio::spawn(async move {
            let mut ticker =
                tokio::time::interval(Duration::from_millis(ROUTER_LEASE_HEARTBEAT_MS));
            ticker.tick().await; // consume the immediate first tick
            loop {
                ticker.tick().await;
                let now = now();
                match database
                    .renew_router_claim(&scope, &owner, now.saturating_add(ROUTER_LEASE_MS))
                    .await
                {
                    Ok(true) => {}
                    Ok(false) => break,
                    Err(error) => {
                        warn!(
                            target: "ticket_router",
                            "renewing router lease for scope {scope} failed: {error:#}"
                        );
                    }
                }
            }
        })
    }

    async fn route_claimed_scope(
        &self,
        scope: &str,
        now: i64,
        batch: &crate::ticket::RouterBatch,
    ) -> Result<BatchProgress> {
        let open = self
            .database
            .open_tickets_for_scope(scope, OPEN_TICKET_LIMIT)
            .await?;
        let ended = self
            .database
            .ended_conversation_tickets_for_scope(scope, ENDED_TICKET_LIMIT)
            .await?;
        let contexts = self.conversation_context(batch, now).await;
        let cards = self.database.router_event_cards(&batch.events).await?;
        let questions = self
            .database
            .open_questions_for_scope(scope, OPEN_QUESTION_LIMIT)
            .await?;
        let answered = self
            .database
            .recent_answered_questions_for_scope(scope, 10)
            .await?;
        let scope_context = ScopeContext {
            memory: self.folded_memory(scope).await,
            people: self.people_block(batch).await,
        };
        let prompt = render_router_batch_with_scope(
            batch,
            &RouterBoard {
                open: &open,
                ended: &ended,
                contexts: &contexts,
                cards: &cards,
                questions: &questions,
                answered: &answered,
            },
            &scope_context,
        );
        let result = self
            .maker
            .decide(batch, &prompt, self.outbound.clone(), now)
            .await?;
        let mut unfinished = false;
        let outcome = match result {
            DecisionResult::Decisions(raw) => {
                let decisions = DecisionSet::parse(&clean_decision_json(&raw))?;
                apply_decisions(
                    &self.database,
                    batch,
                    &decisions,
                    self.outbound.as_ref(),
                    now,
                )
                .await?
            }
            DecisionResult::Applied { outcome, finished } => {
                if !finished && outcome.applied == 0 {
                    bail!(
                        "ticket router applied no decision and did not finish the batch for scope {scope}"
                    );
                }
                unfinished = !finished;
                outcome
            }
        };
        for failure in &outcome.failures {
            warn!(
                target: "ticket_router",
                "decision {} ({}) for scope {scope} failed: {}",
                failure.index,
                failure.action.as_str(),
                failure.error
            );
        }
        if !outcome.failures.is_empty() || unfinished {
            self.database
                .release_router_claim(scope, &self.owner)
                .await?;
        }
        Ok(BatchProgress {
            applied: outcome.applied,
            failed: outcome.failures.len(),
            partial: unfinished && outcome.failures.is_empty(),
        })
    }

    /// The newest folded segments of this scope, rendered as `[memory]`.
    ///
    /// Background only: a memory failure must never cost a batch, so an error
    /// hides the block instead of failing the turn.
    async fn folded_memory(&self, scope: &str) -> Option<String> {
        if self.memory.carry_segments == 0 {
            return None;
        }
        match self
            .database
            .recent_segments(scope, self.memory.carry_segments)
            .await
        {
            Ok(segments) => crate::memory::carry_block(&segments),
            Err(error) => {
                warn!(
                    target: "ticket_router",
                    "loading folded memory for {scope} failed: {error:#}"
                );
                None
            }
        }
    }

    /// What is known about the people this batch is about, rendered as
    /// `[people]`. Facts are global, so only who talks matters, never the scope.
    ///
    /// The batch's own speakers come first, then the authors of the messages it
    /// replies to or quotes. Those turns are not in the batch, but "这个" and
    /// "刚才那个" point at them, so their profile is the part a reader of the
    /// batch would otherwise have to guess.
    async fn people_block(&self, batch: &RouterBatch) -> Option<String> {
        if self.memory.carry_facts == 0 || self.memory.carry_people == 0 {
            return None;
        }
        // Newest speaker first: the batch is oldest-first, and a profile is
        // about the people who just talked.
        let mut refs: Vec<String> = Vec::new();
        for actor in batch
            .events
            .iter()
            .rev()
            .filter_map(|event| event.actor_id.as_deref())
        {
            push_ref(&mut refs, actor, self.memory.carry_people);
        }
        let room = self.memory.carry_people.saturating_sub(refs.len());
        if room > 0 {
            for actor in self.quoted_authors(batch, room).await {
                push_ref(&mut refs, &actor, self.memory.carry_people);
            }
        }
        if refs.is_empty() {
            return None;
        }

        let rows = match self
            .database
            .person_facts(&refs, self.memory.carry_facts)
            .await
        {
            Ok(rows) => rows,
            Err(error) => {
                warn!(
                    target: "ticket_router",
                    "loading the profiles of a batch failed: {error:#}"
                );
                return None;
            }
        };

        let actors: Vec<crate::event::ActorRef> = refs
            .iter()
            .map(|reference| crate::event::ActorRef::new(reference.clone()))
            .collect();
        let names: HashMap<String, String> = match self.database.roster_for(&actors).await {
            Ok(roster) => roster
                .entries()
                .map(|(actor, name)| (actor.as_str().to_string(), name.to_string()))
                .collect(),
            Err(error) => {
                warn!(
                    target: "ticket_router",
                    "resolving the names in a batch failed: {error:#}"
                );
                HashMap::new()
            }
        };

        crate::memory::people_block(&rows, &names)
    }

    /// The authors of the messages this batch replies to or quotes.
    ///
    /// A reply carries only a handle, so the author comes from the store: the
    /// parent's own message id (Telegram), its quote handle (QQ `msg_idx`), or
    /// its dedup id, whichever the platform used. Anything that does not
    /// resolve — a bot message, a message older than retention — is skipped;
    /// the block is background and must never cost a batch.
    async fn quoted_authors(&self, batch: &RouterBatch, budget: usize) -> Vec<String> {
        let mut authors: Vec<String> = Vec::new();
        let mut handles: Vec<&str> = Vec::new();
        for event in batch.events.iter().rev() {
            let Some(channel) = crate::channel::Channel::parse(&event.source) else {
                continue;
            };
            for handle in [event.reply_to.as_deref(), event.quote_of.as_deref()]
                .into_iter()
                .flatten()
            {
                if handle.is_empty() || handles.contains(&handle) {
                    continue;
                }
                handles.push(handle);
                let id = match self
                    .database
                    .event_id_by_message_handle(channel, handle)
                    .await
                {
                    Ok(Some(id)) => id,
                    Ok(None) => continue,
                    Err(error) => {
                        warn!(
                            target: "ticket_router",
                            "resolving the quoted message {handle} failed: {error:#}"
                        );
                        continue;
                    }
                };
                let stored = match self.database.get_event(id).await {
                    Ok(Some(stored)) => stored,
                    Ok(None) => continue,
                    Err(error) => {
                        warn!(
                            target: "ticket_router",
                            "reading the quoted message {handle} failed: {error:#}"
                        );
                        continue;
                    }
                };
                let Some(author) = crate::projection::sender_refs(std::slice::from_ref(&stored))
                    .into_iter()
                    .next()
                else {
                    continue;
                };
                push_ref(&mut authors, author.as_str(), budget);
                if authors.len() >= budget {
                    return authors;
                }
            }
        }
        authors
    }

    /// Earlier turns for every Conversation represented in this batch. This is
    /// background only; coverage validation still uses `batch.events`.
    async fn conversation_context(
        &self,
        batch: &crate::ticket::RouterBatch,
        now: i64,
    ) -> Vec<ConversationContext> {
        let ids: BTreeSet<String> = batch
            .events
            .iter()
            .map(|event| event.conversation_id.clone())
            .collect();
        if ids.is_empty() {
            return Vec::new();
        }
        let before = batch
            .events
            .iter()
            .map(|event| event.at)
            .min()
            .unwrap_or(now);
        match self
            .database
            .router_context(
                &batch.scope,
                ids.into_iter().collect(),
                before,
                now,
                CONTEXT_TURNS,
            )
            .await
        {
            Ok(contexts) => contexts,
            Err(error) => {
                warn!(target: "ticket_router", "loading conversation context for scope {} failed: {error:#}", batch.scope);
                Vec::new()
            }
        }
    }
}

/// Remember one more person, once, up to the configured cap.
fn push_ref(refs: &mut Vec<String>, actor: &str, cap: usize) {
    if refs.len() >= cap || actor.is_empty() || refs.iter().any(|known| known == actor) {
        return;
    }
    refs.push(actor.to_string());
}

fn now() -> i64 {
    Timestamp::now().as_millis()
}

fn backoff(base: Duration, max: Duration, failures: u32) -> i64 {
    let shift = failures.saturating_sub(1).min(20);
    let delay = base.saturating_mul(1u32 << shift);
    delay.min(max).as_millis() as i64
}

/// Models sometimes wrap JSON in a fenced block or add a sentence around it.
/// Keep the outer object and let `DecisionSet::parse` reject everything else.
pub fn clean_decision_json(raw: &str) -> String {
    let mut text = raw.trim();
    if let Some(rest) = text.strip_prefix("```") {
        let rest = rest
            .strip_prefix("json")
            .or_else(|| rest.strip_prefix("JSON"))
            .unwrap_or(rest);
        text = rest.trim_start();
        if let Some(end) = text.rfind("```") {
            text = &text[..end];
        }
    }
    let text = text.trim();
    match (text.find('{'), text.rfind('}')) {
        (Some(start), Some(end)) if end > start => text[start..=end].to_string(),
        _ => text.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::path::PathBuf;
    use std::sync::Mutex;

    use crate::channel::sender::SentMessage;
    use crate::channel::{Channel, DeliveryTarget};
    use crate::config::budget::BudgetConfig;
    use crate::event::{ActorRef, DedupKey, Event, EventOrigin};
    use crate::llm::ToolResponse;
    use serde_json::json;

    use crate::config::model_provider::testing::{ScriptedModel, text_events, tool_call_events};
    use crate::config::system_prompt::SystemPromptConfig;
    use crate::media::MediaStore;
    use crate::system_prompt::SystemPromptManager;
    use crate::ticket::outbound::OutboundFuture;
    use crate::ticket::{
        Conversation, ConversationKind, ReportState, Ticket, TicketInput, TicketWorkerService,
        Trigger, TriggerDraft, TriggerKind, Worker, WorkerRunner, WorkerTurnFuture,
    };
    use crate::tools::ToolRouter;

    struct FakeOutbound;

    impl RouterOutbound for FakeOutbound {
        fn send<'a>(
            &'a self,
            _conversation_id: &'a str,
            _text: &'a str,
        ) -> OutboundFuture<'a, Result<SentMessage>> {
            Box::pin(async move { Ok(SentMessage::new("sent")) })
        }
    }

    struct FakeMaker {
        reply: String,
        seen: Mutex<Vec<(String, String)>>,
    }

    impl FakeMaker {
        fn new(reply: impl Into<String>) -> Self {
            Self {
                reply: reply.into(),
                seen: Mutex::new(Vec::new()),
            }
        }
    }

    impl DecisionMaker for FakeMaker {
        fn decide<'a>(
            &'a self,
            batch: &'a RouterBatch,
            prompt: &'a str,
            _outbound: Arc<dyn RouterOutbound>,
            _now: i64,
        ) -> DecisionFuture<'a> {
            let reply = self.reply.clone();
            Box::pin(async move {
                self.seen
                    .lock()
                    .unwrap()
                    .push((batch.scope.clone(), prompt.to_string()));
                Ok(DecisionResult::Decisions(reply))
            })
        }
    }

    struct SequenceMaker {
        replies: Mutex<VecDeque<Result<String, String>>>,
        calls: Mutex<usize>,
    }

    impl SequenceMaker {
        fn new(replies: Vec<Result<String, String>>) -> Self {
            Self {
                replies: Mutex::new(replies.into()),
                calls: Mutex::new(0),
            }
        }

        fn calls(&self) -> usize {
            *self.calls.lock().unwrap()
        }
    }

    impl DecisionMaker for SequenceMaker {
        fn decide<'a>(
            &'a self,
            _batch: &'a RouterBatch,
            _prompt: &'a str,
            _outbound: Arc<dyn RouterOutbound>,
            _now: i64,
        ) -> DecisionFuture<'a> {
            Box::pin(async move {
                *self.calls.lock().unwrap() += 1;
                match self.replies.lock().unwrap().pop_front() {
                    Some(Ok(reply)) => Ok(DecisionResult::Decisions(reply)),
                    Some(Err(error)) => Err(anyhow!(error)),
                    None => Err(anyhow!("no scripted reply left")),
                }
            })
        }
    }

    async fn queued() -> Database {
        let db = Database::in_memory().await.unwrap();
        let conversation = Conversation::new(
            "conv:1",
            "telegram",
            "bot",
            "-100",
            ConversationKind::Group,
            "chat:-100",
            1,
        )
        .unwrap();
        db.save_conversation(&conversation).await.unwrap();
        let mut draft = TriggerDraft::new(
            "m1",
            "conv:1",
            "chat:-100",
            "telegram",
            TriggerKind::Work,
            10,
        );
        draft.human = true;
        draft.addressed = true;
        draft.text = Some("hello".to_string());
        db.save_trigger(&Trigger::new(draft).unwrap())
            .await
            .unwrap();
        let mut earlier = TriggerDraft::new(
            "m0",
            "conv:1",
            "chat:-100",
            "telegram",
            TriggerKind::Work,
            5,
        );
        earlier.human = true;
        earlier.addressed = true;
        earlier.text = Some("earlier context".to_string());
        db.save_trigger(&Trigger::new(earlier).unwrap())
            .await
            .unwrap();
        db.enqueue_router_event("chat:-100", "m1", 10)
            .await
            .unwrap();
        db
    }

    fn service(db: &Arc<Database>, maker: Arc<dyn DecisionMaker>) -> TicketRouterService {
        TicketRouterService::new(
            db.clone(),
            Arc::new(FakeOutbound),
            maker,
            10,
            Duration::from_millis(10),
        )
    }

    /// Store a Telegram parent message the batch can reply to. Telegram names
    /// the parent by its message id, while the dedup key is the update id.
    async fn store_parent(db: &Database) {
        let mut parent = Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "bot", "-100"),
            ActorRef::new("telegram:42"),
            "42".to_string(),
            "the message being quoted",
        );
        let EventOrigin::Platform(platform) = &mut parent.origin else {
            panic!("a platform event");
        };
        platform.message_id = Some("42".to_string());
        platform.dedup = Some(DedupKey {
            platform: Channel::Telegram,
            platform_event_id: "1000".to_string(),
        });
        db.append_event(&parent).await.unwrap();
    }

    fn reply_trigger(actor: &str) -> Trigger {
        let mut draft = TriggerDraft::new(
            "trig:2",
            "conv:1",
            "chat:-100",
            "telegram",
            TriggerKind::Work,
            10,
        );
        draft.actor_id = Some(actor.to_string());
        draft.reply_to = Some("42".to_string());
        Trigger::new(draft).unwrap()
    }

    #[tokio::test]
    async fn the_people_block_names_the_person_the_batch_replies_to() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        store_parent(&database).await;
        database
            .record_person_facts(1, &[("telegram:42".to_string(), "写 Rust".to_string())])
            .await
            .unwrap();
        let batch = RouterBatch {
            scope: "chat:-100".to_string(),
            events: vec![reply_trigger("telegram:7")],
            reports: Vec::new(),
        };

        let service = service(&database, Arc::new(FakeMaker::new("{\"decisions\":[]}")))
            .with_memory(MemoryConfig::default());
        let block = service.people_block(&batch).await.expect("a people block");

        assert!(block.contains("telegram:42"), "{block}");
        assert!(block.contains("写 Rust"), "{block}");
        assert!(
            !block.contains("telegram:7"),
            "the speaker has no facts: {block}"
        );
    }

    #[tokio::test]
    #[ignore = "prints one rendered people block for inspection"]
    async fn rendered_people_block_sample() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let mut parent = Event::platform_text(
            DeliveryTarget::group(Channel::QQ, "bot", "GROUP-OPENID"),
            ActorRef::new("qq:42"),
            "42".to_string(),
            "刚才那个部署脚本",
        );
        let EventOrigin::Platform(platform) = &mut parent.origin else {
            panic!("a platform event");
        };
        platform.message_id = Some("ROBOT1.0_parent".to_string());
        platform.platform_ref = Some("REFIDX_parent".to_string());
        platform.dedup = Some(DedupKey {
            platform: Channel::QQ,
            platform_event_id: "ROBOT1.0_parent".to_string(),
        });
        database.append_event(&parent).await.unwrap();
        database
            .record_person_facts(
                1,
                &[
                    ("qq:7".to_string(), "负责部署".to_string()),
                    ("qq:42".to_string(), "写 Rust，偏好先写测试".to_string()),
                ],
            )
            .await
            .unwrap();

        let mut draft = TriggerDraft::new(
            "trig:9",
            "conv:1",
            "chat:qq:group:1",
            "qq",
            TriggerKind::Work,
            10,
        );
        draft.actor_id = Some("qq:7".to_string());
        draft.quote_of = Some("REFIDX_parent".to_string());
        let batch = RouterBatch {
            scope: "chat:qq:group:1".to_string(),
            events: vec![Trigger::new(draft).unwrap()],
            reports: Vec::new(),
        };

        let service = service(&database, Arc::new(FakeMaker::new("{\"decisions\":[]}")))
            .with_memory(MemoryConfig::default());
        println!(
            "{}",
            service.people_block(&batch).await.expect("a people block")
        );
    }

    #[tokio::test]
    async fn a_filled_people_block_leaves_no_room_for_the_quoted_author() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        store_parent(&database).await;
        database
            .record_person_facts(
                1,
                &[
                    ("telegram:7".to_string(), "asks questions".to_string()),
                    ("telegram:42".to_string(), "写 Rust".to_string()),
                ],
            )
            .await
            .unwrap();
        let batch = RouterBatch {
            scope: "chat:-100".to_string(),
            events: vec![reply_trigger("telegram:7")],
            reports: Vec::new(),
        };

        let service = service(&database, Arc::new(FakeMaker::new("{\"decisions\":[]}")))
            .with_memory(MemoryConfig {
                carry_people: 1,
                ..MemoryConfig::default()
            });
        let block = service.people_block(&batch).await.expect("a people block");

        assert!(block.contains("telegram:7"), "{block}");
        assert!(!block.contains("telegram:42"), "the block is full: {block}");
    }

    #[tokio::test]
    async fn the_router_keeps_one_transcript_per_scope() {
        let model = ScriptedModel::new(vec![
            text_events("{\"decisions\":[]}"),
            text_events("{\"decisions\":[]}"),
        ]);
        let database = Arc::new(Database::in_memory().await.unwrap());
        let media =
            Arc::new(MediaStore::new(crate::workspace::temp_base("router-history")).unwrap());
        let prompts = SystemPromptManager::new(
            &SystemPromptConfig {
                character_path: PathBuf::from("./characters/default.md"),
            },
            ["ticket_router".to_string()],
        )
        .unwrap();
        let mut tools = ToolRouter::new();
        tools.register_builtin_tools().unwrap();
        let engine = Arc::new(AgentEngine::new(
            model.clone(),
            media,
            tools,
            prompts,
            10,
            BudgetConfig::default(),
        ));
        let maker = AgentDecisionMaker::new(
            engine,
            crate::workspace::temp_base("router-history-workspace"),
            database.clone(),
        );

        let batch = RouterBatch {
            scope: "owner".to_string(),
            events: Vec::new(),
            reports: Vec::new(),
        };
        maker
            .decide(&batch, "first prompt", Arc::new(FakeOutbound), 0)
            .await
            .unwrap();
        let key = ticket_router_session_key("owner");
        let history = database.load_history(&key).await.unwrap();
        assert_eq!(history.turns.len(), 1);
        assert!(
            history.turns[0]
                .steps()
                .iter()
                .any(|step| step.data().content.texts().join("") == "first prompt"),
            "the first prompt must be in the transcript"
        );

        maker
            .decide(&batch, "second prompt", Arc::new(FakeOutbound), 0)
            .await
            .unwrap();
        let requests = model.requests();
        let second = requests.last().expect("second request");
        assert!(
            second.messages.iter().any(|message| message
                .content
                .texts()
                .join("")
                .contains("first prompt")),
            "the second request must carry the first turn's history"
        );
        assert_eq!(
            database.load_history(&key).await.unwrap().turns.len(),
            2,
            "both turns must be persisted"
        );
    }

    #[tokio::test]
    async fn the_agent_finishes_a_tool_call_batch() {
        let model = ScriptedModel::new(vec![
            tool_call_events(
                "call-1",
                "message",
                json!({"event_ids": ["m1"], "text": "收到，我来处理。"}),
            ),
            tool_call_events("call-2", "finish_batch", json!({})),
            text_events("done"),
        ]);
        let media = Arc::new(MediaStore::new(crate::workspace::temp_base("router-tools")).unwrap());
        let prompts = SystemPromptManager::new(
            &SystemPromptConfig {
                character_path: PathBuf::from("./characters/default.md"),
            },
            ["ticket_router".to_string()],
        )
        .unwrap();
        let mut tools = ToolRouter::new();
        tools.register_builtin_tools().unwrap();
        let engine = Arc::new(AgentEngine::new(
            model.clone(),
            media,
            tools,
            prompts,
            10,
            BudgetConfig::default(),
        ));
        let database = Arc::new(Database::in_memory().await.unwrap());
        let conversation = Conversation::new(
            "conv:1",
            "telegram",
            "bot",
            "42",
            ConversationKind::Dm,
            "owner",
            1,
        )
        .unwrap();
        database.save_conversation(&conversation).await.unwrap();
        let maker = AgentDecisionMaker::new(
            engine,
            crate::workspace::temp_base("router-tools-workspace"),
            database.clone(),
        );
        let mut event =
            TriggerDraft::new("m1", "conv:1", "owner", "telegram", TriggerKind::Work, 10);
        event.human = true;
        event.addressed = true;
        event.text = Some("hello".to_string());
        let trigger = Trigger::new(event).unwrap();
        database.save_trigger(&trigger).await.unwrap();
        let batch = RouterBatch {
            scope: "owner".to_string(),
            events: vec![trigger],
            reports: Vec::new(),
        };

        let result = maker
            .decide(&batch, "hello", Arc::new(FakeOutbound), 0)
            .await
            .unwrap();
        let DecisionResult::Applied { outcome, finished } = result else {
            panic!("the agent must apply through action tools");
        };
        assert_eq!(outcome.applied, 1);
        assert!(outcome.failures.is_empty());
        assert!(finished);
        let decisions = database.last_route_decisions("owner", 1).await.unwrap();
        assert_eq!(decisions[0].action, "message");
        assert_eq!(decisions[0].text.as_deref(), Some("收到，我来处理。"));

        let history = database
            .load_history(&ticket_router_session_key("owner"))
            .await
            .unwrap();
        assert_eq!(history.turns.len(), 1);
        let stored = &history.turns[0];
        assert!(
            stored.steps().iter().any(|step| step
                .data()
                .content
                .tool_calls()
                .iter()
                .any(|call| call.fn_name == "message")),
            "the action tool call must stay in the transcript"
        );
        assert!(
            stored
                .steps()
                .iter()
                .any(|step| !step.data().content.tool_responses().is_empty()),
            "the action tool result must stay in the transcript"
        );
        let requests = model.requests();
        assert_eq!(requests.len(), 3);
        assert!(
            requests[1]
                .messages
                .iter()
                .any(|message| !message.content.tool_responses().is_empty()),
            "the tool result must be sent back to the model"
        );
    }

    #[test]
    fn transcript_caps_long_tool_results_but_keeps_the_call() {
        let long = "x".repeat(MAX_STORED_TOOL_RESULT * 2);
        let steps = vec![
            SessionStep::new(ChatMessage::user("hi"), None),
            SessionStep::new(
                ChatMessage::from(
                    ToolResponse::new("call-1", long.clone()).with_fn_name("read_thread"),
                ),
                None,
            ),
            SessionStep::new(ChatMessage::assistant("done"), None),
        ];
        let turn = SessionTurn::from_steps(steps);
        let stored = transcript_turn(&turn);

        let original = &turn.steps()[1].data().content.tool_responses()[0].content;
        assert_eq!(original.chars().count(), long.chars().count());
        let capped = &stored.steps()[1].data().content.tool_responses()[0].content;
        assert!(capped.chars().count() < original.chars().count());
        assert!(capped.contains("truncated in transcript"));
        assert_eq!(
            stored.steps()[1].data().content.tool_responses()[0]
                .fn_name
                .as_deref(),
            Some("read_thread")
        );
    }

    #[tokio::test]
    async fn a_tool_call_batch_applies_through_the_service() {
        let model = ScriptedModel::new(vec![
            tool_call_events(
                "call-1",
                "message",
                json!({"event_ids": ["m1"], "text": "收到。"}),
            ),
            tool_call_events("call-2", "finish_batch", json!({})),
            text_events("done"),
        ]);
        let media =
            Arc::new(MediaStore::new(crate::workspace::temp_base("router-service-tools")).unwrap());
        let prompts = SystemPromptManager::new(
            &SystemPromptConfig {
                character_path: PathBuf::from("./characters/default.md"),
            },
            ["ticket_router".to_string()],
        )
        .unwrap();
        let mut tools = ToolRouter::new();
        tools.register_builtin_tools().unwrap();
        let engine = Arc::new(AgentEngine::new(
            model,
            media,
            tools,
            prompts,
            10,
            BudgetConfig::default(),
        ));
        let database = Arc::new(queued().await);
        let maker = Arc::new(AgentDecisionMaker::new(
            engine,
            crate::workspace::temp_base("router-service-tools-workspace"),
            database.clone(),
        ));
        let service = TicketRouterService::new(
            database.clone(),
            Arc::new(FakeOutbound),
            maker,
            10,
            Duration::from_millis(10),
        );

        assert_eq!(service.run_once_at(20).await.unwrap(), 1);
        let decisions = database.last_route_decisions("chat:-100", 1).await.unwrap();
        assert_eq!(decisions.len(), 1);
        assert_eq!(decisions[0].action, "message");
        assert_eq!(decisions[0].status, "applied");
        assert_eq!(decisions[0].event_ids, vec!["m1"]);
        assert_eq!(decisions[0].text.as_deref(), Some("收到。"));
    }

    #[tokio::test]
    async fn a_batch_is_rendered_and_ignored() {
        let db = Arc::new(queued().await);
        let maker = Arc::new(FakeMaker::new(
            "{\"decisions\":[{\"action\":\"ignore\",\"event_ids\":[\"m1\"]}]}",
        ));
        let applied = service(&db, maker.clone()).run_once().await.unwrap();
        assert_eq!(applied, 1);
        {
            let seen = maker.seen.lock().unwrap();
            assert_eq!(seen.len(), 1);
            assert_eq!(seen[0].0, "chat:-100");
            assert!(seen[0].1.contains("event_id: m1"), "{}", seen[0].1);
            assert!(seen[0].1.contains("[observable]"), "{}", seen[0].1);
            assert!(seen[0].1.contains("earlier context"), "{}", seen[0].1);
        }
        assert!(
            db.pending_router_batch("chat:-100", 10)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_fenced_reply_is_unwrapped() {
        let db = Arc::new(queued().await);
        let maker = Arc::new(FakeMaker::new(
            "```json\n{\"decisions\":[{\"action\":\"ignore\",\"event_ids\":[\"m1\"]}]}\n```",
        ));
        let applied = service(&db, maker).run_once().await.unwrap();
        assert_eq!(applied, 1);
        assert!(
            db.pending_router_batch("chat:-100", 10)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn an_invalid_reply_keeps_the_batch_queued() {
        let db = Arc::new(queued().await);
        let maker = Arc::new(FakeMaker::new("not json"));
        assert_eq!(service(&db, maker).run_once().await.unwrap(), 0);
        assert_eq!(
            db.pending_router_batch("chat:-100", 10)
                .await
                .unwrap()
                .event_ids(),
            vec!["m1".to_string()]
        );
    }

    #[tokio::test]
    async fn a_failed_scope_backs_off_before_retrying() {
        let db = Arc::new(queued().await);
        let maker = Arc::new(SequenceMaker::new(vec![
            Ok("not json".to_string()),
            Ok("{\"decisions\":[{\"action\":\"ignore\",\"event_ids\":[\"m1\"]}]}".to_string()),
        ]));
        let router = service(&db, maker.clone())
            .with_scope_retry(Duration::from_secs(1), Duration::from_secs(10));

        assert_eq!(router.run_once_at(1_000).await.unwrap(), 0);
        assert_eq!(maker.calls(), 1);

        // Still inside the first backoff window: the scope is not retried.
        assert_eq!(router.run_once_at(1_500).await.unwrap(), 0);
        assert_eq!(maker.calls(), 1);

        // The window elapsed; the same batch is retried and now succeeds.
        assert_eq!(router.run_once_at(2_000).await.unwrap(), 1);
        assert_eq!(maker.calls(), 2);
        assert!(
            db.pending_router_batch("chat:-100", 10)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_failed_decision_backs_off_instead_of_hot_looping() {
        let db = Arc::new(queued().await);
        let maker = Arc::new(SequenceMaker::new(vec![
            Ok(r#"{"decisions":[{"action":"attach","ticket_id":"missing","thread":{"mode":"new"},"event_ids":["m1"]}]}"#.to_string()),
            Ok(r#"{"decisions":[{"action":"ignore","event_ids":["m1"]}]}"#.to_string()),
        ]));
        let router = service(&db, maker.clone())
            .with_scope_retry(Duration::from_secs(1), Duration::from_secs(10));

        assert_eq!(router.run_once_at(1_000).await.unwrap(), 0);
        assert_eq!(maker.calls(), 1);
        // The model call succeeded but its only decision failed. The scope
        // must wait for the backoff window, not call the model again at 1 Hz.
        assert_eq!(router.run_once_at(1_500).await.unwrap(), 0);
        assert_eq!(maker.calls(), 1);

        assert_eq!(router.run_once_at(2_000).await.unwrap(), 1);
        assert_eq!(maker.calls(), 2);
    }

    #[test]
    fn backoff_doubles_until_the_cap() {
        let base = Duration::from_secs(2);
        let max = Duration::from_secs(10);
        assert_eq!(backoff(base, max, 1), 2_000);
        assert_eq!(backoff(base, max, 2), 4_000);
        assert_eq!(backoff(base, max, 3), 8_000);
        assert_eq!(backoff(base, max, 4), 10_000);
        assert_eq!(backoff(base, max, 99), 10_000);
    }

    struct RecordingOutbound {
        sent: Mutex<Vec<(String, String)>>,
    }

    impl RecordingOutbound {
        fn new() -> Self {
            Self {
                sent: Mutex::new(Vec::new()),
            }
        }
    }

    impl RouterOutbound for RecordingOutbound {
        fn send<'a>(
            &'a self,
            conversation_id: &'a str,
            text: &'a str,
        ) -> OutboundFuture<'a, Result<SentMessage>> {
            Box::pin(async move {
                let mut sent = self.sent.lock().unwrap();
                sent.push((conversation_id.to_string(), text.to_string()));
                Ok(SentMessage::new(format!("sent-{}", sent.len())))
            })
        }
    }

    struct ReportingRunner {
        database: Arc<Database>,
    }

    impl WorkerRunner for ReportingRunner {
        fn run<'a>(
            &'a self,
            _ticket: &'a Ticket,
            worker: &'a Worker,
            _inputs: &'a [TicketInput],
        ) -> WorkerTurnFuture<'a> {
            Box::pin(async move {
                self.database
                    .report_from_session(
                        &worker.session_key,
                        ReportState::Ready,
                        "done",
                        None,
                        None,
                        "{}",
                        30,
                    )
                    .await?;
                Ok(())
            })
        }
    }

    #[tokio::test]
    async fn a_dispatched_ticket_runs_a_worker_and_relays_its_report() {
        let db = Arc::new(queued().await);
        let dispatch = Arc::new(FakeMaker::new(
            "{\"decisions\":[{\"action\":\"dispatch\",\"event_ids\":[\"m1\"],\"thread\":{\"mode\":\"new\"},\"mandate\":{\"reason\":\"fix it\"}}]}",
        ));
        let router = TicketRouterService::new(
            db.clone(),
            Arc::new(FakeOutbound),
            dispatch,
            10,
            Duration::from_millis(10),
        );
        assert_eq!(router.run_once().await.unwrap(), 1);

        let tickets = db.open_tickets_for_scope("chat:-100", 10).await.unwrap();
        assert_eq!(tickets.len(), 1);
        let ticket_id = tickets[0].id.clone();

        let workers = TicketWorkerService::new(
            db.clone(),
            Arc::new(ReportingRunner {
                database: db.clone(),
            }),
            10,
            Duration::from_millis(10),
        );
        assert_eq!(workers.run_once(20).await.unwrap(), 1);
        assert!(
            db.load_ticket(&ticket_id)
                .await
                .unwrap()
                .unwrap()
                .is_ended()
        );

        let reports = db.pending_router_batch("chat:-100", 10).await.unwrap();
        assert_eq!(reports.report_ids().len(), 1);
        let report_id = reports.report_ids()[0].clone();
        let reply = Arc::new(FakeMaker::new(format!(
            "{{\"decisions\":[{{\"action\":\"message\",\"report_ids\":[\"{report_id}\"],\"text\":\"done\"}}]}}"
        )));
        let outbound = Arc::new(RecordingOutbound::new());
        let router = TicketRouterService::new(
            db.clone(),
            outbound.clone(),
            reply,
            10,
            Duration::from_millis(10),
        );
        assert_eq!(router.run_once().await.unwrap(), 1);

        assert_eq!(
            outbound.sent.lock().unwrap().as_slice(),
            &[("conv:1".to_string(), "done".to_string())]
        );
        let report = db.load_report(&report_id).await.unwrap().unwrap();
        assert!(report.relayed_at.is_some());
        assert!(
            db.pending_router_batch("chat:-100", 10)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_router_wake_runs_the_next_batch_without_the_interval() {
        let db = Arc::new(queued().await);
        let maker = Arc::new(SequenceMaker::new(vec![
            Ok("{\"decisions\":[{\"action\":\"ignore\",\"event_ids\":[\"m1\"]}]}".to_string()),
            Ok("{\"decisions\":[{\"action\":\"ignore\",\"event_ids\":[\"m2\"]}]}".to_string()),
        ]));
        let wake = crate::ticket::wake::TicketWake::new();
        let router = Arc::new(
            TicketRouterService::new(
                db.clone(),
                Arc::new(FakeOutbound),
                maker.clone(),
                10,
                Duration::from_secs(3_600),
            )
            .with_wake(wake.clone()),
        );
        let running = tokio::spawn(router.run());

        for _ in 0..100 {
            if maker.calls() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(maker.calls(), 1, "the first queued batch must run");

        let mut draft = TriggerDraft::new(
            "m2",
            "conv:1",
            "chat:-100",
            "telegram",
            TriggerKind::Work,
            20,
        );
        draft.human = true;
        draft.addressed = true;
        draft.text = Some("follow up".to_string());
        db.save_trigger(&Trigger::new(draft).unwrap())
            .await
            .unwrap();
        db.enqueue_router_event("chat:-100", "m2", 20)
            .await
            .unwrap();
        wake.wake();

        for _ in 0..100 {
            if maker.calls() == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            maker.calls(),
            2,
            "a wake must run the next batch before the one-hour interval"
        );
        running.abort();
    }
    #[test]
    fn clean_json_keeps_only_the_object() {
        assert_eq!(
            clean_decision_json("sure:\n```json\n{\"decisions\":[]}\n```\n"),
            "{\"decisions\":[]}"
        );
    }
}
