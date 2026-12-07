use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::StreamExt;

use crate::{
    budget::{
        Action, BudgetPolicy, Component, ComponentKind, CostClass, ModelWindow, STOP_RATIO,
        UsageAnchor, cap_tool_result, estimate_tokens, overhead_fits, plan, tool_result_cap,
    },
    config::{budget::BudgetConfig, model_provider::ChatModel},
    draw::health::{DrawHealth, DrawStatus, visible_groups},
    event::{EventId, Timestamp},
    media::MediaStore,
    output::OutputSink,
    session::{
        Session,
        history::{SessionTurn, TurnError, TurnStatus},
        inbox::{MAX_INJECTIONS_PER_TURN, SharedInbox},
        metric::{CallMetric, StopKind},
        trace::{CallTrace, TurnTrace},
        window::{message_tokens, messages_tokens, project_messages, prune_results},
    },
    system_prompt::SystemPromptManager,
};

use crate::llm::{
    ChatMessage, ChatRequest, ChatStreamEvent, ContentPart, Error as ModelError, MessageContent,
    StopReason, Tool as GenaiTool, ToolCall, ToolResponse, Usage,
};
use tracing::{error, info, warn};

use crate::channel::capabilities::ReplyMode;
use crate::tools::Tool;
use crate::tools::ToolContext;
use crate::tools::ToolRouter;
use crate::tools::message::MessageTool;

const WRAP_UP_INSTRUCTION: &str = "上下文接近上限，停止探索，给出最终结论。";

/// The default cap on one turn, so a stream that goes quiet cannot wedge a
/// session forever. The engine is built from a config that overrides it.
const DEFAULT_TURN_TIMEOUT: Duration = Duration::from_secs(600);

/// How long a model stream may stay silent before the step is abandoned. The
/// upstream sometimes accepts a request and then never sends another chunk;
/// waiting on that forever leaves the session unable to answer anything else.
const DEFAULT_STREAM_IDLE: Duration = Duration::from_secs(90);

/// How many extra requests one model call may make after a transient failure.
/// The engine is built from a config that overrides it.
const DEFAULT_MAX_RETRIES: usize = 3;

/// The delay before the first retry; every further retry doubles it.
const DEFAULT_RETRY_BACKOFF: Duration = Duration::from_millis(500);

/// A retry never waits longer than this, however many attempts stack up.
const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(10);

#[derive(Default)]
struct TurnMeta {
    stop_reason: Option<StopReason>,
    /// One entry per model call this turn (the tool loop makes several).
    call_metrics: Vec<CallMetric>,
    /// Whether the outbound `message` tool ran this turn.
    delivered: bool,
    /// The final assistant text, when the turn ended with any.
    final_text: Option<String>,
    /// Prompt/call snapshots for the webui trajectory (observability only).
    trace: Option<TurnTrace>,
}

/// Everything one turn operates on: the rendered prompt, the history it is
/// replayed against, the accumulating steps, and the tool/runtime handles.
struct TurnState<'a> {
    system: String,
    window: ModelWindow,
    policy: BudgetPolicy,
    history: &'a ChatRequest,
    /// The turn's hidden `runtime-context` carrier, inserted before the batch
    /// but kept out of `steps` so it is never persisted.
    carrier: Option<ChatMessage>,
    steps: ChatRequest,
    base_used: usize,
    declaration_tokens: usize,
    declarations: Vec<GenaiTool>,
    wrapped: bool,
    sink: &'a Arc<dyn OutputSink>,
    meta: TurnMeta,
    router: &'a ToolRouter,
    ctx: &'a ToolContext,
    /// Inputs that arrive while this turn is running. Claimed at step
    /// boundaries only, so a follow-up mid-turn is seen by the next call
    /// instead of waiting for the turn to end.
    inbox: Option<&'a SharedInbox>,
}

/// What one successful model stream captured before the caller turns it into a
/// step. A retry rebuilds this from scratch, so a failed attempt contributes
/// nothing to the transcript.
#[derive(Default)]
struct StreamedCall {
    reasoning: Option<String>,
    content: Option<MessageContent>,
    prompt_tokens: Option<usize>,
    usage: Option<CallMetric>,
    stop: Option<StopKind>,
}

/// A failed model call, remembering whether another request could plausibly
/// succeed.
struct CallFailure {
    retryable: bool,
    error: TurnError,
}

impl CallFailure {
    /// The request never opened a stream. A provider answer (a 5xx, a dropped
    /// connection) may still succeed later; a rejected request will not.
    fn request(error: ModelError) -> Self {
        Self {
            retryable: retryable_model_error(&error),
            error: TurnError::Request(format!("{error:#}")),
        }
    }

    /// The stream itself broke after it opened.
    fn stream(error: ModelError) -> Self {
        Self {
            retryable: retryable_model_error(&error),
            error: TurnError::Stream(format!("{error:#}")),
        }
    }

    /// A local timeout: an answer that never came is worth one more try.
    fn timeout(error: TurnError) -> Self {
        Self {
            retryable: true,
            error,
        }
    }
}

#[derive(Debug, Clone)]
pub enum TurnStartError {
    Render(String),
    OverBudget { fixed: usize, window: usize },
}

impl fmt::Display for TurnStartError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TurnStartError::Render(message) => write!(f, "system prompt render failed: {message}"),
            TurnStartError::OverBudget { fixed, window } => write!(
                f,
                "fixed prompt overhead ({fixed}) fills the context window ({window})"
            ),
        }
    }
}

impl std::error::Error for TurnStartError {}

pub struct AgentEngine {
    model: Arc<dyn ChatModel>,
    media: Arc<MediaStore>,
    tool_router: ToolRouter,
    max_iterations: usize,
    system_prompt_manager: SystemPromptManager,
    policy: BudgetPolicy,
    headroom: usize,
    idle_turns: usize,
    idle_after: Duration,
    turn_timeout: Duration,
    stream_idle: Duration,
    max_retries: usize,
    retry_backoff: Duration,
    spill: crate::spill::SpillSettings,
    /// The media ledger, when one is wired; tools use it to report transfer
    /// state for a `media://` handle that has not landed yet.
    database: Option<Arc<crate::database::Database>>,
    /// Whether the painter answers, when this process has one at all. A drawing
    /// tool that would fail is left out of the catalog instead (§draw).
    draw: Option<Arc<DrawHealth>>,
    /// The provider's file store, when it has one. A picture then travels as an
    /// upload id instead of its bytes, so one photo costs one upload rather
    /// than a base64 payload in every request that mentions it.
    files: Option<Arc<dyn crate::media::MediaUploader>>,
}

impl AgentEngine {
    pub fn new(
        model: Arc<dyn ChatModel>,
        media: Arc<MediaStore>,
        tool_router: ToolRouter,
        system_prompt_manager: SystemPromptManager,
        max_iterations: usize,
        budget: BudgetConfig,
    ) -> Self {
        AgentEngine {
            model,
            media,
            max_iterations,
            tool_router,
            system_prompt_manager,
            policy: budget.policy(),
            headroom: budget.headroom,
            idle_turns: budget.idle_turns,
            idle_after: budget.idle_after(),
            turn_timeout: DEFAULT_TURN_TIMEOUT,
            stream_idle: DEFAULT_STREAM_IDLE,
            max_retries: DEFAULT_MAX_RETRIES,
            retry_backoff: DEFAULT_RETRY_BACKOFF,
            spill: crate::spill::SpillSettings::default(),
            database: None,
            draw: None,
            files: None,
        }
    }

    /// Let tools read the media ledger (download progress, sent files).
    pub fn with_database(mut self, database: Arc<crate::database::Database>) -> Self {
        self.database = Some(database);
        self
    }

    /// Watch the drawing endpoint, so a turn does not offer a tool that cannot
    /// answer right now. Without this the drawing tools behave as if the
    /// endpoint were always up.
    pub fn with_draw(mut self, health: Arc<DrawHealth>) -> Self {
        self.draw = Some(health);
        self
    }

    /// Name pictures by the provider's own file id instead of sending their
    /// bytes, when the provider has a file store to name them in.
    pub fn with_media_uploader(mut self, files: Arc<dyn crate::media::MediaUploader>) -> Self {
        self.files = Some(files);
        self
    }

    /// How long one turn may run before it is abandoned. A stream that stops
    /// sending chunks never finishes, and the caller would wait forever: the
    /// turn has to end on its own.
    pub fn with_turn_timeout(mut self, timeout: Duration) -> Self {
        self.turn_timeout = timeout;
        self
    }

    /// How long a model stream may stay silent before that step is abandoned.
    pub fn with_stream_idle(mut self, idle: Duration) -> Self {
        self.stream_idle = idle;
        self
    }

    /// How many times one model call is retried after a transient access
    /// failure. Retries stay inside the turn, so its timeout still applies.
    pub fn with_retries(mut self, max_retries: usize) -> Self {
        self.max_retries = max_retries;
        self
    }

    /// The delay before the first retry; every further retry doubles it.
    pub fn with_retry_backoff(mut self, backoff: Duration) -> Self {
        self.retry_backoff = backoff;
        self
    }

    /// Where tool output is spilled; defaults to on, rooted at the session
    /// workspace.
    pub fn with_spill(mut self, spill: crate::spill::SpillSettings) -> Self {
        self.spill = spill;
        self
    }

    /// What the painter itself is doing. The catalog hides the draw tools when
    /// it is not `Up`; the model reads the same state through `service_status`
    /// instead of a prompt snapshot that would go stale between turns.
    fn draw_service(&self) -> DrawStatus {
        match &self.draw {
            None => DrawStatus::Off,
            Some(health) if health.is_up() => DrawStatus::Up,
            Some(_) => DrawStatus::Down,
        }
    }

    /// Whether the active model accepts image input (§11.5).
    pub fn vision(&self) -> bool {
        self.model.vision()
    }

    /// The resolved chat model; the soft-trigger judge borrows the same client.
    pub fn model(&self) -> Arc<dyn ChatModel> {
        self.model.clone()
    }

    pub fn init(&self) -> anyhow::Result<()> {
        info!("registered tools: {:?}", self.tool_router.names());
        Ok(())
    }

    pub async fn run_turn(
        &self,
        session: &Session,
        input: ChatMessage,
        carrier: Option<ChatMessage>,
        source_event_id: Option<EventId>,
        sink: &Arc<dyn OutputSink>,
        now: Timestamp,
    ) -> Result<SessionTurn, TurnStartError> {
        self.run_turn_with_inbox(session, input, carrier, source_event_id, sink, now, None)
            .await
    }

    /// Like [`AgentEngine::run_turn`], but with an inbox the turn never has to
    /// finish to hear you: each step claims whatever arrived meanwhile.
    #[allow(clippy::too_many_arguments)]
    pub async fn run_turn_with_inbox(
        &self,
        session: &Session,
        input: ChatMessage,
        carrier: Option<ChatMessage>,
        source_event_id: Option<EventId>,
        sink: &Arc<dyn OutputSink>,
        now: Timestamp,
        inbox: Option<&SharedInbox>,
    ) -> Result<SessionTurn, TurnStartError> {
        let draw = self.draw_service();
        let groups = visible_groups(session.groups(), draw);
        let mut router = self.tool_router.for_session(
            &groups,
            session.binding().capabilities.reply,
            session.binding().sender.clone(),
            session.speaker(),
            session.outbound(),
        );
        router.extend(session.extra_tools());

        let system = self
            .system_prompt_manager
            .render(
                session.get_template(),
                &router.get_tool_system_descriptions(),
                session.binding().capabilities.format,
            )
            .map_err(|e| TurnStartError::Render(format!("{e:#}")))?;

        let window = ModelWindow::new(
            self.model.context_window(),
            self.model.output_reserve() as usize,
            self.headroom,
        );

        let declarations = router.declarations();
        let system_tokens = estimate_tokens(&system);
        let declaration_tokens: usize = declarations
            .iter()
            .map(|tool| match serde_json::to_string(tool) {
                Ok(json) => estimate_tokens(&json),
                Err(error) => {
                    warn!(target: "budget", "serializing a tool declaration failed: {error:#}");
                    0
                }
            })
            .sum();
        let carrier_tokens = carrier.as_ref().map_or(0, |carrier| {
            estimate_tokens(&carrier.content.texts().join(""))
        });
        let fixed = system_tokens + declaration_tokens + carrier_tokens;

        if !overhead_fits(&window, fixed) {
            warn!(
                target: "budget",
                "fixed prompt overhead ({fixed}) leaves no room in the context window ({})",
                window.w
            );
            return Err(TurnStartError::OverBudget {
                fixed,
                window: window.w,
            });
        }

        let idle_ms = self.idle_after.as_millis() as i64;
        let idle = idle_ms > 0
            && session
                .last_event_at()
                .is_some_and(|prev| now.as_millis() - prev.as_millis() > idle_ms);
        let floor = history_floor(session.history().turns.len(), idle, self.idle_turns);
        session.set_last_event_at(Some(now));

        let anchor = if floor > 0 {
            None
        } else {
            session.anchor().map(|anchor| UsageAnchor {
                prompt_tokens: anchor.prompt_tokens + message_tokens(&input) as u64,
            })
        };
        let turn_tokens = session.turn_tokens();
        let history_messages = project_messages(
            &session.history().turns[floor..],
            &turn_tokens[floor..],
            &window,
            &self.policy,
            fixed,
            anchor.as_ref(),
        );

        let history = ChatRequest::from_messages(history_messages);
        let base_used = fixed + messages_tokens(&history.messages);
        let workspace = session.workspace();
        let ctx = ToolContext {
            spill: Arc::new(crate::spill::SpillStore::new(
                workspace.cwd().join(".weftic").join("spill"),
                &self.spill,
            )),
            workspace,
            media: self.media.clone(),
            db: self.database.clone(),
            session_key: session.key().clone(),
            attachments: Arc::new(std::sync::Mutex::new(Vec::new())),
            vision: self.vision(),
            scope: session.scope(),
            groups,
        };

        let mut state = TurnState {
            system,
            window,
            policy: self.policy,
            history: &history,
            carrier,
            steps: ChatRequest::default().append_message(input),
            base_used,
            declaration_tokens,
            declarations,
            wrapped: false,
            sink,
            meta: TurnMeta::default(),
            router: &router,
            ctx: &ctx,
            inbox,
        };

        let error = match tokio::time::timeout(self.turn_timeout, self.drive(&mut state)).await {
            Ok(result) => result.err(),
            Err(_) => Some(TurnError::Request(format!(
                "the turn made no progress for {}s and was abandoned; the model probably stopped sending chunks",
                self.turn_timeout.as_secs()
            ))),
        };

        // A turn that failed never answered the messages it claimed, so they go
        // back into the queue. A turn that succeeded keeps them held until its
        // caller has written the transcript, then commits them.
        if error.is_some()
            && let Some(inbox) = inbox
            && let Err(settle) = inbox.restore().await
        {
            warn!(
                target: "inbox",
                "putting back the messages {} claimed failed: {settle:#}",
                inbox.session_key()
            );
        }

        let status = match error {
            Some(source) => TurnStatus::Failed(source),
            None => TurnStatus::Complete,
        };

        if let TurnStatus::Failed(error) = &status {
            warn!(
                target: "engine",
                "turn for `{}` failed: {error}",
                session.key().as_str()
            );
        }

        if matches!(status, TurnStatus::Complete) {
            deliver_fallback(session, &state.meta).await;
        }

        // The sink is turn-scoped: one stop reason, one rolled-up usage, one
        // finish, however many calls the tool loop made.
        state.sink.on_stop_reason(&state.meta.stop_reason);
        state.sink.on_usage(&total_usage(&state.meta.call_metrics));
        state.sink.finish();

        if let Some(last) = state.meta.call_metrics.last() {
            session.set_anchor(Some(UsageAnchor {
                prompt_tokens: last.prompt_tokens,
            }));
        }

        Ok(SessionTurn::new(
            &state.steps,
            source_event_id,
            status,
            std::mem::take(&mut state.meta.call_metrics),
        )
        .with_trace(state.meta.trace.take()))
    }

    async fn drive(&self, state: &mut TurnState<'_>) -> Result<(), TurnError> {
        let base = ChatRequest::from_system(state.system.clone());

        let mut steps_tokens = messages_tokens(&state.steps.messages);
        let mut measured: Option<usize> = None;
        let mut steps_at_call = 0usize;
        let mut iteration: usize = 0;
        let mut extra: usize = 0;

        loop {
            iteration += 1;
            let limit = self.max_iterations + extra;
            if iteration > limit {
                return Err(TurnError::MaxIterations {
                    limit: self.max_iterations,
                });
            }

            // Whatever arrived while the previous step was in flight (a human
            // follow-up, a finished job, a timer) joins the transcript here, so
            // the model sees it at this step instead of after the whole turn.
            if let Some(inbox) = state.inbox {
                let claimed = match inbox.claim().await {
                    Ok(claimed) => claimed,
                    Err(error) => {
                        warn!(target: "inbox", "claiming messages failed: {error:#}");
                        Vec::new()
                    }
                };
                if !claimed.is_empty() {
                    let mut steps = std::mem::take(&mut state.steps);
                    for message in &claimed {
                        steps_tokens += message_tokens(message);
                        steps = steps.append_message(message.clone());
                    }
                    state.steps = steps;
                }
            }

            let mut used = used_tokens(state.base_used, measured, steps_at_call, steps_tokens);

            let components = [Component {
                kind: ComponentKind::Steps,
                tokens: steps_tokens,
                cost: CostClass::Prune,
            }];
            let mut prune_plan = plan(&components, &state.window, &state.policy, used);

            if let Some((head, tail)) =
                prune_plan
                    .actions
                    .iter()
                    .find_map(|(_, action)| match action {
                        Action::Prune { head, tail } => Some((*head, *tail)),
                        _ => None,
                    })
            {
                let end = state.steps.messages.len().saturating_sub(1);
                prune_results(&mut state.steps.messages[..end], head, tail);
                steps_tokens = messages_tokens(&state.steps.messages);
                used = used_tokens(state.base_used, measured, steps_at_call, steps_tokens);
                prune_plan = plan(&components, &state.window, &state.policy, used);
            }

            let fuse = iteration == limit;
            let fail = prune_plan
                .actions
                .iter()
                .any(|(_, action)| matches!(action, Action::Fail));
            let wrapping = state.wrapped || prune_plan.fill_ratio >= STOP_RATIO || fuse;

            if fail {
                let without_tools = used.saturating_sub(state.declaration_tokens);
                if without_tools >= state.window.w {
                    return Err(TurnError::ContextExhausted {
                        used: without_tools,
                        limit: state.window.w,
                    });
                }
            }

            if wrapping && !state.wrapped {
                let current = std::mem::take(&mut state.steps);
                state.steps = current.append_message(ChatMessage::user(WRAP_UP_INSTRUCTION));
                steps_tokens += estimate_tokens(WRAP_UP_INSTRUCTION);
                state.wrapped = true;
            }

            let mut chat_req = base.clone();
            if !wrapping {
                chat_req = chat_req.with_tools(state.declarations.clone());
            }
            chat_req = chat_req.append_messages(state.history.messages.clone());

            // The carrier rides after history and before the batch; it never enters
            // `steps`, so `SessionTurn::new` can never persist it.
            if let Some(carrier) = &state.carrier {
                chat_req = chat_req.append_message(carrier.clone());
            }
            chat_req = chat_req.append_messages(state.steps.messages.clone());

            steps_at_call = steps_tokens;

            let call_started_at = Timestamp::now().as_millis();
            let call_timer = Instant::now();
            if state.meta.trace.is_none() {
                state.meta.trace = Some(TurnTrace {
                    system: state.system.clone(),
                    carrier: state
                        .carrier
                        .as_ref()
                        .map(|carrier| carrier.content.texts().join("\n"))
                        .unwrap_or_default(),
                    tools: state
                        .declarations
                        .iter()
                        .filter_map(|tool| serde_json::to_value(tool).ok())
                        .collect(),
                    assembled: chat_req.messages.clone(),
                    calls: Vec::new(),
                });
            }
            let request_snapshot = chat_req.clone();
            let wire = self.wire_request(&request_snapshot).await;

            tracing::trace!(
                target: "engine",
                "chat request (iteration {iteration}):\n{}",
                serde_json::to_string_pretty(&chat_req).unwrap_or_default()
            );

            let call = self.model_call(state, &wire, iteration).await?;

            let mut captured_reasoning = call.reasoning;
            let mut assistant_content = call.content;
            let prompt_tokens = call.prompt_tokens;
            let mut call_usage = call.usage;
            let call_stop = call.stop;

            measured = prompt_tokens;

            let tool_calls: Vec<ToolCall> = assistant_content
                .as_ref()
                .map(|c| c.tool_calls().into_iter().cloned().collect())
                .unwrap_or_default();

            let has_text = assistant_content
                .as_ref()
                .is_some_and(|c| !c.texts().is_empty());

            let final_text = assistant_content
                .as_ref()
                .map(|content| content.texts().join("\n"));

            let mut assistant_msg = match assistant_content.take() {
                Some(content) => ChatMessage::assistant(content),
                None => ChatMessage::assistant(MessageContent::from_parts(vec![])),
            };

            assistant_msg = assistant_msg.with_reasoning_content(captured_reasoning.take());

            if !tool_calls.is_empty() && !wrapping {
                if tool_calls
                    .iter()
                    .any(|call| call.fn_name == MessageTool::NAME)
                {
                    state.meta.delivered = true;
                }

                let mut tool_responses = state.router.dispatch_all(state.ctx, &tool_calls).await;
                let cap = tool_result_cap(&state.window, &state.policy);
                for response in &mut tool_responses {
                    if let Some(capped) = cap_tool_result(&response.content, cap) {
                        response.content = capped;
                    }
                }
                state.sink.on_tool_calls(&tool_calls, &tool_responses);

                record_call(
                    &mut state.meta.trace,
                    iteration as u32,
                    self.model.model_id(),
                    call_started_at,
                    call_timer.elapsed().as_millis() as u64,
                    call_stop,
                    call_usage.take(),
                    &request_snapshot,
                    &assistant_msg,
                );

                let delta = message_tokens(&assistant_msg)
                    + tool_responses
                        .iter()
                        .map(|response| estimate_tokens(&response.content))
                        .sum::<usize>();

                // A tool that wants the model to see pixels put them on its
                // result. A transport that cannot carry them there gets them
                // as their own user message right after the results instead.
                let mut attachments = state.ctx.take_attachments();
                attachments.extend(route_attachments(
                    self.model.tool_images(),
                    &mut tool_responses,
                ));

                let current = std::mem::take(&mut state.steps);
                let mut steps = current
                    .append_message(assistant_msg)
                    .append_messages(tool_responses);
                if let Some(message) = attachment_message(attachments) {
                    steps = steps.append_message(message);
                }
                state.steps = steps;
                steps_tokens += delta;

                continue;
            }

            if wrapping {
                assistant_msg = ChatMessage::assistant(MessageContent::from_text(
                    final_text.clone().unwrap_or_default(),
                ));
            }

            record_call(
                &mut state.meta.trace,
                iteration as u32,
                self.model.model_id(),
                call_started_at,
                call_timer.elapsed().as_millis() as u64,
                call_stop,
                call_usage.take(),
                &request_snapshot,
                &assistant_msg,
            );

            if !has_text {
                return Err(empty_turn_error(state.meta.stop_reason.as_ref()));
            }

            let current = std::mem::take(&mut state.steps);
            state.steps = current.append_message(assistant_msg);

            state.meta.final_text = final_text;

            // New input landed while this step was in flight: the turn is not
            // done answering yet, so keep it alive for one more step. The
            // budget keeps a chatty thread from pinning the turn forever.
            let more = match state.inbox {
                Some(inbox) => inbox.has_pending_step().await && extra < MAX_INJECTIONS_PER_TURN,
                None => false,
            };
            if more {
                extra += 1;
                continue;
            }

            return Ok(());
        }
    }

    /// One model call with retries. A transient failure (a dropped connection,
    /// a 5xx, a stream that dies mid-answer) is worth another request; a
    /// rejected request (4xx, auth, malformed) is not. Retries happen inside
    /// the turn, so its timeout still bounds them. A retry may repeat part of
    /// an answer in the live preview, but only the successful attempt becomes
    /// the step.
    /// The request as the wire sees it: `media://` handles replaced by the
    /// bytes they name, within the request's media budget. History and the
    /// trace keep the handles, so a picture costs its handle per turn instead
    /// of its bytes in every step of every turn.
    async fn wire_request(&self, request: &ChatRequest) -> ChatRequest {
        let mut wire = request.clone();
        let inlined = crate::media::materialize_media(
            &mut wire.messages,
            &self.media,
            crate::media::MediaBudget::default(),
            self.files.as_deref(),
        )
        .await;
        if inlined > 0 {
            tracing::trace!(
                target: "engine",
                inlined,
                "resolved media handles for this request"
            );
        }
        wire
    }

    async fn model_call(
        &self,
        state: &mut TurnState<'_>,
        request: &ChatRequest,
        iteration: usize,
    ) -> Result<StreamedCall, TurnError> {
        let mut attempt: usize = 0;

        loop {
            match self
                .model_call_once(state, request.clone(), iteration)
                .await
            {
                Ok(call) => return Ok(call),
                Err(failure) => {
                    if !failure.retryable || attempt >= self.max_retries {
                        return Err(failure.error);
                    }

                    let delay = self.retry_delay(attempt);
                    attempt += 1;
                    warn!(
                        target: "engine",
                        attempt,
                        max_retries = self.max_retries,
                        delay_ms = delay.as_millis() as u64,
                        error = %failure.error,
                        "retrying the model request after a transient failure"
                    );
                    tokio::time::sleep(delay).await;
                }
            }
        }
    }

    /// One request: open the stream, then read it to its end.
    async fn model_call_once(
        &self,
        state: &mut TurnState<'_>,
        request: ChatRequest,
        iteration: usize,
    ) -> Result<StreamedCall, CallFailure> {
        let mut stream =
            match tokio::time::timeout(self.stream_idle, self.model.stream_chat(request)).await {
                Ok(Ok(stream)) => stream,
                Ok(Err(error)) => return Err(CallFailure::request(error)),
                Err(_) => {
                    return Err(CallFailure::timeout(TurnError::Stream(format!(
                        "the model did not open a stream within {}s",
                        self.stream_idle.as_secs()
                    ))));
                }
            };

        let mut call = StreamedCall::default();

        loop {
            let Some(result) = next_chunk(&mut stream, self.stream_idle)
                .await
                .map_err(CallFailure::timeout)?
            else {
                break;
            };

            match result {
                Ok(ChatStreamEvent::Chunk(chunk)) => state.sink.on_content(&chunk.content),
                Ok(ChatStreamEvent::ReasoningChunk(chunk)) => {
                    state.sink.on_reasoning(&chunk.content);
                }
                // A tool may preview its call while the arguments are still
                // streaming (Telegram writes them into a chat draft). The
                // tool owns that delivery: the sink stays pure observation.
                Ok(ChatStreamEvent::ToolCallArgsChunk(chunk)) => {
                    state
                        .router
                        .on_args_delta(chunk.index, &chunk.name, &chunk.delta)
                        .await;
                }
                Ok(ChatStreamEvent::End(end)) => {
                    let content = end.merged_content();
                    call.content = (!content.is_empty()).then_some(content);
                    call.reasoning = end.captured_reasoning_content.clone();
                    state.meta.stop_reason = end.captured_stop_reason;
                    call.prompt_tokens = end
                        .captured_usage
                        .as_ref()
                        .and_then(|usage| usage.prompt_tokens)
                        .map(|tokens| tokens as usize);

                    // One row per call. The sink is told once, at turn end.
                    if let Some(usage) = &end.captured_usage {
                        let stop_reason = stop_kind(state.meta.stop_reason.as_ref());
                        let cached_tokens = usage
                            .prompt_tokens_details
                            .as_ref()
                            .and_then(|details| details.cached_tokens)
                            .unwrap_or(0);
                        let reasoning_tokens = usage
                            .completion_tokens_details
                            .as_ref()
                            .and_then(|details| details.reasoning_tokens)
                            .unwrap_or(0);

                        let metric = CallMetric {
                            call_idx: iteration as u32,
                            prompt_tokens: usage.prompt_tokens.unwrap_or(0) as u64,
                            completion_tokens: usage.completion_tokens.unwrap_or(0) as u64,
                            cached_tokens: cached_tokens as u64,
                            reasoning_tokens: reasoning_tokens as u64,
                            model: self.model.model_id().to_string(),
                            stop_reason,
                        };
                        call.stop = Some(stop_reason);
                        call.usage = Some(metric.clone());
                        state.meta.call_metrics.push(metric);
                    }

                    // The end of the stream ends this attempt: a stream that
                    // errors afterwards has already delivered its answer, and
                    // retrying would count its tokens twice.
                    break;
                }
                Ok(_) => {}
                Err(error) => return Err(CallFailure::stream(error)),
            }
        }

        Ok(call)
    }

    /// The delay before retry number `attempt + 1`: doubling from the base,
    /// capped so a long outage never stalls a turn for long.
    fn retry_delay(&self, attempt: usize) -> Duration {
        let factor = 1u32 << attempt.min(31);
        self.retry_backoff
            .saturating_mul(factor)
            .min(MAX_RETRY_BACKOFF)
    }
}

#[allow(clippy::too_many_arguments)]
fn record_call(
    trace: &mut Option<TurnTrace>,
    call_idx: u32,
    model: &str,
    started_at: i64,
    duration_ms: u64,
    stop: Option<StopKind>,
    usage: Option<CallMetric>,
    request: &ChatRequest,
    response: &ChatMessage,
) {
    let Some(trace) = trace.as_mut() else {
        return;
    };

    let stop_reason = stop.unwrap_or(StopKind::Unknown);
    let usage = usage.unwrap_or(CallMetric {
        call_idx,
        prompt_tokens: 0,
        completion_tokens: 0,
        cached_tokens: 0,
        reasoning_tokens: 0,
        model: model.to_owned(),
        stop_reason,
    });

    trace.calls.push(CallTrace {
        call_idx,
        model: model.to_owned(),
        started_at,
        duration_ms,
        stop_reason: stop_reason.as_str().to_owned(),
        usage,
        request: request.clone(),
        response: response.clone(),
    });
}

/// Await the next chunk of a model stream, giving up once the peer has been
/// quiet for `idle`. A stream that stops mid-answer otherwise waits forever.
async fn next_chunk<S, T>(stream: &mut S, idle: Duration) -> Result<Option<T>, TurnError>
where
    S: futures::Stream<Item = T> + Unpin,
{
    match tokio::time::timeout(idle, stream.next()).await {
        Ok(item) => Ok(item),
        Err(_) => Err(TurnError::Stream(format!(
            "the model sent nothing for {}s; the stream was dropped",
            idle.as_secs()
        ))),
    }
}

/// Whether another request could plausibly succeed. Transport failures (no
/// connection, TLS, a stream cut mid-answer), provider 5xx/429 answers, and
/// empty or malformed responses are worth retrying; a definitive 4xx or a
/// configuration problem is not.
fn retryable_model_error(error: &ModelError) -> bool {
    error.is_retryable()
}

fn history_floor(turns: usize, idle: bool, keep: usize) -> usize {
    if idle { turns.saturating_sub(keep) } else { 0 }
}

fn used_tokens(base: usize, measured: Option<usize>, steps_at_call: usize, steps: usize) -> usize {
    match measured {
        Some(prompt) if prompt >= base => match steps.cmp(&steps_at_call) {
            std::cmp::Ordering::Greater => prompt.saturating_add(steps - steps_at_call),
            std::cmp::Ordering::Less => prompt.saturating_sub(steps_at_call - steps),
            std::cmp::Ordering::Equal => prompt,
        },
        _ => base.saturating_add(steps),
    }
}

/// Roll the turn's per-call metrics into one `Usage` for the sink.
fn total_usage(calls: &[CallMetric]) -> Usage {
    let prompt: u64 = calls.iter().map(|call| call.prompt_tokens).sum();
    let completion: u64 = calls.iter().map(|call| call.completion_tokens).sum();

    Usage {
        prompt_tokens: Some(saturate_i32(prompt)),
        completion_tokens: Some(saturate_i32(completion)),
        total_tokens: Some(saturate_i32(prompt.saturating_add(completion))),
        ..Default::default()
    }
}

/// Take tool attachments off the results when the transport cannot carry
/// them there, so one user message can hold them instead. A transport that
/// keeps them in place returns nothing: the pixels travel inside the tool
/// result and no synthetic message is appended.
fn route_attachments(tool_images: bool, responses: &mut [ToolResponse]) -> Vec<ContentPart> {
    if tool_images {
        return Vec::new();
    }

    let mut attachments = Vec::new();
    for response in responses.iter_mut() {
        attachments.append(&mut response.attachments);
    }
    attachments
}

/// The note that introduces a queued attachment, so the model knows where the
/// pixels came from instead of finding a stray user message with an image.
/// Only transports without tool-result images get this message at all.
const ATTACHMENT_NOTE: &str = "Attachment read_media attached to this turn:";

/// One user message carrying the binaries a tool queued during this step.
/// `None` when nothing was queued, so an ordinary step appends nothing.
fn attachment_message(mut parts: Vec<ContentPart>) -> Option<ChatMessage> {
    if parts.is_empty() {
        return None;
    }

    parts.insert(0, ContentPart::Text(ATTACHMENT_NOTE.to_string()));

    Some(ChatMessage::user(MessageContent::from_parts(parts)))
}

fn saturate_i32(value: u64) -> i32 {
    value.min(i32::MAX as u64) as i32
}

/// A call that produced neither text nor tool calls did not answer. Naming the
/// reason (filtered, cut off) keeps it a failure instead of recording an empty
/// successful turn that a caller would take for "it said nothing".
fn empty_turn_error(stop: Option<&StopReason>) -> TurnError {
    match stop {
        Some(StopReason::ContentFilter(reason)) => TurnError::Other(format!(
            "the answer was filtered by the provider ({reason})"
        )),
        Some(StopReason::MaxTokens(reason)) => {
            TurnError::Other(format!("the answer was cut off before any text ({reason})"))
        }
        _ => TurnError::EmptyResponse,
    }
}

fn stop_kind(reason: Option<&StopReason>) -> StopKind {
    match reason {
        Some(StopReason::Completed(_)) => StopKind::Completed,
        Some(StopReason::MaxTokens(_)) => StopKind::MaxTokens,
        Some(StopReason::ToolCall(_)) => StopKind::ToolCall,
        Some(StopReason::ContentFilter(_)) => StopKind::ContentFilter,
        Some(StopReason::StopSequence(_)) => StopKind::StopSequence,
        Some(StopReason::Other(_)) => StopKind::Other,
        None => StopKind::Unknown,
    }
}

async fn deliver_fallback(session: &Session, meta: &TurnMeta) {
    if meta.delivered || session.binding().capabilities.reply != ReplyMode::MessageTool {
        return;
    }

    let Some(sender) = &session.binding().sender else {
        return;
    };

    let Some(text) = meta.final_text.as_deref() else {
        return;
    };

    if text.trim().is_empty() {
        return;
    }

    // No anchor: the fallback does not know which event this turn answered.
    match sender.send_message(text, None).await {
        Ok(sent) => info!(target: "outbound", "fallback delivered message {}", sent.id),
        Err(error) => error!(target: "outbound", "fallback delivery failed: {error:#}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn render_error_renders_its_message() {
        let error = TurnStartError::Render("template `webui` not found".to_string());
        assert_eq!(
            error.to_string(),
            "system prompt render failed: template `webui` not found"
        );
    }

    #[test]
    fn over_budget_renders_its_numbers() {
        let error = TurnStartError::OverBudget {
            fixed: 900,
            window: 800,
        };
        assert_eq!(
            error.to_string(),
            "fixed prompt overhead (900) fills the context window (800)"
        );
    }

    #[test]
    fn queued_attachments_become_one_user_message_after_the_note() {
        let image = ContentPart::from_binary_base64("image/jpeg", "ZmFrZQ==", None);

        let message = attachment_message(vec![image]).expect("a user message");

        assert_eq!(message.role, crate::llm::ChatRole::User);
        let parts = message.content.parts();
        assert_eq!(parts.len(), 2, "note plus one binary: {parts:?}");
        assert_eq!(parts[0].as_text(), Some(ATTACHMENT_NOTE));
        assert!(
            matches!(parts[1], ContentPart::Binary(_)),
            "expected a binary part: {parts:?}"
        );
    }

    #[test]
    fn a_step_without_attachments_appends_no_message() {
        assert!(attachment_message(Vec::new()).is_none());
    }

    #[test]
    fn a_transport_that_carries_tool_images_keeps_them_on_the_result() {
        let image = ContentPart::from_binary_base64("image/jpeg", "ZmFrZQ==", None);
        let call = ToolCall {
            call_id: "c1".to_string(),
            fn_name: "read_media".to_string(),
            fn_arguments: serde_json::json!({}),
            thought_signatures: None,
        };
        let mut responses =
            vec![ToolResponse::from_tool_call(&call, "attached").with_attachments(vec![image])];

        let moved = route_attachments(true, &mut responses);

        assert!(moved.is_empty(), "nothing may leave the tool result");
        assert_eq!(responses[0].attachments.len(), 1, "the image stays put");
    }

    #[test]
    fn a_text_only_transport_moves_tool_images_to_the_user_message() {
        let image = ContentPart::from_binary_base64("image/jpeg", "ZmFrZQ==", None);
        let call = ToolCall {
            call_id: "c1".to_string(),
            fn_name: "read_media".to_string(),
            fn_arguments: serde_json::json!({}),
            thought_signatures: None,
        };
        let mut responses =
            vec![ToolResponse::from_tool_call(&call, "attached").with_attachments(vec![image])];

        let moved = route_attachments(false, &mut responses);

        assert_eq!(moved.len(), 1, "the image leaves the tool result");
        assert!(
            responses[0].attachments.is_empty(),
            "the result is text only"
        );
    }

    #[test]
    fn a_fresh_session_keeps_the_whole_history() {
        assert_eq!(history_floor(10, false, 4), 0);
    }

    #[test]
    fn an_idle_session_keeps_only_the_last_k_turns() {
        assert_eq!(history_floor(10, true, 4), 6);
        assert_eq!(history_floor(3, true, 4), 0);
    }

    #[test]
    fn an_estimate_is_used_until_the_first_call_reports_usage() {
        assert_eq!(used_tokens(1_000, None, 0, 200), 1_200);
    }

    #[test]
    fn a_measured_prompt_plus_the_appended_delta_is_used() {
        assert_eq!(used_tokens(1_000, Some(50_000), 200, 500), 50_300);
    }

    #[test]
    fn pruning_below_the_last_call_shrinks_the_measured_size() {
        assert_eq!(used_tokens(1_000, Some(50_000), 500, 200), 49_700);
    }

    #[test]
    fn an_implausibly_small_measurement_falls_back_to_the_estimate() {
        assert_eq!(used_tokens(1_000, Some(1), 0, 200), 1_200);
    }

    #[test]
    fn stop_reasons_map_to_stable_kinds() {
        assert_eq!(
            stop_kind(Some(&StopReason::Completed("stop".to_string()))).as_str(),
            "completed"
        );
        assert_eq!(
            stop_kind(Some(&StopReason::MaxTokens("length".to_string()))).as_str(),
            "max_tokens"
        );
        assert_eq!(
            stop_kind(Some(&StopReason::ToolCall("tool_use".to_string()))).as_str(),
            "tool_call"
        );
        assert_eq!(
            stop_kind(Some(&StopReason::ContentFilter("blocked".to_string()))).as_str(),
            "content_filter"
        );
        assert_eq!(
            stop_kind(Some(&StopReason::StopSequence("END".to_string()))).as_str(),
            "stop_sequence"
        );
        assert_eq!(
            stop_kind(Some(&StopReason::Other("cancelled".to_string()))).as_str(),
            "other"
        );
        assert_eq!(stop_kind(None).as_str(), "unknown");
    }

    #[test]
    fn a_filtered_answer_without_text_is_a_failure() {
        assert_eq!(
            empty_turn_error(Some(&StopReason::ContentFilter("blocked".to_string()))).to_string(),
            "the answer was filtered by the provider (blocked)"
        );
    }

    #[test]
    fn a_truncated_answer_without_text_is_a_failure() {
        assert_eq!(
            empty_turn_error(Some(&StopReason::MaxTokens("max_tokens".to_string()))).to_string(),
            "the answer was cut off before any text (max_tokens)"
        );
    }

    #[test]
    fn an_empty_answer_with_no_reason_is_a_failure() {
        assert_eq!(
            empty_turn_error(None).to_string(),
            "empty assistant response (no text, no tool calls)"
        );
    }
}
