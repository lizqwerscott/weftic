//! Session-only action tools for the Ticket Router.
//!
//! A Router turn is a tool-calling session. These tools do not write the
//! database: they stage one `RouterDecision` at a time and mark its events /
//! reports covered. `finish_batch` is the only way to end the turn, and it
//! refuses to finish while anything is uncovered. The staged decisions are
//! then handed to the normal `apply_decisions` path, so audit, idempotency and
//! per-decision transactions stay in one place.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use anyhow::{Result, bail};
use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::permissions::ToolGroup;
use crate::ticket::{
    MandateIntent, RouterBatch, RouterDecision, ThreadChoice, decision::RouterAction,
};
use crate::tools::{BoxedFuture, DynTool, Tool, ToolContext};

/// Decisions staged by the current Router turn, plus the batch ids they cover.
#[derive(Debug)]
pub struct RouterDraft {
    batch: RouterBatch,
    batch_events: BTreeSet<String>,
    batch_reports: BTreeSet<String>,
    inner: Mutex<DraftInner>,
}

#[derive(Debug, Default)]
struct DraftInner {
    decisions: Vec<RouterDecision>,
    covered_events: BTreeSet<String>,
    covered_reports: BTreeSet<String>,
    finished: bool,
}

impl RouterDraft {
    pub fn new(batch: RouterBatch) -> Self {
        Self {
            batch_events: batch.event_ids().into_iter().collect(),
            batch_reports: batch.report_ids().into_iter().collect(),
            batch,
            inner: Mutex::new(DraftInner::default()),
        }
    }

    pub fn batch(&self) -> &RouterBatch {
        &self.batch
    }

    /// Stage one decision, checking batch membership and coverage first.
    pub fn stage(&self, decision: RouterDecision) -> Result<usize> {
        decision.validate()?;
        let mut inner = self
            .inner
            .lock()
            .map_err(|_| anyhow::anyhow!("router draft lock poisoned"))?;
        if inner.finished {
            bail!("the batch is already finished");
        }
        for id in &decision.event_ids {
            if !self.batch_events.contains(id) {
                bail!("event {id} is not in this batch");
            }
            if inner.covered_events.contains(id) {
                bail!("event {id} is already covered");
            }
        }
        for id in &decision.report_ids {
            if !self.batch_reports.contains(id) {
                bail!("report {id} is not in this batch");
            }
            if inner.covered_reports.contains(id) {
                bail!("report {id} is already covered");
            }
        }
        inner
            .covered_events
            .extend(decision.event_ids.iter().cloned());
        inner
            .covered_reports
            .extend(decision.report_ids.iter().cloned());
        inner.decisions.push(decision);
        Ok(inner.decisions.len())
    }

    /// Finish the batch. Every event and report must be covered exactly once.
    pub fn finish(&self) -> Result<usize> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|_| anyhow::anyhow!("router draft lock poisoned"))?;
        if inner.finished {
            return Ok(inner.decisions.len());
        }
        let missing_events: Vec<&String> = self
            .batch_events
            .difference(&inner.covered_events)
            .collect();
        let missing_reports: Vec<&String> = self
            .batch_reports
            .difference(&inner.covered_reports)
            .collect();
        if !missing_events.is_empty() || !missing_reports.is_empty() {
            let events = missing_events
                .iter()
                .map(|id| id.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            let reports = missing_reports
                .iter()
                .map(|id| id.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            bail!("batch is not covered: missing events [{events}], missing reports [{reports}]");
        }
        inner.finished = true;
        Ok(inner.decisions.len())
    }

    /// The JSON contract consumed by `DecisionSet::parse`.
    pub fn finished_json(&self) -> Result<String> {
        let inner = self
            .inner
            .lock()
            .map_err(|_| anyhow::anyhow!("router draft lock poisoned"))?;
        if !inner.finished {
            bail!("finish_batch was not called");
        }
        let decisions: Vec<Value> = inner.decisions.iter().map(decision_json).collect();
        Ok(json!({"decisions": decisions}).to_string())
    }
}

fn decision_json(decision: &RouterDecision) -> Value {
    let mut object = Map::new();
    object.insert("action".into(), json!(decision.action.as_str()));
    if !decision.event_ids.is_empty() {
        object.insert("event_ids".into(), json!(decision.event_ids));
    }
    if !decision.report_ids.is_empty() {
        object.insert("report_ids".into(), json!(decision.report_ids));
    }
    if let Some(ticket_id) = &decision.ticket_id {
        object.insert("ticket_id".into(), json!(ticket_id));
    }
    if let Some(thread) = &decision.thread {
        let thread = match thread {
            ThreadChoice::New { root_trigger_id } => match root_trigger_id {
                Some(root) => json!({"mode": "new", "root_trigger_id": root}),
                None => json!({"mode": "new"}),
            },
            ThreadChoice::Existing(thread_id) => {
                json!({"mode": "existing", "thread_id": thread_id})
            }
        };
        object.insert("thread".into(), thread);
    }
    if let Some(target_id) = &decision.target_id {
        object.insert("target_id".into(), json!(target_id));
    }
    if let Some(text) = &decision.text {
        object.insert("text".into(), json!(text));
    }
    if let Some(acknowledgement) = &decision.acknowledgement {
        object.insert("acknowledgement".into(), json!(acknowledgement));
    }
    if let Some(mandate) = &decision.mandate {
        object.insert("mandate".into(), json!({"reason": mandate.reason}));
    }
    if let Some(reason) = &decision.reason {
        object.insert("reason".into(), json!(reason));
    }
    Value::Object(object)
}

/// Build the per-turn action tools. All share the same draft.
pub fn action_tools(draft: Arc<RouterDraft>) -> Vec<Arc<dyn DynTool>> {
    vec![
        Arc::new(MessageAction {
            draft: draft.clone(),
        }),
        Arc::new(AttachAction {
            draft: draft.clone(),
        }),
        Arc::new(DispatchAction {
            draft: draft.clone(),
        }),
        Arc::new(IgnoreAction {
            draft: draft.clone(),
        }),
        Arc::new(ReplyTicketAction {
            draft: draft.clone(),
        }),
        Arc::new(FinishAction { draft }),
    ]
}

fn check_scope(draft: &RouterDraft, ctx: &ToolContext) -> Result<()> {
    if ctx.scope != draft.batch.scope {
        bail!(
            "this batch belongs to scope {}, not {}",
            draft.batch.scope,
            ctx.scope
        );
    }
    Ok(())
}

fn staged(draft: &RouterDraft, decision: RouterDecision) -> Result<String> {
    let count = draft.stage(decision)?;
    Ok(json!({"ok": true, "decisions": count}).to_string())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ThreadArgs {
    mode: String,
    #[serde(default)]
    thread_id: Option<String>,
    #[serde(default)]
    root_trigger_id: Option<String>,
}

impl ThreadArgs {
    fn into_choice(self) -> Result<ThreadChoice> {
        match self.mode.as_str() {
            "new" => {
                if self.thread_id.is_some() {
                    bail!("thread cannot carry thread_id when mode is new");
                }
                Ok(ThreadChoice::New {
                    root_trigger_id: self.root_trigger_id,
                })
            }
            "existing" => {
                if self.root_trigger_id.is_some() {
                    bail!("thread cannot carry root_trigger_id when mode is existing");
                }
                let thread_id = self
                    .thread_id
                    .filter(|id| !id.trim().is_empty())
                    .ok_or_else(|| anyhow::anyhow!("thread mode existing needs thread_id"))?;
                Ok(ThreadChoice::Existing(thread_id))
            }
            other => bail!("thread.mode must be new or existing, not {other}"),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MandateArgs {
    #[serde(default)]
    reason: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MessageArgs {
    #[serde(default)]
    event_ids: Vec<String>,
    #[serde(default)]
    report_ids: Vec<String>,
    #[serde(default)]
    target_id: Option<String>,
    text: String,
    #[serde(default)]
    reason: Option<String>,
}

struct MessageAction {
    draft: Arc<RouterDraft>,
}

impl Tool for MessageAction {
    type Args = MessageArgs;
    const NAME: &'static str = "message";
    const GROUP: ToolGroup = ToolGroup::Router;

    fn description(&self) -> &str {
        "Send one reply to events or reports in this batch. Use event_ids or report_ids, never both."
    }

    fn system_description(&self) -> &str {
        "message replies to this batch; it does not create a Ticket. text is the final user-visible reply."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "event_ids": {"type": "array", "items": {"type": "string"}},
                "report_ids": {"type": "array", "items": {"type": "string"}},
                "target_id": {"type": "string"},
                "text": {"type": "string"},
                "reason": {"type": "string"}
            },
            "required": ["text"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            check_scope(&self.draft, &ctx)?;
            staged(
                &self.draft,
                RouterDecision {
                    action: RouterAction::Message,
                    thread: None,
                    ticket_id: None,
                    event_ids: args.event_ids,
                    report_ids: args.report_ids,
                    target_id: args.target_id,
                    text: Some(args.text),
                    acknowledgement: None,
                    mandate: None,
                    reason: args.reason,
                },
            )
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AttachArgs {
    event_ids: Vec<String>,
    ticket_id: String,
    thread: ThreadArgs,
    #[serde(default)]
    acknowledgement: Option<String>,
    #[serde(default)]
    reason: Option<String>,
}

struct AttachAction {
    draft: Arc<RouterDraft>,
}

impl Tool for AttachAction {
    type Args = AttachArgs;
    const NAME: &'static str = "attach";
    const GROUP: ToolGroup = ToolGroup::Router;

    fn description(&self) -> &str {
        "Attach this batch's events to an existing Ticket Thread. Does not create a Ticket."
    }

    fn system_description(&self) -> &str {
        "attach needs ticket_id and thread; acknowledgement is part of this same decision and is sent after the attach succeeds."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "event_ids": {"type": "array", "items": {"type": "string"}},
                "ticket_id": {"type": "string"},
                "thread": {
                    "type": "object",
                    "properties": {
                        "mode": {"type": "string", "enum": ["new", "existing"]},
                        "thread_id": {"type": "string"},
                        "root_trigger_id": {"type": "string"}
                    },
                    "required": ["mode"],
                    "additionalProperties": false
                },
                "acknowledgement": {"type": "string"},
                "reason": {"type": "string"}
            },
            "required": ["event_ids", "ticket_id", "thread"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            check_scope(&self.draft, &ctx)?;
            staged(
                &self.draft,
                RouterDecision {
                    action: RouterAction::Attach,
                    thread: Some(args.thread.into_choice()?),
                    ticket_id: Some(args.ticket_id),
                    event_ids: args.event_ids,
                    report_ids: Vec::new(),
                    target_id: None,
                    text: None,
                    acknowledgement: args.acknowledgement,
                    mandate: None,
                    reason: args.reason,
                },
            )
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DispatchArgs {
    event_ids: Vec<String>,
    thread: ThreadArgs,
    mandate: MandateArgs,
    #[serde(default)]
    acknowledgement: Option<String>,
    #[serde(default)]
    reason: Option<String>,
}

struct DispatchAction {
    draft: Arc<RouterDraft>,
}

impl Tool for DispatchAction {
    type Args = DispatchArgs;
    const NAME: &'static str = "dispatch";
    const GROUP: ToolGroup = ToolGroup::Router;

    fn description(&self) -> &str {
        "Create a Ticket and hand this batch's events to a Worker. The only way to create a Ticket."
    }

    fn system_description(&self) -> &str {
        "dispatch needs thread and mandate; acknowledgement is the optional user-visible confirmation sent after the Ticket exists."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "event_ids": {"type": "array", "items": {"type": "string"}},
                "thread": {
                    "type": "object",
                    "properties": {
                        "mode": {"type": "string", "enum": ["new", "existing"]},
                        "thread_id": {"type": "string"},
                        "root_trigger_id": {"type": "string"}
                    },
                    "required": ["mode"],
                    "additionalProperties": false
                },
                "mandate": {
                    "type": "object",
                    "properties": {"reason": {"type": "string"}},
                    "additionalProperties": false
                },
                "acknowledgement": {"type": "string"},
                "reason": {"type": "string"}
            },
            "required": ["event_ids", "thread", "mandate"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            check_scope(&self.draft, &ctx)?;
            staged(
                &self.draft,
                RouterDecision {
                    action: RouterAction::Dispatch,
                    thread: Some(args.thread.into_choice()?),
                    ticket_id: None,
                    event_ids: args.event_ids,
                    report_ids: Vec::new(),
                    target_id: None,
                    text: None,
                    acknowledgement: args.acknowledgement,
                    mandate: Some(MandateIntent {
                        reason: args.mandate.reason,
                    }),
                    reason: args.reason,
                },
            )
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct IgnoreArgs {
    #[serde(default)]
    event_ids: Vec<String>,
    #[serde(default)]
    report_ids: Vec<String>,
    #[serde(default)]
    reason: Option<String>,
}

struct IgnoreAction {
    draft: Arc<RouterDraft>,
}

impl Tool for IgnoreAction {
    type Args = IgnoreArgs;
    const NAME: &'static str = "ignore";
    const GROUP: ToolGroup = ToolGroup::Router;

    fn description(&self) -> &str {
        "Mark events or reports as deliberately requiring no reply and no Ticket."
    }

    fn system_description(&self) -> &str {
        "ignore still covers the named ids; it is not silence. Give a short reason."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "event_ids": {"type": "array", "items": {"type": "string"}},
                "report_ids": {"type": "array", "items": {"type": "string"}},
                "reason": {"type": "string"}
            },
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            check_scope(&self.draft, &ctx)?;
            staged(
                &self.draft,
                RouterDecision {
                    action: RouterAction::Ignore,
                    thread: None,
                    ticket_id: None,
                    event_ids: args.event_ids,
                    report_ids: args.report_ids,
                    target_id: None,
                    text: None,
                    acknowledgement: None,
                    mandate: None,
                    reason: args.reason,
                },
            )
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplyTicketArgs {
    event_ids: Vec<String>,
    ticket_id: String,
    text: String,
    #[serde(default)]
    reason: Option<String>,
}

struct ReplyTicketAction {
    draft: Arc<RouterDraft>,
}

impl Tool for ReplyTicketAction {
    type Args = ReplyTicketArgs;
    const NAME: &'static str = "reply_ticket";
    const GROUP: ToolGroup = ToolGroup::Router;

    fn description(&self) -> &str {
        "Reply to the conversation of an existing Ticket. Read it with read_ticket first if needed."
    }

    fn system_description(&self) -> &str {
        "reply_ticket needs ticket_id, event_ids and text. It does not create or attach anything."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "event_ids": {"type": "array", "items": {"type": "string"}},
                "ticket_id": {"type": "string"},
                "text": {"type": "string"},
                "reason": {"type": "string"}
            },
            "required": ["event_ids", "ticket_id", "text"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            check_scope(&self.draft, &ctx)?;
            staged(
                &self.draft,
                RouterDecision {
                    action: RouterAction::ReplyTicket,
                    thread: None,
                    ticket_id: Some(args.ticket_id),
                    event_ids: args.event_ids,
                    report_ids: Vec::new(),
                    target_id: None,
                    text: Some(args.text),
                    acknowledgement: None,
                    mandate: None,
                    reason: args.reason,
                },
            )
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FinishArgs {}

struct FinishAction {
    draft: Arc<RouterDraft>,
}

impl Tool for FinishAction {
    type Args = FinishArgs;
    const NAME: &'static str = "finish_batch";
    const GROUP: ToolGroup = ToolGroup::Router;

    fn description(&self) -> &str {
        "Finish the batch. Errors and lists ids if any event or report is still uncovered."
    }

    fn system_description(&self) -> &str {
        "Call finish_batch once every event and report has exactly one action. It is the only way to end the turn."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {},
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, _args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            check_scope(&self.draft, &ctx)?;
            let count = self.draft.finish()?;
            Ok(json!({"ok": true, "finished": true, "decisions": count}).to_string())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    use crate::ticket::{DecisionSet, RouterBatch, Trigger, TriggerDraft, TriggerKind};
    use crate::tools::test_context;

    fn batch(scope: &str, events: &[&str]) -> RouterBatch {
        let events = events
            .iter()
            .map(|id| {
                let mut draft =
                    TriggerDraft::new(*id, "conv:1", scope, "telegram", TriggerKind::Work, 10);
                draft.human = true;
                draft.addressed = true;
                draft.text = Some(format!("event {id}"));
                Trigger::new(draft).unwrap()
            })
            .collect();
        RouterBatch {
            scope: scope.to_string(),
            events,
            reports: Vec::new(),
        }
    }

    fn ctx(scope: &str) -> ToolContext {
        let mut ctx = test_context();
        ctx.scope = scope.to_string();
        ctx
    }

    fn failure(error: crate::tools::ToolError) -> String {
        format!("{error:?}")
    }

    fn tool<'a>(tools: &'a [Arc<dyn DynTool>], name: &str) -> &'a Arc<dyn DynTool> {
        tools
            .iter()
            .find(|tool| tool.name() == name)
            .unwrap_or_else(|| panic!("missing tool {name}"))
    }

    #[tokio::test]
    async fn finish_reports_every_uncovered_id() {
        let draft = Arc::new(RouterDraft::new(batch("chat:1", &["m1", "m2"])));
        let tools = action_tools(draft.clone());
        let error = tool(&tools, "finish_batch")
            .call_json(json!({}), ctx("chat:1"))
            .await
            .map_err(failure)
            .unwrap_err();
        assert!(
            error.contains("missing events [m1, m2]") && error.contains("missing reports []"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn actions_cover_the_batch_before_finishing() {
        let draft = Arc::new(RouterDraft::new(batch("chat:1", &["m1", "m2"])));
        let tools = action_tools(draft.clone());

        let message = tool(&tools, "message")
            .call_json(json!({"event_ids": ["m1"], "text": "hi"}), ctx("chat:1"))
            .await
            .unwrap();
        assert_eq!(message, r#"{"decisions":1,"ok":true}"#);

        let ignore = tool(&tools, "ignore")
            .call_json(
                json!({"event_ids": ["m2"], "reason": "noise"}),
                ctx("chat:1"),
            )
            .await
            .unwrap();
        assert_eq!(ignore, r#"{"decisions":2,"ok":true}"#);

        let finish = tool(&tools, "finish_batch")
            .call_json(json!({}), ctx("chat:1"))
            .await
            .unwrap();
        assert_eq!(finish, r#"{"decisions":2,"finished":true,"ok":true}"#);

        let raw = draft.finished_json().unwrap();
        let decisions = DecisionSet::parse(&raw).unwrap();
        draft.batch().validate_decisions(&decisions).unwrap();
        assert_eq!(decisions.decisions.len(), 2);
    }

    #[tokio::test]
    async fn a_dispatch_round_trips_through_the_json_contract() {
        let draft = Arc::new(RouterDraft::new(batch("chat:1", &["m1"])));
        let tools = action_tools(draft.clone());
        tool(&tools, "dispatch")
            .call_json(
                json!({
                    "event_ids": ["m1"],
                    "thread": {"mode": "new"},
                    "mandate": {"reason": "build is broken"},
                    "acknowledgement": "I will check the build."
                }),
                ctx("chat:1"),
            )
            .await
            .unwrap();
        tool(&tools, "finish_batch")
            .call_json(json!({}), ctx("chat:1"))
            .await
            .unwrap();

        let decisions = DecisionSet::parse(&draft.finished_json().unwrap()).unwrap();
        draft.batch().validate_decisions(&decisions).unwrap();
        let decision = &decisions.decisions[0];
        assert_eq!(decision.action.as_str(), "dispatch");
        assert_eq!(decision.event_ids, vec!["m1"]);
        assert_eq!(
            decision.thread,
            Some(ThreadChoice::New {
                root_trigger_id: None
            })
        );
        assert_eq!(
            decision.mandate.as_ref().and_then(|m| m.reason.as_deref()),
            Some("build is broken")
        );
        assert_eq!(
            decision.acknowledgement.as_deref(),
            Some("I will check the build.")
        );
    }

    #[tokio::test]
    async fn a_second_action_for_the_same_event_is_rejected() {
        let draft = Arc::new(RouterDraft::new(batch("chat:1", &["m1"])));
        let tools = action_tools(draft.clone());
        tool(&tools, "ignore")
            .call_json(json!({"event_ids": ["m1"]}), ctx("chat:1"))
            .await
            .unwrap();
        let error = tool(&tools, "ignore")
            .call_json(json!({"event_ids": ["m1"]}), ctx("chat:1"))
            .await
            .map_err(failure)
            .unwrap_err();
        assert!(error.contains("event m1 is already covered"), "{error}");
    }

    #[tokio::test]
    async fn an_action_outside_the_batch_is_rejected() {
        let draft = Arc::new(RouterDraft::new(batch("chat:1", &["m1"])));
        let tools = action_tools(draft.clone());
        let error = tool(&tools, "ignore")
            .call_json(json!({"event_ids": ["m9"]}), ctx("chat:1"))
            .await
            .map_err(failure)
            .unwrap_err();
        assert!(error.contains("event m9 is not in this batch"), "{error}");
    }

    #[tokio::test]
    async fn an_action_for_another_scope_is_rejected() {
        let draft = Arc::new(RouterDraft::new(batch("chat:1", &["m1"])));
        let tools = action_tools(draft.clone());
        let error = tool(&tools, "ignore")
            .call_json(json!({"event_ids": ["m1"]}), ctx("chat:2"))
            .await
            .map_err(failure)
            .unwrap_err();
        assert!(
            error.contains("this batch belongs to scope chat:1, not chat:2"),
            "{error}"
        );
    }

    #[test]
    fn every_action_is_in_the_router_group() {
        let draft = Arc::new(RouterDraft::new(batch("chat:1", &[])));
        let tools = action_tools(draft);
        let names: Vec<&str> = tools.iter().map(|tool| tool.name()).collect();
        assert_eq!(
            names,
            vec![
                "message",
                "attach",
                "dispatch",
                "ignore",
                "reply_ticket",
                "finish_batch"
            ]
        );
        assert!(tools.iter().all(|tool| tool.group() == ToolGroup::Router));
    }
}
