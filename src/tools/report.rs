//! `report`: a worker's only way to reach the human.

use std::sync::Arc;

use anyhow::{Result, bail};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::database::Database;
use crate::event::Timestamp;
use crate::permissions::ToolGroup;
use crate::ticket::ReportState;
use crate::tools::{BoxedFuture, Tool, ToolContext};
use crate::worker::WorkerManager;

pub struct ReportTool {
    workers: Option<Arc<WorkerManager>>,
    tickets: Option<Arc<Database>>,
}

impl ReportTool {
    pub fn new(workers: Arc<WorkerManager>) -> Self {
        Self {
            workers: Some(workers),
            tickets: None,
        }
    }

    /// A report tool for the Ticket runtime: reports go through the caller's
    /// active Assignment, with no legacy worker manager in the process.
    pub fn for_tickets(database: Arc<Database>) -> Self {
        Self {
            workers: None,
            tickets: Some(database),
        }
    }

    /// Let Workers that live in the Ticket model report through their active
    /// Assignment. The legacy `WorkerManager` remains the fallback for tests
    /// and the old threads runtime.
    pub fn with_ticket_database(mut self, database: Arc<Database>) -> Self {
        self.tickets = Some(database);
        self
    }
}

#[derive(Deserialize)]
pub struct ReportArgs {
    /// done | blocked | progress
    #[serde(default = "default_intent")]
    pub intent: String,
    /// What happened, in one or two sentences. The router quotes this.
    pub digest: String,
    /// Stable ids the router can recall: events, files, artifacts.
    #[serde(default)]
    pub refs: Vec<String>,
    /// What you observed this turn: tool calls, service status, command
    /// output. Evidence is shown to the router; it is not a delivered file.
    #[serde(default)]
    pub evidence: Vec<String>,
}

fn default_intent() -> String {
    "done".to_string()
}

impl Tool for ReportTool {
    type Args = ReportArgs;
    const NAME: &'static str = "report";
    const GROUP: ToolGroup = ToolGroup::Report;

    fn description(&self) -> &str {
        "Report to the router: intent done or blocked ends this piece of work \
         and releases the events you were given; intent progress says you are \
         still on it and releases nothing. Either way the router tells the user \
         in its own words, and you keep watching the thread."
    }

    fn system_description(&self) -> &str {
        "report is your hand-off to the router, and the only way your work \
         reaches the user: the router writes the message from your digest, so \
         say what the person should hear, not what you did. Use intent done or \
         blocked once when the job finishes or gets stuck; use intent progress \
         when the work is long and the person would otherwise believe nothing \
         is happening, but remember progress releases nothing and the person is \
         still waiting for a result. Use refs for anything you produced so it \
         can be recalled; a Ticket that expects an image is rejected as done \
         when refs is empty, so report blocked instead of inventing success. \
         Use evidence for what you observed, not for files you produced."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "intent": {"type": "string", "enum": ["done", "blocked", "progress"], "default": "done"},
                "digest": {"type": "string", "description": "one or two sentences: the outcome for done/blocked, what you are doing and what is left for progress"},
                "refs": {"type": "array", "items": {"type": "string"}, "description": "stable ids of produced artifacts"},
                "evidence": {"type": "array", "items": {"type": "string"}, "description": "tool results or observations that support the digest"}
            },
            "required": ["digest"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            if !matches!(args.intent.as_str(), "done" | "blocked" | "progress") {
                bail!("intent must be \"done\", \"blocked\" or \"progress\"");
            }
            if let Some(database) = &self.tickets
                && database
                    .ticket_worker_by_session(ctx.session_key.as_str())
                    .await?
                    .is_some()
            {
                let state = match args.intent.as_str() {
                    "done" => ReportState::Ready,
                    "blocked" => ReportState::Blocked,
                    _ => ReportState::Progress,
                };
                let meta = json!({ "refs": args.refs, "evidence": args.evidence }).to_string();
                let id = database
                    .report_from_session(
                        ctx.session_key.as_str(),
                        state,
                        &args.digest,
                        None,
                        None,
                        &meta,
                        Timestamp::now().as_millis(),
                    )
                    .await?;
                return Ok(format!("report recorded for {id}"));
            }
            let workers = self
                .workers
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("report is not available in this session"))?;
            let id = workers
                .report(&ctx.session_key, &args.intent, &args.digest, &args.refs)
                .await?;
            Ok(format!("report recorded for {id}"))
        })
    }
}
