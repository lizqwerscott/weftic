//! `report`: a worker's only way to reach the human.

use std::sync::Arc;

use anyhow::{Result, bail};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::permissions::ToolGroup;
use crate::tools::{BoxedFuture, Tool, ToolContext};
use crate::worker::WorkerManager;

pub struct ReportTool {
    workers: Arc<WorkerManager>,
}

impl ReportTool {
    pub fn new(workers: Arc<WorkerManager>) -> Self {
        Self { workers }
    }
}

#[derive(Deserialize)]
pub struct ReportArgs {
    /// done | blocked
    #[serde(default = "default_intent")]
    pub intent: String,
    /// What happened, in one or two sentences. The router quotes this.
    pub digest: String,
    /// Stable ids the router can recall: events, files, artifacts.
    #[serde(default)]
    pub refs: Vec<String>,
}

fn default_intent() -> String {
    "done".to_string()
}

impl Tool for ReportTool {
    type Args = ReportArgs;
    const NAME: &'static str = "report";
    const GROUP: ToolGroup = ToolGroup::Report;

    fn description(&self) -> &str {
        "Report the outcome to the router: the job is done or blocked. It \
         releases the events you were given and keeps you watching the thread; \
         the router tells the user about it in its own words."
    }

    fn system_description(&self) -> &str {
        "report is your hand-off to the router, and the only way your work \
         reaches the user: the router writes the message from your digest, so \
         say what the person should know, not what you did. Call it once when \
         the job is done or blocked. Use refs for anything you produced so it \
         can be recalled."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "intent": {"type": "string", "enum": ["done", "blocked"], "default": "done"},
                "digest": {"type": "string", "description": "one or two sentences: outcome, not narration"},
                "refs": {"type": "array", "items": {"type": "string"}, "description": "stable ids of produced artifacts"}
            },
            "required": ["digest"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            if args.intent != "done" && args.intent != "blocked" {
                bail!("intent must be \"done\" or \"blocked\"");
            }
            let id = self
                .workers
                .report(&ctx.session_key, &args.intent, &args.digest, &args.refs)
                .await?;
            Ok(format!("report recorded for {id}"))
        })
    }
}
