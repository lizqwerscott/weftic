//! `decline`: a worker rules that specific events are not its own.

use std::sync::Arc;

use anyhow::Result;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::permissions::ToolGroup;
use crate::tools::{BoxedFuture, Tool, ToolContext};
use crate::worker::WorkerManager;

pub struct DeclineTool {
    workers: Arc<WorkerManager>,
}

impl DeclineTool {
    pub fn new(workers: Arc<WorkerManager>) -> Self {
        Self { workers }
    }
}

#[derive(Deserialize)]
pub struct DeclineArgs {
    /// The events that are not yours, as the ids the thread delivered.
    pub event_ids: Vec<u64>,
    /// One sentence: why they belong to somebody else.
    #[serde(default)]
    pub reason: String,
}

impl Tool for DeclineTool {
    type Args = DeclineArgs;
    const NAME: &'static str = "decline";
    const GROUP: ToolGroup = ToolGroup::Report;

    fn description(&self) -> &str {
        "Hand specific events back to the router because they are not part of \
         your task. You keep watching the thread; only those events leave."
    }

    fn system_description(&self) -> &str {
        "decline is for one message that is somebody else's work: it goes back \
         to the router immediately, with your reason, and you stay subscribed. \
         Use handback instead when the whole thread is unrelated. Never leave \
         an event unhandled: an event you do not answer, decline, report or \
         hand back is treated as unanswered and goes to the router anyway."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "event_ids": {"type": "array", "items": {"type": "integer"}, "description": "event ids from [thread event #N]"},
                "reason": {"type": "string", "description": "one sentence: why they are not yours"}
            },
            "required": ["event_ids"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            if args.event_ids.is_empty() {
                anyhow::bail!("decline needs at least one event id");
            }
            let ids = self
                .workers
                .decline(&ctx.session_key, &args.event_ids, &args.reason)
                .await?;
            Ok(format!("declined {ids}"))
        })
    }
}
