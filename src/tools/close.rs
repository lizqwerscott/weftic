//! `close_task`: retire a task that is genuinely over.

use std::sync::Arc;

use anyhow::Result;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::permissions::ToolGroup;
use crate::tools::{BoxedFuture, Tool, ToolContext};
use crate::worker::WorkerManager;

pub struct CloseTaskTool {
    workers: Arc<WorkerManager>,
}

impl CloseTaskTool {
    pub fn new(workers: Arc<WorkerManager>) -> Self {
        Self { workers }
    }
}

#[derive(Deserialize)]
pub struct CloseTaskArgs {
    /// The task's id, exactly as the batch or read_worker shows it (w7).
    pub id: String,
    /// Why it is over, in a few words. Optional.
    #[serde(default)]
    pub reason: String,
}

const DESCRIPTION: &str = "Close a task for good when it is genuinely over (done and delivered, \
     or the human dropped it). Its outcome is written to memory, and it can no longer be resumed. \
     Do not close a task just because it is sleeping.";

impl Tool for CloseTaskTool {
    type Args = CloseTaskArgs;
    const NAME: &'static str = "close_task";
    const GROUP: ToolGroup = ToolGroup::Supervisor;

    fn description(&self) -> &str {
        DESCRIPTION
    }

    fn system_description(&self) -> &str {
        "close_task marks a task closed: its status becomes closed, it stops following its \
         threads and its conclusion and artifacts are written into the memory ledger, so what it \
         learned is not lost. Use it when the task is done and told, or the human says to drop it; \
         a task that merely went to sleep should be left for resume_task."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "id": {"type": "string", "description": "task id, e.g. w7"},
                "reason": {"type": "string", "description": "why it is over, a few words"}
            },
            "required": ["id"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let id = self
                .workers
                .close_task(&args.id, &ctx.scope, &args.reason)
                .await?;
            Ok(format!("closed {id}"))
        })
    }
}
