//! `handback`: a worker gives a thread back to the router.

use std::sync::Arc;

use anyhow::Result;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::permissions::ToolGroup;
use crate::tools::{BoxedFuture, Tool, ToolContext};
use crate::worker::WorkerManager;

pub struct HandbackTool {
    workers: Arc<WorkerManager>,
}

impl HandbackTool {
    pub fn new(workers: Arc<WorkerManager>) -> Self {
        Self { workers }
    }
}

#[derive(Deserialize)]
pub struct HandbackArgs {
    /// Why this thread is out of scope, in one sentence.
    pub reason: String,
}

impl Tool for HandbackTool {
    type Args = HandbackArgs;
    const NAME: &'static str = "handback";
    const GROUP: ToolGroup = ToolGroup::Report;

    fn description(&self) -> &str {
        "Stop watching the whole thread and give it back to the router. Use \
         this when the thread itself is unrelated to your task, not for one \
         odd message; after it you stop receiving this thread's events."
    }

    fn system_description(&self) -> &str {
        "handback is the counterpart of report: report says \"the job is \
         done, keep me watching\"; handback says \"this thread is no longer \
         mine\". After it the thread falls back to the router and every event \
         you still held goes with it. For a single message that is not yours, \
         use decline and stay subscribed."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "reason": {"type": "string", "description": "one sentence: why this thread is out of scope"}
            },
            "required": ["reason"]
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let id = self
                .workers
                .handback(&ctx.session_key, &args.reason)
                .await?;
            Ok(format!(
                "handed thread back to the router ({id}); you will not receive it again"
            ))
        })
    }
}
