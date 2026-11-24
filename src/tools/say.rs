//! `say`: a worker speaks to the user, through the router.

use std::sync::Arc;

use anyhow::Result;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::permissions::ToolGroup;
use crate::tools::{BoxedFuture, Tool, ToolContext};
use crate::worker::WorkerManager;

pub struct SayTool {
    workers: Arc<WorkerManager>,
}

impl SayTool {
    pub fn new(workers: Arc<WorkerManager>) -> Self {
        Self { workers }
    }
}

#[derive(Deserialize)]
pub struct SayArgs {
    /// What to tell the user, in your own words. The router sends this text
    /// verbatim, so write it as the message you want them to read.
    pub text: String,
}

impl Tool for SayTool {
    type Args = SayArgs;
    const NAME: &'static str = "say";
    const GROUP: ToolGroup = ToolGroup::Report;

    fn description(&self) -> &str {
        "Say something to the user. The router relays your words verbatim; \
         this is the only way you can be heard."
    }

    fn system_description(&self) -> &str {
        "say is your voice. When the user asks you something and you have the \
         answer, call it with the text they should read; the router forwards \
         it word for word, so do not summarize or address the router. \
         Speaking is not reporting: report tells the router the job is done, \
         say tells the user the answer."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "text": {"type": "string", "description": "the message the user should read, verbatim"}
            },
            "required": ["text"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let id = self.workers.say(&ctx.session_key, &args.text).await?;
            Ok(format!("said as {id}"))
        })
    }
}
