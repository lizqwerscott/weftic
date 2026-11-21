//! `dispatch`: the router's only way to start a task worker.

use std::sync::Arc;

use anyhow::{Context, Result, bail};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::event::EventId;
use crate::permissions::ToolGroup;
use crate::thread::ThreadId;
use crate::tools::{BoxedFuture, Tool, ToolContext};
use crate::worker::WorkerManager;

pub struct DispatchTool {
    workers: Arc<WorkerManager>,
}

impl DispatchTool {
    pub fn new(workers: Arc<WorkerManager>) -> Self {
        Self { workers }
    }
}

#[derive(Deserialize)]
pub struct DispatchArgs {
    /// The thread the worker is working for, as shown in runtime context.
    pub thread: String,
    /// The message that asked for this work, as shown in the batch: `m108`
    /// or `108`. The worker reads that message itself.
    pub trigger: String,
    /// At most 30 characters of routing context. Not the request, not a plan,
    /// not acceptance criteria.
    #[serde(default)]
    pub note: String,
    /// Short human label (5-10 characters) for session lists; falls back to
    /// the head of the note when missing.
    #[serde(default)]
    pub name: String,
}

/// Parse a batch message id (`m108`) into the stored event id.
pub(crate) fn trigger_id(raw: &str) -> Result<EventId> {
    let digits = raw.trim().trim_start_matches('m');
    let id: u64 = digits
        .parse()
        .with_context(|| format!("trigger must be a message id like m108, got `{raw}`"))?;
    Ok(EventId(id))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_batch_message_ids() {
        assert_eq!(trigger_id("m108").unwrap().0, 108);
        assert_eq!(trigger_id(" 108 ").unwrap().0, 108);
        let error = trigger_id("call_1").unwrap_err().to_string();
        assert_eq!(
            error,
            "trigger must be a message id like m108, got `call_1`"
        );
    }
}

impl Tool for DispatchTool {
    type Args = DispatchArgs;
    const NAME: &'static str = "dispatch";
    const GROUP: ToolGroup = ToolGroup::Supervisor;

    fn description(&self) -> &str {
        "Start a task worker for one message. The worker reads that message \
         itself and runs in an isolated workspace with file/exec tools; it \
         reports back and can never message the thread itself."
    }

    fn system_description(&self) -> &str {
        "dispatch starts a worker for one message: pass the thread, the \
         trigger id of the message that asked for the work (m108), and \
         optionally a note of at most 30 characters of routing context. The \
         worker receives the original message, not a rewritten brief; do not \
         restate it. Its report comes back to you later; you decide whether \
         and how to tell the human."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "thread": {"type": "string", "description": "thread id from runtime context"},
                "trigger": {"type": "string", "description": "the message that asked for the work, e.g. m108"},
                "note": {"type": "string", "maxLength": 60, "description": "at most 30 characters of routing context; never a plan or acceptance criteria"},
                "name": {"type": "string", "description": "5-10 character label for the session list, e.g. 查 CCPE mod"}
            },
            "required": ["thread", "trigger"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, _ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let trigger = trigger_id(&args.trigger)?;
            if args.note.chars().count() > 60 {
                bail!("dispatch note must be at most 60 characters");
            }
            let thread = ThreadId::from(args.thread);
            let (id, reused) = self
                .workers
                .dispatch_task(thread.clone(), trigger, args.note, args.name)
                .await?;
            if reused {
                Ok(format!(
                    "worker {id} is already handling message #{} on thread {thread}; not spawning a duplicate",
                    trigger.0
                ))
            } else {
                Ok(format!(
                    "dispatched {id} for message #{} on thread {thread}",
                    trigger.0
                ))
            }
        })
    }
}
