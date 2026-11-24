//! `ignore`: the router rules that events need no reply.

use std::sync::Arc;

use anyhow::Result;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::database::Database;
use crate::event::EventId;
use crate::permissions::ToolGroup;
use crate::tools::{BoxedFuture, Tool, ToolContext};

/// Router-only: the one way an event can leave a batch unanswered. Without
/// it, a router could drop a message by simply not mentioning it, which is
/// how the user ends up talking to nobody.
pub struct IgnoreTool {
    database: Arc<Database>,
}

impl IgnoreTool {
    pub fn new(database: Arc<Database>) -> Self {
        Self { database }
    }
}

#[derive(Deserialize)]
pub struct IgnoreArgs {
    /// The events that need no reply.
    pub event_ids: Vec<u64>,
    /// One sentence: why silence is right for them.
    pub reason: String,
}

impl Tool for IgnoreTool {
    type Args = IgnoreArgs;
    const NAME: &'static str = "ignore";
    const GROUP: ToolGroup = ToolGroup::Supervisor;

    fn description(&self) -> &str {
        "Decide that these events need no reply. It is the only way to leave a \
         message unanswered on purpose; events you neither answer nor ignore \
         come back to you."
    }

    fn system_description(&self) -> &str {
        "ignore records that you saw an event and chose silence: thanks, a \
         sticker, banter that is not for you. It is not a delete button and \
         it sends nothing. Every event in the batch must end up answered by a \
         message or covered by ignore, or it returns as unhandled."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "event_ids": {"type": "array", "items": {"type": "integer"}, "description": "event ids from the batch or the observed block"},
                "reason": {"type": "string", "description": "one sentence: why no reply is right"}
            },
            "required": ["event_ids", "reason"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, _ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            if args.event_ids.is_empty() {
                anyhow::bail!("ignore needs at least one event id");
            }
            let mut ignored = Vec::new();
            for id in &args.event_ids {
                let stored = self.database.get_event(EventId(*id)).await?;
                let Some(stored) = stored else {
                    continue;
                };
                let thread = crate::thread::thread_of(&stored.event);
                let thread = thread
                    .as_ref()
                    .map(|thread| thread.as_str())
                    .unwrap_or_default();
                self.database
                    .append_reply_decision(
                        *id as i64,
                        thread,
                        "router",
                        "ignored",
                        false,
                        None,
                        &args.reason,
                    )
                    .await?;
                ignored.push(format!("m{id}"));
            }
            if ignored.is_empty() {
                anyhow::bail!("none of those events exist");
            }
            Ok(format!("ignored {}", ignored.join(", ")))
        })
    }
}
