//! `watch`: tell the reply-decision judge what this thread is waiting for.
//!
//! Router-only. A watch is soft context, not authority: it can wake the judge,
//! never the model directly.

use std::sync::Arc;

use anyhow::Result;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::config::reply_decision::ReplyDecisionConfig;
use crate::database::Database;
use crate::permissions::ToolGroup;
use crate::tools::{BoxedFuture, Tool, ToolContext};

pub struct WatchTool {
    database: Arc<Database>,
    config: ReplyDecisionConfig,
}

impl WatchTool {
    pub fn new(database: Arc<Database>, config: ReplyDecisionConfig) -> Self {
        Self { database, config }
    }
}

#[derive(Deserialize)]
pub struct WatchArgs {
    /// Thread id, e.g. `telegram:group:default:-100:group`.
    pub thread: String,
    /// The thing to watch for; omit to query the current watch.
    #[serde(default)]
    pub note: Option<String>,
    /// Lifetime in seconds; defaults to `[reply_decision].watch_ttl_secs`.
    #[serde(default)]
    pub ttl_secs: Option<i64>,
    /// Remove the watch instead of setting or querying it.
    #[serde(default)]
    pub clear: bool,
}

impl Tool for WatchTool {
    type Args = WatchArgs;
    const NAME: &'static str = "watch";
    const GROUP: ToolGroup = ToolGroup::Supervisor;

    fn description(&self) -> &str {
        "Set, query or clear the watch on a thread. A watch tells the judge which messages on that thread matter (e.g. 'waiting for the deploy result'), so relevant messages reach you even without an @. One note per thread, with a TTL."
    }

    fn system_description(&self) -> &str {
        "watch stores one short note per thread that the reply-decision judge reads. Use it when you dispatched work or are waiting for something on a thread, so an un-mentioned follow-up is not filtered out. It only informs the judge; it does not make the bot reply by itself. Omit note to query; set clear=true to remove."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "thread": {"type": "string", "description": "thread id, e.g. telegram:group:default:-100:group"},
                "note": {"type": "string", "description": "what to watch for on this thread (max 200 chars)"},
                "ttl_secs": {"type": "integer", "description": "lifetime in seconds; default from config, clamped to 60..86400"},
                "clear": {"type": "boolean", "description": "remove the watch instead of setting/querying"}
            },
            "required": ["thread"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, _ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let thread = args.thread.trim();
            if thread.is_empty() {
                return Err(anyhow::anyhow!("thread must not be empty"));
            }

            if args.clear {
                let removed = self.database.clear_watch(thread).await?;
                return Ok(if removed {
                    format!("watch cleared for {thread}")
                } else {
                    format!("no watch on {thread}")
                });
            }

            let Some(note) = args.note else {
                return Ok(match self.database.watch(thread).await? {
                    Some(watch) => {
                        let remaining =
                            (watch.expires_at - crate::event::Timestamp::now().as_millis()).max(0)
                                / 60_000;
                        format!(
                            "watch {thread}: {} (expires in {remaining} min)",
                            watch.note
                        )
                    }
                    None => format!("no watch on {thread}"),
                });
            };

            let note = note.trim();
            if note.is_empty() {
                return Err(anyhow::anyhow!("note must not be empty"));
            }
            let chars = note.chars().count();
            if chars > self.config.watch_note_max_chars {
                return Err(anyhow::anyhow!(
                    "note is {chars} chars; the limit is {}",
                    self.config.watch_note_max_chars
                ));
            }
            let ttl_secs = args
                .ttl_secs
                .unwrap_or(self.config.watch_ttl_secs)
                .clamp(60, 86_400);
            let watch = self.database.set_watch(thread, note, ttl_secs).await?;
            let minutes = (watch.expires_at - watch.updated_at) / 60_000;
            Ok(format!(
                "watching {thread} for {minutes} min: {}",
                watch.note
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::database::Database;

    async fn db() -> Arc<Database> {
        Arc::new(Database::in_memory().await.unwrap())
    }

    fn ctx() -> ToolContext {
        crate::tools::test_context()
    }

    #[tokio::test]
    async fn a_watch_can_be_set_queried_and_cleared() {
        let database = db().await;
        let tool = WatchTool::new(database.clone(), ReplyDecisionConfig::default());

        let set = tool
            .call(
                WatchArgs {
                    thread: "telegram:group:default:-100:group".to_string(),
                    note: Some("watch the deploy".to_string()),
                    ttl_secs: Some(600),
                    clear: false,
                },
                ctx(),
            )
            .await
            .unwrap();
        assert_eq!(
            set,
            "watching telegram:group:default:-100:group for 10 min: watch the deploy"
        );

        let queried = tool
            .call(
                WatchArgs {
                    thread: "telegram:group:default:-100:group".to_string(),
                    note: None,
                    ttl_secs: None,
                    clear: false,
                },
                ctx(),
            )
            .await
            .unwrap();
        assert!(
            queried.starts_with(
                "watch telegram:group:default:-100:group: watch the deploy (expires in "
            )
        );

        let cleared = tool
            .call(
                WatchArgs {
                    thread: "telegram:group:default:-100:group".to_string(),
                    note: None,
                    ttl_secs: None,
                    clear: true,
                },
                ctx(),
            )
            .await
            .unwrap();
        assert_eq!(
            cleared,
            "watch cleared for telegram:group:default:-100:group"
        );
    }

    #[tokio::test]
    async fn a_note_over_the_limit_is_rejected() {
        let database = db().await;
        let tool = WatchTool::new(database, ReplyDecisionConfig::default());
        let note = "x".repeat(201);

        let error = tool
            .call(
                WatchArgs {
                    thread: "telegram:group:default:-100:group".to_string(),
                    note: Some(note),
                    ttl_secs: None,
                    clear: false,
                },
                ctx(),
            )
            .await
            .unwrap_err();

        assert_eq!(error.to_string(), "note is 201 chars; the limit is 200");
    }
}
