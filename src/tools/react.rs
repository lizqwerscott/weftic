use std::sync::Arc;

use anyhow::{Result, anyhow};
use serde::Deserialize;
use serde_json::json;

use crate::channel::sender::ChannelSender;
use crate::event::{EventId, EventOrigin};
use crate::permissions::ToolGroup;
use crate::thread::ThreadId;
use crate::tools::outbound::Outbound;

use super::{Tool, ToolContext};

#[derive(Deserialize)]
pub struct ReactToolArgs {
    /// One emoji, as the platform expects it.
    emoji: String,
    /// The gateway message id to react to (`m42`, from a block header).
    reply_to: String,
    /// Required when the router is the sender: one router speaks to many
    /// threads. Platform sessions have a bound chat and may omit it.
    thread: Option<String>,
}

enum Target {
    Fixed(Arc<dyn ChannelSender>),
    Threaded(Arc<dyn Outbound>),
}

/// Put one emoji reaction on a message the runtime context showed.
///
/// A reaction is not a message: nothing joins the transcript, and the tool
/// only reports that it landed. The message must be one the gateway stored,
/// because a platform handle the model typed is never trusted.
pub struct ReactTool {
    target: Target,
}

impl ReactTool {
    pub fn new(sender: Arc<dyn ChannelSender>) -> Self {
        Self {
            target: Target::Fixed(sender),
        }
    }

    /// A router view: the destination is chosen per call by `thread`.
    pub fn threaded(outbound: Arc<dyn Outbound>) -> Self {
        Self {
            target: Target::Threaded(outbound),
        }
    }
}

impl Tool for ReactTool {
    type Args = ReactToolArgs;
    const NAME: &'static str = "react";
    const GROUP: ToolGroup = ToolGroup::Outbound;

    fn description(&self) -> &str {
        match self.target {
            Target::Fixed(_) => {
                "Put one emoji reaction on a message in the current conversation. reply_to is a gateway message id from a block header (for example m42); emoji is the single emoji to react with. A reaction is not a message: it adds no text to the conversation. The destination is fixed to the conversation this turn came from."
            }
            Target::Threaded(_) => {
                "Put one emoji reaction on a message in a thread. reply_to is a gateway message id from a block header (for example m42); emoji is the single emoji to react with; every call must name its thread. A reaction is not a message: it adds no text to the conversation."
            }
        }
    }

    fn system_description(&self) -> &str {
        match self.target {
            Target::Fixed(_) => {
                "React with react when a emoji says it better than words; it takes a message id you were shown plus one emoji, and sends no text."
            }
            Target::Threaded(_) => {
                "React with react when an emoji says it better than words, naming the thread like the message tool does; it takes a message id you were shown plus one emoji, and sends no text."
            }
        }
    }

    fn parameters(&self) -> serde_json::Value {
        json!({
          "type": "object",
          "properties": {
            "emoji": {
              "type": "string",
              "description": "The single emoji to react with, for example 👍."
            },
            "reply_to": {
              "type": "string",
              "description": "Gateway id of the message to react to, for example m42, from a block header. Only messages you were shown can be reacted to."
            },
            "thread": {
              "type": "string",
              "description": "Thread id from the runtime context (for example telegram:group:default:-100:topic%3A42). Required when reacting as the router."
            }
          },
          "required": ["emoji", "reply_to"]
        })
    }

    fn call<'a>(
        &'a self,
        args: Self::Args,
        ctx: ToolContext,
    ) -> super::BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let emoji = args.emoji.trim();
            if emoji.is_empty() {
                return Err(anyhow!(
                    "emoji is required: pass the one emoji to react with"
                ));
            }

            let id = message_id_of(&args.reply_to)?;
            let db = ctx
                .db
                .as_ref()
                .ok_or_else(|| anyhow!("cannot react: this session has no gateway database"))?;
            let stored = db.get_event(id).await?.ok_or_else(|| {
                anyhow!(
                    "no message `{}`: only react to ids the runtime context showed you",
                    args.reply_to
                )
            })?;
            let EventOrigin::Platform(platform) = &stored.event.origin else {
                return Err(anyhow!(
                    "message `{}` did not come from a channel, so there is nothing to react to",
                    args.reply_to
                ));
            };

            match &self.target {
                Target::Fixed(sender) => {
                    // A fixed sender only speaks to one chat, and platform ids
                    // are only meaningful inside the chat they came from.
                    if let Some(bound) = ctx.session_key.parse()
                        && platform.target != bound
                    {
                        return Err(anyhow!(
                            "message `{}` belongs to another conversation, so it cannot be reacted to here",
                            args.reply_to
                        ));
                    }

                    let key = sender.reply_key(platform).ok_or_else(|| {
                        anyhow!(
                            "cannot react to message `{}`: this channel has no handle for it",
                            args.reply_to
                        )
                    })?;
                    sender.react(&key, emoji).await?;
                }
                Target::Threaded(outbound) => {
                    let thread = args
                        .thread
                        .filter(|thread| !thread.is_empty())
                        .map(ThreadId::from)
                        .ok_or_else(|| {
                            anyhow!(
                                "thread is required: the router must name the thread it reacts in"
                            )
                        })?;

                    if let Some(db) = ctx.db.as_deref() {
                        crate::tools::scope_access::ScopeAccess::new(db, &ctx.scope)
                            .permits_thread(&thread)
                            .await?;
                    }
                    if db.event_thread(id).await?.as_deref() != Some(thread.as_str()) {
                        return Err(anyhow!(
                            "message `{}` is not in thread `{thread}`",
                            args.reply_to
                        ));
                    }

                    let key = outbound
                        .reply_key(&thread, platform)
                        .await?
                        .ok_or_else(|| {
                            anyhow!(
                                "cannot react to message `{}`: this channel has no handle for it",
                                args.reply_to
                            )
                        })?;
                    outbound.react(&thread, &key, emoji).await?;
                }
            }

            Ok(format!("reacted to {} with {emoji}", args.reply_to))
        })
    }
}

/// Parse a projection message id such as `m42` into the stored event id.
fn message_id_of(text: &str) -> Result<EventId> {
    text.strip_prefix('m')
        .and_then(|digits| digits.parse::<u64>().ok())
        .map(EventId)
        .ok_or_else(|| anyhow!("`{text}` is not a message id like `m42`"))
}
#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::channel::sender::testing::MockChannelSender;
    use crate::channel::{Channel, DeliveryTarget, SessionKey};
    use crate::database::Database;
    use crate::database::events::AppendOutcome;
    use crate::event::{
        ActorRef, Delivery, Envelope, Event, Part, PlatformEvent, PlatformKind, Timestamp,
    };
    use crate::llm::ToolCall;
    use crate::tools::ToolRouter;

    fn telegram_event(chat: &str, message_id: &str) -> Event {
        Event {
            delivery: Delivery::Durable,
            origin: EventOrigin::Platform(Box::new(PlatformEvent {
                kind: PlatformKind::Message,
                target: DeliveryTarget::direct(Channel::Telegram, "default", chat),
                envelope: Envelope {
                    sender: ActorRef::new("u1"),
                    sender_platform_id: "u1".to_string(),
                    sender_name: None,
                    sender_is_bot: false,
                    bot: None,
                    date: Timestamp::now(),
                    edit_date: None,
                    reply_to: None,
                    external_reply: None,
                    quote: None,
                    forward: None,
                    mentions: vec![],
                    reply_markup: None,
                },
                parts: vec![Part::Text {
                    text: "hello".to_string(),
                    entities: vec![],
                }],
                message_id: Some(message_id.to_string()),
                platform_ref: None,
                quote_ref: None,
                thread: None,
                dedup: None,
                raw: None,
            })),
        }
    }

    async fn stored(db: &Arc<Database>, event: &Event) -> EventId {
        match db.append_event(event).await.unwrap() {
            AppendOutcome::Appended(id) => id,
            other => panic!("expected a fresh event, got {other:?}"),
        }
    }

    fn context(db: Arc<Database>, session_key: &str) -> ToolContext {
        let mut ctx = crate::tools::test_context();
        ctx.db = Some(db);
        ctx.session_key = SessionKey::from(session_key);
        ctx
    }

    async fn dispatch(
        ctx: &ToolContext,
        sender: Arc<MockChannelSender>,
        args: serde_json::Value,
    ) -> String {
        let mut router = ToolRouter::new();
        router.register(ReactTool::new(sender)).unwrap();

        router
            .dispatch(
                ctx,
                &ToolCall {
                    call_id: "call_1".to_string(),
                    fn_name: ReactTool::NAME.to_string(),
                    fn_arguments: args,
                    thought_signatures: None,
                },
            )
            .await
            .content
    }

    #[tokio::test]
    async fn a_reaction_reaches_the_channel_by_the_platform_key() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let id = stored(&db, &telegram_event("chat-1", "777")).await;
        let ctx = context(db, "agent:main:telegram:default:direct:chat-1");
        let sender = MockChannelSender::with_reactions();

        let content = dispatch(
            &ctx,
            sender.clone(),
            json!({"reply_to": format!("m{}", id.0), "emoji": "👍"}),
        )
        .await;

        assert_eq!(content, format!("reacted to m{} with 👍", id.0));
        assert_eq!(
            sender.reactions(),
            vec![("777".to_string(), "👍".to_string())]
        );
        // A reaction is not a message: nothing joins the transcript.
        assert!(sender.sent().is_empty());
    }

    #[tokio::test]
    async fn a_message_from_another_conversation_is_not_reactable() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let id = stored(&db, &telegram_event("chat-1", "777")).await;
        let ctx = context(db, "agent:main:telegram:default:direct:chat-2");
        let sender = MockChannelSender::with_reactions();

        let content = dispatch(
            &ctx,
            sender.clone(),
            json!({"reply_to": format!("m{}", id.0), "emoji": "👍"}),
        )
        .await;

        assert_eq!(
            content,
            format!(
                "{{\"error\":\"execution failed: message `m{}` belongs to another conversation, so it cannot be reacted to here\",\"tool\":\"react\"}}",
                id.0
            )
        );
        assert!(sender.reactions().is_empty());
    }

    #[tokio::test]
    async fn an_id_that_was_never_stored_is_rejected() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let ctx = context(db, "agent:main:telegram:default:direct:chat-1");
        let sender = MockChannelSender::with_reactions();

        let content = dispatch(
            &ctx,
            sender.clone(),
            json!({"reply_to": "m99", "emoji": "👍"}),
        )
        .await;

        assert_eq!(
            content,
            "{\"error\":\"execution failed: no message `m99`: only react to ids the runtime context showed you\",\"tool\":\"react\"}"
        );
        assert!(sender.reactions().is_empty());
    }

    #[tokio::test]
    async fn a_bare_number_is_not_a_message_id() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let ctx = context(db, "agent:main:telegram:default:direct:chat-1");
        let sender = MockChannelSender::with_reactions();

        let content = dispatch(
            &ctx,
            sender.clone(),
            json!({"reply_to": "42", "emoji": "👍"}),
        )
        .await;

        assert_eq!(
            content,
            "{\"error\":\"execution failed: `42` is not a message id like `m42`\",\"tool\":\"react\"}"
        );
        assert!(sender.reactions().is_empty());
    }

    #[tokio::test]
    async fn an_empty_emoji_is_rejected_before_the_lookup() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let ctx = context(db, "agent:main:telegram:default:direct:chat-1");
        let sender = MockChannelSender::with_reactions();

        let content = dispatch(
            &ctx,
            sender.clone(),
            json!({"reply_to": "m1", "emoji": " "}),
        )
        .await;

        assert_eq!(
            content,
            "{\"error\":\"execution failed: emoji is required: pass the one emoji to react with\",\"tool\":\"react\"}"
        );
        assert!(sender.reactions().is_empty());
    }
}
