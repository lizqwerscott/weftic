use std::sync::Arc;

use anyhow::{Result, anyhow};
use genai::chat::ToolResponse;
use serde::Deserialize;
use serde_json::json;

use crate::channel::sender::ChannelSender;
use crate::permissions::ToolGroup;
use crate::thread::ThreadId;
use crate::tools::outbound::Outbound;

use super::{Tool, ToolContext};

#[derive(Deserialize)]
pub struct MessageToolArgs {
    action: String,
    text: Option<String>,
    message_id: Option<String>,
    /// Required when the router is the sender: one router speaks to many
    /// threads. Platform sessions have a bound chat and may omit it.
    thread: Option<String>,
}

enum Target {
    Fixed(Arc<dyn ChannelSender>),
    Threaded(Arc<dyn Outbound>),
}

pub struct MessageTool {
    target: Target,
}

impl MessageTool {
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

    /// The fixed prefix of a successful `send` result. The transcript backfill
    /// (§8.3) lifts the platform id out of this exact text, so it must stay
    /// stable.
    pub(crate) const SENT_PREFIX: &str = "sent message ";

    /// Lift the platform message id out of a successful `send` result, for the
    /// transcript backfill (§8.3). `None` for `edit` results and for any other
    /// tool output.
    pub(crate) fn sent_message_id_of(response: &ToolResponse) -> Option<String> {
        if response.fn_name.as_deref() != Some(MessageTool::NAME) {
            return None;
        }

        response
            .content
            .strip_prefix(Self::SENT_PREFIX)
            .filter(|id| !id.is_empty())
            .map(str::to_string)
    }

    fn thread_arg(&self, thread: Option<String>) -> Result<ThreadId> {
        match &self.target {
            Target::Fixed(_) => Ok(ThreadId::from(thread.unwrap_or_default())),
            Target::Threaded(_) => thread
                .filter(|thread| !thread.is_empty())
                .map(ThreadId::from)
                .ok_or_else(|| {
                    anyhow!("thread is required: the router must name the thread it sends to")
                }),
        }
    }
}

impl Tool for MessageTool {
    type Args = MessageToolArgs;
    const NAME: &'static str = "message";
    const GROUP: ToolGroup = ToolGroup::Outbound;

    fn description(&self) -> &str {
        match self.target {
            Target::Fixed(_) => {
                "Send or edit a message in the current conversation. action=send posts text; action=edit replaces the text of the message_id returned by an earlier send. The destination is fixed to the conversation this turn came from; you cannot target another chat."
            }
            Target::Threaded(_) => {
                "Send or edit a message in a thread. action=send posts text to the thread named by thread; action=edit replaces the text of message_id in that thread. Every send must name its thread: you are the only voice, and you serve many threads."
            }
        }
    }

    fn system_description(&self) -> &str {
        match self.target {
            Target::Fixed(_) => {
                "Reply to the user by calling the message tool; on this channel the plain output is a private draft and is never delivered on its own."
            }
            Target::Threaded(_) => {
                "You are the only session allowed to speak. Call the message tool with an explicit thread to reply; plain output is never delivered. Workers report to you instead of speaking."
            }
        }
    }

    fn parameters(&self) -> serde_json::Value {
        json!({
          "type": "object",
          "properties": {
            "action": {
              "type": "string",
              "enum": ["send", "edit"],
              "description": "Use send to post a new message; edit updates a message you already sent."
            },
            "text": {
              "type": "string",
              "description": "Message body. Required for both actions and must be non-empty."
            },
            "message_id": {
              "type": "string",
              "description": "Id returned by an earlier send. Required for edit, ignored for send."
            },
            "thread": {
              "type": "string",
              "description": "Thread id from the runtime context (for example telegram:group:default:-100:topic%3A42). Required when sending as the router."
            }
          },
          "required": ["action", "text"]
        })
    }

    fn call<'a>(
        &'a self,
        args: Self::Args,
        _ctx: ToolContext,
    ) -> super::BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let text = args.text.unwrap_or_default();
            if text.is_empty() {
                return Err(anyhow!("text is empty"));
            }

            match args.action.as_str() {
                "send" => {
                    let sent = match &self.target {
                        Target::Fixed(sender) => sender.send_message(&text).await?,
                        Target::Threaded(outbound) => {
                            let thread = self.thread_arg(args.thread)?;
                            outbound.send(&thread, &text).await?
                        }
                    };
                    Ok(format!("{}{}", Self::SENT_PREFIX, sent.id))
                }
                "edit" => {
                    let message_id = args
                        .message_id
                        .filter(|id| !id.is_empty())
                        .ok_or_else(|| anyhow!("message_id is required for action `edit`"))?;
                    match &self.target {
                        Target::Fixed(sender) => sender.edit_message(&message_id, &text).await?,
                        Target::Threaded(outbound) => {
                            let thread = self.thread_arg(args.thread)?;
                            outbound.edit(&thread, &message_id, &text).await?
                        }
                    }
                    Ok(format!("edited message {message_id}"))
                }
                other => Err(anyhow!(
                    "unknown action `{other}` (expected `send` or `edit`)"
                )),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use genai::chat::{ToolCall, ToolResponse};
    use serde_json::json;

    use super::*;
    use crate::channel::sender::testing::MockChannelSender;
    use crate::channel::sender::{OutboundFile, SentMessage};
    use crate::tools::{BoxedFuture, ToolRouter};

    fn router(sender: Arc<MockChannelSender>) -> ToolRouter {
        let mut router = ToolRouter::new();
        router.register(MessageTool::new(sender)).unwrap();
        router
    }

    async fn call(router: &ToolRouter, args: serde_json::Value) -> ToolResponse {
        router
            .dispatch(
                &crate::tools::test_context(),
                &ToolCall {
                    call_id: "call_1".to_string(),
                    fn_name: MessageTool::NAME.to_string(),
                    fn_arguments: args,
                    thought_signatures: None,
                },
            )
            .await
    }

    async fn dispatch(sender: &Arc<MockChannelSender>, args: serde_json::Value) -> ToolResponse {
        call(&router(sender.clone()), args).await
    }

    #[derive(Default)]
    struct MockOutbound {
        sent: Mutex<Vec<(String, String)>>,
        edits: Mutex<Vec<(String, String, String)>>,
    }

    impl MockOutbound {
        fn new() -> Arc<Self> {
            Arc::new(Self::default())
        }
    }

    impl Outbound for MockOutbound {
        fn send<'a>(
            &'a self,
            thread: &'a ThreadId,
            text: &'a str,
        ) -> BoxedFuture<'a, Result<SentMessage>> {
            Box::pin(async move {
                self.sent
                    .lock()
                    .unwrap()
                    .push((thread.to_string(), text.to_string()));
                Ok(SentMessage::new("out_1"))
            })
        }

        fn edit<'a>(
            &'a self,
            thread: &'a ThreadId,
            message_id: &'a str,
            text: &'a str,
        ) -> BoxedFuture<'a, Result<()>> {
            Box::pin(async move {
                self.edits.lock().unwrap().push((
                    thread.to_string(),
                    message_id.to_string(),
                    text.to_string(),
                ));
                Ok(())
            })
        }

        fn send_file<'a>(
            &'a self,
            _thread: &'a ThreadId,
            _file: OutboundFile<'a>,
        ) -> BoxedFuture<'a, Result<SentMessage>> {
            Box::pin(async move { Err(anyhow!("this mock sends text only")) })
        }

        fn file_limit<'a>(&'a self, _thread: &'a ThreadId) -> BoxedFuture<'a, Result<usize>> {
            Box::pin(async move { Ok(0) })
        }
    }

    #[tokio::test]
    async fn send_delivers_through_the_sender() {
        let sender = MockChannelSender::new();

        let response = dispatch(&sender, json!({"action": "send", "text": "hello there"})).await;

        assert_eq!(response.content, "sent message msg_1");
        assert_eq!(sender.sent().len(), 1);
        assert_eq!(sender.sent()[0].id, "msg_1");
        assert_eq!(sender.sent()[0].text, "hello there");
    }

    #[tokio::test]
    async fn edit_updates_an_existing_message() {
        let sender = MockChannelSender::new();

        let response = dispatch(
            &sender,
            json!({"action": "edit", "message_id": "msg_9", "text": "rewritten"}),
        )
        .await;

        assert_eq!(response.content, "edited message msg_9");
        assert_eq!(
            sender.edits(),
            vec![("msg_9".to_string(), "rewritten".to_string())]
        );
        assert!(sender.sent().is_empty());
    }

    #[tokio::test]
    async fn empty_text_is_rejected_before_reaching_the_sender() {
        let sender = MockChannelSender::new();

        let response = dispatch(&sender, json!({"action": "send", "text": ""})).await;

        assert_eq!(
            response.content,
            r#"{"error":"execution failed: text is empty","tool":"message"}"#
        );
        assert!(sender.sent().is_empty());
    }

    #[tokio::test]
    async fn edit_without_message_id_is_rejected() {
        let sender = MockChannelSender::new();

        let response = dispatch(&sender, json!({"action": "edit", "text": "x"})).await;

        assert_eq!(
            response.content,
            "{\"error\":\"execution failed: message_id is required for action `edit`\",\"tool\":\"message\"}"
        );
        assert!(sender.edits().is_empty());
    }

    #[tokio::test]
    async fn unknown_action_is_rejected() {
        let sender = MockChannelSender::new();

        let response = dispatch(&sender, json!({"action": "delete", "text": "x"})).await;

        assert_eq!(
            response.content,
            "{\"error\":\"execution failed: unknown action `delete` (expected `send` or `edit`)\",\"tool\":\"message\"}"
        );
        assert!(sender.sent().is_empty());
    }

    #[test]
    fn declaration_exposes_the_message_tool_name() {
        let router = router(MockChannelSender::new());

        assert_eq!(router.names(), vec!["message"]);
        assert_eq!(router.declarations()[0].name.as_str(), "message");
    }

    #[test]
    fn sent_message_id_is_lifted_only_from_a_successful_send() {
        let send = ToolResponse::new("call_1", "sent message 42").with_fn_name(MessageTool::NAME);
        assert_eq!(
            MessageTool::sent_message_id_of(&send),
            Some("42".to_string())
        );

        let edit = ToolResponse::new("call_2", "edited message 42").with_fn_name(MessageTool::NAME);
        assert_eq!(MessageTool::sent_message_id_of(&edit), None);

        let other_tool = ToolResponse::new("call_3", "sent message 42").with_fn_name("read");
        assert_eq!(MessageTool::sent_message_id_of(&other_tool), None);

        let empty_id = ToolResponse::new("call_4", "sent message ").with_fn_name(MessageTool::NAME);
        assert_eq!(MessageTool::sent_message_id_of(&empty_id), None);
    }

    #[tokio::test]
    async fn a_threaded_send_names_its_thread() {
        let outbound = MockOutbound::new();
        let mut router = ToolRouter::new();
        router
            .register(MessageTool::threaded(outbound.clone()))
            .unwrap();

        let response = call(
            &router,
            json!({"action": "send", "text": "hi", "thread": "telegram:group:default:-100:topic%3A42"}),
        )
        .await;

        assert_eq!(response.content, "sent message out_1");
        assert_eq!(
            outbound.sent.lock().unwrap().clone(),
            vec![(
                "telegram:group:default:-100:topic%3A42".to_string(),
                "hi".to_string()
            )]
        );
    }

    #[tokio::test]
    async fn a_threaded_send_without_a_thread_is_rejected() {
        let outbound = MockOutbound::new();
        let mut router = ToolRouter::new();
        router
            .register(MessageTool::threaded(outbound.clone()))
            .unwrap();

        let response = call(&router, json!({"action": "send", "text": "hi"})).await;

        assert_eq!(
            response.content,
            "{\"error\":\"execution failed: thread is required: the router must name the thread it sends to\",\"tool\":\"message\"}"
        );
        assert!(outbound.sent.lock().unwrap().is_empty());
    }
}
