//! Sending a Router reply to the Conversation it answers.
//!
//! The new model addresses a chat by `Conversation`, not by a legacy
//! `ThreadId`. This adapter is the only place that turns that anchor into the
//! channel runtime's `DeliveryTarget`.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use anyhow::{Result, anyhow, bail};

use crate::channel::registry::ChannelRegistry;
use crate::channel::sender::SentMessage;
use crate::channel::{Channel, DeliveryTarget};
use crate::database::Database;
use crate::ticket::{ConversationKind, MessageDirection, MessageRef};

pub type OutboundFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The seam between decision execution and a concrete channel.
pub trait RouterOutbound: Send + Sync {
    fn send<'a>(
        &'a self,
        conversation_id: &'a str,
        text: &'a str,
    ) -> OutboundFuture<'a, Result<SentMessage>>;
}

/// Sends through whichever runtime owns the Conversation's source.
pub struct ChannelRouterOutbound {
    registry: Arc<ChannelRegistry>,
    database: Arc<Database>,
}

impl ChannelRouterOutbound {
    pub fn new(registry: Arc<ChannelRegistry>, database: Arc<Database>) -> Self {
        Self { registry, database }
    }

    async fn deliver(&self, conversation_id: &str, text: &str) -> Result<SentMessage> {
        let conversation = self
            .database
            .load_conversation(conversation_id)
            .await?
            .ok_or_else(|| anyhow!("conversation {conversation_id} does not exist"))?;
        let channel = Channel::parse(&conversation.source).ok_or_else(|| {
            anyhow!(
                "conversation {conversation_id} names unknown channel {}",
                conversation.source
            )
        })?;
        let target = match conversation.kind {
            ConversationKind::Dm => DeliveryTarget::direct(
                channel,
                conversation.account.clone(),
                conversation.external_id.clone(),
            ),
            ConversationKind::Group => DeliveryTarget::group(
                channel,
                conversation.account.clone(),
                conversation.external_id.clone(),
            ),
            ConversationKind::Pr | ConversationKind::Email => {
                bail!("conversation {conversation_id} is not a chat")
            }
        };
        let runtime = self
            .registry
            .runtime(channel)
            .ok_or_else(|| anyhow!("no runtime for channel {channel}"))?;
        let sender = runtime
            .sender(&target)
            .ok_or_else(|| anyhow!("channel {channel} has no outbound sender"))?;
        sender.send_message(text, None).await
    }
}

impl RouterOutbound for ChannelRouterOutbound {
    fn send<'a>(
        &'a self,
        conversation_id: &'a str,
        text: &'a str,
    ) -> OutboundFuture<'a, Result<SentMessage>> {
        Box::pin(self.deliver(conversation_id, text))
    }
}

/// Build the outbound row for a Router message. `thread_id` is recorded only
/// when the batch resolved the reply to exactly one Thread; it never selects
/// the send target.
pub fn outbound_ref(
    conversation_id: &str,
    message_id: &str,
    thread_id: Option<&str>,
    at: i64,
) -> Result<MessageRef> {
    let mut reference =
        MessageRef::new(conversation_id, message_id, MessageDirection::Outbound, at)?;
    if let Some(thread_id) = thread_id {
        reference = reference.in_thread(thread_id);
    }
    Ok(reference)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outbound_ref_keeps_the_reply_thread_when_there_is_one() {
        let reference = outbound_ref("c1", "99", Some("th1"), 10).unwrap();
        assert_eq!(reference.direction, MessageDirection::Outbound);
        assert_eq!(reference.thread_id.as_deref(), Some("th1"));
    }

    #[test]
    fn outbound_ref_can_have_no_thread() {
        let reference = outbound_ref("c1", "99", None, 10).unwrap();
        assert_eq!(reference.thread_id, None);
    }
}
