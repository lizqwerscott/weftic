//! The outbound sender: one QQ message at a time, inside the passive window
//! when an inbound message is still answerable.

use std::sync::Arc;

use anyhow::Result;
use tokio::time::sleep;
use tracing::warn;

use crate::channel::DeliveryTarget;
use crate::channel::qqbot::api::{ApiClient, message_body};
use crate::channel::qqbot::msgid::MsgIdCache;
use crate::channel::sender::{BoxedSendFuture, ChannelSender, SentMessage};

/// QQ rejects longer content; anything longer is split into several messages.
pub const MAX_MESSAGE_CHARS: usize = 4000;

const RETRY_BACKOFF: std::time::Duration = std::time::Duration::from_secs(1);

pub struct QqbotSender {
    api: Arc<ApiClient>,
    target: DeliveryTarget,
    msgid: Arc<MsgIdCache>,
    max_attempts: u32,
}

impl QqbotSender {
    pub fn new(
        api: Arc<ApiClient>,
        target: DeliveryTarget,
        msgid: Arc<MsgIdCache>,
        max_attempts: u32,
    ) -> Self {
        Self {
            api,
            target,
            msgid,
            max_attempts,
        }
    }
}

impl ChannelSender for QqbotSender {
    fn send_message<'a>(&'a self, text: &'a str) -> BoxedSendFuture<'a, Result<SentMessage>> {
        Box::pin(async move {
            let chunks = split_text(text);

            if chunks.is_empty() {
                anyhow::bail!("refusing to send an empty qq message");
            }

            let mut last = None;

            for chunk in chunks {
                // Take one passive slot per message: each chunk is a reply to
                // the same inbound message, and QQ allows a handful of those.
                let passive = self.msgid.take(&self.target).await;
                let body = message_body(&chunk, passive.as_ref());

                last = Some(self.post(body).await?);
            }

            last.ok_or_else(|| anyhow::anyhow!("refusing to send an empty qq message"))
        })
    }

    fn edit_message<'a>(
        &'a self,
        _message_id: &'a str,
        _text: &'a str,
    ) -> BoxedSendFuture<'a, Result<()>> {
        Box::pin(async move { anyhow::bail!("qq does not support editing messages") })
    }
}

impl QqbotSender {
    async fn post(&self, body: serde_json::Value) -> Result<SentMessage> {
        let mut attempt = 0;

        loop {
            match self.api.send_message(&self.target, &body).await {
                Ok(sent) => return Ok(sent),
                Err(error) if error.retryable && attempt + 1 < self.max_attempts => {
                    attempt += 1;
                    warn!(
                        target: "qq",
                        "send failed (attempt {attempt}/{}): {}",
                        self.max_attempts,
                        error
                    );
                    sleep(RETRY_BACKOFF).await;
                }
                Err(error) => return Err(error.source),
            }
        }
    }
}

/// Split on character boundaries, never exceeding `MAX_MESSAGE_CHARS`.
pub fn split_text(text: &str) -> Vec<String> {
    let mut chunks = Vec::new();
    let mut current = String::new();

    for character in text.chars() {
        current.push(character);

        if current.chars().count() == MAX_MESSAGE_CHARS {
            chunks.push(std::mem::take(&mut current));
        }
    }

    if !current.is_empty() {
        chunks.push(current);
    }

    chunks
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_short_message_is_a_single_chunk() {
        assert_eq!(split_text("hi"), vec!["hi".to_string()]);
    }

    #[test]
    fn an_empty_message_has_no_chunks() {
        assert!(split_text("").is_empty());
    }

    #[test]
    fn a_long_message_splits_on_character_boundaries() {
        let text = "é".repeat(MAX_MESSAGE_CHARS + 5);
        let chunks = split_text(&text);

        assert_eq!(chunks.len(), 2);
        assert_eq!(chunks[0].chars().count(), MAX_MESSAGE_CHARS);
        assert_eq!(chunks[1].chars().count(), 5);
    }

    #[test]
    fn splitting_preserves_every_character() {
        let text = "a".repeat(MAX_MESSAGE_CHARS * 2 + 1);

        assert_eq!(split_text(&text).concat(), text);
    }
}
