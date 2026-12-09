//! Sending a Router reply to the Conversation it answers.
//!
//! The new model addresses a chat by `Conversation`, not by a legacy
//! `ThreadId`. This adapter is the only place that turns that anchor into the
//! channel runtime's `DeliveryTarget`.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

use anyhow::{Result, anyhow, bail};
use tracing::warn;

use crate::channel::registry::ChannelRegistry;
use crate::channel::sender::{ChannelSender, OutboundFile, ReplyAnchor, SendIntent, SentMessage};
use crate::channel::{Channel, DeliveryTarget};
use crate::database::Database;
use crate::database::media::SentMedia;
use crate::event::Timestamp;
use crate::media::MediaStore;
use crate::ticket::{ConversationKind, MessageDirection, MessageRef};
use crate::tools::send_file::{attachment_len, file_name_of, mime_for};

pub type OutboundFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// One sticker that went out, with the row it came from: the cooldown ledger
/// remembers the row, not just the bucket.
#[derive(Debug, Clone)]
pub struct SentSticker {
    pub message: SentMessage,
    pub sticker_id: i64,
}

/// The seam between decision execution and a concrete channel.
pub trait RouterOutbound: Send + Sync {
    fn send<'a>(
        &'a self,
        conversation_id: &'a str,
        text: &'a str,
    ) -> OutboundFuture<'a, Result<SentMessage>>;

    /// Send a reply that quotes the platform message `reply_key`. The default
    /// implementation drops the anchor and sends the text anyway: a transport
    /// that cannot attach a reply still delivers the words.
    fn send_reply<'a>(
        &'a self,
        conversation_id: &'a str,
        text: &'a str,
        _reply_key: Option<&'a str>,
    ) -> OutboundFuture<'a, Result<SentMessage>> {
        self.send(conversation_id, text)
    }

    /// A sender that can show a live draft in the Conversation's chat, when the
    /// transport supports previews at all. `None` means no preview is possible.
    fn draft_sender<'a>(
        &'a self,
        _conversation_id: &'a str,
    ) -> OutboundFuture<'a, Option<Arc<dyn ChannelSender>>> {
        Box::pin(async { None })
    }

    /// Send one workspace file to the Conversation's chat. The default
    /// implementation refuses: a transport that cannot carry attachments (or a
    /// test double) has no destination to give the bytes to.
    fn send_file<'a>(
        &'a self,
        _conversation_id: &'a str,
        _path: &'a Path,
        _caption: Option<&'a str>,
    ) -> OutboundFuture<'a, Result<SentMessage>> {
        Box::pin(async move { bail!("this outbound cannot send files") })
    }

    /// Whether `emotion`'s bucket has a sticker this Conversation could
    /// receive right now. The default says no: a transport that cannot carry a
    /// sticker (or a test double) has nothing to show, so the reply falls back
    /// to the bucket's emoji in its text.
    fn sticker_available<'a>(
        &'a self,
        _conversation_id: &'a str,
        _emotion: &'a str,
    ) -> OutboundFuture<'a, Result<bool>> {
        Box::pin(async { Ok(false) })
    }

    /// Send one sticker from `emotion`'s bucket as its own message. `None`
    /// means the bucket had nothing to send. The default refuses.
    fn send_sticker<'a>(
        &'a self,
        _conversation_id: &'a str,
        _emotion: &'a str,
    ) -> OutboundFuture<'a, Result<Option<SentSticker>>> {
        Box::pin(async move { bail!("this outbound cannot send stickers") })
    }
}

/// Sends through whichever runtime owns the Conversation's source.
pub struct ChannelRouterOutbound {
    registry: Arc<ChannelRegistry>,
    database: Arc<Database>,
    media: Arc<MediaStore>,
}

impl ChannelRouterOutbound {
    pub fn new(
        registry: Arc<ChannelRegistry>,
        database: Arc<Database>,
        media: Arc<MediaStore>,
    ) -> Self {
        Self {
            registry,
            database,
            media,
        }
    }

    /// Turn a Conversation into the chat its source runtime delivers into.
    async fn route(&self, conversation_id: &str) -> Result<(String, Channel, DeliveryTarget)> {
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
        Ok((conversation.source, channel, target))
    }

    fn sender(&self, channel: Channel, target: &DeliveryTarget) -> Result<Arc<dyn ChannelSender>> {
        let runtime = self
            .registry
            .runtime(channel)
            .ok_or_else(|| anyhow!("no runtime for channel {channel}"))?;
        runtime
            .sender(target)
            .ok_or_else(|| anyhow!("channel {channel} has no outbound sender"))
    }

    async fn deliver(
        &self,
        conversation_id: &str,
        text: &str,
        reply_key: Option<&str>,
    ) -> Result<SentMessage> {
        let (_source, channel, target) = self.route(conversation_id).await?;
        let anchor = reply_key.map(ReplyAnchor::new);
        let result = self
            .sender(channel, &target)?
            .send_message(text, anchor.as_ref())
            .await;
        if let Err(error) = &result
            && crate::ticket::outbox::failure_kind(error)
                == crate::ticket::outbox::FailureKind::NoPermission
        {
            warn!(
                target: "outbound",
                "conversation {conversation_id} refused the message: {error:#}"
            );
        }
        result
    }

    async fn deliver_file(
        &self,
        conversation_id: &str,
        path: &Path,
        caption: Option<&str>,
    ) -> Result<SentMessage> {
        let (source, channel, target) = self.route(conversation_id).await?;
        let sender = self.sender(channel, &target)?;
        let file_name = file_name_of(path)?;
        let mime = mime_for(&file_name);
        let len = attachment_len(path, sender.max_file_bytes())?;
        let file = OutboundFile::from_path(path, len, &file_name)
            .with_mime(mime)
            .with_caption(caption.filter(|caption| !caption.is_empty()));
        let sent = sender.send_file(file).await?;

        // Keep the ledger row the WebUI lists and pruning consults, like the
        // interactive send_file tool does.
        let id = format!("out-{}", sent.id);
        let path_text = path.display().to_string();
        let record = SentMedia {
            id: &id,
            thread_id: None,
            channel: &source,
            file_name: &file_name,
            mime,
            size: len,
            path: &path_text,
        };
        if let Err(error) = self.database.record_media_sent(record).await {
            warn!(target: "media", "recording sent file {file_name} failed: {error:#}");
        }

        Ok(sent)
    }

    /// The stickers `emotion` can offer this chat right now: oldest sent first,
    /// skipping rows whose bytes are gone or too big for the channel. Empty
    /// means this reply gets the bucket's emoji in its text instead.
    async fn sticker_picks(
        &self,
        source: &str,
        sender: &Arc<dyn ChannelSender>,
        emotion: &str,
        scope: &str,
    ) -> Result<Vec<(PathBuf, u64, i64, Option<String>)>> {
        let native = sender.supports_stickers();
        // Without native stickers the picture travels as a photo, so the file
        // cap is the one that applies; with them the platform's sticker cap is.
        let cap = if native {
            sender.max_sticker_bytes()
        } else {
            sender.max_file_bytes()
        };
        // A Conversation gets a fresh picture every time: the one it saw last
        // sits out a cooldown. A bucket too small to honour that falls back to
        // the plain rotation, because a repeated sticker beats no sticker.
        let now = Timestamp::now().as_millis();
        let mut records = self
            .database
            .pick_sticker_for_reply(source, emotion, native, scope, 8, now)
            .await?;
        if records.is_empty() {
            records = self
                .database
                .pick_stickers(source, emotion, native, 8)
                .await?;
        }
        let mut picks = Vec::new();
        for record in records {
            let Ok(path) = self.media.resolve(&record.handle) else {
                continue;
            };
            if !path.is_file() {
                continue;
            }
            let Ok(len) = attachment_len(&path, cap) else {
                continue;
            };
            picks.push((path, len, record.id, record.mime));
        }
        Ok(picks)
    }
}

impl RouterOutbound for ChannelRouterOutbound {
    fn send<'a>(
        &'a self,
        conversation_id: &'a str,
        text: &'a str,
    ) -> OutboundFuture<'a, Result<SentMessage>> {
        Box::pin(self.deliver(conversation_id, text, None))
    }

    fn send_reply<'a>(
        &'a self,
        conversation_id: &'a str,
        text: &'a str,
        reply_key: Option<&'a str>,
    ) -> OutboundFuture<'a, Result<SentMessage>> {
        Box::pin(self.deliver(conversation_id, text, reply_key))
    }

    fn draft_sender<'a>(
        &'a self,
        conversation_id: &'a str,
    ) -> OutboundFuture<'a, Option<Arc<dyn ChannelSender>>> {
        Box::pin(async move {
            let (_source, channel, target) = match self.route(conversation_id).await {
                Ok(route) => route,
                Err(error) => {
                    warn!(
                        target: "outbound",
                        "conversation {conversation_id} cannot show a draft: {error:#}"
                    );
                    return None;
                }
            };
            match self.sender(channel, &target) {
                Ok(sender) if sender.supports_drafts() => Some(sender),
                _ => None,
            }
        })
    }

    fn send_file<'a>(
        &'a self,
        conversation_id: &'a str,
        path: &'a Path,
        caption: Option<&'a str>,
    ) -> OutboundFuture<'a, Result<SentMessage>> {
        Box::pin(self.deliver_file(conversation_id, path, caption))
    }

    fn sticker_available<'a>(
        &'a self,
        conversation_id: &'a str,
        emotion: &'a str,
    ) -> OutboundFuture<'a, Result<bool>> {
        Box::pin(async move {
            let (source, channel, target) = self.route(conversation_id).await?;
            let sender = self.sender(channel, &target)?;
            Ok(!self
                .sticker_picks(&source, &sender, emotion, conversation_id)
                .await?
                .is_empty())
        })
    }

    fn send_sticker<'a>(
        &'a self,
        conversation_id: &'a str,
        emotion: &'a str,
    ) -> OutboundFuture<'a, Result<Option<SentSticker>>> {
        Box::pin(async move {
            let (source, channel, target) = self.route(conversation_id).await?;
            let sender = self.sender(channel, &target)?;
            let Some((path, len, id, mime)) = self
                .sticker_picks(&source, &sender, emotion, conversation_id)
                .await?
                .into_iter()
                .next()
            else {
                return Ok(None);
            };
            let file_name = file_name_of(&path)?;
            let mime = mime.as_deref().or_else(|| mime_for(&file_name));
            let file = OutboundFile::from_path(&path, len, &file_name)
                .with_mime(mime)
                .with_intent(SendIntent::Sticker);
            let sent = sender.send_file(file).await?;
            self.database.mark_sticker_sent(id).await?;
            let now = Timestamp::now().as_millis();
            self.database
                .record_sticker_send(conversation_id, emotion, Some(&sent.id), Some(id), now)
                .await?;
            Ok(Some(SentSticker {
                message: sent,
                sticker_id: id,
            }))
        })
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
