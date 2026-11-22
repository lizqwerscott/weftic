//! The router's outbound seam: send to a thread, not to a fixed chat.
//!
//! Platform sessions still use a bound `ChannelSender`; the router resolves the
//! thread's delivery target per call, because one router serves many threads.

use std::sync::Arc;

use anyhow::{Result, anyhow};

use crate::channel::registry::ChannelRegistry;
use crate::channel::sender::{OutboundFile, ReplyAnchor, SentMessage};
use crate::database::Database;
use crate::event::PlatformEvent;
use crate::thread::ThreadId;
use crate::tools::BoxedFuture;

pub trait Outbound: Send + Sync {
    fn send<'a>(
        &'a self,
        thread: &'a ThreadId,
        text: &'a str,
        reply: Option<&'a ReplyAnchor>,
    ) -> BoxedFuture<'a, Result<SentMessage>>;

    /// How the thread's channel addresses `event` in a quote, or `None` when
    /// that channel cannot address it (no reply handle on the event).
    fn reply_key<'a>(
        &'a self,
        thread: &'a ThreadId,
        event: &'a PlatformEvent,
    ) -> BoxedFuture<'a, Result<Option<String>>>;

    fn edit<'a>(
        &'a self,
        thread: &'a ThreadId,
        message_id: &'a str,
        text: &'a str,
    ) -> BoxedFuture<'a, Result<()>>;

    fn send_file<'a>(
        &'a self,
        thread: &'a ThreadId,
        file: OutboundFile<'a>,
    ) -> BoxedFuture<'a, Result<SentMessage>>;

    /// The largest file the thread's channel takes in one `send_file`, so the
    /// tool can reject an oversized file before reading it.
    fn file_limit<'a>(&'a self, thread: &'a ThreadId) -> BoxedFuture<'a, Result<usize>>;
}

/// Sends through the channel runtime that owns the thread's delivery target.
pub struct ChannelOutbound {
    registry: Arc<ChannelRegistry>,
    database: Arc<Database>,
}

impl ChannelOutbound {
    pub fn new(registry: Arc<ChannelRegistry>, database: Arc<Database>) -> Self {
        Self { registry, database }
    }

    async fn sender(
        &self,
        thread: &ThreadId,
    ) -> Result<Arc<dyn crate::channel::sender::ChannelSender>> {
        let target = self
            .database
            .thread_target(thread)
            .await?
            .ok_or_else(|| anyhow!("unknown thread `{thread}`"))?;
        let runtime = self
            .registry
            .runtime(*target.channel())
            .ok_or_else(|| anyhow!("no runtime for channel `{}`", target.channel()))?;
        runtime
            .sender(&target)
            .ok_or_else(|| anyhow!("channel `{}` has no outbound sender", target.channel()))
    }
}

impl Outbound for ChannelOutbound {
    fn send<'a>(
        &'a self,
        thread: &'a ThreadId,
        text: &'a str,
        reply: Option<&'a ReplyAnchor>,
    ) -> BoxedFuture<'a, Result<SentMessage>> {
        Box::pin(async move {
            let sender = self.sender(thread).await?;
            sender.send_message(text, reply).await
        })
    }

    fn reply_key<'a>(
        &'a self,
        thread: &'a ThreadId,
        event: &'a PlatformEvent,
    ) -> BoxedFuture<'a, Result<Option<String>>> {
        Box::pin(async move {
            let sender = self.sender(thread).await?;
            Ok(sender.reply_key(event))
        })
    }

    fn edit<'a>(
        &'a self,
        thread: &'a ThreadId,
        message_id: &'a str,
        text: &'a str,
    ) -> BoxedFuture<'a, Result<()>> {
        Box::pin(async move {
            let sender = self.sender(thread).await?;
            sender.edit_message(message_id, text).await
        })
    }

    fn send_file<'a>(
        &'a self,
        thread: &'a ThreadId,
        file: OutboundFile<'a>,
    ) -> BoxedFuture<'a, Result<SentMessage>> {
        Box::pin(async move {
            let sender = self.sender(thread).await?;
            if !sender.supports_files() {
                return Err(anyhow!("this channel cannot send files"));
            }
            sender.send_file(file).await
        })
    }

    fn file_limit<'a>(&'a self, thread: &'a ThreadId) -> BoxedFuture<'a, Result<usize>> {
        Box::pin(async move {
            let sender = self.sender(thread).await?;
            Ok(sender.max_file_bytes())
        })
    }
}
