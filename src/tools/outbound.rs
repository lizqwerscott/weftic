//! The router's outbound seam: send to a thread, not to a fixed chat.
//!
//! Platform sessions still use a bound `ChannelSender`; the router resolves the
//! thread's delivery target per call, because one router serves many threads.

use std::sync::Arc;

use anyhow::{Result, anyhow};

use crate::channel::registry::ChannelRegistry;
use crate::channel::sender::SentMessage;
use crate::database::Database;
use crate::thread::ThreadId;
use crate::tools::BoxedFuture;

pub trait Outbound: Send + Sync {
    fn send<'a>(
        &'a self,
        thread: &'a ThreadId,
        text: &'a str,
    ) -> BoxedFuture<'a, Result<SentMessage>>;

    fn edit<'a>(
        &'a self,
        thread: &'a ThreadId,
        message_id: &'a str,
        text: &'a str,
    ) -> BoxedFuture<'a, Result<()>>;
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
    ) -> BoxedFuture<'a, Result<SentMessage>> {
        Box::pin(async move {
            let sender = self.sender(thread).await?;
            sender.send_message(text).await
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
}
