//! The telegram channel runtime: registers telegram with the channel registry
//! and ties the outbound sender and inbound poller to one shared client.

use std::sync::Arc;

use crate::channel::DeliveryTarget;
use crate::channel::capabilities::{ChannelCapabilities, ReplyMode, StreamMode, TextFormat};
use crate::channel::draft::DraftRegistry;
use crate::channel::registry::{ChannelRuntime, InboundDriver};
use crate::channel::sender::ChannelSender;
use crate::channel::telegram::client::{BotMe, TelegramClient};
use crate::channel::telegram::poll::TelegramPoller;
use crate::channel::telegram::send::TelegramSender;
use crate::event::MediaHandle;
use crate::media::{BoxedFetchFuture, MediaClass, MediaFetcher};

/// Downloads Telegram media by `file_id`.
pub struct TelegramMediaFetcher {
    client: Arc<TelegramClient>,
}

impl TelegramMediaFetcher {
    pub fn new(client: Arc<TelegramClient>) -> Self {
        Self { client }
    }
}

impl MediaFetcher for TelegramMediaFetcher {
    fn fetch<'a>(
        &'a self,
        handle: &MediaHandle,
        _class: MediaClass,
    ) -> BoxedFetchFuture<'a, anyhow::Result<Vec<u8>>> {
        let file_id = handle.0.clone();

        Box::pin(async move {
            let file_path = self.client.get_file(&file_id).await?;
            self.client.download_file(&file_path).await
        })
    }
}

pub struct TelegramRuntime {
    client: Arc<TelegramClient>,
    account_id: String,
    bot: BotMe,
    max_attempts: u32,
    /// One registry for the channel: senders publish drafts here and the
    /// poller marks them stopped, which is the only way those two sides meet.
    drafts: Arc<DraftRegistry>,
    /// Whether drafts offer a stop button. Off unless the config asks for it.
    stop_button: bool,
}

impl TelegramRuntime {
    pub fn new(
        client: Arc<TelegramClient>,
        account_id: impl Into<String>,
        bot: BotMe,
        max_attempts: u32,
    ) -> Self {
        Self {
            client,
            account_id: account_id.into(),
            bot,
            max_attempts,
            drafts: DraftRegistry::new(),
            stop_button: false,
        }
    }

    /// Offer the reader a stop button on the draft. Off by default: pressing it
    /// cancels one reply rather than the turn, so it is a choice, not a default.
    pub fn with_stop_button(mut self, stop_button: bool) -> Self {
        self.stop_button = stop_button;
        self
    }
}

impl ChannelRuntime for TelegramRuntime {
    fn capabilities(&self) -> ChannelCapabilities {
        // The send path always posts `rich_message.markdown`, so the model may
        // write GFM; declaring it here is what lets the prompt say so.
        ChannelCapabilities::new(StreamMode::Off, ReplyMode::MessageTool)
            .with_format(TextFormat::Rich)
    }

    fn sender(&self, target: &DeliveryTarget) -> Option<Arc<dyn ChannelSender>> {
        // The button and the registry are the same switch: without one the
        // other has nothing to do.
        let mut sender =
            TelegramSender::new(self.client.clone(), target.target_id(), self.max_attempts);
        if self.stop_button {
            sender = sender.with_drafts(self.drafts.clone());
        }

        Some(Arc::new(sender))
    }

    fn inbound(&self) -> Option<Arc<dyn InboundDriver>> {
        let mut poller =
            TelegramPoller::new(self.client.clone(), self.account_id.clone(), &self.bot);
        if self.stop_button {
            poller = poller.with_drafts(self.drafts.clone());
        }

        Some(Arc::new(poller))
    }

    fn media_fetcher(&self) -> Option<Arc<dyn MediaFetcher>> {
        Some(Arc::new(TelegramMediaFetcher::new(self.client.clone())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::Channel;

    fn bot() -> BotMe {
        BotMe {
            id: 1,
            username: None,
            ..Default::default()
        }
    }

    fn runtime() -> TelegramRuntime {
        TelegramRuntime::new(Arc::new(TelegramClient::new("token")), "default", bot(), 3)
    }

    #[test]
    fn telegram_runtime_streams_off_and_delivers_via_the_message_tool() {
        assert_eq!(
            runtime().capabilities(),
            ChannelCapabilities::new(StreamMode::Off, ReplyMode::MessageTool)
                .with_format(TextFormat::Rich)
        );
    }

    #[test]
    fn telegram_runtime_has_a_sender_for_a_target() {
        let target = DeliveryTarget::direct(Channel::Telegram, "default", "123456");

        assert!(runtime().sender(&target).is_some());
    }

    #[test]
    fn telegram_runtime_has_an_inbound_driver() {
        assert!(runtime().inbound().is_some());
    }

    #[test]
    fn telegram_runtime_has_a_media_fetcher() {
        assert!(runtime().media_fetcher().is_some());
    }
}
