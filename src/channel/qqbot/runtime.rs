//! The QQ channel runtime: capabilities, senders, and the inbound driver.

use std::sync::Arc;

use crate::channel::DeliveryTarget;
use crate::channel::capabilities::{ChannelCapabilities, ReplyMode, StreamMode, TextFormat};
use crate::channel::qqbot::adapter::QqbotAdapter;
use crate::channel::qqbot::api::ApiClient;
use crate::channel::qqbot::gateway::Gateway;
use crate::channel::qqbot::inbound::QqbotDriver;
use crate::channel::qqbot::media::QqbotMediaFetcher;
use crate::channel::qqbot::msgid::MsgIdCache;
use crate::channel::qqbot::send::QqbotSender;
use crate::channel::registry::{ChannelRuntime, InboundDriver};
use crate::channel::sender::ChannelSender;
use crate::media::MediaFetcher;

pub struct QqbotRuntime {
    api: Arc<ApiClient>,
    gateway: Arc<Gateway>,
    msgid: Arc<MsgIdCache>,
    account_id: String,
    max_attempts: u32,
    markdown: bool,
}

impl QqbotRuntime {
    pub fn new(
        api: Arc<ApiClient>,
        gateway: Arc<Gateway>,
        account_id: impl Into<String>,
        max_attempts: u32,
        markdown: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            api,
            gateway,
            msgid: MsgIdCache::new(),
            account_id: account_id.into(),
            max_attempts,
            markdown,
        })
    }

    pub fn adapter(&self) -> QqbotAdapter {
        QqbotAdapter::new(self.account_id.clone())
    }
}

impl ChannelRuntime for QqbotRuntime {
    fn capabilities(&self) -> ChannelCapabilities {
        let format = if self.markdown {
            TextFormat::Markdown
        } else {
            TextFormat::Plain
        };
        ChannelCapabilities::new(StreamMode::Off, ReplyMode::MessageTool).with_format(format)
    }

    fn sender(&self, target: &DeliveryTarget) -> Option<Arc<dyn ChannelSender>> {
        Some(Arc::new(QqbotSender::new(
            self.api.clone(),
            target.clone(),
            self.msgid.clone(),
            self.max_attempts,
            self.markdown,
        )))
    }

    fn media_fetcher(&self) -> Option<Arc<dyn MediaFetcher>> {
        Some(Arc::new(QqbotMediaFetcher::new()))
    }

    fn inbound(&self) -> Option<Arc<dyn InboundDriver>> {
        Some(Arc::new(QqbotDriver::new(
            self.gateway.clone(),
            self.adapter(),
            self.msgid.clone(),
        )))
    }
}
