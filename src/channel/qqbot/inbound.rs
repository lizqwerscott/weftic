//! The inbound driver: gateway dispatches in, sessions out.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use tokio::sync::oneshot;
use tracing::{debug, error, info, warn};

use crate::channel::Channel;
use crate::channel::adapter::{ChannelAdapter, RawUpdate};
use crate::channel::qqbot::adapter::QqbotAdapter;
use crate::channel::qqbot::gateway::Gateway;
use crate::channel::qqbot::msgid::MsgIdCache;
use crate::channel::registry::InboundDriver;
use crate::event::{Event, EventOrigin, Part};
use crate::output::{NullSink, OutputSink};
use crate::session::manager::{IngestOutcome, SessionManager};

/// Enough headroom for a burst of dispatches without unbounded buffering.
const DISPATCH_BUFFER: usize = 64;
/// How long one dispatch may keep the gateway busy before it is abandoned.
///
/// Ingest normally takes milliseconds; the guard exists so a wedged await on one
/// dispatch cannot mute the gateway until the next restart.
const INGEST_TIMEOUT: Duration = Duration::from_secs(60);

pub struct QqbotDriver {
    gateway: Arc<Gateway>,
    adapter: QqbotAdapter,
    msgid: Arc<MsgIdCache>,
}

impl QqbotDriver {
    pub fn new(gateway: Arc<Gateway>, adapter: QqbotAdapter, msgid: Arc<MsgIdCache>) -> Self {
        Self {
            gateway,
            adapter,
            msgid,
        }
    }

    /// Normalize one dispatch; a broken frame is logged and skipped.
    pub fn normalize(&self, payload: serde_json::Value) -> Vec<Event> {
        let raw = RawUpdate::new(Channel::QQ, payload);

        match self.adapter.normalize(&raw) {
            Ok(events) => events,
            Err(error) => {
                warn!(target: "qq", "dispatch dropped: {error}");
                Vec::new()
            }
        }
    }
}

impl InboundDriver for QqbotDriver {
    fn run(
        self: Arc<Self>,
        manager: Arc<SessionManager>,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'static>> {
        Box::pin(async move {
            let (dispatches, mut incoming) = tokio::sync::mpsc::channel(DISPATCH_BUFFER);
            let gateway = self.gateway.clone();

            let pump = tokio::spawn(async move { gateway.run(dispatches).await });

            info!(target: "qq", "inbound driver started");

            let sink: Arc<dyn OutputSink> = Arc::new(NullSink);

            while let Some(payload) = incoming.recv().await {
                for event in self.normalize(payload) {
                    info!(target: "qq", "received {}", summarize(&event));
                    self.remember(&event).await;
                    deliver(&manager, event, &sink).await;
                }
            }

            // The gateway loop only exits on a fatal close or a closed
            // channel; surface the first case instead of hanging.
            match pump.await {
                Ok(Ok(())) => Ok(()),
                Ok(Err(error)) => Err(error),
                Err(error) => Err(anyhow::anyhow!("qq gateway task failed: {error}")),
            }
        })
    }
}

impl QqbotDriver {
    /// Remember the inbound message id so the turn can answer it passively.
    async fn remember(&self, event: &Event) {
        let EventOrigin::Platform(platform) = &event.origin else {
            return;
        };
        let Some(message_id) = &platform.message_id else {
            return;
        };

        self.msgid.note(&platform.target, message_id.clone()).await;
    }
}

async fn deliver(manager: &SessionManager, event: Event, sink: &Arc<dyn OutputSink>) {
    let (reply, reply_rx) = oneshot::channel();

    // One dispatch may not mute the gateway: a wedged await is abandoned after
    // the guard, and the next dispatch is taken off the queue.
    let ingested = match tokio::time::timeout(
        INGEST_TIMEOUT,
        manager.ingest(event, sink.clone(), reply),
    )
    .await
    {
        Ok(result) => result,
        Err(_) => {
            error!(
                target: "qq",
                "ingest did not finish within {}s; resuming the gateway",
                INGEST_TIMEOUT.as_secs()
            );
            return;
        }
    };

    match ingested {
        Ok(IngestOutcome::Turn { .. }) => match reply_rx.await {
            Ok(Ok(())) => info!(target: "qq", "turn finished"),
            Ok(Err(error)) => error!(target: "qq", "turn failed: {error:#}"),
            Err(_) => error!(target: "qq", "session task ended before replying"),
        },
        Ok(IngestOutcome::Duplicate { .. }) => {
            debug!(target: "qq", "duplicate dispatch skipped");
        }
        Ok(IngestOutcome::Ignored { .. }) => {
            debug!(target: "qq", "dispatch dropped by the access gate");
        }
        Ok(IngestOutcome::Dispatched { .. }) => {
            debug!(target: "qq", "dispatch queued for the router");
        }
        Ok(IngestOutcome::Command { .. }) => {
            debug!(target: "qq", "command answered directly");
        }
        Err(error) => error!(target: "qq", "ingest failed: {error:#}"),
    }
}

fn summarize(event: &Event) -> String {
    let EventOrigin::Platform(platform) = &event.origin else {
        return "runtime event".to_string();
    };

    let text = platform
        .parts
        .iter()
        .filter_map(|part| match part {
            Part::Text { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join(" ");

    let event_id = platform
        .dedup
        .as_ref()
        .map(|dedup| dedup.platform_event_id.as_str())
        .unwrap_or("-");

    format!(
        "{}:{} dispatch {event_id} `{text}`",
        platform.target.channel(),
        platform.target.target_id()
    )
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::channel::DeliveryTarget;
    use crate::channel::qqbot::api::ApiClient;
    use crate::channel::qqbot::gateway::DEFAULT_INTENTS;
    use crate::channel::qqbot::token::TokenManager;

    fn driver() -> (QqbotDriver, Arc<MsgIdCache>) {
        let api = ApiClient::new(TokenManager::new("app", "secret"));
        let gateway = Gateway::new(api, DEFAULT_INTENTS);
        let msgid = MsgIdCache::new();

        (
            QqbotDriver::new(gateway, QqbotAdapter::new("default"), msgid.clone()),
            msgid,
        )
    }

    async fn ingest_group(driver: &QqbotDriver) -> Vec<Event> {
        let events = driver.normalize(json!({
            "t": "GROUP_AT_MESSAGE_CREATE",
            "d": {
                "id": "msg-1",
                "content": "hi",
                "group_openid": "group-1",
                "author": {"member_openid": "member-1"},
            },
        }));

        for event in &events {
            driver.remember(event).await;
        }

        events
    }

    #[tokio::test]
    async fn a_group_dispatch_is_normalized_and_remembered() {
        let (driver, msgid) = driver();

        let events = ingest_group(&driver).await;

        assert_eq!(events.len(), 1);
        let reply = msgid
            .take(&DeliveryTarget::group(Channel::QQ, "default", "group-1"))
            .await
            .expect("the group window must be open");
        assert_eq!(reply.msg_id, "msg-1");
    }

    #[tokio::test]
    async fn a_broken_dispatch_yields_no_events() {
        let (driver, _) = driver();

        assert!(driver.normalize(json!({"d": {}})).is_empty());
    }
}
