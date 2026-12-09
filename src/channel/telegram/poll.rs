//! Telegram long-poll transport.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use serde_json::Value;
use tokio::sync::oneshot;
use tracing::{debug, error, info, warn};

use crate::channel::Channel;
use crate::channel::adapter::{ChannelAdapter, RawUpdate};
use crate::channel::draft::DraftRegistry;
use crate::channel::registry::InboundDriver;
use crate::channel::telegram::TelegramAdapter;
use crate::channel::telegram::client::{BotMe, Envelope, TelegramClient};
use crate::event::{Event, EventOrigin, Part};
use crate::output::{NullSink, OutputSink};
use crate::session::manager::{IngestOutcome, SessionManager};

/// Long-poll timeout handed to Telegram, in seconds.
const POLL_TIMEOUT_SECS: u32 = 30;
/// Backoff after a failed poll before trying again.
const ERROR_BACKOFF: Duration = Duration::from_secs(5);
/// How long one update may keep the poller busy before it is abandoned.
///
/// Ingest normally takes milliseconds; the guard exists so a wedged await on one
/// update cannot mute the channel until the next restart.
const INGEST_TIMEOUT: Duration = Duration::from_secs(60);

pub type BoxedUpdatesFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub trait UpdateSource: Send + Sync {
    fn get_updates(&self, offset: i32) -> BoxedUpdatesFuture<'_, Result<Vec<Value>>>;
}

pub struct TelegramUpdates {
    client: Arc<TelegramClient>,
}

impl TelegramUpdates {
    pub fn new(client: Arc<TelegramClient>) -> Self {
        Self { client }
    }
}

impl UpdateSource for TelegramUpdates {
    fn get_updates(&self, offset: i32) -> BoxedUpdatesFuture<'_, Result<Vec<Value>>> {
        Box::pin(async move {
            let body = self
                .client
                .get(
                    "getUpdates",
                    &[
                        ("offset", offset.to_string()),
                        ("timeout", POLL_TIMEOUT_SECS.to_string()),
                    ],
                )
                .await?;

            parse_updates(&body)
        })
    }
}

pub struct TelegramPoller {
    source: Arc<dyn UpdateSource>,
    adapter: TelegramAdapter,
    /// Set when the sender shares its registry: a stop press names a draft id,
    /// and this is where that id is marked stopped.
    drafts: Option<Arc<DraftRegistry>>,
}

impl TelegramPoller {
    pub fn new(client: Arc<TelegramClient>, account_id: impl Into<String>, bot: &BotMe) -> Self {
        Self::with_source(Arc::new(TelegramUpdates::new(client)), account_id, bot)
    }

    pub fn with_source(
        source: Arc<dyn UpdateSource>,
        account_id: impl Into<String>,
        bot: &BotMe,
    ) -> Self {
        Self {
            source,
            adapter: TelegramAdapter::new(account_id, bot),
            drafts: None,
        }
    }

    /// Share the registry the sender fills. Without it a stop press still
    /// arrives, but no draft is waiting to hear it.
    pub fn with_drafts(mut self, drafts: Arc<DraftRegistry>) -> Self {
        self.drafts = Some(drafts);
        self
    }

    pub fn normalize_batch(&self, updates: &[Value]) -> Vec<Event> {
        let mut events = Vec::new();

        for update in updates {
            // A stop press is about a draft, not a bot message: it carries no
            // sender and no content, so it must not become an event.
            if is_draft_stop(update) {
                continue;
            }

            let raw = RawUpdate::new(Channel::Telegram, update.clone());
            match self.adapter.normalize(&raw) {
                Ok(mut produced) => events.append(&mut produced),
                Err(error) => warn!(target: "telegram", "update dropped: {error}"),
            }
        }

        events
    }

    pub async fn poll_once(&self, offset: i32) -> Result<(i32, Vec<Event>)> {
        let updates = self.source.get_updates(offset).await?;

        if updates.is_empty() {
            return Ok((offset, Vec::new()));
        }

        debug!(
            target: "telegram",
            "poll returned {} update(s): {}",
            updates.len(),
            updates
                .iter()
                .filter_map(update_id)
                .map(|id| id.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        );

        let next = next_offset(&updates, offset);
        self.apply_draft_stops(&updates);
        Ok((next, self.normalize_batch(&updates)))
    }

    /// Mark the drafts a reader stopped. The press is only meaningful to the
    /// tool that is writing that draft, so nothing is delivered.
    fn apply_draft_stops(&self, updates: &[Value]) {
        let Some(drafts) = self.drafts.as_ref() else {
            return;
        };

        for update in updates {
            let Some(stop) = update.get("message_generation_stopped") else {
                continue;
            };
            let Some(id) = stop
                .get("draft_id")
                .and_then(Value::as_u64)
                .and_then(|id| u32::try_from(id).ok())
            else {
                warn!(target: "telegram", "draft stop without a usable draft_id: {stop}");
                continue;
            };

            if drafts.stop(id) {
                info!(target: "telegram", "reader stopped draft {id}");
            } else {
                debug!(target: "telegram", "stop for a draft nobody is writing: {id}");
            }
        }
    }
}

/// Whether this update says the reader pressed stop on a draft.
fn is_draft_stop(update: &Value) -> bool {
    update.get("message_generation_stopped").is_some()
}

impl InboundDriver for TelegramPoller {
    fn run(
        self: Arc<Self>,
        manager: Arc<SessionManager>,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'static>> {
        Box::pin(async move {
            let mut offset: i32 = 0;
            let sink: Arc<dyn OutputSink> = Arc::new(NullSink);

            info!(target: "telegram", "poller started");

            loop {
                match self.poll_once(offset).await {
                    Ok((next, events)) => {
                        offset = next;
                        for event in events {
                            info!(target: "telegram", "received {}", summarize(&event));
                            deliver(&manager, event, &sink).await;
                        }
                    }
                    Err(error) => {
                        warn!(target: "telegram", "poll failed: {error:#}");
                        tokio::time::sleep(ERROR_BACKOFF).await;
                    }
                }
            }
        })
    }
}

async fn deliver(manager: &SessionManager, event: Event, sink: &Arc<dyn OutputSink>) {
    let (reply, reply_rx) = oneshot::channel();

    let ingested = match tokio::time::timeout(
        INGEST_TIMEOUT,
        manager.ingest(event, sink.clone(), reply),
    )
    .await
    {
        Ok(result) => result,
        Err(_) => {
            error!(
                target: "telegram",
                "ingest did not finish within {}s; resuming the poll",
                INGEST_TIMEOUT.as_secs()
            );
            return;
        }
    };

    match ingested {
        Ok(IngestOutcome::Turn { .. }) => match reply_rx.await {
            Ok(Ok(())) => info!(target: "telegram", "turn finished"),
            Ok(Err(error)) => error!(target: "telegram", "turn failed: {error:#}"),
            Err(_) => error!(target: "telegram", "session task ended before replying"),
        },
        Ok(IngestOutcome::Duplicate { .. }) => {
            debug!(target: "telegram", "duplicate update skipped");
        }
        Ok(IngestOutcome::Ignored { .. }) => {
            debug!(target: "telegram", "update dropped by the access gate");
        }
        Ok(IngestOutcome::Dispatched { .. }) => {
            debug!(target: "telegram", "update queued for the router");
        }
        Ok(IngestOutcome::Command { .. }) => {
            debug!(target: "telegram", "command answered directly");
        }
        Err(error) => error!(target: "telegram", "ingest failed: {error:#}"),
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
        "{}:{} update {event_id} `{text}`",
        platform.target.channel(),
        platform.target.target_id()
    )
}

fn next_offset(updates: &[Value], current: i32) -> i32 {
    updates
        .iter()
        .filter_map(update_id)
        .max()
        .map(|highest| highest.saturating_add(1) as i32)
        .unwrap_or(current)
}

fn update_id(update: &Value) -> Option<i64> {
    update.get("update_id").and_then(Value::as_i64)
}

fn parse_updates(body: &str) -> Result<Vec<Value>> {
    let result = Envelope::<Vec<Value>>::decode("getUpdates", body)?.into_result("getUpdates")?;

    Ok(result.unwrap_or_default())
}

#[cfg(test)]
pub mod testing {
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use super::*;

    pub struct ScriptedUpdates {
        batches: Mutex<VecDeque<Result<Vec<Value>>>>,
        offsets: Mutex<Vec<i32>>,
    }

    impl ScriptedUpdates {
        pub fn new(batches: Vec<Result<Vec<Value>>>) -> Arc<Self> {
            Arc::new(Self {
                batches: Mutex::new(batches.into()),
                offsets: Mutex::new(Vec::new()),
            })
        }

        pub fn offsets(&self) -> Vec<i32> {
            self.offsets.lock().unwrap().clone()
        }
    }

    impl UpdateSource for ScriptedUpdates {
        fn get_updates(&self, offset: i32) -> BoxedUpdatesFuture<'_, Result<Vec<Value>>> {
            Box::pin(async move {
                self.offsets.lock().unwrap().push(offset);
                self.batches
                    .lock()
                    .unwrap()
                    .pop_front()
                    .expect("ScriptedUpdates has no more scripted batches")
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::path::PathBuf;

    use anyhow::anyhow;
    use serde_json::json;

    use super::testing::ScriptedUpdates;
    use super::*;
    use crate::access::AccessPolicy;
    use crate::agent_engine::AgentEngine;
    use crate::channel::DeliveryTarget;
    use crate::channel::capabilities::{ChannelCapabilities, ReplyMode, StreamMode};
    use crate::channel::registry::{ChannelRegistry, ChannelRuntime};
    use crate::channel::sender::ChannelSender;
    use crate::channel::sender::testing::{MockChannelSender, MockMessage};
    use crate::clock::Clock;
    use crate::config::channel::ChannelTemplates;
    use crate::config::model_provider::testing::{ScriptedModel, text_events, tool_call_events};
    use crate::config::system_prompt::SystemPromptConfig;
    use crate::database::Database;
    use crate::event::{EventOrigin, MediaHandle};
    use crate::media::{BoxedFetchFuture, MediaClass, MediaFetcher, MediaStore};
    use crate::output::NullSink;
    use crate::permissions::Permissions;
    use crate::session::resolver::SessionResolver;
    use crate::system_prompt::SystemPromptManager;
    use crate::tools::ToolRouter;

    fn private_text_update() -> Value {
        json!({
            "update_id": 500,
            "message": {
                "message_id": 1,
                "from": {"id": 123456, "is_bot": false, "first_name": "Ali"},
                "date": 1_700_000_000,
                "chat": {"id": 123456, "type": "private", "first_name": "Ali"},
                "text": "hi"
            }
        })
    }

    fn private_photo_update() -> Value {
        json!({
            "update_id": 501,
            "message": {
                "message_id": 2,
                "from": {"id": 123456, "is_bot": false, "first_name": "Ali"},
                "date": 1_700_000_000,
                "chat": {"id": 123456, "type": "private", "first_name": "Ali"},
                "caption": "look",
                "photo": [
                    {"file_id": "small", "width": 10, "height": 10},
                    {"file_id": "large", "width": 100, "height": 100}
                ]
            }
        })
    }

    fn bot() -> BotMe {
        BotMe {
            id: 1,
            username: None,
            ..Default::default()
        }
    }

    fn poller(batches: Vec<Result<Vec<Value>>>) -> (TelegramPoller, Arc<ScriptedUpdates>) {
        let source = ScriptedUpdates::new(batches);
        (
            TelegramPoller::with_source(source.clone(), "default", &bot()),
            source,
        )
    }

    #[test]
    fn normalize_batch_turns_raw_updates_into_events() {
        let (poller, _) = poller(vec![]);

        let events = poller.normalize_batch(&[private_text_update()]);

        let EventOrigin::Platform(platform) = &events[0].origin else {
            panic!("expected a platform event");
        };
        assert_eq!(
            platform.target,
            DeliveryTarget::direct(Channel::Telegram, "default", "123456")
        );
    }

    #[test]
    fn normalize_batch_skips_updates_without_a_message() {
        let (poller, _) = poller(vec![]);

        let events = poller.normalize_batch(&[json!({"update_id": 1, "poll": {}})]);

        assert!(events.is_empty());
    }

    #[tokio::test]
    async fn poll_once_returns_the_next_offset_and_events() {
        let (poller, source) = poller(vec![Ok(vec![private_text_update()])]);

        let (next, events) = poller.poll_once(0).await.unwrap();

        assert_eq!(next, 501);
        assert_eq!(events.len(), 1);
        assert_eq!(source.offsets(), vec![0]);
    }

    #[tokio::test]
    async fn a_stop_press_marks_the_draft_and_produces_no_event() {
        use crate::channel::draft::DraftRegistry;

        let drafts = DraftRegistry::new();
        let handle = drafts.start();
        let (poller, _) = poller(vec![Ok(vec![json!({
            "update_id": 502,
            "message_generation_stopped": {
                "chat": {"id": 123456, "type": "private", "first_name": "Ali"},
                "draft_id": handle.id(),
            }
        })])]);
        let poller = poller.with_drafts(drafts.clone());

        let (next, events) = poller.poll_once(0).await.unwrap();

        assert_eq!(next, 503);
        assert!(events.is_empty(), "a stop press is not a message");
        assert!(handle.is_stopped());
        assert_eq!(drafts.live_count(), 0);
    }

    #[tokio::test]
    async fn a_stop_press_without_a_registry_is_still_not_an_event() {
        let (poller, _) = poller(vec![Ok(vec![json!({
            "update_id": 503,
            "message_generation_stopped": {
                "chat": {"id": 123456, "type": "private", "first_name": "Ali"},
                "draft_id": 9,
            }
        })])]);

        let (_, events) = poller.poll_once(0).await.unwrap();

        assert!(events.is_empty());
    }

    #[tokio::test]
    async fn an_empty_batch_keeps_the_offset() {
        let (poller, _) = poller(vec![Ok(vec![])]);

        let (next, events) = poller.poll_once(7).await.unwrap();

        assert_eq!(next, 7);
        assert!(events.is_empty());
    }

    #[tokio::test]
    async fn a_source_error_propagates_so_the_loop_can_back_off() {
        let (poller, _) = poller(vec![Err(anyhow!("connection reset"))]);

        let error = poller.poll_once(0).await.unwrap_err();

        assert_eq!(error.to_string(), "connection reset");
    }

    #[test]
    fn next_offset_is_one_past_the_highest_update_id() {
        let updates = vec![json!({"update_id": 10}), json!({"update_id": 12})];
        assert_eq!(next_offset(&updates, 5), 13);
    }

    #[test]
    fn next_offset_keeps_the_current_offset_for_an_empty_batch() {
        assert_eq!(next_offset(&[], 5), 5);
    }

    #[test]
    fn parse_updates_reads_an_ok_result() {
        let updates = parse_updates(r#"{"ok":true,"result":[{"update_id":1}]}"#).unwrap();
        assert_eq!(updates, vec![json!({"update_id": 1})]);
    }

    #[test]
    fn parse_updates_treats_a_missing_result_as_empty() {
        let updates = parse_updates(r#"{"ok":true}"#).unwrap();
        assert!(updates.is_empty());
    }

    #[test]
    fn parse_updates_rejects_an_error_response() {
        let error = parse_updates(r#"{"ok":false,"description":"Unauthorized"}"#).unwrap_err();

        assert_eq!(
            error.to_string(),
            "telegram getUpdates failed: Unauthorized"
        );
    }

    #[test]
    fn parse_updates_reports_a_non_json_body() {
        let error = parse_updates("<html>502 Bad Gateway</html>").unwrap_err();

        assert_eq!(
            format!("{error:#}"),
            "decoding telegram getUpdates response: expected value at line 1 column 1"
        );
    }

    struct MockTelegramRuntime {
        sender: Arc<MockChannelSender>,
    }

    /// Serves fixed bytes for any handle, so media download + store runs in tests.
    struct FixedFetcher;

    impl MediaFetcher for FixedFetcher {
        fn fetch<'a>(
            &'a self,
            _handle: &MediaHandle,
            _class: MediaClass,
        ) -> BoxedFetchFuture<'a, anyhow::Result<Vec<u8>>> {
            Box::pin(async move { Ok(b"\x89PNG\r\n\x1a\nfake".to_vec()) })
        }
    }

    impl ChannelRuntime for MockTelegramRuntime {
        fn capabilities(&self) -> ChannelCapabilities {
            ChannelCapabilities::new(StreamMode::Off, ReplyMode::MessageTool)
        }

        fn sender(&self, _target: &DeliveryTarget) -> Option<Arc<dyn ChannelSender>> {
            Some(self.sender.clone())
        }

        fn media_fetcher(&self) -> Option<Arc<dyn MediaFetcher>> {
            Some(Arc::new(FixedFetcher))
        }
    }

    async fn telegram_manager(
        model: Arc<ScriptedModel>,
        sender: Arc<MockChannelSender>,
    ) -> SessionManager {
        let config = SystemPromptConfig {
            character_path: PathBuf::from("./characters/default.md"),
        };
        let system_prompt_manager = SystemPromptManager::new(
            &config,
            ["telegram_group".to_string(), "telegram_direct".to_string()],
        )
        .unwrap();

        let mut tool_router = ToolRouter::new();
        tool_router.register_builtin_tools().unwrap();

        let media = Arc::new(MediaStore::new(crate::workspace::temp_base("media-poll")).unwrap());

        let engine = Arc::new(AgentEngine::new(
            model,
            media.clone(),
            tool_router,
            system_prompt_manager,
            100,
            crate::config::budget::BudgetConfig::default(),
        ));

        let mut templates = HashMap::new();
        templates.insert(
            Channel::Telegram,
            ChannelTemplates {
                group: "telegram_group".to_string(),
                direct: "telegram_direct".to_string(),
            },
        );

        let mut registry = ChannelRegistry::new();
        registry.register(
            Channel::Telegram,
            Arc::new(MockTelegramRuntime {
                sender: sender.clone(),
            }),
        );

        let permissions = Permissions {
            owner: vec!["telegram:123456".to_string()],
        };
        let access = AccessPolicy {
            dm_allow: vec!["telegram:123456".to_string()],
            groups: vec![],
            ..Default::default()
        };
        let resolver = SessionResolver::new(
            crate::workspace::temp_base("telegram"),
            templates,
            Arc::new(registry),
            permissions,
            access,
        );

        SessionManager::new(
            engine,
            resolver,
            "main",
            Arc::new(Database::in_memory().await.unwrap()),
            media,
            Clock::utc(),
        )
    }

    #[tokio::test]
    async fn a_telegram_update_runs_a_turn_that_replies_through_the_message_tool() {
        let model = ScriptedModel::new(vec![
            tool_call_events(
                "call_1",
                "message",
                json!({"action": "send", "text": "hi back"}),
            ),
            text_events("done"),
        ]);
        let sender = MockChannelSender::new();
        let manager = telegram_manager(model, sender.clone()).await;

        let (poller, _) = poller(vec![Ok(vec![private_text_update()])]);
        let (_, events) = poller.poll_once(0).await.unwrap();
        let sink: Arc<dyn OutputSink> = Arc::new(NullSink);

        for event in events {
            deliver(&manager, event, &sink).await;
        }

        assert_eq!(
            sender.sent(),
            vec![MockMessage {
                id: "msg_1".to_string(),
                text: "hi back".to_string(),
            }]
        );
    }

    #[tokio::test]
    async fn a_replayed_update_does_not_trigger_a_second_turn() {
        let model = ScriptedModel::new(vec![
            tool_call_events(
                "call_1",
                "message",
                json!({"action": "send", "text": "hi back"}),
            ),
            text_events("done"),
        ]);
        let sender = MockChannelSender::new();
        let manager = telegram_manager(model.clone(), sender.clone()).await;

        let (poller, _) = poller(vec![
            Ok(vec![private_text_update()]),
            Ok(vec![private_text_update()]),
        ]);
        let sink: Arc<dyn OutputSink> = Arc::new(NullSink);

        for _ in 0..2 {
            let (_, events) = poller.poll_once(0).await.unwrap();
            for event in events {
                deliver(&manager, event, &sink).await;
            }
        }

        assert_eq!(model.requests().len(), 2);
        assert_eq!(sender.sent().len(), 1);
    }

    #[tokio::test]
    async fn a_text_only_reply_is_delivered_by_the_fallback() {
        let model = ScriptedModel::text_reply("hi back");
        let sender = MockChannelSender::new();
        let manager = telegram_manager(model, sender.clone()).await;

        let (poller, _) = poller(vec![Ok(vec![private_text_update()])]);
        let (_, events) = poller.poll_once(0).await.unwrap();
        let sink: Arc<dyn OutputSink> = Arc::new(NullSink);

        for event in events {
            deliver(&manager, event, &sink).await;
        }

        assert_eq!(
            sender.sent(),
            vec![MockMessage {
                id: "msg_1".to_string(),
                text: "hi back".to_string(),
            }]
        );
    }

    #[tokio::test]
    async fn a_photo_update_projects_a_media_uri() {
        let model = ScriptedModel::text_reply("ok");
        let sender = MockChannelSender::new();
        let manager = telegram_manager(model.clone(), sender).await;

        let (poller, _) = poller(vec![Ok(vec![private_photo_update()])]);
        let (_, events) = poller.poll_once(0).await.unwrap();
        let sink: Arc<dyn OutputSink> = Arc::new(NullSink);

        for event in events {
            deliver(&manager, event, &sink).await;
        }

        let request = serde_json::to_string(&model.requests()[0]).unwrap();
        assert!(request.contains("media://inbound/"), "{request}");
    }

    #[tokio::test]
    async fn a_vision_model_inlines_a_photo() {
        let model = ScriptedModel::with_vision(vec![text_events("ok")], true);
        let sender = MockChannelSender::new();
        let manager = telegram_manager(model.clone(), sender).await;

        let (poller, _) = poller(vec![Ok(vec![private_photo_update()])]);
        let (_, events) = poller.poll_once(0).await.unwrap();
        let sink: Arc<dyn OutputSink> = Arc::new(NullSink);

        for event in events {
            deliver(&manager, event, &sink).await;
        }

        let request = &model.requests()[0];
        assert!(
            request.messages.iter().any(|m| m.content.contains_binary()),
            "no inline image in {request:?}"
        );
    }
}
