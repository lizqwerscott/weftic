use std::sync::Arc;

use anyhow::{Result, anyhow};
use serde::Deserialize;
use serde_json::json;

use crate::channel::sender::{ChannelSender, OutboundFile, SendIntent};
use crate::permissions::ToolGroup;
use crate::stickers::Taxonomy;
use crate::thread::ThreadId;
use crate::tools::outbound::Outbound;

use super::{Tool, ToolContext};

#[derive(Deserialize)]
pub struct SendStickerToolArgs {
    /// The bucket id to react with, from the list in the system prompt.
    emotion: String,
    /// Required when the router is the sender: one router speaks to many
    /// threads. Platform sessions have a bound chat and may omit it.
    thread: Option<String>,
}

enum Target {
    Fixed(Arc<dyn ChannelSender>),
    Threaded(Arc<dyn Outbound>),
}

/// Send one sticker from the library, chosen from an emotion bucket. The tool
/// picks the picture; the model only says how the moment feels, so a growing
/// library never turns into a growing prompt.
pub struct SendStickerTool {
    target: Target,
    /// Which buckets exist, listed once at session start. The system prompt
    /// stays this size however many stickers are in the library.
    prompt: String,
}

impl SendStickerTool {
    pub fn new(sender: Arc<dyn ChannelSender>) -> Self {
        Self {
            target: Target::Fixed(sender),
            prompt: system_text(),
        }
    }

    /// A router view: the destination is chosen per call by `thread`.
    pub fn threaded(outbound: Arc<dyn Outbound>) -> Self {
        Self {
            target: Target::Threaded(outbound),
            prompt: system_text(),
        }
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

/// The one paragraph every session sees, with the bucket list it may choose
/// from. The list is the taxonomy, not the library: it changes only when a
/// bucket is added, never when a sticker arrives.
fn system_text() -> String {
    let mut text = String::from(concat!(
        "A sticker is a message of its own, not decoration on your text: call send_sticker with ",
        "one bucket when a reaction says what words cannot. Most replies need none - at most one ",
        "per reply, and never one in every message. Write your words with the message tool as ",
        "usual; the sticker arrives alongside them. Buckets:",
    ));

    for emotion in Taxonomy::embedded().all() {
        text.push_str(&format!(
            "\n- {} {} {}",
            emotion.id, emotion.emoji, emotion.name
        ));
    }

    text.push_str(
        "\n\nPick the bucket closest to the moment. A bucket with no sticker yet falls back to \
         its emoji as text, so still choose honestly by feeling, not by what you think is stored.",
    );

    text
}

impl Tool for SendStickerTool {
    type Args = SendStickerToolArgs;
    const NAME: &'static str = "send_sticker";
    const GROUP: ToolGroup = ToolGroup::Outbound;

    fn description(&self) -> &str {
        concat!(
            "Send one sticker from the emotion library. emotion is a bucket id from the system prompt; ",
            "the tool picks a picture from that bucket. The sticker arrives as its own message and does ",
            "not replace your text. Use it rarely: at most once per reply, and only when the feeling is ",
            "strong enough to show.",
        )
    }

    fn system_description(&self) -> &str {
        &self.prompt
    }

    fn parameters(&self) -> serde_json::Value {
        let buckets: Vec<&str> = Taxonomy::embedded()
            .all()
            .iter()
            .map(|emotion| emotion.id.as_str())
            .collect();

        json!({
          "type": "object",
          "properties": {
            "emotion": {
              "type": "string",
              "enum": buckets,
              "description": "The emotion bucket to react with; the tool picks a sticker from it."
            },
            "thread": {
              "type": "string",
              "description": "Thread id from the runtime context (for example telegram:group:default:-100:topic%3A42). Required when sending as the router."
            }
          },
          "required": ["emotion"]
        })
    }

    fn call<'a>(
        &'a self,
        args: Self::Args,
        ctx: ToolContext,
    ) -> super::BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let taxonomy = Taxonomy::embedded();
            let emotion = taxonomy.get(&args.emotion).ok_or_else(|| {
                anyhow!(
                    "unknown emotion `{}`: use one of the bucket ids in the emotion list",
                    args.emotion
                )
            })?;

            let db = ctx.db.clone().ok_or_else(|| {
                anyhow!("cannot send a sticker: this session has no gateway database")
            })?;

            let (thread, platform, native) = match &self.target {
                Target::Fixed(sender) => {
                    let target: crate::channel::DeliveryTarget =
                        ctx.session_key.parse().ok_or_else(|| {
                            anyhow!("cannot send a sticker: this session is not bound to a channel")
                        })?;
                    (
                        None,
                        target.channel().to_string(),
                        sender.supports_stickers(),
                    )
                }
                Target::Threaded(outbound) => {
                    let thread = self.thread_arg(args.thread)?;
                    crate::tools::scope_access::ScopeAccess::new(db.as_ref(), &ctx.scope)
                        .permits_thread(&thread)
                        .await?;
                    // A thread id starts with the channel it lives on, so the
                    // library is filtered exactly as on the fixed path.
                    let platform = thread
                        .as_str()
                        .split(':')
                        .next()
                        .unwrap_or_default()
                        .to_string();
                    let native = outbound.supports_stickers(&thread).await?;
                    (Some(thread), platform, native)
                }
            };

            // The candidates respect the same per-picture cooldown as a reply's
            // sticker: this path is chosen by the model inside a turn, not by
            // the Router, so it has to keep the same promise. Missing bytes are
            // skipped rather than fatal: the next candidate is just as good.
            let now = crate::event::Timestamp::now().as_millis();
            let candidates = db
                .pick_sticker_for_reply(&platform, &emotion.id, native, &ctx.scope, 8, now)
                .await?;

            for sticker in &candidates {
                let Ok(path) = ctx.media.resolve(&sticker.handle) else {
                    continue;
                };
                if !path.is_file() {
                    continue;
                }
                let Ok(file_name) = crate::tools::send_file::file_name_of(&path) else {
                    continue;
                };
                let mime = sticker.mime.clone();

                let sent = match &self.target {
                    Target::Fixed(sender) => {
                        let limit = if sender.supports_stickers() {
                            sender.max_sticker_bytes()
                        } else {
                            sender.max_file_bytes()
                        };
                        let Ok(len) = crate::tools::send_file::attachment_len(&path, limit) else {
                            continue;
                        };
                        let file = OutboundFile::from_path(&path, len, &file_name)
                            .with_mime(mime.as_deref())
                            .with_intent(SendIntent::Sticker);
                        sender.send_file(file).await?
                    }
                    Target::Threaded(outbound) => {
                        let thread = thread
                            .as_ref()
                            .expect("a threaded send resolved its thread");
                        let limit = if native {
                            outbound.sticker_limit(thread).await?
                        } else {
                            outbound.file_limit(thread).await?
                        };
                        let Ok(len) = crate::tools::send_file::attachment_len(&path, limit) else {
                            continue;
                        };
                        let file = OutboundFile::from_path(&path, len, &file_name)
                            .with_mime(mime.as_deref())
                            .with_intent(SendIntent::Sticker);
                        outbound.send_file(thread, file).await?
                    }
                };

                if let Err(error) = db.mark_sticker_sent(sticker.id).await {
                    tracing::warn!(target: "stickers", "recording a sticker send failed: {error}");
                }
                if let Err(error) = db
                    .record_sticker_send(
                        &ctx.scope,
                        &emotion.id,
                        Some(&sent.id),
                        Some(sticker.id),
                        now,
                    )
                    .await
                {
                    tracing::warn!(target: "stickers", "recording a sticker send failed: {error}");
                }

                return Ok(format!(
                    "sent sticker `{}` as message {}",
                    emotion.id, sent.id
                ));
            }

            // Nothing in the bucket can be shown here yet. The bucket's own
            // emoji is the reaction the model asked for, so send that instead
            // of failing: the feature works from the first day, before the
            // library has anything in it.
            let sent = match &self.target {
                Target::Fixed(sender) => sender.send_message(&emotion.emoji, None).await?,
                Target::Threaded(outbound) => {
                    let thread = thread
                        .as_ref()
                        .expect("a threaded send resolved its thread");
                    outbound.send(thread, &emotion.emoji, None).await?
                }
            };

            Ok(format!(
                "no `{}` sticker is available here, so I sent {} as text (message {})",
                emotion.id, emotion.emoji, sent.id
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use serde_json::json;

    use super::*;
    use crate::channel::SessionKey;
    use crate::channel::sender::testing::{MockChannelSender, MockMessage};
    use crate::channel::sender::{ReplyAnchor, SentMessage};
    use crate::database::Database;
    use crate::database::stickers::{NewSticker, StickerFilter};
    use crate::event::MediaHandle;
    use crate::llm::{ToolCall, ToolResponse};
    use crate::media::MediaStore;
    use crate::tools::{BoxedFuture, ToolContext, ToolRouter};

    fn context(db: Arc<Database>, media: Arc<MediaStore>) -> ToolContext {
        let mut ctx = crate::tools::test_context();
        ctx.db = Some(db);
        ctx.media = media;
        ctx.session_key = SessionKey::from("agent:main:telegram:default:direct:chat-1");
        ctx
    }

    fn store(name: &str) -> Arc<MediaStore> {
        Arc::new(MediaStore::new(crate::workspace::temp_base(name)).unwrap())
    }

    /// One library row whose bytes really are in the media store, so the tool's
    /// existence check passes for the picture it should send.
    async fn stock(
        media: &Arc<MediaStore>,
        db: &Arc<Database>,
        key: &str,
        emotion: &str,
        mime: &str,
    ) {
        let handle = MediaHandle(key.to_string());
        let id = MediaStore::id_for(&handle, Some(mime));
        media.save(&id, b"sticker bytes").unwrap();
        let form = if mime == "video/webm" {
            "motion"
        } else {
            "still"
        };
        db.record_stickers(vec![NewSticker {
            platform: "telegram".to_string(),
            key: key.to_string(),
            handle: MediaStore::uri(&handle, Some(mime)),
            mime: Some(mime.to_string()),
            form,
            origin: "set",
            emoji: Some("😅".to_string()),
            label: Some("Cats".to_string()),
            emotion: Some(emotion.to_string()),
            source: "import",
        }])
        .await
        .unwrap();
    }

    async fn dispatch(
        tool: SendStickerTool,
        ctx: &ToolContext,
        args: serde_json::Value,
    ) -> ToolResponse {
        let mut router = ToolRouter::new();
        router.register(tool).unwrap();
        router
            .dispatch(
                ctx,
                &ToolCall {
                    call_id: "call_1".to_string(),
                    fn_name: SendStickerTool::NAME.to_string(),
                    fn_arguments: args,
                    thought_signatures: None,
                },
            )
            .await
    }

    #[tokio::test]
    async fn a_sticker_is_chosen_from_the_bucket_and_recorded() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let media = store("sticker-send-bucket");
        stock(&media, &db, "u1", "speechless", "image/webp").await;
        let sender = MockChannelSender::with_stickers();
        let ctx = context(db.clone(), media);

        let response = dispatch(
            SendStickerTool::new(sender.clone()),
            &ctx,
            json!({"emotion": "speechless"}),
        )
        .await;

        assert_eq!(
            response.content,
            "sent sticker `speechless` as message msg_1"
        );
        let files = sender.files();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].intent, SendIntent::Sticker);
        assert_eq!(files[0].mime.as_deref(), Some("image/webp"));
        assert!(
            sender.sent().is_empty(),
            "the sticker is the message; no text rides along"
        );

        let rows = db
            .list_stickers(StickerFilter::Emotion("speechless".to_string()), 10, 0)
            .await
            .unwrap();
        assert_eq!(rows[0].sent_count, 1);
        assert!(rows[0].last_sent_at.is_some());
    }

    #[tokio::test]
    async fn the_next_pick_prefers_the_sticker_that_has_waited() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let media = store("sticker-send-cooldown");
        stock(&media, &db, "u1", "laugh", "image/webp").await;
        stock(&media, &db, "u2", "laugh", "image/webp").await;
        let sender = MockChannelSender::with_stickers();
        let ctx = context(db.clone(), media);

        dispatch(
            SendStickerTool::new(sender.clone()),
            &ctx,
            json!({"emotion": "laugh"}),
        )
        .await;
        dispatch(
            SendStickerTool::new(sender.clone()),
            &ctx,
            json!({"emotion": "laugh"}),
        )
        .await;

        let files = sender.files();
        assert_eq!(files.len(), 2);
        assert_ne!(
            files[0].file_name, files[1].file_name,
            "the same bucket should rotate instead of repeating one picture"
        );
    }

    #[tokio::test]
    async fn a_channel_without_native_stickers_still_sends_the_picture() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let media = store("sticker-send-qq");
        stock(&media, &db, "u1", "speechless", "image/gif").await;
        let sender = MockChannelSender::new();
        let ctx = context(db, media);

        let response = dispatch(
            SendStickerTool::new(sender.clone()),
            &ctx,
            json!({"emotion": "speechless"}),
        )
        .await;

        assert_eq!(
            response.content,
            "sent sticker `speechless` as message msg_1"
        );
        let files = sender.files();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].intent, SendIntent::Sticker);
        assert!(
            sender.sent().is_empty(),
            "QQ shows the picture instead of the emoji fallback"
        );
    }

    #[tokio::test]
    async fn a_motion_sticker_falls_back_where_it_cannot_play() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let media = store("sticker-send-motion");
        stock(&media, &db, "u1", "speechless", "video/webm").await;
        let sender = MockChannelSender::new();
        let ctx = context(db, media);

        let response = dispatch(
            SendStickerTool::new(sender.clone()),
            &ctx,
            json!({"emotion": "speechless"}),
        )
        .await;

        assert_eq!(
            response.content,
            "no `speechless` sticker is available here, so I sent 😅 as text (message msg_1)"
        );
        assert!(
            sender.files().is_empty(),
            "webm would not play as a picture"
        );
        assert_eq!(
            sender.sent(),
            vec![MockMessage {
                id: "msg_1".to_string(),
                text: "😅".to_string(),
            }]
        );
    }

    #[tokio::test]
    async fn a_bucket_with_no_sticker_yet_sends_its_emoji_as_text() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let media = store("sticker-send-empty");
        let sender = MockChannelSender::with_stickers();
        let ctx = context(db, media);

        let response = dispatch(
            SendStickerTool::new(sender.clone()),
            &ctx,
            json!({"emotion": "laugh"}),
        )
        .await;

        assert_eq!(
            response.content,
            "no `laugh` sticker is available here, so I sent 😂 as text (message msg_1)"
        );
        assert_eq!(sender.files().len(), 0);
        assert_eq!(sender.sent()[0].text, "😂");
    }

    #[tokio::test]
    async fn an_unknown_bucket_is_rejected() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let media = store("sticker-send-unknown");
        let ctx = context(db, media);
        let sender = MockChannelSender::with_stickers();

        let response = dispatch(
            SendStickerTool::new(sender.clone()),
            &ctx,
            json!({"emotion": "nope"}),
        )
        .await;

        assert_eq!(
            response.content,
            r#"{"error":"execution failed: unknown emotion `nope`: use one of the bucket ids in the emotion list","tool":"send_sticker"}"#
        );
        assert!(sender.files().is_empty());
        assert!(sender.sent().is_empty());
    }

    #[derive(Default)]
    struct FakeOutbound {
        files: Mutex<Vec<(String, SendIntent)>>,
    }

    impl Outbound for FakeOutbound {
        fn send<'a>(
            &'a self,
            _thread: &'a ThreadId,
            _text: &'a str,
            _reply: Option<&'a ReplyAnchor>,
        ) -> BoxedFuture<'a, Result<SentMessage>> {
            Box::pin(async move { Ok(SentMessage::new("out_1")) })
        }

        fn reply_key<'a>(
            &'a self,
            _thread: &'a ThreadId,
            _event: &'a crate::event::PlatformEvent,
        ) -> BoxedFuture<'a, Result<Option<String>>> {
            Box::pin(async move { Ok(None) })
        }

        fn edit<'a>(
            &'a self,
            _thread: &'a ThreadId,
            _message_id: &'a str,
            _text: &'a str,
        ) -> BoxedFuture<'a, Result<()>> {
            Box::pin(async move { Ok(()) })
        }

        fn send_file<'a>(
            &'a self,
            thread: &'a ThreadId,
            file: OutboundFile<'a>,
        ) -> BoxedFuture<'a, Result<SentMessage>> {
            Box::pin(async move {
                self.files
                    .lock()
                    .unwrap()
                    .push((thread.to_string(), file.intent));
                Ok(SentMessage::new("out_1"))
            })
        }

        fn file_limit<'a>(&'a self, _thread: &'a ThreadId) -> BoxedFuture<'a, Result<usize>> {
            Box::pin(async move { Ok(1024 * 1024) })
        }
    }

    #[tokio::test]
    async fn a_threaded_sticker_names_its_thread() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let media = store("sticker-send-threaded");
        let ctx = context(db, media);
        let outbound = Arc::new(FakeOutbound::default());

        let response = dispatch(
            SendStickerTool::threaded(outbound.clone()),
            &ctx,
            json!({"emotion": "laugh"}),
        )
        .await;

        assert_eq!(
            response.content,
            r#"{"error":"execution failed: thread is required: the router must name the thread it sends to","tool":"send_sticker"}"#
        );
        assert!(outbound.files.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn the_router_sends_a_sticker_into_the_named_thread() {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let media = store("sticker-send-router");
        stock(&media, &db, "u1", "speechless", "image/webp").await;
        let mut ctx = context(db.clone(), media);
        // An unobserved chat falls back to its own chat scope, so this is what
        // the router sees for a thread it owns.
        ctx.scope = "chat:telegram:group:default:-100".to_string();
        let outbound = Arc::new(FakeOutbound::default());

        let response = dispatch(
            SendStickerTool::threaded(outbound.clone()),
            &ctx,
            json!({
                "emotion": "speechless",
                "thread": "telegram:group:default:-100:topic%3A42",
            }),
        )
        .await;

        assert_eq!(
            response.content,
            "sent sticker `speechless` as message out_1"
        );
        assert_eq!(
            outbound.files.lock().unwrap().as_slice(),
            &[(
                "telegram:group:default:-100:topic%3A42".to_string(),
                SendIntent::Sticker,
            )]
        );
    }

    /// The prompt lists the buckets, and stays the same size however large the
    /// library grows.
    #[test]
    fn the_system_prompt_lists_every_bucket_once() {
        let text = system_text();
        for emotion in Taxonomy::embedded().all() {
            assert_eq!(
                text.matches(&format!("- {} ", emotion.id)).count(),
                1,
                "bucket {} is listed exactly once",
                emotion.id
            );
        }
    }
}
