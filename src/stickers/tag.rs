//! The tagging service: one small vision call per sticker, off the turn path.
//!
//! Ingest records a sticker with whatever the platform said about it (a
//! Telegram emoji, a QQ face name) and stops there. This service later reads
//! the picture, files it under one bucket of the closed vocabulary, and writes
//! a one-line description the search index can find.
//!
//! It never blocks a turn and never retries in a tight loop: a claim spends one
//! of three attempts and then waits out a doubling backoff. A model that cannot
//! see pictures stops the service for the rest of the process, instead of
//! paying one failing request per sticker.

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use futures::StreamExt;
use serde::Deserialize;
use tokio::time::MissedTickBehavior;
use tracing::{info, warn};

use crate::config::model_provider::ChatModel;
use crate::config::stickers::{DescribeScope, StickerConfig};
use crate::database::Database;
use crate::database::stickers::{TagQueue, TagTask};
use crate::llm::{ChatMessage, ChatRequest, ChatStreamEvent, ContentPart};
use crate::media::MediaStore;
use crate::stickers::{Emotion, Taxonomy};

/// How many times one sticker may be looked at before it is left untagged.
pub const MAX_ATTEMPTS: u32 = 3;
/// The wait before the second attempt; it doubles with each further attempt.
pub const RETRY_AFTER_MS: i64 = 60_000;
/// A description is one line in a prompt later, so it is cut here.
const DESCRIPTION_CHARS: usize = 80;
/// The most frames of a clip a single sheet carries.
const SHEET_FRAMES: usize = 6;

/// What the tagger asked for, and what a model must answer with.
#[derive(Debug, Clone, Deserialize)]
struct Answer {
    #[serde(default)]
    emotion: String,
    #[serde(default)]
    description: String,
}

pub struct StickerTagger {
    database: Arc<Database>,
    media: Arc<MediaStore>,
    model: Arc<dyn ChatModel>,
    config: StickerConfig,
    taxonomy: &'static Taxonomy,
    /// Set once the provider refuses pixels: the rest of this process stays on
    /// the free labels instead of paying a failing request per sticker.
    blind: AtomicBool,
    model_id: String,
}

impl StickerTagger {
    pub fn new(
        database: Arc<Database>,
        media: Arc<MediaStore>,
        model: Arc<dyn ChatModel>,
        config: StickerConfig,
    ) -> Arc<Self> {
        let model_id = model.model_id().to_string();
        Arc::new(Self {
            database,
            media,
            model,
            config,
            taxonomy: Taxonomy::embedded(),
            blind: AtomicBool::new(false),
            model_id,
        })
    }

    pub fn model_id(&self) -> &str {
        &self.model_id
    }

    /// Ticks forever, tagging what the queue hands out. The first tick runs at
    /// once, so a restart picks up where the last one stopped.
    pub async fn run(self: Arc<Self>) {
        if !self.config.enabled {
            info!(target: "stickers", "tagging is off; only the free labels are kept");
            return;
        }
        if !self.model.vision() {
            warn!(
                target: "stickers",
                "the tagging model `{}` takes no images; only the free labels are kept",
                self.model_id
            );
            return;
        }

        let mut ticker = tokio::time::interval(Duration::from_secs(self.config.tick_secs));
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

        loop {
            ticker.tick().await;
            match self.tick().await {
                Ok(0) => {}
                Ok(tagged) => info!(target: "stickers", "tagged {tagged} sticker(s)"),
                Err(error) => warn!(target: "stickers", "tagging tick failed: {error:#}"),
            }
        }
    }

    /// One pass over the queue: claim a batch, look at each one in turn.
    pub async fn tick(&self) -> Result<usize> {
        if self.blind.load(Ordering::Relaxed) {
            return Ok(0);
        }

        // Whose pictures are worth a model call: the ones people sent, every
        // imported one, or only the rows someone asked about in the webui.
        let queue = match self.config.describe {
            DescribeScope::Received => TagQueue::Received,
            DescribeScope::All => TagQueue::All,
            DescribeScope::None => TagQueue::Requested,
        };
        let tasks = self
            .database
            .claim_sticker_tags(
                queue,
                self.config.tag_batch as u32,
                MAX_ATTEMPTS,
                RETRY_AFTER_MS,
            )
            .await?;

        let mut tagged = 0;
        for task in tasks {
            match self.tag(&task).await {
                Ok(true) => tagged += 1,
                Ok(false) => {}
                Err(error) => {
                    let text = format!("{error:#}");
                    if looks_blind(&text) {
                        self.blind.store(true, Ordering::Relaxed);
                        warn!(
                            target: "stickers",
                            "`{}` refused an image ({text}); tagging stops for this run",
                            self.model_id
                        );
                    }
                    self.database.fail_sticker_tag(task.id, &text).await?;
                }
            }
        }

        Ok(tagged)
    }

    /// Looks at one claimed sticker. A failure spends the attempt, so a sticker
    /// whose bytes are gone stops after `MAX_ATTEMPTS` instead of being retried
    /// forever; `Ok(false)` is left for the caller that has nothing to do.
    async fn tag(&self, task: &TagTask) -> Result<bool> {
        let Some(mime) = task.mime.as_deref() else {
            bail!("the sticker has no mime, so there is nothing to read");
        };
        if !readable(mime) {
            bail!("`{mime}` is neither a picture nor a video");
        }
        let path = self.media.resolve(&task.handle)?;
        if tokio::fs::metadata(&path).await.is_err() {
            bail!("the bytes of `{}` are not in the media store", task.handle);
        }

        const QUESTION: &str = "这张表情包是什么情绪？";
        // Every sticker becomes a PNG here: a still is scaled down, a gif or a
        // video becomes a strip of evenly spaced frames. No provider reads
        // motion as motion, a single frame of a loop can miss the joke, and a
        // 6 MiB picture no longer overwhelms the request's inline budget.
        let sheet = crate::media::contact_sheet(&path, SHEET_FRAMES)
            .await
            .ok_or_else(|| {
                anyhow!("could not read a picture out of `{mime}`; is ffmpeg installed?")
            })?;
        let messages = vec![
            ChatMessage::system(prompt(self.taxonomy)),
            ChatMessage::user(vec![
                ContentPart::from_text(QUESTION),
                ContentPart::from_binary_base64("image/png", BASE64.encode(sheet), None),
            ]),
        ];

        let text = self.ask(messages).await?;
        let answer =
            parse_answer(&text).ok_or_else(|| anyhow!("no JSON answer: {}", clip(&text, 200)))?;
        let Some(bucket) = bucket_of(self.taxonomy, &answer.emotion) else {
            bail!(
                "`{}` is not one of the emotion buckets",
                answer.emotion.trim()
            );
        };
        let description = description_of(&answer.description);

        self.database
            .finish_sticker_tag(task.id, Some(bucket.id.as_str()), description.as_deref())
            .await?;
        Ok(true)
    }

    async fn ask(&self, messages: Vec<ChatMessage>) -> Result<String> {
        let call = async {
            let mut stream = self
                .model
                .stream_chat(ChatRequest::from_messages(messages))
                .await?;
            let mut text = String::new();
            while let Some(result) = stream.next().await {
                match result? {
                    ChatStreamEvent::Chunk(chunk) => text.push_str(&chunk.content),
                    ChatStreamEvent::End(end) => {
                        if text.is_empty()
                            && let Some(content) = end.captured_content
                        {
                            text = content.texts().join("");
                        }
                    }
                    _ => {}
                }
            }
            Ok::<String, anyhow::Error>(text)
        };

        tokio::time::timeout(Duration::from_secs(self.config.tag_timeout_secs), call)
            .await
            .map_err(|_| anyhow!("tagging timed out after {}s", self.config.tag_timeout_secs))?
    }
}

/// What the tagger can look at at all: pictures, and the videos a frame can be
/// pulled out of. A lottie sticker is neither, so it stays untagged.
fn readable(mime: &str) -> bool {
    mime.starts_with("image/") || mime.starts_with("video/")
}

/// The instruction the model reads, built from the vocabulary file so the two
/// can never drift apart.
pub fn prompt(taxonomy: &Taxonomy) -> String {
    let mut prompt = String::from(
        "你在给表情包归档。看这张图，从下面的桶里挑一个最接近的，再写一句画面描述。\
         动图或视频给出的是一张多帧拼图，按时间从左到右、从上到下排列；描述整体在表达什么。\n[buckets]\n",
    );
    for emotion in taxonomy.all() {
        prompt.push_str(&format!(
            "- {} {} {}（{}）\n",
            emotion.id,
            emotion.emoji,
            emotion.name,
            emotion.aliases.join("、")
        ));
    }
    prompt.push_str(
        "\n只输出一个 JSON 对象，不要代码块、不要解释：\n\
         {\"emotion\": \"<桶 id>\", \"description\": \"<一句话，不超过 60 字，写画面，不写评价>\"}\n\
         emotion 必须原样取自上面某个桶的 id，不要自创、不要翻译；拿不准就选最接近的一个。",
    );
    prompt
}

/// The model's answer. It fences its JSON often enough that the parse starts at
/// the first `{` and ends at the last `}`.
fn parse_answer(text: &str) -> Option<Answer> {
    let start = text.find('{')?;
    let end = text.rfind('}')?;
    if end <= start {
        return None;
    }
    serde_json::from_str(&text[start..=end]).ok()
}

/// The bucket an answer names: an id, a name, an alias, or the emoji itself.
fn bucket_of<'a>(taxonomy: &'a Taxonomy, raw: &str) -> Option<&'a Emotion> {
    taxonomy.by_alias(raw).or_else(|| taxonomy.by_emoji(raw))
}

/// One line, no quotes, cut to what a prompt line can hold.
fn description_of(raw: &str) -> Option<String> {
    let text = raw
        .trim()
        .trim_matches(|c: char| c.is_whitespace() || "\"「」".contains(c))
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    if text.is_empty() {
        None
    } else {
        Some(clip(&text, DESCRIPTION_CHARS))
    }
}

fn clip(text: &str, max: usize) -> String {
    if text.chars().count() <= max {
        text.to_string()
    } else {
        let mut cut: String = text.chars().take(max).collect();
        cut.push('…');
        cut
    }
}

/// Does this failure read like "this model takes no pictures"? Only used to
/// stop a whole run from failing once per sticker; a wrong guess costs the
/// free labels this restart, nothing more.
fn looks_blind(error: &str) -> bool {
    let text = error.to_lowercase();
    (text.contains("image") || text.contains("vision"))
        && (text.contains("support")
            || text.contains("invalid")
            || text.contains("not allowed")
            || text.contains("cannot"))
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering;

    use crate::channel::{Channel, DeliveryTarget};
    use crate::config::model_provider::testing::{ScriptedModel, text_events};
    use crate::database::stickers::StickerFilter;
    use crate::event::{
        ActorRef, Event, EventOrigin, Media, MediaForm, MediaHandle, Part, StickerOrigin,
    };
    use crate::llm::BinarySource;

    /// A store in a fresh temporary directory.
    fn media_store(name: &str) -> Arc<MediaStore> {
        Arc::new(MediaStore::new(crate::workspace::temp_base(name)).unwrap())
    }

    /// An untagged sticker (`🍋` maps to no bucket).
    fn sticker_event() -> Event {
        let mut event = Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", "-100"),
            ActorRef::new("member"),
            "1".to_string(),
            "",
        );
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("a platform event");
        };
        platform.parts.clear();
        platform.parts.push(Part::Sticker {
            media: Media::new(
                MediaHandle("file-id".to_string()),
                MediaHandle("unique-1".to_string()),
                Some("image/webp".to_string()),
            ),
            form: MediaForm::Still,
            origin: StickerOrigin::Set,
            label: Some("??".to_string()),
            emoji: Some("🍋".to_string()),
        });
        crate::media::tag_event(&mut event);
        event
    }

    /// Records the sticker and puts its bytes where the handle points.
    async fn untagged_sticker(database: &Database, media: &MediaStore) -> String {
        database.append_event(&sticker_event()).await.unwrap();
        let handle = database
            .list_stickers(StickerFilter::All, 1, 0)
            .await
            .unwrap()[0]
            .handle
            .clone();
        media
            .save(MediaStore::uri_id(&handle).unwrap(), &one_pixel_png())
            .unwrap();
        handle
    }

    /// A real 1x1 PNG: ffmpeg has to decode it, an invented header is not enough.
    fn one_pixel_png() -> Vec<u8> {
        BASE64
            .decode(
                "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==",
            )
            .unwrap()
    }

    #[tokio::test]
    async fn a_picture_becomes_a_bucket_and_one_line() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let media = media_store("sticker-tag-bucket");
        untagged_sticker(&database, &media).await;
        let model = ScriptedModel::with_vision(
            vec![text_events(
                r#"{"emotion": "laugh", "description": "一只在笑的小猫"}"#,
            )],
            true,
        );

        let tagger = StickerTagger::new(
            database.clone(),
            media,
            model.clone(),
            StickerConfig::default(),
        );
        assert_eq!(tagger.tick().await.unwrap(), 1);

        let sticker = &database
            .list_stickers(StickerFilter::All, 1, 0)
            .await
            .unwrap()[0];
        assert_eq!(sticker.emotion.as_deref(), Some("laugh"));
        assert_eq!(sticker.description.as_deref(), Some("一只在笑的小猫"));
        assert_eq!(sticker.tag_attempts, 1);
        assert!(sticker.tag_error.is_none());

        // The picture reached the model as bytes, not as a path.
        let requests = model.requests();
        assert_eq!(requests.len(), 1);
        let parts = requests[0].messages[1].content.parts();
        assert!(
            parts.iter().any(|part| match part {
                ContentPart::Binary(binary) => binary.is_image(),
                _ => false,
            }),
            "the request carries no image part: {parts:?}"
        );
    }

    #[tokio::test]
    async fn an_answer_naming_no_bucket_keeps_the_row_untagged() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let media = media_store("sticker-tag-nobucket");
        untagged_sticker(&database, &media).await;
        let model = ScriptedModel::with_vision(
            vec![text_events(r#"{"emotion": "nope", "description": "??"}"#)],
            true,
        );

        let tagger = StickerTagger::new(database.clone(), media, model, StickerConfig::default());
        assert_eq!(tagger.tick().await.unwrap(), 0);

        let sticker = &database
            .list_stickers(StickerFilter::All, 1, 0)
            .await
            .unwrap()[0];
        assert_eq!(sticker.emotion, None);
        assert_eq!(sticker.tag_attempts, 1);
        assert_eq!(
            sticker.tag_error.as_deref(),
            Some("`nope` is not one of the emotion buckets")
        );
    }

    #[tokio::test]
    async fn a_missing_file_spends_the_attempt_and_is_reported() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let media = media_store("sticker-tag-missing");
        // The row exists, but the bytes never arrived with it.
        let handle = untagged_sticker(&database, &media).await;
        std::fs::remove_file(media.resolve(&handle).unwrap()).unwrap();

        let model = ScriptedModel::with_vision(vec![text_events("never")], true);
        let tagger = StickerTagger::new(
            database.clone(),
            media,
            model.clone(),
            StickerConfig::default(),
        );
        assert_eq!(tagger.tick().await.unwrap(), 0);
        assert!(model.requests().is_empty());

        let sticker = &database
            .list_stickers(StickerFilter::All, 1, 0)
            .await
            .unwrap()[0];
        assert_eq!(sticker.tag_attempts, 1);
        let expected = format!("the bytes of `{handle}` are not in the media store");
        assert_eq!(sticker.tag_error.as_deref(), Some(expected.as_str()));
    }

    #[tokio::test]
    async fn a_model_without_eyes_never_asks() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let media = media_store("sticker-tag-blind");
        untagged_sticker(&database, &media).await;
        let model = ScriptedModel::with_vision(vec![text_events("never")], false);

        let tagger = StickerTagger::new(
            database.clone(),
            media,
            model.clone(),
            StickerConfig::default(),
        );
        tagger.clone().run().await;
        assert!(model.requests().is_empty());

        // And a tick in the same process stays quiet once the flag is set.
        tagger.blind.store(true, Ordering::Relaxed);
        assert_eq!(tagger.tick().await.unwrap(), 0);
    }

    #[test]
    fn the_prompt_lists_every_bucket_and_asks_for_json() {
        let taxonomy = Taxonomy::embedded();
        let prompt = prompt(taxonomy);
        for emotion in taxonomy.all() {
            assert!(prompt.contains(&emotion.id), "missing `{}`", emotion.id);
        }
        assert!(prompt.contains("\"emotion\""));
        assert!(prompt.contains("\"description\""));
    }

    #[test]
    fn an_answer_wrapped_in_prose_still_parses() {
        let answer = parse_answer(
            "好，这是结果：\n```json\n{\"emotion\": \"laugh\", \"description\": \"猫在笑\"}\n```\n完成",
        )
        .unwrap();
        assert_eq!(answer.emotion, "laugh");
        assert_eq!(answer.description, "猫在笑");
    }

    #[test]
    fn a_description_is_one_trimmed_line() {
        assert_eq!(
            description_of("  「一只  猫在笑」  ").as_deref(),
            Some("一只 猫在笑")
        );
        assert_eq!(description_of("   "), None);
    }

    /// The frame test needs the same binary the production host installs.
    fn have_ffmpeg() -> bool {
        std::process::Command::new("ffmpeg")
            .arg("-version")
            .output()
            .map(|output| output.status.success())
            .unwrap_or(false)
    }

    #[tokio::test]
    async fn an_animated_sticker_reaches_the_model_as_a_strip_of_frames() {
        if !have_ffmpeg() {
            eprintln!("ffmpeg is not installed; the frame test needs it");
            return;
        }
        let database = Arc::new(Database::in_memory().await.unwrap());
        let media = media_store("sticker-tag-frame");

        // A gif built on the spot: the model must see one decoded png frame,
        // because no provider animates the bytes it is given.
        let dir = crate::workspace::temp_base("sticker-tag-gif");
        std::fs::create_dir_all(&dir).unwrap();
        let gif = dir.join("loop.gif");
        let made = std::process::Command::new("ffmpeg")
            .args([
                "-v",
                "error",
                "-f",
                "lavfi",
                "-i",
                "testsrc=size=64x64:rate=5",
                "-t",
                "1",
                "-y",
            ])
            .arg(&gif)
            .status()
            .unwrap();
        assert!(made.success(), "ffmpeg could not build the gif");
        let bytes = std::fs::read(&gif).unwrap();

        let mut event = sticker_event();
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("a platform event");
        };
        platform.parts.clear();
        platform.parts.push(Part::Sticker {
            media: Media::new(
                MediaHandle("gif-id".to_string()),
                MediaHandle("unique-gif".to_string()),
                Some("image/gif".to_string()),
            ),
            form: MediaForm::Animated,
            origin: StickerOrigin::Set,
            label: None,
            emoji: Some("🍋".to_string()),
        });
        crate::media::tag_event(&mut event);
        database.append_event(&event).await.unwrap();

        let handle = database
            .list_stickers(StickerFilter::All, 1, 0)
            .await
            .unwrap()[0]
            .handle
            .clone();
        media
            .save(MediaStore::uri_id(&handle).unwrap(), &bytes)
            .unwrap();

        let model = ScriptedModel::with_vision(
            vec![text_events(
                r#"{"emotion": "laugh", "description": "彩条在动"}"#,
            )],
            true,
        );
        let tagger = StickerTagger::new(
            database.clone(),
            media,
            model.clone(),
            StickerConfig::default(),
        );
        assert_eq!(tagger.tick().await.unwrap(), 1);

        let requests = model.requests();
        let parts = requests[0].messages[1].content.parts();
        let frame = parts
            .iter()
            .find_map(|part| part.as_binary())
            .expect("no picture part");
        assert_eq!(frame.content_type, "image/png");
        assert!(
            matches!(frame.source, BinarySource::Base64(_)),
            "the frame should ride as bytes, not as a media reference"
        );
    }
}
