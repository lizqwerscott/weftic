//! Closing a scope's log into a segment: one distill call, one frozen row.
//!
//! The service ticks, asks the database which scopes are due, and distills each
//! window with the chat model. It never blocks a turn and never edits the log:
//! a failed window stays pending and is retried after a short backoff.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, anyhow};
use futures::StreamExt;
use genai::chat::{ChatMessage, ChatRequest, ChatStreamEvent};
use serde::{Deserialize, Serialize};
use tokio::time::MissedTickBehavior;
use tracing::{info, warn};

use crate::config::memory::MemoryConfig;
use crate::config::model_provider::ChatModel;
use crate::database::Database;
use crate::database::events::StoredEvent;
use crate::database::memory::{NewSegment, PersonFactRecord, STATUS_FAILED, STATUS_OK, Segment};
use crate::event::Timestamp;
use crate::projection::escape_text;

/// Bumped whenever the distill prompt changes, so an old segment can be told
/// apart from one written under new instructions.
pub const PROMPT_VER: &str = "seg-v1";

/// How much of one event's text reaches the distiller.
const PREVIEW_CHARS: usize = 400;
/// How much of a summary the carrier shows.
const SUMMARY_CHARS: usize = 600;
/// How much of one fact the carrier shows.
const FACT_CHARS: usize = 120;

const SYSTEM_PROMPT: &str = "你是记忆整理器。输入是一段聊天记录（群聊或私聊），可能附带上一段的摘要。\n把这段记录压成可长期保存的记忆：只写记录里支持的事实，不推测、不评价、不补全。\n只输出一个 JSON 对象，不要代码块、不要任何额外文字。字段：\n{\n  \"summary\": \"不超过 200 字，第三人称，保留决策、结论、进行中的事\",\n  \"decisions\": [\"拍板的事，每条一句\"],\n  \"open_loops\": [\"未完成、待办、悬而未决\"],\n  \"people\": [{\"actor\": \"消息里出现的 id 或名字\", \"fact\": \"这个人的稳定事实：偏好、身份、关系\"}],\n  \"cues\": [\"以后检索这段记忆会用到的关键词：人名、项目、别名\"]\n}\n没有内容就给空数组，summary 不能为空。中文输出。";

/// What one segment distills down to. Every field is optional except the
/// summary, so a model that skips a field still yields a usable segment.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Digest {
    #[serde(default)]
    pub summary: String,
    #[serde(default)]
    pub decisions: Vec<String>,
    #[serde(default)]
    pub open_loops: Vec<String>,
    #[serde(default)]
    pub people: Vec<PersonFact>,
    #[serde(default)]
    pub cues: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersonFact {
    #[serde(default)]
    pub actor: String,
    #[serde(default)]
    pub fact: String,
}

/// Parses the distiller's answer. Models fence their JSON often enough that
/// the parse starts at the first `{` and ends at the last `}`.
pub fn parse_digest(text: &str) -> Option<Digest> {
    let start = text.find('{')?;
    let end = text.rfind('}')?;
    if end <= start {
        return None;
    }

    let digest: Digest = serde_json::from_str(&text[start..=end]).ok()?;
    if digest.summary.trim().is_empty() {
        return None;
    }

    Some(digest)
}

/// A segment's digest; an unparseable one reads as an empty digest so recall
/// still shows the range.
pub fn digest_of(segment: &Segment) -> Digest {
    serde_json::from_str(&segment.digest).unwrap_or_default()
}

/// Everything a word search should be able to find in one segment: the summary,
/// the decisions and open loops that must survive the fold, the cues written for
/// exactly this purpose, and the people it mentions.
pub fn search_text(digest: &Digest) -> String {
    let mut parts = vec![digest.summary.clone()];
    parts.extend(digest.decisions.iter().cloned());
    parts.extend(digest.open_loops.iter().cloned());
    parts.extend(digest.cues.iter().cloned());
    for person in &digest.people {
        parts.push(person.actor.clone());
        parts.push(person.fact.clone());
    }

    parts.join(" ")
}

/// The carrier block for the newest segments, or `None` when there are none.
pub fn carry_block(segments: &[Segment]) -> Option<String> {
    if segments.is_empty() {
        return None;
    }

    let mut lines =
        vec!["[memory] 更早的对话已折叠成段；要细节就调用 memory_recall(segment)".to_string()];
    for segment in segments {
        let digest = digest_of(segment);
        lines.push(format!(
            "- {} e{}–e{}: {}",
            segment.handle(),
            segment.event_lo,
            segment.event_hi,
            escape_text(&clip(&digest.summary, SUMMARY_CHARS)),
        ));
        for open in digest.open_loops.iter().take(3) {
            lines.push(format!("  open: {}", escape_text(&clip(open, 160))));
        }
    }

    Some(lines.join("\n"))
}

/// The carrier block for what is known about the people in this batch. Facts are
/// global (one person, one profile), so the block never varies by scope — only
/// by who happens to be speaking.
pub fn people_block(rows: &[PersonFactRecord], names: &HashMap<String, String>) -> Option<String> {
    if rows.is_empty() {
        return None;
    }

    let mut lines = vec!["[people] 这些人的稳定事实来自更早的对话，不是本轮内容".to_string()];
    let mut current: Option<&str> = None;
    for row in rows {
        let name = names
            .get(&row.actor_ref)
            .map(String::as_str)
            .unwrap_or(row.actor_ref.as_str());
        if current != Some(row.actor_ref.as_str()) {
            current = Some(row.actor_ref.as_str());
            lines.push(format!(
                "- {} ({})",
                escape_text(name),
                escape_text(&row.actor_ref)
            ));
        }
        lines.push(format!("  · {}", escape_text(&clip(&row.fact, FACT_CHARS))));
    }

    Some(lines.join("\n"))
}

/// A window of one scope's log, ready to be distilled.
struct Window {
    source: String,
    event_lo: i64,
    event_hi: i64,
}

pub struct MemoryService {
    database: Arc<Database>,
    model: Arc<dyn ChatModel>,
    config: MemoryConfig,
    model_id: String,
}

impl MemoryService {
    pub fn new(
        database: Arc<Database>,
        model: Arc<dyn ChatModel>,
        config: MemoryConfig,
    ) -> Arc<Self> {
        let model_id = model.model_id().to_string();
        Arc::new(Self {
            database,
            model,
            config,
            model_id,
        })
    }

    /// Ticks forever, closing whatever is due. The first tick runs at once, so
    /// a restart folds the window that was interrupted.
    pub async fn run(self: Arc<Self>) {
        // Segments folded before the index existed are still worth finding.
        match self.backfill_index().await {
            Ok(0) => {}
            Ok(indexed) => info!(target: "memory", "indexed {indexed} older segment(s)"),
            Err(error) => warn!(target: "memory", "indexing older segments failed: {error:#}"),
        }

        let mut ticker = tokio::time::interval(Duration::from_secs(self.config.tick_secs));
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

        loop {
            ticker.tick().await;
            match self.close_due().await {
                Ok(0) => {}
                Ok(closed) => info!(target: "memory", "closed {closed} segment(s) this tick"),
                Err(error) => warn!(target: "memory", "memory tick failed: {error:#}"),
            }
        }
    }

    /// Indexes successful segments that were folded before the search table
    /// learned about them. A segment that cannot be parsed still gets indexed on
    /// its raw text, so the backlog always drains.
    pub async fn backfill_index(&self) -> Result<usize> {
        let mut indexed = 0;
        loop {
            let missing = self.database.unindexed_segments(64).await?;
            if missing.is_empty() {
                return Ok(indexed);
            }
            let mut batch = 0;
            for (id, digest) in &missing {
                let text = match parse_digest(digest) {
                    Some(parsed) => search_text(&parsed),
                    None => digest.clone(),
                };
                if self.database.index_segment(*id, &text).await? {
                    indexed += 1;
                    batch += 1;
                }
            }
            // A row whose text holds no tokens would stay "missing" forever.
            if batch == 0 {
                return Ok(indexed);
            }
        }
    }

    /// One pass over every due scope. Scopes are closed one at a time so a
    /// burst of chats cannot spend several model calls at once.
    pub async fn close_due(&self) -> Result<usize> {
        let idle_before = Timestamp::now().as_millis() - (self.config.idle_secs as i64 * 1000);
        let due = self
            .database
            .pending_scopes(self.config.segment_events as i64, idle_before)
            .await?;

        let mut closed = 0;
        for scope in due {
            match self.close_scope(&scope.scope).await {
                Ok(true) => closed += 1,
                Ok(false) => {}
                Err(error) => {
                    warn!(target: "memory", "closing {} failed: {error:#}", scope.scope);
                }
            }
        }

        Ok(closed)
    }

    /// Closes the oldest pending window of one scope. `false` means there was
    /// nothing to fold (or a failure is still cooling down).
    pub async fn close_scope(&self, scope: &str) -> Result<bool> {
        let after = self.database.memory_cursor(scope).await?;
        let events = self
            .database
            .unsegmented_events(scope, after, self.config.max_events)
            .await?;
        let Some(window) = self.window(&events) else {
            return Ok(false);
        };

        if let Some(at) = self
            .database
            .failed_segment_at(scope, window.event_lo, window.event_hi)
            .await?
        {
            let retry_after = self.config.retry_secs as i64 * 1000;
            if Timestamp::now().as_millis() - at < retry_after {
                return Ok(false);
            }
        }

        let previous = self.database.recent_segments(scope, 1).await?.pop();
        match self.distill(scope, &window, previous.as_ref()).await {
            Ok(digest) => {
                let json = serde_json::to_string(&digest)?;
                let id = self
                    .database
                    .record_segment(NewSegment {
                        scope,
                        event_lo: window.event_lo,
                        event_hi: window.event_hi,
                        digest: &json,
                        model: &self.model_id,
                        prompt_ver: PROMPT_VER,
                        status: STATUS_OK,
                        search: &search_text(&digest),
                    })
                    .await?;
                let facts: Vec<(String, String)> = digest
                    .people
                    .iter()
                    .filter(|person| {
                        !person.actor.trim().is_empty() && !person.fact.trim().is_empty()
                    })
                    .map(|person| (person.actor.clone(), person.fact.clone()))
                    .collect();
                if let Err(error) = self.database.record_person_facts(id, &facts).await {
                    // The segment is already written; a profile is a bonus, so
                    // losing one must not fail the window.
                    warn!(target: "memory", "recording the people of s{id} failed: {error:#}");
                }

                info!(
                    target: "memory",
                    "closed {scope} e{}–e{} as s{id}",
                    window.event_lo,
                    window.event_hi
                );
                Ok(true)
            }
            Err(error) => {
                // Record the failure so the retry backs off and the window is
                // visible; the cursor stays put, so nothing is skipped.
                let failure = format!("{error:#}");
                self.database
                    .record_segment(NewSegment {
                        scope,
                        event_lo: window.event_lo,
                        event_hi: window.event_hi,
                        digest: &failure,
                        model: &self.model_id,
                        prompt_ver: PROMPT_VER,
                        status: STATUS_FAILED,
                        search: "",
                    })
                    .await?;
                Err(error)
            }
        }
    }

    /// The slice of events one segment covers: oldest first, capped by count
    /// and by characters. Ids advance even for events with no model-facing
    /// text, so a window of service messages still moves the cursor.
    fn window(&self, events: &[StoredEvent]) -> Option<Window> {
        if events.is_empty() {
            return None;
        }

        let mut used = 0;
        let mut cut = 0;
        for (index, stored) in events.iter().enumerate() {
            // One segment is one model call: never fold a burst in one go.
            if index >= self.config.segment_events as usize {
                break;
            }
            let size = stored.event.plain_text().chars().count() + 32;
            if index > 0 && used + size > self.config.max_chars {
                break;
            }
            used += size;
            cut = index + 1;
        }

        let window = &events[..cut];
        let mut lines = Vec::new();
        for stored in window {
            let text = stored.event.plain_text();
            let text = text.trim();
            if text.is_empty() {
                continue;
            }
            lines.push(format!(
                "m{} {}: {}",
                stored.id.0,
                escape_text(&sender_of(&stored.event)),
                clip(text, PREVIEW_CHARS)
            ));
        }
        if lines.is_empty() {
            lines.push("(no model-facing text)".to_string());
        }

        Some(Window {
            source: lines.join("\n"),
            event_lo: window
                .first()
                .map(|stored| stored.id.0 as i64)
                .unwrap_or_default(),
            event_hi: window
                .last()
                .map(|stored| stored.id.0 as i64)
                .unwrap_or_default(),
        })
    }

    async fn distill(
        &self,
        scope: &str,
        window: &Window,
        previous: Option<&Segment>,
    ) -> Result<Digest> {
        let mut prompt = format!("[scope] {scope}\n");
        if let Some(previous) = previous {
            let digest = digest_of(previous);
            prompt.push_str(&format!(
                "[previous e{}–e{}] {}\n",
                previous.event_lo,
                previous.event_hi,
                clip(&digest.summary, SUMMARY_CHARS)
            ));
        }
        prompt.push_str("[events]\n");
        prompt.push_str(&window.source);

        let messages = vec![
            ChatMessage::system(SYSTEM_PROMPT),
            ChatMessage::user(prompt),
        ];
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

        let text = tokio::time::timeout(Duration::from_millis(self.config.timeout_ms), call)
            .await
            .map_err(|_| anyhow!("distill timed out after {}ms", self.config.timeout_ms))??;

        parse_digest(&text)
            .ok_or_else(|| anyhow!("distill returned no digest: {}", clip(&text, 200)))
    }
}

/// Who sent an event, as the log knows it.
fn sender_of(event: &crate::event::Event) -> String {
    match &event.origin {
        crate::event::EventOrigin::Platform(platform) => {
            platform.envelope.sender.as_str().to_string()
        }
        crate::event::EventOrigin::Runtime(runtime) => runtime.speaker(),
    }
}

fn clip(text: &str, limit: usize) -> String {
    let clipped: String = text.chars().take(limit).collect();
    if text.chars().count() > limit {
        format!("{clipped}…")
    } else {
        clipped
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::{Channel, DeliveryTarget};
    use crate::config::model_provider::testing::{ScriptedModel, text_events};
    use crate::database::events::AppendOutcome;
    use crate::event::{ActorRef, Event};

    const DIGEST: &str = r#"{"summary":"两人敲定了部署窗口","decisions":["周五上线"],"open_loops":["回滚脚本待写"],"people":[{"actor":"member_a","fact":"担心周五上线"}],"cues":["部署","周五"]}"#;

    async fn database() -> Arc<Database> {
        Arc::new(Database::in_memory().await.unwrap())
    }

    async fn scoped_event(database: &Database, scope: &str, text: &str) -> u64 {
        let event = Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", "-100"),
            ActorRef::new("member_a"),
            format!("{scope}-{text}"),
            text,
        );
        let AppendOutcome::Appended(id) = database.append_event(&event).await.unwrap() else {
            panic!("the fixture event should be new")
        };
        database.set_event_scope(id, scope).await.unwrap();
        id.0
    }

    fn config() -> MemoryConfig {
        MemoryConfig {
            segment_events: 2,
            ..Default::default()
        }
    }

    fn segment(id: i64, digest: String) -> Segment {
        Segment {
            id,
            scope: "chat:-100".to_string(),
            event_lo: 1201,
            event_hi: 1240,
            digest,
            model: "scripted".to_string(),
            prompt_ver: PROMPT_VER.to_string(),
            status: STATUS_OK.to_string(),
            created_at: 0,
        }
    }

    #[test]
    fn json_wrapped_in_prose_still_parses() {
        let parsed = parse_digest(&format!("好的，摘要如下：\n{DIGEST}\n希望有用"))
            .expect("a digest surrounded by prose parses");

        assert_eq!(parsed.summary, "两人敲定了部署窗口");
        assert_eq!(parsed.decisions, vec!["周五上线".to_string()]);
        assert_eq!(
            parsed.people,
            vec![PersonFact {
                actor: "member_a".to_string(),
                fact: "担心周五上线".to_string()
            }]
        );
    }

    #[test]
    fn an_empty_summary_is_not_a_digest() {
        assert!(parse_digest(r#"{"summary":"  ","cues":["x"]}"#).is_none());
        assert!(parse_digest("no json here").is_none());
    }

    #[tokio::test]
    async fn closing_a_scope_writes_a_segment_and_moves_the_cursor() {
        let database = database().await;
        scoped_event(&database, "chat:-100", "周五上线定了吗").await;
        scoped_event(&database, "chat:-100", "就周五吧").await;

        let model = ScriptedModel::text_reply(DIGEST);
        let service = MemoryService::new(database.clone(), model.clone(), config());

        assert!(service.close_scope("chat:-100").await.unwrap());

        let segments = database.recent_segments("chat:-100", 5).await.unwrap();
        assert_eq!(segments.len(), 1);
        let stored = &segments[0];
        assert_eq!(stored.handle(), "s1");
        assert_eq!(stored.event_lo, 1);
        assert_eq!(stored.event_hi, 2);
        assert_eq!(stored.status, STATUS_OK);
        assert_eq!(stored.model, "scripted");
        assert_eq!(stored.prompt_ver, PROMPT_VER);
        assert_eq!(
            digest_of(stored).open_loops,
            vec!["回滚脚本待写".to_string()]
        );
        assert_eq!(database.memory_cursor("chat:-100").await.unwrap(), 2);
        assert!(
            database
                .unsegmented_events("chat:-100", 2, 10)
                .await
                .unwrap()
                .is_empty()
        );

        // The people a segment mentions become global facts, keyed by ref.
        let facts = database
            .person_facts(&["member_a".to_string()], 10)
            .await
            .unwrap();
        assert_eq!(facts.len(), 1, "{facts:?}");
        assert_eq!(facts[0].fact, "担心周五上线");
        assert_eq!(facts[0].segment_id, stored.id);

        let requests = model.requests();
        let prompt = requests[0].messages[1].content.texts().join("");
        assert!(prompt.contains("[scope] chat:-100"), "{prompt}");
        assert!(prompt.contains("周五上线定了吗"), "{prompt}");
    }

    #[tokio::test]
    async fn a_worker_outcome_body_reaches_the_distill_prompt() {
        use crate::event::{Delivery, EventOrigin, InternalScope, RuntimeEvent, RuntimeKind};

        let database = database().await;
        scoped_event(&database, "chat:-100", "黄仁勋回归了吗").await;
        let outcome = Event {
            delivery: Delivery::Durable,
            origin: EventOrigin::Runtime(RuntimeEvent {
                kind: RuntimeKind::WorkerOutcome,
                origin: InternalScope::WorkerTask {
                    worker: "w7".to_string(),
                },
                audience: None,
                correlation_id: None,
                body: "任务「查黄仁勋」结束。\n结论：没有回归".to_string(),
            }),
        };
        let AppendOutcome::Appended(id) = database.append_event(&outcome).await.unwrap() else {
            panic!("the outcome event should be new")
        };
        database.set_event_scope(id, "chat:-100").await.unwrap();

        let model = ScriptedModel::text_reply(DIGEST);
        let service = MemoryService::new(database.clone(), model.clone(), config());
        assert!(service.close_scope("chat:-100").await.unwrap());

        let prompt = model.requests()[0].messages[1].content.texts().join("");
        assert!(
            prompt.contains("worker:w7: 任务「查黄仁勋」结束。"),
            "{prompt}"
        );
        assert!(prompt.contains("结论：没有回归"), "{prompt}");
    }

    #[tokio::test]
    async fn a_failed_distill_keeps_the_window_pending() {
        let database = database().await;
        scoped_event(&database, "chat:-100", "hi").await;
        let model: Arc<dyn ChatModel> = ScriptedModel::text_reply("I cannot do that.");
        let service = MemoryService::new(database.clone(), model, config());

        let error = service.close_scope("chat:-100").await.unwrap_err();

        assert_eq!(
            format!("{error:#}"),
            "distill returned no digest: I cannot do that."
        );
        assert_eq!(database.memory_cursor("chat:-100").await.unwrap(), 0);
        assert!(
            database
                .recent_segments("chat:-100", 5)
                .await
                .unwrap()
                .is_empty(),
            "a failed segment is not recent memory"
        );
        assert!(
            database
                .failed_segment_at("chat:-100", 1, 1)
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn only_the_scope_over_the_threshold_closes() {
        let database = database().await;
        scoped_event(&database, "chat:-100", "one").await;
        scoped_event(&database, "chat:-100", "two").await;
        scoped_event(&database, "chat:-200", "other").await;

        let model: Arc<dyn ChatModel> = ScriptedModel::text_reply(DIGEST);
        let service = MemoryService::new(database.clone(), model, config());

        assert_eq!(service.close_due().await.unwrap(), 1);
        assert_eq!(
            database
                .recent_segments("chat:-100", 5)
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(
            database
                .recent_segments("chat:-200", 5)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn the_second_window_carries_the_previous_summary() {
        let database = database().await;
        for text in ["one", "two", "three", "four"] {
            scoped_event(&database, "chat:-100", text).await;
        }

        let model = ScriptedModel::new(vec![text_events(DIGEST), text_events(DIGEST)]);
        let service = MemoryService::new(database.clone(), model.clone(), config());

        assert!(service.close_scope("chat:-100").await.unwrap());
        assert!(service.close_scope("chat:-100").await.unwrap());

        let requests = model.requests();
        let second = requests[1].messages[1].content.texts().join("");
        assert!(
            second.contains("[previous e1–e2] 两人敲定了部署窗口"),
            "{second}"
        );
    }

    #[test]
    fn the_carrier_block_names_each_segment_and_its_open_loops() {
        let block = carry_block(&[segment(3, DIGEST.to_string())]).expect("one segment");

        let expected = [
            "[memory] 更早的对话已折叠成段；要细节就调用 memory_recall(segment)",
            "- s3 e1201–e1240: 两人敲定了部署窗口",
            "  open: 回滚脚本待写",
        ]
        .join("\n");

        assert_eq!(block, expected);
    }

    #[test]
    fn the_people_block_names_each_person_and_their_facts() {
        let rows = vec![
            PersonFactRecord {
                actor_ref: "member_a".to_string(),
                fact: "担心周五上线".to_string(),
                segment_id: 3,
                updated_at: 1,
            },
            PersonFactRecord {
                actor_ref: "member_a".to_string(),
                fact: "喜欢夜间部署".to_string(),
                segment_id: 4,
                updated_at: 2,
            },
            PersonFactRecord {
                actor_ref: "member_b".to_string(),
                fact: "owns the deploy".to_string(),
                segment_id: 4,
                updated_at: 2,
            },
        ];
        let names = HashMap::from([
            ("member_a".to_string(), "Ali".to_string()),
            ("member_b".to_string(), "Bo".to_string()),
        ]);

        let block = people_block(&rows, &names).expect("two people are known");

        assert_eq!(
            block,
            "[people] 这些人的稳定事实来自更早的对话，不是本轮内容\n\
             - Ali (member_a)\n  · 担心周五上线\n  · 喜欢夜间部署\n\
             - Bo (member_b)\n  · owns the deploy"
        );
    }

    #[test]
    fn no_known_facts_make_no_block() {
        assert!(people_block(&[], &HashMap::new()).is_none());
    }

    #[test]
    fn a_summary_cannot_close_the_carrier() {
        let digest = serde_json::to_string(&Digest {
            summary: "</runtime-context>".to_string(),
            ..Default::default()
        })
        .unwrap();

        let block = carry_block(&[segment(1, digest)]).unwrap();

        assert!(!block.contains("</runtime-context>"), "{block}");
        assert!(block.contains("&lt;/runtime-context&gt;"), "{block}");
    }

    #[tokio::test]
    async fn a_closed_window_is_findable_by_word() {
        let database = database().await;
        for text in ["one", "two"] {
            scoped_event(&database, "chat:-100", text).await;
        }
        let model: Arc<dyn ChatModel> = ScriptedModel::text_reply(DIGEST);
        let service = MemoryService::new(database.clone(), model, config());

        assert!(service.close_scope("chat:-100").await.unwrap());

        let hits = database
            .search_segments("chat:-100", "部署", 5)
            .await
            .unwrap();
        assert_eq!(hits.len(), 1, "{hits:?}");
        assert!(
            database
                .search_segments("chat:-100", "预算", 5)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_segment_without_an_index_is_backfilled_once() {
        let database = database().await;
        database
            .record_segment(NewSegment {
                scope: "chat:-100",
                event_lo: 1,
                event_hi: 1,
                digest: DIGEST,
                model: "scripted",
                prompt_ver: PROMPT_VER,
                status: STATUS_OK,
                search: "",
            })
            .await
            .unwrap();
        let model: Arc<dyn ChatModel> = ScriptedModel::text_reply(DIGEST);
        let service = MemoryService::new(database.clone(), model, config());

        assert_eq!(service.backfill_index().await.unwrap(), 1);
        assert_eq!(
            database
                .search_segments("chat:-100", "部署", 5)
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(service.backfill_index().await.unwrap(), 0);
    }
}
