//! Mid-term Thread memory: one bounded summary per recently active Thread.
//!
//! The Router does not carry whole Threads in its prompt. It carries a hot list:
//! title, summary, last activity, Ticket state and one open loop. Anything else
//! is found with search_threads or read with read_thread. The summary is
//! rebuildable from the message stream, so a failed pass keeps the old one.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, anyhow};
use futures::StreamExt;
use serde::Deserialize;
use tokio::time::MissedTickBehavior;
use tracing::{info, warn};

use crate::config::model_provider::ChatModel;
use crate::config::ticket::TicketThreadMemoryConfig;
use crate::database::Database;
use crate::event::Timestamp;
use crate::llm::{ChatMessage, ChatRequest, ChatStreamEvent};
use crate::ticket::{
    HotThread, ScopeBreath, ThreadMemory, ThreadMemoryStatus, ThreadMessage, ThreadParticipation,
};

const SYSTEM_PROMPT: &str = "你是 Thread 记忆整理器。输入是一个 Thread 的标题、上一版摘要和新增消息。\n把新增消息压成一段中期记忆：只写消息支持的事实，不推测、不评价。\n只输出一个 JSON 对象，不要代码块、不要额外文字。字段：\n{\n  \"summary\": \"不超过 240 字，第三人称，保留结论、决定、当前状态\",\n  \"open_loops\": [\"未完成、待办、悬而未决，每条一句\"],\n  \"keywords\": [\"以后搜索这个 Thread 会用到的词：项目、错误码、人名\"]\n}\n没有内容就给空数组，summary 不能为空。中文输出。";

/// How much of one message reaches the summarizer.
const MESSAGE_CHARS: usize = 600;
/// How much of a summary a [threads] line carries.
const HOT_SUMMARY_CHARS: usize = 180;
/// How much of a title a [threads] line carries.
const HOT_TITLE_CHARS: usize = 32;

#[derive(Debug, Clone, Default, Deserialize)]
struct ThreadDigest {
    #[serde(default)]
    summary: String,
    #[serde(default)]
    open_loops: Vec<String>,
    #[serde(default)]
    keywords: Vec<String>,
}

pub struct ThreadMemoryService {
    database: Arc<Database>,
    model: Arc<dyn ChatModel>,
    config: TicketThreadMemoryConfig,
}

impl ThreadMemoryService {
    pub fn new(
        database: Arc<Database>,
        model: Arc<dyn ChatModel>,
        config: TicketThreadMemoryConfig,
    ) -> Arc<Self> {
        Arc::new(Self {
            database,
            model,
            config,
        })
    }

    pub async fn run(self: Arc<Self>) {
        let mut ticker = tokio::time::interval(Duration::from_secs(self.config.tick_secs));
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

        loop {
            ticker.tick().await;
            match self.summarize_due().await {
                Ok(0) => {}
                Ok(done) => info!(target: "thread_memory", "summarized {done} thread(s) this tick"),
                Err(error) => {
                    warn!(target: "thread_memory", "thread memory tick failed: {error:#}")
                }
            }
        }
    }

    /// One pass over every scope with Threads. Only hot Threads are considered,
    /// and only when enough new messages arrived or the Thread went quiet.
    pub async fn summarize_due(&self) -> Result<usize> {
        let now = Timestamp::now().as_millis();
        let mut done = 0;
        for scope in self.database.thread_scopes().await? {
            let threads = self
                .database
                .hot_threads(&scope, self.config.hot_threads, now)
                .await?;
            for thread in threads {
                if !self.due(&thread, now) {
                    continue;
                }
                match self.summarize_thread(&thread.id, now).await {
                    Ok(true) => done += 1,
                    Ok(false) => {}
                    Err(error) => {
                        warn!(
                            target: "thread_memory",
                            "summarizing {} failed: {error:#}",
                            thread.id
                        );
                    }
                }
            }
        }
        done += self.drain_jobs(now).await?;
        Ok(done)
    }

    /// Cold Threads are queued by read_thread instead of being scanned every
    /// tick. A failed entry stays queued but is skipped until retry_secs has
    /// passed, so a bad Thread cannot spin the summarizer.
    async fn drain_jobs(&self, now: i64) -> Result<usize> {
        const JOB_BATCH: usize = 16;
        let retry_ms = self.config.retry_secs as i64 * 1_000;
        let mut done = 0;
        for thread_id in self
            .database
            .thread_memory_jobs_ready(JOB_BATCH, now - retry_ms)
            .await?
        {
            match self.summarize_thread(&thread_id, now).await {
                Ok(true) => {
                    self.database.delete_thread_memory_job(&thread_id).await?;
                    done += 1;
                }
                Ok(false) => {
                    self.database.delete_thread_memory_job(&thread_id).await?;
                }
                Err(error) => {
                    warn!(
                        target: "thread_memory",
                        "summarizing queued {} failed: {error:#}",
                        thread_id
                    );
                }
            }
        }
        Ok(done)
    }

    fn due(&self, thread: &HotThread, now: i64) -> bool {
        if thread.messages == 0 {
            return false;
        }
        if let Some(memory) = &thread.memory
            && memory.status == ThreadMemoryStatus::Failed
        {
            let retry_after = self.config.retry_secs as i64 * 1_000;
            if now - memory.summary_at < retry_after {
                return false;
            }
        }
        let idle_after = self.config.idle_secs as i64 * 1_000;
        thread.new_messages >= self.config.summarize_after_messages
            || (thread.new_messages > 0 && thread.last_at <= now - idle_after)
    }

    pub async fn summarize_thread(&self, thread_id: &str, now: i64) -> Result<bool> {
        let previous = self.database.thread_memory(thread_id).await?;
        let after = previous
            .as_ref()
            .map(|memory| memory.source_at)
            .unwrap_or(0);
        let after_id = previous
            .as_ref()
            .and_then(|memory| memory.source_ref.clone());
        let messages = self
            .database
            .thread_messages_since(
                thread_id,
                after,
                after_id.as_deref(),
                self.config.max_messages,
            )
            .await?;
        if messages.is_empty() {
            return Ok(false);
        }

        match self
            .summarize(thread_id, previous.as_ref(), &messages)
            .await
        {
            Ok(digest) => {
                let last = messages.last().expect("messages is not empty");
                let memory = ThreadMemory {
                    thread_id: thread_id.to_string(),
                    summary: clip(digest.summary.trim(), self.config.max_summary_chars),
                    open_loops: clean_list(digest.open_loops),
                    keywords: clean_list(digest.keywords),
                    source_at: last.at,
                    source_ref: Some(last.id.clone()),
                    summary_at: now,
                    status: ThreadMemoryStatus::Ok,
                    dirty: false,
                };
                self.database.save_thread_memory(&memory).await?;
                Ok(true)
            }
            Err(error) => {
                let old = previous.unwrap_or_else(|| ThreadMemory::new(thread_id, ""));
                let failed = ThreadMemory {
                    thread_id: thread_id.to_string(),
                    summary: old.summary,
                    open_loops: old.open_loops,
                    keywords: old.keywords,
                    source_at: old.source_at,
                    source_ref: old.source_ref,
                    summary_at: now,
                    status: ThreadMemoryStatus::Failed,
                    dirty: true,
                };
                // Keep the old summary usable; only the status and next retry
                // move. A failure must not erase what the Thread already had.
                self.database.save_thread_memory(&failed).await?;
                Err(error)
            }
        }
    }

    async fn summarize(
        &self,
        thread_id: &str,
        previous: Option<&ThreadMemory>,
        messages: &[ThreadMessage],
    ) -> Result<ThreadDigest> {
        let thread = self
            .database
            .load_thread(thread_id)
            .await?
            .ok_or_else(|| anyhow!("thread {thread_id} does not exist"))?;
        let mut prompt = format!("[thread] {thread_id}\n");
        if let Some(title) = thread
            .title
            .as_deref()
            .filter(|title| !title.trim().is_empty())
        {
            prompt.push_str(&format!("[title] {title}\n"));
        }
        if let Some(previous) = previous {
            prompt.push_str(&format!(
                "[previous summary] {}\n",
                clip(previous.summary.trim(), 800)
            ));
        }
        prompt.push_str("[new messages]\n");
        for message in messages {
            prompt.push_str(&format!(
                "{}: {}\n",
                role_name(message),
                clip(message.text.trim(), MESSAGE_CHARS)
            ));
        }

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

        let text = tokio::time::timeout(self.config.timeout(), call)
            .await
            .map_err(|_| {
                anyhow!(
                    "thread summary timed out after {}ms",
                    self.config.timeout_ms
                )
            })??;
        parse_digest(&text)
            .ok_or_else(|| anyhow!("thread summary returned no digest: {}", clip(&text, 200)))
    }
}

/// One [threads] block: bounded lines, each pointing at read_thread.
pub fn render_threads_block(threads: &[HotThread], now: i64) -> String {
    let mut out = String::from(
        "[threads] 最近活跃的 Thread（摘要，不是原文）；要原话用 read_thread(<id>)，要搜索用 search_threads\n",
    );
    for thread in threads {
        let title = thread
            .title
            .as_deref()
            .filter(|title| !title.trim().is_empty())
            .or(thread.last_text.as_deref())
            .map(|text| one_line(text, HOT_TITLE_CHARS))
            .unwrap_or_else(|| "(untitled)".to_string());
        let summary = thread
            .memory
            .as_ref()
            .map(|memory| one_line(memory.summary.trim(), HOT_SUMMARY_CHARS))
            .filter(|summary| !summary.is_empty())
            .unwrap_or_else(|| "(no summary yet)".to_string());
        let ticket = match (thread.ticket_id.as_deref(), thread.ticket_state.as_deref()) {
            (Some(id), Some(state)) => format!("{state} {id}"),
            (Some(id), None) => id.to_string(),
            _ => "unwatched".to_string(),
        };
        let open = thread
            .memory
            .as_ref()
            .and_then(|memory| memory.open_loops.first())
            .map(|line| one_line(line, 60))
            .filter(|line| !line.is_empty())
            .unwrap_or_else(|| "-".to_string());
        out.push_str(&format!(
            "- {} \"{}\" | {} | {} | {} | open: {} | read_thread({})\n",
            thread.id,
            title,
            summary,
            age(now - thread.last_at),
            ticket,
            open,
            thread.id
        ));
        if let Some(line) = participation_line(thread) {
            out.push_str(&line);
        }
    }
    out
}

/// The recent-participation fact line inside [state]: what the whole scope
/// looked like over the last ten minutes, including messages that never joined
/// a Thread. Facts only; what to do about them is in the Router prompt.
pub fn render_scope_breath(scope: Option<&ScopeBreath>, now: i64) -> Option<String> {
    let scope = scope.filter(|scope| !scope.is_empty())?;
    let mut line = format!(
        "- 最近 10 分钟: 你 {} 条 / 人类 {} 条",
        scope.you, scope.humans
    );
    if let Some(last) = scope.last_out_at {
        let stamp = crate::clock::process().at_stamp(last, now);
        line.push_str(&format!("；你最后一条 {stamp}"));
        match scope.humans_since_last {
            Some(0) => line.push_str("，之后没人说话"),
            Some(humans) => line.push_str(&format!("，之后人类 {humans} 条")),
            None => {}
        }
    }
    line.push('\n');
    Some(line)
}

/// The participation ledger line printed under a Thread's summary line: how
/// many messages the bot sent there over the last day, how many were answered,
/// and how many of its latest still have no answer. Facts only; the Router
/// prompt says what to do about them.
fn participation_line(thread: &HotThread) -> Option<String> {
    participation_text(thread.participation).map(|line| format!("  {line}\n"))
}

/// One Thread's participation fact line without indentation, shared by the
/// [threads] block and every read path that opens a Thread by id.
pub fn participation_text(participation: ThreadParticipation) -> Option<String> {
    if participation.is_empty() {
        return None;
    }
    let mut line = format!(
        "参与(24h): 你 {} 条 / 被回 {} 条",
        participation.talked, participation.answered
    );
    if participation.streak > 0 {
        line.push_str(&format!(" / 连续 {} 条没人接", participation.streak));
    }
    Some(line)
}

fn parse_digest(text: &str) -> Option<ThreadDigest> {
    let start = text.find('{')?;
    let end = text.rfind('}')?;
    if end <= start {
        return None;
    }
    let digest: ThreadDigest = serde_json::from_str(&text[start..=end]).ok()?;
    if digest.summary.trim().is_empty() {
        return None;
    }
    Some(digest)
}

fn role_name(message: &ThreadMessage) -> &'static str {
    match message.role {
        crate::ticket::ContextRole::User => "user",
        crate::ticket::ContextRole::Service => "service",
        crate::ticket::ContextRole::Assistant => "assistant",
    }
}

fn clean_list(values: Vec<String>) -> Vec<String> {
    values
        .into_iter()
        .map(|value| one_line(value.trim(), 160))
        .filter(|value| !value.is_empty())
        .take(8)
        .collect()
}

fn one_line(text: &str, max: usize) -> String {
    let text = text.split_whitespace().collect::<Vec<_>>().join(" ");
    clip(&text, max)
}

fn clip(text: &str, max: usize) -> String {
    let mut out = String::new();
    for (index, ch) in text.chars().enumerate() {
        if index >= max {
            out.push('…');
            break;
        }
        out.push(ch);
    }
    out
}

fn age(delta_ms: i64) -> String {
    let seconds = delta_ms.max(0) / 1_000;
    if seconds < 60 {
        "now".to_string()
    } else if seconds < 3_600 {
        format!("-{}m", seconds / 60)
    } else if seconds < 86_400 {
        format!("-{}h", seconds / 3_600)
    } else {
        format!("-{}d", seconds / 86_400)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::model_provider::testing::ScriptedModel;
    use crate::database::Database;
    use crate::llm::{ApiFailure, Error as LlmError};
    use crate::ticket::{
        Conversation, ConversationKind, HotThread, Thread, ThreadMemory, ThreadParticipation,
        Trigger, TriggerDraft, TriggerKind,
    };

    #[test]
    fn threads_block_is_one_bounded_line_per_thread() {
        let mut memory = ThreadMemory::new("t1", "部署完成，等验证");
        memory.open_loops = vec!["验证".to_string()];
        let thread = HotThread {
            id: "t1".to_string(),
            conversation_id: "c1".to_string(),
            title: Some("部署".to_string()),
            last_at: 0,
            messages: 3,
            new_messages: 3,
            last_text: Some("可以了".to_string()),
            ticket_id: Some("tk-1".to_string()),
            ticket_state: Some("open".to_string()),
            memory: Some(memory),
            participation: ThreadParticipation::default(),
        };

        let text = render_threads_block(&[thread], 1_000_000);
        assert_eq!(
            text,
            "[threads] 最近活跃的 Thread（摘要，不是原文）；要原话用 read_thread(<id>)，要搜索用 search_threads\n\
             - t1 \"部署\" | 部署完成，等验证 | -16m | open tk-1 | open: 验证 | read_thread(t1)\n"
        );
    }

    #[test]
    fn participation_line_follows_a_thread_and_calls_out_an_unanswered_streak() {
        let mut thread = HotThread {
            id: "t1".to_string(),
            conversation_id: "c1".to_string(),
            title: Some("部署".to_string()),
            last_at: 700,
            messages: 6,
            new_messages: 0,
            last_text: None,
            ticket_id: None,
            ticket_state: None,
            memory: None,
            participation: ThreadParticipation {
                talked: 17,
                answered: 2,
                streak: 10,
                last_out_at: Some(400),
            },
        };
        assert_eq!(
            render_threads_block(std::slice::from_ref(&thread), 700),
            [
                "[threads] 最近活跃的 Thread（摘要，不是原文）；要原话用 read_thread(<id>)，要搜索用 search_threads",
                "- t1 \"部署\" | (no summary yet) | now | unwatched | open: - | read_thread(t1)",
                "  参与(24h): 你 17 条 / 被回 2 条 / 连续 10 条没人接",
                "",
            ]
            .join("\n")
        );

        thread.participation = ThreadParticipation {
            talked: 2,
            answered: 1,
            streak: 1,
            last_out_at: Some(400),
        };
        assert_eq!(
            render_threads_block(std::slice::from_ref(&thread), 700),
            [
                "[threads] 最近活跃的 Thread（摘要，不是原文）；要原话用 read_thread(<id>)，要搜索用 search_threads",
                "- t1 \"部署\" | (no summary yet) | now | unwatched | open: - | read_thread(t1)",
                "  参与(24h): 你 2 条 / 被回 1 条 / 连续 1 条没人接",
                "",
            ]
            .join("\n")
        );

        thread.participation = ThreadParticipation::default();
        assert_eq!(
            render_threads_block(std::slice::from_ref(&thread), 700),
            [
                "[threads] 最近活跃的 Thread（摘要，不是原文）；要原话用 read_thread(<id>)，要搜索用 search_threads",
                "- t1 \"部署\" | (no summary yet) | now | unwatched | open: - | read_thread(t1)",
                "",
            ]
            .join("\n")
        );
    }

    #[test]
    fn scope_breath_line_prints_whole_scope_recent_counts() {
        let scope = ScopeBreath {
            you: 3,
            humans: 9,
            last_out_at: Some(500),
            humans_since_last: Some(4),
        };
        assert_eq!(
            render_scope_breath(Some(&scope), 700),
            Some(
                "- 最近 10 分钟: 你 3 条 / 人类 9 条；你最后一条 00:00，之后人类 4 条\n"
                    .to_string()
            )
        );
        assert_eq!(render_scope_breath(None, 700), None);
        assert_eq!(
            render_scope_breath(Some(&ScopeBreath::default()), 700),
            None
        );
    }

    async fn seeded_db() -> Arc<Database> {
        let db = Arc::new(Database::in_memory().await.unwrap());
        let conversation = Conversation::new(
            "c1",
            "telegram",
            "bot",
            "-100",
            ConversationKind::Group,
            "chat:-100",
            10,
        )
        .unwrap();
        db.save_conversation(&conversation).await.unwrap();
        let mut thread = Thread::reply_chain("t1", &conversation, "telegram", "tr-1", 10).unwrap();
        thread.touch(30);
        db.save_thread(&thread).await.unwrap();
        for (id, text, at) in [
            ("tr-1", "部署到测试环境", 10),
            ("tr-2", "看日志", 20),
            ("tr-3", "可以了", 30),
        ] {
            let mut trigger = Trigger::new(TriggerDraft::new(
                id,
                "c1",
                "chat:-100",
                "telegram",
                TriggerKind::Work,
                at,
            ))
            .unwrap();
            trigger.thread_id = Some("t1".to_string());
            trigger.text = Some(text.to_string());
            db.save_trigger(&trigger).await.unwrap();
        }
        db
    }

    #[tokio::test]
    async fn a_summary_advances_the_source_and_clears_the_backlog() {
        let db = seeded_db().await;
        let model = ScriptedModel::text_reply(
            r#"{"summary":"部署完成，等验证","open_loops":["验证"],"keywords":["部署"]}"#,
        );
        let service =
            ThreadMemoryService::new(db.clone(), model, TicketThreadMemoryConfig::default());

        assert!(service.summarize_thread("t1", 1_000).await.unwrap());
        let memory = db.thread_memory("t1").await.unwrap().unwrap();
        assert_eq!(memory.summary, "部署完成，等验证");
        assert_eq!(memory.open_loops, vec!["验证".to_string()]);
        assert_eq!(memory.source_at, 30);
        assert_eq!(memory.source_ref.as_deref(), Some("tr-3"));
        assert_eq!(memory.status, ThreadMemoryStatus::Ok);
        assert!(!memory.dirty);

        let hot = db.hot_threads("chat:-100", 8, 1_000_000).await.unwrap();
        assert_eq!(hot[0].new_messages, 0);
        assert!(!service.due(&hot[0], 1_000));
    }

    #[tokio::test]
    async fn a_failed_summary_keeps_the_previous_text() {
        let db = seeded_db().await;
        let mut previous = ThreadMemory::new("t1", "上一版摘要");
        previous.source_at = 10;
        db.save_thread_memory(&previous).await.unwrap();
        let model = ScriptedModel::scripted(vec![
            crate::config::model_provider::testing::ScriptedReply::Fail(LlmError::Api(
                ApiFailure {
                    status: Some(503),
                    code: None,
                    message: "provider said no".to_string(),
                },
            )),
        ]);
        let service =
            ThreadMemoryService::new(db.clone(), model, TicketThreadMemoryConfig::default());

        assert!(service.summarize_thread("t1", 1_000).await.is_err());
        let memory = db.thread_memory("t1").await.unwrap().unwrap();
        assert_eq!(memory.summary, "上一版摘要");
        assert_eq!(memory.source_at, 10);
        assert_eq!(memory.status, ThreadMemoryStatus::Failed);
        assert!(memory.dirty);
        assert_eq!(memory.summary_at, 1_000);
    }

    #[tokio::test]
    async fn a_queued_cold_thread_is_summarized_and_the_job_is_cleared() {
        let db = seeded_db().await;
        db.enqueue_thread_memory("t1", "read", 40).await.unwrap();
        let model = ScriptedModel::text_reply(
            r#"{"summary":"部署完成","open_loops":[],"keywords":["部署"]}"#,
        );
        let service =
            ThreadMemoryService::new(db.clone(), model, TicketThreadMemoryConfig::default());

        assert_eq!(service.drain_jobs(1_000).await.unwrap(), 1);
        assert!(db.thread_memory_jobs(10).await.unwrap().is_empty());
        let memory = db.thread_memory("t1").await.unwrap().unwrap();
        assert_eq!(memory.summary, "部署完成");
        assert_eq!(memory.source_at, 30);
    }
}
