//! memory_recall: read the folded memory of the current scope, and the
//! original events behind a segment.
//!
//! A segment is a handle, not a summary the model is asked to trust: every
//! answer can be widened back to the message ids it covers.

use std::sync::Arc;

use anyhow::{Result, anyhow};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::database::Database;
use crate::database::events::StoredEvent;
use crate::database::memory::{STATUS_OK, Segment};
use crate::event::{Event, EventOrigin};
use crate::memory::digest_of;
use crate::permissions::ToolGroup;
use crate::tools::{BoxedFuture, Tool, ToolContext};

/// How many segments the no-argument listing shows.
const LIST_SEGMENTS: usize = 10;
/// How much of each event's text a recall page shows.
const PREVIEW_CHARS: usize = 200;
/// The largest page a range request may ask for.
const RANGE_EVENTS: usize = 40;
/// How many stable facts one person listing shows.
const PERSON_FACTS: usize = 20;
/// How many segments one word search shows.
const SEARCH_HITS: usize = 5;

pub struct MemoryRecallTool {
    database: Arc<Database>,
}

impl MemoryRecallTool {
    pub fn new(database: Arc<Database>) -> Self {
        Self { database }
    }
}

#[derive(Deserialize)]
pub struct MemoryRecallArgs {
    /// A segment handle (s3 or 3): the messages behind it.
    #[serde(default)]
    pub segment: Option<String>,
    /// First event id of a range.
    #[serde(default)]
    pub from_event: Option<u64>,
    /// Last event id of a range; defaults to the newest.
    #[serde(default)]
    pub to_event: Option<u64>,
    /// Page size; capped at RANGE_EVENTS.
    #[serde(default)]
    pub limit: Option<usize>,
    /// A person's ref (member_xxx): what is known about them.
    #[serde(default)]
    pub person: Option<String>,
    /// Words to look for across the folded segments of this scope.
    #[serde(default)]
    pub query: Option<String>,
}

impl Tool for MemoryRecallTool {
    type Args = MemoryRecallArgs;
    const NAME: &'static str = "memory_recall";
    const GROUP: ToolGroup = ToolGroup::Supervisor;

    fn description(&self) -> &str {
        "Read folded memory for this scope: search it by word, list segments, open one by handle, page the original messages of an event range, or list what is known about one person."
    }

    fn system_description(&self) -> &str {
        "memory_recall answers what the [memory] block in runtime context only summarises. With query it searches the folded segments of this scope by word: every word must appear in a segment's summary, decisions, open loops, cues or people; Chinese words match as character sequences and English words match by prefix. It returns the best few segments as s<id> with a score, so open one to read what was said. With no arguments it lists the newest segments of this scope as s<id> with the event range each covers. With a segment it prints that segment's digest (summary, decisions, open loops, people, cues) and the messages behind it, so you can quote what was said instead of guessing. With from_event and to_event it pages messages by id. With person it lists the stable facts recorded about that person across every chat they were seen in — profiles are per person, not per scope. Segments and messages are scope-bound: a segment of another chat is refused."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "segment": {"type": "string", "description": "segment handle from the [memory] block, e.g. s3"},
                "from_event": {"type": "integer", "minimum": 1, "description": "first event id of a range"},
                "to_event": {"type": "integer", "minimum": 1, "description": "last event id of a range"},
                "limit": {"type": "integer", "minimum": 1, "description": "how many messages to show"},
                "person": {"type": "string", "description": "a person ref from the roster, e.g. member_a1b2: their stable facts"},
                "query": {"type": "string", "description": "words to search the folded memory of this scope for, e.g. 部署 窗口"}
            },
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let scope = ctx.scope.clone();
            let limit = args.limit.unwrap_or(RANGE_EVENTS).clamp(1, RANGE_EVENTS);

            if let Some(query) = &args.query {
                return self.search(&scope, query, limit).await;
            }

            if let Some(person) = &args.person {
                return self.open_person(person).await;
            }

            if let Some(handle) = &args.segment {
                return self.open_segment(&scope, handle, limit).await;
            }

            if let Some(from) = args.from_event {
                let to = args.to_event.unwrap_or(u64::MAX);
                if to < from {
                    return Err(anyhow!("from_event {from} is after to_event {to}"));
                }
                let bound = to.min(i64::MAX as u64) as i64;
                let events = self
                    .database
                    .events_in_scope(&scope, from as i64, bound, limit)
                    .await?;
                let mut out = format!("[scope {scope}] events from m{from}\n");
                out.push_str(&lines(&events));
                return Ok(out);
            }

            let segments = self.database.recent_segments(&scope, LIST_SEGMENTS).await?;
            if segments.is_empty() {
                return Ok(format!(
                    "[scope {scope}] no folded segments yet; use read_thread or read_trigger for older messages"
                ));
            }

            let mut out = format!("[scope {scope}] {} segment(s)\n", segments.len());
            for segment in &segments {
                let digest = digest_of(segment);
                out.push_str(&format!(
                    "- {} e{}–e{} status={}: {}\n",
                    segment.handle(),
                    segment.event_lo,
                    segment.event_hi,
                    segment.status,
                    digest.summary
                ));
            }
            out.push_str("open one with memory_recall(segment=s3) or page ids with memory_recall(from_event=1201, to_event=1240)\n");
            Ok(out)
        })
    }
}

impl MemoryRecallTool {
    async fn search(&self, scope: &str, query: &str, limit: usize) -> Result<String> {
        let limit = limit.clamp(1, SEARCH_HITS);
        let hits = self.database.search_segments(scope, query, limit).await?;
        if hits.is_empty() {
            return Ok(format!(
                "[scope {scope}] no folded segment mentions {query:?}; messages that were never folded are readable with read_thread"
            ));
        }

        let mut out = format!(
            "[scope {scope}] {} segment(s) mentioning {query:?}\n",
            hits.len()
        );
        for segment in &hits {
            let digest = digest_of(segment);
            out.push_str(&format!(
                "- {} e{}–e{}: {}\n",
                segment.handle(),
                segment.event_lo,
                segment.event_hi,
                preview(&digest.summary)
            ));
        }
        out.push_str("open one with memory_recall(segment=s3)\n");

        Ok(out)
    }

    async fn open_person(&self, person: &str) -> Result<String> {
        let facts = self.database.person_facts_of(person, PERSON_FACTS).await?;
        if facts.is_empty() {
            return Ok(format!("[person {person}] no stable facts recorded yet"));
        }

        let mut out = format!("[person {person}] {} fact(s)\n", facts.len());
        for fact in &facts {
            out.push_str(&format!("- {} (s{})\n", fact.fact, fact.segment_id));
        }

        Ok(out)
    }

    async fn open_segment(&self, scope: &str, handle: &str, limit: usize) -> Result<String> {
        let id = segment_id(handle)?;
        let segment = self
            .database
            .segment(id)
            .await?
            .ok_or_else(|| anyhow!("segment s{id} does not exist"))?;
        if segment.scope != scope {
            return Err(anyhow!(
                "segment s{id} belongs to scope {}, not {scope}",
                segment.scope
            ));
        }

        let mut out = header(&segment);
        let events = self
            .database
            .events_in_scope(scope, segment.event_lo, segment.event_hi, limit)
            .await?;
        out.push_str(&lines(&events));

        Ok(out)
    }
}

fn header(segment: &Segment) -> String {
    let digest = digest_of(segment);
    let mut out = format!(
        "[{}] scope={} e{}–e{} status={} model={} prompt_ver={}\n",
        segment.handle(),
        segment.scope,
        segment.event_lo,
        segment.event_hi,
        segment.status,
        segment.model,
        segment.prompt_ver
    );
    out.push_str(&format!("summary: {}\n", digest.summary));
    for decision in &digest.decisions {
        out.push_str(&format!("decision: {decision}\n"));
    }
    for open in &digest.open_loops {
        out.push_str(&format!("open: {open}\n"));
    }
    for person in &digest.people {
        out.push_str(&format!("person: {} — {}\n", person.actor, person.fact));
    }
    if !digest.cues.is_empty() {
        out.push_str(&format!("cues: {}\n", digest.cues.join(", ")));
    }
    if segment.status != STATUS_OK {
        out.push_str("this segment did not distil; the messages below are the source\n");
    }

    out
}

fn lines(events: &[StoredEvent]) -> String {
    if events.is_empty() {
        return "messages: none in range\n".to_string();
    }

    let mut out = format!("messages ({}):\n", events.len());
    for stored in events {
        out.push_str(&format!(
            "- m{} {}: {}\n",
            stored.id.0,
            sender_of(&stored.event),
            preview(&stored.event.plain_text())
        ));
    }

    out
}

/// s3, S3 and 3 all mean segment 3.
fn segment_id(handle: &str) -> Result<i64> {
    let trimmed = handle.trim();
    let digits = trimmed
        .strip_prefix('s')
        .or_else(|| trimmed.strip_prefix('S'))
        .unwrap_or(trimmed);
    digits
        .parse::<i64>()
        .map_err(|_| anyhow!("{handle} is not a segment handle like s3"))
}

fn sender_of(event: &Event) -> String {
    match &event.origin {
        EventOrigin::Platform(platform) => platform.envelope.sender.as_str().to_owned(),
        EventOrigin::Runtime(runtime) => format!("runtime:{:?}", runtime.kind),
    }
}

fn preview(text: &str) -> String {
    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let total = flat.chars().count();
    let mut shown: String = flat.chars().take(PREVIEW_CHARS).collect();
    if total > PREVIEW_CHARS {
        shown.push('…');
    }
    shown
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::{Channel, DeliveryTarget};
    use crate::database::events::AppendOutcome;
    use crate::event::{ActorRef, Event};

    const DIGEST: &str = r#"{"summary":"部署窗口定了","decisions":["周五上线"],"open_loops":["回滚脚本待写"],"people":[{"actor":"member_a","fact":"担心周五"}],"cues":["部署"]}"#;

    async fn database() -> Arc<Database> {
        Arc::new(Database::in_memory().await.expect("in-memory database"))
    }

    async fn scoped_event(database: &Database, scope: &str, text: &str) -> i64 {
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
        id.0 as i64
    }

    async fn segment(database: &Database, scope: &str) -> i64 {
        scoped_event(database, scope, "周五上线定了吗").await;
        let hi = scoped_event(database, scope, "就周五吧").await;
        database
            .record_segment(crate::database::memory::NewSegment {
                scope,
                event_lo: 1,
                event_hi: hi,
                digest: DIGEST,
                model: "scripted",
                prompt_ver: "seg-v1",
                status: STATUS_OK,
                search: "部署窗口 周五 上线 回滚脚本 member_a 担心周五",
            })
            .await
            .expect("record segment")
    }

    fn context(scope: &str) -> ToolContext {
        let mut ctx = crate::tools::test_context();
        ctx.scope = scope.to_string();
        ctx
    }

    fn args(segment: Option<&str>, from: Option<u64>, to: Option<u64>) -> MemoryRecallArgs {
        MemoryRecallArgs {
            segment: segment.map(str::to_string),
            from_event: from,
            to_event: to,
            limit: None,
            person: None,
            query: None,
        }
    }

    #[tokio::test]
    async fn the_listing_names_the_segments_of_this_scope() {
        let database = database().await;
        segment(&database, "chat:-100").await;
        scoped_event(&database, "chat:-200", "elsewhere").await;

        let text = MemoryRecallTool::new(database)
            .call(args(None, None, None), context("chat:-100"))
            .await
            .unwrap();

        assert!(
            text.starts_with("[scope chat:-100] 1 segment(s)\n"),
            "{text}"
        );
        assert!(
            text.contains("- s1 e1–e2 status=ok: 部署窗口定了"),
            "{text}"
        );
        assert!(text.contains("memory_recall(segment=s3)"), "{text}");
    }

    #[tokio::test]
    async fn a_segment_opens_into_its_digest_and_its_messages() {
        let database = database().await;
        segment(&database, "chat:-100").await;

        let text = MemoryRecallTool::new(database)
            .call(args(Some("s1"), None, None), context("chat:-100"))
            .await
            .unwrap();

        assert!(
            text.starts_with(
                "[s1] scope=chat:-100 e1–e2 status=ok model=scripted prompt_ver=seg-v1\n"
            ),
            "{text}"
        );
        assert!(text.contains("summary: 部署窗口定了"), "{text}");
        assert!(text.contains("decision: 周五上线"), "{text}");
        assert!(text.contains("open: 回滚脚本待写"), "{text}");
        assert!(text.contains("person: member_a — 担心周五"), "{text}");
        assert!(text.contains("cues: 部署"), "{text}");
        assert!(text.contains("- m1 member_a: 周五上线定了吗"), "{text}");
        assert!(text.contains("- m2 member_a: 就周五吧"), "{text}");
    }

    #[tokio::test]
    async fn a_segment_of_another_scope_is_refused() {
        let database = database().await;
        segment(&database, "chat:-200").await;

        let error = MemoryRecallTool::new(database)
            .call(args(Some("s1"), None, None), context("chat:-100"))
            .await
            .unwrap_err();

        assert_eq!(
            format!("{error:#}"),
            "segment s1 belongs to scope chat:-200, not chat:-100"
        );
    }

    #[tokio::test]
    async fn a_person_lists_their_facts_wherever_they_were_learned() {
        let database = database().await;
        database
            .record_person_facts(3, &[("member_a".to_string(), "担心周五上线".to_string())])
            .await
            .unwrap();
        database
            .record_person_facts(7, &[("member_b".to_string(), "writes rust".to_string())])
            .await
            .unwrap();

        let args = MemoryRecallArgs {
            segment: None,
            from_event: None,
            to_event: None,
            limit: None,
            person: Some("member_a".to_string()),
            query: None,
        };
        let text = MemoryRecallTool::new(database)
            .call(args, context("chat:-100"))
            .await
            .unwrap();

        assert_eq!(text, "[person member_a] 1 fact(s)\n- 担心周五上线 (s3)\n");
    }

    #[tokio::test]
    async fn an_unknown_person_has_no_facts() {
        let database = database().await;
        let args = MemoryRecallArgs {
            segment: None,
            from_event: None,
            to_event: None,
            limit: None,
            person: Some("member_nobody".to_string()),
            query: None,
        };

        let text = MemoryRecallTool::new(database)
            .call(args, context("chat:-100"))
            .await
            .unwrap();

        assert_eq!(text, "[person member_nobody] no stable facts recorded yet");
    }

    #[tokio::test]
    async fn a_range_pages_the_original_messages() {
        let database = database().await;
        segment(&database, "chat:-100").await;

        let page = MemoryRecallTool::new(database.clone())
            .call(args(None, Some(2), Some(2)), context("chat:-100"))
            .await
            .unwrap();

        assert!(page.contains("- m2 member_a: 就周五吧"), "{page}");
        assert!(!page.contains("- m1 "), "{page}");
    }

    #[tokio::test]
    async fn a_backwards_range_and_a_bad_handle_are_reported() {
        let database = database().await;
        segment(&database, "chat:-100").await;
        let tool = MemoryRecallTool::new(database);

        let backwards = tool
            .call(args(None, Some(5), Some(2)), context("chat:-100"))
            .await
            .unwrap_err();
        assert_eq!(format!("{backwards:#}"), "from_event 5 is after to_event 2");

        let handle = tool
            .call(args(Some("sX"), None, None), context("chat:-100"))
            .await
            .unwrap_err();
        assert_eq!(format!("{handle:#}"), "sX is not a segment handle like s3");
    }

    #[tokio::test]
    async fn a_word_search_names_the_segments_that_mention_it() {
        let database = database().await;
        segment(&database, "chat:-100").await;
        let tool = MemoryRecallTool::new(database);

        let found = tool
            .call(
                MemoryRecallArgs {
                    query: Some("部署".to_string()),
                    ..args(None, None, None)
                },
                context("chat:-100"),
            )
            .await
            .unwrap();
        assert_eq!(
            found,
            "[scope chat:-100] 1 segment(s) mentioning \"部署\"\n\
             - s1 e1–e2: 部署窗口定了\n\
             open one with memory_recall(segment=s3)\n"
        );

        let missing = tool
            .call(
                MemoryRecallArgs {
                    query: Some("预算".to_string()),
                    ..args(None, None, None)
                },
                context("chat:-100"),
            )
            .await
            .unwrap();
        assert_eq!(
            missing,
            "[scope chat:-100] no folded segment mentions \"预算\"; messages that were never folded are readable with read_thread"
        );
    }
}
