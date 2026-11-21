//! Chain-of-recall readers (§3.3): `read_trigger`, `read_thread`, `read_worker`.
//!
//! Each answer is inline up to a small budget and spills the rest behind a
//! marker; every answer also carries the next hop's id, so the router can walk
//! trigger → thread → worker → thread without ever loading a transcript.

use std::sync::Arc;

use anyhow::{Result, anyhow};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::database::Database;
use crate::database::events::EventQuery;
use crate::event::{Event, EventId, EventOrigin};
use crate::permissions::ToolGroup;
use crate::thread::ThreadId;
use crate::tools::dispatch::trigger_id;
use crate::tools::{BoxedFuture, Tool, ToolContext};

/// The inline preview §3.3 shows before the spill marker.
const PREVIEW_CHARS: usize = 50;
const BRIEF_CHARS: usize = 80;
const RECENT_EVENTS: usize = 5;
const RECENT_REPORTS: usize = 3;

fn flat(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// A one-line preview and the total character count, so the model knows how
/// much it is not seeing.
fn preview(text: &str, limit: usize) -> (String, usize) {
    let text = flat(text);
    let total = text.chars().count();
    let mut shown: String = text.chars().take(limit).collect();
    if total > limit {
        shown.push('…');
    }
    (shown, total)
}

fn sender_of(event: &Event) -> String {
    match &event.origin {
        EventOrigin::Platform(platform) => platform.envelope.sender.as_str().to_owned(),
        EventOrigin::Runtime(_) => "runtime".to_owned(),
    }
}

fn neighbour_line(row: Option<crate::database::events::StoredEvent>) -> String {
    let Some(stored) = row else {
        return "none".to_owned();
    };
    let (text, _) = preview(&stored.event.plain_text(), 40);
    format!("m{} {}: {text}", stored.id.0, sender_of(&stored.event))
}

fn message_line(id: EventId, event: &Event) -> String {
    let (text, _) = preview(&event.plain_text(), 40);
    format!("- m{} {}: {text}", id.0, sender_of(event))
}

pub struct ReadTriggerTool {
    database: Arc<Database>,
}

impl ReadTriggerTool {
    pub fn new(database: Arc<Database>) -> Self {
        Self { database }
    }
}

#[derive(Deserialize)]
pub struct ReadTriggerArgs {
    /// The message id shown in a batch (`m108` or `108`).
    pub id: String,
    /// Read the spilled remainder instead of the preview.
    #[serde(default)]
    pub full: bool,
}

impl Tool for ReadTriggerTool {
    type Args = ReadTriggerArgs;
    const NAME: &'static str = "read_trigger";
    const GROUP: ToolGroup = ToolGroup::Supervisor;

    fn description(&self) -> &str {
        "Read one message by id (m108): its thread, the worker handling it,          neighbouring message ids, and a short preview. Set full=true for the          spilled remainder."
    }

    fn system_description(&self) -> &str {
        "read_trigger reads a message the batch only previewed. The answer          names its thread and neighbours; use read_thread or read_worker to          follow those ids instead of asking for a transcript. full=true only          widens this one message."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "id": {"type": "string", "description": "message id from the batch, e.g. m108"},
                "full": {"type": "boolean", "description": "read the spilled remainder of this message"}
            },
            "required": ["id"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, _ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let id = trigger_id(&args.id)?;
            let stored = self
                .database
                .get_event(id)
                .await?
                .ok_or_else(|| anyhow!("no message m{}", id.0))?;
            let thread = crate::thread::thread_of(&stored.event);
            let text = stored.event.plain_text();
            let (shown, total) = preview(&text, PREVIEW_CHARS);

            let mut out = String::new();
            out.push_str(&format!(
                "[trigger m{}] from={} thread={}\n",
                id.0,
                sender_of(&stored.event),
                thread.as_ref().map(ThreadId::as_str).unwrap_or("(runtime)")
            ));

            if let Some(thread) = &thread {
                if let Some(worker) = self
                    .database
                    .live_worker_for_trigger(thread, id.0 as i64)
                    .await?
                {
                    out.push_str(&format!("worker: {worker}\n"));
                }
                let (previous, next) = self.database.neighbours(thread.as_str(), id).await?;
                out.push_str(&format!("prev: {}\n", neighbour_line(previous)));
                out.push_str(&format!("next: {}\n", neighbour_line(next)));
            }

            if args.full {
                out.push_str(&format!("text:\n{}\n", text.trim()));
            } else {
                out.push_str(&format!(
                    "text: {shown} ({total} chars; full=true reads the rest)\n"
                ));
            }
            Ok(out)
        })
    }
}

pub struct ReadThreadTool {
    database: Arc<Database>,
}

impl ReadThreadTool {
    pub fn new(database: Arc<Database>) -> Self {
        Self { database }
    }
}

#[derive(Deserialize)]
pub struct ReadThreadArgs {
    /// The thread id shown in runtime context.
    pub id: String,
}

impl Tool for ReadThreadTool {
    type Args = ReadThreadArgs;
    const NAME: &'static str = "read_thread";
    const GROUP: ToolGroup = ToolGroup::Supervisor;

    fn description(&self) -> &str {
        "Read a thread by id: counters, the last few messages, its trigger and          worker ids, and the latest report. Older messages stay spilled."
    }

    fn system_description(&self) -> &str {
        "read_thread gives the shape of a thread: event count, recent message          previews, trigger ids and worker ids. Follow a trigger with          read_trigger or a worker with read_worker; there is no transcript dump."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {"id": {"type": "string", "description": "thread id from runtime context"}},
            "required": ["id"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, _ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let thread = ThreadId::from(args.id);
            let row = self.database.thread_row(thread.as_str()).await?;
            let (total, recent) = self
                .database
                .list_events(EventQuery {
                    thread: Some(thread.as_str().to_owned()),
                    limit: RECENT_EVENTS,
                    ..Default::default()
                })
                .await?;
            let live = self.database.live_workers_for(&thread).await?;
            let reports = self.database.reports_for_thread(&thread).await?;

            let mut out = String::new();
            match &row {
                Some(row) => out.push_str(&format!(
                    "[thread {}] platform={} container={} anchor={} events={} workers={} reports={}\n",
                    row.thread_id,
                    row.platform,
                    row.container,
                    row.anchor,
                    row.event_count,
                    row.worker_count,
                    row.report_count
                )),
                None => out.push_str(&format!(
                    "[thread {}] not indexed yet; {} events on record\n",
                    thread, total
                )),
            }

            if recent.is_empty() {
                out.push_str("recent: none\n");
            } else {
                out.push_str(&format!("recent (last {}):\n", recent.len()));
                for record in &recent {
                    out.push_str(&message_line(record.id, &record.event));
                    out.push('\n');
                }
            }

            let trigger_ids = recent
                .iter()
                .rev()
                .map(|record| format!("m{}", record.id.0))
                .collect::<Vec<_>>()
                .join(" ");
            out.push_str(&format!("trigger_ids: {trigger_ids}\n"));

            let mut worker_ids: Vec<String> = Vec::new();
            for worker in &live {
                worker_ids.push(format!("{} ({})", worker.id, worker.status));
            }
            if let Some(row) = &row {
                for (id, kind) in &row.subscribers {
                    if !worker_ids.iter().any(|seen| seen.starts_with(id.as_str())) {
                        worker_ids.push(format!("{id} ({kind})"));
                    }
                }
            }
            out.push_str(&format!(
                "worker_ids: {}\n",
                if worker_ids.is_empty() {
                    "none".to_owned()
                } else {
                    worker_ids.join(" ")
                }
            ));

            match reports.last() {
                Some(report) => {
                    let (digest, _) = preview(&report.digest, 60);
                    out.push_str(&format!(
                        "last report: {} {} — {digest}\n",
                        report.worker_id, report.intent
                    ));
                }
                None => out.push_str("last report: none\n"),
            }

            let older = total.saturating_sub(recent.len());
            if older > 0 {
                let first = recent.last().map(|record| record.id.0).unwrap_or_default();
                out.push_str(&format!(
                    "spilled: {older} older messages — read_trigger(m{first}) and walk prev\n"
                ));
            }
            Ok(out)
        })
    }
}

pub struct ReadWorkerTool {
    database: Arc<Database>,
}

impl ReadWorkerTool {
    pub fn new(database: Arc<Database>) -> Self {
        Self { database }
    }
}

#[derive(Deserialize)]
pub struct ReadWorkerArgs {
    /// The worker id shown in batch reports (`w1`).
    pub id: String,
}

impl Tool for ReadWorkerTool {
    type Args = ReadWorkerArgs;
    const NAME: &'static str = "read_worker";
    const GROUP: ToolGroup = ToolGroup::Supervisor;

    fn description(&self) -> &str {
        "Read a worker by id: status, role, the thread it watches, its brief          preview and its latest reports."
    }

    fn system_description(&self) -> &str {
        "read_worker shows what a worker is doing and which thread it belongs          to. Follow thread_id with read_thread when you need the conversation          around its work."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {"id": {"type": "string", "description": "worker id from a report, e.g. w1"}},
            "required": ["id"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, _ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let worker = self
                .database
                .worker_by_id(&args.id)
                .await?
                .ok_or_else(|| anyhow!("no worker {}", args.id))?;
            let reports = self
                .database
                .reports_by_worker(&worker.id, RECENT_REPORTS)
                .await?;
            let (brief, brief_len) = preview(&worker.brief, BRIEF_CHARS);

            let mut out = String::new();
            out.push_str(&format!(
                "[worker {}] status={} kind={} role={} name={}\n",
                worker.id,
                worker.status,
                worker.kind,
                worker.role,
                if worker.name.is_empty() {
                    "-"
                } else {
                    worker.name.as_str()
                }
            ));
            out.push_str(&format!("thread_id: {}\n", worker.thread_id));
            if let Some(trigger) = worker.trigger_event_id {
                out.push_str(&format!("trigger: m{trigger}\n"));
            }
            out.push_str(&format!("brief: {brief} ({brief_len} chars)\n"));

            if reports.is_empty() {
                out.push_str("reports: none\n");
            } else {
                out.push_str("reports:\n");
                for report in &reports {
                    let (digest, _) = preview(&report.digest, 60);
                    out.push_str(&format!("- {} — {digest}\n", report.intent));
                }
            }
            Ok(out)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::{Channel, DeliveryTarget};
    use crate::database::events::AppendOutcome;
    use crate::database::workers::WorkerRecord;
    use crate::event::{ActorRef, Timestamp};
    use crate::tools::test_context;

    async fn seed() -> (Arc<Database>, ThreadId, EventId) {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let target = DeliveryTarget::direct(Channel::Webui, "default", "owner");
        let texts = [
            "first message",
            "second message: please look into the failing build in detail and explain it",
            "third message",
        ];
        let mut thread = None;
        let mut trigger = None;
        for (index, text) in texts.iter().enumerate() {
            let event = Event::platform_text(
                target.clone(),
                ActorRef::new("owner"),
                "webui".to_owned(),
                *text,
            );
            thread = database.ensure_thread(&event).await.unwrap();
            let AppendOutcome::Appended(id) = database.append_event(&event).await.unwrap() else {
                panic!("seed events must be new");
            };
            if index == 1 {
                trigger = Some(id);
            }
        }
        let thread = thread.expect("webui dm has a thread");
        let trigger = trigger.expect("second message exists");
        database
            .create_worker(&WorkerRecord {
                id: "w1".to_owned(),
                kind: "task".to_owned(),
                thread_id: thread.as_str().to_owned(),
                session_key: "agent:main:worker:w1".to_owned(),
                role: "ops".to_owned(),
                status: "running".to_owned(),
                brief: "look into the failing build".to_owned(),
                name: "查 build".to_owned(),
                trigger_event_id: Some(trigger.0 as i64),
                created_at: 0,
                finished_at: None,
            })
            .await
            .unwrap();
        (database, thread, trigger)
    }

    #[tokio::test]
    async fn read_trigger_inlines_the_preview_and_the_next_hop() {
        let (database, thread, trigger) = seed().await;
        let output = ReadTriggerTool::new(database)
            .call(
                ReadTriggerArgs {
                    id: format!("m{}", trigger.0),
                    full: false,
                },
                test_context(),
            )
            .await
            .unwrap();

        assert!(output.contains(&format!(
            "[trigger m{}] from=owner thread={}",
            trigger.0,
            thread.as_str()
        )));
        assert!(output.contains("worker: w1"));
        assert!(output.contains("prev: m1 owner: first message"));
        assert!(output.contains("next: m3 owner: third message"));
        assert!(output.contains("full=true reads the rest"));
    }

    #[tokio::test]
    async fn read_trigger_full_reads_the_spilled_text() {
        let (database, _, trigger) = seed().await;
        let output = ReadTriggerTool::new(database)
            .call(
                ReadTriggerArgs {
                    id: format!("m{}", trigger.0),
                    full: true,
                },
                test_context(),
            )
            .await
            .unwrap();

        assert!(output.contains("text:\nsecond message: please look into the failing build"));
        assert!(output.contains("explain it"));
        assert!(!output.contains("full=true reads the rest"));
    }

    #[tokio::test]
    async fn read_trigger_rejects_a_non_message_id() {
        let (database, _, _) = seed().await;
        let error = ReadTriggerTool::new(database)
            .call(
                ReadTriggerArgs {
                    id: "call_1".to_owned(),
                    full: false,
                },
                test_context(),
            )
            .await
            .unwrap_err()
            .to_string();
        assert_eq!(
            error,
            "trigger must be a message id like m108, got `call_1`"
        );
    }

    #[tokio::test]
    async fn read_thread_names_its_triggers_and_workers() {
        let (database, thread, _) = seed().await;
        let output = ReadThreadTool::new(database)
            .call(
                ReadThreadArgs {
                    id: thread.as_str().to_owned(),
                },
                test_context(),
            )
            .await
            .unwrap();

        assert!(output.contains(&format!("[thread {}]", thread.as_str())));
        assert!(output.contains("events=3"));
        assert!(output.contains("recent (last 3):"));
        assert!(output.contains("trigger_ids: m1 m2 m3"));
        assert!(output.contains("worker_ids: w1 (running)"));
        assert!(output.contains("last report: none"));
    }

    #[tokio::test]
    async fn read_worker_names_its_thread_and_reports() {
        let (database, thread, trigger) = seed().await;
        database
            .append_worker_report(
                "w1",
                &thread,
                "done",
                "build is green again",
                &[],
                Timestamp::from_millis(0),
            )
            .await
            .unwrap();

        let output = ReadWorkerTool::new(database)
            .call(
                ReadWorkerArgs {
                    id: "w1".to_owned(),
                },
                test_context(),
            )
            .await
            .unwrap();

        assert!(output.contains("[worker w1] status=running kind=task role=ops name=查 build"));
        assert!(output.contains(&format!("thread_id: {}", thread.as_str())));
        assert!(output.contains(&format!("trigger: m{}", trigger.0)));
        assert!(output.contains("reports:\n- done — build is green again"));
    }

    #[tokio::test]
    async fn read_worker_reports_an_unknown_worker() {
        let (database, _, _) = seed().await;
        let error = ReadWorkerTool::new(database)
            .call(
                ReadWorkerArgs {
                    id: "w9".to_owned(),
                },
                test_context(),
            )
            .await
            .unwrap_err()
            .to_string();
        assert_eq!(error, "no worker w9");
    }
}
