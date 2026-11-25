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
use crate::event::{Event, EventId, EventOrigin, Timestamp};
use crate::permissions::ToolGroup;
use crate::thread::ThreadId;
use crate::tools::dispatch::trigger_id;
use crate::tools::{BoxedFuture, Tool, ToolContext};

/// The inline preview §3.3 shows before the spill marker.
const PREVIEW_CHARS: usize = 50;
const BRIEF_CHARS: usize = 80;
const RECENT_EVENTS: usize = 5;
const RECENT_REPORTS: usize = 3;
/// `trigger_ids` lists every message on the thread up to this cap.
const TRIGGER_IDS: usize = 20;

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

/// Every media line on an event, appended to a one-line preview so a
/// `media://` handle survives a `read_thread` page too.
fn media_suffix(event: &Event) -> String {
    let lines = crate::projection::media_lines(event);
    if lines.is_empty() {
        String::new()
    } else {
        format!(" {}", lines.join(" "))
    }
}

fn neighbour_line(row: Option<crate::database::events::StoredEvent>) -> String {
    let Some(stored) = row else {
        return "none".to_owned();
    };
    let (text, _) = preview(&stored.event.plain_text(), PREVIEW_CHARS);
    format!(
        "m{} {}: {text}{}",
        stored.id.0,
        sender_of(&stored.event),
        media_suffix(&stored.event)
    )
}

fn message_line(id: EventId, event: &Event) -> String {
    let (text, _) = preview(&event.plain_text(), PREVIEW_CHARS);
    format!(
        "- m{} {}: {text}{}",
        id.0,
        sender_of(event),
        media_suffix(event)
    )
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
        "Read one message by id (m108): its thread, the worker handling it,          neighbouring message ids, and the first 50 chars. A media part keeps its own          line, `media: [media: media://… (mime) kind \"detail\"]`. Set full=true          for the spilled remainder."
    }

    fn system_description(&self) -> &str {
        "read_trigger reads a message the batch only previewed. The answer          names its thread and neighbours; use read_thread or read_worker to          follow those ids instead of asking for a transcript. full=true only          widens this one message: the batch inlined its first 50 chars, and the          spill is everything after them."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "id": {"type": "string", "description": "message id from the batch, e.g. m108"},
                "full": {"type": "boolean", "description": "read the spill after the first 50 chars"}
            },
            "required": ["id"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let id = trigger_id(&args.id)?;
            if let Some(db) = ctx.db.as_deref() {
                crate::tools::scope_access::ScopeAccess::new(db, &ctx.scope)
                    .permits_event(id)
                    .await?;
            }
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

            let media = crate::projection::media_lines(&stored.event);
            if !media.is_empty() {
                out.push_str(&format!("media: {}\n", media.join(" ")));
            }

            if args.full {
                let head: String = text.chars().take(PREVIEW_CHARS).collect();
                let spill: String = text.chars().skip(PREVIEW_CHARS).collect();
                out.push_str(&format!(
                    "inline (first {PREVIEW_CHARS} chars): {}\n",
                    flat(&head)
                ));
                if spill.trim().is_empty() {
                    out.push_str("spilled: none — the whole message fit in the preview\n");
                } else {
                    out.push_str(&format!(
                        "spilled ({} chars):\n{}\n",
                        spill.trim_end().chars().count(),
                        spill.trim_end()
                    ));
                }
            } else {
                out.push_str(&format!(
                    "text: {shown} ({total} chars; full=true reads the spill)\n"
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
    /// Skip this many newest messages; pages older history.
    #[serde(default)]
    pub offset: usize,
}

impl Tool for ReadThreadTool {
    type Args = ReadThreadArgs;
    const NAME: &'static str = "read_thread";
    const GROUP: ToolGroup = ToolGroup::Supervisor;

    fn description(&self) -> &str {
        "Read a thread by id: counters, a page of recent messages, every trigger          and worker id, and the latest report. Each preview keeps its media part as a          `[media: media://…]` line. Set offset to page older messages."
    }

    fn system_description(&self) -> &str {
        "read_thread gives the shape of a thread: event count, a page of recent          message previews, all trigger ids and worker ids, and the latest report.          Set offset to the spilled count for older messages; follow a trigger          with read_trigger or a worker with read_worker. A media part shows its          `media://` handle inline, so a forwarded file is never just a file name.          There is no transcript dump."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "id": {"type": "string", "description": "thread id from runtime context"},
                "offset": {"type": "integer", "minimum": 0, "description": "skip this many newest messages"}
            },
            "required": ["id"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            let thread = ThreadId::from(args.id);
            if let Some(db) = ctx.db.as_deref() {
                crate::tools::scope_access::ScopeAccess::new(db, &ctx.scope)
                    .permits_thread(&thread)
                    .await?;
            }
            let offset = args.offset;
            let row = self.database.thread_row(thread.as_str()).await?;
            let (total, recent) = self
                .database
                .list_events(EventQuery {
                    thread: Some(thread.as_str().to_owned()),
                    limit: RECENT_EVENTS,
                    offset,
                    ..Default::default()
                })
                .await?;
            let workers = self.database.workers_for_thread(&thread).await?;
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
                if offset == 0 {
                    out.push_str("recent: none\n");
                } else {
                    out.push_str(&format!("recent: none at offset {offset}\n"));
                }
            } else {
                let page = if offset == 0 {
                    format!("last {}", recent.len())
                } else {
                    format!("offset {offset}, last {}", recent.len())
                };
                out.push_str(&format!("recent ({page}):\n"));
                for record in &recent {
                    out.push_str(&message_line(record.id, &record.event));
                    out.push('\n');
                }
            }

            let all_ids = self
                .database
                .event_ids_for_thread(thread.as_str(), TRIGGER_IDS)
                .await?;
            let trigger_ids = if all_ids.is_empty() {
                "none".to_owned()
            } else {
                let listed = all_ids
                    .iter()
                    .rev()
                    .map(|id| format!("m{}", id.0))
                    .collect::<Vec<_>>()
                    .join(" ");
                if total > all_ids.len() {
                    format!("{listed} (+{} more)", total - all_ids.len())
                } else {
                    listed
                }
            };
            out.push_str(&format!("trigger_ids: {trigger_ids}\n"));

            match self.database.watch(thread.as_str()).await? {
                Some(watch) => {
                    let remaining = (watch.expires_at - crate::event::Timestamp::now().as_millis())
                        .max(0)
                        / 60_000;
                    out.push_str(&format!(
                        "watch: {} (expires in {remaining} min)\n",
                        watch.note
                    ));
                }
                None => out.push_str("watch: none\n"),
            }

            let mut worker_ids: Vec<String> = Vec::new();
            for worker in &workers {
                worker_ids.push(format!("{} ({})", worker.id, worker.status));
            }
            if let Some(row) = &row {
                for (id, kind) in &row.subscribers {
                    let seen = worker_ids
                        .iter()
                        .any(|line| line.split(' ').next() == Some(id.as_str()));
                    if !seen {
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

            let older = total.saturating_sub(offset + recent.len());
            if older > 0 {
                out.push_str(&format!(
                    "spilled: {older} older messages — read_thread({}, offset={})\n",
                    thread,
                    offset + recent.len()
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
        "Read a worker by id: status, role, every thread it follows, its brief          preview and its latest reports."
    }

    fn system_description(&self) -> &str {
        "read_worker shows what a worker is doing and where it is attached: its          home thread, the threads it subscribed to, and threads named by its          reports. Follow any of them with read_thread."
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {"id": {"type": "string", "description": "worker id from a report, e.g. w1"}},
            "required": ["id"],
            "additionalProperties": false
        })
    }

    fn call<'a>(&'a self, args: Self::Args, ctx: ToolContext) -> BoxedFuture<'a, Result<String>> {
        Box::pin(async move {
            crate::tools::scope_access::ScopeAccess::new(&self.database, &ctx.scope)
                .permits_worker(&args.id)
                .await?;
            let worker = self
                .database
                .worker_by_id(&args.id)
                .await?
                .ok_or_else(|| anyhow!("no worker {}", args.id))?;
            let reports = self
                .database
                .reports_by_worker(&worker.id, RECENT_REPORTS)
                .await?;
            let subscriptions = self.database.threads_for_subscriber(&worker.id).await?;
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
            // The home thread first, then every thread this worker subscribed
            // to, then threads named by its reports — the worker's full fan-out,
            // so one hop reaches the thread its task actually lives in.
            let mut threads: Vec<(String, String)> =
                vec![(worker.thread_id.clone(), "home".to_owned())];
            for (thread, kind) in subscriptions {
                if !threads.iter().any(|(seen, _)| seen == &thread) {
                    threads.push((thread, kind));
                }
            }
            for report in &reports {
                for reference in &report.refs {
                    let Ok(id) = trigger_id(reference) else {
                        continue;
                    };
                    let Ok(Some(stored)) = self.database.get_event(id).await else {
                        continue;
                    };
                    let Some(thread) = crate::thread::thread_of(&stored.event) else {
                        continue;
                    };
                    let thread = thread.as_str().to_owned();
                    if !threads.iter().any(|(seen, _)| seen == &thread) {
                        threads.push((thread, "report ref".to_owned()));
                    }
                }
            }
            out.push_str(&format!(
                "threads: {}\n",
                threads
                    .iter()
                    .map(|(thread, kind)| format!("{thread} ({kind})"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
            if let Some(trigger) = worker.trigger_event_id {
                out.push_str(&format!("trigger: m{trigger}\n"));
            }
            if worker.status == "dormant" {
                let idle = (Timestamp::now().as_millis() - worker.last_active_at) / 1000;
                out.push_str(&format!(
                    "sleeping: last active {}, resumed {} times\n",
                    crate::router::ago_text(idle.max(0)),
                    worker.resume_count
                ));
            }
            if let Some(closed_at) = worker.closed_at {
                out.push_str(&format!(
                    "closed: {} ({})\n",
                    crate::router::ago_text(
                        ((Timestamp::now().as_millis() - closed_at) / 1000).max(0)
                    ),
                    worker.close_reason.trim()
                ));
            }
            if let Some(report) = reports.first() {
                let (digest, _) = preview(&report.digest, 60);
                out.push_str(&format!("progress: {} — {digest}\n", report.intent));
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
    use crate::event::{ActorRef, Media, MediaHandle, Part, Timestamp};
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
                scope: "owner".to_owned(),
                last_active_at: 0,
                closed_at: None,
                resume_count: 0,
                close_reason: String::new(),
                owner_sender: String::new(),
                origin: "interactive".to_owned(),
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
        assert!(output.contains("full=true reads the spill"));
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

        assert!(output.contains(
            "inline (first 50 chars): second message: please look into the failing build"
        ));
        assert!(output.contains("spilled (25 chars):"));
        assert!(output.contains("in detail and explain it"));
        assert!(!output.contains("full=true reads the spill"));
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

    fn document_event(target: DeliveryTarget, text: &str, file_name: &str, uri: &str) -> Event {
        let mut event =
            Event::platform_text(target, ActorRef::new("owner"), "webui".to_owned(), text);
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("helper must build a platform event");
        };
        platform.parts.push(Part::Document {
            media: Media {
                handle: MediaHandle("file".to_string()),
                unique_id: MediaHandle("unique".to_string()),
                uri: Some(uri.to_string()),
                mime: Some("application/zip".to_string()),
            },
            file_name: Some(file_name.to_string()),
            caption: None,
        });
        event
    }

    #[tokio::test]
    async fn read_trigger_names_the_media_handle() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let event = document_event(
            DeliveryTarget::direct(Channel::Webui, "default", "owner"),
            "解压一下",
            "全名.ctsu",
            "media://inbound/edf24",
        );
        let AppendOutcome::Appended(id) = database.append_event(&event).await.unwrap() else {
            panic!("seed event must be new");
        };

        let output = ReadTriggerTool::new(database)
            .call(
                ReadTriggerArgs {
                    id: format!("m{}", id.0),
                    full: false,
                },
                test_context(),
            )
            .await
            .unwrap();

        assert!(output.contains(
            "media: [media: media://inbound/edf24 (application/zip) document \"全名.ctsu\"]\n"
        ));
        assert!(output.contains("text: 解压一下"));
    }

    #[tokio::test]
    async fn read_thread_keeps_the_media_line_on_its_preview() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let event = document_event(
            DeliveryTarget::group(Channel::Webui, "default", "busy"),
            "解压一下",
            "全名.ctsu",
            "media://inbound/edf24",
        );
        let thread = database
            .ensure_thread(&event)
            .await
            .unwrap()
            .expect("webui group has a thread");
        let AppendOutcome::Appended(id) = database.append_event(&event).await.unwrap() else {
            panic!("seed event must be new");
        };

        let output = ReadThreadTool::new(database)
            .call(
                ReadThreadArgs {
                    id: thread.as_str().to_owned(),
                    offset: 0,
                },
                test_context(),
            )
            .await
            .unwrap();

        assert!(output.contains(&format!(
            "- m{} owner: 解压一下 全名.ctsu [media: media://inbound/edf24 (application/zip) document \"全名.ctsu\"]",
            id.0
        )));
    }

    #[tokio::test]
    async fn read_thread_names_its_triggers_and_workers() {
        let (database, thread, _) = seed().await;
        let output = ReadThreadTool::new(database)
            .call(
                ReadThreadArgs {
                    id: thread.as_str().to_owned(),
                    offset: 0,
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
        assert!(output.contains(&format!("threads: {} (home)", thread.as_str())));
        assert!(output.contains(&format!("trigger: m{}", trigger.0)));
        assert!(output.contains("progress: done — build is green again"));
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

    #[tokio::test]
    async fn read_trigger_full_reports_a_message_that_fits() {
        let (database, _, _) = seed().await;
        let output = ReadTriggerTool::new(database)
            .call(
                ReadTriggerArgs {
                    id: "m1".to_owned(),
                    full: true,
                },
                test_context(),
            )
            .await
            .unwrap();

        assert!(output.contains("inline (first 50 chars): first message"));
        assert!(output.contains("spilled: none — the whole message fit in the preview"));
    }

    #[tokio::test]
    async fn read_thread_pages_older_messages() {
        let (database, thread, _) = seed().await;
        let output = ReadThreadTool::new(database)
            .call(
                ReadThreadArgs {
                    id: thread.as_str().to_owned(),
                    offset: 2,
                },
                test_context(),
            )
            .await
            .unwrap();

        assert!(output.contains("recent (offset 2, last 1):"));
        assert!(output.contains("m1 owner: first message"));
        assert!(!output.contains("m3 owner: third message"));
        assert!(output.contains("trigger_ids: m1 m2 m3"));
    }

    #[tokio::test]
    async fn read_thread_points_at_the_spilled_page() {
        let database = Arc::new(Database::in_memory().await.unwrap());
        let target = DeliveryTarget::group(Channel::Webui, "default", "busy");
        let mut thread = None;
        for index in 0..7 {
            let event = Event::platform_text(
                target.clone(),
                ActorRef::new("owner"),
                "webui".to_owned(),
                format!("message {index}"),
            );
            thread = database.ensure_thread(&event).await.unwrap();
            database.append_event(&event).await.unwrap();
        }
        let thread = thread.expect("webui group has a thread");

        let first = ReadThreadTool::new(database.clone())
            .call(
                ReadThreadArgs {
                    id: thread.as_str().to_owned(),
                    offset: 0,
                },
                test_context(),
            )
            .await
            .unwrap();
        assert!(first.contains("recent (last 5):"));
        assert!(first.contains("trigger_ids: m1 m2 m3 m4 m5 m6 m7"));
        assert!(first.contains(&format!(
            "spilled: 2 older messages — read_thread({}, offset=5)",
            thread.as_str()
        )));

        let second = ReadThreadTool::new(database)
            .call(
                ReadThreadArgs {
                    id: thread.as_str().to_owned(),
                    offset: 5,
                },
                test_context(),
            )
            .await
            .unwrap();
        assert!(second.contains("recent (offset 5, last 2):"));
        assert!(!second.contains("spilled:"));
    }

    #[tokio::test]
    async fn read_worker_follows_subscriptions_and_report_refs() {
        let (database, thread, _) = seed().await;

        let subscribed = DeliveryTarget::group(Channel::Webui, "default", "team");
        let subscribed_event = Event::platform_text(
            subscribed,
            ActorRef::new("owner"),
            "webui".to_owned(),
            "review this",
        );
        let subscribed_thread = database
            .ensure_thread(&subscribed_event)
            .await
            .unwrap()
            .expect("webui group has a thread");
        database.append_event(&subscribed_event).await.unwrap();
        database
            .subscribe(&subscribed_thread, "w1", "review")
            .await
            .unwrap();

        let referenced = DeliveryTarget::group(Channel::Webui, "default", "other");
        let referenced_event = Event::platform_text(
            referenced,
            ActorRef::new("owner"),
            "webui".to_owned(),
            "the artifact",
        );
        let referenced_thread = database
            .ensure_thread(&referenced_event)
            .await
            .unwrap()
            .expect("webui group has a thread");
        let AppendOutcome::Appended(referenced_id) =
            database.append_event(&referenced_event).await.unwrap()
        else {
            panic!("referenced event must be new");
        };

        database
            .append_worker_report(
                "w1",
                &thread,
                "done",
                "checked both",
                &[format!("m{}", referenced_id.0)],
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

        assert!(output.contains(&format!("{} (home)", thread.as_str())));
        assert!(output.contains(&format!("{} (review)", subscribed_thread.as_str())));
        assert!(output.contains(&format!("{} (report ref)", referenced_thread.as_str())));
        assert!(output.contains("progress: done — checked both"));
    }
}
