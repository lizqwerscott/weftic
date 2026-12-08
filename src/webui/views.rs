//! JSON views: the shapes the webui's TypeScript types expect.
//!
//! Everything here is a pure conversion from database rows / engine types; the
//! handlers only fetch and assemble.

use crate::llm::{ChatMessage, ChatRole};
use serde::Serialize;
use serde_json::Value;

use crate::channel::DeliveryTarget;
use crate::database::events::EventRecord;
use crate::database::threads::ThreadRow;
use crate::database::workers::{WorkerListRow, WorkerReport};
use crate::event::{EventOrigin, Part};
use crate::session::metric::CallMetric;
use crate::session::trace::CallTrace;
use crate::thread::anchor_of;

/// Render epoch millis as RFC 3339 in UTC; empty when the value is absurd.
pub fn iso(ms: i64) -> String {
    time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(ms) * 1_000_000)
        .ok()
        .and_then(|at| {
            at.format(&time::format_description::well_known::Rfc3339)
                .ok()
        })
        .unwrap_or_default()
}

#[derive(Debug, Serialize)]
pub struct SenderView {
    pub id: String,
    pub name: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct EventView {
    pub id: u64,
    pub thread_id: Option<String>,
    pub platform: String,
    pub chat_type: String,
    pub account_id: String,
    pub target_id: String,
    pub sender: SenderView,
    pub text: String,
    pub received_at: String,
    pub route: String,
    pub thread_anchor: Option<String>,
    /// The audience the event was ingested under; `None` before scopes existed.
    pub scope: Option<String>,
}

pub fn event_view(record: &EventRecord) -> EventView {
    let route = record.route.clone();
    let thread_id = record.thread_id.clone();
    let event = &record.event;
    let anchor = anchor_of(event);

    match &event.origin {
        EventOrigin::Platform(platform) => EventView {
            id: record.id.0,
            thread_id,
            platform: platform.target.channel().to_string(),
            chat_type: platform.target.chat_type().to_string(),
            account_id: platform.target.account_id().to_owned(),
            target_id: platform.target.target_id().to_owned(),
            sender: SenderView {
                id: platform.envelope.sender_platform_id.clone(),
                name: platform.envelope.sender_name.clone(),
            },
            text: parts_text(&platform.parts),
            received_at: iso(platform.envelope.date.as_millis()),
            route,
            thread_anchor: anchor,
            scope: record.scope.clone(),
        },
        EventOrigin::Runtime(runtime) => EventView {
            id: record.id.0,
            thread_id,
            platform: "runtime".to_string(),
            chat_type: "runtime".to_string(),
            account_id: String::new(),
            target_id: String::new(),
            sender: SenderView {
                id: "runtime".to_string(),
                name: None,
            },
            text: format!("{:?}", runtime.kind),
            received_at: String::new(),
            route,
            thread_anchor: anchor,
            scope: record.scope.clone(),
        },
    }
}

pub(crate) fn parts_text(parts: &[Part]) -> String {
    let mut text = Vec::new();
    for part in parts {
        match part {
            Part::Text { text: body, .. } => text.push(body.clone()),
            Part::Photo { caption, .. } => {
                text.push(caption.clone().unwrap_or_else(|| "[photo]".to_string()));
            }
            Part::Voice { caption, .. } => {
                text.push(caption.clone().unwrap_or_else(|| "[voice]".to_string()));
            }
            Part::Document {
                caption, file_name, ..
            } => text.push(
                caption
                    .clone()
                    .or_else(|| file_name.clone())
                    .unwrap_or_else(|| "[document]".to_string()),
            ),
            Part::Sticker { .. } => text.push("[sticker]".to_string()),
        }
    }
    text.join("\n")
}

#[derive(Debug, Serialize)]
pub struct ThreadTargetView {
    pub channel: String,
    pub account_id: String,
    pub chat_type: String,
    pub target_id: String,
}

#[derive(Debug, Serialize)]
pub struct SubscriberView {
    pub key: String,
    pub kind: String,
}

#[derive(Debug, Serialize)]
pub struct ThreadView {
    pub id: String,
    pub platform: String,
    pub container: String,
    pub anchor: String,
    pub label: String,
    pub target: ThreadTargetView,
    pub last_event_at: Option<String>,
    pub event_count: usize,
    pub subscribers: Vec<SubscriberView>,
    pub worker_count: usize,
    pub report_count: usize,
}

pub fn thread_view(row: &ThreadRow) -> ThreadView {
    let target: Option<DeliveryTarget> = serde_json::from_str(&row.target_json).ok();
    let (target_view, label) = match &target {
        Some(target) => (
            ThreadTargetView {
                channel: target.channel().to_string(),
                account_id: target.account_id().to_owned(),
                chat_type: target.chat_type().to_string(),
                target_id: target.target_id().to_owned(),
            },
            thread_label(target, &row.anchor),
        ),
        None => (
            ThreadTargetView {
                channel: row.platform.clone(),
                account_id: String::new(),
                chat_type: String::new(),
                target_id: row.container.clone(),
            },
            row.container.clone(),
        ),
    };

    ThreadView {
        id: row.thread_id.clone(),
        platform: row.platform.clone(),
        container: row.container.clone(),
        anchor: row.anchor.clone(),
        label,
        target: target_view,
        last_event_at: row.last_event_at.map(iso),
        event_count: row.event_count,
        subscribers: row
            .subscribers
            .iter()
            .map(|(key, kind)| SubscriberView {
                key: key.clone(),
                kind: kind.clone(),
            })
            .collect(),
        worker_count: row.worker_count,
        report_count: row.report_count,
    }
}

fn thread_label(target: &DeliveryTarget, anchor: &str) -> String {
    let suffix = if anchor == "dm" || anchor == "group" {
        String::new()
    } else if let Some(topic) = anchor.strip_prefix("topic:") {
        format!(" · topic {topic}")
    } else if let Some(root) = anchor.strip_prefix("msg:") {
        format!(" · reply {root}")
    } else {
        format!(" · {anchor}")
    };
    format!("{}{}", target.target_id(), suffix)
}

#[derive(Debug, Serialize)]
pub struct WorkerView {
    pub id: String,
    pub kind: String,
    pub thread_id: String,
    pub session_key: String,
    pub role: String,
    pub status: String,
    pub brief: String,
    pub name: String,
    pub created_at: String,
    pub finished_at: Option<String>,
    pub last_active_at: String,
    pub closed_at: Option<String>,
    pub resume_count: u32,
    pub close_reason: String,
    pub reports_count: usize,
    pub turns: usize,
}

#[derive(Debug, Serialize)]
pub struct JobView {
    pub id: String,
    pub owner: String,
    pub label: String,
    pub status: String,
    pub detail: Option<String>,
    pub started_at: String,
    pub finished_at: Option<String>,
    pub spill: Vec<String>,
}

pub fn job_view(row: &crate::database::jobs::JobRecord) -> JobView {
    JobView {
        id: row.id.clone(),
        owner: row.owner.clone(),
        label: row.label.clone(),
        status: row.status.clone(),
        detail: row.detail.clone(),
        started_at: iso(row.started_at as i64),
        finished_at: row.finished_at.map(|at| iso(at as i64)),
        spill: row
            .spill
            .iter()
            .map(|path| path.display().to_string())
            .collect(),
    }
}

pub fn worker_view(row: &WorkerListRow) -> WorkerView {
    WorkerView {
        id: row.worker.id.clone(),
        kind: row.worker.kind.clone(),
        thread_id: row.worker.thread_id.clone(),
        session_key: row.worker.session_key.clone(),
        role: row.worker.role.clone(),
        status: row.worker.status.clone(),
        brief: row.worker.brief.clone(),
        name: row.worker.name.clone(),
        created_at: iso(row.worker.created_at),
        finished_at: row.worker.finished_at.map(iso),
        last_active_at: iso(row.worker.last_active_at),
        closed_at: row.worker.closed_at.map(iso),
        resume_count: row.worker.resume_count,
        close_reason: row.worker.close_reason.clone(),
        reports_count: row.reports_count,
        turns: row.turns,
    }
}

#[derive(Debug, Serialize)]
pub struct CronView {
    pub id: String,
    pub scope: String,
    pub kind: String,
    /// What the job would do, in one line: the command, the reminder or the brief.
    pub what: String,
    pub label: String,
    pub schedule: String,
    pub timezone: String,
    pub notify: String,
    pub next_run_at: String,
    pub next_run_ms: i64,
    pub last_run_at: Option<String>,
    pub last_result: Option<String>,
    pub fail_count: i64,
    pub enabled: bool,
    pub created_by: String,
    pub created_at: String,
    pub origin_thread: Option<String>,
    /// `cron`, `once` or `every`.
    pub recurrence: String,
    /// How many times it has fired.
    pub runs: i64,
    /// Stop after this many firings, if the job has a limit.
    pub max_runs: Option<i64>,
}

pub fn cron_view(job: &crate::database::crons::CronJob) -> CronView {
    let what = match job.kind.as_str() {
        "shell" => job
            .script_path
            .clone()
            .or_else(|| job.command.clone())
            .unwrap_or_else(|| "(no command)".to_string()),
        "remind" => job.prompt.clone().unwrap_or_default(),
        "task" => job.brief.clone().unwrap_or_default(),
        other => format!("({other})"),
    };
    CronView {
        id: job.id.clone(),
        scope: job.scope.clone(),
        kind: job.kind.clone(),
        what,
        label: job
            .name
            .clone()
            .filter(|name| !name.trim().is_empty())
            .unwrap_or_else(|| job.id.clone()),
        schedule: job.schedule.clone(),
        timezone: job.timezone.clone(),
        notify: job.notify.clone(),
        next_run_at: iso(job.next_run_at),
        next_run_ms: job.next_run_at,
        last_run_at: job.last_run_at.map(iso),
        last_result: job.last_result.clone(),
        fail_count: job.fail_count,
        enabled: job.enabled,
        created_by: job.created_by.clone(),
        created_at: iso(job.created_at),
        origin_thread: job.origin_thread.clone(),
        recurrence: job.recurrence.clone(),
        runs: job.runs,
        max_runs: job.max_runs,
    }
}

#[derive(Debug, Serialize)]
pub struct CronRunView {
    pub job_id: String,
    pub scheduled_at: String,
    pub status: String,
    pub exit_code: Option<i64>,
    pub output: Option<String>,
    pub worker_id: Option<String>,
    pub thread_id: Option<String>,
    pub event_id: Option<i64>,
    pub started_at: String,
    pub finished_at: Option<String>,
}

pub fn cron_run_view(run: &crate::database::crons::CronRun) -> CronRunView {
    CronRunView {
        job_id: run.job_id.clone(),
        scheduled_at: iso(run.scheduled_at),
        status: run.status.clone(),
        exit_code: run.exit_code,
        output: run.output.clone(),
        worker_id: run.worker_id.clone(),
        thread_id: run.thread_id.clone(),
        event_id: run.event_id,
        started_at: iso(run.started_at),
        finished_at: run.finished_at.map(iso),
    }
}

#[derive(Debug, Serialize)]
pub struct ReportView {
    pub id: i64,
    pub worker_id: String,
    pub thread_id: String,
    pub intent: String,
    pub digest: String,
    pub refs: Vec<String>,
    pub created_at: String,
}

pub fn report_view(report: &WorkerReport) -> ReportView {
    ReportView {
        id: report.id,
        worker_id: report.worker_id.clone(),
        thread_id: report.thread_id.clone(),
        intent: report.intent.clone(),
        digest: report.digest.clone(),
        refs: report.refs.clone(),
        created_at: iso(report.created_at),
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct UsageView {
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
    pub cached_tokens: u64,
    pub reasoning_tokens: u64,
}

impl UsageView {
    pub fn from_totals(totals: crate::database::call_metrics::UsageTotals) -> Self {
        Self {
            prompt_tokens: totals.prompt_tokens,
            completion_tokens: totals.completion_tokens,
            cached_tokens: totals.cached_tokens,
            reasoning_tokens: totals.reasoning_tokens,
        }
    }

    pub fn from_metric(metric: &CallMetric) -> Self {
        Self {
            prompt_tokens: metric.prompt_tokens,
            completion_tokens: metric.completion_tokens,
            cached_tokens: metric.cached_tokens,
            reasoning_tokens: metric.reasoning_tokens,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct SessionView {
    pub key: String,
    pub kind: String,
    pub label: String,
    pub thread_id: Option<String>,
    pub role: String,
    pub mode: String,
    pub template: String,
    pub turn_count: usize,
    pub last_active_at: Option<String>,
    pub status: String,
    pub usage: UsageView,
}

#[derive(Debug, Serialize)]
pub struct TurnView {
    pub turn_idx: i64,
    pub status: String,
    pub started_at: String,
    pub duration_ms: i64,
    pub source_event_id: Option<i64>,
    pub input_preview: String,
    pub step_count: i64,
    pub usage: UsageView,
}

#[derive(Debug, Clone, Serialize)]
pub struct ToolCallView {
    pub id: String,
    pub name: String,
    pub arguments: Value,
}

#[derive(Debug, Clone, Serialize)]
pub struct ChatMessageView {
    pub role: String,
    pub content: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_calls: Option<Vec<ToolCallView>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_name: Option<String>,
}

pub fn message_view(message: &ChatMessage) -> ChatMessageView {
    let role = match message.role {
        ChatRole::System => "system",
        ChatRole::User => "user",
        ChatRole::Assistant => "assistant",
        ChatRole::Tool => "tool",
    };
    let mut content = message.content.texts().join("\n");

    let tool_calls: Vec<ToolCallView> = message
        .content
        .tool_calls()
        .into_iter()
        .map(|call| ToolCallView {
            id: call.call_id.clone(),
            name: call.fn_name.clone(),
            arguments: call.fn_arguments.clone(),
        })
        .collect();

    let mut tool_call_id = None;
    let mut tool_name = None;
    if role == "tool"
        && let Some(response) = message.content.tool_responses().first()
    {
        tool_call_id = Some(response.call_id.clone());
        tool_name = response.fn_name.clone();
        if content.is_empty() {
            content = response.content.clone();
        }
    }

    ChatMessageView {
        role: role.to_string(),
        content,
        tool_calls: (!tool_calls.is_empty()).then_some(tool_calls),
        tool_call_id,
        tool_name,
    }
}

#[derive(Debug, Serialize)]
pub struct ToolView {
    pub name: String,
    pub description: String,
    pub parameters: Value,
}

pub fn tool_view(value: &Value) -> ToolView {
    let name = match value.get("name") {
        Some(Value::String(name)) => name.clone(),
        Some(Value::Object(map)) => map
            .get("Custom")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        _ => String::new(),
    };
    ToolView {
        name,
        description: value
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        parameters: value.get("schema").cloned().unwrap_or(Value::Null),
    }
}

#[derive(Debug, Serialize)]
pub struct AssembledView {
    pub system: String,
    pub carrier: String,
    pub tools: Vec<ToolView>,
    pub messages: Vec<ChatMessageView>,
}

#[derive(Debug, Serialize)]
pub struct RequestView {
    pub messages: Vec<ChatMessageView>,
}

#[derive(Debug, Serialize)]
pub struct ResponseView {
    pub content: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_calls: Option<Vec<ToolCallView>>,
}

#[derive(Debug, Serialize)]
pub struct CallView {
    pub call_idx: u32,
    pub model: String,
    pub started_at: String,
    pub duration_ms: u64,
    pub stop_reason: String,
    pub usage: UsageView,
    pub request: RequestView,
    pub response: ResponseView,
}

pub fn call_view(call: &CallTrace) -> CallView {
    CallView {
        call_idx: call.call_idx,
        model: call.model.clone(),
        started_at: iso(call.started_at),
        duration_ms: call.duration_ms,
        stop_reason: call.stop_reason.clone(),
        usage: UsageView::from_metric(&call.usage),
        request: RequestView {
            messages: call.request.messages.iter().map(message_view).collect(),
        },
        response: ResponseView {
            content: call.response.content.texts().join("\n"),
            tool_calls: {
                let calls: Vec<ToolCallView> = call
                    .response
                    .content
                    .tool_calls()
                    .into_iter()
                    .map(|call| ToolCallView {
                        id: call.call_id.clone(),
                        name: call.fn_name.clone(),
                        arguments: call.fn_arguments.clone(),
                    })
                    .collect();
                (!calls.is_empty()).then_some(calls)
            },
        },
    }
}

#[derive(Debug, Serialize)]
pub struct TrajectoryView {
    pub session_key: String,
    pub turn_idx: i64,
    pub partial: bool,
    pub partial_reason: Option<String>,
    pub assembled: AssembledView,
    pub calls: Vec<CallView>,
}
