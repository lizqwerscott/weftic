//! Persisting an Assignment Report and applying its Ticket effects.
//!
//! The Worker submits a Report; this service stores it and lets the domain
//! rules decide whether the Ticket ends (`TicketService::end_for_report`).
//! A Report never creates a TicketInput or writes a Thread.

use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Result, bail};
use tracing::warn;

use crate::database::Database;
use crate::database::questions::save_question;
use crate::database::router_pending::enqueue_router_item;
use crate::database::ticket_threads::load_trigger;
use crate::database::ticket_workers::{end_assignment_in_conn, load_assignment, save_report};
use crate::database::tickets::save_ticket_graph;
use crate::ticket::{Deliverable, Question, Report, ReportState, Ticket, TicketEnd, TicketService};

/// A plain `progress` report is visible at most once per this window.
const PROGRESS_RELAY_INTERVAL_MS: i64 = 120_000;

static REPORT_SEQ: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReportSubmission {
    pub report: Report,
    pub ticket_ended: Option<TicketEnd>,
}

/// A Ticket that promised an image is not done until the Worker names at
/// least one produced file. Without this check "the link works, the
/// environment is fine" can end an image Ticket with nothing to deliver.
fn require_artifacts(ticket: &Ticket, report: &Report) -> Result<()> {
    if report.state != ReportState::Ready {
        return Ok(());
    }
    let Some(goal) = &ticket.goal else {
        return Ok(());
    };
    if goal.expects == Deliverable::Image && report.refs().is_empty() {
        bail!(
            "ticket {} expects an image, but this done report has no refs; put the image path in refs",
            ticket.id
        );
    }
    Ok(())
}

impl Database {
    /// Store `report` and end its Ticket when the report rules say so.
    pub async fn submit_report(&self, report: Report, now: i64) -> Result<ReportSubmission> {
        if report.id.is_empty() {
            bail!("report id must not be empty");
        }
        let progress_due = if report.state == ReportState::Progress {
            match self.last_progress_at(&report.ticket_id).await? {
                Some(last) => now.saturating_sub(last) >= PROGRESS_RELAY_INTERVAL_MS,
                None => true,
            }
        } else {
            false
        };
        let visible = report.should_relay() || progress_due;
        let submission = self
            .write(move |conn| {
                let tx = conn.transaction()?;
                let assignment = load_assignment(&tx, &report.assignment_id)?.ok_or_else(|| {
                    anyhow::anyhow!(
                        "report {} names assignment {} which does not exist",
                        report.id,
                        report.assignment_id
                    )
                })?;
                if assignment.ticket_id != report.ticket_id {
                    bail!(
                        "report {} names ticket {}, but assignment {} belongs to ticket {}",
                        report.id,
                        report.ticket_id,
                        report.assignment_id,
                        assignment.ticket_id
                    );
                }
                let mut ticket = crate::database::tickets::load_ticket(&tx, &report.ticket_id)?
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "report {} names ticket {} which does not exist",
                            report.id,
                            report.ticket_id
                        )
                    })?;
                require_artifacts(&ticket, &report)?;
                let ended = TicketService::end_for_report(&mut ticket, &report, now)?;
                if ended.is_some() {
                    save_ticket_graph(&tx, &ticket)?;
                }
                save_report(&tx, &report)?;
                if matches!(report.state, ReportState::Waiting | ReportState::Blocked)
                    && report
                        .question
                        .as_deref()
                        .is_some_and(|question| !question.trim().is_empty())
                {
                    let trigger = match report.trigger_id.as_deref() {
                        Some(trigger_id) => load_trigger(&tx, trigger_id)?,
                        None => None,
                    };
                    let conversation_id = trigger
                        .as_ref()
                        .map(|trigger| trigger.conversation_id.clone())
                        .or_else(|| {
                            ticket
                                .origin_target()
                                .map(|target| target.conversation_id.clone())
                        })
                        .ok_or_else(|| {
                            anyhow::anyhow!(
                                "report {} asks a question but its ticket has no conversation",
                                report.id
                            )
                        })?;
                    let thread_id = trigger
                        .as_ref()
                        .and_then(|trigger| trigger.thread_id.clone())
                        .or_else(|| ticket.origin_thread_id.clone());
                    let question = Question::worker(
                        format!("q:{}", report.id),
                        ticket.scope.clone(),
                        conversation_id,
                        thread_id,
                        report.ticket_id.clone(),
                        report.assignment_id.clone(),
                        report.id.clone(),
                        report.question.clone().unwrap_or_default(),
                        now,
                    )?;
                    save_question(&tx, &question)?;
                }
                if ended.is_some() {
                    end_assignment_in_conn(&tx, &report.assignment_id, "ticket_ended", now)?;
                }
                // Visible reports wait for the Router in the same transaction, so a
                // crash cannot leave a Report that nobody will ever relay.
                if visible {
                    enqueue_router_item(&tx, &ticket.scope, "report", &report.id, now)?;
                }
                tx.commit()?;
                Ok(ReportSubmission {
                    report,
                    ticket_ended: ended,
                })
            })
            .await?;
        if visible {
            // Best effort: the Router re-renders a missing card when it claims
            // the item, so a failed message never loses the report.
            if let Err(error) =
                crate::ticket::delivery::deliver_report_of_ticket(self, &submission.report).await
            {
                warn!(
                    target: "ticket_report",
                    "could not deliver the report card for {}: {error:#}",
                    submission.report.id
                );
            }
            crate::ticket::wake::wake_router();
        }
        Ok(submission)
    }

    /// Submit a Report from the Worker session that owns an active
    /// Assignment. The session key is the only handle the `report` tool has.
    #[allow(clippy::too_many_arguments)]
    pub async fn report_from_session(
        &self,
        session_key: &str,
        state: ReportState,
        summary: &str,
        question: Option<&str>,
        answers: Option<&str>,
        meta: &str,
        now: i64,
    ) -> Result<String> {
        let worker = self
            .ticket_worker_by_session(session_key)
            .await?
            .ok_or_else(|| anyhow::anyhow!("session {session_key} is not a ticket worker"))?;
        let assignment = worker
            .active_assignment()
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("worker {} has no active assignment", worker.id))?;
        let ticket = self
            .load_ticket(&assignment.ticket_id)
            .await?
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "assignment {} names ticket {} which does not exist",
                    assignment.id,
                    assignment.ticket_id
                )
            })?;
        let seq = REPORT_SEQ.fetch_add(1, Ordering::Relaxed);
        let mut report = Report::new(
            format!("report:{}:{now}:{seq}", assignment.id),
            ticket.id.clone(),
            assignment.id.clone(),
            state,
            summary.to_string(),
            now,
        );
        report.question = question.map(str::to_string);
        report.answers = answers.map(str::to_string);
        report.meta = meta.to_string();
        // A Report answers the Trigger whose conversation the person is
        // waiting in. The Assignment is the only link back to that Trigger;
        // without it the Router falls back to the Ticket's origin Target.
        report.trigger_id = self
            .latest_delivered_input(&assignment.id)
            .await?
            .and_then(|input| input.trigger_id);
        let submission = self.submit_report(report, now).await?;
        Ok(submission.report.id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::{
        Deliverable, Mandate, MandateStrength, ReportState, TicketDraft, TicketGoal, TicketInput,
        TicketInputKind, TicketKind, TicketService, TicketTargetDraft, Worker, WorkerKind,
    };

    async fn fixture() -> (Database, String) {
        fixture_with_goal(None).await
    }

    async fn fixture_with_goal(expects: Option<Deliverable>) -> (Database, String) {
        let db = Database::in_memory().await.unwrap();
        let mut draft = TicketDraft::new("t1", "Fix", TicketKind::Conversation, "chat:1");
        draft.initial_thread_id = Some("th-1".to_string());
        draft.goal = expects.map(|expects| {
            TicketGoal::new(
                "draw a mechanical girl",
                Some("tr1".to_string()),
                expects,
                10,
            )
        });
        let ticket = TicketService::create(
            draft,
            Mandate {
                id: "m1".to_string(),
                ticket_id: "t1".to_string(),
                actor: "owner".to_string(),
                source: "telegram".to_string(),
                basis_trigger_id: None,
                scope: "chat:1".to_string(),
                strength: MandateStrength::Explicit,
                policy_version: "v1".to_string(),
                created_at: 10,
                expires_at: None,
            },
            TicketTargetDraft {
                id: "tt1".to_string(),
                conversation_id: "c-1".to_string(),
                platform_thread_id: None,
            },
            20,
        )
        .unwrap();
        db.save_ticket(&ticket).await.unwrap();
        let mut worker = Worker::new(
            "w1",
            "chat:1",
            WorkerKind::Task,
            "worker",
            "Worker",
            "agent:worker:1",
            30,
        );
        worker.claim("a1", "t1", 30).unwrap();
        worker.start("a1", 31).unwrap();
        let assignment = worker.active_assignment().unwrap().clone();
        db.save_worker(&worker).await.unwrap();
        db.save_assignment(&assignment).await.unwrap();
        (db, "a1".to_string())
    }

    #[tokio::test]
    async fn a_ready_report_ends_a_conversation_ticket() {
        let (db, assignment) = fixture().await;
        let submission = db
            .submit_report(
                Report::new("r1", "t1", assignment, ReportState::Ready, "done", 40),
                41,
            )
            .await
            .unwrap();

        assert_eq!(
            submission.ticket_ended.as_ref().unwrap().outcome.as_str(),
            "completed"
        );
        assert!(db.load_report("r1").await.unwrap().is_some());
        assert!(db.load_ticket("t1").await.unwrap().unwrap().is_ended());
        assert_eq!(
            db.load_assignment("a1").await.unwrap().unwrap().state,
            crate::ticket::AssignmentState::Ended
        );
        assert_eq!(
            db.pending_router_batch("chat:1", 10)
                .await
                .unwrap()
                .report_ids(),
            vec!["r1"]
        );
    }

    #[tokio::test]
    async fn a_failed_report_keeps_a_conversation_ticket_open() {
        let (db, assignment) = fixture().await;
        let submission = db
            .submit_report(
                Report::new("r1", "t1", assignment, ReportState::Failed, "broke", 40),
                41,
            )
            .await
            .unwrap();

        assert!(submission.ticket_ended.is_none());
        assert!(db.load_report("r1").await.unwrap().is_some());
        assert!(!db.load_ticket("t1").await.unwrap().unwrap().is_ended());
    }

    #[tokio::test]
    async fn progress_is_relayed_at_most_once_per_window() {
        let (db, assignment) = fixture().await;
        db.submit_report(
            Report::new(
                "r1",
                "t1",
                assignment.clone(),
                ReportState::Progress,
                "working",
                40,
            ),
            41,
        )
        .await
        .unwrap();
        assert_eq!(
            db.pending_router_batch("chat:1", 10)
                .await
                .unwrap()
                .report_ids(),
            vec!["r1"]
        );
        db.mark_report_relayed("r1", "m1", 50).await.unwrap();
        db.resolve_router_report("chat:1", "r1").await.unwrap();

        db.submit_report(
            Report::new(
                "r2",
                "t1",
                assignment.clone(),
                ReportState::Progress,
                "still working",
                60,
            ),
            61,
        )
        .await
        .unwrap();
        assert!(
            db.pending_router_batch("chat:1", 10)
                .await
                .unwrap()
                .is_empty()
        );

        db.submit_report(
            Report::new(
                "r3",
                "t1",
                assignment,
                ReportState::Progress,
                "progress again",
                200_000,
            ),
            200_001,
        )
        .await
        .unwrap();
        assert_eq!(
            db.pending_router_batch("chat:1", 10)
                .await
                .unwrap()
                .report_ids(),
            vec!["r3"]
        );
    }

    #[tokio::test]
    async fn a_worker_session_reports_through_its_active_assignment() {
        let (db, _) = fixture().await;
        let id = db
            .report_from_session(
                "agent:worker:1",
                ReportState::Ready,
                "done",
                None,
                None,
                "{}",
                50,
            )
            .await
            .unwrap();
        assert!(id.starts_with("report:a1:50"));
        assert!(db.load_ticket("t1").await.unwrap().unwrap().is_ended());
        assert!(db.load_report(&id).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn an_image_ticket_rejects_a_done_report_without_a_file() {
        let (db, _) = fixture_with_goal(Some(Deliverable::Image)).await;
        let error = db
            .report_from_session(
                "agent:worker:1",
                ReportState::Ready,
                "链路通、环境正常",
                None,
                None,
                "{}",
                50,
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "ticket t1 expects an image, but this done report has no refs; put the image path in refs"
        );

        let id = db
            .report_from_session(
                "agent:worker:1",
                ReportState::Ready,
                "画好了",
                None,
                None,
                r#"{"refs":["images/x.png"]}"#,
                51,
            )
            .await
            .unwrap();
        assert!(db.load_ticket("t1").await.unwrap().unwrap().is_ended());
        assert!(db.load_report(&id).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn a_report_names_the_input_its_assignment_answered() {
        let (db, _) = fixture().await;
        let mut input =
            TicketInput::resumed("resume:f-1:t1", "t1", "tr-1", "one more thing", 45).unwrap();
        input.deliver_to("a1", 46);
        db.save_ticket_input(&input).await.unwrap();

        let id = db
            .report_from_session(
                "agent:worker:1",
                ReportState::Ready,
                "done",
                None,
                None,
                "{}",
                50,
            )
            .await
            .unwrap();
        let report = db.load_report(&id).await.unwrap().unwrap();
        assert_eq!(report.trigger_id.as_deref(), Some("tr-1"));
    }

    #[tokio::test]
    async fn a_route_note_does_not_hide_the_trigger_a_report_answers() {
        let (db, _) = fixture().await;
        let mut trigger = TicketInput::trigger("i1", "t1", "tr-1", "f-1", "draw it", 45).unwrap();
        trigger.deliver_to("a1", 46);
        db.save_ticket_input(&trigger).await.unwrap();
        let mut note =
            TicketInput::new("note-1", "t1", TicketInputKind::Note, "接着上一张画", 46).unwrap();
        note.deliver_to("a1", 47);
        db.save_ticket_input(&note).await.unwrap();

        let id = db
            .report_from_session(
                "agent:worker:1",
                ReportState::Ready,
                "done",
                None,
                None,
                "{}",
                50,
            )
            .await
            .unwrap();
        let report = db.load_report(&id).await.unwrap().unwrap();
        assert_eq!(report.trigger_id.as_deref(), Some("tr-1"));
    }

    #[tokio::test]
    async fn an_unknown_session_cannot_report() {
        let (db, _) = fixture().await;
        let error = db
            .report_from_session(
                "agent:main:worker:missing",
                ReportState::Ready,
                "done",
                None,
                None,
                "{}",
                50,
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "session agent:main:worker:missing is not a ticket worker"
        );
    }

    #[tokio::test]
    async fn a_waiting_report_carries_its_question_and_wakes_the_router() {
        let (db, _) = fixture().await;
        let id = db
            .report_from_session(
                "agent:worker:1",
                ReportState::Waiting,
                "I need the reference image",
                Some("  which image should I use?  "),
                None,
                "{}",
                50,
            )
            .await
            .unwrap();
        let report = db.load_report(&id).await.unwrap().unwrap();
        assert_eq!(report.state, ReportState::Waiting);
        assert_eq!(
            report.question.as_deref(),
            Some("  which image should I use?  ")
        );
        assert!(report.should_relay());
        let question = db
            .open_question_for_report(&id)
            .await
            .unwrap()
            .expect("a waiting report must open a question");
        assert_eq!(question.id, format!("q:{id}"));
        assert_eq!(question.text.trim(), "which image should I use?");
        assert_eq!(question.conversation_id, "c-1");
    }

    #[tokio::test]
    async fn a_report_for_another_ticket_is_rejected() {
        let (db, assignment) = fixture().await;
        let error = db
            .submit_report(
                Report::new("r1", "t2", assignment, ReportState::Ready, "done", 40),
                41,
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "report r1 names ticket t2, but assignment a1 belongs to ticket t1"
        );
    }

    #[tokio::test]
    async fn an_unknown_assignment_is_rejected() {
        let (db, _) = fixture().await;
        let error = db
            .submit_report(
                Report::new("r1", "t1", "nope", ReportState::Ready, "done", 40),
                41,
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "report r1 names assignment nope which does not exist"
        );
    }

    #[test]
    fn an_image_ticket_cannot_finish_without_an_artifact() {
        let mut draft = TicketDraft::new("t1", "Draw", TicketKind::Conversation, "chat:1");
        draft.initial_thread_id = Some("th-1".to_string());
        draft.goal = Some(TicketGoal::new(
            "draw a mechanical girl",
            Some("tr1".to_string()),
            Deliverable::Image,
            10,
        ));
        let ticket = TicketService::create(
            draft,
            Mandate {
                id: "m1".to_string(),
                ticket_id: "t1".to_string(),
                actor: "owner".to_string(),
                source: "telegram".to_string(),
                basis_trigger_id: None,
                scope: "chat:1".to_string(),
                strength: MandateStrength::Explicit,
                policy_version: "v1".to_string(),
                created_at: 10,
                expires_at: None,
            },
            TicketTargetDraft {
                id: "tt1".to_string(),
                conversation_id: "c-1".to_string(),
                platform_thread_id: None,
            },
            20,
        )
        .unwrap();

        let report = Report::new("r1", "t1", "a1", ReportState::Ready, "链路通", 30);
        let error = require_artifacts(&ticket, &report).unwrap_err();
        assert_eq!(
            error.to_string(),
            "ticket t1 expects an image, but this done report has no refs; put the image path in refs"
        );

        let mut with_refs = report;
        with_refs.meta = r#"{"refs":["images/x.png"]}"#.to_string();
        require_artifacts(&ticket, &with_refs).unwrap();
    }
}
