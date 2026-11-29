//! Ticket / Mandate / TicketTarget domain types from `docs/design/ticket-model.md` §8.1-8.3.
//!
//! This is the second slice of the new model. It deliberately stays in memory:
//! IDs, timestamps and mandate fields are supplied by the caller, so the
//! lifecycle rules can be tested without a database or a Router.

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

use super::report::{Report, ReportState};
use super::subscription::Subscription;

/// What created a Ticket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TicketKind {
    /// A conversation started by Router.dispatch; it has an initial Thread.
    Conversation,
    /// A Schedule / System job; no Thread and no Follow.
    Automation,
}

impl TicketKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Conversation => "conversation",
            Self::Automation => "automation",
        }
    }
}

/// Where the Ticket ended. A Ticket is open while this is `None`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TicketEnd {
    pub at: i64,
    pub outcome: TicketOutcome,
    pub reason: Option<String>,
}

/// The final state of a Ticket. All values are produced by Report / Follow;
/// there is no human `stopped` command in the MVP.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TicketOutcome {
    Completed,
    Merged,
    Closed,
    Dropped,
    Failed,
}

impl TicketOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Merged => "merged",
            Self::Closed => "closed",
            Self::Dropped => "dropped",
            Self::Failed => "failed",
        }
    }
}

/// The strength of a Mandate. Only `explicit` is produced in the MVP; the
/// variant is kept so the database and API do not need a migration when
/// inferred mandates become possible.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MandateStrength {
    Explicit,
    Inferred,
}

impl MandateStrength {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Explicit => "explicit",
            Self::Inferred => "inferred",
        }
    }
}

/// The authorization record for exactly one Ticket. `scope` here is the
/// authorization scope (what may be done), not the audience scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mandate {
    pub id: String,
    pub ticket_id: String,
    pub actor: String,
    pub source: String,
    pub basis_trigger_id: Option<String>,
    pub scope: String,
    pub strength: MandateStrength,
    pub policy_version: String,
    pub created_at: i64,
    pub expires_at: Option<i64>,
}

/// The shape of the deliverable a Ticket promises. It is part of the
/// immutable goal, so a Worker cannot silently redefine "done" as "explained
/// why it is not done".
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Deliverable {
    /// No artifact is required; a text answer is enough.
    #[default]
    None,
    Image,
    Text,
    Code,
}

impl Deliverable {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Image => "image",
            Self::Text => "text",
            Self::Code => "code",
        }
    }

    pub fn parse(raw: &str) -> Result<Self> {
        match raw {
            "none" => Ok(Self::None),
            "image" => Ok(Self::Image),
            "text" => Ok(Self::Text),
            "code" => Ok(Self::Code),
            other => bail!("unknown deliverable {other}; use none, image, text, or code"),
        }
    }
}

/// The immutable request a Ticket was created for.
///
/// Follow-up inputs may add detail, but they never replace this text. Storing
/// it separately from the first `TicketInput` is what lets a fresh Worker see
/// "draw a mechanical girl" even when the Router dispatched a later one-word
/// message such as "try again".
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TicketGoal {
    pub text: String,
    pub source_trigger_id: Option<String>,
    #[serde(default)]
    pub expects: Deliverable,
    pub created_at: i64,
}

impl TicketGoal {
    pub fn new(
        text: impl Into<String>,
        source_trigger_id: Option<String>,
        expects: Deliverable,
        created_at: i64,
    ) -> Self {
        Self {
            text: text.into(),
            source_trigger_id,
            expects,
            created_at,
        }
    }
}

/// The fields needed to create a Ticket. Runtime state (Mandate / targets)
/// is attached by [`TicketService::create`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TicketDraft {
    pub id: String,
    pub title: String,
    pub kind: TicketKind,
    pub scope: String,
    pub origin_trigger_id: Option<String>,
    /// Required for a conversation Ticket and forbidden for automation.
    pub initial_thread_id: Option<String>,
    /// The request this Ticket exists to satisfy. It is written once and
    /// never updated by attach or by a later save.
    pub goal: Option<TicketGoal>,
    pub meta: String,
}

impl TicketDraft {
    pub fn new(
        id: impl Into<String>,
        title: impl Into<String>,
        kind: TicketKind,
        scope: impl Into<String>,
    ) -> Self {
        Self {
            id: id.into(),
            title: title.into(),
            kind,
            scope: scope.into(),
            origin_trigger_id: None,
            initial_thread_id: None,
            goal: None,
            meta: "{}".to_string(),
        }
    }
}

/// The reply address of a Ticket, before the service assigns its ticket id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TicketTargetDraft {
    pub id: String,
    pub conversation_id: String,
    /// Platform topic (for example a Telegram topic). This is not the model
    /// Thread and is `None` in the MVP.
    pub platform_thread_id: Option<String>,
}

/// A persisted reply address. A Ticket has at least one, exactly one of
/// which is the origin used by `message` by default.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TicketTarget {
    pub id: String,
    pub ticket_id: String,
    pub conversation_id: String,
    pub platform_thread_id: Option<String>,
    pub is_origin: bool,
    pub created_at: i64,
}

/// The result of a followed Thread (for example a PR). Only conversation
/// Tickets have Follows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FollowOutcome {
    Merged,
    Closed,
}

impl FollowOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Merged => "merged",
            Self::Closed => "closed",
        }
    }
}

/// A Thread the Ticket must keep following before it can end.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Follow {
    pub ticket_id: String,
    pub thread_id: String,
    /// The Ticket opened this Thread itself (for example its own PR).
    pub own: bool,
    pub closed_at: Option<i64>,
    pub outcome: Option<FollowOutcome>,
}

impl Follow {
    pub fn new(ticket_id: impl Into<String>, thread_id: impl Into<String>, own: bool) -> Self {
        Self {
            ticket_id: ticket_id.into(),
            thread_id: thread_id.into(),
            own,
            closed_at: None,
            outcome: None,
        }
    }

    pub fn is_open(&self) -> bool {
        self.closed_at.is_none()
    }

    pub fn close(&mut self, outcome: FollowOutcome, at: i64) -> Result<()> {
        if self.closed_at.is_some() {
            bail!(
                "follow {}:{} is already closed",
                self.ticket_id,
                self.thread_id
            );
        }
        self.closed_at = Some(at);
        self.outcome = Some(outcome);
        Ok(())
    }
}

/// A unit of work. It is not a Thread, and it does not store a `status`;
/// `ended` plus Assignment / Report state are the only sources of truth.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ticket {
    pub id: String,
    pub title: String,
    pub kind: TicketKind,
    pub scope: String,
    pub origin_trigger_id: Option<String>,
    pub origin_thread_id: Option<String>,
    /// The immutable request this Ticket was opened for. `None` only for
    /// Tickets created before goals existed.
    pub goal: Option<TicketGoal>,
    pub mandate: Mandate,
    pub targets: Vec<TicketTarget>,
    pub subscriptions: Vec<Subscription>,
    pub follows: Vec<Follow>,
    pub created_at: i64,
    pub updated_at: i64,
    pub ended: Option<TicketEnd>,
    pub meta: String,
}

impl Ticket {
    pub fn is_ended(&self) -> bool {
        self.ended.is_some()
    }

    pub fn is_open(&self) -> bool {
        self.ended.is_none()
    }

    /// The target `message` uses when no explicit target is supplied.
    pub fn origin_target(&self) -> Option<&TicketTarget> {
        self.targets.iter().find(|target| target.is_origin)
    }

    /// Whether every required Follow is closed.
    ///
    /// If the Ticket has own Threads, only those own Threads gate completion;
    /// otherwise all followed Threads must be closed. No Follows is vacuously
    /// done.
    pub fn follows_done(&self) -> bool {
        if self.follows.iter().any(|follow| follow.own) {
            self.follows
                .iter()
                .filter(|follow| follow.own)
                .all(|follow| !follow.is_open())
        } else {
            self.follows.iter().all(|follow| !follow.is_open())
        }
    }

    /// The outcome implied by closed Follows, when every Follow agrees or a
    /// merge wins over a close. `completed` is used when no Follow decides.
    pub fn follow_outcome(&self) -> Option<FollowOutcome> {
        if self
            .follows
            .iter()
            .any(|follow| follow.outcome == Some(FollowOutcome::Merged))
        {
            return Some(FollowOutcome::Merged);
        }
        if !self.follows.is_empty()
            && self
                .follows
                .iter()
                .all(|follow| follow.outcome == Some(FollowOutcome::Closed))
        {
            return Some(FollowOutcome::Closed);
        }
        None
    }
}

/// The only entry point for creating and transitioning a Ticket.
///
/// The caller supplies ids and timestamps; the service only enforces the
/// model invariants that can be checked without a database.
pub struct TicketService;

impl TicketService {
    /// Create a conversation or automation Ticket with one origin target.
    ///
    /// Conversation Tickets must have `initial_thread_id`; automation Tickets
    /// must not. The Mandate must already point at this Ticket.
    pub fn create(
        draft: TicketDraft,
        mandate: Mandate,
        origin_target: TicketTargetDraft,
        now: i64,
    ) -> Result<Ticket> {
        if draft.id.is_empty() {
            bail!("ticket id must not be empty");
        }
        if draft.scope.is_empty() {
            bail!("ticket {} scope must not be empty", draft.id);
        }
        if mandate.ticket_id != draft.id {
            bail!(
                "mandate {} belongs to ticket {}, not {}",
                mandate.id,
                mandate.ticket_id,
                draft.id
            );
        }
        if origin_target.id.is_empty() {
            bail!("ticket {} origin target id must not be empty", draft.id);
        }
        if origin_target.conversation_id.is_empty() {
            bail!(
                "ticket {} origin target {} has no conversation",
                draft.id,
                origin_target.id
            );
        }

        match (draft.kind, draft.initial_thread_id.as_deref()) {
            (TicketKind::Conversation, None) => {
                bail!(
                    "conversation ticket {} requires an initial thread",
                    draft.id
                );
            }
            (TicketKind::Conversation, Some("")) => {
                bail!(
                    "conversation ticket {} has an empty initial thread",
                    draft.id
                );
            }
            (TicketKind::Automation, Some(_)) => {
                bail!(
                    "automation ticket {} must not have an initial thread",
                    draft.id
                );
            }
            _ => {}
        }

        let subscriptions = match draft.initial_thread_id.as_deref() {
            Some(thread) => vec![Subscription::member(draft.id.clone(), thread, now)?],
            None => Vec::new(),
        };

        let target = TicketTarget {
            id: origin_target.id,
            ticket_id: draft.id.clone(),
            conversation_id: origin_target.conversation_id,
            platform_thread_id: origin_target.platform_thread_id,
            is_origin: true,
            created_at: now,
        };

        Ok(Ticket {
            id: draft.id,
            title: draft.title,
            kind: draft.kind,
            scope: draft.scope,
            origin_trigger_id: draft.origin_trigger_id,
            origin_thread_id: draft.initial_thread_id,
            goal: draft.goal,
            mandate,
            subscriptions,
            targets: vec![target],
            follows: Vec::new(),
            created_at: now,
            updated_at: now,
            ended: None,
            meta: draft.meta,
        })
    }

    /// End a Ticket. This is idempotent: an already ended Ticket keeps its
    /// original outcome, so a late Report or finish cannot overwrite it.
    pub fn end(
        ticket: &mut Ticket,
        outcome: TicketOutcome,
        reason: Option<String>,
        now: i64,
    ) -> Result<TicketEnd> {
        if let Some(ended) = &ticket.ended {
            return Ok(ended.clone());
        }

        let ended = TicketEnd {
            at: now,
            outcome,
            reason,
        };
        ticket.ended = Some(ended.clone());
        ticket.updated_at = now;
        Ok(ended)
    }

    /// Apply one Report to a Ticket and end it only when the model allows.
    ///
    /// A conversation Ticket ends on `dropped`, or on `ready` once all
    /// Follows are done. A conversation `failed` report only ends its
    /// Assignment; it never ends the Ticket. Automation Tickets end on
    /// `ready`, `failed` or `dropped`.
    pub fn end_for_report(
        ticket: &mut Ticket,
        report: &Report,
        now: i64,
    ) -> Result<Option<TicketEnd>> {
        if report.ticket_id != ticket.id {
            bail!(
                "report {} belongs to ticket {}, not {}",
                report.id,
                report.ticket_id,
                ticket.id
            );
        }
        if ticket.is_ended() {
            return Ok(None);
        }

        let outcome = match ticket.kind {
            TicketKind::Conversation => match report.state {
                ReportState::Dropped => Some(TicketOutcome::Dropped),
                ReportState::Ready if ticket.follows_done() => {
                    Some(match ticket.follow_outcome() {
                        Some(FollowOutcome::Merged) => TicketOutcome::Merged,
                        Some(FollowOutcome::Closed) => TicketOutcome::Closed,
                        None => TicketOutcome::Completed,
                    })
                }
                _ => None,
            },
            TicketKind::Automation => match report.state {
                ReportState::Ready => Some(TicketOutcome::Completed),
                ReportState::Failed => Some(TicketOutcome::Failed),
                ReportState::Dropped => Some(TicketOutcome::Dropped),
                _ => None,
            },
        };

        let Some(outcome) = outcome else {
            return Ok(None);
        };
        let ended = Self::end(ticket, outcome, Some(report.summary.clone()), now)?;
        Ok(Some(ended))
    }

    /// Attach an existing conversation Ticket to one more Thread. Attaching
    /// is idempotent for a Thread that is already a member; automation
    /// Tickets have no Threads, and an ended Ticket must be resumed by its
    /// caller before it can take new work.
    pub fn attach(ticket: &mut Ticket, thread_id: &str, now: i64) -> Result<()> {
        if ticket.kind != TicketKind::Conversation {
            bail!("automation ticket {} cannot attach a thread", ticket.id);
        }
        if ticket.is_ended() {
            bail!("ticket {} has ended and cannot attach a thread", ticket.id);
        }
        if thread_id.is_empty() {
            bail!("ticket {} cannot attach an empty thread", ticket.id);
        }
        if !ticket
            .subscriptions
            .iter()
            .any(|subscription| subscription.thread_id == thread_id && subscription.is_member())
        {
            ticket
                .subscriptions
                .push(Subscription::member(ticket.id.clone(), thread_id, now)?);
        }
        ticket.updated_at = now;
        Ok(())
    }

    /// Reopen an ended Ticket because a person is still talking to it. There
    /// is no `/resume` / `/reopen` command; this is called by the message
    /// path (fanout, attach).
    ///
    /// Every outcome is resumable: the MVP has no human `stop`, so no ending
    /// is an explicit refusal to continue. Resuming keeps the Mandate, the
    /// Subscriptions and the Worker's own Session history, so the next attempt
    /// starts where the last one left off. When a `stop` command lands, its
    /// outcome is the one to exclude here.
    pub fn resume(ticket: &mut Ticket, now: i64) -> Result<()> {
        if ticket.ended.is_none() {
            bail!("ticket {} is not ended", ticket.id);
        }

        ticket.ended = None;
        ticket.updated_at = now;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mandate(ticket_id: &str) -> Mandate {
        Mandate {
            id: format!("m-{ticket_id}"),
            ticket_id: ticket_id.to_string(),
            actor: "owner".to_string(),
            source: "telegram".to_string(),
            basis_trigger_id: Some("tr-1".to_string()),
            scope: "ops".to_string(),
            strength: MandateStrength::Explicit,
            policy_version: "v1".to_string(),
            created_at: 10,
            expires_at: None,
        }
    }

    fn target() -> TicketTargetDraft {
        TicketTargetDraft {
            id: "tt-1".to_string(),
            conversation_id: "c-1".to_string(),
            platform_thread_id: None,
        }
    }

    fn conversation() -> (TicketDraft, Mandate, TicketTargetDraft) {
        let mut draft = TicketDraft::new("t1", "Fix the build", TicketKind::Conversation, "chat:1");
        draft.initial_thread_id = Some("th-1".to_string());
        (draft, mandate("t1"), target())
    }

    fn make_report(state: ReportState) -> Report {
        Report::new("r1", "t1", "a1", state, "summary", 15)
    }

    #[test]
    fn conversation_ticket_keeps_its_thread_and_origin() {
        let (draft, mandate, target) = conversation();
        let ticket = TicketService::create(draft, mandate, target, 20).unwrap();

        assert_eq!(ticket.kind, TicketKind::Conversation);
        assert_eq!(ticket.origin_thread_id.as_deref(), Some("th-1"));
        assert_eq!(ticket.scope, "chat:1");
        assert_eq!(ticket.origin_target().unwrap().id, "tt-1");
        assert_eq!(ticket.origin_target().unwrap().ticket_id, "t1");
        assert_eq!(ticket.mandate.ticket_id, "t1");
        assert!(ticket.is_open());
    }

    #[test]
    fn ticket_requires_a_scope() {
        let (mut draft, mandate, target) = conversation();
        draft.scope.clear();
        let error = TicketService::create(draft, mandate, target, 20)
            .unwrap_err()
            .to_string();
        assert_eq!(error, "ticket t1 scope must not be empty");
    }

    #[test]
    fn conversation_ticket_requires_an_initial_thread() {
        let mut draft = TicketDraft::new("t1", "Fix", TicketKind::Conversation, "chat:1");
        draft.initial_thread_id = None;
        let error = TicketService::create(draft, mandate("t1"), target(), 20)
            .unwrap_err()
            .to_string();
        assert_eq!(error, "conversation ticket t1 requires an initial thread");
    }

    #[test]
    fn automation_ticket_has_no_thread() {
        let draft = TicketDraft::new("t2", "Nightly", TicketKind::Automation, "owner");
        let ticket = TicketService::create(draft, mandate("t2"), target(), 30).unwrap();

        assert_eq!(ticket.kind, TicketKind::Automation);
        assert_eq!(ticket.origin_thread_id, None);
        assert_eq!(ticket.origin_target().unwrap().id, "tt-1");
    }

    #[test]
    fn automation_ticket_rejects_an_initial_thread() {
        let mut draft = TicketDraft::new("t2", "Nightly", TicketKind::Automation, "owner");
        draft.initial_thread_id = Some("th-1".to_string());
        let error = TicketService::create(draft, mandate("t2"), target(), 30)
            .unwrap_err()
            .to_string();
        assert_eq!(
            error,
            "automation ticket t2 must not have an initial thread"
        );
    }

    #[test]
    fn create_rejects_a_mandate_for_another_ticket() {
        let (draft, _mandate, target) = conversation();
        let error = TicketService::create(draft, mandate("other"), target, 20)
            .unwrap_err()
            .to_string();
        assert_eq!(error, "mandate m-other belongs to ticket other, not t1");
    }

    #[test]
    fn end_is_idempotent_and_keeps_the_first_outcome() {
        let (draft, mandate, target) = conversation();
        let mut ticket = TicketService::create(draft, mandate, target, 20).unwrap();

        let first = TicketService::end(
            &mut ticket,
            TicketOutcome::Dropped,
            Some("nothing to do".to_string()),
            40,
        )
        .unwrap();
        assert_eq!(first.outcome, TicketOutcome::Dropped);
        assert_eq!(ticket.updated_at, 40);

        let late = TicketService::end(
            &mut ticket,
            TicketOutcome::Completed,
            Some("late report".to_string()),
            50,
        )
        .unwrap();
        assert_eq!(late.outcome, TicketOutcome::Dropped);
        assert_eq!(late.reason.as_deref(), Some("nothing to do"));
        assert_eq!(ticket.updated_at, 40);
    }

    #[test]
    fn ended_tickets_resume_regardless_of_outcome() {
        let (draft, first_mandate, first_target) = conversation();
        let mut ticket = TicketService::create(draft, first_mandate, first_target, 20).unwrap();

        let error = TicketService::resume(&mut ticket, 30)
            .unwrap_err()
            .to_string();
        assert_eq!(error, "ticket t1 is not ended");

        for (outcome, at) in [
            (TicketOutcome::Completed, 40),
            (TicketOutcome::Merged, 50),
            (TicketOutcome::Closed, 60),
            (TicketOutcome::Failed, 70),
            (TicketOutcome::Dropped, 80),
        ] {
            TicketService::end(&mut ticket, outcome, None, at).unwrap();
            TicketService::resume(&mut ticket, at + 1).unwrap();
            assert!(ticket.is_open());
            assert_eq!(ticket.updated_at, at + 1);
        }
    }

    #[test]
    fn follows_done_is_vacuous_without_follows() {
        let (draft, mandate, target) = conversation();
        let ticket = TicketService::create(draft, mandate, target, 20).unwrap();
        assert!(ticket.follows_done());
        assert_eq!(ticket.follow_outcome(), None);
    }

    #[test]
    fn own_follows_gate_completion() {
        let (draft, mandate, target) = conversation();
        let mut ticket = TicketService::create(draft, mandate, target, 20).unwrap();
        ticket.follows.push(Follow::new("t1", "th-1", true));

        assert!(!ticket.follows_done());
        ticket.follows[0].close(FollowOutcome::Merged, 30).unwrap();
        assert!(ticket.follows_done());
        assert_eq!(ticket.follow_outcome(), Some(FollowOutcome::Merged));
    }

    #[test]
    fn non_own_follows_all_must_close() {
        let (draft, mandate, target) = conversation();
        let mut ticket = TicketService::create(draft, mandate, target, 20).unwrap();
        ticket.follows.push(Follow::new("t1", "th-1", false));
        ticket.follows.push(Follow::new("t1", "th-2", false));
        ticket.follows[0].close(FollowOutcome::Closed, 30).unwrap();
        assert!(!ticket.follows_done());

        ticket.follows[1].close(FollowOutcome::Closed, 40).unwrap();
        assert!(ticket.follows_done());
        assert_eq!(ticket.follow_outcome(), Some(FollowOutcome::Closed));
    }

    #[test]
    fn conversation_ready_waits_for_an_open_own_follow() {
        let (draft, mandate, target) = conversation();
        let mut ticket = TicketService::create(draft, mandate, target, 20).unwrap();
        ticket.follows.push(Follow::new("t1", "th-1", true));

        let ready = make_report(ReportState::Ready);
        assert!(
            TicketService::end_for_report(&mut ticket, &ready, 30)
                .unwrap()
                .is_none()
        );
        assert!(ticket.is_open());

        ticket.follows[0].close(FollowOutcome::Merged, 40).unwrap();
        let ended = TicketService::end_for_report(&mut ticket, &ready, 50)
            .unwrap()
            .unwrap();
        assert_eq!(ended.outcome, TicketOutcome::Merged);
        assert_eq!(ended.reason.as_deref(), Some("summary"));
    }

    #[test]
    fn conversation_failed_report_does_not_end_ticket() {
        let (draft, mandate, target) = conversation();
        let mut ticket = TicketService::create(draft, mandate, target, 20).unwrap();
        let failed = make_report(ReportState::Failed);

        assert!(
            TicketService::end_for_report(&mut ticket, &failed, 30)
                .unwrap()
                .is_none()
        );
        assert!(ticket.is_open());
    }

    #[test]
    fn conversation_dropped_ends_even_with_open_follows() {
        let (draft, mandate, target) = conversation();
        let mut ticket = TicketService::create(draft, mandate, target, 20).unwrap();
        ticket.follows.push(Follow::new("t1", "th-1", true));
        let dropped = make_report(ReportState::Dropped);

        let ended = TicketService::end_for_report(&mut ticket, &dropped, 30)
            .unwrap()
            .unwrap();
        assert_eq!(ended.outcome, TicketOutcome::Dropped);
    }

    #[test]
    fn automation_ready_and_failed_end_tickets() {
        let draft = TicketDraft::new("t2", "Nightly", TicketKind::Automation, "owner");
        let mut ready = TicketService::create(draft, mandate("t2"), target(), 20).unwrap();
        let ready_report = Report::new("r2", "t2", "a2", ReportState::Ready, "done", 30);
        let ended = TicketService::end_for_report(&mut ready, &ready_report, 40)
            .unwrap()
            .unwrap();
        assert_eq!(ended.outcome, TicketOutcome::Completed);

        let draft = TicketDraft::new("t3", "Deploy", TicketKind::Automation, "owner");
        let mut failed = TicketService::create(draft, mandate("t3"), target(), 20).unwrap();
        let failed_report = Report::new("r3", "t3", "a3", ReportState::Failed, "boom", 30);
        let ended = TicketService::end_for_report(&mut failed, &failed_report, 40)
            .unwrap()
            .unwrap();
        assert_eq!(ended.outcome, TicketOutcome::Failed);
    }

    #[test]
    fn end_for_report_rejects_a_report_for_another_ticket() {
        let (draft, mandate, target) = conversation();
        let mut ticket = TicketService::create(draft, mandate, target, 20).unwrap();
        let report = Report::new("r2", "other", "a1", ReportState::Ready, "done", 30);
        let error = TicketService::end_for_report(&mut ticket, &report, 40)
            .unwrap_err()
            .to_string();
        assert_eq!(error, "report r2 belongs to ticket other, not t1");
    }
}
