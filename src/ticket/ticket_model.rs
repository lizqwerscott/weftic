//! Ticket / Mandate / TicketTarget domain types from `docs/design/ticket-model.md` §8.1-8.3.
//!
//! This is the second slice of the new model. It deliberately stays in memory:
//! IDs, timestamps and mandate fields are supplied by the caller, so the
//! lifecycle rules can be tested without a database or a Router.

use anyhow::{Result, bail};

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
    pub mandate: Mandate,
    pub targets: Vec<TicketTarget>,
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
            mandate,
            targets: vec![target],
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

    /// Reopen only a `dropped` Ticket after a human message. There is no
    /// `/resume` / `/reopen` command; this is called by the message path.
    pub fn resume(ticket: &mut Ticket, now: i64) -> Result<()> {
        let Some(ended) = &ticket.ended else {
            bail!("ticket {} is not ended", ticket.id);
        };
        if ended.outcome != TicketOutcome::Dropped {
            bail!(
                "ticket {} ended with {}; only dropped can resume",
                ticket.id,
                ended.outcome.as_str()
            );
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
    fn only_dropped_tickets_resume() {
        let (draft, first_mandate, first_target) = conversation();
        let mut ticket = TicketService::create(draft, first_mandate, first_target, 20).unwrap();

        let error = TicketService::resume(&mut ticket, 30)
            .unwrap_err()
            .to_string();
        assert_eq!(error, "ticket t1 is not ended");

        TicketService::end(&mut ticket, TicketOutcome::Completed, None, 40).unwrap();
        let error = TicketService::resume(&mut ticket, 50)
            .unwrap_err()
            .to_string();
        assert_eq!(
            error,
            "ticket t1 ended with completed; only dropped can resume"
        );

        let mut draft = TicketDraft::new("t2", "Retry", TicketKind::Conversation, "chat:1");
        draft.initial_thread_id = Some("th-2".to_string());
        let mut dropped = TicketService::create(draft, mandate("t2"), target(), 20).unwrap();
        TicketService::end(&mut dropped, TicketOutcome::Dropped, None, 40).unwrap();
        TicketService::resume(&mut dropped, 50).unwrap();
        assert!(dropped.is_open());
        assert_eq!(dropped.updated_at, 50);
    }
}
