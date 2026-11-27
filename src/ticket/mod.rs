//! Ticket-architecture domain types.
//!
//! The in-memory core of the new model: a Ticket owns work, a Worker owns an
//! execution identity, and an Assignment connects them for a period of time.
//! Persistence and the Router are not wired up yet.

pub mod input;
pub mod report;
pub mod subscription;
pub mod ticket_model;
pub mod worker;

pub use input::{TicketInput, TicketInputKind};
pub use report::{Report, ReportState};
pub use subscription::{InputPolicy, Subscription, SubscriptionMode};
pub use ticket_model::{
    Follow, FollowOutcome, Mandate, MandateStrength, Ticket, TicketDraft, TicketEnd, TicketKind,
    TicketOutcome, TicketService, TicketTarget, TicketTargetDraft,
};
pub use worker::{Assignment, AssignmentState, Worker, WorkerKind, WorkerLifecycle};
