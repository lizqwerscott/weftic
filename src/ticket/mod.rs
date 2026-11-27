//! Ticket-architecture domain types.
//!
//! The core of the new model: a Ticket owns work, a Worker owns an execution
//! identity, and an Assignment connects them for a period of time. Persistence
//! lives in `src/database/tickets.rs`, `ticket_workers.rs`, and
//! `ticket_inputs.rs`; the Fast Path fanout lives here. Router wiring is still
//! pending.

pub mod fanout;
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
