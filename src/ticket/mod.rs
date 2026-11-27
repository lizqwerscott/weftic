//! Ticket-architecture domain types.
//!
//! The in-memory core of the new model: a Ticket owns work, a Worker owns an
//! execution identity, and an Assignment connects them for a period of time.
//! Persistence and the Router are not wired up yet.

pub mod ticket_model;
pub mod worker;

pub use ticket_model::{
    Mandate, MandateStrength, Ticket, TicketDraft, TicketEnd, TicketKind, TicketOutcome,
    TicketService, TicketTarget, TicketTargetDraft,
};
pub use worker::{Assignment, AssignmentState, Worker, WorkerKind, WorkerLifecycle};
