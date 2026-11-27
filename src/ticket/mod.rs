//! Ticket-architecture domain types.
//!
//! This module is the first slice of the new model: a Worker owns at most one
//! active Assignment, and its lifecycle is independent from the Assignment
//! state. Persistence and the Router are not wired up yet.

pub mod worker;

pub use worker::{Assignment, AssignmentState, Worker, WorkerKind, WorkerLifecycle};
