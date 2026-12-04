//! Ticket-architecture domain types.
//!
//! The core of the new model: a Ticket owns work, a Worker owns an execution
//! identity, and an Assignment connects them for a period of time. Persistence
//! lives in `src/database/tickets.rs`, `ticket_workers.rs`, and
//! `ticket_inputs.rs`; deterministic Thread resolution and Fast Path fanout live
//! here. The runtime that drives it lives in `router_service.rs` (Fast Path
//! remainder -> decisions -> action tools) and `worker_service.rs` (delivered
//! inputs -> Worker turns -> Reports); `SessionManager::with_ticket_mode(true)`
//! is the only wiring the rest of the gateway needs.

pub mod ack;
pub mod action_tools;
pub mod assembler;
pub mod assignment_runtime;
pub mod attach;
pub mod batch;
pub mod burst_service;
pub mod cards;
pub mod context;
pub mod conversation;
pub mod cron;
pub mod cron_service;
pub mod decision;
pub mod decision_runtime;
pub mod dispatch;
pub mod fanout;
pub mod ingest;
pub mod input;
pub mod message;
pub mod outbound;
pub mod outbox;
pub mod prompt;
pub mod question;
pub mod recovery;
pub mod relay;
pub mod report;
pub mod report_runtime;
pub mod resolve;
pub mod router;
pub mod router_service;
pub mod subscription;
pub mod thread;
pub mod ticket_model;
pub mod trigger;
pub mod wake;
pub mod worker;
pub mod worker_mode;
pub mod worker_service;

pub use ack::flush_pending_acks;
pub use action_tools::{RouterTurn, action_tools};
pub use assembler::Assembler;
pub use attach::AttachRequest;
pub use batch::RouterBatch;
pub use burst_service::BurstService;
pub use cards::{DeliveredTo, EventRelations, HandedBack, TicketBrief};
pub use context::{ContextRole, ContextTurn, ConversationContext};
pub use conversation::{Conversation, ConversationKind};
pub use cron::{CronJobKind, CronNotify, CronOverlap, CronRunStatus, TicketCronJob, TicketCronRun};
pub use cron_service::{CronSettings, TicketCronService};
pub use decision::{DecisionSet, MandateIntent, RouterAction, RouterDecision, ThreadChoice};
pub use decision_runtime::{AppliedBatch, DecisionFailure, apply_decisions};
pub use dispatch::{DispatchRequest, DispatchThread};
pub use input::{TicketInput, TicketInputKind};
pub use message::MessageTarget;
pub use outbound::{ChannelRouterOutbound, RouterOutbound, outbound_ref};
pub use prompt::{
    PullState, RouterBoard, ScopeContext, render_router_batch, render_router_batch_full,
    render_router_batch_pull, render_router_batch_with_context,
    render_router_batch_with_context_and_cards, render_router_batch_with_scope,
};
pub use question::{Question, QuestionSource, QuestionStatus};
pub use relay::RelayBatch;
pub use report::{Report, ReportState};
pub use resolve::{ThreadResolution, UnresolvedReason};
pub use router::{RouteOutcome, RoutePath, SlowPathReason};
pub use router_service::{
    AgentDecisionMaker, DecisionFuture, DecisionMaker, DecisionResult, TicketRouterService,
    clean_decision_json, ticket_router_scope, ticket_router_session_key,
};
pub use subscription::{InputPolicy, Subscription, SubscriptionMode};
pub use thread::{
    AmbientThread, ScopeThread, Thread, ThreadKind, reply_chain_id, source_thread_id,
};
pub use ticket_model::{
    Deliverable, Follow, FollowOutcome, Mandate, MandateStrength, Ticket, TicketDraft, TicketEnd,
    TicketGoal, TicketKind, TicketOutcome, TicketService, TicketTarget, TicketTargetDraft,
};
pub use trigger::{MessageDirection, MessageRef, Trigger, TriggerDraft, TriggerKind};
pub use worker::{Assignment, AssignmentState, Worker, WorkerKind, WorkerLifecycle};
pub use worker_mode::WorkerMode;
pub use worker_service::{AgentWorkerRunner, TicketWorkerService, WorkerRunner, WorkerTurnFuture};
