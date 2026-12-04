//! Assembling the Router prompt from the database.
//!
//! A Router turn sees more than its batch: the open and recently ended Tickets,
//! earlier turns of every Conversation in the batch, the attachments the events
//! carry, open Questions, the folded memory of the scope, and what is known
//! about the people talking. All of that is gathered here, so the service and
//! the demo binary render from one source of truth.

use std::collections::{BTreeSet, HashMap};

use anyhow::Result;
use tracing::warn;

use crate::config::memory::MemoryConfig;
use crate::config::ticket::RouterContextMode;
use crate::database::Database;
use crate::event::ActorRef;
use crate::ticket::{
    AmbientThread, ConversationContext, PullState, RouterBatch, RouterBoard, ScopeContext,
    render_router_batch_pull, render_router_batch_with_scope,
};

/// How many open Tickets one scope sends to the Router for context.
pub const OPEN_TICKET_LIMIT: usize = 50;
/// Recently ended conversation Tickets offered to the Router so it can resume
/// finished work instead of dispatching a duplicate.
pub const ENDED_TICKET_LIMIT: usize = 10;
/// Open Questions offered to the Router so a reply can close the right one.
pub const OPEN_QUESTION_LIMIT: usize = 20;
/// How many turns of the window since the previous batch each Conversation
/// shows the Router. The window is incremental: what was already answered is
/// in the transcript, so re-reading it here would only duplicate it.
pub const CONTEXT_TURNS: usize = 12;
/// How many unwatched Threads one Conversation names in `[ambient threads]`.
pub const AMBIENT_THREAD_LIMIT: usize = 4;
/// How many unwatched Threads a whole batch names.
pub const AMBIENT_TOTAL_LIMIT: usize = 8;
/// How long an unwatched Thread stays worth naming. Older chatter is
/// reachable through ids the Router has already seen, not re-listed forever.
pub const AMBIENT_WINDOW_MS: i64 = 3 * 24 * 60 * 60 * 1000;

/// Renders one batch the way the Router turn will read it.
pub struct Assembler<'a> {
    database: &'a Database,
    memory: &'a MemoryConfig,
    mode: RouterContextMode,
}

impl<'a> Assembler<'a> {
    pub fn new(database: &'a Database, memory: &'a MemoryConfig) -> Self {
        Self {
            database,
            memory,
            mode: RouterContextMode::Push,
        }
    }

    /// How much background a batch carries. Pull renders the events and a few
    /// counts; everything else is left to the Router's read tools.
    pub fn with_mode(mut self, mode: RouterContextMode) -> Self {
        self.mode = mode;
        self
    }

    /// The full prompt for one claimed batch: board, context, memory, people.
    pub async fn prompt(&self, scope: &str, batch: &RouterBatch, now: i64) -> Result<String> {
        let open = self
            .database
            .open_tickets_for_scope(scope, OPEN_TICKET_LIMIT)
            .await?;
        let ended = self
            .database
            .ended_conversation_tickets_for_scope(scope, ENDED_TICKET_LIMIT)
            .await?;
        let cards = self.database.router_event_cards(&batch.events).await?;
        if self.mode == RouterContextMode::Pull {
            let ambient = self.ambient_threads(batch, now).await;
            let questions = self
                .database
                .open_questions_for_scope(scope, OPEN_QUESTION_LIMIT)
                .await?;
            let answered = self
                .database
                .recent_answered_questions_for_scope(scope, 10)
                .await?;
            return Ok(render_router_batch_pull(
                batch,
                &open,
                &cards,
                &PullState {
                    open_tickets: open.len(),
                    ended_tickets: ended.len(),
                    open_questions: questions.len(),
                    answered_questions: answered.len(),
                    ambient_threads: ambient.len(),
                    reports: batch.reports.len(),
                },
            ));
        }
        let contexts = self.conversation_context(batch, now).await;
        let ambient = self.ambient_threads(batch, now).await;
        let questions = self
            .database
            .open_questions_for_scope(scope, OPEN_QUESTION_LIMIT)
            .await?;
        let answered = self
            .database
            .recent_answered_questions_for_scope(scope, 10)
            .await?;
        let scope_context = ScopeContext {
            memory: self.folded_memory(scope).await,
            people: self.people_block(batch).await,
        };
        Ok(render_router_batch_with_scope(
            batch,
            &RouterBoard {
                open: &open,
                ended: &ended,
                contexts: &contexts,
                cards: &cards,
                questions: &questions,
                answered: &answered,
                ambient: &ambient,
            },
            &scope_context,
        ))
    }

    /// Unwatched Threads in the batch's conversations, newest first. These are
    /// lines of chatter the Router assigned earlier; naming one lets a later
    /// message join the discussion it grew out of instead of starting a new one.
    /// A lookup failure hides the block: background never costs a batch.
    async fn ambient_threads(&self, batch: &RouterBatch, now: i64) -> Vec<AmbientThread> {
        let mut seen = BTreeSet::new();
        let mut ambient = Vec::new();
        for event in &batch.events {
            if ambient.len() >= AMBIENT_TOTAL_LIMIT {
                break;
            }
            if !seen.insert(event.conversation_id.as_str()) {
                continue;
            }
            match self
                .database
                .ambient_threads(
                    &event.conversation_id,
                    now - AMBIENT_WINDOW_MS,
                    AMBIENT_THREAD_LIMIT,
                )
                .await
            {
                Ok(threads) => ambient.extend(threads),
                Err(error) => warn!(
                    target: "ticket_router",
                    "loading ambient threads for {} failed: {error:#}",
                    event.conversation_id
                ),
            }
        }
        ambient.truncate(AMBIENT_TOTAL_LIMIT);
        ambient
    }

    /// The newest folded segments of this scope, rendered as `[memory]`.
    ///
    /// Background only: a memory failure must never cost a batch, so an error
    /// hides the block instead of failing the turn.
    async fn folded_memory(&self, scope: &str) -> Option<String> {
        if self.memory.carry_segments == 0 {
            return None;
        }
        match self
            .database
            .recent_segments(scope, self.memory.carry_segments)
            .await
        {
            Ok(segments) => crate::memory::carry_block(&segments),
            Err(error) => {
                warn!(
                    target: "ticket_router",
                    "loading folded memory for {scope} failed: {error:#}"
                );
                None
            }
        }
    }

    /// What is known about the people this batch is about, rendered as
    /// `[people]`. Facts are global, so only who talks matters, never the scope.
    ///
    /// The batch's own speakers come first, then the authors of the messages it
    /// replies to or quotes. Those turns are not in the batch, but "这个" and
    /// "刚才那个" point at them, so their profile is the part a reader of the
    /// batch would otherwise have to guess.
    pub(crate) async fn people_block(&self, batch: &RouterBatch) -> Option<String> {
        if self.memory.carry_facts == 0 || self.memory.carry_people == 0 {
            return None;
        }
        // Newest speaker first: the batch is oldest-first, and a profile is
        // about the people who just talked.
        let mut refs: Vec<String> = Vec::new();
        for actor in batch
            .events
            .iter()
            .rev()
            .filter_map(|event| event.actor_id.as_deref())
        {
            push_ref(&mut refs, actor, self.memory.carry_people);
        }
        let room = self.memory.carry_people.saturating_sub(refs.len());
        if room > 0 {
            for actor in self.quoted_authors(batch, room).await {
                push_ref(&mut refs, &actor, self.memory.carry_people);
            }
        }
        if refs.is_empty() {
            return None;
        }

        let rows = match self
            .database
            .person_facts(&refs, self.memory.carry_facts)
            .await
        {
            Ok(rows) => rows,
            Err(error) => {
                warn!(
                    target: "ticket_router",
                    "loading the profiles of a batch failed: {error:#}"
                );
                return None;
            }
        };

        let actors: Vec<ActorRef> = refs
            .iter()
            .map(|reference| ActorRef::new(reference.clone()))
            .collect();
        let names: HashMap<String, String> = match self.database.roster_for(&actors).await {
            Ok(roster) => roster
                .entries()
                .map(|(actor, name)| (actor.as_str().to_string(), name.to_string()))
                .collect(),
            Err(error) => {
                warn!(
                    target: "ticket_router",
                    "resolving the names in a batch failed: {error:#}"
                );
                HashMap::new()
            }
        };

        crate::memory::people_block(&rows, &names)
    }

    /// The authors of the messages this batch replies to or quotes.
    ///
    /// A reply carries only a handle, so the author comes from the store: the
    /// parent's own message id (Telegram), its quote handle (QQ `msg_idx`), or
    /// its dedup id, whichever the platform used. Anything that does not
    /// resolve — a bot message, a message older than retention — is skipped;
    /// the block is background and must never cost a batch.
    async fn quoted_authors(&self, batch: &RouterBatch, budget: usize) -> Vec<String> {
        let mut authors: Vec<String> = Vec::new();
        let mut handles: Vec<&str> = Vec::new();
        for event in batch.events.iter().rev() {
            let Some(channel) = crate::channel::Channel::parse(&event.source) else {
                continue;
            };
            for handle in [event.reply_to.as_deref(), event.quote_of.as_deref()]
                .into_iter()
                .flatten()
            {
                if handle.is_empty() || handles.contains(&handle) {
                    continue;
                }
                handles.push(handle);
                let id = match self
                    .database
                    .event_id_by_message_handle(channel, handle)
                    .await
                {
                    Ok(Some(id)) => id,
                    Ok(None) => continue,
                    Err(error) => {
                        warn!(
                            target: "ticket_router",
                            "resolving the quoted message {handle} failed: {error:#}"
                        );
                        continue;
                    }
                };
                let stored = match self.database.get_event(id).await {
                    Ok(Some(stored)) => stored,
                    Ok(None) => continue,
                    Err(error) => {
                        warn!(
                            target: "ticket_router",
                            "reading the quoted message {handle} failed: {error:#}"
                        );
                        continue;
                    }
                };
                let Some(author) = crate::projection::sender_refs(std::slice::from_ref(&stored))
                    .into_iter()
                    .next()
                else {
                    continue;
                };
                push_ref(&mut authors, author.as_str(), budget);
                if authors.len() >= budget {
                    return authors;
                }
            }
        }
        authors
    }

    /// What happened in every Conversation of this batch while the Router was
    /// not looking, plus the lines the batch replies into. This is background
    /// only; coverage validation still uses `batch.events`.
    async fn conversation_context(
        &self,
        batch: &RouterBatch,
        now: i64,
    ) -> Vec<ConversationContext> {
        let ids: BTreeSet<String> = batch
            .events
            .iter()
            .map(|event| event.conversation_id.clone())
            .collect();
        if ids.is_empty() {
            return Vec::new();
        }
        let before = batch
            .events
            .iter()
            .map(|event| event.at)
            .min()
            .unwrap_or(now);
        // A reply should arrive with the messages it answers, even when those
        // messages are older than the window since the previous batch.
        let threads: Vec<String> = batch
            .events
            .iter()
            .filter_map(|event| event.thread_id.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        match self
            .database
            .router_context(
                &batch.scope,
                ids.into_iter().collect(),
                before,
                now,
                CONTEXT_TURNS,
                &threads,
            )
            .await
        {
            Ok(contexts) => contexts,
            Err(error) => {
                warn!(target: "ticket_router", "loading conversation context for scope {} failed: {error:#}", batch.scope);
                Vec::new()
            }
        }
    }
}

/// Remember one more person, once, up to the configured cap.
fn push_ref(refs: &mut Vec<String>, actor: &str, cap: usize) {
    if refs.len() >= cap || actor.is_empty() || refs.iter().any(|known| known == actor) {
        return;
    }
    refs.push(actor.to_string());
}
