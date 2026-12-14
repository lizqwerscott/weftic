//! Assembling the Router header from the database.
//!
//! A batch reaches the Router as its own messages; the header adds only the
//! scope and a count of what else the scope holds, so a turn's size does not
//! grow with the batch or with the board behind it.

use std::collections::BTreeSet;

use anyhow::Result;
use tracing::warn;

use crate::database::Database;
use crate::ticket::{
    AmbientThread, HotThread, RouterBatch, ScopeCounts, render_router_header_with_threads,
};

/// How many open Tickets one scope counts for the header.
pub const OPEN_TICKET_LIMIT: usize = 50;
/// Recently ended conversation Tickets counted so the Router knows finished
/// work still exists to resume.
pub const ENDED_TICKET_LIMIT: usize = 10;
/// Open Questions counted so a reply can be recognised as an answer.
pub const OPEN_QUESTION_LIMIT: usize = 20;
/// How many unwatched Threads one Conversation contributes to the count.
pub const AMBIENT_THREAD_LIMIT: usize = 4;
/// How many unwatched Threads the whole count covers.
pub const AMBIENT_TOTAL_LIMIT: usize = 8;
/// How long an unwatched Thread stays worth counting. Older chatter is
/// reachable through ids the Router has already seen, not re-listed forever.
pub const AMBIENT_WINDOW_MS: i64 = 3 * 24 * 60 * 60 * 1000;

/// Renders the header one Router turn opens with.
pub struct Assembler<'a> {
    database: &'a Database,
    hot_threads: usize,
}

impl<'a> Assembler<'a> {
    pub fn new(database: &'a Database) -> Self {
        Self {
            database,
            hot_threads: 0,
        }
    }

    /// Add the bounded hot Thread list to the header. Zero keeps the header
    /// counts-only, which is what tests and tools that do not need memory use.
    pub fn with_hot_threads(mut self, limit: usize) -> Self {
        self.hot_threads = limit;
        self
    }

    /// The header for one claimed batch: the scope and counts. The batch's
    /// events and reports reach the Router as their own messages.
    pub async fn prompt(&self, scope: &str, batch: &RouterBatch, now: i64) -> Result<String> {
        let open = self
            .database
            .open_tickets_for_scope(scope, OPEN_TICKET_LIMIT)
            .await?;
        let ended = self
            .database
            .ended_conversation_tickets_for_scope(scope, ENDED_TICKET_LIMIT)
            .await?;
        let ambient = self.ambient_threads(batch, now).await;
        let questions = self
            .database
            .open_questions_for_scope(scope, OPEN_QUESTION_LIMIT)
            .await?;
        let answered = self
            .database
            .recent_answered_questions_for_scope(scope, 10)
            .await?;
        let threads = if self.hot_threads > 0 {
            self.database
                .hot_threads(scope, self.hot_threads, now)
                .await?
        } else {
            Vec::<HotThread>::new()
        };
        let breath = self.database.scope_breath(scope, now).await.ok();
        Ok(render_router_header_with_threads(
            scope,
            &ScopeCounts {
                open_tickets: open.len(),
                ended_tickets: ended.len(),
                open_questions: questions.len(),
                answered_questions: answered.len(),
                ambient_threads: ambient.len(),
            },
            &threads,
            breath.as_ref(),
            now,
        ))
    }

    /// Unwatched Threads in the batch's conversations, newest first. Only the
    /// count reaches the header; the Thread itself is read by path when a
    /// decision depends on it. A lookup failure hides the count: background
    /// never costs a batch.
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
}
