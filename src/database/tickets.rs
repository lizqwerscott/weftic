//! Persistence for the Ticket / Mandate / TicketTarget / Follow layer.
//!
//! The new tables coexist with the legacy `legacy_threads` / `thread_subscriptions`
//! schema while the Router cutover is in progress. `origin_thread_id` still has
//! no foreign key; the legacy table has a different shape.

use anyhow::{Result, bail};
use rusqlite::{Connection, OptionalExtension, params};

use crate::database::Database;
use crate::database::ticket_workers::ensure_column;
use crate::ticket::{
    Follow, FollowOutcome, InputPolicy, Mandate, MandateStrength, Subscription, SubscriptionMode,
    Ticket, TicketEnd, TicketGoal, TicketKind, TicketOutcome, TicketTarget,
};

impl Database {
    pub(crate) async fn init_ticket_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS tickets (
                     id                TEXT PRIMARY KEY,
                     title             TEXT NOT NULL,
                     kind              TEXT NOT NULL CHECK(kind IN ('conversation', 'automation')),
                     scope             TEXT NOT NULL,
                     origin_trigger_id TEXT,
                     origin_thread_id  TEXT,
                     created_at        INTEGER NOT NULL,
                     updated_at        INTEGER NOT NULL,
                     ended_at          INTEGER,
                     ended_by          TEXT CHECK(ended_by IS NULL OR ended_by = 'executor'),
                     outcome           TEXT CHECK(outcome IS NULL OR outcome IN ('completed', 'merged', 'closed', 'dropped', 'failed')),
                     end_reason        TEXT,
                     goal              TEXT,
                     meta              TEXT NOT NULL DEFAULT '{}',
                     CHECK (
                         (ended_at IS NULL AND ended_by IS NULL AND outcome IS NULL) OR
                         (ended_at IS NOT NULL AND ended_by = 'executor' AND outcome IS NOT NULL)
                     ),
                     CHECK (
                         (kind = 'conversation' AND origin_thread_id IS NOT NULL AND origin_thread_id <> '') OR
                         (kind = 'automation' AND origin_thread_id IS NULL)
                     )
                 );
                 CREATE INDEX IF NOT EXISTS tickets_scope ON tickets(scope);

                 CREATE TABLE IF NOT EXISTS mandates (
                     id                TEXT PRIMARY KEY,
                     ticket_id         TEXT NOT NULL UNIQUE REFERENCES tickets(id) ON DELETE CASCADE,
                     actor             TEXT NOT NULL,
                     source            TEXT NOT NULL,
                     basis_trigger_id  TEXT,
                     scope             TEXT NOT NULL,
                     strength          TEXT NOT NULL CHECK(strength IN ('explicit', 'inferred')),
                     policy_version    TEXT NOT NULL,
                     created_at        INTEGER NOT NULL,
                     expires_at        INTEGER
                 );

                 CREATE TABLE IF NOT EXISTS ticket_targets (
                     id                 TEXT PRIMARY KEY,
                     ticket_id          TEXT NOT NULL REFERENCES tickets(id) ON DELETE CASCADE,
                     conversation_id    TEXT NOT NULL,
                     platform_thread_id TEXT,
                     is_origin          INTEGER NOT NULL DEFAULT 0 CHECK(is_origin IN (0, 1)),
                     created_at         INTEGER NOT NULL
                 );
                 CREATE UNIQUE INDEX IF NOT EXISTS ticket_targets_one_origin
                     ON ticket_targets(ticket_id) WHERE is_origin = 1;
                 CREATE INDEX IF NOT EXISTS ticket_targets_ticket ON ticket_targets(ticket_id);

                 CREATE TABLE IF NOT EXISTS follows (
                     ticket_id TEXT NOT NULL REFERENCES tickets(id) ON DELETE CASCADE,
                     thread_id TEXT NOT NULL,
                     own       INTEGER NOT NULL DEFAULT 0 CHECK(own IN (0, 1)),
                     closed_at INTEGER,
                     outcome   TEXT CHECK(outcome IS NULL OR outcome IN ('merged', 'closed')),
                     PRIMARY KEY(ticket_id, thread_id),
                     CHECK ((closed_at IS NULL AND outcome IS NULL) OR (closed_at IS NOT NULL AND outcome IS NOT NULL))
                 );

                 CREATE TABLE IF NOT EXISTS subscriptions (
                     ticket_id    TEXT NOT NULL REFERENCES tickets(id) ON DELETE CASCADE,
                     thread_id    TEXT NOT NULL,
                     mode         TEXT NOT NULL CHECK(mode IN ('member', 'context')),
                     input_policy TEXT NOT NULL DEFAULT 'human'
                                  CHECK(input_policy IN ('human', 'service', 'all')),
                     created_at   INTEGER NOT NULL,
                     PRIMARY KEY(ticket_id, thread_id)
                 );
                 CREATE INDEX IF NOT EXISTS subscriptions_thread ON subscriptions(thread_id);"
            )?;
            // Existing databases predate the immutable goal column. The
            // alter is idempotent, so a fresh schema and an upgrade share it.
            ensure_column(conn, "tickets", "goal", "TEXT")?;
            Ok(())
        })
        .await
    }

    /// Insert or replace a Ticket and its Mandate, Targets and Follows.
    ///
    /// The whole graph is written in one transaction, so a target edit cannot
    /// leave a Ticket with zero or two origins.
    pub async fn save_ticket(&self, ticket: &Ticket) -> Result<()> {
        validate_ticket(ticket)?;
        let ticket = ticket.clone();
        self.write(move |conn| save_ticket_tx(conn, &ticket)).await
    }

    /// Clear the ended columns of an ended Ticket.
    ///
    /// `save_ticket` deliberately never reopens a Ticket, so this is the only
    /// write path that undoes an ending. Every outcome is resumable: the MVP
    /// has no human `stop`, and the caller has already checked that a person
    /// is talking to the Ticket. The caller must also write the
    /// `TicketInput(kind=resumed)` and a fresh Assignment.
    pub async fn resume_ticket(&self, ticket: &Ticket) -> Result<()> {
        if ticket.ended.is_some() {
            bail!("ticket {} is still ended", ticket.id);
        }
        let ticket = ticket.clone();
        self.write(move |conn| {
            let changed = conn.execute(
                "UPDATE tickets
                    SET ended_at = NULL, ended_by = NULL, outcome = NULL,
                        end_reason = NULL, updated_at = ?2
                  WHERE id = ?1 AND ended_at IS NOT NULL",
                params![ticket.id, ticket.updated_at],
            )?;
            if changed == 0 {
                bail!("ticket {} cannot resume: it is not ended", ticket.id);
            }
            Ok(())
        })
        .await
    }

    pub async fn load_ticket(&self, id: &str) -> Result<Option<Ticket>> {
        let id = id.to_string();
        self.read(move |conn| load_ticket(conn, &id)).await
    }

    /// Open Tickets that have this Thread as a member. The Router uses this
    /// to decide between attach and dispatch; ended Tickets are excluded.
    pub async fn open_tickets_for_thread(&self, thread_id: &str) -> Result<Vec<Ticket>> {
        let thread_id = thread_id.to_string();
        self.read(move |conn| {
            let ids = {
                let mut stmt = conn.prepare(
                    "SELECT t.id
                       FROM tickets t
                       JOIN subscriptions s ON s.ticket_id = t.id
                      WHERE s.thread_id = ?1 AND s.mode = 'member'
                        AND t.ended_at IS NULL
                      ORDER BY t.created_at, t.id",
                )?;
                let rows = stmt.query_map([&thread_id], |row| row.get::<_, String>(0))?;
                rows.collect::<rusqlite::Result<Vec<_>>>()?
            };
            let mut tickets = Vec::new();
            for id in ids {
                if let Some(ticket) = load_ticket(conn, &id)? {
                    tickets.push(ticket);
                }
            }
            Ok(tickets)
        })
        .await
    }

    /// Open Tickets in one scope, newest first. The Router uses this as its
    /// candidate list when an event has no resolved Thread yet.
    pub async fn open_tickets_for_scope(&self, scope: &str, limit: usize) -> Result<Vec<Ticket>> {
        let scope = scope.to_string();
        self.read(move |conn| {
            let limit = i64::try_from(limit).unwrap_or(i64::MAX);
            let ids = {
                let mut stmt = conn.prepare(
                    "SELECT id FROM tickets
                      WHERE scope = ?1 AND ended_at IS NULL
                      ORDER BY updated_at DESC, id
                      LIMIT ?2",
                )?;
                let rows = stmt.query_map(params![scope, limit], |row| row.get::<_, String>(0))?;
                rows.collect::<rusqlite::Result<Vec<_>>>()?
            };
            let mut tickets = Vec::new();
            for id in ids {
                if let Some(ticket) = load_ticket(conn, &id)? {
                    tickets.push(ticket);
                }
            }
            Ok(tickets)
        })
        .await
    }

    /// Recently ended conversation Tickets in one scope, newest first. The
    /// Router needs them to recognise a follow-up that continues finished
    /// work in another Conversation of the same scope: attaching to one
    /// resumes it. Ended automation Tickets are excluded because they have no
    /// Thread to attach.
    pub async fn ended_conversation_tickets_for_scope(
        &self,
        scope: &str,
        limit: usize,
    ) -> Result<Vec<Ticket>> {
        let scope = scope.to_string();
        self.read(move |conn| {
            let limit = i64::try_from(limit).unwrap_or(i64::MAX);
            let ids = {
                let mut stmt = conn.prepare(
                    "SELECT id FROM tickets
                      WHERE scope = ?1 AND ended_at IS NOT NULL AND kind = 'conversation'
                      ORDER BY updated_at DESC, id
                      LIMIT ?2",
                )?;
                let rows = stmt.query_map(params![scope, limit], |row| row.get::<_, String>(0))?;
                rows.collect::<rusqlite::Result<Vec<_>>>()?
            };
            let mut tickets = Vec::new();
            for id in ids {
                if let Some(ticket) = load_ticket(conn, &id)? {
                    tickets.push(ticket);
                }
            }
            Ok(tickets)
        })
        .await
    }

    /// The conversation Ticket a Trigger already created, if any. This is the
    /// dispatch idempotency check.
    pub async fn ticket_by_origin_trigger(&self, trigger_id: &str) -> Result<Option<Ticket>> {
        let trigger_id = trigger_id.to_string();
        self.read(move |conn| ticket_by_origin_trigger(conn, &trigger_id))
            .await
    }
    /// The Ticket this event belongs to: the one whose trigger input points at
    /// it, or the one that originated with it. `None` means no Ticket tracks
    /// the message, so a reply cannot quote it on a Ticket reply.
    pub async fn ticket_of_trigger(&self, trigger_id: &str) -> Result<Option<String>> {
        let trigger_id = trigger_id.to_string();
        self.read(move |conn| {
            let from_input = conn
                .query_row(
                    "SELECT ticket_id FROM ticket_inputs
                      WHERE trigger_id = ?1 AND kind = 'trigger'
                      ORDER BY at, id LIMIT 1",
                    [trigger_id.as_str()],
                    |row| row.get::<_, String>(0),
                )
                .optional()?;
            if from_input.is_some() {
                return Ok(from_input);
            }
            Ok(conn
                .query_row(
                    "SELECT id FROM tickets WHERE origin_trigger_id = ?1
                      ORDER BY created_at, id LIMIT 1",
                    [trigger_id.as_str()],
                    |row| row.get::<_, String>(0),
                )
                .optional()?)
        })
        .await
    }

    /// Whether this Thread has an open member Ticket that accepts a Trigger
    /// of this kind. Ingest uses this to promote a non-human service message
    /// from context to Work; `fanout_trigger` then applies the same policy
    /// again when it writes TicketInputs.
    pub async fn thread_accepts_input(
        &self,
        thread_id: &str,
        scope: &str,
        human: bool,
    ) -> Result<bool> {
        let thread_id = thread_id.to_string();
        let scope = scope.to_string();
        let policy = if human { "human" } else { "service" };
        self.read(move |conn| {
            let accepted: i64 = conn.query_row(
                "SELECT EXISTS(
                    SELECT 1
                      FROM subscriptions s
                      JOIN tickets t ON t.id = s.ticket_id
                     WHERE s.thread_id = ?1
                       AND s.mode = 'member'
                       AND t.scope = ?2
                       AND t.ended_at IS NULL
                       AND (s.input_policy = 'all' OR s.input_policy = ?3)
                 )",
                params![thread_id, scope, policy],
                |row| row.get(0),
            )?;
            Ok(accepted != 0)
        })
        .await
    }

    /// Member subscriptions on a Thread in one scope, including Tickets that
    /// have ended; the fanout service decides whether a Ticket can still
    /// receive input. Context subscriptions and other scopes do not receive
    /// fanout.
    pub async fn member_subscriptions_in_scope(
        &self,
        thread_id: &str,
        scope: &str,
    ) -> Result<Vec<Subscription>> {
        let thread_id = thread_id.to_string();
        let scope = scope.to_string();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT s.ticket_id, s.thread_id, s.mode, s.input_policy, s.created_at
                   FROM subscriptions s
                   JOIN tickets t ON t.id = s.ticket_id
                  WHERE s.thread_id = ?1 AND s.mode = 'member' AND t.scope = ?2
                  ORDER BY s.created_at, s.ticket_id",
            )?;
            let rows = stmt.query_map(params![thread_id, scope], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, i64>(4)?,
                ))
            })?;
            let mut subscriptions = Vec::new();
            for row in rows {
                let (ticket_id, thread_id, mode, input_policy, created_at) = row?;
                subscriptions.push(Subscription {
                    ticket_id,
                    thread_id,
                    mode: parse_subscription_mode(&mode)?,
                    input_policy: parse_input_policy(&input_policy)?,
                    created_at,
                });
            }
            Ok(subscriptions)
        })
        .await
    }
}

/// Clear a Ticket's ended columns on an existing transaction.
///
/// `save_ticket_graph` deliberately never reopens a Ticket. The attach
/// transaction calls this only after a person's message proved the Ticket is
/// being resumed, so it keeps the one-way guarantee for every other writer.
pub(crate) fn clear_ticket_ending(conn: &Connection, ticket_id: &str, now: i64) -> Result<()> {
    let changed = conn.execute(
        "UPDATE tickets
            SET ended_at = NULL, ended_by = NULL, outcome = NULL,
                end_reason = NULL, updated_at = ?2
          WHERE id = ?1 AND ended_at IS NOT NULL",
        params![ticket_id, now],
    )?;
    if changed == 0 {
        bail!("ticket {ticket_id} cannot resume: it is not ended");
    }
    Ok(())
}

fn validate_ticket(ticket: &Ticket) -> Result<()> {
    let origins = ticket
        .targets
        .iter()
        .filter(|target| target.is_origin)
        .count();
    if origins != 1 {
        bail!(
            "ticket {} must have exactly one origin target, found {}",
            ticket.id,
            origins
        );
    }
    if ticket.mandate.ticket_id != ticket.id {
        bail!(
            "mandate {} belongs to ticket {}, not {}",
            ticket.mandate.id,
            ticket.mandate.ticket_id,
            ticket.id
        );
    }
    Ok(())
}

pub(crate) fn ticket_by_origin_trigger(
    conn: &Connection,
    trigger_id: &str,
) -> Result<Option<Ticket>> {
    let id = conn
        .query_row(
            "SELECT id FROM tickets WHERE origin_trigger_id = ?1
              ORDER BY created_at, id LIMIT 1",
            [trigger_id],
            |row| row.get::<_, String>(0),
        )
        .optional()?;
    match id {
        Some(id) => load_ticket(conn, &id),
        None => Ok(None),
    }
}

fn save_ticket_tx(conn: &mut Connection, ticket: &Ticket) -> Result<()> {
    let tx = conn.transaction()?;
    save_ticket_graph(&tx, ticket)?;
    tx.commit()?;
    Ok(())
}

/// Write the whole Ticket graph on an existing transaction.
pub(crate) fn save_ticket_graph(conn: &Connection, ticket: &Ticket) -> Result<()> {
    let ended_at = ticket.ended.as_ref().map(|ended| ended.at);
    let ended_by = ticket.ended.as_ref().map(|_| "executor");
    let outcome = ticket.ended.as_ref().map(|ended| ended.outcome.as_str());
    let end_reason = ticket
        .ended
        .as_ref()
        .and_then(|ended| ended.reason.as_deref());
    let goal = ticket
        .goal
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;

    conn.execute(
        "INSERT INTO tickets
             (id, title, kind, scope, origin_trigger_id, origin_thread_id,
              created_at, updated_at, ended_at, ended_by, outcome, end_reason, goal, meta)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
         ON CONFLICT(id) DO UPDATE SET
             title = excluded.title,
             kind = excluded.kind,
             scope = excluded.scope,
             origin_trigger_id = excluded.origin_trigger_id,
             origin_thread_id = excluded.origin_thread_id,
             updated_at = excluded.updated_at,
             -- Ending is a one-way transition. A stale copy of an open Ticket
             -- must not resurrect a row another writer already ended; only
             -- resume_ticket clears these columns.
             ended_at = CASE WHEN tickets.ended_at IS NULL
                             THEN excluded.ended_at ELSE tickets.ended_at END,
             ended_by = CASE WHEN tickets.ended_at IS NULL
                             THEN excluded.ended_by ELSE tickets.ended_by END,
             outcome = CASE WHEN tickets.ended_at IS NULL
                            THEN excluded.outcome ELSE tickets.outcome END,
             end_reason = CASE WHEN tickets.ended_at IS NULL
                               THEN excluded.end_reason ELSE tickets.end_reason END,
             -- goal is insert-only: a later save (attach, report, resume)
             -- must not rewrite the request the Ticket was opened for.
             meta = excluded.meta",
        params![
            ticket.id,
            ticket.title,
            ticket.kind.as_str(),
            ticket.scope,
            ticket.origin_trigger_id,
            ticket.origin_thread_id,
            ticket.created_at,
            ticket.updated_at,
            ended_at,
            ended_by,
            outcome,
            end_reason,
            goal,
            ticket.meta,
        ],
    )?;

    conn.execute(
        "DELETE FROM ticket_targets WHERE ticket_id = ?1",
        [&ticket.id],
    )?;
    for target in &ticket.targets {
        conn.execute(
            "INSERT INTO ticket_targets
                 (id, ticket_id, conversation_id, platform_thread_id, is_origin, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                target.id,
                target.ticket_id,
                target.conversation_id,
                target.platform_thread_id,
                target.is_origin as i64,
                target.created_at,
            ],
        )?;
    }

    conn.execute(
        "DELETE FROM subscriptions WHERE ticket_id = ?1",
        [&ticket.id],
    )?;
    for subscription in &ticket.subscriptions {
        conn.execute(
            "INSERT INTO subscriptions (ticket_id, thread_id, mode, input_policy, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                subscription.ticket_id,
                subscription.thread_id,
                subscription.mode.as_str(),
                subscription.input_policy.as_str(),
                subscription.created_at,
            ],
        )?;
    }

    conn.execute("DELETE FROM follows WHERE ticket_id = ?1", [&ticket.id])?;
    for follow in &ticket.follows {
        conn.execute(
            "INSERT INTO follows (ticket_id, thread_id, own, closed_at, outcome)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                follow.ticket_id,
                follow.thread_id,
                follow.own as i64,
                follow.closed_at,
                follow.outcome.map(|outcome| outcome.as_str()),
            ],
        )?;
    }

    conn.execute(
        "INSERT INTO mandates
             (id, ticket_id, actor, source, basis_trigger_id, scope, strength,
              policy_version, created_at, expires_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
         ON CONFLICT(ticket_id) DO UPDATE SET
             actor = excluded.actor,
             source = excluded.source,
             basis_trigger_id = excluded.basis_trigger_id,
             scope = excluded.scope,
             strength = excluded.strength,
             policy_version = excluded.policy_version,
             created_at = excluded.created_at,
             expires_at = excluded.expires_at",
        params![
            ticket.mandate.id,
            ticket.mandate.ticket_id,
            ticket.mandate.actor,
            ticket.mandate.source,
            ticket.mandate.basis_trigger_id,
            ticket.mandate.scope,
            ticket.mandate.strength.as_str(),
            ticket.mandate.policy_version,
            ticket.mandate.created_at,
            ticket.mandate.expires_at,
        ],
    )?;

    Ok(())
}

struct TicketRow {
    id: String,
    title: String,
    kind: String,
    scope: String,
    origin_trigger_id: Option<String>,
    origin_thread_id: Option<String>,
    created_at: i64,
    updated_at: i64,
    ended_at: Option<i64>,
    outcome: Option<String>,
    end_reason: Option<String>,
    goal: Option<String>,
    meta: String,
}

pub(crate) fn load_ticket(conn: &Connection, id: &str) -> Result<Option<Ticket>> {
    let row = conn
        .query_row(
            "SELECT id, title, kind, scope, origin_trigger_id, origin_thread_id,
                    created_at, updated_at, ended_at, outcome, end_reason, goal, meta
             FROM tickets WHERE id = ?1",
            [id],
            |row| {
                Ok(TicketRow {
                    id: row.get(0)?,
                    title: row.get(1)?,
                    kind: row.get(2)?,
                    scope: row.get(3)?,
                    origin_trigger_id: row.get(4)?,
                    origin_thread_id: row.get(5)?,
                    created_at: row.get(6)?,
                    updated_at: row.get(7)?,
                    ended_at: row.get(8)?,
                    outcome: row.get(9)?,
                    end_reason: row.get(10)?,
                    goal: row.get(11)?,
                    meta: row.get(12)?,
                })
            },
        )
        .optional()?;
    let Some(row) = row else {
        return Ok(None);
    };

    let kind = parse_ticket_kind(&row.kind)?;
    let goal = row
        .goal
        .as_deref()
        .map(|raw| {
            serde_json::from_str::<TicketGoal>(raw).map_err(|error| {
                anyhow::anyhow!("ticket {} has invalid goal JSON: {error}", row.id)
            })
        })
        .transpose()?;
    let ended = match (row.ended_at, row.outcome.as_deref()) {
        (None, None) => None,
        (Some(at), Some(outcome)) => Some(TicketEnd {
            at,
            outcome: parse_ticket_outcome(outcome)?,
            reason: row.end_reason,
        }),
        _ => bail!("ticket {} has inconsistent end fields", row.id),
    };

    let mandate = conn
        .query_row(
            "SELECT id, actor, source, basis_trigger_id, scope, strength,
                    policy_version, created_at, expires_at
             FROM mandates WHERE ticket_id = ?1",
            [id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Option<String>>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, i64>(7)?,
                    row.get::<_, Option<i64>>(8)?,
                ))
            },
        )
        .optional()?;
    let Some((
        mandate_id,
        actor,
        source,
        basis_trigger_id,
        mandate_scope,
        strength,
        policy_version,
        mandate_created_at,
        expires_at,
    )) = mandate
    else {
        bail!("ticket {} has no mandate", row.id);
    };
    let mandate = Mandate {
        id: mandate_id,
        ticket_id: row.id.clone(),
        actor,
        source,
        basis_trigger_id,
        scope: mandate_scope,
        strength: parse_mandate_strength(&strength)?,
        policy_version,
        created_at: mandate_created_at,
        expires_at,
    };

    let mut targets = Vec::new();
    let mut stmt = conn.prepare(
        "SELECT id, conversation_id, platform_thread_id, is_origin, created_at
         FROM ticket_targets WHERE ticket_id = ?1
         ORDER BY is_origin DESC, created_at, id",
    )?;
    let rows = stmt.query_map([id], |row| {
        Ok(TicketTarget {
            id: row.get(0)?,
            ticket_id: id.to_string(),
            conversation_id: row.get(1)?,
            platform_thread_id: row.get(2)?,
            is_origin: row.get::<_, i64>(3)? != 0,
            created_at: row.get(4)?,
        })
    })?;
    for row in rows {
        targets.push(row?);
    }

    let mut subscriptions = Vec::new();
    let mut stmt = conn.prepare(
        "SELECT thread_id, mode, input_policy, created_at
         FROM subscriptions WHERE ticket_id = ?1 ORDER BY created_at, thread_id",
    )?;
    let rows = stmt.query_map([id], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, i64>(3)?,
        ))
    })?;
    for row in rows {
        let (thread_id, mode, input_policy, created_at) = row?;
        subscriptions.push(Subscription {
            ticket_id: id.to_string(),
            thread_id,
            mode: parse_subscription_mode(&mode)?,
            input_policy: parse_input_policy(&input_policy)?,
            created_at,
        });
    }

    let mut follows = Vec::new();
    let mut stmt = conn.prepare(
        "SELECT thread_id, own, closed_at, outcome
         FROM follows WHERE ticket_id = ?1 ORDER BY thread_id",
    )?;
    let rows = stmt.query_map([id], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, i64>(1)? != 0,
            row.get::<_, Option<i64>>(2)?,
            row.get::<_, Option<String>>(3)?,
        ))
    })?;
    for row in rows {
        let (thread_id, own, closed_at, outcome) = row?;
        let outcome = outcome.as_deref().map(parse_follow_outcome).transpose()?;
        follows.push(Follow {
            ticket_id: id.to_string(),
            thread_id,
            own,
            closed_at,
            outcome,
        });
    }

    Ok(Some(Ticket {
        id: row.id,
        title: row.title,
        kind,
        scope: row.scope,
        origin_trigger_id: row.origin_trigger_id,
        origin_thread_id: row.origin_thread_id,
        goal,
        mandate,
        targets,
        subscriptions,
        follows,
        created_at: row.created_at,
        updated_at: row.updated_at,
        ended,
        meta: row.meta,
    }))
}

fn parse_subscription_mode(raw: &str) -> Result<SubscriptionMode> {
    match raw {
        "member" => Ok(SubscriptionMode::Member),
        "context" => Ok(SubscriptionMode::Context),
        other => bail!("unknown subscription mode {other}"),
    }
}

fn parse_input_policy(raw: &str) -> Result<InputPolicy> {
    match raw {
        "human" => Ok(InputPolicy::Human),
        "service" => Ok(InputPolicy::Service),
        "all" => Ok(InputPolicy::All),
        other => bail!("unknown input policy {other}"),
    }
}

fn parse_ticket_kind(raw: &str) -> Result<TicketKind> {
    match raw {
        "conversation" => Ok(TicketKind::Conversation),
        "automation" => Ok(TicketKind::Automation),
        other => bail!("unknown ticket kind {other}"),
    }
}

fn parse_ticket_outcome(raw: &str) -> Result<TicketOutcome> {
    match raw {
        "completed" => Ok(TicketOutcome::Completed),
        "merged" => Ok(TicketOutcome::Merged),
        "closed" => Ok(TicketOutcome::Closed),
        "dropped" => Ok(TicketOutcome::Dropped),
        "failed" => Ok(TicketOutcome::Failed),
        other => bail!("unknown ticket outcome {other}"),
    }
}

fn parse_mandate_strength(raw: &str) -> Result<MandateStrength> {
    match raw {
        "explicit" => Ok(MandateStrength::Explicit),
        "inferred" => Ok(MandateStrength::Inferred),
        other => bail!("unknown mandate strength {other}"),
    }
}

fn parse_follow_outcome(raw: &str) -> Result<FollowOutcome> {
    match raw {
        "merged" => Ok(FollowOutcome::Merged),
        "closed" => Ok(FollowOutcome::Closed),
        other => bail!("unknown follow outcome {other}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::{Deliverable, TicketDraft, TicketService, TicketTargetDraft};

    fn mandate(ticket_id: &str) -> Mandate {
        Mandate {
            id: format!("m-{ticket_id}"),
            ticket_id: ticket_id.to_string(),
            actor: "owner".to_string(),
            source: "telegram".to_string(),
            basis_trigger_id: Some("tr-1".to_string()),
            scope: "chat:1".to_string(),
            strength: MandateStrength::Explicit,
            policy_version: "v1".to_string(),
            created_at: 10,
            expires_at: None,
        }
    }

    fn conversation() -> Ticket {
        let mut draft = TicketDraft::new("t1", "Fix the build", TicketKind::Conversation, "chat:1");
        draft.initial_thread_id = Some("th-1".to_string());
        TicketService::create(
            draft,
            mandate("t1"),
            TicketTargetDraft {
                id: "tt-1".to_string(),
                conversation_id: "c-1".to_string(),
                platform_thread_id: None,
            },
            20,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn ticket_round_trips_with_targets_and_follows() {
        let db = Database::in_memory().await.unwrap();
        let mut ticket = conversation();
        ticket.goal = Some(TicketGoal::new(
            "fix the build",
            Some("tr-1".to_string()),
            Deliverable::Code,
            25,
        ));
        ticket.follows.push(Follow::new("t1", "th-pr", true));
        ticket.targets.push(TicketTarget {
            id: "tt-2".to_string(),
            ticket_id: "t1".to_string(),
            conversation_id: "c-2".to_string(),
            platform_thread_id: Some("topic-1".to_string()),
            is_origin: false,
            created_at: 30,
        });

        db.save_ticket(&ticket).await.unwrap();
        let loaded = db.load_ticket("t1").await.unwrap().unwrap();

        assert_eq!(loaded, ticket);
    }

    #[tokio::test]
    async fn a_later_save_cannot_rewrite_the_ticket_goal() {
        let db = Database::in_memory().await.unwrap();
        let mut ticket = conversation();
        ticket.goal = Some(TicketGoal::new(
            "draw a mechanical girl",
            Some("tr-1".to_string()),
            Deliverable::Image,
            25,
        ));
        db.save_ticket(&ticket).await.unwrap();

        let mut loaded = db.load_ticket("t1").await.unwrap().unwrap();
        loaded.goal = Some(TicketGoal::new(
            "something else",
            Some("tr-1".to_string()),
            Deliverable::Text,
            30,
        ));
        db.save_ticket(&loaded).await.unwrap();

        let reloaded = db.load_ticket("t1").await.unwrap().unwrap();
        let goal = reloaded.goal.unwrap();
        assert_eq!(goal.text, "draw a mechanical girl");
        assert_eq!(goal.expects, Deliverable::Image);
    }

    #[tokio::test]
    async fn saving_again_replaces_targets_and_follows() {
        let db = Database::in_memory().await.unwrap();
        let mut ticket = conversation();
        ticket.follows.push(Follow::new("t1", "th-pr", true));
        db.save_ticket(&ticket).await.unwrap();

        ticket.follows.clear();
        ticket.follows.push(Follow::new("t1", "th-other", false));
        db.save_ticket(&ticket).await.unwrap();

        let loaded = db.load_ticket("t1").await.unwrap().unwrap();
        assert_eq!(loaded.follows.len(), 1);
        assert_eq!(loaded.follows[0].thread_id, "th-other");
        assert_eq!(loaded.targets.len(), 1);
    }

    #[tokio::test]
    async fn ended_ticket_round_trips_and_can_resume_after_drop() {
        let db = Database::in_memory().await.unwrap();
        let mut ticket = conversation();
        TicketService::end(
            &mut ticket,
            TicketOutcome::Dropped,
            Some("nothing to do".to_string()),
            40,
        )
        .unwrap();
        db.save_ticket(&ticket).await.unwrap();

        let mut loaded = db.load_ticket("t1").await.unwrap().unwrap();
        assert_eq!(
            loaded.ended.as_ref().unwrap().outcome,
            TicketOutcome::Dropped
        );
        assert_eq!(loaded.ended.as_ref().unwrap().at, 40);

        TicketService::resume(&mut loaded, 50).unwrap();
        db.resume_ticket(&loaded).await.unwrap();
        let loaded = db.load_ticket("t1").await.unwrap().unwrap();
        assert!(loaded.ended.is_none());
    }

    #[tokio::test]
    async fn a_stale_open_copy_does_not_reopen_an_ended_ticket() {
        let db = Database::in_memory().await.unwrap();
        let stale = conversation();
        db.save_ticket(&stale).await.unwrap();

        let mut ended = stale.clone();
        TicketService::end(&mut ended, TicketOutcome::Completed, None, 40).unwrap();
        db.save_ticket(&ended).await.unwrap();
        // Another writer still holds the pre-end copy and saves it later.
        db.save_ticket(&stale).await.unwrap();

        let loaded = db.load_ticket("t1").await.unwrap().unwrap();
        assert_eq!(
            loaded.ended.as_ref().map(|end| end.outcome),
            Some(TicketOutcome::Completed)
        );
        assert_eq!(loaded.ended.as_ref().map(|end| end.at), Some(40));
    }

    #[tokio::test]
    async fn any_ended_ticket_resumes_but_an_open_one_does_not() {
        let db = Database::in_memory().await.unwrap();
        let mut ticket = conversation();
        TicketService::end(&mut ticket, TicketOutcome::Completed, None, 40).unwrap();
        db.save_ticket(&ticket).await.unwrap();

        TicketService::resume(&mut ticket, 50).unwrap();
        db.resume_ticket(&ticket).await.unwrap();
        let loaded = db.load_ticket("t1").await.unwrap().unwrap();
        assert!(loaded.ended.is_none());

        let error = db.resume_ticket(&loaded).await.unwrap_err().to_string();
        assert_eq!(error, "ticket t1 cannot resume: it is not ended");
    }

    #[tokio::test]
    async fn save_rejects_a_ticket_without_an_origin() {
        let db = Database::in_memory().await.unwrap();
        let mut ticket = conversation();
        ticket.targets.clear();

        let error = db.save_ticket(&ticket).await.unwrap_err().to_string();
        assert_eq!(
            error,
            "ticket t1 must have exactly one origin target, found 0"
        );
    }

    #[tokio::test]
    async fn a_thread_finds_only_its_open_member_tickets() {
        let db = Database::in_memory().await.unwrap();
        let mut ticket = conversation();
        ticket.origin_trigger_id = Some("tr-1".to_string());
        db.save_ticket(&ticket).await.unwrap();

        assert_eq!(
            db.open_tickets_for_thread("th-1").await.unwrap(),
            vec![ticket.clone()]
        );
        assert_eq!(
            db.ticket_by_origin_trigger("tr-1").await.unwrap().unwrap(),
            ticket
        );
        assert!(db.ticket_by_origin_trigger("tr-2").await.unwrap().is_none());

        let mut ticket = conversation();
        ticket.origin_trigger_id = Some("tr-1".to_string());
        TicketService::end(
            &mut ticket,
            TicketOutcome::Closed,
            Some("done".to_string()),
            40,
        )
        .unwrap();
        db.save_ticket(&ticket).await.unwrap();
        assert!(db.open_tickets_for_thread("th-1").await.unwrap().is_empty());
    }

    fn ticket_in(id: &str, kind: TicketKind, scope: &str) -> Ticket {
        let mut draft = TicketDraft::new(id, format!("task {id}"), kind, scope);
        if kind == TicketKind::Conversation {
            draft.initial_thread_id = Some(format!("th-{id}"));
        }
        TicketService::create(
            draft,
            mandate(id),
            TicketTargetDraft {
                id: format!("tt-{id}"),
                conversation_id: format!("c-{id}"),
                platform_thread_id: None,
            },
            20,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn ended_conversation_tickets_are_listed_per_scope_newest_first() {
        let db = Database::in_memory().await.unwrap();

        let mut older = conversation();
        TicketService::end(&mut older, TicketOutcome::Completed, None, 40).unwrap();
        db.save_ticket(&older).await.unwrap();

        let mut newer = ticket_in("t2", TicketKind::Conversation, "chat:1");
        TicketService::end(&mut newer, TicketOutcome::Closed, None, 50).unwrap();
        db.save_ticket(&newer).await.unwrap();

        // Same shape, different scope: not a candidate here.
        let mut elsewhere = ticket_in("t3", TicketKind::Conversation, "chat:2");
        TicketService::end(&mut elsewhere, TicketOutcome::Completed, None, 60).unwrap();
        db.save_ticket(&elsewhere).await.unwrap();

        // Open conversation Tickets are offered by the open list, not this one.
        let open = ticket_in("t4", TicketKind::Conversation, "chat:1");
        db.save_ticket(&open).await.unwrap();

        // Ended automation Tickets have no Thread to attach.
        let mut automation = ticket_in("t5", TicketKind::Automation, "chat:1");
        TicketService::end(&mut automation, TicketOutcome::Completed, None, 70).unwrap();
        db.save_ticket(&automation).await.unwrap();

        let listed = db
            .ended_conversation_tickets_for_scope("chat:1", 10)
            .await
            .unwrap();
        let ids: Vec<&str> = listed.iter().map(|ticket| ticket.id.as_str()).collect();
        assert_eq!(ids, ["t2", "t1"]);
        assert_eq!(
            listed[0].ended.as_ref().unwrap().outcome,
            TicketOutcome::Closed
        );
    }

    #[tokio::test]
    async fn load_missing_ticket_is_none() {
        let db = Database::in_memory().await.unwrap();
        assert!(db.load_ticket("missing").await.unwrap().is_none());
    }
}
