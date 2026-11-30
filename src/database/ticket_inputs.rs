//! Persistence for TicketInput rows.
//!
//! Inputs are append-only work material; delivery and read timestamps are
//! updated in place. The `trigger` table is owned by the Router cutover, so
//! `trigger_id` has no foreign key yet.

use anyhow::{Result, bail};
use rusqlite::{OptionalExtension, params};

use crate::database::Database;
use crate::ticket::{TicketInput, TicketInputKind};

const CREATE_TICKET_INPUTS: &str = "CREATE TABLE IF NOT EXISTS ticket_inputs (
     id           TEXT PRIMARY KEY,
     ticket_id    TEXT NOT NULL REFERENCES tickets(id) ON DELETE CASCADE,
     kind         TEXT NOT NULL CHECK(kind IN
                  ('trigger', 'note', 'text', 'policy_changed', 'resumed', 'answer')),
     trigger_id   TEXT,
     fanout_id    TEXT,
     question_id  TEXT,
     body         TEXT NOT NULL,
     at           INTEGER NOT NULL,
     read_at      INTEGER,
     delivered_to TEXT,
     delivered_at INTEGER,
     meta         TEXT NOT NULL DEFAULT '{}',
     CHECK (kind <> 'trigger' OR (trigger_id IS NOT NULL AND fanout_id IS NOT NULL)),
     CHECK (kind = 'trigger' OR fanout_id IS NULL),
     CHECK (kind <> 'answer' OR question_id IS NOT NULL),
     CHECK (kind = 'answer' OR question_id IS NULL)
 )";

const CREATE_TICKET_INPUT_INDEXES: &str = "
     CREATE INDEX IF NOT EXISTS ticket_inputs_ticket_at
         ON ticket_inputs(ticket_id, at, id);
     CREATE INDEX IF NOT EXISTS ticket_inputs_undelivered
         ON ticket_inputs(ticket_id, at, id) WHERE delivered_at IS NULL;
     CREATE UNIQUE INDEX IF NOT EXISTS ticket_inputs_trigger_once
         ON ticket_inputs(ticket_id, trigger_id) WHERE kind = 'trigger';
     CREATE UNIQUE INDEX IF NOT EXISTS ticket_inputs_answer_once
         ON ticket_inputs(question_id) WHERE kind = 'answer';
";

fn column_exists(conn: &rusqlite::Connection, table: &str, column: &str) -> Result<bool> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let name: String = row.get(1)?;
        if name == column {
            return Ok(true);
        }
    }
    Ok(false)
}

/// SQLite cannot change a CHECK constraint in place. Rebuild the table once,
/// preserving every column that existed before `question_id`.
fn migrate_ticket_inputs(conn: &mut rusqlite::Connection) -> Result<()> {
    let tx = conn.transaction()?;
    tx.execute_batch(
        "DROP INDEX IF EXISTS ticket_inputs_ticket_at;
         DROP INDEX IF EXISTS ticket_inputs_undelivered;
         DROP INDEX IF EXISTS ticket_inputs_trigger_once;
         DROP INDEX IF EXISTS ticket_inputs_answer_once;
         ALTER TABLE ticket_inputs RENAME TO ticket_inputs_old;",
    )?;
    tx.execute_batch(CREATE_TICKET_INPUTS)?;
    tx.execute(
        "INSERT INTO ticket_inputs
             (id, ticket_id, kind, trigger_id, fanout_id, question_id, body, at,
              read_at, delivered_to, delivered_at, meta)
         SELECT id, ticket_id, kind, trigger_id, fanout_id, NULL, body, at,
                read_at, delivered_to, delivered_at, meta
           FROM ticket_inputs_old",
        [],
    )?;
    tx.execute_batch(
        "DROP TABLE ticket_inputs_old;
         CREATE INDEX IF NOT EXISTS ticket_inputs_ticket_at
             ON ticket_inputs(ticket_id, at, id);
         CREATE INDEX IF NOT EXISTS ticket_inputs_undelivered
             ON ticket_inputs(ticket_id, at, id) WHERE delivered_at IS NULL;
         CREATE UNIQUE INDEX IF NOT EXISTS ticket_inputs_trigger_once
             ON ticket_inputs(ticket_id, trigger_id) WHERE kind = 'trigger';
         CREATE UNIQUE INDEX IF NOT EXISTS ticket_inputs_answer_once
             ON ticket_inputs(question_id) WHERE kind = 'answer';",
    )?;
    tx.commit()?;
    Ok(())
}

impl Database {
    pub(crate) async fn init_ticket_input_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(CREATE_TICKET_INPUTS)?;
            if !column_exists(conn, "ticket_inputs", "question_id")? {
                migrate_ticket_inputs(conn)?;
            }
            conn.execute_batch(CREATE_TICKET_INPUT_INDEXES)?;
            Ok(())
        })
        .await
    }

    pub async fn save_ticket_input(&self, input: &TicketInput) -> Result<()> {
        validate_input(input)?;
        let input = input.clone();
        self.write(move |conn| save_input(conn, &input)).await
    }

    pub async fn load_ticket_input(&self, id: &str) -> Result<Option<TicketInput>> {
        let id = id.to_string();
        self.read(move |conn| load_input(conn, &id)).await
    }

    /// The Trigger input already written for this Ticket. Attach is idempotent
    /// even when its caller derives a different input id from fanout.
    pub async fn ticket_input_for_trigger(
        &self,
        ticket_id: &str,
        trigger_id: &str,
    ) -> Result<Option<TicketInput>> {
        let ticket_id = ticket_id.to_string();
        let trigger_id = trigger_id.to_string();
        self.read(move |conn| {
            let raw = conn
                .query_row(
                    "SELECT id, ticket_id, kind, trigger_id, fanout_id, question_id, body, at,
                            read_at, delivered_to, delivered_at, meta
                       FROM ticket_inputs
                      WHERE ticket_id = ?1 AND trigger_id = ?2 AND kind = 'trigger'
                      ORDER BY at, id LIMIT 1",
                    params![ticket_id, trigger_id],
                    input_from_row,
                )
                .optional()?;
            raw.map(input_from_raw).transpose()
        })
        .await
    }

    /// Inputs that have not been handed to an Assignment, oldest first.
    pub async fn undelivered_inputs(&self, ticket_id: &str) -> Result<Vec<TicketInput>> {
        let ticket_id = ticket_id.to_string();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT id, ticket_id, kind, trigger_id, fanout_id, question_id, body, at,
                        read_at, delivered_to, delivered_at, meta
                 FROM ticket_inputs
                 WHERE ticket_id = ?1 AND delivered_at IS NULL
                 ORDER BY at, id",
            )?;
            let rows = stmt.query_map([ticket_id], input_from_row)?;
            let mut inputs = Vec::new();
            for row in rows {
                inputs.push(input_from_raw(row?)?);
            }
            Ok(inputs)
        })
        .await
    }

    /// The Trigger input this Assignment received most recently. A Worker
    /// reporting through its active Assignment is answering that input's
    /// Trigger; non-trigger inputs such as a route note must not hide it.
    pub async fn latest_delivered_input(&self, assignment_id: &str) -> Result<Option<TicketInput>> {
        let assignment_id = assignment_id.to_string();
        self.read(move |conn| {
            let raw = conn
                .query_row(
                    "SELECT id, ticket_id, kind, trigger_id, fanout_id, question_id, body, at,
                            read_at, delivered_to, delivered_at, meta
                       FROM ticket_inputs
                      WHERE delivered_to = ?1 AND trigger_id IS NOT NULL
                      ORDER BY delivered_at DESC, at DESC, id DESC
                      LIMIT 1",
                    [assignment_id],
                    input_from_row,
                )
                .optional()?;
            raw.map(input_from_raw).transpose()
        })
        .await
    }

    pub async fn mark_ticket_input_delivered(
        &self,
        id: &str,
        assignment_id: &str,
        at: i64,
    ) -> Result<bool> {
        let id = id.to_string();
        let assignment_id = assignment_id.to_string();
        self.write(move |conn| {
            let changed = conn.execute(
                "UPDATE ticket_inputs SET delivered_to = ?1, delivered_at = ?2
                  WHERE id = ?3 AND delivered_at IS NULL",
                params![assignment_id, at, id],
            )?;
            Ok(changed > 0)
        })
        .await
    }

    pub async fn mark_ticket_input_read(&self, id: &str, at: i64) -> Result<bool> {
        let id = id.to_string();
        self.write(move |conn| {
            let changed = conn.execute(
                "UPDATE ticket_inputs SET read_at = ?1
                  WHERE id = ?2 AND read_at IS NULL",
                params![at, id],
            )?;
            Ok(changed > 0)
        })
        .await
    }
}

/// The first Trigger input for this Ticket, if one was already written.
pub(crate) fn input_for_trigger(
    conn: &rusqlite::Connection,
    ticket_id: &str,
    trigger_id: &str,
) -> Result<Option<String>> {
    Ok(conn
        .query_row(
            "SELECT id FROM ticket_inputs
              WHERE ticket_id = ?1 AND trigger_id = ?2 AND kind = 'trigger'
              ORDER BY at, id LIMIT 1",
            params![ticket_id, trigger_id],
            |row| row.get(0),
        )
        .optional()?)
}

/// Insert or update an input on an existing transaction.
pub(crate) fn save_input(conn: &rusqlite::Connection, input: &TicketInput) -> Result<()> {
    conn.execute(
        "INSERT INTO ticket_inputs
             (id, ticket_id, kind, trigger_id, fanout_id, question_id, body, at,
              read_at, delivered_to, delivered_at, meta)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
         ON CONFLICT(id) DO UPDATE SET
             read_at = excluded.read_at,
             delivered_to = excluded.delivered_to,
             delivered_at = excluded.delivered_at",
        params![
            input.id,
            input.ticket_id,
            input.kind.as_str(),
            input.trigger_id,
            input.fanout_id,
            input.question_id,
            input.body,
            input.at,
            input.read_at,
            input.delivered_to,
            input.delivered_at,
            input.meta,
        ],
    )?;
    Ok(())
}

pub(crate) fn validate_input(input: &TicketInput) -> Result<()> {
    if input.kind == TicketInputKind::Trigger && input.trigger_id.is_none() {
        bail!("trigger input {} must name a trigger", input.id);
    }
    if input.kind == TicketInputKind::Trigger && input.fanout_id.is_none() {
        bail!("trigger input {} must name a fanout", input.id);
    }
    if input.kind != TicketInputKind::Trigger && input.fanout_id.is_some() {
        bail!("only trigger input {} may name a fanout", input.id);
    }
    if input.kind == TicketInputKind::Answer && input.question_id.is_none() {
        bail!("answer input {} must name a question", input.id);
    }
    if input.kind != TicketInputKind::Answer && input.question_id.is_some() {
        bail!("only answer input {} may name a question", input.id);
    }
    Ok(())
}

type InputRow = (
    String,
    String,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    String,
    i64,
    Option<i64>,
    Option<String>,
    Option<i64>,
    String,
);

fn input_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<InputRow> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
        row.get(6)?,
        row.get(7)?,
        row.get(8)?,
        row.get(9)?,
        row.get(10)?,
        row.get(11)?,
    ))
}

fn input_from_raw(row: InputRow) -> Result<TicketInput> {
    let (
        id,
        ticket_id,
        kind,
        trigger_id,
        fanout_id,
        question_id,
        body,
        at,
        read_at,
        delivered_to,
        delivered_at,
        meta,
    ) = row;
    Ok(TicketInput {
        id,
        ticket_id,
        kind: parse_input_kind(&kind)?,
        trigger_id,
        fanout_id,
        question_id,
        body,
        at,
        read_at,
        delivered_to,
        delivered_at,
        meta,
    })
}

fn load_input(conn: &rusqlite::Connection, id: &str) -> Result<Option<TicketInput>> {
    let row = conn
        .query_row(
            "SELECT id, ticket_id, kind, trigger_id, fanout_id, question_id, body, at,
                    read_at, delivered_to, delivered_at, meta
             FROM ticket_inputs WHERE id = ?1",
            [id],
            input_from_row,
        )
        .optional()?;
    row.map(input_from_raw).transpose()
}

fn parse_input_kind(raw: &str) -> Result<TicketInputKind> {
    match raw {
        "trigger" => Ok(TicketInputKind::Trigger),
        "note" => Ok(TicketInputKind::Note),
        "text" => Ok(TicketInputKind::Text),
        "policy_changed" => Ok(TicketInputKind::PolicyChanged),
        "resumed" => Ok(TicketInputKind::Resumed),
        "answer" => Ok(TicketInputKind::Answer),
        other => bail!("unknown ticket input kind {other}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::{
        Mandate, MandateStrength, TicketDraft, TicketKind, TicketService, TicketTargetDraft,
    };

    async fn database() -> Database {
        Database::in_memory().await.unwrap()
    }

    async fn ticket(db: &Database, id: &str) {
        let draft = TicketDraft::new(id, "Fix", TicketKind::Conversation, "chat:1");
        let mandate = Mandate {
            id: format!("m-{id}"),
            ticket_id: id.to_string(),
            actor: "user:1".to_string(),
            source: "test".to_string(),
            basis_trigger_id: None,
            scope: "chat:1".to_string(),
            strength: MandateStrength::Explicit,
            policy_version: "1".to_string(),
            created_at: 1,
            expires_at: None,
        };
        let target = TicketTargetDraft {
            id: format!("tt-{id}"),
            conversation_id: "c1".to_string(),
            platform_thread_id: None,
        };
        let mut draft = draft;
        draft.initial_thread_id = Some("th1".to_string());
        db.save_ticket(&TicketService::create(draft, mandate, target, 1).unwrap())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn input_round_trips_and_delivery_is_idempotent() {
        let db = database().await;
        ticket(&db, "t1").await;
        let mut input = TicketInput::trigger("i1", "t1", "tr1", "f1", "hello", 10).unwrap();
        db.save_ticket_input(&input).await.unwrap();
        input.deliver_to("a1", 20);
        db.save_ticket_input(&input).await.unwrap();
        assert!(
            !db.mark_ticket_input_delivered("i1", "a2", 30)
                .await
                .unwrap()
        );
        let loaded = db.load_ticket_input("i1").await.unwrap().unwrap();
        assert_eq!(loaded.delivered_to.as_deref(), Some("a1"));
        assert_eq!(loaded.delivered_at, Some(20));
        assert!(db.undelivered_inputs("t1").await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn undelivered_inputs_are_ordered() {
        let db = database().await;
        ticket(&db, "t1").await;
        let first = TicketInput::trigger("i1", "t1", "tr1", "f1", "first", 10).unwrap();
        let second = TicketInput::trigger("i2", "t1", "tr2", "f1", "second", 20).unwrap();
        db.save_ticket_input(&second).await.unwrap();
        db.save_ticket_input(&first).await.unwrap();
        let inputs = db.undelivered_inputs("t1").await.unwrap();
        let ids: Vec<&str> = inputs.iter().map(|input| input.id.as_str()).collect();
        assert_eq!(ids, vec!["i1", "i2"]);
    }

    #[tokio::test]
    async fn trigger_input_without_fanout_is_rejected() {
        let db = database().await;
        ticket(&db, "t1").await;
        let mut input = TicketInput::trigger("i1", "t1", "tr1", "f1", "hello", 10).unwrap();
        input.fanout_id = None;
        let error = db.save_ticket_input(&input).await.unwrap_err();
        assert_eq!(error.to_string(), "trigger input i1 must name a fanout");
    }
}
