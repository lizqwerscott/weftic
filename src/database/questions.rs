//! Persistence for Questions: open conversation contracts that wait for a
//! person's answer.
//!
//! A Question is neither a Report (work state) nor a TicketInput (input
//! material). `answer_question` inserts the inbound `TicketInput(answer)` and
//! closes the Question in one transaction.

use anyhow::{Result, bail};
use rusqlite::{Connection, OptionalExtension, params};

use crate::database::Database;
use crate::database::ticket_inputs::{save_input, validate_input};
use crate::ticket::{Question, QuestionSource, QuestionStatus, TicketInput, TicketInputKind};

const CREATE_QUESTIONS: &str = include_str!("questions.sql");

impl Database {
    pub(crate) async fn init_question_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(CREATE_QUESTIONS)?;
            if !column_exists(conn, "questions", "event_ids")? {
                migrate_questions(conn)?;
            }
            Ok(())
        })
        .await
    }

    pub async fn save_question(&self, question: &Question) -> Result<()> {
        let question = question.clone();
        self.write(move |conn| save_question(conn, &question)).await
    }

    pub async fn load_question(&self, id: &str) -> Result<Option<Question>> {
        let id = id.to_string();
        self.read(move |conn| load_question(conn, &id)).await
    }

    pub async fn open_question_for_report(&self, report_id: &str) -> Result<Option<Question>> {
        let report_id = report_id.to_string();
        self.read(move |conn| open_question_for_report(conn, &report_id))
            .await
    }

    pub async fn open_questions_for_scope(
        &self,
        scope: &str,
        limit: usize,
    ) -> Result<Vec<Question>> {
        let scope = scope.to_string();
        self.read(move |conn| open_questions_for_scope(conn, &scope, limit))
            .await
    }

    /// Recently answered questions let the Router see the person's answer
    /// after a clarification; the answer trigger itself is gone with the
    /// decision that consumed it.
    pub async fn recent_answered_questions_for_scope(
        &self,
        scope: &str,
        limit: usize,
    ) -> Result<Vec<Question>> {
        let scope = scope.to_string();
        self.read(move |conn| recent_answered_questions_for_scope(conn, &scope, limit))
            .await
    }

    /// Close a Router clarification without a TicketInput. The original
    /// events are re-enqueued separately by the caller.
    pub async fn answer_router_question(&self, question: &Question) -> Result<()> {
        let question = question.clone();
        self.write(move |conn| {
            if question.status != QuestionStatus::Answered {
                bail!("question {} is not answered", question.id);
            }
            if question.source != QuestionSource::Router {
                bail!("question {} is not a router question", question.id);
            }
            if question.answer_input_id.is_some() {
                bail!(
                    "router question {} cannot name an answer input",
                    question.id
                );
            }
            let changed = conn.execute(
                "UPDATE questions
                    SET status = 'answered',
                        answer_trigger_id = ?1,
                        answer_text = ?2,
                        answered_at = ?3
                  WHERE id = ?4 AND status = 'open'",
                params![
                    question.answer_trigger_id,
                    question.answer_text,
                    question.answered_at,
                    question.id,
                ],
            )?;
            if changed == 0 {
                bail!("question {} is not open", question.id);
            }
            Ok(())
        })
        .await
    }

    /// Expire every open question whose deadline has passed. Expired questions
    /// stay in the table for audit and cannot be answered.
    pub async fn expire_questions(&self, now: i64) -> Result<usize> {
        self.write(move |conn| {
            let changed = conn.execute(
                "UPDATE questions SET status = 'expired'
                  WHERE status = 'open' AND expires_at IS NOT NULL AND expires_at <= ?1",
                params![now],
            )?;
            Ok(changed)
        })
        .await
    }

    /// Record which outbound message carries the question.
    pub async fn mark_question_asked(&self, id: &str, message_ref: &str) -> Result<bool> {
        let id = id.to_string();
        let message_ref = message_ref.to_string();
        self.write(move |conn| {
            let changed = conn.execute(
                "UPDATE questions SET asked_message_ref = ?1
                  WHERE id = ?2 AND status = 'open'",
                params![message_ref, id],
            )?;
            Ok(changed > 0)
        })
        .await
    }

    /// Close `question` and persist the inbound answer in one transaction.
    /// The caller must have built `input` with `TicketInput::answer` and
    /// already marked the question answered.
    pub async fn answer_question(&self, question: &Question, input: &TicketInput) -> Result<()> {
        let question = question.clone();
        let input = input.clone();
        self.write(move |conn| {
            let tx = conn.transaction()?;
            validate_input(&input)?;
            if input.kind != TicketInputKind::Answer {
                bail!("input {} is not an answer", input.id);
            }
            if input.question_id.as_deref() != Some(question.id.as_str()) {
                bail!(
                    "answer input {} does not name question {}",
                    input.id,
                    question.id
                );
            }
            if question.status != QuestionStatus::Answered {
                bail!("question {} is not answered", question.id);
            }
            if question.answer_input_id.as_deref() != Some(input.id.as_str()) {
                bail!("question {} does not name answer {}", question.id, input.id);
            }
            let changed = tx.execute(
                "UPDATE questions
                    SET status = 'answered',
                        answer_trigger_id = ?1,
                        answer_input_id = ?2,
                        answered_at = ?3
                  WHERE id = ?4 AND status = 'open'",
                params![
                    question.answer_trigger_id,
                    question.answer_input_id,
                    question.answered_at,
                    question.id,
                ],
            )?;
            if changed == 0 {
                bail!("question {} is not open", question.id);
            }
            save_input(&tx, &input)?;
            tx.commit()?;
            Ok(())
        })
        .await
    }
}

fn column_exists(conn: &Connection, table: &str, column: &str) -> Result<bool> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let exists = stmt
        .query_map([], |row| row.get::<_, String>(1))?
        .collect::<rusqlite::Result<Vec<_>>>()?
        .iter()
        .any(|name| name == column);
    Ok(exists)
}

/// SQLite cannot relax the old "answered needs answer_input_id" CHECK in
/// place. Rebuild once, preserving every row; old unanswered rows get an empty
/// event list.
fn migrate_questions(conn: &mut rusqlite::Connection) -> Result<()> {
    let tx = conn.transaction()?;
    tx.execute_batch(
        "DROP INDEX IF EXISTS questions_scope_status;
         DROP INDEX IF EXISTS questions_report_once;
         DROP INDEX IF EXISTS questions_answer_input_once;
         DROP INDEX IF EXISTS questions_asked_ref;
         ALTER TABLE questions RENAME TO questions_old;",
    )?;
    tx.execute_batch(CREATE_QUESTIONS)?;
    tx.execute(
        "INSERT INTO questions
             (id, scope, conversation_id, thread_id, ticket_id, assignment_id, report_id,
              source, text, status, asked_message_ref, answer_trigger_id, answer_input_id,
              event_ids, answer_text, created_at, answered_at, expires_at)
         SELECT id, scope, conversation_id, thread_id, ticket_id, assignment_id, report_id,
                source, text, status, asked_message_ref, answer_trigger_id, answer_input_id,
                '[]', NULL, created_at, answered_at, expires_at
           FROM questions_old",
        [],
    )?;
    tx.execute_batch("DROP TABLE questions_old;")?;
    tx.commit()?;
    Ok(())
}

pub(crate) fn save_question(conn: &Connection, question: &Question) -> Result<()> {
    let event_ids = serde_json::to_string(&question.event_ids)?;
    conn.execute(
        "INSERT INTO questions
             (id, scope, conversation_id, thread_id, ticket_id, assignment_id, report_id,
              source, text, status, asked_message_ref, answer_trigger_id, answer_input_id,
              event_ids, answer_text, created_at, answered_at, expires_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)
         ON CONFLICT(id) DO NOTHING",
        params![
            question.id,
            question.scope,
            question.conversation_id,
            question.thread_id,
            question.ticket_id,
            question.assignment_id,
            question.report_id,
            question.source.as_str(),
            question.text,
            question.status.as_str(),
            question.asked_message_ref,
            question.answer_trigger_id,
            question.answer_input_id,
            event_ids,
            question.answer_text,
            question.created_at,
            question.answered_at,
            question.expires_at,
        ],
    )?;
    Ok(())
}

fn load_question(conn: &Connection, id: &str) -> Result<Option<Question>> {
    let row = conn
        .query_row(
            "SELECT id, scope, conversation_id, thread_id, ticket_id, assignment_id, report_id,
                    source, text, status, asked_message_ref, answer_trigger_id, answer_input_id,
                    event_ids, answer_text, created_at, answered_at, expires_at
               FROM questions WHERE id = ?1",
            [id],
            question_from_row,
        )
        .optional()?;
    row.map(question_from_raw).transpose()
}

fn open_question_for_report(conn: &Connection, report_id: &str) -> Result<Option<Question>> {
    let row = conn
        .query_row(
            "SELECT id, scope, conversation_id, thread_id, ticket_id, assignment_id, report_id,
                    source, text, status, asked_message_ref, answer_trigger_id, answer_input_id,
                    event_ids, answer_text, created_at, answered_at, expires_at
               FROM questions WHERE report_id = ?1 AND status = 'open'",
            [report_id],
            question_from_row,
        )
        .optional()?;
    row.map(question_from_raw).transpose()
}

fn open_questions_for_scope(conn: &Connection, scope: &str, limit: usize) -> Result<Vec<Question>> {
    let mut stmt = conn.prepare(
        "SELECT id, scope, conversation_id, thread_id, ticket_id, assignment_id, report_id,
                source, text, status, asked_message_ref, answer_trigger_id, answer_input_id,
                event_ids, answer_text, created_at, answered_at, expires_at
           FROM questions
          WHERE scope = ?1 AND status = 'open'
          ORDER BY created_at, id LIMIT ?2",
    )?;
    let rows = stmt.query_map(params![scope, limit as i64], question_from_row)?;
    let mut questions = Vec::new();
    for row in rows {
        questions.push(question_from_raw(row?)?);
    }
    Ok(questions)
}

fn recent_answered_questions_for_scope(
    conn: &Connection,
    scope: &str,
    limit: usize,
) -> Result<Vec<Question>> {
    let mut stmt = conn.prepare(
        "SELECT id, scope, conversation_id, thread_id, ticket_id, assignment_id, report_id,
                source, text, status, asked_message_ref, answer_trigger_id, answer_input_id,
                event_ids, answer_text, created_at, answered_at, expires_at
           FROM questions
          WHERE scope = ?1 AND status = 'answered'
          ORDER BY answered_at DESC, id LIMIT ?2",
    )?;
    let rows = stmt.query_map(params![scope, limit as i64], question_from_row)?;
    let mut questions = Vec::new();
    for row in rows {
        questions.push(question_from_raw(row?)?);
    }
    Ok(questions)
}

type QuestionRow = (
    String,
    String,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    String,
    String,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    String,
    Option<String>,
    i64,
    Option<i64>,
    Option<i64>,
);

fn question_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<QuestionRow> {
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
        row.get(12)?,
        row.get(13)?,
        row.get(14)?,
        row.get(15)?,
        row.get(16)?,
        row.get(17)?,
    ))
}

fn question_from_raw(row: QuestionRow) -> Result<Question> {
    let (
        id,
        scope,
        conversation_id,
        thread_id,
        ticket_id,
        assignment_id,
        report_id,
        source,
        text,
        status,
        asked_message_ref,
        answer_trigger_id,
        answer_input_id,
        event_ids,
        answer_text,
        created_at,
        answered_at,
        expires_at,
    ) = row;
    Ok(Question {
        id,
        scope,
        conversation_id,
        thread_id,
        ticket_id,
        assignment_id,
        report_id,
        source: QuestionSource::parse(&source)?,
        text,
        status: QuestionStatus::parse(&status)?,
        asked_message_ref,
        answer_trigger_id,
        answer_input_id,
        event_ids: serde_json::from_str(&event_ids)?,
        answer_text,
        created_at,
        answered_at,
        expires_at,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn database() -> Database {
        Database::in_memory().await.unwrap()
    }

    fn question() -> Question {
        Question::worker(
            "q:r1",
            "chat:1",
            "c1",
            None,
            "t1",
            "a1",
            "r1",
            "which file?",
            10,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn a_question_round_trips_and_can_be_marked_asked() {
        let db = database().await;
        db.save_question(&question()).await.unwrap();
        let loaded = db.load_question("q:r1").await.unwrap().unwrap();
        assert_eq!(loaded.text, "which file?");
        assert!(db.mark_question_asked("q:r1", "ref-1").await.unwrap());
        let loaded = db.load_question("q:r1").await.unwrap().unwrap();
        assert_eq!(loaded.asked_message_ref.as_deref(), Some("ref-1"));
    }

    #[tokio::test]
    async fn an_open_question_expires_at_its_deadline() {
        let db = database().await;
        let question = question();
        let deadline = question.expires_at.expect("questions have a deadline");
        db.save_question(&question).await.unwrap();
        assert_eq!(db.expire_questions(deadline - 1).await.unwrap(), 0);
        assert_eq!(db.expire_questions(deadline).await.unwrap(), 1);
        let loaded = db.load_question("q:r1").await.unwrap().unwrap();
        assert_eq!(loaded.status, QuestionStatus::Expired);
        assert!(
            db.open_questions_for_scope("chat:1", 10)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn only_open_questions_are_listed() {
        let db = database().await;
        let mut answered = question();
        answered.answer("trig:2", "answer:q:r1", 20).unwrap();
        db.save_question(&answered).await.unwrap();
        let open = db.open_questions_for_scope("chat:1", 10).await.unwrap();
        assert!(open.is_empty());
    }
}
