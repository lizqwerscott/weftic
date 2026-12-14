//! Persistence for Conversations, Threads, Triggers and message refs.
//!
//! The legacy delivery-target table is called `legacy_threads`; these tables
//! implement the new model and can be reset freely while the Router cutover
//! is in progress.

use anyhow::{Context, Result};
use rusqlite::{OptionalExtension, params};
use serde_json::Value;
use std::collections::HashMap;

use crate::database::Database;
use crate::database::memory::{fts_query, spaced};
use crate::ticket::{
    ContextRole, Conversation, ConversationKind, HotThread, LedgerHuman, LedgerOutbound,
    MessageDirection, MessageRef, PARTICIPATION_WINDOW_MS, Thread, ThreadKind, ThreadMemory,
    ThreadMemoryStatus, ThreadMessage, ThreadParticipation, ThreadSearchHit, Trigger, TriggerKind,
    thread_participation,
};

pub(crate) fn load_conversation(
    conn: &rusqlite::Connection,
    id: &str,
) -> Result<Option<Conversation>> {
    let raw = conn
        .query_row(
            "SELECT id, source, account, external_id, kind, scope, created_at, meta
               FROM conversations WHERE id = ?1",
            params![id],
            RawConversation::read,
        )
        .optional()?;
    raw.map(conversation_from_raw).transpose()
}

pub(crate) fn save_thread(conn: &rusqlite::Connection, thread: &Thread) -> Result<()> {
    let meta = serde_json::to_string(&thread.meta).context("serializing thread meta")?;
    conn.execute(
        "INSERT INTO threads
             (id, conversation_id, source, kind, root_trigger_id, external_id, title,
              created_at, last_at, meta)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
         ON CONFLICT(id) DO UPDATE SET
             source = excluded.source,
             title = excluded.title,
             last_at = excluded.last_at,
             meta = excluded.meta",
        params![
            thread.id,
            thread.conversation_id,
            thread.source,
            thread.kind.as_str(),
            thread.root_trigger_id,
            thread.external_id,
            thread.title,
            thread.created_at,
            thread.last_at,
            meta,
        ],
    )?;
    Ok(())
}

pub(crate) fn load_thread(conn: &rusqlite::Connection, id: &str) -> Result<Option<Thread>> {
    let raw = conn
        .query_row(
            "SELECT id, conversation_id, source, kind, root_trigger_id, external_id,
                    title, created_at, last_at, meta
               FROM threads WHERE id = ?1",
            params![id],
            RawThread::read,
        )
        .optional()?;
    raw.map(thread_from_raw).transpose()
}

pub(crate) fn load_trigger(conn: &rusqlite::Connection, id: &str) -> Result<Option<Trigger>> {
    let raw = conn
        .query_row(
            "SELECT id, conversation_id, scope, thread_id, source, kind, actor_id,
                    human, addressed, reply_to, quote_of, source_thread_id, at, text, meta
               FROM triggers WHERE id = ?1",
            params![id],
            RawTrigger::read,
        )
        .optional()?;
    raw.map(trigger_from_raw).transpose()
}

pub(crate) fn set_trigger_thread(
    conn: &rusqlite::Connection,
    id: &str,
    thread_id: &str,
) -> Result<bool> {
    let changed = conn.execute(
        "UPDATE triggers SET thread_id = ?2
          WHERE id = ?1 AND (thread_id IS NULL OR thread_id = ?2)",
        params![id, thread_id],
    )?;
    Ok(changed > 0)
}

/// Point the inbound message ref at the Thread the Router resolved it into.
/// The ref row is written with the Trigger, so this is the same transaction as
/// the rest of the Ticket graph rather than a second best-effort write.
pub(crate) fn set_message_ref_thread(
    conn: &rusqlite::Connection,
    conversation_id: &str,
    external_message_id: &str,
    thread_id: &str,
) -> Result<bool> {
    let changed = conn.execute(
        "UPDATE message_refs SET thread_id = ?3
          WHERE conversation_id = ?1 AND external_message_id = ?2",
        params![conversation_id, external_message_id, thread_id],
    )?;
    Ok(changed > 0)
}

impl Database {
    pub(crate) async fn init_ticket_thread_schema(&self) -> Result<()> {
        self.write(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS conversations (
                     id          TEXT PRIMARY KEY,
                     source      TEXT NOT NULL,
                     account     TEXT NOT NULL,
                     external_id TEXT NOT NULL,
                     kind        TEXT NOT NULL CHECK(kind IN ('dm', 'group', 'pr', 'email')),
                     scope       TEXT NOT NULL,
                     created_at  INTEGER NOT NULL,
                     meta        TEXT NOT NULL DEFAULT '{}',
                     UNIQUE(source, account, external_id)
                 );
                 CREATE INDEX IF NOT EXISTS conversations_scope ON conversations(scope);

                 CREATE TABLE IF NOT EXISTS threads (
                     id              TEXT PRIMARY KEY,
                     conversation_id TEXT NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
                     source          TEXT NOT NULL,
                     kind            TEXT NOT NULL CHECK(kind IN ('reply_chain', 'source_thread')),
                     root_trigger_id TEXT,
                     external_id     TEXT,
                     title           TEXT,
                     created_at      INTEGER NOT NULL,
                     last_at         INTEGER NOT NULL,
                     meta            TEXT NOT NULL DEFAULT '{}',
                     CHECK (
                         (kind = 'reply_chain' AND root_trigger_id IS NOT NULL AND external_id IS NULL) OR
                         (kind = 'source_thread' AND external_id IS NOT NULL)
                     )
                 );
                 CREATE UNIQUE INDEX IF NOT EXISTS threads_root_trigger
                     ON threads(root_trigger_id) WHERE root_trigger_id IS NOT NULL;
                 CREATE UNIQUE INDEX IF NOT EXISTS threads_source_external
                     ON threads(conversation_id, source, external_id) WHERE external_id IS NOT NULL;
                 CREATE INDEX IF NOT EXISTS threads_conversation_last
                     ON threads(conversation_id, last_at DESC);

                 CREATE TABLE IF NOT EXISTS triggers (
                     id               TEXT PRIMARY KEY,
                     conversation_id  TEXT NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
                     scope            TEXT NOT NULL,
                     thread_id        TEXT REFERENCES threads(id) ON DELETE SET NULL,
                     source           TEXT NOT NULL,
                     kind             TEXT NOT NULL DEFAULT 'observe'
                                      CHECK(kind IN ('notify', 'work', 'observe')),
                     actor_id         TEXT,
                     human            INTEGER NOT NULL CHECK(human IN (0, 1)),
                     addressed        INTEGER NOT NULL DEFAULT 0 CHECK(addressed IN (0, 1)),
                     reply_to         TEXT,
                     quote_of         TEXT,
                     source_thread_id TEXT,
                     at               INTEGER NOT NULL,
                     text             TEXT,
                     meta             TEXT NOT NULL DEFAULT '{}'
                 );
                 CREATE INDEX IF NOT EXISTS triggers_thread_at ON triggers(thread_id, at);
                 CREATE INDEX IF NOT EXISTS triggers_conversation_at ON triggers(conversation_id, at);
                 CREATE INDEX IF NOT EXISTS triggers_unresolved
                     ON triggers(conversation_id, at) WHERE thread_id IS NULL;
                 CREATE INDEX IF NOT EXISTS triggers_scope_at ON triggers(scope, at);

                 CREATE TABLE IF NOT EXISTS message_refs (
                     conversation_id     TEXT NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
                     external_message_id TEXT NOT NULL,
                     thread_id           TEXT REFERENCES threads(id) ON DELETE SET NULL,
                     ticket_id           TEXT REFERENCES tickets(id) ON DELETE SET NULL,
                     trigger_id          TEXT,
                     direction           TEXT NOT NULL CHECK(direction IN ('inbound', 'outbound')),
                     at                  INTEGER NOT NULL,
                     PRIMARY KEY(conversation_id, external_message_id)
                 );
                 CREATE INDEX IF NOT EXISTS message_refs_thread ON message_refs(thread_id, at);

                 CREATE TABLE IF NOT EXISTS thread_outbound (
                     id              INTEGER PRIMARY KEY AUTOINCREMENT,
                     thread_id       TEXT NOT NULL REFERENCES threads(id) ON DELETE CASCADE,
                     conversation_id TEXT NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
                     kind            TEXT NOT NULL CHECK(kind IN ('message', 'file')),
                     text            TEXT NOT NULL,
                     at              INTEGER NOT NULL,
                     ref             TEXT
                 );
                 CREATE INDEX IF NOT EXISTS thread_outbound_thread_at
                     ON thread_outbound(thread_id, at);
                 CREATE UNIQUE INDEX IF NOT EXISTS thread_outbound_ref
                     ON thread_outbound(conversation_id, ref) WHERE ref IS NOT NULL;

                 CREATE TABLE IF NOT EXISTS thread_memory (
                     thread_id   TEXT PRIMARY KEY REFERENCES threads(id) ON DELETE CASCADE,
                     summary     TEXT NOT NULL,
                     open_loops  TEXT NOT NULL DEFAULT '[]',
                     keywords    TEXT NOT NULL DEFAULT '[]',
                     source_at   INTEGER NOT NULL,
                     source_ref  TEXT,
                     summary_at  INTEGER NOT NULL,
                     status      TEXT NOT NULL CHECK(status IN ('ok', 'failed')),
                     dirty       INTEGER NOT NULL DEFAULT 0 CHECK(dirty IN (0, 1))
                 );
                 CREATE VIRTUAL TABLE IF NOT EXISTS thread_memory_fts
                     USING fts5(thread_id UNINDEXED, body, tokenize = 'unicode61');

                 -- Raw message search is the discovery path for a cold Thread
                 -- that has no summary yet. It is a derived index, not a
                 -- second copy of the conversation.
                 CREATE TABLE IF NOT EXISTS thread_message_search (
                     message_id TEXT PRIMARY KEY,
                     thread_id  TEXT NOT NULL,
                     body       TEXT NOT NULL
                 );
                 CREATE INDEX IF NOT EXISTS thread_message_search_thread
                     ON thread_message_search(thread_id);
                 CREATE VIRTUAL TABLE IF NOT EXISTS thread_messages_fts
                     USING fts5(
                         body,
                         content = 'thread_message_search',
                         content_rowid = 'rowid',
                         tokenize = 'unicode61'
                     );
                 CREATE TRIGGER IF NOT EXISTS thread_message_search_ai
                     AFTER INSERT ON thread_message_search BEGIN
                     INSERT INTO thread_messages_fts(rowid, body)
                     VALUES (new.rowid, new.body);
                 END;
                 CREATE TRIGGER IF NOT EXISTS thread_message_search_ad
                     AFTER DELETE ON thread_message_search BEGIN
                     INSERT INTO thread_messages_fts(thread_messages_fts, rowid, body)
                     VALUES ('delete', old.rowid, old.body);
                 END;
                 CREATE TRIGGER IF NOT EXISTS thread_message_search_au
                     AFTER UPDATE ON thread_message_search BEGIN
                     INSERT INTO thread_messages_fts(thread_messages_fts, rowid, body)
                     VALUES ('delete', old.rowid, old.body);
                     INSERT INTO thread_messages_fts(rowid, body)
                     VALUES (new.rowid, new.body);
                 END;

                 CREATE TRIGGER IF NOT EXISTS triggers_thread_search_ai
                     AFTER INSERT ON triggers BEGIN
                     DELETE FROM thread_message_search WHERE message_id = NEW.id;
                     INSERT INTO thread_message_search(message_id, thread_id, body)
                     SELECT NEW.id, NEW.thread_id, NEW.text
                     WHERE NEW.thread_id IS NOT NULL
                       AND NEW.text IS NOT NULL
                       AND trim(NEW.text) <> '';
                 END;
                 CREATE TRIGGER IF NOT EXISTS triggers_thread_search_au
                     AFTER UPDATE OF thread_id, text ON triggers BEGIN
                     DELETE FROM thread_message_search WHERE message_id = NEW.id;
                     INSERT INTO thread_message_search(message_id, thread_id, body)
                     SELECT NEW.id, NEW.thread_id, NEW.text
                     WHERE NEW.thread_id IS NOT NULL
                       AND NEW.text IS NOT NULL
                       AND trim(NEW.text) <> '';
                 END;
                 CREATE TRIGGER IF NOT EXISTS triggers_thread_search_ad
                     AFTER DELETE ON triggers BEGIN
                     DELETE FROM thread_message_search WHERE message_id = OLD.id;
                 END;

                 CREATE TRIGGER IF NOT EXISTS thread_outbound_search_ai
                     AFTER INSERT ON thread_outbound BEGIN
                     INSERT OR REPLACE INTO thread_message_search(message_id, thread_id, body)
                     VALUES ('out:' || NEW.id, NEW.thread_id, NEW.text);
                 END;
                 CREATE TRIGGER IF NOT EXISTS thread_outbound_search_au
                     AFTER UPDATE OF thread_id, text ON thread_outbound BEGIN
                     DELETE FROM thread_message_search WHERE message_id = 'out:' || OLD.id;
                     INSERT OR REPLACE INTO thread_message_search(message_id, thread_id, body)
                     VALUES ('out:' || NEW.id, NEW.thread_id, NEW.text);
                 END;
                 CREATE TRIGGER IF NOT EXISTS thread_outbound_search_ad
                     AFTER DELETE ON thread_outbound BEGIN
                     DELETE FROM thread_message_search WHERE message_id = 'out:' || OLD.id;
                 END;

                 CREATE TABLE IF NOT EXISTS thread_memory_jobs (
                     thread_id    TEXT PRIMARY KEY REFERENCES threads(id) ON DELETE CASCADE,
                     requested_at INTEGER NOT NULL,
                     reason       TEXT NOT NULL DEFAULT 'read'
                 );
                 CREATE INDEX IF NOT EXISTS thread_memory_jobs_requested
                     ON thread_memory_jobs(requested_at);"
            )?;
            let has_trigger_id: i64 = conn.query_row(
                "SELECT COUNT(*) FROM pragma_table_info('message_refs') WHERE name = 'trigger_id'",
                [],
                |row| row.get(0),
            )?;
            if has_trigger_id == 0 {
                conn.execute("ALTER TABLE message_refs ADD COLUMN trigger_id TEXT", [])?;
            }
            // Existing databases predate the raw message index. Backfill once;
            // the triggers above keep it current afterwards.
            let indexed: i64 = conn.query_row(
                "SELECT COUNT(*) FROM thread_message_search",
                [],
                |row| row.get(0),
            )?;
            if indexed == 0 {
                conn.execute(
                    "INSERT OR IGNORE INTO thread_message_search(message_id, thread_id, body)
                     SELECT id, thread_id, text FROM triggers
                      WHERE thread_id IS NOT NULL
                        AND text IS NOT NULL
                        AND trim(text) <> ''",
                    [],
                )?;
                conn.execute(
                    "INSERT OR IGNORE INTO thread_message_search(message_id, thread_id, body)
                     SELECT 'out:' || id, thread_id, text FROM thread_outbound",
                    [],
                )?;
            }
            Ok(())
        })
        .await
    }

    /// Insert or update a Conversation. Its scope is fixed after the first write.
    pub async fn save_conversation(&self, conversation: &Conversation) -> Result<()> {
        let conversation = conversation.clone();
        self.write(move |conn| save_conversation_row(conn, &conversation))
            .await
    }

    /// Write a Conversation, Trigger and (optional) message ref atomically.
    ///
    /// Ingest appends the event first, so a partial write here would leave a
    /// durable event with no Trigger; one transaction makes the audit row and
    /// the model row appear together or not at all.
    pub async fn save_ingested(
        &self,
        conversation: &Conversation,
        trigger: &Trigger,
        reference: Option<&MessageRef>,
    ) -> Result<()> {
        let conversation = conversation.clone();
        let trigger = trigger.clone();
        let reference = reference.cloned();
        self.write(move |conn| {
            let tx = conn.transaction()?;
            save_conversation_row(&tx, &conversation)?;
            save_trigger_row(&tx, &trigger)?;
            if let Some(reference) = &reference {
                save_message_ref_row(&tx, reference)?;
            }
            tx.commit()?;
            Ok(())
        })
        .await
    }

    /// Write a Conversation, Trigger and every message ref in one transaction.
    /// A burst owns several platform messages but produces one Trigger.
    pub async fn save_ingested_with_refs(
        &self,
        conversation: &Conversation,
        trigger: &Trigger,
        references: &[MessageRef],
    ) -> Result<()> {
        let conversation = conversation.clone();
        let trigger = trigger.clone();
        let references = references.to_vec();
        self.write(move |conn| {
            let tx = conn.transaction()?;
            save_conversation_row(&tx, &conversation)?;
            save_trigger_row(&tx, &trigger)?;
            for reference in &references {
                save_message_ref_row(&tx, reference)?;
            }
            tx.commit()?;
            Ok(())
        })
        .await
    }

    pub async fn load_conversation(&self, id: &str) -> Result<Option<Conversation>> {
        let id = id.to_string();
        self.read(move |conn| load_conversation(conn, &id)).await
    }

    pub async fn conversations_for_scope(&self, scope: &str) -> Result<Vec<Conversation>> {
        let scope = scope.to_string();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT id, source, account, external_id, kind, scope, created_at, meta
                   FROM conversations WHERE scope = ?1 ORDER BY id",
            )?;
            let rows = stmt.query_map([scope], RawConversation::read)?;
            let mut conversations = Vec::new();
            for row in rows {
                conversations.push(conversation_from_raw(row?)?);
            }
            Ok(conversations)
        })
        .await
    }

    pub async fn find_conversation(
        &self,
        source: &str,
        account: &str,
        external_id: &str,
    ) -> Result<Option<Conversation>> {
        let source = source.to_string();
        let account = account.to_string();
        let external_id = external_id.to_string();
        self.read(move |conn| {
            let raw = conn
                .query_row(
                    "SELECT id, source, account, external_id, kind, scope, created_at, meta
                       FROM conversations
                      WHERE source = ?1 AND account = ?2 AND external_id = ?3",
                    params![source, account, external_id],
                    RawConversation::read,
                )
                .optional()?;
            raw.map(conversation_from_raw).transpose()
        })
        .await
    }

    /// Insert a Thread or update its mutable fields. Its identity is immutable.
    pub async fn save_thread(&self, thread: &Thread) -> Result<()> {
        let thread = thread.clone();
        self.write(move |conn| save_thread(conn, &thread)).await
    }

    /// Threads in one conversation that no Ticket watches as a member. These
    /// are lines of chatter the Router assigned earlier; it can read one with
    /// `read_thread` or put a new request on it. Activity is derived from the
    /// Triggers on the line, not from `threads.last_at`, which only moves when
    /// a Thread is created or touched, and a media-only body is not offered as
    /// the topic.
    pub async fn ambient_threads(
        &self,
        conversation_id: &str,
        since: i64,
        limit: usize,
    ) -> Result<Vec<crate::ticket::AmbientThread>> {
        let conversation_id = conversation_id.to_string();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT t.id, t.conversation_id,
                        (SELECT MAX(tr.at) FROM triggers tr WHERE tr.thread_id = t.id),
                        (SELECT COUNT(*) FROM triggers tr WHERE tr.thread_id = t.id),
                        (SELECT tr.text FROM triggers tr
                          WHERE tr.thread_id = t.id AND tr.text IS NOT NULL
                            AND trim(tr.text) <> ''
                            AND ltrim(tr.text, char(10) || char(13) || char(9) || ' ')
                                NOT LIKE '[media:%'
                          ORDER BY tr.at DESC LIMIT 1)
                   FROM threads t
                  WHERE t.conversation_id = ?1
                    AND EXISTS (SELECT 1 FROM triggers tr
                                 WHERE tr.thread_id = t.id AND tr.at >= ?2)
                    AND NOT EXISTS (SELECT 1 FROM subscriptions s
                                     WHERE s.thread_id = t.id AND s.mode = 'member')
                  ORDER BY (SELECT MAX(tr.at) FROM triggers tr WHERE tr.thread_id = t.id) DESC
                  LIMIT ?3",
            )?;
            let rows = stmt.query_map(params![conversation_id, since, limit as i64], |row| {
                Ok(crate::ticket::AmbientThread {
                    id: row.get(0)?,
                    conversation_id: row.get(1)?,
                    last_at: row.get(2)?,
                    messages: row.get(3)?,
                    last_text: row.get(4)?,
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// Every Thread in one scope, watched or not, ordered by how recently it
    /// carried a message. Used by the Router's id listing: a watched line names
    /// the Ticket that reads it, so the model can tell a Ticket line from
    /// chatter it may attach to.
    pub async fn threads_for_scope(
        &self,
        scope: &str,
        limit: usize,
        now: i64,
    ) -> Result<Vec<crate::ticket::ScopeThread>> {
        let scope = scope.to_string();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT t.id, t.conversation_id,
                        (SELECT COUNT(*) FROM triggers tr WHERE tr.thread_id = t.id),
                        (SELECT MAX(tr.at) FROM triggers tr WHERE tr.thread_id = t.id),
                        (SELECT tr.text FROM triggers tr
                          WHERE tr.thread_id = t.id AND tr.text IS NOT NULL
                            AND trim(tr.text) <> ''
                            AND ltrim(tr.text, char(10) || char(13) || char(9) || ' ')
                                NOT LIKE '[media:%'
                          ORDER BY tr.at DESC LIMIT 1),
                        (SELECT s.ticket_id FROM subscriptions s
                          WHERE s.thread_id = t.id AND s.mode = 'member'
                          ORDER BY s.ticket_id LIMIT 1)
                   FROM threads t
                   JOIN conversations c ON c.id = t.conversation_id
                  WHERE c.scope = ?1
                  ORDER BY 4 DESC
                  LIMIT ?2",
            )?;
            let mut threads = stmt
                .query_map(params![scope, limit as i64], |row| {
                    Ok(crate::ticket::ScopeThread {
                        id: row.get(0)?,
                        conversation_id: row.get(1)?,
                        messages: row.get(2)?,
                        last_at: row.get(3)?,
                        last_text: row.get(4)?,
                        ticket_id: row.get(5)?,
                        participation: ThreadParticipation::default(),
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let ids = threads
                .iter()
                .map(|thread| thread.id.clone())
                .collect::<Vec<_>>();
            let mut participation = load_participations(conn, &ids, now)?;
            for thread in &mut threads {
                thread.participation = participation.remove(&thread.id).unwrap_or_default();
            }
            Ok(threads)
        })
        .await
    }

    /// One Thread's participation over the last day, for a Router that opened
    /// it by id instead of seeing it in the bounded [threads] list.
    pub async fn participation_of_thread(
        &self,
        thread_id: &str,
        now: i64,
    ) -> Result<ThreadParticipation> {
        let thread_id = thread_id.to_string();
        self.read(move |conn| load_thread_participation(conn, &thread_id, now))
            .await
    }

    pub async fn load_thread(&self, id: &str) -> Result<Option<Thread>> {
        let id = id.to_string();
        self.read(move |conn| load_thread(conn, &id)).await
    }

    pub async fn thread_by_root_trigger(&self, root_trigger_id: &str) -> Result<Option<Thread>> {
        let root_trigger_id = root_trigger_id.to_string();
        self.read(move |conn| {
            let raw = conn
                .query_row(
                    "SELECT id, conversation_id, source, kind, root_trigger_id, external_id,
                            title, created_at, last_at, meta
                       FROM threads WHERE root_trigger_id = ?1",
                    params![root_trigger_id],
                    RawThread::read,
                )
                .optional()?;
            raw.map(thread_from_raw).transpose()
        })
        .await
    }

    pub async fn thread_by_source(
        &self,
        conversation_id: &str,
        source: &str,
        external_id: &str,
    ) -> Result<Option<Thread>> {
        let conversation_id = conversation_id.to_string();
        let source = source.to_string();
        let external_id = external_id.to_string();
        self.read(move |conn| {
            let raw = conn
                .query_row(
                    "SELECT id, conversation_id, source, kind, root_trigger_id, external_id,
                            title, created_at, last_at, meta
                       FROM threads
                      WHERE conversation_id = ?1 AND source = ?2 AND external_id = ?3",
                    params![conversation_id, source, external_id],
                    RawThread::read,
                )
                .optional()?;
            raw.map(thread_from_raw).transpose()
        })
        .await
    }

    pub async fn save_trigger(&self, trigger: &Trigger) -> Result<()> {
        let trigger = trigger.clone();
        self.write(move |conn| save_trigger_row(conn, &trigger))
            .await
    }

    pub async fn load_trigger(&self, id: &str) -> Result<Option<Trigger>> {
        let id = id.to_string();
        self.read(move |conn| load_trigger(conn, &id)).await
    }

    /// Resolve an unresolved Trigger. Returns false when the Trigger is unknown.
    /// Point an inbound `message_refs` row at a Thread. Used when the Router
    /// assigns a conversation line to a message nobody has replied to yet.
    pub async fn set_message_ref_thread(
        &self,
        conversation_id: &str,
        external_message_id: &str,
        thread_id: &str,
    ) -> Result<bool> {
        let conversation_id = conversation_id.to_string();
        let external_message_id = external_message_id.to_string();
        let thread_id = thread_id.to_string();
        self.write(move |conn| {
            set_message_ref_thread(conn, &conversation_id, &external_message_id, &thread_id)
        })
        .await
    }

    pub async fn set_trigger_thread(&self, id: &str, thread_id: &str) -> Result<bool> {
        let id = id.to_string();
        let thread_id = thread_id.to_string();
        self.write(move |conn| set_trigger_thread(conn, &id, &thread_id))
            .await
    }

    pub async fn triggers_for_thread(&self, thread_id: &str) -> Result<Vec<Trigger>> {
        let thread_id = thread_id.to_string();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT id, conversation_id, scope, thread_id, source, kind, actor_id,
                        human, addressed, reply_to, quote_of, source_thread_id, at, text, meta
                   FROM triggers WHERE thread_id = ?1 ORDER BY at, id",
            )?;
            let rows = stmt.query_map(params![thread_id], RawTrigger::read)?;
            rows.map(|row| trigger_from_raw(row?)).collect()
        })
        .await
    }

    /// Record an inbound or outbound message and its reply edge.
    pub async fn save_message_ref(&self, reference: &MessageRef) -> Result<()> {
        let reference = reference.clone();
        self.write(move |conn| save_message_ref_row(conn, &reference))
            .await
    }

    /// Record an outbound message ref and, when it belongs to a Thread, the
    /// message itself. Both writes share one transaction: a delivered reply
    /// must not be visible in `message_refs` while missing from the Thread.
    pub async fn save_message_ref_and_thread_outbound(
        &self,
        reference: &MessageRef,
        kind: &str,
        text: &str,
    ) -> Result<()> {
        let reference = reference.clone();
        let kind = kind.to_string();
        let text = text.to_string();
        self.write(move |conn| {
            let tx = conn.transaction()?;
            save_message_ref_row(&tx, &reference)?;
            if let Some(thread_id) = reference.thread_id.as_deref() {
                tx.execute(
                    "INSERT OR IGNORE INTO thread_outbound
                         (thread_id, conversation_id, kind, text, at, ref)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![
                        thread_id,
                        reference.conversation_id,
                        kind,
                        text,
                        reference.at,
                        reference.external_message_id,
                    ],
                )?;
            }
            tx.commit()?;
            Ok(())
        })
        .await
    }

    pub async fn lookup_message_ref(
        &self,
        conversation_id: &str,
        external_message_id: &str,
    ) -> Result<Option<MessageRef>> {
        let conversation_id = conversation_id.to_string();
        let external_message_id = external_message_id.to_string();
        self.read(move |conn| load_message_ref_row(conn, &conversation_id, &external_message_id))
            .await
    }
}

pub(crate) fn load_message_ref_row(
    conn: &rusqlite::Connection,
    conversation_id: &str,
    external_message_id: &str,
) -> Result<Option<MessageRef>> {
    let raw = conn
        .query_row(
            "SELECT conversation_id, external_message_id, thread_id, ticket_id,
                    trigger_id, direction, at
               FROM message_refs
              WHERE conversation_id = ?1 AND external_message_id = ?2",
            params![conversation_id, external_message_id],
            RawMessageRef::read,
        )
        .optional()?;
    raw.map(message_ref_from_raw).transpose()
}

pub(crate) fn save_conversation_row(
    conn: &rusqlite::Connection,
    conversation: &Conversation,
) -> Result<()> {
    let meta =
        serde_json::to_string(&conversation.meta).context("serializing conversation meta")?;
    conn.execute(
        "INSERT INTO conversations
             (id, source, account, external_id, kind, scope, created_at, meta)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
         ON CONFLICT(id) DO UPDATE SET
             source = excluded.source,
             account = excluded.account,
             external_id = excluded.external_id,
             kind = excluded.kind,
             meta = excluded.meta",
        params![
            conversation.id,
            conversation.source,
            conversation.account,
            conversation.external_id,
            conversation.kind.as_str(),
            conversation.scope,
            conversation.created_at,
            meta,
        ],
    )?;
    Ok(())
}

pub(crate) fn save_trigger_row(conn: &rusqlite::Connection, trigger: &Trigger) -> Result<()> {
    let meta = serde_json::to_string(&trigger.meta).context("serializing trigger meta")?;
    conn.execute(
        "INSERT INTO triggers
             (id, conversation_id, scope, thread_id, source, kind, actor_id, human,
              addressed, reply_to, quote_of, source_thread_id, at, text, meta)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)
         ON CONFLICT(id) DO UPDATE SET
             conversation_id = excluded.conversation_id,
             scope = excluded.scope,
             thread_id = excluded.thread_id,
             source = excluded.source,
             kind = excluded.kind,
             actor_id = excluded.actor_id,
             human = excluded.human,
             addressed = excluded.addressed,
             reply_to = excluded.reply_to,
             quote_of = excluded.quote_of,
             source_thread_id = excluded.source_thread_id,
             at = excluded.at,
             text = excluded.text,
             meta = excluded.meta",
        params![
            trigger.id,
            trigger.conversation_id,
            trigger.scope,
            trigger.thread_id,
            trigger.source,
            trigger.kind.as_str(),
            trigger.actor_id,
            i64::from(trigger.human),
            i64::from(trigger.addressed),
            trigger.reply_to,
            trigger.quote_of,
            trigger.source_thread_id,
            trigger.at,
            trigger.text,
            meta,
        ],
    )?;
    Ok(())
}

fn save_message_ref_row(conn: &rusqlite::Connection, reference: &MessageRef) -> Result<()> {
    conn.execute(
        "INSERT INTO message_refs
             (conversation_id, external_message_id, thread_id, ticket_id, trigger_id,
              direction, at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT(conversation_id, external_message_id) DO UPDATE SET
             thread_id = COALESCE(excluded.thread_id, message_refs.thread_id),
             ticket_id = COALESCE(excluded.ticket_id, message_refs.ticket_id),
             trigger_id = COALESCE(excluded.trigger_id, message_refs.trigger_id)",
        params![
            reference.conversation_id,
            reference.external_message_id,
            reference.thread_id,
            reference.ticket_id,
            reference.trigger_id,
            reference.direction.as_str(),
            reference.at,
        ],
    )?;
    Ok(())
}

struct RawConversation {
    id: String,
    source: String,
    account: String,
    external_id: String,
    kind: String,
    scope: String,
    created_at: i64,
    meta: String,
}

impl RawConversation {
    fn read(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            source: row.get(1)?,
            account: row.get(2)?,
            external_id: row.get(3)?,
            kind: row.get(4)?,
            scope: row.get(5)?,
            created_at: row.get(6)?,
            meta: row.get(7)?,
        })
    }
}

fn conversation_from_raw(raw: RawConversation) -> Result<Conversation> {
    Ok(Conversation {
        id: raw.id,
        source: raw.source,
        account: raw.account,
        external_id: raw.external_id,
        kind: ConversationKind::parse(&raw.kind)?,
        scope: raw.scope,
        created_at: raw.created_at,
        meta: parse_meta("conversation", &raw.meta)?,
    })
}

struct RawThread {
    id: String,
    conversation_id: String,
    source: String,
    kind: String,
    root_trigger_id: Option<String>,
    external_id: Option<String>,
    title: Option<String>,
    created_at: i64,
    last_at: i64,
    meta: String,
}

impl RawThread {
    fn read(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            conversation_id: row.get(1)?,
            source: row.get(2)?,
            kind: row.get(3)?,
            root_trigger_id: row.get(4)?,
            external_id: row.get(5)?,
            title: row.get(6)?,
            created_at: row.get(7)?,
            last_at: row.get(8)?,
            meta: row.get(9)?,
        })
    }
}

fn thread_from_raw(raw: RawThread) -> Result<Thread> {
    Ok(Thread {
        id: raw.id,
        conversation_id: raw.conversation_id,
        source: raw.source,
        kind: ThreadKind::parse(&raw.kind)?,
        root_trigger_id: raw.root_trigger_id,
        external_id: raw.external_id,
        title: raw.title,
        created_at: raw.created_at,
        last_at: raw.last_at,
        meta: parse_meta("thread", &raw.meta)?,
    })
}

struct RawTrigger {
    id: String,
    conversation_id: String,
    scope: String,
    thread_id: Option<String>,
    source: String,
    kind: String,
    actor_id: Option<String>,
    human: i64,
    addressed: i64,
    reply_to: Option<String>,
    quote_of: Option<String>,
    source_thread_id: Option<String>,
    at: i64,
    text: Option<String>,
    meta: String,
}

impl RawTrigger {
    fn read(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            conversation_id: row.get(1)?,
            scope: row.get(2)?,
            thread_id: row.get(3)?,
            source: row.get(4)?,
            kind: row.get(5)?,
            actor_id: row.get(6)?,
            human: row.get(7)?,
            addressed: row.get(8)?,
            reply_to: row.get(9)?,
            quote_of: row.get(10)?,
            source_thread_id: row.get(11)?,
            at: row.get(12)?,
            text: row.get(13)?,
            meta: row.get(14)?,
        })
    }
}

fn trigger_from_raw(raw: RawTrigger) -> Result<Trigger> {
    Ok(Trigger {
        id: raw.id,
        conversation_id: raw.conversation_id,
        scope: raw.scope,
        thread_id: raw.thread_id,
        source: raw.source,
        kind: TriggerKind::parse(&raw.kind)?,
        actor_id: raw.actor_id,
        human: raw.human != 0,
        addressed: raw.addressed != 0,
        reply_to: raw.reply_to,
        quote_of: raw.quote_of,
        source_thread_id: raw.source_thread_id,
        at: raw.at,
        // Rows written before faces were decoded still carry QQ's
        // `<faceType=…>` markup; decode on the way out so every reader sees
        // the label without a backfill.
        text: raw.text.map(|text| crate::projection::decode_faces(&text)),
        meta: parse_meta("trigger", &raw.meta)?,
    })
}

struct RawMessageRef {
    conversation_id: String,
    external_message_id: String,
    thread_id: Option<String>,
    ticket_id: Option<String>,
    trigger_id: Option<String>,
    direction: String,
    at: i64,
}

impl RawMessageRef {
    fn read(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            conversation_id: row.get(0)?,
            external_message_id: row.get(1)?,
            thread_id: row.get(2)?,
            ticket_id: row.get(3)?,
            trigger_id: row.get(4)?,
            direction: row.get(5)?,
            at: row.get(6)?,
        })
    }
}

fn message_ref_from_raw(raw: RawMessageRef) -> Result<MessageRef> {
    Ok(MessageRef {
        conversation_id: raw.conversation_id,
        external_message_id: raw.external_message_id,
        thread_id: raw.thread_id,
        ticket_id: raw.ticket_id,
        trigger_id: raw.trigger_id,
        direction: MessageDirection::parse(&raw.direction)?,
        at: raw.at,
    })
}

fn parse_meta(kind: &str, raw: &str) -> Result<Value> {
    serde_json::from_str(raw).with_context(|| format!("invalid {kind} meta: {raw}"))
}

/// One Thread's participation ledger over the window ending at `now`. Text
/// messages only: a file send is recorded in `message_refs` too, but it is not
/// the bot talking, so rows whose `thread_outbound` kind is `file` are left out.
pub(crate) fn load_thread_participation(
    conn: &rusqlite::Connection,
    thread_id: &str,
    now: i64,
) -> Result<ThreadParticipation> {
    let since = now - PARTICIPATION_WINDOW_MS;
    let mut outbound_stmt = conn.prepare(
        "SELECT r.external_message_id, r.at FROM message_refs r
          LEFT JOIN thread_outbound o
            ON o.conversation_id = r.conversation_id AND o.ref = r.external_message_id
         WHERE r.thread_id = ?1 AND r.direction = 'outbound' AND r.at >= ?2 AND r.at <= ?3
           AND COALESCE(o.kind, 'message') = 'message'
         ORDER BY r.at, r.external_message_id",
    )?;
    let outbounds = outbound_stmt
        .query_map(params![thread_id, since, now], |row| {
            Ok(LedgerOutbound {
                external_id: row.get(0)?,
                at: row.get(1)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut human_stmt = conn.prepare(
        "SELECT at, addressed, reply_to, quote_of FROM triggers
          WHERE thread_id = ?1 AND human = 1 AND at >= ?2 AND at <= ?3
          ORDER BY at",
    )?;
    let humans = human_stmt
        .query_map(params![thread_id, since, now], |row| {
            Ok(LedgerHuman {
                at: row.get(0)?,
                addressed: row.get::<_, i64>(1)? != 0,
                reply_to: row.get(2)?,
                quote_of: row.get(3)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(thread_participation(&outbounds, &humans))
}

/// Participation for a whole page of Threads in two queries. The WebUI lists up
/// to 500 Threads; asking [load_thread_participation] once per row made that one
/// page load prepare a thousand statements.
pub(crate) fn load_participations(
    conn: &rusqlite::Connection,
    thread_ids: &[String],
    now: i64,
) -> Result<HashMap<String, ThreadParticipation>> {
    if thread_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let since = now - PARTICIPATION_WINDOW_MS;
    let placeholders = vec!["?"; thread_ids.len()].join(",");
    let since_index = thread_ids.len() + 1;
    let now_index = thread_ids.len() + 2;
    let outbound_sql = format!(
        "SELECT r.thread_id, r.external_message_id, r.at FROM message_refs r
          LEFT JOIN thread_outbound o
            ON o.conversation_id = r.conversation_id AND o.ref = r.external_message_id
         WHERE r.thread_id IN ({placeholders}) AND r.direction = 'outbound'
           AND r.at >= ?{since_index} AND r.at <= ?{now_index}
           AND COALESCE(o.kind, 'message') = 'message'
         ORDER BY r.at, r.external_message_id"
    );
    let mut params: Vec<&dyn rusqlite::ToSql> = thread_ids
        .iter()
        .map(|id| id as &dyn rusqlite::ToSql)
        .collect();
    params.push(&since);
    params.push(&now);
    let mut outbound_stmt = conn.prepare(&outbound_sql)?;
    let mut outbound_rows = outbound_stmt.query(params.as_slice())?;
    let mut outbounds: HashMap<String, Vec<LedgerOutbound>> = HashMap::new();
    while let Some(row) = outbound_rows.next()? {
        outbounds
            .entry(row.get(0)?)
            .or_default()
            .push(LedgerOutbound {
                external_id: row.get(1)?,
                at: row.get(2)?,
            });
    }
    let human_sql = format!(
        "SELECT thread_id, at, addressed, reply_to, quote_of FROM triggers
          WHERE thread_id IN ({placeholders}) AND human = 1
            AND at >= ?{since_index} AND at <= ?{now_index}
          ORDER BY at"
    );
    let mut human_stmt = conn.prepare(&human_sql)?;
    let mut human_rows = human_stmt.query(params.as_slice())?;
    let mut humans: HashMap<String, Vec<LedgerHuman>> = HashMap::new();
    while let Some(row) = human_rows.next()? {
        humans.entry(row.get(0)?).or_default().push(LedgerHuman {
            at: row.get(1)?,
            addressed: row.get::<_, i64>(2)? != 0,
            reply_to: row.get(3)?,
            quote_of: row.get(4)?,
        });
    }
    let no_outbounds = Vec::new();
    let no_humans = Vec::new();
    Ok(thread_ids
        .iter()
        .map(|id| {
            let outbounds = outbounds.get(id).unwrap_or(&no_outbounds);
            let humans = humans.get(id).unwrap_or(&no_humans);
            (id.clone(), thread_participation(outbounds, humans))
        })
        .collect())
}

impl Database {
    /// Recently active Threads in one scope, with their stored mid-term memory.
    /// Activity and message counts come from the message stream, not from
    /// threads.last_at, which only moves when a Thread is touched. Each row also
    /// carries its [ThreadParticipation]: how many messages the bot sent into it
    /// over the last day, how many of those a human explicitly answered, and how
    /// long its current unanswered streak is. Counted from `message_refs`
    /// (outbound text messages; file sends are excluded by `thread_outbound`
    /// kind) and `triggers` (human), so the ledger follows the message stream
    /// rather than a separate counter.
    pub async fn hot_threads(&self, scope: &str, limit: usize, now: i64) -> Result<Vec<HotThread>> {
        let scope = scope.to_string();
        self.read(move |conn| {
            let mut hot: Vec<HotThread> = {
                let mut stmt = conn.prepare(
                    "SELECT t.id, t.conversation_id, t.title,
                            COALESCE(
                                (SELECT MAX(at) FROM (
                                    SELECT at FROM triggers WHERE thread_id = t.id
                                    UNION ALL
                                    SELECT at FROM thread_outbound WHERE thread_id = t.id
                                )),
                                t.last_at
                            ) AS last_at,
                            (SELECT COUNT(*) FROM (
                                SELECT 1 FROM triggers WHERE thread_id = t.id
                                UNION ALL
                                SELECT 1 FROM thread_outbound WHERE thread_id = t.id
                            )),
                            (SELECT COUNT(*) FROM (
                                SELECT at FROM triggers WHERE thread_id = t.id
                                UNION ALL
                                SELECT at FROM thread_outbound WHERE thread_id = t.id
                            ) WHERE at > COALESCE(m.source_at, 0)),
                            (SELECT text FROM (
                                SELECT text, at FROM triggers
                                 WHERE thread_id = t.id AND text IS NOT NULL
                                   AND trim(text) <> ''
                                   AND ltrim(text, char(10) || char(13) || char(9) || ' ')
                                       NOT LIKE '[media:%'
                                UNION ALL
                                SELECT text, at FROM thread_outbound
                                 WHERE thread_id = t.id AND trim(text) <> ''
                            ) ORDER BY at DESC LIMIT 1),
                            (SELECT s.ticket_id FROM subscriptions s
                              WHERE s.thread_id = t.id AND s.mode = 'member'
                              ORDER BY s.ticket_id LIMIT 1),
                            (SELECT CASE WHEN tk.ended_at IS NULL THEN 'open' ELSE 'ended' END
                               FROM tickets tk
                              WHERE tk.id = (SELECT s.ticket_id FROM subscriptions s
                                              WHERE s.thread_id = t.id AND s.mode = 'member'
                                              ORDER BY s.ticket_id LIMIT 1)),
                            m.summary, m.open_loops, m.keywords, m.source_at, m.source_ref,
                            m.summary_at, m.status, m.dirty
                       FROM threads t
                       JOIN conversations c ON c.id = t.conversation_id
                       LEFT JOIN thread_memory m ON m.thread_id = t.id
                      WHERE c.scope = ?1
                        AND (EXISTS (SELECT 1 FROM triggers tr WHERE tr.thread_id = t.id)
                             OR EXISTS (SELECT 1 FROM thread_outbound o WHERE o.thread_id = t.id))
                      ORDER BY last_at DESC
                      LIMIT ?2",
                )?;
                let rows = stmt.query_map(params![scope, limit as i64], |row| {
                    let memory = match row.get::<_, Option<String>>(9)? {
                        Some(summary) => Some(ThreadMemory {
                            thread_id: row.get(0)?,
                            summary,
                            open_loops: json_strings(row.get(10)?),
                            keywords: json_strings(row.get(11)?),
                            source_at: row.get(12)?,
                            source_ref: row.get(13)?,
                            summary_at: row.get(14)?,
                            status: match row.get::<_, Option<String>>(15)?.as_deref() {
                                Some("ok") => ThreadMemoryStatus::Ok,
                                _ => ThreadMemoryStatus::Failed,
                            },
                            dirty: row.get::<_, Option<i64>>(16)?.unwrap_or(0) != 0,
                        }),
                        None => None,
                    };
                    Ok(HotThread {
                        id: row.get(0)?,
                        conversation_id: row.get(1)?,
                        title: row.get(2)?,
                        last_at: row.get(3)?,
                        messages: row.get(4)?,
                        new_messages: row.get(5)?,
                        last_text: row.get(6)?,
                        ticket_id: row.get(7)?,
                        ticket_state: row.get(8)?,
                        memory,
                        participation: ThreadParticipation::default(),
                    })
                })?;
                rows.collect::<rusqlite::Result<Vec<_>>>()?
            };
            let ids = hot
                .iter()
                .map(|thread| thread.id.clone())
                .collect::<Vec<_>>();
            let mut participation = load_participations(conn, &ids, now)?;
            for thread in &mut hot {
                thread.participation = participation.remove(&thread.id).unwrap_or_default();
            }
            Ok(hot)
        })
        .await
    }

    pub async fn thread_memory(&self, thread_id: &str) -> Result<Option<ThreadMemory>> {
        let thread_id = thread_id.to_string();
        self.read(move |conn| load_thread_memory(conn, &thread_id))
            .await
    }

    /// Upsert a Thread summary and its FTS row in one transaction.
    pub async fn save_thread_memory(&self, memory: &ThreadMemory) -> Result<()> {
        let memory = memory.clone();
        self.write(move |conn| save_thread_memory_row(conn, &memory))
            .await
    }

    pub async fn thread_messages_since(
        &self,
        thread_id: &str,
        after_at: i64,
        after_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<ThreadMessage>> {
        let thread_id = thread_id.to_string();
        let after_id = after_id.map(str::to_owned);
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT id, role, text, at FROM (
                     SELECT id, CASE WHEN human = 1 THEN 0 ELSE 1 END AS role, text, at
                       FROM triggers
                      WHERE thread_id = ?1
                        AND (at > ?2 OR (at = ?2 AND ?4 IS NOT NULL AND id > ?4))
                        AND text IS NOT NULL
                        AND trim(text) <> ''
                     UNION ALL
                     SELECT 'out:' || id, 2, text, at
                       FROM thread_outbound
                      WHERE thread_id = ?1
                        AND (at > ?2 OR (at = ?2 AND ?4 IS NOT NULL AND id > ?4))
                        AND trim(text) <> ''
                 )
                 ORDER BY at ASC, id ASC
                 LIMIT ?3",
            )?;
            let rows = stmt.query_map(
                params![thread_id, after_at, limit as i64, after_id],
                |row| {
                    let role = match row.get::<_, i64>(1)? {
                        0 => ContextRole::User,
                        1 => ContextRole::Service,
                        _ => ContextRole::Assistant,
                    };
                    Ok(ThreadMessage {
                        id: row.get(0)?,
                        role,
                        text: row.get(2)?,
                        at: row.get(3)?,
                    })
                },
            )?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    pub async fn search_thread_memory(
        &self,
        scope: &str,
        query: &str,
        limit: usize,
    ) -> Result<Vec<ThreadSearchHit>> {
        let Some(query) = fts_query(query) else {
            return Ok(Vec::new());
        };
        let scope = scope.to_string();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT t.id, t.title, m.summary, m.open_loops,
                        COALESCE(
                            (SELECT MAX(at) FROM (
                                SELECT at FROM triggers WHERE thread_id = t.id
                                UNION ALL
                                SELECT at FROM thread_outbound WHERE thread_id = t.id
                            )),
                            t.last_at
                        ),
                        (SELECT s.ticket_id FROM subscriptions s
                          WHERE s.thread_id = t.id AND s.mode = 'member'
                          ORDER BY s.ticket_id LIMIT 1)
                   FROM thread_memory_fts
                   JOIN thread_memory m ON m.thread_id = thread_memory_fts.thread_id
                   JOIN threads t ON t.id = m.thread_id
                   JOIN conversations c ON c.id = t.conversation_id
                  WHERE thread_memory_fts MATCH ?2
                    AND c.scope = ?1
                    AND m.status = 'ok'
                    AND trim(m.summary) <> ''
                  ORDER BY bm25(thread_memory_fts)
                  LIMIT ?3",
            )?;
            let rows = stmt.query_map(params![scope, query, limit as i64], |row| {
                Ok(ThreadSearchHit {
                    id: row.get(0)?,
                    title: row.get(1)?,
                    summary: row.get(2)?,
                    open_loops: json_strings(row.get(3)?),
                    last_at: row.get(4)?,
                    ticket_id: row.get(5)?,
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// Search raw Thread messages. This is the fallback that makes a cold
    /// Thread discoverable before it has a summary; the hit still needs a
    /// read_thread call and a lazy summary.
    pub async fn search_thread_messages(
        &self,
        scope: &str,
        query: &str,
        limit: usize,
    ) -> Result<Vec<ThreadSearchHit>> {
        let raw_query = query.trim().to_string();
        if raw_query.is_empty() {
            return Ok(Vec::new());
        }
        let Some(query) = fts_query(&raw_query) else {
            return Ok(Vec::new());
        };
        let scope = scope.to_string();
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT t.id, t.title, s.body,
                        COALESCE(
                            (SELECT MAX(at) FROM (
                                SELECT at FROM triggers WHERE thread_id = t.id
                                UNION ALL
                                SELECT at FROM thread_outbound WHERE thread_id = t.id
                            )),
                            t.last_at
                        ),
                        (SELECT s.ticket_id FROM subscriptions s
                          WHERE s.thread_id = t.id AND s.mode = 'member'
                          ORDER BY s.ticket_id LIMIT 1)
                   FROM thread_messages_fts
                   JOIN thread_message_search s ON s.rowid = thread_messages_fts.rowid
                   JOIN threads t ON t.id = s.thread_id
                   JOIN conversations c ON c.id = t.conversation_id
                  WHERE thread_messages_fts MATCH ?1
                    AND c.scope = ?2
                   ORDER BY bm25(thread_messages_fts)
                   LIMIT ?3",
            )?;
            let rows = stmt.query_map(params![query, &scope, limit as i64], |row| {
                let body: String = row.get(2)?;
                Ok(ThreadSearchHit {
                    id: row.get(0)?,
                    title: row.get(1)?,
                    summary: format!("[message] {body}"),
                    open_loops: Vec::new(),
                    last_at: row.get(3)?,
                    ticket_id: row.get(4)?,
                })
            })?;
            let hits = rows.collect::<rusqlite::Result<Vec<_>>>()?;
            if !hits.is_empty() {
                return Ok(hits);
            }
            // unicode61 indexes a run of CJK as one token, while fts_query
            // produces a spaced phrase. Fall back to a substring match so a
            // cold Thread is still discoverable from a Chinese query.
            let mut stmt = conn.prepare(
                "SELECT t.id, t.title, s.body,
                        COALESCE(
                            (SELECT MAX(at) FROM (
                                SELECT at FROM triggers WHERE thread_id = t.id
                                UNION ALL
                                SELECT at FROM thread_outbound WHERE thread_id = t.id
                            )),
                            t.last_at
                        ),
                        (SELECT s.ticket_id FROM subscriptions s
                          WHERE s.thread_id = t.id AND s.mode = 'member'
                          ORDER BY s.ticket_id LIMIT 1)
                   FROM thread_message_search s
                   JOIN threads t ON t.id = s.thread_id
                   JOIN conversations c ON c.id = t.conversation_id
                  WHERE lower(s.body) LIKE '%' || lower(?1) || '%'
                    AND c.scope = ?2
                  ORDER BY t.last_at DESC, s.message_id
                  LIMIT ?3",
            )?;
            let rows = stmt.query_map(params![raw_query, scope, limit as i64], |row| {
                let body: String = row.get(2)?;
                Ok(ThreadSearchHit {
                    id: row.get(0)?,
                    title: row.get(1)?,
                    summary: format!("[message] {body}"),
                    open_loops: Vec::new(),
                    last_at: row.get(3)?,
                    ticket_id: row.get(4)?,
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// Ask the summarizer to look at this Thread even when it is not hot.
    /// read_thread calls this after returning raw messages, so the request
    /// never blocks the read.
    pub async fn enqueue_thread_memory(
        &self,
        thread_id: &str,
        reason: &str,
        at: i64,
    ) -> Result<()> {
        let thread_id = thread_id.to_string();
        let reason = reason.to_string();
        self.write(move |conn| {
            conn.execute(
                "INSERT INTO thread_memory_jobs(thread_id, requested_at, reason)
                 VALUES (?1, ?2, ?3)
                 ON CONFLICT(thread_id) DO UPDATE SET
                     requested_at = excluded.requested_at,
                     reason = excluded.reason",
                params![thread_id, at, reason],
            )?;
            Ok(())
        })
        .await
    }

    pub async fn thread_memory_jobs(&self, limit: usize) -> Result<Vec<String>> {
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT thread_id FROM thread_memory_jobs
                  ORDER BY requested_at, thread_id
                  LIMIT ?1",
            )?;
            let rows = stmt.query_map(params![limit as i64], |row| row.get(0))?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    /// Jobs the summarizer may run now. A failed Thread stays queued but is
    /// skipped until its retry window has passed, so the head of the queue
    /// cannot starve the jobs behind it.
    pub async fn thread_memory_jobs_ready(
        &self,
        limit: usize,
        retry_before: i64,
    ) -> Result<Vec<String>> {
        self.read(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT j.thread_id
                   FROM thread_memory_jobs j
                   LEFT JOIN thread_memory m ON m.thread_id = j.thread_id
                  WHERE m.thread_id IS NULL
                     OR m.status <> 'failed'
                     OR m.summary_at <= ?1
                  ORDER BY j.requested_at, j.thread_id
                  LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![retry_before, limit as i64], |row| row.get(0))?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }

    pub async fn delete_thread_memory_job(&self, thread_id: &str) -> Result<()> {
        let thread_id = thread_id.to_string();
        self.write(move |conn| {
            conn.execute(
                "DELETE FROM thread_memory_jobs WHERE thread_id = ?1",
                params![thread_id],
            )?;
            Ok(())
        })
        .await
    }

    /// Every scope that has at least one Thread. The memory service walks these
    /// scopes and only summarizes their hot Threads.
    pub async fn thread_scopes(&self) -> Result<Vec<String>> {
        self.read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT DISTINCT c.scope
                   FROM threads t
                   JOIN conversations c ON c.id = t.conversation_id
                  ORDER BY c.scope",
            )?;
            let rows = stmt.query_map([], |row| row.get(0))?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
        .await
    }
}

fn load_thread_memory(
    conn: &rusqlite::Connection,
    thread_id: &str,
) -> Result<Option<ThreadMemory>> {
    let raw = conn
        .query_row(
            "SELECT summary, open_loops, keywords, source_at, source_ref, summary_at,
                    status, dirty
               FROM thread_memory WHERE thread_id = ?1",
            params![thread_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, i64>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, i64>(7)?,
                ))
            },
        )
        .optional()?;
    let Some((summary, open_loops, keywords, source_at, source_ref, summary_at, status, dirty)) =
        raw
    else {
        return Ok(None);
    };
    Ok(Some(ThreadMemory {
        thread_id: thread_id.to_string(),
        summary,
        open_loops: json_strings(Some(open_loops)),
        keywords: json_strings(Some(keywords)),
        source_at,
        source_ref,
        summary_at,
        status: ThreadMemoryStatus::parse(&status)?,
        dirty: dirty != 0,
    }))
}

fn save_thread_memory_row(conn: &mut rusqlite::Connection, memory: &ThreadMemory) -> Result<()> {
    let open_loops = serde_json::to_string(&memory.open_loops)?;
    let keywords = serde_json::to_string(&memory.keywords)?;
    let tx = conn.transaction()?;
    let title: Option<String> = tx
        .query_row(
            "SELECT title FROM threads WHERE id = ?1",
            params![memory.thread_id],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    tx.execute(
        "INSERT INTO thread_memory
             (thread_id, summary, open_loops, keywords, source_at, source_ref, summary_at,
              status, dirty)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
         ON CONFLICT(thread_id) DO UPDATE SET
             summary = excluded.summary,
             open_loops = excluded.open_loops,
             keywords = excluded.keywords,
             source_at = excluded.source_at,
             source_ref = excluded.source_ref,
             summary_at = excluded.summary_at,
             status = excluded.status,
             dirty = excluded.dirty",
        params![
            memory.thread_id,
            memory.summary,
            open_loops,
            keywords,
            memory.source_at,
            memory.source_ref,
            memory.summary_at,
            memory.status.as_str(),
            i64::from(memory.dirty),
        ],
    )?;
    tx.execute(
        "DELETE FROM thread_memory_fts WHERE thread_id = ?1",
        params![memory.thread_id],
    )?;
    if !memory.summary.trim().is_empty() {
        let body = spaced(&format!(
            "{} {} {} {}",
            title.unwrap_or_default(),
            memory.summary,
            memory.open_loops.join(" "),
            memory.keywords.join(" "),
        ));
        tx.execute(
            "INSERT INTO thread_memory_fts (thread_id, body) VALUES (?1, ?2)",
            params![memory.thread_id, body],
        )?;
    }
    tx.commit()?;
    Ok(())
}

fn json_strings(value: Option<String>) -> Vec<String> {
    value
        .and_then(|raw| serde_json::from_str::<Vec<String>>(&raw).ok())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::{ConversationKind, Thread};

    fn conversation() -> Conversation {
        Conversation::new(
            "c1",
            "telegram",
            "bot",
            "-100",
            ConversationKind::Group,
            "chat:-100",
            10,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn conversation_round_trips_and_is_found_by_platform_key() {
        let db = Database::in_memory().await.unwrap();
        let conversation = conversation();
        db.save_conversation(&conversation).await.unwrap();

        assert_eq!(
            db.load_conversation("c1").await.unwrap().unwrap(),
            conversation
        );
        assert_eq!(
            db.find_conversation("telegram", "bot", "-100")
                .await
                .unwrap()
                .unwrap(),
            conversation
        );
        assert!(db.load_conversation("missing").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn saving_a_conversation_does_not_rewrite_its_scope() {
        let db = Database::in_memory().await.unwrap();
        let mut conversation = conversation();
        db.save_conversation(&conversation).await.unwrap();

        conversation.scope = "other".to_string();
        db.save_conversation(&conversation).await.unwrap();

        let loaded = db.load_conversation("c1").await.unwrap().unwrap();
        assert_eq!(loaded.scope, "chat:-100");
    }

    #[tokio::test]
    async fn reply_chain_round_trips_and_is_found_by_root() {
        let db = Database::in_memory().await.unwrap();
        let conversation = conversation();
        db.save_conversation(&conversation).await.unwrap();
        let mut thread = Thread::reply_chain("t1", &conversation, "telegram", "tr-1", 11).unwrap();
        thread.title = Some("build failure".to_string());
        thread.touch(12);
        db.save_thread(&thread).await.unwrap();

        assert_eq!(db.load_thread("t1").await.unwrap().unwrap(), thread);
        assert_eq!(
            db.thread_by_root_trigger("tr-1").await.unwrap().unwrap(),
            thread
        );
        assert!(db.load_thread("missing").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn saving_a_thread_keeps_its_identity_and_updates_activity() {
        let db = Database::in_memory().await.unwrap();
        let conversation = conversation();
        db.save_conversation(&conversation).await.unwrap();
        let mut thread = Thread::reply_chain("t1", &conversation, "telegram", "tr-1", 11).unwrap();
        db.save_thread(&thread).await.unwrap();

        thread.touch(30);
        thread.title = Some("new title".to_string());
        db.save_thread(&thread).await.unwrap();

        let loaded = db.load_thread("t1").await.unwrap().unwrap();
        assert_eq!(loaded.last_at, 30);
        assert_eq!(loaded.title.as_deref(), Some("new title"));
        assert_eq!(loaded.root_trigger_id.as_deref(), Some("tr-1"));
    }

    #[tokio::test]
    async fn source_thread_is_found_by_external_id() {
        let db = Database::in_memory().await.unwrap();
        let conversation = conversation();
        db.save_conversation(&conversation).await.unwrap();
        let thread =
            Thread::source_thread("t1", &conversation, "github", "owner/repo#12", 11).unwrap();
        db.save_thread(&thread).await.unwrap();

        assert_eq!(
            db.thread_by_source("c1", "github", "owner/repo#12")
                .await
                .unwrap()
                .unwrap(),
            thread
        );
    }

    #[tokio::test]
    async fn trigger_starts_unresolved_and_can_attach_to_a_thread() {
        let db = Database::in_memory().await.unwrap();
        let conversation = conversation();
        db.save_conversation(&conversation).await.unwrap();
        let mut trigger = crate::ticket::Trigger::new(crate::ticket::TriggerDraft::new(
            "tr-1",
            "c1",
            "chat:-100",
            "telegram",
            TriggerKind::Observe,
            20,
        ))
        .unwrap();
        trigger.reply_to = Some("41".to_string());
        db.save_trigger(&trigger).await.unwrap();

        let loaded = db.load_trigger("tr-1").await.unwrap().unwrap();
        assert_eq!(loaded.thread_id, None);

        let thread = Thread::reply_chain("t1", &conversation, "telegram", "tr-1", 20).unwrap();
        db.save_thread(&thread).await.unwrap();
        assert!(db.set_trigger_thread("tr-1", "t1").await.unwrap());

        let loaded = db.load_trigger("tr-1").await.unwrap().unwrap();
        assert_eq!(loaded.thread_id.as_deref(), Some("t1"));
        assert_eq!(db.triggers_for_thread("t1").await.unwrap(), vec![loaded]);
        assert!(!db.set_trigger_thread("missing", "t1").await.unwrap());
    }

    #[tokio::test]
    async fn ambient_threads_skip_lines_a_ticket_watches() {
        let db = Database::in_memory().await.unwrap();
        let conversation = conversation();
        db.save_conversation(&conversation).await.unwrap();
        for (id, root, at) in [("t1", "tr-1", 100), ("t2", "tr-2", 200), ("t3", "tr-3", 50)] {
            let mut thread = Thread::reply_chain(id, &conversation, "telegram", root, at).unwrap();
            thread.touch(at);
            db.save_thread(&thread).await.unwrap();
        }
        let mut trigger = crate::ticket::Trigger::new(crate::ticket::TriggerDraft::new(
            "tr-1",
            "c1",
            "chat:-100",
            "telegram",
            TriggerKind::Work,
            120,
        ))
        .unwrap();
        trigger.thread_id = Some("t1".to_string());
        trigger.text = Some("内存又涨了".to_string());
        db.save_trigger(&trigger).await.unwrap();

        let mut draft = crate::ticket::TicketDraft::new(
            "ticket:1",
            "chat",
            crate::ticket::TicketKind::Conversation,
            "chat:-100",
        );
        draft.initial_thread_id = Some("t2".to_string());
        let ticket = crate::ticket::TicketService::create(
            draft,
            crate::ticket::Mandate {
                id: "mandate:1".to_string(),
                ticket_id: "ticket:1".to_string(),
                actor: "owner".to_string(),
                source: "telegram".to_string(),
                basis_trigger_id: None,
                scope: "chat:-100".to_string(),
                strength: crate::ticket::MandateStrength::Explicit,
                policy_version: "v1".to_string(),
                created_at: 10,
                expires_at: None,
            },
            crate::ticket::TicketTargetDraft {
                id: "target:1".to_string(),
                conversation_id: "c1".to_string(),
                platform_thread_id: None,
            },
            20,
        )
        .unwrap();
        db.save_ticket(&ticket).await.unwrap();

        let ambient = db.ambient_threads("c1", 60, 10).await.unwrap();
        let ids: Vec<&str> = ambient.iter().map(|thread| thread.id.as_str()).collect();
        assert_eq!(ids, vec!["t1"]);
        assert_eq!(ambient[0].messages, 1);
        assert_eq!(ambient[0].last_text.as_deref(), Some("内存又涨了"));
        assert!(db.ambient_threads("c1", 60, 0).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn message_ref_may_start_unresolved_and_later_join_a_thread() {
        let db = Database::in_memory().await.unwrap();
        let conversation = conversation();
        db.save_conversation(&conversation).await.unwrap();
        let reference = MessageRef::new("c1", "41", MessageDirection::Inbound, 20)
            .unwrap()
            .with_trigger("tr-1");
        db.save_message_ref(&reference).await.unwrap();
        assert_eq!(
            db.lookup_message_ref("c1", "41").await.unwrap().unwrap(),
            reference
        );

        let thread = Thread::reply_chain("t1", &conversation, "telegram", "tr-1", 20).unwrap();
        db.save_thread(&thread).await.unwrap();
        db.save_message_ref(&reference.in_thread("t1"))
            .await
            .unwrap();

        let loaded = db.lookup_message_ref("c1", "41").await.unwrap().unwrap();
        assert_eq!(loaded.thread_id.as_deref(), Some("t1"));
        assert_eq!(loaded.trigger_id.as_deref(), Some("tr-1"));
        assert!(
            db.lookup_message_ref("c1", "missing")
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn hot_threads_count_new_messages_and_search_their_summary() {
        let db = Database::in_memory().await.unwrap();
        let conversation = conversation();
        db.save_conversation(&conversation).await.unwrap();
        let mut thread = Thread::reply_chain("t1", &conversation, "telegram", "tr-1", 10).unwrap();
        thread.touch(30);
        db.save_thread(&thread).await.unwrap();
        for (id, text, at) in [
            ("tr-1", "部署到测试环境", 10),
            ("tr-2", "看日志", 20),
            ("tr-2b", "再看日志", 20),
            ("tr-3", "可以了", 30),
        ] {
            let mut trigger = crate::ticket::Trigger::new(crate::ticket::TriggerDraft::new(
                id,
                "c1",
                "chat:-100",
                "telegram",
                TriggerKind::Work,
                at,
            ))
            .unwrap();
            trigger.thread_id = Some("t1".to_string());
            trigger.text = Some(text.to_string());
            db.save_trigger(&trigger).await.unwrap();
        }
        let reference = MessageRef::new("c1", "out-1", MessageDirection::Outbound, 25)
            .unwrap()
            .in_thread("t1");
        db.save_message_ref_and_thread_outbound(&reference, "message", "出站回复")
            .await
            .unwrap();

        let hot = db.hot_threads("chat:-100", 8, 30).await.unwrap();
        assert_eq!(hot.len(), 1);
        assert_eq!(hot[0].messages, 5);
        assert_eq!(hot[0].participation.talked, 1);
        assert_eq!(hot[0].participation.last_out_at, Some(25));
        assert_eq!(hot[0].new_messages, 5);
        assert_eq!(hot[0].last_at, 30);
        assert_eq!(hot[0].last_text.as_deref(), Some("可以了"));

        let mut memory = ThreadMemory::new("t1", "部署完成，等验证");
        memory.source_at = 20;
        memory.open_loops = vec!["等验证".to_string()];
        db.save_thread_memory(&memory).await.unwrap();

        let hot = db.hot_threads("chat:-100", 8, 30).await.unwrap();
        assert_eq!(hot[0].new_messages, 2);
        assert_eq!(
            hot[0].memory.as_ref().map(|memory| memory.summary.as_str()),
            Some("部署完成，等验证")
        );

        let hits = db
            .search_thread_memory("chat:-100", "部署", 5)
            .await
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].id, "t1");
        assert_eq!(hits[0].summary, "部署完成，等验证");
        assert_eq!(hits[0].open_loops, vec!["等验证".to_string()]);

        let messages = db.thread_messages_since("t1", 0, None, 3).await.unwrap();
        assert_eq!(
            messages.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
            vec!["tr-1", "tr-2", "tr-2b"]
        );
        let messages = db
            .thread_messages_since("t1", 20, Some("tr-2"), 3)
            .await
            .unwrap();
        assert_eq!(
            messages.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
            vec!["tr-2b", "out:1", "tr-3"]
        );
        assert_eq!(db.thread_scopes().await.unwrap(), vec!["chat:-100"]);
    }

    #[tokio::test]
    async fn hot_threads_say_how_much_the_bot_said_and_how_much_came_back() {
        let db = Database::in_memory().await.unwrap();
        let conversation = conversation();
        db.save_conversation(&conversation).await.unwrap();
        let thread = Thread::reply_chain("t1", &conversation, "telegram", "tr-1", 10).unwrap();
        db.save_thread(&thread).await.unwrap();

        for (index, (text, at)) in [("先这样", 100), ("再看看", 400)].into_iter().enumerate()
        {
            let reference = MessageRef::new(
                "c1",
                format!("out-{}", index + 1),
                MessageDirection::Outbound,
                at,
            )
            .unwrap()
            .in_thread("t1");
            db.save_message_ref_and_thread_outbound(&reference, "message", text)
                .await
                .unwrap();
        }
        // A file send is recorded in message_refs too, but it is not the bot
        // talking and must not inflate the participation ledger.
        let attachment = MessageRef::new("c1", "out-file", MessageDirection::Outbound, 450)
            .unwrap()
            .in_thread("t1");
        db.save_message_ref_and_thread_outbound(&attachment, "file", "/tmp/out.png")
            .await
            .unwrap();

        for (id, text, at, addressed, reply_to) in [
            ("tr-1", "好", 200, false, Some("out-1")),
            ("tr-2", "接着聊别的", 300, false, None),
            ("tr-3", "嗯", 500, false, None),
            ("tr-4", "@bot 你说呢", 600, true, None),
        ] {
            let mut draft = crate::ticket::TriggerDraft::new(
                id,
                "c1",
                "chat:-100",
                "telegram",
                TriggerKind::Work,
                at,
            );
            draft.human = true;
            draft.addressed = addressed;
            draft.reply_to = reply_to.map(str::to_string);
            draft.text = Some(text.to_string());
            let mut trigger = crate::ticket::Trigger::new(draft).unwrap();
            trigger.thread_id = Some("t1".to_string());
            db.save_trigger(&trigger).await.unwrap();
        }

        let hot = db.hot_threads("chat:-100", 8, 700).await.unwrap();
        assert_eq!(hot.len(), 1);
        let participation = hot[0].participation;
        assert_eq!(participation.talked, 2);
        assert_eq!(participation.answered, 2);
        assert_eq!(participation.streak, 0);
        assert_eq!(participation.last_out_at, Some(400));
        assert_eq!(
            db.participation_of_thread("t1", 700).await.unwrap(),
            participation
        );

        let scoped = db.threads_for_scope("chat:-100", 8, 700).await.unwrap();
        assert_eq!(scoped.len(), 1);
        assert_eq!(scoped[0].participation, participation);
    }

    #[tokio::test]
    async fn raw_messages_are_searchable_before_a_summary_and_jobs_round_trip() {
        let db = Database::in_memory().await.unwrap();
        let conversation = conversation();
        db.save_conversation(&conversation).await.unwrap();
        let thread = Thread::reply_chain("t1", &conversation, "telegram", "tr-1", 10).unwrap();
        db.save_thread(&thread).await.unwrap();
        let mut trigger = crate::ticket::Trigger::new(crate::ticket::TriggerDraft::new(
            "tr-1",
            "c1",
            "chat:-100",
            "telegram",
            TriggerKind::Work,
            10,
        ))
        .unwrap();
        trigger.thread_id = Some("t1".to_string());
        trigger.text = Some("deploy 部署日志还没有拉出来".to_string());
        db.save_trigger(&trigger).await.unwrap();

        assert!(
            db.search_thread_memory("chat:-100", "部署", 5)
                .await
                .unwrap()
                .is_empty()
        );
        let hits = db
            .search_thread_messages("chat:-100", "部署", 5)
            .await
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].id, "t1");
        assert_eq!(hits[0].summary, "[message] deploy 部署日志还没有拉出来");
        assert_eq!(
            db.search_thread_messages("chat:-100", "deploy", 5)
                .await
                .unwrap()
                .len(),
            1
        );

        db.enqueue_thread_memory("t1", "read", 11).await.unwrap();
        assert_eq!(db.thread_memory_jobs(10).await.unwrap(), vec!["t1"]);
        db.delete_thread_memory_job("t1").await.unwrap();
        assert!(db.thread_memory_jobs(10).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn failed_summary_jobs_wait_out_the_retry_window_without_blocking_the_queue() {
        let db = Database::in_memory().await.unwrap();
        let conversation = conversation();
        db.save_conversation(&conversation).await.unwrap();
        let thread = Thread::reply_chain("t1", &conversation, "telegram", "tr-1", 10).unwrap();
        db.save_thread(&thread).await.unwrap();
        db.enqueue_thread_memory("t1", "read", 11).await.unwrap();
        let mut memory = crate::ticket::ThreadMemory::new("t1", "old summary");
        memory.summary_at = 100;
        memory.status = crate::ticket::ThreadMemoryStatus::Failed;
        memory.dirty = true;
        db.save_thread_memory(&memory).await.unwrap();

        assert!(
            db.thread_memory_jobs_ready(10, 50)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            db.thread_memory_jobs_ready(10, 100).await.unwrap(),
            vec!["t1"]
        );
    }
}
