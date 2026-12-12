//! Persistence for Conversations, Threads, Triggers and message refs.
//!
//! The legacy delivery-target table is called `legacy_threads`; these tables
//! implement the new model and can be reset freely while the Router cutover
//! is in progress.

use anyhow::{Context, Result};
use rusqlite::{OptionalExtension, params};
use serde_json::Value;

use crate::database::Database;
use crate::ticket::{
    Conversation, ConversationKind, MessageDirection, MessageRef, Thread, ThreadKind, Trigger,
    TriggerKind,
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
                     ON thread_outbound(conversation_id, ref) WHERE ref IS NOT NULL;"
            )?;
            let has_trigger_id: i64 = conn.query_row(
                "SELECT COUNT(*) FROM pragma_table_info('message_refs') WHERE name = 'trigger_id'",
                [],
                |row| row.get(0),
            )?;
            if has_trigger_id == 0 {
                conn.execute("ALTER TABLE message_refs ADD COLUMN trigger_id TEXT", [])?;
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
            let rows = stmt.query_map(params![scope, limit as i64], |row| {
                Ok(crate::ticket::ScopeThread {
                    id: row.get(0)?,
                    conversation_id: row.get(1)?,
                    messages: row.get(2)?,
                    last_at: row.get(3)?,
                    last_text: row.get(4)?,
                    ticket_id: row.get(5)?,
                })
            })?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        })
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
}
