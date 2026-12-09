-- The sticker library: one row per sticker the gateway has seen. Bytes stay
-- in the media store; a row only references its `media://` handle (§11.5).

CREATE TABLE IF NOT EXISTS stickers (
    id          INTEGER PRIMARY KEY,
    platform    TEXT NOT NULL,
    key         TEXT NOT NULL,
    handle      TEXT NOT NULL,
    mime        TEXT,
    form        TEXT NOT NULL,
    origin      TEXT NOT NULL,
    emoji       TEXT,
    label       TEXT,
    emotion     TEXT,
    description TEXT,
    source      TEXT NOT NULL,
    tagged_at   INTEGER,
    sent_count  INTEGER NOT NULL DEFAULT 0,
    last_sent_at INTEGER,
    created_at  INTEGER NOT NULL,
    -- The background tagger's ledger: attempts made, the last error, and when.
    -- A row is left alone once it burns through its attempts.
    tag_attempts INTEGER NOT NULL DEFAULT 0,
    tag_error    TEXT,
    tag_attempted_at INTEGER,
    -- Set when the user asks the webui to describe this sticker by hand. The
    -- tagger reads a requested row even when it only reads received ones.
    tag_requested_at INTEGER
);

CREATE UNIQUE INDEX IF NOT EXISTS stickers_key ON stickers(platform, key);
CREATE INDEX IF NOT EXISTS stickers_emotion ON stickers(emotion, id);
CREATE INDEX IF NOT EXISTS stickers_pending ON stickers(id) WHERE emotion IS NULL;

-- The description is the only search axis; the rowid mirrors stickers.id.
CREATE VIRTUAL TABLE IF NOT EXISTS stickers_fts USING fts5(
    description,
    tokenize = 'unicode61'
);

-- When the Router sent a sticker with one of its replies. The cooldown is per
-- Conversation, so this table only has to answer "which pictures did this chat
-- just see".
CREATE TABLE IF NOT EXISTS sticker_sends (
    id         INTEGER PRIMARY KEY,
    scope      TEXT NOT NULL,
    emotion    TEXT NOT NULL,
    message_id TEXT,
    -- The row that actually left. Older rows have none, and a send without an
    -- id can still answer "how many".
    sticker_id INTEGER,
    created_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS sticker_sends_scope_at ON sticker_sends(scope, created_at);

-- A set the gateway has imported (or tried to). A set nobody has touched has no
-- row at all, and that absence is what "pending" means: the importer looks for
-- labels the channel has shown us that have no row yet.
-- `status` is one of importing / imported / failed.
CREATE TABLE IF NOT EXISTS sticker_sets (
    set_name    TEXT PRIMARY KEY,
    platform    TEXT NOT NULL,
    title       TEXT,
    count       INTEGER NOT NULL DEFAULT 0,
    status      TEXT NOT NULL,
    imported_at INTEGER,
    created_at  INTEGER NOT NULL,
    -- Why the last import failed; cleared when a retry starts.
    error       TEXT
);

-- One-shot bookkeeping for the library itself. `backfilled` records that the
-- messages stored before the library existed have been scanned once, so a start
-- does not re-read every payload.
CREATE TABLE IF NOT EXISTS sticker_meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
