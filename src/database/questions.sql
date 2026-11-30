CREATE TABLE IF NOT EXISTS questions (
    id                 TEXT PRIMARY KEY,
    scope              TEXT NOT NULL,
    conversation_id    TEXT NOT NULL,
    thread_id          TEXT,
    ticket_id          TEXT,
    assignment_id      TEXT,
    report_id          TEXT,
    source             TEXT NOT NULL CHECK(source IN ('worker', 'router')),
    text               TEXT NOT NULL,
    status             TEXT NOT NULL CHECK(status IN ('open', 'answered', 'expired')),
    asked_message_ref  TEXT,
    answer_trigger_id  TEXT,
    answer_input_id    TEXT,
    event_ids          TEXT NOT NULL DEFAULT '[]',
    answer_text        TEXT,
    created_at         INTEGER NOT NULL,
    answered_at        INTEGER,
    expires_at         INTEGER,
    CHECK (source <> 'worker' OR (ticket_id IS NOT NULL AND assignment_id IS NOT NULL AND report_id IS NOT NULL)),
    CHECK (source <> 'router' OR (ticket_id IS NULL AND assignment_id IS NULL AND report_id IS NULL)),
    CHECK (status <> 'answered' OR (answer_trigger_id IS NOT NULL AND answered_at IS NOT NULL AND (source = 'router' OR answer_input_id IS NOT NULL))),
    CHECK (status = 'answered' OR (answer_trigger_id IS NULL AND answer_input_id IS NULL AND answer_text IS NULL AND answered_at IS NULL))
);

CREATE INDEX IF NOT EXISTS questions_scope_status
    ON questions(scope, status, created_at);
CREATE UNIQUE INDEX IF NOT EXISTS questions_report_once
    ON questions(report_id) WHERE report_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS questions_answer_input_once
    ON questions(answer_input_id) WHERE answer_input_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS questions_asked_ref
    ON questions(asked_message_ref) WHERE asked_message_ref IS NOT NULL;
