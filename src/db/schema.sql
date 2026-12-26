-- tape-cli SQLite schema (v1).
--
-- Conventions:
--   * All timestamps are Unix epoch milliseconds (UTC), stored as INTEGER.
--   * JSON payloads (sessions.meta, messages.meta, tool_calls.args) are stored
--     as SQLite JSONB blobs. Write with jsonb(?N), read with json(column).
--   * sessions.parent_session_id / root_session_id / parent_tool_call_id are
--     intentionally soft references (no foreign keys) so rows can arrive out
--     of order when syncing from multiple machines.
--   * All ingest paths are idempotent: rows are inserted with INSERT OR IGNORE
--     against their primary key / UNIQUE constraint.

PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;

-- ---------------------------------------------------------------------------
-- Core content tables
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS sessions (
    id                   TEXT PRIMARY KEY,
    parent_session_id    TEXT,
    root_session_id      TEXT,
    parent_tool_call_id  TEXT,
    agent_name           TEXT,
    harness              TEXT NOT NULL,
    native_id            TEXT,
    repo_slug            TEXT,
    project_path         TEXT NOT NULL,
    git_branch           TEXT,
    author_id            TEXT NOT NULL,
    machine_id           TEXT NOT NULL,
    started_at           INTEGER NOT NULL,
    meta                 BLOB
);

CREATE TABLE IF NOT EXISTS messages (
    id          TEXT PRIMARY KEY,
    session_id  TEXT NOT NULL,
    parent_id   TEXT,
    role        TEXT NOT NULL,
    content     TEXT NOT NULL,
    author_id   TEXT NOT NULL,
    machine_id  TEXT NOT NULL,
    timestamp   INTEGER NOT NULL,
    meta        BLOB
);

CREATE TABLE IF NOT EXISTS tool_calls (
    id          TEXT PRIMARY KEY,
    session_id  TEXT NOT NULL,
    message_id  TEXT NOT NULL,
    name        TEXT NOT NULL,
    args        BLOB NOT NULL,
    output      TEXT,
    is_error    INTEGER NOT NULL DEFAULT 0,
    author_id   TEXT NOT NULL,
    machine_id  TEXT NOT NULL,
    timestamp   INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS notes (
    id            TEXT PRIMARY KEY,
    content       TEXT NOT NULL,
    scope         TEXT NOT NULL DEFAULT 'personal',
    repo_slug     TEXT,
    source_msg_id TEXT,
    supersedes_id TEXT,
    is_tombstone  INTEGER NOT NULL DEFAULT 0,
    author_id     TEXT NOT NULL,
    machine_id    TEXT NOT NULL,
    created_at    INTEGER NOT NULL,
    expires_at    INTEGER
);

CREATE TABLE IF NOT EXISTS edges (
    id         TEXT PRIMARY KEY,
    src_id     TEXT NOT NULL,
    rel        TEXT NOT NULL,
    dst_id     TEXT NOT NULL,
    scope      TEXT NOT NULL DEFAULT 'personal',
    author_id  TEXT NOT NULL,
    machine_id TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    UNIQUE (src_id, rel, dst_id)
);

-- ---------------------------------------------------------------------------
-- Full text search (external content FTS5 + sync triggers)
--
-- Triggers are required because INSERT OR IGNORE must not create duplicate
-- index entries, and because tool output often arrives in a second pass
-- (UPDATE tool_calls SET output = ...) after the tool call was inserted.
-- ---------------------------------------------------------------------------

CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5(
    content,
    content='messages',
    content_rowid='rowid',
    tokenize='porter unicode61'
);

CREATE TRIGGER IF NOT EXISTS messages_ai AFTER INSERT ON messages BEGIN
    INSERT INTO messages_fts(rowid, content) VALUES (new.rowid, new.content);
END;

CREATE TRIGGER IF NOT EXISTS messages_ad AFTER DELETE ON messages BEGIN
    INSERT INTO messages_fts(messages_fts, rowid, content)
        VALUES ('delete', old.rowid, old.content);
END;

CREATE TRIGGER IF NOT EXISTS messages_au AFTER UPDATE ON messages BEGIN
    INSERT INTO messages_fts(messages_fts, rowid, content)
        VALUES ('delete', old.rowid, old.content);
    INSERT INTO messages_fts(rowid, content) VALUES (new.rowid, new.content);
END;

CREATE VIRTUAL TABLE IF NOT EXISTS tool_outputs_fts USING fts5(
    name,
    output,
    content='tool_calls',
    content_rowid='rowid',
    tokenize='porter unicode61'
);

CREATE TRIGGER IF NOT EXISTS tool_calls_ai AFTER INSERT ON tool_calls BEGIN
    INSERT INTO tool_outputs_fts(rowid, name, output)
        VALUES (new.rowid, new.name, coalesce(new.output, ''));
END;

CREATE TRIGGER IF NOT EXISTS tool_calls_ad AFTER DELETE ON tool_calls BEGIN
    INSERT INTO tool_outputs_fts(tool_outputs_fts, rowid, name, output)
        VALUES ('delete', old.rowid, old.name, coalesce(old.output, ''));
END;

CREATE TRIGGER IF NOT EXISTS tool_calls_au AFTER UPDATE ON tool_calls BEGIN
    INSERT INTO tool_outputs_fts(tool_outputs_fts, rowid, name, output)
        VALUES ('delete', old.rowid, old.name, coalesce(old.output, ''));
    INSERT INTO tool_outputs_fts(rowid, name, output)
        VALUES (new.rowid, new.name, coalesce(new.output, ''));
END;

CREATE VIRTUAL TABLE IF NOT EXISTS notes_fts USING fts5(
    content,
    content='notes',
    content_rowid='rowid',
    tokenize='porter unicode61'
);

CREATE TRIGGER IF NOT EXISTS notes_ai AFTER INSERT ON notes BEGIN
    INSERT INTO notes_fts(rowid, content) VALUES (new.rowid, new.content);
END;

CREATE TRIGGER IF NOT EXISTS notes_ad AFTER DELETE ON notes BEGIN
    INSERT INTO notes_fts(notes_fts, rowid, content)
        VALUES ('delete', old.rowid, old.content);
END;

CREATE TRIGGER IF NOT EXISTS notes_au AFTER UPDATE ON notes BEGIN
    INSERT INTO notes_fts(notes_fts, rowid, content)
        VALUES ('delete', old.rowid, old.content);
    INSERT INTO notes_fts(rowid, content) VALUES (new.rowid, new.content);
END;

-- A note is active when it is not itself a tombstone and no other note
-- supersedes it (tombstones count as superseding notes: they hide their target).
CREATE VIEW IF NOT EXISTS active_notes AS
SELECT n.id,
       n.content,
       n.scope,
       n.repo_slug,
       n.source_msg_id,
       n.supersedes_id,
       n.is_tombstone,
       n.author_id,
       n.machine_id,
       n.created_at,
       n.expires_at
FROM notes n
WHERE n.is_tombstone = 0
  AND NOT EXISTS (SELECT 1 FROM notes s WHERE s.supersedes_id = n.id);

-- ---------------------------------------------------------------------------
-- Indexes
-- ---------------------------------------------------------------------------

CREATE INDEX IF NOT EXISTS idx_sessions_repo
    ON sessions(repo_slug, started_at DESC);
CREATE INDEX IF NOT EXISTS idx_sessions_root
    ON sessions(root_session_id) WHERE root_session_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_sessions_parent_tc
    ON sessions(parent_tool_call_id) WHERE parent_tool_call_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_messages_session
    ON messages(session_id, timestamp);
CREATE INDEX IF NOT EXISTS idx_tool_calls_session
    ON tool_calls(session_id, name);
CREATE INDEX IF NOT EXISTS idx_edges_src
    ON edges(src_id, rel);
CREATE INDEX IF NOT EXISTS idx_edges_dst
    ON edges(dst_id, rel);
CREATE INDEX IF NOT EXISTS idx_notes_supersedes
    ON notes(supersedes_id) WHERE supersedes_id IS NOT NULL;

-- ---------------------------------------------------------------------------
-- Local-only sync state (never pushed to remotes)
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS ingest_cursors (
    file_path    TEXT PRIMARY KEY,
    harness      TEXT NOT NULL,
    byte_offset  INTEGER NOT NULL DEFAULT 0,
    file_size    INTEGER NOT NULL DEFAULT 0,
    mtime_ns     INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS push_cursors (
    remote_name TEXT NOT NULL,
    table_name  TEXT NOT NULL,
    last_rowid  INTEGER NOT NULL DEFAULT 0,
    last_seq    INTEGER NOT NULL DEFAULT 0,
    updated_at  INTEGER NOT NULL,
    PRIMARY KEY (remote_name, table_name)
);

CREATE TABLE IF NOT EXISTS pull_cursors (
    remote_name      TEXT NOT NULL,
    prefix           TEXT NOT NULL,
    last_segment_key TEXT NOT NULL,
    updated_at       INTEGER NOT NULL,
    PRIMARY KEY (remote_name, prefix)
);
