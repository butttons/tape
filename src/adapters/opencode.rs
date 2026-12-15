//! OpenCode and Zcode adapter (shared SQLite transcript store).
//!
//! Both harnesses persist transcripts in SQLite with the same three-table
//! shape:
//!
//! ```text
//! session(id, parent_id, directory, title, time_created, time_updated, ...)
//! message(id, session_id, time_created, time_updated, data)
//! part(id, message_id, session_id, time_created, time_updated, data)
//! ```
//!
//! `message.data` and `part.data` are JSON. Conversational text lives in
//! `part.data.type = "text"`, tool calls in `"tool"`, file edits in `"patch"`
//! and private chain-of-thought in `"reasoning"` (never stored as content).
//!
//! SQLite databases are not append-only JSONL, so the cursor tracks the
//! combined `(size, mtime)` of the database file *and* its sibling `-wal` file.
//! When either changes the whole database is re-read; every row id is
//! deterministic and inserted with `INSERT OR IGNORE`, which makes the second
//! pass a no-op except for tool calls whose result arrived after the call.
//!
//! `OpenCodeAdapter` lives here; `ZcodeAdapter` reuses the same
//! [`ingest_database`] engine because only the database path differs.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result};
use rusqlite::{Connection, OpenFlags};
use serde_json::{json, Value};

use super::{
    args_from_value, emit_tool_call_edges, emit_tool_result_edges, emit_touched_file_edges,
    file_size_and_mtime, message_id, tool_call_id, HarnessAdapter, IngestContext, IngestStats,
};
use crate::config::{detect_repo_info, Config};
use crate::db::{deterministic_session_id, Db, IngestCursor, MessageRow, SessionRow, ToolCallRow};

/// Harness name stored on every row this adapter writes.
pub const HARNESS: &str = "opencode";

/// Default database name inside `harness_paths.opencode_dir()`.
const DATABASE_FILE: &str = "opencode.db";

const READ_ONLY_FLAGS: OpenFlags =
    OpenFlags::SQLITE_OPEN_READ_ONLY.union(OpenFlags::SQLITE_OPEN_NO_MUTEX);

/// Adapter for OpenCode's SQLite database.
pub struct OpenCodeAdapter;

impl HarnessAdapter for OpenCodeAdapter {
    fn name(&self) -> &'static str {
        HARNESS
    }

    fn discover_files(&self, config: &Config) -> Vec<PathBuf> {
        let path = config.harness_paths.opencode_dir().join(DATABASE_FILE);
        if path.is_file() {
            vec![path]
        } else {
            Vec::new()
        }
    }

    fn ingest_file(
        &self,
        db: &Db,
        path: &Path,
        cursor: Option<&IngestCursor>,
        ctx: &IngestContext,
    ) -> Result<(IngestCursor, IngestStats)> {
        ingest_database(db, path, cursor, ctx, HARNESS)
    }
}

// ---------------------------------------------------------------------------
// Shared ingestion engine
// ---------------------------------------------------------------------------

/// Read one OpenCode/Zcode SQLite database into tape.
///
/// `harness` selects the id namespace (`"opencode"` or `"zcode"`); the schema
/// and record formats are identical.
pub(crate) fn ingest_database(
    db: &Db,
    path: &Path,
    cursor: Option<&IngestCursor>,
    ctx: &IngestContext,
    harness: &str,
) -> Result<(IngestCursor, IngestStats)> {
    let (combined_size, combined_mtime) = combined_size_and_mtime(path)?;
    let mut stats = IngestStats {
        files_scanned: 1,
        ..IngestStats::default()
    };

    if let Some(cursor) = cursor {
        if cursor.file_size == combined_size && cursor.mtime_ns == combined_mtime {
            return Ok((cursor.clone(), stats));
        }
    }

    stats.files_updated = 1;
    let conn = open_read_only(path)?;
    let sessions = load_sessions(&conn, db, ctx, harness, &mut stats)?;
    for session in &sessions {
        ingest_session_messages(&conn, db, ctx, harness, session, &mut stats)?;
    }

    Ok((
        IngestCursor {
            file_path: path.to_string_lossy().to_string(),
            harness: harness.to_string(),
            byte_offset: combined_size,
            file_size: combined_size,
            mtime_ns: combined_mtime,
        },
        stats,
    ))
}

fn open_read_only(path: &Path) -> Result<Connection> {
    let conn = Connection::open_with_flags(path, READ_ONLY_FLAGS)
        .with_context(|| format!("opening {} read-only", path.display()))?;
    conn.busy_timeout(Duration::from_millis(2000))?;
    Ok(conn)
}

/// Sibling WAL path for a database (`<path>-wal`).
fn wal_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push("-wal");
    PathBuf::from(name)
}

/// Combined `(size, mtime_ns)` of the database and its WAL sidecar.
///
/// WAL mode keeps recent writes in `<path>-wal`, so a cursor that only watches
/// the main file would miss every transaction until SQLite checkpoints.
fn combined_size_and_mtime(path: &Path) -> Result<(i64, i64)> {
    let (mut size, mut mtime) = file_size_and_mtime(path)?;
    let wal = wal_path(path);
    if let Ok((wal_size, wal_mtime)) = file_size_and_mtime(&wal) {
        size += wal_size;
        mtime = mtime.max(wal_mtime);
    }
    Ok((size, mtime))
}

#[derive(Debug)]
struct SessionInfo {
    native_id: String,
    tape_id: String,
    project_path: String,
}

struct RawSession {
    id: String,
    parent_id: Option<String>,
    directory: String,
    time_created: i64,
    agent: Option<String>,
}

fn load_sessions(
    conn: &Connection,
    db: &Db,
    ctx: &IngestContext,
    harness: &str,
    stats: &mut IngestStats,
) -> Result<Vec<SessionInfo>> {
    let has_agent = table_columns(conn, "session")?.contains("agent");
    let sql = if has_agent {
        "SELECT id, parent_id, directory, time_created, agent
         FROM session ORDER BY time_created ASC, rowid ASC"
    } else {
        "SELECT id, parent_id, directory, time_created, NULL
         FROM session ORDER BY time_created ASC, rowid ASC"
    };

    let mut raw_sessions = Vec::new();
    {
        let mut stmt = conn.prepare(sql)?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            raw_sessions.push(RawSession {
                id: row.get(0)?,
                parent_id: row.get(1)?,
                directory: row.get::<_, Option<String>>(2)?.unwrap_or_default(),
                time_created: row.get(3)?,
                agent: row.get::<_, Option<String>>(4)?,
            });
        }
    }

    let parents: HashMap<String, Option<String>> = raw_sessions
        .iter()
        .map(|session| (session.id.clone(), session.parent_id.clone()))
        .collect();

    let mut sessions = Vec::with_capacity(raw_sessions.len());
    for raw in raw_sessions {
        let parent_native = raw
            .parent_id
            .as_deref()
            .map(str::trim)
            .filter(|parent| !parent.is_empty() && *parent != raw.id.as_str())
            .map(str::to_string);
        let parent_session_id = parent_native
            .as_deref()
            .map(|parent| deterministic_session_id(harness, parent));
        let root_session_id = parent_native.as_ref().map(|_| {
            let root = root_native(&raw.id, &parents);
            deterministic_session_id(harness, &root)
        });
        let agent_name = raw
            .agent
            .as_deref()
            .map(str::trim)
            .filter(|agent| !agent.is_empty())
            .map(str::to_string)
            .or_else(|| {
                if parent_native.is_some() {
                    first_message_agent(conn, &raw.id).ok().flatten()
                } else {
                    None
                }
            });

        let project_path = raw.directory;
        let (repo_slug, git_branch) = if project_path.is_empty() {
            (None, None)
        } else {
            detect_repo_info(Path::new(&project_path))
        };
        let tape_id = deterministic_session_id(harness, &raw.id);
        let added = db.insert_session(&SessionRow {
            id: tape_id.clone(),
            parent_session_id,
            root_session_id,
            parent_tool_call_id: None,
            agent_name,
            harness: harness.to_string(),
            native_id: Some(raw.id.clone()),
            repo_slug,
            project_path: project_path.clone(),
            git_branch,
            author_id: ctx.author_id.clone(),
            machine_id: ctx.machine_id.clone(),
            started_at: normalize_epoch_ms(raw.time_created),
            meta: None,
        })?;
        if added {
            stats.sessions_added += 1;
        }
        sessions.push(SessionInfo {
            native_id: raw.id,
            tape_id,
            project_path,
        });
    }
    Ok(sessions)
}

fn table_columns(conn: &Connection, table: &str) -> Result<HashSet<String>> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let names = stmt
        .query_map([], |row| row.get::<_, String>(1))?
        .filter_map(Result::ok)
        .collect();
    Ok(names)
}

/// Walk `parent_id` links to the top-most ancestor of `id`.
fn root_native(id: &str, parents: &HashMap<String, Option<String>>) -> String {
    let mut current = id.to_string();
    let mut seen = HashSet::new();
    loop {
        if !seen.insert(current.clone()) {
            break;
        }
        let Some(Some(parent)) = parents.get(&current) else {
            break;
        };
        let parent = parent.trim();
        if parent.is_empty() || parent == current.as_str() {
            break;
        }
        current = parent.to_string();
    }
    current
}

/// First non-empty `agent` / `mode` in a session's message payloads.
///
/// Zcode has no `session.agent` column; its subagent sessions carry the agent
/// label on their messages instead.
fn first_message_agent(conn: &Connection, session_id: &str) -> Result<Option<String>> {
    let mut stmt = conn.prepare(
        "SELECT data FROM message
         WHERE session_id = ?1 ORDER BY time_created ASC, rowid ASC",
    )?;
    let mut rows = stmt.query([session_id])?;
    while let Some(row) = rows.next()? {
        let Some(data) = row.get::<_, Option<String>>(0)? else {
            continue;
        };
        let Ok(value) = serde_json::from_str::<Value>(&data) else {
            continue;
        };
        for key in ["agent", "mode"] {
            if let Some(text) = value.get(key).and_then(Value::as_str) {
                let text = text.trim();
                if !text.is_empty() {
                    return Ok(Some(text.to_string()));
                }
            }
        }
    }
    Ok(None)
}

// ---------------------------------------------------------------------------
// Messages and parts
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct MessageRecord {
    id: String,
    timestamp: i64,
    data: Value,
}

#[derive(Debug)]
struct PartRecord {
    id: String,
    timestamp: i64,
    data: Value,
}

fn ingest_session_messages(
    conn: &Connection,
    db: &Db,
    ctx: &IngestContext,
    harness: &str,
    session: &SessionInfo,
    stats: &mut IngestStats,
) -> Result<()> {
    let mut parts_by_message: HashMap<String, Vec<PartRecord>> = HashMap::new();
    {
        let mut stmt = conn.prepare(
            "SELECT id, message_id, time_created, data
             FROM part WHERE session_id = ?1
             ORDER BY time_created ASC, rowid ASC",
        )?;
        let mut rows = stmt.query([&session.native_id])?;
        while let Some(row) = rows.next()? {
            let message_id: String = row.get(1)?;
            let Some(data) = row.get::<_, Option<String>>(3)? else {
                continue;
            };
            let Ok(data) = serde_json::from_str::<Value>(&data) else {
                continue;
            };
            parts_by_message
                .entry(message_id)
                .or_default()
                .push(PartRecord {
                    id: row.get(0)?,
                    timestamp: normalize_epoch_ms(row.get(2)?),
                    data,
                });
        }
    }

    let mut stmt = conn.prepare(
        "SELECT id, time_created, data FROM message
         WHERE session_id = ?1 ORDER BY time_created ASC, rowid ASC",
    )?;
    let mut rows = stmt.query([&session.native_id])?;
    while let Some(row) = rows.next()? {
        let Some(data) = row.get::<_, Option<String>>(2)? else {
            continue;
        };
        let Ok(data) = serde_json::from_str::<Value>(&data) else {
            continue;
        };
        let record = MessageRecord {
            id: row.get(0)?,
            timestamp: normalize_epoch_ms(row.get(1)?),
            data,
        };
        let parts = parts_by_message.remove(&record.id).unwrap_or_default();
        ingest_message(db, ctx, harness, session, record, parts, stats)?;
    }
    Ok(())
}

fn ingest_message(
    db: &Db,
    ctx: &IngestContext,
    harness: &str,
    session: &SessionInfo,
    record: MessageRecord,
    parts: Vec<PartRecord>,
    stats: &mut IngestStats,
) -> Result<()> {
    let role = record
        .data
        .get("role")
        .and_then(Value::as_str)
        .unwrap_or("assistant");
    if role != "user" && role != "assistant" {
        return Ok(());
    }

    let mut text_parts = Vec::new();
    let mut tool_parts = Vec::new();
    let mut patch_parts = Vec::new();
    for part in &parts {
        match part.data.get("type").and_then(Value::as_str) {
            Some("text") => {
                if let Some(text) = part.data.get("text").and_then(Value::as_str) {
                    if !text.is_empty() {
                        text_parts.push(text.to_string());
                    }
                }
            }
            Some("tool") => tool_parts.push(part),
            Some("patch") => patch_parts.push(part),
            // `reasoning` is chain-of-thought, and `file` / `step-start` /
            // `step-finish` / `timeline` are bookkeeping. None of them becomes
            // searchable conversational content.
            _ => {}
        }
    }
    let content = text_parts.join("\n");
    if content.is_empty() && tool_parts.is_empty() && patch_parts.is_empty() {
        return Ok(());
    }

    let timestamp = record
        .data
        .get("time")
        .and_then(|time| time.get("created"))
        .and_then(Value::as_i64)
        .map(normalize_epoch_ms)
        .unwrap_or(record.timestamp);
    let parent_id = record
        .data
        .get("parentID")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|parent| !parent.is_empty() && *parent != record.id.as_str())
        .map(|parent| message_id(harness, &session.native_id, parent));
    let tape_message_id = message_id(harness, &session.native_id, &record.id);
    let meta = {
        let mut m = serde_json::Map::new();
        if let Some(model) = record
            .data
            .get("modelID")
            .or_else(|| record.data.get("model"))
            .and_then(Value::as_str)
        {
            m.insert("model".to_string(), json!(model));
        }
        if let Some(provider) = record
            .data
            .get("providerID")
            .or_else(|| record.data.get("provider"))
            .and_then(Value::as_str)
        {
            m.insert("provider".to_string(), json!(provider));
        }
        super::merge_usage_meta(&mut m, &record.data);
        if m.is_empty() {
            None
        } else {
            Some(Value::Object(m))
        }
    };
    let inserted = db.insert_message(&MessageRow {
        id: tape_message_id.clone(),
        session_id: session.tape_id.clone(),
        parent_id,
        role: role.to_string(),
        content,
        author_id: ctx.author_id.clone(),
        machine_id: ctx.machine_id.clone(),
        timestamp,
        meta,
    })?;
    if inserted {
        stats.messages_added += 1;
    }

    for part in tool_parts {
        ingest_tool_part(db, ctx, harness, session, &tape_message_id, part, stats)?;
    }
    for part in patch_parts {
        let Some(files) = part.data.get("files").and_then(Value::as_array) else {
            continue;
        };
        let args = json!({ "files": files });
        stats.edges_added += emit_touched_file_edges(
            db,
            ctx,
            &session.tape_id,
            Some(&session.project_path),
            "apply_patch",
            &args,
            part.timestamp,
        )?;
    }
    Ok(())
}

fn ingest_tool_part(
    db: &Db,
    ctx: &IngestContext,
    harness: &str,
    session: &SessionInfo,
    message_tape_id: &str,
    part: &PartRecord,
    stats: &mut IngestStats,
) -> Result<()> {
    let state = part.data.get("state").cloned().unwrap_or_else(|| json!({}));
    let status = state
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let error_value = state.get("error").filter(|value| !value.is_null());
    let is_error = status == "error" || error_value.is_some();
    let output = state
        .get("output")
        .filter(|value| !value.is_null())
        .or(error_value)
        .map(value_to_text)
        .filter(|text| !text.is_empty());

    let call = part
        .data
        .get("callID")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|call| !call.is_empty())
        .unwrap_or(&part.id)
        .to_string();
    let name = part
        .data
        .get("tool")
        .and_then(Value::as_str)
        .unwrap_or("tool")
        .to_string();
    let row = ToolCallRow {
        id: tool_call_id(harness, &session.native_id, &call),
        session_id: session.tape_id.clone(),
        message_id: message_tape_id.to_string(),
        name,
        args: args_from_value(state.get("input")),
        output,
        is_error,
        author_id: ctx.author_id.clone(),
        machine_id: ctx.machine_id.clone(),
        timestamp: part.timestamp,
    };

    let inserted = db.insert_tool_call(&row)?;
    if inserted {
        stats.tool_calls_added += 1;
    } else if let Some(output) = row.output.as_deref() {
        // The call was stored while it was still running (or before its
        // result arrived). Replace the payload so tool_outputs_fts sees the
        // final output instead of the empty initial state.
        let should_update = db.get_tool_call(&row.id)?.is_some_and(|existing| {
            existing.output.as_deref() != Some(output) || existing.is_error != row.is_error
        });
        if should_update {
            db.update_tool_call_result(&row.id, output, row.is_error)?;
        }
    }

    stats.edges_added +=
        emit_tool_call_edges(db, ctx, &session.tape_id, Some(&session.project_path), &row)?;
    if row.is_error {
        stats.edges_added +=
            emit_tool_result_edges(db, ctx, &session.tape_id, &row.id, row.timestamp)?;
    }
    Ok(())
}

fn value_to_text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

/// Unix milliseconds from a value that may be seconds or milliseconds.
fn normalize_epoch_ms(value: i64) -> i64 {
    if value > 0 && value < 100_000_000_000 {
        value.saturating_mul(1000)
    } else {
        value
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use rusqlite::Connection;
    use serde_json::json;

    use super::*;
    use crate::db::{deterministic_id, SearchFilter};

    fn ctx() -> IngestContext {
        IngestContext {
            author_id: "tester".to_string(),
            machine_id: "test-machine".to_string(),
        }
    }

    fn create_database(path: &Path) -> Connection {
        let conn = Connection::open(path).unwrap();
        conn.execute_batch(
            "
            CREATE TABLE session (
                id TEXT PRIMARY KEY,
                project_id TEXT NOT NULL,
                parent_id TEXT,
                slug TEXT NOT NULL,
                directory TEXT NOT NULL,
                title TEXT NOT NULL,
                time_created INTEGER NOT NULL,
                time_updated INTEGER NOT NULL,
                agent TEXT
            );
            CREATE TABLE message (
                id TEXT PRIMARY KEY,
                session_id TEXT NOT NULL,
                time_created INTEGER NOT NULL,
                time_updated INTEGER NOT NULL,
                data TEXT NOT NULL
            );
            CREATE TABLE part (
                id TEXT PRIMARY KEY,
                message_id TEXT NOT NULL,
                session_id TEXT NOT NULL,
                time_created INTEGER NOT NULL,
                time_updated INTEGER NOT NULL,
                data TEXT NOT NULL
            );
            ",
        )
        .unwrap();
        conn
    }

    fn insert_session(
        conn: &Connection,
        id: &str,
        parent_id: Option<&str>,
        directory: &str,
        agent: Option<&str>,
        time_created: i64,
    ) {
        conn.execute(
            "INSERT INTO session
             (id, project_id, parent_id, slug, directory, title, time_created, time_updated, agent)
             VALUES (?1, 'proj', ?2, ?1, ?3, 'test', ?4, ?4, ?5)",
            rusqlite::params![id, parent_id, directory, time_created, agent],
        )
        .unwrap();
    }

    fn insert_message(
        conn: &Connection,
        id: &str,
        session_id: &str,
        data: Value,
        time_created: i64,
    ) {
        conn.execute(
            "INSERT INTO message (id, session_id, time_created, time_updated, data)
             VALUES (?1, ?2, ?3, ?3, ?4)",
            rusqlite::params![id, session_id, time_created, data.to_string()],
        )
        .unwrap();
    }

    fn insert_part(
        conn: &Connection,
        id: &str,
        message_id: &str,
        session_id: &str,
        data: Value,
        time_created: i64,
    ) {
        conn.execute(
            "INSERT INTO part
             (id, message_id, session_id, time_created, time_updated, data)
             VALUES (?1, ?2, ?3, ?4, ?4, ?5)",
            rusqlite::params![id, message_id, session_id, time_created, data.to_string()],
        )
        .unwrap();
    }

    fn session_id(native: &str) -> String {
        deterministic_session_id(HARNESS, native)
    }

    #[test]
    fn ingests_sessions_messages_tools_and_patches() {
        let dir = tempfile::tempdir().unwrap();
        let project = dir.path().join("project");
        std::fs::create_dir_all(project.join(".git")).unwrap();
        std::fs::write(project.join(".git/HEAD"), "ref: refs/heads/feature/db\n").unwrap();
        std::fs::write(
            project.join(".git/config"),
            "[remote \"origin\"]\n\turl = git@github.com:acme/opencode-demo.git\n",
        )
        .unwrap();
        let project_path = project.to_string_lossy().to_string();

        let db_path = dir.path().join("opencode.db");
        let conn = create_database(&db_path);
        insert_session(
            &conn,
            "sess-parent",
            None,
            &project_path,
            Some("build"),
            1_700_000_000_000,
        );
        insert_session(
            &conn,
            "sess-child",
            Some("sess-parent"),
            &project_path,
            Some("general"),
            1_700_000_001_000,
        );
        insert_session(
            &conn,
            "sess-grand",
            Some("sess-child"),
            &project_path,
            Some("explore"),
            1_700_000_002_000,
        );

        insert_message(
            &conn,
            "msg-u1",
            "sess-parent",
            json!({"role": "user", "time": {"created": 1_700_000_003_000i64}}),
            1_700_000_003_000,
        );
        insert_part(
            &conn,
            "part-u1-a",
            "msg-u1",
            "sess-parent",
            json!({"type": "text", "text": "hello"}),
            1_700_000_003_001,
        );
        insert_part(
            &conn,
            "part-u1-b",
            "msg-u1",
            "sess-parent",
            json!({"type": "text", "text": "world"}),
            1_700_000_003_002,
        );

        insert_message(
            &conn,
            "msg-a1",
            "sess-parent",
            json!({
                "role": "assistant",
                "parentID": "msg-u1",
                "time": {"created": 1_700_000_004_000i64}
            }),
            1_700_000_004_000,
        );
        insert_part(
            &conn,
            "part-a1-reasoning",
            "msg-a1",
            "sess-parent",
            json!({"type": "reasoning", "text": "private-chain-of-thought"}),
            1_700_000_004_001,
        );
        insert_part(
            &conn,
            "part-a1-text",
            "msg-a1",
            "sess-parent",
            json!({"type": "text", "text": "running the tool"}),
            1_700_000_004_002,
        );
        insert_part(
            &conn,
            "part-a1-tool",
            "msg-a1",
            "sess-parent",
            json!({
                "type": "tool",
                "callID": "call_1",
                "tool": "Bash",
                "state": {
                    "status": "completed",
                    "input": {"command": "echo hi"},
                    "output": "hi"
                }
            }),
            1_700_000_004_003,
        );
        insert_part(
            &conn,
            "part-a1-patch",
            "msg-a1",
            "sess-parent",
            json!({
                "type": "patch",
                "hash": "abc",
                "files": [format!("{project_path}/src/patched.rs")]
            }),
            1_700_000_004_004,
        );

        insert_message(
            &conn,
            "msg-a2",
            "sess-parent",
            json!({"role": "assistant", "time": {"created": 1_700_000_005_000i64}}),
            1_700_000_005_000,
        );
        insert_part(
            &conn,
            "part-a2-edit",
            "msg-a2",
            "sess-parent",
            json!({
                "type": "tool",
                "callID": "call_2",
                "tool": "edit",
                "state": {
                    "status": "completed",
                    "input": {"filePath": format!("{project_path}/src/edited.rs")},
                    "output": "updated"
                }
            }),
            1_700_000_005_001,
        );
        insert_part(
            &conn,
            "part-a2-fail",
            "msg-a2",
            "sess-parent",
            json!({
                "type": "tool",
                "callID": "call_3",
                "tool": "Bash",
                "state": {
                    "status": "error",
                    "input": {"command": "false --verbose"},
                    "error": "exit status 1"
                }
            }),
            1_700_000_005_002,
        );
        drop(conn);

        let db = Db::open_in_memory().unwrap();
        let (cursor, stats) = OpenCodeAdapter
            .ingest_file(&db, &db_path, None, &ctx())
            .unwrap();
        assert_eq!(stats.files_scanned, 1);
        assert_eq!(stats.files_updated, 1);
        assert_eq!(stats.sessions_added, 3);
        assert_eq!(stats.messages_added, 3);
        assert_eq!(stats.tool_calls_added, 3);
        assert_eq!(stats.edges_added, 3);
        assert_eq!(cursor.harness, HARNESS);
        assert!(cursor.file_size > 0);

        let parent = db.get_session(&session_id("sess-parent")).unwrap().unwrap();
        assert!(parent.parent_session_id.is_none());
        assert!(parent.root_session_id.is_none());
        assert_eq!(parent.agent_name.as_deref(), Some("build"));
        assert_eq!(parent.project_path, project_path);
        assert_eq!(
            parent.repo_slug.as_deref(),
            Some("github.com/acme/opencode-demo")
        );
        assert_eq!(parent.git_branch.as_deref(), Some("feature/db"));

        let child = db.get_session(&session_id("sess-child")).unwrap().unwrap();
        assert_eq!(
            child.parent_session_id.as_deref(),
            Some(session_id("sess-parent").as_str())
        );
        assert_eq!(
            child.root_session_id.as_deref(),
            Some(session_id("sess-parent").as_str())
        );
        assert_eq!(child.agent_name.as_deref(), Some("general"));

        let grand = db.get_session(&session_id("sess-grand")).unwrap().unwrap();
        assert_eq!(
            grand.parent_session_id.as_deref(),
            Some(session_id("sess-child").as_str())
        );
        assert_eq!(
            grand.root_session_id.as_deref(),
            Some(session_id("sess-parent").as_str())
        );

        let messages = db.messages_for_session(&session_id("sess-parent")).unwrap();
        assert_eq!(messages.len(), 3);
        let user = messages
            .iter()
            .find(|message| message.id == message_id(HARNESS, "sess-parent", "msg-u1"))
            .unwrap();
        assert_eq!(user.content, "hello\nworld");
        assert_eq!(user.role, "user");
        let assistant = messages
            .iter()
            .find(|message| message.id == message_id(HARNESS, "sess-parent", "msg-a1"))
            .unwrap();
        assert_eq!(assistant.content, "running the tool");
        assert!(!assistant.content.contains("private-chain-of-thought"));
        assert_eq!(
            assistant.parent_id.as_deref(),
            Some(message_id(HARNESS, "sess-parent", "msg-u1").as_str())
        );
        let reasoning_hits = db
            .search(&SearchFilter {
                query: "private chain thought".to_string(),
                ..Default::default()
            })
            .unwrap();
        assert!(reasoning_hits.is_empty());

        let bash = db
            .get_tool_call(&tool_call_id(HARNESS, "sess-parent", "call_1"))
            .unwrap()
            .unwrap();
        assert_eq!(bash.name, "Bash");
        assert_eq!(bash.output.as_deref(), Some("hi"));
        assert!(!bash.is_error);
        assert_eq!(bash.args["command"], "echo hi");

        let failed = db
            .get_tool_call(&tool_call_id(HARNESS, "sess-parent", "call_3"))
            .unwrap()
            .unwrap();
        assert!(failed.is_error);
        assert_eq!(failed.output.as_deref(), Some("exit status 1"));

        let edges = db.get_edges_for_src(&session_id("sess-parent")).unwrap();
        let touched: HashSet<&str> = edges
            .iter()
            .filter(|edge| edge.rel == "touched_file")
            .map(|edge| edge.dst_id.as_str())
            .collect();
        assert!(touched.contains("src/patched.rs"));
        assert!(touched.contains("src/edited.rs"));
        let failed_cmds: HashSet<&str> = edges
            .iter()
            .filter(|edge| edge.rel == "failed_cmd")
            .map(|edge| edge.dst_id.as_str())
            .collect();
        assert!(failed_cmds.contains("false --verbose"));
    }

    #[test]
    fn self_parent_id_is_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("opencode.db");
        let conn = create_database(&db_path);
        insert_session(&conn, "sess-self", None, "", None, 1_700_000_000_000);
        insert_message(
            &conn,
            "msg-self",
            "sess-self",
            json!({
                "role": "assistant",
                "parentID": "msg-self",
                "time": {"created": 1_700_000_001_000i64}
            }),
            1_700_000_001_000,
        );
        insert_part(
            &conn,
            "part-self",
            "msg-self",
            "sess-self",
            json!({"type": "text", "text": "synthetic init"}),
            1_700_000_001_001,
        );
        drop(conn);

        let db = Db::open_in_memory().unwrap();
        OpenCodeAdapter
            .ingest_file(&db, &db_path, None, &ctx())
            .unwrap();
        let messages = db.messages_for_session(&session_id("sess-self")).unwrap();
        assert_eq!(messages.len(), 1);
        assert!(messages[0].parent_id.is_none());
    }

    #[test]
    fn cursor_skips_unchanged_database_and_updates_tool_results() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("opencode.db");
        let conn = create_database(&db_path);
        insert_session(&conn, "sess-cursor", None, "", None, 1_700_000_000_000);
        insert_message(
            &conn,
            "msg-1",
            "sess-cursor",
            json!({"role": "assistant", "time": {"created": 1_700_000_001_000i64}}),
            1_700_000_001_000,
        );
        insert_part(
            &conn,
            "part-tool",
            "msg-1",
            "sess-cursor",
            json!({
                "type": "tool",
                "callID": "call-running",
                "tool": "Bash",
                "state": {"status": "running", "input": {"command": "sleep 1"}}
            }),
            1_700_000_001_001,
        );

        let db = Db::open_in_memory().unwrap();
        let (cursor, first) = OpenCodeAdapter
            .ingest_file(&db, &db_path, None, &ctx())
            .unwrap();
        assert_eq!(first.messages_added, 1);
        assert_eq!(first.tool_calls_added, 1);
        let call_id = tool_call_id(HARNESS, "sess-cursor", "call-running");
        assert!(db
            .get_tool_call(&call_id)
            .unwrap()
            .unwrap()
            .output
            .is_none());

        let (_, second) = OpenCodeAdapter
            .ingest_file(&db, &db_path, Some(&cursor), &ctx())
            .unwrap();
        assert_eq!(second.files_scanned, 1);
        assert_eq!(second.files_updated, 0);
        assert_eq!(second.messages_added, 0);
        assert_eq!(second.tool_calls_added, 0);

        // Let mtime advance, then finish the tool and append a new message.
        std::thread::sleep(Duration::from_millis(5));
        conn.execute(
            "UPDATE part SET data = ?1 WHERE id = 'part-tool'",
            [json!({
                "type": "tool",
                "callID": "call-running",
                "tool": "Bash",
                "state": {
                    "status": "completed",
                    "input": {"command": "sleep 1"},
                    "output": "finished"
                }
            })
            .to_string()],
        )
        .unwrap();
        insert_message(
            &conn,
            "msg-2",
            "sess-cursor",
            json!({"role": "assistant", "time": {"created": 1_700_000_002_000i64}}),
            1_700_000_002_000,
        );
        insert_part(
            &conn,
            "part-text-2",
            "msg-2",
            "sess-cursor",
            json!({"type": "text", "text": "appended later"}),
            1_700_000_002_001,
        );
        drop(conn);

        let (third_cursor, third) = OpenCodeAdapter
            .ingest_file(&db, &db_path, Some(&cursor), &ctx())
            .unwrap();
        assert_eq!(third.files_updated, 1);
        assert_eq!(third.messages_added, 1);
        assert_eq!(third.tool_calls_added, 0);
        assert_eq!(
            db.get_tool_call(&call_id)
                .unwrap()
                .unwrap()
                .output
                .as_deref(),
            Some("finished")
        );
        let messages = db.messages_for_session(&session_id("sess-cursor")).unwrap();
        assert!(messages
            .iter()
            .any(|message| message.content == "appended later"));
        assert_ne!(third_cursor.file_size, 0);

        let (_, fourth) = OpenCodeAdapter
            .ingest_file(&db, &db_path, Some(&third_cursor), &ctx())
            .unwrap();
        assert_eq!(fourth.files_updated, 0);
        assert_eq!(fourth.messages_added, 0);
    }

    #[test]
    fn wal_bytes_are_part_of_the_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("opencode.db");
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch("PRAGMA journal_mode = WAL;").unwrap();
        conn.execute_batch(
            "
            CREATE TABLE session (
                id TEXT PRIMARY KEY,
                project_id TEXT NOT NULL,
                parent_id TEXT,
                slug TEXT NOT NULL,
                directory TEXT NOT NULL,
                title TEXT NOT NULL,
                time_created INTEGER NOT NULL,
                time_updated INTEGER NOT NULL,
                agent TEXT
            );
            CREATE TABLE message (
                id TEXT PRIMARY KEY,
                session_id TEXT NOT NULL,
                time_created INTEGER NOT NULL,
                time_updated INTEGER NOT NULL,
                data TEXT NOT NULL
            );
            CREATE TABLE part (
                id TEXT PRIMARY KEY,
                message_id TEXT NOT NULL,
                session_id TEXT NOT NULL,
                time_created INTEGER NOT NULL,
                time_updated INTEGER NOT NULL,
                data TEXT NOT NULL
            );
            ",
        )
        .unwrap();
        insert_session(&conn, "sess-wal", None, "", None, 1_700_000_000_000);
        insert_message(
            &conn,
            "msg-wal",
            "sess-wal",
            json!({"role": "user"}),
            1_700_000_001_000,
        );
        insert_part(
            &conn,
            "part-wal",
            "msg-wal",
            "sess-wal",
            json!({"type": "text", "text": "from wal"}),
            1_700_000_001_001,
        );

        // Keep the writer open so SQLite leaves the WAL sidecar in place.
        let wal = wal_path(&db_path);
        assert!(wal.is_file(), "WAL sidecar should exist");

        let db = Db::open_in_memory().unwrap();
        let (cursor, stats) = OpenCodeAdapter
            .ingest_file(&db, &db_path, None, &ctx())
            .unwrap();
        assert_eq!(stats.messages_added, 1);
        let main_size = std::fs::metadata(&db_path).unwrap().len() as i64;
        let wal_size = std::fs::metadata(&wal).unwrap().len() as i64;
        assert_eq!(cursor.file_size, main_size + wal_size);
        assert!(wal_size > 0);
        drop(conn);
    }

    #[test]
    fn discovers_only_existing_database() {
        let dir = tempfile::tempdir().unwrap();
        let config = Config {
            harness_paths: crate::config::HarnessPaths {
                opencode_dir: Some(dir.path().join("missing")),
                ..Default::default()
            },
            ..Config::default()
        };
        assert!(OpenCodeAdapter.discover_files(&config).is_empty());

        std::fs::create_dir_all(dir.path().join("opencode")).unwrap();
        std::fs::write(dir.path().join("opencode/opencode.db"), "").unwrap();
        let config = Config {
            harness_paths: crate::config::HarnessPaths {
                opencode_dir: Some(dir.path().join("opencode")),
                ..Default::default()
            },
            ..Config::default()
        };
        assert_eq!(
            OpenCodeAdapter.discover_files(&config),
            vec![dir.path().join("opencode/opencode.db")]
        );
    }

    #[test]
    fn normalizes_seconds_and_milliseconds() {
        assert_eq!(normalize_epoch_ms(1_700_000_000), 1_700_000_000_000);
        assert_eq!(normalize_epoch_ms(1_700_000_000_123), 1_700_000_000_123);
        assert_eq!(normalize_epoch_ms(0), 0);
    }

    #[test]
    fn deterministic_ids_are_stable_across_ingests() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("opencode.db");
        let conn = create_database(&db_path);
        insert_session(&conn, "sess-stable", None, "", None, 1_700_000_000_000);
        insert_message(
            &conn,
            "msg-stable",
            "sess-stable",
            json!({"role": "user"}),
            1_700_000_001_000,
        );
        insert_part(
            &conn,
            "part-stable",
            "msg-stable",
            "sess-stable",
            json!({"type": "text", "text": "stable"}),
            1_700_000_001_001,
        );
        drop(conn);

        let db = Db::open_in_memory().unwrap();
        let (_, first) = OpenCodeAdapter
            .ingest_file(&db, &db_path, None, &ctx())
            .unwrap();
        let (_, second) = OpenCodeAdapter
            .ingest_file(&db, &db_path, None, &ctx())
            .unwrap();
        assert_eq!(first.messages_added, 1);
        assert_eq!(second.sessions_added, 0);
        assert_eq!(second.messages_added, 0);
        assert_eq!(second.tool_calls_added, 0);
        assert_eq!(
            message_id(HARNESS, "sess-stable", "msg-stable"),
            deterministic_id("message", &format!("{HARNESS}:sess-stable:msg-stable"))
        );
    }
}
