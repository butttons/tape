//! SQLite storage layer for tape.
//!
//! Layout:
//!   * [`Db`] owns a single `rusqlite::Connection`.
//!   * Row structs ([`SessionRow`], [`MessageRow`], ...) are plain serde types
//!     that are also pushed to / pulled from remote object storage verbatim.
//!   * All query helpers live in [`queries`] and are re-exported here.
//!
//! Time units: every `*_at`, `timestamp`, `started_at` and `created_at` field is
//! Unix epoch **milliseconds** (UTC). Use `chrono::Utc::now().timestamp_millis()`.

pub mod queries;

pub use queries::*;

use std::fs;
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result};
use rusqlite::{Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The schema, applied on every read-write open (all statements are IF NOT EXISTS).
pub const SCHEMA: &str = include_str!("schema.sql");

/// A handle to the tape memory database.
pub struct Db {
    conn: Connection,
    max_tool_output_bytes: usize,
}

impl std::fmt::Debug for Db {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Db").finish_non_exhaustive()
    }
}

impl Db {
    /// Open (creating if needed) a read-write database at `path`.
    ///
    /// Creates parent directories, sets WAL mode and a 5s busy timeout, then
    /// applies [`SCHEMA`] idempotently.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)
                    .with_context(|| format!("creating database directory {}", parent.display()))?;
            }
        }
        let conn = Connection::open(path)
            .with_context(|| format!("opening database {}", path.display()))?;
        Self::init(conn).with_context(|| format!("initialising database {}", path.display()))
    }

    /// Open a private in-memory database (tests only).
    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        Self::init(conn)
    }

    /// Open an existing database read-only.
    ///
    /// Used by `tape sql`; writes fail at prepare/execute time.
    pub fn open_read_only(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let conn = Connection::open_with_flags(path, flags)
            .with_context(|| format!("opening database {} read-only", path.display()))?;
        conn.busy_timeout(Duration::from_millis(5000))?;
        Ok(Self {
            conn,
            max_tool_output_bytes: crate::config::DEFAULT_MAX_TOOL_OUTPUT_BYTES,
        })
    }

    fn init(conn: Connection) -> Result<Self> {
        conn.busy_timeout(Duration::from_millis(5000))?;
        // journal_mode returns a row, so it cannot go through execute().
        // In-memory databases answer "memory" instead of "wal"; both are fine.
        let _mode: String = conn.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
        conn.execute_batch(SCHEMA)?;
        Self::migrate(&conn)?;
        Ok(Self {
            conn,
            max_tool_output_bytes: crate::config::DEFAULT_MAX_TOOL_OUTPUT_BYTES,
        })
    }

    fn migrate(conn: &Connection) -> Result<()> {
        let table_has_expires = Self::has_column(conn, "notes", "expires_at")?;
        if !table_has_expires {
            conn.execute_batch("ALTER TABLE notes ADD COLUMN expires_at INTEGER;")?;
        }
        let view_has_expires = Self::has_column(conn, "active_notes", "expires_at")?;
        if !view_has_expires {
            conn.execute_batch(
                "DROP VIEW IF EXISTS active_notes;
                 CREATE VIEW active_notes AS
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
                   AND NOT EXISTS (SELECT 1 FROM notes s WHERE s.supersedes_id = n.id);",
            )?;
        }
        Ok(())
    }

    fn has_column(conn: &Connection, table: &str, column: &str) -> Result<bool> {
        let sql = format!("PRAGMA table_info({table})");
        let mut stmt = conn.prepare(&sql)?;
        let cols = stmt
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(cols.iter().any(|c| c == column))
    }

    /// Override the maximum byte length stored for `tool_calls.output`.
    /// `0` disables truncation (unlimited).
    pub fn with_max_tool_output_bytes(mut self, max_bytes: usize) -> Self {
        self.max_tool_output_bytes = max_bytes;
        self
    }

    /// Set the maximum byte length stored for `tool_calls.output`.
    /// `0` disables truncation (unlimited).
    pub fn set_max_tool_output_bytes(&mut self, max_bytes: usize) {
        self.max_tool_output_bytes = max_bytes;
    }

    /// Current maximum byte length stored for `tool_calls.output` (`0` = unlimited).
    pub fn max_tool_output_bytes(&self) -> usize {
        self.max_tool_output_bytes
    }

    /// Escape hatch for code that needs the raw connection (sync, migrations).
    pub fn conn(&self) -> &Connection {
        &self.conn
    }
}

// ---------------------------------------------------------------------------
// Row types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionRow {
    pub id: String,
    pub parent_session_id: Option<String>,
    pub root_session_id: Option<String>,
    pub parent_tool_call_id: Option<String>,
    pub agent_name: Option<String>,
    pub harness: String,
    pub native_id: Option<String>,
    pub repo_slug: Option<String>,
    pub project_path: String,
    pub git_branch: Option<String>,
    pub author_id: String,
    pub machine_id: String,
    pub started_at: i64,
    pub meta: Option<Value>,
    /// First user message snippet, populated only by `list_sessions`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_user_preview: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MessageRow {
    pub id: String,
    pub session_id: String,
    pub parent_id: Option<String>,
    pub role: String,
    pub content: String,
    pub author_id: String,
    pub machine_id: String,
    pub timestamp: i64,
    pub meta: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolCallRow {
    pub id: String,
    pub session_id: String,
    pub message_id: String,
    pub name: String,
    pub args: Value,
    pub output: Option<String>,
    pub is_error: bool,
    pub author_id: String,
    pub machine_id: String,
    pub timestamp: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NoteRow {
    pub id: String,
    pub content: String,
    pub scope: String,
    pub repo_slug: Option<String>,
    pub source_msg_id: Option<String>,
    pub supersedes_id: Option<String>,
    pub is_tombstone: bool,
    pub author_id: String,
    pub machine_id: String,
    pub created_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EdgeRow {
    pub id: String,
    pub src_id: String,
    pub rel: String,
    pub dst_id: String,
    pub scope: String,
    pub author_id: String,
    pub machine_id: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestCursor {
    pub file_path: String,
    pub harness: String,
    pub byte_offset: i64,
    pub file_size: i64,
    pub mtime_ns: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PushCursor {
    pub remote_name: String,
    pub table_name: String,
    pub last_rowid: i64,
    pub last_seq: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PullCursor {
    pub remote_name: String,
    pub prefix: String,
    pub last_segment_key: String,
    pub updated_at: i64,
}

/// One ranked search result.
///
/// `kind` is one of [`KIND_MESSAGE`], [`KIND_TOOL_CALL`], [`KIND_NOTE`].
/// For notes, `session_id` and `root_session_id` are `None`.
/// `role_or_name` is the message role or the tool name (note scope for notes).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchHit {
    pub kind: String,
    pub id: String,
    pub session_id: Option<String>,
    pub root_session_id: Option<String>,
    pub repo_slug: Option<String>,
    pub author_id: String,
    pub role_or_name: String,
    pub timestamp: i64,
    pub snippet: String,
}

/// Filters for `tape list`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ListSessionsFilter {
    /// Match a full `repo_slug` or its trailing segment (`repo` matches
    /// `github.com/org/repo`).
    pub repo: Option<String>,
    pub harness: Option<String>,
    /// Include child / subagent sessions (default: roots only).
    pub all: bool,
    /// Show one session tree: the given session, its root and every row sharing
    /// that root. Ordering switches to oldest-first.
    pub tree_session_id: Option<String>,
    pub limit: Option<usize>,
}

/// Filters for `tape search`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchFilter {
    pub query: String,
    pub include_tools: bool,
    pub repo: Option<String>,
    pub author: Option<String>,
    pub limit: Option<usize>,
    /// Exclude message/tool hits from child/subagent sessions (notes still appear).
    pub roots_only: bool,
    /// Deduplicate non-note hits by `coalesce(root_session_id, session_id)`.
    ///
    /// Defaults to `true`; set to `false` for `--no-dedupe`.
    pub dedupe_trees: bool,
}

/// One session that touched a requested file (via `touched_file` edges).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileHistoryEntry {
    pub session_id: String,
    pub started_at: i64,
    pub harness: String,
    pub repo_slug: Option<String>,
    pub git_branch: Option<String>,
    pub matched_files: Vec<String>,
    pub first_user_message: Option<String>,
}

/// Filters for `tape history`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FileHistoryFilter {
    pub file: String,
    pub repo: Option<String>,
    pub limit: Option<usize>,
}

/// One past session that hit a similar error or failed command.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiagnoseEntry {
    pub session_id: String,
    pub timestamp: i64,
    pub harness: String,
    pub repo_slug: Option<String>,
    pub tool_name: Option<String>,
    pub failure_snippet: String,
    pub resolution_snippet: Option<String>,
}

/// Filters for `tape diagnose`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DiagnoseFilter {
    pub query: String,
    pub repo: Option<String>,
    pub limit: Option<usize>,
}

impl Default for SearchFilter {
    fn default() -> Self {
        Self {
            query: String::new(),
            include_tools: false,
            repo: None,
            author: None,
            limit: None,
            roots_only: false,
            dedupe_trees: true,
        }
    }
}

/// Bundle returned by [`Db::get_session_with_data`]:
/// `(session, messages, tool_calls, edges)`.
pub type SessionBundle = (SessionRow, Vec<MessageRow>, Vec<ToolCallRow>, Vec<EdgeRow>);

/// Result of `tape get <id>`: the exact item plus conversational context.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct GetResult {
    /// One of `message`, `tool_call`, `session`, `note`.
    pub kind: String,
    pub id: String,
    pub message: Option<MessageRow>,
    pub tool_call: Option<ToolCallRow>,
    pub session: Option<SessionRow>,
    pub note: Option<NoteRow>,
    /// Conversation window around the hit, **including** the hit itself,
    /// oldest first. Empty when `around == 0` and the hit is not a session.
    pub around: Vec<MessageRow>,
    /// Tool calls belonging to the messages in `around` (or the whole session).
    pub tool_calls: Vec<ToolCallRow>,
}

impl GetResult {
    pub fn new(kind: &str, id: impl Into<String>) -> Self {
        Self {
            kind: kind.to_string(),
            id: id.into(),
            ..Default::default()
        }
    }
}
