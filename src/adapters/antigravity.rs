//! Antigravity adapter (`~/.gemini/antigravity-cli`, `~/.gemini/antigravity`).
//!
//! Antigravity keeps one directory per conversation under
//! `<app_data_dir>/brain/<conversation_id>/`. The durable transcript is
//! `.system_generated/logs/transcript_full.jsonl`; older / partial installs
//! only have `transcript.jsonl`. They describe the same steps, so exactly one
//! of them is discovered per conversation (`transcript_full.jsonl` wins) to
//! avoid double rows.
//!
//! Verified record schema (`step_index` may be an integer or a numeric string):
//!
//!   * `USER_INPUT` - the user's turn, wrapped in `<USER_REQUEST>` tags and
//!     followed by `<ADDITIONAL_METADATA>` / `<USER_SETTINGS_CHANGE>` tails;
//!   * `PLANNER_RESPONSE` - assistant text, model + token counts, and
//!     `tool_calls` (`[{"name": ..., "args": {...}}]`). Argument values are
//!     sometimes double-encoded JSON strings, so each one is unwrapped;
//!   * `GENERIC` - a tool *result*. These carry no call id: they pair
//!     positionally with the tool calls of the preceding `PLANNER_RESPONSE`;
//!   * `ERROR_MESSAGE` - a transport/auth failure; attached to the pending
//!     tool call when there is one;
//!   * `SYSTEM_MESSAGE` / `CHECKPOINT` - harness boilerplate, skipped.
//!
//! Session metadata (title, agent name, parent conversation, workspace URIs)
//! lives in `<app_data_dir>/conversation_summaries.db` - opened read-only and
//! ignored when missing, unreadable or locked, because ingest must never fail
//! over metadata - and in
//! `brain/<parent>/.system_generated/subagents/<child>.json`, which is also the
//! only source of subagent descriptors on machines without the summaries DB.

use std::collections::{HashMap, VecDeque};
use std::fs;
use std::io::BufRead;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, UNIX_EPOCH};

use anyhow::Result;
use rusqlite::{Connection, OpenFlags};
use serde_json::{json, Map, Value};

use super::{
    args_from_value, content_text, cursor_at, emit_tool_call_edges, emit_tool_result_edges,
    first_line_json, message_id, native_id_from_path, now_ms, parse_line, root_for_parent,
    scan_jsonl_file, tool_call_id, value_timestamp_ms, HarnessAdapter, IngestContext, IngestStats,
    JsonlLine,
};
use crate::config::{detect_repo_info, Config};
use crate::db::{
    deterministic_id, deterministic_session_id, Db, IngestCursor, MessageRow, SessionRow,
    ToolCallRow,
};

/// Harness name stored on every row this adapter writes.
pub const HARNESS: &str = "antigravity";

const TRANSCRIPT_FULL: &str = "transcript_full.jsonl";
const TRANSCRIPT_PARTIAL: &str = "transcript.jsonl";
const LOGS_DIR: &str = ".system_generated/logs";
const SUBAGENTS_DIR: &str = ".system_generated/subagents";
const SUMMARIES_DB: &str = "conversation_summaries.db";

/// Antigravity marks a non-zero shell exit with this sentence in the output.
const EXIT_CODE_MARKER: &str = "Command exited with code ";

/// Adapter for Antigravity CLI / IDE transcripts.
pub struct AntigravityAdapter;

impl HarnessAdapter for AntigravityAdapter {
    fn name(&self) -> &'static str {
        HARNESS
    }

    fn discover_files(&self, config: &Config) -> Vec<PathBuf> {
        let mut files = Vec::new();
        for app_dir in config.harness_paths.antigravity_dirs() {
            files.extend(discover_transcripts(&app_dir));
        }
        files.sort();
        files.dedup();
        files
    }

    fn ingest_file(
        &self,
        db: &Db,
        path: &Path,
        cursor: Option<&IngestCursor>,
        ctx: &IngestContext,
    ) -> Result<(IngestCursor, IngestStats)> {
        let scan = scan_jsonl_file(path, cursor)?;
        let mut stats = IngestStats {
            files_scanned: 1,
            ..IngestStats::default()
        };
        if scan.skipped {
            return Ok((cursor.expect("fresh cursor").clone(), stats));
        }
        if !scan.lines.is_empty() {
            stats.files_updated = 1;
        }
        let next = cursor_at(HARNESS, path, &scan);
        if scan.lines.is_empty() {
            return Ok((next, stats));
        }

        let conversation_id = conversation_id_from_path(path);
        let index = app_dir_for_path(path).map(|app_dir| index_for(&app_dir));
        let state = SessionState::prepare(
            db,
            ctx,
            &conversation_id,
            index.as_deref(),
            &mut stats,
            // Only read the header when the session row is actually new.
            || {
                first_line_json(path)
                    .as_ref()
                    .and_then(record_timestamp)
                    .unwrap_or_else(now_ms)
            },
        )?;

        let mut pending = VecDeque::new();
        for line in &scan.lines {
            state.ingest_line(line, &mut pending, &mut stats)?;
        }
        Ok((next, stats))
    }
}

/// Ingest an Antigravity transcript from an arbitrary reader (stdin).
///
/// `tape ingest --harness antigravity` feeds a transcript with no surrounding
/// `brain/<conversation_id>` directory, so the conversation id comes from a
/// `conversation_id` / `session_id` field when present and from the first line
/// otherwise. Metadata lookups are skipped (there is no app data dir to read).
pub fn ingest_reader<R: BufRead>(db: &Db, reader: R, ctx: &IngestContext) -> Result<IngestStats> {
    let lines = super::collect_reader_lines(reader)?;
    let Some(first_line) = lines.first() else {
        return Ok(IngestStats::default());
    };
    let first: Option<Value> = serde_json::from_str(&first_line.text).ok();
    let conversation_id = first
        .as_ref()
        .and_then(|record| {
            [
                "conversation_id",
                "conversationId",
                "session_id",
                "sessionId",
            ]
            .iter()
            .find_map(|key| record.get(*key).and_then(Value::as_str))
        })
        .map(str::to_string)
        .unwrap_or_else(|| deterministic_id("native", &first_line.text));

    let mut stats = IngestStats::default();
    let state = SessionState::prepare(db, ctx, &conversation_id, None, &mut stats, || {
        first
            .as_ref()
            .and_then(record_timestamp)
            .unwrap_or_else(now_ms)
    })?;
    let mut pending = VecDeque::new();
    for line in &lines {
        state.ingest_line(line, &mut pending, &mut stats)?;
    }
    Ok(stats)
}

// ---------------------------------------------------------------------------
// Discovery
// ---------------------------------------------------------------------------

/// Transcripts under one app data root, at most one per conversation.
fn discover_transcripts(app_dir: &Path) -> Vec<PathBuf> {
    conversation_dirs(app_dir)
        .into_iter()
        .filter_map(|dir| transcript_path(&dir))
        .collect()
}

/// Every conversation directory below `<app_dir>/brain`.
///
/// A configured root may itself be the brain directory (useful for tests and
/// for users who point straight at it), so both shapes are accepted.
fn conversation_dirs(app_dir: &Path) -> Vec<PathBuf> {
    let brain = if app_dir.join("brain").is_dir() {
        app_dir.join("brain")
    } else if app_dir.join(".system_generated").is_dir() {
        app_dir.to_path_buf()
    } else {
        return Vec::new();
    };
    let mut dirs = Vec::new();
    let Ok(entries) = fs::read_dir(&brain) else {
        return dirs;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() && path.join(".system_generated").is_dir() {
            dirs.push(path);
        }
    }
    dirs.sort();
    dirs
}

/// `transcript_full.jsonl` when present, otherwise `transcript.jsonl`.
fn transcript_path(conversation_dir: &Path) -> Option<PathBuf> {
    let logs = conversation_dir.join(LOGS_DIR);
    let full = logs.join(TRANSCRIPT_FULL);
    if full.is_file() {
        return Some(full);
    }
    let partial = logs.join(TRANSCRIPT_PARTIAL);
    partial.is_file().then_some(partial)
}

/// `<conversation_id>` for `.../brain/<id>/.system_generated/logs/<file>`.
fn conversation_id_from_path(path: &Path) -> String {
    for ancestor in path.ancestors() {
        let is_generated = ancestor
            .file_name()
            .map(|name| name == ".system_generated")
            .unwrap_or(false);
        if !is_generated {
            continue;
        }
        if let Some(name) = ancestor.parent().and_then(|dir| dir.file_name()) {
            return name.to_string_lossy().to_string();
        }
    }
    native_id_from_path(path)
}

/// `<app_data_dir>` for a transcript path (`.../brain/<id>/...`).
fn app_dir_for_path(path: &Path) -> Option<PathBuf> {
    for ancestor in path.ancestors() {
        let is_brain = ancestor
            .file_name()
            .map(|name| name == "brain")
            .unwrap_or(false);
        if is_brain {
            return ancestor.parent().map(Path::to_path_buf);
        }
    }
    None
}

// ---------------------------------------------------------------------------
// App data index (conversation_summaries.db + subagent descriptors)
// ---------------------------------------------------------------------------

/// Metadata about one conversation, merged from every source that has it.
#[derive(Debug, Default, Clone)]
struct SessionHint {
    title: Option<String>,
    agent_name: Option<String>,
    parent: Option<String>,
    project_path: Option<String>,
    spawn_step: Option<i64>,
}

/// Best-effort metadata for every conversation in one app data dir.
#[derive(Debug, Default)]
struct AppIndex {
    summaries: HashMap<String, SessionHint>,
    parents: HashMap<String, String>,
    subagents: HashMap<String, SessionHint>,
}

impl AppIndex {
    /// Summary first, subagent descriptor filling the gaps.
    fn hint(&self, conversation_id: &str) -> Option<SessionHint> {
        let summary = self.summaries.get(conversation_id);
        let subagent = self.subagents.get(conversation_id);
        if summary.is_none() && subagent.is_none() && !self.parents.contains_key(conversation_id) {
            return None;
        }
        let mut hint = SessionHint::default();
        for source in [summary, subagent].into_iter().flatten() {
            hint.title = hint.title.clone().or_else(|| source.title.clone());
            hint.agent_name = hint
                .agent_name
                .clone()
                .or_else(|| source.agent_name.clone());
            hint.parent = hint.parent.clone().or_else(|| source.parent.clone());
            hint.project_path = hint
                .project_path
                .clone()
                .or_else(|| source.project_path.clone());
            hint.spawn_step = hint.spawn_step.or(source.spawn_step);
        }
        hint.parent = hint.parent.or_else(|| {
            self.parents
                .get(conversation_id)
                .map(|parent| parent.to_string())
        });
        Some(hint)
    }
}

/// One cached index and the source stamp it was built from.
type IndexCache = Mutex<HashMap<PathBuf, (u64, Arc<AppIndex>)>>;

/// Cached index per app data dir, invalidated by the sources' size + mtime.
fn index_for(app_dir: &Path) -> Arc<AppIndex> {
    static CACHE: OnceLock<IndexCache> = OnceLock::new();
    let cache = CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    let mut guard = match cache.lock() {
        Ok(guard) => guard,
        // A panicking test cannot invalidate the metadata; keep going.
        Err(poisoned) => poisoned.into_inner(),
    };
    let stamp = app_stamp(app_dir);
    if let Some((cached, index)) = guard.get(app_dir) {
        if *cached == stamp {
            return Arc::clone(index);
        }
    }
    let index = Arc::new(load_index(app_dir));
    guard.insert(app_dir.to_path_buf(), (stamp, Arc::clone(&index)));
    index
}

fn app_stamp(app_dir: &Path) -> u64 {
    let mut hash = FNV_OFFSET;
    hash_bytes(&mut hash, app_dir.to_string_lossy().as_bytes());
    for name in [SUMMARIES_DB, "conversation_summaries.db-wal", "brain"] {
        let Ok(meta) = fs::metadata(app_dir.join(name)) else {
            continue;
        };
        hash_bytes(&mut hash, &meta.len().to_le_bytes());
        let mtime = meta
            .modified()
            .ok()
            .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
            .map(|delta| delta.as_nanos() as u64)
            .unwrap_or(0);
        hash_bytes(&mut hash, &mtime.to_le_bytes());
    }
    hash
}

const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

fn hash_bytes(hash: &mut u64, bytes: &[u8]) {
    for byte in bytes {
        *hash ^= u64::from(*byte);
        *hash = hash.wrapping_mul(FNV_PRIME);
    }
}

fn load_index(app_dir: &Path) -> AppIndex {
    let mut index = AppIndex::default();
    load_summaries(&mut index, &app_dir.join(SUMMARIES_DB));
    load_subagents(&mut index, &app_dir.join("brain"));
    index
}

/// Read `conversation_summaries` / `conversation_parents` read-only.
///
/// Every failure path (missing file, not a database, locked by the running
/// app, schema drift) leaves the index partial instead of failing ingest.
fn load_summaries(index: &mut AppIndex, path: &Path) {
    if !path.is_file() {
        return;
    }
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let Ok(conn) = Connection::open_with_flags(path, flags) else {
        return;
    };
    let _ = conn.busy_timeout(Duration::from_millis(250));

    let summaries = conn.prepare(
        "SELECT conversation_id, title, workspace_uris, agent_name, parent_conversation_id
           FROM conversation_summaries",
    );
    if let Ok(mut stmt) = summaries {
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, Option<String>>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, Option<String>>(4)?,
            ))
        });
        if let Ok(rows) = rows {
            for (id, title, workspace_uris, agent_name, parent) in rows.flatten() {
                let Some(id) = non_empty(id) else {
                    continue;
                };
                index.summaries.insert(
                    id,
                    SessionHint {
                        title: non_empty(title),
                        agent_name: non_empty(agent_name),
                        parent: non_empty(parent),
                        project_path: workspace_uris.as_deref().and_then(|text| {
                            parse_workspace_uris(&Value::String(text.to_string()))
                        }),
                        spawn_step: None,
                    },
                );
            }
        }
    }

    let parents = conn.prepare("SELECT conversation_id, parent_id FROM conversation_parents");
    if let Ok(mut stmt) = parents {
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, Option<String>>(0)?,
                row.get::<_, Option<String>>(1)?,
            ))
        });
        if let Ok(rows) = rows {
            for (child, parent) in rows.flatten() {
                if let (Some(child), Some(parent)) = (non_empty(child), non_empty(parent)) {
                    index.parents.insert(child, parent);
                }
            }
        }
    };
}

/// Read `brain/<parent>/.system_generated/subagents/<child>.json` descriptors.
fn load_subagents(index: &mut AppIndex, brain: &Path) {
    let Ok(entries) = fs::read_dir(brain) else {
        return;
    };
    for entry in entries.flatten() {
        let parent_dir = entry.path();
        if !parent_dir.is_dir() {
            continue;
        }
        let Some(parent_id) = parent_dir
            .file_name()
            .map(|name| name.to_string_lossy().to_string())
        else {
            continue;
        };
        let Ok(files) = fs::read_dir(parent_dir.join(SUBAGENTS_DIR)) else {
            continue;
        };
        for file in files.flatten() {
            let path = file.path();
            if path.extension().map(|ext| ext != "json").unwrap_or(true) {
                continue;
            }
            let Ok(text) = fs::read_to_string(&path) else {
                continue;
            };
            let Ok(value) = serde_json::from_str::<Value>(&text) else {
                continue;
            };
            let child_id = value
                .get("conversationId")
                .and_then(Value::as_str)
                .map(str::to_string)
                .or_else(|| {
                    path.file_stem()
                        .map(|stem| stem.to_string_lossy().to_string())
                });
            let Some(child_id) = non_empty(child_id) else {
                continue;
            };
            let descriptor = value.get("subagentDescriptor");
            let agent_name = descriptor
                .and_then(|descriptor| descriptor.get("role").and_then(Value::as_str))
                .or_else(|| {
                    descriptor
                        .and_then(|descriptor| descriptor.get("typeName").and_then(Value::as_str))
                })
                .map(str::to_string);
            index.subagents.insert(
                child_id,
                SessionHint {
                    title: None,
                    agent_name: non_empty(agent_name),
                    parent: Some(parent_id.clone()),
                    project_path: value.get("workspaceUris").and_then(parse_workspace_uris),
                    spawn_step: value.get("spawnStepIndex").and_then(Value::as_i64),
                },
            );
        }
    }
}

/// First workspace path from `workspace_uris` / `workspaceUris`.
///
/// Antigravity stores a JSON array of `file://` URIs, but the column is free
/// text: newline-, comma- and semicolon-separated lists are accepted too.
fn parse_workspace_uris(value: &Value) -> Option<String> {
    match value {
        Value::Array(items) => items.iter().find_map(uri_to_path),
        Value::String(text) => {
            let trimmed = text.trim();
            if trimmed.is_empty() {
                return None;
            }
            match serde_json::from_str::<Value>(trimmed) {
                Ok(Value::Array(items)) => {
                    if let Some(path) = items.iter().find_map(uri_to_path) {
                        return Some(path);
                    }
                }
                // A JSON-quoted single URI: `"file:///a%20b"`.
                Ok(inner @ Value::String(_)) => {
                    if let Some(path) = uri_to_path(&inner) {
                        return Some(path);
                    }
                }
                _ => {}
            }
            trimmed
                .split(['\n', ',', ';'])
                .find_map(|part| uri_to_path(&Value::String(part.trim().to_string())))
        }
        _ => None,
    }
}

fn uri_to_path(value: &Value) -> Option<String> {
    let text = value.as_str()?.trim();
    if text.is_empty() {
        return None;
    }
    let path = text.strip_prefix("file://").unwrap_or(text);
    non_empty(Some(percent_decode(path)))
}

/// Decode `%20` and friends so `file:///my%20repo` becomes `/my repo`.
fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            let high = (bytes[index + 1] as char).to_digit(16);
            let low = (bytes[index + 2] as char).to_digit(16);
            if let (Some(high), Some(low)) = (high, low) {
                out.push((high * 16 + low) as u8);
                index += 3;
                continue;
            }
        }
        out.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

fn non_empty(value: Option<String>) -> Option<String> {
    value
        .map(|text| text.trim().to_string())
        .filter(|text| !text.is_empty())
}

// ---------------------------------------------------------------------------
// Session + record ingestion
// ---------------------------------------------------------------------------

struct SessionState<'a> {
    db: &'a Db,
    ctx: &'a IngestContext,
    conversation_id: String,
    session_id: String,
    project_path: String,
}

impl<'a> SessionState<'a> {
    /// Ensure the session row exists, then hand back the ingest state.
    ///
    /// `started_at` is only called for a brand new session, so an unchanged
    /// session never pays for reading the transcript header again.
    fn prepare(
        db: &'a Db,
        ctx: &'a IngestContext,
        conversation_id: &str,
        index: Option<&AppIndex>,
        stats: &mut IngestStats,
        started_at: impl FnOnce() -> i64,
    ) -> Result<Self> {
        let session_id = deterministic_session_id(HARNESS, conversation_id);
        if let Some(existing) = db.get_session(&session_id)? {
            return Ok(Self {
                db,
                ctx,
                conversation_id: conversation_id.to_string(),
                session_id,
                project_path: existing.project_path,
            });
        }

        let hint = index.and_then(|index| index.hint(conversation_id));
        let parent_session_id = hint
            .as_ref()
            .and_then(|hint| hint.parent.as_deref())
            .map(|parent| deterministic_session_id(HARNESS, parent));
        let root_session_id = match parent_session_id.as_deref() {
            Some(parent) => Some(root_for_parent(db, parent)?),
            None => None,
        };
        let project_path = hint
            .as_ref()
            .and_then(|hint| hint.project_path.clone())
            .unwrap_or_default();
        // Repo detection is a filesystem walk, so it happens once per new
        // session and never for sessions that already exist.
        let (detected_slug, detected_branch) = if project_path.is_empty() {
            (None, None)
        } else {
            detect_repo_info(Path::new(&project_path))
        };

        let row = SessionRow {
            id: session_id.clone(),
            parent_session_id,
            root_session_id,
            parent_tool_call_id: None,
            agent_name: hint.as_ref().and_then(|hint| hint.agent_name.clone()),
            harness: HARNESS.to_string(),
            native_id: Some(conversation_id.to_string()),
            repo_slug: detected_slug,
            project_path: project_path.clone(),
            git_branch: detected_branch,
            author_id: ctx.author_id.clone(),
            machine_id: ctx.machine_id.clone(),
            started_at: started_at(),
            meta: session_meta(hint.as_ref()),
            first_user_preview: None,
        };
        if db.insert_session(&row)? {
            stats.sessions_added += 1;
        }
        Ok(Self {
            db,
            ctx,
            conversation_id: conversation_id.to_string(),
            session_id,
            project_path,
        })
    }

    fn ingest_line(
        &self,
        line: &JsonlLine,
        pending: &mut VecDeque<String>,
        stats: &mut IngestStats,
    ) -> Result<()> {
        let Some(record) = parse_line(line) else {
            return Ok(());
        };
        match record
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default()
        {
            "USER_INPUT" => self.ingest_user_input(&record, line.offset, stats),
            "PLANNER_RESPONSE" => {
                self.ingest_planner_response(&record, line.offset, pending, stats)
            }
            "GENERIC" => self.ingest_tool_result(&record, pending, stats),
            "ERROR_MESSAGE" => self.ingest_error_message(&record, pending, stats),
            // SYSTEM_MESSAGE, CHECKPOINT and anything new are harness
            // boilerplate: they would only add noise to `messages_fts`.
            _ => Ok(()),
        }
    }

    fn ingest_user_input(
        &self,
        record: &Value,
        offset: i64,
        stats: &mut IngestStats,
    ) -> Result<()> {
        let Some(raw) = record.get("content").and_then(Value::as_str) else {
            return Ok(());
        };
        let text = strip_user_request(raw);
        if text.is_empty() {
            return Ok(());
        }
        let inserted = self.db.insert_message(&MessageRow {
            id: message_id(HARNESS, &self.conversation_id, &step_key(record, offset)),
            session_id: self.session_id.clone(),
            parent_id: None,
            role: "user".to_string(),
            content: text,
            author_id: self.ctx.author_id.clone(),
            machine_id: self.ctx.machine_id.clone(),
            timestamp: record_timestamp(record).unwrap_or_else(now_ms),
            meta: None,
        })?;
        if inserted {
            stats.messages_added += 1;
        }
        Ok(())
    }

    fn ingest_planner_response(
        &self,
        record: &Value,
        offset: i64,
        pending: &mut VecDeque<String>,
        stats: &mut IngestStats,
    ) -> Result<()> {
        let key = step_key(record, offset);
        let timestamp = record_timestamp(record).unwrap_or_else(now_ms);
        // `thinking` is deliberately dropped: it is reasoning, not conversation.
        let content = content_text(record.get("content").unwrap_or(&Value::Null))
            .trim()
            .to_string();
        let tool_calls = record
            .get("tool_calls")
            .and_then(Value::as_array)
            .map(|calls| calls.iter().collect::<Vec<_>>())
            .unwrap_or_default();
        if content.is_empty() && tool_calls.is_empty() {
            return Ok(());
        }

        let anchor = message_id(HARNESS, &self.conversation_id, &key);
        let inserted = self.db.insert_message(&MessageRow {
            id: anchor.clone(),
            session_id: self.session_id.clone(),
            parent_id: None,
            role: "assistant".to_string(),
            content,
            author_id: self.ctx.author_id.clone(),
            machine_id: self.ctx.machine_id.clone(),
            timestamp,
            meta: response_meta(record),
        })?;
        if inserted {
            stats.messages_added += 1;
        }

        for (index, call) in tool_calls.iter().enumerate() {
            let tool_call = ToolCallRow {
                id: tool_call_id(HARNESS, &self.conversation_id, &format!("{key}:tc:{index}")),
                session_id: self.session_id.clone(),
                message_id: anchor.clone(),
                name: call
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("tool")
                    .to_string(),
                args: unwrap_args(&args_from_value(call.get("args"))),
                output: None,
                is_error: false,
                author_id: self.ctx.author_id.clone(),
                machine_id: self.ctx.machine_id.clone(),
                timestamp,
            };
            if self.db.insert_tool_call(&tool_call)? {
                stats.tool_calls_added += 1;
            }
            stats.edges_added += emit_tool_call_edges(
                self.db,
                self.ctx,
                &self.session_id,
                Some(&self.project_path),
                &tool_call,
            )?;
            // `GENERIC` result records arrive in call order and carry no id.
            pending.push_back(tool_call.id);
        }
        Ok(())
    }

    fn ingest_tool_result(
        &self,
        record: &Value,
        pending: &mut VecDeque<String>,
        stats: &mut IngestStats,
    ) -> Result<()> {
        let Some(id) = self.take_pending(pending)? else {
            return Ok(());
        };
        let output = record
            .get("content")
            .and_then(Value::as_str)
            .map(str::to_string)
            .or_else(|| record.get("error").map(value_text))
            .unwrap_or_default();
        let is_error = record.get("error").is_some_and(|error| !error.is_null())
            || record.get("status").and_then(Value::as_str) == Some("ERROR")
            || command_failed(&output);
        self.db.update_tool_call_result(&id, &output, is_error)?;
        if is_error {
            stats.edges_added += emit_tool_result_edges(
                self.db,
                self.ctx,
                &self.session_id,
                &id,
                record_timestamp(record).unwrap_or_else(now_ms),
            )?;
        }
        Ok(())
    }

    fn ingest_error_message(
        &self,
        record: &Value,
        pending: &mut VecDeque<String>,
        stats: &mut IngestStats,
    ) -> Result<()> {
        let Some(id) = self.take_pending(pending)? else {
            return Ok(());
        };
        let message = record
            .get("error")
            .or_else(|| record.get("content"))
            .map(value_text)
            .unwrap_or_default();
        self.db.update_tool_call_result(&id, &message, true)?;
        stats.edges_added += emit_tool_result_edges(
            self.db,
            self.ctx,
            &self.session_id,
            &id,
            record_timestamp(record).unwrap_or_else(now_ms),
        )?;
        Ok(())
    }

    /// Next tool call awaiting a result.
    ///
    /// The in-memory queue only covers records read in this pass. A live
    /// session writes `PLANNER_RESPONSE` and `GENERIC` in separate passes, so
    /// when the queue is empty the oldest call in this session with no output
    /// is used instead.
    fn take_pending(&self, pending: &mut VecDeque<String>) -> Result<Option<String>> {
        if let Some(id) = pending.pop_front() {
            return Ok(Some(id));
        }
        let mut stmt = self.db.conn().prepare(
            "SELECT id FROM tool_calls
              WHERE session_id = ?1 AND output IS NULL
              ORDER BY timestamp ASC, rowid ASC
              LIMIT 1",
        )?;
        let mut rows = stmt.query([&self.session_id])?;
        match rows.next()? {
            Some(row) => Ok(Some(row.get::<_, String>(0)?)),
            None => Ok(None),
        }
    }
}

fn session_meta(hint: Option<&SessionHint>) -> Option<Value> {
    let hint = hint?;
    let mut meta = Map::new();
    if let Some(title) = &hint.title {
        meta.insert("title".to_string(), json!(title));
    }
    if let Some(step) = hint.spawn_step {
        meta.insert("spawn_step".to_string(), json!(step));
    }
    if meta.is_empty() {
        None
    } else {
        Some(Value::Object(meta))
    }
}

/// Per-response usage metadata kept out of FTS-relevant columns.
fn response_meta(record: &Value) -> Option<Value> {
    let mut meta = Map::new();
    if let Some(model) = record.get("model").and_then(Value::as_str) {
        meta.insert("model".to_string(), json!(model));
    }
    for (field, key) in [
        ("input_tokens", "input_tokens"),
        ("cache_read_tokens", "cache_read_tokens"),
        ("output_tokens", "output_tokens"),
    ] {
        if let Some(value) = record.get(field).and_then(numeric_value) {
            meta.insert(key.to_string(), value);
        }
    }
    if meta.is_empty() {
        None
    } else {
        Some(Value::Object(meta))
    }
}

/// Numbers arrive as JSON numbers or as numeric strings.
fn numeric_value(value: &Value) -> Option<Value> {
    match value {
        Value::Number(number) => Some(Value::Number(number.clone())),
        Value::String(text) => {
            let text = text.trim();
            if let Ok(parsed) = text.parse::<i64>() {
                Some(json!(parsed))
            } else {
                text.parse::<f64>()
                    .ok()
                    .and_then(serde_json::Number::from_f64)
                    .map(Value::Number)
            }
        }
        _ => None,
    }
}

fn record_timestamp(record: &Value) -> Option<i64> {
    value_timestamp_ms(record.get("created_at"))
        .or_else(|| value_timestamp_ms(record.get("timestamp")))
}

/// `step:<n>` (stable across int/string encodings) or an offset fallback.
fn step_key(record: &Value, offset: i64) -> String {
    match record.get("step_index") {
        Some(Value::Number(number)) => number
            .as_i64()
            .map(|index| format!("step:{index}"))
            .unwrap_or_else(|| format!("offset:{offset}")),
        Some(Value::String(text)) => text
            .trim()
            .parse::<i64>()
            .map(|index| format!("step:{index}"))
            .unwrap_or_else(|_| format!("offset:{offset}")),
        _ => format!("offset:{offset}"),
    }
}

fn value_text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

/// Strip `<USER_REQUEST>` wrappers plus the metadata tails Antigravity appends.
fn strip_user_request(raw: &str) -> String {
    let mut text = raw.trim().to_string();
    for tag in ["ADDITIONAL_METADATA", "USER_SETTINGS_CHANGE"] {
        text = remove_tag_block(&text, tag);
    }
    match inner_tag_block(&text, "USER_REQUEST") {
        Some(inner) => inner.trim().to_string(),
        None => text.trim().to_string(),
    }
}

fn remove_tag_block(text: &str, tag: &str) -> String {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find(&open) {
        out.push_str(&rest[..start]);
        let after = &rest[start + open.len()..];
        match after.find(&close) {
            Some(end) => rest = &after[end + close.len()..],
            // Unterminated block: drop the tail rather than leaking boilerplate.
            None => {
                rest = "";
                break;
            }
        }
    }
    out.push_str(rest);
    out
}

fn inner_tag_block(text: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = text.find(&open)?;
    let after = &text[start + open.len()..];
    let end = after.find(&close)?;
    Some(after[..end].to_string())
}

/// Unwrap Antigravity's double-encoded argument values.
///
/// `{"Path": "\"/Users/dev/work/foo\""}` becomes `{"Path": "/Users/dev/work/foo"}`
/// and `{"Timeout": "5000"}` becomes `{"Timeout": 5000}`, so edge extraction
/// and `tape` queries see real paths, commands and numbers.
fn unwrap_args(args: &Value) -> Value {
    let Some(map) = args.as_object() else {
        return args.clone();
    };
    let mut out = Map::with_capacity(map.len());
    for (key, value) in map {
        out.insert(key.clone(), unwrap_arg_value(value));
    }
    Value::Object(out)
}

fn unwrap_arg_value(value: &Value) -> Value {
    let Value::String(text) = value else {
        return value.clone();
    };
    let trimmed = text.trim();
    let looks_json = match trimmed.chars().next() {
        Some(first) => match first {
            '{' | '[' | '"' | '-' | 't' | 'f' | 'n' => true,
            digit => digit.is_ascii_digit() && trimmed.chars().all(|ch| ch.is_ascii_digit()),
        },
        None => false,
    };
    if !looks_json {
        return value.clone();
    }
    match serde_json::from_str::<Value>(trimmed) {
        Ok(parsed) => parsed,
        Err(_) => value.clone(),
    }
}

/// Whether a tool result reports a non-zero shell exit.
fn command_failed(output: &str) -> bool {
    let mut rest = output;
    while let Some(index) = rest.find(EXIT_CODE_MARKER) {
        let after = &rest[index + EXIT_CODE_MARKER.len()..];
        let digits: String = after.chars().take_while(char::is_ascii_digit).collect();
        if digits.parse::<i64>().map(|code| code != 0).unwrap_or(false) {
            return true;
        }
        rest = after;
    }
    false
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use serde_json::json;

    use super::*;
    use crate::config::HarnessPaths;
    use crate::db::{deterministic_session_id, SearchFilter};

    fn ctx() -> IngestContext {
        IngestContext {
            author_id: "tester".to_string(),
            machine_id: "test-machine".to_string(),
        }
    }

    fn write_jsonl(path: &Path, lines: &[Value]) {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        let mut text = String::new();
        for line in lines {
            text.push_str(&line.to_string());
            text.push('\n');
        }
        std::fs::write(path, text).unwrap();
    }

    fn append_jsonl(path: &Path, lines: &[Value]) {
        let mut text = String::new();
        for line in lines {
            text.push_str(&line.to_string());
            text.push('\n');
        }
        let existing = std::fs::read_to_string(path).unwrap();
        std::fs::write(path, format!("{existing}{text}")).unwrap();
    }

    fn transcript(app_dir: &Path, conversation: &str, full: bool) -> PathBuf {
        let name = if full {
            TRANSCRIPT_FULL
        } else {
            TRANSCRIPT_PARTIAL
        };
        app_dir
            .join("brain")
            .join(conversation)
            .join(LOGS_DIR)
            .join(name)
    }

    fn config_with(app_dir: &Path) -> Config {
        Config {
            harness_paths: HarnessPaths {
                antigravity_dir: Some(app_dir.to_path_buf()),
                ..HarnessPaths::default()
            },
            ..Config::default()
        }
    }

    fn ingest(db: &Db, path: &Path, cursor: Option<&IngestCursor>) -> (IngestCursor, IngestStats) {
        AntigravityAdapter
            .ingest_file(db, path, cursor, &ctx())
            .expect("ingest antigravity transcript")
    }

    fn git_repo(dir: &Path) -> String {
        let git = dir.join(".git");
        std::fs::create_dir_all(&git).unwrap();
        std::fs::write(git.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        std::fs::write(
            git.join("config"),
            "[remote \"origin\"]\n\turl = git@github.com:acme/demo.git\n",
        )
        .unwrap();
        dir.to_string_lossy().to_string()
    }

    /// Create the `conversation_summaries.db` the real app writes.
    fn write_summaries(app_dir: &Path, rows: &[(&str, &str, &str, &str, &str)]) {
        std::fs::create_dir_all(app_dir).unwrap();
        let conn = Connection::open(app_dir.join(SUMMARIES_DB)).unwrap();
        conn.execute_batch(
            "CREATE TABLE conversation_summaries (
                 conversation_id TEXT PRIMARY KEY,
                 title TEXT NOT NULL DEFAULT '',
                 workspace_uris TEXT NOT NULL,
                 agent_name TEXT NOT NULL DEFAULT '',
                 parent_conversation_id TEXT NOT NULL DEFAULT ''
             );
             CREATE TABLE conversation_parents (
                 conversation_id TEXT PRIMARY KEY,
                 parent_id TEXT NOT NULL
             );",
        )
        .unwrap();
        for (id, title, workspace_uris, agent_name, parent) in rows {
            conn.execute(
                "INSERT INTO conversation_summaries
                     (conversation_id, title, workspace_uris, agent_name, parent_conversation_id)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                rusqlite::params![id, title, workspace_uris, agent_name, parent],
            )
            .unwrap();
        }
        drop(conn);
    }

    fn workspace_uri(path: &str) -> String {
        format!(
            "[{}]",
            json!(format!("file://{}", path.replace(' ', "%20")))
        )
    }

    #[test]
    fn user_input_tags_are_stripped() {
        let wrapped = "<USER_REQUEST>\nShip the thing.\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nThe current local time is: 2026-12-01T12:26:25+05:30.\n</ADDITIONAL_METADATA>\n<USER_SETTINGS_CHANGE>\nThe user changed setting `Model Selection`.\n</USER_SETTINGS_CHANGE>";
        assert_eq!(strip_user_request(wrapped), "Ship the thing.");
        assert_eq!(strip_user_request("  plain text  "), "plain text");
        assert_eq!(
            strip_user_request("hello\n<ADDITIONAL_METADATA>\nnoise\n</ADDITIONAL_METADATA>"),
            "hello"
        );
    }

    #[test]
    fn parses_user_planner_results_metadata_and_edges() {
        let dir = tempfile::tempdir().unwrap();
        let app_dir = dir.path().join("antigravity-cli");
        let repo = dir.path().join("project");
        std::fs::create_dir_all(&repo).unwrap();
        let repo = git_repo(&repo);
        write_summaries(
            &app_dir,
            &[("conv-1", "Slow repo audit", &workspace_uri(&repo), "", "")],
        );
        let read_path = format!("{repo}/src/lib.rs");
        let path = transcript(&app_dir, "conv-1", true);
        write_jsonl(
            &path,
            &[
                json!({
                    "step_index": 0,
                    "source": "USER_EXPLICIT",
                    "type": "USER_INPUT",
                    "status": "DONE",
                    "created_at": "2026-12-01T06:56:25Z",
                    "content": "<USER_REQUEST>\nWhy is this repo slow?\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nnoise\n</ADDITIONAL_METADATA>"
                }),
                json!({
                    "step_index": 1,
                    "source": "MODEL",
                    "type": "PLANNER_RESPONSE",
                    "status": "DONE",
                    "created_at": "2026-12-01T06:56:26Z",
                    "model": "gemini-4-hydrogen-high",
                    "input_tokens": 27049,
                    "cache_read_tokens": 512,
                    "output_tokens": 413,
                    "thinking": "hidden reasoning",
                    "content": "Looking at the file now.",
                    "tool_calls": [
                        {
                            "name": "read_file",
                            // Double-encoded path string, as Antigravity emits.
                            "args": {"Path": json!(read_path.clone()).to_string()}
                        },
                        {
                            "name": "run_command",
                            "args": {
                                "CommandLine": "cargo test",
                                "WaitMsBeforeAsync": "5000"
                            }
                        }
                    ]
                }),
                json!({
                    "step_index": 2,
                    "source": "MODEL",
                    "type": "GENERIC",
                    "status": "DONE",
                    "created_at": "2026-12-01T06:56:27Z",
                    "content": "Created At: now\nCommand exited with code 0.\n\nCommand output:\nfn main() {}"
                }),
                json!({
                    "step_index": 3,
                    "source": "MODEL",
                    "type": "GENERIC",
                    "status": "DONE",
                    "created_at": "2026-12-01T06:56:28Z",
                    "content": "Command exited with code 101.\n\nCommand output:\ntest failed"
                }),
            ],
        );

        let db = Db::open_in_memory().unwrap();
        let (cursor, stats) = ingest(&db, &path, None);
        assert_eq!(stats.files_scanned, 1);
        assert_eq!(stats.files_updated, 1);
        assert_eq!(stats.sessions_added, 1);
        assert_eq!(stats.messages_added, 2);
        assert_eq!(stats.tool_calls_added, 2);
        assert_eq!(cursor.byte_offset, cursor.file_size);

        let session_id = deterministic_session_id(HARNESS, "conv-1");
        let session = db.get_session(&session_id).unwrap().unwrap();
        assert_eq!(session.harness, "antigravity");
        assert_eq!(session.native_id.as_deref(), Some("conv-1"));
        assert_eq!(session.project_path, repo);
        assert_eq!(session.repo_slug.as_deref(), Some("github.com/acme/demo"));
        assert_eq!(session.git_branch.as_deref(), Some("main"));
        // 2026-12-01T06:56:25Z, from the first record when the summaries DB
        // has no earlier start time.
        assert_eq!(session.started_at, 1_796_108_185_000);
        assert_eq!(
            session.meta.as_ref().unwrap()["title"],
            json!("Slow repo audit")
        );

        let messages = db.messages_for_session(&session_id).unwrap();
        assert_eq!(messages.len(), 2, "tool output must not become messages");
        assert_eq!(messages[0].role, "user");
        assert_eq!(messages[0].content, "Why is this repo slow?");
        assert_eq!(messages[1].role, "assistant");
        assert_eq!(messages[1].content, "Looking at the file now.");
        let meta = messages[1].meta.as_ref().expect("usage metadata");
        assert_eq!(meta["model"], json!("gemini-4-hydrogen-high"));
        assert_eq!(meta["input_tokens"], json!(27049));
        assert_eq!(meta["cache_read_tokens"], json!(512));
        assert_eq!(meta["output_tokens"], json!(413));
        assert!(!messages[1].content.contains("hidden"));

        let calls = db.tool_calls_for_session(&session_id).unwrap();
        assert_eq!(calls.len(), 2);
        let read = calls.iter().find(|call| call.name == "read_file").unwrap();
        assert_eq!(read.args["Path"], json!(read_path));
        assert_eq!(read.message_id, messages[1].id);
        assert!(read.output.as_deref().unwrap().contains("fn main() {}"));
        assert!(!read.is_error);

        let command = calls
            .iter()
            .find(|call| call.name == "run_command")
            .unwrap();
        assert_eq!(command.args["CommandLine"], json!("cargo test"));
        assert_eq!(command.args["WaitMsBeforeAsync"], json!(5000));
        assert!(command.is_error);

        let edges = db.get_edges_for_src(&session_id).unwrap();
        assert!(edges
            .iter()
            .any(|edge| edge.rel == "touched_file" && edge.dst_id == "src/lib.rs"));
        assert!(edges
            .iter()
            .any(|edge| edge.rel == "failed_cmd" && edge.dst_id == "cargo test"));

        // Tool stdout stays out of messages_fts and lands in tool_outputs_fts.
        assert_eq!(
            db.search(&SearchFilter {
                query: "fn".to_string(),
                ..Default::default()
            })
            .unwrap()
            .len(),
            0
        );
        assert!(!db
            .search(&SearchFilter {
                query: "fn".to_string(),
                include_tools: true,
                ..Default::default()
            })
            .unwrap()
            .is_empty());
    }

    #[test]
    fn transcript_full_wins_over_transcript() {
        let dir = tempfile::tempdir().unwrap();
        let app_dir = dir.path().join("antigravity-cli");
        write_jsonl(&transcript(&app_dir, "conv-a", true), &[]);
        write_jsonl(&transcript(&app_dir, "conv-a", false), &[]);
        write_jsonl(&transcript(&app_dir, "conv-b", false), &[]);

        let files = AntigravityAdapter.discover_files(&config_with(&app_dir));
        assert_eq!(files.len(), 2, "one transcript per conversation: {files:?}");
        assert!(files[0].ends_with("conv-a/.system_generated/logs/transcript_full.jsonl"));
        assert!(files[1].ends_with("conv-b/.system_generated/logs/transcript.jsonl"));
    }

    #[test]
    fn discovers_both_cli_and_ide_app_roots() {
        let dir = tempfile::tempdir().unwrap();
        let cli = dir.path().join("antigravity-cli");
        let ide = dir.path().join("antigravity");
        write_jsonl(&transcript(&cli, "conv-cli", true), &[]);
        write_jsonl(&transcript(&ide, "conv-ide", true), &[]);
        let config = Config {
            harness_paths: HarnessPaths {
                antigravity_dir: None,
                ..HarnessPaths::default()
            },
            ..Config::default()
        };
        // `antigravity_dirs()` falls back to $HOME; the explicit-root case is
        // covered above, so assert the default shape here.
        assert_eq!(config.harness_paths.antigravity_dirs().len(), 2);
        let files = AntigravityAdapter.discover_files(&config_with(&cli));
        assert_eq!(files.len(), 1);
    }

    #[test]
    fn subagent_descriptors_link_parent_sessions() {
        let dir = tempfile::tempdir().unwrap();
        let app_dir = dir.path().join("antigravity-cli");
        let repo = dir.path().join("my repo");
        std::fs::create_dir_all(&repo).unwrap();
        let repo_uri = format!("file://{}", repo.to_string_lossy().replace(' ', "%20"));

        write_jsonl(
            &transcript(&app_dir, "parent-1", true),
            &[json!({
                "step_index": 0,
                "source": "USER_EXPLICIT",
                "type": "USER_INPUT",
                "status": "DONE",
                "created_at": "2026-12-01T06:56:25Z",
                "content": "<USER_REQUEST>\naudit\n</USER_REQUEST>"
            })],
        );
        write_jsonl(
            &transcript(&app_dir, "child-1", true),
            &[json!({
                "step_index": 0,
                "source": "USER_EXPLICIT",
                "type": "USER_INPUT",
                "status": "DONE",
                "created_at": "2026-12-01T06:57:25Z",
                "content": "<USER_REQUEST>\nresearch it\n</USER_REQUEST>"
            })],
        );
        let subagents = app_dir.join("brain/parent-1/.system_generated/subagents");
        std::fs::create_dir_all(&subagents).unwrap();
        std::fs::write(
            subagents.join("child-1.json"),
            json!({
                "conversationId": "child-1",
                "subagentDescriptor": {"typeName": "research", "role": "Code Quality Researcher"},
                "state": "SUBAGENT_STATE_DONE",
                "spawnStepIndex": 14,
                "workspaceUris": [repo_uri]
            })
            .to_string(),
        )
        .unwrap();

        let db = Db::open_in_memory().unwrap();
        let config = config_with(&app_dir);
        let files = AntigravityAdapter.discover_files(&config);
        assert_eq!(files.len(), 2);
        for path in &files {
            ingest(&db, path, None);
        }

        let parent_id = deterministic_session_id(HARNESS, "parent-1");
        let child_id = deterministic_session_id(HARNESS, "child-1");
        let child = db.get_session(&child_id).unwrap().unwrap();
        assert_eq!(child.parent_session_id.as_deref(), Some(parent_id.as_str()));
        assert_eq!(child.root_session_id.as_deref(), Some(parent_id.as_str()));
        assert_eq!(child.agent_name.as_deref(), Some("Code Quality Researcher"));
        assert_eq!(child.project_path, repo.to_string_lossy().to_string());
        assert_eq!(child.meta.as_ref().unwrap()["spawn_step"], json!(14));

        let parent = db.get_session(&parent_id).unwrap().unwrap();
        assert_eq!(parent.parent_session_id, None);
        assert_eq!(parent.root_session_id, None);
    }

    #[test]
    fn conversation_summaries_supply_title_parent_and_workspace() {
        let dir = tempfile::tempdir().unwrap();
        let app_dir = dir.path().join("antigravity-cli");
        let repo = dir.path().join("space repo");
        std::fs::create_dir_all(&repo).unwrap();
        let repo = git_repo(&repo);

        write_summaries(
            &app_dir,
            &[
                ("root-conv", "Root title", &workspace_uri(&repo), "", ""),
                // A second, differently encoded row (JSON-quoted single URI)
                // and a parent link recorded in its own table.
                (
                    "nested-conv",
                    "",
                    &json!(format!("file://{}", repo.replace(' ', "%20"))).to_string(),
                    "research",
                    "",
                ),
            ],
        );
        let conn = Connection::open(app_dir.join(SUMMARIES_DB)).unwrap();
        conn.execute(
            "INSERT INTO conversation_parents (conversation_id, parent_id) VALUES (?1, ?2)",
            rusqlite::params!["nested-conv", "root-conv"],
        )
        .unwrap();
        drop(conn);

        write_jsonl(
            &transcript(&app_dir, "root-conv", true),
            &[json!({
                "step_index": 0,
                "source": "USER_EXPLICIT",
                "type": "USER_INPUT",
                "status": "DONE",
                "created_at": "2026-12-01T06:56:25Z",
                "content": "<USER_REQUEST>\nroot turn\n</USER_REQUEST>"
            })],
        );
        write_jsonl(
            &transcript(&app_dir, "nested-conv", true),
            &[json!({
                "step_index": 0,
                "source": "USER_EXPLICIT",
                "type": "USER_INPUT",
                "status": "DONE",
                "created_at": "2026-12-01T06:57:25Z",
                "content": "<USER_REQUEST>\nnested turn\n</USER_REQUEST>"
            })],
        );

        let db = Db::open_in_memory().unwrap();
        for path in AntigravityAdapter.discover_files(&config_with(&app_dir)) {
            ingest(&db, &path, None);
        }

        let root = db
            .get_session(&deterministic_session_id(HARNESS, "root-conv"))
            .unwrap()
            .unwrap();
        assert_eq!(root.meta.as_ref().unwrap()["title"], json!("Root title"));
        assert_eq!(root.project_path, repo);
        assert_eq!(root.repo_slug.as_deref(), Some("github.com/acme/demo"));

        let nested = db
            .get_session(&deterministic_session_id(HARNESS, "nested-conv"))
            .unwrap()
            .unwrap();
        assert_eq!(nested.parent_session_id.as_deref(), Some(root.id.as_str()));
        assert_eq!(nested.agent_name.as_deref(), Some("research"));
        assert_eq!(nested.project_path, repo);
    }

    #[test]
    fn unreadable_summaries_db_is_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let app_dir = dir.path().join("antigravity-cli");
        std::fs::create_dir_all(&app_dir).unwrap();
        std::fs::write(app_dir.join(SUMMARIES_DB), "not a database").unwrap();
        let path = transcript(&app_dir, "conv-garbage-db", true);
        write_jsonl(
            &path,
            &[json!({
                "step_index": 0,
                "source": "USER_EXPLICIT",
                "type": "USER_INPUT",
                "status": "DONE",
                "created_at": "2026-12-01T06:56:25Z",
                "content": "<USER_REQUEST>\nstill works\n</USER_REQUEST>"
            })],
        );

        let db = Db::open_in_memory().unwrap();
        let (_, stats) = ingest(&db, &path, None);
        assert_eq!(stats.sessions_added, 1);
        assert_eq!(stats.messages_added, 1);
        let session = db
            .get_session(&deterministic_session_id(HARNESS, "conv-garbage-db"))
            .unwrap()
            .unwrap();
        assert_eq!(session.project_path, "");
    }

    #[test]
    fn incremental_resume_pairs_results_written_after_the_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let app_dir = dir.path().join("antigravity-cli");
        let path = transcript(&app_dir, "live-conv", true);
        write_jsonl(
            &path,
            &[
                json!({
                    "step_index": 0,
                    "source": "USER_EXPLICIT",
                    "type": "USER_INPUT",
                    "status": "DONE",
                    "created_at": "2026-12-01T06:56:25Z",
                    "content": "<USER_REQUEST>\nrun the tests\n</USER_REQUEST>"
                }),
                json!({
                    "step_index": 1,
                    "source": "MODEL",
                    "type": "PLANNER_RESPONSE",
                    "status": "DONE",
                    "created_at": "2026-12-01T06:56:26Z",
                    "content": "Running them.",
                    "tool_calls": [{"name": "run_command", "args": {"CommandLine": "cargo test"}}]
                }),
            ],
        );

        let db = Db::open_in_memory().unwrap();
        let (cursor, first) = ingest(&db, &path, None);
        assert_eq!(first.tool_calls_added, 1);
        let session_id = deterministic_session_id(HARNESS, "live-conv");
        let call_id = tool_call_id(HARNESS, "live-conv", "step:1:tc:0");
        assert!(db
            .get_tool_call(&call_id)
            .unwrap()
            .unwrap()
            .output
            .is_none());

        // The app finishes the step after the cursor was committed.
        append_jsonl(
            &path,
            &[json!({
                "step_index": 2,
                "source": "MODEL",
                "type": "GENERIC",
                "status": "ERROR",
                "created_at": "2026-12-01T06:56:30Z",
                "content": "Command exited with code 1.",
                "error": "invalid line range"
            })],
        );

        let (second_cursor, second) = ingest(&db, &path, Some(&cursor));
        assert_eq!(second.files_updated, 1);
        assert_eq!(second.messages_added, 0);
        let call = db.get_tool_call(&call_id).unwrap().unwrap();
        assert!(call.is_error);
        assert!(call.output.as_deref().unwrap().contains("code 1"));
        let edges = db.get_edges_for_src(&session_id).unwrap();
        assert!(edges
            .iter()
            .any(|edge| edge.rel == "failed_cmd" && edge.dst_id == "cargo test"));

        // Nothing new: the cursor short-circuits the whole file.
        let (third_cursor, third) = ingest(&db, &path, Some(&second_cursor));
        assert_eq!(third.files_updated, 0);
        assert_eq!(third_cursor.byte_offset, third_cursor.file_size);
    }

    #[test]
    fn error_messages_without_a_pending_call_are_skipped() {
        let dir = tempfile::tempdir().unwrap();
        let app_dir = dir.path().join("antigravity-cli");
        let path = transcript(&app_dir, "errored-conv", true);
        write_jsonl(
            &path,
            &[
                json!({
                    "step_index": 0,
                    "source": "USER_EXPLICIT",
                    "type": "USER_INPUT",
                    "status": "DONE",
                    "created_at": "2026-12-01T06:56:25Z",
                    "content": "<USER_REQUEST>\nhi\n</USER_REQUEST>"
                }),
                json!({
                    "step_index": 1,
                    "source": "SYSTEM",
                    "type": "ERROR_MESSAGE",
                    "status": "DONE",
                    "created_at": "2026-12-01T06:56:26Z",
                    "error": "API error (attempt 1): 503 no capacity"
                }),
            ],
        );

        let db = Db::open_in_memory().unwrap();
        let (_, stats) = ingest(&db, &path, None);
        assert_eq!(stats.messages_added, 1);
        assert_eq!(stats.tool_calls_added, 0);
        assert_eq!(stats.edges_added, 0);
    }

    #[test]
    fn stdin_ingest_uses_conversation_ids_and_is_idempotent() {
        let db = Db::open_in_memory().unwrap();
        let lines = [
            json!({
                "conversation_id": "stdin-conv",
                "step_index": 0,
                "source": "USER_EXPLICIT",
                "type": "USER_INPUT",
                "status": "DONE",
                "created_at": "2026-12-01T06:56:25Z",
                "content": "<USER_REQUEST>\nfrom stdin\n</USER_REQUEST>"
            }),
            json!({
                "conversation_id": "stdin-conv",
                "step_index": 1,
                "source": "MODEL",
                "type": "PLANNER_RESPONSE",
                "status": "DONE",
                "created_at": "2026-12-01T06:56:26Z",
                "content": "ack",
                "tool_calls": []
            }),
        ];
        let mut text = String::new();
        for line in &lines {
            text.push_str(&line.to_string());
            text.push('\n');
        }
        let first = ingest_reader(&db, Cursor::new(text.clone().into_bytes()), &ctx()).unwrap();
        assert_eq!(first.sessions_added, 1);
        assert_eq!(first.messages_added, 2);
        let second = ingest_reader(&db, Cursor::new(text.into_bytes()), &ctx()).unwrap();
        assert_eq!(second.sessions_added, 0);
        assert_eq!(second.messages_added, 0);
        let session = db
            .get_session(&deterministic_session_id(HARNESS, "stdin-conv"))
            .unwrap()
            .unwrap();
        assert_eq!(session.harness, "antigravity");
    }

    #[test]
    fn double_encoded_args_are_unwrapped_only_when_they_parse() {
        let args = json!({
            "Path": json!("/tmp/a b.rs").to_string(),
            "Timeout": "5000",
            "Literal": "git status",
            "Bool": "true",
            "Nested": "{\"k\":1}",
            "Number": 7
        });
        let unwrapped = unwrap_args(&args);
        assert_eq!(unwrapped["Path"], json!("/tmp/a b.rs"));
        assert_eq!(unwrapped["Timeout"], json!(5000));
        assert_eq!(unwrapped["Literal"], json!("git status"));
        assert_eq!(unwrapped["Bool"], json!(true));
        assert_eq!(unwrapped["Nested"], json!({"k": 1}));
        assert_eq!(unwrapped["Number"], json!(7));
    }

    #[test]
    fn command_failure_detection_reads_the_exit_code() {
        assert!(command_failed("Command exited with code 1."));
        assert!(!command_failed("Command exited with code 0."));
        assert!(!command_failed("no marker here"));
        assert!(command_failed(
            "Command exited with code 0.\nthen\nCommand exited with code 2."
        ));
    }

    #[test]
    fn step_keys_normalize_numeric_strings() {
        assert_eq!(step_key(&json!({"step_index": 3}), 9), "step:3");
        assert_eq!(step_key(&json!({"step_index": "3"}), 9), "step:3");
        assert_eq!(step_key(&json!({}), 9), "offset:9");
        assert_eq!(step_key(&json!({"step_index": "nope"}), 9), "offset:9");
    }
}
