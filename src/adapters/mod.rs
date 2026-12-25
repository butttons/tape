//! Harness adapters: turn on-disk agent transcripts into tape rows.
//!
//! Each adapter implements [`HarnessAdapter`]. Adapters are responsible for:
//!   * discovering transcript files for their harness,
//!   * resuming from the byte offset in [`IngestCursor`] (JSONL files are
//!     append-only; re-read from the last offset, never from the start),
//!   * deriving **deterministic** ids (see `db::deterministic_id`) so a full
//!     re-ingest of the same file is a no-op,
//!   * writing sessions / messages / tool calls / edges through [`Db`],
//!   * returning an updated cursor plus counts.
//!
//! The helpers below (`scan_jsonl_file`, `content_text`, `emit_tool_call_edges`, ...)
//! are shared by every adapter so byte-offset resume, content flattening and
//! automatic edge extraction behave identically across harnesses.

use std::collections::HashSet;
use std::fs::{File, Metadata};
use std::io::{BufRead, BufReader, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::config::Config;
use crate::db::{deterministic_id, Db, EdgeRow, IngestCursor, MessageRow, ToolCallRow};

/// Counters returned by an ingest pass.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct IngestStats {
    pub files_scanned: usize,
    pub files_updated: usize,
    pub sessions_added: usize,
    pub messages_added: usize,
    pub tool_calls_added: usize,
    pub edges_added: usize,
}

impl IngestStats {
    /// Accumulate another adapter's pass into this one.
    pub fn merge(&mut self, other: IngestStats) {
        self.files_scanned += other.files_scanned;
        self.files_updated += other.files_updated;
        self.sessions_added += other.sessions_added;
        self.messages_added += other.messages_added;
        self.tool_calls_added += other.tool_calls_added;
        self.edges_added += other.edges_added;
    }
}

/// Identity stamped on every row an adapter writes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IngestContext {
    pub author_id: String,
    pub machine_id: String,
}

impl IngestContext {
    pub fn from_config(config: &Config) -> Self {
        Self {
            author_id: config.author_id.clone(),
            machine_id: config.machine_id.clone(),
        }
    }
}

/// One transcript format.
pub trait HarnessAdapter: Send + Sync {
    /// Stable harness name (`"pi"`, `"claude-code"`, `"codex"`, `"generic"`).
    fn name(&self) -> &'static str;

    /// Existing transcript files, newest last. Missing directories yield an
    /// empty vec, not an error.
    fn discover_files(&self, config: &Config) -> Vec<PathBuf>;

    /// Ingest one file starting at `cursor` (or from the beginning when
    /// `None`).
    ///
    /// Implementations must be idempotent: rows are inserted with
    /// `INSERT OR IGNORE`, and the cursor is only advanced past complete
    /// records. A partial trailing line must leave the cursor before that line
    /// so the next pass re-reads it.
    fn ingest_file(
        &self,
        db: &Db,
        path: &Path,
        cursor: Option<&IngestCursor>,
        ctx: &IngestContext,
    ) -> Result<(IngestCursor, IngestStats)>;
}

pub mod antigravity;
pub mod claude_code;
pub mod codex;
pub mod command_code;
pub mod generic;
pub mod kimi_code;
pub mod opencode;
pub mod pi;
pub mod zcode;

/// Ingest every locally discoverable transcript.
///
/// Each file is ingested inside its own transaction. A malformed file (or a
/// single bad write) rolls back that file only, logs a warning and lets the
/// rest of the sync proceed.
///
/// The pass is designed to stay cheap on machines with thousands of historical
/// sessions: discovery only stats directories, [`scan_jsonl_file`] skips a file
/// whose size + mtime + cursor offset already match, and the expensive work
/// (`detect_repo_info`, metadata databases) is done once per session and only
/// when that session row does not exist yet.
pub fn sync_local_all(db: &Db, config: &Config) -> Result<IngestStats> {
    let ctx = IngestContext::from_config(config);
    let adapters: [&dyn HarnessAdapter; 8] = [
        &pi::PiAdapter,
        &claude_code::ClaudeCodeAdapter,
        &codex::CodexAdapter,
        &antigravity::AntigravityAdapter,
        &kimi_code::KimiCodeAdapter,
        &command_code::CommandCodeAdapter,
        &opencode::OpenCodeAdapter,
        &zcode::ZcodeAdapter,
    ];
    let mut total = IngestStats::default();

    for adapter in adapters {
        for path in adapter.discover_files(config) {
            let key = path.to_string_lossy().to_string();
            let cursor = match db.get_ingest_cursor(&key) {
                Ok(cursor) => cursor,
                Err(err) => {
                    eprintln!("tape: could not read cursor for {key}: {err:#}");
                    None
                }
            };

            let outcome = (|| -> Result<IngestStats> {
                let tx = db.conn().unchecked_transaction()?;
                match adapter.ingest_file(db, &path, cursor.as_ref(), &ctx) {
                    Ok((next, stats)) => {
                        db.upsert_ingest_cursor(&next)?;
                        tx.commit()?;
                        Ok(stats)
                    }
                    Err(err) => {
                        let _ = tx.rollback();
                        Err(err)
                    }
                }
            })();

            match outcome {
                Ok(stats) => total.merge(stats),
                Err(err) => eprintln!("tape: skipping {}: {err:#}", path.display()),
            }
        }
    }

    Ok(total)
}

/// Ingest a single transcript stream from stdin (e.g. `tape ingest --stdin`).
///
/// `harness` selects the parser; the whole stream is treated as one file with
/// no cursor, so rows must be deterministically id'd for retries to be safe.
///
/// Any harness without a dedicated parser is handled by the generic adapter,
/// which stamps the *requested* name on the rows it writes: `tape ingest
/// --harness cursor` records `harness = "cursor"`, not `"generic"`.
pub fn ingest_stdin<R: BufRead>(
    db: &Db,
    harness: &str,
    reader: R,
    ctx: &IngestContext,
) -> Result<IngestStats> {
    let harness = harness.trim().to_ascii_lowercase();
    match harness.as_str() {
        "pi" => pi::ingest_reader(db, reader, ctx),
        "claude" | "claude-code" | "claude_code" => claude_code::ingest_reader(db, reader, ctx),
        "codex" => codex::ingest_reader(db, reader, ctx),
        "antigravity" | "agy" => antigravity::ingest_reader(db, reader, ctx),
        "kimi" | "kimi-code" | "kimi_code" => kimi_code::ingest_reader(db, reader, ctx),
        "command-code" | "command_code" | "commandcode" => {
            command_code::ingest_reader(db, reader, ctx)
        }
        _ => generic::ingest_reader_with_harness(db, &harness, reader, ctx),
    }
}

// ---------------------------------------------------------------------------
// Byte-offset JSONL scanning
// ---------------------------------------------------------------------------

/// One complete JSONL line plus its byte offset in the file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct JsonlLine {
    pub offset: i64,
    pub text: String,
}

/// Result of reading the not-yet-consumed suffix of a JSONL file.
#[derive(Debug, Clone)]
pub(crate) struct JsonlScan {
    /// Offset reading started at (0 after a truncate/replace).
    #[allow(dead_code)] // read by the scan tests and future adapters.
    pub start_offset: i64,
    /// Offset of the first byte *not* consumed. A trailing partial line is
    /// left behind here so the next pass sees it whole.
    pub new_offset: i64,
    pub file_size: i64,
    pub mtime_ns: i64,
    /// Complete, non-blank lines (with their start offsets).
    pub lines: Vec<JsonlLine>,
    /// True when the file is unchanged since the cursor was written.
    pub skipped: bool,
}

/// Read the append-only suffix of a plain `.jsonl` file.
///
/// Behavior:
///   * file unchanged (`size`, `mtime` and cursor offset all match): skip,
///   * file truncated or replaced (`file_size < cursor.byte_offset`): restart
///     at offset 0,
///   * only lines terminated by `\n` are consumed; a trailing in-progress line
///     stays for the next pass.
pub(crate) fn scan_jsonl_file(path: &Path, cursor: Option<&IngestCursor>) -> Result<JsonlScan> {
    let file =
        File::open(path).with_context(|| format!("opening transcript {}", path.display()))?;
    let meta = file
        .metadata()
        .with_context(|| format!("reading metadata for {}", path.display()))?;
    let file_size = meta.len() as i64;
    let mtime_ns = metadata_mtime_ns(&meta);

    if let Some(cursor) = cursor {
        if cursor.file_size == file_size
            && cursor.mtime_ns == mtime_ns
            && cursor.byte_offset == file_size
        {
            return Ok(JsonlScan {
                start_offset: file_size,
                new_offset: file_size,
                file_size,
                mtime_ns,
                lines: Vec::new(),
                skipped: true,
            });
        }
    }

    let start_offset = match cursor {
        Some(cursor) if cursor.byte_offset >= 0 && cursor.byte_offset <= file_size => {
            cursor.byte_offset
        }
        _ => 0,
    };

    let mut file = file;
    file.seek(SeekFrom::Start(start_offset as u64))
        .with_context(|| format!("seeking transcript {}", path.display()))?;
    let mut reader = BufReader::new(file);
    let mut lines = Vec::new();
    let mut new_offset = start_offset;

    loop {
        let mut buf = Vec::new();
        let read = reader.read_until(b'\n', &mut buf)?;
        if read == 0 {
            break;
        }
        if buf.last() != Some(&b'\n') {
            // Live writer in the middle of a record: leave it unconsumed.
            break;
        }
        let line_offset = new_offset;
        new_offset += read as i64;
        let text = String::from_utf8_lossy(&buf).trim().to_string();
        if !text.is_empty() {
            lines.push(JsonlLine {
                offset: line_offset,
                text,
            });
        }
    }

    Ok(JsonlScan {
        start_offset,
        new_offset,
        file_size,
        mtime_ns,
        lines,
        skipped: false,
    })
}

fn metadata_mtime_ns(meta: &Metadata) -> i64 {
    meta.modified()
        .ok()
        .and_then(|mtime| mtime.duration_since(UNIX_EPOCH).ok())
        .map(|delta| delta.as_nanos() as i64)
        .unwrap_or(0)
}

/// `(file_size, mtime_ns)` for a transcript file.
pub(crate) fn file_size_and_mtime(path: &Path) -> Result<(i64, i64)> {
    let meta = std::fs::metadata(path)
        .with_context(|| format!("reading metadata for {}", path.display()))?;
    Ok((meta.len() as i64, metadata_mtime_ns(&meta)))
}

/// Build the cursor to persist after a scan.
pub(crate) fn cursor_at(harness: &str, path: &Path, scan: &JsonlScan) -> IngestCursor {
    IngestCursor {
        file_path: path.to_string_lossy().to_string(),
        harness: harness.to_string(),
        byte_offset: scan.new_offset,
        file_size: scan.file_size,
        mtime_ns: scan.mtime_ns,
    }
}

/// First line of a file, trimmed, or `None` when empty/unreadable.
///
/// Used to recover `session_id` / `cwd` when a sync resumes mid-file.
pub(crate) fn first_line(path: &Path) -> Option<String> {
    let file = File::open(path).ok()?;
    let mut reader = BufReader::new(file);
    let mut line = String::new();
    reader.read_line(&mut line).ok()?;
    let line = line.trim().to_string();
    (!line.is_empty()).then_some(line)
}

/// First line of a file parsed as JSON.
pub(crate) fn first_line_json(path: &Path) -> Option<Value> {
    let line = first_line(path)?;
    serde_json::from_str(&line).ok()
}

/// Parse one scanned line into JSON, skipping malformed records.
pub(crate) fn parse_line(line: &JsonlLine) -> Option<Value> {
    serde_json::from_str(&line.text).ok()
}

/// Read every JSONL line from a stream (stdin), accepting a final line that has
/// no trailing newline.
pub(crate) fn collect_reader_lines<R: BufRead>(mut reader: R) -> Result<Vec<JsonlLine>> {
    let mut lines = Vec::new();
    let mut offset = 0i64;
    loop {
        let mut buf = Vec::new();
        let read = reader.read_until(b'\n', &mut buf)?;
        if read == 0 {
            break;
        }
        let line_offset = offset;
        offset += read as i64;
        let text = String::from_utf8_lossy(&buf).trim().to_string();
        if !text.is_empty() {
            lines.push(JsonlLine {
                offset: line_offset,
                text,
            });
        }
    }
    Ok(lines)
}
/// Walk `dir` recursively and collect files ending in one of `suffixes`.
pub(crate) fn discover_files_with_suffixes(dir: &Path, suffixes: &[&str]) -> Vec<PathBuf> {
    let mut found = Vec::new();
    if !dir.is_dir() {
        return found;
    }
    for entry in walkdir::WalkDir::new(dir)
        .follow_links(false)
        .into_iter()
        .filter_map(|entry| entry.ok())
    {
        if !entry.file_type().is_file() {
            continue;
        }
        let name = entry.file_name().to_string_lossy();
        if suffixes.iter().any(|suffix| name.ends_with(suffix)) {
            found.push(entry.into_path());
        }
    }
    found.sort();
    found
}

// ---------------------------------------------------------------------------
// Record helpers
// ---------------------------------------------------------------------------

/// Current wall clock in Unix milliseconds.
pub(crate) fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// Parse an RFC3339 / ISO8601 timestamp into Unix milliseconds.
pub(crate) fn parse_iso_ms(text: &str) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(text.trim())
        .ok()
        .map(|dt| dt.timestamp_millis())
}

/// Read a timestamp that may be either epoch milliseconds/seconds or ISO8601.
pub(crate) fn value_timestamp_ms(value: Option<&Value>) -> Option<i64> {
    match value? {
        Value::Number(number) => {
            let raw = number
                .as_i64()
                .or_else(|| number.as_f64().map(|float| float as i64))?;
            Some(if raw > 0 && raw < 100_000_000_000 {
                raw.saturating_mul(1000)
            } else {
                raw
            })
        }
        Value::String(text) => parse_iso_ms(text),
        _ => None,
    }
}

/// Flatten a transcript `content` value into conversational text.
///
/// Accepts a plain string or an array of blocks. Only text-like blocks are
/// kept; thinking, tool calls, tool results and images are skipped.
pub(crate) fn content_text(content: &Value) -> String {
    match content {
        Value::String(text) => text.clone(),
        Value::Array(items) => {
            let mut parts = Vec::new();
            for item in items {
                match item {
                    Value::String(text) => parts.push(text.clone()),
                    Value::Object(map) => {
                        let kind = map.get("type").and_then(Value::as_str).unwrap_or("text");
                        if kind == "text" || kind == "input_text" || kind == "output_text" {
                            if let Some(text) = map.get("text").and_then(Value::as_str) {
                                parts.push(text.to_string());
                            }
                        }
                    }
                    _ => {}
                }
            }
            parts.join("\n")
        }
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

/// Blocks of a given `type` inside a content array.
pub(crate) fn content_blocks<'a>(content: &'a Value, kinds: &[&str]) -> Vec<&'a Value> {
    let Some(items) = content.as_array() else {
        return Vec::new();
    };
    items
        .iter()
        .filter(|item| {
            item.get("type")
                .and_then(Value::as_str)
                .map(|kind| kinds.contains(&kind))
                .unwrap_or(false)
        })
        .collect()
}

/// Turn a string-or-object argument payload into JSON.
pub(crate) fn args_from_value(value: Option<&Value>) -> Value {
    match value {
        None | Some(Value::Null) => Value::Object(serde_json::Map::new()),
        Some(Value::String(text)) => {
            serde_json::from_str(text).unwrap_or_else(|_| serde_json::json!({ "raw": text }))
        }
        Some(other) => other.clone(),
    }
}

/// Deterministic message id for a harness-native record id.
pub(crate) fn message_id(harness: &str, native_session: &str, entry: &str) -> String {
    deterministic_id("message", &format!("{harness}:{native_session}:{entry}"))
}

/// Deterministic tool call id for a harness-native call id.
pub(crate) fn tool_call_id(harness: &str, native_session: &str, call: &str) -> String {
    deterministic_id("tool_call", &format!("{harness}:{native_session}:{call}"))
}

/// Derive a native session id from a transcript filename.
///
/// Pi names files `<timestamp>_<uuid>.jsonl`, Claude Code names them
/// `<session-uuid>.jsonl` and Codex names them `rollout-...-<uuid>.jsonl`.
pub(crate) fn native_id_from_path(path: &Path) -> String {
    let stem = path
        .file_stem()
        .map(|stem| stem.to_string_lossy().to_string())
        .unwrap_or_else(|| path.to_string_lossy().to_string());
    let stem = stem.strip_suffix(".jsonl").unwrap_or(&stem).to_string();
    match stem.rsplit_once('_') {
        Some((_, tail)) if !tail.is_empty() => tail.to_string(),
        _ => stem,
    }
}

/// Resolve the root id for a parent session, defaulting to the parent itself.
pub(crate) fn root_for_parent(db: &Db, parent_id: &str) -> Result<String> {
    Ok(match db.get_session(parent_id)? {
        Some(parent) => parent.root_session_id.unwrap_or(parent.id),
        None => parent_id.to_string(),
    })
}

/// Insert (or reuse) a synthetic empty message used to anchor a tool call that
/// arrived before any conversational message.
pub(crate) fn ensure_anchor_message(
    db: &Db,
    ctx: &IngestContext,
    session_id: &str,
    key: &str,
    timestamp: i64,
) -> Result<(String, bool)> {
    let id = deterministic_id("message", key);
    let inserted = db.insert_message(&MessageRow {
        id: id.clone(),
        session_id: session_id.to_string(),
        parent_id: None,
        role: "assistant".to_string(),
        content: String::new(),
        author_id: ctx.author_id.clone(),
        machine_id: ctx.machine_id.clone(),
        timestamp,
        meta: None,
    })?;
    Ok((id, inserted))
}

/// Extract normalized token-economics fields (`input_tokens`, `output_tokens`,
/// `cache_read_tokens`, `cache_write_tokens`, `cost_usd`) from a harness
/// message or usage object into `meta`.
///
/// Accepts either a wrapper object containing a `usage` / `tokens` sub-object
/// (like Pi, Claude Code, OpenCode, Command Code) or a flat usage object.
pub(crate) fn merge_usage_meta(meta: &mut serde_json::Map<String, Value>, source: &Value) {
    let usage = source
        .get("usage")
        .or_else(|| source.get("tokens"))
        .unwrap_or(source);

    if let Some(v) = first_u64(
        usage,
        &[
            "input_tokens",
            "inputTokens",
            "input",
            "prompt_tokens",
            "promptTokens",
        ],
    ) {
        meta.insert("input_tokens".to_string(), Value::from(v));
    }
    if let Some(v) = first_u64(
        usage,
        &[
            "output_tokens",
            "outputTokens",
            "output",
            "completion_tokens",
            "completionTokens",
        ],
    ) {
        meta.insert("output_tokens".to_string(), Value::from(v));
    }
    let cache_read = first_u64(
        usage,
        &[
            "cache_read_tokens",
            "cache_read_input_tokens",
            "cacheRead",
            "cache_read",
            "cached_tokens",
        ],
    )
    .or_else(|| {
        usage
            .get("cache")
            .and_then(|c| c.get("read"))
            .and_then(Value::as_u64)
    });
    if let Some(v) = cache_read {
        meta.insert("cache_read_tokens".to_string(), Value::from(v));
    }

    let cache_write = first_u64(
        usage,
        &[
            "cache_write_tokens",
            "cache_creation_input_tokens",
            "cacheWrite",
            "cache_write",
        ],
    )
    .or_else(|| {
        usage
            .get("cache")
            .and_then(|c| c.get("write"))
            .and_then(Value::as_u64)
    });
    if let Some(v) = cache_write {
        meta.insert("cache_write_tokens".to_string(), Value::from(v));
    }

    let cost = usage
        .get("cost")
        .and_then(|c| {
            c.as_f64()
                .or_else(|| c.get("total").and_then(Value::as_f64))
        })
        .or_else(|| first_f64(usage, &["cost_usd", "total_cost_usd", "costUSD"]))
        .or_else(|| first_f64(source, &["cost_usd", "total_cost_usd", "costUSD", "cost"]));
    if let Some(c) = cost {
        if let Some(num) = serde_json::Number::from_f64(c) {
            meta.insert("cost_usd".to_string(), Value::Number(num));
        }
    }
}

fn first_u64(obj: &Value, keys: &[&str]) -> Option<u64> {
    keys.iter()
        .find_map(|k| obj.get(*k).and_then(Value::as_u64))
}

fn first_f64(obj: &Value, keys: &[&str]) -> Option<f64> {
    keys.iter()
        .find_map(|k| obj.get(*k).and_then(Value::as_f64))
}

// ---------------------------------------------------------------------------
// Automatic edge extraction
// ---------------------------------------------------------------------------

const FILE_TOOL_NAMES: &[&str] = &[
    "read",
    "read_file",
    "write",
    "write_file",
    "edit",
    "edit_file",
    "multi_edit",
    "multiedit",
    "apply_patch",
    "patch",
    "notebookedit",
    "notebook_edit",
    "create_file",
    "view",
    "str_replace_editor",
    "grep",
    "ffgrep",
    "glob",
    "find",
    "fffind",
    "search",
];

const COMMAND_TOOL_NAMES: &[&str] = &[
    "bash",
    "shell",
    "shell_command",
    "exec_command",
    "run_command",
    "exec",
    "terminal",
    "cmd",
];

const FILE_PATH_KEYS: &[&str] = &[
    "path",
    "file_path",
    "filePath",
    "Path",
    "file",
    "target_file",
    "notebook_path",
    "filename",
    "relative_path",
    "paths",
    "files",
];

const COMMAND_KEYS: &[&str] = &["command", "cmd", "CommandLine"];

fn tool_name_matches(name: &str, names: &[&str]) -> bool {
    let lowered = name.trim().to_ascii_lowercase();
    names.iter().any(|candidate| *candidate == lowered)
}

/// Whether a tool name reads or writes file paths.
pub(crate) fn is_file_tool(name: &str) -> bool {
    tool_name_matches(name, FILE_TOOL_NAMES)
}

/// Whether a tool name executes a shell command.
pub(crate) fn is_command_tool(name: &str) -> bool {
    tool_name_matches(name, COMMAND_TOOL_NAMES)
}

/// File paths named by a tool call's arguments.
pub(crate) fn extract_paths(args: &Value) -> Vec<String> {
    let mut paths = Vec::new();
    for key in FILE_PATH_KEYS {
        let Some(value) = args.get(*key) else {
            continue;
        };
        match value {
            Value::String(text) if !text.trim().is_empty() => paths.push(text.clone()),
            Value::Array(items) => {
                for item in items {
                    if let Some(text) = item.as_str() {
                        if !text.trim().is_empty() {
                            paths.push(text.to_string());
                        }
                    }
                }
            }
            _ => {}
        }
    }
    paths
}

/// Shell command named by a tool call's arguments, flattened to one line.
pub(crate) fn extract_command(args: &Value) -> Option<String> {
    for key in COMMAND_KEYS {
        let Some(value) = args.get(*key) else {
            continue;
        };
        match value {
            Value::String(text) if !text.trim().is_empty() => return Some(text.clone()),
            Value::Array(items) => {
                let parts: Vec<&str> = items.iter().filter_map(Value::as_str).collect();
                if !parts.is_empty() {
                    return Some(parts.join(" "));
                }
            }
            _ => {}
        }
    }
    None
}

/// Strip `project_path` from a tool path so repo files are stored relative.
pub(crate) fn normalize_touched_path(project_path: Option<&str>, raw: &str) -> String {
    let raw = raw.trim();
    if raw.is_empty() {
        return String::new();
    }
    if let Some(project) = project_path {
        let project = project.trim().trim_end_matches('/');
        if !project.is_empty() {
            if raw == project {
                return ".".to_string();
            }
            if let Some(rest) = raw.strip_prefix(project) {
                if let Some(rest) = rest.strip_prefix('/') {
                    if !rest.is_empty() {
                        return rest.to_string();
                    }
                }
            }
        }
    }
    raw.strip_prefix("./").unwrap_or(raw).to_string()
}

/// Collapse whitespace and truncate on a char boundary.
pub(crate) fn truncate_single_line(text: &str, max_chars: usize) -> String {
    let joined = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if joined.chars().count() <= max_chars {
        joined
    } else {
        joined.chars().take(max_chars).collect()
    }
}

fn insert_edge(
    db: &Db,
    ctx: &IngestContext,
    session_id: &str,
    rel: &str,
    dst: &str,
    created_at: i64,
) -> Result<usize> {
    if dst.is_empty() {
        return Ok(0);
    }
    let edge = EdgeRow {
        id: deterministic_id("edge", &format!("{session_id}:{rel}:{dst}")),
        src_id: session_id.to_string(),
        rel: rel.to_string(),
        dst_id: dst.to_string(),
        scope: "personal".to_string(),
        author_id: ctx.author_id.clone(),
        machine_id: ctx.machine_id.clone(),
        created_at,
    };
    Ok(usize::from(db.insert_edge(&edge)?))
}

/// Emit `touched_file` edges for a file-oriented tool call.
pub(crate) fn emit_touched_file_edges(
    db: &Db,
    ctx: &IngestContext,
    session_id: &str,
    project_path: Option<&str>,
    tool_name: &str,
    args: &Value,
    created_at: i64,
) -> Result<usize> {
    if !is_file_tool(tool_name) {
        return Ok(0);
    }
    let mut seen = HashSet::new();
    let mut added = 0;
    for path in extract_paths(args) {
        let relative = normalize_touched_path(project_path, &path);
        if relative.is_empty() || !seen.insert(relative.clone()) {
            continue;
        }
        added += insert_edge(db, ctx, session_id, "touched_file", &relative, created_at)?;
    }
    Ok(added)
}

/// Emit a `failed_cmd` edge when a command tool failed.
pub(crate) fn emit_failed_command_edge(
    db: &Db,
    ctx: &IngestContext,
    session_id: &str,
    tool_name: &str,
    args: &Value,
    created_at: i64,
) -> Result<usize> {
    if !is_command_tool(tool_name) {
        return Ok(0);
    }
    let Some(command) = extract_command(args) else {
        return Ok(0);
    };
    let command = truncate_single_line(&command, 200);
    insert_edge(db, ctx, session_id, "failed_cmd", &command, created_at)
}

/// Emit every automatic edge implied by an inserted tool call.
pub(crate) fn emit_tool_call_edges(
    db: &Db,
    ctx: &IngestContext,
    session_id: &str,
    project_path: Option<&str>,
    tool_call: &ToolCallRow,
) -> Result<usize> {
    let mut added = emit_touched_file_edges(
        db,
        ctx,
        session_id,
        project_path,
        &tool_call.name,
        &tool_call.args,
        tool_call.timestamp,
    )?;
    if tool_call.is_error {
        added += emit_failed_command_edge(
            db,
            ctx,
            session_id,
            &tool_call.name,
            &tool_call.args,
            tool_call.timestamp,
        )?;
    }
    Ok(added)
}

/// Emit edges implied by a tool *result*.
///
/// The tool call is re-read from the database so `failed_cmd` uses the original
/// command even though result records only carry the call id.
pub(crate) fn emit_tool_result_edges(
    db: &Db,
    ctx: &IngestContext,
    session_id: &str,
    tool_call_id: &str,
    created_at: i64,
) -> Result<usize> {
    let Some(tool_call) = db.get_tool_call(tool_call_id)? else {
        return Ok(0);
    };
    if !tool_call.is_error {
        return Ok(0);
    }
    emit_failed_command_edge(
        db,
        ctx,
        session_id,
        &tool_call.name,
        &tool_call.args,
        created_at,
    )
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::path::Path;

    use serde_json::json;

    use super::*;
    use crate::config::HarnessPaths;
    use crate::db::{deterministic_session_id, SessionRow};

    fn test_ctx() -> IngestContext {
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

    fn session_row(id: &str, project_path: &str) -> SessionRow {
        SessionRow {
            id: id.to_string(),
            parent_session_id: None,
            root_session_id: None,
            parent_tool_call_id: None,
            agent_name: None,
            harness: "test".to_string(),
            native_id: Some(id.to_string()),
            repo_slug: None,
            project_path: project_path.to_string(),
            git_branch: None,
            author_id: "tester".to_string(),
            machine_id: "test-machine".to_string(),
            started_at: 1_700_000_000_000,
            meta: None,
            first_user_preview: None,
        }
    }

    fn tool_call(name: &str, args: Value, is_error: bool) -> ToolCallRow {
        ToolCallRow {
            id: deterministic_id("tool_call", &format!("test:{name}")),
            session_id: deterministic_session_id("test", "s1"),
            message_id: "msg".to_string(),
            name: name.to_string(),
            args,
            output: None,
            is_error,
            author_id: "tester".to_string(),
            machine_id: "test-machine".to_string(),
            timestamp: 1_700_000_000_100,
        }
    }

    #[test]
    fn scan_keeps_partial_trailing_line_for_next_pass() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("scan.jsonl");
        std::fs::write(&path, "{\"a\":1}\n{\"b\":2}").unwrap();

        let first = scan_jsonl_file(&path, None).unwrap();
        assert_eq!(first.start_offset, 0);
        assert_eq!(first.lines.len(), 1);
        assert_eq!(first.lines[0].text, "{\"a\":1}");
        assert_eq!(first.new_offset, "{\"a\":1}\n".len() as i64);
        assert_eq!(first.new_offset, first.file_size - "{\"b\":2}".len() as i64);

        let cursor = cursor_at("test", &path, &first);
        std::fs::write(&path, "{\"a\":1}\n{\"b\":2}\n").unwrap();
        let second = scan_jsonl_file(&path, Some(&cursor)).unwrap();
        assert_eq!(second.start_offset, first.new_offset);
        assert_eq!(second.lines.len(), 1);
        assert_eq!(second.lines[0].text, "{\"b\":2}");

        let cursor = cursor_at("test", &path, &second);
        let third = scan_jsonl_file(&path, Some(&cursor)).unwrap();
        assert!(third.skipped);
        assert!(third.lines.is_empty());
        assert_eq!(third.new_offset, third.file_size);
    }

    #[test]
    fn scan_restarts_at_zero_after_truncate() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("truncate.jsonl");
        std::fs::write(&path, "{\"a\":1}\n{\"b\":2}\n").unwrap();
        let first = scan_jsonl_file(&path, None).unwrap();
        assert_eq!(first.lines.len(), 2);
        let cursor = cursor_at("test", &path, &first);

        std::fs::write(&path, "{\"c\":3}\n").unwrap();
        let second = scan_jsonl_file(&path, Some(&cursor)).unwrap();
        assert_eq!(second.start_offset, 0);
        assert_eq!(second.lines.len(), 1);
        assert_eq!(second.lines[0].text, "{\"c\":3}");
    }

    #[test]
    fn touched_file_edges_are_relative_and_deduplicated() {
        let db = Db::open_in_memory().unwrap();
        let ctx = test_ctx();
        let session_id = deterministic_session_id("test", "s1");
        db.insert_session(&session_row(&session_id, "/work/project"))
            .unwrap();

        let call = tool_call(
            "read",
            json!({
                "path": "/work/project/src/main.rs",
                "file_path": "/work/project/src/main.rs"
            }),
            false,
        );
        let added =
            emit_tool_call_edges(&db, &ctx, &session_id, Some("/work/project"), &call).unwrap();
        assert_eq!(added, 1);

        let edges = db.get_edges_for_src(&session_id).unwrap();
        assert_eq!(edges.len(), 1);
        assert_eq!(edges[0].rel, "touched_file");
        assert_eq!(edges[0].dst_id, "src/main.rs");
        assert_eq!(edges[0].scope, "personal");

        let root = tool_call("grep", json!({"path": "/work/project"}), false);
        emit_tool_call_edges(&db, &ctx, &session_id, Some("/work/project"), &root).unwrap();
        let edges = db.get_edges_for_src(&session_id).unwrap();
        assert!(edges.iter().any(|edge| edge.dst_id == "."));
    }

    #[test]
    fn failed_cmd_edges_are_single_line_and_truncated() {
        let db = Db::open_in_memory().unwrap();
        let ctx = test_ctx();
        let session_id = deterministic_session_id("test", "s1");
        db.insert_session(&session_row(&session_id, "/work/project"))
            .unwrap();

        let long = format!("echo hello\n  {}", "x".repeat(400));
        let call = tool_call("Bash", json!({"command": long}), true);
        let added = emit_tool_call_edges(&db, &ctx, &session_id, None, &call).unwrap();
        assert_eq!(added, 1);
        let edges = db.get_edges_for_src(&session_id).unwrap();
        let edge = edges.iter().find(|edge| edge.rel == "failed_cmd").unwrap();
        assert!(edge.dst_id.starts_with("echo hello x"));
        assert!(!edge.dst_id.contains('\n'));
        assert!(edge.dst_id.chars().count() <= 200);

        // A failing non-command tool does not produce a failed_cmd edge.
        let read = tool_call("read", json!({"path": "/work/project/a.rs"}), true);
        emit_tool_call_edges(&db, &ctx, &session_id, None, &read).unwrap();
        let edges = db.get_edges_for_src(&session_id).unwrap();
        assert_eq!(
            edges.iter().filter(|edge| edge.rel == "failed_cmd").count(),
            1
        );
    }

    #[test]
    fn sync_local_all_ingests_pi_then_skips_unchanged_file() {
        let dir = tempfile::tempdir().unwrap();
        let pi_dir = dir.path().join("pi");
        let path = pi_dir.join("--project--").join("session.jsonl");
        write_jsonl(
            &path,
            &[
                json!({
                    "type": "session",
                    "version": 3,
                    "id": "sync-1",
                    "timestamp": "2026-01-01T00:00:00.000Z",
                    "cwd": "/work/project"
                }),
                json!({
                    "type": "message",
                    "id": "u1",
                    "parentId": null,
                    "timestamp": "2026-01-01T00:00:01.000Z",
                    "message": {
                        "role": "user",
                        "content": [{"type": "text", "text": "hello sync"}],
                        "timestamp": 1_700_000_001_000i64
                    }
                }),
            ],
        );
        let config = Config {
            harness_paths: HarnessPaths {
                pi_sessions_dir: Some(pi_dir.clone()),
                claude_projects_dir: Some(dir.path().join("claude")),
                codex_sessions_dir: Some(dir.path().join("codex")),
                codex_archived_dir: Some(dir.path().join("codex-archived")),
                antigravity_dir: Some(dir.path().join("antigravity")),
                kimi_code_dir: Some(dir.path().join("no-kimi-code")),
                kimi_legacy_dir: Some(dir.path().join("no-kimi")),
                command_code_dir: Some(dir.path().join("no-command-code")),
                zcode_dir: Some(dir.path().join("no-zcode")),
                opencode_dir: Some(dir.path().join("no-opencode")),
            },
            ..Config::default()
        };
        let db = Db::open_in_memory().unwrap();

        let first = sync_local_all(&db, &config).unwrap();
        assert_eq!(first.files_scanned, 1);
        assert_eq!(first.files_updated, 1);
        assert_eq!(first.sessions_added, 1);
        assert_eq!(first.messages_added, 1);

        let key = path.to_string_lossy().to_string();
        let cursor = db.get_ingest_cursor(&key).unwrap().unwrap();
        assert_eq!(cursor.harness, "pi");
        assert_eq!(cursor.byte_offset, cursor.file_size);
        assert_eq!(
            db.messages_for_session(&deterministic_session_id("pi", "sync-1"))
                .unwrap()
                .len(),
            1
        );

        let second = sync_local_all(&db, &config).unwrap();
        assert_eq!(second.files_scanned, 1);
        assert_eq!(second.files_updated, 0);
        assert_eq!(second.sessions_added, 0);
        assert_eq!(second.messages_added, 0);
        assert_eq!(
            db.messages_for_session(&deterministic_session_id("pi", "sync-1"))
                .unwrap()
                .len(),
            1
        );
    }

    #[test]
    fn sync_local_all_skips_malformed_file_and_continues() {
        let dir = tempfile::tempdir().unwrap();
        let pi_dir = dir.path().join("pi");
        write_jsonl(
            &pi_dir.join("bad.jsonl"),
            &[
                json!({"type": "session", "id": "bad-1", "cwd": "/work/bad"}),
                json!({"type": "message", "id": "m1", "message": {"role": "bogus", "content": "skip me"}}),
            ],
        );
        write_jsonl(
            &pi_dir.join("good.jsonl"),
            &[
                json!({"type": "session", "id": "good-1", "cwd": "/work/good"}),
                json!({
                    "type": "message",
                    "id": "m1",
                    "message": {"role": "user", "content": [{"type": "text", "text": "survivor"}]}
                }),
            ],
        );
        let config = Config {
            harness_paths: HarnessPaths {
                pi_sessions_dir: Some(pi_dir),
                claude_projects_dir: Some(dir.path().join("claude")),
                codex_sessions_dir: Some(dir.path().join("codex")),
                codex_archived_dir: Some(dir.path().join("codex-archived")),
                antigravity_dir: Some(dir.path().join("antigravity")),
                kimi_code_dir: Some(dir.path().join("no-kimi-code")),
                kimi_legacy_dir: Some(dir.path().join("no-kimi")),
                command_code_dir: Some(dir.path().join("no-command-code")),
                zcode_dir: Some(dir.path().join("no-zcode")),
                opencode_dir: Some(dir.path().join("no-opencode")),
            },
            ..Config::default()
        };
        let db = Db::open_in_memory().unwrap();
        let stats = sync_local_all(&db, &config).unwrap();
        assert_eq!(stats.files_scanned, 2);
        assert_eq!(stats.messages_added, 1);
        let hits = db
            .search(&crate::db::SearchFilter {
                query: "survivor".to_string(),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(hits.len(), 1);
    }

    #[test]
    fn ingest_stdin_dispatches_pi_and_generic() {
        let db = Db::open_in_memory().unwrap();
        let ctx = test_ctx();
        let pi_stream = "
{\"type\":\"session\",\"id\":\"stdin-1\",\"cwd\":\"/work/stdin\"}
{\"type\":\"message\",\"id\":\"u1\",\"message\":{\"role\":\"user\",\"content\":[{\"type\":\"text\",\"text\":\"from stdin\"}]}}
"
            .trim()
            .to_string();
        let first =
            ingest_stdin(&db, "pi", Cursor::new(pi_stream.clone().into_bytes()), &ctx).unwrap();
        assert_eq!(first.sessions_added, 1);
        assert_eq!(first.messages_added, 1);

        let second = ingest_stdin(&db, "pi", Cursor::new(pi_stream.into_bytes()), &ctx).unwrap();
        assert_eq!(second.sessions_added, 0);
        assert_eq!(second.messages_added, 0);

        // An unknown `--harness <name>` is normalized by the generic adapter
        // but keeps the caller's name on the rows it writes.
        let generic = "{\"session_id\":\"g1\",\"role\":\"user\",\"content\":\"generic hello\"}\n";
        let third = ingest_stdin(
            &db,
            "Cursor",
            Cursor::new(generic.as_bytes().to_vec()),
            &ctx,
        )
        .unwrap();
        assert_eq!(third.sessions_added, 1);
        assert_eq!(third.messages_added, 1);
        let cursor_session = db
            .get_session(&deterministic_session_id("cursor", "g1"))
            .unwrap()
            .unwrap();
        assert_eq!(cursor_session.harness, "cursor");

        let empty = ingest_stdin(&db, "pi", Cursor::new(Vec::new()), &ctx).unwrap();
        assert_eq!(empty, IngestStats::default());
    }

    #[test]
    fn ingest_stdin_dispatches_antigravity_and_agy() {
        let db = Db::open_in_memory().unwrap();
        let ctx = test_ctx();
        let stream = format!(
            "{}\n{}\n",
            json!({
                "conversation_id": "agy-1",
                "step_index": 0,
                "source": "USER_EXPLICIT",
                "type": "USER_INPUT",
                "status": "DONE",
                "created_at": "2026-12-01T06:56:25Z",
                "content": "<USER_REQUEST>\nhi from antigravity\n</USER_REQUEST>"
            }),
            json!({
                "conversation_id": "agy-1",
                "step_index": 1,
                "source": "MODEL",
                "type": "PLANNER_RESPONSE",
                "status": "DONE",
                "created_at": "2026-12-01T06:56:26Z",
                "content": "ack",
                "tool_calls": []
            })
        );
        let stats = ingest_stdin(&db, "agy", Cursor::new(stream.into_bytes()), &ctx).unwrap();
        assert_eq!(stats.sessions_added, 1);
        assert_eq!(stats.messages_added, 2);
        let session = db
            .get_session(&deterministic_session_id("antigravity", "agy-1"))
            .unwrap()
            .unwrap();
        assert_eq!(session.harness, "antigravity");
        assert_eq!(
            db.messages_for_session(&session.id).unwrap()[0].content,
            "hi from antigravity"
        );
    }

    #[test]
    fn ingest_stdin_dispatches_kimi_and_command_code() {
        let db = Db::open_in_memory().unwrap();
        let ctx = test_ctx();

        for alias in ["kimi", "kimi-code", "kimi_code"] {
            // Each alias gets its own native id, so this asserts dispatch
            // rather than re-ingesting the same stream.
            let stream = format!(
                "{}\n{}\n{}\n",
                json!({"type": "session", "id": format!("kimi-{alias}"), "cwd": "/work/kimi"}),
                json!({
                    "type": "context.append_message",
                    "message": {"id": "u1", "role": "user", "content": [{"type": "text", "text": "kimi hello"}]},
                    "time": 1_700_000_001_000i64
                }),
                json!({
                    "type": "context.append_loop_event",
                    "event": {"type": "content.part", "uuid": "p1", "part": {"type": "text", "text": "kimi ack"}},
                    "time": 1_700_000_002_000i64
                })
            );
            let stats = ingest_stdin(&db, alias, Cursor::new(stream.into_bytes()), &ctx).unwrap();
            assert_eq!(stats.sessions_added, 1, "alias {alias}");
            assert_eq!(stats.messages_added, 2, "alias {alias}");
            let session = db
                .get_session(&deterministic_session_id(
                    "kimi-code",
                    &format!("kimi-{alias}"),
                ))
                .unwrap()
                .unwrap();
            assert_eq!(session.harness, "kimi-code");
            assert_eq!(session.project_path, "/work/kimi");
        }

        for alias in ["command-code", "command_code", "commandcode"] {
            let stream = format!(
                "{}\n{}\n",
                json!({
                    "type": "session",
                    "version": 3,
                    "id": format!("cc-{alias}"),
                    "timestamp": "2026-09-07T05:08:52.046Z",
                    "cwd": "/work/cc"
                }),
                json!({
                    "type": "message",
                    "id": "m1",
                    "parentId": null,
                    "timestamp": "2026-09-07T05:08:57.725Z",
                    "message": {"role": "user", "content": [{"type": "text", "text": "cc hello"}]}
                })
            );
            let stats = ingest_stdin(&db, alias, Cursor::new(stream.into_bytes()), &ctx).unwrap();
            assert_eq!(stats.sessions_added, 1, "alias {alias}");
            assert_eq!(stats.messages_added, 1, "alias {alias}");
            let session = db
                .get_session(&deterministic_session_id(
                    "command-code",
                    &format!("cc-{alias}"),
                ))
                .unwrap()
                .unwrap();
            assert_eq!(session.harness, "command-code");
            assert_eq!(session.project_path, "/work/cc");
        }
    }

    #[test]
    fn ingest_stdin_dispatches_claude_and_codex() {
        let db = Db::open_in_memory().unwrap();
        let ctx = test_ctx();

        let claude = "{\"type\":\"user\",\"sessionId\":\"cl-1\",\"uuid\":\"u1\",\"cwd\":\"/work/cl\",\"timestamp\":\"2026-01-01T00:00:00.000Z\",\"message\":{\"role\":\"user\",\"content\":\"claude hello\"}}\n";
        ingest_stdin(
            &db,
            "claude-code",
            Cursor::new(claude.as_bytes().to_vec()),
            &ctx,
        )
        .unwrap();
        let claude_session = db
            .get_session(&deterministic_session_id("claude-code", "cl-1"))
            .unwrap()
            .unwrap();
        assert_eq!(claude_session.harness, "claude-code");

        let codex = format!(
            "{}\n{}\n",
            json!({
                "type": "session_meta",
                "payload": {"id": "cx-stdin", "cwd": "/work/cx"}
            }),
            json!({
                "type": "response_item",
                "payload": {
                    "type": "message",
                    "id": "m1",
                    "role": "user",
                    "content": [{"type": "input_text", "text": "codex hello"}]
                }
            })
        );
        ingest_stdin(&db, "codex", Cursor::new(codex.into_bytes()), &ctx).unwrap();
        let codex_session = db
            .get_session(&deterministic_session_id("codex", "cx-stdin"))
            .unwrap()
            .unwrap();
        assert_eq!(codex_session.harness, "codex");
    }

    #[test]
    fn content_text_skips_thinking_and_keeps_text_blocks() {
        let content = json!([
            {"type": "thinking", "thinking": "not stored"},
            {"type": "text", "text": "first"},
            {"type": "text", "text": "second"},
            {"type": "toolCall", "id": "x"}
        ]);
        assert_eq!(content_text(&content), "first\nsecond");
        assert_eq!(content_text(&json!("plain")), "plain");
        assert_eq!(content_blocks(&content, &["toolCall"]).len(), 1);
    }

    #[test]
    fn anchor_message_is_deterministic_and_counted_once() {
        let db = Db::open_in_memory().unwrap();
        let ctx = test_ctx();
        let session_id = deterministic_session_id("test", "s1");
        db.insert_session(&session_row(&session_id, "/work/project"))
            .unwrap();
        let (first, inserted) =
            ensure_anchor_message(&db, &ctx, &session_id, "test:s1:anchor", 1).unwrap();
        assert!(inserted);
        let (second, inserted) =
            ensure_anchor_message(&db, &ctx, &session_id, "test:s1:anchor", 2).unwrap();
        assert_eq!(first, second);
        assert!(!inserted);
        assert_eq!(
            db.messages_for_session(&session_id).unwrap()[0].role,
            "assistant".to_string()
        );
    }

    #[test]
    fn merge_usage_meta_normalizes_harness_shapes() {
        // Pi shape: usage.{input, output, cacheRead, cacheWrite, cost.total}
        let mut pi_meta = serde_json::Map::new();
        merge_usage_meta(
            &mut pi_meta,
            &json!({
                "usage": {
                    "input": 1200,
                    "output": 340,
                    "cacheRead": 800,
                    "cacheWrite": 150,
                    "cost": { "total": 0.0125 }
                }
            }),
        );
        assert_eq!(pi_meta["input_tokens"], json!(1200));
        assert_eq!(pi_meta["output_tokens"], json!(340));
        assert_eq!(pi_meta["cache_read_tokens"], json!(800));
        assert_eq!(pi_meta["cache_write_tokens"], json!(150));
        assert_eq!(pi_meta["cost_usd"], json!(0.0125));

        // Claude Code shape: usage.{input_tokens, output_tokens, cache_read_input_tokens, cache_creation_input_tokens}
        let mut cc_meta = serde_json::Map::new();
        merge_usage_meta(
            &mut cc_meta,
            &json!({
                "usage": {
                    "input_tokens": 500,
                    "output_tokens": 200,
                    "cache_read_input_tokens": 4000,
                    "cache_creation_input_tokens": 300
                },
                "costUSD": 0.042
            }),
        );
        assert_eq!(cc_meta["input_tokens"], json!(500));
        assert_eq!(cc_meta["output_tokens"], json!(200));
        assert_eq!(cc_meta["cache_read_tokens"], json!(4000));
        assert_eq!(cc_meta["cache_write_tokens"], json!(300));
        assert_eq!(cc_meta["cost_usd"], json!(0.042));

        // OpenCode shape: tokens.{input, output, cache.{read, write}} + top-level cost
        let mut oc_meta = serde_json::Map::new();
        merge_usage_meta(
            &mut oc_meta,
            &json!({
                "tokens": { "input": 900, "output": 100, "cache": { "read": 250, "write": 50 } },
                "cost": 0.005
            }),
        );
        assert_eq!(oc_meta["input_tokens"], json!(900));
        assert_eq!(oc_meta["output_tokens"], json!(100));
        assert_eq!(oc_meta["cache_read_tokens"], json!(250));
        assert_eq!(oc_meta["cache_write_tokens"], json!(50));
        assert_eq!(oc_meta["cost_usd"], json!(0.005));
    }
}
