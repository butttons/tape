//! Kimi Code adapter (`~/.kimi-code`, plus the legacy `~/.kimi` layout).
//!
//! Kimi Code keeps one directory per session:
//!
//! ```text
//! <kimi_code_dir>/sessions/<workspace_dir>/session_<uuid>/
//!     state.json              session id, cwd, created time, title, agent tree
//!     agents/main/wire.jsonl  the main agent's event log
//!     agents/agent-0/...      one directory per subagent
//! ```
//!
//! `wire.jsonl` is an append-only event log (protocol v1.5), so it is scanned
//! from the cursor's byte offset like any other JSONL transcript. Conversations
//! are reconstructed from three record families:
//!
//!   * `context.append_message` - user (and occasional system) turns,
//!   * `turn.steer` - user input that arrived mid-turn,
//!   * `context.append_loop_event` - assistant text parts, tool calls and tool
//!     results (`content.part` / `tool.call` / `tool.result`).
//!
//! Two traps this adapter deliberately avoids:
//!
//!   * `turn.prompt` carries the same text as the `context.append_message` that
//!     immediately follows it, so only the latter is ingested.
//!   * `content.part` records also carry `think` parts; those never become
//!     messages.
//!
//! The legacy Kimi CLI (v1, `~/.kimi`) wrote OpenAI-style
//! `sessions/<hash>/<uuid>/context.jsonl`; those files are ingested through the
//! same session machinery.

use std::fs;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

use anyhow::Result;
use serde_json::{json, Value};

use super::{
    args_from_value, collect_reader_lines, content_blocks, content_text, cursor_at,
    discover_files_with_suffixes, emit_tool_call_edges, emit_tool_result_edges,
    ensure_anchor_message, first_line_json, message_id, now_ms, parse_line, scan_jsonl_file,
    tool_call_id, value_timestamp_ms, HarnessAdapter, IngestContext, IngestStats, JsonlLine,
};
use crate::config::{detect_repo_info, Config};
use crate::db::{
    deterministic_id, deterministic_session_id, Db, IngestCursor, MessageRow, SessionRow,
    ToolCallRow,
};

/// Harness name stored on every row this adapter writes.
pub const HARNESS: &str = "kimi-code";

/// One `wire.jsonl` per agent under a Kimi Code session directory.
const WIRE_FILE: &str = "wire.jsonl";
/// Legacy Kimi CLI transcript file.
const LEGACY_FILE: &str = "context.jsonl";

/// Adapter for Kimi Code transcripts.
pub struct KimiCodeAdapter;

impl HarnessAdapter for KimiCodeAdapter {
    fn name(&self) -> &'static str {
        HARNESS
    }

    fn discover_files(&self, config: &Config) -> Vec<PathBuf> {
        discover(config)
    }

    fn ingest_file(
        &self,
        db: &Db,
        path: &Path,
        cursor: Option<&IngestCursor>,
        ctx: &IngestContext,
    ) -> Result<(IngestCursor, IngestStats)> {
        ingest_path(db, path, cursor, ctx)
    }
}

/// Ingest a Kimi Code stream from an arbitrary reader (stdin).
///
/// Accepts both formats: a `wire.jsonl` event stream, or legacy OpenAI-style
/// `context.jsonl` lines. A leading `{"type":"session", "id":..., "cwd":...}`
/// record is honoured when present, so an exporter can name the session.
pub fn ingest_reader<R: BufRead>(db: &Db, reader: R, ctx: &IngestContext) -> Result<IngestStats> {
    let lines = collect_reader_lines(reader)?;
    if lines.is_empty() {
        return Ok(IngestStats::default());
    }
    let mut stats = IngestStats::default();

    if is_legacy_stream(&lines) {
        let native_id = deterministic_id("native", &lines[0].text);
        let session = insert_legacy_session(db, ctx, &native_id, "", now_ms(), &mut stats)?;
        let mut state = KimiState::new(db, ctx, session);
        for line in &lines {
            state.ingest_legacy_line(line, &mut stats)?;
        }
        return Ok(stats);
    }

    let header = lines
        .iter()
        .find_map(|line| serde_json::from_str::<Value>(&line.text).ok())
        .filter(|record| record.get("type").and_then(Value::as_str) == Some("session"));
    let native_id = header
        .as_ref()
        .and_then(|record| record.get("id").and_then(Value::as_str))
        .map(str::to_string)
        .unwrap_or_else(|| deterministic_id("native", &lines[0].text));
    let project_path = header
        .as_ref()
        .and_then(|record| record.get("cwd").and_then(Value::as_str))
        .map(str::to_string)
        .or_else(|| cwd_from_records(lines.iter().map(|line| line.text.as_str())))
        .unwrap_or_default();
    let started_at = header
        .as_ref()
        .and_then(|record| value_timestamp_ms(record.get("timestamp")))
        .or_else(|| {
            lines.iter().find_map(|line| {
                let record = serde_json::from_str::<Value>(&line.text).ok()?;
                (record.get("type").and_then(Value::as_str) == Some("metadata"))
                    .then(|| value_timestamp_ms(record.get("created_at")))
                    .flatten()
            })
        })
        .unwrap_or_else(now_ms);
    let session = insert_session(
        db,
        ctx,
        SessionSpec::new(&native_id, &project_path, started_at),
        &mut stats,
    )?;
    let mut state = KimiState::new(db, ctx, session);
    for line in &lines {
        state.ingest_line(line, &mut stats)?;
    }
    Ok(stats)
}

// ---------------------------------------------------------------------------
// Discovery
// ---------------------------------------------------------------------------

fn discover(config: &Config) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for (root, name) in [
        (config.harness_paths.kimi_code_dir(), WIRE_FILE),
        (config.harness_paths.kimi_legacy_dir(), LEGACY_FILE),
    ] {
        let found = discover_files_with_suffixes(&root.join("sessions"), &[name]);
        files.extend(
            found
                .into_iter()
                .filter(|path| path.file_name().and_then(|file| file.to_str()) == Some(name)),
        );
    }
    files.sort();
    files.dedup();
    files
}

fn is_legacy_path(path: &Path) -> bool {
    path.file_name().and_then(|name| name.to_str()) == Some(LEGACY_FILE)
}

// ---------------------------------------------------------------------------
// Session resolution
// ---------------------------------------------------------------------------

struct WireLayout {
    /// `<workspace_dir>` component, e.g. `wd_demo_1a2b3c4d5e6f`.
    workspace_dir: Option<String>,
    session_dir: PathBuf,
    /// Directory name, e.g. `session_aa910bbb-...`.
    dir_session_id: String,
    /// `main`, `agent-0`, ...
    agent_id: String,
}

fn wire_layout(path: &Path) -> WireLayout {
    let parent = path.parent().unwrap_or(path);
    let session_dir = path
        .ancestors()
        .find(|ancestor| {
            ancestor
                .file_name()
                .and_then(|name| name.to_str())
                .map(|name| name.starts_with("session_"))
                .unwrap_or(false)
        })
        .map(Path::to_path_buf)
        .unwrap_or_else(|| parent.to_path_buf());
    let workspace_dir = session_dir
        .parent()
        .and_then(|dir| dir.file_name())
        .map(|name| name.to_string_lossy().to_string());
    let dir_session_id = session_dir
        .file_name()
        .map(|name| name.to_string_lossy().to_string())
        .unwrap_or_else(|| deterministic_id("native", &session_dir.to_string_lossy()));
    let relative: Vec<String> = path
        .strip_prefix(&session_dir)
        .ok()
        .map(|rel| {
            rel.components()
                .map(|part| part.as_os_str().to_string_lossy().to_string())
                .collect()
        })
        .unwrap_or_default();
    // `<session_dir>/agents/<agent_id>/wire.jsonl`
    let agent_id = relative
        .get(1)
        .cloned()
        .unwrap_or_else(|| "main".to_string());
    WireLayout {
        workspace_dir,
        session_dir,
        dir_session_id,
        agent_id,
    }
}

fn ingest_path(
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

    let legacy = is_legacy_path(path);
    let session = if legacy {
        let session_dir = path.parent().unwrap_or(path);
        let native_id = session_dir
            .file_name()
            .map(|name| name.to_string_lossy().to_string())
            .unwrap_or_else(|| deterministic_id("native", &path.to_string_lossy()));
        let state = read_json(&session_dir.join("state.json"))
            .or_else(|| read_json(&session_dir.join("metadata.json")));
        let project_path = state.as_ref().and_then(state_cwd).unwrap_or_default();
        let started_at = state
            .as_ref()
            .and_then(|value| {
                value_timestamp_ms(value.get("createdAt").or_else(|| value.get("created_at")))
            })
            .unwrap_or_else(now_ms);
        insert_legacy_session(db, ctx, &native_id, &project_path, started_at, &mut stats)?
    } else {
        ensure_wire_session(db, ctx, path, &mut stats)?
    };

    let mut state = KimiState::new(db, ctx, session);
    for line in &scan.lines {
        if legacy {
            state.ingest_legacy_line(line, &mut stats)?;
        } else {
            state.ingest_line(line, &mut stats)?;
        }
    }

    Ok((cursor_at(HARNESS, path, &scan), stats))
}

fn ensure_wire_session(
    db: &Db,
    ctx: &IngestContext,
    path: &Path,
    stats: &mut IngestStats,
) -> Result<KimiSession> {
    let layout = wire_layout(path);
    let state = read_json(&layout.session_dir.join("state.json"));
    let native_session = state
        .as_ref()
        .and_then(|value| value.get("id").and_then(Value::as_str))
        .map(str::to_string)
        .unwrap_or_else(|| layout.dir_session_id.clone());
    let project_path = state
        .as_ref()
        .and_then(state_cwd)
        .or_else(|| workspace_root(&layout.session_dir, layout.workspace_dir.as_deref()))
        .or_else(|| wire_cwd(path))
        .unwrap_or_default();
    let started_at = state
        .as_ref()
        .and_then(|value| value_timestamp_ms(value.get("createdAt")))
        .or_else(|| wire_created_at(path))
        .unwrap_or_else(now_ms);
    let title = state
        .as_ref()
        .and_then(|value| value.get("title"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|title| !title.is_empty())
        .map(str::to_string);

    let (parent_native, agent_name) = agent_link(state.as_ref(), &native_session, &layout.agent_id);
    let native_id = if layout.agent_id == "main" {
        native_session.clone()
    } else {
        format!("{native_session}:{}", layout.agent_id)
    };
    let root_session_id =
        (layout.agent_id != "main").then(|| deterministic_session_id(HARNESS, &native_session));

    let mut spec = SessionSpec::new(&native_id, &project_path, started_at);
    spec.meta = title.map(|title| json!({ "title": title }));
    spec.agent_name = agent_name;
    spec.parent_session_id = parent_native
        .as_deref()
        .map(|parent| deterministic_session_id(HARNESS, parent));
    spec.root_session_id = root_session_id;
    insert_session(db, ctx, spec, stats)
}

fn insert_legacy_session(
    db: &Db,
    ctx: &IngestContext,
    native_id: &str,
    project_path: &str,
    started_at: i64,
    stats: &mut IngestStats,
) -> Result<KimiSession> {
    insert_session(
        db,
        ctx,
        SessionSpec::new(native_id, project_path, started_at),
        stats,
    )
}

/// Everything an adapter knows about a session before it ingests any records.
struct SessionSpec<'a> {
    native_id: &'a str,
    project_path: &'a str,
    started_at: i64,
    meta: Option<Value>,
    parent_session_id: Option<String>,
    root_session_id: Option<String>,
    agent_name: Option<String>,
}

impl<'a> SessionSpec<'a> {
    fn new(native_id: &'a str, project_path: &'a str, started_at: i64) -> Self {
        Self {
            native_id,
            project_path,
            started_at,
            meta: None,
            parent_session_id: None,
            root_session_id: None,
            agent_name: None,
        }
    }
}

fn insert_session(
    db: &Db,
    ctx: &IngestContext,
    spec: SessionSpec<'_>,
    stats: &mut IngestStats,
) -> Result<KimiSession> {
    let SessionSpec {
        native_id,
        project_path,
        started_at,
        meta,
        parent_session_id,
        root_session_id,
        agent_name,
    } = spec;
    let (repo_slug, git_branch) = if project_path.is_empty() {
        (None, None)
    } else {
        detect_repo_info(Path::new(project_path))
    };
    let session_id = deterministic_session_id(HARNESS, native_id);
    let added = db.insert_session(&SessionRow {
        id: session_id.clone(),
        parent_session_id,
        root_session_id,
        parent_tool_call_id: None,
        agent_name,
        harness: HARNESS.to_string(),
        native_id: Some(native_id.to_string()),
        repo_slug,
        project_path: project_path.to_string(),
        git_branch,
        author_id: ctx.author_id.clone(),
        machine_id: ctx.machine_id.clone(),
        started_at,
        meta,
        first_user_preview: None,
    })?;
    if added {
        stats.sessions_added += 1;
    }
    Ok(KimiSession {
        native_id: native_id.to_string(),
        session_id,
        project_path: project_path.to_string(),
    })
}

/// Subagent linkage for one agent directory.
///
/// The main agent keeps the session id and an empty parent; every other agent
/// is `<session>:<agent>` and hangs off `parentAgentId` (a bare `main` means
/// the session itself).
fn agent_link(
    state: Option<&Value>,
    native_session: &str,
    agent_id: &str,
) -> (Option<String>, Option<String>) {
    if agent_id == "main" {
        return (None, None);
    }
    let agent = state
        .and_then(|value| value.get("agents"))
        .and_then(|agents| agents.get(agent_id));
    let parent_native = match agent
        .and_then(|value| value.get("parentAgentId"))
        .and_then(Value::as_str)
    {
        None | Some("") | Some("main") => native_session.to_string(),
        Some(parent) => format!("{native_session}:{parent}"),
    };
    let agent_name = agent
        .and_then(|value| value.get("type"))
        .and_then(Value::as_str)
        .filter(|kind| !kind.is_empty())
        .unwrap_or(agent_id)
        .to_string();
    (Some(parent_native), Some(agent_name))
}

fn state_cwd(state: &Value) -> Option<String> {
    ["cwd", "workDir", "work_dir"]
        .iter()
        .find_map(|key| state.get(*key).and_then(Value::as_str))
        .map(str::to_string)
        .filter(|cwd| !cwd.trim().is_empty())
}

/// `workspaces.json` (next to `sessions/`) maps a workspace directory to its
/// root, which is the only place the cwd survives for older `state.json`s.
fn workspace_root(session_dir: &Path, workspace_dir: Option<&str>) -> Option<String> {
    let key = workspace_dir?;
    for ancestor in session_dir.ancestors().skip(1) {
        let index = ancestor.join("workspaces.json");
        if !index.is_file() {
            continue;
        }
        let Some(value) = read_json(&index) else {
            continue;
        };
        if let Some(root) = value
            .get("workspaces")
            .and_then(|workspaces| workspaces.get(key))
            .and_then(|entry| entry.get("root"))
            .and_then(Value::as_str)
        {
            return Some(root.to_string());
        }
    }
    None
}

fn wire_created_at(path: &Path) -> Option<i64> {
    first_line_json(path).and_then(|record| value_timestamp_ms(record.get("created_at")))
}

/// Last-resort cwd recovery: older wire logs record cwd on `config.update`.
fn wire_cwd(path: &Path) -> Option<String> {
    let file = fs::File::open(path).ok()?;
    let lines = BufReader::new(file)
        .lines()
        .take(64)
        .map_while(|line| line.ok());
    cwd_from_records(lines)
}

fn cwd_from_records<I, S>(records: I) -> Option<String>
where
    I: Iterator<Item = S>,
    S: AsRef<str>,
{
    for text in records.take(64) {
        let Ok(record) = serde_json::from_str::<Value>(text.as_ref()) else {
            continue;
        };
        if let Some(cwd) = record.get("cwd").and_then(Value::as_str) {
            if !cwd.trim().is_empty() {
                return Some(cwd.to_string());
            }
        }
    }
    None
}

fn read_json(path: &Path) -> Option<Value> {
    let text = fs::read_to_string(path).ok()?;
    serde_json::from_str(&text).ok()
}

fn is_legacy_stream(lines: &[JsonlLine]) -> bool {
    lines
        .iter()
        .take(4)
        .filter_map(|line| serde_json::from_str::<Value>(&line.text).ok())
        .any(|record| record.get("type").is_none() && record.get("role").is_some())
}

// ---------------------------------------------------------------------------
// Per-file ingestion state
// ---------------------------------------------------------------------------

struct KimiSession {
    native_id: String,
    session_id: String,
    project_path: String,
}

struct KimiState<'a> {
    db: &'a Db,
    ctx: &'a IngestContext,
    session: KimiSession,
    model: Option<String>,
    last_message: Option<String>,
    last_assistant: Option<String>,
}

impl<'a> KimiState<'a> {
    fn new(db: &'a Db, ctx: &'a IngestContext, session: KimiSession) -> Self {
        Self {
            db,
            ctx,
            session,
            model: None,
            last_message: None,
            last_assistant: None,
        }
    }

    fn ingest_line(&mut self, line: &JsonlLine, stats: &mut IngestStats) -> Result<()> {
        let Some(record) = parse_line(line) else {
            return Ok(());
        };
        match record.get("type").and_then(Value::as_str) {
            Some("profile.bind") | Some("config.update") => {
                if let Some(model) = record.get("modelAlias").and_then(Value::as_str) {
                    self.model = Some(model.to_string());
                }
                Ok(())
            }
            // `turn.prompt` is skipped on purpose: the same prompt follows
            // immediately as a `context.append_message` user turn.
            Some("context.append_message") => {
                self.ingest_append_message(&record, line.offset, stats)
            }
            Some("turn.steer") => self.ingest_steer(&record, line.offset, stats),
            Some("context.append_loop_event") => {
                self.ingest_loop_event(&record, line.offset, stats)
            }
            _ => Ok(()),
        }
    }

    fn ingest_append_message(
        &mut self,
        record: &Value,
        offset: i64,
        stats: &mut IngestStats,
    ) -> Result<()> {
        let Some(message) = record.get("message") else {
            return Ok(());
        };
        let role = message
            .get("role")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !matches!(role, "user" | "assistant" | "system") {
            return Ok(());
        }
        let timestamp = event_time(record);
        let entry = message
            .get("id")
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| format!("offset-{offset}"));
        let content = message.get("content").cloned().unwrap_or(Value::Null);
        let text = content_text(&content);
        let calls = message
            .get("toolCalls")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();

        if text.trim().is_empty() {
            // Tool calls still need a message to hang off.
            if calls.is_empty() {
                return Ok(());
            }
            self.ensure_anchor(
                &format!("{HARNESS}:{}:{entry}", self.session.native_id),
                timestamp,
                stats,
            )?;
        } else {
            self.insert_message(role, text, &entry, timestamp, stats)?;
        }

        for (index, call) in calls.iter().enumerate() {
            let (native_call, name, args) = tool_call_parts(call, format!("{entry}:tool:{index}"));
            self.insert_tool_call(&native_call, &name, args, timestamp, stats)?;
        }
        Ok(())
    }

    fn ingest_steer(&mut self, record: &Value, offset: i64, stats: &mut IngestStats) -> Result<()> {
        let input = record.get("input").cloned().unwrap_or(Value::Null);
        let text = content_text(&input);
        if text.trim().is_empty() {
            return Ok(());
        }
        let entry = format!("turn-steer-{offset}");
        self.insert_message("user", text, &entry, event_time(record), stats)
    }

    fn ingest_loop_event(
        &mut self,
        record: &Value,
        offset: i64,
        stats: &mut IngestStats,
    ) -> Result<()> {
        let Some(event) = record.get("event") else {
            return Ok(());
        };
        let timestamp = event_time(record);
        match event.get("type").and_then(Value::as_str) {
            Some("content.part") => {
                let Some(part) = event.get("part") else {
                    return Ok(());
                };
                // `think` parts are reasoning, never conversation.
                if part.get("type").and_then(Value::as_str) != Some("text") {
                    return Ok(());
                }
                let text = part.get("text").and_then(Value::as_str).unwrap_or_default();
                if text.trim().is_empty() {
                    return Ok(());
                }
                let entry = event
                    .get("uuid")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .unwrap_or_else(|| {
                        let step = event
                            .get("stepUuid")
                            .and_then(Value::as_str)
                            .unwrap_or("part");
                        format!("{step}:{offset}")
                    });
                self.insert_message("assistant", text.to_string(), &entry, timestamp, stats)
            }
            Some("tool.call") => {
                let (native_call, name, args) = tool_call_parts(event, format!("offset-{offset}"));
                self.insert_tool_call(&native_call, &name, args, timestamp, stats)
            }
            Some("tool.result") => {
                let Some(call) = event.get("toolCallId").and_then(Value::as_str) else {
                    return Ok(());
                };
                let result = event.get("result").cloned().unwrap_or(Value::Null);
                let id = tool_call_id(HARNESS, &self.session.native_id, call);
                let output = tool_result_output(&result);
                let is_error = tool_result_is_error(&result);
                self.db.update_tool_call_result(&id, &output, is_error)?;
                if is_error {
                    stats.edges_added += emit_tool_result_edges(
                        self.db,
                        self.ctx,
                        &self.session.session_id,
                        &id,
                        timestamp,
                    )?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn ingest_legacy_line(&mut self, line: &JsonlLine, stats: &mut IngestStats) -> Result<()> {
        let Some(record) = parse_line(line) else {
            return Ok(());
        };
        let role = record
            .get("role")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let timestamp = value_timestamp_ms(
            record
                .get("timestamp")
                .or_else(|| record.get("time"))
                .or_else(|| record.get("created_at")),
        )
        .unwrap_or_else(now_ms);
        let entry = record
            .get("id")
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| format!("offset-{}", line.offset));
        let content = record.get("content").cloned().unwrap_or(Value::Null);

        match role {
            "user" | "assistant" | "system" => {
                let text = content_text(&content);
                let blocks: Vec<Value> =
                    content_blocks(&content, &["tool_use", "toolCall", "tool_call"])
                        .into_iter()
                        .cloned()
                        .collect();
                let openai: Vec<Value> = record
                    .get("tool_calls")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let has_calls = !blocks.is_empty() || !openai.is_empty();
                if text.trim().is_empty() && !has_calls {
                    return Ok(());
                }
                if text.trim().is_empty() {
                    self.ensure_anchor(
                        &format!("{HARNESS}:{}:{entry}", self.session.native_id),
                        timestamp,
                        stats,
                    )?;
                } else {
                    self.insert_message(role, text, &entry, timestamp, stats)?;
                }
                for (index, call) in blocks.iter().chain(openai.iter()).enumerate() {
                    let (native_call, name, args) =
                        tool_call_parts(call, format!("{entry}:tool:{index}"));
                    self.insert_tool_call(&native_call, &name, args, timestamp, stats)?;
                }
                Ok(())
            }
            "tool" | "toolResult" | "tool_result" => {
                let Some(call) = record
                    .get("tool_call_id")
                    .or_else(|| record.get("toolCallId"))
                    .or_else(|| record.get("tool_use_id"))
                    .and_then(Value::as_str)
                else {
                    return Ok(());
                };
                let output = tool_result_output(&record);
                let is_error = tool_result_is_error(&record);
                let id = tool_call_id(HARNESS, &self.session.native_id, call);
                self.db.update_tool_call_result(&id, &output, is_error)?;
                if is_error {
                    stats.edges_added += emit_tool_result_edges(
                        self.db,
                        self.ctx,
                        &self.session.session_id,
                        &id,
                        timestamp,
                    )?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn insert_message(
        &mut self,
        role: &str,
        text: String,
        entry: &str,
        timestamp: i64,
        stats: &mut IngestStats,
    ) -> Result<()> {
        let id = message_id(HARNESS, &self.session.native_id, entry);
        let inserted = self.db.insert_message(&MessageRow {
            id: id.clone(),
            session_id: self.session.session_id.clone(),
            parent_id: self.last_message.clone(),
            role: role.to_string(),
            content: text,
            author_id: self.ctx.author_id.clone(),
            machine_id: self.ctx.machine_id.clone(),
            timestamp,
            meta: self.message_meta(),
        })?;
        if inserted {
            stats.messages_added += 1;
        }
        self.last_message = Some(id.clone());
        if role == "assistant" {
            self.last_assistant = Some(id);
        }
        Ok(())
    }

    fn ensure_anchor(&mut self, key: &str, timestamp: i64, stats: &mut IngestStats) -> Result<()> {
        let (id, inserted) =
            ensure_anchor_message(self.db, self.ctx, &self.session.session_id, key, timestamp)?;
        if inserted {
            stats.messages_added += 1;
        }
        self.last_message = Some(id.clone());
        self.last_assistant = Some(id);
        Ok(())
    }

    fn insert_tool_call(
        &mut self,
        native_call: &str,
        name: &str,
        args: Value,
        timestamp: i64,
        stats: &mut IngestStats,
    ) -> Result<()> {
        let anchor = match self.last_assistant.clone() {
            Some(id) => id,
            None => {
                let key = format!("{HARNESS}:{}:anchor", self.session.native_id);
                self.ensure_anchor(&key, timestamp, stats)?;
                self.last_assistant
                    .clone()
                    .expect("anchor was just inserted")
            }
        };
        let tool_call = ToolCallRow {
            id: tool_call_id(HARNESS, &self.session.native_id, native_call),
            session_id: self.session.session_id.clone(),
            message_id: anchor,
            name: name.to_string(),
            args,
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
            &self.session.session_id,
            Some(&self.session.project_path),
            &tool_call,
        )?;
        Ok(())
    }

    fn message_meta(&self) -> Option<Value> {
        self.model.as_ref().map(|model| json!({ "model": model }))
    }
}

// ---------------------------------------------------------------------------
// Small record helpers
// ---------------------------------------------------------------------------

fn event_time(record: &Value) -> i64 {
    value_timestamp_ms(record.get("time")).unwrap_or_else(now_ms)
}

/// `(native call id, name, args)` for any tool-call-shaped record.
fn tool_call_parts(value: &Value, fallback: String) -> (String, String, Value) {
    let native_id = value
        .get("id")
        .or_else(|| value.get("toolCallId"))
        .or_else(|| value.get("tool_call_id"))
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or(fallback);
    let function = value.get("function");
    let name = value
        .get("name")
        .and_then(Value::as_str)
        .or_else(|| {
            function
                .and_then(|function| function.get("name"))
                .and_then(Value::as_str)
        })
        .unwrap_or("tool")
        .to_string();
    let args = value
        .get("args")
        .or_else(|| value.get("arguments"))
        .or_else(|| value.get("input"))
        .or_else(|| function.and_then(|function| function.get("arguments")));
    (native_id, name, args_from_value(args))
}

fn tool_result_output(result: &Value) -> String {
    if let Some(text) = result.get("output").and_then(Value::as_str) {
        return text.to_string();
    }
    for key in ["content", "text", "message"] {
        if let Some(value) = result.get(key) {
            let text = content_text(value);
            if !text.trim().is_empty() {
                return text;
            }
        }
    }
    result
        .get("error")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn tool_result_is_error(result: &Value) -> bool {
    for key in ["isError", "is_error", "error"] {
        match result.get(key) {
            None | Some(Value::Null) => continue,
            Some(Value::Bool(flag)) => return *flag,
            Some(_) => return true,
        }
    }
    false
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use std::fs::OpenOptions;
    use std::io::Write as _;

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

    fn write_json(path: &Path, value: &Value) {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(path, value.to_string()).unwrap();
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

    struct Fixture {
        _dir: tempfile::TempDir,
        root: PathBuf,
        session_dir: PathBuf,
        wire: PathBuf,
    }

    impl Fixture {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("kimi-code");
            let session_dir = root
                .join("sessions")
                .join("wd_demo_1a2b3c4d5e6f")
                .join("session_aa910bbb-fd84-461f-a01d-6ceafa2d2984");
            let wire = session_dir.join("agents").join("main").join(WIRE_FILE);
            Self {
                _dir: dir,
                root,
                session_dir,
                wire,
            }
        }

        fn agent_wire(&self, agent_id: &str) -> PathBuf {
            self.session_dir
                .join("agents")
                .join(agent_id)
                .join(WIRE_FILE)
        }

        fn config(&self) -> Config {
            Config {
                harness_paths: HarnessPaths {
                    kimi_code_dir: Some(self.root.clone()),
                    kimi_legacy_dir: Some(self.root.join("legacy")),
                    ..HarnessPaths::default()
                },
                ..Config::default()
            }
        }

        fn ingest(&self, db: &Db, cursor: Option<&IngestCursor>) -> (IngestCursor, IngestStats) {
            KimiCodeAdapter
                .ingest_file(db, &self.wire, cursor, &ctx())
                .expect("ingest wire transcript")
        }
    }

    const SESSION_ID: &str = "session_aa910bbb-fd84-461f-a01d-6ceafa2d2984";

    fn state_json(cwd: &str, agents: Value) -> Value {
        json!({
            "id": SESSION_ID,
            "version": 2,
            "cwd": cwd,
            "createdAt": 1_700_000_000_000i64,
            "title": "wire test",
            "agents": agents
        })
    }

    fn main_agents() -> Value {
        json!({"main": {"type": "main", "parentAgentId": null}})
    }

    #[test]
    fn parses_wire_conversation_and_skips_think_parts() {
        let fixture = Fixture::new();
        write_json(
            &fixture.session_dir.join("state.json"),
            &state_json("/work/project", main_agents()),
        );
        write_jsonl(
            &fixture.wire,
            &[
                json!({"type": "metadata", "protocol_version": "1.5", "created_at": 1_700_000_000_500i64}),
                json!({"type": "profile.bind", "agentId": "main", "modelAlias": "kimi-code/k3-256k"}),
                json!({
                    "type": "turn.prompt",
                    "input": [{"type": "text", "text": "hello tape"}],
                    "origin": {"kind": "user"},
                    "time": 1_700_000_001_000i64
                }),
                json!({
                    "type": "context.append_message",
                    "message": {
                        "id": "msg_user",
                        "role": "user",
                        "content": [{"type": "text", "text": "hello tape"}],
                        "toolCalls": []
                    },
                    "time": 1_700_000_001_001i64
                }),
                json!({
                    "type": "context.append_loop_event",
                    "event": {
                        "type": "content.part",
                        "uuid": "think-part",
                        "stepUuid": "step-1",
                        "part": {"type": "think", "think": "secret reasoning"}
                    },
                    "time": 1_700_000_002_000i64
                }),
                json!({
                    "type": "context.append_loop_event",
                    "event": {
                        "type": "content.part",
                        "uuid": "text-part",
                        "stepUuid": "step-1",
                        "part": {"type": "text", "text": "working on it"}
                    },
                    "time": 1_700_000_002_100i64
                }),
            ],
        );

        let db = Db::open_in_memory().unwrap();
        let (cursor, stats) = fixture.ingest(&db, None);
        assert_eq!(stats.files_scanned, 1);
        assert_eq!(stats.files_updated, 1);
        assert_eq!(stats.sessions_added, 1);
        // One user turn and one assistant part: `turn.prompt` and `think` add nothing.
        assert_eq!(stats.messages_added, 2);
        assert_eq!(cursor.harness, "kimi-code");
        assert_eq!(cursor.byte_offset, cursor.file_size);

        let session_id = deterministic_session_id("kimi-code", SESSION_ID);
        let session = db.get_session(&session_id).unwrap().unwrap();
        assert_eq!(session.project_path, "/work/project");
        assert_eq!(session.started_at, 1_700_000_000_000);
        assert_eq!(session.repo_slug, None);
        assert_eq!(session.meta.as_ref().unwrap()["title"], "wire test");
        assert_eq!(session.parent_session_id, None);
        assert_eq!(session.agent_name, None);

        let messages = db.messages_for_session(&session_id).unwrap();
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].role, "user");
        assert_eq!(messages[0].content, "hello tape");
        assert_eq!(messages[1].role, "assistant");
        assert_eq!(messages[1].content, "working on it");
        assert_eq!(
            messages[1].meta.as_ref().unwrap()["model"],
            "kimi-code/k3-256k"
        );
        assert_eq!(
            messages[1].parent_id.as_deref(),
            Some(messages[0].id.as_str())
        );

        // Reasoning never reaches the transcript or the search index.
        assert!(db
            .search(&SearchFilter {
                query: "secret".to_string(),
                ..Default::default()
            })
            .unwrap()
            .is_empty());
    }

    #[test]
    fn wire_tool_calls_results_and_edges() {
        let fixture = Fixture::new();
        write_json(
            &fixture.session_dir.join("state.json"),
            &state_json("/work/project", main_agents()),
        );
        write_jsonl(
            &fixture.wire,
            &[
                json!({"type": "metadata", "protocol_version": "1.5", "created_at": 1_700_000_000_000i64}),
                json!({
                    "type": "context.append_message",
                    "message": {
                        "id": "msg_user",
                        "role": "user",
                        "content": [{"type": "text", "text": "read the file"}]
                    },
                    "time": 1_700_000_001_000i64
                }),
                json!({
                    "type": "context.append_loop_event",
                    "event": {
                        "type": "tool.call",
                        "uuid": "call-part",
                        "stepUuid": "step-1",
                        "toolCallId": "tool_0ik4amqTLdrwntCPNZtw7dmg",
                        "name": "Read",
                        "args": {"path": "/work/project/main.go"}
                    },
                    "time": 1_700_000_002_000i64
                }),
                json!({
                    "type": "context.append_loop_event",
                    "event": {
                        "type": "tool.result",
                        "parentUuid": "call-part",
                        "toolCallId": "tool_0ik4amqTLdrwntCPNZtw7dmg",
                        "result": {"output": "package main", "isError": false}
                    },
                    "time": 1_700_000_002_100i64
                }),
                json!({
                    "type": "context.append_loop_event",
                    "event": {
                        "type": "tool.call",
                        "uuid": "bash-part",
                        "stepUuid": "step-1",
                        "toolCallId": "tool_bash",
                        "name": "Bash",
                        "args": {"command": "false"}
                    },
                    "time": 1_700_000_003_000i64
                }),
                json!({
                    "type": "context.append_loop_event",
                    "event": {
                        "type": "tool.result",
                        "toolCallId": "tool_bash",
                        "result": {"output": "exit 1", "isError": true}
                    },
                    "time": 1_700_000_003_100i64
                }),
            ],
        );

        let db = Db::open_in_memory().unwrap();
        let (_, stats) = fixture.ingest(&db, None);
        assert_eq!(stats.messages_added, 2); // user turn + one anchor for the calls
        assert_eq!(stats.tool_calls_added, 2);
        assert_eq!(stats.edges_added, 2);

        let session_id = deterministic_session_id("kimi-code", SESSION_ID);
        let read = db
            .get_tool_call(&tool_call_id(
                "kimi-code",
                SESSION_ID,
                "tool_0ik4amqTLdrwntCPNZtw7dmg",
            ))
            .unwrap()
            .unwrap();
        assert_eq!(read.name, "Read");
        assert_eq!(read.args["path"], "/work/project/main.go");
        assert_eq!(read.output.as_deref(), Some("package main"));
        assert!(!read.is_error);

        let bash = db
            .get_tool_call(&tool_call_id("kimi-code", SESSION_ID, "tool_bash"))
            .unwrap()
            .unwrap();
        assert!(bash.is_error);
        assert_eq!(bash.output.as_deref(), Some("exit 1"));

        // Tool output is searchable, and never leaks into messages.
        let hits = db
            .search(&SearchFilter {
                query: "package main".to_string(),
                include_tools: true,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].kind, "tool_call");

        let edges = db.get_edges_for_src(&session_id).unwrap();
        assert!(edges
            .iter()
            .any(|edge| edge.rel == "touched_file" && edge.dst_id == "main.go"));
        assert!(edges
            .iter()
            .any(|edge| edge.rel == "failed_cmd" && edge.dst_id == "false"));
    }

    #[test]
    fn turn_steer_becomes_a_user_message() {
        let fixture = Fixture::new();
        write_json(
            &fixture.session_dir.join("state.json"),
            &state_json("/work/project", main_agents()),
        );
        write_jsonl(
            &fixture.wire,
            &[
                json!({"type": "metadata", "created_at": 1_700_000_000_000i64}),
                json!({
                    "type": "turn.steer",
                    "input": [{"type": "text", "text": "actually use the other file"}],
                    "origin": {"kind": "user"},
                    "time": 1_700_000_010_000i64
                }),
            ],
        );

        let db = Db::open_in_memory().unwrap();
        let (_, stats) = fixture.ingest(&db, None);
        assert_eq!(stats.messages_added, 1);
        let session_id = deterministic_session_id("kimi-code", SESSION_ID);
        let messages = db.messages_for_session(&session_id).unwrap();
        assert_eq!(messages[0].role, "user");
        assert_eq!(messages[0].content, "actually use the other file");
        assert_eq!(messages[0].timestamp, 1_700_000_010_000);
    }

    #[test]
    fn state_accepts_work_dir_and_iso_created_at() {
        let fixture = Fixture::new();
        // Older state files carry `workDir` and an ISO8601 createdAt.
        write_json(
            &fixture.session_dir.join("state.json"),
            &json!({
                "createdAt": "2026-07-26T06:13:37.601Z",
                "title": "legacy shaped state",
                "agents": {"main": {"type": "main", "parentAgentId": null}},
                "workDir": "/Users/dev/work/demo"
            }),
        );
        write_jsonl(
            &fixture.wire,
            &[json!({
                "type": "context.append_message",
                "message": {"role": "user", "content": [{"type": "text", "text": "hi"}]},
                "time": 1_700_000_001_000i64
            })],
        );

        let db = Db::open_in_memory().unwrap();
        fixture.ingest(&db, None);
        let session = db
            .get_session(&deterministic_session_id("kimi-code", SESSION_ID))
            .unwrap()
            .unwrap();
        assert_eq!(session.project_path, "/Users/dev/work/demo");
        assert_eq!(session.started_at, 1_785_046_417_601);
        assert_eq!(
            session.meta.as_ref().unwrap()["title"],
            "legacy shaped state"
        );
    }

    #[test]
    fn workspaces_json_resolves_cwd_when_state_has_none() {
        let fixture = Fixture::new();
        write_json(
            &fixture.session_dir.join("state.json"),
            &json!({"agents": {"main": {"type": "main", "parentAgentId": null}}}),
        );
        write_json(
            &fixture.root.join("workspaces.json"),
            &json!({
                "version": 1,
                "workspaces": {
                    "wd_demo_1a2b3c4d5e6f": {"root": "/Users/dev/work/demo"}
                }
            }),
        );
        write_jsonl(
            &fixture.wire,
            &[json!({"type": "metadata", "created_at": 1_700_000_000_000i64})],
        );

        let db = Db::open_in_memory().unwrap();
        fixture.ingest(&db, None);
        let session = db
            .get_session(&deterministic_session_id("kimi-code", SESSION_ID))
            .unwrap()
            .unwrap();
        assert_eq!(session.project_path, "/Users/dev/work/demo");
        // No state id and no createdAt: the directory name and metadata carry both.
        assert_eq!(session.native_id.as_deref(), Some(SESSION_ID));
        assert_eq!(session.started_at, 1_700_000_000_000);
    }

    #[test]
    fn subagent_links_parent_and_root() {
        let fixture = Fixture::new();
        write_json(
            &fixture.session_dir.join("state.json"),
            &state_json(
                "/work/project",
                json!({
                    "main": {"type": "main", "parentAgentId": null},
                    "agent-0": {"type": "sub", "parentAgentId": "main"},
                    "agent-1": {"type": "sub", "parentAgentId": "agent-0"}
                }),
            ),
        );
        let main_wire = fixture.agent_wire("main");
        write_jsonl(
            &main_wire,
            &[json!({
                "type": "context.append_message",
                "message": {"id": "m1", "role": "user", "content": "root question"},
                "time": 1_700_000_001_000i64
            })],
        );
        write_jsonl(
            &fixture.agent_wire("agent-0"),
            &[json!({
                "type": "context.append_message",
                "message": {"id": "m2", "role": "user", "content": "sub task"},
                "time": 1_700_000_002_000i64
            })],
        );
        write_jsonl(
            &fixture.agent_wire("agent-1"),
            &[json!({
                "type": "context.append_message",
                "message": {"id": "m3", "role": "user", "content": "nested sub task"},
                "time": 1_700_000_003_000i64
            })],
        );

        let db = Db::open_in_memory().unwrap();
        KimiCodeAdapter
            .ingest_file(&db, &main_wire, None, &ctx())
            .unwrap();
        KimiCodeAdapter
            .ingest_file(&db, &fixture.agent_wire("agent-0"), None, &ctx())
            .unwrap();
        KimiCodeAdapter
            .ingest_file(&db, &fixture.agent_wire("agent-1"), None, &ctx())
            .unwrap();

        let main_id = deterministic_session_id("kimi-code", SESSION_ID);
        let sub_id = deterministic_session_id("kimi-code", &format!("{SESSION_ID}:agent-0"));
        let nested_id = deterministic_session_id("kimi-code", &format!("{SESSION_ID}:agent-1"));

        let main = db.get_session(&main_id).unwrap().unwrap();
        assert_eq!(main.parent_session_id, None);
        assert_eq!(main.root_session_id, None);
        assert_eq!(main.agent_name, None);

        let sub = db.get_session(&sub_id).unwrap().unwrap();
        assert_eq!(sub.parent_session_id.as_deref(), Some(main_id.as_str()));
        assert_eq!(sub.root_session_id.as_deref(), Some(main_id.as_str()));
        assert_eq!(sub.agent_name.as_deref(), Some("sub"));
        assert_eq!(
            sub.native_id.as_deref(),
            Some(format!("{SESSION_ID}:agent-0").as_str())
        );

        let nested = db.get_session(&nested_id).unwrap().unwrap();
        assert_eq!(nested.parent_session_id.as_deref(), Some(sub_id.as_str()));
        assert_eq!(nested.root_session_id.as_deref(), Some(main_id.as_str()));
    }

    #[test]
    fn incremental_resume_uses_the_byte_offset_and_never_duplicates() {
        let fixture = Fixture::new();
        write_json(
            &fixture.session_dir.join("state.json"),
            &state_json("/work/project", main_agents()),
        );
        let first = json!({
            "type": "context.append_message",
            "message": {"id": "msg_1", "role": "user", "content": "first"},
            "time": 1_700_000_001_000i64
        });
        write_jsonl(&fixture.wire, &[first]);

        let db = Db::open_in_memory().unwrap();
        let (cursor1, stats1) = fixture.ingest(&db, None);
        assert_eq!(stats1.messages_added, 1);
        let session_id = deterministic_session_id("kimi-code", SESSION_ID);
        assert_eq!(db.messages_for_session(&session_id).unwrap().len(), 1);

        let assistant = json!({
            "type": "context.append_loop_event",
            "event": {
                "type": "content.part",
                "uuid": "text-part-2",
                "part": {"type": "text", "text": "second reply"}
            },
            "time": 1_700_000_002_000i64
        })
        .to_string();
        let split = assistant.len() - 1;
        {
            let mut file = OpenOptions::new().append(true).open(&fixture.wire).unwrap();
            file.write_all(&assistant.as_bytes()[..split]).unwrap();
        }

        let (cursor2, stats2) = fixture.ingest(&db, Some(&cursor1));
        assert_eq!(stats2.files_updated, 0);
        assert_eq!(stats2.messages_added, 0);
        assert_eq!(cursor2.byte_offset, cursor1.byte_offset);

        {
            let mut file = OpenOptions::new().append(true).open(&fixture.wire).unwrap();
            file.write_all(&assistant.as_bytes()[split..]).unwrap();
            file.write_all(b"\n").unwrap();
        }

        let (cursor3, stats3) = fixture.ingest(&db, Some(&cursor2));
        assert_eq!(stats3.files_updated, 1);
        assert_eq!(stats3.messages_added, 1);
        let messages = db.messages_for_session(&session_id).unwrap();
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[1].content, "second reply");
        assert_eq!(cursor3.byte_offset, cursor3.file_size);

        let (_, stats4) = fixture.ingest(&db, Some(&cursor3));
        assert_eq!(stats4.files_updated, 0);
        assert_eq!(db.messages_for_session(&session_id).unwrap().len(), 2);
    }

    #[test]
    fn legacy_context_jsonl_is_ingested_with_tool_calls() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("kimi-legacy");
        let legacy_uuid = "0c74e509-1995-4c93-8fe5-2797f95c7938";
        let path = root
            .join("sessions")
            .join("95880e63038c90cef352ab5aba12d75a")
            .join(legacy_uuid)
            .join(LEGACY_FILE);
        write_jsonl(
            &path,
            &[
                json!({"role": "user", "content": "legacy hello"}),
                json!({
                    "role": "assistant",
                    "content": "reading",
                    "tool_calls": [{
                        "id": "call_1",
                        "type": "function",
                        "function": {"name": "read_file", "arguments": "{\"path\":\"src/lib.rs\"}"}
                    }]
                }),
                json!({"role": "tool", "tool_call_id": "call_1", "content": "fn zebra() {}"}),
            ],
        );
        // An empty legacy file must not create noise (this machine has one).
        let empty = root
            .join("sessions")
            .join("95880e63038c90cef352ab5aba12d75a")
            .join("empty")
            .join(LEGACY_FILE);
        std::fs::create_dir_all(empty.parent().unwrap()).unwrap();
        std::fs::write(&empty, "").unwrap();

        let config = Config {
            harness_paths: HarnessPaths {
                kimi_code_dir: Some(dir.path().join("kimi-code")),
                kimi_legacy_dir: Some(root.clone()),
                ..HarnessPaths::default()
            },
            ..Config::default()
        };
        let discovered = KimiCodeAdapter.discover_files(&config);
        assert_eq!(discovered, vec![path.clone(), empty.clone()]);

        let db = Db::open_in_memory().unwrap();
        let (_, stats) = KimiCodeAdapter
            .ingest_file(&db, &path, None, &ctx())
            .unwrap();
        assert_eq!(stats.sessions_added, 1);
        assert_eq!(stats.messages_added, 2);
        assert_eq!(stats.tool_calls_added, 1);
        assert_eq!(stats.edges_added, 1);

        let session_id = deterministic_session_id("kimi-code", legacy_uuid);
        let messages = db.messages_for_session(&session_id).unwrap();
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].content, "legacy hello");
        assert_eq!(messages[1].content, "reading");

        let call = db
            .get_tool_call(&tool_call_id("kimi-code", legacy_uuid, "call_1"))
            .unwrap()
            .unwrap();
        assert_eq!(call.name, "read_file");
        assert_eq!(call.output.as_deref(), Some("fn zebra() {}"));
        let edges = db.get_edges_for_src(&session_id).unwrap();
        assert!(edges
            .iter()
            .any(|edge| edge.rel == "touched_file" && edge.dst_id == "src/lib.rs"));

        let (_, empty_stats) = KimiCodeAdapter
            .ingest_file(&db, &empty, None, &ctx())
            .unwrap();
        assert_eq!(empty_stats.files_updated, 0);
        assert_eq!(empty_stats.messages_added, 0);
    }

    #[test]
    fn discovers_wire_files_under_a_configured_root() {
        let fixture = Fixture::new();
        write_jsonl(&fixture.wire, &[]);
        write_jsonl(&fixture.agent_wire("agent-0"), &[]);
        let discovered = KimiCodeAdapter.discover_files(&fixture.config());
        let mut expected = vec![fixture.agent_wire("agent-0"), fixture.wire.clone()];
        expected.sort();
        assert_eq!(discovered, expected);
    }

    #[test]
    fn ingest_reader_accepts_a_wire_stream() {
        let stream = [
            json!({"type": "session", "id": "kimi-stdin", "cwd": "/work/stdin"}),
            json!({"type": "metadata", "created_at": 1_700_000_000_000i64}),
            json!({
                "type": "context.append_message",
                "message": {"id": "u1", "role": "user", "content": [{"type": "text", "text": "from stdin"}]},
                "time": 1_700_000_001_000i64
            }),
            json!({
                "type": "context.append_loop_event",
                "event": {"type": "tool.call", "toolCallId": "tc-1", "name": "read", "args": {"path": "src/a.rs"}},
                "time": 1_700_000_002_000i64
            }),
        ]
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n");

        let db = Db::open_in_memory().unwrap();
        let stats = ingest_reader(&db, std::io::Cursor::new(stream.clone()), &ctx()).unwrap();
        assert_eq!(stats.sessions_added, 1);
        assert_eq!(stats.messages_added, 2);
        assert_eq!(stats.tool_calls_added, 1);

        let session = db
            .get_session(&deterministic_session_id("kimi-code", "kimi-stdin"))
            .unwrap()
            .unwrap();
        assert_eq!(session.project_path, "/work/stdin");

        // Idempotent: the same stream again adds nothing.
        let again = ingest_reader(&db, std::io::Cursor::new(stream), &ctx()).unwrap();
        assert_eq!(again.sessions_added, 0);
        assert_eq!(again.messages_added, 0);
        assert_eq!(again.tool_calls_added, 0);

        let empty = ingest_reader(&db, std::io::Cursor::new(Vec::new()), &ctx()).unwrap();
        assert_eq!(empty, IngestStats::default());
    }

    #[test]
    fn ingest_reader_accepts_legacy_lines() {
        let stream = [
            json!({"role": "user", "content": "legacy stdin"}),
            json!({"role": "assistant", "content": "ack"}),
        ]
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n");

        let db = Db::open_in_memory().unwrap();
        let stats = ingest_reader(&db, std::io::Cursor::new(stream), &ctx()).unwrap();
        assert_eq!(stats.sessions_added, 1);
        assert_eq!(stats.messages_added, 2);
    }
}
