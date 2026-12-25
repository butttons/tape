//! Command Code adapter (`~/.commandcode/projects`).
//!
//! Command Code stores one directory per project and one JSONL file per
//! session inside it:
//!
//! ```text
//! <command_code_dir>/<project-dir>/<uuid>.jsonl
//! <command_code_dir>/<project-dir>/<uuid>.meta.json
//! <command_code_dir>/<project-dir>/<uuid>.checkpoints.jsonl   (ignored)
//! ```
//!
//! The transcript is Pi-compatible v3 JSONL: line 0 is a `session` header with
//! the session id, cwd and start time, and every later line is a `message`
//! entry with an explicit `parentId` (so edits branch instead of overwriting).
//! Assistant entries carry text and `tool_use` / `toolCall` blocks; tool
//! results arrive as `tool_result` blocks inside a `user` entry (Pi's own
//! `toolResult` role is handled as well) and are applied to the matching tool
//! call instead of being stored as conversation.
//!
//! `.checkpoints.jsonl` side files are bookkeeping, not transcripts, and are
//! skipped on discovery.

use std::fs;
use std::io::BufRead;
use std::path::{Path, PathBuf};

use anyhow::Result;
use serde_json::{json, Value};

use super::{
    args_from_value, collect_reader_lines, content_blocks, content_text, cursor_at,
    emit_tool_call_edges, emit_tool_result_edges, ensure_anchor_message, first_line_json,
    message_id, native_id_from_path, now_ms, parse_line, scan_jsonl_file, tool_call_id,
    value_timestamp_ms, HarnessAdapter, IngestContext, IngestStats, JsonlLine,
};
use crate::config::{detect_repo_info, Config};
use crate::db::{
    deterministic_id, deterministic_session_id, Db, IngestCursor, MessageRow, SessionRow,
    ToolCallRow,
};

/// Harness name stored on every row this adapter writes.
pub const HARNESS: &str = "command-code";

const TRANSCRIPT_SUFFIX: &str = ".jsonl";
const CHECKPOINT_SUFFIX: &str = ".checkpoints.jsonl";

/// Adapter for Command Code transcripts.
pub struct CommandCodeAdapter;

impl HarnessAdapter for CommandCodeAdapter {
    fn name(&self) -> &'static str {
        HARNESS
    }

    fn discover_files(&self, config: &Config) -> Vec<PathBuf> {
        discover(&config.harness_paths.command_code_dir())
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

/// Ingest a Command Code transcript from an arbitrary reader (stdin).
pub fn ingest_reader<R: BufRead>(db: &Db, reader: R, ctx: &IngestContext) -> Result<IngestStats> {
    let lines = collect_reader_lines(reader)?;
    if lines.is_empty() {
        return Ok(IngestStats::default());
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
        .unwrap_or_default()
        .to_string();
    let started_at = header
        .as_ref()
        .and_then(|record| value_timestamp_ms(record.get("timestamp")))
        .unwrap_or_else(now_ms);
    let meta = header
        .as_ref()
        .and_then(|record| record.get("meta"))
        .cloned();

    let mut stats = IngestStats::default();
    let session = ensure_session(
        db,
        ctx,
        SessionSpec {
            native_id: &native_id,
            project_path: &project_path,
            started_at,
            meta,
        },
        &mut stats,
    )?;
    let mut state = CommandCodeState {
        db,
        ctx,
        session,
        last_assistant: None,
    };
    for line in &lines {
        state.ingest_line(line, &mut stats)?;
    }
    Ok(stats)
}

// ---------------------------------------------------------------------------
// Discovery
// ---------------------------------------------------------------------------

fn discover(root: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let Ok(projects) = fs::read_dir(root) else {
        return files;
    };
    for project in projects.filter_map(Result::ok) {
        if !project
            .file_type()
            .map(|kind| kind.is_dir())
            .unwrap_or(false)
        {
            continue;
        }
        let Ok(entries) = fs::read_dir(project.path()) else {
            continue;
        };
        for entry in entries.filter_map(Result::ok) {
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            if name.ends_with(TRANSCRIPT_SUFFIX) && !name.ends_with(CHECKPOINT_SUFFIX) {
                files.push(path);
            }
        }
    }
    files.sort();
    files
}

/// `<uuid>.jsonl` -> `<uuid>.meta.json` next to it.
fn sibling_meta(path: &Path) -> Option<Value> {
    let stem = path.file_stem()?.to_string_lossy().to_string();
    let meta_path = path.with_file_name(format!("{stem}.meta.json"));
    let text = fs::read_to_string(meta_path).ok()?;
    let value: Value = serde_json::from_str(&text).ok()?;
    let mut meta = serde_json::Map::new();
    for key in ["title", "model"] {
        if let Some(field) = value.get(key).and_then(Value::as_str) {
            if !field.trim().is_empty() {
                meta.insert(key.to_string(), json!(field));
            }
        }
    }
    (!meta.is_empty()).then_some(Value::Object(meta))
}

// ---------------------------------------------------------------------------
// Session resolution
// ---------------------------------------------------------------------------

struct SessionSpec<'a> {
    native_id: &'a str,
    project_path: &'a str,
    started_at: i64,
    meta: Option<Value>,
}

struct CommandCodeSession {
    native_id: String,
    session_id: String,
    project_path: String,
    model: Option<String>,
}

fn ensure_session(
    db: &Db,
    ctx: &IngestContext,
    spec: SessionSpec<'_>,
    stats: &mut IngestStats,
) -> Result<CommandCodeSession> {
    let (repo_slug, git_branch) = if spec.project_path.is_empty() {
        (None, None)
    } else {
        detect_repo_info(Path::new(spec.project_path))
    };
    let session_id = deterministic_session_id(HARNESS, spec.native_id);
    let model = spec
        .meta
        .as_ref()
        .and_then(|meta| meta.get("model"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let added = db.insert_session(&SessionRow {
        id: session_id.clone(),
        parent_session_id: None,
        root_session_id: None,
        parent_tool_call_id: None,
        agent_name: None,
        harness: HARNESS.to_string(),
        native_id: Some(spec.native_id.to_string()),
        repo_slug,
        project_path: spec.project_path.to_string(),
        git_branch,
        author_id: ctx.author_id.clone(),
        machine_id: ctx.machine_id.clone(),
        started_at: spec.started_at,
        meta: spec.meta,
        first_user_preview: None,
    })?;
    if added {
        stats.sessions_added += 1;
    }
    Ok(CommandCodeSession {
        native_id: spec.native_id.to_string(),
        session_id,
        project_path: spec.project_path.to_string(),
        model,
    })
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

    // The header is re-read from offset 0 so a resume mid-file still knows the
    // session id, cwd and start time.
    let header = first_line_json(path)
        .filter(|record| record.get("type").and_then(Value::as_str) == Some("session"));
    let native_id = header
        .as_ref()
        .and_then(|record| record.get("id").and_then(Value::as_str))
        .map(str::to_string)
        .unwrap_or_else(|| native_id_from_path(path));
    let project_path = header
        .as_ref()
        .and_then(|record| record.get("cwd").and_then(Value::as_str))
        .unwrap_or_default()
        .to_string();
    let started_at = header
        .as_ref()
        .and_then(|record| value_timestamp_ms(record.get("timestamp")))
        .unwrap_or_else(now_ms);
    let meta = sibling_meta(path);

    let session = ensure_session(
        db,
        ctx,
        SessionSpec {
            native_id: &native_id,
            project_path: &project_path,
            started_at,
            meta,
        },
        &mut stats,
    )?;
    let mut state = CommandCodeState {
        db,
        ctx,
        session,
        last_assistant: None,
    };
    for line in &scan.lines {
        state.ingest_line(line, &mut stats)?;
    }
    Ok((cursor_at(HARNESS, path, &scan), stats))
}

/// One conversational row waiting to be written.
struct MessagePayload<'a> {
    role: &'a str,
    text: String,
    entry: &'a str,
    parent_id: Option<String>,
    timestamp: i64,
    meta: Option<Value>,
}

// ---------------------------------------------------------------------------
// Per-file ingestion state
// ---------------------------------------------------------------------------

struct CommandCodeState<'a> {
    db: &'a Db,
    ctx: &'a IngestContext,
    session: CommandCodeSession,
    /// Most recent assistant message, used to anchor tool calls that arrive in
    /// an entry without prose.
    last_assistant: Option<String>,
}

impl CommandCodeState<'_> {
    fn ingest_line(&mut self, line: &JsonlLine, stats: &mut IngestStats) -> Result<()> {
        let Some(record) = parse_line(line) else {
            return Ok(());
        };
        match record.get("type").and_then(Value::as_str) {
            Some("message") => self.ingest_message(&record, line.offset, stats),
            _ => Ok(()),
        }
    }

    fn ingest_message(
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
        let entry = record
            .get("id")
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| format!("offset-{offset}"));
        let timestamp = value_timestamp_ms(record.get("timestamp"))
            .or_else(|| {
                message
                    .get("meta")
                    .and_then(|meta| value_timestamp_ms(meta.get("createdAt")))
            })
            .unwrap_or_else(now_ms);
        let parent_id = record
            .get("parentId")
            .and_then(Value::as_str)
            .map(|parent| message_id(HARNESS, &self.session.native_id, parent));
        let content = message.get("content").cloned().unwrap_or(Value::Null);
        let model = record
            .get("model")
            .and_then(Value::as_str)
            .map(str::to_string)
            .or_else(|| self.session.model.clone());

        match role {
            "user" => {
                // Tool results ride inside user entries in this format.
                for block in content_blocks(&content, &["tool_result", "toolResult"]) {
                    self.apply_tool_result_block(block, timestamp, stats)?;
                }
                let text = content_text(&content);
                if text.trim().is_empty() {
                    return Ok(());
                }
                self.insert_message(
                    MessagePayload {
                        role: "user",
                        text,
                        entry: &entry,
                        parent_id,
                        timestamp,
                        meta: None,
                    },
                    stats,
                )?;
            }
            "assistant" => {
                let text = content_text(&content);
                let calls = content_blocks(&content, &["toolCall", "tool_call", "tool_use"]);
                if text.trim().is_empty() && calls.is_empty() {
                    return Ok(());
                }
                let meta = model.map(|model| json!({ "model": model }));
                let anchor = if text.trim().is_empty() {
                    self.ensure_anchor(timestamp, stats)?
                } else {
                    self.insert_message(
                        MessagePayload {
                            role: "assistant",
                            text,
                            entry: &entry,
                            parent_id,
                            timestamp,
                            meta,
                        },
                        stats,
                    )?
                };
                for (index, call) in calls.iter().enumerate() {
                    self.insert_tool_call(
                        call,
                        &anchor,
                        &format!("{entry}:tool:{index}"),
                        timestamp,
                        stats,
                    )?;
                }
            }
            // Pi-compatible role; Command Code itself embeds results in `user`.
            "toolResult" | "tool_result" => {
                let call = message
                    .get("toolCallId")
                    .or_else(|| message.get("tool_use_id"))
                    .or_else(|| message.get("tool_call_id"))
                    .and_then(Value::as_str);
                let Some(call) = call else {
                    return Ok(());
                };
                let is_error = tool_result_is_error(message);
                let output = tool_result_output(message);
                self.apply_tool_result(call, &output, is_error, timestamp, stats)?;
            }
            _ => {}
        }
        Ok(())
    }

    fn insert_message(
        &mut self,
        payload: MessagePayload<'_>,
        stats: &mut IngestStats,
    ) -> Result<String> {
        let id = message_id(HARNESS, &self.session.native_id, payload.entry);
        let inserted = self.db.insert_message(&MessageRow {
            id: id.clone(),
            session_id: self.session.session_id.clone(),
            parent_id: payload.parent_id,
            role: payload.role.to_string(),
            content: payload.text,
            author_id: self.ctx.author_id.clone(),
            machine_id: self.ctx.machine_id.clone(),
            timestamp: payload.timestamp,
            meta: payload.meta,
        })?;
        if inserted {
            stats.messages_added += 1;
        }
        if payload.role == "assistant" {
            self.last_assistant = Some(id.clone());
        }
        Ok(id)
    }

    fn ensure_anchor(&mut self, timestamp: i64, stats: &mut IngestStats) -> Result<String> {
        // Prefer the most recent assistant turn so the call hangs off real prose.
        if let Some(id) = self.last_assistant.clone() {
            return Ok(id);
        }
        let key = format!("{HARNESS}:{}:anchor", self.session.native_id);
        let (id, inserted) =
            ensure_anchor_message(self.db, self.ctx, &self.session.session_id, &key, timestamp)?;
        if inserted {
            stats.messages_added += 1;
        }
        self.last_assistant = Some(id.clone());
        Ok(id)
    }

    fn insert_tool_call(
        &mut self,
        block: &Value,
        message_id: &str,
        fallback: &str,
        timestamp: i64,
        stats: &mut IngestStats,
    ) -> Result<()> {
        let native_call = block
            .get("id")
            .or_else(|| block.get("toolCallId"))
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| fallback.to_string());
        let name = block
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("tool")
            .to_string();
        let args = args_from_value(
            block
                .get("input")
                .or_else(|| block.get("arguments"))
                .or_else(|| block.get("args")),
        );
        let tool_call = ToolCallRow {
            id: tool_call_id(HARNESS, &self.session.native_id, &native_call),
            session_id: self.session.session_id.clone(),
            message_id: message_id.to_string(),
            name,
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

    fn apply_tool_result_block(
        &mut self,
        block: &Value,
        timestamp: i64,
        stats: &mut IngestStats,
    ) -> Result<()> {
        let Some(call) = block
            .get("tool_use_id")
            .or_else(|| block.get("toolCallId"))
            .or_else(|| block.get("tool_call_id"))
            .and_then(Value::as_str)
        else {
            return Ok(());
        };
        let output = tool_result_output(block);
        let is_error = tool_result_is_error(block);
        self.apply_tool_result(call, &output, is_error, timestamp, stats)
    }

    fn apply_tool_result(
        &mut self,
        call: &str,
        output: &str,
        is_error: bool,
        timestamp: i64,
        stats: &mut IngestStats,
    ) -> Result<()> {
        let id = tool_call_id(HARNESS, &self.session.native_id, call);
        self.db.update_tool_call_result(&id, output, is_error)?;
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
}

fn tool_result_output(value: &Value) -> String {
    if let Some(text) = value.get("output").and_then(Value::as_str) {
        return text.to_string();
    }
    for key in ["content", "text", "message"] {
        if let Some(field) = value.get(key) {
            let text = content_text(field);
            if !text.trim().is_empty() {
                return text;
            }
        }
    }
    value
        .get("error")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn tool_result_is_error(value: &Value) -> bool {
    for key in ["is_error", "isError", "error"] {
        match value.get(key) {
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
    use crate::db::deterministic_session_id;

    const SESSION: &str = "e2ea5c96-41e8-4116-83c9-b95e4ec0d6bf";
    const PROJECT_DIR: &str = "users-dev-work-acme-demo";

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
        path: PathBuf,
    }

    impl Fixture {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("commandcode").join("projects");
            let path = root.join(PROJECT_DIR).join(format!("{SESSION}.jsonl"));
            Self {
                _dir: dir,
                root,
                path,
            }
        }

        fn config(&self) -> Config {
            Config {
                harness_paths: HarnessPaths {
                    command_code_dir: Some(self.root.clone()),
                    ..HarnessPaths::default()
                },
                ..Config::default()
            }
        }

        fn ingest(&self, db: &Db, cursor: Option<&IngestCursor>) -> (IngestCursor, IngestStats) {
            CommandCodeAdapter
                .ingest_file(db, &self.path, cursor, &ctx())
                .expect("ingest command-code transcript")
        }
    }

    fn header(cwd: &str) -> Value {
        json!({
            "type": "session",
            "version": 3,
            "id": SESSION,
            "timestamp": "2026-09-07T05:08:52.046Z",
            "cwd": cwd
        })
    }

    fn user(id: &str, parent: Option<&str>, text: &str) -> Value {
        json!({
            "type": "message",
            "id": id,
            "parentId": parent,
            "timestamp": "2026-09-07T05:08:57.725Z",
            "message": {
                "role": "user",
                "content": [{"type": "text", "text": text}],
                "meta": {"source": "user", "createdAt": 1_788_757_733_482i64}
            }
        })
    }

    #[test]
    fn parses_v3_transcript_and_merges_sibling_meta() {
        let fixture = Fixture::new();
        write_json(
            &fixture.path.with_file_name(format!("{SESSION}.meta.json")),
            &json!({
                "model": "meta/muse-spark-1.3-contributor",
                "traceIds": ["7416072705ded3dd0c16bafb4501c099"],
                "title": "Initial Greeting"
            }),
        );
        write_jsonl(
            &fixture.path,
            &[
                header("/work/project"),
                user("6ce3a12f", None, "hi"),
                json!({
                    "type": "message",
                    "id": "d823625a",
                    "parentId": "6ce3a12f",
                    "timestamp": "2026-09-07T05:08:57.726Z",
                    "message": {
                        "role": "assistant",
                        "content": [
                            {"type": "thinking", "thinking": "not stored"},
                            {"type": "text", "text": "Hey! What are we working on?"}
                        ],
                        "meta": {"source": "model"}
                    },
                    "usage": {"inputTokens": 26980, "outputTokens": 110},
                    "model": "meta/muse-spark-1.3-contributor"
                }),
            ],
        );

        let db = Db::open_in_memory().unwrap();
        let (cursor, stats) = fixture.ingest(&db, None);
        assert_eq!(stats.files_scanned, 1);
        assert_eq!(stats.files_updated, 1);
        assert_eq!(stats.sessions_added, 1);
        assert_eq!(stats.messages_added, 2);
        assert_eq!(cursor.harness, "command-code");
        assert_eq!(cursor.byte_offset, cursor.file_size);

        let session_id = deterministic_session_id("command-code", SESSION);
        let session = db.get_session(&session_id).unwrap().unwrap();
        assert_eq!(session.harness, "command-code");
        assert_eq!(session.native_id.as_deref(), Some(SESSION));
        assert_eq!(session.project_path, "/work/project");
        assert_eq!(session.started_at, 1_788_757_732_046);
        assert_eq!(session.meta.as_ref().unwrap()["title"], "Initial Greeting");
        assert_eq!(
            session.meta.as_ref().unwrap()["model"],
            "meta/muse-spark-1.3-contributor"
        );

        let messages = db.messages_for_session(&session_id).unwrap();
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].content, "hi");
        assert_eq!(messages[1].content, "Hey! What are we working on?");
        assert_eq!(
            messages[1].meta.as_ref().unwrap()["model"],
            "meta/muse-spark-1.3-contributor"
        );
        // Branching parent ids are preserved.
        assert_eq!(
            messages[1].parent_id.as_deref(),
            Some(messages[0].id.as_str())
        );
        // Thinking blocks never become messages.
        assert!(!messages[1].content.contains("not stored"));
    }

    #[test]
    fn tool_calls_results_and_edges() {
        let fixture = Fixture::new();
        write_jsonl(
            &fixture.path,
            &[
                header("/work/project"),
                user("u1", None, "run the build"),
                json!({
                    "type": "message",
                    "id": "a1",
                    "parentId": "u1",
                    "timestamp": "2026-08-17T18:39:18.999Z",
                    "message": {
                        "role": "assistant",
                        "content": [
                            {"type": "thinking", "thinking": "reasoning"},
                            {"type": "text", "text": "reading the handoff"},
                            {"type": "tool_use", "id": "call_read", "name": "read_file",
                             "input": {"file_path": "/work/project/evals/HANDOFF.md"}},
                            {"type": "tool_use", "id": "call_bash", "name": "shell_command",
                             "input": {"command": "cargo build --all-targets"}}
                        ],
                        "meta": {"source": "model"}
                    },
                    "model": "deepseek/deepseek-v4-flash"
                }),
                json!({
                    "type": "message",
                    "id": "u2",
                    "parentId": "a1",
                    "timestamp": "2026-08-17T18:39:19.000Z",
                    "message": {
                        "role": "user",
                        "content": [{
                            "type": "tool_result",
                            "tool_use_id": "call_read",
                            "content": [{"type": "text", "text": "Read 1/1 file, 77 lines"}]
                        }]
                    }
                }),
                json!({
                    "type": "message",
                    "id": "u3",
                    "parentId": "u2",
                    "timestamp": "2026-08-17T18:39:20.000Z",
                    "message": {
                        "role": "user",
                        "content": [{
                            "type": "tool_result",
                            "tool_use_id": "call_bash",
                            "is_error": true,
                            "content": [{"type": "text", "text": "error: could not compile"}]
                        }]
                    }
                }),
            ],
        );

        let db = Db::open_in_memory().unwrap();
        let (_, stats) = fixture.ingest(&db, None);
        assert_eq!(stats.messages_added, 2); // user prompt + assistant prose
        assert_eq!(stats.tool_calls_added, 2);
        assert_eq!(stats.edges_added, 2); // touched_file + failed_cmd

        let session_id = deterministic_session_id("command-code", SESSION);
        let read = db
            .get_tool_call(&tool_call_id("command-code", SESSION, "call_read"))
            .unwrap()
            .unwrap();
        assert_eq!(read.name, "read_file");
        assert_eq!(read.args["file_path"], "/work/project/evals/HANDOFF.md");
        assert_eq!(read.output.as_deref(), Some("Read 1/1 file, 77 lines"));
        assert!(!read.is_error);

        let bash = db
            .get_tool_call(&tool_call_id("command-code", SESSION, "call_bash"))
            .unwrap()
            .unwrap();
        assert!(bash.is_error);
        assert_eq!(bash.output.as_deref(), Some("error: could not compile"));

        let edges = db.get_edges_for_src(&session_id).unwrap();
        assert!(edges
            .iter()
            .any(|edge| edge.rel == "touched_file" && edge.dst_id == "evals/HANDOFF.md"));
        assert!(edges.iter().any(|edge| {
            edge.rel == "failed_cmd" && edge.dst_id == "cargo build --all-targets"
        }));

        // Tool results are not conversation turns.
        let messages = db.messages_for_session(&session_id).unwrap();
        assert_eq!(messages.len(), 2);
    }

    #[test]
    fn pi_style_tool_result_role_updates_the_call() {
        let fixture = Fixture::new();
        write_jsonl(
            &fixture.path,
            &[
                header("/work/project"),
                json!({
                    "type": "message",
                    "id": "a1",
                    "parentId": null,
                    "timestamp": "2026-01-01T00:00:01.000Z",
                    "message": {
                        "role": "assistant",
                        "content": [
                            {"type": "toolCall", "id": "tc-1", "name": "bash",
                             "arguments": {"command": "false"}}
                        ]
                    }
                }),
                json!({
                    "type": "message",
                    "id": "r1",
                    "parentId": "a1",
                    "timestamp": "2026-01-01T00:00:02.000Z",
                    "message": {
                        "role": "toolResult",
                        "toolCallId": "tc-1",
                        "isError": true,
                        "content": [{"type": "text", "text": "exit 1"}]
                    }
                }),
            ],
        );

        let db = Db::open_in_memory().unwrap();
        let (_, stats) = fixture.ingest(&db, None);
        assert_eq!(stats.messages_added, 1); // anchor for the call, no prose
        assert_eq!(stats.tool_calls_added, 1);
        assert_eq!(stats.edges_added, 1);

        let call = db
            .get_tool_call(&tool_call_id("command-code", SESSION, "tc-1"))
            .unwrap()
            .unwrap();
        assert!(call.is_error);
        assert_eq!(call.output.as_deref(), Some("exit 1"));
        let session_id = deterministic_session_id("command-code", SESSION);
        let edges = db.get_edges_for_src(&session_id).unwrap();
        assert!(edges
            .iter()
            .any(|edge| edge.rel == "failed_cmd" && edge.dst_id == "false"));
    }

    #[test]
    fn discovery_skips_checkpoints_and_ignores_non_transcripts() {
        let fixture = Fixture::new();
        write_jsonl(&fixture.path, &[header("/work/project")]);
        let checkpoints = fixture
            .root
            .join(PROJECT_DIR)
            .join(format!("{SESSION}.checkpoints.jsonl"));
        write_jsonl(&checkpoints, &[json!({"type": "checkpoint"})]);
        write_json(
            &fixture.root.join(PROJECT_DIR).join("config.json"),
            &json!({"tasteOnboarding": {"skipped": true}}),
        );
        // A stray file directly under the projects root is not a transcript.
        write_jsonl(
            &fixture.root.join("loose.jsonl"),
            &[json!({"type": "session", "id": "loose"})],
        );

        let discovered = CommandCodeAdapter.discover_files(&fixture.config());
        assert_eq!(discovered, vec![fixture.path.clone()]);
    }

    #[test]
    fn incremental_resume_uses_the_byte_offset() {
        let fixture = Fixture::new();
        write_jsonl(
            &fixture.path,
            &[header("/work/project"), user("u1", None, "first")],
        );

        let db = Db::open_in_memory().unwrap();
        let (cursor1, stats1) = fixture.ingest(&db, None);
        assert_eq!(stats1.sessions_added, 1);
        assert_eq!(stats1.messages_added, 1);
        let session_id = deterministic_session_id("command-code", SESSION);
        assert_eq!(db.messages_for_session(&session_id).unwrap().len(), 1);

        let assistant = json!({
            "type": "message",
            "id": "a1",
            "parentId": "u1",
            "timestamp": "2026-09-07T05:09:00.000Z",
            "message": {"role": "assistant", "content": [{"type": "text", "text": "second reply"}]}
        })
        .to_string();
        let split = assistant.len() - 1;
        {
            let mut file = OpenOptions::new().append(true).open(&fixture.path).unwrap();
            file.write_all(&assistant.as_bytes()[..split]).unwrap();
        }

        let (cursor2, stats2) = fixture.ingest(&db, Some(&cursor1));
        assert_eq!(stats2.files_updated, 0);
        assert_eq!(stats2.messages_added, 0);
        assert_eq!(cursor2.byte_offset, cursor1.byte_offset);

        {
            let mut file = OpenOptions::new().append(true).open(&fixture.path).unwrap();
            file.write_all(&assistant.as_bytes()[split..]).unwrap();
            file.write_all(b"\n").unwrap();
        }
        let (cursor3, stats3) = fixture.ingest(&db, Some(&cursor2));
        assert_eq!(stats3.files_updated, 1);
        assert_eq!(stats3.messages_added, 1);
        assert_eq!(db.messages_for_session(&session_id).unwrap().len(), 2);

        let (_, stats4) = fixture.ingest(&db, Some(&cursor3));
        assert_eq!(stats4.files_updated, 0);
        assert_eq!(stats4.messages_added, 0);
        assert_eq!(db.messages_for_session(&session_id).unwrap().len(), 2);
    }

    #[test]
    fn ingest_reader_reads_a_v3_stream() {
        let stream = [
            header("/work/project"),
            user("u1", None, "hello stdin"),
            json!({
                "type": "message",
                "id": "a1",
                "parentId": "u1",
                "timestamp": "2026-09-07T05:08:58.000Z",
                "message": {"role": "assistant", "content": [{"type": "text", "text": "ack"}]}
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
        let session = db
            .get_session(&deterministic_session_id("command-code", SESSION))
            .unwrap()
            .unwrap();
        assert_eq!(session.project_path, "/work/project");

        let again = ingest_reader(&db, std::io::Cursor::new(stream), &ctx()).unwrap();
        assert_eq!(again.sessions_added, 0);
        assert_eq!(again.messages_added, 0);

        let empty = ingest_reader(&db, std::io::Cursor::new(Vec::new()), &ctx()).unwrap();
        assert_eq!(empty, IngestStats::default());
    }
}
