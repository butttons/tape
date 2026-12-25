//! Pi session adapter (`~/.pi/agent/sessions`).
//!
//! Pi writes one JSONL file per session. Line 0 is a `session` header with the
//! session id and cwd; later records are `message` entries whose content is
//! either a string or an array of `text` / `thinking` / `toolCall` blocks.
//! Tool results arrive as separate `toolResult` records and are applied with
//! `Db::update_tool_call_result` rather than stored as conversational rows.

use std::io::BufRead;
use std::path::{Path, PathBuf};

use anyhow::Result;
use serde_json::{json, Value};

use super::{
    args_from_value, content_blocks, content_text, cursor_at, discover_files_with_suffixes,
    emit_tool_call_edges, emit_tool_result_edges, ensure_anchor_message, first_line_json,
    message_id, native_id_from_path, now_ms, parse_line, root_for_parent, scan_jsonl_file,
    tool_call_id, value_timestamp_ms, HarnessAdapter, IngestContext, IngestStats, JsonlLine,
};
use crate::config::{detect_repo_info, Config};
use crate::db::{
    deterministic_id, deterministic_session_id, Db, IngestCursor, MessageRow, SessionRow,
    ToolCallRow,
};

/// Harness name stored on every row this adapter writes.
pub const HARNESS: &str = "pi";

/// Adapter for Pi transcripts.
pub struct PiAdapter;

impl HarnessAdapter for PiAdapter {
    fn name(&self) -> &'static str {
        HARNESS
    }

    fn discover_files(&self, config: &Config) -> Vec<PathBuf> {
        discover_files_with_suffixes(&config.harness_paths.pi_sessions(), &[".jsonl"])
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

        // The header is re-read from offset 0 even when resuming mid-file, so
        // new lines always know their session id and project path.
        let header = first_line_json(path);
        if scan.lines.is_empty() && header.is_none() {
            return Ok((cursor_at(HARNESS, path, &scan), stats));
        }
        let (session, added) =
            ensure_session(db, ctx, &native_id_from_path(path), header.as_ref())?;
        if added {
            stats.sessions_added += 1;
        }

        let state = PiState { db, ctx, session };
        for line in &scan.lines {
            state.ingest_line(line, &mut stats)?;
        }

        Ok((cursor_at(HARNESS, path, &scan), stats))
    }
}

/// Ingest a Pi transcript from an arbitrary reader (stdin).
pub fn ingest_reader<R: BufRead>(db: &Db, reader: R, ctx: &IngestContext) -> Result<IngestStats> {
    let lines = super::collect_reader_lines(reader)?;
    if lines.is_empty() {
        return Ok(IngestStats::default());
    }
    let header = lines
        .first()
        .and_then(|line| serde_json::from_str::<Value>(&line.text).ok());
    let fallback = lines
        .first()
        .map(|line| deterministic_id("native", &line.text))
        .unwrap_or_else(|| "pi-stdin".to_string());

    let mut stats = IngestStats::default();
    let (session, added) = ensure_session(db, ctx, &fallback, header.as_ref())?;
    if added {
        stats.sessions_added += 1;
    }
    let state = PiState { db, ctx, session };
    for line in &lines {
        state.ingest_line(line, &mut stats)?;
    }
    Ok(stats)
}

struct PiSession {
    native_id: String,
    session_id: String,
    project_path: String,
}

struct PiState<'a> {
    db: &'a Db,
    ctx: &'a IngestContext,
    session: PiSession,
}

impl PiState<'_> {
    fn ingest_line(&self, line: &JsonlLine, stats: &mut IngestStats) -> Result<()> {
        let Some(record) = parse_line(line) else {
            return Ok(());
        };
        match record.get("type").and_then(Value::as_str) {
            Some("session") => Ok(()),
            Some("message") => self.ingest_message(&record, line.offset, stats),
            _ => Ok(()),
        }
    }

    fn ingest_message(&self, record: &Value, offset: i64, stats: &mut IngestStats) -> Result<()> {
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
        let entry_timestamp = value_timestamp_ms(record.get("timestamp")).unwrap_or_else(now_ms);
        let timestamp = message
            .get("timestamp")
            .and_then(Value::as_i64)
            .unwrap_or(entry_timestamp);
        let parent_id = record
            .get("parentId")
            .and_then(Value::as_str)
            .map(|parent| message_id(HARNESS, &self.session.native_id, parent));
        let content = message.get("content").cloned().unwrap_or(Value::Null);

        match role {
            "user" => {
                let text = content_text(&content);
                if text.trim().is_empty() {
                    return Ok(());
                }
                let inserted = self.db.insert_message(&MessageRow {
                    id: message_id(HARNESS, &self.session.native_id, &entry),
                    session_id: self.session.session_id.clone(),
                    parent_id,
                    role: "user".to_string(),
                    content: text,
                    author_id: self.ctx.author_id.clone(),
                    machine_id: self.ctx.machine_id.clone(),
                    timestamp,
                    meta: message_meta(message),
                })?;
                if inserted {
                    stats.messages_added += 1;
                }
            }
            "assistant" => {
                let text = content_text(&content);
                let tool_blocks = content_blocks(&content, &["toolCall", "tool_call"]);
                if text.trim().is_empty() && tool_blocks.is_empty() {
                    return Ok(());
                }
                let id = message_id(HARNESS, &self.session.native_id, &entry);
                let inserted = self.db.insert_message(&MessageRow {
                    id: id.clone(),
                    session_id: self.session.session_id.clone(),
                    parent_id,
                    role: "assistant".to_string(),
                    content: text,
                    author_id: self.ctx.author_id.clone(),
                    machine_id: self.ctx.machine_id.clone(),
                    timestamp,
                    meta: message_meta(message),
                })?;
                if inserted {
                    stats.messages_added += 1;
                }
                self.insert_tool_calls(&tool_blocks, &id, &entry, timestamp, stats)?;
            }
            "toolResult" | "tool_result" => {
                self.apply_tool_result(message, timestamp, stats)?;
            }
            "bashExecution" | "bash_execution" => {
                self.insert_bash_execution(message, parent_id, &entry, timestamp, stats)?;
            }
            _ => {}
        }
        Ok(())
    }

    fn insert_tool_calls(
        &self,
        blocks: &[&Value],
        anchor_message: &str,
        entry: &str,
        timestamp: i64,
        stats: &mut IngestStats,
    ) -> Result<()> {
        for (index, block) in blocks.iter().enumerate() {
            let call = block
                .get("id")
                .or_else(|| block.get("toolCallId"))
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| format!("{entry}:tool:{index}"));
            let name = block.get("name").and_then(Value::as_str).unwrap_or("tool");
            let args = args_from_value(block.get("arguments").or_else(|| block.get("input")));
            let tool_call = ToolCallRow {
                id: tool_call_id(HARNESS, &self.session.native_id, &call),
                session_id: self.session.session_id.clone(),
                message_id: anchor_message.to_string(),
                name: name.to_string(),
                args,
                output: None,
                is_error: false,
                author_id: self.ctx.author_id.clone(),
                machine_id: self.ctx.machine_id.clone(),
                timestamp,
            };
            let inserted = self.db.insert_tool_call(&tool_call)?;
            if inserted {
                stats.tool_calls_added += 1;
            }
            stats.edges_added += emit_tool_call_edges(
                self.db,
                self.ctx,
                &self.session.session_id,
                Some(&self.session.project_path),
                &tool_call,
            )?;
        }
        Ok(())
    }

    fn apply_tool_result(
        &self,
        message: &Value,
        timestamp: i64,
        stats: &mut IngestStats,
    ) -> Result<()> {
        let Some(call) = message.get("toolCallId").and_then(Value::as_str) else {
            return Ok(());
        };
        let id = tool_call_id(HARNESS, &self.session.native_id, call);
        let output = content_text(message.get("content").unwrap_or(&Value::Null));
        let is_error = message
            .get("isError")
            .and_then(Value::as_bool)
            .unwrap_or(false);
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

    fn insert_bash_execution(
        &self,
        message: &Value,
        parent_id: Option<String>,
        entry: &str,
        timestamp: i64,
        stats: &mut IngestStats,
    ) -> Result<()> {
        let command = message
            .get("command")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if command.trim().is_empty() {
            return Ok(());
        }
        let output = message
            .get("output")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let exit_code = message
            .get("exitCode")
            .or_else(|| message.get("exit_code"))
            .and_then(Value::as_i64);
        let is_error = exit_code.map(|code| code != 0).unwrap_or(false)
            || message
                .get("isError")
                .and_then(Value::as_bool)
                .unwrap_or(false);

        let anchor = match parent_id {
            Some(parent) => parent,
            None => {
                let key = format!("pi:{}:anchor", self.session.native_id);
                let (id, inserted) = ensure_anchor_message(
                    self.db,
                    self.ctx,
                    &self.session.session_id,
                    &key,
                    timestamp,
                )?;
                if inserted {
                    stats.messages_added += 1;
                }
                id
            }
        };

        let tool_call = ToolCallRow {
            id: tool_call_id(HARNESS, &self.session.native_id, &format!("bash:{entry}")),
            session_id: self.session.session_id.clone(),
            message_id: anchor,
            name: "bash".to_string(),
            args: json!({ "command": command }),
            output: Some(output.to_string()),
            is_error,
            author_id: self.ctx.author_id.clone(),
            machine_id: self.ctx.machine_id.clone(),
            timestamp,
        };
        let inserted = self.db.insert_tool_call(&tool_call)?;
        if inserted {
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
}

fn message_meta(message: &Value) -> Option<Value> {
    let mut meta = serde_json::Map::new();
    for key in ["model", "provider"] {
        if let Some(value) = message.get(key).and_then(Value::as_str) {
            meta.insert(key.to_string(), json!(value));
        }
    }
    super::merge_usage_meta(&mut meta, message);
    if meta.is_empty() {
        None
    } else {
        Some(Value::Object(meta))
    }
}

fn header_meta(header: Option<&Value>) -> Option<Value> {
    let header = header?;
    let mut meta = serde_json::Map::new();
    if let Some(version) = header.get("version") {
        meta.insert("version".to_string(), version.clone());
    }
    if let Some(agent) = header.get("agentName") {
        meta.insert("agent_name".to_string(), agent.clone());
    }
    if meta.is_empty() {
        None
    } else {
        Some(Value::Object(meta))
    }
}

fn ensure_session(
    db: &Db,
    ctx: &IngestContext,
    fallback_native: &str,
    header: Option<&Value>,
) -> Result<(PiSession, bool)> {
    let header =
        header.filter(|value| value.get("type").and_then(Value::as_str) == Some("session"));
    let native_id = header
        .and_then(|value| {
            ["id", "session_id", "sessionId"]
                .iter()
                .find_map(|key| value.get(*key).and_then(Value::as_str))
        })
        .map(str::to_string)
        .unwrap_or_else(|| fallback_native.to_string());
    let project_path = header
        .and_then(|value| value.get("cwd").and_then(Value::as_str))
        .unwrap_or_default()
        .to_string();
    let (detected_slug, detected_branch) = if project_path.is_empty() {
        (None, None)
    } else {
        detect_repo_info(Path::new(&project_path))
    };
    let repo_slug = header
        .and_then(|value| value.get("repo_slug").and_then(Value::as_str))
        .map(str::to_string)
        .or(detected_slug);
    let git_branch = header
        .and_then(|value| {
            value
                .get("gitBranch")
                .or_else(|| value.get("branch"))
                .and_then(Value::as_str)
        })
        .map(str::to_string)
        .or(detected_branch);
    let started_at = header
        .and_then(|value| value_timestamp_ms(value.get("timestamp")))
        .unwrap_or_else(now_ms);

    // Subagent sessions point at the parent session (id or transcript path).
    let parent_native = header
        .and_then(|value| {
            value
                .get("parentSession")
                .or_else(|| value.get("parentSessionId"))
                .or_else(|| value.get("parent_session_id"))
                .and_then(Value::as_str)
        })
        .map(parent_native_id);
    let parent_session_id = parent_native
        .as_deref()
        .map(|parent| deterministic_session_id(HARNESS, parent));
    let root_session_id = match parent_session_id.as_deref() {
        Some(parent) => Some(root_for_parent(db, parent)?),
        None => header
            .and_then(|value| value.get("rootSessionId").and_then(Value::as_str))
            .map(str::to_string),
    };
    let parent_tool_call_id = header
        .and_then(|value| value.get("parentToolCallId").and_then(Value::as_str))
        .map(|call| match parent_native.as_deref() {
            Some(parent) => tool_call_id(HARNESS, parent, call),
            None => tool_call_id(HARNESS, "unknown", call),
        });
    let agent_name = header
        .and_then(|value| value.get("agentName").and_then(Value::as_str))
        .map(str::to_string);

    let session_id = deterministic_session_id(HARNESS, &native_id);
    let row = SessionRow {
        id: session_id.clone(),
        parent_session_id,
        root_session_id,
        parent_tool_call_id,
        agent_name,
        harness: HARNESS.to_string(),
        native_id: Some(native_id.clone()),
        repo_slug,
        project_path: project_path.clone(),
        git_branch,
        author_id: ctx.author_id.clone(),
        machine_id: ctx.machine_id.clone(),
        started_at,
        meta: header_meta(header),
        first_user_preview: None,
    };
    let added = db.insert_session(&row)?;
    Ok((
        PiSession {
            native_id,
            session_id,
            project_path,
        },
        added,
    ))
}

fn parent_native_id(value: &str) -> String {
    if value.contains('/') || value.ends_with(".jsonl") {
        native_id_from_path(Path::new(value))
    } else {
        value.to_string()
    }
}

#[cfg(test)]
mod tests {
    use std::fs::OpenOptions;
    use std::io::Write as _;

    use serde_json::json;

    use super::*;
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

    fn ingest(db: &Db, path: &Path, cursor: Option<&IngestCursor>) -> (IngestCursor, IngestStats) {
        PiAdapter
            .ingest_file(db, path, cursor, &ctx())
            .expect("ingest pi transcript")
    }

    #[test]
    fn parses_messages_tool_calls_results_and_edges() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().join("project");
        std::fs::create_dir_all(&cwd).unwrap();
        let cwd = cwd.to_string_lossy().to_string();
        let path = dir.path().join("sessions").join("pi-1.jsonl");
        let read_path = format!("{cwd}/src/lib.rs");
        write_jsonl(
            &path,
            &[
                json!({
                    "type": "session",
                    "version": 3,
                    "id": "pi-1",
                    "timestamp": "2026-01-01T00:00:00.000Z",
                    "cwd": cwd
                }),
                json!({
                    "type": "message",
                    "id": "u1",
                    "parentId": null,
                    "timestamp": "2026-01-01T00:00:01.000Z",
                    "message": {
                        "role": "user",
                        "content": [{"type": "text", "text": "hello tape"}]
                    }
                }),
                json!({
                    "type": "message",
                    "id": "a1",
                    "parentId": "u1",
                    "timestamp": "2026-01-01T00:00:02.000Z",
                    "message": {
                        "role": "assistant",
                        "model": "claude-x",
                        "content": [
                            {"type": "thinking", "thinking": "secret reasoning"},
                            {"type": "text", "text": "working on it"},
                            {"type": "toolCall", "id": "tc-read", "name": "read", "arguments": {"path": read_path}},
                            {"type": "toolCall", "id": "tc-bash", "name": "bash", "arguments": {"command": "false"}}
                        ]
                    }
                }),
                json!({
                    "type": "message",
                    "id": "r1",
                    "parentId": "a1",
                    "timestamp": "2026-01-01T00:00:03.000Z",
                    "message": {
                        "role": "toolResult",
                        "toolCallId": "tc-read",
                        "toolName": "read",
                        "isError": false,
                        "content": [{"type": "text", "text": "fn zebra() {}"}]
                    }
                }),
                json!({
                    "type": "message",
                    "id": "r2",
                    "parentId": "r1",
                    "timestamp": "2026-01-01T00:00:04.000Z",
                    "message": {
                        "role": "toolResult",
                        "toolCallId": "tc-bash",
                        "toolName": "bash",
                        "isError": true,
                        "content": [{"type": "text", "text": "exit 1"}]
                    }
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
        assert_eq!(stats.edges_added, 2);
        assert_eq!(cursor.byte_offset, cursor.file_size);
        assert_eq!(cursor.harness, "pi");

        let session_id = deterministic_session_id("pi", "pi-1");
        let messages = db.messages_for_session(&session_id).unwrap();
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].role, "user");
        assert_eq!(messages[0].content, "hello tape");
        assert_eq!(messages[1].role, "assistant");
        assert_eq!(messages[1].content, "working on it");
        assert_eq!(messages[1].meta.as_ref().unwrap()["model"], "claude-x");
        assert_eq!(
            messages[1].parent_id.as_deref(),
            Some(message_id("pi", "pi-1", "u1").as_str())
        );

        let read_call = db
            .get_tool_call(&tool_call_id("pi", "pi-1", "tc-read"))
            .unwrap()
            .unwrap();
        assert_eq!(read_call.name, "read");
        assert_eq!(read_call.message_id, messages[1].id);
        assert_eq!(read_call.output.as_deref(), Some("fn zebra() {}"));
        assert!(!read_call.is_error);

        let bash_call = db
            .get_tool_call(&tool_call_id("pi", "pi-1", "tc-bash"))
            .unwrap()
            .unwrap();
        assert!(bash_call.is_error);
        assert_eq!(bash_call.output.as_deref(), Some("exit 1"));

        let hits = db
            .search(&SearchFilter {
                query: "zebra".to_string(),
                include_tools: true,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].kind, "tool_call");
        assert!(db
            .search(&SearchFilter {
                query: "secret".to_string(),
                ..Default::default()
            })
            .unwrap()
            .is_empty());

        let edges = db.get_edges_for_src(&session_id).unwrap();
        assert!(edges
            .iter()
            .any(|edge| edge.rel == "touched_file" && edge.dst_id == "src/lib.rs"));
        assert!(edges
            .iter()
            .any(|edge| edge.rel == "failed_cmd" && edge.dst_id == "false"));
    }

    #[test]
    fn subagent_session_links_parent_and_root() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("parent.jsonl");
        write_jsonl(
            &path,
            &[
                json!({"type": "session", "id": "pi-parent", "cwd": "/work/project"}),
                json!({
                    "type": "message",
                    "id": "u1",
                    "parentId": null,
                    "message": {"role": "user", "content": "root question"}
                }),
            ],
        );
        let db = Db::open_in_memory().unwrap();
        let (_, stats) = ingest(&db, &path, None);
        assert_eq!(stats.sessions_added, 1);

        let child_path = dir.path().join("child.jsonl");
        write_jsonl(
            &child_path,
            &[
                json!({
                    "type": "session",
                    "id": "pi-child",
                    "cwd": "/work/project",
                    "parentSession": "pi-parent",
                    "parentToolCallId": "tc-parent",
                    "agentName": "scout"
                }),
                json!({
                    "type": "message",
                    "id": "u1",
                    "parentId": null,
                    "message": {"role": "user", "content": "sub task"}
                }),
            ],
        );
        let (_, stats) = ingest(&db, &child_path, None);
        assert_eq!(stats.sessions_added, 1);

        let parent_id = deterministic_session_id("pi", "pi-parent");
        let child = db
            .get_session(&deterministic_session_id("pi", "pi-child"))
            .unwrap()
            .unwrap();
        assert_eq!(child.parent_session_id.as_deref(), Some(parent_id.as_str()));
        assert_eq!(child.root_session_id.as_deref(), Some(parent_id.as_str()));
        assert_eq!(child.agent_name.as_deref(), Some("scout"));
        assert_eq!(
            child.parent_tool_call_id.as_deref(),
            Some(tool_call_id("pi", "pi-parent", "tc-parent").as_str())
        );
        assert_eq!(child.harness, "pi");
        assert_eq!(child.native_id.as_deref(), Some("pi-child"));
    }

    #[test]
    fn incremental_resume_waits_for_complete_line_and_never_duplicates() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("session.jsonl");
        let header = json!({
            "type": "session",
            "id": "pi-inc",
            "cwd": "/work/project",
            "timestamp": "2026-01-01T00:00:00.000Z"
        });
        let user = json!({
            "type": "message",
            "id": "u1",
            "parentId": null,
            "timestamp": "2026-01-01T00:00:01.000Z",
            "message": {"role": "user", "content": "first"}
        });
        write_jsonl(&path, &[header, user]);

        let db = Db::open_in_memory().unwrap();
        let (cursor1, stats1) = ingest(&db, &path, None);
        assert_eq!(stats1.messages_added, 1);
        let session_id = deterministic_session_id("pi", "pi-inc");
        assert_eq!(db.messages_for_session(&session_id).unwrap().len(), 1);

        let assistant = json!({
            "type": "message",
            "id": "a1",
            "parentId": "u1",
            "timestamp": "2026-01-01T00:00:02.000Z",
            "message": {"role": "assistant", "content": [{"type": "text", "text": "second reply"}]}
        })
        .to_string();
        let split = assistant.len() - 1;
        {
            let mut file = OpenOptions::new().append(true).open(&path).unwrap();
            file.write_all(&assistant.as_bytes()[..split]).unwrap();
        }

        let (cursor2, stats2) = ingest(&db, &path, Some(&cursor1));
        assert_eq!(stats2.files_updated, 0);
        assert_eq!(stats2.messages_added, 0);
        assert_eq!(cursor2.byte_offset, cursor1.byte_offset);
        assert_eq!(db.messages_for_session(&session_id).unwrap().len(), 1);

        {
            let mut file = OpenOptions::new().append(true).open(&path).unwrap();
            file.write_all(&assistant.as_bytes()[split..]).unwrap();
            file.write_all(b"\n").unwrap();
        }

        let (cursor3, stats3) = ingest(&db, &path, Some(&cursor2));
        assert_eq!(stats3.files_updated, 1);
        assert_eq!(stats3.messages_added, 1);
        let messages = db.messages_for_session(&session_id).unwrap();
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[1].content, "second reply");
        assert_eq!(messages[1].session_id, session_id);
        assert_eq!(cursor3.byte_offset, cursor3.file_size);

        let (_, stats4) = ingest(&db, &path, Some(&cursor3));
        assert_eq!(stats4.files_updated, 0);
        assert_eq!(stats4.messages_added, 0);
        assert_eq!(db.messages_for_session(&session_id).unwrap().len(), 2);
    }
}
