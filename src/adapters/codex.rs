//! Codex adapter (`~/.codex/sessions`, `~/.codex/archived_sessions`).
//!
//! Codex rollout files may be plain `.jsonl` (append-only, so byte-offset
//! resume works) or `.jsonl.zst` (archived, decompressed whole and skipped when
//! size + mtime are unchanged). Both the live and archived directories are
//! scanned; a session may move between them, and deterministic ids make the
//! re-read a no-op.

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde_json::{json, Map, Value};

use super::{
    args_from_value, content_text, cursor_at, discover_files_with_suffixes, emit_tool_call_edges,
    emit_tool_result_edges, ensure_anchor_message, file_size_and_mtime, first_line_json,
    message_id, native_id_from_path, now_ms, parse_line, root_for_parent, scan_jsonl_file,
    tool_call_id, value_timestamp_ms, HarnessAdapter, IngestContext, IngestStats, JsonlLine,
};
use crate::config::{detect_repo_info, normalize_repo_slug, Config};
use crate::db::{
    deterministic_id, deterministic_session_id, Db, IngestCursor, MessageRow, SessionRow,
    ToolCallRow,
};

/// Harness name stored on every row this adapter writes.
pub const HARNESS: &str = "codex";

/// Adapter for Codex CLI rollouts.
pub struct CodexAdapter;

impl HarnessAdapter for CodexAdapter {
    fn name(&self) -> &'static str {
        HARNESS
    }

    fn discover_files(&self, config: &Config) -> Vec<PathBuf> {
        let mut files = discover_files_with_suffixes(
            &config.harness_paths.codex_sessions(),
            &[".jsonl", ".jsonl.zst"],
        );
        files.extend(discover_files_with_suffixes(
            &config.harness_paths.codex_archived(),
            &[".jsonl", ".jsonl.zst"],
        ));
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
        if is_compressed(path) {
            ingest_compressed_file(db, path, cursor, ctx)
        } else {
            ingest_plain_file(db, path, cursor, ctx)
        }
    }
}

/// Ingest a Codex rollout stream from an arbitrary reader (stdin).
pub fn ingest_reader<R: BufRead>(db: &Db, reader: R, ctx: &IngestContext) -> Result<IngestStats> {
    let lines = super::collect_reader_lines(reader)?;
    let fallback = lines
        .first()
        .map(|line| deterministic_id("native", &line.text))
        .unwrap_or_else(|| "codex-stdin".to_string());
    let mut state = CodexState::new(db, ctx, fallback, None);
    let mut stats = IngestStats::default();
    for line in &lines {
        state.ingest_line(line, &mut stats)?;
    }
    Ok(stats)
}

fn is_compressed(path: &Path) -> bool {
    path.to_string_lossy().ends_with(".zst")
}

fn ingest_plain_file(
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

    let header = first_line_json(path).filter(is_session_meta);
    let header_payload = header
        .as_ref()
        .and_then(|value| value.get("payload").cloned());
    let mut state = CodexState::new(db, ctx, native_id_from_path(path), header_payload);
    for line in &scan.lines {
        state.ingest_line(line, &mut stats)?;
    }
    Ok((cursor_at(HARNESS, path, &scan), stats))
}

fn ingest_compressed_file(
    db: &Db,
    path: &Path,
    cursor: Option<&IngestCursor>,
    ctx: &IngestContext,
) -> Result<(IngestCursor, IngestStats)> {
    let (file_size, mtime_ns) = file_size_and_mtime(path)?;
    let mut stats = IngestStats {
        files_scanned: 1,
        ..IngestStats::default()
    };

    // Compressed archives are immutable in practice; skip them wholesale when
    // the file has not changed since the cursor was written.
    if let Some(cursor) = cursor {
        if cursor.file_size == file_size && cursor.mtime_ns == mtime_ns {
            return Ok((cursor.clone(), stats));
        }
    }

    stats.files_updated = 1;
    let file = std::fs::File::open(path)
        .with_context(|| format!("opening transcript {}", path.display()))?;
    let decoder = zstd::stream::read::Decoder::new(file)
        .with_context(|| format!("decompressing transcript {}", path.display()))?;
    let mut reader = BufReader::new(decoder);
    let mut state = CodexState::new(db, ctx, native_id_from_path(path), None);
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
        if text.is_empty() {
            continue;
        }
        state.ingest_line(
            &JsonlLine {
                offset: line_offset,
                text,
            },
            &mut stats,
        )?;
    }

    let next = IngestCursor {
        file_path: path.to_string_lossy().to_string(),
        harness: HARNESS.to_string(),
        // Compressed byte offsets are meaningless; byte_offset == file_size
        // makes the cursor "complete" for the unchanged-file fast path.
        byte_offset: file_size,
        file_size,
        mtime_ns,
    };
    Ok((next, stats))
}

fn is_session_meta(value: &Value) -> bool {
    value.get("type").and_then(Value::as_str) == Some("session_meta")
}

struct CodexSession {
    native_id: String,
    tape_id: String,
    project_path: String,
}

struct CodexState<'a> {
    db: &'a Db,
    ctx: &'a IngestContext,
    fallback_native: String,
    pending_header: Option<Value>,
    session: Option<CodexSession>,
    last_assistant: Option<String>,
}

impl<'a> CodexState<'a> {
    fn new(
        db: &'a Db,
        ctx: &'a IngestContext,
        fallback_native: String,
        header: Option<Value>,
    ) -> Self {
        Self {
            db,
            ctx,
            fallback_native,
            pending_header: header,
            session: None,
            last_assistant: None,
        }
    }

    fn ingest_line(&mut self, line: &JsonlLine, stats: &mut IngestStats) -> Result<()> {
        let Some(record) = parse_line(line) else {
            return Ok(());
        };
        match record.get("type").and_then(Value::as_str) {
            Some("session_meta") => {
                if self.session.is_none() {
                    if let Some(payload) = record.get("payload") {
                        self.pending_header = Some(payload.clone());
                    }
                }
                self.ensure_session(stats)?;
            }
            Some("response_item") => {
                if let Some(payload) = record.get("payload") {
                    self.ingest_payload(&record, payload, line.offset, stats)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn ensure_session(&mut self, stats: &mut IngestStats) -> Result<CodexSession> {
        if let Some(session) = &self.session {
            return Ok(CodexSession {
                native_id: session.native_id.clone(),
                tape_id: session.tape_id.clone(),
                project_path: session.project_path.clone(),
            });
        }
        let header = self.pending_header.take();
        let (session, added) =
            build_session(self.db, self.ctx, &self.fallback_native, header.as_ref())?;
        if added {
            stats.sessions_added += 1;
        }
        let copy = CodexSession {
            native_id: session.native_id.clone(),
            tape_id: session.tape_id.clone(),
            project_path: session.project_path.clone(),
        };
        self.session = Some(session);
        Ok(copy)
    }

    fn ingest_payload(
        &mut self,
        record: &Value,
        payload: &Value,
        offset: i64,
        stats: &mut IngestStats,
    ) -> Result<()> {
        match payload.get("type").and_then(Value::as_str) {
            Some("message") => self.ingest_message(record, payload, offset, stats),
            Some("function_call") => self.ingest_call(record, payload, offset, false, stats),
            Some("custom_tool_call") => self.ingest_call(record, payload, offset, true, stats),
            Some("function_call_output") | Some("custom_tool_call_output") => {
                self.ingest_output(record, payload, stats)
            }
            _ => Ok(()),
        }
    }

    fn ingest_message(
        &mut self,
        record: &Value,
        payload: &Value,
        offset: i64,
        stats: &mut IngestStats,
    ) -> Result<()> {
        let role = payload
            .get("role")
            .and_then(Value::as_str)
            .unwrap_or_default();
        // `developer` records are harness boilerplate (skill catalogs, tool
        // instructions); keeping them would drown out conversational signal.
        if !matches!(role, "user" | "assistant" | "system") {
            return Ok(());
        }
        let text = content_text(payload.get("content").unwrap_or(&Value::Null));
        if text.trim().is_empty() {
            return Ok(());
        }
        let session = self.ensure_session(stats)?;
        let entry = payload
            .get("id")
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| format!("offset-{offset}"));
        let id = message_id(HARNESS, &session.native_id, &entry);
        let inserted = self.db.insert_message(&MessageRow {
            id: id.clone(),
            session_id: session.tape_id.clone(),
            parent_id: None,
            role: role.to_string(),
            content: text,
            author_id: self.ctx.author_id.clone(),
            machine_id: self.ctx.machine_id.clone(),
            timestamp: payload_timestamp(record, payload),
            meta: message_meta(payload),
        })?;
        if inserted {
            stats.messages_added += 1;
        }
        if role == "assistant" {
            self.last_assistant = Some(id);
        }
        Ok(())
    }

    fn ingest_call(
        &mut self,
        record: &Value,
        payload: &Value,
        offset: i64,
        custom: bool,
        stats: &mut IngestStats,
    ) -> Result<()> {
        let call = payload
            .get("call_id")
            .or_else(|| payload.get("id"))
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| format!("offset-{offset}"));
        let name = payload
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("tool");
        let args = if custom {
            match payload.get("input") {
                Some(Value::Object(_)) | Some(Value::Array(_)) => {
                    payload.get("input").cloned().unwrap_or(Value::Null)
                }
                // Custom tool input is usually a script string, but a JSON
                // string should be kept as structured arguments.
                Some(Value::String(text)) => serde_json::from_str::<Value>(text)
                    .ok()
                    .filter(Value::is_object)
                    .unwrap_or_else(|| json!({ "input": text })),
                Some(other) => json!({ "input": other }),
                None => json!({}),
            }
        } else {
            args_from_value(payload.get("arguments"))
        };
        let session = self.ensure_session(stats)?;
        let timestamp = payload_timestamp(record, payload);
        let anchor = match &self.last_assistant {
            Some(message) => message.clone(),
            None => {
                let key = format!("codex:{}:anchor", session.native_id);
                let (id, inserted) =
                    ensure_anchor_message(self.db, self.ctx, &session.tape_id, &key, timestamp)?;
                if inserted {
                    stats.messages_added += 1;
                }
                id
            }
        };
        let tool_call = ToolCallRow {
            id: tool_call_id(HARNESS, &session.native_id, &call),
            session_id: session.tape_id.clone(),
            message_id: anchor,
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
            &session.tape_id,
            Some(&session.project_path),
            &tool_call,
        )?;
        Ok(())
    }

    fn ingest_output(
        &mut self,
        record: &Value,
        payload: &Value,
        stats: &mut IngestStats,
    ) -> Result<()> {
        let Some(call) = payload.get("call_id").and_then(Value::as_str) else {
            return Ok(());
        };
        let session = self.ensure_session(stats)?;
        let id = tool_call_id(HARNESS, &session.native_id, call);
        let (output, is_error) = codex_output(payload.get("output"));
        self.db.update_tool_call_result(&id, &output, is_error)?;
        if is_error {
            stats.edges_added += emit_tool_result_edges(
                self.db,
                self.ctx,
                &session.tape_id,
                &id,
                payload_timestamp(record, payload),
            )?;
        }
        Ok(())
    }
}

fn payload_timestamp(record: &Value, payload: &Value) -> i64 {
    value_timestamp_ms(record.get("timestamp"))
        .or_else(|| value_timestamp_ms(payload.get("timestamp")))
        .unwrap_or_else(now_ms)
}

fn message_meta(payload: &Value) -> Option<Value> {
    let mut meta = Map::new();
    if let Some(phase) = payload.get("phase") {
        meta.insert("phase".to_string(), phase.clone());
    }
    if meta.is_empty() {
        None
    } else {
        Some(Value::Object(meta))
    }
}

fn build_session(
    db: &Db,
    ctx: &IngestContext,
    fallback_native: &str,
    header: Option<&Value>,
) -> Result<(CodexSession, bool)> {
    let native_id = header
        .and_then(|header| {
            header
                .get("id")
                .or_else(|| header.get("session_id"))
                .and_then(Value::as_str)
        })
        .map(str::to_string)
        .unwrap_or_else(|| fallback_native.to_string());
    let project_path = header
        .and_then(|header| header.get("cwd").and_then(Value::as_str))
        .unwrap_or_default()
        .to_string();
    let git = header.and_then(|header| header.get("git"));
    let repo_from_git = git
        .and_then(|git| git.get("repository_url"))
        .and_then(Value::as_str)
        .map(normalize_repo_slug)
        .filter(|slug| !slug.is_empty());
    let (detected_slug, detected_branch) = if project_path.is_empty() {
        (None, None)
    } else {
        detect_repo_info(Path::new(&project_path))
    };
    let repo_slug = repo_from_git.or(detected_slug);
    let git_branch = git
        .and_then(|git| git.get("branch"))
        .and_then(Value::as_str)
        .map(str::to_string)
        .or(detected_branch);
    let started_at = header
        .and_then(|header| value_timestamp_ms(header.get("timestamp")))
        .unwrap_or_else(now_ms);

    let source = header.and_then(|header| header.get("source"));
    let parent_native = source
        .and_then(|source| source.get("parent_thread_id"))
        .or_else(|| {
            source
                .and_then(|source| source.get("subagent"))
                .and_then(|subagent| subagent.get("parent_thread_id"))
        })
        .or_else(|| header.and_then(|header| header.get("parent_thread_id")))
        .and_then(Value::as_str)
        .map(str::to_string);
    let parent_session_id = parent_native
        .as_deref()
        .map(|parent| deterministic_session_id(HARNESS, parent));
    let root_session_id = match parent_session_id.as_deref() {
        Some(parent) => Some(root_for_parent(db, parent)?),
        None => None,
    };
    let agent_name = source
        .and_then(|source| source.get("agent_nickname"))
        .or_else(|| {
            source
                .and_then(|source| source.get("subagent"))
                .and_then(|subagent| subagent.get("agent_nickname"))
        })
        .and_then(Value::as_str)
        .map(str::to_string);

    let mut meta = Map::new();
    for key in ["originator", "cli_version"] {
        if let Some(value) = header.and_then(|header| header.get(key)) {
            meta.insert(key.to_string(), value.clone());
        }
    }
    if let Some(source) = source {
        if source.is_string() {
            meta.insert("source".to_string(), source.clone());
        }
    }

    let tape_id = deterministic_session_id(HARNESS, &native_id);
    let row = SessionRow {
        id: tape_id.clone(),
        parent_session_id,
        root_session_id,
        parent_tool_call_id: None,
        agent_name,
        harness: HARNESS.to_string(),
        native_id: Some(native_id.clone()),
        repo_slug,
        project_path: project_path.clone(),
        git_branch,
        author_id: ctx.author_id.clone(),
        machine_id: ctx.machine_id.clone(),
        started_at,
        meta: if meta.is_empty() {
            None
        } else {
            Some(Value::Object(meta))
        },
        first_user_preview: None,
    };
    let added = db.insert_session(&row)?;
    Ok((
        CodexSession {
            native_id,
            tape_id,
            project_path,
        },
        added,
    ))
}

/// Decompress an output payload into `(text, is_error)`.
fn codex_output(value: Option<&Value>) -> (String, bool) {
    let Some(value) = value else {
        return (String::new(), false);
    };
    match value {
        Value::Null => (String::new(), false),
        Value::String(text) => (text.clone(), detect_exit_error(text)),
        Value::Array(_) => {
            let text = content_text(value);
            let is_error = detect_exit_error(&text);
            (text, is_error)
        }
        Value::Object(map) => {
            let explicit_error = map
                .get("is_error")
                .and_then(Value::as_bool)
                .unwrap_or(false)
                || ["exit_code", "exitCode"]
                    .iter()
                    .filter_map(|key| map.get(*key).and_then(Value::as_i64))
                    .any(|code| code != 0);
            let text = map
                .get("output")
                .or_else(|| map.get("text"))
                .map(|value| match value {
                    Value::String(text) => text.clone(),
                    other => content_text(other),
                })
                .unwrap_or_else(|| value.to_string());
            let is_error = explicit_error || detect_exit_error(&text);
            (text, is_error)
        }
        other => (other.to_string(), false),
    }
}

/// Heuristic error detection for plain-text tool output.
fn detect_exit_error(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    for marker in [
        "exit code: ",
        "exit code ",
        "process exited with code ",
        "exit_code\": ",
        "exit code was ",
    ] {
        let mut rest = lower.as_str();
        while let Some(index) = rest.find(marker) {
            let after = &rest[index + marker.len()..];
            let digits: String = after.chars().take_while(char::is_ascii_digit).collect();
            if let Ok(code) = digits.parse::<i64>() {
                if code != 0 {
                    return true;
                }
            }
            rest = after;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::config::HarnessPaths;
    use crate::db::deterministic_session_id;

    fn ctx() -> IngestContext {
        IngestContext {
            author_id: "tester".to_string(),
            machine_id: "test-machine".to_string(),
        }
    }

    fn lines_text(lines: &[Value]) -> Vec<u8> {
        let mut text = String::new();
        for line in lines {
            text.push_str(&line.to_string());
            text.push('\n');
        }
        text.into_bytes()
    }

    fn write_jsonl(path: &Path, lines: &[Value]) {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(path, lines_text(lines)).unwrap();
    }

    fn rollout_lines() -> Vec<Value> {
        vec![
            json!({
                "timestamp": "2026-01-01T00:00:00.000Z",
                "type": "session_meta",
                "payload": {
                    "id": "cx-1",
                    "session_id": "cx-1",
                    "timestamp": "2026-01-01T00:00:00.000Z",
                    "cwd": "/work/project",
                    "originator": "codex_cli_rs",
                    "cli_version": "0.1.0",
                    "source": "vscode",
                    "git": {
                        "branch": "dev",
                        "repository_url": "git@github.com:acme/tape.git"
                    }
                }
            }),
            json!({
                "timestamp": "2026-01-01T00:00:01.000Z",
                "type": "response_item",
                "payload": {
                    "type": "message",
                    "id": "msg-dev",
                    "role": "developer",
                    "content": [{"type": "input_text", "text": "skill catalog boilerplate"}]
                }
            }),
            json!({
                "timestamp": "2026-01-01T00:00:02.000Z",
                "type": "response_item",
                "payload": {
                    "type": "message",
                    "id": "msg-user",
                    "role": "user",
                    "content": [{"type": "input_text", "text": "hello codex"}]
                }
            }),
            json!({
                "timestamp": "2026-01-01T00:00:03.000Z",
                "type": "response_item",
                "payload": {
                    "type": "message",
                    "id": "msg-assistant",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": "running the command"}]
                }
            }),
            json!({
                "timestamp": "2026-01-01T00:00:04.000Z",
                "type": "response_item",
                "payload": {
                    "type": "function_call",
                    "call_id": "call-1",
                    "name": "shell",
                    "arguments": "{\"command\":[\"bash\",\"-lc\",\"exit 3\"]}"
                }
            }),
            json!({
                "timestamp": "2026-01-01T00:00:05.000Z",
                "type": "response_item",
                "payload": {
                    "type": "function_call_output",
                    "call_id": "call-1",
                    "output": "Process exited with code 3"
                }
            }),
            json!({
                "timestamp": "2026-01-01T00:00:06.000Z",
                "type": "response_item",
                "payload": {
                    "type": "custom_tool_call",
                    "call_id": "call-2",
                    "name": "exec",
                    "input": "const answer = 42; return answer;"
                }
            }),
            json!({
                "timestamp": "2026-01-01T00:00:07.000Z",
                "type": "response_item",
                "payload": {
                    "type": "custom_tool_call_output",
                    "call_id": "call-2",
                    "output": [{"type": "input_text", "text": "done now"}]
                }
            }),
        ]
    }

    #[test]
    fn parses_messages_calls_outputs_and_edges() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sessions").join("rollout-cx-1.jsonl");
        write_jsonl(&path, &rollout_lines());

        let db = Db::open_in_memory().unwrap();
        let (cursor, stats) = CodexAdapter.ingest_file(&db, &path, None, &ctx()).unwrap();
        assert_eq!(stats.files_scanned, 1);
        assert_eq!(stats.files_updated, 1);
        assert_eq!(stats.sessions_added, 1);
        assert_eq!(stats.messages_added, 2);
        assert_eq!(stats.tool_calls_added, 2);
        assert_eq!(stats.edges_added, 1);
        assert_eq!(cursor.byte_offset, cursor.file_size);

        let session_id = deterministic_session_id("codex", "cx-1");
        let session = db.get_session(&session_id).unwrap().unwrap();
        assert_eq!(session.repo_slug.as_deref(), Some("github.com/acme/tape"));
        assert_eq!(session.git_branch.as_deref(), Some("dev"));
        assert_eq!(session.project_path, "/work/project");
        assert_eq!(session.meta.as_ref().unwrap()["originator"], "codex_cli_rs");

        let messages = db.messages_for_session(&session_id).unwrap();
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].role, "user");
        assert_eq!(messages[0].content, "hello codex");
        assert_eq!(messages[1].role, "assistant");
        assert_eq!(messages[1].content, "running the command");
        assert!(!messages
            .iter()
            .any(|message| message.content.contains("boilerplate")));

        let call = db
            .get_tool_call(&tool_call_id("codex", "cx-1", "call-1"))
            .unwrap()
            .unwrap();
        assert_eq!(call.name, "shell");
        assert_eq!(call.args["command"][0], "bash");
        assert!(call.is_error);
        assert_eq!(call.output.as_deref(), Some("Process exited with code 3"));
        assert_eq!(call.message_id, messages[1].id);

        let custom = db
            .get_tool_call(&tool_call_id("codex", "cx-1", "call-2"))
            .unwrap()
            .unwrap();
        assert_eq!(custom.name, "exec");
        assert_eq!(custom.args["input"], "const answer = 42; return answer;");
        assert_eq!(custom.output.as_deref(), Some("done now"));

        let edges = db.get_edges_for_src(&session_id).unwrap();
        assert_eq!(edges.len(), 1);
        assert_eq!(edges[0].rel, "failed_cmd");
        assert_eq!(edges[0].dst_id, "bash -lc exit 3");
    }

    #[test]
    fn parses_compressed_rollout_and_skips_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let sessions_dir = dir.path().join("sessions");
        let archived_dir = dir.path().join("archived");
        std::fs::create_dir_all(&archived_dir).unwrap();
        let path = archived_dir.join("rollout-cx-z.jsonl.zst");
        let compressed =
            zstd::stream::encode_all(std::io::Cursor::new(lines_text(&rollout_lines())), 3)
                .unwrap();
        std::fs::write(&path, compressed).unwrap();

        let config = Config {
            harness_paths: HarnessPaths {
                codex_sessions_dir: Some(sessions_dir),
                codex_archived_dir: Some(archived_dir),
                ..HarnessPaths::default()
            },
            ..Config::default()
        };
        let discovered = CodexAdapter.discover_files(&config);
        assert_eq!(discovered, vec![path.clone()]);

        let db = Db::open_in_memory().unwrap();
        let (cursor, stats) = CodexAdapter.ingest_file(&db, &path, None, &ctx()).unwrap();
        assert_eq!(stats.files_scanned, 1);
        assert_eq!(stats.files_updated, 1);
        assert_eq!(stats.sessions_added, 1);
        assert_eq!(stats.messages_added, 2);
        assert_eq!(stats.tool_calls_added, 2);
        assert_eq!(cursor.byte_offset, cursor.file_size);
        assert_eq!(
            cursor.file_size,
            std::fs::metadata(&path).unwrap().len() as i64
        );

        let (second_cursor, second) = CodexAdapter
            .ingest_file(&db, &path, Some(&cursor), &ctx())
            .unwrap();
        assert_eq!(second.files_updated, 0);
        assert_eq!(second.sessions_added, 0);
        assert_eq!(second.messages_added, 0);
        assert_eq!(second_cursor.byte_offset, cursor.byte_offset);
        assert_eq!(
            db.messages_for_session(&deterministic_session_id("codex", "cx-1"))
                .unwrap()
                .len(),
            2
        );
    }

    #[test]
    fn subagent_source_links_parent_and_root() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rollout-child.jsonl");
        write_jsonl(
            &path,
            &[
                json!({
                    "timestamp": "2026-01-01T00:00:00.000Z",
                    "type": "session_meta",
                    "payload": {
                        "id": "cx-child",
                        "cwd": "/work/project",
                        "source": {
                            "subagent": {
                                "parent_thread_id": "cx-parent",
                                "agent_nickname": "mini"
                            }
                        }
                    }
                }),
                json!({
                    "timestamp": "2026-01-01T00:00:01.000Z",
                    "type": "response_item",
                    "payload": {
                        "type": "message",
                        "id": "m1",
                        "role": "user",
                        "content": [{"type": "input_text", "text": "sub task"}]
                    }
                }),
            ],
        );
        let db = Db::open_in_memory().unwrap();
        let (_, stats) = CodexAdapter.ingest_file(&db, &path, None, &ctx()).unwrap();
        assert_eq!(stats.sessions_added, 1);

        let parent_id = deterministic_session_id("codex", "cx-parent");
        let child = db
            .get_session(&deterministic_session_id("codex", "cx-child"))
            .unwrap()
            .unwrap();
        assert_eq!(child.parent_session_id.as_deref(), Some(parent_id.as_str()));
        assert_eq!(child.root_session_id.as_deref(), Some(parent_id.as_str()));
        assert_eq!(child.agent_name.as_deref(), Some("mini"));
    }
}
