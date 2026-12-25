//! Claude Code adapter (`~/.claude/projects`).
//!
//! Claude Code stores one JSONL file per session under a project directory.
//! Subagent transcripts live either in `subagents/agent-*.jsonl` or inline in
//! the parent file with `isSidechain: true` plus an `agentId`. Both become child
//! sessions linked to the parent through `parent_session_id` /
//! `root_session_id`.

use std::collections::HashMap;
use std::io::BufRead;
use std::path::{Path, PathBuf};

use anyhow::Result;
use serde_json::{json, Value};

use super::{
    args_from_value, content_blocks, content_text, cursor_at, discover_files_with_suffixes,
    emit_tool_call_edges, emit_tool_result_edges, message_id, native_id_from_path, now_ms,
    parse_line, root_for_parent, scan_jsonl_file, tool_call_id, value_timestamp_ms, HarnessAdapter,
    IngestContext, IngestStats, JsonlLine,
};
use crate::config::{detect_repo_info, Config};
use crate::db::{
    deterministic_id, deterministic_session_id, Db, IngestCursor, MessageRow, SessionRow,
    ToolCallRow,
};

/// Harness name stored on every row this adapter writes.
pub const HARNESS: &str = "claude-code";

/// Adapter for Claude Code transcripts.
pub struct ClaudeCodeAdapter;

impl HarnessAdapter for ClaudeCodeAdapter {
    fn name(&self) -> &'static str {
        HARNESS
    }

    fn discover_files(&self, config: &Config) -> Vec<PathBuf> {
        let projects = config.harness_paths.claude_projects();
        let mut files = discover_files_with_suffixes(&projects, &[".jsonl"]);
        // Newer Claude Code layouts also write `sessions/**/*.jsonl` next to
        // `projects/`. When the configured root is the conventional
        // `.../projects` directory, scan the sibling automatically.
        if projects.file_name().is_some_and(|name| name == "projects") {
            if let Some(parent) = projects.parent() {
                files.extend(discover_files_with_suffixes(
                    &parent.join("sessions"),
                    &[".jsonl"],
                ));
            }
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

        let mut state = ClaudeState::new(db, ctx, Some(path), native_id_from_path(path));
        for line in &scan.lines {
            state.ingest_line(line, &mut stats)?;
        }
        Ok((cursor_at(HARNESS, path, &scan), stats))
    }
}

/// Ingest a Claude Code transcript from an arbitrary reader (stdin).
pub fn ingest_reader<R: BufRead>(db: &Db, reader: R, ctx: &IngestContext) -> Result<IngestStats> {
    let lines = super::collect_reader_lines(reader)?;
    let fallback = lines
        .first()
        .map(|line| deterministic_id("native", &line.text))
        .unwrap_or_else(|| "claude-stdin".to_string());
    let mut state = ClaudeState::new(db, ctx, None, fallback);
    let mut stats = IngestStats::default();
    for line in &lines {
        state.ingest_line(line, &mut stats)?;
    }
    Ok(stats)
}

#[derive(Clone)]
struct ClaudeSession {
    tape_id: String,
    native_id: String,
    project_path: String,
}

struct ClaudeState<'a> {
    db: &'a Db,
    ctx: &'a IngestContext,
    path: Option<&'a Path>,
    fallback_native: String,
    sessions: HashMap<String, ClaudeSession>,
}

impl<'a> ClaudeState<'a> {
    fn new(
        db: &'a Db,
        ctx: &'a IngestContext,
        path: Option<&'a Path>,
        fallback_native: String,
    ) -> Self {
        Self {
            db,
            ctx,
            path,
            fallback_native,
            sessions: HashMap::new(),
        }
    }

    fn ingest_line(&mut self, line: &JsonlLine, stats: &mut IngestStats) -> Result<()> {
        let Some(record) = parse_line(line) else {
            return Ok(());
        };
        let record_type = record
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if record_type != "user" && record_type != "assistant" {
            return Ok(());
        }
        let session = self.resolve_session(&record, stats)?;
        let message = record.get("message");
        let content = message
            .and_then(|message| message.get("content"))
            .or_else(|| record.get("content"))
            .cloned()
            .unwrap_or(Value::Null);
        let entry = record
            .get("uuid")
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| format!("offset-{}", line.offset));
        let timestamp = value_timestamp_ms(record.get("timestamp"))
            .or_else(|| message.and_then(|message| value_timestamp_ms(message.get("timestamp"))))
            .unwrap_or_else(now_ms);
        let parent_id = record
            .get("parentUuid")
            .and_then(Value::as_str)
            .map(|parent| message_id(HARNESS, &session.native_id, parent));

        match record_type {
            "assistant" => {
                self.ingest_assistant(
                    &session, message, &content, &entry, parent_id, timestamp, stats,
                )?;
            }
            "user" => {
                self.ingest_user(&session, &content, &entry, parent_id, timestamp, stats)?;
            }
            _ => {}
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn ingest_assistant(
        &self,
        session: &ClaudeSession,
        message: Option<&Value>,
        content: &Value,
        entry: &str,
        parent_id: Option<String>,
        timestamp: i64,
        stats: &mut IngestStats,
    ) -> Result<()> {
        let text = content_text(content);
        let tool_uses = content_blocks(content, &["tool_use"]);
        if text.trim().is_empty() && tool_uses.is_empty() {
            return Ok(());
        }

        let id = message_id(HARNESS, &session.native_id, entry);
        let inserted = self.db.insert_message(&MessageRow {
            id: id.clone(),
            session_id: session.tape_id.clone(),
            parent_id,
            role: "assistant".to_string(),
            content: text,
            author_id: self.ctx.author_id.clone(),
            machine_id: self.ctx.machine_id.clone(),
            timestamp,
            meta: message.and_then(model_meta),
        })?;
        if inserted {
            stats.messages_added += 1;
        }

        for (index, block) in tool_uses.iter().enumerate() {
            let call = block
                .get("id")
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| format!("{entry}:tool:{index}"));
            let name = block.get("name").and_then(Value::as_str).unwrap_or("tool");
            let args = args_from_value(block.get("input").or_else(|| block.get("arguments")));
            let tool_call = ToolCallRow {
                id: tool_call_id(HARNESS, &session.native_id, &call),
                session_id: session.tape_id.clone(),
                message_id: id.clone(),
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
        }
        Ok(())
    }

    fn ingest_user(
        &self,
        session: &ClaudeSession,
        content: &Value,
        entry: &str,
        parent_id: Option<String>,
        timestamp: i64,
        stats: &mut IngestStats,
    ) -> Result<()> {
        let text = content_text(content);
        let results = content_blocks(content, &["tool_result"]);

        // A user record that only carries tool results must not become an empty
        // conversational row (tool stdout would otherwise flood messages_fts).
        if !text.trim().is_empty() {
            let inserted = self.db.insert_message(&MessageRow {
                id: message_id(HARNESS, &session.native_id, entry),
                session_id: session.tape_id.clone(),
                parent_id,
                role: "user".to_string(),
                content: text,
                author_id: self.ctx.author_id.clone(),
                machine_id: self.ctx.machine_id.clone(),
                timestamp,
                meta: None,
            })?;
            if inserted {
                stats.messages_added += 1;
            }
        }

        for (index, block) in results.iter().enumerate() {
            let call = block
                .get("tool_use_id")
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| format!("{entry}:result:{index}"));
            let id = tool_call_id(HARNESS, &session.native_id, &call);
            let output = content_text(block.get("content").unwrap_or(&Value::Null));
            let is_error = block
                .get("is_error")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            self.db.update_tool_call_result(&id, &output, is_error)?;
            if is_error {
                stats.edges_added +=
                    emit_tool_result_edges(self.db, self.ctx, &session.tape_id, &id, timestamp)?;
            }
        }
        Ok(())
    }

    fn resolve_session(
        &mut self,
        record: &Value,
        stats: &mut IngestStats,
    ) -> Result<ClaudeSession> {
        let session_ref = record
            .get("sessionId")
            .or_else(|| record.get("session_id"))
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| self.fallback_native.clone());
        let agent_id = record
            .get("agentId")
            .and_then(Value::as_str)
            .map(str::to_string)
            .or_else(|| self.path.and_then(agent_from_path));
        let native_id = match &agent_id {
            Some(agent) => format!("{session_ref}:agent:{agent}"),
            None => session_ref.clone(),
        };
        if let Some(session) = self.sessions.get(&native_id) {
            return Ok(session.clone());
        }

        let project_path = record
            .get("cwd")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let (detected_slug, detected_branch) = if project_path.is_empty() {
            (None, None)
        } else {
            detect_repo_info(Path::new(&project_path))
        };
        let repo_slug = record
            .get("repo_slug")
            .and_then(Value::as_str)
            .map(str::to_string)
            .or(detected_slug);
        let git_branch = record
            .get("gitBranch")
            .and_then(Value::as_str)
            .map(str::to_string)
            .or(detected_branch);
        let started_at = value_timestamp_ms(record.get("timestamp")).unwrap_or_else(now_ms);
        let parent_session_id = agent_id
            .as_ref()
            .map(|_| deterministic_session_id(HARNESS, &session_ref));
        let root_session_id = match parent_session_id.as_deref() {
            Some(parent) => Some(root_for_parent(self.db, parent)?),
            None => None,
        };

        let tape_id = deterministic_session_id(HARNESS, &native_id);
        let is_sidechain = record
            .get("isSidechain")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let row = SessionRow {
            id: tape_id.clone(),
            parent_session_id,
            root_session_id,
            parent_tool_call_id: record
                .get("parentToolUseId")
                .and_then(Value::as_str)
                .map(|call| tool_call_id(HARNESS, &session_ref, call)),
            agent_name: agent_id,
            harness: HARNESS.to_string(),
            native_id: Some(native_id.clone()),
            repo_slug,
            project_path: project_path.clone(),
            git_branch,
            author_id: self.ctx.author_id.clone(),
            machine_id: self.ctx.machine_id.clone(),
            started_at,
            meta: if is_sidechain {
                Some(json!({ "is_sidechain": true }))
            } else {
                None
            },
            first_user_preview: None,
        };
        let added = self.db.insert_session(&row)?;
        if added {
            stats.sessions_added += 1;
        }
        let session = ClaudeSession {
            tape_id,
            native_id: native_id.clone(),
            project_path,
        };
        self.sessions.insert(native_id, session.clone());
        Ok(session)
    }
}

fn agent_from_path(path: &Path) -> Option<String> {
    let has_subagents = path
        .components()
        .any(|component| component.as_os_str() == "subagents");
    if !has_subagents {
        return None;
    }
    let stem = path.file_stem()?.to_string_lossy().to_string();
    let agent = stem.strip_prefix("agent-").unwrap_or(&stem);
    (!agent.is_empty()).then(|| agent.to_string())
}

fn model_meta(message: &Value) -> Option<Value> {
    let mut meta = serde_json::Map::new();
    if let Some(model) = message.get("model").and_then(Value::as_str) {
        meta.insert("model".to_string(), json!(model));
    }
    super::merge_usage_meta(&mut meta, message);
    if meta.is_empty() {
        None
    } else {
        Some(Value::Object(meta))
    }
}

#[cfg(test)]
mod tests {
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

    #[test]
    fn parses_tool_use_and_tool_result_without_empty_user_rows() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().join("project");
        std::fs::create_dir_all(&cwd).unwrap();
        let cwd = cwd.to_string_lossy().to_string();
        let path = dir.path().join("projects").join("sess-1.jsonl");
        let read_path = format!("{cwd}/src/main.rs");
        write_jsonl(
            &path,
            &[
                json!({
                    "type": "user",
                    "sessionId": "sess-1",
                    "uuid": "u1",
                    "parentUuid": null,
                    "cwd": cwd,
                    "gitBranch": "main",
                    "timestamp": "2026-01-01T00:00:00.000Z",
                    "message": {"role": "user", "content": "run the tests"}
                }),
                json!({
                    "type": "assistant",
                    "sessionId": "sess-1",
                    "uuid": "a1",
                    "parentUuid": "u1",
                    "cwd": cwd,
                    "timestamp": "2026-01-01T00:00:01.000Z",
                    "message": {
                        "role": "assistant",
                        "model": "claude-x",
                        "content": [
                            {"type": "text", "text": "checking"},
                            {"type": "tool_use", "id": "tu-1", "name": "Bash", "input": {"command": "false"}},
                            {"type": "tool_use", "id": "tu-2", "name": "Read", "input": {"file_path": read_path}}
                        ]
                    }
                }),
                json!({
                    "type": "user",
                    "sessionId": "sess-1",
                    "uuid": "u2",
                    "parentUuid": "a1",
                    "cwd": cwd,
                    "timestamp": "2026-01-01T00:00:02.000Z",
                    "message": {
                        "role": "user",
                        "content": [
                            {"type": "tool_result", "tool_use_id": "tu-1", "content": "Exit code: 1", "is_error": true},
                            {"type": "tool_result", "tool_use_id": "tu-2", "content": [{"type": "text", "text": "fn original() {}"}]}
                        ]
                    }
                }),
            ],
        );

        let db = Db::open_in_memory().unwrap();
        let (cursor, stats) = ClaudeCodeAdapter
            .ingest_file(&db, &path, None, &ctx())
            .unwrap();
        assert_eq!(stats.files_scanned, 1);
        assert_eq!(stats.files_updated, 1);
        assert_eq!(stats.sessions_added, 1);
        assert_eq!(stats.messages_added, 2);
        assert_eq!(stats.tool_calls_added, 2);
        assert_eq!(stats.edges_added, 2);
        assert_eq!(cursor.byte_offset, cursor.file_size);

        let session_id = deterministic_session_id("claude-code", "sess-1");
        let session = db.get_session(&session_id).unwrap().unwrap();
        assert_eq!(session.git_branch.as_deref(), Some("main"));
        assert_eq!(session.project_path, cwd);

        let messages = db.messages_for_session(&session_id).unwrap();
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].content, "run the tests");
        assert_eq!(messages[1].content, "checking");
        assert_eq!(messages[1].meta.as_ref().unwrap()["model"], "claude-x");
        assert_eq!(
            messages[1].parent_id.as_deref(),
            Some(message_id("claude-code", "sess-1", "u1").as_str())
        );

        let bash = db
            .get_tool_call(&tool_call_id("claude-code", "sess-1", "tu-1"))
            .unwrap()
            .unwrap();
        assert!(bash.is_error);
        assert_eq!(bash.output.as_deref(), Some("Exit code: 1"));
        let read = db
            .get_tool_call(&tool_call_id("claude-code", "sess-1", "tu-2"))
            .unwrap()
            .unwrap();
        assert_eq!(read.output.as_deref(), Some("fn original() {}"));

        assert_eq!(
            db.search(&SearchFilter {
                query: "run the tests".to_string(),
                ..Default::default()
            })
            .unwrap()
            .len(),
            1
        );

        let edges = db.get_edges_for_src(&session_id).unwrap();
        assert!(edges
            .iter()
            .any(|edge| edge.rel == "touched_file" && edge.dst_id == "src/main.rs"));
        assert!(edges
            .iter()
            .any(|edge| edge.rel == "failed_cmd" && edge.dst_id == "false"));
    }

    #[test]
    fn discovers_sibling_sessions_directory() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("claude");
        let projects = root.join("projects");
        let sessions = root.join("sessions");
        write_jsonl(&projects.join("p1.jsonl"), &[json!({"type": "user"})]);
        write_jsonl(&sessions.join("s1.jsonl"), &[json!({"type": "user"})]);

        let config = Config {
            harness_paths: crate::config::HarnessPaths {
                claude_projects_dir: Some(projects.clone()),
                ..Default::default()
            },
            ..Config::default()
        };
        let files = ClaudeCodeAdapter.discover_files(&config);
        assert_eq!(
            files,
            vec![projects.join("p1.jsonl"), sessions.join("s1.jsonl")]
        );

        // A custom root that is not named `projects` must not pull in a
        // sibling directory the user did not ask for.
        let custom = root.join("custom");
        write_jsonl(&custom.join("c1.jsonl"), &[json!({"type": "user"})]);
        let config = Config {
            harness_paths: crate::config::HarnessPaths {
                claude_projects_dir: Some(custom.clone()),
                ..Default::default()
            },
            ..Config::default()
        };
        assert_eq!(
            ClaudeCodeAdapter.discover_files(&config),
            vec![custom.join("c1.jsonl")]
        );
    }

    #[test]
    fn sidechain_agent_links_to_parent_session() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("projects").join("sess-parent.jsonl");
        write_jsonl(
            &path,
            &[json!({
                "type": "user",
                "sessionId": "sess-parent",
                "uuid": "u1",
                "cwd": "/work/project",
                "timestamp": "2026-01-01T00:00:00.000Z",
                "message": {"role": "user", "content": "root question"}
            })],
        );
        let db = Db::open_in_memory().unwrap();
        let (_, stats) = ClaudeCodeAdapter
            .ingest_file(&db, &path, None, &ctx())
            .unwrap();
        assert_eq!(stats.sessions_added, 1);

        let child_path = dir
            .path()
            .join("projects")
            .join("subagents")
            .join("agent-7.jsonl");
        write_jsonl(
            &child_path,
            &[json!({
                "type": "user",
                "sessionId": "sess-parent",
                "uuid": "side-u1",
                "agentId": "agent-7",
                "isSidechain": true,
                "cwd": "/work/project",
                "timestamp": "2026-01-01T00:00:01.000Z",
                "message": {"role": "user", "content": "sub task"}
            })],
        );
        let (_, stats) = ClaudeCodeAdapter
            .ingest_file(&db, &child_path, None, &ctx())
            .unwrap();
        assert_eq!(stats.sessions_added, 1);

        let parent_id = deterministic_session_id("claude-code", "sess-parent");
        let child = db
            .get_session(&deterministic_session_id(
                "claude-code",
                "sess-parent:agent:agent-7",
            ))
            .unwrap()
            .unwrap();
        assert_eq!(child.parent_session_id.as_deref(), Some(parent_id.as_str()));
        assert_eq!(child.root_session_id.as_deref(), Some(parent_id.as_str()));
        assert_eq!(child.agent_name.as_deref(), Some("agent-7"));
        assert_eq!(
            child.native_id.as_deref(),
            Some("sess-parent:agent:agent-7")
        );
        assert_eq!(child.meta.as_ref().unwrap()["is_sidechain"], true);
        assert_eq!(db.messages_for_session(&child.id).unwrap().len(), 1);
    }
}
