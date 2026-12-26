//! Generic NDJSON adapter: the zero-code escape hatch for any agent harness.
//!
//! `tape ingest --harness <name>` normalizes whatever a harness can export and
//! stamps `<name>` on every row it writes, so `--harness cursor` produces
//! `harness = "cursor"` sessions without a line of Rust. Accepted shapes can be
//! mixed freely in one stream:
//!
//!   * typed records: `session`, `message`, `tool_call` / `tool_use`,
//!     `tool_result`, `note`, `edge`;
//!   * flat conversational lines: `{role, content}` with aliases (`sender`,
//!     `author_role` for the role; `text`, `body`, `message` for the content;
//!     `created_at`, `ts`, `time` for the timestamp; `conversation_id`,
//!     `thread_id` for the session);
//!   * nested envelopes: `{"message": {"role": ..., "content": [...]}}` as Pi,
//!     Claude Code and OpenAI exports write them;
//!   * content block arrays mixing `text`, `tool_use` / `toolCall` /
//!     `function_call` and `tool_result` blocks;
//!   * OpenAI-style `tool_calls: [{id, function: {name, arguments}}]`;
//!   * whole exports: a single line holding a `"messages": [...]` array.
//!
//! Timestamps accept ISO8601, Unix seconds (10 digits) and Unix milliseconds
//! (13 digits). Tool calls go through the same automatic edge extraction as the
//! on-disk adapters, and tool *outputs* are attached with
//! `update_tool_call_result` so they land in `tool_outputs_fts` instead of
//! `messages_fts`.

use std::collections::HashMap;
use std::io::BufRead;
use std::path::Path;

use anyhow::Result;
use serde_json::{json, Map, Value};

use super::{
    args_from_value, content_text, emit_tool_call_edges, emit_tool_result_edges,
    ensure_anchor_message, message_id, now_ms, parse_line, root_for_parent, tool_call_id,
    value_timestamp_ms, IngestContext, IngestStats, JsonlLine,
};
use crate::config::{detect_repo_info, normalize_repo_slug, Config};
use crate::db::{
    deterministic_id, deterministic_session_id, Db, EdgeRow, MessageRow, NoteRow, SessionRow,
    ToolCallRow,
};

/// Default harness name for normalized stdin records.
pub const HARNESS: &str = "generic";

const SESSION_KEYS: &[&str] = &[
    "session_id",
    "sessionId",
    "conversation_id",
    "conversationId",
    "thread_id",
    "threadId",
    "session",
    "native_id",
];

const ROLE_KEYS: &[&str] = &["role", "sender", "author_role", "authorRole", "speaker"];

const CONTENT_KEYS: &[&str] = &["content", "text", "body"];

const TIMESTAMP_KEYS: &[&str] = &[
    "timestamp",
    "created_at",
    "createdAt",
    "ts",
    "time",
    "timestamp_ms",
];

const TOOL_USE_KINDS: &[&str] = &[
    "tool_use",
    "tool_call",
    "toolcall",
    "tool-call",
    "tooluse",
    "function_call",
    "functioncall",
];

const TOOL_RESULT_KINDS: &[&str] = &[
    "tool_result",
    "toolresult",
    "tool-result",
    "toolresponse",
    "function_result",
    "functionresult",
];

/// Ingest normalized NDJSON with the default `generic` harness name.
pub fn ingest_reader<R: BufRead>(db: &Db, reader: R, ctx: &IngestContext) -> Result<IngestStats> {
    ingest_reader_with_harness(db, HARNESS, reader, ctx)
}

/// Ingest normalized NDJSON, stamping `default_harness` on every new row.
///
/// An explicit `"harness"` field on a record still wins, so one stream may mix
/// rows from several harnesses if it wants to.
pub fn ingest_reader_with_harness<R: BufRead>(
    db: &Db,
    default_harness: &str,
    reader: R,
    ctx: &IngestContext,
) -> Result<IngestStats> {
    let lines = super::collect_reader_lines(reader)?;
    let mut state = GenericState {
        db,
        ctx,
        default_harness: normalize_harness(default_harness),
        sessions: HashMap::new(),
        last_message: HashMap::new(),
    };
    let mut stats = IngestStats::default();
    for line in &lines {
        state.ingest_line(line, &mut stats)?;
    }
    Ok(stats)
}

fn normalize_harness(name: &str) -> String {
    let name = name.trim().to_ascii_lowercase();
    if name.is_empty() {
        HARNESS.to_string()
    } else {
        name
    }
}

#[derive(Clone)]
struct GenericSession {
    tape_id: String,
    native_id: String,
    project_path: String,
    harness: String,
}

struct GenericState<'a> {
    db: &'a Db,
    ctx: &'a IngestContext,
    /// Harness name for rows that do not carry an explicit `"harness"` field.
    default_harness: String,
    sessions: HashMap<String, GenericSession>,
    last_message: HashMap<String, String>,
}

/// One tool call block, plus where it belongs, ready to be inserted.
struct EmbeddedCall<'a> {
    session: &'a GenericSession,
    call: &'a Value,
    anchor_message: &'a str,
    entry: &'a str,
    index: usize,
    timestamp: i64,
}

impl GenericState<'_> {
    fn ingest_line(&mut self, line: &JsonlLine, stats: &mut IngestStats) -> Result<()> {
        let Some(record) = parse_line(line) else {
            return Ok(());
        };
        let record_type = record
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase();

        // A single line holding a whole exported transcript.
        if is_message_list(&record) {
            return self.ingest_message_list(&record, line.offset, stats);
        }

        match record_type.as_str() {
            "session" => {
                self.resolve_session(&record, stats)?;
                Ok(())
            }
            "message" | "user" | "assistant" | "system" | "developer" | "tool" | "function" => {
                self.ingest_message(&record, line.offset, stats)
            }
            "tool_call" | "tool-call" | "tool_use" | "toolcall" => {
                self.ingest_tool_call(&record, line.offset, stats)
            }
            "tool_result" | "tool-result" | "toolresult" => {
                self.ingest_tool_result(&record, line.offset, stats)
            }
            "note" => self.ingest_note(&record),
            "edge" => self.ingest_edge(&record),
            _ => {
                if is_message_like(&record) {
                    self.ingest_message(&record, line.offset, stats)
                } else {
                    Ok(())
                }
            }
        }
    }

    fn resolve_session(
        &mut self,
        record: &Value,
        stats: &mut IngestStats,
    ) -> Result<GenericSession> {
        let harness = first_str(record, &["harness"])
            .map(normalize_harness)
            .unwrap_or_else(|| self.default_harness.clone());
        let is_session_line = record
            .get("type")
            .and_then(Value::as_str)
            .map(|kind| kind.trim().eq_ignore_ascii_case("session"))
            .unwrap_or(false);
        let explicit_session_id = if is_session_line {
            record.get("id").and_then(Value::as_str).map(str::trim)
        } else {
            None
        };
        let reference = first_str(record, SESSION_KEYS)
            .or_else(|| explicit_session_id.filter(|id| !id.is_empty()))
            .unwrap_or(HARNESS)
            .to_string();
        let cache_key = format!("{harness}:{reference}");
        if let Some(session) = self.sessions.get(&cache_key) {
            return Ok(session.clone());
        }

        // An incoming tape session id (from an export or a previous `tape
        // list`) is reused verbatim; otherwise the id is re-derived from the
        // harness-native reference so retries dedupe.
        for candidate in [Some(reference.as_str()), explicit_session_id] {
            let Some(candidate) = candidate else {
                continue;
            };
            if let Some(row) = self.db.get_session(candidate)? {
                let session = GenericSession {
                    tape_id: row.id,
                    native_id: row.native_id.unwrap_or_else(|| reference.clone()),
                    project_path: row.project_path,
                    harness: row.harness,
                };
                self.sessions.insert(cache_key, session.clone());
                return Ok(session);
            }
        }
        if let Some(row) = self.db.find_session_by_native_id(&harness, &reference)? {
            let session = GenericSession {
                tape_id: row.id,
                native_id: row.native_id.unwrap_or_else(|| reference.clone()),
                project_path: row.project_path,
                harness: row.harness,
            };
            self.sessions.insert(cache_key, session.clone());
            return Ok(session);
        }

        let project_path = first_str(record, &["project_path", "cwd", "workspace"])
            .unwrap_or_default()
            .to_string();
        // Repo detection walks the filesystem, so it runs once per session.
        let (detected_slug, detected_branch) = if project_path.is_empty() {
            (None, None)
        } else {
            detect_repo_info(Path::new(&project_path))
        };
        let repo_slug = first_str(record, &["repo_slug"])
            .map(normalize_repo_slug)
            .filter(|slug| !slug.is_empty())
            .or(detected_slug);
        let git_branch = first_str(record, &["git_branch", "branch"])
            .map(str::to_string)
            .or(detected_branch);
        let started_at = first_timestamp(&[record]).unwrap_or_else(now_ms);
        let parent_session_id = first_str(record, &["parent_session_id"]).map(str::to_string);
        let root_session_id = first_str(record, &["root_session_id"])
            .map(str::to_string)
            .or(match parent_session_id.as_deref() {
                Some(parent) => Some(root_for_parent(self.db, parent)?),
                None => None,
            });

        let tape_id = explicit_session_id
            .map(str::to_string)
            .unwrap_or_else(|| deterministic_session_id(&harness, &reference));
        let row = SessionRow {
            id: tape_id.clone(),
            parent_session_id,
            root_session_id,
            parent_tool_call_id: first_str(record, &["parent_tool_call_id"]).map(str::to_string),
            agent_name: first_str(record, &["agent_name"]).map(str::to_string),
            harness: harness.clone(),
            native_id: Some(reference.clone()),
            repo_slug,
            project_path: project_path.clone(),
            git_branch,
            author_id: self.ctx.author_id.clone(),
            machine_id: self.ctx.machine_id.clone(),
            started_at,
            meta: session_meta(record),
            first_user_preview: None,
        };
        let added = self.db.insert_session(&row)?;
        if added {
            stats.sessions_added += 1;
        }
        let session = GenericSession {
            tape_id,
            native_id: reference,
            project_path,
            harness,
        };
        self.sessions.insert(cache_key, session.clone());
        Ok(session)
    }

    /// Ingest one exported transcript line: `{"messages": [...]}`.
    fn ingest_message_list(
        &mut self,
        wrapper: &Value,
        offset: i64,
        stats: &mut IngestStats,
    ) -> Result<()> {
        let Some(messages) = wrapper.get("messages").and_then(Value::as_array) else {
            return Ok(());
        };
        for (index, message) in messages.iter().enumerate() {
            if !message.is_object() {
                continue;
            }
            let merged = inherit(wrapper, message);
            self.ingest_message_value(&merged, format!("offset-{offset}-{index}"), stats)?;
        }
        Ok(())
    }

    fn ingest_message(
        &mut self,
        record: &Value,
        offset: i64,
        stats: &mut IngestStats,
    ) -> Result<()> {
        self.ingest_message_value(record, format!("offset-{offset}"), stats)
    }

    fn ingest_message_value(
        &mut self,
        record: &Value,
        fallback_entry: String,
        stats: &mut IngestStats,
    ) -> Result<()> {
        let session = self.resolve_session(record, stats)?;
        // `{"message": {...}}` envelopes (Pi / Claude Code / OpenAI exports).
        let message = match record.get("message") {
            Some(Value::Object(_)) => record.get("message").expect("checked above"),
            _ => record,
        };

        let mut role = first_str(message, ROLE_KEYS)
            .or_else(|| first_str(record, ROLE_KEYS))
            .map(normalize_role)
            .or_else(|| {
                // Flat lines may encode the role as `type: user|assistant|...`.
                record
                    .get("type")
                    .and_then(Value::as_str)
                    .map(normalize_role)
                    .filter(|role| is_chat_role(role))
            })
            .unwrap_or_default();

        let content = message_content(message)
            .or_else(|| message_content(record))
            .unwrap_or(Value::Null);
        let timestamp = first_timestamp(&[message, record]).unwrap_or_else(now_ms);
        let entry = first_str(message, &["id", "uuid"])
            .or_else(|| first_str(record, &["id", "uuid"]))
            .map(str::to_string)
            .unwrap_or(fallback_entry);

        // A `tool` / `function` turn *is* a tool result, never a message.
        if role == "tool" || role == "function" {
            let reference = first_str(
                message,
                &["tool_call_id", "tool_use_id", "call_id", "toolCallId"],
            )
            .or_else(|| {
                first_str(
                    record,
                    &["tool_call_id", "tool_use_id", "call_id", "toolCallId"],
                )
            });
            self.apply_tool_result_reference(
                &session, reference, &content, message, timestamp, stats,
            )?;
            return Ok(());
        }

        // Anthropic-style `tool_result` blocks ride along on a user turn.
        let result_blocks: Vec<&Value> = content
            .as_array()
            .map(|blocks| {
                blocks
                    .iter()
                    .filter(|block| is_tool_result_block(block))
                    .collect()
            })
            .unwrap_or_default();
        for block in &result_blocks {
            let reference = first_str(block, &["tool_use_id", "tool_call_id", "id", "call_id"]);
            let block_content = block.get("content").unwrap_or(&Value::Null);
            self.apply_tool_result_reference(
                &session,
                reference,
                block_content,
                block,
                first_timestamp(&[block, message, record]).unwrap_or(timestamp),
                stats,
            )?;
        }

        let text = content_text(&content).trim().to_string();
        let mut calls: Vec<Value> = content
            .as_array()
            .map(|blocks| {
                blocks
                    .iter()
                    .filter(|block| is_tool_use_block(block))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        if let Some(extra) = message.get("tool_calls").and_then(Value::as_array) {
            calls.extend(extra.iter().cloned());
        } else if let Some(extra) = record.get("tool_calls").and_then(Value::as_array) {
            calls.extend(extra.iter().cloned());
        }
        if text.is_empty() && calls.is_empty() {
            return Ok(());
        }
        if role.is_empty() {
            // A role-less content array carrying tool blocks is assistant output.
            if calls.is_empty() {
                return Ok(());
            }
            role = "assistant".to_string();
        }

        let parent_id = first_str(message, &["parent_id", "parentId"])
            .or_else(|| first_str(record, &["parent_id", "parentId"]))
            .map(|parent| match self.db.get_message(parent) {
                Ok(Some(_)) => parent.to_string(),
                _ => message_id(&session.harness, &session.native_id, parent),
            });
        let id = message_id(&session.harness, &session.native_id, &entry);
        let inserted = self.db.insert_message(&MessageRow {
            id: id.clone(),
            session_id: session.tape_id.clone(),
            parent_id,
            role,
            content: text,
            author_id: self.ctx.author_id.clone(),
            machine_id: self.ctx.machine_id.clone(),
            timestamp,
            meta: message_meta(message).or_else(|| message_meta(record)),
        })?;
        if inserted {
            stats.messages_added += 1;
        }
        self.last_message
            .insert(session.tape_id.clone(), id.clone());

        for (index, call) in calls.iter().enumerate() {
            let embedded = EmbeddedCall {
                session: &session,
                call,
                anchor_message: &id,
                entry: &entry,
                index,
                timestamp,
            };
            self.insert_embedded_tool_call(embedded, stats)?;
        }
        Ok(())
    }

    /// Insert one tool call mined out of a content block or `tool_calls` array.
    fn insert_embedded_tool_call(
        &mut self,
        embedded: EmbeddedCall<'_>,
        stats: &mut IngestStats,
    ) -> Result<()> {
        let EmbeddedCall {
            session,
            call,
            anchor_message,
            entry,
            index,
            timestamp,
        } = embedded;
        let function = call.get("function");
        let name = first_str(call, &["name", "tool", "tool_name"])
            .or_else(|| function.and_then(|function| first_str(function, &["name"])))
            .unwrap_or("tool")
            .to_string();
        let args = args_from_value(
            call.get("input")
                .or_else(|| call.get("arguments"))
                .or_else(|| call.get("args"))
                .or_else(|| function.and_then(|function| function.get("arguments"))),
        );
        let reference = first_str(
            call,
            &["id", "tool_use_id", "tool_call_id", "call_id", "toolCallId"],
        )
        .map(str::to_string)
        .unwrap_or_else(|| format!("{entry}:tool:{index}"));
        let tool_call = ToolCallRow {
            id: tool_call_id(&session.harness, &session.native_id, &reference),
            session_id: session.tape_id.clone(),
            message_id: anchor_message.to_string(),
            name,
            args,
            output: call
                .get("output")
                .and_then(Value::as_str)
                .map(str::to_string),
            is_error: call
                .get("is_error")
                .or_else(|| call.get("isError"))
                .and_then(Value::as_bool)
                .unwrap_or(false),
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

    /// Attach an inline tool result to its call, when the call id is known.
    fn apply_tool_result_reference(
        &mut self,
        session: &GenericSession,
        reference: Option<&str>,
        content: &Value,
        record: &Value,
        timestamp: i64,
        stats: &mut IngestStats,
    ) -> Result<()> {
        let Some(reference) = reference else {
            return Ok(());
        };
        let id = match self.db.get_tool_call(reference)? {
            Some(_) => reference.to_string(),
            None => tool_call_id(&session.harness, &session.native_id, reference),
        };
        let output = match record.get("output") {
            Some(Value::String(text)) => text.clone(),
            _ => content_text(content),
        };
        let is_error = record
            .get("is_error")
            .or_else(|| record.get("isError"))
            .and_then(Value::as_bool)
            .or_else(|| record.get("error").map(|error| !error.is_null()))
            .unwrap_or(false);
        self.db.update_tool_call_result(&id, &output, is_error)?;
        if is_error {
            stats.edges_added +=
                emit_tool_result_edges(self.db, self.ctx, &session.tape_id, &id, timestamp)?;
        }
        Ok(())
    }

    fn ingest_tool_call(
        &mut self,
        record: &Value,
        offset: i64,
        stats: &mut IngestStats,
    ) -> Result<()> {
        let session = self.resolve_session(record, stats)?;
        let call = first_str(
            record,
            &["call_id", "tool_call_id", "tool_use_id", "id", "toolCallId"],
        )
        .map(str::to_string)
        .unwrap_or_else(|| format!("offset-{offset}"));
        let id = match self.db.get_tool_call(&call)? {
            Some(_) => call.clone(),
            None => tool_call_id(&session.harness, &session.native_id, &call),
        };
        let timestamp = first_timestamp(&[record]).unwrap_or_else(now_ms);
        let message_id = match first_str(record, &["message_id"]) {
            Some(id) => id.to_string(),
            None => match self.last_message.get(&session.tape_id) {
                Some(last) => last.clone(),
                None => {
                    let key = format!("{}:{}:anchor", session.harness, session.native_id);
                    let (id, inserted) = ensure_anchor_message(
                        self.db,
                        self.ctx,
                        &session.tape_id,
                        &key,
                        timestamp,
                    )?;
                    if inserted {
                        stats.messages_added += 1;
                    }
                    id
                }
            },
        };
        let args = args_from_value(
            record
                .get("args")
                .or_else(|| record.get("input"))
                .or_else(|| record.get("arguments")),
        );
        let tool_call = ToolCallRow {
            id,
            session_id: session.tape_id.clone(),
            message_id,
            name: first_str(record, &["name", "tool", "tool_name"])
                .unwrap_or("tool")
                .to_string(),
            args,
            output: record
                .get("output")
                .and_then(Value::as_str)
                .map(str::to_string),
            is_error: record
                .get("is_error")
                .or_else(|| record.get("isError"))
                .and_then(Value::as_bool)
                .unwrap_or(false),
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

    fn ingest_tool_result(
        &mut self,
        record: &Value,
        offset: i64,
        stats: &mut IngestStats,
    ) -> Result<()> {
        let session = self.resolve_session(record, stats)?;
        let reference = first_str(
            record,
            &["tool_call_id", "tool_use_id", "call_id", "id", "toolCallId"],
        )
        .map(str::to_string)
        .unwrap_or_else(|| format!("offset-{offset}"));
        let content = record
            .get("output")
            .or_else(|| record.get("content"))
            .or_else(|| record.get("text"))
            .cloned()
            .unwrap_or(Value::Null);
        let timestamp = first_timestamp(&[record]).unwrap_or_else(now_ms);
        self.apply_tool_result_reference(
            &session,
            Some(&reference),
            &content,
            record,
            timestamp,
            stats,
        )
    }

    fn ingest_note(&mut self, record: &Value) -> Result<()> {
        let content = record.get("content").map(content_text).unwrap_or_default();
        if content.trim().is_empty() {
            return Ok(());
        }
        let created_at = value_timestamp_ms(record.get("created_at"))
            .or_else(|| value_timestamp_ms(record.get("timestamp")))
            .unwrap_or_else(now_ms);
        let id = match record.get("id").and_then(Value::as_str) {
            Some(id) if !id.is_empty() => id.to_string(),
            _ => deterministic_id("note", &format!("{created_at}:{content}")),
        };
        self.db.insert_note(&NoteRow {
            id,
            content,
            scope: record
                .get("scope")
                .and_then(Value::as_str)
                .unwrap_or("personal")
                .to_string(),
            repo_slug: record
                .get("repo_slug")
                .and_then(Value::as_str)
                .map(normalize_repo_slug)
                .filter(|slug| !slug.is_empty()),
            source_msg_id: record
                .get("source_msg_id")
                .and_then(Value::as_str)
                .map(str::to_string),
            supersedes_id: record
                .get("supersedes_id")
                .and_then(Value::as_str)
                .map(str::to_string),
            is_tombstone: record
                .get("is_tombstone")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            author_id: self.ctx.author_id.clone(),
            machine_id: self.ctx.machine_id.clone(),
            created_at,
            expires_at: record.get("expires_at").and_then(Value::as_i64),
        })?;
        Ok(())
    }

    fn ingest_edge(&mut self, record: &Value) -> Result<()> {
        let Some(src_id) = record.get("src_id").and_then(Value::as_str) else {
            return Ok(());
        };
        let Some(rel) = record.get("rel").and_then(Value::as_str) else {
            return Ok(());
        };
        let Some(dst_id) = record.get("dst_id").and_then(Value::as_str) else {
            return Ok(());
        };
        let created_at = value_timestamp_ms(record.get("created_at"))
            .or_else(|| value_timestamp_ms(record.get("timestamp")))
            .unwrap_or_else(now_ms);
        let id = record
            .get("id")
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| deterministic_id("edge", &format!("{src_id}:{rel}:{dst_id}")));
        self.db.insert_edge(&EdgeRow {
            id,
            src_id: src_id.to_string(),
            rel: rel.to_string(),
            dst_id: dst_id.to_string(),
            scope: record
                .get("scope")
                .and_then(Value::as_str)
                .unwrap_or("personal")
                .to_string(),
            author_id: self.ctx.author_id.clone(),
            machine_id: self.ctx.machine_id.clone(),
            created_at,
        })?;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Shape helpers
// ---------------------------------------------------------------------------

/// First non-empty string among `keys`.
fn first_str<'a>(value: &'a Value, keys: &[&str]) -> Option<&'a str> {
    keys.iter()
        .find_map(|key| value.get(*key).and_then(Value::as_str))
        .map(str::trim)
        .filter(|text| !text.is_empty())
}

/// First timestamp found across the given keys and objects.
fn first_timestamp(values: &[&Value]) -> Option<i64> {
    values.iter().find_map(|value| {
        TIMESTAMP_KEYS
            .iter()
            .find_map(|key| value_timestamp_ms(value.get(*key)))
    })
}

/// The message body, accepting `content` / `text` / `body` and a string
/// `message` field.
fn message_content(message: &Value) -> Option<Value> {
    for key in CONTENT_KEYS {
        match message.get(*key) {
            Some(Value::Null) | None => continue,
            Some(value) => return Some(value.clone()),
        }
    }
    match message.get("message") {
        Some(Value::String(text)) => Some(Value::String(text.clone())),
        Some(Value::Array(items)) => Some(Value::Array(items.clone())),
        _ => None,
    }
}

/// A single line holding a whole exported transcript.
fn is_message_list(record: &Value) -> bool {
    record.get("messages").and_then(Value::as_array).is_some()
        && first_str(record, ROLE_KEYS).is_none()
        && message_content(record).is_none()
}

fn is_message_like(record: &Value) -> bool {
    if first_str(record, ROLE_KEYS).is_some() || message_content(record).is_some() {
        return true;
    }
    match record.get("message") {
        Some(inner @ Value::Object(_)) => {
            first_str(inner, ROLE_KEYS).is_some() || message_content(inner).is_some()
        }
        _ => false,
    }
}

/// Copy wrapper-level session / location fields onto one exported message.
fn inherit(wrapper: &Value, message: &Value) -> Value {
    let Some(mut object) = message.as_object().cloned() else {
        return message.clone();
    };
    for key in [
        "session_id",
        "sessionId",
        "conversation_id",
        "conversationId",
        "thread_id",
        "threadId",
        "session",
        "harness",
        "project_path",
        "cwd",
        "repo_slug",
        "git_branch",
        "agent_name",
        "parent_session_id",
        "model",
    ] {
        if object.contains_key(key) {
            continue;
        }
        if let Some(value) = wrapper.get(key) {
            object.insert(key.to_string(), value.clone());
        }
    }
    Value::Object(object)
}

fn block_kind(block: &Value) -> Option<String> {
    block
        .get("type")
        .and_then(Value::as_str)
        .map(|kind| kind.trim().to_ascii_lowercase())
}

fn is_tool_use_block(block: &Value) -> bool {
    block_kind(block)
        .map(|kind| TOOL_USE_KINDS.contains(&kind.as_str()))
        .unwrap_or(false)
}

fn is_tool_result_block(block: &Value) -> bool {
    match block_kind(block) {
        Some(kind) => TOOL_RESULT_KINDS.contains(&kind.as_str()),
        // A block naming a tool call id and nothing else is a result too.
        None => first_str(block, &["tool_use_id", "tool_result_id"]).is_some(),
    }
}

fn is_chat_role(role: &str) -> bool {
    matches!(
        role,
        "user" | "assistant" | "system" | "tool" | "function" | "developer"
    )
}

fn normalize_role(role: &str) -> String {
    match role.trim().to_ascii_lowercase().as_str() {
        "human" => "user".to_string(),
        "ai" => "assistant".to_string(),
        other => other.to_string(),
    }
}

fn session_meta(record: &Value) -> Option<Value> {
    let mut meta = Map::new();
    if let Some(model) = record.get("model").and_then(Value::as_str) {
        meta.insert("model".to_string(), json!(model));
    }
    if let Some(source) = record.get("source").and_then(Value::as_str) {
        meta.insert("source".to_string(), json!(source));
    }
    if meta.is_empty() {
        None
    } else {
        Some(Value::Object(meta))
    }
}

fn message_meta(record: &Value) -> Option<Value> {
    let mut meta = Map::new();
    if let Some(model) = record.get("model").and_then(Value::as_str) {
        meta.insert("model".to_string(), json!(model));
    }
    if let Some(provider) = record.get("provider").and_then(Value::as_str) {
        meta.insert("provider".to_string(), json!(provider));
    }
    super::merge_usage_meta(&mut meta, record);
    if meta.is_empty() {
        None
    } else {
        Some(Value::Object(meta))
    }
}

/// Generic stdin input always uses the same dispatch shape, so this adapter is
/// only reachable through [`super::ingest_stdin`]; it has no on-disk discovery.
pub fn discover_files(_config: &Config) -> Vec<std::path::PathBuf> {
    Vec::new()
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use serde_json::json;

    use super::*;
    use crate::db::{deterministic_session_id, SearchFilter};

    fn ctx() -> IngestContext {
        IngestContext {
            author_id: "tester".to_string(),
            machine_id: "test-machine".to_string(),
        }
    }

    fn ingest(db: &Db, lines: &[Value]) -> IngestStats {
        let mut text = String::new();
        for line in lines {
            text.push_str(&line.to_string());
            text.push('\n');
        }
        ingest_reader(db, Cursor::new(text.into_bytes()), &ctx()).unwrap()
    }

    #[test]
    fn flat_and_typed_records_share_one_session_and_emit_edges() {
        let db = Db::open_in_memory().unwrap();
        let lines = [
            json!({
                "session_id": "g1",
                "role": "user",
                "content": "generic hello",
                "timestamp": 1_700_000_000_000i64,
                "project_path": "/work/project"
            }),
            json!({
                "session_id": "g1",
                "role": "assistant",
                "content": "hi there",
                "timestamp": 1_700_000_001_000i64
            }),
            json!({
                "type": "tool_call",
                "session_id": "g1",
                "id": "call-1",
                "name": "read",
                "args": {"path": "/work/project/src/main.rs"},
                "timestamp": 1_700_000_002_000i64
            }),
            json!({
                "type": "tool_result",
                "session_id": "g1",
                "tool_call_id": "call-1",
                "output": "fn main() {}",
                "is_error": false,
                "timestamp": 1_700_000_003_000i64
            }),
            json!({
                "type": "tool_call",
                "session_id": "g1",
                "id": "call-2",
                "name": "bash",
                "args": {"command": "false"},
                "timestamp": 1_700_000_004_000i64
            }),
            json!({
                "type": "tool_result",
                "session_id": "g1",
                "tool_call_id": "call-2",
                "output": "bad",
                "is_error": true,
                "timestamp": 1_700_000_005_000i64
            }),
        ];

        let stats = ingest(&db, &lines);
        assert_eq!(stats.sessions_added, 1);
        assert_eq!(stats.messages_added, 2);
        assert_eq!(stats.tool_calls_added, 2);
        assert_eq!(stats.edges_added, 2);

        let session_id = deterministic_session_id("generic", "g1");
        let session = db.get_session(&session_id).unwrap().unwrap();
        assert_eq!(session.project_path, "/work/project");
        assert_eq!(session.harness, "generic");

        let messages = db.messages_for_session(&session_id).unwrap();
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].content, "generic hello");
        assert_eq!(messages[1].content, "hi there");
        assert_eq!(messages[1].parent_id, None);

        let read = db
            .get_tool_call(&tool_call_id("generic", "g1", "call-1"))
            .unwrap()
            .unwrap();
        assert_eq!(read.output.as_deref(), Some("fn main() {}"));
        assert_eq!(read.message_id, messages[1].id);
        let bash = db
            .get_tool_call(&tool_call_id("generic", "g1", "call-2"))
            .unwrap()
            .unwrap();
        assert!(bash.is_error);

        let edges = db.get_edges_for_src(&session_id).unwrap();
        assert!(edges
            .iter()
            .any(|edge| edge.rel == "touched_file" && edge.dst_id == "src/main.rs"));
        assert!(edges
            .iter()
            .any(|edge| edge.rel == "failed_cmd" && edge.dst_id == "false"));

        assert_eq!(
            db.search(&SearchFilter {
                query: "generic hello".to_string(),
                ..Default::default()
            })
            .unwrap()
            .len(),
            1
        );
    }

    #[test]
    fn typed_session_note_and_edge_records_are_supported() {
        let db = Db::open_in_memory().unwrap();
        let lines = [
            json!({
                "type": "session",
                "id": "tape-sess-1",
                "session_id": "native-1",
                "harness": "generic",
                "project_path": "/work/project",
                "repo_slug": "git@github.com:acme/tape.git",
                "timestamp": 1_700_000_000_000i64
            }),
            json!({
                "type": "note",
                "id": "note-1",
                "content": "remember the milk",
                "scope": "personal",
                "repo_slug": "github.com/acme/tape"
            }),
            json!({
                "type": "edge",
                "src_id": "tape-sess-1",
                "rel": "mentions",
                "dst_id": "topic"
            }),
        ];

        let stats = ingest(&db, &lines);
        assert_eq!(stats.sessions_added, 1);

        let session = db.get_session("tape-sess-1").unwrap().unwrap();
        assert_eq!(session.native_id.as_deref(), Some("native-1"));
        assert_eq!(session.repo_slug.as_deref(), Some("github.com/acme/tape"));
        let note = db.get_note("note-1").unwrap().unwrap();
        assert_eq!(note.content, "remember the milk");
        let edges = db.get_edges_for_src("tape-sess-1").unwrap();
        assert!(edges
            .iter()
            .any(|edge| edge.rel == "mentions" && edge.dst_id == "topic"));
    }

    #[test]
    fn nested_message_object_and_flat_role_types_are_accepted() {
        let db = Db::open_in_memory().unwrap();
        let lines = [
            json!({
                "type": "message",
                "session_id": "g2",
                "message": {
                    "role": "user",
                    "content": [{"type": "text", "text": "nested hello"}],
                    "timestamp": 1_700_000_000_000i64
                }
            }),
            json!({
                "type": "assistant",
                "session_id": "g2",
                "content": "flat role type",
                "timestamp": 1_700_000_001_000i64
            }),
        ];

        let stats = ingest(&db, &lines);
        assert_eq!(stats.sessions_added, 1);
        assert_eq!(stats.messages_added, 2);
        let messages = db
            .messages_for_session(&deterministic_session_id("generic", "g2"))
            .unwrap();
        assert_eq!(messages[0].content, "nested hello");
        assert_eq!(messages[1].content, "flat role type");
    }

    #[test]
    fn custom_harness_name_is_stamped_on_every_row() {
        let db = Db::open_in_memory().unwrap();
        let stream = [
            json!({
                "session_id": "cur-1",
                "role": "user",
                "content": "cursor hello",
                "timestamp": 1_700_000_000_000i64
            }),
            json!({
                "type": "tool_call",
                "session_id": "cur-1",
                "id": "call-1",
                "name": "read",
                "args": {"path": "/work/project/src/lib.rs"},
                "timestamp": 1_700_000_001_000i64
            }),
        ];
        let text = stream
            .iter()
            .map(|line| format!("{line}\n"))
            .collect::<String>();
        let stats = ingest_reader_with_harness(
            &db,
            "Cursor",
            Cursor::new(text.clone().into_bytes()),
            &ctx(),
        )
        .unwrap();
        assert_eq!(stats.sessions_added, 1);
        assert_eq!(stats.messages_added, 1);
        assert_eq!(stats.tool_calls_added, 1);

        let session_id = deterministic_session_id("cursor", "cur-1");
        let session = db.get_session(&session_id).unwrap().unwrap();
        assert_eq!(session.harness, "cursor");
        let call = db
            .get_tool_call(&tool_call_id("cursor", "cur-1", "call-1"))
            .unwrap()
            .unwrap();
        assert_eq!(call.session_id, session_id);

        // A retry of the same stream is a no-op.
        let again =
            ingest_reader_with_harness(&db, "cursor", Cursor::new(text.into_bytes()), &ctx())
                .unwrap();
        assert_eq!(again.sessions_added, 0);
        assert_eq!(again.messages_added, 0);
        assert_eq!(again.tool_calls_added, 0);
        assert_eq!(again.edges_added, 0);
    }

    #[test]
    fn openai_tool_calls_and_tool_role_results_are_understood() {
        let db = Db::open_in_memory().unwrap();
        let lines = [
            json!({
                "session_id": "oai-1",
                "project_path": "/work/project",
                "role": "assistant",
                "content": "reading the file",
                "tool_calls": [{
                    "id": "call_a",
                    "type": "function",
                    "function": {
                        "name": "read_file",
                        "arguments": "{\"path\":\"/work/project/src/a.rs\"}"
                    }
                }],
                "timestamp": 1_700_000_000_000i64
            }),
            json!({
                "session_id": "oai-1",
                "role": "tool",
                "tool_call_id": "call_a",
                "content": "fn a() {}",
                "timestamp": 1_700_000_001_000i64
            }),
        ];

        let stats = ingest(&db, &lines);
        assert_eq!(stats.sessions_added, 1);
        assert_eq!(stats.messages_added, 1, "tool turns are not messages");
        assert_eq!(stats.tool_calls_added, 1);

        let session_id = deterministic_session_id("generic", "oai-1");
        let call = db
            .get_tool_call(&tool_call_id("generic", "oai-1", "call_a"))
            .unwrap()
            .unwrap();
        assert_eq!(call.name, "read_file");
        assert_eq!(call.args["path"], json!("/work/project/src/a.rs"));
        assert_eq!(call.output.as_deref(), Some("fn a() {}"));
        assert!(!call.is_error);

        let edges = db.get_edges_for_src(&session_id).unwrap();
        assert!(edges
            .iter()
            .any(|edge| edge.rel == "touched_file" && edge.dst_id == "src/a.rs"));
    }

    #[test]
    fn anthropic_content_blocks_create_and_update_tool_calls() {
        let db = Db::open_in_memory().unwrap();
        let lines = [
            json!({
                "session_id": "ant-1",
                "project_path": "/work/project",
                "role": "assistant",
                "content": [
                    {"type": "thinking", "thinking": "hidden"},
                    {"type": "text", "text": "building it"},
                    {
                        "type": "tool_use",
                        "id": "tu_1",
                        "name": "bash",
                        "input": {"command": "cargo build"}
                    }
                ],
                "timestamp": 1_700_000_000_000i64
            }),
            json!({
                "session_id": "ant-1",
                "role": "user",
                "content": [{
                    "type": "tool_result",
                    "tool_use_id": "tu_1",
                    "is_error": true,
                    "content": [{"type": "text", "text": "error: boom"}]
                }],
                "timestamp": 1_700_000_001_000i64
            }),
        ];

        let stats = ingest(&db, &lines);
        assert_eq!(stats.sessions_added, 1);
        assert_eq!(
            stats.messages_added, 1,
            "a bare tool result is not a message"
        );
        assert_eq!(stats.tool_calls_added, 1);

        let session_id = deterministic_session_id("generic", "ant-1");
        let messages = db.messages_for_session(&session_id).unwrap();
        assert_eq!(messages[0].content, "building it");

        let call = db
            .get_tool_call(&tool_call_id("generic", "ant-1", "tu_1"))
            .unwrap()
            .unwrap();
        assert_eq!(call.name, "bash");
        assert_eq!(call.args["command"], json!("cargo build"));
        assert_eq!(call.output.as_deref(), Some("error: boom"));
        assert!(call.is_error);
        assert_eq!(call.message_id, messages[0].id);

        let edges = db.get_edges_for_src(&session_id).unwrap();
        assert!(edges
            .iter()
            .any(|edge| edge.rel == "failed_cmd" && edge.dst_id == "cargo build"));
    }

    #[test]
    fn messages_array_export_ingests_the_whole_transcript() {
        let db = Db::open_in_memory().unwrap();
        let lines = [json!({
            "session_id": "export-1",
            "harness": "some-agent",
            "project_path": "/work/project",
            "messages": [
                {"role": "user", "content": "first turn"},
                {"role": "assistant", "content": "second turn"},
                {"role": "assistant", "content": [{"type": "text", "text": "third turn"}]}
            ]
        })];

        let stats = ingest(&db, &lines);
        assert_eq!(stats.sessions_added, 1);
        assert_eq!(stats.messages_added, 3);

        let session_id = deterministic_session_id("some-agent", "export-1");
        let messages = db.messages_for_session(&session_id).unwrap();
        let contents: Vec<&str> = messages.iter().map(|row| row.content.as_str()).collect();
        assert_eq!(contents, vec!["first turn", "second turn", "third turn"]);

        // Re-ingesting the export is idempotent.
        let again = ingest(&db, &lines);
        assert_eq!(again.messages_added, 0);
    }

    #[test]
    fn seconds_milliseconds_and_iso_timestamps_are_normalized() {
        let db = Db::open_in_memory().unwrap();
        let lines = [
            json!({"thread_id": "ts-1", "sender": "human", "body": "a", "ts": 1_700_000_000i64}),
            json!({"thread_id": "ts-1", "role": "assistant", "text": "b", "timestamp": 1_700_000_001_000i64}),
            json!({
                "thread_id": "ts-1",
                "author_role": "user",
                "message": "c",
                "created_at": "2026-01-01T00:00:02.000Z"
            }),
        ];

        let stats = ingest(&db, &lines);
        assert_eq!(stats.sessions_added, 1);
        assert_eq!(stats.messages_added, 3);
        let session = db
            .get_session(&deterministic_session_id("generic", "ts-1"))
            .unwrap()
            .unwrap();
        let messages = db.messages_for_session(&session.id).unwrap();
        assert_eq!(messages[0].timestamp, 1_700_000_000_000);
        assert_eq!(messages[1].timestamp, 1_700_000_001_000);
        assert_eq!(messages[2].timestamp, 1_767_225_602_000);
        assert_eq!(messages[0].role, "user");
        assert_eq!(messages[1].content, "b");
        assert_eq!(messages[2].content, "c");
    }
}
