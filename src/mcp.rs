//! Built-in stdio MCP server (`tape mcp`).
//!
//! Newline-delimited JSON-RPC 2.0 over stdin/stdout, using only `serde_json`
//! plus synchronous `BufRead` / `Write`: no async runtime, no extra crates.
//!
//! `stdout` carries protocol frames and nothing else; ingest warnings and other
//! diagnostics go to stderr. Every response is followed by a flush so clients
//! that read line-by-line never wait on a buffer.
//!
//! The server exposes:
//!   * 14 tools mirroring the CLI: `tape_context`, `tape_search`, `tape_get`,
//!     `tape_history`, `tape_diagnose`, `tape_list`, `tape_pin`,
//!     `tape_supersede`, `tape_unpin`, `tape_promote`, `tape_notes`,
//!     `tape_sql`, `tape_sync`, `tape_link`.
//!   * 4 prompts: `tape_recall`, `tape_pin_rule`, `tape_session_recap`,
//!     `tape_review_rules`.
//!   * 4 read-only resources: `tape://guide`, `tape://rules`,
//!     `tape://sessions`, `tape://stats`.
//!
//! Error policy (MCP spec):
//!   * framing / method / prompt / unknown-resource problems -> JSON-RPC
//!     errors (`-32700`, `-32600`, `-32601`, `-32602`, `-32002`, `-32603`),
//!   * tool argument and execution failures -> a **successful** JSON-RPC
//!     response whose result carries `"isError": true`, so the model can read
//!     the message and retry instead of the client treating it as transport
//!     failure.
//!
//! Read tools run the local incremental ingest first (the same
//! `adapters::sync_local_all` the CLI runs) unless the server was started with
//! `tape --no-sync mcp` or the call passes `"no_sync": true`.
//!
//! Resource reads (`resources/read`) intentionally skip auto-sync and open the
//! database strictly read-only (`Db::open_read_only`), so reading a resource is
//! always fast, deterministic, and never writes to disk or creates a missing DB.

use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead, Write};
use std::path::PathBuf;

use anyhow::{bail, Context, Result};
use serde_json::{json, Map, Value};

use crate::adapters;
use crate::commands::{
    carry_forward_edges, default_repo_slug, insert_rule_edges, new_note, open_db, render_get,
    resolve_note, resolve_session_id, resolve_source_msg, sync_plan,
};
use crate::config::Config;
use crate::context::{self, ContextOptions};
use crate::db::{
    deterministic_id, Db, DiagnoseFilter, EdgeRow, FileHistoryFilter, ListSessionsFilter, NoteRow,
    SearchFilter,
};
use crate::format::{self, REL_LINKED_COMMIT};
use crate::sync::{self, SyncOptions};

/// Protocol revision spoken when the client does not ask for one.
pub const DEFAULT_PROTOCOL_VERSION: &str = "2024-11-05";

/// One-line instructions attached to `initialize`.
const INSTRUCTIONS: &str = "Local-first memory for coding agents. Call tape_context at \
session start or before editing files, tape_search to recall past sessions, and tape_pin to \
save durable rules. Use prompts (tape_recall, tape_pin_rule, tape_session_recap, \
tape_review_rules) and read-only resources (tape://guide, tape://rules, tape://sessions, \
tape://stats) as needed.";

// ---------------------------------------------------------------------------
// Transport
// ---------------------------------------------------------------------------

/// Serve MCP on the process stdio handles.
///
/// If any `iroh://` remote is configured and no standalone `tape daemon` is
/// already running, this also starts a background Iroh sync daemon for the
/// lifetime of the MCP session so teammates stay connected while agents run.
pub fn serve(config: &Config, default_no_sync: bool) -> Result<()> {
    #[cfg(all(feature = "iroh", unix))]
    let _bg_daemon = maybe_spawn_iroh_daemon(config);

    let stdin = std::io::stdin();
    let stdout = std::io::stdout();
    serve_io(stdin.lock(), stdout.lock(), config, default_no_sync)
}

#[cfg(all(feature = "iroh", unix))]
struct BackgroundDaemonGuard {
    stop_tx: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

#[cfg(all(feature = "iroh", unix))]
impl Drop for BackgroundDaemonGuard {
    fn drop(&mut self) {
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}

#[cfg(all(feature = "iroh", unix))]
fn maybe_spawn_iroh_daemon(config: &Config) -> Option<BackgroundDaemonGuard> {
    let has_iroh = config.remotes.values().any(|r| {
        r.endpoint
            .as_deref()
            .map(|ep| ep.trim().starts_with("iroh://"))
            .unwrap_or(false)
    });
    if !has_iroh {
        return None;
    }

    let cfg = config.clone();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let thread = std::thread::Builder::new()
        .name("tape-iroh-daemon".to_string())
        .spawn(move || {
            let Ok(rt) = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
            else {
                return;
            };
            rt.block_on(async move {
                if sync::daemon::is_daemon_running(&cfg.db_path).await {
                    return;
                }
                let interval =
                    std::time::Duration::from_secs(sync::daemon::DEFAULT_SYNC_INTERVAL_SECS);
                match sync::daemon::start_daemon(cfg, interval).await {
                    Ok(daemon) => {
                        let _ = stop_rx.await;
                        let _ = daemon.shutdown().await;
                    }
                    Err(err) => {
                        eprintln!("tape mcp: background iroh daemon not started: {err:#}");
                    }
                }
            });
        })
        .ok()?;

    Some(BackgroundDaemonGuard {
        stop_tx: Some(stop_tx),
        thread: Some(thread),
    })
}

/// Serve MCP on an arbitrary reader / writer pair.
///
/// Reads one line at a time until EOF. Blank lines are ignored. Nothing except
/// complete JSON-RPC frames is written to `writer`.
pub fn serve_io<R: BufRead, W: Write>(
    mut reader: R,
    mut writer: W,
    config: &Config,
    default_no_sync: bool,
) -> Result<()> {
    let mut line = String::new();
    loop {
        line.clear();
        if reader.read_line(&mut line)? == 0 {
            return Ok(());
        }
        let raw = line.trim();
        if raw.is_empty() {
            continue;
        }
        let Some(response) = handle_line(raw, config, default_no_sync) else {
            continue;
        };
        let encoded = serde_json::to_string(&response)?;
        writeln!(writer, "{encoded}")?;
        writer.flush()?;
    }
}

/// Parse one line and produce the response, if the frame wants one.
fn handle_line(raw: &str, config: &Config, default_no_sync: bool) -> Option<Value> {
    let request: Value = match serde_json::from_str(raw) {
        Ok(value) => value,
        Err(err) => {
            return Some(error_response(
                Value::Null,
                -32700,
                &format!("parse error: {err}"),
            ))
        }
    };
    handle_request(&request, config, default_no_sync)
}

/// Dispatch one decoded JSON-RPC frame.
///
/// Returns `None` for notifications (no `id`), which must never be answered.
fn handle_request(request: &Value, config: &Config, default_no_sync: bool) -> Option<Value> {
    let Some(object) = request.as_object() else {
        return Some(error_response(
            Value::Null,
            -32600,
            "invalid request: expected a JSON object",
        ));
    };

    let id = object.get("id").cloned();
    let Some(method) = object.get("method").and_then(Value::as_str) else {
        return id
            .map(|id| error_response(id, -32600, "invalid request: 'method' must be a string"));
    };
    let params = object.get("params").cloned().unwrap_or(Value::Null);

    // Notifications (no id) are fire-and-forget: `notifications/initialized`
    // arrives this way and MUST NOT be answered.
    let id = id?;

    match method {
        "initialize" => Some(success(id, initialize_result(&params))),
        "ping" => Some(success(id, json!({}))),
        "tools/list" => Some(success(id, json!({ "tools": tool_definitions() }))),
        "tools/call" => Some(handle_tool_call(id, &params, config, default_no_sync)),
        "prompts/list" => Some(success(id, json!({ "prompts": prompt_definitions() }))),
        "prompts/get" => Some(handle_prompt_get(id, &params)),
        "resources/list" => Some(success(id, json!({ "resources": resource_definitions() }))),
        "resources/read" => Some(handle_resource_read(id, &params, config)),
        other => Some(error_response(
            id,
            -32601,
            &format!("method not found: {other}"),
        )),
    }
}

fn initialize_result(params: &Value) -> Value {
    let requested = params.get("protocolVersion").and_then(Value::as_str);
    json!({
        "protocolVersion": requested.unwrap_or(DEFAULT_PROTOCOL_VERSION),
        "capabilities": {
            "tools": {},
            "prompts": {},
            "resources": {},
        },
        "serverInfo": {
            "name": "tape",
            "version": env!("CARGO_PKG_VERSION"),
        },
        "instructions": INSTRUCTIONS,
    })
}

fn success(id: Value, result: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "result": result })
}

fn error_response(id: Value, code: i64, message: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": code, "message": message },
    })
}

// ---------------------------------------------------------------------------
// tools/call
// ---------------------------------------------------------------------------

fn handle_tool_call(id: Value, params: &Value, config: &Config, default_no_sync: bool) -> Value {
    let Some(object) = params.as_object() else {
        return error_response(
            id,
            -32602,
            "invalid params: tools/call needs an object with 'name'",
        );
    };
    let Some(name) = object.get("name").and_then(Value::as_str) else {
        return error_response(
            id,
            -32602,
            "invalid params: tools/call needs a string 'name'",
        );
    };
    let arguments = match object.get("arguments") {
        None | Some(Value::Null) => Value::Object(Map::new()),
        Some(value) if value.is_object() => value.clone(),
        Some(_) => {
            return error_response(
                id,
                -32602,
                "invalid params: 'arguments' must be a JSON object",
            )
        }
    };

    let result = match call_tool(name, &arguments, config, default_no_sync) {
        Ok(text) => json!({
            "content": [{ "type": "text", "text": text }],
            "isError": false,
        }),
        Err(err) => json!({
            "content": [{ "type": "text", "text": format!("{err:#}") }],
            "isError": true,
        }),
    };
    success(id, result)
}

/// Execute one tool. `Err` becomes `isError: true` on the wire.
fn call_tool(name: &str, args: &Value, config: &Config, default_no_sync: bool) -> Result<String> {
    let args = Args::new(args)?;
    match name {
        "tape_context" => tool_context(&args, config, default_no_sync),
        "tape_search" => tool_search(&args, config, default_no_sync),
        "tape_get" => tool_get(&args, config, default_no_sync),
        "tape_history" => tool_history(&args, config, default_no_sync),
        "tape_diagnose" => tool_diagnose(&args, config, default_no_sync),
        "tape_list" => tool_list(&args, config, default_no_sync),
        "tape_pin" => tool_pin(&args, config),
        "tape_supersede" => tool_supersede(&args, config),
        "tape_unpin" => tool_unpin(&args, config),
        "tape_promote" => tool_promote(&args, config),
        "tape_notes" => tool_notes(&args, config, default_no_sync),
        "tape_sql" => tool_sql(&args, config, default_no_sync),
        "tape_sync" => tool_sync(&args, config, default_no_sync),
        "tape_link" => tool_link(&args, config),
        other => bail!("unknown tool: {other}"),
    }
}

// ---------------------------------------------------------------------------
// Argument access
// ---------------------------------------------------------------------------

/// Typed reader over a tool's `arguments` object.
///
/// Every accessor validates the JSON type so a bad argument surfaces as a
/// readable `isError` message instead of a silent default.
struct Args<'a> {
    object: &'a Map<String, Value>,
}

impl<'a> Args<'a> {
    fn new(value: &'a Value) -> Result<Self> {
        match value.as_object() {
            Some(object) => Ok(Self { object }),
            None => bail!("arguments must be a JSON object"),
        }
    }

    /// Absent and explicit `null` are the same thing.
    fn value(&self, key: &str) -> Option<&Value> {
        match self.object.get(key) {
            None | Some(Value::Null) => None,
            Some(value) => Some(value),
        }
    }

    fn optional_str(&self, key: &str) -> Result<Option<String>> {
        match self.value(key) {
            None => Ok(None),
            Some(Value::String(text)) => {
                let trimmed = text.trim();
                if trimmed.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(trimmed.to_string()))
                }
            }
            Some(_) => bail!("argument '{key}' must be a string"),
        }
    }

    fn required_str(&self, key: &str) -> Result<String> {
        self.optional_str(key)?
            .with_context(|| format!("missing required argument '{key}'"))
    }

    fn bool_or(&self, key: &str, default: bool) -> Result<bool> {
        match self.value(key) {
            None => Ok(default),
            Some(Value::Bool(flag)) => Ok(*flag),
            Some(_) => bail!("argument '{key}' must be a boolean"),
        }
    }

    fn optional_usize(&self, key: &str) -> Result<Option<usize>> {
        match self.value(key) {
            None => Ok(None),
            Some(value) => match value.as_u64() {
                Some(number) => Ok(Some(number as usize)),
                None => bail!("argument '{key}' must be a non-negative integer"),
            },
        }
    }

    fn usize_or(&self, key: &str, default: usize) -> Result<usize> {
        Ok(self.optional_usize(key)?.unwrap_or(default))
    }

    /// A list of strings. A bare string is accepted as a one-element list so
    /// `{"files": "src/main.rs"}` works too.
    fn string_list(&self, key: &str) -> Result<Vec<String>> {
        let Some(value) = self.value(key) else {
            return Ok(Vec::new());
        };
        let items: Vec<&Value> = match value {
            Value::Array(items) => items.iter().collect(),
            Value::String(_) => vec![value],
            _ => bail!("argument '{key}' must be an array of strings"),
        };
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            match item.as_str() {
                Some(text) => {
                    let trimmed = text.trim();
                    if !trimmed.is_empty() && !out.iter().any(|seen| seen == trimmed) {
                        out.push(trimmed.to_string());
                    }
                }
                None => bail!("argument '{key}' must be an array of strings"),
            }
        }
        Ok(out)
    }
}

// ---------------------------------------------------------------------------
// Tools
// ---------------------------------------------------------------------------

fn tool_context(args: &Args<'_>, config: &Config, default_no_sync: bool) -> Result<String> {
    let no_sync = args.bool_or("no_sync", default_no_sync)?;
    let db = open_db(config, no_sync)?;
    let cwd = match args.optional_str("cwd")? {
        Some(cwd) => Some(PathBuf::from(cwd)),
        None => std::env::current_dir().ok(),
    };

    let report = context::resolve_context(
        &db,
        &ContextOptions {
            repo: args.optional_str("repo")?,
            session_id: args.optional_str("session_id")?,
            query: args.optional_str("query")?,
            limit: args.usize_or("limit", 20)?,
            include_tools: args.bool_or("include_tools", false)?,
            cwd,
            files: args.string_list("files")?,
            tools: args.string_list("tools")?,
            rules_only: false,
            scoped_only: false,
        },
    )?;

    if report.text.trim().is_empty() {
        return Ok("no rules or history matched".to_string());
    }
    Ok(report.text)
}

fn tool_search(args: &Args<'_>, config: &Config, default_no_sync: bool) -> Result<String> {
    let no_sync = args.bool_or("no_sync", default_no_sync)?;
    let db = open_db(config, no_sync)?;
    let roots_only = args.bool_or("roots_only", false)?;
    let no_dedupe = args.bool_or("no_dedupe", false)?;
    let hits = db.search(&SearchFilter {
        query: args.required_str("query")?,
        include_tools: args.bool_or("tools", false)?,
        repo: args.optional_str("repo")?,
        author: args.optional_str("author")?,
        limit: Some(args.usize_or("limit", 20)?),
        roots_only,
        dedupe_trees: !no_dedupe,
    })?;
    Ok(format::render_search_hits(&hits))
}

fn tool_get(args: &Args<'_>, config: &Config, default_no_sync: bool) -> Result<String> {
    let no_sync = args.bool_or("no_sync", default_no_sync)?;
    let db = open_db(config, no_sync)?;
    let id = args.required_str("id")?;
    let around = args.usize_or("around", 0)?;
    match db.get_by_id(&id, around)? {
        Some(result) => Ok(render_get(&result)),
        None => bail!("no item matching id or prefix {id}"),
    }
}

fn tool_history(args: &Args<'_>, config: &Config, default_no_sync: bool) -> Result<String> {
    let no_sync = args.bool_or("no_sync", default_no_sync)?;
    let db = open_db(config, no_sync)?;
    let entries = db.file_history(&FileHistoryFilter {
        file: args.required_str("file")?,
        repo: args.optional_str("repo")?,
        limit: Some(args.usize_or("limit", 10)?),
    })?;
    Ok(format::render_file_history(&entries))
}

fn tool_diagnose(args: &Args<'_>, config: &Config, default_no_sync: bool) -> Result<String> {
    let no_sync = args.bool_or("no_sync", default_no_sync)?;
    let db = open_db(config, no_sync)?;
    let entries = db.diagnose(&DiagnoseFilter {
        query: args.required_str("query")?,
        repo: args.optional_str("repo")?,
        limit: Some(args.usize_or("limit", 8)?),
    })?;
    Ok(format::render_diagnose_entries(&entries))
}

fn tool_list(args: &Args<'_>, config: &Config, default_no_sync: bool) -> Result<String> {
    let no_sync = args.bool_or("no_sync", default_no_sync)?;
    let db = open_db(config, no_sync)?;
    let tree = args.optional_str("tree")?;
    let sessions = db.list_sessions(&ListSessionsFilter {
        repo: args.optional_str("repo")?,
        harness: args.optional_str("harness")?,
        all: args.bool_or("all", false)?,
        tree_session_id: tree.clone(),
        limit: Some(args.usize_or("limit", 50)?),
    })?;
    if tree.is_some() {
        Ok(format::render_session_tree(&sessions))
    } else {
        Ok(format::render_sessions(&sessions))
    }
}

fn tool_pin(args: &Args<'_>, config: &Config) -> Result<String> {
    let content = args.required_str("content")?;
    let globs = args.string_list("globs")?;
    let tools = args.string_list("tools")?;
    let global = args.bool_or("global", false)?;
    let team = args.bool_or("team", false)?;
    let repo = args.optional_str("repo")?;
    let from = args.optional_str("from")?;
    let ttl = args.optional_str("ttl")?;
    let expires_at = args.optional_str("expires_at")?;

    let now_ms = chrono::Utc::now().timestamp_millis();
    let expires_ms =
        crate::commands::resolve_expires_at(ttl.as_deref(), expires_at.as_deref(), now_ms)?;

    let db = Db::open(&config.db_path)?;
    let repo_slug = if global {
        None
    } else {
        default_repo_slug(repo.as_deref())?
    };
    let scope = if team { "team" } else { "personal" };
    let mut note = new_note(config, &content, scope, repo_slug);
    note.expires_at = expires_ms;
    note.source_msg_id = match from.as_deref() {
        Some(id) => Some(resolve_source_msg(&db, id)?),
        None => None,
    };
    db.insert_note(&note)?;
    let edges = insert_rule_edges(&db, config, &note, &globs, &tools)?;
    Ok(note_summary(&note, &edges))
}

fn tool_supersede(args: &Args<'_>, config: &Config) -> Result<String> {
    let old_id = args.required_str("old_id")?;
    let content = args.required_str("content")?;
    let globs = args.string_list("globs")?;
    let tools = args.string_list("tools")?;
    let repo = args.optional_str("repo")?;
    let team = args.bool_or("team", false)?;
    let ttl = args.optional_str("ttl")?;
    let expires_at = args.optional_str("expires_at")?;

    let now_ms = chrono::Utc::now().timestamp_millis();
    let expires_ms =
        crate::commands::resolve_expires_at(ttl.as_deref(), expires_at.as_deref(), now_ms)?;

    let db = Db::open(&config.db_path)?;
    let old = resolve_note(&db, &old_id)?;
    let repo_slug = match repo {
        Some(repo) => Some(repo),
        None => old.repo_slug.clone(),
    };
    let scope = if team { "team" } else { old.scope.as_str() };
    let mut note = new_note(config, &content, scope, repo_slug);
    note.supersedes_id = Some(old.id.clone());
    note.expires_at = expires_ms;
    db.insert_note(&note)?;
    let edges = if globs.is_empty() && tools.is_empty() {
        carry_forward_edges(&db, config, &note, &old)?
    } else {
        insert_rule_edges(&db, config, &note, &globs, &tools)?
    };
    Ok(note_summary(&note, &edges))
}

fn tool_unpin(args: &Args<'_>, config: &Config) -> Result<String> {
    let id = args.required_str("id")?;
    let db = Db::open(&config.db_path)?;
    let old = resolve_note(&db, &id)?;
    let mut tombstone = new_note(config, "", &old.scope, old.repo_slug.clone());
    tombstone.supersedes_id = Some(old.id.clone());
    tombstone.is_tombstone = true;
    db.insert_note(&tombstone)?;
    Ok(format!(
        "unpinned {}\ntombstone_id: {}",
        old.id, tombstone.id
    ))
}

fn tool_promote(args: &Args<'_>, config: &Config) -> Result<String> {
    let id = args.required_str("id")?;
    let db = Db::open(&config.db_path)?;
    let old = resolve_note(&db, &id)?;
    if old.scope == "team" {
        bail!("note {} is already team-scoped", format::short_id(&old.id));
    }
    let is_active = db
        .list_active_notes(None)?
        .iter()
        .any(|candidate| candidate.id == old.id);
    if !is_active {
        bail!(
            "note {} is not active (superseded or unpinned)",
            format::short_id(&old.id)
        );
    }

    let mut note = new_note(config, &old.content, "team", old.repo_slug.clone());
    note.supersedes_id = Some(old.id.clone());
    note.source_msg_id = old.source_msg_id.clone();
    db.insert_note(&note)?;

    let old_edges = db.get_edges_for_src(&old.id)?;
    let globs = edge_targets(&old_edges, format::REL_APPLIES_TO_GLOB);
    let tools = edge_targets(&old_edges, format::REL_APPLIES_TO_TOOL);
    let edges = insert_rule_edges(&db, config, &note, &globs, &tools)?;
    Ok(note_summary(&note, &edges))
}

fn tool_notes(args: &Args<'_>, config: &Config, default_no_sync: bool) -> Result<String> {
    let no_sync = args.bool_or("no_sync", default_no_sync)?;
    let include_expired = args.bool_or("include_expired", false)?;
    let db = open_db(config, no_sync)?;
    let repo = args.optional_str("repo")?;
    let now_ms = chrono::Utc::now().timestamp_millis();
    let notes = db.list_active_notes_at(repo.as_deref(), include_expired, now_ms)?;
    let mut edges_by_note: HashMap<String, Vec<EdgeRow>> = HashMap::new();
    for note in &notes {
        edges_by_note.insert(note.id.clone(), db.get_edges_for_src(&note.id)?);
    }
    Ok(format::render_notes_at(&notes, &edges_by_note, now_ms))
}

fn tool_sql(args: &Args<'_>, config: &Config, default_no_sync: bool) -> Result<String> {
    let sql = args.required_str("sql")?;
    let no_sync = args.bool_or("no_sync", default_no_sync)?;
    let no_truncate = args.bool_or("no_truncate", false)?;
    let output_format = args.optional_str("format")?;

    // Open read-write first so a fresh machine gets the schema and the ingest
    // cursor tables, then drop the handle: `run_readonly_sql` opens its own
    // read-only connection and refuses anything SQLite reports as writable.
    let db =
        Db::open(&config.db_path)?.with_max_tool_output_bytes(config.ingest.max_tool_output_bytes);
    if !no_sync {
        adapters::sync_local_all(&db, config)?;
    }
    drop(db);

    let (columns, rows) = Db::run_readonly_sql(&config.db_path, &sql)?;
    match output_format.as_deref().unwrap_or("table") {
        "table" => Ok(format::render_sql_table_full(&columns, &rows, no_truncate)),
        "json" => format::render_sql_json(&columns, &rows),
        "tsv" => Ok(format::render_sql_tsv(&columns, &rows)),
        other => bail!("invalid format '{other}': expected 'table', 'json', or 'tsv'"),
    }
}

fn tool_sync(args: &Args<'_>, config: &Config, default_no_sync: bool) -> Result<String> {
    let local = args.bool_or("local", false)?;
    let push = args.bool_or("push", false)?;
    let pull = args.bool_or("pull", false)?;
    let rules_only = args.bool_or("rules_only", false)?;
    let repo = args.optional_str("repo")?;
    let remote = args.optional_str("remote")?;
    let team = args.bool_or("team", false)?;

    let db =
        Db::open(&config.db_path)?.with_max_tool_output_bytes(config.ingest.max_tool_output_bytes);
    let (do_local, do_remote) = sync_plan(
        local,
        push,
        pull,
        rules_only,
        default_no_sync,
        !config.remotes.is_empty(),
    );

    let mut lines: Vec<String> = Vec::new();
    if do_local {
        let stats = adapters::sync_local_all(&db, config)?;
        lines.push(format!(
            "local: {} files scanned, {} updated, {} sessions, {} messages, {} tool calls, {} edges",
            stats.files_scanned,
            stats.files_updated,
            stats.sessions_added,
            stats.messages_added,
            stats.tool_calls_added,
            stats.edges_added
        ));
    }
    if do_remote {
        let mut opts = SyncOptions {
            local: do_local,
            push,
            pull,
            rules_only,
            repo,
            remote,
            team,
        };
        // Bare `tape_sync` (and rules-only) means both directions.
        if !opts.push && !opts.pull {
            opts.push = true;
            opts.pull = true;
        }
        let reports = sync::run_remote_sync(&db, config, &opts)?;
        if reports.is_empty() {
            lines.push("no remotes matched".to_string());
        }
        for report in &reports {
            lines.push(format!(
                "{}: pushed {} segments / {} rows, pulled {} segments / {} rows",
                report.remote,
                report.pushed_segments,
                report.pushed_rows,
                report.pulled_segments,
                report.pulled_rows
            ));
        }
    }
    if lines.is_empty() {
        lines.push("nothing to do".to_string());
    }
    Ok(lines.join("\n"))
}

fn tool_link(args: &Args<'_>, config: &Config) -> Result<String> {
    let requested = args.required_str("session_id")?;
    let commit = match args.optional_str("commit_sha")? {
        Some(commit) => commit,
        None => args.required_str("commit")?,
    };
    let db = Db::open(&config.db_path)?;
    let session_id = resolve_session_id(&db, &requested)?;
    let edge = EdgeRow {
        id: deterministic_id(
            "edge",
            &format!("{REL_LINKED_COMMIT}:{session_id}:{commit}"),
        ),
        src_id: session_id.clone(),
        rel: REL_LINKED_COMMIT.to_string(),
        dst_id: commit.clone(),
        scope: "personal".to_string(),
        author_id: config.author_id.clone(),
        machine_id: config.machine_id.clone(),
        created_at: chrono::Utc::now().timestamp_millis(),
    };
    db.insert_edge(&edge)?;
    Ok(format!("linked {session_id} -> {commit}"))
}

/// `note_id: <full id>` plus the compact one-line rule rendering.
fn note_summary(note: &NoteRow, edges: &[EdgeRow]) -> String {
    let mut edges_by_note: HashMap<String, Vec<EdgeRow>> = HashMap::new();
    edges_by_note.insert(note.id.clone(), edges.to_vec());
    format!(
        "note_id: {}\n{}",
        note.id,
        format::render_notes(std::slice::from_ref(note), &edges_by_note)
    )
}

fn edge_targets(edges: &[EdgeRow], rel: &str) -> Vec<String> {
    edges
        .iter()
        .filter(|edge| edge.rel == rel)
        .map(|edge| edge.dst_id.clone())
        .collect()
}

// ---------------------------------------------------------------------------
// Tool catalogue
// ---------------------------------------------------------------------------

/// JSON Schema definitions for every tool, in a stable order.
fn tool_definitions() -> Value {
    json!([
        {
            "name": "tape_context",
            "description": "Resolve the pinned rules plus session history an agent needs before touching files. Call at session start, at PR review, or before editing unfamiliar code. Returns a compact prompt block.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "cwd": {
                        "type": "string",
                        "description": "Directory used to detect the repository and make paths repo-relative (default: server cwd)."
                    },
                    "files": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Changed files; keeps only rules whose globs match at least one file."
                    },
                    "tools": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Tools available this turn; keeps only rules scoped to them."
                    },
                    "repo": {
                        "type": "string",
                        "description": "Repository slug such as github.com/acme/tape (default: detected from cwd)."
                    },
                    "query": {
                        "type": "string",
                        "description": "Focus on matching history instead of recent sessions."
                    },
                    "session_id": {
                        "type": "string",
                        "description": "Focus on one session transcript (full id or unique prefix)."
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "description": "Maximum sessions or hits (default 20)."
                    },
                    "include_tools": {
                        "type": "boolean",
                        "description": "Include tool calls when focusing on a session or query."
                    },
                    "no_sync": {
                        "type": "boolean",
                        "description": "Skip the automatic local transcript ingest."
                    }
                }
            }
        },
        {
            "name": "tape_search",
            "description": "Full-text search over past messages, notes and (optionally) tool outputs. Returns compact TSV hits with short ids and root session ids for tape_get / tape_list --tree.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": {
                        "type": "string",
                        "description": "Search terms. Punctuation is stripped; the last term is a prefix query. Uppercase AND / OR / NOT are operators."
                    },
                    "tools": {
                        "type": "boolean",
                        "description": "Also search tool outputs."
                    },
                    "repo": {
                        "type": "string",
                        "description": "Restrict to one repository (full slug or trailing segment)."
                    },
                    "author": {
                        "type": "string",
                        "description": "Restrict to rows written by this author."
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "description": "Maximum hits (default 20)."
                    },
                    "roots_only": {
                        "type": "boolean",
                        "description": "Exclude message/tool hits from child/subagent sessions (notes still appear)."
                    },
                    "no_dedupe": {
                        "type": "boolean",
                        "description": "Return all matching hits instead of deduplicating by session tree."
                    },
                    "no_sync": {
                        "type": "boolean",
                        "description": "Skip the automatic local transcript ingest."
                    }
                },
                "required": ["query"]
            }
        },
        {
            "name": "tape_get",
            "description": "Fetch one message, tool call, session or note by exact id or unique prefix, optionally with surrounding turns. Use the ids printed by tape_search.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "id": {
                        "type": "string",
                        "description": "Full id or unique prefix."
                    },
                    "around": {
                        "type": "integer",
                        "minimum": 0,
                        "description": "Number of messages of context on each side (default 0)."
                    },
                    "no_sync": {
                        "type": "boolean",
                        "description": "Skip the automatic local transcript ingest."
                    }
                },
                "required": ["id"]
            }
        },
        {
            "name": "tape_history",
            "description": "Show recent sessions that touched a file (via touched_file edges). Matches exact paths, suffixes (%/<file>), or falls back to substring matching.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "file": {
                        "type": "string",
                        "description": "File path, relative path, or suffix/substring to match."
                    },
                    "repo": {
                        "type": "string",
                        "description": "Restrict to one repository (full slug or trailing segment)."
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "description": "Maximum sessions (default 10)."
                    },
                    "no_sync": {
                        "type": "boolean",
                        "description": "Skip the automatic local transcript ingest."
                    }
                },
                "required": ["file"]
            }
        },
        {
            "name": "tape_diagnose",
            "description": "Search past sessions that hit a similar error or failed command (failed_cmd edges and errored tool calls), returning the error snippet and the following assistant message (resolution/diagnosis).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": {
                        "type": "string",
                        "description": "Error text, command fragment, or diagnostic query."
                    },
                    "repo": {
                        "type": "string",
                        "description": "Restrict to one repository (full slug or trailing segment)."
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "description": "Maximum sessions (default 8)."
                    },
                    "no_sync": {
                        "type": "boolean",
                        "description": "Skip the automatic local transcript ingest."
                    }
                },
                "required": ["query"]
            }
        },
        {
            "name": "tape_list",
            "description": "List sessions (roots by default) or render one session tree, including subagent children.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "repo": {
                        "type": "string",
                        "description": "Restrict to one repository (full slug or trailing segment)."
                    },
                    "harness": {
                        "type": "string",
                        "description": "Restrict to one harness: pi, claude-code, codex, antigravity, generic."
                    },
                    "all": {
                        "type": "boolean",
                        "description": "Include child / subagent sessions."
                    },
                    "tree": {
                        "type": "string",
                        "description": "Session id or prefix; renders that session and its whole tree, oldest first."
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "description": "Maximum sessions (default 50)."
                    },
                    "no_sync": {
                        "type": "boolean",
                        "description": "Skip the automatic local transcript ingest."
                    }
                }
            }
        },
        {
            "name": "tape_pin",
            "description": "Pin a durable rule. Writes a note plus applies_to_glob / applies_to_tool edges; later tape_context calls surface it for matching files. Use for gotchas and conventions that must survive the session.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "content": {
                        "type": "string",
                        "description": "The rule, one sentence, imperative."
                    },
                    "globs": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Glob patterns the rule applies to, e.g. wrangler.toml or src/**/*.rs."
                    },
                    "tools": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Tool names the rule applies to, e.g. bash."
                    },
                    "repo": {
                        "type": "string",
                        "description": "Repository slug (default: detected from cwd)."
                    },
                    "global": {
                        "type": "boolean",
                        "description": "Store the rule globally (no repository scope)."
                    },
                    "team": {
                        "type": "boolean",
                        "description": "Create the rule at team scope."
                    },
                    "from": {
                        "type": "string",
                        "description": "Message id or prefix the rule was learned from."
                    },
                    "ttl": {
                        "type": "string",
                        "description": "Optional relative lifetime before expiry, e.g. 30m, 12h, 2d, 1w, 2d12h. Mutually exclusive with expires_at."
                    },
                    "expires_at": {
                        "type": "string",
                        "description": "Optional expiry date (YYYY-MM-DD, end-of-day UTC) or RFC3339 timestamp. Mutually exclusive with ttl."
                    }
                },
                "required": ["content"]
            }
        },
        {
            "name": "tape_supersede",
            "description": "Replace a rule with a new version. The old note stops applying (append-only history); scope edges carry forward unless new globs/tools are given.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "old_id": {
                        "type": "string",
                        "description": "Id or unique prefix of the note being replaced."
                    },
                    "content": {
                        "type": "string",
                        "description": "The replacement rule."
                    },
                    "globs": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Replacement globs. Omit to inherit the old ones."
                    },
                    "tools": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Replacement tools. Omit to inherit the old ones."
                    },
                    "repo": {
                        "type": "string",
                        "description": "Repository slug (default: the old note's repository)."
                    },
                    "team": {
                        "type": "boolean",
                        "description": "Create the replacement at team scope."
                    },
                    "ttl": {
                        "type": "string",
                        "description": "Optional relative lifetime before expiry, e.g. 30m, 12h, 2d, 1w, 2d12h. Mutually exclusive with expires_at."
                    },
                    "expires_at": {
                        "type": "string",
                        "description": "Optional expiry date (YYYY-MM-DD, end-of-day UTC) or RFC3339 timestamp. Mutually exclusive with ttl."
                    }
                },
                "required": ["old_id", "content"]
            }
        },
        {
            "name": "tape_unpin",
            "description": "Tombstone a rule so it stops applying. History is kept; the note is hidden from tape_context, tape_notes and active_notes.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "id": {
                        "type": "string",
                        "description": "Id or unique prefix of the note to unpin."
                    }
                },
                "required": ["id"]
            }
        },
        {
            "name": "tape_promote",
            "description": "Promote an active personal rule and its scope edges to team scope so teammates receive it on their next rules sync.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "id": {
                        "type": "string",
                        "description": "Id or unique prefix of the personal note."
                    }
                },
                "required": ["id"]
            }
        },
        {
            "name": "tape_notes",
            "description": "List every active rule with its scope, repository, glob/tool edges, and expiry info when present. Full ids are printed so they can feed tape_supersede / tape_unpin / tape_promote.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "repo": {
                        "type": "string",
                        "description": "Restrict to one repository plus global notes."
                    },
                    "include_expired": {
                        "type": "boolean",
                        "description": "Include expired rules (expires_at <= now)."
                    },
                    "no_sync": {
                        "type": "boolean",
                        "description": "Skip the automatic local transcript ingest."
                    }
                }
            }
        },
        {
            "name": "tape_sql",
            "description": "Run one strictly read-only SQL query. Timestamps are Unix epoch milliseconds (UTC integers). JSONB columns (args, meta) use `args ->> '$.key'` or `json(col)`. Tables/views: sessions(id, parent_session_id, root_session_id, parent_tool_call_id, agent_name, harness, native_id, repo_slug, project_path, git_branch, author_id, machine_id, started_at, meta); messages(id, session_id, parent_id, role, content, author_id, machine_id, timestamp, meta); tool_calls(id, session_id, message_id, name, args, output, is_error, author_id, machine_id, timestamp); notes(id, content, scope, repo_slug, source_msg_id, supersedes_id, is_tombstone, author_id, machine_id, created_at, expires_at); active_notes(view with same columns as notes, hiding tombstoned/superseded); edges(id, src_id, rel, dst_id, scope, author_id, machine_id, created_at).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "sql": {
                        "type": "string",
                        "description": "A single SELECT / WITH statement. Writes are refused."
                    },
                    "no_sync": {
                        "type": "boolean",
                        "description": "Skip the automatic local transcript ingest."
                    },
                    "no_truncate": {
                        "type": "boolean",
                        "description": "Do not truncate or collapse cell values in table output (default false)."
                    },
                    "format": {
                        "type": "string",
                        "enum": ["table", "json", "tsv"],
                        "description": "Output format: 'table' (default), 'json', or 'tsv'."
                    }
                },
                "required": ["sql"]
            }
        },
        {
            "name": "tape_sync",
            "description": "Ingest local transcripts and/or sync with R2/S3 remotes. Use rules_only for a fast rules-only pull (CI), and push to publish rules after tape_pin / tape_promote.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "local": {
                        "type": "boolean",
                        "description": "Only run the local transcript ingest."
                    },
                    "push": {
                        "type": "boolean",
                        "description": "Upload new local rows."
                    },
                    "pull": {
                        "type": "boolean",
                        "description": "Download new remote rows."
                    },
                    "rules_only": {
                        "type": "boolean",
                        "description": "Sync notes and edges only, no transcripts."
                    },
                    "repo": {
                        "type": "string",
                        "description": "Restrict the sync to one repository."
                    },
                    "remote": {
                        "type": "string",
                        "description": "Restrict the sync to one configured remote name."
                    },
                    "team": {
                        "type": "boolean",
                        "description": "Only use team remotes."
                    }
                }
            }
        },
        {
            "name": "tape_link",
            "description": "Link a session to a git commit (writes a linked_commit edge) so later searches can connect history to code.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "session_id": {
                        "type": "string",
                        "description": "Session id or unique prefix."
                    },
                    "commit_sha": {
                        "type": "string",
                        "description": "Git commit sha."
                    }
                },
                "required": ["session_id", "commit_sha"]
            }
        }
    ])
}

// ---------------------------------------------------------------------------
// Prompts
// ---------------------------------------------------------------------------

const PROMPT_RECALL: &str = "tape_recall";
const PROMPT_PIN_RULE: &str = "tape_pin_rule";
const PROMPT_SESSION_RECAP: &str = "tape_session_recap";
const PROMPT_REVIEW_RULES: &str = "tape_review_rules";

fn prompt_definitions() -> Value {
    json!([
        {
            "name": PROMPT_RECALL,
            "title": "Recall Context",
            "description": "Pull applicable pinned rules and relevant past session history before editing files or answering a question.",
            "arguments": [
                {
                    "name": "files",
                    "description": "Comma- or space-separated file paths in play (filters glob-scoped rules).",
                    "required": false
                },
                {
                    "name": "tools",
                    "description": "Comma- or space-separated tool names available this turn (filters tool-scoped rules).",
                    "required": false
                },
                {
                    "name": "query",
                    "description": "Topic, error message, or keyword to search in past sessions.",
                    "required": false
                },
                {
                    "name": "repo",
                    "description": "Repository slug (defaults to the current directory's repo).",
                    "required": false
                }
            ]
        },
        {
            "name": PROMPT_PIN_RULE,
            "title": "Pin Durable Rule",
            "description": "Capture a durable convention, gotcha, or invariant using tape_pin with proper scope discipline.",
            "arguments": [
                {
                    "name": "rule",
                    "description": "The durable rule to remember (imperative, one sentence).",
                    "required": true
                },
                {
                    "name": "globs",
                    "description": "Comma-separated glob patterns (e.g. wrangler.toml, src/**/*.rs).",
                    "required": false
                },
                {
                    "name": "tools",
                    "description": "Comma-separated tool names (e.g. bash).",
                    "required": false
                },
                {
                    "name": "repo",
                    "description": "Repository slug (defaults to current repo; ignored when global is true).",
                    "required": false
                },
                {
                    "name": "global",
                    "description": "Set to 'true' to pin globally across all repositories.",
                    "required": false
                },
                {
                    "name": "team",
                    "description": "Set to 'true' to create at team scope (syncs to team remotes).",
                    "required": false
                },
                {
                    "name": "from",
                    "description": "Message id or prefix the rule was learned from.",
                    "required": false
                }
            ]
        },
        {
            "name": PROMPT_SESSION_RECAP,
            "title": "Session Recap & Handoff",
            "description": "Summarize a past coding session tree or search session history for a topic to build a concise handoff.",
            "arguments": [
                {
                    "name": "session_id",
                    "description": "Root or child session id (or unique prefix) to inspect.",
                    "required": false
                },
                {
                    "name": "query",
                    "description": "Topic or keyword to locate matching sessions when no session_id is known.",
                    "required": false
                },
                {
                    "name": "repo",
                    "description": "Repository slug to narrow the search or listing.",
                    "required": false
                }
            ]
        },
        {
            "name": PROMPT_REVIEW_RULES,
            "title": "Review Active Rules",
            "description": "Audit active pinned rules for staleness, duplicates, missing scopes, or rules ready to promote to team scope.",
            "arguments": [
                {
                    "name": "repo",
                    "description": "Repository slug to audit (omit to review all active rules plus global rules).",
                    "required": false
                },
                {
                    "name": "focus",
                    "description": "Optional area, file path, or concern to focus the review on.",
                    "required": false
                }
            ]
        }
    ])
}

fn handle_prompt_get(id: Value, params: &Value) -> Value {
    let Some(object) = params.as_object() else {
        return error_response(
            id,
            -32602,
            "invalid params: prompts/get needs an object with 'name'",
        );
    };
    let Some(name) = object.get("name").and_then(Value::as_str) else {
        return error_response(
            id,
            -32602,
            "invalid params: prompts/get needs a string 'name'",
        );
    };
    let arguments = match object.get("arguments") {
        None | Some(Value::Null) => Map::new(),
        Some(Value::Object(map)) => map.clone(),
        Some(_) => {
            return error_response(
                id,
                -32602,
                "invalid params: 'arguments' must be a JSON object",
            )
        }
    };

    match build_prompt(name, &arguments) {
        Ok((description, text)) => success(
            id,
            json!({
                "description": description,
                "messages": [{
                    "role": "user",
                    "content": { "type": "text", "text": text },
                }],
            }),
        ),
        Err(message) => error_response(id, -32602, &message),
    }
}

fn prompt_arg<'a>(
    args: &'a Map<String, Value>,
    key: &str,
) -> std::result::Result<Option<&'a str>, String> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => {
            let trimmed = text.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                Ok(Some(trimmed))
            }
        }
        Some(_) => Err(format!(
            "invalid params: prompt argument '{key}' must be a string"
        )),
    }
}

fn require_prompt_arg<'a>(
    args: &'a Map<String, Value>,
    prompt: &str,
    key: &str,
) -> std::result::Result<&'a str, String> {
    prompt_arg(args, key)?.ok_or_else(|| {
        format!("invalid params: missing required argument '{key}' for prompt '{prompt}'")
    })
}

fn split_list_arg(raw: &str) -> Vec<&str> {
    raw.split([',', ' ', '\n', '\t'])
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .collect()
}

fn build_prompt(
    name: &str,
    args: &Map<String, Value>,
) -> std::result::Result<(&'static str, String), String> {
    match name {
        PROMPT_RECALL => {
            let files = prompt_arg(args, "files")?;
            let tools = prompt_arg(args, "tools")?;
            let query = prompt_arg(args, "query")?;
            let repo = prompt_arg(args, "repo")?;

            let mut ctx_params = Vec::new();
            if let Some(repo) = repo {
                ctx_params.push(format!("repo: {repo:?}"));
            }
            if let Some(files) = files {
                let items = split_list_arg(files);
                ctx_params.push(format!("files: {items:?}"));
            }
            if let Some(tools) = tools {
                let items = split_list_arg(tools);
                ctx_params.push(format!("tools: {items:?}"));
            }
            if let Some(query) = query {
                ctx_params.push(format!("query: {query:?}"));
            }

            let mut lines = vec![
                "Before making edits or answering, recall relevant context from tape:".to_string(),
                if ctx_params.is_empty() {
                    "1. Call `tape_context` (pass `files`/`tools` once known).".to_string()
                } else {
                    format!("1. Call `tape_context` with {}.", ctx_params.join(", "))
                },
            ];
            if let Some(query) = query {
                lines.push(format!(
                    "2. Call `tape_search` for {query:?}{} (set `tools: true` if checking command output or errors), then inspect the most relevant hits with `tape_get` (`around: 4`).",
                    repo.map(|r| format!(" (repo: {r:?})")).unwrap_or_default()
                ));
            } else {
                lines.push(
                    "2. If you need deeper history on any match, call `tape_search` (add `no_sync: true` for rapid follow-ups) and `tape_get` (`around: 4`)."
                        .to_string(),
                );
            }
            lines.push(
                "3. Summarize: (a) applicable pinned rules with their scopes and ids, (b) relevant past decisions or debugging sessions, and (c) concrete cautions before editing."
                    .to_string(),
            );
            Ok((
                "Pull applicable pinned rules and relevant past session history before editing files or answering a question.",
                lines.join("\n"),
            ))
        }
        PROMPT_PIN_RULE => {
            let rule = require_prompt_arg(args, PROMPT_PIN_RULE, "rule")?;
            let globs = prompt_arg(args, "globs")?;
            let tools = prompt_arg(args, "tools")?;
            let repo = prompt_arg(args, "repo")?;
            let global = prompt_arg(args, "global")?;
            let team = prompt_arg(args, "team")?;
            let from = prompt_arg(args, "from")?;

            let is_global = matches!(global, Some("true" | "1" | "yes"));
            let is_team = matches!(team, Some("true" | "1" | "yes"));

            let mut pin_params = vec![format!("content: {rule:?}")];
            if let Some(globs) = globs {
                let items = split_list_arg(globs);
                pin_params.push(format!("globs: {items:?}"));
            }
            if let Some(tools) = tools {
                let items = split_list_arg(tools);
                pin_params.push(format!("tools: {items:?}"));
            }
            if is_global {
                pin_params.push("global: true".to_string());
            } else if let Some(repo) = repo {
                pin_params.push(format!("repo: {repo:?}"));
            }
            if is_team {
                pin_params.push("team: true".to_string());
            }
            if let Some(from) = from {
                pin_params.push(format!("from: {from:?}"));
            }

            let mut lines = vec![
                "Pin this durable rule in tape with proper scope discipline:".to_string(),
                format!("Rule: {rule}"),
                "1. Confirm it is a durable invariant (deploy command, generated file, forbidden API, review convention) — do not pin transient task state.".to_string(),
                format!(
                    "2. Call `tape_notes`{} first to check for duplicates or conflicting rules. If an existing rule should be replaced, call `tape_supersede` with its `old_id` instead of creating a duplicate.",
                    if is_global {
                        String::new()
                    } else {
                        repo.map(|r| format!(" (repo: {r:?})")).unwrap_or_default()
                    }
                ),
                format!("3. Otherwise call `tape_pin` with {}.", pin_params.join(", ")),
            ];
            if is_team {
                lines.push(
                    "4. Because this rule is team-scoped, run `tape_sync` (`rules_only: true`, `push: true`) if you want to publish it to teammates now."
                        .to_string(),
                );
            }
            lines.push(
                "Report the resulting note id, scope, and attached glob/tool edges.".to_string(),
            );

            Ok((
                "Capture a durable convention, gotcha, or invariant using tape_pin with proper scope discipline.",
                lines.join("\n"),
            ))
        }
        PROMPT_SESSION_RECAP => {
            let session_id = prompt_arg(args, "session_id")?;
            let query = prompt_arg(args, "query")?;
            let repo = prompt_arg(args, "repo")?;

            let mut lines =
                vec!["Build a concise session recap and handoff from tape:".to_string()];
            let mut step = 1;
            if let Some(session_id) = session_id {
                lines.push(format!(
                    "{step}. Call `tape_list` with tree: {session_id:?} to see the root session and any subagent children."
                ));
                step += 1;
                lines.push(format!(
                    "{step}. Call `tape_get` with id: {session_id:?} (and `around: 3` on key message ids) or `tape_context` with session_id: {session_id:?} to read the transcript."
                ));
                step += 1;
            }
            if let Some(query) = query {
                lines.push(format!(
                    "{step}. Call `tape_search` for {query:?}{} (add `tools: true` if tool outputs matter) and inspect the top hits with `tape_get` (`around: 4`).",
                    repo.map(|r| format!(" (repo: {r:?})")).unwrap_or_default()
                ));
                step += 1;
            }
            if session_id.is_none() && query.is_none() {
                lines.push(format!(
                    "{step}. Call `tape_list`{} to find the most recent relevant sessions, then inspect the target session with `tape_list` (`tree: <id>`) and `tape_context` (`session_id: <id>`).",
                    repo.map(|r| format!(" (repo: {r:?})")).unwrap_or_default()
                ));
                step += 1;
            }
            lines.push(format!(
                "{step}. Summarize: goal, key decisions and fixes, files/commits touched (note any session to link via `tape_link`), open follow-ups, and any durable rules worth pinning."
            ));

            Ok((
                "Summarize a past coding session tree or search session history for a topic to build a concise handoff.",
                lines.join("\n"),
            ))
        }
        PROMPT_REVIEW_RULES => {
            let repo = prompt_arg(args, "repo")?;
            let focus = prompt_arg(args, "focus")?;

            let mut lines = vec![
                "Audit active pinned rules in tape:".to_string(),
                format!(
                    "1. Call `tape_notes`{} to list every active rule with its full id, scope, repo, glob, and tool edges.",
                    repo.map(|r| format!(" (repo: {r:?})")).unwrap_or_default()
                ),
            ];
            if let Some(focus) = focus {
                lines.push(format!(
                    "2. Focus your review on {focus:?}, and call `tape_context` or `tape_search` if you need evidence from recent sessions."
                ));
            } else {
                lines.push(
                    "2. Check each rule for staleness, duplicates, conflicts, missing glob/tool scopes, or personal rules that should be promoted to team scope."
                        .to_string(),
                );
            }
            lines.push(
                "3. Recommend concrete actions using append-only commands: `tape_supersede` (replaces text, inherits edges unless new globs/tools are passed), `tape_unpin` (tombstones stale rules), or `tape_promote` (personal -> team, then `tape_sync` with `rules_only: true`, `push: true`)."
                    .to_string(),
            );
            lines.push("4. Ask before mutating rules unless the user explicitly asked to apply changes now.".to_string());

            Ok((
                "Audit active pinned rules for staleness, duplicates, missing scopes, or rules ready to promote to team scope.",
                lines.join("\n"),
            ))
        }
        other => Err(format!("invalid params: unknown prompt: {other}")),
    }
}

// ---------------------------------------------------------------------------
// Resources
// ---------------------------------------------------------------------------

const RESOURCE_GUIDE_URI: &str = "tape://guide";
const RESOURCE_RULES_URI: &str = "tape://rules";
const RESOURCE_SESSIONS_URI: &str = "tape://sessions";
const RESOURCE_STATS_URI: &str = "tape://stats";

const RECENT_SESSIONS_LIMIT: usize = 25;

const TAPE_GUIDE: &str = r#"# tape MCP Guide

`tape` is local-first memory for coding agents: searchable transcripts from
supported harnesses plus append-only pinned rules (personal or team scoped).

## Tools (14)

- **Context & recall:** `tape_context`, `tape_search`, `tape_get`, `tape_history`, `tape_diagnose`, `tape_list`
- **Rules (append-only):** `tape_pin`, `tape_supersede`, `tape_unpin`, `tape_promote`, `tape_notes`
- **Analytics, sync & links:** `tape_sql` (read-only), `tape_sync`, `tape_link`

Read tools run a local transcript ingest first unless the server was started
with `tape --no-sync mcp` or the call passes `"no_sync": true`. Use
`"no_sync": true` when rapid-firing several queries back to back.

## Prompts (4)

- `tape_recall` — pull applicable rules and past history before editing (`files`, `tools`, `query`, `repo`).
- `tape_pin_rule` — pin a durable invariant with scope discipline (`rule` required; `globs`, `tools`, `repo`, `global`, `team`, `from`).
- `tape_session_recap` — summarize a session tree or topic history (`session_id`, `query`, `repo`).
- `tape_review_rules` — audit active rules for staleness, duplicates, or promotion (`repo`, `focus`).

## Resources (4, strictly read-only, no auto-sync)

- `tape://guide` — this guide (`text/markdown`).
- `tape://rules` — all active rules and scope edges (`text/plain`).
- `tape://sessions` — up to 25 most recent root sessions (`text/plain`).
- `tape://stats` — local DB counts, harnesses, and repos (`application/json`, no credentials).

## Rules workflow

- Pin invariants (deploy commands, generated files, forbidden APIs, review conventions), not transient task state.
- Rules with no scope edges always apply; glob/tool edges restrict matching during `tape_context`.
- History is append-only: `tape_supersede`, `tape_promote`, and `tape_unpin` write a new note that hides the old one.
- After pinning or promoting a team rule, publish with `tape_sync` (`rules_only: true`, `push: true`).

## Read-only SQL schema

All timestamps (`started_at`, `timestamp`, `created_at`) are Unix epoch
milliseconds (UTC integers). JSONB columns (`args`, `meta`) use
`args ->> '$.key'` or `json(col)`. Writes are refused.

- `sessions(id, parent_session_id, root_session_id, parent_tool_call_id, agent_name, harness, native_id, repo_slug, project_path, git_branch, author_id, machine_id, started_at, meta)`
- `messages(id, session_id, parent_id, role, content, author_id, machine_id, timestamp, meta)`
- `tool_calls(id, session_id, message_id, name, args, output, is_error, author_id, machine_id, timestamp)`
- `notes(id, content, scope, repo_slug, source_msg_id, supersedes_id, is_tombstone, author_id, machine_id, created_at, expires_at)`
- `active_notes` (view with same columns as `notes`, hiding tombstoned/superseded)
- `edges(id, src_id, rel, dst_id, scope, author_id, machine_id, created_at)`
"#;

fn resource_definitions() -> Value {
    json!([
        {
            "uri": RESOURCE_GUIDE_URI,
            "name": "tape-guide",
            "title": "Tape Agent Guide",
            "description": "Concise reference for tape MCP tools, prompts, resources, scopes, and daily agent workflows.",
            "mimeType": "text/markdown"
        },
        {
            "uri": RESOURCE_RULES_URI,
            "name": "active-rules",
            "title": "Active Rules",
            "description": "All active (non-tombstoned, non-superseded) pinned rules and their scope edges from the local tape DB (read-only, no auto-sync).",
            "mimeType": "text/plain"
        },
        {
            "uri": RESOURCE_SESSIONS_URI,
            "name": "recent-sessions",
            "title": "Recent Sessions",
            "description": "Up to 25 most recent top-level coding sessions recorded in the local tape DB (read-only, no auto-sync).",
            "mimeType": "text/plain"
        },
        {
            "uri": RESOURCE_STATS_URI,
            "name": "db-stats",
            "title": "Database Stats",
            "description": "Read-only summary counts (sessions, messages, tool calls, active rules, edges, harnesses, repos) from the local tape DB (no auto-sync, no credentials).",
            "mimeType": "application/json"
        }
    ])
}

fn handle_resource_read(id: Value, params: &Value, config: &Config) -> Value {
    let Some(object) = params.as_object() else {
        return error_response(
            id,
            -32602,
            "invalid params: resources/read needs an object with 'uri'",
        );
    };
    let Some(uri) = object.get("uri").and_then(Value::as_str) else {
        return error_response(
            id,
            -32602,
            "invalid params: resources/read needs a string 'uri'",
        );
    };

    match read_resource(uri, config) {
        Ok((mime_type, text)) => success(
            id,
            json!({
                "contents": [{
                    "uri": uri,
                    "mimeType": mime_type,
                    "text": text,
                }],
            }),
        ),
        Err((code, message)) => error_response(id, code, &message),
    }
}

/// Read one resource without running local ingest or mutating the database.
///
/// Missing database files return empty read-only snapshots rather than creating
/// a DB file on disk; unreadable/corrupt DB files return JSON-RPC `-32603`.
fn read_resource(
    uri: &str,
    config: &Config,
) -> std::result::Result<(&'static str, String), (i64, String)> {
    match uri {
        RESOURCE_GUIDE_URI => Ok(("text/markdown", TAPE_GUIDE.to_string())),
        RESOURCE_RULES_URI => read_rules_resource(config)
            .map(|text| ("text/plain", text))
            .map_err(|err| (-32603, format!("failed to read {uri}: {err:#}"))),
        RESOURCE_SESSIONS_URI => read_sessions_resource(config)
            .map(|text| ("text/plain", text))
            .map_err(|err| (-32603, format!("failed to read {uri}: {err:#}"))),
        RESOURCE_STATS_URI => read_stats_resource(config)
            .map(|text| ("application/json", text))
            .map_err(|err| (-32603, format!("failed to read {uri}: {err:#}"))),
        other => Err((-32002, format!("resource not found: {other}"))),
    }
}

fn read_rules_resource(config: &Config) -> Result<String> {
    if !config.db_path.exists() {
        return Ok("no notes (database not initialized)".to_string());
    }
    let db = Db::open_read_only(&config.db_path)?;
    let notes = db.list_active_notes(None)?;
    let mut edges_by_note: HashMap<String, Vec<EdgeRow>> = HashMap::new();
    for note in &notes {
        edges_by_note.insert(note.id.clone(), db.get_edges_for_src(&note.id)?);
    }
    Ok(format::render_notes(&notes, &edges_by_note))
}

fn read_sessions_resource(config: &Config) -> Result<String> {
    if !config.db_path.exists() {
        return Ok("no sessions (database not initialized)".to_string());
    }
    let db = Db::open_read_only(&config.db_path)?;
    let sessions = db.list_sessions(&ListSessionsFilter {
        repo: None,
        harness: None,
        all: false,
        tree_session_id: None,
        limit: Some(RECENT_SESSIONS_LIMIT),
    })?;
    Ok(format::render_sessions(&sessions))
}

fn read_stats_resource(config: &Config) -> Result<String> {
    if !config.db_path.exists() {
        return Ok(serde_json::to_string_pretty(&json!({
            "initialized": false,
            "author_id": config.author_id,
            "machine_id": config.machine_id,
            "sessions": 0,
            "root_sessions": 0,
            "messages": 0,
            "tool_calls": 0,
            "active_notes": 0,
            "total_notes": 0,
            "edges": 0,
            "harnesses": {},
            "repos": [],
        }))?);
    }
    let db = Db::open_read_only(&config.db_path)?;
    let conn = db.conn();

    let count = |sql: &str| -> Result<i64> { Ok(conn.query_row(sql, [], |row| row.get(0))?) };

    let sessions = count("SELECT count(*) FROM sessions")?;
    let root_sessions = count("SELECT count(*) FROM sessions WHERE parent_session_id IS NULL")?;
    let messages = count("SELECT count(*) FROM messages")?;
    let tool_calls = count("SELECT count(*) FROM tool_calls")?;
    let active_notes = count("SELECT count(*) FROM active_notes")?;
    let total_notes = count("SELECT count(*) FROM notes")?;
    let edges = count("SELECT count(*) FROM edges")?;

    let mut harnesses: BTreeMap<String, i64> = BTreeMap::new();
    {
        let mut stmt = conn
            .prepare("SELECT harness, count(*) FROM sessions GROUP BY harness ORDER BY harness")?;
        let rows = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })?;
        for row in rows {
            let (name, n) = row?;
            harnesses.insert(name, n);
        }
    }

    let mut repos: Vec<String> = Vec::new();
    {
        let mut stmt = conn.prepare(
            "SELECT DISTINCT repo_slug FROM sessions
             WHERE repo_slug IS NOT NULL AND repo_slug != ''
             ORDER BY repo_slug",
        )?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
        for row in rows {
            repos.push(row?);
        }
    }

    Ok(serde_json::to_string_pretty(&json!({
        "initialized": true,
        "author_id": config.author_id,
        "machine_id": config.machine_id,
        "sessions": sessions,
        "root_sessions": root_sessions,
        "messages": messages,
        "tool_calls": tool_calls,
        "active_notes": active_notes,
        "total_notes": total_notes,
        "edges": edges,
        "harnesses": harnesses,
        "repos": repos,
    }))?)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{MessageRow, SessionRow};
    use std::io::Cursor;
    use std::path::Path;

    const REPO: &str = "github.com/acme/tape";

    fn test_config(dir: &Path) -> Config {
        // Pin identity and paths; `Config::default()` would otherwise pick up
        // the developer's real environment. Harness directories point at
        // empty temp paths so even an explicit `no_sync: false` scans nothing.
        Config {
            author_id: "tester".to_string(),
            machine_id: "test-machine".to_string(),
            db_path: dir.join("memory.db"),
            harness_paths: crate::config::HarnessPaths {
                pi_sessions_dir: Some(dir.join("no-pi-sessions")),
                claude_projects_dir: Some(dir.join("no-claude-projects")),
                codex_sessions_dir: Some(dir.join("no-codex-sessions")),
                codex_archived_dir: Some(dir.join("no-codex-archived")),
                antigravity_dir: Some(dir.join("no-antigravity")),
                kimi_code_dir: Some(dir.join("no-kimi-code")),
                kimi_legacy_dir: Some(dir.join("no-kimi")),
                command_code_dir: Some(dir.join("no-command-code")),
                zcode_dir: Some(dir.join("no-zcode")),
                opencode_dir: Some(dir.join("no-opencode")),
            },
            ..Default::default()
        }
    }

    /// Drive `serve_io` with newline-delimited frames and parse every output
    /// line back into JSON. `default_no_sync = true` keeps tests away from the
    /// developer's real transcript directories.
    fn run_session(config: &Config, requests: &[Value]) -> Vec<Value> {
        let mut input = String::new();
        for request in requests {
            input.push_str(&serde_json::to_string(request).unwrap());
            input.push('\n');
        }
        let mut output: Vec<u8> = Vec::new();
        serve_io(Cursor::new(input.into_bytes()), &mut output, config, true).unwrap();
        let text = String::from_utf8(output).unwrap();
        // Every line must be complete JSON: nothing else may reach stdout.
        text.lines()
            .map(|line| serde_json::from_str(line).expect("stdout must be JSON-RPC only"))
            .collect()
    }

    fn request(id: u64, method: &str, params: Value) -> Value {
        json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params })
    }

    fn tool_call(id: u64, name: &str, arguments: Value) -> Value {
        request(
            id,
            "tools/call",
            json!({ "name": name, "arguments": arguments }),
        )
    }

    fn tool_text(response: &Value) -> String {
        response["result"]["content"][0]["text"]
            .as_str()
            .expect("tool response carries one text block")
            .to_string()
    }

    fn tool_is_error(response: &Value) -> bool {
        response["result"]["isError"]
            .as_bool()
            .expect("tool result carries isError")
    }

    fn note_id_from(pin_text: &str) -> String {
        pin_text
            .lines()
            .find_map(|line| line.strip_prefix("note_id: "))
            .expect("pin output starts with the note id")
            .trim()
            .to_string()
    }

    fn seed_session(config: &Config) {
        let db = Db::open(&config.db_path).unwrap();
        db.insert_session(&SessionRow {
            id: "s1".to_string(),
            parent_session_id: None,
            root_session_id: None,
            parent_tool_call_id: None,
            agent_name: None,
            harness: "pi".to_string(),
            native_id: None,
            repo_slug: Some(REPO.to_string()),
            project_path: "/tmp/tape".to_string(),
            git_branch: Some("main".to_string()),
            author_id: "tester".to_string(),
            machine_id: "test-machine".to_string(),
            started_at: 1_700_000_000_000,
            meta: None,
            first_user_preview: None,
        })
        .unwrap();
        db.insert_message(&MessageRow {
            id: "m1".to_string(),
            session_id: "s1".to_string(),
            parent_id: None,
            role: "user".to_string(),
            content: "we deploy through wrangler".to_string(),
            author_id: "tester".to_string(),
            machine_id: "test-machine".to_string(),
            timestamp: 1_700_000_000_100,
            meta: None,
        })
        .unwrap();
        db.insert_message(&MessageRow {
            id: "m2".to_string(),
            session_id: "s1".to_string(),
            parent_id: None,
            role: "assistant".to_string(),
            content: "wrangler deploy then check the tail".to_string(),
            author_id: "tester".to_string(),
            machine_id: "test-machine".to_string(),
            timestamp: 1_700_000_000_200,
            meta: None,
        })
        .unwrap();
    }

    // -----------------------------------------------------------------------
    // Framing
    // -----------------------------------------------------------------------

    #[test]
    fn handshake_negotiates_and_never_answers_notifications() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());

        let responses = run_session(
            &config,
            &[
                json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-06-18",
                        "capabilities": {},
                        "clientInfo": { "name": "test", "version": "1" }
                    }
                }),
                json!({
                    "jsonrpc": "2.0",
                    "method": "notifications/initialized",
                    "params": {}
                }),
                request(2, "ping", json!({})),
            ],
        );

        assert_eq!(
            responses.len(),
            2,
            "notifications/initialized must not produce a response"
        );
        let init = &responses[0];
        assert_eq!(init["jsonrpc"], json!("2.0"));
        assert_eq!(init["id"], json!(1));
        assert_eq!(init["result"]["protocolVersion"], json!("2025-06-18"));
        assert_eq!(
            init["result"]["capabilities"],
            json!({
                "tools": {},
                "prompts": {},
                "resources": {},
            })
        );
        assert_eq!(init["result"]["serverInfo"]["name"], json!("tape"));
        assert_eq!(
            init["result"]["serverInfo"]["version"],
            json!(env!("CARGO_PKG_VERSION"))
        );
        assert!(init["result"]["instructions"]
            .as_str()
            .unwrap()
            .contains("tape_context"));

        assert_eq!(responses[1]["id"], json!(2));
        assert_eq!(responses[1]["result"], json!({}));
    }

    #[test]
    fn initialize_defaults_the_protocol_version() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        let responses = run_session(
            &config,
            &[request(1, "initialize", json!({ "capabilities": {} }))],
        );
        assert_eq!(
            responses[0]["result"]["protocolVersion"],
            json!(DEFAULT_PROTOCOL_VERSION)
        );
    }

    #[test]
    fn malformed_frames_and_unknown_methods_are_jsonrpc_errors() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());

        let mut output: Vec<u8> = Vec::new();
        let input = "not json\n\n{\"jsonrpc\":\"2.0\",\"id\":7,\"method\":\"no/such\"}\n";
        serve_io(
            Cursor::new(input.as_bytes().to_vec()),
            &mut output,
            &config,
            true,
        )
        .unwrap();
        let responses: Vec<Value> = String::from_utf8(output)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();

        assert_eq!(responses.len(), 2, "blank lines are ignored");
        assert_eq!(responses[0]["error"]["code"], json!(-32700));
        assert_eq!(responses[0]["id"], json!(null));
        assert_eq!(responses[1]["id"], json!(7));
        assert_eq!(responses[1]["error"]["code"], json!(-32601));
        assert!(responses[1]["error"]["message"]
            .as_str()
            .unwrap()
            .contains("no/such"));
        assert!(responses[1].get("result").is_none());
    }

    #[test]
    fn tools_call_rejects_bad_envelopes_with_invalid_params() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());

        let responses = run_session(
            &config,
            &[
                json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {} }),
                json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": { "name": "tape_search", "arguments": [1, 2] }
                }),
            ],
        );

        assert_eq!(responses[0]["error"]["code"], json!(-32602));
        assert_eq!(responses[1]["error"]["code"], json!(-32602));
    }

    // -----------------------------------------------------------------------
    // tools/list
    // -----------------------------------------------------------------------

    #[test]
    fn tools_list_exposes_every_tool_with_valid_schema() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        let responses = run_session(&config, &[request(1, "tools/list", json!({}))]);

        let tools = responses[0]["result"]["tools"].as_array().unwrap();
        assert_eq!(tools.len(), 14);

        let mut names: Vec<&str> = tools
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect();
        names.sort_unstable();
        assert_eq!(
            names,
            vec![
                "tape_context",
                "tape_diagnose",
                "tape_get",
                "tape_history",
                "tape_link",
                "tape_list",
                "tape_notes",
                "tape_pin",
                "tape_promote",
                "tape_search",
                "tape_sql",
                "tape_supersede",
                "tape_sync",
                "tape_unpin",
            ]
        );

        for tool in tools {
            let name = tool["name"].as_str().unwrap();
            assert!(
                tool["description"]
                    .as_str()
                    .is_some_and(|text| !text.is_empty()),
                "{name} needs a description"
            );
            let schema = &tool["inputSchema"];
            assert_eq!(schema["type"], json!("object"), "{name} schema type");
            let properties = schema["properties"]
                .as_object()
                .unwrap_or_else(|| panic!("{name} needs properties"));
            assert!(!properties.is_empty(), "{name} needs properties");
            for (key, property) in properties {
                assert!(
                    property["type"].as_str().is_some(),
                    "{name}.{key} needs a JSON type"
                );
                assert!(
                    property["description"]
                        .as_str()
                        .is_some_and(|text| !text.is_empty()),
                    "{name}.{key} needs a description"
                );
            }
            if let Some(required) = schema["required"].as_array() {
                for key in required {
                    let key = key.as_str().unwrap();
                    assert!(properties.contains_key(key), "{name} requires {key}");
                }
            }
        }

        let by_name = |wanted: &str| -> Value {
            tools
                .iter()
                .find(|tool| tool["name"] == json!(wanted))
                .expect("tool exists")
                .clone()
        };
        assert_eq!(
            by_name("tape_search")["inputSchema"]["required"],
            json!(["query"])
        );
        assert_eq!(
            by_name("tape_get")["inputSchema"]["required"],
            json!(["id"])
        );
        assert_eq!(
            by_name("tape_supersede")["inputSchema"]["required"],
            json!(["old_id", "content"])
        );
        assert_eq!(
            by_name("tape_link")["inputSchema"]["required"],
            json!(["session_id", "commit_sha"])
        );
    }

    // -----------------------------------------------------------------------
    // Rule lifecycle
    // -----------------------------------------------------------------------

    #[test]
    fn pin_context_notes_supersede_promote_unpin_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());

        let responses = run_session(
            &config,
            &[
                tool_call(
                    1,
                    "tape_pin",
                    json!({
                        "content": "run rustfmt before committing",
                        "globs": ["src/**/*.rs"],
                        "tools": ["bash"],
                        "repo": REPO,
                    }),
                ),
                tool_call(
                    2,
                    "tape_context",
                    json!({ "repo": REPO, "files": ["src/commands.rs"] }),
                ),
                tool_call(
                    3,
                    "tape_context",
                    json!({ "repo": REPO, "files": ["README.md"] }),
                ),
                tool_call(4, "tape_notes", json!({ "repo": REPO })),
            ],
        );

        assert!(!tool_is_error(&responses[0]));
        let pin_text = tool_text(&responses[0]);
        let note_id = note_id_from(&pin_text);
        assert!(pin_text.contains("[personal]"));
        assert!(pin_text.contains("[glob: src/**/*.rs]"));
        assert!(pin_text.contains("[tool: bash]"));
        assert!(pin_text.contains("run rustfmt before committing"));

        let matched = tool_text(&responses[1]);
        assert!(matched.contains("run rustfmt before committing"));
        assert!(matched.contains("# context: 1 changed file(s)"));

        let unmatched = tool_text(&responses[2]);
        assert!(!unmatched.contains("run rustfmt before committing"));

        let listed = tool_text(&responses[3]);
        assert!(listed.contains(&note_id));
        assert!(listed.contains("[glob: src/**/*.rs]"));

        // Supersede without new globs/tools inherits the old edges.
        let responses = run_session(
            &config,
            &[
                tool_call(
                    1,
                    "tape_supersede",
                    json!({ "old_id": note_id, "content": "run cargo fmt before committing" }),
                ),
                tool_call(
                    2,
                    "tape_context",
                    json!({ "repo": REPO, "files": ["src/lib.rs"] }),
                ),
            ],
        );
        assert!(!tool_is_error(&responses[0]));
        let supersede_text = tool_text(&responses[0]);
        let new_id = note_id_from(&supersede_text);
        assert_ne!(new_id, note_id);
        assert!(supersede_text.contains("[glob: src/**/*.rs]"));
        let after = tool_text(&responses[1]);
        assert!(after.contains("run cargo fmt before committing"));
        assert!(!after.contains("run rustfmt before committing"));

        // Promote moves the rule and its edges to team scope.
        let responses = run_session(
            &config,
            &[tool_call(1, "tape_promote", json!({ "id": new_id }))],
        );
        assert!(!tool_is_error(&responses[0]));
        let promoted_text = tool_text(&responses[0]);
        let promoted_id = note_id_from(&promoted_text);
        assert!(promoted_text.contains("[team]"));
        assert!(promoted_text.contains("[glob: src/**/*.rs]"));

        // Unpin tombstones it: notes and context go quiet.
        let responses = run_session(
            &config,
            &[
                tool_call(1, "tape_unpin", json!({ "id": promoted_id })),
                tool_call(2, "tape_notes", json!({ "repo": REPO })),
                tool_call(
                    3,
                    "tape_context",
                    json!({ "repo": REPO, "files": ["src/lib.rs"] }),
                ),
            ],
        );
        assert!(!tool_is_error(&responses[0]));
        assert!(tool_text(&responses[0]).contains("unpinned"));
        assert_eq!(tool_text(&responses[1]), "no notes");
        assert!(!tool_text(&responses[2]).contains("run cargo fmt"));
    }

    #[test]
    fn pin_honors_global_and_team_scope() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());

        let responses = run_session(
            &config,
            &[tool_call(
                1,
                "tape_pin",
                json!({
                    "content": "never force push",
                    "repo": REPO,
                    "global": true,
                    "team": true,
                }),
            )],
        );
        let text = tool_text(&responses[0]);
        assert!(text.contains("[team]"));
        assert!(text.contains("[global]"), "global notes must drop the repo");
    }

    // -----------------------------------------------------------------------
    // Read tools
    // -----------------------------------------------------------------------

    #[test]
    fn search_get_list_link_and_sql_work_end_to_end() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        seed_session(&config);

        let responses = run_session(
            &config,
            &[
                tool_call(
                    1,
                    "tape_search",
                    json!({ "query": "wrangler", "repo": REPO }),
                ),
                tool_call(2, "tape_get", json!({ "id": "m1", "around": 1 })),
                tool_call(3, "tape_list", json!({ "repo": REPO })),
                tool_call(4, "tape_list", json!({ "repo": REPO, "tree": "s1" })),
                tool_call(
                    5,
                    "tape_link",
                    json!({ "session_id": "s1", "commit_sha": "abc123def" }),
                ),
                tool_call(
                    6,
                    "tape_sql",
                    json!({ "sql": "SELECT count(*) AS n FROM messages" }),
                ),
                tool_call(7, "tape_sql", json!({ "sql": "DELETE FROM messages" })),
                tool_call(8, "tape_sync", json!({ "pull": true })),
            ],
        );

        let hits = tool_text(&responses[0]);
        assert!(hits.contains("message"), "{hits}");
        assert!(hits.contains("wrangler"), "{hits}");
        let columns: Vec<&str> = hits.lines().next().unwrap().split('\t').collect();
        assert_eq!(
            columns.len(),
            7,
            "id, kind, root, role, repo, author, snippet"
        );

        let got = tool_text(&responses[1]);
        assert!(got.contains("we deploy through wrangler"), "{got}");
        assert!(got.contains("wrangler deploy then check the tail"), "{got}");

        let listed = tool_text(&responses[2]);
        assert!(listed.contains("github.com/acme/tape"));
        assert!(listed.contains("main"));

        let tree = tool_text(&responses[3]);
        assert!(tree.contains("2023-11-14"));

        let link = tool_text(&responses[4]);
        assert!(link.contains("abc123def"));

        let sql = tool_text(&responses[5]);
        assert!(sql.contains("n"));
        assert!(sql.contains('2'));

        assert!(tool_is_error(&responses[6]));
        assert!(tool_text(&responses[6]).contains("read-only"));

        assert!(!tool_is_error(&responses[7]));
        assert_eq!(tool_text(&responses[7]), "no remotes matched");

        let db = Db::open(&config.db_path).unwrap();
        let edges = db.get_edges_for_src("s1").unwrap();
        assert!(edges
            .iter()
            .any(|edge| edge.rel == REL_LINKED_COMMIT && edge.dst_id == "abc123def"));
    }

    #[test]
    fn tape_sql_exposes_schema_and_supports_no_truncate_and_formats() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        let db = Db::open(&config.db_path).unwrap();
        let long_content = "x".repeat(120);
        db.insert_note(&NoteRow {
            id: "n-long".to_string(),
            content: long_content.clone(),
            scope: "personal".to_string(),
            repo_slug: Some(REPO.to_string()),
            source_msg_id: None,
            supersedes_id: None,
            is_tombstone: false,
            author_id: "alice".to_string(),
            machine_id: "m1".to_string(),
            created_at: 1_700_000_000_000,
            expires_at: None,
        })
        .unwrap();
        drop(db);

        let tools = tool_definitions();
        let sql_tool = tools
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == "tape_sql")
            .unwrap();
        let desc = sql_tool["description"].as_str().unwrap();
        for expected in [
            "sessions(",
            "messages(",
            "tool_calls(",
            "notes(",
            "active_notes(",
            "edges(",
            "author_id",
            "machine_id",
            "repo_slug",
            "started_at",
            "timestamp",
            "created_at",
            "args ->> '$.key'",
            "milliseconds",
        ] {
            assert!(desc.contains(expected), "missing {expected:?} in: {desc}");
        }

        let responses = run_session(
            &config,
            &[
                tool_call(
                    1,
                    "tape_sql",
                    json!({ "sql": "SELECT content FROM notes WHERE id = 'n-long'" }),
                ),
                tool_call(
                    2,
                    "tape_sql",
                    json!({ "sql": "SELECT content FROM notes WHERE id = 'n-long'", "no_truncate": true }),
                ),
                tool_call(
                    3,
                    "tape_sql",
                    json!({ "sql": "SELECT id, content FROM notes WHERE id = 'n-long'", "format": "json" }),
                ),
                tool_call(
                    4,
                    "tape_sql",
                    json!({ "sql": "SELECT id, content FROM notes WHERE id = 'n-long'", "format": "tsv" }),
                ),
                tool_call(5, "tape_sql", json!({ "sql": "SELECT 1", "format": "xml" })),
            ],
        );

        let truncated = tool_text(&responses[0]);
        assert!(truncated.contains("..."), "{truncated}");
        assert!(!truncated.contains(&long_content), "{truncated}");

        let full = tool_text(&responses[1]);
        assert!(!full.contains("..."), "{full}");
        assert!(full.contains(&long_content), "{full}");

        let json_out: Value = serde_json::from_str(&tool_text(&responses[2])).unwrap();
        assert_eq!(json_out[0]["id"], json!("n-long"));
        assert_eq!(json_out[0]["content"], json!(long_content));

        let tsv = tool_text(&responses[3]);
        assert_eq!(tsv, format!("id\tcontent\nn-long\t{long_content}"));

        assert!(tool_is_error(&responses[4]));
        assert!(tool_text(&responses[4]).contains("invalid format"));
    }

    #[test]
    fn search_honors_tools_flag_and_context_focus() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        seed_session(&config);

        let responses = run_session(
            &config,
            &[
                tool_call(
                    1,
                    "tape_context",
                    json!({ "repo": REPO, "query": "wrangler" }),
                ),
                tool_call(
                    2,
                    "tape_context",
                    json!({ "repo": REPO, "session_id": "s1" }),
                ),
                tool_call(3, "tape_search", json!({ "query": "deploy", "limit": 1 })),
            ],
        );

        let by_query = tool_text(&responses[0]);
        assert!(by_query.contains("matches for wrangler"), "{by_query}");
        // FTS5 wraps the matched token in [brackets], so check the words
        // around it plus the marker itself.
        assert!(by_query.contains("deploy through [wrangler]"), "{by_query}");

        let by_session = tool_text(&responses[1]);
        assert!(by_session.contains("# session s1"), "{by_session}");

        let one_hit = tool_text(&responses[2]);
        assert_eq!(one_hit.lines().count(), 1, "limit applies: {one_hit}");
    }

    // -----------------------------------------------------------------------
    // Tool errors
    // -----------------------------------------------------------------------

    #[test]
    fn tool_failures_are_iserror_responses_not_transport_errors() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());

        let responses = run_session(
            &config,
            &[
                tool_call(1, "tape_nope", json!({})),
                tool_call(2, "tape_search", json!({})),
                tool_call(3, "tape_search", json!({ "query": 42 })),
                tool_call(4, "tape_get", json!({ "id": "does-not-exist" })),
                tool_call(
                    5,
                    "tape_supersede",
                    json!({ "old_id": "nope", "content": "x" }),
                ),
            ],
        );

        for response in &responses {
            assert_eq!(response["jsonrpc"], json!("2.0"));
            assert!(response.get("error").is_none(), "{response}");
            assert!(tool_is_error(response), "{response}");
            assert!(!tool_text(response).is_empty());
        }
        assert!(tool_text(&responses[0]).contains("unknown tool: tape_nope"));
        assert!(tool_text(&responses[1]).contains("query"));
        assert!(tool_text(&responses[2]).contains("must be a string"));
        assert!(tool_text(&responses[3]).contains("no item matching"));
        assert!(tool_text(&responses[4]).contains("no note matching"));
    }

    #[test]
    fn default_no_sync_is_configurable_per_call() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        seed_session(&config);

        // The server-level default (true in `run_session`) is skipped when the
        // call asks for a sync, so both shapes reach the database. Sync itself
        // is a no-op here because harness directories are the developer's own.
        let responses = run_session(
            &config,
            &[tool_call(
                1,
                "tape_notes",
                json!({ "repo": REPO, "no_sync": false }),
            )],
        );
        assert!(!tool_is_error(&responses[0]));
        assert_eq!(tool_text(&responses[0]), "no notes");
    }

    #[test]
    fn note_summary_renders_tombstones_without_content() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        let note = new_note(&config, "", "personal", None);
        let summary = note_summary(&note, &[]);
        assert!(summary.starts_with("note_id: "));
        assert!(summary.contains("[tombstone]"));
        assert_eq!(note.content, "");
        assert_eq!(note.scope, "personal");
    }

    // -----------------------------------------------------------------------
    // Prompts
    // -----------------------------------------------------------------------

    #[test]
    fn prompts_list_exposes_expected_prompts_and_schema() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        let responses = run_session(&config, &[request(1, "prompts/list", json!({}))]);

        let prompts = responses[0]["result"]["prompts"].as_array().unwrap();
        assert_eq!(prompts.len(), 4);

        let mut names: Vec<&str> = prompts
            .iter()
            .map(|prompt| prompt["name"].as_str().unwrap())
            .collect();
        names.sort_unstable();
        assert_eq!(
            names,
            vec![
                "tape_pin_rule",
                "tape_recall",
                "tape_review_rules",
                "tape_session_recap",
            ]
        );

        for prompt in prompts {
            let name = prompt["name"].as_str().unwrap();
            assert!(
                prompt["title"].as_str().is_some_and(|t| !t.is_empty()),
                "{name} needs a title"
            );
            assert!(
                prompt["description"]
                    .as_str()
                    .is_some_and(|t| !t.is_empty()),
                "{name} needs a description"
            );
            let args = prompt["arguments"]
                .as_array()
                .unwrap_or_else(|| panic!("{name} needs arguments array"));
            for arg in args {
                assert!(arg["name"].as_str().is_some_and(|t| !t.is_empty()));
                assert!(arg["description"].as_str().is_some_and(|t| !t.is_empty()));
                assert!(arg["required"].is_boolean());
            }
        }

        let pin_prompt = prompts
            .iter()
            .find(|p| p["name"] == json!("tape_pin_rule"))
            .unwrap();
        let rule_arg = pin_prompt["arguments"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["name"] == json!("rule"))
            .unwrap();
        assert_eq!(rule_arg["required"], json!(true));
    }

    #[test]
    fn prompts_get_renders_arguments_and_validates_errors() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());

        let responses = run_session(
            &config,
            &[
                request(
                    1,
                    "prompts/get",
                    json!({
                        "name": "tape_recall",
                        "arguments": {
                            "files": "src/mcp.rs, README.md",
                            "tools": "bash",
                            "query": "wrangler deploy",
                            "repo": REPO
                        }
                    }),
                ),
                request(
                    2,
                    "prompts/get",
                    json!({
                        "name": "tape_pin_rule",
                        "arguments": {
                            "rule": "Use wrangler deploy instead of raw API calls",
                            "globs": "wrangler.toml, src/**/*.ts",
                            "tools": "bash",
                            "team": "true",
                            "repo": REPO
                        }
                    }),
                ),
                request(
                    3,
                    "prompts/get",
                    json!({
                        "name": "tape_session_recap",
                        "arguments": { "session_id": "s1", "query": "wrangler" }
                    }),
                ),
                request(4, "prompts/get", json!({ "name": "tape_review_rules" })),
                // Missing required argument -> -32602
                request(
                    5,
                    "prompts/get",
                    json!({ "name": "tape_pin_rule", "arguments": {} }),
                ),
                // Blank required argument -> -32602
                request(
                    6,
                    "prompts/get",
                    json!({ "name": "tape_pin_rule", "arguments": { "rule": "   " } }),
                ),
                // Unknown prompt -> -32602
                request(7, "prompts/get", json!({ "name": "no_such_prompt" })),
                // Non-string argument value -> -32602
                request(
                    8,
                    "prompts/get",
                    json!({ "name": "tape_recall", "arguments": { "query": 123 } }),
                ),
                // Bad envelope -> -32602
                request(9, "prompts/get", json!({})),
                request(
                    10,
                    "prompts/get",
                    json!({ "name": "tape_recall", "arguments": ["bad"] }),
                ),
            ],
        );

        let recall_text = responses[0]["result"]["messages"][0]["content"]["text"]
            .as_str()
            .unwrap();
        assert_eq!(responses[0]["result"]["messages"][0]["role"], json!("user"));
        assert_eq!(
            responses[0]["result"]["messages"][0]["content"]["type"],
            json!("text")
        );
        assert!(responses[0]["result"]["description"].as_str().is_some());
        assert!(recall_text.contains("tape_context"), "{recall_text}");
        assert!(recall_text.contains("src/mcp.rs"), "{recall_text}");
        assert!(recall_text.contains("README.md"), "{recall_text}");
        assert!(recall_text.contains("wrangler deploy"), "{recall_text}");
        assert!(recall_text.contains(REPO), "{recall_text}");

        let pin_text = responses[1]["result"]["messages"][0]["content"]["text"]
            .as_str()
            .unwrap();
        assert!(pin_text.contains("tape_pin"), "{pin_text}");
        assert!(pin_text.contains("tape_supersede"), "{pin_text}");
        assert!(pin_text.contains("wrangler.toml"), "{pin_text}");
        assert!(pin_text.contains("team: true"), "{pin_text}");
        assert!(pin_text.contains("rules_only: true"), "{pin_text}");

        let recap_text = responses[2]["result"]["messages"][0]["content"]["text"]
            .as_str()
            .unwrap();
        assert!(recap_text.contains("tape_list"), "{recap_text}");
        assert!(recap_text.contains("tree: \"s1\""), "{recap_text}");
        assert!(recap_text.contains("tape_search"), "{recap_text}");

        let review_text = responses[3]["result"]["messages"][0]["content"]["text"]
            .as_str()
            .unwrap();
        assert!(review_text.contains("tape_notes"), "{review_text}");
        assert!(review_text.contains("tape_supersede"), "{review_text}");
        assert!(review_text.contains("tape_unpin"), "{review_text}");
        assert!(review_text.contains("tape_promote"), "{review_text}");

        assert_eq!(responses[4]["error"]["code"], json!(-32602));
        assert!(responses[4]["error"]["message"]
            .as_str()
            .unwrap()
            .contains("rule"));
        assert_eq!(responses[5]["error"]["code"], json!(-32602));
        assert!(responses[5]["error"]["message"]
            .as_str()
            .unwrap()
            .contains("rule"));
        assert_eq!(responses[6]["error"]["code"], json!(-32602));
        assert!(responses[6]["error"]["message"]
            .as_str()
            .unwrap()
            .contains("no_such_prompt"));
        assert_eq!(responses[7]["error"]["code"], json!(-32602));
        assert!(responses[7]["error"]["message"]
            .as_str()
            .unwrap()
            .contains("must be a string"));
        assert_eq!(responses[8]["error"]["code"], json!(-32602));
        assert_eq!(responses[9]["error"]["code"], json!(-32602));
    }

    // -----------------------------------------------------------------------
    // Resources
    // -----------------------------------------------------------------------

    #[test]
    fn resources_list_exposes_expected_resources() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        let responses = run_session(&config, &[request(1, "resources/list", json!({}))]);

        let resources = responses[0]["result"]["resources"].as_array().unwrap();
        assert_eq!(resources.len(), 4);

        let mut uris: Vec<&str> = resources
            .iter()
            .map(|r| r["uri"].as_str().unwrap())
            .collect();
        uris.sort_unstable();
        assert_eq!(
            uris,
            vec![
                "tape://guide",
                "tape://rules",
                "tape://sessions",
                "tape://stats",
            ]
        );

        for resource in resources {
            let uri = resource["uri"].as_str().unwrap();
            assert!(
                resource["name"].as_str().is_some_and(|t| !t.is_empty()),
                "{uri} needs a name"
            );
            assert!(
                resource["title"].as_str().is_some_and(|t| !t.is_empty()),
                "{uri} needs a title"
            );
            assert!(
                resource["description"]
                    .as_str()
                    .is_some_and(|t| !t.is_empty()),
                "{uri} needs a description"
            );
            assert!(
                resource["mimeType"].as_str().is_some_and(|t| !t.is_empty()),
                "{uri} needs a mimeType"
            );
        }
    }

    #[test]
    fn resources_read_returns_guide_and_live_db_data_without_secrets() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = test_config(dir.path());
        config.remotes.insert(
            "secret-remote".to_string(),
            crate::config::RemoteConfig {
                endpoint: Some("iroh://super-secret-ticket".to_string()),
                access_key_id: Some("AKIA_SECRET_TEST".to_string()),
                secret_access_key: Some("SUPER_SECRET_KEY".to_string()),
                ..Default::default()
            },
        );
        seed_session(&config);

        // Pin a rule so tape://rules and tape://stats see live data.
        let _ = run_session(
            &config,
            &[tool_call(
                1,
                "tape_pin",
                json!({
                    "content": "always check wrangler tail",
                    "globs": ["wrangler.toml"],
                    "repo": REPO,
                }),
            )],
        );

        let responses = run_session(
            &config,
            &[
                request(1, "resources/read", json!({ "uri": "tape://guide" })),
                request(2, "resources/read", json!({ "uri": "tape://rules" })),
                request(3, "resources/read", json!({ "uri": "tape://sessions" })),
                request(4, "resources/read", json!({ "uri": "tape://stats" })),
                request(5, "resources/read", json!({ "uri": "tape://nope" })),
                request(6, "resources/read", json!({})),
            ],
        );

        let guide = &responses[0]["result"]["contents"][0];
        assert_eq!(guide["uri"], json!("tape://guide"));
        assert_eq!(guide["mimeType"], json!("text/markdown"));
        let guide_text = guide["text"].as_str().unwrap();
        assert!(guide_text.contains("tape_context"));
        assert!(guide_text.contains("tape_recall"));
        assert!(guide_text.contains("tape://rules"));

        let rules = &responses[1]["result"]["contents"][0];
        assert_eq!(rules["uri"], json!("tape://rules"));
        assert_eq!(rules["mimeType"], json!("text/plain"));
        let rules_text = rules["text"].as_str().unwrap();
        assert!(rules_text.contains("always check wrangler tail"));
        assert!(rules_text.contains("[glob: wrangler.toml]"));

        let sessions = &responses[2]["result"]["contents"][0];
        assert_eq!(sessions["uri"], json!("tape://sessions"));
        assert_eq!(sessions["mimeType"], json!("text/plain"));
        let sessions_text = sessions["text"].as_str().unwrap();
        assert!(sessions_text.contains(REPO));
        assert!(sessions_text.contains("pi"));

        let stats = &responses[3]["result"]["contents"][0];
        assert_eq!(stats["uri"], json!("tape://stats"));
        assert_eq!(stats["mimeType"], json!("application/json"));
        let stats_text = stats["text"].as_str().unwrap();
        assert!(!stats_text.contains("super-secret-ticket"));
        assert!(!stats_text.contains("AKIA_SECRET_TEST"));
        assert!(!stats_text.contains("SUPER_SECRET_KEY"));
        let parsed: Value = serde_json::from_str(stats_text).unwrap();
        assert_eq!(parsed["initialized"], json!(true));
        assert_eq!(parsed["sessions"], json!(1));
        assert_eq!(parsed["root_sessions"], json!(1));
        assert_eq!(parsed["messages"], json!(2));
        assert_eq!(parsed["active_notes"], json!(1));
        assert_eq!(parsed["edges"], json!(1));
        assert_eq!(parsed["harnesses"]["pi"], json!(1));
        assert_eq!(parsed["repos"], json!([REPO]));

        // Unknown URI -> -32002
        assert_eq!(responses[4]["error"]["code"], json!(-32002));
        assert!(responses[4]["error"]["message"]
            .as_str()
            .unwrap()
            .contains("tape://nope"));

        // Bad params -> -32602
        assert_eq!(responses[5]["error"]["code"], json!(-32602));
    }

    #[test]
    fn resources_read_handles_missing_and_corrupt_db_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        assert!(!config.db_path.exists());

        // Missing DB: returns empty snapshots and never creates the DB file.
        let responses = run_session(
            &config,
            &[
                request(1, "resources/read", json!({ "uri": "tape://rules" })),
                request(2, "resources/read", json!({ "uri": "tape://sessions" })),
                request(3, "resources/read", json!({ "uri": "tape://stats" })),
            ],
        );
        assert!(responses[0]["result"]["contents"][0]["text"]
            .as_str()
            .unwrap()
            .contains("not initialized"));
        assert!(responses[1]["result"]["contents"][0]["text"]
            .as_str()
            .unwrap()
            .contains("not initialized"));
        let stats: Value = serde_json::from_str(
            responses[2]["result"]["contents"][0]["text"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(stats["initialized"], json!(false));
        assert_eq!(stats["sessions"], json!(0));
        assert!(
            !config.db_path.exists(),
            "resources/read must never create a database file"
        );

        // Corrupt DB: returns -32603 JSON-RPC error without panicking or corrupting stdout.
        std::fs::write(&config.db_path, b"not a sqlite database").unwrap();
        let responses = run_session(
            &config,
            &[
                request(1, "resources/read", json!({ "uri": "tape://rules" })),
                request(2, "resources/read", json!({ "uri": "tape://sessions" })),
                request(3, "resources/read", json!({ "uri": "tape://stats" })),
            ],
        );
        for response in &responses {
            assert_eq!(response["error"]["code"], json!(-32603), "{response}");
            assert!(response.get("result").is_none());
        }
    }

    #[test]
    fn history_and_diagnose_tools_return_expected_output() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        seed_session(&config);
        {
            let db = Db::open(&config.db_path).unwrap();
            db.insert_edge(&EdgeRow {
                id: "e-hist-1".to_string(),
                src_id: "s1".to_string(),
                rel: "touched_file".to_string(),
                dst_id: "src/lib.rs".to_string(),
                scope: "personal".to_string(),
                author_id: "alice".to_string(),
                machine_id: "m1".to_string(),
                created_at: 1_700_000_000_300,
            })
            .unwrap();
            db.insert_edge(&EdgeRow {
                id: "e-diag-1".to_string(),
                src_id: "s1".to_string(),
                rel: "failed_cmd".to_string(),
                dst_id: "cargo test --locked".to_string(),
                scope: "personal".to_string(),
                author_id: "alice".to_string(),
                machine_id: "m1".to_string(),
                created_at: 1_700_000_000_400,
            })
            .unwrap();
            db.insert_message(&MessageRow {
                id: "m-fix".to_string(),
                session_id: "s1".to_string(),
                parent_id: None,
                role: "assistant".to_string(),
                content: "ran cargo update to refresh lockfile".to_string(),
                author_id: "alice".to_string(),
                machine_id: "m1".to_string(),
                timestamp: 1_700_000_000_500,
                meta: None,
            })
            .unwrap();
        }

        let responses = run_session(
            &config,
            &[
                request(
                    1,
                    "tools/call",
                    json!({
                        "name": "tape_history",
                        "arguments": { "file": "lib.rs", "no_sync": true }
                    }),
                ),
                request(
                    2,
                    "tools/call",
                    json!({
                        "name": "tape_diagnose",
                        "arguments": { "query": "locked", "no_sync": true }
                    }),
                ),
                request(
                    3,
                    "tools/call",
                    json!({
                        "name": "tape_history",
                        "arguments": { "no_sync": true }
                    }),
                ),
            ],
        );
        let hist_text = tool_text(&responses[0]);
        assert!(hist_text.contains("src/lib.rs"), "got: {hist_text}");
        let diag_text = tool_text(&responses[1]);
        assert!(
            diag_text.contains("cargo test --locked"),
            "got: {diag_text}"
        );
        assert!(
            diag_text.contains("ran cargo update to refresh lockfile"),
            "got: {diag_text}"
        );
        assert_eq!(responses[2]["result"]["isError"], json!(true));
    }

    #[test]
    fn tool_search_supports_roots_only_and_no_dedupe() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        let db = Db::open(&config.db_path).unwrap();

        let make_session = |id: &str, parent: Option<&str>| SessionRow {
            id: id.to_string(),
            parent_session_id: parent.map(str::to_string),
            root_session_id: parent.map(|_| "root-s".to_string()),
            parent_tool_call_id: None,
            agent_name: None,
            harness: "pi".to_string(),
            native_id: None,
            repo_slug: Some(REPO.to_string()),
            project_path: "/tmp/tape".to_string(),
            git_branch: Some("main".to_string()),
            author_id: "tester".to_string(),
            machine_id: "test-machine".to_string(),
            started_at: 1_700_000_000_000,
            meta: None,
            first_user_preview: None,
        };
        db.insert_session(&make_session("root-s", None)).unwrap();
        db.insert_session(&make_session("child-1", Some("root-s")))
            .unwrap();
        db.insert_session(&make_session("child-2", Some("root-s")))
            .unwrap();

        let insert_msg = |id: &str, sess: &str, content: &str, ts: i64| {
            db.insert_message(&crate::db::MessageRow {
                id: id.to_string(),
                session_id: sess.to_string(),
                parent_id: None,
                role: "user".to_string(),
                content: content.to_string(),
                author_id: "tester".to_string(),
                machine_id: "test-machine".to_string(),
                timestamp: ts,
                meta: None,
            })
            .unwrap();
        };
        insert_msg("m-root", "root-s", "mcpdedupe root message", 1);
        insert_msg("m-root-2", "root-s", "mcpdedupe root second", 2);
        insert_msg("m-c1", "child-1", "mcpdedupe child one message", 3);
        insert_msg("m-c2", "child-2", "mcpdedupe child two message", 4);
        db.insert_note(&NoteRow {
            id: "n-mcp".to_string(),
            content: "mcpdedupe pinned note".to_string(),
            scope: "personal".to_string(),
            repo_slug: Some(REPO.to_string()),
            source_msg_id: None,
            supersedes_id: None,
            is_tombstone: false,
            author_id: "tester".to_string(),
            machine_id: "test-machine".to_string(),
            created_at: 4,
            expires_at: None,
        })
        .unwrap();
        drop(db);

        let responses = run_session(
            &config,
            &[
                request(
                    1,
                    "tools/call",
                    json!({
                        "name": "tape_search",
                        "arguments": { "query": "mcpdedupe", "no_sync": true }
                    }),
                ),
                request(
                    2,
                    "tools/call",
                    json!({
                        "name": "tape_search",
                        "arguments": { "query": "mcpdedupe", "no_dedupe": true, "no_sync": true }
                    }),
                ),
                request(
                    3,
                    "tools/call",
                    json!({
                        "name": "tape_search",
                        "arguments": { "query": "mcpdedupe", "roots_only": true, "no_sync": true }
                    }),
                ),
                request(
                    4,
                    "tools/call",
                    json!({
                        "name": "tape_search",
                        "arguments": {
                            "query": "mcpdedupe",
                            "roots_only": true,
                            "no_dedupe": true,
                            "no_sync": true
                        }
                    }),
                ),
            ],
        );

        let default_text = responses[0]["result"]["content"][0]["text"]
            .as_str()
            .unwrap();
        assert_eq!(
            default_text.lines().count(),
            2,
            "default should dedupe tree + keep note: {default_text}"
        );
        assert!(default_text.contains("m-root"));
        assert!(default_text.contains("n-mcp"));

        let no_dedupe_text = responses[1]["result"]["content"][0]["text"]
            .as_str()
            .unwrap();
        assert_eq!(
            no_dedupe_text.lines().count(),
            5,
            "no_dedupe should return all 5 hits: {no_dedupe_text}"
        );

        let roots_text = responses[2]["result"]["content"][0]["text"]
            .as_str()
            .unwrap();
        assert_eq!(
            roots_text.lines().count(),
            2,
            "roots_only should dedupe root hits and keep note: {roots_text}"
        );
        assert!(roots_text.contains("m-root"));
        assert!(roots_text.contains("n-mcp"));
        assert!(!roots_text.contains("m-c1"));
        assert!(!roots_text.contains("m-c2"));

        let roots_all_text = responses[3]["result"]["content"][0]["text"]
            .as_str()
            .unwrap();
        assert_eq!(
            roots_all_text.lines().count(),
            3,
            "roots_only + no_dedupe should keep both root hits + note: {roots_all_text}"
        );
        assert!(roots_all_text.contains("m-root-2"));
        assert!(roots_all_text.contains("n-mcp"));
        assert!(!roots_all_text.contains("m-c1"));
        assert!(!roots_all_text.contains("m-c2"));
    }

    #[test]
    fn mcp_pin_ttl_and_notes_include_expired() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        let responses = run_session(
            &config,
            &[
                tool_call(
                    1,
                    "tape_pin",
                    json!({
                        "content": "temporary future rule",
                        "repo": REPO,
                        "ttl": "2d12h"
                    }),
                ),
                tool_call(
                    2,
                    "tape_pin",
                    json!({
                        "content": "already expired rule",
                        "repo": REPO,
                        "expires_at": "2020-01-01T00:00:00Z"
                    }),
                ),
                tool_call(
                    3,
                    "tape_pin",
                    json!({
                        "content": "bad mutually exclusive",
                        "repo": REPO,
                        "ttl": "1d",
                        "expires_at": "2026-12-28"
                    }),
                ),
                tool_call(4, "tape_notes", json!({ "repo": REPO })),
                tool_call(
                    5,
                    "tape_notes",
                    json!({ "repo": REPO, "include_expired": true }),
                ),
            ],
        );

        let pin_future = responses[0]["result"]["content"][0]["text"]
            .as_str()
            .unwrap();
        assert!(pin_future.contains("temporary future rule"), "{pin_future}");
        assert!(pin_future.contains("[expires: "), "{pin_future}");

        let pin_expired = responses[1]["result"]["content"][0]["text"]
            .as_str()
            .unwrap();
        assert!(
            pin_expired.contains("already expired rule"),
            "{pin_expired}"
        );
        assert!(
            pin_expired.contains("[expired: 2020-01-01 00:00Z]"),
            "{pin_expired}"
        );

        assert_eq!(responses[2]["result"]["isError"], json!(true));
        let err_text = responses[2]["result"]["content"][0]["text"]
            .as_str()
            .unwrap();
        assert!(err_text.contains("mutually exclusive"), "{err_text}");

        let active_notes = responses[3]["result"]["content"][0]["text"]
            .as_str()
            .unwrap();
        assert!(
            active_notes.contains("temporary future rule"),
            "{active_notes}"
        );
        assert!(
            !active_notes.contains("already expired rule"),
            "{active_notes}"
        );

        let all_notes = responses[4]["result"]["content"][0]["text"]
            .as_str()
            .unwrap();
        assert!(all_notes.contains("temporary future rule"), "{all_notes}");
        assert!(all_notes.contains("already expired rule"), "{all_notes}");
        assert!(
            all_notes.contains("[expired: 2020-01-01 00:00Z]"),
            "{all_notes}"
        );
    }
}
