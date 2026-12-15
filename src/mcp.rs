//! Built-in stdio MCP server (`tape mcp`).
//!
//! Newline-delimited JSON-RPC 2.0 over stdin/stdout, using only `serde_json`
//! plus synchronous `BufRead` / `Write`: no async runtime, no extra crates.
//!
//! `stdout` carries protocol frames and nothing else; ingest warnings and other
//! diagnostics go to stderr. Every response is followed by a flush so clients
//! that read line-by-line never wait on a buffer.
//!
//! The 12 tools mirror the CLI: `tape_context`, `tape_search`, `tape_get`,
//! `tape_list`, `tape_pin`, `tape_supersede`, `tape_unpin`, `tape_promote`,
//! `tape_notes`, `tape_sql`, `tape_sync`, `tape_link`.
//!
//! Error policy (MCP spec):
//!   * framing / method problems -> JSON-RPC errors (`-32700`, `-32601`,
//!     `-32602`),
//!   * tool argument and execution failures -> a **successful** JSON-RPC
//!     response whose result carries `"isError": true`, so the model can read
//!     the message and retry instead of the client treating it as transport
//!     failure.
//!
//! Read tools run the local incremental ingest first (the same
//! `adapters::sync_local_all` the CLI runs) unless the server was started with
//! `tape --no-sync mcp` or the call passes `"no_sync": true`.

use std::collections::HashMap;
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
use crate::db::{deterministic_id, Db, EdgeRow, ListSessionsFilter, NoteRow, SearchFilter};
use crate::format::{self, REL_LINKED_COMMIT};
use crate::sync::{self, SyncOptions};

/// Protocol revision spoken when the client does not ask for one.
pub const DEFAULT_PROTOCOL_VERSION: &str = "2024-11-05";

/// One-line instructions attached to `initialize`.
const INSTRUCTIONS: &str = "Local-first memory for coding agents. Call tape_context at \
session start or before editing files, tape_search to recall past sessions, and tape_pin to \
save durable rules.";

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
        "capabilities": { "tools": {} },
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
    let hits = db.search(&SearchFilter {
        query: args.required_str("query")?,
        include_tools: args.bool_or("tools", false)?,
        repo: args.optional_str("repo")?,
        author: args.optional_str("author")?,
        limit: Some(args.usize_or("limit", 20)?),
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

    let db = Db::open(&config.db_path)?;
    let repo_slug = if global {
        None
    } else {
        default_repo_slug(repo.as_deref())?
    };
    let scope = if team { "team" } else { "personal" };
    let mut note = new_note(config, &content, scope, repo_slug);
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

    let db = Db::open(&config.db_path)?;
    let old = resolve_note(&db, &old_id)?;
    let repo_slug = match repo {
        Some(repo) => Some(repo),
        None => old.repo_slug.clone(),
    };
    let scope = if team { "team" } else { old.scope.as_str() };
    let mut note = new_note(config, &content, scope, repo_slug);
    note.supersedes_id = Some(old.id.clone());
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
    let db = open_db(config, no_sync)?;
    let repo = args.optional_str("repo")?;
    let notes = db.list_active_notes(repo.as_deref())?;
    let mut edges_by_note: HashMap<String, Vec<EdgeRow>> = HashMap::new();
    for note in &notes {
        edges_by_note.insert(note.id.clone(), db.get_edges_for_src(&note.id)?);
    }
    Ok(format::render_notes(&notes, &edges_by_note))
}

fn tool_sql(args: &Args<'_>, config: &Config, default_no_sync: bool) -> Result<String> {
    let sql = args.required_str("sql")?;
    let no_sync = args.bool_or("no_sync", default_no_sync)?;

    // Open read-write first so a fresh machine gets the schema and the ingest
    // cursor tables, then drop the handle: `run_readonly_sql` opens its own
    // read-only connection and refuses anything SQLite reports as writable.
    let db = Db::open(&config.db_path)?;
    if !no_sync {
        adapters::sync_local_all(&db, config)?;
    }
    drop(db);

    let (columns, rows) = Db::run_readonly_sql(&config.db_path, &sql)?;
    Ok(format::render_sql_table(&columns, &rows))
}

fn tool_sync(args: &Args<'_>, config: &Config, default_no_sync: bool) -> Result<String> {
    let local = args.bool_or("local", false)?;
    let push = args.bool_or("push", false)?;
    let pull = args.bool_or("pull", false)?;
    let rules_only = args.bool_or("rules_only", false)?;
    let repo = args.optional_str("repo")?;
    let remote = args.optional_str("remote")?;
    let team = args.bool_or("team", false)?;

    let db = Db::open(&config.db_path)?;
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
            "description": "List every active rule with its scope, repository, glob and tool edges. Full ids are printed so they can feed tape_supersede / tape_unpin / tape_promote.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "repo": {
                        "type": "string",
                        "description": "Restrict to one repository plus global notes."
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
            "description": "Run one strictly read-only SQL query. Tables: sessions, messages, tool_calls, notes, edges, active_notes. Tool arguments are JSONB: tool_calls.args ->> '$.path'.",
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
        assert_eq!(init["result"]["capabilities"], json!({ "tools": {} }));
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
        assert_eq!(tools.len(), 12);

        let mut names: Vec<&str> = tools
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect();
        names.sort_unstable();
        assert_eq!(
            names,
            vec![
                "tape_context",
                "tape_get",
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
}
