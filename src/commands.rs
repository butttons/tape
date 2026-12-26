//! CLI surface for `tape`.
//!
//! Read commands (`list`, `search`, `get`, `sql`, `context`, `notes`) run the
//! local incremental ingest first unless `--no-sync` is passed, so "what did we
//! do" is fresh by default.
//!
//! Rules are append-only. `pin` writes a note plus `applies_to_*` edges,
//! `supersede` writes a new note that hides the old one, `unpin` writes a
//! tombstone and `promote` re-scopes a rule to the team. Nothing is updated or
//! deleted in place, which keeps multi-machine sync conflict-free.

use std::collections::{HashMap, HashSet};
use std::io::IsTerminal;
use std::path::PathBuf;

use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use serde_json::json;

use crate::adapters::{self, IngestContext};
use crate::config::{self, Config};
use crate::context::{self, ContextOptions};
use crate::db::{
    deterministic_id, new_uuid_v7, Db, DiagnoseFilter, EdgeRow, FileHistoryFilter, GetResult,
    ListSessionsFilter, NoteRow, PruneOptions, SearchFilter, DEFAULT_PRUNE_KEEP_BYTES,
    KIND_MESSAGE, KIND_NOTE, KIND_SESSION, KIND_TOOL_CALL,
};
use crate::format::{self, REL_APPLIES_TO_GLOB, REL_APPLIES_TO_TOOL, REL_LINKED_COMMIT};
use crate::guide;
use crate::sync::{self, SyncOptions};

#[derive(Debug, Parser)]
#[command(name = "tape", version, about = "Local-first memory for coding agents")]
pub struct Cli {
    /// Config file (default: ~/.config/tape/config.toml).
    #[arg(long, global = true, env = "TAPE_CONFIG_PATH", value_name = "PATH")]
    pub config: Option<PathBuf>,

    /// Database file (overrides config).
    #[arg(long, global = true, env = "TAPE_DB_PATH", value_name = "PATH")]
    pub db: Option<PathBuf>,

    /// Emit JSON instead of human-readable output.
    #[arg(long, global = true)]
    pub json: bool,

    /// Skip the automatic local sync that read commands run first.
    #[arg(long, global = true)]
    pub no_sync: bool,

    /// Disable output truncation when piped on `search`, `get`, and `list`.
    #[arg(long, global = true)]
    pub full: bool,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Create the database and print its path.
    Init,

    /// List sessions (roots by default).
    List {
        /// Repository slug, or its trailing segment.
        #[arg(long)]
        repo: Option<String>,
        /// Only sessions from this harness (`pi`, `claude-code`, `codex`).
        #[arg(long)]
        harness: Option<String>,
        /// Include child / subagent sessions.
        #[arg(long)]
        all: bool,
        /// Show one session tree (session id or prefix).
        #[arg(long, value_name = "ID")]
        tree: Option<String>,
        /// Maximum number of sessions.
        #[arg(long, default_value_t = 50)]
        limit: usize,
    },

    /// Full-text search over messages, notes and (optionally) tool output.
    Search {
        query: String,
        /// Also search tool outputs (`tool_outputs_fts`).
        #[arg(long)]
        tools: bool,
        /// Repository slug, or its trailing segment.
        #[arg(long)]
        repo: Option<String>,
        /// Only rows written by this author.
        #[arg(long)]
        author: Option<String>,
        /// Maximum number of hits.
        #[arg(long, default_value_t = 20)]
        limit: usize,
        /// Exclude message/tool hits from child/subagent sessions (notes still appear).
        #[arg(long)]
        roots_only: bool,
        /// Return all matching hits instead of deduplicating by session tree.
        #[arg(long)]
        no_dedupe: bool,
    },

    /// Show one item by exact id or unique prefix.
    Get {
        id: String,
        /// Number of messages of context on each side.
        #[arg(long, default_value_t = 0)]
        around: usize,
    },

    /// Show recent sessions that touched a file (via touched_file edges).
    History {
        /// File path, relative path, or suffix/substring to match.
        file: String,
        /// Repository slug, or its trailing segment.
        #[arg(long)]
        repo: Option<String>,
        /// Maximum number of sessions.
        #[arg(long, default_value_t = 10)]
        limit: usize,
    },

    /// Search past sessions that hit a similar error or failed command.
    Diagnose {
        /// Error text, command fragment, or diagnostic query.
        query: String,
        /// Repository slug, or its trailing segment.
        #[arg(long)]
        repo: Option<String>,
        /// Maximum number of sessions.
        #[arg(long, default_value_t = 8)]
        limit: usize,
    },

    /// Pin a rule (note) for this repo, optionally scoped to globs/tools.
    Pin {
        rule: String,
        /// Glob the rule applies to (repeatable).
        #[arg(long, value_name = "PAT")]
        glob: Vec<String>,
        /// Tool the rule applies to (repeatable).
        #[arg(long, value_name = "NAME")]
        tool: Vec<String>,
        /// Repository slug (default: detected from the current directory).
        #[arg(long)]
        repo: Option<String>,
        /// Store the rule globally (no repo).
        #[arg(long)]
        global: bool,
        /// Share the rule with the team bucket.
        #[arg(long)]
        team: bool,
        /// Message the rule was learned from (id or prefix).
        #[arg(long, value_name = "MSG_ID")]
        from: Option<String>,
        /// Relative lifetime before the rule expires (e.g. 30m, 12h, 2d, 1w, 2d12h).
        #[arg(long, value_name = "DURATION", conflicts_with = "expires")]
        ttl: Option<String>,
        /// Expiry date or timestamp (e.g. 2026-12-28 or 2026-12-28T12:00:00Z).
        #[arg(long, value_name = "DATE_OR_RFC3339", conflicts_with = "ttl")]
        expires: Option<String>,
    },

    /// Replace a rule with a new version (the old one stops applying).
    Supersede {
        old_id: String,
        new_rule: String,
        /// Replacement glob (repeatable); omitted means inherit the old edges.
        #[arg(long, value_name = "PAT")]
        glob: Vec<String>,
        /// Replacement tool (repeatable); omitted means inherit the old edges.
        #[arg(long, value_name = "NAME")]
        tool: Vec<String>,
        /// Repository slug (default: the old note's repo).
        #[arg(long)]
        repo: Option<String>,
        /// Promote the replacement to team scope.
        #[arg(long)]
        team: bool,
        /// Relative lifetime before the replacement expires (e.g. 30m, 12h, 2d, 1w, 2d12h).
        #[arg(long, value_name = "DURATION", conflicts_with = "expires")]
        ttl: Option<String>,
        /// Expiry date or timestamp (e.g. 2026-12-28 or 2026-12-28T12:00:00Z).
        #[arg(long, value_name = "DATE_OR_RFC3339", conflicts_with = "ttl")]
        expires: Option<String>,
    },

    /// Tombstone a rule so it stops applying.
    #[command(visible_alias = "rm", visible_alias = "delete")]
    Unpin { id: String },

    /// Promote a personal rule (and its edges) to team scope.
    Promote { id: String },

    /// Link a session to a git commit.
    Link { session_id: String, commit: String },

    /// Notes: durable, supersedable memory.
    Note {
        #[command(subcommand)]
        cmd: NoteCommand,
    },

    /// List active rules (notes).
    Notes {
        /// Repository slug, or its trailing segment.
        #[arg(long)]
        repo: Option<String>,
        /// Include expired rules (expires_at <= now).
        #[arg(long)]
        include_expired: bool,
    },

    /// Run a read-only SQL query against the database.
    Sql {
        sql: String,
        /// Do not truncate or collapse cell values in table output.
        #[arg(long)]
        no_truncate: bool,
    },

    /// Print a context block for an agent prompt.
    Context {
        /// Directory to resolve the repo from (default: current directory).
        #[arg(long, value_name = "PATH")]
        cwd: Option<PathBuf>,
        /// Changed files; matching glob rules are kept.
        #[arg(long, num_args = 1.., value_name = "PATH")]
        files: Vec<String>,
        /// Tools available this turn; matching tool rules are kept.
        #[arg(long, num_args = 1.., value_name = "NAME")]
        tools: Vec<String>,
        /// Repository slug (default: detected from --cwd).
        #[arg(long)]
        repo: Option<String>,
        /// Focus on one session transcript (id or prefix).
        #[arg(long, value_name = "ID")]
        session: Option<String>,
        /// Focus on matching history (FTS).
        #[arg(long)]
        query: Option<String>,
        /// Maximum number of sessions / hits (or rules with --hook / --rules-only).
        #[arg(long, default_value_t = 20)]
        limit: usize,
        /// Include tool calls from the focused session.
        #[arg(long)]
        include_tools: bool,
        /// Only emit matching active pinned rules (skip sessions/queries).
        #[arg(long)]
        rules_only: bool,
        /// Only emit glob- or tool-scoped rules that actively matched `--files`/`--tools`.
        #[arg(long)]
        scoped_only: bool,
        /// Just-in-time `PreToolUse` hook mode: implies `--rules-only` + `--scoped-only`,
        /// reads hook JSON from stdin non-blockingly, and dedupes emitted rules per session.
        #[arg(long)]
        pre_tool_use: bool,
        /// Session id used to dedupe emitted rules (each rule fires at most once per session).
        #[arg(long, value_name = "ID")]
        dedupe_session: Option<String>,
        /// Fast, fail-safe session-start hook output format.
        #[arg(long, value_enum, value_name = "FORMAT")]
        hook: Option<context::HookFormat>,
    },

    /// Show sync status (outbound push and inbound pull %) across remotes and projects.
    Status {
        /// Filter inbound projects by substring (e.g. `zapify`).
        #[arg(long)]
        repo: Option<String>,
        /// Restrict to one remote name.
        #[arg(long)]
        remote: Option<String>,
    },

    /// Ingest local transcripts and/or sync with remotes.
    Sync {
        /// Only run local ingest.
        #[arg(long)]
        local: bool,
        /// Upload new local rows.
        #[arg(long)]
        push: bool,
        /// Download new remote rows.
        #[arg(long)]
        pull: bool,
        /// Only sync rules (notes + edges), no transcripts.
        #[arg(long)]
        rules_only: bool,
        /// Restrict the sync to one repository.
        #[arg(long)]
        repo: Option<String>,
        /// Restrict the sync to one remote name.
        #[arg(long)]
        remote: Option<String>,
        /// Only use team remotes.
        #[arg(long)]
        team: bool,
    },

    /// Share one session to a remote.
    Share {
        session_id: String,
        /// Remote name (default: the first personal remote).
        #[arg(long)]
        remote: Option<String>,
    },

    /// Ingest a transcript from stdin.
    Ingest {
        #[arg(long, default_value = "generic")]
        harness: String,
        /// Accepted for compatibility; stdin is always read.
        #[arg(long)]
        stdin: bool,
    },

    /// Reclaim disk space by pruning or retroactively capping tool outputs.
    Prune {
        /// Age threshold (e.g. `30d`, `14d`, `7d`, `12h`; default: `30d`).
        #[arg(long, default_value = "30d", value_name = "DURATION")]
        older_than: String,
        /// Prune `tool_calls.output` older than `--older-than` (outputs > 1 KiB).
        #[arg(long)]
        tool_outputs: bool,
        /// Retroactively cap any `tool_calls.output` larger than N bytes regardless of age.
        #[arg(long, value_name = "N")]
        max_output_bytes: Option<usize>,
        /// Report affected rows and estimated savings without modifying the database.
        #[arg(long)]
        dry_run: bool,
        /// Run `VACUUM` and `PRAGMA wal_checkpoint(TRUNCATE)` after pruning.
        #[arg(long)]
        vacuum: bool,
    },

    /// Manage sync remotes.
    Remote {
        #[command(subcommand)]
        command: RemoteCommand,
    },

    /// Run the background Iroh P2P sync daemon.
    Daemon {
        /// Periodic sync interval in seconds.
        #[arg(long, default_value_t = 30)]
        interval: u64,
    },

    /// Start the stdio MCP server for coding agents.
    Mcp,

    /// Print an offline cheat sheet (topics: overview, search, notes, context, sync, mcp, list).
    Guide {
        /// Optional topic (`overview`, `search`, `notes`, `context`, `sync`, `mcp`, `list`).
        topic: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
pub enum RemoteCommand {
    /// Create a new Iroh P2P document namespace and print its shareable `iroh://` endpoint.
    InitIroh,
}

#[derive(Debug, Subcommand)]
pub enum NoteCommand {
    /// Add a note.
    Add {
        content: String,
        /// `personal` (default) or `team`.
        #[arg(long, default_value = "personal")]
        scope: String,
        /// Repository slug (default: none, i.e. global).
        #[arg(long)]
        repo: Option<String>,
    },
    /// List active notes.
    List {
        /// Repository slug, or its trailing segment.
        #[arg(long)]
        repo: Option<String>,
    },
}

pub fn run() -> Result<()> {
    let cli = Cli::parse();
    let config = Config::load(cli.config.as_deref(), cli.db.as_deref())?;
    dispatch(&cli, &config)
}

/// Execute one parsed command against a loaded config.
///
/// Kept separate from [`run`] so tests can drive the CLI without touching the
/// user's real config or transcript directories.
pub fn dispatch(cli: &Cli, config: &Config) -> Result<()> {
    let json = cli.json;
    let no_sync = cli.no_sync;
    let full = cli.full;
    let piped = !std::io::stdout().is_terminal();

    match &cli.command {
        Command::Init => {
            let db = Db::open(&config.db_path)?;
            drop(db);
            let config_path = cli
                .config
                .clone()
                .unwrap_or_else(config::default_config_path);
            if json {
                println!(
                    "{}",
                    format::to_json(&json!({
                        "db_path": config.db_path,
                        "config_path": config_path,
                    }))?
                );
            } else {
                println!("{}", config.db_path.display());
                if !config_path.exists() {
                    eprintln!(
                        "config: {} (not found, defaults in use)",
                        config_path.display()
                    );
                }
            }
        }

        Command::List {
            repo,
            harness,
            all,
            tree,
            limit,
        } => {
            let db = open_db(config, no_sync)?;
            let sessions = db.list_sessions(&ListSessionsFilter {
                repo: repo.clone(),
                harness: harness.clone(),
                all: *all,
                tree_session_id: tree.clone(),
                limit: Some(*limit),
            })?;
            if json {
                println!("{}", format::to_json(&sessions)?);
            } else if sessions.is_empty() {
                println!("no sessions — try: tape list --all --limit 10 (or: tape sync --local; tape guide list)");
            } else {
                let rendered = if tree.is_some() {
                    format::render_session_tree(&sessions)
                } else if piped {
                    format::render_sessions_compact(&sessions)
                } else {
                    format::render_sessions(&sessions)
                };
                println!("{}", maybe_bound(&rendered, piped, full));
            }
        }

        Command::Search {
            query,
            tools,
            repo,
            author,
            limit,
            roots_only,
            no_dedupe,
        } => {
            let db = open_db(config, no_sync)?;
            let hits = db.search(&SearchFilter {
                query: query.clone(),
                include_tools: *tools,
                repo: repo.clone(),
                author: author.clone(),
                limit: Some(*limit),
                roots_only: *roots_only,
                dedupe_trees: !*no_dedupe,
            })?;
            if json {
                println!("{}", format::to_json(&hits)?);
            } else if hits.is_empty() {
                if *tools {
                    println!("no results — try: tape list --limit 10 (or: tape guide search)");
                } else {
                    println!(
                        "no results — try: tape search \"{query}\" --tools (or: tape list --limit 10; tape guide search)"
                    );
                }
            } else {
                let rendered = format::render_search_hits(&hits);
                println!("{}", maybe_bound(&rendered, piped, full));
            }
        }

        Command::Get { id, around } => {
            let db = open_db(config, no_sync)?;
            let Some(result) = db.get_by_id(id, *around)? else {
                bail!(
                    "no item matching id or prefix {id}\nTry: tape list --limit 10  |  tape search \"{id}\"  |  tape guide search"
                );
            };
            if json {
                println!("{}", format::to_json(&result)?);
            } else {
                let rendered = render_get_with_options(&result, full);
                println!("{}", maybe_bound(&rendered, piped, full));
            }
        }

        Command::History { file, repo, limit } => {
            let db = open_db(config, no_sync)?;
            let entries = db.file_history(&FileHistoryFilter {
                file: file.clone(),
                repo: repo.clone(),
                limit: Some(*limit),
            })?;
            if json {
                println!("{}", format::to_json(&entries)?);
            } else if entries.is_empty() {
                println!(
                    "no matching sessions — try: tape list --limit 10 (or: tape guide search)"
                );
            } else {
                println!("{}", format::render_file_history(&entries));
            }
        }

        Command::Diagnose { query, repo, limit } => {
            let db = open_db(config, no_sync)?;
            let entries = db.diagnose(&DiagnoseFilter {
                query: query.clone(),
                repo: repo.clone(),
                limit: Some(*limit),
            })?;
            if json {
                println!("{}", format::to_json(&entries)?);
            } else if entries.is_empty() {
                println!(
                    "no matching errors — try: tape search \"{query}\" --tools (or: tape guide search)"
                );
            } else {
                println!("{}", format::render_diagnose_entries(&entries));
            }
        }

        Command::Pin {
            rule,
            glob,
            tool,
            repo,
            global,
            team,
            from,
            ttl,
            expires,
        } => {
            let db = Db::open(&config.db_path)?;
            let repo_slug = if *global {
                None
            } else {
                default_repo_slug(repo.as_deref())?
            };
            let scope = if *team { "team" } else { "personal" };
            let now_ms = chrono::Utc::now().timestamp_millis();
            let expires_at = resolve_expires_at(ttl.as_deref(), expires.as_deref(), now_ms)?;
            let mut note = new_note(config, rule, scope, repo_slug);
            note.expires_at = expires_at;
            note.source_msg_id = match from.as_deref() {
                Some(id) => Some(resolve_source_msg(&db, id)?),
                None => None,
            };
            db.insert_note(&note)?;
            let edges = insert_rule_edges(&db, config, &note, glob, tool)?;
            emit_note(&note, &edges, json)?;
        }

        Command::Supersede {
            old_id,
            new_rule,
            glob,
            tool,
            repo,
            team,
            ttl,
            expires,
        } => {
            let db = Db::open(&config.db_path)?;
            let old = resolve_note(&db, old_id)?;
            let repo_slug = match repo {
                Some(repo) if !repo.trim().is_empty() => Some(repo.trim().to_string()),
                _ => old.repo_slug.clone(),
            };
            let scope = if *team { "team" } else { old.scope.as_str() };
            let now_ms = chrono::Utc::now().timestamp_millis();
            let expires_at = resolve_expires_at(ttl.as_deref(), expires.as_deref(), now_ms)?;
            let mut note = new_note(config, new_rule, scope, repo_slug);
            note.supersedes_id = Some(old.id.clone());
            note.expires_at = expires_at;
            db.insert_note(&note)?;
            let edges = if glob.is_empty() && tool.is_empty() {
                carry_forward_edges(&db, config, &note, &old)?
            } else {
                insert_rule_edges(&db, config, &note, glob, tool)?
            };
            emit_note(&note, &edges, json)?;
        }

        Command::Unpin { id } => {
            let db = Db::open(&config.db_path)?;
            let old = resolve_note(&db, id)?;
            let mut tombstone = new_note(config, "", &old.scope, old.repo_slug.clone());
            tombstone.supersedes_id = Some(old.id.clone());
            tombstone.is_tombstone = true;
            db.insert_note(&tombstone)?;
            if json {
                emit_note(&tombstone, &[], json)?;
            } else {
                // Full ids: UUIDv7 prefixes collide within one millisecond.
                println!("unpinned {} (tombstone {})", old.id, tombstone.id);
            }
        }

        Command::Promote { id } => {
            let db = Db::open(&config.db_path)?;
            let old = resolve_note(&db, id)?;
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
            let globs = edge_targets(&old_edges, REL_APPLIES_TO_GLOB);
            let tools = edge_targets(&old_edges, REL_APPLIES_TO_TOOL);
            let edges = insert_rule_edges(&db, config, &note, &globs, &tools)?;
            emit_note(&note, &edges, json)?;
        }

        Command::Link { session_id, commit } => {
            let db = Db::open(&config.db_path)?;
            let session_id = resolve_session_id(&db, session_id)?;
            let commit = commit.trim();
            if commit.is_empty() {
                bail!("commit sha cannot be empty");
            }
            let edge = EdgeRow {
                id: deterministic_id(
                    "edge",
                    &format!("{REL_LINKED_COMMIT}:{session_id}:{commit}"),
                ),
                src_id: session_id,
                rel: REL_LINKED_COMMIT.to_string(),
                dst_id: commit.to_string(),
                scope: "personal".to_string(),
                author_id: config.author_id.clone(),
                machine_id: config.machine_id.clone(),
                created_at: chrono::Utc::now().timestamp_millis(),
            };
            db.insert_edge(&edge)?;
            if json {
                println!("{}", format::to_json(&edge)?);
            } else {
                println!(
                    "linked {} -> {}",
                    format::short_id(&edge.src_id),
                    edge.dst_id
                );
            }
        }

        Command::Note { cmd } => {
            let db = open_db(config, no_sync)?;
            match cmd {
                NoteCommand::Add {
                    content,
                    scope,
                    repo,
                } => {
                    let note = new_note(config, content, scope, repo.clone());
                    db.insert_note(&note)?;
                    if json {
                        println!("{}", format::to_json(&note)?);
                    } else {
                        println!("{}", note.id);
                    }
                }
                NoteCommand::List { repo } => {
                    emit_notes(&db, repo.as_deref(), false, json)?;
                }
            }
        }

        Command::Notes {
            repo,
            include_expired,
        } => {
            let db = open_db(config, no_sync)?;
            emit_notes(&db, repo.as_deref(), *include_expired, json)?;
        }

        Command::Sql { sql, no_truncate } => {
            if !no_sync {
                let db = Db::open(&config.db_path)?
                    .with_max_tool_output_bytes(config.ingest.max_tool_output_bytes);
                adapters::sync_local_all(&db, config)?;
                drop(db);
            }
            let (columns, rows) = Db::run_readonly_sql(&config.db_path, sql)?;
            if json {
                println!("{}", format::render_sql_json(&columns, &rows)?);
            } else {
                println!(
                    "{}",
                    format::render_sql_table_full(&columns, &rows, *no_truncate)
                );
            }
        }

        Command::Context {
            cwd,
            files,
            tools,
            repo,
            session,
            query,
            limit,
            include_tools,
            rules_only,
            scoped_only,
            pre_tool_use,
            dedupe_session,
            hook,
        } => {
            let stdin_hook = if *pre_tool_use {
                context::read_pre_tool_use_from_stdin()
            } else {
                None
            };
            let mut merged_files = files.clone();
            let mut merged_tools = tools.clone();
            let mut hook_cwd = cwd.clone();
            let mut effective_dedupe_session = dedupe_session.clone();
            if let Some(payload) = stdin_hook {
                if hook_cwd.is_none() {
                    hook_cwd = payload.cwd;
                }
                for f in payload.files {
                    if !merged_files.contains(&f) {
                        merged_files.push(f);
                    }
                }
                for t in payload.tools {
                    if !merged_tools.contains(&t) {
                        merged_tools.push(t);
                    }
                }
                if effective_dedupe_session.is_none() {
                    effective_dedupe_session = payload.session_id;
                }
            }
            let effective_rules_only = *rules_only || *pre_tool_use;
            let effective_scoped_only = *scoped_only || *pre_tool_use;

            if let Some(hook_format) = hook {
                let empty = context::format_hook_output(&[], *hook_format, *limit);
                if !config.db_path.exists() {
                    if !empty.is_empty() {
                        println!("{empty}");
                    }
                    return Ok(());
                }
                let Ok(db) = Db::open(&config.db_path) else {
                    if !empty.is_empty() {
                        println!("{empty}");
                    }
                    return Ok(());
                };
                let resolved_cwd = hook_cwd
                    .or_else(|| {
                        if !*pre_tool_use && repo.is_none() {
                            context::read_hook_cwd_from_stdin()
                        } else {
                            None
                        }
                    })
                    .or_else(|| std::env::current_dir().ok());
                let Ok(report) = context::resolve_context(
                    &db,
                    &ContextOptions {
                        repo: repo.clone(),
                        session_id: None,
                        query: None,
                        limit: *limit,
                        include_tools: false,
                        cwd: resolved_cwd,
                        files: merged_files,
                        tools: merged_tools,
                        rules_only: true,
                        scoped_only: effective_scoped_only,
                    },
                ) else {
                    if !empty.is_empty() {
                        println!("{empty}");
                    }
                    return Ok(());
                };
                let rules = if *pre_tool_use || effective_dedupe_session.is_some() {
                    context::filter_unseen_rules(report.rules, effective_dedupe_session.as_deref())
                } else {
                    report.rules
                };
                let out = context::format_hook_output(&rules, *hook_format, *limit);
                if !out.is_empty() {
                    println!("{out}");
                }
                return Ok(());
            }

            let db = open_db(config, no_sync)?;
            let resolved_cwd = hook_cwd.or_else(|| std::env::current_dir().ok());
            let mut report = context::resolve_context(
                &db,
                &ContextOptions {
                    repo: repo.clone(),
                    session_id: session.clone(),
                    query: query.clone(),
                    limit: *limit,
                    include_tools: *include_tools,
                    cwd: resolved_cwd,
                    files: merged_files,
                    tools: merged_tools,
                    rules_only: effective_rules_only,
                    scoped_only: effective_scoped_only,
                },
            )?;
            if *pre_tool_use || effective_dedupe_session.is_some() {
                report.rules =
                    context::filter_unseen_rules(report.rules, effective_dedupe_session.as_deref());
                if report.rules.is_empty() && effective_rules_only {
                    report.text.clear();
                } else if effective_rules_only {
                    let mut text = String::from("## rules (active notes)\n");
                    text.push_str(&format::render_context_rules(&report));
                    report.text = text.trim_end().to_string();
                }
            }
            if json {
                println!("{}", format::to_json(&report)?);
            } else if !report.text.is_empty() {
                println!("{}", report.text);
            }
        }

        Command::Status { repo, remote } => {
            let db = Db::open(&config.db_path)?;
            let report =
                sync::status::collect_status(&db, config, repo.as_deref(), remote.as_deref())?;
            if json {
                println!("{}", format::to_json(&report)?);
            } else {
                println!("{}", sync::status::render_status(&report));
            }
        }

        Command::Sync {
            local,
            push,
            pull,
            rules_only,
            repo,
            remote,
            team,
        } => {
            let db = Db::open(&config.db_path)?
                .with_max_tool_output_bytes(config.ingest.max_tool_output_bytes);
            let (do_local, do_remote) = sync_plan(
                *local,
                *push,
                *pull,
                *rules_only,
                no_sync,
                !config.remotes.is_empty(),
            );

            let mut opts = SyncOptions {
                local: do_local,
                push: *push,
                pull: *pull,
                rules_only: *rules_only,
                repo: repo.clone(),
                remote: remote.clone(),
                team: *team,
            };
            // Bare `tape sync` (and rules-only) means both directions.
            if do_remote && !opts.push && !opts.pull {
                opts.push = true;
                opts.pull = true;
            }

            let mut payload = serde_json::Map::new();
            if do_local {
                let stats = adapters::sync_local_all(&db, config)?;
                if !json {
                    println!(
                        "local: {} files scanned, {} updated, {} sessions, {} messages, {} tool calls, {} edges",
                        stats.files_scanned,
                        stats.files_updated,
                        stats.sessions_added,
                        stats.messages_added,
                        stats.tool_calls_added,
                        stats.edges_added
                    );
                }
                payload.insert("local".to_string(), json!(stats));
            }
            if do_remote {
                let reports = sync::run_remote_sync(&db, config, &opts)?;
                if !json {
                    for report in &reports {
                        println!(
                            "{}: pushed {} segments / {} rows, pulled {} segments / {} rows",
                            report.remote,
                            report.pushed_segments,
                            report.pushed_rows,
                            report.pulled_segments,
                            report.pulled_rows
                        );
                    }
                }
                payload.insert("remotes".to_string(), json!(reports));
            }
            if json {
                println!("{}", format::to_json(&payload)?);
            }
        }

        Command::Share { session_id, remote } => {
            let db = Db::open(&config.db_path)?;
            let session_id = resolve_session_id(&db, session_id)?;
            let report = sync::share_session(&db, config, &session_id, remote.as_deref())?;
            if json {
                println!("{}", format::to_json(&report)?);
            } else {
                println!(
                    "shared {}: {} segments / {} rows",
                    report.remote, report.pushed_segments, report.pushed_rows
                );
            }
        }

        Command::Ingest { harness, .. } => {
            let db = Db::open(&config.db_path)?
                .with_max_tool_output_bytes(config.ingest.max_tool_output_bytes);
            let ctx = IngestContext::from_config(config);
            let input = std::io::stdin();
            let stats = adapters::ingest_stdin(&db, harness, input.lock(), &ctx)?;
            if json {
                println!("{}", format::to_json(&stats)?);
            } else {
                println!(
                    "{} sessions, {} messages, {} tool calls, {} edges",
                    stats.sessions_added,
                    stats.messages_added,
                    stats.tool_calls_added,
                    stats.edges_added
                );
            }
        }

        Command::Prune {
            older_than,
            tool_outputs,
            max_output_bytes,
            dry_run,
            vacuum,
        } => {
            if !tool_outputs && max_output_bytes.is_none() {
                bail!("specify at least one of --tool-outputs or --max-output-bytes");
            }
            let age_ms = parse_duration_ms(older_than)?;
            let cutoff_ms = chrono::Utc::now().timestamp_millis().saturating_sub(age_ms);
            let db = Db::open(&config.db_path)?;
            let mut report = db.prune_tool_outputs(&PruneOptions {
                cutoff_ms,
                tool_outputs: *tool_outputs,
                keep_small_bytes: DEFAULT_PRUNE_KEEP_BYTES,
                max_output_bytes: *max_output_bytes,
                dry_run: *dry_run,
            })?;
            if *vacuum && !*dry_run {
                db.vacuum_and_checkpoint()?;
                report.vacuumed = true;
            }
            if json {
                println!("{}", format::to_json(&report)?);
            } else {
                let mb = report.bytes_reclaimed as f64 / (1024.0 * 1024.0);
                let verb = if report.dry_run {
                    "would reclaim"
                } else {
                    "reclaimed"
                };
                let mut msg = format!(
                    "{}: pruned {} rows, capped {} rows, {verb} {mb:.2} MB ({} bytes)",
                    if report.dry_run { "dry-run" } else { "pruned" },
                    report.pruned_rows,
                    report.capped_rows,
                    report.bytes_reclaimed
                );
                if report.vacuumed {
                    msg.push_str(", vacuumed");
                }
                println!("{msg}");
            }
        }

        Command::Remote { command } => match command {
            RemoteCommand::InitIroh => {
                #[cfg(feature = "iroh")]
                {
                    let data_dir = sync::iroh_store::default_iroh_dir(&config.db_path);
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .context("building tokio runtime for iroh init")?;
                    let endpoint = runtime.block_on(async {
                        #[cfg(unix)]
                        if let Some(ep) =
                            sync::daemon::DaemonClient::try_init_doc(&data_dir).await?
                        {
                            return Ok(ep);
                        }
                        sync::iroh_store::IrohStore::init_doc(&data_dir).await
                    })?;
                    if json {
                        println!("{}", format::to_json(&json!({ "endpoint": endpoint }))?);
                    } else {
                        println!("{endpoint}");
                        eprintln!(
                            "\nAdd to your config.toml:\n\n[remotes.team]\nkind = \"team\"\nendpoint = \"{endpoint}\""
                        );
                    }
                }
                #[cfg(not(feature = "iroh"))]
                {
                    bail!("tape-cli was built without the `iroh` feature");
                }
            }
        },

        Command::Daemon { interval } => {
            #[cfg(all(feature = "iroh", unix))]
            {
                sync::daemon::run_daemon(config, *interval)?;
            }
            #[cfg(not(all(feature = "iroh", unix)))]
            {
                let _ = interval;
                bail!("tape daemon requires Unix and the `iroh` Cargo feature");
            }
        }

        Command::Mcp => {
            crate::mcp::serve(config, no_sync)?;
        }

        Command::Guide { topic } => {
            let (resolved, content) = guide::render(topic.as_deref())?;
            if json {
                println!(
                    "{}",
                    format::to_json(&json!({
                        "topic": resolved,
                        "topics": guide::TOPICS,
                        "content": content,
                    }))?
                );
            } else {
                println!("{content}");
            }
        }
    }

    Ok(())
}

fn maybe_bound(rendered: &str, piped: bool, full: bool) -> String {
    if piped && !full {
        format::bound_output(
            rendered,
            format::DEFAULT_PIPED_MAX_LINES,
            format::DEFAULT_PIPED_MAX_CHARS,
        )
    } else {
        rendered.to_string()
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Open the database and, unless `--no-sync` was passed, run the automatic
/// local incremental ingest first.
pub(crate) fn open_db(config: &Config, no_sync: bool) -> Result<Db> {
    let db =
        Db::open(&config.db_path)?.with_max_tool_output_bytes(config.ingest.max_tool_output_bytes);
    if !no_sync {
        adapters::sync_local_all(&db, config)?;
    }
    Ok(db)
}

/// Parse a human duration string such as `30d`, `12h`, `45m`, `2w`, `60s`,
/// or compound forms such as `2d12h` or `1w2d3h4m5s` into milliseconds.
pub(crate) fn parse_duration_ms(raw: &str) -> Result<i64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("duration cannot be empty (expected e.g. 30m, 12h, 2d, 1w, 2d12h)");
    }
    let bytes = trimmed.as_bytes();
    let mut i = 0;
    let mut total_ms: i64 = 0;
    let mut parsed_any = false;

    while i < bytes.len() {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        if bytes[i] == b'-' {
            bail!(
                "duration cannot be negative: '{trimmed}' (expected e.g. 30m, 12h, 2d, 1w, 2d12h)"
            );
        }
        let num_start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == num_start {
            bail!("invalid duration '{trimmed}' (expected e.g. 30m, 12h, 2d, 1w, 2d12h)");
        }
        let value: i64 = trimmed[num_start..i].parse().with_context(|| {
            format!("invalid duration '{trimmed}' (expected e.g. 30m, 12h, 2d, 1w, 2d12h)")
        })?;
        let unit_start = i;
        while i < bytes.len() && bytes[i].is_ascii_alphabetic() {
            i += 1;
        }
        let unit = trimmed[unit_start..i].to_ascii_lowercase();
        let unit_ms: i64 = match unit.as_str() {
            "s" | "sec" | "secs" => 1_000,
            "m" | "min" | "mins" => 60 * 1_000,
            "h" | "hr" | "hrs" => 3_600 * 1_000,
            "d" | "day" | "days" => 86_400 * 1_000,
            "w" | "week" | "weeks" => 7 * 86_400 * 1_000,
            other => {
                bail!("unsupported duration unit '{other}' in '{trimmed}' (use s, m, h, d, or w; e.g. 30m, 12h, 2d12h)")
            }
        };
        let part_ms = value
            .checked_mul(unit_ms)
            .with_context(|| format!("duration overflow: '{trimmed}'"))?;
        total_ms = total_ms
            .checked_add(part_ms)
            .with_context(|| format!("duration overflow: '{trimmed}'"))?;
        parsed_any = true;
    }

    if !parsed_any {
        bail!("invalid duration '{trimmed}' (expected e.g. 30m, 12h, 2d, 1w, 2d12h)");
    }
    Ok(total_ms)
}

/// Parse an absolute expiry date (`YYYY-MM-DD`, end-of-day UTC) or RFC3339
/// timestamp into Unix epoch milliseconds.
pub(crate) fn parse_expires_at(raw: &str) -> Result<i64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("expiry cannot be empty (expected YYYY-MM-DD or RFC3339, e.g. 2026-12-28 or 2026-12-28T12:00:00Z)");
    }
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(trimmed) {
        return Ok(dt.timestamp_millis());
    }
    if let Ok(date) = chrono::NaiveDate::parse_from_str(trimmed, "%Y-%m-%d") {
        let dt = date
            .and_hms_milli_opt(23, 59, 59, 999)
            .context("invalid date")?
            .and_utc();
        return Ok(dt.timestamp_millis());
    }
    bail!(
        "invalid expiry '{trimmed}' (expected YYYY-MM-DD or RFC3339 timestamp, e.g. 2026-12-28 or 2026-12-28T12:00:00Z)"
    )
}

/// Resolve mutually exclusive `--ttl` / `--expires` inputs into an optional
/// Unix epoch millisecond expiry timestamp.
pub(crate) fn resolve_expires_at(
    ttl: Option<&str>,
    expires: Option<&str>,
    now_ms: i64,
) -> Result<Option<i64>> {
    match (ttl, expires) {
        (Some(_), Some(_)) => bail!(
            "--ttl and --expires are mutually exclusive — pass only one (e.g. --ttl 2d12h OR --expires 2026-12-28)"
        ),
        (Some(raw), None) => {
            let ms = parse_duration_ms(raw)?;
            if ms <= 0 {
                bail!("--ttl must be greater than 0 (e.g. 30m, 12h, 2d, 1w, 2d12h)");
            }
            let ts = now_ms
                .checked_add(ms)
                .with_context(|| format!("--ttl overflow: '{raw}'"))?;
            Ok(Some(ts))
        }
        (None, Some(raw)) => Ok(Some(parse_expires_at(raw)?)),
        (None, None) => Ok(None),
    }
}

/// Decide what `tape sync` should do: `(run_local_ingest, run_remote_sync)`.
///
/// * no flags: local ingest, plus remotes when any are configured;
/// * `--local`: local ingest only;
/// * `--push`: ingest first (unless `--no-sync` / `--rules-only`) then push;
/// * `--pull`: pull only;
/// * `--rules-only`: notes/edges only, skipping local ingest unless `--local`.
pub(crate) fn sync_plan(
    local: bool,
    push: bool,
    pull: bool,
    rules_only: bool,
    no_sync: bool,
    has_remotes: bool,
) -> (bool, bool) {
    let explicit = local || push || pull || rules_only;
    let do_local = if rules_only {
        local
    } else if push || pull || local {
        local || (push && !no_sync)
    } else {
        !no_sync
    };
    let do_remote = if explicit {
        rules_only || push || pull
    } else {
        has_remotes
    };
    (do_local, do_remote)
}

/// Build an unsigned note row stamped with this machine's identity.
pub(crate) fn new_note(
    config: &Config,
    content: &str,
    scope: &str,
    repo_slug: Option<String>,
) -> NoteRow {
    NoteRow {
        id: new_uuid_v7(),
        content: content.to_string(),
        scope: scope.to_string(),
        repo_slug,
        source_msg_id: None,
        supersedes_id: None,
        is_tombstone: false,
        author_id: config.author_id.clone(),
        machine_id: config.machine_id.clone(),
        created_at: chrono::Utc::now().timestamp_millis(),
        expires_at: None,
    }
}

/// Attach `applies_to_glob` / `applies_to_tool` edges to `note`.
///
/// Duplicate targets (the same `--glob` repeated) are inserted once.
pub(crate) fn insert_rule_edges(
    db: &Db,
    config: &Config,
    note: &NoteRow,
    globs: &[String],
    tools: &[String],
) -> Result<Vec<EdgeRow>> {
    let mut edges = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    for (rel, targets) in [(REL_APPLIES_TO_GLOB, globs), (REL_APPLIES_TO_TOOL, tools)] {
        for dst in targets {
            if !seen.insert(format!("{rel}:{dst}")) {
                continue;
            }
            let edge = EdgeRow {
                id: deterministic_id("edge", &format!("{}:{rel}:{dst}", note.id)),
                src_id: note.id.clone(),
                rel: rel.to_string(),
                dst_id: dst.clone(),
                scope: note.scope.clone(),
                author_id: config.author_id.clone(),
                machine_id: config.machine_id.clone(),
                created_at: note.created_at,
            };
            db.insert_edge(&edge)?;
            edges.push(edge);
        }
    }
    Ok(edges)
}

/// Copy the `applies_to_*` edges of `old` onto `note`.
pub(crate) fn carry_forward_edges(
    db: &Db,
    config: &Config,
    note: &NoteRow,
    old: &NoteRow,
) -> Result<Vec<EdgeRow>> {
    let old_edges = db.get_edges_for_src(&old.id)?;
    let globs = edge_targets(&old_edges, REL_APPLIES_TO_GLOB);
    let tools = edge_targets(&old_edges, REL_APPLIES_TO_TOOL);
    insert_rule_edges(db, config, note, &globs, &tools)
}

fn edge_targets(edges: &[EdgeRow], rel: &str) -> Vec<String> {
    edges
        .iter()
        .filter(|edge| edge.rel == rel)
        .map(|edge| edge.dst_id.clone())
        .collect()
}

/// Resolve a note by exact id or unique id prefix.
pub(crate) fn resolve_note(db: &Db, id: &str) -> Result<NoteRow> {
    let id = id.trim();
    if id.is_empty() {
        bail!("note id cannot be empty");
    }
    if let Some(note) = db.get_note(id)? {
        return Ok(note);
    }
    let candidates = prefix_ids(db, "notes", id)?;
    match candidates.as_slice() {
        [] => bail!("no note matching id or prefix {id}\nTry: tape notes  |  tape guide notes"),
        [full] => match db.get_note(full)? {
            Some(note) => Ok(note),
            None => bail!("note {full} disappeared while resolving"),
        },
        _ => bail!(
            "ambiguous note id prefix '{id}': matches {} (pass a longer prefix)",
            candidates.join(", ")
        ),
    }
}

/// Resolve a session id prefix to a full id.
pub(crate) fn resolve_session_id(db: &Db, id: &str) -> Result<String> {
    let id = id.trim();
    if id.is_empty() {
        bail!("session id cannot be empty");
    }
    if db.get_session(id)?.is_some() {
        return Ok(id.to_string());
    }
    let candidates = prefix_ids(db, "sessions", id)?;
    match candidates.as_slice() {
        [] => bail!(
            "no session matching id or prefix {id}\nTry: tape list --limit 10  |  tape guide list"
        ),
        [full] => Ok(full.clone()),
        _ => bail!(
            "ambiguous session id prefix '{id}': matches {} (pass a longer prefix)",
            candidates.join(", ")
        ),
    }
}

fn prefix_ids(db: &Db, table: &str, prefix: &str) -> Result<Vec<String>> {
    let sql =
        format!("SELECT id FROM {table} WHERE substr(id, 1, length(?1)) = ?1 ORDER BY id LIMIT 2");
    let mut stmt = db.conn().prepare(&sql)?;
    let rows = stmt.query_map([prefix], |row| row.get::<_, String>(0))?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

/// Repo slug for `pin`: explicit `--repo`, else detected from the cwd.
pub(crate) fn default_repo_slug(repo: Option<&str>) -> Result<Option<String>> {
    if let Some(repo) = repo {
        let trimmed = repo.trim();
        if !trimmed.is_empty() {
            return Ok(Some(trimmed.to_string()));
        }
    }
    let cwd = std::env::current_dir().context("resolving the current directory")?;
    Ok(config::detect_repo_info(&cwd).0)
}

/// Resolve `--from` to a full message id; unknown ids are stored verbatim.
pub(crate) fn resolve_source_msg(db: &Db, id: &str) -> Result<String> {
    let id = id.trim();
    if id.is_empty() {
        bail!("--from requires a message id");
    }
    Ok(match db.get_by_id(id, 0)? {
        Some(result) => result.id,
        None => id.to_string(),
    })
}

fn emit_note(note: &NoteRow, edges: &[EdgeRow], json: bool) -> Result<()> {
    if json {
        println!(
            "{}",
            format::to_json(&json!({ "note": note, "edges": edges }))?
        );
    } else {
        let mut edges_by_note: HashMap<String, Vec<EdgeRow>> = HashMap::new();
        edges_by_note.insert(note.id.clone(), edges.to_vec());
        println!(
            "{}",
            format::render_notes(std::slice::from_ref(note), &edges_by_note)
        );
    }
    Ok(())
}

fn emit_notes(db: &Db, repo: Option<&str>, include_expired: bool, json: bool) -> Result<()> {
    let now_ms = chrono::Utc::now().timestamp_millis();
    let notes = db.list_active_notes_at(repo, include_expired, now_ms)?;
    let mut edges_by_note: HashMap<String, Vec<EdgeRow>> = HashMap::new();
    for note in &notes {
        edges_by_note.insert(note.id.clone(), db.get_edges_for_src(&note.id)?);
    }
    if json {
        println!(
            "{}",
            format::to_json(&json!({ "notes": notes, "edges": edges_by_note }))?
        );
    } else if notes.is_empty() {
        println!("no notes — try: tape pin \"<rule>\" (or: tape guide notes)");
    } else {
        println!(
            "{}",
            format::render_notes_at(&notes, &edges_by_note, now_ms)
        );
    }
    Ok(())
}

/// Render one [`GetResult`] as the text `tape get` prints.
///
/// Shared by the CLI and the `tape_get` MCP tool so both surfaces stay in
/// lockstep. The returned string has no trailing newline.
pub(crate) fn render_get(result: &GetResult) -> String {
    render_get_with_options(result, false)
}

/// Like [`render_get`], with `full = true` disabling per-field truncation.
pub(crate) fn render_get_with_options(result: &GetResult, full: bool) -> String {
    let mut lines: Vec<String> = Vec::new();
    let msg_snippet = |text: &str| {
        if full {
            text.to_string()
        } else {
            format::one_line(text, 400)
        }
    };
    let tool_snippet = |text: &str| {
        if full {
            text.to_string()
        } else {
            format::one_line(text, 2000)
        }
    };
    match result.kind.as_str() {
        KIND_MESSAGE => {
            if let Some(message) = result.message.as_ref() {
                lines.push(format!(
                    "[{}] {} ({})",
                    format::format_timestamp(message.timestamp),
                    message.role,
                    format::short_id(&message.id)
                ));
                lines.push(message.content.clone());
            }
            if result.around.len() > 1 {
                lines.push(String::new());
                lines.push("--- context ---".to_string());
                for message in &result.around {
                    if result
                        .message
                        .as_ref()
                        .is_some_and(|target| target.id == message.id)
                    {
                        continue;
                    }
                    lines.push(String::new());
                    lines.push(format!(
                        "[{}] {}: {}",
                        format::format_timestamp(message.timestamp),
                        message.role,
                        msg_snippet(&message.content)
                    ));
                }
            }
        }
        KIND_TOOL_CALL => {
            if let Some(call) = result.tool_call.as_ref() {
                lines.push(format!(
                    "[{}] {} ({})",
                    format::format_timestamp(call.timestamp),
                    call.name,
                    format::short_id(&call.id)
                ));
                lines.push(format!("args: {}", call.args));
                match call.output.as_deref() {
                    Some(output) => lines.push(format!("output: {}", tool_snippet(output))),
                    None => lines.push("output: (none yet)".to_string()),
                }
                if call.is_error {
                    lines.push("status: error".to_string());
                }
            }
            if let Some(message) = result.message.as_ref() {
                lines.push(String::new());
                lines.push(format!("message {}: {}", message.role, message.content));
            }
        }
        KIND_SESSION => {
            if let Some(session) = result.session.as_ref() {
                lines.push(format!(
                    "session {} ({} on {}) started {}",
                    session.id,
                    session.harness,
                    session.machine_id,
                    format::format_timestamp(session.started_at)
                ));
                if let Some(repo) = session.repo_slug.as_deref() {
                    lines.push(format!("repo: {repo}"));
                }
                lines.push(String::new());
            }
            for message in &result.around {
                lines.push(format!(
                    "[{}] {}: {}",
                    format::format_timestamp(message.timestamp),
                    message.role,
                    msg_snippet(&message.content)
                ));
            }
        }
        KIND_NOTE => {
            if let Some(note) = result.note.as_ref() {
                lines.push(format!(
                    "[{}] note ({}, {})",
                    format::format_timestamp(note.created_at),
                    note.scope,
                    note.repo_slug.as_deref().unwrap_or("global")
                ));
                lines.push(note.content.clone());
            }
        }
        other => lines.push(format!("{} {}", other, result.id)),
    }
    lines.join("\n").trim_end().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{MessageRow, SessionRow};
    use std::path::Path;

    const REPO: &str = "github.com/acme/tape";

    fn test_config(dir: &Path) -> Config {
        // `Config::default()` can pick up the developer's environment, so pin
        // identity and paths explicitly; `remotes` is empty by default.
        Config {
            author_id: "tester".to_string(),
            machine_id: "test-machine".to_string(),
            db_path: dir.join("memory.db"),
            ..Default::default()
        }
    }

    fn run(config: &Config, command: Command) -> Result<()> {
        dispatch(
            &Cli {
                config: None,
                db: None,
                json: true,
                no_sync: true,
                full: false,
                command,
            },
            config,
        )
    }

    fn open(config: &Config) -> Db {
        Db::open(&config.db_path).unwrap()
    }

    fn seed_session(config: &Config) {
        let db = open(config);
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
    }

    fn active_notes(config: &Config) -> Vec<NoteRow> {
        open(config).list_active_notes(None).unwrap()
    }

    fn edges_of(config: &Config, note_id: &str) -> Vec<EdgeRow> {
        open(config).get_edges_for_src(note_id).unwrap()
    }

    fn short(id: &str) -> String {
        id.chars().take(8).collect()
    }

    fn pin(rule: &str, globs: &[&str], tools: &[&str]) -> Command {
        Command::Pin {
            rule: rule.to_string(),
            glob: globs.iter().map(|value| value.to_string()).collect(),
            tool: tools.iter().map(|value| value.to_string()).collect(),
            repo: Some(REPO.to_string()),
            global: false,
            team: false,
            from: None,
            ttl: None,
            expires: None,
        }
    }

    fn destination_ids(edges: &[EdgeRow], rel: &str) -> Vec<String> {
        let mut ids: Vec<String> = edges
            .iter()
            .filter(|edge| edge.rel == rel)
            .map(|edge| edge.dst_id.clone())
            .collect();
        ids.sort();
        ids
    }

    #[test]
    fn pin_writes_note_and_edges() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        seed_session(&config);

        run(
            &config,
            Command::Pin {
                rule: "use pnpm".to_string(),
                glob: vec!["pnpm-lock.yaml".to_string(), "src/**/*.rs".to_string()],
                tool: vec!["bash".to_string()],
                repo: Some(REPO.to_string()),
                global: false,
                team: true,
                from: Some("m1".to_string()),
                ttl: None,
                expires: None,
            },
        )
        .unwrap();

        let notes = active_notes(&config);
        assert_eq!(notes.len(), 1);
        let note = &notes[0];
        assert_eq!(note.content, "use pnpm");
        assert_eq!(note.scope, "team");
        assert_eq!(note.repo_slug.as_deref(), Some(REPO));
        assert_eq!(note.source_msg_id.as_deref(), Some("m1"));
        assert_eq!(note.author_id, "tester");
        assert!(!note.is_tombstone);

        let edges = edges_of(&config, &note.id);
        assert_eq!(edges.len(), 3);
        assert!(edges.iter().all(|edge| edge.scope == "team"));
        assert_eq!(
            destination_ids(&edges, REL_APPLIES_TO_GLOB),
            vec!["pnpm-lock.yaml", "src/**/*.rs"]
        );
        assert_eq!(destination_ids(&edges, REL_APPLIES_TO_TOOL), vec!["bash"]);
    }

    #[test]
    fn pin_global_stores_no_repo_and_resolves_from_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        seed_session(&config);

        run(
            &config,
            Command::Pin {
                rule: "never force push".to_string(),
                glob: vec![],
                tool: vec![],
                repo: Some(REPO.to_string()),
                global: true,
                team: false,
                from: Some("m".to_string()),
                ttl: None,
                expires: None,
            },
        )
        .unwrap();

        let notes = active_notes(&config);
        assert_eq!(notes.len(), 1);
        assert!(notes[0].repo_slug.is_none(), "--global ignores --repo");
        assert_eq!(notes[0].scope, "personal");
        assert_eq!(notes[0].source_msg_id.as_deref(), Some("m1"));
    }

    #[test]
    fn unpin_tombstones_and_hides_from_context() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        run(&config, pin("never force push", &[], &[])).unwrap();

        let notes = active_notes(&config);
        let id = notes[0].id.clone();
        run(&config, Command::Unpin { id: short(&id) }).unwrap();

        assert!(active_notes(&config).is_empty());
        let db = open(&config);
        assert!(db.get_note(&id).unwrap().is_some(), "history is kept");
        let tombstones: i64 = db
            .conn()
            .query_row(
                "SELECT count(*) FROM notes WHERE is_tombstone = 1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(tombstones, 1);

        let report = context::resolve_context(
            &db,
            &ContextOptions {
                repo: Some(REPO.to_string()),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(report.rules.is_empty());
        assert!(!report.text.contains("never force push"));
    }

    #[test]
    fn supersede_hides_old_note_and_carries_edges() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        run(&config, pin("old rule", &["src/**/*.rs"], &["bash"])).unwrap();
        let old_id = active_notes(&config)[0].id.clone();

        run(
            &config,
            Command::Supersede {
                old_id: short(&old_id),
                new_rule: "new rule".to_string(),
                glob: vec![],
                tool: vec![],
                repo: None,
                team: false,
                ttl: None,
                expires: None,
            },
        )
        .unwrap();

        let notes = active_notes(&config);
        assert_eq!(notes.len(), 1, "the old note is hidden, not deleted");
        let new = &notes[0];
        assert_eq!(new.content, "new rule");
        assert_eq!(new.supersedes_id.as_deref(), Some(old_id.as_str()));
        assert_eq!(new.scope, "personal");
        assert_eq!(new.repo_slug.as_deref(), Some(REPO));

        let edges = edges_of(&config, &new.id);
        assert_eq!(
            destination_ids(&edges, REL_APPLIES_TO_GLOB),
            vec!["src/**/*.rs"]
        );
        assert_eq!(destination_ids(&edges, REL_APPLIES_TO_TOOL), vec!["bash"]);
        assert_eq!(
            edges_of(&config, &old_id).len(),
            2,
            "old edges stay for history"
        );
    }

    #[test]
    fn supersede_replaces_edges_when_flags_are_passed() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        run(&config, pin("old rule", &["src/**/*.rs"], &["bash"])).unwrap();
        let old_id = active_notes(&config)[0].id.clone();

        run(
            &config,
            Command::Supersede {
                old_id: old_id.clone(),
                new_rule: "docs rule".to_string(),
                glob: vec!["docs/**".to_string()],
                tool: vec![],
                repo: None,
                team: true,
                ttl: None,
                expires: None,
            },
        )
        .unwrap();

        let notes = active_notes(&config);
        let new = &notes[0];
        assert_eq!(new.scope, "team");
        let edges = edges_of(&config, &new.id);
        assert_eq!(edges.len(), 1);
        assert_eq!(edges[0].rel, REL_APPLIES_TO_GLOB);
        assert_eq!(edges[0].dst_id, "docs/**");
        assert_eq!(edges[0].scope, "team");
    }

    #[test]
    fn supersede_rejects_unknown_ids() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        seed_session(&config);

        let err = run(
            &config,
            Command::Supersede {
                old_id: "does-not-exist".to_string(),
                new_rule: "x".to_string(),
                glob: vec![],
                tool: vec![],
                repo: None,
                team: false,
                ttl: None,
                expires: None,
            },
        )
        .unwrap_err();
        assert!(err.to_string().contains("no note matching"));

        // A message id resolves, but it is not a note.
        let err = run(
            &config,
            Command::Supersede {
                old_id: "m1".to_string(),
                new_rule: "x".to_string(),
                glob: vec![],
                tool: vec![],
                repo: None,
                team: false,
                ttl: None,
                expires: None,
            },
        )
        .unwrap_err();
        assert!(err.to_string().contains("no note matching"));
    }

    #[test]
    fn promote_moves_note_and_edges_to_team() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        run(&config, pin("run cargo fmt", &["src/**/*.rs"], &["bash"])).unwrap();
        let old_id = active_notes(&config)[0].id.clone();

        run(&config, Command::Promote { id: short(&old_id) }).unwrap();

        let notes = active_notes(&config);
        assert_eq!(notes.len(), 1);
        let promoted = &notes[0];
        assert_eq!(promoted.scope, "team");
        assert_eq!(promoted.content, "run cargo fmt");
        assert_eq!(promoted.supersedes_id.as_deref(), Some(old_id.as_str()));
        assert_eq!(promoted.repo_slug.as_deref(), Some(REPO));

        let edges = edges_of(&config, &promoted.id);
        assert_eq!(edges.len(), 2);
        assert!(edges.iter().all(|edge| edge.scope == "team"));
        assert_eq!(
            destination_ids(&edges, REL_APPLIES_TO_GLOB),
            vec!["src/**/*.rs"]
        );
        assert_eq!(destination_ids(&edges, REL_APPLIES_TO_TOOL), vec!["bash"]);

        // UUIDv7 notes minted in the same millisecond share their short
        // prefix, so re-resolve with the full id here.
        let err = run(
            &config,
            Command::Promote {
                id: promoted.id.clone(),
            },
        )
        .unwrap_err();
        assert!(err.to_string().contains("already team"));
    }

    #[test]
    fn link_writes_one_deterministic_edge() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        seed_session(&config);

        let link = || Command::Link {
            session_id: "s".to_string(),
            commit: "abc123def".to_string(),
        };
        run(&config, link()).unwrap();
        run(&config, link()).unwrap();

        let edges = edges_of(&config, "s1");
        assert_eq!(edges.len(), 1);
        assert_eq!(edges[0].rel, REL_LINKED_COMMIT);
        assert_eq!(edges[0].dst_id, "abc123def");
        assert_eq!(edges[0].scope, "personal");

        let err = run(
            &config,
            Command::Link {
                session_id: "missing".to_string(),
                commit: "abc123".to_string(),
            },
        )
        .unwrap_err();
        assert!(err.to_string().contains("no session matching"));
    }

    #[test]
    fn context_command_uses_file_filters() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        run(&config, pin("rustfmt", &["src/**/*.rs"], &[])).unwrap();

        run(
            &config,
            Command::Context {
                cwd: None,
                files: vec!["src/commands.rs".to_string()],
                tools: vec![],
                repo: Some(REPO.to_string()),
                session: None,
                query: None,
                limit: 10,
                include_tools: false,
                rules_only: false,
                scoped_only: false,
                pre_tool_use: false,
                dedupe_session: None,
                hook: None,
            },
        )
        .unwrap();

        let db = open(&config);
        let report = context::resolve_context(
            &db,
            &ContextOptions {
                repo: Some(REPO.to_string()),
                files: vec!["src/commands.rs".to_string()],
                ..Default::default()
            },
        )
        .unwrap();
        assert!(report
            .rules
            .iter()
            .any(|rule| rule.note.content == "rustfmt"));
    }

    #[test]
    fn hook_context_without_repo_excludes_repo_notes_while_notes_lists_all() {
        let dir = tempfile::tempdir().unwrap();
        let non_git = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());

        run(
            &config,
            Command::Pin {
                rule: "global rule".to_string(),
                glob: vec![],
                tool: vec![],
                repo: None,
                global: true,
                team: false,
                from: None,
                ttl: None,
                expires: None,
            },
        )
        .unwrap();
        run(
            &config,
            Command::Pin {
                rule: "repo a rule".to_string(),
                glob: vec![],
                tool: vec![],
                repo: Some("github.com/a/b".to_string()),
                global: false,
                team: false,
                from: None,
                ttl: None,
                expires: None,
            },
        )
        .unwrap();
        run(
            &config,
            Command::Pin {
                rule: "repo c rule".to_string(),
                glob: vec![],
                tool: vec![],
                repo: Some("github.com/c/d".to_string()),
                global: false,
                team: false,
                from: None,
                ttl: None,
                expires: None,
            },
        )
        .unwrap();

        // `tape notes` (no repo filter) still returns all 3 notes.
        assert_eq!(active_notes(&config).len(), 3);

        // `context --hook` with no repo and non-git cwd only matches global.
        let db = open(&config);
        let none_report = context::resolve_context(
            &db,
            &ContextOptions {
                cwd: Some(non_git.path().to_path_buf()),
                rules_only: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(none_report.rules.len(), 1);
        assert_eq!(none_report.rules[0].note.content, "global rule");

        // `context --hook` with explicit repo matches global + that repo only.
        let ab_report = context::resolve_context(
            &db,
            &ContextOptions {
                repo: Some("github.com/a/b".to_string()),
                rules_only: true,
                ..Default::default()
            },
        )
        .unwrap();
        let ab_contents: Vec<&str> = ab_report
            .rules
            .iter()
            .map(|r| r.note.content.as_str())
            .collect();
        assert_eq!(ab_contents.len(), 2);
        assert!(ab_contents.contains(&"global rule"));
        assert!(ab_contents.contains(&"repo a rule"));
        assert!(!ab_contents.contains(&"repo c rule"));
    }

    #[test]
    fn pin_dedupes_repeated_edges() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        run(
            &config,
            pin("dedupe me", &["src/**", "src/**"], &["bash", "bash"]),
        )
        .unwrap();

        let note_id = active_notes(&config)[0].id.clone();
        let edges = edges_of(&config, &note_id);
        assert_eq!(edges.len(), 2);
        assert_eq!(destination_ids(&edges, REL_APPLIES_TO_GLOB), vec!["src/**"]);
        assert_eq!(destination_ids(&edges, REL_APPLIES_TO_TOOL), vec!["bash"]);
    }

    #[test]
    fn promote_rejects_stale_notes() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        run(&config, pin("stale rule", &[], &[])).unwrap();
        let old_id = active_notes(&config)[0].id.clone();

        run(
            &config,
            Command::Supersede {
                old_id: old_id.clone(),
                new_rule: "fresh rule".to_string(),
                glob: vec![],
                tool: vec![],
                repo: None,
                team: false,
                ttl: None,
                expires: None,
            },
        )
        .unwrap();

        let err = run(&config, Command::Promote { id: old_id }).unwrap_err();
        assert!(err.to_string().contains("not active"));
    }

    #[test]
    fn sync_plan_follows_the_flag_matrix() {
        // Bare `tape sync`: local ingest, plus remotes when configured.
        assert_eq!(
            sync_plan(false, false, false, false, false, true),
            (true, true)
        );
        assert_eq!(
            sync_plan(false, false, false, false, false, false),
            (true, false)
        );
        assert_eq!(
            sync_plan(false, false, false, false, true, true),
            (false, true),
            "--no-sync skips the implicit ingest"
        );

        // `--local` never touches remotes.
        assert_eq!(
            sync_plan(true, false, false, false, false, true),
            (true, false)
        );

        // `--push` ingests fresh transcripts first unless told not to.
        assert_eq!(
            sync_plan(false, true, false, false, false, true),
            (true, true)
        );
        assert_eq!(
            sync_plan(false, true, false, false, true, true),
            (false, true)
        );
        assert_eq!(
            sync_plan(false, true, false, true, false, true),
            (false, true),
            "--rules-only --push skips local ingest"
        );

        // `--pull` alone never ingests locally.
        assert_eq!(
            sync_plan(false, false, true, false, false, true),
            (false, true)
        );
        assert_eq!(
            sync_plan(true, false, true, false, false, true),
            (true, true)
        );

        // `--rules-only` only ingests when `--local` is also passed.
        assert_eq!(
            sync_plan(false, false, false, true, false, true),
            (false, true)
        );
        assert_eq!(
            sync_plan(true, false, false, true, false, true),
            (true, true)
        );
    }

    // -----------------------------------------------------------------------
    // CLI parsing
    // -----------------------------------------------------------------------

    #[test]
    fn cli_parses_global_flags_anywhere() {
        let cli = Cli::try_parse_from([
            "tape",
            "list",
            "--json",
            "--no-sync",
            "--db",
            "/tmp/tape.db",
            "--config",
            "/tmp/tape.toml",
        ])
        .unwrap();
        assert!(cli.json);
        assert!(cli.no_sync);
        assert_eq!(cli.db.as_deref(), Some(Path::new("/tmp/tape.db")));
        assert_eq!(cli.config.as_deref(), Some(Path::new("/tmp/tape.toml")));
        assert!(matches!(cli.command, Command::List { .. }));
    }

    #[test]
    fn cli_parses_pin_flags() {
        let cli = Cli::try_parse_from([
            "tape",
            "pin",
            "use pnpm",
            "--glob",
            "pnpm-lock.yaml",
            "--glob",
            "src/**/*.rs",
            "--tool",
            "bash",
            "--repo",
            REPO,
            "--team",
            "--from",
            "m1",
        ])
        .unwrap();
        match cli.command {
            Command::Pin {
                rule,
                glob,
                tool,
                repo,
                global,
                team,
                from,
                ..
            } => {
                assert_eq!(rule, "use pnpm");
                assert_eq!(glob, vec!["pnpm-lock.yaml", "src/**/*.rs"]);
                assert_eq!(tool, vec!["bash"]);
                assert_eq!(repo.as_deref(), Some(REPO));
                assert!(!global);
                assert!(team);
                assert_eq!(from.as_deref(), Some("m1"));
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = Cli::try_parse_from(["tape", "pin", "global rule", "--global"]).unwrap();
        match cli.command {
            Command::Pin { global, repo, .. } => {
                assert!(global);
                assert!(repo.is_none());
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn cli_parses_supersede_unpin_promote_and_link() {
        let cli = Cli::try_parse_from([
            "tape",
            "supersede",
            "0192abcd",
            "new rule",
            "--glob",
            "docs/**",
            "--tool",
            "bash",
            "--repo",
            REPO,
            "--team",
        ])
        .unwrap();
        match cli.command {
            Command::Supersede {
                old_id,
                new_rule,
                glob,
                tool,
                repo,
                team,
                ..
            } => {
                assert_eq!(old_id, "0192abcd");
                assert_eq!(new_rule, "new rule");
                assert_eq!(glob, vec!["docs/**"]);
                assert_eq!(tool, vec!["bash"]);
                assert_eq!(repo.as_deref(), Some(REPO));
                assert!(team);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        for name in ["unpin", "rm", "delete"] {
            let cli = Cli::try_parse_from(["tape", name, "0192abcd"]).unwrap();
            match cli.command {
                Command::Unpin { id } => assert_eq!(id, "0192abcd"),
                other => panic!("unexpected command for {name}: {other:?}"),
            }
        }

        let cli = Cli::try_parse_from(["tape", "promote", "0192abcd"]).unwrap();
        match cli.command {
            Command::Promote { id } => assert_eq!(id, "0192abcd"),
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = Cli::try_parse_from(["tape", "link", "s1", "deadbeef"]).unwrap();
        match cli.command {
            Command::Link { session_id, commit } => {
                assert_eq!(session_id, "s1");
                assert_eq!(commit, "deadbeef");
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn cli_parses_context_multi_value_filters() {
        let cli = Cli::try_parse_from([
            "tape",
            "context",
            "--files",
            "a.rs",
            "b.rs",
            "--tools",
            "bash",
            "read",
            "--cwd",
            "/tmp/x",
            "--session",
            "s1",
            "--query",
            "deploy",
            "--limit",
            "5",
            "--include-tools",
        ])
        .unwrap();
        match cli.command {
            Command::Context {
                cwd,
                files,
                tools,
                repo,
                session,
                query,
                limit,
                include_tools,
                rules_only,
                scoped_only,
                pre_tool_use,
                dedupe_session,
                hook,
            } => {
                assert_eq!(cwd.as_deref(), Some(Path::new("/tmp/x")));
                assert_eq!(files, vec!["a.rs", "b.rs"]);
                assert_eq!(tools, vec!["bash", "read"]);
                assert!(repo.is_none());
                assert_eq!(session.as_deref(), Some("s1"));
                assert_eq!(query.as_deref(), Some("deploy"));
                assert_eq!(limit, 5);
                assert!(include_tools);
                assert!(!rules_only);
                assert!(!scoped_only);
                assert!(!pre_tool_use);
                assert!(dedupe_session.is_none());
                assert!(hook.is_none());
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = Cli::try_parse_from(["tape", "context", "--repo", REPO]).unwrap();
        match cli.command {
            Command::Context { files, tools, .. } => {
                assert!(files.is_empty());
                assert!(tools.is_empty());
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = Cli::try_parse_from([
            "tape",
            "context",
            "--scoped-only",
            "--pre-tool-use",
            "--dedupe-session",
            "s-jit",
            "--hook",
            "plain",
        ])
        .unwrap();
        match cli.command {
            Command::Context {
                scoped_only,
                pre_tool_use,
                dedupe_session,
                hook,
                ..
            } => {
                assert!(scoped_only);
                assert!(pre_tool_use);
                assert_eq!(dedupe_session.as_deref(), Some("s-jit"));
                assert_eq!(hook, Some(context::HookFormat::Plain));
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn cli_parses_read_and_sync_subcommands() {
        let cli =
            Cli::try_parse_from(["tape", "search", "deploy", "--tools", "--limit", "3"]).unwrap();
        match cli.command {
            Command::Search {
                query,
                tools,
                limit,
                roots_only,
                no_dedupe,
                ..
            } => {
                assert_eq!(query, "deploy");
                assert!(tools);
                assert_eq!(limit, 3);
                assert!(!roots_only);
                assert!(!no_dedupe);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = Cli::try_parse_from(["tape", "search", "deploy", "--roots-only", "--no-dedupe"])
            .unwrap();
        match cli.command {
            Command::Search {
                roots_only,
                no_dedupe,
                ..
            } => {
                assert!(roots_only);
                assert!(no_dedupe);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = Cli::try_parse_from(["tape", "get", "abc", "--around", "3"]).unwrap();
        match cli.command {
            Command::Get { id, around } => {
                assert_eq!(id, "abc");
                assert_eq!(around, 3);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let cli =
            Cli::try_parse_from(["tape", "list", "--all", "--tree", "s1", "--limit", "9"]).unwrap();
        match cli.command {
            Command::List {
                all, tree, limit, ..
            } => {
                assert!(all);
                assert_eq!(tree.as_deref(), Some("s1"));
                assert_eq!(limit, 9);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = Cli::try_parse_from(["tape", "sql", "select 1"]).unwrap();
        match cli.command {
            Command::Sql { sql, no_truncate } => {
                assert_eq!(sql, "select 1");
                assert!(!no_truncate);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let cli =
            Cli::try_parse_from(["tape", "--no-sync", "sql", "--no-truncate", "select 1"]).unwrap();
        assert!(cli.no_sync);
        match cli.command {
            Command::Sql { sql, no_truncate } => {
                assert_eq!(sql, "select 1");
                assert!(no_truncate);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = Cli::try_parse_from(["tape", "sql", "--no-sync", "select 1"]).unwrap();
        assert!(cli.no_sync);
        match cli.command {
            Command::Sql { sql, no_truncate } => {
                assert_eq!(sql, "select 1");
                assert!(!no_truncate);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = Cli::try_parse_from(["tape", "sync", "--rules-only"]).unwrap();
        match cli.command {
            Command::Sync {
                local,
                push,
                pull,
                rules_only,
                ..
            } => {
                assert!(!local);
                assert!(!push);
                assert!(!pull);
                assert!(rules_only);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = Cli::try_parse_from(["tape", "notes", "--repo", REPO]).unwrap();
        match cli.command {
            Command::Notes { repo, .. } => assert_eq!(repo.as_deref(), Some(REPO)),
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = Cli::try_parse_from(["tape", "ingest"]).unwrap();
        match cli.command {
            Command::Ingest { harness, stdin } => {
                assert_eq!(harness, "generic");
                assert!(!stdin);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = Cli::try_parse_from(["tape", "ingest", "--harness", "pi", "--stdin"]).unwrap();
        match cli.command {
            Command::Ingest { harness, stdin } => {
                assert_eq!(harness, "pi");
                assert!(stdin);
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn cli_parses_mcp_subcommand() {
        let cli = Cli::try_parse_from(["tape", "mcp"]).unwrap();
        assert!(matches!(cli.command, Command::Mcp));
        assert!(!cli.no_sync);
        assert!(!cli.json);

        // Global flags are accepted before the subcommand.
        let cli = Cli::try_parse_from(["tape", "--no-sync", "mcp"]).unwrap();
        assert!(matches!(cli.command, Command::Mcp));
        assert!(cli.no_sync);

        let cli = Cli::try_parse_from(["tape", "mcp", "--no-sync", "--json"]).unwrap();
        assert!(matches!(cli.command, Command::Mcp));
        assert!(cli.no_sync);
        assert!(cli.json);
    }

    #[test]
    fn parse_duration_ms_handles_units_and_rejects_bad_input() {
        assert_eq!(parse_duration_ms("30d").unwrap(), 30 * 86_400_000);
        assert_eq!(parse_duration_ms("14d").unwrap(), 14 * 86_400_000);
        assert_eq!(parse_duration_ms("7d").unwrap(), 7 * 86_400_000);
        assert_eq!(parse_duration_ms("12h").unwrap(), 12 * 3_600_000);
        assert_eq!(parse_duration_ms("45m").unwrap(), 45 * 60_000);
        assert_eq!(parse_duration_ms("2w").unwrap(), 14 * 86_400_000);
        assert_eq!(parse_duration_ms("60s").unwrap(), 60_000);
        assert!(parse_duration_ms("").is_err());
        assert!(parse_duration_ms("30").is_err());
        assert!(parse_duration_ms("10x").is_err());
        assert!(parse_duration_ms("-5d").is_err());
        assert_eq!(
            parse_duration_ms("2d12h").unwrap(),
            2 * 86_400_000 + 12 * 3_600_000
        );
        assert_eq!(
            parse_duration_ms("1w2d3h4m5s").unwrap(),
            (7 + 2) * 86_400_000 + 3 * 3_600_000 + 4 * 60_000 + 5_000
        );
    }

    #[test]
    fn parse_expires_at_and_resolve_mutually_exclusive() {
        let now_ms = 1_700_000_000_000;
        assert_eq!(resolve_expires_at(None, None, now_ms).unwrap(), None);
        assert_eq!(
            resolve_expires_at(Some("2d12h"), None, now_ms).unwrap(),
            Some(now_ms + 2 * 86_400_000 + 12 * 3_600_000)
        );
        assert!(resolve_expires_at(Some("0s"), None, now_ms).is_err());
        let date_ts = parse_expires_at("2026-12-28").unwrap();
        assert_eq!(
            chrono::DateTime::from_timestamp_millis(date_ts)
                .unwrap()
                .format("%Y-%m-%dT%H:%M:%S%.3fZ")
                .to_string(),
            "2026-12-28T23:59:59.999Z"
        );
        let rfc_ts = parse_expires_at("2026-12-28T10:30:00Z").unwrap();
        assert_eq!(
            chrono::DateTime::from_timestamp_millis(rfc_ts)
                .unwrap()
                .to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            "2026-12-28T10:30:00Z"
        );
        assert!(parse_expires_at("not-a-date").is_err());
        let err = resolve_expires_at(Some("1d"), Some("2026-12-28"), now_ms)
            .unwrap_err()
            .to_string();
        assert!(err.contains("mutually exclusive"), "{err}");

        assert!(Cli::try_parse_from([
            "tape",
            "pin",
            "rule",
            "--ttl",
            "1d",
            "--expires",
            "2026-12-28"
        ])
        .is_err());
        let cli = Cli::try_parse_from(["tape", "notes", "--include-expired"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Notes {
                include_expired: true,
                ..
            }
        ));
    }

    #[test]
    fn cli_parses_prune_subcommand() {
        let cli = Cli::try_parse_from([
            "tape",
            "prune",
            "--older-than",
            "14d",
            "--tool-outputs",
            "--max-output-bytes",
            "16384",
            "--dry-run",
            "--vacuum",
        ])
        .unwrap();
        match cli.command {
            Command::Prune {
                older_than,
                tool_outputs,
                max_output_bytes,
                dry_run,
                vacuum,
            } => {
                assert_eq!(older_than, "14d");
                assert!(tool_outputs);
                assert_eq!(max_output_bytes, Some(16_384));
                assert!(dry_run);
                assert!(vacuum);
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn prune_command_dry_run_real_vacuum_and_fts_integrity() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("memory.db");
        let config = Config {
            db_path: db_path.clone(),
            ..Config::default()
        };

        let now = chrono::Utc::now().timestamp_millis();
        let old_ts = now - 60 * 86_400_000;
        {
            let db = Db::open(&db_path).unwrap().with_max_tool_output_bytes(0);
            db.insert_session(&crate::db::SessionRow {
                id: "s1".to_string(),
                parent_session_id: None,
                root_session_id: None,
                parent_tool_call_id: None,
                agent_name: None,
                harness: "pi".to_string(),
                native_id: Some("n1".to_string()),
                repo_slug: Some(REPO.to_string()),
                project_path: "/tmp/repo".to_string(),
                git_branch: Some("main".to_string()),
                author_id: "alice".to_string(),
                machine_id: "m1".to_string(),
                started_at: old_ts,
                meta: None,
                first_user_preview: None,
            })
            .unwrap();
            db.insert_message(&crate::db::MessageRow {
                id: "m1".to_string(),
                session_id: "s1".to_string(),
                parent_id: None,
                role: "assistant".to_string(),
                content: "running command".to_string(),
                author_id: "alice".to_string(),
                machine_id: "m1".to_string(),
                timestamp: old_ts,
                meta: None,
            })
            .unwrap();
            for i in 0..20 {
                db.insert_tool_call(&crate::db::ToolCallRow {
                    id: format!("tc-{i}"),
                    session_id: "s1".to_string(),
                    message_id: "m1".to_string(),
                    name: "bash".to_string(),
                    args: serde_json::json!({"cmd": "cat big"}),
                    output: Some(format!("BIGTOKEN_{i} {}", "A".repeat(20_000))),
                    is_error: false,
                    author_id: "alice".to_string(),
                    machine_id: "m1".to_string(),
                    timestamp: old_ts,
                })
                .unwrap();
            }
            db.vacuum_and_checkpoint().unwrap();
        }
        let size_before = std::fs::metadata(&db_path).unwrap().len();

        // Missing both flags must fail loudly.
        let cli_err = Cli::try_parse_from(["tape", "prune"]).unwrap();
        assert!(dispatch(&cli_err, &config).is_err());

        // Dry run must leave DB untouched.
        let cli_dry = Cli::try_parse_from([
            "tape",
            "prune",
            "--older-than",
            "30d",
            "--tool-outputs",
            "--dry-run",
            "--vacuum",
        ])
        .unwrap();
        dispatch(&cli_dry, &config).unwrap();
        {
            let db = Db::open(&db_path).unwrap();
            assert!(db
                .get_tool_call("tc-0")
                .unwrap()
                .unwrap()
                .output
                .unwrap()
                .contains("BIGTOKEN_0"));
        }

        // Real prune + vacuum must shrink file and preserve FTS5 integrity.
        let cli_real = Cli::try_parse_from([
            "tape",
            "prune",
            "--older-than",
            "30d",
            "--tool-outputs",
            "--vacuum",
        ])
        .unwrap();
        dispatch(&cli_real, &config).unwrap();
        let size_after = std::fs::metadata(&db_path).unwrap().len();
        assert!(
            size_after < size_before,
            "expected DB to shrink after prune+vacuum: before={size_before}, after={size_after}"
        );

        let db = Db::open(&db_path).unwrap();
        assert!(db
            .get_tool_call("tc-0")
            .unwrap()
            .unwrap()
            .output
            .unwrap()
            .starts_with("[pruned: "));
        db.conn()
            .execute(
                "INSERT INTO tool_outputs_fts(tool_outputs_fts) VALUES('integrity-check')",
                [],
            )
            .unwrap();
    }

    #[test]
    fn cli_history_and_diagnose_parse_and_dispatch() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        let db = Db::open(&config.db_path).unwrap();
        db.insert_session(&crate::db::SessionRow {
            id: "sess-hist-1".to_string(),
            parent_session_id: None,
            root_session_id: None,
            parent_tool_call_id: None,
            agent_name: None,
            harness: "pi".to_string(),
            native_id: None,
            repo_slug: Some("github.com/acme/tape".to_string()),
            project_path: "/repo".to_string(),
            git_branch: Some("main".to_string()),
            author_id: "alice".to_string(),
            machine_id: "m1".to_string(),
            started_at: 1_700_000_000_000,
            meta: None,
            first_user_preview: None,
        })
        .unwrap();
        db.insert_message(&crate::db::MessageRow {
            id: "msg-hist-1".to_string(),
            session_id: "sess-hist-1".to_string(),
            parent_id: None,
            role: "user".to_string(),
            content: "inspect src/commands.rs".to_string(),
            author_id: "alice".to_string(),
            machine_id: "m1".to_string(),
            timestamp: 1_700_000_000_100,
            meta: None,
        })
        .unwrap();
        db.insert_edge(&EdgeRow {
            id: "e-tf-1".to_string(),
            src_id: "sess-hist-1".to_string(),
            rel: "touched_file".to_string(),
            dst_id: "src/commands.rs".to_string(),
            scope: "personal".to_string(),
            author_id: "alice".to_string(),
            machine_id: "m1".to_string(),
            created_at: 1_700_000_000_200,
        })
        .unwrap();
        db.insert_edge(&EdgeRow {
            id: "e-fc-1".to_string(),
            src_id: "sess-hist-1".to_string(),
            rel: "failed_cmd".to_string(),
            dst_id: "cargo test --all".to_string(),
            scope: "personal".to_string(),
            author_id: "alice".to_string(),
            machine_id: "m1".to_string(),
            created_at: 1_700_000_000_300,
        })
        .unwrap();
        drop(db);

        let cli_hist = Cli::try_parse_from([
            "tape",
            "--no-sync",
            "--json",
            "history",
            "src/commands.rs",
            "--repo",
            "tape",
            "--limit",
            "5",
        ])
        .unwrap();
        dispatch(&cli_hist, &config).unwrap();

        let cli_diag = Cli::try_parse_from([
            "tape",
            "--no-sync",
            "--json",
            "diagnose",
            "cargo test",
            "--repo",
            "tape",
            "--limit",
            "4",
        ])
        .unwrap();
        dispatch(&cli_diag, &config).unwrap();
    }

    #[test]
    fn cli_parses_guide_and_full_flag() {
        let cli = Cli::try_parse_from(["tape", "guide"]).unwrap();
        match cli.command {
            Command::Guide { topic } => assert!(topic.is_none()),
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = Cli::try_parse_from(["tape", "guide", "search", "--json"]).unwrap();
        assert!(cli.json);
        match cli.command {
            Command::Guide { topic } => assert_eq!(topic.as_deref(), Some("search")),
            other => panic!("unexpected command: {other:?}"),
        }

        let cli = Cli::try_parse_from(["tape", "get", "abc", "--full"]).unwrap();
        assert!(cli.full);
        assert!(matches!(cli.command, Command::Get { .. }));
    }

    #[test]
    fn get_missing_id_error_includes_next_command_hint() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path());
        let _ = Db::open(&config.db_path).unwrap();

        let cli = Cli::try_parse_from(["tape", "--no-sync", "get", "deadbeef"]).unwrap();
        let err = dispatch(&cli, &config).unwrap_err().to_string();
        assert!(
            err.contains("no item matching id or prefix deadbeef"),
            "{err}"
        );
        assert!(err.contains("Try: tape list --limit 10"), "{err}");
        assert!(err.contains("tape guide search"), "{err}");
    }
}
