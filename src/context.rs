//! Context assembly for `tape context` / agent prompts.
//!
//! The context engine answers one question: "what should an agent working in
//! this repo (or on this diff) know?" It combines:
//!   * active notes (rules), filtered through their `applies_to_glob` /
//!     `applies_to_tool` edges,
//!   * an optional session transcript or FTS query,
//!   * recent sessions for the repo.
//!
//! Rule matching (see [`resolve_context`]):
//!   * a note with no edges is repo-wide (or global) and always matches,
//!   * with `files` supplied, glob-scoped notes must match at least one file,
//!   * with `tools` supplied, tool-scoped notes must match at least one tool,
//!   * with neither supplied, every note is shown with its tags so the agent
//!     knows which rules exist.

use std::path::{Path, PathBuf};

use anyhow::Result;
use globset::{GlobBuilder, GlobMatcher};
use serde::{Deserialize, Serialize};

use crate::config::detect_repo_info;
use crate::db::{
    Db, FileHistoryEntry, ListSessionsFilter, NoteRow, SearchFilter, SearchHit, SessionRow,
    KIND_NOTE,
};
use crate::format::{self, REL_APPLIES_TO_GLOB, REL_APPLIES_TO_TOOL};

/// What to include in the generated context block.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ContextOptions {
    /// Restrict to one repository (full slug or trailing segment).
    pub repo: Option<String>,
    /// Focus on one session id (full id; prefix is resolved by `get_by_id`).
    pub session_id: Option<String>,
    /// Free-text focus query (FTS).
    pub query: Option<String>,
    pub limit: usize,
    pub include_tools: bool,
    /// Directory used to auto-detect the repo and to turn absolute file paths
    /// into repo-relative ones. The CLI defaults this to the process cwd.
    pub cwd: Option<PathBuf>,
    /// Changed files (repo-relative or absolute). Filters glob-scoped rules.
    pub files: Vec<String>,
    /// Tools available for this turn. Filters tool-scoped rules.
    pub tools: Vec<String>,
    /// Skip session listings / query hits and only emit matching active rules.
    pub rules_only: bool,
    /// Only emit rules that have at least one `applies_to_glob` or
    /// `applies_to_tool` edge AND actively matched a supplied file or tool.
    /// Repo-wide/global unscoped rules (already injected at SessionStart) are skipped.
    pub scoped_only: bool,
}

/// Output format for `--hook` session-start context injection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum HookFormat {
    /// Plain text block (empty stdout when there are no matching rules).
    Plain,
    /// Antigravity `SessionStart` JSON (`{"injectSteps":[...]}` or `{}`).
    Antigravity,
}

/// Format matched rules for a session-start hook.
pub fn format_hook_output(rules: &[MatchedRule], format: HookFormat, max_rules: usize) -> String {
    let text = format::render_hook_rules(rules, max_rules);
    match format {
        HookFormat::Plain => text,
        HookFormat::Antigravity => {
            if text.is_empty() {
                "{}".to_string()
            } else {
                serde_json::json!({
                    "injectSteps": [
                        {
                            "systemMessage": {
                                "systemMessage": text
                            }
                        }
                    ]
                })
                .to_string()
            }
        }
    }
}

/// One active note plus the edges that made it match.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MatchedRule {
    pub note: NoteRow,
    /// Glob patterns of this note that matched at least one requested file.
    pub matched_globs: Vec<String>,
    /// Tool edge patterns that matched at least one requested tool.
    pub matched_tools: Vec<String>,
    /// Every `applies_to_glob` target on the note.
    pub globs: Vec<String>,
    /// Every `applies_to_tool` target on the note.
    pub tools: Vec<String>,
}

/// Everything `tape context` knows, plus the rendered prompt block.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ContextReport {
    pub repo_slug: Option<String>,
    /// Normalized (repo-relative) file paths the rules were matched against.
    pub files: Vec<String>,
    pub rules: Vec<MatchedRule>,
    pub sessions: Vec<SessionRow>,
    /// Recent sessions that touched any of `files` (populated when `files` is
    /// non-empty and `!opts.rules_only`).
    pub file_sessions: Vec<FileHistoryEntry>,
    pub hits: Vec<SearchHit>,
    /// The rendered text block ([`build`] returns exactly this).
    pub text: String,
}

/// Build a plain-text context block.
///
/// Precedence: `session_id` > `query` > recent sessions. Matching active notes
/// for the resolved repo are always appended.
pub fn build(db: &Db, opts: &ContextOptions) -> Result<String> {
    Ok(resolve_context(db, opts)?.text)
}

/// Resolve rules, sessions and search hits for `opts`.
pub fn resolve_context(db: &Db, opts: &ContextOptions) -> Result<ContextReport> {
    let limit = if opts.limit == 0 { 20 } else { opts.limit };
    let repo_slug = resolve_repo(opts);
    let files = normalize_files(&opts.files, opts.cwd.as_deref());

    let mut report = ContextReport {
        repo_slug: repo_slug.clone(),
        files: files.clone(),
        ..Default::default()
    };
    let mut blocks: Vec<String> = Vec::new();

    if opts.rules_only {
        // Skip session/query blocks entirely for fast rule-only context injection.
    } else if let Some(session_id) = opts.session_id.as_deref() {
        let mut block = String::new();
        match db.get_by_id(session_id, 0)? {
            Some(result) => {
                if let Some(session) = result.session.as_ref() {
                    block.push_str(&format!(
                        "# session {} ({}, {})\n",
                        format::short_id(&session.id),
                        session.harness,
                        session.repo_slug.as_deref().unwrap_or("no repo")
                    ));
                    report.sessions.push(session.clone());
                }
                for message in &result.around {
                    block.push_str(&format!(
                        "\n[{}] {}: {}\n",
                        format::format_timestamp(message.timestamp),
                        message.role,
                        message.content
                    ));
                }
                if opts.include_tools && !result.tool_calls.is_empty() {
                    block.push_str("\n## tool calls\n");
                    for call in &result.tool_calls {
                        block.push_str(&format!(
                            "- {} ({}) {}\n",
                            call.name,
                            format::short_id(&call.id),
                            call.output
                                .as_deref()
                                .map(|output| format::one_line(output, 200))
                                .unwrap_or_else(|| "(no output)".to_string())
                        ));
                    }
                }
            }
            None => block.push_str(&format!("no session matching {session_id}\n")),
        }
        blocks.push(block);
    } else if let Some(query) = opts.query.as_deref() {
        let hits = db.search(&SearchFilter {
            query: query.to_string(),
            include_tools: opts.include_tools,
            repo: repo_slug.clone(),
            author: None,
            limit: Some(limit),
            ..Default::default()
        })?;
        let mut block = String::new();
        if hits.is_empty() {
            block.push_str(&format!("no matches for {query}\n"));
        } else {
            block.push_str(&format!("# matches for {query}\n"));
        }
        for hit in &hits {
            let marker = if hit.kind == KIND_NOTE { "note" } else { "msg" };
            block.push_str(&format!(
                "\n[{marker} {}] {}: {}\n",
                format::short_id(&hit.id),
                hit.role_or_name,
                format::one_line(&hit.snippet, 300)
            ));
        }
        report.hits = hits;
        blocks.push(block);
    } else {
        let sessions = db.list_sessions(&ListSessionsFilter {
            repo: repo_slug.clone(),
            limit: Some(limit),
            ..Default::default()
        })?;
        blocks.push(format::render_sessions(&sessions));
        report.sessions = sessions;
    }

    if !files.is_empty() && !opts.rules_only {
        let file_sessions = db.recent_sessions_for_files(&files, repo_slug.as_deref(), 3)?;
        if !file_sessions.is_empty() {
            let mut block = String::from("## recent sessions touching these files\n");
            block.push_str(&format::render_context_file_sessions(&file_sessions));
            blocks.push(block);
            report.file_sessions = file_sessions;
        }
    }

    report.rules = match_rules(
        db,
        repo_slug.as_deref(),
        &files,
        &opts.tools,
        opts.scoped_only,
    )?;
    if !report.rules.is_empty() {
        let mut block = String::from("## rules (active notes)\n");
        block.push_str(&format::render_context_rules(&report));
        blocks.push(block);
    }

    if !files.is_empty() {
        blocks.insert(
            0,
            format!(
                "# context: {} changed file(s), repo {}",
                files.len(),
                repo_slug.as_deref().unwrap_or("-")
            ),
        );
    }

    report.text = blocks
        .into_iter()
        .filter(|block| !block.trim().is_empty())
        .collect::<Vec<_>>()
        .join("\n\n")
        .trim_end()
        .to_string();

    Ok(report)
}

/// Pick the repo slug: explicit `--repo` wins, otherwise detect from `cwd`.
fn resolve_repo(opts: &ContextOptions) -> Option<String> {
    if let Some(repo) = opts.repo.as_deref() {
        let trimmed = repo.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    opts.cwd.as_deref().and_then(|cwd| detect_repo_info(cwd).0)
}

/// Make requested file paths match repo-relative globs.
///
/// Strips a `cwd` prefix (plain and canonicalized forms), then any leading
/// `./` or `/`, so `tape context --files $(git diff --name-only)` and an
/// absolute path from an editor both match `src/**/*.rs`.
fn normalize_files(files: &[String], cwd: Option<&Path>) -> Vec<String> {
    let mut bases: Vec<PathBuf> = Vec::new();
    if let Some(cwd) = cwd {
        bases.push(cwd.to_path_buf());
        if let Ok(canonical) = cwd.canonicalize() {
            if canonical != cwd {
                bases.push(canonical);
            }
        }
    }

    let mut out = Vec::with_capacity(files.len());
    for raw in files {
        let raw = raw.trim();
        if raw.is_empty() {
            continue;
        }
        let mut path = raw.replace('\\', "/");
        for base in &bases {
            if let Ok(stripped) = Path::new(&path).strip_prefix(base) {
                path = stripped.to_string_lossy().replace('\\', "/");
                break;
            }
        }
        while let Some(rest) = path.strip_prefix("./") {
            path = rest.to_string();
        }
        let path = path.trim_start_matches('/').to_string();
        if !path.is_empty() && !out.contains(&path) {
            out.push(path);
        }
    }
    out
}

/// Fields extracted from a `PreToolUse` hook stdin JSON payload
/// (Claude Code, Antigravity, or generic hook formats).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PreToolUseInput {
    pub cwd: Option<PathBuf>,
    pub files: Vec<String>,
    pub tools: Vec<String>,
    pub session_id: Option<String>,
}

fn extract_cwd_from_value(value: &serde_json::Value) -> Option<PathBuf> {
    for key in ["cwd", "workspace", "workspace_dir"] {
        if let Some(path) = value.get(key).and_then(|v| v.as_str()) {
            let p = path.trim();
            if !p.is_empty() {
                return Some(PathBuf::from(p));
            }
        }
    }
    if let Some(arr) = value.get("workspacePaths").and_then(|v| v.as_array()) {
        if let Some(first) = arr.iter().find_map(|v| v.as_str()) {
            let p = first.trim();
            if !p.is_empty() {
                return Some(PathBuf::from(p));
            }
        }
    }
    None
}

/// Extract a working directory from a hook JSON payload (e.g. Claude Code's
/// `{"cwd": "..."}` or Antigravity's `{"workspace": "..."}` /
/// `{"workspacePaths": ["..."]}`).
pub fn parse_hook_cwd_from_json(raw: &str) -> Option<PathBuf> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let value: serde_json::Value = serde_json::from_str(trimmed).ok()?;
    extract_cwd_from_value(&value)
}

/// Parse a `PreToolUse` hook JSON payload into `(cwd, files, tools, session_id)`.
///
/// Tolerates Claude Code (`tool_name`, `tool_input.file_path`, `cwd`, `session_id`),
/// Antigravity (`tool_input.TargetFile`, `tool_input.Path`, `workspace`/`workspacePaths`),
/// and generic shapes. Tool names are normalized to lowercase.
pub fn parse_pre_tool_use_json(raw: &str) -> PreToolUseInput {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return PreToolUseInput::default();
    }
    let Ok(value) = serde_json::from_str::<serde_json::Value>(trimmed) else {
        return PreToolUseInput::default();
    };

    let cwd = extract_cwd_from_value(&value);

    let session_id = [
        "session_id",
        "sessionId",
        "conversation_id",
        "conversationId",
    ]
    .iter()
    .find_map(|key| {
        value
            .get(*key)
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    });

    let mut tools = Vec::new();
    for key in ["tool_name", "toolName", "tool"] {
        if let Some(name) = value.get(key).and_then(|v| v.as_str()) {
            let normalized = name.trim().to_ascii_lowercase();
            if !normalized.is_empty() && !tools.contains(&normalized) {
                tools.push(normalized);
            }
            break;
        }
    }

    let mut files = Vec::new();
    let push_file = |raw: &str, out: &mut Vec<String>| {
        let p = raw.trim();
        if !p.is_empty() && !out.iter().any(|existing| existing == p) {
            out.push(p.to_string());
        }
    };
    const FILE_KEYS: &[&str] = &[
        "file_path",
        "path",
        "Path",
        "TargetFile",
        "target_file",
        "notebook_path",
    ];
    if let Some(input) = value.get("tool_input").and_then(|v| v.as_object()) {
        for key in FILE_KEYS {
            if let Some(p) = input.get(*key).and_then(|v| v.as_str()) {
                push_file(p, &mut files);
            }
        }
    }
    if let Some(arr) = value.get("files").and_then(|v| v.as_array()) {
        for item in arr {
            if let Some(p) = item.as_str() {
                push_file(p, &mut files);
            }
        }
    }

    PreToolUseInput {
        cwd,
        files,
        tools,
        session_id,
    }
}

/// Best-effort non-blocking read of raw hook stdin JSON when stdin is not a TTY.
/// Waits at most 50ms so an open idle pipe never stalls a hook.
fn read_hook_stdin_raw() -> Option<String> {
    use std::io::{IsTerminal, Read};
    use std::sync::mpsc;
    use std::time::Duration;

    if std::io::stdin().is_terminal() {
        return None;
    }
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut buf = String::new();
        // Cap read to 64 KiB so a huge unexpected payload cannot waste memory.
        let mut stdin = std::io::stdin().take(64 * 1024);
        let _ = stdin.read_to_string(&mut buf);
        let _ = tx.send(buf);
    });
    rx.recv_timeout(Duration::from_millis(50)).ok()
}

/// Best-effort non-blocking read of a hook `cwd` from stdin when stdin is not
/// a TTY. Waits at most 50ms so an open idle pipe never stalls SessionStart.
pub fn read_hook_cwd_from_stdin() -> Option<PathBuf> {
    let raw = read_hook_stdin_raw()?;
    parse_hook_cwd_from_json(&raw)
}

/// Best-effort non-blocking read of a `PreToolUse` hook payload from stdin.
/// Waits at most 50ms so an open idle pipe never stalls tool execution.
pub fn read_pre_tool_use_from_stdin() -> Option<PreToolUseInput> {
    let raw = read_hook_stdin_raw()?;
    Some(parse_pre_tool_use_json(&raw))
}

/// Directory storing per-session JIT-emitted rule IDs.
pub fn jit_seen_dir() -> PathBuf {
    std::env::temp_dir().join("tape-jit-seen")
}

/// Sanitize a session id into a safe filename key (ASCII alphanumeric, `-`, `_`).
pub fn sanitize_session_key(session_id: &str) -> Option<String> {
    let sanitized: String = session_id
        .trim()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .take(128)
        .collect();
    if sanitized.is_empty() {
        None
    } else {
        Some(sanitized)
    }
}

/// Filter out rules whose IDs have already been emitted for `session_id`,
/// recording any newly emitted rule IDs in [`jit_seen_dir`].
///
/// Fail-safe: if `session_id` is absent/empty or state-file I/O fails, rules
/// are returned unchanged rather than blocking the hook.
pub fn filter_unseen_rules(rules: Vec<MatchedRule>, session_id: Option<&str>) -> Vec<MatchedRule> {
    filter_unseen_rules_in_dir(rules, session_id, &jit_seen_dir())
}

/// Like [`filter_unseen_rules`], using an explicit state directory (for tests).
pub fn filter_unseen_rules_in_dir(
    rules: Vec<MatchedRule>,
    session_id: Option<&str>,
    dir: &Path,
) -> Vec<MatchedRule> {
    use std::collections::HashSet;
    use std::io::Write;

    if rules.is_empty() {
        return rules;
    }
    let Some(key) = session_id.and_then(sanitize_session_key) else {
        return rules;
    };
    let path = dir.join(key);
    let seen: HashSet<String> = std::fs::read_to_string(&path)
        .map(|content| {
            content
                .lines()
                .map(str::trim)
                .filter(|line| !line.is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();

    let unseen: Vec<MatchedRule> = rules
        .into_iter()
        .filter(|rule| !seen.contains(&rule.note.id))
        .collect();

    if unseen.is_empty() {
        return unseen;
    }

    if std::fs::create_dir_all(dir).is_ok() {
        if let Ok(mut file) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
        {
            for rule in &unseen {
                let _ = writeln!(file, "{}", rule.note.id);
            }
        }
    }

    unseen
}

fn match_rules(
    db: &Db,
    repo_slug: Option<&str>,
    files: &[String],
    tools: &[String],
    scoped_only: bool,
) -> Result<Vec<MatchedRule>> {
    let notes = db.list_active_notes_for_context(repo_slug)?;
    let mut matched = Vec::new();

    for note in notes {
        let edges = db.get_edges_for_src(&note.id)?;
        let globs = edge_targets(&edges, REL_APPLIES_TO_GLOB);
        let note_tools = edge_targets(&edges, REL_APPLIES_TO_TOOL);

        // A note with no edges is repo-wide (or global) and always applies
        // unless `scoped_only` is requested (JIT PreToolUse mode).
        if globs.is_empty() && note_tools.is_empty() {
            if !scoped_only {
                matched.push(MatchedRule {
                    note,
                    matched_globs: Vec::new(),
                    matched_tools: Vec::new(),
                    globs,
                    tools: note_tools,
                });
            }
            continue;
        }

        let matched_globs = if globs.is_empty() || files.is_empty() {
            Vec::new()
        } else {
            matched_glob_patterns(&globs, files)
        };
        let matched_tools = if note_tools.is_empty() || tools.is_empty() {
            Vec::new()
        } else {
            note_tools
                .iter()
                .filter(|pattern| tools.iter().any(|tool| glob_matches(pattern, tool)))
                .cloned()
                .collect()
        };

        if scoped_only && matched_globs.is_empty() && matched_tools.is_empty() {
            continue;
        }

        let glob_ok = globs.is_empty() || files.is_empty() || !matched_globs.is_empty();
        let tool_ok = note_tools.is_empty() || tools.is_empty() || !matched_tools.is_empty();
        if glob_ok && tool_ok {
            matched.push(MatchedRule {
                note,
                matched_globs,
                matched_tools,
                globs,
                tools: note_tools,
            });
        }
    }

    Ok(matched)
}

fn matched_glob_patterns(globs: &[String], files: &[String]) -> Vec<String> {
    globs
        .iter()
        .filter(|pattern| {
            let matchers = glob_matchers(pattern);
            files
                .iter()
                .any(|file| matchers.iter().any(|matcher| matcher.is_match(file)))
        })
        .cloned()
        .collect()
}

/// Matchers for one glob pattern.
///
/// `literal_separator(false)` makes `*` cross `/` (gitignore-ish, forgiving);
/// patterns without a `/` also get a `**/<pattern>` variant so `wrangler.toml`
/// matches `apps/api/wrangler.toml`.
fn glob_matchers(pattern: &str) -> Vec<GlobMatcher> {
    let mut patterns = vec![pattern.to_string()];
    if !pattern.contains('/') {
        patterns.push(format!("**/{pattern}"));
    }
    patterns
        .iter()
        .filter_map(|pattern| {
            GlobBuilder::new(pattern)
                .literal_separator(false)
                .build()
                .ok()
                .map(|glob| glob.compile_matcher())
        })
        .collect()
}

fn glob_matches(pattern: &str, value: &str) -> bool {
    pattern == value
        || glob_matchers(pattern)
            .iter()
            .any(|matcher| matcher.is_match(value))
}

fn edge_targets(edges: &[crate::db::EdgeRow], rel: &str) -> Vec<String> {
    edges
        .iter()
        .filter(|edge| edge.rel == rel)
        .map(|edge| edge.dst_id.clone())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{EdgeRow, MessageRow, NoteRow, SessionRow};

    const REPO: &str = "github.com/acme/tape";

    fn make_note(db: &Db, id: &str, content: &str, scope: &str, repo: Option<&str>) {
        db.insert_note(&NoteRow {
            id: id.to_string(),
            content: content.to_string(),
            scope: scope.to_string(),
            repo_slug: repo.map(|value| value.to_string()),
            source_msg_id: None,
            supersedes_id: None,
            is_tombstone: false,
            author_id: "alice".to_string(),
            machine_id: "m1".to_string(),
            created_at: 1_700_000_000_200,
            expires_at: None,
        })
        .unwrap();
    }

    fn make_edge(db: &Db, src: &str, rel: &str, dst: &str) {
        db.insert_edge(&EdgeRow {
            id: format!("{src}:{rel}:{dst}"),
            src_id: src.to_string(),
            rel: rel.to_string(),
            dst_id: dst.to_string(),
            scope: "personal".to_string(),
            author_id: "alice".to_string(),
            machine_id: "m1".to_string(),
            created_at: 1_700_000_000_300,
        })
        .unwrap();
    }

    fn seed(db: &Db) {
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
            author_id: "alice".to_string(),
            machine_id: "m1".to_string(),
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
            content: "how do we deploy the worker".to_string(),
            author_id: "alice".to_string(),
            machine_id: "m1".to_string(),
            timestamp: 1_700_000_000_100,
            meta: None,
        })
        .unwrap();
        make_note(
            db,
            "n1",
            "deploys go through wrangler",
            "personal",
            Some(REPO),
        );
    }

    fn seed_rules(db: &Db) {
        // General repo rule: no edges, always applies.
        make_note(
            db,
            "general",
            "always run the tests",
            "personal",
            Some(REPO),
        );
        // Global rule: no repo, no edges, always applies.
        make_note(db, "global", "never force push", "team", None);
        // Glob-scoped rules.
        make_note(db, "rust", "rustfmt before commit", "team", Some(REPO));
        make_edge(db, "rust", REL_APPLIES_TO_GLOB, "src/**/*.rs");
        make_note(
            db,
            "wrangler",
            "deploy with wrangler",
            "personal",
            Some(REPO),
        );
        make_edge(db, "wrangler", REL_APPLIES_TO_GLOB, "wrangler.toml");
        make_note(db, "docs", "docs use sentence case", "personal", Some(REPO));
        make_edge(db, "docs", REL_APPLIES_TO_GLOB, "docs/**");
        // Tool-scoped rule.
        make_note(db, "bash", "quote paths in bash", "personal", Some(REPO));
        make_edge(db, "bash", REL_APPLIES_TO_TOOL, "bash");
        // Another repo's rule must not leak in.
        make_note(
            db,
            "other",
            "other repo rule",
            "personal",
            Some("github.com/acme/other"),
        );
    }

    fn context_opts(files: &[&str], tools: &[&str]) -> ContextOptions {
        ContextOptions {
            repo: Some(REPO.to_string()),
            files: files.iter().map(|file| file.to_string()).collect(),
            tools: tools.iter().map(|tool| tool.to_string()).collect(),
            ..Default::default()
        }
    }

    fn rule_ids(report: &ContextReport) -> Vec<String> {
        report
            .rules
            .iter()
            .map(|rule| rule.note.id.clone())
            .collect()
    }

    fn has_rule(report: &ContextReport, id: &str) -> bool {
        report.rules.iter().any(|rule| rule.note.id == id)
    }

    #[test]
    fn context_includes_notes_and_hits() {
        let db = Db::open_in_memory().unwrap();
        seed(&db);

        let text = build(
            &db,
            &ContextOptions {
                repo: Some(REPO.to_string()),
                query: Some("deploy".to_string()),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(text.contains("matches for deploy"));
        assert!(text.contains("active notes"));
        assert!(text.contains("wrangler"));

        let session = build(
            &db,
            &ContextOptions {
                session_id: Some("s1".to_string()),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(session.contains("how do we deploy the worker"));
    }

    #[test]
    fn general_rules_always_match_even_with_file_filter() {
        let db = Db::open_in_memory().unwrap();
        seed_rules(&db);

        let report = resolve_context(&db, &context_opts(&["README.md"], &[])).unwrap();
        assert!(has_rule(&report, "general"));
        assert!(has_rule(&report, "global"));
        assert!(!has_rule(&report, "rust"));
        assert!(!has_rule(&report, "wrangler"));
        assert!(!has_rule(&report, "docs"));
        assert!(!has_rule(&report, "other"), "other repos must not leak in");
        assert!(report.text.contains("always run the tests"));
        assert!(report.text.contains("never force push"));
    }

    #[test]
    fn glob_rules_match_exact_and_nested_files() {
        let db = Db::open_in_memory().unwrap();
        seed_rules(&db);

        let report = resolve_context(&db, &context_opts(&["src/commands.rs"], &[])).unwrap();
        assert!(has_rule(&report, "rust"));
        assert!(!has_rule(&report, "docs"));
        let rust = report
            .rules
            .iter()
            .find(|rule| rule.note.id == "rust")
            .unwrap();
        assert_eq!(rust.matched_globs, vec!["src/**/*.rs".to_string()]);
        assert_eq!(rust.globs, vec!["src/**/*.rs".to_string()]);
        assert!(report.text.contains("[glob: src/**/*.rs]"));

        let nested = resolve_context(&db, &context_opts(&["src/db/queries.rs"], &[])).unwrap();
        assert!(has_rule(&nested, "rust"));

        // A pattern without a slash matches at any depth (basename match).
        let nested_manifest =
            resolve_context(&db, &context_opts(&["apps/api/wrangler.toml"], &[])).unwrap();
        assert!(has_rule(&nested_manifest, "wrangler"));
        let wrangler = nested_manifest
            .rules
            .iter()
            .find(|rule| rule.note.id == "wrangler")
            .unwrap();
        assert_eq!(wrangler.matched_globs, vec!["wrangler.toml".to_string()]);

        let root_manifest = resolve_context(&db, &context_opts(&["wrangler.toml"], &[])).unwrap();
        assert!(has_rule(&root_manifest, "wrangler"));
    }

    #[test]
    fn glob_rules_shown_with_tags_without_file_filter() {
        let db = Db::open_in_memory().unwrap();
        seed_rules(&db);

        let report = resolve_context(&db, &context_opts(&[], &[])).unwrap();
        for id in ["general", "global", "rust", "wrangler", "docs", "bash"] {
            assert!(has_rule(&report, id), "{id} should be listed unfiltered");
        }
        assert!(!has_rule(&report, "other"));
        assert!(report.text.contains("[glob: wrangler.toml]"));
        assert!(report.text.contains("[tool: bash]"));
        // No file filter means no matched-glob bookkeeping.
        let rust = report
            .rules
            .iter()
            .find(|rule| rule.note.id == "rust")
            .unwrap();
        assert!(rust.matched_globs.is_empty());
    }

    #[test]
    fn tool_rules_filter_on_tools() {
        let db = Db::open_in_memory().unwrap();
        seed_rules(&db);

        let with_bash = resolve_context(&db, &context_opts(&[], &["bash"])).unwrap();
        assert!(has_rule(&with_bash, "bash"));
        let bash = with_bash
            .rules
            .iter()
            .find(|rule| rule.note.id == "bash")
            .unwrap();
        assert_eq!(bash.matched_tools, vec!["bash".to_string()]);

        let without_bash = resolve_context(&db, &context_opts(&[], &["read"])).unwrap();
        assert!(!has_rule(&without_bash, "bash"));
        // Glob rules stay visible when only tools are filtered.
        assert!(has_rule(&without_bash, "rust"));

        // Files and tools together are an AND across both constraints.
        let both = resolve_context(&db, &context_opts(&["src/main.rs"], &["bash"])).unwrap();
        assert!(has_rule(&both, "rust"));
        assert!(has_rule(&both, "bash"));
        let no_match = resolve_context(&db, &context_opts(&["README.md"], &["read"])).unwrap();
        assert!(!has_rule(&no_match, "rust"));
        assert!(!has_rule(&no_match, "bash"));
        assert!(has_rule(&no_match, "general"));
    }

    #[test]
    fn repo_slug_is_detected_from_cwd() {
        let dir = tempfile::tempdir().unwrap();
        let git = dir.path().join(".git");
        std::fs::create_dir_all(&git).unwrap();
        std::fs::write(git.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        std::fs::write(
            git.join("config"),
            "[core]\n\trepositoryformatversion = 0\n\
             [remote \"origin\"]\n\turl = git@github.com:acme/tape.git\n",
        )
        .unwrap();

        let db = Db::open_in_memory().unwrap();
        seed_rules(&db);

        let report = resolve_context(
            &db,
            &ContextOptions {
                cwd: Some(dir.path().to_path_buf()),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(report.repo_slug.as_deref(), Some(REPO));
        assert!(has_rule(&report, "general"));
        assert!(!has_rule(&report, "other"));
    }

    #[test]
    fn absolute_files_are_made_repo_relative() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open_in_memory().unwrap();
        seed_rules(&db);

        let absolute = dir.path().join("src").join("commands.rs");
        let report = resolve_context(
            &db,
            &ContextOptions {
                repo: Some(REPO.to_string()),
                cwd: Some(dir.path().to_path_buf()),
                files: vec![
                    absolute.to_string_lossy().to_string(),
                    "./src/lib.rs".to_string(),
                ],
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(report.files, vec!["src/commands.rs", "src/lib.rs"]);
        assert!(has_rule(&report, "rust"));
        assert!(report.text.starts_with("# context: 2 changed file(s)"));
    }

    #[test]
    fn report_exposes_rule_metadata() {
        let db = Db::open_in_memory().unwrap();
        seed_rules(&db);

        let report = resolve_context(&db, &context_opts(&["src/main.rs"], &["bash"])).unwrap();
        let ids = rule_ids(&report);
        assert!(!ids.is_empty());
        assert!(report.repo_slug.as_deref() == Some(REPO));
        assert_eq!(report.files, vec!["src/main.rs"]);
        assert!(report.sessions.is_empty());
        assert!(report.hits.is_empty());
        assert_eq!(
            report.text,
            build(&db, &context_opts(&["src/main.rs"], &["bash"])).unwrap()
        );
    }

    #[test]
    fn rules_only_skips_sessions_and_respects_repo_scope() {
        let db = Db::open_in_memory().unwrap();
        seed(&db);
        make_note(&db, "global", "global rule", "team", None);
        make_note(
            &db,
            "other",
            "other repo rule",
            "personal",
            Some("github.com/acme/other"),
        );

        let report = resolve_context(
            &db,
            &ContextOptions {
                repo: Some(REPO.to_string()),
                rules_only: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(report.sessions.is_empty());
        assert!(has_rule(&report, "n1"));
        assert!(has_rule(&report, "global"));
        assert!(!has_rule(&report, "other"));
    }

    #[test]
    fn hook_output_empty_and_bounded_formats() {
        let empty_plain = format_hook_output(&[], HookFormat::Plain, 20);
        assert!(empty_plain.is_empty());
        let empty_agy = format_hook_output(&[], HookFormat::Antigravity, 20);
        assert_eq!(empty_agy, "{}");

        let db = Db::open_in_memory().unwrap();
        seed_rules(&db);
        let report = resolve_context(
            &db,
            &ContextOptions {
                repo: Some(REPO.to_string()),
                rules_only: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(report.rules.len() >= 3);

        let plain = format_hook_output(&report.rules, HookFormat::Plain, 2);
        assert!(plain.starts_with("Pinned rules (tape):\n- "));
        assert!(plain.contains("run `tape notes`"));

        let agy = format_hook_output(&report.rules, HookFormat::Antigravity, 2);
        let parsed: serde_json::Value = serde_json::from_str(&agy).unwrap();
        let msg = parsed["injectSteps"][0]["systemMessage"]["systemMessage"]
            .as_str()
            .unwrap();
        assert_eq!(msg, plain);
    }

    #[test]
    fn context_without_repo_returns_only_global_notes() {
        let non_git = tempfile::tempdir().unwrap();
        let db = Db::open_in_memory().unwrap();
        make_note(&db, "global", "global rule", "personal", None);
        make_note(
            &db,
            "repo-a",
            "repo a rule",
            "personal",
            Some("github.com/a/b"),
        );
        make_note(
            &db,
            "repo-c",
            "repo c rule",
            "personal",
            Some("github.com/c/d"),
        );

        let report_none = resolve_context(
            &db,
            &ContextOptions {
                cwd: Some(non_git.path().to_path_buf()),
                rules_only: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(report_none.repo_slug.is_none());
        assert_eq!(rule_ids(&report_none), vec!["global".to_string()]);

        let report_ab = resolve_context(
            &db,
            &ContextOptions {
                repo: Some("github.com/a/b".to_string()),
                rules_only: true,
                ..Default::default()
            },
        )
        .unwrap();
        let mut ids = rule_ids(&report_ab);
        ids.sort();
        assert_eq!(ids, vec!["global".to_string(), "repo-a".to_string()]);
    }

    #[test]
    fn parse_hook_cwd_handles_common_json_shapes() {
        assert_eq!(
            parse_hook_cwd_from_json(r#"{"cwd":"/tmp/repo"}"#),
            Some(PathBuf::from("/tmp/repo"))
        );
        assert_eq!(
            parse_hook_cwd_from_json(r#"{"workspace":"/tmp/ws"}"#),
            Some(PathBuf::from("/tmp/ws"))
        );
        assert_eq!(
            parse_hook_cwd_from_json(r#"{"workspacePaths":["/tmp/first","/tmp/second"]}"#),
            Some(PathBuf::from("/tmp/first"))
        );
        assert_eq!(parse_hook_cwd_from_json(""), None);
        assert_eq!(parse_hook_cwd_from_json("{}"), None);
        assert_eq!(parse_hook_cwd_from_json("not json"), None);
    }

    #[test]
    fn scoped_only_excludes_unscoped_and_unmatched_rules() {
        let db = Db::open_in_memory().unwrap();
        seed_rules(&db);

        // No files or tools supplied: nothing actively matched.
        let empty = resolve_context(
            &db,
            &ContextOptions {
                repo: Some(REPO.to_string()),
                rules_only: true,
                scoped_only: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(empty.rules.is_empty());

        // Matching file only: keeps matching glob rule, skips unscoped and tool rules.
        let rust_only = resolve_context(
            &db,
            &ContextOptions {
                repo: Some(REPO.to_string()),
                files: vec!["src/commands.rs".to_string()],
                rules_only: true,
                scoped_only: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(rule_ids(&rust_only), vec!["rust".to_string()]);

        // Matching tool only: keeps matching tool rule, skips unscoped and glob rules.
        let bash_only = resolve_context(
            &db,
            &ContextOptions {
                repo: Some(REPO.to_string()),
                tools: vec!["bash".to_string()],
                rules_only: true,
                scoped_only: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(rule_ids(&bash_only), vec!["bash".to_string()]);

        // Unmatched file and tool: returns nothing.
        let unmatched = resolve_context(
            &db,
            &ContextOptions {
                repo: Some(REPO.to_string()),
                files: vec!["README.md".to_string()],
                tools: vec!["read".to_string()],
                rules_only: true,
                scoped_only: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(unmatched.rules.is_empty());

        // Matching both file and tool: returns both scoped rules, still no unscoped rules.
        let both = resolve_context(
            &db,
            &ContextOptions {
                repo: Some(REPO.to_string()),
                files: vec!["src/main.rs".to_string()],
                tools: vec!["bash".to_string()],
                rules_only: true,
                scoped_only: true,
                ..Default::default()
            },
        )
        .unwrap();
        let mut ids = rule_ids(&both);
        ids.sort();
        assert_eq!(ids, vec!["bash".to_string(), "rust".to_string()]);
    }

    #[test]
    fn parse_pre_tool_use_json_handles_claude_antigravity_and_generic_shapes() {
        let claude = parse_pre_tool_use_json(
            r#"{
                "session_id": "sess-abc",
                "cwd": "/tmp/repo",
                "tool_name": "Edit",
                "tool_input": { "file_path": "/tmp/repo/src/lib.rs" }
            }"#,
        );
        assert_eq!(claude.session_id.as_deref(), Some("sess-abc"));
        assert_eq!(claude.cwd, Some(PathBuf::from("/tmp/repo")));
        assert_eq!(claude.tools, vec!["edit"]);
        assert_eq!(claude.files, vec!["/tmp/repo/src/lib.rs"]);

        let agy = parse_pre_tool_use_json(
            r#"{
                "conversationId": "conv-123",
                "workspacePaths": ["/tmp/ws"],
                "toolName": "Write",
                "tool_input": { "TargetFile": "src/main.rs", "Path": "src/other.rs" }
            }"#,
        );
        assert_eq!(agy.session_id.as_deref(), Some("conv-123"));
        assert_eq!(agy.cwd, Some(PathBuf::from("/tmp/ws")));
        assert_eq!(agy.tools, vec!["write"]);
        assert_eq!(agy.files, vec!["src/other.rs", "src/main.rs"]);

        let bash = parse_pre_tool_use_json(
            r#"{"tool_name":"Bash","tool_input":{"command":"git status"}}"#,
        );
        assert_eq!(bash.tools, vec!["bash"]);
        assert!(bash.files.is_empty());
        assert!(bash.session_id.is_none());

        assert_eq!(parse_pre_tool_use_json(""), PreToolUseInput::default());
        assert_eq!(
            parse_pre_tool_use_json("not json"),
            PreToolUseInput::default()
        );
    }

    #[test]
    fn filter_unseen_rules_dedupes_per_session() {
        let db = Db::open_in_memory().unwrap();
        seed_rules(&db);
        let dir = tempfile::tempdir().unwrap();

        let matched = resolve_context(
            &db,
            &ContextOptions {
                repo: Some(REPO.to_string()),
                files: vec!["src/main.rs".to_string()],
                scoped_only: true,
                rules_only: true,
                ..Default::default()
            },
        )
        .unwrap()
        .rules;
        assert_eq!(matched.len(), 1);

        // First call for session-1 emits the rule.
        let first = filter_unseen_rules_in_dir(matched.clone(), Some("session-1"), dir.path());
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].note.id, "rust");

        // Second call for session-1 returns empty.
        let second = filter_unseen_rules_in_dir(matched.clone(), Some("session-1"), dir.path());
        assert!(second.is_empty());

        // Different session still receives the rule.
        let other_sess = filter_unseen_rules_in_dir(matched.clone(), Some("session-2"), dir.path());
        assert_eq!(other_sess.len(), 1);

        // Missing session id does not filter.
        let no_sess = filter_unseen_rules_in_dir(matched.clone(), None, dir.path());
        assert_eq!(no_sess.len(), 1);

        // Adding a new rule emits only the new one for session-1.
        let with_bash = resolve_context(
            &db,
            &ContextOptions {
                repo: Some(REPO.to_string()),
                files: vec!["src/main.rs".to_string()],
                tools: vec!["bash".to_string()],
                scoped_only: true,
                rules_only: true,
                ..Default::default()
            },
        )
        .unwrap()
        .rules;
        let incremental = filter_unseen_rules_in_dir(with_bash, Some("session-1"), dir.path());
        assert_eq!(incremental.len(), 1);
        assert_eq!(incremental[0].note.id, "bash");

        assert_eq!(
            sanitize_session_key("a/b:c_1-2"),
            Some("abc_1-2".to_string())
        );
        assert_eq!(sanitize_session_key("///"), None);
    }

    #[test]
    fn context_files_enriches_with_recent_touched_sessions() {
        let db = Db::open_in_memory().unwrap();
        for (i, ts) in [(1, 1000), (2, 2000), (3, 3000), (4, 4000)] {
            let sid = format!("sess-{i}");
            db.insert_session(&SessionRow {
                id: sid.clone(),
                parent_session_id: None,
                root_session_id: None,
                parent_tool_call_id: None,
                agent_name: None,
                harness: "pi".to_string(),
                native_id: None,
                repo_slug: Some(REPO.to_string()),
                project_path: "/tmp/tape".to_string(),
                git_branch: None,
                author_id: "alice".to_string(),
                machine_id: "m1".to_string(),
                started_at: ts,
                meta: None,
                first_user_preview: None,
            })
            .unwrap();
            db.insert_message(&MessageRow {
                id: format!("msg-{i}"),
                session_id: sid.clone(),
                parent_id: None,
                role: "user".to_string(),
                content: format!("worked on commands in {i}"),
                author_id: "alice".to_string(),
                machine_id: "m1".to_string(),
                timestamp: ts,
                meta: None,
            })
            .unwrap();
            make_edge(&db, &sid, "touched_file", "src/commands.rs");
        }

        let report = resolve_context(&db, &context_opts(&["src/commands.rs"], &[])).unwrap();
        assert_eq!(report.file_sessions.len(), 3);
        assert_eq!(report.file_sessions[0].session_id, "sess-4");
        assert!(report
            .text
            .contains("## recent sessions touching these files"));
        assert!(report.text.contains("worked on commands in 4"));

        // rules_only must skip file_sessions lookup completely.
        let rules_only = resolve_context(
            &db,
            &ContextOptions {
                repo: Some(REPO.to_string()),
                files: vec!["src/commands.rs".to_string()],
                rules_only: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(rules_only.file_sessions.is_empty());
        assert!(!rules_only
            .text
            .contains("recent sessions touching these files"));
    }
}
