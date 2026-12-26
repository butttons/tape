//! Output formatting helpers.
//!
//! Two output modes: pretty (token-efficient text / TSV) and `--json` (the
//! serde representation of the `db` row structs, kept stable for scripts).
//!
//! Human output is deliberately compact: search hits are TSV (one hit per
//! line, tab-separated) and rule listings are one line per rule so an agent can
//! paste `tape context` straight into a prompt.

use std::collections::{HashMap, HashSet};

use anyhow::Result;
use chrono::{DateTime, SecondsFormat, Utc};
use serde::Serialize;
use serde_json::Value;

use crate::context::{ContextReport, MatchedRule};
use crate::db::{
    DiagnoseEntry, EdgeRow, FileHistoryEntry, NoteRow, SearchHit, SessionRow, KIND_MESSAGE,
    KIND_NOTE, KIND_TOOL_CALL,
};

/// Edge relation for a glob a rule applies to.
pub const REL_APPLIES_TO_GLOB: &str = "applies_to_glob";
/// Edge relation for a tool a rule applies to.
pub const REL_APPLIES_TO_TOOL: &str = "applies_to_tool";
/// Edge relation linking a session to a git commit.
pub const REL_LINKED_COMMIT: &str = "linked_commit";
/// Edge relation linking a session to a file it touched.
pub const REL_TOUCHED_FILE: &str = "touched_file";
/// Edge relation linking a session to a command that failed.
pub const REL_FAILED_CMD: &str = "failed_cmd";

/// Pretty JSON (two-space indent, trailing newline added by the caller).
pub fn to_json<T: Serialize + ?Sized>(value: &T) -> Result<String> {
    Ok(serde_json::to_string_pretty(value)?)
}

/// Compact single-line JSON, for JSONL.
pub fn to_json_line<T: Serialize + ?Sized>(value: &T) -> Result<String> {
    Ok(serde_json::to_string(value)?)
}

/// Format epoch milliseconds as RFC 3339 UTC (`2024-01-01T00:00:00Z`).
pub fn format_timestamp(ms: i64) -> String {
    match DateTime::<Utc>::from_timestamp_millis(ms) {
        Some(dt) => dt.to_rfc3339_opts(SecondsFormat::Secs, true),
        None => format!("{ms}ms"),
    }
}

/// Format epoch milliseconds as `YYYY-MM-DD HH:MM` for tables.
pub fn format_timestamp_short(ms: i64) -> String {
    match DateTime::<Utc>::from_timestamp_millis(ms) {
        Some(dt) => dt.format("%Y-%m-%d %H:%M").to_string(),
        None => format!("{ms}ms"),
    }
}

/// First `n` characters of an id (ids are UUIDs, so byte slicing is safe, but
/// do it on chars anyway).
pub fn short_id(id: &str) -> String {
    id.chars().take(8).collect()
}

/// Collapse whitespace to single spaces and truncate on a char boundary.
pub fn one_line(text: &str, max_chars: usize) -> String {
    let collapsed = text.split_whitespace().collect::<Vec<_>>().join(" ");
    truncate(&collapsed, max_chars)
}

/// Default line bound for piped non-JSON output on `search`, `get`, and `list`.
pub const DEFAULT_PIPED_MAX_LINES: usize = 80;

/// Default character bound for piped non-JSON output on `search`, `get`, and `list`.
pub const DEFAULT_PIPED_MAX_CHARS: usize = 8_000;

/// Truncate to `max_chars`, appending `...` when cut.
pub fn truncate(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_string();
    }
    let mut out: String = text.chars().take(max_chars.saturating_sub(3)).collect();
    out.push_str("...");
    out
}

/// Bound stdout text to at most `max_lines` and `max_chars` (char-safe),
/// appending a clear footer when truncated.
pub fn bound_output(text: &str, max_lines: usize, max_chars: usize) -> String {
    let total_lines = text.lines().count();
    let total_chars = text.chars().count();
    if total_lines <= max_lines && total_chars <= max_chars {
        return text.to_string();
    }

    let mut kept_lines: Vec<String> = Vec::new();
    let mut used_chars = 0usize;
    for line in text.lines() {
        if kept_lines.len() >= max_lines {
            break;
        }
        let line_chars = line.chars().count();
        let sep = usize::from(!kept_lines.is_empty());
        if used_chars + sep + line_chars > max_chars {
            if kept_lines.is_empty() {
                let slice: String = line.chars().take(max_chars).collect();
                used_chars = slice.chars().count();
                kept_lines.push(slice);
            }
            break;
        }
        used_chars += sep + line_chars;
        kept_lines.push(line.to_string());
    }

    let kept_line_count = kept_lines.len();
    let omitted_lines = total_lines.saturating_sub(kept_line_count);
    let omitted_chars = total_chars.saturating_sub(used_chars);
    let mut out = kept_lines.join("\n");
    out.push_str(&format!(
        "\n... ({omitted_chars} chars, {omitted_lines} lines omitted; pass --full for all)"
    ));
    out
}

/// Render search hits as compact TSV, one hit per line.
///
/// Columns: `id`, `kind`, `root_session`, `role`, `repo`, `author`, `snippet`.
/// Tabs separate columns so `tape search ... | cut -f1` / `awk -F'\t'` work.
pub fn render_search_hits(hits: &[SearchHit]) -> String {
    if hits.is_empty() {
        return "no results".to_string();
    }
    let mut lines = Vec::with_capacity(hits.len());
    for hit in hits {
        let kind = match hit.kind.as_str() {
            KIND_MESSAGE => "message",
            KIND_TOOL_CALL => "tool",
            KIND_NOTE => "note",
            other => other,
        };
        let root = hit
            .root_session_id
            .as_deref()
            .map(short_id)
            .unwrap_or_else(|| "-".to_string());
        lines.push(format!(
            "{}\t{}\t{}\t{}\t{}\t{}\t{}",
            short_id(&hit.id),
            kind,
            root,
            hit.role_or_name,
            hit.repo_slug.as_deref().unwrap_or("-"),
            hit.author_id,
            one_line(&hit.snippet, 200),
        ));
    }
    lines.join("\n")
}

/// Render file-history entries (used by `tape history`).
pub fn render_file_history(entries: &[FileHistoryEntry]) -> String {
    if entries.is_empty() {
        return "no matching sessions".to_string();
    }
    let headers = vec![
        "WHEN".to_string(),
        "HARNESS".to_string(),
        "REPO".to_string(),
        "BRANCH".to_string(),
        "ID".to_string(),
        "FILES".to_string(),
        "FIRST USER MSG".to_string(),
    ];
    let rows: Vec<Vec<String>> = entries
        .iter()
        .map(|entry| {
            vec![
                format_timestamp_short(entry.started_at),
                entry.harness.clone(),
                entry.repo_slug.clone().unwrap_or_else(|| "-".to_string()),
                entry.git_branch.clone().unwrap_or_else(|| "-".to_string()),
                short_id(&entry.session_id),
                one_line(&entry.matched_files.join(", "), 48),
                entry
                    .first_user_message
                    .as_deref()
                    .map(|msg| one_line(msg, 60))
                    .unwrap_or_else(|| "-".to_string()),
            ]
        })
        .collect();
    render_table(&headers, &rows)
}

/// Render compact file-session bullets for `tape context --files`.
pub fn render_context_file_sessions(entries: &[FileHistoryEntry]) -> String {
    entries
        .iter()
        .map(|entry| {
            let files = entry.matched_files.join(", ");
            let preview = entry
                .first_user_message
                .as_deref()
                .map(|msg| format!(": {}", one_line(msg, 100)))
                .unwrap_or_default();
            format!(
                "- {} ({}, {}, {}){preview}",
                short_id(&entry.session_id),
                format_timestamp_short(entry.started_at),
                entry.harness,
                one_line(&files, 60),
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Render diagnose entries (used by `tape diagnose`).
pub fn render_diagnose_entries(entries: &[DiagnoseEntry]) -> String {
    if entries.is_empty() {
        return "no matching errors".to_string();
    }
    let mut blocks = Vec::with_capacity(entries.len());
    for entry in entries {
        let repo = entry.repo_slug.as_deref().unwrap_or("-");
        let tool = entry.tool_name.as_deref().unwrap_or("error");
        let failure = one_line(&entry.failure_snippet, 160);
        let resolution = entry
            .resolution_snippet
            .as_deref()
            .map(|msg| one_line(msg, 200))
            .unwrap_or_else(|| "(no following assistant message)".to_string());
        blocks.push(format!(
            "[{}] {} ({}, {})\n  error: {tool}: {failure}\n  fix:   {resolution}",
            format_timestamp_short(entry.timestamp),
            short_id(&entry.session_id),
            entry.harness,
            repo,
        ));
    }
    blocks.join("\n\n")
}

/// Render sessions as an aligned table.
pub fn render_sessions(sessions: &[SessionRow]) -> String {
    if sessions.is_empty() {
        return "no sessions".to_string();
    }
    let headers = vec![
        "WHEN".to_string(),
        "HARNESS".to_string(),
        "AUTHOR".to_string(),
        "REPO".to_string(),
        "BRANCH".to_string(),
        "ID".to_string(),
        "PREVIEW".to_string(),
    ];
    let rows: Vec<Vec<String>> = sessions
        .iter()
        .map(|session| {
            let preview = session
                .first_user_preview
                .as_deref()
                .map(|p| one_line(p, 60))
                .filter(|p| !p.is_empty())
                .unwrap_or_else(|| "-".to_string());
            vec![
                format_timestamp_short(session.started_at),
                session.harness.clone(),
                session.author_id.clone(),
                session.repo_slug.clone().unwrap_or_else(|| "-".to_string()),
                session
                    .git_branch
                    .clone()
                    .unwrap_or_else(|| "-".to_string()),
                short_id(&session.id),
                preview,
            ]
        })
        .collect();
    render_table(&headers, &rows)
}

/// Render sessions as compact TSV without decorative column padding (for piped stdout).
pub fn render_sessions_compact(sessions: &[SessionRow]) -> String {
    if sessions.is_empty() {
        return "no sessions".to_string();
    }
    let mut lines = Vec::with_capacity(sessions.len() + 1);
    lines.push("WHEN\tHARNESS\tAUTHOR\tREPO\tBRANCH\tID\tPREVIEW".to_string());
    for session in sessions {
        let preview = session
            .first_user_preview
            .as_deref()
            .map(|p| one_line(p, 80))
            .filter(|p| !p.is_empty())
            .unwrap_or_else(|| "-".to_string());
        lines.push(format!(
            "{}\t{}\t{}\t{}\t{}\t{}\t{}",
            format_timestamp_short(session.started_at),
            session.harness,
            session.author_id,
            session.repo_slug.as_deref().unwrap_or("-"),
            session.git_branch.as_deref().unwrap_or("-"),
            short_id(&session.id),
            preview,
        ));
    }
    lines.join("\n")
}

/// Render arbitrary rows (used by `tape list`, `tape sql`, ...).
pub fn render_table(headers: &[String], rows: &[Vec<String>]) -> String {
    render_table_with_options(headers, rows, false)
}

/// Render arbitrary rows, optionally keeping full cell text without collapsing
/// whitespace or truncating at 60 characters.
pub fn render_table_with_options(
    headers: &[String],
    rows: &[Vec<String>],
    no_truncate: bool,
) -> String {
    if headers.is_empty() {
        return String::new();
    }
    let mut widths: Vec<usize> = headers.iter().map(|h| h.chars().count()).collect();
    let mut body: Vec<Vec<String>> = Vec::with_capacity(rows.len());
    for row in rows {
        let cells: Vec<String> = row
            .iter()
            .map(|cell| {
                if no_truncate {
                    cell.clone()
                } else {
                    one_line(cell, 60)
                }
            })
            .collect();
        for (idx, cell) in cells.iter().enumerate() {
            if idx < widths.len() {
                let cell_width = if no_truncate {
                    cell.lines()
                        .map(|line| line.chars().count())
                        .max()
                        .unwrap_or(0)
                } else {
                    cell.chars().count()
                };
                widths[idx] = widths[idx].max(cell_width);
            }
        }
        body.push(cells);
    }

    let mut out = String::new();
    out.push_str(&render_cells(headers, &widths));
    out.push('\n');
    for row in &body {
        if no_truncate && row.iter().any(|cell| cell.contains('\n')) {
            let split: Vec<Vec<&str>> = row.iter().map(|cell| cell.split('\n').collect()).collect();
            let height = split.iter().map(Vec::len).max().unwrap_or(1);
            for line_idx in 0..height {
                let visual: Vec<String> = split
                    .iter()
                    .map(|lines| lines.get(line_idx).copied().unwrap_or("").to_string())
                    .collect();
                out.push_str(&render_cells(&visual, &widths));
                out.push('\n');
            }
        } else {
            out.push_str(&render_cells(row, &widths));
            out.push('\n');
        }
    }
    out.trim_end().to_string()
}

/// Render a `tape sql` result table (JSON values converted for display).
pub fn render_sql_table(headers: &[String], rows: &[Vec<Value>]) -> String {
    render_sql_table_full(headers, rows, false)
}

/// Render a `tape sql` result table, optionally disabling truncation.
pub fn render_sql_table_full(headers: &[String], rows: &[Vec<Value>], no_truncate: bool) -> String {
    let rows: Vec<Vec<String>> = rows
        .iter()
        .map(|row| row.iter().map(display_value).collect())
        .collect();
    render_table_with_options(headers, &rows, no_truncate)
}

/// Render a `tape sql` result as tab-separated values with a header line.
pub fn render_sql_tsv(headers: &[String], rows: &[Vec<Value>]) -> String {
    if headers.is_empty() {
        return String::new();
    }
    let mut lines = Vec::with_capacity(rows.len() + 1);
    lines.push(headers.join("\t"));
    for row in rows {
        let cells: Vec<String> = row
            .iter()
            .map(|value| {
                display_value(value)
                    .replace('\t', "\\t")
                    .replace('\n', "\\n")
                    .replace('\r', "\\r")
            })
            .collect();
        lines.push(cells.join("\t"));
    }
    lines.join("\n")
}

/// Render a `tape sql` result as a pretty JSON array of row objects.
pub fn render_sql_json(headers: &[String], rows: &[Vec<Value>]) -> Result<String> {
    let objects: Vec<Value> = rows
        .iter()
        .map(|row| {
            let mut object = serde_json::Map::new();
            for (idx, column) in headers.iter().enumerate() {
                object.insert(column.clone(), row.get(idx).cloned().unwrap_or(Value::Null));
            }
            Value::Object(object)
        })
        .collect();
    to_json(&objects)
}

fn display_value(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

// ---------------------------------------------------------------------------
// Trees, rules and notes
// ---------------------------------------------------------------------------

/// Render sessions as an indented parent -> child tree.
///
/// Roots keep the input order; every child is nested under its parent with a
/// `  |- [agent_name]` marker plus the `parent_tool_call_id` that spawned it.
/// Rows whose parent is not in `sessions` render as roots so nothing is lost
/// when `--limit` cuts the tree off.
pub fn render_session_tree(sessions: &[SessionRow]) -> String {
    if sessions.is_empty() {
        return "no sessions".to_string();
    }
    let ids: HashSet<&str> = sessions.iter().map(|session| session.id.as_str()).collect();
    let mut children: HashMap<&str, Vec<&SessionRow>> = HashMap::new();
    for session in sessions {
        if let Some(parent) = session.parent_session_id.as_deref() {
            if ids.contains(parent) {
                children.entry(parent).or_default().push(session);
            }
        }
    }

    let mut out: Vec<String> = Vec::new();
    let mut seen: HashSet<&str> = HashSet::new();
    for session in sessions {
        let parent_present = session
            .parent_session_id
            .as_deref()
            .is_some_and(|parent| ids.contains(parent));
        if !parent_present {
            push_tree_line(session, 0, &children, &mut seen, &mut out);
        }
    }
    for session in sessions {
        if !seen.contains(session.id.as_str()) {
            push_tree_line(session, 0, &children, &mut seen, &mut out);
        }
    }
    out.join("\n")
}

fn push_tree_line<'a>(
    session: &'a SessionRow,
    depth: usize,
    children: &HashMap<&'a str, Vec<&'a SessionRow>>,
    seen: &mut HashSet<&'a str>,
    out: &mut Vec<String>,
) {
    if !seen.insert(session.id.as_str()) {
        return;
    }
    let indent = "  ".repeat(depth);
    let line = if depth == 0 {
        format!(
            "{indent}{}  {}  {}  {}  {}  {}",
            format_timestamp_short(session.started_at),
            session.harness,
            session.author_id,
            session.repo_slug.as_deref().unwrap_or("-"),
            session.git_branch.as_deref().unwrap_or("-"),
            short_id(&session.id),
        )
    } else {
        let agent = session.agent_name.as_deref().unwrap_or("subagent");
        let via = session
            .parent_tool_call_id
            .as_deref()
            .map(short_id)
            .unwrap_or_else(|| "-".to_string());
        format!(
            "{indent}|- [{agent}] {}  {}  {}  via {via}",
            short_id(&session.id),
            session.harness,
            session.author_id,
        )
    };
    out.push(line);
    if let Some(kids) = children.get(session.id.as_str()) {
        for kid in kids {
            push_tree_line(kid, depth + 1, children, seen, out);
        }
    }
}

/// Maximum characters of rule content emitted per rule in SessionStart hooks.
pub const HOOK_RULE_MAX_CHARS: usize = 600;

/// Maximum total characters across all rendered rule lines in SessionStart hooks.
pub const HOOK_TOTAL_MAX_CHARS: usize = 4000;

/// Render matched rules as a compact, bounded bullet list for SessionStart hooks.
///
/// Caps each rule's content at [`HOOK_RULE_MAX_CHARS`] characters and stops once
/// either `max_rules` or [`HOOK_TOTAL_MAX_CHARS`] is reached (always emitting at
/// least one rule if any matched).
///
/// Returns an empty string when there are no matching rules or `max_rules == 0`.
pub fn render_hook_rules(rules: &[MatchedRule], max_rules: usize) -> String {
    render_hook_rules_with_budget(rules, max_rules, HOOK_TOTAL_MAX_CHARS)
}

/// Like [`render_hook_rules`], with an explicit total character budget across
/// the rendered rule lines.
pub fn render_hook_rules_with_budget(
    rules: &[MatchedRule],
    max_rules: usize,
    max_total_chars: usize,
) -> String {
    if rules.is_empty() || max_rules == 0 {
        return String::new();
    }
    let mut lines = Vec::with_capacity(rules.len().min(max_rules) + 2);
    lines.push("Pinned rules (tape):".to_string());
    let mut emitted = 0usize;
    let mut used_chars = 0usize;
    for rule in rules.iter().take(max_rules) {
        let mut line = format!("- [{}]", rule.note.scope);
        if !rule.globs.is_empty() {
            line.push_str(&format!(" [glob: {}]", rule.globs.join(", ")));
        }
        if !rule.tools.is_empty() {
            line.push_str(&format!(" [tool: {}]", rule.tools.join(", ")));
        }
        line.push(' ');
        line.push_str(&one_line(&rule.note.content, HOOK_RULE_MAX_CHARS));
        let line_chars = line.chars().count();
        if emitted > 0 && used_chars.saturating_add(line_chars) > max_total_chars {
            break;
        }
        used_chars = used_chars.saturating_add(line_chars);
        emitted += 1;
        lines.push(line);
    }
    if rules.len() > emitted {
        lines.push(format!(
            "- ... ({} more; run `tape notes`)",
            rules.len() - emitted
        ));
    }
    lines.join("\n")
}

/// Render the matched rules of a [`ContextReport`], one line per rule.
///
/// Format: `[scope] (short-id) [glob: ...] [tool: ...] [by author] content`.
/// Ids are truncated here because these lines go into agent prompts; use
/// [`render_notes`] when you need copy-pasteable full ids.
/// Returns an empty string when nothing matched.
pub fn render_context_rules(report: &ContextReport) -> String {
    report
        .rules
        .iter()
        .map(|rule| {
            rule_line(
                &rule.note.scope,
                &short_id(&rule.note.id),
                None,
                &rule.note.author_id,
                &rule.note.content,
                &rule.globs,
                &rule.tools,
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Render active notes plus their `applies_to_*` edges, one line per note.
///
/// Full ids are printed so the output can be piped straight into
/// `supersede` / `unpin` / `promote`.
pub fn render_notes(notes: &[NoteRow], edges_by_note: &HashMap<String, Vec<EdgeRow>>) -> String {
    render_notes_at(notes, edges_by_note, chrono::Utc::now().timestamp_millis())
}

/// Like [`render_notes`], evaluating expiry labels against `now_ms`.
pub fn render_notes_at(
    notes: &[NoteRow],
    edges_by_note: &HashMap<String, Vec<EdgeRow>>,
    now_ms: i64,
) -> String {
    if notes.is_empty() {
        return "no notes".to_string();
    }
    notes
        .iter()
        .map(|note| {
            let empty: Vec<EdgeRow> = Vec::new();
            let edges = edges_by_note.get(&note.id).unwrap_or(&empty);
            let globs = edge_targets(edges, REL_APPLIES_TO_GLOB);
            let tools = edge_targets(edges, REL_APPLIES_TO_TOOL);
            let mut line = rule_line(
                &note.scope,
                &note.id,
                Some(note.repo_slug.as_deref().unwrap_or("global")),
                &note.author_id,
                &note.content,
                &globs,
                &tools,
            );
            if let Some(expires_at) = note.expires_at {
                let label = if expires_at <= now_ms {
                    "expired"
                } else {
                    "expires"
                };
                line.push_str(&format!(
                    " [{label}: {}Z]",
                    format_timestamp_short(expires_at)
                ));
            }
            line
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn edge_targets(edges: &[EdgeRow], rel: &str) -> Vec<String> {
    edges
        .iter()
        .filter(|edge| edge.rel == rel)
        .map(|edge| edge.dst_id.clone())
        .collect()
}

/// One rule line. `id` is rendered verbatim: callers decide whether to pass a
/// short id (prompt context) or the full id (`tape notes`).
fn rule_line(
    scope: &str,
    id: &str,
    repo_slug: Option<&str>,
    author: &str,
    content: &str,
    globs: &[String],
    tools: &[String],
) -> String {
    let mut line = format!("[{scope}] ({id})");
    if let Some(repo_slug) = repo_slug {
        line.push_str(&format!(" [{repo_slug}]"));
    }
    if !globs.is_empty() {
        line.push_str(&format!(" [glob: {}]", globs.join(", ")));
    }
    if !tools.is_empty() {
        line.push_str(&format!(" [tool: {}]", tools.join(", ")));
    }
    if content.is_empty() {
        line.push_str(" [tombstone]");
    } else {
        line.push_str(&format!(" [by {author}] {}", one_line(content, 300)));
    }
    line
}

fn render_cells(cells: &[String], widths: &[usize]) -> String {
    cells
        .iter()
        .enumerate()
        .map(|(idx, cell)| format!("{:<width$}", cell, width = widths[idx]))
        .collect::<Vec<_>>()
        .join("  ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamps_render_in_utc() {
        assert_eq!(format_timestamp(0), "1970-01-01T00:00:00Z");
        assert_eq!(format_timestamp_short(0), "1970-01-01 00:00");
    }

    #[test]
    fn truncation_is_char_safe() {
        assert_eq!(truncate("hello", 10), "hello");
        assert_eq!(truncate("hello world", 8), "hello...");
        assert_eq!(one_line("a\n  b\tc", 50), "a b c");
    }

    #[test]
    fn table_renderer_aligns_columns() {
        let headers = vec!["id".to_string(), "value".to_string()];
        let rows = vec![
            vec!["1".to_string(), "one".to_string()],
            vec!["22".to_string(), "NULL".to_string()],
        ];
        let rendered = render_table(&headers, &rows);
        assert!(rendered.contains("id"));
        assert!(rendered.contains("NULL"));
        assert_eq!(rendered.lines().count(), 3);
    }

    #[test]
    fn sql_values_display_nicely() {
        let headers = vec!["id".to_string()];
        let rows = vec![vec![Value::from(1)], vec![Value::Null]];
        let rendered = render_sql_table(&headers, &rows);
        assert!(rendered.contains("NULL"));
        assert!(rendered.contains('1'));
    }

    #[test]
    fn sql_table_respects_no_truncate_and_formats() {
        let long_sql = "CREATE TABLE example (\n    id TEXT PRIMARY KEY,\n    description TEXT NOT NULL DEFAULT 'abcdefghijklmnopqrstuvwxyz0123456789'\n)";
        let headers = vec!["name".to_string(), "sql".to_string()];
        let rows = vec![vec![Value::from("example"), Value::from(long_sql)]];

        let truncated = render_sql_table_full(&headers, &rows, false);
        assert!(
            truncated.contains("..."),
            "expected truncation: {truncated}"
        );
        assert!(!truncated.contains("0123456789"), "{truncated}");

        let full = render_sql_table_full(&headers, &rows, true);
        assert!(!full.contains("..."), "unexpected truncation: {full}");
        assert!(full.contains("0123456789"), "{full}");
        assert!(full.lines().count() >= 4, "expected multiline cell: {full}");

        let tsv = render_sql_tsv(&headers, &rows);
        let tsv_lines: Vec<&str> = tsv.lines().collect();
        assert_eq!(tsv_lines.len(), 2);
        assert_eq!(tsv_lines[0], "name\tsql");
        assert!(tsv_lines[1].starts_with("example\tCREATE TABLE example (\\n"));
        assert!(tsv_lines[1].contains("0123456789"));

        let json_out = render_sql_json(&headers, &rows).unwrap();
        let parsed: Value = serde_json::from_str(&json_out).unwrap();
        assert_eq!(parsed[0]["name"], Value::from("example"));
        assert_eq!(parsed[0]["sql"], Value::from(long_sql));
    }

    fn hit(kind: &str, id: &str, root: Option<&str>) -> SearchHit {
        SearchHit {
            kind: kind.to_string(),
            id: id.to_string(),
            session_id: Some("sess-1".to_string()),
            root_session_id: root.map(|value| value.to_string()),
            repo_slug: Some("github.com/acme/tape".to_string()),
            author_id: "alice".to_string(),
            role_or_name: "user".to_string(),
            timestamp: 0,
            snippet: "the [deploy] step".to_string(),
        }
    }

    #[test]
    fn search_hits_render_as_tsv_with_root_session() {
        let hits = vec![
            hit(KIND_MESSAGE, "11111111-aaaa", Some("root-session-id")),
            hit(KIND_NOTE, "22222222-bbbb", None),
        ];
        let rendered = render_search_hits(&hits);
        let lines: Vec<&str> = rendered.lines().collect();
        assert_eq!(lines.len(), 2);

        let cols: Vec<&str> = lines[0].split('\t').collect();
        assert_eq!(cols.len(), 7);
        assert_eq!(cols[0], "11111111");
        assert_eq!(cols[1], "message");
        assert_eq!(cols[2], "root-ses");
        assert_eq!(cols[3], "user");
        assert_eq!(cols[4], "github.com/acme/tape");
        assert_eq!(cols[5], "alice");
        assert_eq!(cols[6], "the [deploy] step");

        let note_cols: Vec<&str> = lines[1].split('\t').collect();
        assert_eq!(note_cols[1], "note");
        assert_eq!(note_cols[2], "-");
        assert_eq!(render_search_hits(&[]), "no results");
    }

    fn session(id: &str, parent: Option<&str>, agent: Option<&str>, when: i64) -> SessionRow {
        SessionRow {
            id: id.to_string(),
            parent_session_id: parent.map(|value| value.to_string()),
            root_session_id: parent.map(|_| "root-0001".to_string()),
            parent_tool_call_id: parent.map(|_| "tc-remote-1".to_string()),
            agent_name: agent.map(|value| value.to_string()),
            harness: "pi".to_string(),
            native_id: None,
            repo_slug: Some("github.com/acme/tape".to_string()),
            project_path: "/tmp/tape".to_string(),
            git_branch: Some("main".to_string()),
            author_id: "alice".to_string(),
            machine_id: "m1".to_string(),
            started_at: when,
            meta: None,
            first_user_preview: None,
        }
    }

    #[test]
    fn session_tree_indents_parent_then_children() {
        let sessions = vec![
            session("root-0001", None, None, 1_700_000_000_000),
            session(
                "child-001",
                Some("root-0001"),
                Some("scout"),
                1_700_000_001_000,
            ),
            session("grand-001", Some("child-001"), None, 1_700_000_002_000),
            session("orphan-01", Some("missing-1"), None, 1_700_000_003_000),
        ];
        let rendered = render_session_tree(&sessions);
        let lines: Vec<&str> = rendered.lines().collect();
        assert_eq!(lines.len(), 4);

        assert!(lines[0].starts_with("2023-11-14"));
        assert!(!lines[0].contains("|-"));
        assert!(lines[0].contains("github.com/acme/tape"));

        assert!(lines[1].starts_with("  |- [scout] child-00"));
        assert!(lines[1].contains("via tc-remot"));

        assert!(lines[2].starts_with("    |- [subagent] grand-00"));

        let orphan = lines[3];
        assert!(!orphan.contains("|-"));
        assert!(orphan.contains("orphan-0"));
        assert_eq!(render_session_tree(&[]), "no sessions");
    }

    fn note(id: &str, scope: &str, repo: Option<&str>, content: &str) -> NoteRow {
        NoteRow {
            id: id.to_string(),
            content: content.to_string(),
            scope: scope.to_string(),
            repo_slug: repo.map(|value| value.to_string()),
            source_msg_id: None,
            supersedes_id: None,
            is_tombstone: false,
            author_id: "alice".to_string(),
            machine_id: "m1".to_string(),
            created_at: 1_700_000_000_000,
            expires_at: None,
        }
    }

    fn edge(src: &str, rel: &str, dst: &str) -> EdgeRow {
        EdgeRow {
            id: "e1".to_string(),
            src_id: src.to_string(),
            rel: rel.to_string(),
            dst_id: dst.to_string(),
            scope: "personal".to_string(),
            author_id: "alice".to_string(),
            machine_id: "m1".to_string(),
            created_at: 1_700_000_000_000,
        }
    }

    #[test]
    fn context_rules_render_scope_tags_and_content() {
        let report = ContextReport {
            repo_slug: Some("github.com/acme/tape".to_string()),
            files: vec!["src/lib.rs".to_string()],
            rules: vec![crate::context::MatchedRule {
                note: note("abcdef0123", "team", None, "run cargo fmt before commit"),
                matched_globs: vec!["src/**/*.rs".to_string()],
                matched_tools: Vec::new(),
                globs: vec!["src/**/*.rs".to_string()],
                tools: vec!["bash".to_string()],
            }],
            sessions: Vec::new(),
            file_sessions: Vec::new(),
            hits: Vec::new(),
            text: String::new(),
        };
        let rendered = render_context_rules(&report);
        assert_eq!(
            rendered,
            "[team] (abcdef01) [glob: src/**/*.rs] [tool: bash] [by alice] run cargo fmt before commit"
        );

        let empty = ContextReport::default();
        assert!(render_context_rules(&empty).is_empty());
    }

    #[test]
    fn notes_render_edges() {
        let notes = vec![
            note(
                "note-a",
                "personal",
                Some("github.com/acme/tape"),
                "use pnpm",
            ),
            note("note-b", "team", None, "never force push"),
        ];
        let mut edges: HashMap<String, Vec<EdgeRow>> = HashMap::new();
        edges.insert(
            "note-a".to_string(),
            vec![
                edge("note-a", REL_APPLIES_TO_GLOB, "pnpm-lock.yaml"),
                edge("note-a", REL_APPLIES_TO_TOOL, "bash"),
            ],
        );
        let rendered = render_notes(&notes, &edges);
        let lines: Vec<&str> = rendered.lines().collect();
        assert_eq!(lines.len(), 2);
        assert!(lines[0].starts_with("[personal] (note-a) [github.com/acme/tape]"));
        assert!(lines[0].contains("[glob: pnpm-lock.yaml]"));
        assert!(lines[0].contains("[tool: bash]"));
        assert!(lines[0].ends_with("use pnpm"));
        assert!(lines[1].starts_with("[team] (note-b) [global]"));
        assert_eq!(render_notes(&[], &edges), "no notes");
    }

    #[test]
    fn hook_rules_preserve_up_to_600_chars_and_truncate_above() {
        let len_400 = "a".repeat(400);
        let len_650 = "b".repeat(650);
        let rules = vec![
            crate::context::MatchedRule {
                note: note("r1", "personal", None, &len_400),
                matched_globs: Vec::new(),
                matched_tools: Vec::new(),
                globs: Vec::new(),
                tools: Vec::new(),
            },
            crate::context::MatchedRule {
                note: note("r2", "personal", None, &len_650),
                matched_globs: Vec::new(),
                matched_tools: Vec::new(),
                globs: Vec::new(),
                tools: Vec::new(),
            },
        ];
        let rendered = render_hook_rules(&rules, 10);
        let lines: Vec<&str> = rendered.lines().collect();
        assert_eq!(lines.len(), 3);
        assert!(
            lines[1].contains(&len_400),
            "400-char rule must not be truncated at 240 chars"
        );
        assert!(
            !lines[1].ends_with("..."),
            "400-char rule must remain intact"
        );
        assert!(
            lines[2].ends_with("..."),
            "650-char rule must be truncated at 600 chars"
        );
        assert!(
            !lines[2].contains(&len_650),
            "650-char rule must not be emitted in full"
        );
        let prefix = "- [personal] ";
        let content_part = lines[2].strip_prefix(prefix).unwrap();
        assert_eq!(content_part.chars().count(), HOOK_RULE_MAX_CHARS);
    }

    #[test]
    fn hook_rules_respect_total_char_budget_and_emit_at_least_one() {
        let content = "x".repeat(550);
        let rules: Vec<crate::context::MatchedRule> = (0..10)
            .map(|i| crate::context::MatchedRule {
                note: note(&format!("r{i}"), "personal", None, &content),
                matched_globs: Vec::new(),
                matched_tools: Vec::new(),
                globs: Vec::new(),
                tools: Vec::new(),
            })
            .collect();

        // 10 * (~563 chars) > 4000, so should emit 7 rules + "... (3 more; run `tape notes`)"
        let rendered = render_hook_rules(&rules, 20);
        assert!(rendered.contains("run `tape notes`"));
        let rule_lines: Vec<&str> = rendered
            .lines()
            .filter(|l| l.starts_with("- [personal]"))
            .collect();
        assert_eq!(rule_lines.len(), 7);
        assert!(rendered.contains("- ... (3 more; run `tape notes`)"));

        // Budget smaller than a single rule must still emit at least 1 rule.
        let tiny_budget = render_hook_rules_with_budget(&rules, 20, 50);
        let tiny_lines: Vec<&str> = tiny_budget
            .lines()
            .filter(|l| l.starts_with("- [personal]"))
            .collect();
        assert_eq!(tiny_lines.len(), 1);
        assert!(tiny_budget.contains("- ... (9 more; run `tape notes`)"));
    }

    #[test]
    fn render_sessions_includes_preview_column_and_handles_missing() {
        let mut s1 = session("sess-1111", None, None, 1_700_000_000_000);
        s1.first_user_preview = Some("Fix\n  the flaky\tsearch ranking test".to_string());
        let s2 = session("sess-2222", None, None, 1_700_000_001_000);

        let rendered = render_sessions(&[s1.clone(), s2.clone()]);
        let lines: Vec<&str> = rendered.lines().collect();
        assert_eq!(lines.len(), 3);
        assert!(
            lines[0].contains("PREVIEW"),
            "header missing PREVIEW: {}",
            lines[0]
        );
        assert!(
            lines[1].contains("Fix the flaky search ranking test"),
            "preview should be collapsed to one line: {}",
            lines[1]
        );
        assert!(
            lines[2].ends_with('-'),
            "session without user message should show '-': {}",
            lines[2]
        );

        let json_s1 = to_json(&s1).unwrap();
        assert!(json_s1.contains("\"first_user_preview\""));
        let json_s2 = to_json(&s2).unwrap();
        assert!(
            !json_s2.contains("\"first_user_preview\""),
            "None preview should be omitted in JSON: {json_s2}"
        );
    }

    #[test]
    fn bound_output_leaves_small_text_and_bounds_large_text() {
        let small = "line1\nline2\nline3";
        assert_eq!(bound_output(small, 10, 100), small);

        let many_lines = (1..=10)
            .map(|i| format!("row-{i}"))
            .collect::<Vec<_>>()
            .join("\n");
        let bounded_lines = bound_output(&many_lines, 3, 1000);
        assert!(bounded_lines.starts_with("row-1\nrow-2\nrow-3\n... ("));
        assert!(bounded_lines.contains("7 lines omitted; pass --full for all)"));

        let single_long = "é".repeat(50);
        let bounded_chars = bound_output(&single_long, 10, 20);
        assert!(bounded_chars.starts_with(&"é".repeat(20)));
        assert!(bounded_chars.contains("30 chars, 0 lines omitted; pass --full for all)"));
    }

    #[test]
    fn render_sessions_compact_emits_unpadded_tsv() {
        let mut s1 = session("sess-1111", None, None, 1_700_000_000_000);
        s1.first_user_preview = Some("fix\nsearch".to_string());
        let out = render_sessions_compact(&[s1]);
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0], "WHEN\tHARNESS\tAUTHOR\tREPO\tBRANCH\tID\tPREVIEW");
        let cols: Vec<&str> = lines[1].split('\t').collect();
        assert_eq!(cols.len(), 7);
        assert_eq!(cols[1], "pi");
        assert_eq!(cols[5], "sess-111");
        assert_eq!(cols[6], "fix search");
        assert!(!out.contains("  "));
        assert_eq!(render_sessions_compact(&[]), "no sessions");
    }
}
