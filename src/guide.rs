//! Offline cheat-sheet guides for `tape guide [topic]`.
//!
//! Embedded directly in the binary so agents and humans can inspect exact
//! subcommands, flags, and pitfalls without network access or reading source.

use anyhow::{bail, Result};

/// Supported guide topic names in display order.
pub const TOPICS: &[&str] = &[
    "overview", "search", "notes", "context", "sync", "mcp", "list",
];

const OVERVIEW: &str = "\
tape — local-first memory for coding agents (global: --json, --no-sync, --full, --db, --config)

Core commands:
  tape context [--cwd PATH] [--files ...] [--tools ...] [--rules-only] [--scoped-only]
  tape search <query> [--tools] [--repo SLUG] [--author ID] [--roots-only] [--no-dedupe] [--limit N]
  tape get <id-or-prefix> [--around N] [--full]
  tape list [--repo SLUG] [--harness H] [--all] [--tree ID] [--limit N]
  tape history <file> [--repo SLUG] [--limit N]
  tape diagnose <query> [--repo SLUG] [--limit N]
  tape pin <rule> [--glob PAT]... [--tool NAME]... [--repo SLUG|--global] [--team] [--from MSG_ID] [--ttl DUR|--expires DATE]
  tape supersede <old_id> <new_rule> [--glob PAT]... [--tool NAME]... [--repo SLUG] [--team] [--ttl DUR|--expires DATE]
  tape unpin <id>            (aliases: rm, delete; appends tombstone)
  tape promote <id>          (copies personal rule + edges to team scope)
  tape notes [--repo SLUG] [--include-expired]   (lists active rules with full IDs)
  tape sync [--local|--push|--pull] [--rules-only] [--repo SLUG] [--remote NAME] [--team]
  tape status [--repo SLUG] [--remote NAME]
  tape sql <query> [--no-truncate]
  tape prune [--older-than 30d] [--tool-outputs] [--max-output-bytes N] [--dry-run] [--vacuum]
  tape mcp                   (stdio JSON-RPC server)
  tape guide [topic]         (topics: overview, search, notes, context, sync, mcp, list)

Piped & agent behavior:
  - Read commands auto-sync local transcripts unless --no-sync is passed.
  - Non-TTY stdout omits ANSI/padding and bounds large search/get/list output; pass --full for all.
  - Use --json for stable machine-readable output (never truncated).

Common pitfalls:
  - Rules are append-only: use supersede/unpin/promote, never expect in-place edits.
  - `tape context` prints short 8-char IDs; use `tape notes` for full UUIDv7 IDs.
  - UUIDv7 IDs generated in the same millisecond share prefixes; pass longer prefixes if ambiguous.
  - `tape search` skips tool outputs by default; add --tools to search tool_outputs_fts.
  - `tape search` dedupes hits by session tree; add --no-dedupe for every matching row.
  - `tape list` hides child/subagent sessions unless --all or --tree <id> is passed.
  - Use --no-sync on repeated read calls in scripts/loops to skip incremental ingest overhead.

Next: tape guide search | tape guide notes | tape guide context | tape guide sync | tape guide mcp | tape guide list";

const SEARCH: &str = "\
tape search <query> — FTS5 search over messages, notes, and optional tool outputs

Usage:
  tape search <query> [--tools] [--repo SLUG] [--author ID] [--roots-only] [--no-dedupe] [--limit N]

Flags:
  --tools        Include tool_outputs_fts (off by default to cut noise)
  --repo SLUG    Full slug or trailing segment (e.g. `tape` or `github.com/acme/tape`)
  --author ID    Filter by author_id
  --roots-only   Drop message/tool hits from child/subagent sessions (notes kept)
  --no-dedupe    Return all matching rows instead of collapsing per session tree
  --limit N      Max hits (default: 20)
  --full         Disable piped output bounding
  --json         Emit full JSON array

Output (TSV):
  id  kind  root_session  role  repo  author  snippet

Related:
  tape diagnose <query> [--repo SLUG] [--limit N]   Search failed commands + next assistant fix
  tape history <file> [--repo SLUG] [--limit N]     Sessions that touched a file
  tape get <id> [--around N] [--full]               Expand a hit with surrounding messages

Pitfalls:
  - FTS5 syntax errors or 0 hits: simplify punctuation, try --tools, or drop --roots-only.
  - Short 8-char IDs work with `tape get <id>`; add more chars if ambiguous.";

const NOTES: &str = "\
tape notes / pin / supersede / unpin / promote — append-only durable rules

Usage:
  tape notes [--repo SLUG] [--include-expired]
  tape pin <rule> [--glob PAT]... [--tool NAME]... [--repo SLUG|--global] [--team] [--from MSG_ID] [--ttl DUR|--expires DATE]
  tape supersede <old_id> <new_rule> [--glob PAT]... [--tool NAME]... [--repo SLUG] [--team] [--ttl DUR|--expires DATE]
  tape unpin <id>       (aliases: rm, delete)
  tape promote <id>

Key behavior:
  - `tape notes` prints FULL UUIDv7 IDs so output pipes cleanly into supersede/unpin/promote.
  - `--ttl <DURATION>` (e.g. `30m`, `12h`, `2d`, `1w`, `2d12h`) and `--expires <YYYY-MM-DD|RFC3339>` set optional expiry (mutually exclusive).
  - Expired rules (`expires_at <= now`) are hidden from `tape context` and `tape notes` unless `--include-expired` is passed.
  - Omitting --glob/--tool on `supersede` inherits the old note's edges.
  - Passing --glob/--tool on `supersede` replaces the inherited edges.
  - `unpin` writes a tombstone row; history is never deleted.
  - `promote` creates a team-scoped replacement preserving edges and source_msg_id.
  - Default repo for `pin` is detected from cwd; pass --global for cross-repo rules.

Pitfalls:
  - Never copy short IDs from `tape context` when rules were created in the same ms; use `tape notes`.
  - Pass --team explicitly on `pin` or `promote` to share rules across team remotes.";

const CONTEXT: &str = "\
tape context — emit matched rules and optional session/query context for prompts

Usage:
  tape context [--cwd PATH] [--files P...] [--tools T...] [--repo SLUG]
               [--session ID] [--query Q] [--limit N] [--include-tools]
               [--rules-only] [--scoped-only] [--pre-tool-use] [--dedupe-session ID]
               [--hook plain|claude|gemini|opencode]

Common recipes:
  tape context --rules-only --cwd .
  tape context --files src/main.rs --tools bash --scoped-only
  tape context --session <id> --include-tools
  tape context --hook claude --limit 10

Hook behavior:
  - `--pre-tool-use` implies `--rules-only --scoped-only`, reads hook JSON from stdin non-blockingly,
    and dedupes emitted rules per session.
  - `--hook <fmt>` is fail-safe: returns empty output if the DB is missing or unreadable.

Pitfalls:
  - `tape context` truncates rule IDs to 8 chars for prompt brevity; run `tape notes` for full IDs.
  - When no rules match with --rules-only, stdout is intentionally empty.";

const SYNC: &str = "\
tape sync / status / share / prune — local ingest, remote sync, and DB hygiene

Usage:
  tape sync [--local] [--push] [--pull] [--rules-only] [--repo SLUG] [--remote NAME] [--team]
  tape status [--repo SLUG] [--remote NAME]
  tape share <session_id> [--remote NAME]
  tape ingest [--harness NAME] [--stdin]
  tape prune [--older-than 30d] [--tool-outputs] [--max-output-bytes N] [--dry-run] [--vacuum]

How sync_plan works:
  - Bare `tape sync`: local ingest + push/pull all configured remotes.
  - `--local`: local transcript ingest only (no network).
  - `--push`: local ingest (unless --no-sync) + upload new rows.
  - `--pull`: download remote rows only.
  - `--rules-only`: sync notes + edges only (skips local ingest unless --local).

Pitfalls:
  - Always pass `--dry-run` before a real `tape prune`.
  - `prune` requires at least one of --tool-outputs or --max-output-bytes.";

const MCP: &str = "\
tape mcp — start the stdio JSON-RPC MCP server for coding agents

Usage:
  tape mcp [--no-sync] [--db PATH] [--config PATH]

Tips:
  - Pass `--no-sync` in latency-sensitive MCP configs if a background daemon or hook runs sync.
  - `tape_pin` and `tape_supersede` accept optional `ttl` (e.g. `2d12h`) or `expires_at` (`YYYY-MM-DD` or RFC3339).
  - `tape_notes` hides expired rules by default; pass `include_expired: true` to inspect them.
  - MCP tool text matches CLI semantics without ANSI formatting.
  - For bulk exploration, CLI commands with --json or TSV piping are often lower overhead.";

const LIST: &str = "\
tape list — list recorded sessions (root sessions by default)

Usage:
  tape list [--repo SLUG] [--harness H] [--all] [--tree ID] [--limit N] [--full] [--json]

Flags:
  --repo SLUG   Full slug or trailing segment (e.g. `tape`)
  --harness H   Filter by harness (e.g. `pi`, `claude-code`, `codex`)
  --all         Include child / subagent sessions
  --tree ID     Render one session tree (id or prefix)
  --limit N     Max sessions (default: 50)
  --full        Disable piped output bounding
  --json        Emit full JSON array

Output:
  - TTY: aligned columns (WHEN, HARNESS, AUTHOR, REPO, BRANCH, ID, PREVIEW).
  - Piped: compact TSV (no padding).

Pitfalls:
  - Subagent sessions are hidden by default; pass --all or --tree <id>.
  - Missing a recent session? Run `tape sync --local` or omit `--no-sync`.";

/// Resolve a guide topic (defaults to `overview`).
pub fn render(topic: Option<&str>) -> Result<(&'static str, &'static str)> {
    let key = topic.unwrap_or("overview").trim().to_ascii_lowercase();
    match key.as_str() {
        "" | "overview" | "all" => Ok(("overview", OVERVIEW)),
        "search" | "find" | "diagnose" => Ok(("search", SEARCH)),
        "notes" | "note" | "rules" | "pin" => Ok(("notes", NOTES)),
        "context" | "hooks" | "hook" => Ok(("context", CONTEXT)),
        "sync" | "status" | "prune" => Ok(("sync", SYNC)),
        "mcp" => Ok(("mcp", MCP)),
        "list" | "sessions" => Ok(("list", LIST)),
        other => bail!(
            "unknown guide topic '{other}' (valid: {})\nRun: tape guide",
            TOPICS.join(", ")
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_topic_is_overview_and_dense() {
        let (topic, text) = render(None).unwrap();
        assert_eq!(topic, "overview");
        let lines = text.lines().count();
        assert!(
            (30..=50).contains(&lines),
            "expected overview guide to be 30-50 lines, got {lines}"
        );
        for sub in [
            "context",
            "search",
            "get",
            "list",
            "pin",
            "supersede",
            "notes",
            "sync",
            "diagnose",
        ] {
            assert!(
                text.contains(sub),
                "overview guide missing subcommand {sub}"
            );
        }
    }

    #[test]
    fn all_declared_topics_render() {
        for &name in TOPICS {
            let (resolved, text) = render(Some(name)).unwrap();
            assert_eq!(resolved, name);
            assert!(!text.is_empty());
        }
    }

    #[test]
    fn unknown_topic_returns_actionable_hint() {
        let err = render(Some("bogus")).unwrap_err().to_string();
        assert!(err.contains("unknown guide topic 'bogus'"), "{err}");
        assert!(err.contains("Run: tape guide"), "{err}");
        assert!(err.contains("overview"), "{err}");
    }
}
