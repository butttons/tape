---
name: tape
description: Search past coding agent sessions, fetch repo/file-scoped pinned rules, pin/supersede durable team or personal rules, and query session history with tape (CLI or MCP). Use at session start, before touching unfamiliar files, when recalling past debugging decisions, or when a mistake/convention should be remembered permanently.
---

# tape

`tape` is local-first memory for coding agents. Transcripts from all supported
harnesses (Pi, Claude Code, Codex, Antigravity, Kimi Code, Command Code,
OpenCode, ZCode) land in one SQLite database (full-text searchable), and durable
rules/sessions sync across machines and teammates via either **Iroh P2P**
(`iroh://`) or an **R2/S3 bucket**. Query it before guessing; write to it when a
lesson should outlive the session.

## When to use it

| Situation | Call |
| --- | --- |
| Session start, PR review, unfamiliar area | `context` with the files in play |
| "Did we hit this error before?" | `diagnose "<error>"` or `search` then `get <id> --around 4` |
| "Who touched this file recently?" | `history <file>` |
| A gotcha or convention must stick | `pin` (personal) or `pin --team` |
| An existing rule is now wrong | `supersede <id> "<new rule>"` |
| A rule should reach teammates | `promote <id>` then `sync --rules-only --push` |
| A rule must stop applying | `unpin <id>` |
| Counting, joining, auditing history | `sql "<select>"` |
| Connecting history to code | `link <session-id> <commit-sha>` |

Do not pin transient task state. Pin invariants: deploy commands, generated
files, forbidden APIs, review conventions.

## Two surfaces: use whichever is available

If the `tape` MCP server is connected, prefer its tools (same semantics, no
shell quoting):

`tape_context`, `tape_search`, `tape_get`, `tape_history`, `tape_diagnose`,
`tape_list`, `tape_pin`, `tape_supersede`, `tape_unpin`, `tape_promote`,
`tape_notes`, `tape_sql`, `tape_sync`, `tape_link`

The MCP server also exposes:

- **Prompts:** `tape_recall` (recall rules + history before editing),
  `tape_pin_rule` (pin a durable rule with scope checks; requires `rule`),
  `tape_session_recap` (handoff summary for a session tree or topic), and
  `tape_review_rules` (audit active rules for staleness/promotion).
- **Resources (read-only, no auto-sync, no credentials):** `tape://guide`
  (`text/markdown`), `tape://rules` (`text/plain` active rules + edges),
  `tape://sessions` (`text/plain` up to 25 recent root sessions), and
  `tape://stats` (`application/json` DB counts, harnesses, and repos).

In a shell, use the CLI: `tape context`, `tape search`, `tape get`,
`tape history`, `tape diagnose`, `tape list`, `tape pin`, `tape supersede`,
`tape unpin`, `tape promote`, `tape notes`, `tape sql`, `tape sync`,
`tape link`, `tape ingest`.

Read commands run a local transcript ingest first. Add `--no-sync` (CLI) or
`"no_sync": true` (MCP tools) when rapid-firing several queries back to back.
MCP resource reads skip auto-sync and open the DB strictly read-only.

## Recipes

### Starting work on files

```sh
tape context --files $(git diff --name-only origin/main)
tape context --files src/commands.rs --tools bash
```

Rules with no scope edges always apply; glob-scoped rules apply only when a
listed file matches; tool-scoped rules apply only when that tool is listed.
Without `--files`/`--tools` every rule is printed with its tags, which is the
cheap way to see what is pinned.

### Drilling into past sessions

```sh
tape search "wrangler deploy"
tape get 0192abcd --around 4
tape search --tools "ENOENT package.json"
tape history src/commands.rs
tape diagnose "cargo test"
tape list --tree <root_session_id>
```

`search` prints compact TSV: `id`, `kind`, `root_session`, `role`, `repo`,
`author`, `snippet`. Ids are short prefixes; pass them straight to `get` (and
to `supersede` / `unpin` / `promote`). `--tree` follows subagent sessions.

### Pinning and evolving rules

```sh
tape pin --glob="wrangler.toml" "Deploy with wrangler, never with raw API calls"
tape pin --glob="src/**/*.rs" --tool=bash "Run cargo fmt before committing"
tape pin --global "Never force push to a shared branch"
tape notes                       # full ids, scopes, glob/tool edges
tape supersede <id> "New rule text"        # inherits the old globs/tools
tape supersede <id> "Docs rule" --glob="docs/**"
tape promote <id>                # personal -> team, edges follow
tape unpin <id>                  # tombstone, history kept
```

Rules are append-only: nothing is edited or deleted, so `promote`,
`supersede` and `unpin` all write a new note that hides the old one.

### Read-only SQL

```sh
tape sql "SELECT role, count(*) FROM messages GROUP BY role"
tape sql "SELECT name, args ->> '$.path' AS path FROM tool_calls WHERE name = 'write'"
tape sql --no-truncate "SELECT sql FROM sqlite_master WHERE type = 'table'"
tape sql "SELECT content, repo_slug FROM active_notes"
tape sql "SELECT rel, dst_id FROM edges WHERE rel = 'applies_to_glob'"
```

Schema (all timestamps are Unix epoch milliseconds UTC integers; JSONB columns
`args` and `meta` support `args ->> '$.key'` or `json(col)`):

- `sessions(id, parent_session_id, root_session_id, parent_tool_call_id, agent_name, harness, native_id, repo_slug, project_path, git_branch, author_id, machine_id, started_at, meta)`
- `messages(id, session_id, parent_id, role, content, author_id, machine_id, timestamp, meta)`
- `tool_calls(id, session_id, message_id, name, args, output, is_error, author_id, machine_id, timestamp)`
- `notes(id, content, scope, repo_slug, source_msg_id, supersedes_id, is_tombstone, author_id, machine_id, created_at)`
- `active_notes` (view with same columns as `notes`, hiding tombstoned and superseded notes)
- `edges(id, src_id, rel, dst_id, scope, author_id, machine_id, created_at)`

Use `--no-truncate` (CLI) or `"no_truncate": true` / `"format": "json" | "tsv"`
(MCP `tape_sql`) when full cell values are needed. Writes are refused; this
path is always read-only.

### CI code review

Rules only, no transcripts:

```sh
tape sync --rules-only
tape context --files $(git diff --name-only origin/main)
```

After pinning during a review, publish the rules back:

```sh
tape sync --rules-only --push
```

### Passing the database explicitly

`--db /path/to/memory.db` and `--config /path/to/config.toml` override the
defaults (`~/.local/share/tape/memory.db`, `~/.config/tape/config.toml`).
`--json` emits machine-readable output for every command.
