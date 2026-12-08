# Adding a harness to tape

tape stores what a coding agent did, in a shape you can search, resume from and
share. Supporting a new agent is either zero code (pipe its transcript in) or
one small adapter file (read it from disk incrementally).

## Built-in harnesses

| Harness | Module | Default transcript location |
| --- | --- | --- |
| `pi` | `src/adapters/pi.rs` | `~/.pi/agent/sessions` |
| `claude-code` | `src/adapters/claude_code.rs` | `~/.claude/projects` + `~/.claude/sessions` |
| `codex` | `src/adapters/codex.rs` | `~/.codex/sessions` + `~/.codex/archived_sessions` |
| `antigravity` | `src/adapters/antigravity.rs` | `~/.gemini/antigravity-cli` + `~/.gemini/antigravity` |
| `kimi-code` | `src/adapters/kimi_code.rs` | `~/.kimi-code/sessions` + legacy `~/.kimi/sessions` |
| `command-code` | `src/adapters/command_code.rs` | `~/.commandcode/projects` |
| `opencode` | `src/adapters/opencode.rs` | `~/.local/share/opencode/opencode.db` |
| `zcode` | `src/adapters/zcode.rs` | `~/.zcode/cli/db/db.sqlite` |
| `generic` | `src/adapters/generic.rs` | stdin (`tape ingest --harness <name>`) |

`sync_local_all` runs the first eight; the generic adapter is the explicit
stdin fallback and stamps whatever harness name the caller passes.

Two paths, in the order you should try them:

1. **Zero code: `tape ingest --harness <name>`.** The generic adapter
   normalizes whatever JSON the agent can emit. Try this first; it is enough for
   most harnesses and needs no PR.
2. **First-class adapter:** a `HarnessAdapter` implementation that discovers
   on-disk transcripts, resumes from a saved cursor, and links subagents. Do
   this when the harness writes files you want tape to pick up automatically on
   every command.

---

## 1. Zero code: `tape ingest --harness <name>`

`tape ingest` reads JSONL / NDJSON from stdin (one JSON value per line) and
writes sessions, messages, tool calls and edges. The name you pass is stamped on
every row: `--harness cursor` produces `harness = "cursor"` sessions, not
`"generic"`.

```sh
# Any harness that can print one JSON object per line
some-agent --print-transcript | tape ingest --harness some-agent

# Check what landed
tape list --harness some-agent
tape search "the thing I remember"
```

Records are inserted with deterministic ids, so **re-running the same stream is
a no-op**. That makes the following loop safe:

```sh
my-agent export --jsonl | tape ingest --harness my-agent   # day 1
my-agent export --jsonl | tape ingest --harness my-agent   # day 2, no duplicates
```

### Supported shapes

Everything below can be mixed in one stream. Unknown keys are ignored.

#### Minimal conversational line

The smallest useful input. A session is created automatically; if the harness
cannot name one, the session is called `generic`.

```json
{"session_id": "abc", "role": "user", "content": "why is the build slow?"}
{"session_id": "abc", "role": "assistant", "content": "checking the profile"}
```

Aliases: `role` may be `sender`, `author_role` or `speaker`; content may be
`text`, `body` or a string `message`; the timestamp may be `timestamp`,
`created_at`, `ts` or `time`; the session may be `session_id`,
`conversation_id`, `thread_id` or `session` (plus `*Id` spellings).

Timestamps accept ISO8601 (`2026-01-01T00:00:00Z`), Unix seconds (10 digits)
and Unix milliseconds (13 digits). Anything else falls back to "now" for that
row.

#### Session header

Useful for repo detection (tape walks up from `project_path` looking for `.git`)
and for subagent trees.

```json
{"type": "session", "id": "0192abcd-...", "session_id": "abc", "harness": "my-agent",
 "project_path": "/Users/me/work/tape", "git_branch": "main", "agent_name": "planner",
 "parent_session_id": "0192aaaa-...", "timestamp": 1700000000000}
```

`project_path` also accepts `cwd`; `repo_slug` is normalized from anything
git-remote-shaped (`git@github.com:org/repo.git` -> `github.com/org/repo`).

#### Explicit tool call and tool result

```json
{"type": "tool_call", "session_id": "abc", "id": "call_1", "name": "read_file",
 "args": {"path": "src/main.rs"}, "timestamp": 1700000001000}
{"type": "tool_result", "session_id": "abc", "tool_call_id": "call_1",
 "output": "fn main() {}", "is_error": false, "timestamp": 1700000002000}
```

`tool_call` / `tool-call` / `tool_use` are all accepted, as are
`tool_result` / `tool-result`. A result updates the existing row, so tool output
lands in `tool_outputs_fts` (searchable with `tape search <q> --tools`) and never
pollutes `messages_fts`.

#### Nested message envelopes

Pi, Claude Code and OpenAI all wrap the payload once more; that works too.

```json
{"type": "message", "session_id": "abc",
 "message": {"role": "assistant", "content": [{"type": "text", "text": "done"}]}}
```

#### Anthropic-style content blocks

Text, thinking-free tool use and tool results are extracted automatically:
the text becomes a message, `tool_use` blocks become tool call rows, and
`tool_result` blocks are attached to the matching call.

```json
{"session_id": "abc", "role": "assistant", "content": [
  {"type": "text", "text": "reading the file"},
  {"type": "tool_use", "id": "tu_1", "name": "read_file",
   "input": {"path": "src/lib.rs"}}
]}
{"session_id": "abc", "role": "user", "content": [
  {"type": "tool_result", "tool_use_id": "tu_1", "is_error": false,
   "content": [{"type": "text", "text": "pub fn tape() {}"}]}
]}
```

#### OpenAI-style `tool_calls`

`{id, function: {name, arguments}}` and `{id, name, arguments}` are both
understood; `arguments` may be a JSON string. `role: "tool"` turns are treated
as results keyed by `tool_call_id`.

```json
{"session_id": "abc", "role": "assistant", "content": "reading",
 "tool_calls": [{"id": "call_a", "type": "function",
   "function": {"name": "read_file", "arguments": "{\"path\":\"src/a.rs\"}"}}]}
{"session_id": "abc", "role": "tool", "tool_call_id": "call_a", "content": "fn a() {}"}
```

#### Whole exports on one line

A single line with a `messages` array ingests the entire transcript.

```json
{"session_id": "abc", "harness": "my-agent", "project_path": "/Users/me/work/tape",
 "messages": [
   {"role": "user", "content": "hello"},
   {"role": "assistant", "content": "hi"}
 ]}
```

Session, harness and location keys on the wrapper are inherited by every
message inside it.

#### Notes and edges

```json
{"type": "note", "id": "note_1", "content": "deploys go through wrangler",
 "scope": "personal", "repo_slug": "github.com/org/repo"}
{"type": "edge", "src_id": "0192abcd-...", "rel": "mentions", "dst_id": "topic"}
```

### What the generic adapter derives for you

* `touched_file` edges for file tools (`read_file`, `write`, `edit`, `grep`,
  `glob`, `find`, path-like args), relative to `project_path`.
* `failed_cmd` edges for command tools (`bash`, `run_command`, `exec`, `cmd`)
  whose call is marked `is_error`, or whose result is.
* `repo_slug` / `git_branch` from `project_path` when you do not pass them.
* Subagent links from `parent_session_id` (and `root_session_id` inherits the
  parent's root).

If a shape is missing, prefer reshaping your export (`jq`, a small script) over
writing Rust: a five-line `jq` transform keeps your JSONL inside the supported
set.

---

## 2. First-class adapter (PR walkthrough)

An adapter reads the harness's own files so `tape list` is fresh without any
piping. It is roughly 300-500 lines including tests.

### Files to touch

| File | What goes there |
| --- | --- |
| `src/config.rs` | `HarnessPaths` field for the transcript directory plus a resolver method |
| `src/adapters/<name>.rs` | the adapter, its reader for stdin, and unit tests |
| `src/adapters/mod.rs` | `pub mod <name>;`, the `sync_local_all` registry, `ingest_stdin` dispatch |
| `README.md` | one row in the supported-harness table and a config example (optional but expected) |

Config first: an explicit directory must win, and unmatched installs must fall
back to the documented default.

```rust
// src/config.rs
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct HarnessPaths {
    // ...existing fields...
    pub my_agent_dir: Option<PathBuf>,
}

impl HarnessPaths {
    pub fn my_agent_dirs(&self) -> Vec<PathBuf> {
        match &self.my_agent_dir {
            Some(dir) => vec![dir.clone()],
            None => vec![home_join(".my-agent"), home_join(".my-agent-alt")],
        }
    }
}
```

Then expand `~` in `Config::load` next to the other harness paths.

### The trait

```rust
pub trait HarnessAdapter: Send + Sync {
    fn name(&self) -> &'static str;
    fn discover_files(&self, config: &Config) -> Vec<PathBuf>;
    fn ingest_file(
        &self,
        db: &Db,
        path: &Path,
        cursor: Option<&IngestCursor>,
        ctx: &IngestContext,
    ) -> Result<(IngestCursor, IngestStats)>;
}
```

### Skeleton

Every helper referenced here already exists in `src/adapters/mod.rs`; reuse it
instead of re-implementing scanning, id derivation or edge extraction.

```rust
use std::io::BufRead;
use std::path::{Path, PathBuf};

use anyhow::Result;
use serde_json::{json, Value};

use super::{
    args_from_value, content_text, cursor_at, discover_files_with_suffixes,
    emit_tool_call_edges, emit_tool_result_edges, ensure_anchor_message,
    first_line_json, message_id, now_ms, parse_line, root_for_parent,
    scan_jsonl_file, tool_call_id, value_timestamp_ms, HarnessAdapter,
    IngestContext, IngestStats, JsonlLine,
};
use crate::config::{detect_repo_info, Config};
use crate::db::{
    deterministic_session_id, Db, IngestCursor, MessageRow, SessionRow, ToolCallRow,
};

pub const HARNESS: &str = "my-agent";

pub struct MyAgentAdapter;

impl HarnessAdapter for MyAgentAdapter {
    fn name(&self) -> &'static str {
        HARNESS
    }

    fn discover_files(&self, config: &Config) -> Vec<PathBuf> {
        let mut files = Vec::new();
        for dir in config.harness_paths.my_agent_dirs() {
            files.extend(discover_files_with_suffixes(&dir, &[".jsonl"]));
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
            // Unchanged size + mtime + offset: nothing to do.
            return Ok((cursor.expect("fresh cursor").clone(), stats));
        }
        if !scan.lines.is_empty() {
            stats.files_updated = 1;
        }

        // Re-read the header so a resume mid-file still knows the session id
        // and project path.
        let header = first_line_json(path);
        let native_id = header
            .as_ref()
            .and_then(|value| value.get("sessionId").and_then(Value::as_str))
            .map(str::to_string)
            .unwrap_or_else(|| super::native_id_from_path(path));
        let project_path = header
            .as_ref()
            .and_then(|value| value.get("cwd").and_then(Value::as_str))
            .unwrap_or_default()
            .to_string();
        // Filesystem walk: do this once per new session, not per line.
        let (repo_slug, git_branch) = if project_path.is_empty() {
            (None, None)
        } else {
            detect_repo_info(Path::new(&project_path))
        };
        let session_id = deterministic_session_id(HARNESS, &native_id);
        if db.insert_session(&SessionRow {
            id: session_id.clone(),
            parent_session_id: None,
            root_session_id: None,
            parent_tool_call_id: None,
            agent_name: None,
            harness: HARNESS.to_string(),
            native_id: Some(native_id.clone()),
            repo_slug,
            project_path: project_path.clone(),
            git_branch,
            author_id: ctx.author_id.clone(),
            machine_id: ctx.machine_id.clone(),
            started_at: header
                .as_ref()
                .and_then(|value| value_timestamp_ms(value.get("startedAt")))
                .unwrap_or_else(now_ms),
            meta: None,
        })? {
            stats.sessions_added += 1;
        }

        for line in &scan.lines {
            let Some(record) = parse_line(line) else {
                continue; // one bad line must not kill the file
            };
            let timestamp = value_timestamp_ms(record.get("created_at"))
                .unwrap_or_else(now_ms);
            let entry = record
                .get("id")
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| format!("offset-{}", line.offset));

            match record.get("role").and_then(Value::as_str) {
                Some("user") | Some("assistant") => {
                    let text = content_text(record.get("content").unwrap_or(&Value::Null));
                    if text.trim().is_empty() {
                        continue;
                    }
                    if db.insert_message(&MessageRow {
                        id: message_id(HARNESS, &native_id, &entry),
                        session_id: session_id.clone(),
                        parent_id: None,
                        role: record["role"].as_str().unwrap_or("user").to_string(),
                        content: text,
                        author_id: ctx.author_id.clone(),
                        machine_id: ctx.machine_id.clone(),
                        timestamp,
                        meta: None,
                    })? {
                        stats.messages_added += 1;
                    }
                }
                Some("tool_call") => {
                    // A tool call needs a message to hang off; the shared
                    // helper creates a deterministic placeholder when the
                    // harness records calls before any prose.
                    let (anchor, inserted) = ensure_anchor_message(
                        db, ctx, &session_id,
                        &format!("{HARNESS}:{native_id}:anchor"), timestamp,
                    )?;
                    if inserted {
                        stats.messages_added += 1;
                    }
                    let tool_call = ToolCallRow {
                        id: tool_call_id(HARNESS, &native_id, &entry),
                        session_id: session_id.clone(),
                        message_id: anchor,
                        name: record
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or("tool")
                            .to_string(),
                        args: args_from_value(record.get("args")),
                        output: None,
                        is_error: false,
                        author_id: ctx.author_id.clone(),
                        machine_id: ctx.machine_id.clone(),
                        timestamp,
                    };
                    if db.insert_tool_call(&tool_call)? {
                        stats.tool_calls_added += 1;
                    }
                    stats.edges_added += emit_tool_call_edges(
                        db, ctx, &session_id, Some(&project_path), &tool_call,
                    )?;
                }
                Some("tool_result") => {
                    let call_id = tool_call_id(HARNESS, &native_id, &entry);
                    let output = content_text(record.get("output").unwrap_or(&Value::Null));
                    let is_error = record
                        .get("is_error")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    db.update_tool_call_result(&call_id, &output, is_error)?;
                    if is_error {
                        stats.edges_added += emit_tool_result_edges(
                            db, ctx, &session_id, &call_id, timestamp,
                        )?;
                    }
                }
                _ => {}
            }
        }

        Ok((cursor_at(HARNESS, path, &scan), stats))
    }
}
```

Also add a `pub fn ingest_reader<R: BufRead>(...)` that runs the same record
logic over `collect_reader_lines(reader)` with a deterministic fallback session
id. `ingest_stdin` uses it, so `tape ingest --harness my-agent` keeps working
after the adapter lands.

Register both places in `src/adapters/mod.rs`:

```rust
pub mod my_agent;

// sync_local_all
let adapters: [&dyn HarnessAdapter; 9] = [
    &pi::PiAdapter,
    &claude_code::ClaudeCodeAdapter,
    &codex::CodexAdapter,
    &antigravity::AntigravityAdapter,
    &kimi_code::KimiCodeAdapter,
    &command_code::CommandCodeAdapter,
    &opencode::OpenCodeAdapter,
    &zcode::ZcodeAdapter,
    &my_agent::MyAgentAdapter,
];

// ingest_stdin
"my-agent" | "myagent" => my_agent::ingest_reader(db, reader, ctx),
```

### Rules every adapter must obey

**Deterministic ids.** Every row id comes from `deterministic_session_id`,
`deterministic_id` (via `message_id` / `tool_call_id`) or the shared edge
helpers. Never use `new_uuid_v7()` in an adapter, and never include a timestamp
that changes between runs. Re-ingesting the same bytes must produce the same
ids, which is what makes `INSERT OR IGNORE` an effective no-op.

**Byte-offset resume (JSONL).** Read the file through `scan_jsonl_file`, which
skips an unchanged file (size + mtime + offset all match), restarts at zero
after a truncate or replace, and never consumes a trailing line that has no
`\n` yet. Persist the returned cursor with `cursor_at`; never hand-write an
offset. A file that is being written to must be re-read cheaply on every sync,
so keep per-line work to parsing plus inserts.

**Whole-file cursor (SQLite).** There are no appendable bytes to resume from, so
track the combined size and mtime of the database *and* its sibling `-wal` file
in `IngestCursor`. When both match, return `files_scanned = 1` and
`files_updated = 0` without opening the database. Otherwise re-read every row
and rely on deterministic ids plus `INSERT OR IGNORE`; update tool calls whose
result arrived after the call with `update_tool_call_result`. See
`opencode.rs` for the shared engine.

**Keep `messages_fts` clean.** Raw tool stdout, file bodies and command output
go into `tool_calls.output` via `update_tool_call_result` so they are indexed in
`tool_outputs_fts`. Only conversational text becomes a `messages` row. If a
record is only a tool result, do not create a message for it.

**Sub-agent links.** A child session sets `parent_session_id` (deterministic id
of the parent), `root_session_id` (via `root_for_parent`, so a chain collapses
to one root), `parent_tool_call_id` when the harness records which call spawned
it, and `agent_name` for the subagent label. Harnesses that store a child
descriptor on disk (a JSON file or a metadata DB) should read it best-effort and
never fail ingest when it is missing or locked.

**Automatic edges and repo detection.** Call `emit_tool_call_edges` for every
inserted tool call and `emit_tool_result_edges` when a result turns out to be an
error; that is what produces `touched_file` and `failed_cmd`. Detect the repo
once per session with `detect_repo_info` (it walks the filesystem) and store
`repo_slug` / `git_branch` on the session row - not per line, and not for
sessions that already exist.

**Never fail the sync.** One malformed line, one unreadable metadata file or one
locked database must degrade to "fewer rows", not to an error: `sync_local_all`
rolls back only the file that failed, but a file that fails every time is a file
whose history never lands. Parse leniently, `continue` on bad lines, and treat
metadata sources as optional.

**Timestamps are Unix milliseconds.** Use `value_timestamp_ms` (ISO8601,
seconds and milliseconds are all handled) and `now_ms` only as a last resort for
a genuinely missing timestamp.

### PR verification checklist

```sh
cargo test
cargo clippy --all-targets
cargo fmt --check
```

Unit tests in `src/adapters/<name>.rs` should cover at least:

* one realistic transcript: user turn, assistant turn with a tool call, tool
  result, and the expected `messages` / `tool_calls` counts;
* deterministic ids: ingest the same file twice, assert the second pass adds
  nothing (`sessions_added == 0 && messages_added == 0`);
* incremental resume: append a line, ingest with the saved cursor, assert only
  the new record landed, then assert an unchanged file reports
  `files_updated == 0`;
* truncation: rewrite the file shorter, assert the re-scan starts at zero;
* `touched_file` (relative to `project_path`) and `failed_cmd` edges;
* subagent linking (`parent_session_id` / `root_session_id` / `agent_name`)
  from whichever metadata source the harness has;
* tool output is searchable with `--tools` but absent from `messages_fts`.

Then look at a real machine's transcripts before opening the PR:

```sh
tape --db /tmp/tape-smoke.db --config /tmp/tape-smoke.toml sync --local
tape --db /tmp/tape-smoke.db list --harness my-agent
tape --db /tmp/tape-smoke.db search "a phrase you know is in the transcript"
```

If the transcript layout is unusual (nested directories, a metadata database, a
compressed archive), say so in the PR description and note which files are read
read-only.

---

## Reference implementations

Read these in order of complexity:

| Adapter | Shows |
| --- | --- |
| `src/adapters/pi.rs` | header line, content blocks, tool results, bash executions |
| `src/adapters/claude_code.rs` | sidechain (subagent) sessions, parent tool calls |
| `src/adapters/codex.rs` | zstd archives, size+mtime skip for whole-file formats |
| `src/adapters/antigravity.rs` | tool results without ids, read-only metadata SQLite, subagent descriptors |
| `src/adapters/kimi_code.rs` | per-session directories, event logs, legacy layout fallback |
| `src/adapters/command_code.rs` | project directories, Pi-compatible v3 JSONL |
| `src/adapters/opencode.rs` | read-only SQLite parts, WAL-aware cursors, shared engine |
| `src/adapters/zcode.rs` | reusing the OpenCode SQLite engine with a different path |
| `src/adapters/generic.rs` | the fallback shape normalizer behind `tape ingest` |

## Gotchas collected from real harnesses

* A tool result sometimes has no call id (Antigravity `GENERIC` records): pair
  it positionally with the previous response's calls, and fall back to the
  oldest call in the session with `output IS NULL` when a cursor resume lost the
  in-memory queue.
* Argument values are sometimes double-encoded JSON strings
  (`{"Path": "\"/tmp/a b.rs\""}`): unwrap a value only when it parses cleanly,
  otherwise keep the literal.
* Some harnesses write two transcripts per session (a "full" and a partial one):
  discover exactly one, or every row is duplicated under two different ids.
* Boilerplate turns (system prompts, checkpoints, thinking) belong in neither
  `messages` nor tool output. Skipping them is the difference between a useful
  `messages_fts` and a noisy one.
* Metadata files are frequently locked by the running app: open them read-only
  with a short busy timeout and treat any failure as "no metadata".
