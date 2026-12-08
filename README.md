# tape

Local-first memory for coding agents.

`tape` is a single statically linked Rust binary that ingests the transcripts of
every coding agent you run (Pi, Claude Code, Codex, Antigravity, Kimi Code,
Command Code, OpenCode, Zcode, or anything piped in through stdin) into one
local SQLite database, makes the whole history full-text searchable, and keeps
a small set of durable, append-only rules in sync across your machines and your
team through R2 / S3.

- **One binary, no services.** `tape` is a CLI plus a built-in stdio MCP server.
  There is no central server, no database to run, no daemon.
- **Local-first.** Transcripts never leave the machine unless a remote is
  configured. SQLite in WAL mode with JSONB payloads and FTS5 indexes.
- **Append-only sync.** Notes, edges and transcript segments are written once
  and never updated or deleted, so multi-machine and multi-writer sync is
  conflict-free by construction.
- **Rules that evolve.** `pin`, `supersede`, `unpin` and `promote` are all
  append-only: history stays, `active_notes` decides what applies now.
- **Diff-aware context.** `tape context --files ...` returns exactly the rules
  whose globs match the files you are about to edit.
- **Built for teams.** Personal and team remotes, repo globs, a
  `sync_transcripts = false` privacy default for team buckets, and pre-push
  secret scrubbing.

## Install

Prebuilt binaries for every release: macOS and Linux, amd64 and arm64, each
attached with a `SHA256SUMS`. Windows is not built.

```sh
os=$(uname -s | tr 'A-Z' 'a-z')                          # darwin or linux
arch=$(uname -m | sed 's/x86_64/amd64/; s/aarch64/arm64/')
curl -fsSLO "https://github.com/butttons/tape/releases/latest/download/tape_${os}_${arch}.tar.gz"
curl -fsSLO "https://github.com/butttons/tape/releases/latest/download/SHA256SUMS"

# check the download before unpacking it
grep "tape_${os}_${arch}\.tar\.gz" SHA256SUMS > expected.sha256
sha256sum -c expected.sha256 2>/dev/null || shasum -a 256 -c expected.sha256

tar -xzf "tape_${os}_${arch}.tar.gz" tape
install -m 0755 tape ~/.local/bin/tape        # or /usr/local/bin with sudo
tape --version
```

`butttons/tape` is still private, so `gh` is the easy path until it is public
(it reuses your existing auth):

```sh
gh release download --repo butttons/tape -p "tape_${os}_${arch}.tar.gz" -p SHA256SUMS
```

From source, Rust 1.80+:

```sh
cargo install --path .         # into ~/.cargo/bin
# or, in a checkout:
cargo build --release          # target/release/tape
```

SQLite is bundled (`rusqlite` with the `bundled` feature) and zstd is built from
source (`zstd-sys`), so the binary has no runtime dependencies beyond libc.

First run:

```sh
tape init                  # creates the database, prints its path
tape list                  # ingests local transcripts, then lists sessions
tape context --files src/main.rs
```

Defaults: database at `~/.local/share/tape/memory.db`, config at
`~/.config/tape/config.toml`. Both are overridable with `--db` / `--config` or
`TAPE_DB_PATH` / `TAPE_CONFIG_PATH`.

### Releasing

Bump `version` in `Cargo.toml`, tag the commit `vX.Y.Z`, and publish a GitHub
release. `.github/workflows/release.yml` then tests, builds all four targets,
writes `SHA256SUMS` and attaches everything to that release:

```sh
gh release create v0.1.0 --generate-notes
```

The `test` job refuses to ship anything unless the tag (without its leading `v`)
matches the `Cargo.toml` version, so a release never reports the wrong
`tape --version`.

## Supported harnesses

| Harness | Adapter | Default transcript location |
| --- | --- | --- |
| `pi` | `src/adapters/pi.rs` | `~/.pi/agent/sessions` |
| `claude-code` | `src/adapters/claude_code.rs` | `~/.claude/projects` + `~/.claude/sessions` |
| `codex` | `src/adapters/codex.rs` | `~/.codex/sessions` + `~/.codex/archived_sessions` |
| `antigravity` | `src/adapters/antigravity.rs` | `~/.gemini/antigravity-cli` + `~/.gemini/antigravity` |
| `kimi-code` | `src/adapters/kimi_code.rs` | `~/.kimi-code/sessions` + legacy `~/.kimi/sessions` |
| `command-code` | `src/adapters/command_code.rs` | `~/.commandcode/projects` |
| `opencode` | `src/adapters/opencode.rs` | `~/.local/share/opencode/opencode.db` |
| `zcode` | `src/adapters/zcode.rs` | `~/.zcode/cli/db/db.sqlite` |
| `generic` | `src/adapters/generic.rs` | stdin escape hatch (`tape ingest --harness <name>`) |

Every adapter is incremental (byte offsets for JSONL, combined file + WAL
size/mtime for SQLite), idempotent (deterministic ids, `INSERT OR IGNORE`) and
resumable. Missing directories are ignored, so a harness you do not use costs
nothing.

Any other harness works today without code: pipe its JSONL through the generic
adapter.

```sh
some-agent --print-transcript | tape ingest --harness generic
```

To add first-class support, see **[docs/adding-a-harness.md](docs/adding-a-harness.md)**
for the adapter contract, the shared JSONL scanner, id derivation rules and the
test checklist. Harness PRs are welcome.

## CLI usage

Global flags, valid before or after the subcommand:

| Flag | Meaning |
| --- | --- |
| `--json` | Emit JSON instead of compact text/TSV. |
| `--no-sync` | Skip the automatic local transcript ingest. |
| `--db <PATH>` | Database file (overrides config and env). |
| `--config <PATH>` | Config file (overrides `TAPE_CONFIG_PATH`). |

Read commands (`list`, `search`, `get`, `sql`, `context`, `notes`) run the local
incremental ingest first. Writes (`pin`, `supersede`, `unpin`, `promote`,
`link`) never sync implicitly.

### Commands at a glance

| Command | Purpose |
| --- | --- |
| `tape init` | Create the database and print its path. |
| `tape list` | List sessions (roots by default, or one tree). |
| `tape search` | Full-text search over messages, notes and tool output. |
| `tape get` | Show one message / tool call / session / note, with context. |
| `tape context` | Prompt-ready block of applicable rules plus history. |
| `tape notes` | List active rules with full ids and scope edges. |
| `tape pin` | Add a rule, optionally scoped to globs/tools/repo/team. |
| `tape supersede` | Replace a rule (old one stops applying). |
| `tape unpin` | Tombstone a rule. |
| `tape promote` | Move a personal rule (and its edges) to team scope. |
| `tape link` | Link a session to a git commit. |
| `tape sql` | Run one strictly read-only SQL query. |
| `tape sync` | Local ingest and/or R2/S3 push and pull. |
| `tape share` | Push one session to a remote. |
| `tape ingest` | Ingest a transcript from stdin. |
| `tape mcp` | Start the stdio MCP server. |

### `init`

```sh
tape init
# /home/you/.local/share/tape/memory.db
```

### `list`

```sh
tape list                                   # root sessions, newest first
tape list --repo tape --harness pi
tape list --all --limit 200                 # include subagent sessions
tape list --tree 0192abcd                   # one session tree, oldest first
```

### `search`

```sh
tape search "wrangler deploy"
tape search "ENOENT" --tools                # include tool outputs and names
tape search "rate limit" --repo tape --author alice --limit 5
```

Hits render as TSV: `id`, `kind`, `root_session`, `role`, `repo`, `author`,
`snippet`. Ids are short prefixes and can be fed to `get`, `supersede`,
`unpin` and `promote`.

### `get`

```sh
tape get 0192abcd                # exact id or unique prefix
tape get 0192abcd --around 4     # plus four messages on each side
```

### `context`

```sh
tape context --files $(git diff --name-only origin/main)
tape context --files src/commands.rs --tools bash
tape context --query "wrangler"                       # focus history
tape context --session 0192abcd --include-tools       # focus one transcript
tape context --repo github.com/acme/tape              # skip repo detection
```

Rule matching:

- a note with no scope edges is repo-wide (or global) and always applies;
- with `--files`, glob-scoped notes must match at least one file
  (`literal_separator(false)`, and patterns without `/` also match at any
  depth, so `wrangler.toml` matches `apps/api/wrangler.toml`);
- with `--tools`, tool-scoped notes must match at least one listed tool;
- with neither, every note is printed with its `[glob: ...]` / `[tool: ...]`
  tags.

### `pin`, `supersede`, `unpin`, `promote`

```sh
tape pin "Deploy with wrangler, never raw API calls" --glob="wrangler.toml"
tape pin "Run cargo fmt before committing" --glob="src/**/*.rs" --tool=bash
tape pin "Never force push to a shared branch" --global
tape pin "Handle 429 with backoff" --team --repo github.com/acme/tape
tape pin "Learned from the outage" --from 0192abcd

tape notes                                  # full ids, scopes, edges

tape supersede 0192abcd "Deploy with wrangler and tail the logs"
tape supersede 0192abcd "Docs use sentence case" --glob="docs/**"
tape supersede 0192abcd "Team-wide now" --team

tape promote 0192abcd                       # personal -> team, edges follow
tape unpin 0192abcd                         # aliases: rm, delete
```

Everything is append-only: `supersede` and `unpin` write a new note that hides
the old one, and `promote` writes a team-scoped copy. Use `tape get <id>` to
inspect a historical note.

The low-level form is `tape note add <content> [--scope personal|team]
[--repo <slug>]` (no scope edges) and `tape note list`; prefer `pin`/`notes`,
which also manage glob and tool edges.

### `link`

```sh
tape link 0192abcd 4f9c2ab
```

Writes a deterministic `linked_commit` edge (re-running is a no-op).

### `sql`

```sh
tape sql "SELECT role, count(*) FROM messages GROUP BY role"
tape sql "SELECT name, args ->> '$.path' AS path FROM tool_calls WHERE name = 'write'"
tape sql "SELECT content, repo_slug FROM active_notes"
```

One statement, read-only (`SQLITE_OPEN_READ_ONLY` plus a readonly check on the
prepared statement). Anything that writes is refused.

### `sync`

```sh
tape sync                      # local ingest, then push+pull every remote
tape sync --local              # local ingest only
tape sync --push               # ingest first, then upload
tape sync --pull               # download only
tape sync --rules-only         # notes/edges only (fast CI path)
tape sync --rules-only --push  # publish rules after pinning
tape sync --team --repo tape   # team remotes for one repo
tape sync --remote personal    # one named remote
```

Flag matrix, spelled out:

| Invocation | Local ingest | Remote push | Remote pull |
| --- | --- | --- | --- |
| `tape sync` | yes | yes | yes |
| `tape sync --local` | yes | no | no |
| `tape sync --push` | yes (unless `--no-sync` / `--rules-only`) | yes | no |
| `tape sync --pull` | no | no | yes |
| `tape sync --rules-only` | no (unless `--local`) | no | yes |
| `tape sync --rules-only --push` | no | yes | no |

### `share` and `ingest`

```sh
tape share 0192abcd --remote personal       # push one session
cat transcript.jsonl | tape ingest --harness pi
cat transcript.jsonl | tape ingest --harness claude-code
cat transcript.jsonl | tape ingest --harness codex
cat transcript.jsonl | tape ingest --harness generic
```

### `mcp`

```sh
tape mcp                    # stdio MCP server on the current config
tape --no-sync mcp          # never auto-ingest during tool calls
```

See below for client configuration.

## MCP server

`tape mcp` speaks newline-delimited JSON-RPC 2.0 on stdin/stdout (MCP stdio
transport). Only valid JSON-RPC frames are written to stdout; diagnostics go to
stderr. It is synchronous, has no extra dependencies, and every response is
flushed immediately.

Protocol version: echoes the client's requested `protocolVersion`, defaulting
to `2024-11-05`. `notifications/initialized` (and every other notification) is
never answered.

Read tools run the local transcript ingest first unless the server was started
with `tape --no-sync mcp` or the individual call passes `"no_sync": true`.

### Tools

| Tool | Arguments | Returns |
| --- | --- | --- |
| `tape_context` | `files[]`, `tools[]`, `repo`, `query`, `session_id`, `cwd`, `limit`, `include_tools`, `no_sync` | Prompt block: applicable rules plus optional session/query history. |
| `tape_search` | `query` (required), `tools`, `repo`, `author`, `limit`, `no_sync` | TSV hits: id, kind, root session, role, repo, author, snippet. |
| `tape_get` | `id` (required), `around`, `no_sync` | One item plus surrounding turns. |
| `tape_list` | `repo`, `harness`, `all`, `tree`, `limit`, `no_sync` | Session table, or an indented tree. |
| `tape_pin` | `content` (required), `globs[]`, `tools[]`, `repo`, `global`, `team`, `from` | New note id plus its rendered rule line. |
| `tape_supersede` | `old_id`, `content` (required), `globs[]`, `tools[]`, `repo`, `team` | Replacement note id; edges carry forward by default. |
| `tape_unpin` | `id` (required) | Unpinned id plus the tombstone id. |
| `tape_promote` | `id` (required) | Promoted team note id. |
| `tape_notes` | `repo`, `no_sync` | Active rules with full ids and edges. |
| `tape_sql` | `sql` (required), `no_sync` | Rendered read-only result table. |
| `tape_sync` | `local`, `push`, `pull`, `rules_only`, `repo`, `remote`, `team` | Local ingest counters and per-remote segment counts. |
| `tape_link` | `session_id` (required), `commit_sha` (or its `commit` alias) | Linked session id and commit. |

Error behavior: tool argument or execution failures come back as a successful
JSON-RPC response with `"isError": true` and a readable message. Framing
problems, unknown methods and malformed `tools/call` envelopes return JSON-RPC
errors (`-32700`, `-32601`, `-32602`) instead.

### Claude Code

```sh
claude mcp add tape -- tape mcp
```

or commit a project-scoped `.mcp.json`:

```json
{
  "mcpServers": {
    "tape": {
      "command": "tape",
      "args": ["mcp"]
    }
  }
}
```

### Codex CLI

`~/.codex/config.toml`:

```toml
[mcp_servers.tape]
command = "tape"
args = ["mcp"]
```

### Antigravity

`mcp_config.json` in the Antigravity app-data directory
(`~/.gemini/antigravity/mcp_config.json` for the IDE,
`~/.gemini/antigravity-cli/mcp_config.json` for the CLI):

```json
{
  "mcpServers": {
    "tape": {
      "command": "tape",
      "args": ["mcp"]
    }
  }
}
```

### Any other MCP client

```json
{
  "mcpServers": {
    "tape": {
      "command": "tape",
      "args": ["mcp"],
      "env": {}
    }
  }
}
```

Point `command` at the absolute path if `tape` is not on the client's `PATH`.
Pass `--db` / `--config` through `args` when the client runs under a different
user or home directory.

## Skill file

`skills/tape/SKILL.md` is a harness-agnostic Agent Skill: when to call `tape`,
which surface to use, and copy-ready recipes for context, search, pinning, SQL
and CI. Install it once into the shared skills directory, which Antigravity, Pi,
Codex, Claude Code and OpenCode all read:

```sh
mkdir -p ~/.agents/skills
ln -s "$(pwd)/skills/tape" ~/.agents/skills/tape
```

Per-harness alternatives:

```sh
ln -s "$(pwd)/skills/tape" ~/.claude/skills/tape
ln -s "$(pwd)/skills/tape" ~/.codex/skills/tape
ln -s "$(pwd)/skills/tape" ~/.gemini/antigravity-cli/skills/tape
```

Copy instead of symlink if the harness does not follow links. Refresh by
editing `skills/tape/SKILL.md` in the repo.

## CI code review

The CI path is rules-only and cheap: pull just the team rules, then ask for the
context of the diff.

```sh
# 1. Fetch team rules (notes + edges only, no transcripts).
tape sync --rules-only

# 2. Ask what applies to this PR.
tape context --files $(git diff --name-only origin/main)

# 3. Optional: publish rules pinned during the review.
tape sync --rules-only --push
```

In GitHub Actions, commit a `config.toml` (or write one in CI) that declares the
remote, provide the credentials as secrets, and pin the database to a workspace
path:

```yaml
- uses: actions/checkout@v4
  with:
    fetch-depth: 0

# Prebuilt release binary: no Rust toolchain on the PR path.
- name: Install tape
  env:
    GH_TOKEN: ${{ github.token }}
  run: |
    gh release download --repo butttons/tape -p tape_linux_amd64.tar.gz -p SHA256SUMS
    grep 'tape_linux_amd64\.tar\.gz' SHA256SUMS > expected.sha256
    sha256sum -c expected.sha256
    tar -xzf tape_linux_amd64.tar.gz tape
    sudo install -m 0755 tape /usr/local/bin/tape

- run: tape init
  env:
    TAPE_DB_PATH: ${{ github.workspace }}/.tape/memory.db
    R2_ACCESS_KEY_ID: ${{ secrets.R2_ACCESS_KEY_ID }}
    R2_SECRET_ACCESS_KEY: ${{ secrets.R2_SECRET_ACCESS_KEY }}
- run: tape sync --rules-only && tape context --files $(git diff --name-only origin/main)
  env:
    TAPE_DB_PATH: ${{ github.workspace }}/.tape/memory.db
    R2_ACCESS_KEY_ID: ${{ secrets.R2_ACCESS_KEY_ID }}
    R2_SECRET_ACCESS_KEY: ${{ secrets.R2_SECRET_ACCESS_KEY }}
```

Add `--json` to either command when a later step should parse the output. Rules
pinned in a review reach the team with `tape sync --rules-only --push`.

## Multi-machine and team sync

Everything lives in `~/.config/tape/config.toml` (or `$XDG_CONFIG_HOME/...`, or
`--config`). A missing file is fine; the defaults below are the fallbacks.

```toml
# Identity stamped on every row this machine writes.
author_id = "butttons"
machine_id = "macbook-pro"
db_path = "~/.local/share/tape/memory.db"

[harness_paths]
pi_sessions_dir = "~/.pi/agent/sessions"
claude_projects_dir = "~/.claude/projects"
codex_sessions_dir = "~/.codex/sessions"
codex_archived_dir = "~/.codex/archived_sessions"
antigravity_dir = "~/.gemini/antigravity-cli"
kimi_code_dir = "~/.kimi-code"
kimi_legacy_dir = "~/.kimi"
command_code_dir = "~/.commandcode/projects"
opencode_dir = "~/.local/share/opencode"
zcode_dir = "~/.zcode"

# Personal memory: every repo, transcripts included.
[remotes.personal]
kind = "personal"
bucket = "tape-memory"
endpoint = "https://<account>.r2.cloudflarestorage.com"
region = "auto"
access_key_id = "env:R2_ACCESS_KEY_ID"
secret_access_key = "env:R2_SECRET_ACCESS_KEY"
prefix = "personal/"
sync_transcripts = true

# Team rules: this repo only, transcripts never leave the machine.
[remotes.company]
kind = "team"
bucket = "tape-team-rules"
endpoint = "https://<account>.r2.cloudflarestorage.com"
access_key_id = "env:R2_TEAM_ACCESS_KEY_ID"
secret_access_key = "env:R2_TEAM_SECRET_ACCESS_KEY"
prefix = "company/"
repos = ["github.com/acme/*"]
sync_transcripts = false
```

Behavior worth knowing:

- **`kind = "personal"`** takes every repo by default and syncs transcripts.
- **`kind = "team"`** takes only repos matching `repos` and never syncs
  transcripts unless `sync_transcripts = true` is set explicitly. Only
  `scope = "team"` notes and edges are uploaded to a team remote.
- **Empty `repos`** means "every repo" for personal remotes and "no repo" for
  team remotes.
- **Credentials** may be literals or `env:VAR_NAME` indirection. A missing or
  empty variable is an error, never an empty credential.
- **`endpoint`** accepts any S3-compatible URL; `file:///tmp/tape-remote` is a
  local directory and is how sync is tested offline.
- **Secret scrubbing** runs on every row pushed to a team remote: API keys,
  tokens and private key material are redacted before upload.
- **`broker_url`** is a hook for a Cloudflare Worker that mints temporary
  credentials. When set, `tape` reads `TAPE_BROKER_ACCESS_KEY_ID`,
  `TAPE_BROKER_SECRET_ACCESS_KEY` and optionally `TAPE_BROKER_SESSION_TOKEN`
  from the environment; run your broker exchange and export them before
  `tape sync`.

### Bucket key layout

All keys are relative to the remote's `prefix`:

```text
rules/<author_id>/<machine_id>/<seq:010>.ndjson.zst
segments/<repo_key>/<author_id>/<machine_id>/<seq:010>.ndjson.zst
segments/<repo_key>/<author_id>/<machine_id>/share-<session_id>.ndjson.zst
```

`<repo_key>` is the session's `repo_slug` (`github.com/org/repo`) or `_global`
when it has none. Segments are zstd-compressed NDJSON of tagged rows
(`session`, `message`, `tool_call`, `note`, `edge`), written once and never
rewritten. Pulls are order-independent: inserts are `INSERT OR IGNORE` and soft
references are not foreign keys, so a child segment that arrives before its
parent is fine.

### Scaling to a team

- Everyone points `[remotes.company]` at the same bucket and lists the repos
  they care about; `rules/` is partitioned per author and machine, so writers
  never collide.
- Ten developers means ten push cursors and ten `rules/` prefixes, not ten
  branches to merge. Pulls apply every segment idempotently.
- No central server, no lock, no merge step: the bucket is the only shared
  state and it is append-only.

## Storage and schema

One SQLite file in WAL mode. Timestamps are Unix epoch milliseconds; JSON
payloads are JSONB (`jsonb(?N)` on write, `json(col)` on read).

Core, append-only tables:

| Table | Contents |
| --- | --- |
| `sessions` | One row per agent session, with parent/root links and repo slug. |
| `messages` | User/assistant/system turns. |
| `tool_calls` | Tool name, JSON args, output, error flag. |
| `notes` | Rules: content, scope (`personal`/`team`), repo, `supersedes_id`, `is_tombstone`. |
| `edges` | `applies_to_glob`, `applies_to_tool`, `linked_commit`, ... |

Derived, rebuildable objects:

| Object | Purpose |
| --- | --- |
| `messages_fts`, `tool_outputs_fts`, `notes_fts` | External-content FTS5 indexes kept current by triggers. |
| `active_notes` | The canonical read view: hides tombstones and superseded notes. |

Local-only state (never pushed, never pulled): `ingest_cursors` (byte offsets
per transcript file), `push_cursors` (last rowid/seq per remote and table) and
`pull_cursors` (last segment key per remote and prefix). Deleting these makes
the next sync re-scan or re-push; it never corrupts the data.

Ids: sessions use `deterministic_session_id(harness, native_id)` or UUIDv7,
messages and tool calls use deterministic ids derived from their source (so
re-ingest dedupes), notes and edges use UUIDv7 or deterministic ids for edges
that must not duplicate (`linked_commit`). Every insert is `INSERT OR IGNORE`.

## Development

```sh
cargo test
cargo clippy --all-targets
cargo fmt --check
```

Layout:

```text
src/
  main.rs        binary entry point
  lib.rs         library crate (tape_cli)
  config.rs      config file, env fallbacks, repo detection
  db/            schema.sql, Db handle, row types, queries
  adapters/      harness adapters (pi, claude-code, codex, antigravity,
                 kimi-code, command-code, opencode, zcode, generic)
  sync/          object store client, segment sync, secret scrubbing
  context.rs     rule matching + prompt context assembly
  format.rs      compact text / TSV / tables / JSON
  commands.rs    clap command tree and dispatch
  mcp.rs         stdio JSON-RPC MCP server
skills/tape/     Agent Skill file
docs/            design notes (see docs/adding-a-harness.md)
```

## License

MIT
