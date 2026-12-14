# tape

Local-first memory for coding agents.

`tape` keeps a local, searchable history of every coding-agent session you run,
and lets you pin rules that get injected into future sessions and PR reviews.
One Rust binary, one SQLite file, and an optional S3 or R2 bucket to sync across
machines and teammates with no server to run.

## Let your agent set it up

Paste this into your coding agent:

```text
Install tape from the public repo https://github.com/butttons/tape. Use a
prebuilt release binary from https://github.com/butttons/tape/releases/latest,
or run `cargo install --git https://github.com/butttons/tape`.

Put the skill at ~/.agents/skills/tape/SKILL.md, fetched from
https://raw.githubusercontent.com/butttons/tape/main/skills/tape/SKILL.md.

Add the tape MCP server to every coding agent I have installed (Pi, Antigravity,
Claude Code, Codex, others): {"command": "tape", "args": ["mcp"]}.

Run `tape sync --local` to ingest my existing sessions. Then ask if I want an R2
or S3 bucket in ~/.config/tape/config.toml to sync across machines or teammates.
```

## Install

Prebuilt binaries for macOS and Linux, amd64 and arm64, each release shipped
with a `SHA256SUMS`:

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

From source, Rust 1.80+ (SQLite and zstd are bundled):

```sh
cargo install --git https://github.com/butttons/tape
# or, in a checkout: cargo install --path .
```

First run: `tape init` creates `~/.local/share/tape/memory.db`; `tape list`
ingests local transcripts and lists sessions.

## Everyday commands

```sh
tape sync                          # ingest local transcripts, then push and pull remotes
tape list                          # root sessions, newest first
tape list --tree 0192abcd          # one session tree, oldest first
tape search "wrangler deploy"      # full-text search over messages and rules
tape search "ENOENT" --tools       # include tool names and output
tape search "rate limit" --repo tape --author alice
tape get 0192abcd --around 3       # one item, plus three turns each side
tape pin "Deploy with wrangler" --glob="wrangler.toml"
tape pin "No force push on shared branches" --global
tape pin "Handle 429 with backoff" --team --repo github.com/acme/tape
tape notes                         # active rules with full ids and scopes
tape supersede 0192abcd "Deploy with wrangler and tail the logs"
tape promote 0192abcd              # personal rule becomes team scoped, edges follow
tape unpin 0192abcd                # alias: rm
tape context --files src/main.rs   # only the rules that match those files
tape sql "SELECT role, count(*) FROM messages GROUP BY role"
tape link 0192abcd 4f9c2ab         # attach a session to a commit
tape share 0192abcd --remote personal
some-agent --print-transcript | tape ingest --harness generic
tape mcp                           # stdio MCP server
```

Global flags, before or after the subcommand: `--json`, `--no-sync`,
`--db <PATH>`, `--config <PATH>`. Read commands (`list`, `search`, `get`, `sql`,
`context`, `notes`) ingest local transcripts first unless you pass `--no-sync`.

Rules are append-only, so `supersede`, `unpin` and `promote` never destroy
history; `tape get <id>` still shows what used to apply.

## Use with agents

### MCP

`tape mcp` speaks MCP over stdio, so every client takes the same command:

```json
{"mcpServers":{"tape":{"command":"tape","args":["mcp"]}}}
```

Claude Code: `claude mcp add tape -- tape mcp`.

Codex: add `[mcp_servers.tape]` with `command = "tape"` and `args = ["mcp"]` to
`~/.codex/config.toml`.

Twelve tools: `tape_context`, `tape_search`, `tape_get`, `tape_list`,
`tape_pin`, `tape_supersede`, `tape_unpin`, `tape_promote`, `tape_notes`,
`tape_sql`, `tape_sync`, `tape_link`. Start the server as `tape --no-sync mcp`
if agent calls should not trigger an ingest.

### Skill

`skills/tape/SKILL.md` tells an agent when and how to use `tape`. Install it
without a checkout:

```sh
mkdir -p ~/.agents/skills/tape
curl -fsSL https://raw.githubusercontent.com/butttons/tape/main/skills/tape/SKILL.md -o ~/.agents/skills/tape/SKILL.md
# or from a checkout: ln -s "$(pwd)/skills/tape" ~/.agents/skills/tape
```

### Harnesses

Auto-discovered: `pi`, `claude-code`, `codex`, `antigravity`, `kimi-code`,
`command-code`, `opencode`, `zcode`. Missing directories cost nothing. Anything
else works today via `tape ingest --harness generic`; for first-class support see
[docs/adding-a-harness.md](docs/adding-a-harness.md).

### Auto-indexing hooks & extensions

Read commands and MCP calls ingest local transcripts on demand. To index
automatically at session boundaries, see
[extensions/README.md](extensions/README.md) for ready-to-install hooks and
extensions for **Pi**, **Antigravity**, and **Claude Code**, plus generic setup
instructions for other harnesses.

## Sync across machines, teammates, and CI

Everything lives in `~/.config/tape/config.toml`; a missing file is fine, since
every field has a default.

```toml
author_id = "alice"
machine_id = "macbook"

[remotes.personal]
kind = "personal"
bucket = "tape-memory"
endpoint = "https://<account>.r2.cloudflarestorage.com"
access_key_id = "env:R2_ACCESS_KEY_ID"
secret_access_key = "env:R2_SECRET_ACCESS_KEY"
prefix = "personal/"

[remotes.team]
kind = "team"
bucket = "tape-team-rules"
endpoint = "https://<account>.r2.cloudflarestorage.com"
access_key_id = "env:R2_TEAM_ACCESS_KEY_ID"
secret_access_key = "env:R2_TEAM_SECRET_ACCESS_KEY"
prefix = "team/"
repos = ["github.com/acme/*"]
sync_transcripts = false
```

- A `personal` remote takes every repo and syncs transcripts. A `team` remote
  takes only repos matching `repos` and uploads only `--team` or promoted rules,
  so transcripts stay on disk unless you opt in or run `tape share`.
- Credentials are literals or `env:VAR` names; a missing variable is an error,
  never an empty key. Any S3-compatible endpoint works.
- Every row pushed to a team bucket is scrubbed of API keys, tokens and private
  key material first.

Pull only the team rules in CI and ask what applies to the diff:

```sh
tape sync --rules-only
files=$(git diff --name-only origin/main)
tape context --files $files
```

Add `--json` for parseable output; `--rules-only --push` publishes new rules.

## Releasing

Bump `version` in `Cargo.toml`, commit, then tag and publish:

```sh
git tag vX.Y.Z && git push origin vX.Y.Z
gh release create vX.Y.Z --generate-notes
```

## License

[MIT](LICENSE)
