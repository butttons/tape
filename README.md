# tape

Local-first memory for coding agents.

`tape` keeps a local, searchable history of every coding-agent session you run,
and lets you pin rules that get injected into future sessions and PR reviews.
One Rust binary, one SQLite file, and optional sync across machines and
teammates — either **infrastructure-less P2P via Iroh** or an **S3 / R2 bucket**.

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

Run `tape sync --local` to ingest my existing sessions. Then ask if I want to
set up remote sync in ~/.config/tape/config.toml (either zero-infra P2P with
`tape remote init-iroh` + `tape daemon`, or an R2/S3 bucket).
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

From source, Rust 1.91+ (SQLite and zstd are bundled; pass `--no-default-features`
to build without the Iroh P2P backend):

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
tape remote init-iroh              # mint a shareable iroh:// P2P sync ticket
tape daemon                        # background Iroh P2P sync daemon (30s interval)
some-agent --print-transcript | tape ingest --harness generic
tape mcp                           # stdio MCP server (auto-starts Iroh daemon if configured)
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
every field has a default. `tape` supports two remote sync backends — use
whichever fits, or mix both in the same config.

### Option 1: Infrastructure-less P2P sync (Iroh)

Best for syncing across your own machines or a small team (~10 people) with
**zero cloud accounts, buckets, or IAM keys**. Powered by
[Iroh](https://iroh.computer) (`iroh-docs` + `iroh-blobs` + `iroh-gossip`) with
QUIC hole-punching, relay fallback, and end-to-end encryption.

1. On one machine, mint a shared document ticket:

```sh
tape remote init-iroh
```

2. Add the printed `iroh://...` endpoint to `~/.config/tape/config.toml` on
   every machine or teammate's laptop:

```toml
[remotes.team]
kind = "team" # or "personal" to sync all transcripts
endpoint = "iroh://<ticket>"
repos = ["*my-repo"]
sync_transcripts = true
```

3. Keep peers connected in the background with `tape daemon`:

```sh
tape daemon --interval 30
```

`tape daemon` listens on a local Unix socket (`<db_dir>/iroh/daemon.sock`) so
`tape sync` and `tape share` talk to the live node without lock contention, and
it automatically pulls incoming segments as teammates push them. If you don't run
a standalone daemon, `tape mcp` automatically starts one in the background while
your coding agent is open.

**Keep `tape daemon` running on macOS (`launchd`):**

```sh
mkdir -p ~/Library/LaunchAgents
cat > ~/Library/LaunchAgents/com.tape.daemon.plist <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>com.tape.daemon</string>
  <key>ProgramArguments</key>
  <array>
    <string>$(which tape)</string>
    <string>daemon</string>
    <string>--interval</string>
    <string>30</string>
  </array>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>
  <key>StandardOutPath</key>
  <string>/tmp/tape-daemon.log</string>
  <key>StandardErrorPath</key>
  <string>/tmp/tape-daemon.err</string>
</dict>
</plist>
EOF
launchctl load ~/Library/LaunchAgents/com.tape.daemon.plist
```

**Keep `tape daemon` running on Linux (`systemd --user`):**

```sh
mkdir -p ~/.config/systemd/user
cat > ~/.config/systemd/user/tape-daemon.service <<'EOF'
[Unit]
Description=Tape Iroh P2P Sync Daemon
After=network-online.target

[Service]
ExecStart=%h/.local/bin/tape daemon --interval 30
Restart=always
RestartSec=5

[Install]
WantedBy=default.target
EOF
systemctl --user daemon-reload
systemctl --user enable --now tape-daemon.service
# Optional: keep running after logout on headless VMs
loginctl enable-linger "$USER"
```

**Invite a teammate to sync one repository:**

1. Mint a dedicated team ticket on your machine (`tape remote init-iroh`) so you
   keep team data separate from your personal mesh, and add it to your own
   `~/.config/tape/config.toml` with `kind = "team"`.
2. Send the printed `iroh://...` ticket to your colleague (e.g. via Slack or
   1Password) along with the prompt below (they can paste it directly into their
   coding agent):

```text
Install tape from https://github.com/butttons/tape/releases/latest (or `cargo install --git https://github.com/butttons/tape`), add the MCP server `{"command": "tape", "args": ["mcp"]}` to my coding agent, and add this to ~/.config/tape/config.toml:

[remotes.team]
kind = "team"
endpoint = "iroh://<ticket>"
repos = ["*<repo-name>"]
sync_transcripts = true

Then run `tape sync` and set up `tape daemon` in the background (launchd on macOS or systemd --user on Linux, see https://github.com/butttons/tape#option-1-infrastructure-less-p2p-sync-iroh).
```

### Option 2: S3 / R2 object storage

Best for always-on async sync, larger teams, or stateless CI jobs.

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
- Every row pushed to a team remote (both Iroh and S3) is scrubbed of API keys,
  tokens and private key material first.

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
