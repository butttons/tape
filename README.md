<p align="left">
  <img src="assets/icon.svg" alt="tape icon" width="72" height="72" />
</p>

# tape

Local-first memory for coding agents.

`tape` keeps a local, searchable history of every coding-agent session you run,
and lets you pin rules that get injected into future sessions and PR reviews.
One Rust binary, one SQLite file, and optional sync across machines and
teammates — either **infrastructure-less P2P via Iroh** or an **S3 / R2 bucket**.

## Why use tape

- **Many harnesses, many machines:** Jump between Pi, Claude Code, Codex,
  Antigravity, OpenCode, and others across your laptop, Mac mini, and remote
  Linux VMs — `tape` unifies every session into one searchable local database
  and syncs them across your devices.
- **Know how your colleagues work in a repo:** Connect a repo to a team remote
  (zero-infra Iroh P2P or an S3/R2 bucket) so you and your agents can share
  durable rules — and, when opted in, scrubbed session transcripts — to see how
  teammates debugged, deployed, and navigated the codebase.
- **Rules that stick:** Pin gotchas, deploy commands, and review conventions
  once (`tape pin`) so future agent sessions and CI diffs automatically pull the
  right rules for the files in play.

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

mkdir -p ~/.local/bin
tar -xzf "tape_${os}_${arch}.tar.gz" tape
install -m 0755 tape ~/.local/bin/tape        # or /usr/local/bin with sudo
export PATH="$HOME/.local/bin:$PATH"          # add to ~/.zshrc or ~/.bashrc
tape --version
```

From source, Rust 1.91+ (SQLite and zstd are bundled; pass `--no-default-features`
to build without the Iroh P2P backend):

```sh
cargo install --git https://github.com/butttons/tape
# or, in a checkout: cargo install --path .
```

The database (`~/.local/share/tape/memory.db`) is created automatically on first
use (`tape sync --local` or `tape list`).

## Everyday commands

```sh
tape sync                          # ingest local transcripts, then push and pull remotes
tape sync --local                  # ingest local transcripts only (skip remotes)
tape list                          # top-level sessions, newest first
tape list --tree 0192abcd          # one session + its subagent tree, oldest first
tape search "wrangler deploy"      # full-text search over messages and rules
tape search "ENOENT" --tools       # include tool names and output
tape search "rate limit" --repo tape --author alice
tape get 0192abcd --around 3       # one item, plus three turns each side
tape pin "Deploy with wrangler" --glob="wrangler.toml"
tape pin "No force push on shared branches" --global
tape pin "Handle 429 with backoff" --team --repo github.com/acme/tape
tape notes                         # active rules with full ids and scopes
tape supersede 0192abcd "Deploy with wrangler and tail the logs"
tape promote 0192abcd              # personal rule becomes team scoped, glob/tool scopes follow
tape unpin 0192abcd                # alias: rm
tape context --files src/main.rs   # only the rules that match those files
tape sql "SELECT role, count(*) FROM messages GROUP BY role"
tape link 0192abcd 4f9c2ab         # attach a session to a commit
tape share 0192abcd --remote team  # explicitly share one transcript to a team remote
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
if agent calls should not trigger local transcript ingest.

Four prompts: `tape_recall` (pull rules and past history before editing),
`tape_pin_rule` (capture a durable rule with scope discipline),
`tape_session_recap` (summarize a session tree or topic history), and
`tape_review_rules` (audit active rules for staleness, duplicates, or promotion).

Four read-only resources (no auto-sync, no credentials): `tape://guide`
(`text/markdown` agent guide), `tape://rules` (`text/plain` active rules and
scope edges), `tape://sessions` (`text/plain` up to 25 recent root sessions),
and `tape://stats` (`application/json` local DB counts, harnesses, and repos).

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

| | Option 1: Iroh P2P (`iroh://`) | Option 2: S3 / R2 bucket |
| --- | --- | --- |
| **Infrastructure** | None (just a shared ticket) | S3 / R2 / B2 / MinIO bucket + keys |
| **Online requirement** | Needs overlapping uptime between peers (or an always-on VM/Mac mini) | Fully async (bucket is always online) |
| **Access revocation** | Ticket is a read/write bearer secret — mint a new ticket to rotate | Rotate IAM / bucket credentials |
| **CI (`--rules-only`)** | Not ideal (needs an online peer) | Built for stateless CI pulls |
| **Transport** | Direct QUIC + public Iroh relays for NAT fallback (E2E encrypted) | HTTPS to your bucket |

### How remotes work (both backends)

- `author_id` and `machine_id` default to your username and hostname; set them
  at the top of `~/.config/tape/config.toml` if you want custom labels.
- **`kind = "personal"`**: syncs all repos (unless filtered with `repos`) and
  includes full transcripts by default (`sync_transcripts = true`).
- **`kind = "team"`**: only syncs repos matching `repos` (e.g.
  `["github.com/acme/app"]`), uploads only `--team` or promoted rules by default
  (`sync_transcripts = false`), and **scrubs API keys, tokens, and private keys**
  from every row before upload. Flip `sync_transcripts = true` only if your team
  explicitly wants to share scrubbed session transcripts as well.
- To see the exact `repo_slug` detected for your repos, run:
  `tape sql "SELECT DISTINCT repo_slug FROM sessions"`

---

### Option 1: Infrastructure-less P2P sync (Iroh)

Best for syncing across your own machines (when at least one is usually awake,
e.g. a Mac mini or VM) or a small team (~10 people) with **zero cloud accounts,
buckets, or IAM keys**. Powered by [Iroh](https://iroh.computer)
(`iroh-docs` + `iroh-blobs` + `iroh-gossip`).

1. **Mint a ticket** on one machine (this prints the full `iroh://...` URI —
   treat it like a secret, as it grants read/write access to that doc):

```sh
tape remote init-iroh
```

2. **Add the remote** to `~/.config/tape/config.toml` on each machine (paste the
   printed `iroh://...` string as-is, without adding a second `iroh://`):

```toml
author_id = "alice"
machine_id = "macbook"

[remotes.acme-app]
kind = "team"
endpoint = "iroh://<printed-ticket>"
repos = ["github.com/acme/app"]
sync_transcripts = false   # set true to also share scrubbed transcripts
```

3. **Keep peers connected:**
   - **Quickest way:** If you use `tape mcp`, it automatically starts a
     background Iroh daemon while your coding agent is open (no extra setup
     needed).
   - **Always-on background sync** (recommended for a Mac mini, Linux VM, or
     syncing when no agent is open): run `tape daemon` as a system service
     below.

`tape daemon` owns `~/.local/share/tape/iroh/` and listens on
`~/.local/share/tape/iroh/daemon.sock` so `tape sync`, `tape share`, and
multiple `tape mcp` instances share the live node without lock contention.
After editing `~/.config/tape/config.toml` to add a new `iroh://` remote,
restart `tape daemon` so it joins the new doc.

**Keep `tape daemon` running on macOS (`launchd`):**

```sh
TAPE_BIN="$(command -v tape)"
test -n "$TAPE_BIN" || { echo "tape not found in PATH"; exit 1; }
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
    <string>${TAPE_BIN}</string>
    <string>daemon</string>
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
launchctl bootout "gui/$(id -u)" ~/Library/LaunchAgents/com.tape.daemon.plist 2>/dev/null || true
launchctl bootstrap "gui/$(id -u)" ~/Library/LaunchAgents/com.tape.daemon.plist
launchctl list | grep tape
```

**Keep `tape daemon` running on Linux (`systemd --user`):**

```sh
TAPE_BIN="$(command -v tape)"
test -n "$TAPE_BIN" || { echo "tape not found in PATH"; exit 1; }
mkdir -p ~/.config/systemd/user
cat > ~/.config/systemd/user/tape-daemon.service <<EOF
[Unit]
Description=Tape Iroh P2P Sync Daemon
After=network-online.target

[Service]
ExecStart=${TAPE_BIN} daemon
Restart=always
RestartSec=5

[Install]
WantedBy=default.target
EOF
systemctl --user daemon-reload
systemctl --user enable --now tape-daemon.service
systemctl --user status tape-daemon.service --no-pager
# Optional: keep running after logout on headless VMs
loginctl enable-linger "$USER"
```

#### Invite a teammate to sync one repository

1. On your machine, mint a **dedicated team ticket** (`tape remote init-iroh`)
   so team data stays separate from your personal mesh.
2. Add it to your own `~/.config/tape/config.toml` as `[remotes.<repo-name>]`
   with `kind = "team"`, and make sure your `tape daemon` is running (restart it
   after editing `config.toml`).
3. Send the `iroh://...` ticket over a private channel (e.g. 1Password or DM —
   it grants read/write access) along with this prompt for your colleague (or
   their coding agent):

```text
Install tape from https://github.com/butttons/tape/releases/latest (or `cargo install --git https://github.com/butttons/tape`).

Install the skill at ~/.agents/skills/tape/SKILL.md from
https://raw.githubusercontent.com/butttons/tape/main/skills/tape/SKILL.md,
and add the MCP server `{"command": "tape", "args": ["mcp"]}` to my coding agent.

Add this remote to ~/.config/tape/config.toml:

[remotes.<repo-name>]
kind = "team"
endpoint = "iroh://<printed-ticket>"
repos = ["github.com/<org>/<repo-name>"]
sync_transcripts = false

Run `tape sync`, and set up `tape daemon` in the background (launchd on macOS or
systemd --user on Linux — see https://github.com/butttons/tape#option-1-infrastructure-less-p2p-sync-iroh).
```

To verify it worked: pin a test team rule on your machine
(`tape pin "hello mesh" --team --repo github.com/<org>/<repo-name> && tape sync`),
then have your colleague run `tape notes`.

---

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

Credentials are literals or `env:VAR` names; a missing variable is an error,
never an empty key. Any S3-compatible endpoint works.

Pull only the team rules in CI (pass `--config` if your CI generates or checks
in a minimal team-only `config.toml`) and ask what applies to the diff:

```sh
tape sync --rules-only
files=$(git diff --name-only origin/main)
if [ -n "$files" ]; then
  tape context --files $files
fi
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
