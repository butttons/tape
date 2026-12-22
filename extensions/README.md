# Auto-indexing Extensions & Hooks

By default, `tape` ingests local transcripts lazily whenever you run a `tape`
read command or MCP tool. To keep `memory.db` up to date automatically at
session boundaries—without running on every turn or blocking your agent—install
the extension or hook for each harness you use.

Every hook below injects matching pinned rules once at session start via
`tape context --hook <plain|antigravity> --no-sync` (empty/fail-safe if no
rules or `tape` is missing), spawns `tape sync --local` detached in the
background (stdin/stdout/stderr closed), and silently no-ops on errors.

## Pi

Copy or symlink [pi/tape-sync.ts](pi/tape-sync.ts) into `~/.pi/agent/extensions/`:

```sh
ln -sf "$(pwd)/extensions/pi/tape-sync.ts" ~/.pi/agent/extensions/tape-sync.ts
```

Injects pinned rules once per session on `before_agent_start` and triggers
background indexing on `session_shutdown`.

## Claude Code

Merge the `SessionStart` and `SessionEnd` hook entries from
[claude-code/hooks.json](claude-code/hooks.json) into `~/.claude/settings.json`
under `"hooks"`.

Injects pinned rules on `SessionStart` (plain stdout) and indexes in the
background on `SessionEnd`.

## Antigravity (AGY)

Merge the `"tape-sync"` entry from
[antigravity/hooks.json](antigravity/hooks.json) into `~/.gemini/config/hooks.json`
(or a workspace `.agents/hooks.json`).

On `SessionStart`, triggers `tape sync --local` in the background and prints
`{"injectSteps":[{"systemMessage":{"systemMessage":"..."}}]}` (or `{}` when no
rules match).

## Other Harnesses (Generic Instructions)

For harnesses without a bundled extension here (Codex, OpenCode, Kimi Code,
Command Code, ZCode, or custom agents):

1. **If the harness supports a session-exit or session-start hook**, run:
   ```sh
   if command -v tape >/dev/null 2>&1; then (tape sync --local </dev/null >/dev/null 2>&1 &); fi
   ```
   Make sure stdin/stdout/stderr are redirected so the hook returns immediately.

2. **Periodic background sync (works for every harness at once)**:
   - **macOS (`launchd`) / Linux (`cron` / `systemd` timer)**: run
     `tape sync --local` on a schedule. For example, in `crontab -e`:
     ```cron
     */15 * * * * /Users/you/.cargo/bin/tape sync --local >/dev/null 2>&1
     ```
   - **Shell wrapper**: wrap your agent binary so it syncs on exit:
     ```sh
     codex() { command codex "$@"; (tape sync --local </dev/null >/dev/null 2>&1 &); }
     ```

3. **Zero-setup fallback**: you don't *have* to configure any hook—any `tape`
   CLI read command (`tape search`, `tape list`, `tape context`, etc.) or MCP
   tool call automatically runs a local ingest pass first.
