//! End-to-end tests that drive the compiled `tape` binary.
//!
//! Every test owns a temporary directory with its own config file, database
//! and (empty) harness roots, so nothing here reads or writes the developer's
//! real `~/.local/share/tape/memory.db` or transcript directories.
//!
//! Coverage:
//!   * ingest -> list -> search (messages and tool output) -> get --around ->
//!     read-only sql,
//!   * the full rule lifecycle: pin / context / supersede / promote / unpin /
//!     link,
//!   * local sync idempotency (the byte-offset cursor),
//!   * two-machine `file://` sync: rules-only CI pull, full repo pull, and
//!     secret scrubbing on the team bucket,
//!   * the `tape mcp` stdio JSON-RPC handshake and the four headline tools.

use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

use serde_json::{json, Value};
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_tape");
const REPO: &str = "github.com/acme/tape";

// ---------------------------------------------------------------------------
// Isolated machines
// ---------------------------------------------------------------------------

/// A remote written into a machine config.
#[derive(Clone, Copy)]
struct RemoteSpec<'a> {
    name: &'a str,
    /// `personal` or `team`.
    kind: &'a str,
    /// `file://` root directory.
    endpoint: &'a Path,
    repos: &'a [&'a str],
    sync_transcripts: bool,
}

/// One isolated tape installation: config, database, empty harness roots.
struct Machine {
    root: PathBuf,
    config: PathBuf,
    db: PathBuf,
    _keep: Option<TempDir>,
}

impl Machine {
    /// A machine under `workspace/<name>`.
    fn create(workspace: &Path, name: &str, remotes: &[RemoteSpec<'_>]) -> Self {
        let root = workspace.join(name);
        let harness = root.join("harness");
        for dir in [
            "pi",
            "claude",
            "codex",
            "codex-archived",
            "antigravity",
            "kimi-code",
            "kimi-legacy",
            "command-code",
            "opencode",
            "zcode",
        ] {
            fs::create_dir_all(harness.join(dir)).unwrap();
        }
        fs::create_dir_all(&root).unwrap();

        let db = root.join("memory.db");
        let config = root.join("config.toml");

        let mut text = format!(
            "author_id = \"{name}\"\nmachine_id = \"{name}-machine\"\ndb_path = \"{}\"\n\n\
             [harness_paths]\n\
             pi_sessions_dir = \"{}\"\n\
             claude_projects_dir = \"{}\"\n\
             codex_sessions_dir = \"{}\"\n\
             codex_archived_dir = \"{}\"\n\
             antigravity_dir = \"{}\"\n\
             kimi_code_dir = \"{}\"\n\
             kimi_legacy_dir = \"{}\"\n\
             command_code_dir = \"{}\"\n\
             opencode_dir = \"{}\"\n\
             zcode_dir = \"{}\"\n",
            db.display(),
            harness.join("pi").display(),
            harness.join("claude").display(),
            harness.join("codex").display(),
            harness.join("codex-archived").display(),
            harness.join("antigravity").display(),
            harness.join("kimi-code").display(),
            harness.join("kimi-legacy").display(),
            harness.join("command-code").display(),
            harness.join("opencode").display(),
            harness.join("zcode").display(),
        );
        for remote in remotes {
            text.push_str(&format!(
                "\n[remotes.{}]\nkind = \"{}\"\nendpoint = \"file://{}\"\n",
                remote.name,
                remote.kind,
                remote.endpoint.display()
            ));
            if !remote.repos.is_empty() {
                let repos: Vec<String> = remote
                    .repos
                    .iter()
                    .map(|repo| format!("\"{repo}\""))
                    .collect();
                text.push_str(&format!("repos = [{}]\n", repos.join(", ")));
            }
            text.push_str(&format!("sync_transcripts = {}\n", remote.sync_transcripts));
        }
        fs::write(&config, text).unwrap();

        Self {
            root,
            config,
            db,
            _keep: None,
        }
    }

    /// A machine with its own throwaway workspace.
    fn solo(name: &str) -> Self {
        let keep = TempDir::new().unwrap();
        let root = keep.path().to_path_buf();
        let mut machine = Self::create(&root, name, &[]);
        machine._keep = Some(keep);
        machine
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(BIN);
        command.arg("--config").arg(&self.config);
        command.args(args);
        command.current_dir(&self.root);
        for var in [
            "TAPE_CONFIG_PATH",
            "TAPE_DB_PATH",
            "TAPE_AUTHOR",
            "TAPE_MACHINE",
            "TAPE_BROKER_ACCESS_KEY_ID",
            "TAPE_BROKER_SECRET_ACCESS_KEY",
            "TAPE_BROKER_SESSION_TOKEN",
        ] {
            command.env_remove(var);
        }
        command
    }

    fn run(&self, args: &[&str]) -> Output {
        self.command(args).output().unwrap()
    }

    fn run_with_stdin(&self, args: &[&str], stdin: &str) -> Output {
        let mut child = self
            .command(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(stdin.as_bytes())
            .unwrap();
        child.wait_with_output().unwrap()
    }

    fn ok(&self, args: &[&str]) -> String {
        let output = self.run(args);
        assert!(
            output.status.success(),
            "tape {args:?} failed\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    }

    fn ok_json(&self, args: &[&str]) -> Value {
        let stdout = self.ok(args);
        serde_json::from_str(stdout.trim())
            .unwrap_or_else(|err| panic!("tape {args:?} did not print JSON: {err}\n{stdout}"))
    }

    fn ok_json_stdin(&self, args: &[&str], stdin: &str) -> Value {
        let output = self.run_with_stdin(args, stdin);
        assert!(
            output.status.success(),
            "tape {args:?} failed\nstderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8(output.stdout).unwrap();
        serde_json::from_str(stdout.trim())
            .unwrap_or_else(|err| panic!("tape {args:?} did not print JSON: {err}\n{stdout}"))
    }

    fn fail(&self, args: &[&str]) -> String {
        let output = self.run(args);
        assert!(
            !output.status.success(),
            "tape {args:?} unexpectedly succeeded\nstdout: {}",
            String::from_utf8_lossy(&output.stdout)
        );
        String::from_utf8(output.stderr).unwrap()
    }

    fn sql(&self, sql: &str) -> Value {
        self.ok_json(&["--json", "--no-sync", "sql", sql])
    }

    fn message_count(&self) -> i64 {
        let rows = self.sql("SELECT count(*) AS n FROM messages");
        rows[0]["n"].as_i64().unwrap()
    }
}

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

/// A generic NDJSON transcript: a session, three messages and one tool call.
fn sample_stream(token: &str) -> String {
    let lines = [
        json!({
            "type": "session",
            "id": "custom-1",
            "project_path": "/tmp/tape-demo",
            "repo_slug": REPO,
            "git_branch": "main",
            "started_at": 1_700_000_000_000i64
        }),
        json!({
            "type": "message",
            "id": "m-1",
            "session_id": "custom-1",
            "role": "user",
            "content": "how do we deploy the wrangler config for the api",
            "timestamp": 1_700_000_000_100i64
        }),
        json!({
            "type": "message",
            "id": "m-2",
            "session_id": "custom-1",
            "role": "assistant",
            "content": "run wrangler deploy from apps/api and read the build log",
            "timestamp": 1_700_000_000_200i64
        }),
        json!({
            "type": "tool_call",
            "session_id": "custom-1",
            "call_id": "call-1",
            "name": "bash",
            "args": {"command": "wrangler deploy"},
            "output": token,
            "timestamp": 1_700_000_000_300i64
        }),
        json!({
            "type": "message",
            "id": "m-3",
            "session_id": "custom-1",
            "role": "user",
            "content": "got it, thanks",
            "timestamp": 1_700_000_000_400i64
        }),
    ];
    lines
        .iter()
        .map(|line| line.to_string())
        .collect::<Vec<_>>()
        .join("\n")
        + "\n"
}

/// A transcript whose message carries an AWS access key that must be scrubbed
/// before it reaches a team bucket.
const SECRET_AWS_KEY: &str = "AKIAIOSFODNN7EXAMPLE";

fn secret_stream() -> String {
    let lines = [
        json!({
            "type": "session",
            "id": "secret-1",
            "project_path": "/tmp/tape-demo",
            "repo_slug": REPO,
            "git_branch": "main",
            "started_at": 1_700_000_001_000i64
        }),
        json!({
            "type": "message",
            "id": "sm-1",
            "session_id": "secret-1",
            "role": "user",
            "content": format!("the deploy token is {SECRET_AWS_KEY}, keep it out of the repo"),
            "timestamp": 1_700_000_001_100i64
        }),
        json!({
            "type": "message",
            "id": "sm-2",
            "session_id": "secret-1",
            "role": "assistant",
            "content": "I will rotate it and use the environment variable instead",
            "timestamp": 1_700_000_001_200i64
        }),
    ];
    lines
        .iter()
        .map(|line| line.to_string())
        .collect::<Vec<_>>()
        .join("\n")
        + "\n"
}

/// Concatenate and decompress every zstd segment a remote holds.
fn read_remote_text(root: &Path) -> String {
    let mut text = String::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().and_then(|ext| ext.to_str()) == Some("zst") {
                let file = fs::File::open(&path).unwrap();
                let mut decoded = Vec::new();
                zstd::stream::read::Decoder::new(file)
                    .unwrap()
                    .read_to_end(&mut decoded)
                    .unwrap();
                text.push_str(&String::from_utf8_lossy(&decoded));
            }
        }
    }
    text
}

// ---------------------------------------------------------------------------
// Ingest, search, get, sql
// ---------------------------------------------------------------------------

#[test]
fn ingest_search_get_and_read_only_sql() {
    let machine = Machine::solo("alice");

    let init = machine.ok_json(&["--json", "init"]);
    assert_eq!(init["db_path"], json!(machine.db.display().to_string()));
    assert!(machine.db.exists(), "init must create the database");

    // Read commands without --no-sync run the local ingest first; with empty
    // harness roots that is a no-op and must still succeed.
    let stats = machine.ok_json_stdin(
        &["--json", "ingest", "--harness", "custom-agent"],
        &sample_stream("ZZBUILDCOMPLETEZZ"),
    );
    assert_eq!(stats["sessions_added"], json!(1));
    assert_eq!(stats["messages_added"], json!(3));
    assert_eq!(stats["tool_calls_added"], json!(1));

    let sessions = machine.ok_json(&["--json", "list"]);
    let sessions = sessions.as_array().unwrap();
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0]["id"], json!("custom-1"));
    assert_eq!(sessions[0]["harness"], json!("custom-agent"));
    assert_eq!(sessions[0]["repo_slug"], json!(REPO));
    assert!(
        sessions[0]["first_user_preview"]
            .as_str()
            .unwrap()
            .contains("wrangler"),
        "expected first_user_preview in list --json: {}",
        sessions[0]
    );
    let list_table = machine.ok(&["--no-sync", "list"]);
    assert!(list_table.contains("PREVIEW"), "{list_table}");
    assert!(
        list_table.contains("how do we deploy the wrangler"),
        "{list_table}"
    );

    // Default search deduplicates hits within the same session tree.
    let deduped = machine.ok_json(&["--json", "--no-sync", "search", "wrangler"]);
    let deduped = deduped.as_array().unwrap();
    assert_eq!(deduped.len(), 1, "expected 1 deduped hit: {deduped:?}");
    assert_eq!(deduped[0]["kind"], json!("message"));

    // Message search with --no-dedupe returns all matching hits in the session.
    let hits = machine.ok_json(&["--json", "--no-sync", "search", "--no-dedupe", "wrangler"]);
    let hits = hits.as_array().unwrap();
    assert!(hits.len() >= 2, "expected message hits: {hits:?}");
    assert!(hits.iter().all(|hit| hit["kind"] == json!("message")));

    // Tool output is invisible without --tools and visible with it.
    let without_tools = machine.ok_json(&["--json", "--no-sync", "search", "ZZBUILDCOMPLETEZZ"]);
    assert_eq!(without_tools.as_array().unwrap().len(), 0);
    let with_tools = machine.ok_json(&[
        "--json",
        "--no-sync",
        "search",
        "--tools",
        "ZZBUILDCOMPLETEZZ",
    ]);
    let with_tools = with_tools.as_array().unwrap();
    assert_eq!(with_tools.len(), 1);
    assert_eq!(with_tools[0]["kind"], json!("tool_call"));

    // get --around on the middle message includes both neighbours.
    let assistant = hits
        .iter()
        .find(|hit| hit["role_or_name"] == json!("assistant"))
        .expect("assistant hit");
    let id = assistant["id"].as_str().unwrap();
    let text = machine.ok(&["--no-sync", "get", id, "--around", "2"]);
    assert!(text.contains("wrangler deploy from apps/api"), "{text}");
    assert!(text.contains("--- context ---"), "{text}");
    assert!(text.contains("how do we deploy the wrangler"), "{text}");
    assert!(text.contains("got it, thanks"), "{text}");

    // Read-only SQL works with --no-sync both before and after the subcommand.
    let rows = machine.sql("SELECT role, count(*) AS n FROM messages GROUP BY role ORDER BY role");
    assert_eq!(rows.as_array().unwrap().len(), 2);
    let table = machine.ok(&["--no-sync", "sql", "SELECT count(*) AS n FROM messages"]);
    assert!(table.contains('n') && table.contains('3'), "{table}");
    let table_after = machine.ok(&["sql", "--no-sync", "SELECT count(*) AS n FROM messages"]);
    assert!(
        table_after.contains('n') && table_after.contains('3'),
        "{table_after}"
    );

    // --no-truncate preserves full SQL values (e.g. sqlite_master.sql).
    let truncated_schema = machine.ok(&[
        "--no-sync",
        "sql",
        "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'sessions'",
    ]);
    assert!(truncated_schema.contains("..."), "{truncated_schema}");
    let full_schema = machine.ok(&[
        "--no-sync",
        "sql",
        "--no-truncate",
        "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'sessions'",
    ]);
    assert!(!full_schema.contains("..."), "{full_schema}");
    assert!(full_schema.contains("started_at"), "{full_schema}");
    assert!(full_schema.contains("machine_id"), "{full_schema}");

    // Writes are refused.
    let stderr = machine.fail(&["--no-sync", "sql", "DELETE FROM notes"]);
    assert!(stderr.contains("read-only"), "{stderr}");
    let stderr = machine.fail(&[
        "--no-sync",
        "sql",
        "INSERT INTO notes (id, content, author_id, machine_id, created_at) \
         VALUES ('n-x', 'x', 'a', 'm', 0)",
    ]);
    assert!(stderr.contains("read-only"), "{stderr}");
}

#[test]
fn search_dedupes_subagent_trees_and_roots_only_filters_children() {
    let machine = Machine::solo("alice");
    machine.ok_json(&["--json", "init"]);

    let lines = [
        json!({
            "type": "session",
            "id": "root-1",
            "project_path": "/tmp/tape-demo",
            "repo_slug": REPO,
            "git_branch": "main",
            "started_at": 1_700_000_000_000i64
        }),
        json!({
            "type": "message",
            "id": "m-root-1",
            "session_id": "root-1",
            "role": "user",
            "content": "dedupetoken\n  first   line",
            "timestamp": 1_700_000_000_100i64
        }),
        json!({
            "type": "message",
            "id": "m-root-2",
            "session_id": "root-1",
            "role": "assistant",
            "content": "dedupetoken root follow-up",
            "timestamp": 1_700_000_000_200i64
        }),
        json!({
            "type": "session",
            "id": "child-1",
            "parent_session_id": "root-1",
            "root_session_id": "root-1",
            "project_path": "/tmp/tape-demo",
            "repo_slug": REPO,
            "git_branch": "main",
            "started_at": 1_700_000_000_250i64
        }),
        json!({
            "type": "message",
            "id": "m-child-1",
            "session_id": "child-1",
            "role": "assistant",
            "content": "dedupetoken child secret",
            "timestamp": 1_700_000_000_300i64
        }),
        json!({
            "type": "session",
            "id": "root-2",
            "project_path": "/tmp/tape-demo",
            "repo_slug": REPO,
            "git_branch": "main",
            "started_at": 1_700_000_001_000i64
        }),
        json!({
            "type": "message",
            "id": "m-root-3",
            "session_id": "root-2",
            "role": "user",
            "content": "dedupetoken second tree",
            "timestamp": 1_700_000_001_100i64
        }),
    ];
    let stream = lines
        .iter()
        .map(|line| line.to_string())
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    machine.ok_json_stdin(&["--json", "ingest", "--harness", "custom-agent"], &stream);

    // Preview is collapsed to one line even in JSON output.
    let sessions = machine.ok_json(&["--json", "--no-sync", "list"]);
    let sessions = sessions.as_array().unwrap();
    let root_1 = sessions
        .iter()
        .find(|s| s["id"] == json!("root-1"))
        .expect("root-1 session");
    assert_eq!(
        root_1["first_user_preview"],
        json!("dedupetoken first line")
    );
    assert!(!root_1["first_user_preview"]
        .as_str()
        .unwrap()
        .contains('\n'));

    // Default search: one hit per session tree (root-1 and root-2), no child hit.
    let default_hits = machine.ok_json(&["--json", "--no-sync", "search", "dedupetoken"]);
    let default_hits = default_hits.as_array().unwrap();
    assert_eq!(default_hits.len(), 2, "{default_hits:?}");
    let mut trees: Vec<&str> = default_hits
        .iter()
        .map(|hit| hit["root_session_id"].as_str().unwrap())
        .collect();
    trees.sort_unstable();
    assert_eq!(trees, vec!["root-1", "root-2"]);
    assert!(default_hits
        .iter()
        .all(|hit| hit["session_id"] != json!("child-1")));

    // --no-dedupe returns every matching hit, including the child session.
    let all_hits = machine.ok_json(&[
        "--json",
        "--no-sync",
        "search",
        "--no-dedupe",
        "dedupetoken",
    ]);
    let all_hits = all_hits.as_array().unwrap();
    assert_eq!(all_hits.len(), 4, "{all_hits:?}");
    assert!(all_hits
        .iter()
        .any(|hit| hit["session_id"] == json!("child-1")));

    // --roots-only excludes child hits and still dedupes within a root session.
    let root_hits = machine.ok_json(&[
        "--json",
        "--no-sync",
        "search",
        "--roots-only",
        "dedupetoken",
    ]);
    let root_hits = root_hits.as_array().unwrap();
    assert_eq!(root_hits.len(), 2, "{root_hits:?}");
    assert!(root_hits
        .iter()
        .all(|hit| hit["session_id"] != json!("child-1")));

    // Combining --roots-only with --no-dedupe shows all root-session hits.
    let root_all = machine.ok_json(&[
        "--json",
        "--no-sync",
        "search",
        "--roots-only",
        "--no-dedupe",
        "dedupetoken",
    ]);
    let root_all = root_all.as_array().unwrap();
    assert_eq!(root_all.len(), 3, "{root_all:?}");
    assert!(root_all
        .iter()
        .all(|hit| hit["session_id"] != json!("child-1")));
    assert_eq!(
        root_all
            .iter()
            .filter(|hit| hit["session_id"] == json!("root-1"))
            .count(),
        2
    );
}

// ---------------------------------------------------------------------------
// Rules
// ---------------------------------------------------------------------------

#[test]
fn rule_lifecycle_pin_context_supersede_promote_unpin_link() {
    let machine = Machine::solo("alice");
    machine.ok(&["init"]);
    machine.ok_json_stdin(
        &["--json", "ingest", "--harness", "custom-agent"],
        &sample_stream("ZZBUILDCOMPLETEZZ"),
    );

    // pin --glob --team
    let pinned = machine.ok_json(&[
        "--json",
        "pin",
        "--glob",
        "wrangler.toml",
        "--team",
        "--repo",
        REPO,
        "Deploy through wrangler from apps/api, never raw API calls",
    ]);
    let team_note = pinned["note"]["id"].as_str().unwrap().to_string();
    assert_eq!(pinned["note"]["scope"], json!("team"));
    assert_eq!(pinned["note"]["repo_slug"], json!(REPO));
    assert_eq!(pinned["edges"].as_array().unwrap().len(), 1);
    assert_eq!(pinned["edges"][0]["rel"], json!("applies_to_glob"));
    assert_eq!(pinned["edges"][0]["dst_id"], json!("wrangler.toml"));

    // context --files matches the glob (and skips non-matching files).
    let context = machine.ok_json(&[
        "--json",
        "--no-sync",
        "context",
        "--repo",
        REPO,
        "--files",
        "apps/api/wrangler.toml",
    ]);
    let rules = context["rules"].as_array().unwrap();
    assert_eq!(rules.len(), 1);
    assert_eq!(
        rules[0]["note"]["content"],
        json!("Deploy through wrangler from apps/api, never raw API calls")
    );
    assert_eq!(rules[0]["matched_globs"], json!(["wrangler.toml"]));

    let context = machine.ok_json(&[
        "--json",
        "--no-sync",
        "context",
        "--repo",
        REPO,
        "--files",
        "src/main.rs",
    ]);
    assert_eq!(context["rules"].as_array().unwrap().len(), 0);

    // A personal glob+tool rule only matches when both sides line up.
    let personal = machine.ok_json(&[
        "--json",
        "pin",
        "--glob",
        "src/**/*.rs",
        "--tool",
        "bash",
        "--repo",
        REPO,
        "Run cargo fmt before committing",
    ]);
    let personal_note = personal["note"]["id"].as_str().unwrap().to_string();
    assert_eq!(personal["note"]["scope"], json!("personal"));

    let context = machine.ok_json(&[
        "--json",
        "--no-sync",
        "context",
        "--repo",
        REPO,
        "--files",
        "src/lib.rs",
        "--tools",
        "bash",
    ]);
    // The team rule is glob-scoped to wrangler.toml, so it drops out here.
    assert_eq!(context["rules"].as_array().unwrap().len(), 1);
    assert_eq!(
        context["rules"][0]["note"]["content"],
        json!("Run cargo fmt before committing")
    );

    let context = machine.ok_json(&[
        "--json",
        "--no-sync",
        "context",
        "--repo",
        REPO,
        "--files",
        "src/lib.rs",
        "--tools",
        "read",
    ]);
    // Neither rule matches: the personal rule wants bash, the team rule wants
    // a wrangler.toml file.
    assert_eq!(context["rules"].as_array().unwrap().len(), 0);

    // supersede inherits the old globs unless replacements are given.
    let superseded = machine.ok_json(&[
        "--json",
        "supersede",
        &personal_note,
        "Use pnpm and run cargo fmt before committing",
    ]);
    let new_note = superseded["note"]["id"].as_str().unwrap().to_string();
    assert_ne!(new_note, personal_note);
    assert_eq!(superseded["note"]["supersedes_id"], json!(personal_note));
    assert_eq!(superseded["note"]["scope"], json!("personal"));
    assert_eq!(superseded["edges"].as_array().unwrap().len(), 2);

    let notes = machine.ok_json(&["--json", "--no-sync", "notes", "--repo", REPO]);
    let contents: Vec<String> = notes["notes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|note| note["content"].as_str().unwrap().to_string())
        .collect();
    assert!(!contents.contains(&"Run cargo fmt before committing".to_string()));
    assert!(contents.contains(&"Use pnpm and run cargo fmt before committing".to_string()));

    // promote flips the replacement to team scope and carries its edges.
    let promoted = machine.ok_json(&["--json", "promote", &new_note]);
    let promoted_note = promoted["note"]["id"].as_str().unwrap().to_string();
    assert_eq!(promoted["note"]["scope"], json!("team"));
    assert_eq!(promoted["note"]["supersedes_id"], json!(new_note));
    assert_eq!(promoted["edges"].as_array().unwrap().len(), 2);

    // unpin writes a tombstone and the rule stops applying.
    let tombstoned = machine.ok_json(&["--json", "unpin", &promoted_note]);
    assert_eq!(tombstoned["note"]["is_tombstone"], json!(true));
    let notes = machine.ok_json(&["--json", "--no-sync", "notes", "--repo", REPO]);
    let contents: Vec<String> = notes["notes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|note| note["content"].as_str().unwrap().to_string())
        .collect();
    assert!(!contents
        .iter()
        .any(|content| content.contains("run cargo fmt")));

    // link connects a session to a commit.
    let linked = machine.ok_json(&["--json", "link", "custom-1", "deadbeefcafe"]);
    assert_eq!(linked["rel"], json!("linked_commit"));
    assert_eq!(linked["dst_id"], json!("deadbeefcafe"));
    let rows = machine.sql("SELECT dst_id FROM edges WHERE rel = 'linked_commit'");
    assert_eq!(rows[0]["dst_id"], json!("deadbeefcafe"));

    // The team rule is still the only active rule that matched the glob.
    let context = machine.ok_json(&[
        "--json",
        "--no-sync",
        "context",
        "--repo",
        REPO,
        "--files",
        "apps/api/wrangler.toml",
    ]);
    let rules = context["rules"].as_array().unwrap();
    assert_eq!(rules.len(), 1);
    assert_eq!(rules[0]["note"]["id"], json!(team_note));
}

// ---------------------------------------------------------------------------
// Local sync
// ---------------------------------------------------------------------------

#[test]
fn local_sync_cursor_is_idempotent() {
    let machine = Machine::solo("alice");
    let transcript = machine
        .root
        .join("harness/pi/--tmp-tape--/2026-01-01T00-00-00-000Z_e2e.jsonl");
    fs::create_dir_all(transcript.parent().unwrap()).unwrap();
    let lines = [
        json!({
            "type": "session",
            "version": 3,
            "id": "pi-e2e-1",
            "timestamp": "2026-01-01T00:00:00.000Z",
            "cwd": "/tmp/tape"
        }),
        json!({
            "type": "message",
            "id": "u1",
            "timestamp": "2026-01-01T00:00:01.000Z",
            "message": {
                "role": "user",
                "content": [{"type": "text", "text": "local sync works"}]
            }
        }),
    ];
    let text = lines
        .iter()
        .map(|line| line.to_string())
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    fs::write(&transcript, text).unwrap();

    let first = machine.ok_json(&["--json", "--no-sync", "sync", "--local"]);
    let stats = &first["local"];
    assert_eq!(stats["files_scanned"], json!(1));
    assert_eq!(stats["files_updated"], json!(1));
    assert_eq!(stats["sessions_added"], json!(1));
    assert_eq!(stats["messages_added"], json!(1));

    let second = machine.ok_json(&["--json", "--no-sync", "sync", "--local"]);
    let stats = &second["local"];
    assert_eq!(stats["files_scanned"], json!(1));
    assert_eq!(stats["files_updated"], json!(0));
    assert_eq!(stats["sessions_added"], json!(0));
    assert_eq!(stats["messages_added"], json!(0));

    // The session is visible with its harness detected from the directory.
    let sessions = machine.ok_json(&["--json", "--no-sync", "list", "--harness", "pi"]);
    assert_eq!(sessions.as_array().unwrap().len(), 1);
    assert_eq!(sessions[0]["harness"], json!("pi"));
}

// ---------------------------------------------------------------------------
// Two-machine sync
// ---------------------------------------------------------------------------

#[test]
fn two_machine_rules_then_transcripts_and_team_scrubbing() {
    let workspace = TempDir::new().unwrap();
    let personal_root = workspace.path().join("remote-personal");
    let team_root = workspace.path().join("remote-team");

    let remotes = [
        RemoteSpec {
            name: "personal",
            kind: "personal",
            endpoint: &personal_root,
            repos: &[],
            sync_transcripts: true,
        },
        RemoteSpec {
            name: "team",
            kind: "team",
            endpoint: &team_root,
            repos: &[REPO],
            sync_transcripts: true,
        },
    ];

    let machine_a = Machine::create(workspace.path(), "alice", &remotes);
    let machine_b = Machine::create(workspace.path(), "bob", &remotes);
    // Machine A learns two rules and one transcript containing a secret.
    machine_a.ok(&["init"]);
    machine_a.ok_json_stdin(
        &["--json", "ingest", "--harness", "custom-agent"],
        &secret_stream(),
    );
    let personal_rule = machine_a.ok_json(&[
        "--json",
        "pin",
        "--glob",
        "wrangler.toml",
        "--repo",
        REPO,
        "Deploy with wrangler from apps/api",
    ]);
    assert_eq!(personal_rule["note"]["scope"], json!("personal"));
    let team_rule = machine_a.ok_json(&[
        "--json",
        "pin",
        "--team",
        "--glob",
        "apps/api/**",
        "--repo",
        REPO,
        "Team rule: only deploy through the api worker",
    ]);
    assert_eq!(team_rule["note"]["scope"], json!("team"));

    let pushed = machine_a.ok_json(&["--json", "--no-sync", "sync", "--push"]);
    let reports = pushed["remotes"].as_array().unwrap();
    assert_eq!(reports.len(), 2, "both remotes are selected: {pushed}");
    let by_name: BTreeMap<&str, &Value> = reports
        .iter()
        .map(|report| (report["remote"].as_str().unwrap(), report))
        .collect();
    assert!(by_name["personal"]["pushed_rows"].as_u64().unwrap() >= 5);
    assert!(by_name["team"]["pushed_rows"].as_u64().unwrap() >= 3);

    // The team bucket is scrubbed: the raw key never leaves the machine and
    // the redaction marker is present instead.
    let team_text = read_remote_text(&team_root);
    assert!(
        !team_text.is_empty(),
        "team remote should hold rules/segments"
    );
    assert!(team_text.contains("Team rule: only deploy through the api worker"));
    assert!(team_text.contains("[REDACTED:aws_key]"), "{team_text}");
    assert!(!team_text.contains(SECRET_AWS_KEY), "secret leaked to team");

    // Machine B runs the CI fast path: rules only, no local ingest.
    let ci = machine_b.ok_json(&["--json", "sync", "--rules-only"]);
    let reports = ci["remotes"].as_array().unwrap();
    assert_eq!(reports.len(), 2);
    // Both remotes deliver one rules segment. The team copy is a duplicate of
    // rows the personal remote already delivered, so it applies nothing new.
    assert!(
        reports
            .iter()
            .all(|report| report["pulled_segments"] == json!(1)),
        "rules-only pull: {ci}"
    );
    let rules_rows: u64 = reports
        .iter()
        .map(|report| report["pulled_rows"].as_u64().unwrap())
        .sum();
    assert_eq!(rules_rows, 4, "{ci}");
    assert_eq!(machine_b.message_count(), 0, "CI mode pulls no transcripts");
    assert_eq!(
        machine_b.ok_json(&["--json", "--no-sync", "list"]),
        json!([])
    );

    // Rules are already usable before any transcript arrives.
    let context = machine_b.ok_json(&[
        "--json",
        "--no-sync",
        "context",
        "--repo",
        REPO,
        "--files",
        "apps/api/wrangler.toml",
    ]);
    let contents: Vec<String> = context["rules"]
        .as_array()
        .unwrap()
        .iter()
        .map(|rule| rule["note"]["content"].as_str().unwrap().to_string())
        .collect();
    assert!(contents.contains(&"Team rule: only deploy through the api worker".to_string()));
    assert!(contents.contains(&"Deploy with wrangler from apps/api".to_string()));

    // Full repo slice: now the transcripts come down too.
    let pulled = machine_b.ok_json(&["--json", "--no-sync", "sync", "--pull", "--repo", REPO]);
    let reports = pulled["remotes"].as_array().unwrap();
    assert!(reports
        .iter()
        .any(|report| report["pulled_rows"].as_u64().unwrap() >= 3));
    assert_eq!(machine_b.message_count(), 2);

    let hits = machine_b.ok_json(&["--json", "--no-sync", "search", "wrangler"]);
    assert!(!hits.as_array().unwrap().is_empty());

    // A second rules-only pull is a no-op thanks to cursors.
    let again = machine_b.ok_json(&["--json", "sync", "--rules-only"]);
    assert!(again["remotes"]
        .as_array()
        .unwrap()
        .iter()
        .all(|report| report["pulled_rows"] == json!(0)));
}

// ---------------------------------------------------------------------------
// MCP
// ---------------------------------------------------------------------------

/// Run one `tape mcp` session, returning the responses keyed by request id.
fn run_mcp(machine: &Machine, frames: &[Value]) -> BTreeMap<i64, Value> {
    let mut child = machine
        .command(&["mcp"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let frames = frames.to_vec();
    let writer = std::thread::spawn(move || {
        for frame in &frames {
            writeln!(stdin, "{frame}").unwrap();
        }
        // Dropping stdin at the end of the thread closes the stream.
    });

    let output = child.wait_with_output().unwrap();
    writer.join().unwrap();
    assert!(
        output.status.success(),
        "tape mcp failed\nstderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let stdout = String::from_utf8(output.stdout).unwrap();
    let mut responses = BTreeMap::new();
    for line in stdout.lines().filter(|line| !line.trim().is_empty()) {
        let value: Value = serde_json::from_str(line)
            .unwrap_or_else(|err| panic!("non-JSON frame {line:?}: {err}"));
        let id = value["id"].as_i64().unwrap_or_default();
        responses.insert(id, value);
    }
    responses
}

fn mcp_request(id: i64, method: &str, params: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params})
}

fn tool_text(response: &Value) -> String {
    response["result"]["content"][0]["text"]
        .as_str()
        .unwrap_or_default()
        .to_string()
}

#[test]
fn mcp_stdio_round_trip() {
    let machine = Machine::solo("alice");
    machine.ok(&["init"]);
    machine.ok_json_stdin(
        &["--json", "ingest", "--harness", "custom-agent"],
        &sample_stream("ZZBUILDCOMPLETEZZ"),
    );

    let frames = vec![
        mcp_request(
            1,
            "initialize",
            json!({
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "e2e", "version": "0"}
            }),
        ),
        json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
        mcp_request(2, "tools/list", json!({})),
        mcp_request(
            3,
            "tools/call",
            json!({
                "name": "tape_pin",
                "arguments": {
                    "content": "Always deploy with wrangler from apps/api",
                    "globs": ["wrangler.toml"],
                    "repo": REPO
                }
            }),
        ),
        mcp_request(
            4,
            "tools/call",
            json!({
                "name": "tape_context",
                "arguments": {
                    "repo": REPO,
                    "files": ["apps/api/wrangler.toml"]
                }
            }),
        ),
        mcp_request(
            5,
            "tools/call",
            json!({
                "name": "tape_search",
                "arguments": {"query": "wrangler"}
            }),
        ),
        mcp_request(
            6,
            "tools/call",
            json!({
                "name": "tape_sql",
                "arguments": {"sql": "SELECT count(*) AS n FROM messages"}
            }),
        ),
        mcp_request(
            7,
            "tools/call",
            json!({
                "name": "tape_sql",
                "arguments": {"sql": "DELETE FROM notes"}
            }),
        ),
    ];

    let responses = run_mcp(&machine, &frames);
    assert_eq!(responses.len(), 7, "notification must not be answered");
    assert!(responses
        .values()
        .all(|value| value["jsonrpc"] == json!("2.0")));
    assert!(responses.values().all(|value| value.get("error").is_none()));

    let init = &responses[&1];
    assert_eq!(init["result"]["protocolVersion"], json!("2024-11-05"));
    assert_eq!(init["result"]["serverInfo"]["name"], json!("tape"));
    assert!(init["result"]["capabilities"]["tools"].is_object());

    let tools = responses[&2]["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 14);
    let names: Vec<&str> = tools
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    for expected in [
        "tape_context",
        "tape_search",
        "tape_get",
        "tape_history",
        "tape_diagnose",
        "tape_list",
        "tape_pin",
        "tape_supersede",
        "tape_unpin",
        "tape_promote",
        "tape_notes",
        "tape_sql",
        "tape_sync",
        "tape_link",
    ] {
        assert!(names.contains(&expected), "missing tool {expected}");
        let tool = tools
            .iter()
            .find(|tool| tool["name"] == json!(expected))
            .unwrap();
        assert_eq!(tool["inputSchema"]["type"], json!("object"));
    }

    let pinned = &responses[&3];
    assert_eq!(pinned["result"]["isError"], json!(false));
    assert!(tool_text(pinned).contains("Always deploy with wrangler from apps/api"));

    let context = &responses[&4];
    assert_eq!(context["result"]["isError"], json!(false));
    let text = tool_text(context);
    assert!(
        text.contains("Always deploy with wrangler from apps/api"),
        "{text}"
    );
    assert!(text.contains("wrangler.toml"), "{text}");

    let search = &responses[&5];
    assert_eq!(search["result"]["isError"], json!(false));
    let text = tool_text(search);
    assert!(text.contains("wrangler"), "{text}");
    assert!(text.contains("apps/api"), "{text}");

    let sql = &responses[&6];
    assert_eq!(sql["result"]["isError"], json!(false));
    let text = tool_text(sql);
    assert!(text.contains('n') && text.contains('3'), "{text}");

    let rejected = &responses[&7];
    assert_eq!(rejected["result"]["isError"], json!(true));
    assert!(tool_text(rejected).contains("read-only"));
}

#[test]
fn pre_tool_use_cli_filters_scoped_rules_and_dedupes_per_session() {
    let machine = Machine::solo("alice");
    machine.ok(&["init"]);
    machine.ok(&["pin", "--repo", REPO, "unscoped repo rule"]);
    machine.ok(&[
        "pin",
        "--repo",
        REPO,
        "--glob",
        "src/**/*.rs",
        "rustfmt rule",
    ]);
    machine.ok(&["pin", "--repo", REPO, "--tool", "bash", "bash quote rule"]);

    let run_hook = |args: &[&str], stdin_json: &str| -> String {
        let mut child = machine
            .command(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(stdin_json.as_bytes())
            .unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    };

    let sess_plain = format!("test-jit-plain-{}", std::process::id());
    let sess_agy = format!("test-jit-agy-{}", std::process::id());
    let payload_plain = format!(
        r#"{{"session_id":"{sess_plain}","tool_name":"Edit","tool_input":{{"file_path":"src/main.rs"}}}}"#
    );
    let payload_agy = format!(
        r#"{{"session_id":"{sess_agy}","tool_name":"Bash","tool_input":{{"command":"ls"}}}}"#
    );

    let args_plain = [
        "--no-sync",
        "context",
        "--pre-tool-use",
        "--hook",
        "plain",
        "--repo",
        REPO,
    ];
    let first = run_hook(&args_plain, &payload_plain);
    assert!(first.contains("rustfmt rule"), "got: {first}");
    assert!(!first.contains("unscoped repo rule"), "got: {first}");
    assert!(!first.contains("bash quote rule"), "got: {first}");

    let second = run_hook(&args_plain, &payload_plain);
    assert!(second.trim().is_empty(), "expected empty, got: {second}");

    let args_agy = [
        "--no-sync",
        "context",
        "--pre-tool-use",
        "--hook",
        "antigravity",
        "--repo",
        REPO,
    ];
    let first_agy = run_hook(&args_agy, &payload_agy);
    let parsed: Value = serde_json::from_str(&first_agy).unwrap();
    let msg = parsed["injectSteps"][0]["systemMessage"]["systemMessage"]
        .as_str()
        .unwrap();
    assert!(msg.contains("bash quote rule"), "got: {msg}");
    assert!(!msg.contains("unscoped repo rule"), "got: {msg}");

    let second_agy = run_hook(&args_agy, &payload_agy);
    assert_eq!(second_agy.trim(), "{}");

    // Clean up temp dedupe state files created by this test.
    let seen_dir = std::env::temp_dir().join("tape-jit-seen");
    let _ = fs::remove_file(seen_dir.join(&sess_plain));
    let _ = fs::remove_file(seen_dir.join(&sess_agy));
}

#[test]
fn cli_agent_ergonomics_guide_bounds_and_hints() {
    let m = Machine::solo("ergonomics");
    m.ok(&["init"]);

    // 1. Offline `tape guide [topic]`
    let overview = m.ok(&["guide"]);
    let line_count = overview.lines().count();
    assert!(
        (30..=50).contains(&line_count),
        "overview guide should be 30-50 lines, got {line_count}:\n{overview}"
    );
    assert!(overview.contains("tape context"));
    assert!(overview.contains("tape search"));
    assert!(overview.contains("tape diagnose"));

    let search_guide = m.ok_json(&["guide", "search", "--json"]);
    assert_eq!(search_guide["topic"], "search");
    assert!(search_guide["content"]
        .as_str()
        .unwrap()
        .contains("--tools"));

    let bad_guide = m.run(&["guide", "nope"]);
    assert!(!bad_guide.status.success());
    let stderr = String::from_utf8_lossy(&bad_guide.stderr);
    assert!(stderr.contains("Run: tape guide"), "stderr: {stderr}");

    // 2. Self-teaching empty & error hints
    let empty_list = m.ok(&["--no-sync", "list"]);
    assert!(
        empty_list.contains("no sessions") && empty_list.contains("tape list --all --limit 10"),
        "unexpected empty list output: {empty_list}"
    );

    let empty_search = m.ok(&["--no-sync", "search", "nonexistent"]);
    assert!(
        empty_search.contains("no results") && empty_search.contains("--tools"),
        "unexpected empty search output: {empty_search}"
    );

    let missing_get = m.run(&["--no-sync", "get", "deadbeef"]);
    assert!(!missing_get.status.success());
    let get_err = String::from_utf8_lossy(&missing_get.stderr);
    assert!(
        get_err.contains("tape list --limit 10"),
        "stderr: {get_err}"
    );

    // 3. Bounded piped output + --full override + compact piped list
    let db = tape_cli::db::Db::open(&m.db).unwrap();
    db.insert_session(&tape_cli::db::SessionRow {
        id: "sess-big-0001".to_string(),
        parent_session_id: None,
        root_session_id: None,
        parent_tool_call_id: None,
        agent_name: None,
        harness: "pi".to_string(),
        native_id: None,
        repo_slug: Some(REPO.to_string()),
        project_path: "/tmp/tape".to_string(),
        git_branch: Some("main".to_string()),
        author_id: "ergonomics".to_string(),
        machine_id: "ergonomics-machine".to_string(),
        started_at: 1_700_000_000_000,
        meta: None,
        first_user_preview: None,
    })
    .unwrap();
    let big_body = (1..=120)
        .map(|i| format!("line-{i:03} {}", "x".repeat(40)))
        .collect::<Vec<_>>()
        .join("\n");
    db.insert_message(&tape_cli::db::MessageRow {
        id: "msg-big-0001".to_string(),
        session_id: "sess-big-0001".to_string(),
        parent_id: None,
        role: "assistant".to_string(),
        content: big_body,
        author_id: "ergonomics".to_string(),
        machine_id: "ergonomics-machine".to_string(),
        timestamp: 1_700_000_000_100,
        meta: None,
    })
    .unwrap();
    drop(db);

    let piped_list = m.ok(&["--no-sync", "list"]);
    assert!(
        piped_list.contains('\t'),
        "expected compact TSV: {piped_list}"
    );
    assert!(
        !piped_list.contains("\x1b["),
        "unexpected ANSI: {piped_list}"
    );

    let bounded = m.ok(&["--no-sync", "get", "msg-big-0001"]);
    assert!(
        bounded.contains("omitted; pass --full for all)"),
        "expected bounded footer: {bounded}"
    );
    assert!(
        !bounded.contains("line-120"),
        "expected line-120 to be omitted"
    );

    let full = m.ok(&["--no-sync", "get", "msg-big-0001", "--full"]);
    assert!(
        full.contains("line-120"),
        "expected --full to show line-120"
    );
    assert!(
        !full.contains("pass --full for all"),
        "unexpected truncation footer with --full"
    );
}
