//! Zcode adapter (`~/.zcode/cli/db/db.sqlite`).
//!
//! Zcode stores transcripts in the same SQLite schema as OpenCode, so the
//! ingestion engine lives in [`super::opencode`] and this module only supplies
//! the database location and harness name.
//!
//! Differences this adapter accounts for:
//!
//!   * Zcode has no `session.agent` column. Subagent sessions carry their agent
//!     label in the first message payload (`data.agent` / `data.mode`) instead.
//!   * `session.parent_id` is an empty string for top-level sessions, not NULL.
//!   * Synthetic init messages can have `data.parentID == data.id`; that link is
//!     ignored so the message is not its own parent.

use std::path::{Path, PathBuf};

use anyhow::Result;

use super::{opencode, HarnessAdapter, IngestContext, IngestStats};
use crate::config::Config;
use crate::db::{Db, IngestCursor};

/// Harness name stored on every row this adapter writes.
pub const HARNESS: &str = "zcode";

/// Database path inside `harness_paths.zcode_dir()`.
const DATABASE_PATH: &[&str] = &["cli", "db", "db.sqlite"];

/// Adapter for Zcode's SQLite database.
pub struct ZcodeAdapter;

impl HarnessAdapter for ZcodeAdapter {
    fn name(&self) -> &'static str {
        HARNESS
    }

    fn discover_files(&self, config: &Config) -> Vec<PathBuf> {
        let mut path = config.harness_paths.zcode_dir();
        for component in DATABASE_PATH {
            path.push(component);
        }
        if path.is_file() {
            vec![path]
        } else {
            Vec::new()
        }
    }

    fn ingest_file(
        &self,
        db: &Db,
        path: &Path,
        cursor: Option<&IngestCursor>,
        ctx: &IngestContext,
    ) -> Result<(IngestCursor, IngestStats)> {
        opencode::ingest_database(db, path, cursor, ctx, HARNESS)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use rusqlite::Connection;
    use serde_json::json;

    use super::*;
    use crate::adapters::tool_call_id;
    use crate::db::{deterministic_session_id, SearchFilter};

    fn ctx() -> IngestContext {
        IngestContext {
            author_id: "tester".to_string(),
            machine_id: "test-machine".to_string(),
        }
    }

    /// The verified Zcode schema, minus the OpenCode-only `agent` column.
    fn create_database(path: &Path) -> Connection {
        let conn = Connection::open(path).unwrap();
        conn.execute_batch(
            "
            CREATE TABLE session (
                id TEXT PRIMARY KEY,
                project_id TEXT NOT NULL,
                workspace_id TEXT,
                parent_id TEXT,
                slug TEXT NOT NULL,
                directory TEXT NOT NULL,
                path TEXT,
                title TEXT NOT NULL,
                version TEXT NOT NULL,
                share_url TEXT,
                summary_additions INTEGER,
                summary_deletions INTEGER,
                summary_files INTEGER,
                summary_diffs TEXT,
                revert TEXT,
                permission TEXT,
                time_created INTEGER NOT NULL,
                time_updated INTEGER NOT NULL,
                time_compacting INTEGER,
                time_archived INTEGER
            );
            CREATE TABLE message (
                id TEXT PRIMARY KEY,
                session_id TEXT NOT NULL,
                time_created INTEGER NOT NULL,
                time_updated INTEGER NOT NULL,
                data TEXT NOT NULL
            );
            CREATE TABLE part (
                id TEXT PRIMARY KEY,
                message_id TEXT NOT NULL,
                session_id TEXT NOT NULL,
                time_created INTEGER NOT NULL,
                time_updated INTEGER NOT NULL,
                data TEXT NOT NULL
            );
            ",
        )
        .unwrap();
        conn
    }

    fn insert_session(
        conn: &Connection,
        id: &str,
        parent_id: &str,
        directory: &str,
        time_created: i64,
    ) {
        conn.execute(
            "INSERT INTO session
             (id, project_id, parent_id, slug, directory, title, version,
              time_created, time_updated)
             VALUES (?1, 'proj', ?2, ?1, ?3, 'test', '1', ?4, ?4)",
            rusqlite::params![id, parent_id, directory, time_created],
        )
        .unwrap();
    }

    fn insert_message(
        conn: &Connection,
        id: &str,
        session_id: &str,
        data: serde_json::Value,
        time_created: i64,
    ) {
        conn.execute(
            "INSERT INTO message (id, session_id, time_created, time_updated, data)
             VALUES (?1, ?2, ?3, ?3, ?4)",
            rusqlite::params![id, session_id, time_created, data.to_string()],
        )
        .unwrap();
    }

    fn insert_part(
        conn: &Connection,
        id: &str,
        message_id: &str,
        session_id: &str,
        data: serde_json::Value,
        time_created: i64,
    ) {
        conn.execute(
            "INSERT INTO part
             (id, message_id, session_id, time_created, time_updated, data)
             VALUES (?1, ?2, ?3, ?4, ?4, ?5)",
            rusqlite::params![id, message_id, session_id, time_created, data.to_string()],
        )
        .unwrap();
    }

    fn session_id(native: &str) -> String {
        deterministic_session_id(HARNESS, native)
    }

    #[test]
    fn links_subagents_and_reads_agent_from_messages() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("db.sqlite");
        let conn = create_database(&db_path);
        // Top-level Zcode sessions use an empty parent_id, not NULL.
        insert_session(&conn, "sess-root", "", "/work/zcode", 1_700_000_000_000);
        insert_session(
            &conn,
            "sess-child",
            "sess-root",
            "/work/zcode",
            1_700_000_001_000,
        );
        insert_session(
            &conn,
            "sess-grand",
            "sess-child",
            "/work/zcode",
            1_700_000_002_000,
        );

        insert_message(
            &conn,
            "msg-child-1",
            "sess-child",
            json!({
                "role": "assistant",
                "agent": "zcode-subagent",
                "mode": "yolo",
                "time": {"created": 1_700_000_001_100i64}
            }),
            1_700_000_001_100,
        );
        insert_part(
            &conn,
            "part-child-1",
            "msg-child-1",
            "sess-child",
            json!({"type": "text", "text": "sub task"}),
            1_700_000_001_101,
        );
        insert_message(
            &conn,
            "msg-grand-1",
            "sess-grand",
            json!({
                "role": "assistant",
                "mode": "explore-only",
                "time": {"created": 1_700_000_002_100i64}
            }),
            1_700_000_002_100,
        );
        insert_part(
            &conn,
            "part-grand-1",
            "msg-grand-1",
            "sess-grand",
            json!({"type": "text", "text": "grand task"}),
            1_700_000_002_101,
        );
        drop(conn);

        let db = Db::open_in_memory().unwrap();
        let (_, stats) = ZcodeAdapter
            .ingest_file(&db, &db_path, None, &ctx())
            .unwrap();
        assert_eq!(stats.files_scanned, 1);
        assert_eq!(stats.sessions_added, 3);
        assert_eq!(stats.messages_added, 2);

        let root = db.get_session(&session_id("sess-root")).unwrap().unwrap();
        assert!(root.parent_session_id.is_none());
        assert!(root.root_session_id.is_none());
        assert!(root.agent_name.is_none());
        assert_eq!(root.harness, "zcode");

        let child = db.get_session(&session_id("sess-child")).unwrap().unwrap();
        assert_eq!(
            child.parent_session_id.as_deref(),
            Some(session_id("sess-root").as_str())
        );
        assert_eq!(
            child.root_session_id.as_deref(),
            Some(session_id("sess-root").as_str())
        );
        assert_eq!(child.agent_name.as_deref(), Some("zcode-subagent"));

        let grand = db.get_session(&session_id("sess-grand")).unwrap().unwrap();
        assert_eq!(
            grand.parent_session_id.as_deref(),
            Some(session_id("sess-child").as_str())
        );
        assert_eq!(
            grand.root_session_id.as_deref(),
            Some(session_id("sess-root").as_str())
        );
        assert_eq!(grand.agent_name.as_deref(), Some("explore-only"));
    }

    #[test]
    fn concatenates_text_parts_and_skips_reasoning_and_self_parents() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("db.sqlite");
        let conn = create_database(&db_path);
        insert_session(&conn, "sess-msg", "", "/work/zcode", 1_700_000_000_000);

        // Synthetic init message: parentID points at the message itself.
        insert_message(
            &conn,
            "msg-init",
            "sess-msg",
            json!({
                "role": "assistant",
                "parentID": "msg-init",
                "agent": "zcode-agent",
                "time": {"created": 1_700_000_000_500i64}
            }),
            1_700_000_000_500,
        );
        insert_part(
            &conn,
            "part-init",
            "msg-init",
            "sess-msg",
            json!({"type": "timeline", "timelineType": "model_change"}),
            1_700_000_000_501,
        );

        insert_message(
            &conn,
            "msg-u1",
            "sess-msg",
            json!({"role": "user", "time": {"created": 1_700_000_001_000i64}}),
            1_700_000_001_000,
        );
        insert_part(
            &conn,
            "part-u1-a",
            "msg-u1",
            "sess-msg",
            json!({"type": "text", "text": "first line"}),
            1_700_000_001_001,
        );
        insert_part(
            &conn,
            "part-u1-b",
            "msg-u1",
            "sess-msg",
            json!({"type": "text", "text": "second line"}),
            1_700_000_001_002,
        );

        insert_message(
            &conn,
            "msg-a1",
            "sess-msg",
            json!({
                "role": "assistant",
                "parentID": "msg-u1",
                "time": {"created": 1_700_000_002_000i64}
            }),
            1_700_000_002_000,
        );
        insert_part(
            &conn,
            "part-a1-think",
            "msg-a1",
            "sess-msg",
            json!({"type": "reasoning", "text": "hidden-reasoning-token"}),
            1_700_000_002_001,
        );
        insert_part(
            &conn,
            "part-a1-text",
            "msg-a1",
            "sess-msg",
            json!({"type": "text", "text": "visible answer"}),
            1_700_000_002_002,
        );
        insert_part(
            &conn,
            "part-a1-step",
            "msg-a1",
            "sess-msg",
            json!({"type": "step-finish", "cost": 0, "tokens": {"output": 2}}),
            1_700_000_002_003,
        );
        drop(conn);

        let db = Db::open_in_memory().unwrap();
        ZcodeAdapter
            .ingest_file(&db, &db_path, None, &ctx())
            .unwrap();
        let messages = db.messages_for_session(&session_id("sess-msg")).unwrap();
        assert_eq!(messages.len(), 2);

        let user = messages
            .iter()
            .find(|message| message.role == "user")
            .unwrap();
        assert_eq!(user.content, "first line\nsecond line");
        assert!(user.parent_id.is_none());

        let assistant = messages
            .iter()
            .find(|message| message.role == "assistant")
            .unwrap();
        assert_eq!(assistant.content, "visible answer");
        assert!(!assistant.content.contains("hidden-reasoning-token"));
        assert_eq!(
            assistant.parent_id.as_deref(),
            Some(crate::adapters::message_id(HARNESS, "sess-msg", "msg-u1").as_str())
        );

        let reasoning = db
            .search(&SearchFilter {
                query: "hidden reasoning token".to_string(),
                ..Default::default()
            })
            .unwrap();
        assert!(reasoning.is_empty());
    }

    #[test]
    fn ingests_tool_errors_and_patch_parts_as_edges() {
        let dir = tempfile::tempdir().unwrap();
        let project = dir.path().join("zcode-project");
        std::fs::create_dir_all(&project).unwrap();
        let project_path = project.to_string_lossy().to_string();
        let db_path = dir.path().join("db.sqlite");
        let conn = create_database(&db_path);
        insert_session(&conn, "sess-tools", "", &project_path, 1_700_000_000_000);
        insert_message(
            &conn,
            "msg-tools",
            "sess-tools",
            json!({"role": "assistant", "time": {"created": 1_700_000_001_000i64}}),
            1_700_000_001_000,
        );
        insert_part(
            &conn,
            "part-tool-ok",
            "msg-tools",
            "sess-tools",
            json!({
                "type": "tool",
                "callID": "call_ok",
                "tool": "read",
                "state": {
                    "status": "completed",
                    "input": {"path": format!("{project_path}/src/read.rs")},
                    "output": "ok"
                }
            }),
            1_700_000_001_001,
        );
        insert_part(
            &conn,
            "part-tool-fail",
            "msg-tools",
            "sess-tools",
            json!({
                "type": "tool",
                "callID": "call_fail",
                "tool": "Bash",
                "state": {
                    "status": "error",
                    "input": {"command": "cargo test\n--all"},
                    "error": "test failed"
                }
            }),
            1_700_000_001_002,
        );
        insert_part(
            &conn,
            "part-patch",
            "msg-tools",
            "sess-tools",
            json!({
                "type": "patch",
                "files": [
                    format!("{project_path}/src/one.rs"),
                    format!("{project_path}/src/two.rs")
                ]
            }),
            1_700_000_001_003,
        );
        drop(conn);

        let db = Db::open_in_memory().unwrap();
        let (_, stats) = ZcodeAdapter
            .ingest_file(&db, &db_path, None, &ctx())
            .unwrap();
        assert_eq!(stats.tool_calls_added, 2);
        assert_eq!(stats.edges_added, 4);

        let failed = db
            .get_tool_call(&tool_call_id(HARNESS, "sess-tools", "call_fail"))
            .unwrap()
            .unwrap();
        assert!(failed.is_error);
        assert_eq!(failed.output.as_deref(), Some("test failed"));
        assert_eq!(failed.args["command"], "cargo test\n--all");

        let edges = db.get_edges_for_src(&session_id("sess-tools")).unwrap();
        let touched: std::collections::HashSet<&str> = edges
            .iter()
            .filter(|edge| edge.rel == "touched_file")
            .map(|edge| edge.dst_id.as_str())
            .collect();
        assert!(touched.contains("src/read.rs"));
        assert!(touched.contains("src/one.rs"));
        assert!(touched.contains("src/two.rs"));
        let failed_cmd = edges.iter().find(|edge| edge.rel == "failed_cmd").unwrap();
        assert_eq!(failed_cmd.dst_id, "cargo test --all");
    }

    #[test]
    fn cursor_skips_unchanged_database_then_picks_up_new_rows() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("db.sqlite");
        let conn = create_database(&db_path);
        insert_session(&conn, "sess-cursor", "", "/work/zcode", 1_700_000_000_000);
        insert_message(
            &conn,
            "msg-1",
            "sess-cursor",
            json!({"role": "user"}),
            1_700_000_001_000,
        );
        insert_part(
            &conn,
            "part-1",
            "msg-1",
            "sess-cursor",
            json!({"type": "text", "text": "before"}),
            1_700_000_001_001,
        );

        let db = Db::open_in_memory().unwrap();
        let (cursor, first) = ZcodeAdapter
            .ingest_file(&db, &db_path, None, &ctx())
            .unwrap();
        assert_eq!(first.messages_added, 1);
        assert!(cursor.file_size > 0);

        let (_, second) = ZcodeAdapter
            .ingest_file(&db, &db_path, Some(&cursor), &ctx())
            .unwrap();
        assert_eq!(second.files_scanned, 1);
        assert_eq!(second.files_updated, 0);
        assert_eq!(second.messages_added, 0);

        std::thread::sleep(Duration::from_millis(5));
        insert_message(
            &conn,
            "msg-2",
            "sess-cursor",
            json!({"role": "assistant"}),
            1_700_000_002_000,
        );
        insert_part(
            &conn,
            "part-2",
            "msg-2",
            "sess-cursor",
            json!({"type": "text", "text": "after"}),
            1_700_000_002_001,
        );
        drop(conn);

        let (next, third) = ZcodeAdapter
            .ingest_file(&db, &db_path, Some(&cursor), &ctx())
            .unwrap();
        assert_eq!(third.files_updated, 1);
        assert_eq!(third.messages_added, 1);
        assert_eq!(third.sessions_added, 0);
        let messages = db.messages_for_session(&session_id("sess-cursor")).unwrap();
        assert!(messages.iter().any(|message| message.content == "after"));

        let (_, fourth) = ZcodeAdapter
            .ingest_file(&db, &db_path, Some(&next), &ctx())
            .unwrap();
        assert_eq!(fourth.files_updated, 0);
    }

    #[test]
    fn discovers_only_existing_database() {
        let dir = tempfile::tempdir().unwrap();
        let config = Config {
            harness_paths: crate::config::HarnessPaths {
                zcode_dir: Some(dir.path().join("missing")),
                ..Default::default()
            },
            ..Config::default()
        };
        assert!(ZcodeAdapter.discover_files(&config).is_empty());

        let db_dir = dir.path().join("zcode/cli/db");
        std::fs::create_dir_all(&db_dir).unwrap();
        std::fs::write(db_dir.join("db.sqlite"), "").unwrap();
        let config = Config {
            harness_paths: crate::config::HarnessPaths {
                zcode_dir: Some(dir.path().join("zcode")),
                ..Default::default()
            },
            ..Config::default()
        };
        assert_eq!(
            ZcodeAdapter.discover_files(&config),
            vec![db_dir.join("db.sqlite")]
        );
    }
}
