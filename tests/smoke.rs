//! Integration smoke test: proves the public library surface is usable from
//! outside the crate (the way the CLI and any downstream tool would use it).

use tape_cli::config::{normalize_repo_slug, Config};
use tape_cli::db::{
    deterministic_session_id, Db, ListSessionsFilter, MessageRow, SearchFilter, SessionRow,
};

fn session(id: &str) -> SessionRow {
    SessionRow {
        id: id.to_string(),
        parent_session_id: None,
        root_session_id: None,
        parent_tool_call_id: None,
        agent_name: None,
        harness: "pi".to_string(),
        native_id: Some("native-1".to_string()),
        repo_slug: Some("github.com/acme/tape".to_string()),
        project_path: "/tmp/tape".to_string(),
        git_branch: Some("main".to_string()),
        author_id: "tester".to_string(),
        machine_id: "test-machine".to_string(),
        started_at: 1_700_000_000_000,
        meta: Some(serde_json::json!({"source": "smoke-test"})),
        first_user_preview: None,
    }
}

#[test]
fn public_api_round_trip() {
    let db = Db::open_in_memory().unwrap();
    let session = session(&deterministic_session_id("pi", "native-1"));
    assert!(db.insert_session(&session).unwrap());

    assert!(db
        .insert_message(&MessageRow {
            id: "msg-1".to_string(),
            session_id: session.id.clone(),
            parent_id: None,
            role: "user".to_string(),
            content: "remember to run the tests".to_string(),
            author_id: "tester".to_string(),
            machine_id: "test-machine".to_string(),
            timestamp: 1_700_000_000_100,
            meta: None,
        })
        .unwrap());

    let sessions = db.list_sessions(&ListSessionsFilter::default()).unwrap();
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].meta.as_ref().unwrap()["source"], "smoke-test");

    let hits = db
        .search(&SearchFilter {
            query: "tests".to_string(),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(hits.len(), 1);

    let config = Config::default();
    assert!(!config.author_id.is_empty());
    assert_eq!(
        normalize_repo_slug("git@github.com:acme/tape.git"),
        "github.com/acme/tape"
    );
}
