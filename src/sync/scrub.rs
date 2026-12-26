//! Secret scrubbing for rows leaving the machine.
//!
//! Every string that is pushed to a remote passes through [`scrub_text`] (or
//! one of the row helpers) first. The patterns are compiled once into a
//! [`OnceLock`] and reused for every call, so scrubbing a transcript costs one
//! regex pass per pattern and nothing else.
//!
//! Matches are replaced with `[REDACTED:<type>]`, e.g. `[REDACTED:aws_key]`.
//! Environment-style assignments keep their key name so a reader still knows
//! *which* secret was removed:
//!
//! ```text
//! GITHUB_TOKEN=ghp_...  ->  GITHUB_TOKEN=[REDACTED:env_secret]
//! ```

use std::sync::OnceLock;

use regex::Regex;
use serde_json::Value;

use crate::db::{EdgeRow, MessageRow, NoteRow, SessionRow, ToolCallRow};

/// Placeholder prefix used for every redaction.
pub const REDACTED_PREFIX: &str = "[REDACTED:";

/// Ordered redaction rules. Order matters:
///
/// * structural secrets (PEM blocks) go first so their bodies are removed
///   before the line-oriented patterns see them;
/// * token-specific patterns run before the generic environment pattern so
///   `AWS_ACCESS_KEY_ID=AKIA...` is labelled `aws_key`, not `env_secret`;
/// * the environment pattern skips values that already start with `[`, which
///   prevents a second redaction pass from mangling an earlier placeholder.
fn rules() -> &'static [(Regex, &'static str)] {
    static RULES: OnceLock<Vec<(Regex, &'static str)>> = OnceLock::new();
    RULES.get_or_init(|| {
        vec![
            (
                Regex::new(
                    r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----",
                )
                .expect("private key regex"),
                "[REDACTED:private_key]",
            ),
            (
                Regex::new(r"(?i)(Bearer\s+)[A-Za-z0-9._~+/=-]{16,}")
                    .expect("bearer token regex"),
                "${1}[REDACTED:bearer]",
            ),
            (
                Regex::new(r"\beyJ[A-Za-z0-9_-]{10,}\.eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\b")
                    .expect("jwt regex"),
                "[REDACTED:jwt]",
            ),
            (
                Regex::new(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b").expect("aws key regex"),
                "[REDACTED:aws_key]",
            ),
            (
                Regex::new(r"\b(?:sk|rk|pk)_(?:live|test)_[0-9a-zA-Z]{16,}\b")
                    .expect("stripe key regex"),
                "[REDACTED:stripe_key]",
            ),
            (
                Regex::new(r"\bwhsec_[0-9a-zA-Z]{24,}\b").expect("stripe webhook regex"),
                "[REDACTED:stripe_key]",
            ),
            (
                Regex::new(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{30,}\b")
                    .expect("github token regex"),
                "[REDACTED:github_token]",
            ),
            (
                Regex::new(r"\bgithub_pat_[A-Za-z0-9_]{20,}\b").expect("github pat regex"),
                "[REDACTED:github_token]",
            ),
            (
                Regex::new(r"\bsk-(?:proj-|ant-[a-z0-9-]+-)?[A-Za-z0-9_-]{20,}\b")
                    .expect("openai/anthropic key regex"),
                "[REDACTED:api_key]",
            ),
            (
                Regex::new(
                    r#"(?i)\b((?:CF|CLOUDFLARE)_[A-Z0-9_]*(?:TOKEN|KEY|SECRET)\s*[:=]\s*["']?)([0-9A-Za-z_-]{40})\b"#,
                )
                .expect("cloudflare token regex"),
                "${1}[REDACTED:api_key]",
            ),
            (
                Regex::new(
                    r#"(?i)\b([A-Z0-9_]*(?:SECRET|TOKEN|PASSWORD|PASSWD|API_KEY|ACCESS_KEY|PRIVATE_KEY|AUTH_KEY|DATABASE_URL)\s*[:=]\s*["']?)([^\s"'\[][^\s"']{7,})(["']?)"#,
                )
                .expect("env secret regex"),
                "${1}[REDACTED:env_secret]${3}",
            ),
        ]
    })
}

/// Redact every sensitive pattern found in `input`.
pub fn scrub_text(input: &str) -> String {
    let mut out = input.to_string();
    for (regex, replacement) in rules() {
        if regex.is_match(&out) {
            out = regex.replace_all(&out, *replacement).into_owned();
        }
    }
    out
}

/// Recursively scrub every string leaf of a JSON value.
pub fn scrub_json(value: &mut Value) {
    match value {
        Value::String(text) => {
            let scrubbed = scrub_text(text);
            if scrubbed != *text {
                *text = scrubbed;
            }
        }
        Value::Array(items) => {
            for item in items {
                scrub_json(item);
            }
        }
        Value::Object(map) => {
            for item in map.values_mut() {
                scrub_json(item);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

fn scrub_string(value: &mut String) {
    let scrubbed = scrub_text(value);
    if scrubbed != *value {
        *value = scrubbed;
    }
}

fn scrub_opt(value: &mut Option<String>) {
    if let Some(text) = value {
        scrub_string(text);
    }
}

fn scrub_value(value: &mut Option<Value>) {
    if let Some(inner) = value {
        scrub_json(inner);
    }
}

/// Scrub free-form string fields of a session row.
///
/// Identifiers (`id`, `author_id`, `machine_id`, `repo_slug`) are left alone:
/// they are routing keys, not content.
pub fn scrub_session(row: &mut SessionRow) {
    scrub_opt(&mut row.agent_name);
    scrub_opt(&mut row.native_id);
    scrub_string(&mut row.project_path);
    scrub_opt(&mut row.git_branch);
    scrub_value(&mut row.meta);
}

/// Scrub the message body and metadata.
pub fn scrub_message(row: &mut MessageRow) {
    scrub_string(&mut row.content);
    scrub_value(&mut row.meta);
}

/// Scrub tool arguments and tool output.
pub fn scrub_tool_call(row: &mut ToolCallRow) {
    scrub_json(&mut row.args);
    scrub_opt(&mut row.output);
}

/// Scrub the note body.
pub fn scrub_note(row: &mut NoteRow) {
    row.content = scrub_text(&row.content);
}

/// Edges only carry ids and relationship names, so there is nothing to scrub.
///
/// The function exists so callers can apply the same uniform treatment to
/// every record type without special-casing edges.
pub fn scrub_edge(_row: &mut EdgeRow) {}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn redacts_aws_access_keys() {
        let out = scrub_text("aws key AKIAIOSFODNN7EXAMPLE in text");
        assert!(out.contains("[REDACTED:aws_key]"), "{out}");
        assert!(!out.contains("AKIAIOSFODNN7EXAMPLE"));
    }

    #[test]
    fn redacts_stripe_keys_and_webhook_secrets() {
        let out = scrub_text("sk_live_4eC39HqLyjWDarjtT1zdp7dc and whsec_abcdefghijklmnopqrstuvwx");
        assert!(!out.contains("sk_live_4eC39HqLyjWDarjtT1zdp7dc"));
        assert!(!out.contains("whsec_abcdefghijklmnopqrstuvwx"));
        assert_eq!(out.matches("[REDACTED:stripe_key]").count(), 2);
    }

    #[test]
    fn redacts_github_tokens() {
        let out = scrub_text(
            "ghp_abcdefghijklmnopqrstuvwxyz0123456789 and github_pat_11ABCDEFG0123456789_abcdefghijklmnopqrstuvwxyz",
        );
        assert!(!out.contains("ghp_abcdefghijklmnopqrstuvwxyz0123456789"));
        assert!(!out.contains("github_pat_11ABCDEFG0123456789"));
        assert_eq!(out.matches("[REDACTED:github_token]").count(), 2);
    }

    #[test]
    fn redacts_openai_and_anthropic_keys() {
        let openai = scrub_text("key sk-proj-abcdefghijklmnopqrstuvwxyz123456 end");
        assert!(openai.contains("[REDACTED:api_key]"), "{openai}");
        assert!(!openai.contains("sk-proj-"));

        let anthropic = scrub_text("key sk-ant-api03-abcdefghijklmnopqrstuvwxyz end");
        assert!(anthropic.contains("[REDACTED:api_key]"), "{anthropic}");
        assert!(!anthropic.contains("sk-ant-api03-"));
    }

    #[test]
    fn redacts_jwts() {
        let jwt = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.dozjgNryP4J3jVmNHl0w5N_XgL0n3I9PlFUP0THsR8U";
        let out = scrub_text(&format!("token {jwt}"));
        assert!(out.contains("[REDACTED:jwt]"), "{out}");
        assert!(!out.contains("eyJhbGciOiJIUzI1NiJ9"));
    }

    #[test]
    fn redacts_pem_private_key_blocks() {
        let pem = "-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEA1234\nabcdef\n-----END RSA PRIVATE KEY-----";
        let out = scrub_text(&format!("before\n{pem}\nafter"));
        assert!(out.contains("[REDACTED:private_key]"), "{out}");
        assert!(!out.contains("MIIEowIBAAKCAQEA1234"));
        assert!(out.contains("before"));
        assert!(out.contains("after"));
    }

    #[test]
    fn redacts_bearer_headers_but_keeps_scheme() {
        let out = scrub_text("Authorization: Bearer abcdefghijklmnopqrstuvwxyz123456");
        assert!(out.contains("Bearer [REDACTED:bearer]"), "{out}");
        assert!(!out.contains("abcdefghijklmnopqrstuvwxyz123456"));
    }

    #[test]
    fn redacts_env_assignments_and_keeps_key_name() {
        let out = scrub_text("DATABASE_URL=postgres://user:pass@host/db\nPATH=/usr/bin");
        assert!(out.contains("DATABASE_URL=[REDACTED:env_secret]"), "{out}");
        assert!(!out.contains("postgres://user:pass@host/db"));
        assert!(out.contains("PATH=/usr/bin"), "{out}");

        let quoted = scrub_text("PASSWORD=\"hunter2hunter2\"");
        assert_eq!(quoted, "PASSWORD=\"[REDACTED:env_secret]\"");
    }

    #[test]
    fn redacts_cloudflare_style_tokens() {
        let out = scrub_text("CLOUDFLARE_API_TOKEN=abcdefghijklmnopqrstuvwxyz0123456789ABCD");
        assert!(!out.contains("abcdefghijklmnopqrstuvwxyz0123456789ABCD"));
        assert!(out.contains("[REDACTED:api_key]"), "{out}");
    }

    #[test]
    fn scrubs_nested_json_string_leaves() {
        let mut value = json!({
            "outer": {"inner": "AKIAIOSFODNN7EXAMPLE"},
            "list": ["Bearer abcdefghijklmnopqrstuvwxyz", 7],
            "number": 3,
            "flag": true,
            "nothing": null,
        });
        scrub_json(&mut value);
        assert!(value["outer"]["inner"]
            .as_str()
            .unwrap()
            .contains("[REDACTED:aws_key]"));
        assert!(value["list"][0]
            .as_str()
            .unwrap()
            .contains("[REDACTED:bearer]"));
        assert_eq!(value["list"][1], 7);
        assert_eq!(value["number"], 3);
        assert_eq!(value["flag"], true);
        assert!(value["nothing"].is_null());
    }

    #[test]
    fn scrubs_row_structs() {
        let mut session = SessionRow {
            id: "s1".to_string(),
            parent_session_id: None,
            root_session_id: None,
            parent_tool_call_id: None,
            agent_name: Some("agent".to_string()),
            harness: "pi".to_string(),
            native_id: Some("native".to_string()),
            repo_slug: Some("github.com/acme/tape".to_string()),
            project_path: "/tmp/ghp_abcdefghijklmnopqrstuvwxyz0123456789".to_string(),
            git_branch: Some("main".to_string()),
            author_id: "alice".to_string(),
            machine_id: "machine-a".to_string(),
            started_at: 1,
            meta: Some(json!({"token": "AKIAIOSFODNN7EXAMPLE"})),
            first_user_preview: None,
        };
        scrub_session(&mut session);
        assert!(session.project_path.contains("[REDACTED:github_token]"));
        assert_eq!(session.repo_slug.as_deref(), Some("github.com/acme/tape"));
        assert!(session.meta.as_ref().unwrap()["token"]
            .as_str()
            .unwrap()
            .contains("[REDACTED:aws_key]"));

        let mut message = MessageRow {
            id: "m1".to_string(),
            session_id: "s1".to_string(),
            parent_id: None,
            role: "user".to_string(),
            content: "deploy with ghp_abcdefghijklmnopqrstuvwxyz0123456789".to_string(),
            author_id: "alice".to_string(),
            machine_id: "machine-a".to_string(),
            timestamp: 1,
            meta: None,
        };
        scrub_message(&mut message);
        assert!(message.content.contains("[REDACTED:github_token]"));

        let mut tool_call = ToolCallRow {
            id: "tc1".to_string(),
            session_id: "s1".to_string(),
            message_id: "m1".to_string(),
            name: "bash".to_string(),
            args: json!({"command": "curl -H 'Authorization: Bearer abcdefghijklmnopqrstuvwxyz'"}),
            output: Some("sk_live_4eC39HqLyjWDarjtT1zdp7dc".to_string()),
            is_error: false,
            author_id: "alice".to_string(),
            machine_id: "machine-a".to_string(),
            timestamp: 1,
        };
        scrub_tool_call(&mut tool_call);
        assert!(tool_call.args["command"]
            .as_str()
            .unwrap()
            .contains("[REDACTED:bearer]"));
        assert_eq!(tool_call.output.as_deref(), Some("[REDACTED:stripe_key]"));

        let mut note = NoteRow {
            id: "n1".to_string(),
            content: "use sk_live_4eC39HqLyjWDarjtT1zdp7dc for billing".to_string(),
            scope: "team".to_string(),
            repo_slug: None,
            source_msg_id: None,
            supersedes_id: None,
            is_tombstone: false,
            author_id: "alice".to_string(),
            machine_id: "machine-a".to_string(),
            created_at: 1,
            expires_at: None,
        };
        scrub_note(&mut note);
        assert!(note.content.contains("[REDACTED:stripe_key]"));

        let mut edge = EdgeRow {
            id: "e1".to_string(),
            src_id: "n1".to_string(),
            rel: "derived_from".to_string(),
            dst_id: "m1".to_string(),
            scope: "team".to_string(),
            author_id: "alice".to_string(),
            machine_id: "machine-a".to_string(),
            created_at: 1,
        };
        scrub_edge(&mut edge);
        assert_eq!(edge.src_id, "n1");
    }

    #[test]
    fn leaves_plain_text_alone() {
        let text = "run cargo test before pushing; see https://example.com/docs";
        assert_eq!(scrub_text(text), text);
    }
}
