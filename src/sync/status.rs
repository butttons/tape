//! Sync status reporting for `tape status`.
//!
//! Compares local tables against `push_cursors` (outbound) and remote segment
//! listings against `pull_cursors` (inbound, grouped per project).

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{anyhow, Context, Result};
use serde::{Deserialize, Serialize};

use crate::config::{Config, RemoteConfig, RemoteKind};
use crate::db::{Db, PullCursor};

use super::store::StoreClient;
use super::{is_share_key, segment_repo_key, stream_dir};

const PUSH_TABLES: &[&str] = &["sessions", "messages", "tool_calls", "notes"];

/// Top-level report returned by `tape status`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatusReport {
    pub machine_id: String,
    pub author_id: String,
    pub db_path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repo_filter: Option<String>,
    pub local_totals: LocalTotals,
    pub overall_sync_pct: f64,
    pub overall_pulled_segments: usize,
    pub overall_total_segments: usize,
    pub overall_behind_segments: usize,
    pub remotes: Vec<RemoteStatus>,
}

/// Total row counts stored in the local database (across all machines).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalTotals {
    pub sessions: i64,
    pub messages: i64,
    pub tool_calls: i64,
    pub notes: i64,
}

/// Sync status for one configured remote.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteStatus {
    pub remote: String,
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    pub remote_reachable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub outbound: Vec<TablePushStatus>,
    pub outbound_sync_pct: f64,
    pub outbound_pending: i64,
    pub inbound_sync_pct: f64,
    pub inbound_pulled_segments: usize,
    pub inbound_total_segments: usize,
    pub inbound_behind_segments: usize,
    pub projects: Vec<ProjectPullStatus>,
}

/// Outbound push status for a single local table against a remote.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TablePushStatus {
    pub table: String,
    pub cursor_rowid: i64,
    pub max_rowid: i64,
    pub total: i64,
    pub pushed: i64,
    pub pending: i64,
    pub sync_pct: f64,
    pub last_seq: i64,
}

/// Inbound pull status for one project group (`repo_slug`, `_global`, or `rules`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProjectPullStatus {
    pub project: String,
    pub pulled: usize,
    pub total: usize,
    pub behind: usize,
    pub sync_pct: f64,
}

/// Compute sync status across all selected remotes (or `--remote <name>`).
pub fn collect_status(
    db: &Db,
    config: &Config,
    repo_filter: Option<&str>,
    remote_filter: Option<&str>,
) -> Result<StatusReport> {
    let repo_filter = repo_filter
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let local_totals = LocalTotals {
        sessions: db.count_table_rows("sessions")?,
        messages: db.count_table_rows("messages")?,
        tool_calls: db.count_table_rows("tool_calls")?,
        notes: db.count_table_rows("notes")?,
    };

    let selected: Vec<(&str, &RemoteConfig)> = if let Some(requested) = remote_filter {
        let (name, remote) = config.remotes.get_key_value(requested).ok_or_else(|| {
            let known: Vec<&str> = config.remotes.keys().map(String::as_str).collect();
            let known = if known.is_empty() {
                "none configured".to_string()
            } else {
                known.join(", ")
            };
            anyhow!("unknown remote '{requested}' ({known})")
        })?;
        vec![(name.as_str(), remote)]
    } else {
        config
            .remotes
            .iter()
            .map(|(name, remote)| (name.as_str(), remote))
            .collect()
    };

    let runtime = if selected.is_empty() {
        None
    } else {
        Some(
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .context("building tokio runtime for tape status")?,
        )
    };

    let mut remotes = Vec::with_capacity(selected.len());
    let mut overall_pulled = 0usize;
    let mut overall_total = 0usize;
    let mut any_reachable = false;

    for (remote_name, remote) in selected {
        let outbound = collect_outbound(db, config, remote_name, remote)?;
        let (outbound_pushed, outbound_total, outbound_pending) = outbound
            .iter()
            .fold((0i64, 0i64, 0i64), |(p, t, pend), row| {
                (p + row.pushed, t + row.total, pend + row.pending)
            });
        let outbound_sync_pct = calc_pct_i64(outbound_pushed, outbound_total);

        let pull_cursors = db.list_pull_cursors(remote_name)?;
        let remote_listing = runtime
            .as_ref()
            .expect("runtime created when selected is non-empty")
            .block_on(async { fetch_remote_segment_keys(remote, &config.db_path).await });

        let (remote_reachable, error, projects) = match remote_listing {
            Ok(keys) => {
                any_reachable = true;
                let projects = compute_project_pull_status(
                    &keys,
                    &pull_cursors,
                    repo_filter.as_deref(),
                );
                (true, None, projects)
            }
            Err(err) => (false, Some(format!("{err:#}")), Vec::new()),
        };

        let inbound_pulled: usize = projects.iter().map(|p| p.pulled).sum();
        let inbound_total: usize = projects.iter().map(|p| p.total).sum();
        let inbound_behind = inbound_total.saturating_sub(inbound_pulled);
        let inbound_sync_pct = if remote_reachable {
            calc_pct_usize(inbound_pulled, inbound_total)
        } else {
            0.0
        };

        if remote_reachable {
            overall_pulled += inbound_pulled;
            overall_total += inbound_total;
        }

        remotes.push(RemoteStatus {
            remote: remote_name.to_string(),
            kind: remote.kind.as_str().to_string(),
            endpoint: remote.endpoint.clone(),
            remote_reachable,
            error,
            outbound,
            outbound_sync_pct,
            outbound_pending,
            inbound_sync_pct,
            inbound_pulled_segments: inbound_pulled,
            inbound_total_segments: inbound_total,
            inbound_behind_segments: inbound_behind,
            projects,
        });
    }

    let overall_behind = overall_total.saturating_sub(overall_pulled);
    let overall_sync_pct = if remotes.is_empty() {
        100.0
    } else if !any_reachable {
        0.0
    } else {
        calc_pct_usize(overall_pulled, overall_total)
    };

    Ok(StatusReport {
        machine_id: config.machine_id.clone(),
        author_id: config.author_id.clone(),
        db_path: config.db_path.display().to_string(),
        repo_filter,
        local_totals,
        overall_sync_pct,
        overall_pulled_segments: overall_pulled,
        overall_total_segments: overall_total,
        overall_behind_segments: overall_behind,
        remotes,
    })
}

fn collect_outbound(
    db: &Db,
    config: &Config,
    remote_name: &str,
    remote: &RemoteConfig,
) -> Result<Vec<TablePushStatus>> {
    let note_scope = match remote.kind {
        RemoteKind::Team => Some("team"),
        RemoteKind::Personal => None,
    };
    let mut rows = Vec::with_capacity(PUSH_TABLES.len());
    for &table in PUSH_TABLES {
        let cursor = db.get_push_cursor(remote_name, table)?;
        let (cursor_rowid, last_seq) = match cursor {
            Some(c) => (c.last_rowid, c.last_seq),
            None => (0, 0),
        };
        let scope = if table == "notes" { note_scope } else { None };
        let (total, max_rowid, pending) =
            db.count_local_push_status(table, cursor_rowid, &config.machine_id, scope)?;
        let pushed = total.saturating_sub(pending);
        let sync_pct = calc_pct_i64(pushed, total);
        rows.push(TablePushStatus {
            table: table.to_string(),
            cursor_rowid,
            max_rowid,
            total,
            pushed,
            pending,
            sync_pct,
            last_seq,
        });
    }
    Ok(rows)
}

async fn fetch_remote_segment_keys(
    remote: &RemoteConfig,
    db_path: &std::path::Path,
) -> Result<Vec<String>> {
    let store = StoreClient::connect(remote, db_path).await?;
    let res = async {
        let mut keys = BTreeSet::new();
        for prefix in ["rules", "segments"] {
            for key in store.list_keys(prefix).await? {
                if key.ends_with(".ndjson.zst") {
                    keys.insert(key);
                }
            }
        }
        Ok::<Vec<String>, anyhow::Error>(keys.into_iter().collect())
    }
    .await;
    let _ = store.shutdown().await;
    res
}

/// Group remote segment keys by project (`rules`, `_global`, or `repo_slug`)
/// and compare each stream against `pull_cursors`.
pub fn compute_project_pull_status(
    remote_keys: &[String],
    pull_cursors: &[PullCursor],
    repo_filter: Option<&str>,
) -> Vec<ProjectPullStatus> {
    let filter_lower = repo_filter
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_ascii_lowercase());

    // Build `(is_share, stream_dir) -> max last_segment_key` across all pull
    // cursor variants (`segments@stream`, `segments:repo:x@stream`,
    // `segments:author:a@stream`, `segments#share@stream`, `rules@stream`).
    let mut cursor_map: BTreeMap<(bool, String), String> = BTreeMap::new();
    for cursor in pull_cursors {
        let Some((base, stream)) = cursor.prefix.split_once('@') else {
            continue;
        };
        let is_share = base.ends_with("#share");
        let entry = cursor_map
            .entry((is_share, stream.to_string()))
            .or_default();
        if cursor.last_segment_key.as_str() > entry.as_str() {
            *entry = cursor.last_segment_key.clone();
        }
    }

    let mut by_project: BTreeMap<String, (usize, usize)> = BTreeMap::new();
    for key in remote_keys {
        if !key.ends_with(".ndjson.zst") {
            continue;
        }
        let Some(project) = classify_project_key(key) else {
            continue;
        };
        if let Some(filter) = filter_lower.as_deref() {
            if !project.to_ascii_lowercase().contains(filter) {
                continue;
            }
        }
        let is_share = is_share_key(key);
        let stream = stream_dir(key);
        let is_pulled = cursor_map
            .get(&(is_share, stream.to_string()))
            .map(|last| key.as_str() <= last.as_str())
            .unwrap_or(false);

        let entry = by_project.entry(project).or_insert((0, 0));
        entry.1 += 1;
        if is_pulled {
            entry.0 += 1;
        }
    }

    by_project
        .into_iter()
        .map(|(project, (pulled, total))| {
            let behind = total.saturating_sub(pulled);
            let sync_pct = calc_pct_usize(pulled, total);
            ProjectPullStatus {
                project,
                pulled,
                total,
                behind,
                sync_pct,
            }
        })
        .collect()
}

fn classify_project_key(key: &str) -> Option<String> {
    if key.starts_with("rules/") {
        Some("rules".to_string())
    } else {
        segment_repo_key(key)
    }
}

pub fn calc_pct_usize(done: usize, total: usize) -> f64 {
    if total == 0 {
        100.0
    } else {
        round1((done as f64 / total as f64) * 100.0)
    }
}

pub fn calc_pct_i64(done: i64, total: i64) -> f64 {
    if total <= 0 {
        100.0
    } else {
        round1((done.max(0) as f64 / total as f64) * 100.0)
    }
}

fn round1(value: f64) -> f64 {
    (value * 10.0).round() / 10.0
}

/// Render a concise human-readable `tape status` report.
pub fn render_status(report: &StatusReport) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "tape status — {} ({})\n",
        report.machine_id, report.author_id
    ));
    out.push_str(&format!(
        "local db: {} ({} sessions, {} messages, {} tool_calls, {} notes)\n",
        report.db_path,
        report.local_totals.sessions,
        report.local_totals.messages,
        report.local_totals.tool_calls,
        report.local_totals.notes
    ));
    if let Some(filter) = &report.repo_filter {
        out.push_str(&format!("filter: {filter}\n"));
    }

    if report.remotes.is_empty() {
        out.push_str("\nno remotes configured\n");
        return out;
    }

    out.push_str(&format!(
        "overall inbound: {:.1}% synced ({}/{} segments, {} behind)\n",
        report.overall_sync_pct,
        report.overall_pulled_segments,
        report.overall_total_segments,
        report.overall_behind_segments
    ));

    for remote in &report.remotes {
        out.push('\n');
        let reach = if remote.remote_reachable {
            "online"
        } else {
            "unreachable"
        };
        out.push_str(&format!(
            "remote: {} ({}, {})\n",
            remote.remote, remote.kind, reach
        ));
        if let Some(err) = &remote.error {
            out.push_str(&format!("  error: {err}\n"));
        }

        // Outbound push summary
        out.push_str(&format!(
            "  outbound: {:.1}% pushed ({} pending)\n",
            remote.outbound_sync_pct, remote.outbound_pending
        ));
        for row in &remote.outbound {
            out.push_str(&format!(
                "    {:<12} {:>6.1}%  ({}/{} rows, {} pending, cursor={}, max={})\n",
                row.table,
                row.sync_pct,
                row.pushed,
                row.total,
                row.pending,
                row.cursor_rowid,
                row.max_rowid
            ));
        }

        // Inbound pull summary & per-project table
        if remote.remote_reachable {
            out.push_str(&format!(
                "  inbound:  {:.1}% synced ({}/{} segments, {} behind)\n",
                remote.inbound_sync_pct,
                remote.inbound_pulled_segments,
                remote.inbound_total_segments,
                remote.inbound_behind_segments
            ));
            if remote.projects.is_empty() {
                out.push_str("    (no matching remote segments)\n");
            } else {
                let project_width = remote
                    .projects
                    .iter()
                    .map(|p| p.project.len())
                    .max()
                    .unwrap_or(7)
                    .max(7);
                out.push_str(&format!(
                    "    {:<width$}  {:>6}  {:>6}  {:>7}  {:>6}\n",
                    "PROJECT",
                    "PULLED",
                    "TOTAL",
                    "SYNC %",
                    "BEHIND",
                    width = project_width
                ));
                for p in &remote.projects {
                    out.push_str(&format!(
                        "    {:<width$}  {:>6}  {:>6}  {:>6.1}%  {:>6}\n",
                        p.project,
                        p.pulled,
                        p.total,
                        p.sync_pct,
                        p.behind,
                        width = project_width
                    ));
                }
            }
        } else {
            out.push_str("  inbound:  unavailable (remote unreachable)\n");
        }
    }

    out.trim_end().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cursor(prefix: &str, last_segment_key: &str) -> PullCursor {
        PullCursor {
            remote_name: "mesh".to_string(),
            prefix: prefix.to_string(),
            last_segment_key: last_segment_key.to_string(),
            updated_at: 0,
        }
    }

    #[test]
    fn empty_remote_keys_returns_empty_and_100_pct() {
        let projects = compute_project_pull_status(&[], &[], None);
        assert!(projects.is_empty());
        assert_eq!(calc_pct_usize(0, 0), 100.0);
        assert_eq!(calc_pct_i64(0, 0), 100.0);
    }

    #[test]
    fn full_partial_and_zero_percent_per_project() {
        let keys = vec![
            // rules: 2/2 synced (100%)
            "rules/alice/m1/0000000001.ndjson.zst".to_string(),
            "rules/alice/m1/0000000002.ndjson.zst".to_string(),
            // zapify-mono: 1/3 synced (33.3%)
            "segments/github.com/org/zapify-mono/alice/m1/0000000001.ndjson.zst".to_string(),
            "segments/github.com/org/zapify-mono/alice/m1/0000000002.ndjson.zst".to_string(),
            "segments/github.com/org/zapify-mono/alice/m1/0000000003.ndjson.zst".to_string(),
            // _global: 0/2 synced (0%)
            "segments/_global/bob/m2/0000000001.ndjson.zst".to_string(),
            "segments/_global/bob/m2/0000000002.ndjson.zst".to_string(),
        ];
        let cursors = vec![
            cursor(
                "rules@rules/alice/m1",
                "rules/alice/m1/0000000002.ndjson.zst",
            ),
            cursor(
                "segments@segments/github.com/org/zapify-mono/alice/m1",
                "segments/github.com/org/zapify-mono/alice/m1/0000000001.ndjson.zst",
            ),
        ];

        let projects = compute_project_pull_status(&keys, &cursors, None);
        assert_eq!(projects.len(), 3);

        assert_eq!(
            projects[0],
            ProjectPullStatus {
                project: "_global".to_string(),
                pulled: 0,
                total: 2,
                behind: 2,
                sync_pct: 0.0,
            }
        );
        assert_eq!(
            projects[1],
            ProjectPullStatus {
                project: "github.com/org/zapify-mono".to_string(),
                pulled: 1,
                total: 3,
                behind: 2,
                sync_pct: 33.3,
            }
        );
        assert_eq!(
            projects[2],
            ProjectPullStatus {
                project: "rules".to_string(),
                pulled: 2,
                total: 2,
                behind: 0,
                sync_pct: 100.0,
            }
        );
    }

    #[test]
    fn repo_filter_matches_case_insensitive_substring() {
        let keys = vec![
            "rules/alice/m1/0000000001.ndjson.zst".to_string(),
            "segments/github.com/org/zapify-mono/alice/m1/0000000001.ndjson.zst".to_string(),
            "segments/github.com/org/other-repo/alice/m1/0000000001.ndjson.zst".to_string(),
        ];
        let cursors = vec![cursor(
            "segments:repo:zapify-mono@segments/github.com/org/zapify-mono/alice/m1",
            "segments/github.com/org/zapify-mono/alice/m1/0000000001.ndjson.zst",
        )];

        let projects = compute_project_pull_status(&keys, &cursors, Some("ZAPIFY"));
        assert_eq!(projects.len(), 1);
        assert_eq!(projects[0].project, "github.com/org/zapify-mono");
        assert_eq!(projects[0].pulled, 1);
        assert_eq!(projects[0].total, 1);
        assert_eq!(projects[0].behind, 0);
        assert_eq!(projects[0].sync_pct, 100.0);
    }

    #[test]
    fn share_keys_use_share_cursor_namespace() {
        let keys = vec![
            "segments/github.com/org/app/alice/m1/0000000001.ndjson.zst".to_string(),
            "segments/github.com/org/app/alice/m1/share-abc.ndjson.zst".to_string(),
        ];
        let cursors = vec![cursor(
            "segments@segments/github.com/org/app/alice/m1",
            "segments/github.com/org/app/alice/m1/0000000001.ndjson.zst",
        )];
        let projects = compute_project_pull_status(&keys, &cursors, None);
        assert_eq!(projects.len(), 1);
        assert_eq!(projects[0].pulled, 1);
        assert_eq!(projects[0].total, 2);
        assert_eq!(projects[0].behind, 1);
        assert_eq!(projects[0].sync_pct, 50.0);
    }
}
