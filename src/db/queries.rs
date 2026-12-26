//! Query helpers for the tape memory database.
//!
//! Everything here is synchronous. The write helpers are idempotent
//! (`INSERT OR IGNORE`) so adapters can re-ingest the same file without
//! duplicating rows or FTS entries.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::path::Path;

use anyhow::{anyhow, Result};
use rusqlite::types::ValueRef;
use rusqlite::{params, OptionalExtension, Row};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use super::{
    Db, DiagnoseEntry, DiagnoseFilter, EdgeRow, FileHistoryEntry, FileHistoryFilter, GetResult,
    IngestCursor, ListSessionsFilter, MessageRow, NoteRow, PullCursor, PushCursor, SearchFilter,
    SearchHit, SessionBundle, SessionRow, ToolCallRow,
};

/// `SearchHit::kind` for message hits.
pub const KIND_MESSAGE: &str = "message";
/// `SearchHit::kind` for tool call hits.
pub const KIND_TOOL_CALL: &str = "tool_call";
/// `SearchHit::kind` for session hits (only produced by `get_by_id`).
pub const KIND_SESSION: &str = "session";
/// `SearchHit::kind` / `GetResult::kind` for note hits.
pub const KIND_NOTE: &str = "note";

/// Namespace for all deterministic tape UUIDs. Never change this: ids across
/// machines and re-ingests depend on it.
const TAPE_NAMESPACE: Uuid = Uuid::from_u128(0x9b1deb4d_3b7d_5d8f_9f3a_6c2e1f4a7b9d);

const SESSION_COLS: &str = "id, parent_session_id, root_session_id, parent_tool_call_id, \
     agent_name, harness, native_id, repo_slug, project_path, git_branch, author_id, \
     machine_id, started_at, json(meta)";

const SESSION_PREVIEW_SUBQUERY: &str = "(SELECT substr(content, 1, 140) FROM messages \
     WHERE session_id = sessions.id AND role = 'user' \
     ORDER BY timestamp ASC, rowid ASC LIMIT 1) AS first_user_preview";

const MESSAGE_COLS: &str = "id, session_id, parent_id, role, content, author_id, machine_id, \
     timestamp, json(meta)";

const TOOL_CALL_COLS: &str = "id, session_id, message_id, name, json(args), output, is_error, \
     author_id, machine_id, timestamp";

const NOTE_COLS: &str = "id, content, scope, repo_slug, source_msg_id, supersedes_id, \
     is_tombstone, author_id, machine_id, created_at, expires_at";

const EDGE_COLS: &str = "id, src_id, rel, dst_id, scope, author_id, machine_id, created_at";

/// Repository matching used by list/search/push filters.
///
/// `?N` is the filter parameter. A full slug matches exactly; a trailing
/// segment (`repo`) matches `github.com/org/repo`.
macro_rules! repo_match {
    ($n:literal, $col:literal) => {
        concat!(
            "(?",
            $n,
            " IS NULL OR ",
            $col,
            " = ?",
            $n,
            " OR ",
            $col,
            " LIKE '%/' || ?",
            $n,
            ")"
        )
    };
}

impl Db {
    // -----------------------------------------------------------------------
    // Writes (idempotent)
    // -----------------------------------------------------------------------

    /// Insert a session. Returns `false` when the id already existed.
    pub fn insert_session(&self, s: &SessionRow) -> Result<bool> {
        let meta = json_param(&s.meta);
        let changed = self.conn.execute(
            "INSERT OR IGNORE INTO sessions (
                 id, parent_session_id, root_session_id, parent_tool_call_id, agent_name,
                 harness, native_id, repo_slug, project_path, git_branch, author_id,
                 machine_id, started_at, meta
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, jsonb(?14))",
            params![
                &s.id,
                s.parent_session_id.as_deref(),
                s.root_session_id.as_deref(),
                s.parent_tool_call_id.as_deref(),
                s.agent_name.as_deref(),
                &s.harness,
                s.native_id.as_deref(),
                s.repo_slug.as_deref(),
                &s.project_path,
                s.git_branch.as_deref(),
                &s.author_id,
                &s.machine_id,
                s.started_at,
                meta.as_deref(),
            ],
        )?;
        Ok(changed > 0)
    }

    /// Insert a message. Returns `false` when the id already existed.
    pub fn insert_message(&self, m: &MessageRow) -> Result<bool> {
        let meta = json_param(&m.meta);
        let changed = self.conn.execute(
            "INSERT OR IGNORE INTO messages (
                 id, session_id, parent_id, role, content, author_id, machine_id,
                 timestamp, meta
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, jsonb(?9))",
            params![
                &m.id,
                &m.session_id,
                m.parent_id.as_deref(),
                &m.role,
                &m.content,
                &m.author_id,
                &m.machine_id,
                m.timestamp,
                meta.as_deref(),
            ],
        )?;
        Ok(changed > 0)
    }

    /// Insert a tool call. Returns `false` when the id already existed.
    ///
    /// Caps `output` to `self.max_tool_output_bytes` (when `> 0`) using
    /// UTF-8-safe head+tail truncation.
    pub fn insert_tool_call(&self, tc: &ToolCallRow) -> Result<bool> {
        let args = tc.args.to_string();
        let output = tc
            .output
            .as_deref()
            .map(|text| truncate_tool_output(text, self.max_tool_output_bytes));
        let changed = self.conn.execute(
            "INSERT OR IGNORE INTO tool_calls (
                 id, session_id, message_id, name, args, output, is_error,
                 author_id, machine_id, timestamp
             ) VALUES (?1, ?2, ?3, ?4, jsonb(?5), ?6, ?7, ?8, ?9, ?10)",
            params![
                &tc.id,
                &tc.session_id,
                &tc.message_id,
                &tc.name,
                args,
                output.as_deref(),
                i64::from(tc.is_error),
                &tc.author_id,
                &tc.machine_id,
                tc.timestamp,
            ],
        )?;
        Ok(changed > 0)
    }

    /// Attach (or replace) the result payload of a tool call.
    ///
    /// Tool results normally arrive in a later JSONL record, so adapters call
    /// this after `insert_tool_call`. The `tool_calls_au` trigger keeps
    /// `tool_outputs_fts` in sync (old terms removed, new terms indexed).
    /// Caps `output` to `self.max_tool_output_bytes` (when `> 0`) using
    /// UTF-8-safe head+tail truncation.
    /// Returns `false` if no row with `id` exists.
    pub fn update_tool_call_result(&self, id: &str, output: &str, is_error: bool) -> Result<bool> {
        let capped = truncate_tool_output(output, self.max_tool_output_bytes);
        let changed = self.conn.execute(
            "UPDATE tool_calls SET output = ?2, is_error = ?3 WHERE id = ?1",
            params![id, capped.as_ref(), i64::from(is_error)],
        )?;
        Ok(changed > 0)
    }

    /// Prune and/or retroactively cap `tool_calls.output`.
    ///
    /// Because `tool_calls` has `tool_calls_au` triggers, every `UPDATE`
    /// automatically keeps `tool_outputs_fts` in sync.
    pub fn prune_tool_outputs(&self, opts: &PruneOptions) -> Result<PruneReport> {
        let mut report = PruneReport {
            dry_run: opts.dry_run,
            ..Default::default()
        };

        let tx = if opts.dry_run {
            None
        } else {
            Some(self.conn.unchecked_transaction()?)
        };

        let mut pruned_ids = std::collections::HashSet::new();

        if opts.tool_outputs {
            let keep = opts.keep_small_bytes as i64;
            let mut stmt = self.conn.prepare(
                "SELECT id, output FROM tool_calls
                 WHERE timestamp < ?1
                   AND output IS NOT NULL
                   AND length(CAST(output AS BLOB)) > ?2",
            )?;
            let candidates: Vec<(String, String)> = stmt
                .query_map(params![opts.cutoff_ms, keep], |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            drop(stmt);

            let mut update_stmt = if opts.dry_run {
                None
            } else {
                Some(
                    self.conn
                        .prepare("UPDATE tool_calls SET output = ?2 WHERE id = ?1")?,
                )
            };

            for (id, output) in candidates {
                let marker = format!("[pruned: {} bytes]", output.len());
                let saved = output.len().saturating_sub(marker.len());
                report.pruned_rows += 1;
                report.bytes_reclaimed += saved;
                pruned_ids.insert(id.clone());
                if let Some(ref mut stmt) = update_stmt {
                    stmt.execute(params![id, marker])?;
                }
            }
        }

        if let Some(max_bytes) = opts.max_output_bytes.filter(|&n| n > 0) {
            let mut stmt = self.conn.prepare(
                "SELECT id, output FROM tool_calls
                 WHERE output IS NOT NULL
                   AND length(CAST(output AS BLOB)) > ?1",
            )?;
            let candidates: Vec<(String, String)> = stmt
                .query_map(params![max_bytes as i64], |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            drop(stmt);

            let mut update_stmt = if opts.dry_run {
                None
            } else {
                Some(
                    self.conn
                        .prepare("UPDATE tool_calls SET output = ?2 WHERE id = ?1")?,
                )
            };

            for (id, output) in candidates {
                if pruned_ids.contains(&id) {
                    continue;
                }
                let capped = truncate_tool_output(&output, max_bytes);
                if capped.len() < output.len() {
                    let saved = output.len() - capped.len();
                    report.capped_rows += 1;
                    report.bytes_reclaimed += saved;
                    if let Some(ref mut stmt) = update_stmt {
                        stmt.execute(params![id, capped.as_ref()])?;
                    }
                }
            }
        }

        if let Some(tx) = tx {
            tx.commit()?;
        }

        Ok(report)
    }

    /// Reclaim freed pages and truncate the WAL file to shrink the DB on disk.
    pub fn vacuum_and_checkpoint(&self) -> Result<()> {
        self.conn.execute_batch("VACUUM;")?;
        let _row: (i64, i64, i64) =
            self.conn
                .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                })?;
        Ok(())
    }

    /// Insert a note. Returns `false` when the id already existed.
    pub fn insert_note(&self, n: &NoteRow) -> Result<bool> {
        let changed = self.conn.execute(
            "INSERT OR IGNORE INTO notes (
                 id, content, scope, repo_slug, source_msg_id, supersedes_id,
                 is_tombstone, author_id, machine_id, created_at, expires_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                &n.id,
                &n.content,
                &n.scope,
                n.repo_slug.as_deref(),
                n.source_msg_id.as_deref(),
                n.supersedes_id.as_deref(),
                i64::from(n.is_tombstone),
                &n.author_id,
                &n.machine_id,
                n.created_at,
                n.expires_at,
            ],
        )?;
        Ok(changed > 0)
    }

    /// Insert an edge. Returns `false` when `(src_id, rel, dst_id)` existed.
    pub fn insert_edge(&self, e: &EdgeRow) -> Result<bool> {
        let changed = self.conn.execute(
            "INSERT OR IGNORE INTO edges (
                 id, src_id, rel, dst_id, scope, author_id, machine_id, created_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                &e.id,
                &e.src_id,
                &e.rel,
                &e.dst_id,
                &e.scope,
                &e.author_id,
                &e.machine_id,
                e.created_at,
            ],
        )?;
        Ok(changed > 0)
    }

    // -----------------------------------------------------------------------
    // Reads
    // -----------------------------------------------------------------------

    /// List sessions.
    ///
    /// Default: root sessions only (`parent_session_id IS NULL`), newest first.
    /// `all`: every session. `tree_session_id`: one session tree, oldest first.
    pub fn list_sessions(&self, filter: &ListSessionsFilter) -> Result<Vec<SessionRow>> {
        let limit = filter.limit.map(|l| l as i64).unwrap_or(-1);
        let repo = filter.repo.as_deref();
        let harness = filter.harness.as_deref();

        if let Some(tree_id) = filter.tree_session_id.as_deref() {
            // Accept an id prefix here too, then resolve the tree root so
            // `--tree <child>` still shows the whole tree.
            let resolved = self
                .resolve_id("sessions", tree_id)?
                .unwrap_or_else(|| tree_id.to_string());
            let root: String = self
                .conn
                .query_row(
                    "SELECT COALESCE(root_session_id, id) FROM sessions WHERE id = ?1",
                    [resolved],
                    |row| row.get(0),
                )
                .optional()?
                .unwrap_or_else(|| tree_id.to_string());
            let sql = format!(
                "SELECT {SESSION_COLS}, {SESSION_PREVIEW_SUBQUERY} FROM sessions
                 WHERE (id = ?1 OR root_session_id = ?1)
                   AND {repo_filter}
                   AND (?3 IS NULL OR harness = ?3)
                 ORDER BY started_at ASC, id ASC
                 LIMIT ?4",
                repo_filter = repo_match!(2, "repo_slug"),
            );
            let mut stmt = self.conn.prepare(&sql)?;
            let rows = stmt.query_map(params![root, repo, harness, limit], |row| {
                SessionRow::from_row_with_preview(row)
            })?;
            return Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?);
        }

        let parent_clause = if filter.all {
            "1 = 1"
        } else {
            "parent_session_id IS NULL"
        };
        let sql = format!(
            "SELECT {SESSION_COLS}, {SESSION_PREVIEW_SUBQUERY} FROM sessions
             WHERE {parent_clause}
               AND {repo_filter}
               AND (?2 IS NULL OR harness = ?2)
             ORDER BY started_at DESC, id DESC
             LIMIT ?3",
            repo_filter = repo_match!(1, "repo_slug"),
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(params![repo, harness, limit], |row| {
            SessionRow::from_row_with_preview(row)
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// Full-text search over messages, tool outputs (optional) and active notes.
    ///
    /// The query is sanitised: punctuation is stripped and each term becomes a
    /// quoted FTS5 token (the final term is a prefix query). Uppercase `AND`,
    /// `OR` and `NOT` are preserved as operators; if SQLite FTS5 still rejects
    /// the query as a syntax error, it automatically falls back to a quoted
    /// token query without boolean operators. Results are ranked with `bm25()`
    /// and truncated to `limit` (default 20).
    pub fn search(&self, filter: &SearchFilter) -> Result<Vec<SearchHit>> {
        let Some(query) = sanitize_fts_query(&filter.query) else {
            return Ok(Vec::new());
        };
        match self.run_search_query(&query, filter) {
            Ok(hits) => Ok(hits),
            Err(err) if is_fts_syntax_error(&err) => {
                let Some(fallback) = sanitize_fts_query_plain(&filter.query) else {
                    return Ok(Vec::new());
                };
                if fallback == query {
                    return Err(err);
                }
                self.run_search_query(&fallback, filter)
            }
            Err(err) => Err(err),
        }
    }

    fn run_search_query(&self, query: &str, filter: &SearchFilter) -> Result<Vec<SearchHit>> {
        let limit = filter.limit.unwrap_or(20) as i64;
        if limit == 0 {
            return Ok(Vec::new());
        }
        let dedupe = filter.dedupe_trees;
        let fetch_limit = if dedupe {
            limit.saturating_mul(8).max(200)
        } else {
            limit
        };
        let root_clause = if filter.roots_only {
            "AND s.parent_session_id IS NULL"
        } else {
            ""
        };
        let repo = filter.repo.as_deref();
        let author = filter.author.as_deref();

        // (bm25 score, is_root_session, hit)
        let mut scored: Vec<(f64, bool, SearchHit)> = Vec::new();

        let message_sql = format!(
            "SELECT m.id, m.session_id, COALESCE(s.root_session_id, s.id),
                    s.repo_slug, m.author_id,
                    m.role, m.timestamp,
                    snippet(messages_fts, 0, '[', ']', '...', 12) AS snip,
                    bm25(messages_fts) AS score,
                    CASE WHEN s.parent_session_id IS NULL THEN 1 ELSE 0 END AS is_root
             FROM messages_fts
             JOIN messages m ON m.rowid = messages_fts.rowid
             LEFT JOIN sessions s ON s.id = m.session_id
             WHERE messages_fts MATCH ?1
               AND {repo_filter}
               AND (?3 IS NULL OR m.author_id = ?3)
               {root_clause}
             ORDER BY score
             LIMIT ?4",
            repo_filter = repo_match!(2, "s.repo_slug"),
        );
        {
            let mut stmt = self.conn.prepare(&message_sql)?;
            let rows = stmt.query_map(params![query, repo, author, fetch_limit], |row| {
                Ok((
                    row.get::<_, f64>(8)?,
                    row.get::<_, i64>(9)? != 0,
                    SearchHit {
                        kind: KIND_MESSAGE.to_string(),
                        id: row.get(0)?,
                        session_id: row.get(1)?,
                        root_session_id: row.get(2)?,
                        repo_slug: row.get(3)?,
                        author_id: row.get(4)?,
                        role_or_name: row.get(5)?,
                        timestamp: row.get(6)?,
                        snippet: row.get::<_, Option<String>>(7)?.unwrap_or_default(),
                    },
                ))
            })?;
            for row in rows {
                scored.push(row?);
            }
        }

        if filter.include_tools {
            let tool_sql = format!(
                "SELECT tc.id, tc.session_id, COALESCE(s.root_session_id, s.id),
                        s.repo_slug, tc.author_id,
                        tc.name, tc.timestamp,
                        snippet(tool_outputs_fts, 1, '[', ']', '...', 12) AS snip,
                        bm25(tool_outputs_fts) AS score,
                        CASE WHEN s.parent_session_id IS NULL THEN 1 ELSE 0 END AS is_root
                 FROM tool_outputs_fts
                 JOIN tool_calls tc ON tc.rowid = tool_outputs_fts.rowid
                 LEFT JOIN sessions s ON s.id = tc.session_id
                 WHERE tool_outputs_fts MATCH ?1
                   AND {repo_filter}
                   AND (?3 IS NULL OR tc.author_id = ?3)
                   {root_clause}
                 ORDER BY score
                 LIMIT ?4",
                repo_filter = repo_match!(2, "s.repo_slug"),
            );
            let mut stmt = self.conn.prepare(&tool_sql)?;
            let rows = stmt.query_map(params![query, repo, author, fetch_limit], |row| {
                let name: String = row.get(5)?;
                let snippet: Option<String> = row.get(7)?;
                let snippet = match snippet {
                    Some(s) if !s.trim().is_empty() => s,
                    _ => name.clone(),
                };
                Ok((
                    row.get::<_, f64>(8)?,
                    row.get::<_, i64>(9)? != 0,
                    SearchHit {
                        kind: KIND_TOOL_CALL.to_string(),
                        id: row.get(0)?,
                        session_id: row.get(1)?,
                        root_session_id: row.get(2)?,
                        repo_slug: row.get(3)?,
                        author_id: row.get(4)?,
                        role_or_name: name,
                        timestamp: row.get(6)?,
                        snippet,
                    },
                ))
            })?;
            for row in rows {
                scored.push(row?);
            }
        }

        // Notes with no repo are global and stay visible under a repo filter.
        let note_sql = "SELECT n.id, n.repo_slug, n.author_id, n.scope, n.created_at,
                    snippet(notes_fts, 0, '[', ']', '...', 12) AS snip,
                    bm25(notes_fts) AS score
             FROM notes_fts
             JOIN notes n ON n.rowid = notes_fts.rowid
             WHERE notes_fts MATCH ?1
               AND n.is_tombstone = 0
               AND NOT EXISTS (SELECT 1 FROM notes x WHERE x.supersedes_id = n.id)
               AND (?2 IS NULL OR n.repo_slug IS NULL OR n.repo_slug = ?2)
               AND (?3 IS NULL OR n.author_id = ?3)
             ORDER BY score
             LIMIT ?4";
        {
            let mut stmt = self.conn.prepare(note_sql)?;
            let rows = stmt.query_map(params![query, repo, author, limit], |row| {
                Ok((
                    row.get::<_, f64>(6)?,
                    true,
                    SearchHit {
                        kind: KIND_NOTE.to_string(),
                        id: row.get(0)?,
                        session_id: None,
                        root_session_id: None,
                        repo_slug: row.get(1)?,
                        author_id: row.get(2)?,
                        role_or_name: row.get(3)?,
                        timestamp: row.get(4)?,
                        snippet: row.get::<_, Option<String>>(5)?.unwrap_or_default(),
                    },
                ))
            })?;
            for row in rows {
                scored.push(row?);
            }
        }

        let mut results: Vec<(f64, SearchHit)> = if dedupe {
            dedupe_search_hits(scored)
        } else {
            scored
                .into_iter()
                .map(|(score, _, hit)| (score, hit))
                .collect()
        };
        results.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(Ordering::Equal));
        results.truncate(limit as usize);
        Ok(results.into_iter().map(|(_, hit)| hit).collect())
    }

    /// Look up a single item by exact id or unique id prefix.
    ///
    /// Searches messages, tool calls, sessions and notes, in that order.
    /// An ambiguous prefix is an error rather than a silent pick.
    pub fn get_by_id(&self, id: &str, around: usize) -> Result<Option<GetResult>> {
        let id = id.trim();
        if id.is_empty() {
            return Ok(None);
        }

        if let Some(full_id) = self.resolve_id("messages", id)? {
            let Some(message) = self.get_message(&full_id)? else {
                return Ok(None);
            };
            let window = self.message_window(&message.session_id, &full_id, around)?;
            let window_ids: Vec<String> = window.iter().map(|m| m.id.clone()).collect();
            let tool_calls = self.tool_calls_for_messages(&window_ids)?;
            let mut result = GetResult::new(KIND_MESSAGE, message.id.clone());
            result.message = Some(message);
            result.around = window;
            result.tool_calls = tool_calls;
            return Ok(Some(result));
        }

        if let Some(full_id) = self.resolve_id("tool_calls", id)? {
            let Some(tool_call) = self.get_tool_call(&full_id)? else {
                return Ok(None);
            };
            let mut result = GetResult::new(KIND_TOOL_CALL, tool_call.id.clone());
            let mut window = Vec::new();
            if let Some(message) = self.get_message(&tool_call.message_id)? {
                window = self.message_window(&message.session_id, &message.id, around)?;
                result.message = Some(message);
            }
            let window_ids: Vec<String> = window.iter().map(|m| m.id.clone()).collect();
            let mut tool_calls = self.tool_calls_for_messages(&window_ids)?;
            if !tool_calls.iter().any(|tc| tc.id == tool_call.id) {
                tool_calls.push(tool_call.clone());
            }
            result.tool_call = Some(tool_call);
            result.around = window;
            result.tool_calls = tool_calls;
            return Ok(Some(result));
        }

        if let Some(full_id) = self.resolve_id("sessions", id)? {
            let Some((session, messages, tool_calls, _edges)) =
                self.get_session_with_data(&full_id)?
            else {
                return Ok(None);
            };
            let mut result = GetResult::new(KIND_SESSION, session.id.clone());
            result.session = Some(session);
            result.around = messages;
            result.tool_calls = tool_calls;
            return Ok(Some(result));
        }

        if let Some(full_id) = self.resolve_id("notes", id)? {
            let Some(note) = self.get_note(&full_id)? else {
                return Ok(None);
            };
            let mut result = GetResult::new(KIND_NOTE, note.id.clone());
            result.note = Some(note);
            return Ok(Some(result));
        }

        Ok(None)
    }

    pub fn get_note(&self, id: &str) -> Result<Option<NoteRow>> {
        let sql = format!("SELECT {NOTE_COLS} FROM notes WHERE id = ?1");
        let note = self
            .conn
            .query_row(&sql, [id], NoteRow::from_row)
            .optional()?;
        Ok(note)
    }

    pub fn get_session(&self, id: &str) -> Result<Option<SessionRow>> {
        let sql = format!("SELECT {SESSION_COLS} FROM sessions WHERE id = ?1");
        let session = self
            .conn
            .query_row(&sql, [id], SessionRow::from_row)
            .optional()?;
        Ok(session)
    }

    /// Find the session an adapter already ingested for a harness-native id.
    /// Used to link subagent / forked sessions to their parent.
    pub fn find_session_by_native_id(
        &self,
        harness: &str,
        native_id: &str,
    ) -> Result<Option<SessionRow>> {
        let sql = format!(
            "SELECT {SESSION_COLS} FROM sessions
             WHERE harness = ?1 AND native_id = ?2
             ORDER BY started_at ASC LIMIT 1"
        );
        let session = self
            .conn
            .query_row(&sql, params![harness, native_id], |row| {
                SessionRow::from_row(row)
            })
            .optional()?;
        Ok(session)
    }

    pub fn get_message(&self, id: &str) -> Result<Option<MessageRow>> {
        let sql = format!("SELECT {MESSAGE_COLS} FROM messages WHERE id = ?1");
        let message = self
            .conn
            .query_row(&sql, [id], MessageRow::from_row)
            .optional()?;
        Ok(message)
    }

    pub fn get_tool_call(&self, id: &str) -> Result<Option<ToolCallRow>> {
        let sql = format!("SELECT {TOOL_CALL_COLS} FROM tool_calls WHERE id = ?1");
        let tool_call = self
            .conn
            .query_row(&sql, [id], ToolCallRow::from_row)
            .optional()?;
        Ok(tool_call)
    }

    pub fn get_edges_for_src(&self, src_id: &str) -> Result<Vec<EdgeRow>> {
        let sql = format!(
            "SELECT {EDGE_COLS} FROM edges WHERE src_id = ?1 ORDER BY created_at ASC, id ASC"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map([src_id], EdgeRow::from_row)?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// Active (non-tombstoned, non-superseded, non-expired) notes.
    ///
    /// With `repo_slug`, returns notes scoped to that repo plus global notes
    /// (`repo_slug IS NULL`). With `None`, returns all active notes across
    /// every repo (used by `tape notes`).
    pub fn list_active_notes(&self, repo_slug: Option<&str>) -> Result<Vec<NoteRow>> {
        self.list_active_notes_at(repo_slug, false, chrono::Utc::now().timestamp_millis())
    }

    /// Active (non-tombstoned, non-superseded) notes evaluated at `now_ms`.
    ///
    /// When `include_expired` is `false`, rows with `expires_at <= now_ms` are omitted.
    pub fn list_active_notes_at(
        &self,
        repo_slug: Option<&str>,
        include_expired: bool,
        now_ms: i64,
    ) -> Result<Vec<NoteRow>> {
        let sql = format!(
            "SELECT {NOTE_COLS} FROM active_notes
             WHERE (?1 IS NULL OR repo_slug IS NULL OR repo_slug = ?1)
               AND (?2 = 1 OR expires_at IS NULL OR expires_at > ?3)
             ORDER BY created_at DESC, id DESC"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(
            params![repo_slug, i64::from(include_expired), now_ms],
            NoteRow::from_row,
        )?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// Active (non-tombstoned, non-superseded, non-expired) notes visible in a context.
    ///
    /// With `Some(slug)`, returns global notes (`repo_slug IS NULL`) plus notes
    /// scoped to `slug`. With `None`, returns ONLY global notes — in SQLite
    /// `repo_slug = NULL` is falsy, so notes belonging to other repos never leak.
    pub fn list_active_notes_for_context(&self, repo_slug: Option<&str>) -> Result<Vec<NoteRow>> {
        self.list_active_notes_for_context_at(repo_slug, chrono::Utc::now().timestamp_millis())
    }

    /// Active notes visible in a context evaluated at `now_ms`.
    pub fn list_active_notes_for_context_at(
        &self,
        repo_slug: Option<&str>,
        now_ms: i64,
    ) -> Result<Vec<NoteRow>> {
        let sql = format!(
            "SELECT {NOTE_COLS} FROM active_notes
             WHERE (repo_slug IS NULL OR repo_slug = ?1)
               AND (expires_at IS NULL OR expires_at > ?2)
             ORDER BY created_at DESC, id DESC"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(params![repo_slug, now_ms], NoteRow::from_row)?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// Messages of a session, oldest first.
    pub fn messages_for_session(&self, session_id: &str) -> Result<Vec<MessageRow>> {
        let sql = format!(
            "SELECT {MESSAGE_COLS} FROM messages
             WHERE session_id = ?1 ORDER BY timestamp ASC, rowid ASC"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map([session_id], MessageRow::from_row)?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// Tool calls of a session, oldest first.
    pub fn tool_calls_for_session(&self, session_id: &str) -> Result<Vec<ToolCallRow>> {
        let sql = format!(
            "SELECT {TOOL_CALL_COLS} FROM tool_calls
             WHERE session_id = ?1 ORDER BY timestamp ASC, rowid ASC"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map([session_id], ToolCallRow::from_row)?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// Session plus every message, tool call and edge that touches it.
    pub fn get_session_with_data(&self, session_id: &str) -> Result<Option<SessionBundle>> {
        let Some(session) = self.get_session(session_id)? else {
            return Ok(None);
        };
        let messages = self.messages_for_session(session_id)?;
        let tool_calls = self.tool_calls_for_session(session_id)?;
        let edge_sql = format!(
            "SELECT {EDGE_COLS} FROM edges
             WHERE src_id = ?1 OR dst_id = ?1
                OR src_id IN (SELECT id FROM messages WHERE session_id = ?1)
                OR dst_id IN (SELECT id FROM messages WHERE session_id = ?1)
             ORDER BY created_at ASC, id ASC"
        );
        let mut stmt = self.conn.prepare(&edge_sql)?;
        let rows = stmt.query_map([session_id], EdgeRow::from_row)?;
        let edges = rows.collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(Some((session, messages, tool_calls, edges)))
    }

    /// Find recent sessions that touched a file via `touched_file` edges.
    ///
    /// Matches exact `dst_id` or suffix `%/<file>` first, then falls back to
    /// substring matching if no exact/suffix match is found. Results are
    /// deduplicated by `session_id`, most recent first.
    pub fn file_history(&self, filter: &FileHistoryFilter) -> Result<Vec<FileHistoryEntry>> {
        let needle = normalize_edge_path(&filter.file);
        if needle.is_empty() {
            return Ok(Vec::new());
        }
        let limit = filter.limit.unwrap_or(10);
        if limit == 0 {
            return Ok(Vec::new());
        }
        let repo = filter.repo.as_deref();
        let entries = self.query_file_history_rows(&needle, repo, limit, false)?;
        if !entries.is_empty() {
            return Ok(entries);
        }
        self.query_file_history_rows(&needle, repo, limit, true)
    }

    /// Find up to `limit` recent sessions that touched any of `files` via
    /// `touched_file` edges (exact or suffix `%/<file>` match).
    pub fn recent_sessions_for_files(
        &self,
        files: &[String],
        repo: Option<&str>,
        limit: usize,
    ) -> Result<Vec<FileHistoryEntry>> {
        if files.is_empty() || limit == 0 {
            return Ok(Vec::new());
        }
        let mut normalized: Vec<String> = Vec::new();
        for f in files {
            let n = normalize_edge_path(f);
            if !n.is_empty() && !normalized.contains(&n) {
                normalized.push(n);
            }
        }
        if normalized.is_empty() {
            return Ok(Vec::new());
        }

        let mut by_session: std::collections::HashMap<String, FileHistoryEntry> =
            std::collections::HashMap::new();

        for file in &normalized {
            let suffix = format!("%/{}", escape_like(file));
            let sql = format!(
                "SELECT s.id, s.started_at, s.harness, s.repo_slug, s.git_branch, e.dst_id
                 FROM edges e
                 JOIN sessions s ON s.id = e.src_id
                 WHERE e.rel = 'touched_file'
                   AND (e.dst_id = ?1 OR e.dst_id LIKE ?2 ESCAPE '\\')
                   AND {repo_filter}
                 ORDER BY s.started_at DESC, s.id DESC, e.dst_id ASC",
                repo_filter = repo_match!(3, "s.repo_slug"),
            );
            let mut stmt = self.conn.prepare(&sql)?;
            let rows = stmt.query_map(params![file, suffix, repo], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Option<String>>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, String>(5)?,
                ))
            })?;
            for row in rows {
                let (session_id, started_at, harness, repo_slug, git_branch, dst_id) = row?;
                let entry =
                    by_session
                        .entry(session_id.clone())
                        .or_insert_with(|| FileHistoryEntry {
                            session_id,
                            started_at,
                            harness,
                            repo_slug,
                            git_branch,
                            matched_files: Vec::new(),
                            first_user_message: None,
                        });
                if !entry.matched_files.contains(&dst_id) {
                    entry.matched_files.push(dst_id);
                }
            }
        }

        let mut entries: Vec<FileHistoryEntry> = by_session.into_values().collect();
        entries.sort_by(|a, b| {
            b.started_at
                .cmp(&a.started_at)
                .then_with(|| b.session_id.cmp(&a.session_id))
        });
        entries.truncate(limit);
        for entry in &mut entries {
            entry.matched_files.sort();
            entry.first_user_message = self.first_user_message(&entry.session_id)?;
        }
        Ok(entries)
    }

    fn query_file_history_rows(
        &self,
        needle: &str,
        repo: Option<&str>,
        limit: usize,
        substring: bool,
    ) -> Result<Vec<FileHistoryEntry>> {
        let escaped = escape_like(needle);
        let pattern = if substring {
            format!("%{escaped}%")
        } else {
            format!("%/{escaped}")
        };
        let match_clause = if substring {
            "e.dst_id LIKE ?2 ESCAPE '\\'"
        } else {
            "(e.dst_id = ?1 OR e.dst_id LIKE ?2 ESCAPE '\\')"
        };
        let sql = format!(
            "SELECT s.id, s.started_at, s.harness, s.repo_slug, s.git_branch, e.dst_id
             FROM edges e
             JOIN sessions s ON s.id = e.src_id
             WHERE e.rel = 'touched_file'
               AND {match_clause}
               AND {repo_filter}
             ORDER BY s.started_at DESC, s.id DESC, e.dst_id ASC",
            repo_filter = repo_match!(3, "s.repo_slug"),
        );

        let mut entries: Vec<FileHistoryEntry> = Vec::new();
        let mut index_by_session: std::collections::HashMap<String, usize> =
            std::collections::HashMap::new();

        {
            let mut stmt = self.conn.prepare(&sql)?;
            let rows = stmt.query_map(params![needle, pattern, repo], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Option<String>>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, String>(5)?,
                ))
            })?;
            for row in rows {
                let (session_id, started_at, harness, repo_slug, git_branch, dst_id) = row?;
                if let Some(&idx) = index_by_session.get(&session_id) {
                    let entry = &mut entries[idx];
                    if !entry.matched_files.contains(&dst_id) {
                        entry.matched_files.push(dst_id);
                    }
                    continue;
                }
                if entries.len() >= limit {
                    continue;
                }
                let idx = entries.len();
                index_by_session.insert(session_id.clone(), idx);
                entries.push(FileHistoryEntry {
                    session_id,
                    started_at,
                    harness,
                    repo_slug,
                    git_branch,
                    matched_files: vec![dst_id],
                    first_user_message: None,
                });
            }
        }

        for entry in &mut entries {
            entry.first_user_message = self.first_user_message(&entry.session_id)?;
        }
        Ok(entries)
    }

    fn first_user_message(&self, session_id: &str) -> Result<Option<String>> {
        let msg: Option<String> = self
            .conn
            .query_row(
                "SELECT content FROM messages
                 WHERE session_id = ?1 AND role = 'user'
                 ORDER BY timestamp ASC, rowid ASC
                 LIMIT 1",
                [session_id],
                |row| row.get(0),
            )
            .optional()?;
        Ok(msg)
    }

    /// Search for past sessions that hit a similar error or failed command.
    ///
    /// Combines `edges` where `rel = 'failed_cmd'` matching `query` with
    /// `tool_calls` where `is_error = 1` (via `tool_outputs_fts` with automatic
    /// syntax-error fallback, plus `LIKE` on `output` and `args`). Deduplicates
    /// by `session_id`, most recent first, and attaches the next assistant
    /// message in that session as `resolution_snippet`.
    pub fn diagnose(&self, filter: &DiagnoseFilter) -> Result<Vec<DiagnoseEntry>> {
        let trimmed = filter.query.trim();
        if trimmed.is_empty() {
            return Ok(Vec::new());
        }
        let limit = filter.limit.unwrap_or(8);
        if limit == 0 {
            return Ok(Vec::new());
        }
        let repo = filter.repo.as_deref();
        let like_pattern = format!("%{}%", escape_like(trimmed));

        struct Candidate {
            session_id: String,
            timestamp: i64,
            harness: String,
            repo_slug: Option<String>,
            tool_name: Option<String>,
            failure_snippet: String,
            message_id: Option<String>,
            priority: u8,
        }

        let mut candidates: Vec<Candidate> = Vec::new();

        // 1. failed_cmd edges
        let edge_sql = format!(
            "SELECT s.id, e.created_at, s.harness, s.repo_slug, e.dst_id
             FROM edges e
             JOIN sessions s ON s.id = e.src_id
             WHERE e.rel = 'failed_cmd'
               AND e.dst_id LIKE ?1 ESCAPE '\\'
               AND {repo_filter}
             ORDER BY e.created_at DESC, s.id DESC",
            repo_filter = repo_match!(2, "s.repo_slug"),
        );
        {
            let mut stmt = self.conn.prepare(&edge_sql)?;
            let rows = stmt.query_map(params![like_pattern, repo], |row| {
                Ok(Candidate {
                    session_id: row.get(0)?,
                    timestamp: row.get(1)?,
                    harness: row.get(2)?,
                    repo_slug: row.get(3)?,
                    tool_name: Some("failed_cmd".to_string()),
                    failure_snippet: row.get(4)?,
                    message_id: None,
                    priority: 1,
                })
            })?;
            for row in rows {
                candidates.push(row?);
            }
        }

        // 2. tool_calls with is_error = 1 via tool_outputs_fts (with auto-fallback)
        if let Some(fts_query) = sanitize_fts_query(trimmed) {
            let fts_hits = match self.diagnose_tool_calls_fts(&fts_query, repo, limit * 4) {
                Ok(hits) => hits,
                Err(err) if is_fts_syntax_error(&err) => match sanitize_fts_query_plain(trimmed) {
                    Some(fallback) if fallback != fts_query => {
                        self.diagnose_tool_calls_fts(&fallback, repo, limit * 4)?
                    }
                    _ => Vec::new(),
                },
                Err(err) => return Err(err),
            };
            for (
                session_id,
                timestamp,
                harness,
                repo_slug,
                tool_name,
                failure_snippet,
                message_id,
            ) in fts_hits
            {
                candidates.push(Candidate {
                    session_id,
                    timestamp,
                    harness,
                    repo_slug,
                    tool_name: Some(tool_name),
                    failure_snippet,
                    message_id: Some(message_id),
                    priority: 2,
                });
            }
        }

        // 3. tool_calls with is_error = 1 via LIKE on output or args
        let tc_like_sql = format!(
            "SELECT tc.session_id, tc.timestamp, s.harness, s.repo_slug, tc.name,
                    COALESCE(NULLIF(tc.output, ''), json(tc.args), tc.name),
                    tc.message_id
             FROM tool_calls tc
             JOIN sessions s ON s.id = tc.session_id
             WHERE tc.is_error = 1
               AND (tc.output LIKE ?1 ESCAPE '\\' OR json(tc.args) LIKE ?1 ESCAPE '\\')
               AND {repo_filter}
             ORDER BY tc.timestamp DESC, tc.session_id DESC
             LIMIT ?3",
            repo_filter = repo_match!(2, "s.repo_slug"),
        );
        {
            let mut stmt = self.conn.prepare(&tc_like_sql)?;
            let rows = stmt.query_map(params![like_pattern, repo, (limit * 4) as i64], |row| {
                Ok(Candidate {
                    session_id: row.get(0)?,
                    timestamp: row.get(1)?,
                    harness: row.get(2)?,
                    repo_slug: row.get(3)?,
                    tool_name: Some(row.get(4)?),
                    failure_snippet: row.get(5)?,
                    message_id: Some(row.get(6)?),
                    priority: 2,
                })
            })?;
            for row in rows {
                candidates.push(row?);
            }
        }

        candidates.sort_by(|a, b| {
            b.timestamp
                .cmp(&a.timestamp)
                .then_with(|| b.priority.cmp(&a.priority))
                .then_with(|| b.session_id.cmp(&a.session_id))
        });

        let mut seen = std::collections::HashSet::new();
        let mut entries: Vec<DiagnoseEntry> = Vec::new();
        for c in candidates {
            if !seen.insert(c.session_id.clone()) {
                continue;
            }
            let resolution_snippet =
                self.next_assistant_message(&c.session_id, c.timestamp, c.message_id.as_deref())?;
            entries.push(DiagnoseEntry {
                session_id: c.session_id,
                timestamp: c.timestamp,
                harness: c.harness,
                repo_slug: c.repo_slug,
                tool_name: c.tool_name,
                failure_snippet: c.failure_snippet,
                resolution_snippet,
            });
            if entries.len() >= limit {
                break;
            }
        }

        Ok(entries)
    }

    #[allow(clippy::type_complexity)]
    fn diagnose_tool_calls_fts(
        &self,
        fts_query: &str,
        repo: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, i64, String, Option<String>, String, String, String)>> {
        let sql = format!(
            "SELECT tc.session_id, tc.timestamp, s.harness, s.repo_slug, tc.name,
                    COALESCE(
                        NULLIF(snippet(tool_outputs_fts, 1, '[', ']', '...', 20), ''),
                        NULLIF(tc.output, ''),
                        json(tc.args),
                        tc.name
                    ),
                    tc.message_id
             FROM tool_outputs_fts
             JOIN tool_calls tc ON tc.rowid = tool_outputs_fts.rowid
             JOIN sessions s ON s.id = tc.session_id
             WHERE tool_outputs_fts MATCH ?1
               AND tc.is_error = 1
               AND {repo_filter}
             ORDER BY tc.timestamp DESC, tc.session_id DESC
             LIMIT ?3",
            repo_filter = repo_match!(2, "s.repo_slug"),
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(params![fts_query, repo, limit as i64], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
                row.get(6)?,
            ))
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    fn next_assistant_message(
        &self,
        session_id: &str,
        failure_timestamp: i64,
        message_id: Option<&str>,
    ) -> Result<Option<String>> {
        if let Some(msg_id) = message_id {
            let anchor: Option<(i64, i64)> = self
                .conn
                .query_row(
                    "SELECT timestamp, rowid FROM messages WHERE id = ?1",
                    [msg_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            if let Some((ts, rowid)) = anchor {
                let next: Option<String> = self
                    .conn
                    .query_row(
                        "SELECT content FROM messages
                         WHERE session_id = ?1 AND role = 'assistant'
                           AND (timestamp > ?2 OR (timestamp = ?2 AND rowid > ?3))
                         ORDER BY timestamp ASC, rowid ASC
                         LIMIT 1",
                        params![session_id, ts, rowid],
                        |row| row.get(0),
                    )
                    .optional()?;
                if next.is_some() {
                    return Ok(next);
                }
            }
        }
        let next: Option<String> = self
            .conn
            .query_row(
                "SELECT content FROM messages
                 WHERE session_id = ?1 AND role = 'assistant' AND timestamp >= ?2
                 ORDER BY timestamp ASC, rowid ASC
                 LIMIT 1",
                params![session_id, failure_timestamp],
                |row| row.get(0),
            )
            .optional()?;
        Ok(next)
    }

    /// Execute a single read-only SQL statement against an existing database.
    ///
    /// Opens the file with `SQLITE_OPEN_READ_ONLY`, refuses statements SQLite
    /// reports as writable, and returns column names plus JSON-encoded values.
    pub fn run_readonly_sql(path: &Path, sql: &str) -> Result<(Vec<String>, Vec<Vec<Value>>)> {
        let db = Db::open_read_only(path)?;
        let mut stmt = db.conn.prepare(sql)?;
        if !stmt.readonly() {
            return Err(anyhow!(
                "refusing to execute a write statement; tape sql is read-only"
            ));
        }
        let columns: Vec<String> = stmt
            .column_names()
            .into_iter()
            .map(|name| name.to_string())
            .collect();
        let width = columns.len();
        let mut rows = stmt.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            let mut values = Vec::with_capacity(width);
            for idx in 0..width {
                values.push(value_ref_to_json(row.get_ref(idx)?));
            }
            out.push(values);
        }
        Ok((columns, out))
    }

    // -----------------------------------------------------------------------
    // Cursors
    // -----------------------------------------------------------------------

    pub fn get_ingest_cursor(&self, file_path: &str) -> Result<Option<IngestCursor>> {
        let cursor = self
            .conn
            .query_row(
                "SELECT file_path, harness, byte_offset, file_size, mtime_ns
                 FROM ingest_cursors WHERE file_path = ?1",
                [file_path],
                |row| {
                    Ok(IngestCursor {
                        file_path: row.get(0)?,
                        harness: row.get(1)?,
                        byte_offset: row.get(2)?,
                        file_size: row.get(3)?,
                        mtime_ns: row.get(4)?,
                    })
                },
            )
            .optional()?;
        Ok(cursor)
    }

    pub fn upsert_ingest_cursor(&self, cursor: &IngestCursor) -> Result<()> {
        self.conn.execute(
            "INSERT INTO ingest_cursors (file_path, harness, byte_offset, file_size, mtime_ns)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(file_path) DO UPDATE SET
                 harness = excluded.harness,
                 byte_offset = excluded.byte_offset,
                 file_size = excluded.file_size,
                 mtime_ns = excluded.mtime_ns",
            params![
                &cursor.file_path,
                &cursor.harness,
                cursor.byte_offset,
                cursor.file_size,
                cursor.mtime_ns,
            ],
        )?;
        Ok(())
    }

    pub fn get_push_cursor(
        &self,
        remote_name: &str,
        table_name: &str,
    ) -> Result<Option<PushCursor>> {
        let cursor = self
            .conn
            .query_row(
                "SELECT remote_name, table_name, last_rowid, last_seq, updated_at
                 FROM push_cursors WHERE remote_name = ?1 AND table_name = ?2",
                params![remote_name, table_name],
                |row| {
                    Ok(PushCursor {
                        remote_name: row.get(0)?,
                        table_name: row.get(1)?,
                        last_rowid: row.get(2)?,
                        last_seq: row.get(3)?,
                        updated_at: row.get(4)?,
                    })
                },
            )
            .optional()?;
        Ok(cursor)
    }

    pub fn upsert_push_cursor(&self, cursor: &PushCursor) -> Result<()> {
        self.conn.execute(
            "INSERT INTO push_cursors (remote_name, table_name, last_rowid, last_seq, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(remote_name, table_name) DO UPDATE SET
                 last_rowid = excluded.last_rowid,
                 last_seq = excluded.last_seq,
                 updated_at = excluded.updated_at",
            params![
                &cursor.remote_name,
                &cursor.table_name,
                cursor.last_rowid,
                cursor.last_seq,
                cursor.updated_at,
            ],
        )?;
        Ok(())
    }

    pub fn get_pull_cursor(&self, remote_name: &str, prefix: &str) -> Result<Option<PullCursor>> {
        let cursor = self
            .conn
            .query_row(
                "SELECT remote_name, prefix, last_segment_key, updated_at
                 FROM pull_cursors WHERE remote_name = ?1 AND prefix = ?2",
                params![remote_name, prefix],
                |row| {
                    Ok(PullCursor {
                        remote_name: row.get(0)?,
                        prefix: row.get(1)?,
                        last_segment_key: row.get(2)?,
                        updated_at: row.get(3)?,
                    })
                },
            )
            .optional()?;
        Ok(cursor)
    }

    pub fn upsert_pull_cursor(&self, cursor: &PullCursor) -> Result<()> {
        self.conn.execute(
            "INSERT INTO pull_cursors (remote_name, prefix, last_segment_key, updated_at)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(remote_name, prefix) DO UPDATE SET
                 last_segment_key = excluded.last_segment_key,
                 updated_at = excluded.updated_at",
            params![
                &cursor.remote_name,
                &cursor.prefix,
                &cursor.last_segment_key,
                cursor.updated_at,
            ],
        )?;
        Ok(())
    }

    pub fn list_pull_cursors(&self, remote_name: &str) -> Result<Vec<PullCursor>> {
        let mut stmt = self.conn.prepare(
            "SELECT remote_name, prefix, last_segment_key, updated_at
             FROM pull_cursors WHERE remote_name = ?1
             ORDER BY prefix ASC",
        )?;
        let rows = stmt.query_map([remote_name], |row| {
            Ok(PullCursor {
                remote_name: row.get(0)?,
                prefix: row.get(1)?,
                last_segment_key: row.get(2)?,
                updated_at: row.get(3)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// Count local rows authored on `machine_id` for push-status reporting.
    ///
    /// Returns `(total, max_rowid, pending)` where `pending` counts rows with
    /// `rowid > after_rowid`.
    pub fn count_local_push_status(
        &self,
        table: &str,
        after_rowid: i64,
        machine_id: &str,
        scope: Option<&str>,
    ) -> Result<(i64, i64, i64)> {
        let (total, max_rowid, pending) = match (table, scope) {
            ("sessions", _) => self.conn.query_row(
                "SELECT COUNT(*),
                        COALESCE(MAX(rowid), 0),
                        COALESCE(SUM(CASE WHEN rowid > ?2 THEN 1 ELSE 0 END), 0)
                 FROM sessions WHERE machine_id = ?1",
                params![machine_id, after_rowid],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?,
            ("messages", _) => self.conn.query_row(
                "SELECT COUNT(*),
                        COALESCE(MAX(rowid), 0),
                        COALESCE(SUM(CASE WHEN rowid > ?2 THEN 1 ELSE 0 END), 0)
                 FROM messages WHERE machine_id = ?1",
                params![machine_id, after_rowid],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?,
            ("tool_calls", _) => self.conn.query_row(
                "SELECT COUNT(*),
                        COALESCE(MAX(rowid), 0),
                        COALESCE(SUM(CASE WHEN rowid > ?2 THEN 1 ELSE 0 END), 0)
                 FROM tool_calls WHERE machine_id = ?1",
                params![machine_id, after_rowid],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?,
            ("notes", Some(scope)) => self.conn.query_row(
                "SELECT COUNT(*),
                        COALESCE(MAX(rowid), 0),
                        COALESCE(SUM(CASE WHEN rowid > ?3 THEN 1 ELSE 0 END), 0)
                 FROM notes WHERE machine_id = ?1 AND scope = ?2",
                params![machine_id, scope, after_rowid],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?,
            ("notes", None) => self.conn.query_row(
                "SELECT COUNT(*),
                        COALESCE(MAX(rowid), 0),
                        COALESCE(SUM(CASE WHEN rowid > ?2 THEN 1 ELSE 0 END), 0)
                 FROM notes WHERE machine_id = ?1",
                params![machine_id, after_rowid],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )?,
            _ => return Err(anyhow!("unsupported table for push status: {table}")),
        };
        Ok((total, max_rowid, pending))
    }

    /// Count all rows in `table` (across all machines).
    pub fn count_table_rows(&self, table: &str) -> Result<i64> {
        let sql = match table {
            "sessions" => "SELECT COUNT(*) FROM sessions",
            "messages" => "SELECT COUNT(*) FROM messages",
            "tool_calls" => "SELECT COUNT(*) FROM tool_calls",
            "notes" => "SELECT COUNT(*) FROM notes",
            _ => return Err(anyhow!("unsupported table for count: {table}")),
        };
        let count: i64 = self.conn.query_row(sql, [], |row| row.get(0))?;
        Ok(count)
    }

    // -----------------------------------------------------------------------
    // Sync diffs
    // -----------------------------------------------------------------------

    /// Sessions written by `machine_id` with `rowid > after_rowid`, oldest first.
    ///
    /// No pagination limit is applied: a single call returns every matching
    /// row. Push loops should still page by the returned `rowid` so a crash
    /// mid-push only replays the last batch.
    pub fn fetch_new_sessions(
        &self,
        after_rowid: i64,
        machine_id: &str,
        repo_filter: Option<&str>,
    ) -> Result<Vec<(i64, SessionRow)>> {
        let sql = format!(
            "SELECT rowid, {SESSION_COLS} FROM sessions
             WHERE rowid > ?1 AND machine_id = ?2
               AND {repo_filter}
             ORDER BY rowid ASC",
            repo_filter = repo_match!(3, "repo_slug"),
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(params![after_rowid, machine_id, repo_filter], |row| {
            Ok((row.get::<_, i64>(0)?, SessionRow::from_row_at(row, 1)?))
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// Messages written by `machine_id` with `rowid > after_rowid`, oldest first.
    /// The optional repo filter is resolved through the message's session.
    pub fn fetch_new_messages(
        &self,
        after_rowid: i64,
        machine_id: &str,
        repo_filter: Option<&str>,
    ) -> Result<Vec<(i64, MessageRow)>> {
        let sql = format!(
            "SELECT m.rowid, m.id, m.session_id, m.parent_id, m.role, m.content,
                    m.author_id, m.machine_id, m.timestamp, json(m.meta)
             FROM messages m
             LEFT JOIN sessions s ON s.id = m.session_id
             WHERE m.rowid > ?1 AND m.machine_id = ?2
               AND {repo_filter}
             ORDER BY m.rowid ASC",
            repo_filter = repo_match!(3, "s.repo_slug"),
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(params![after_rowid, machine_id, repo_filter], |row| {
            Ok((row.get::<_, i64>(0)?, MessageRow::from_row_at(row, 1)?))
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// Tool calls written by `machine_id` with `rowid > after_rowid`.
    pub fn fetch_new_tool_calls(
        &self,
        after_rowid: i64,
        machine_id: &str,
        repo_filter: Option<&str>,
    ) -> Result<Vec<(i64, ToolCallRow)>> {
        let sql = format!(
            "SELECT tc.rowid, tc.id, tc.session_id, tc.message_id, tc.name, json(tc.args),
                    tc.output, tc.is_error, tc.author_id, tc.machine_id, tc.timestamp
             FROM tool_calls tc
             LEFT JOIN sessions s ON s.id = tc.session_id
             WHERE tc.rowid > ?1 AND tc.machine_id = ?2
               AND {repo_filter}
             ORDER BY tc.rowid ASC",
            repo_filter = repo_match!(3, "s.repo_slug"),
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(params![after_rowid, machine_id, repo_filter], |row| {
            Ok((row.get::<_, i64>(0)?, ToolCallRow::from_row_at(row, 1)?))
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// Notes written by `machine_id` with `rowid > after_rowid`.
    pub fn fetch_new_notes(
        &self,
        after_rowid: i64,
        machine_id: &str,
        scope_filter: Option<&str>,
    ) -> Result<Vec<(i64, NoteRow)>> {
        let sql = format!(
            "SELECT rowid, {NOTE_COLS} FROM notes
             WHERE rowid > ?1 AND machine_id = ?2
               AND (?3 IS NULL OR scope = ?3)
             ORDER BY rowid ASC"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(params![after_rowid, machine_id, scope_filter], |row| {
            Ok((row.get::<_, i64>(0)?, NoteRow::from_row_at(row, 1)?))
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    /// Edges written by `machine_id` with `rowid > after_rowid`.
    pub fn fetch_new_edges(
        &self,
        after_rowid: i64,
        machine_id: &str,
        scope_filter: Option<&str>,
    ) -> Result<Vec<(i64, EdgeRow)>> {
        let sql = format!(
            "SELECT rowid, {EDGE_COLS} FROM edges
             WHERE rowid > ?1 AND machine_id = ?2
               AND (?3 IS NULL OR scope = ?3)
             ORDER BY rowid ASC"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(params![after_rowid, machine_id, scope_filter], |row| {
            Ok((row.get::<_, i64>(0)?, EdgeRow::from_row_at(row, 1)?))
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    // -----------------------------------------------------------------------
    // Internal helpers
    // -----------------------------------------------------------------------

    /// Exact id first, then unique prefix. Ambiguous prefixes are an error.
    fn resolve_id(&self, table: &str, id: &str) -> Result<Option<String>> {
        let exact_sql = format!("SELECT id FROM {table} WHERE id = ?1");
        let exact: Option<String> = self
            .conn
            .query_row(&exact_sql, [id], |row| row.get(0))
            .optional()?;
        if exact.is_some() {
            return Ok(exact);
        }

        let prefix_sql =
            format!("SELECT id FROM {table} WHERE id LIKE ?1 ESCAPE '\\' ORDER BY id LIMIT 2");
        let pattern = format!("{}%", escape_like(id));
        let mut stmt = self.conn.prepare(&prefix_sql)?;
        let ids: Vec<String> = stmt
            .query_map([pattern], |row| row.get(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        match ids.len() {
            0 => Ok(None),
            1 => Ok(ids.into_iter().next()),
            _ => Err(anyhow!(
                "ambiguous id prefix '{id}': matches at least two {table}"
            )),
        }
    }

    fn message_window(
        &self,
        session_id: &str,
        message_id: &str,
        around: usize,
    ) -> Result<Vec<MessageRow>> {
        let rowid: Option<i64> = self
            .conn
            .query_row(
                "SELECT rowid FROM messages WHERE id = ?1",
                [message_id],
                |row| row.get(0),
            )
            .optional()?;
        let Some(rowid) = rowid else {
            return Ok(Vec::new());
        };

        let mut window: Vec<MessageRow> = Vec::new();
        if around > 0 {
            let sql = format!(
                "SELECT {MESSAGE_COLS} FROM messages
                 WHERE session_id = ?1 AND rowid < ?2
                 ORDER BY rowid DESC LIMIT ?3"
            );
            let mut stmt = self.conn.prepare(&sql)?;
            let mut before: Vec<MessageRow> = stmt
                .query_map(params![session_id, rowid, around as i64], |row| {
                    MessageRow::from_row(row)
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            before.reverse();
            window.extend(before);
        }

        if let Some(message) = self.get_message(message_id)? {
            window.push(message);
        }

        if around > 0 {
            let sql = format!(
                "SELECT {MESSAGE_COLS} FROM messages
                 WHERE session_id = ?1 AND rowid > ?2
                 ORDER BY rowid ASC LIMIT ?3"
            );
            let mut stmt = self.conn.prepare(&sql)?;
            let after: Vec<MessageRow> = stmt
                .query_map(params![session_id, rowid, around as i64], |row| {
                    MessageRow::from_row(row)
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            window.extend(after);
        }

        Ok(window)
    }

    fn tool_calls_for_messages(&self, message_ids: &[String]) -> Result<Vec<ToolCallRow>> {
        if message_ids.is_empty() {
            return Ok(Vec::new());
        }
        let placeholders = (1..=message_ids.len())
            .map(|idx| format!("?{idx}"))
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!(
            "SELECT {TOOL_CALL_COLS} FROM tool_calls
             WHERE message_id IN ({placeholders})
             ORDER BY timestamp ASC, rowid ASC"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(message_ids.iter()), |row| {
            ToolCallRow::from_row(row)
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }
}

// ---------------------------------------------------------------------------
// Row mapping
// ---------------------------------------------------------------------------

impl SessionRow {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Self::from_row_at(row, 0)
    }

    fn from_row_with_preview(row: &Row<'_>) -> rusqlite::Result<Self> {
        let mut session = Self::from_row_at(row, 0)?;
        let preview: Option<String> = row.get(14)?;
        session.first_user_preview = preview
            .map(|s| s.split_whitespace().collect::<Vec<_>>().join(" "))
            .filter(|s| !s.is_empty());
        Ok(session)
    }

    fn from_row_at(row: &Row<'_>, off: usize) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(off)?,
            parent_session_id: row.get(off + 1)?,
            root_session_id: row.get(off + 2)?,
            parent_tool_call_id: row.get(off + 3)?,
            agent_name: row.get(off + 4)?,
            harness: row.get(off + 5)?,
            native_id: row.get(off + 6)?,
            repo_slug: row.get(off + 7)?,
            project_path: row.get(off + 8)?,
            git_branch: row.get(off + 9)?,
            author_id: row.get(off + 10)?,
            machine_id: row.get(off + 11)?,
            started_at: row.get(off + 12)?,
            meta: json_opt(row, off + 13)?,
            first_user_preview: None,
        })
    }
}

impl MessageRow {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Self::from_row_at(row, 0)
    }

    fn from_row_at(row: &Row<'_>, off: usize) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(off)?,
            session_id: row.get(off + 1)?,
            parent_id: row.get(off + 2)?,
            role: row.get(off + 3)?,
            content: row.get(off + 4)?,
            author_id: row.get(off + 5)?,
            machine_id: row.get(off + 6)?,
            timestamp: row.get(off + 7)?,
            meta: json_opt(row, off + 8)?,
        })
    }
}

impl ToolCallRow {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Self::from_row_at(row, 0)
    }

    fn from_row_at(row: &Row<'_>, off: usize) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(off)?,
            session_id: row.get(off + 1)?,
            message_id: row.get(off + 2)?,
            name: row.get(off + 3)?,
            args: json_required(row, off + 4)?,
            output: row.get(off + 5)?,
            is_error: row.get::<_, i64>(off + 6)? != 0,
            author_id: row.get(off + 7)?,
            machine_id: row.get(off + 8)?,
            timestamp: row.get(off + 9)?,
        })
    }
}

impl NoteRow {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Self::from_row_at(row, 0)
    }

    fn from_row_at(row: &Row<'_>, off: usize) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(off)?,
            content: row.get(off + 1)?,
            scope: row.get(off + 2)?,
            repo_slug: row.get(off + 3)?,
            source_msg_id: row.get(off + 4)?,
            supersedes_id: row.get(off + 5)?,
            is_tombstone: row.get::<_, i64>(off + 6)? != 0,
            author_id: row.get(off + 7)?,
            machine_id: row.get(off + 8)?,
            created_at: row.get(off + 9)?,
            expires_at: row.get(off + 10)?,
        })
    }
}

impl EdgeRow {
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Self::from_row_at(row, 0)
    }

    fn from_row_at(row: &Row<'_>, off: usize) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(off)?,
            src_id: row.get(off + 1)?,
            rel: row.get(off + 2)?,
            dst_id: row.get(off + 3)?,
            scope: row.get(off + 4)?,
            author_id: row.get(off + 5)?,
            machine_id: row.get(off + 6)?,
            created_at: row.get(off + 7)?,
        })
    }
}

// ---------------------------------------------------------------------------
// Free helpers
// ---------------------------------------------------------------------------

/// Fresh time-ordered UUID (UUIDv7).
pub fn new_uuid_v7() -> String {
    Uuid::now_v7().to_string()
}

/// Stable UUID derived from `kind` + `key`.
///
/// Adapters must use this (or [`deterministic_session_id`]) for any id that is
/// re-derived on every ingest pass; otherwise `INSERT OR IGNORE` cannot dedupe
/// re-read files.
pub fn deterministic_id(kind: &str, key: &str) -> String {
    Uuid::new_v5(&TAPE_NAMESPACE, format!("{kind}:{key}").as_bytes()).to_string()
}

/// Stable session id for a harness-native session id.
pub fn deterministic_session_id(harness: &str, native_id: &str) -> String {
    deterministic_id("session", &format!("{harness}:{native_id}"))
}

/// Deduplicate non-note search hits by session tree (`coalesce(root_session_id, session_id)`).
///
/// For each tree, keeps the best-scoring hit (lower BM25 is better). When both
/// a root session hit and a subagent hit match, the root hit is preferred if its
/// score magnitude is within 15% of the subagent's best score. Notes are never
/// deduplicated.
fn dedupe_search_hits(candidates: Vec<(f64, bool, SearchHit)>) -> Vec<(f64, SearchHit)> {
    use std::collections::HashMap;

    const ROOT_PREFERENCE_RATIO: f64 = 0.85;

    type ScoredHit = (f64, SearchHit);
    #[derive(Default)]
    struct TreeBest {
        root: Option<ScoredHit>,
        sub: Option<ScoredHit>,
    }

    let mut out: Vec<ScoredHit> = Vec::new();
    let mut by_tree: HashMap<String, TreeBest> = HashMap::new();

    for (score, is_root, hit) in candidates {
        if hit.kind == KIND_NOTE {
            out.push((score, hit));
            continue;
        }
        let Some(tree_key) = hit
            .root_session_id
            .as_deref()
            .or(hit.session_id.as_deref())
            .map(|s| s.to_string())
        else {
            out.push((score, hit));
            continue;
        };
        let entry = by_tree.entry(tree_key).or_default();
        let slot = if is_root {
            &mut entry.root
        } else {
            &mut entry.sub
        };
        let replace = match slot {
            None => true,
            Some((best_score, _)) => score < *best_score,
        };
        if replace {
            *slot = Some((score, hit));
        }
    }

    for (_tree, best) in by_tree {
        match (best.root, best.sub) {
            (Some((rs, rh)), Some((ss, sh))) => {
                let root_mag = (-rs).max(0.0);
                let sub_mag = (-ss).max(0.0);
                if root_mag >= sub_mag * ROOT_PREFERENCE_RATIO {
                    out.push((rs, rh));
                } else {
                    out.push((ss, sh));
                }
            }
            (Some(root), None) => out.push(root),
            (None, Some(sub)) => out.push(sub),
            (None, None) => {}
        }
    }

    out
}

/// Turn arbitrary user input into a safe FTS5 MATCH expression.
///
/// Returns `None` when nothing searchable remains. Uppercase `AND` / `OR` /
/// `NOT` survive as boolean operators; every other run of alphanumerics becomes
/// a quoted term, and the trailing term gets a `*` prefix match.
pub fn sanitize_fts_query(raw: &str) -> Option<String> {
    let mut tokens: Vec<String> = Vec::new();
    for word in raw.split_whitespace() {
        let upper = word.to_ascii_uppercase();
        if matches!(upper.as_str(), "AND" | "OR" | "NOT") && !tokens.is_empty() {
            tokens.push(upper);
            continue;
        }
        let mut current = String::new();
        for ch in word.chars() {
            if ch.is_alphanumeric() || ch == '_' {
                current.push(ch);
            } else if !current.is_empty() {
                if current.chars().any(|c| c.is_alphanumeric()) {
                    tokens.push(std::mem::take(&mut current));
                } else {
                    current.clear();
                }
            }
        }
        if !current.is_empty() && current.chars().any(|c| c.is_alphanumeric()) {
            tokens.push(current);
        }
    }

    while is_operator(tokens.last().map(String::as_str)) {
        tokens.pop();
    }
    while is_operator(tokens.first().map(String::as_str)) {
        tokens.remove(0);
    }
    if tokens.is_empty() {
        return None;
    }

    let last = tokens.len() - 1;
    let parts: Vec<String> = tokens
        .iter()
        .enumerate()
        .map(|(idx, token)| {
            if is_operator(Some(token.as_str())) {
                token.clone()
            } else if idx == last {
                format!("\"{token}\"*")
            } else {
                format!("\"{token}\"")
            }
        })
        .collect();
    Some(parts.join(" "))
}

fn is_operator(token: Option<&str>) -> bool {
    matches!(token, Some("AND") | Some("OR") | Some("NOT"))
}

/// Turn arbitrary user input into a guaranteed-valid FTS5 MATCH expression by
/// quoting every alphanumeric/underscore token without preserving boolean
/// operators. Used as an automatic fallback when FTS5 rejects a query.
pub fn sanitize_fts_query_plain(raw: &str) -> Option<String> {
    let mut tokens: Vec<String> = Vec::new();
    for word in raw.split_whitespace() {
        let mut current = String::new();
        for ch in word.chars() {
            if ch.is_alphanumeric() || ch == '_' {
                current.push(ch);
            } else if !current.is_empty() {
                if current.chars().any(|c| c.is_alphanumeric()) {
                    tokens.push(std::mem::take(&mut current));
                } else {
                    current.clear();
                }
            }
        }
        if !current.is_empty() && current.chars().any(|c| c.is_alphanumeric()) {
            tokens.push(current);
        }
    }

    if tokens.is_empty() {
        return None;
    }

    let last = tokens.len() - 1;
    let parts: Vec<String> = tokens
        .iter()
        .enumerate()
        .map(|(idx, token)| {
            if idx == last {
                format!("\"{token}\"*")
            } else {
                format!("\"{token}\"")
            }
        })
        .collect();
    Some(parts.join(" "))
}

fn normalize_edge_path(raw: &str) -> String {
    let mut path = raw.trim().replace('\\', "/");
    while let Some(rest) = path.strip_prefix("./") {
        path = rest.to_string();
    }
    path.trim_start_matches('/').to_string()
}

fn is_fts_syntax_error(err: &anyhow::Error) -> bool {
    let msg = err.to_string().to_ascii_lowercase();
    msg.contains("fts5")
        || msg.contains("syntax error")
        || msg.contains("unterminated string")
        || msg.contains("no such column")
}

fn json_param(value: &Option<Value>) -> Option<String> {
    value.as_ref().map(|v| v.to_string())
}

fn json_opt(row: &Row<'_>, idx: usize) -> rusqlite::Result<Option<Value>> {
    let raw: Option<String> = row.get(idx)?;
    match raw {
        None => Ok(None),
        Some(text) => serde_json::from_str(&text).map(Some).map_err(|err| {
            rusqlite::Error::FromSqlConversionFailure(
                idx,
                rusqlite::types::Type::Text,
                Box::new(err),
            )
        }),
    }
}

fn json_required(row: &Row<'_>, idx: usize) -> rusqlite::Result<Value> {
    json_opt(row, idx)?.ok_or_else(|| {
        rusqlite::Error::InvalidColumnType(
            idx,
            "expected JSON value".to_string(),
            rusqlite::types::Type::Null,
        )
    })
}

fn escape_like(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        if matches!(ch, '\\' | '%' | '_') {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

fn value_ref_to_json(value: ValueRef<'_>) -> Value {
    match value {
        ValueRef::Null => Value::Null,
        ValueRef::Integer(i) => Value::from(i),
        ValueRef::Real(f) => serde_json::Number::from_f64(f)
            .map(Value::Number)
            .unwrap_or(Value::Null),
        ValueRef::Text(bytes) => Value::String(String::from_utf8_lossy(bytes).into_owned()),
        ValueRef::Blob(bytes) => match std::str::from_utf8(bytes) {
            Ok(text) => Value::String(text.to_string()),
            Err(_) => Value::String(
                bytes
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>(),
            ),
        },
    }
}

// ---------------------------------------------------------------------------
// Tool output truncation & pruning
// ---------------------------------------------------------------------------

/// Default byte threshold preserved verbatim when `--tool-outputs` prunes old rows.
pub const DEFAULT_PRUNE_KEEP_BYTES: usize = 1024;

/// Options for [`Db::prune_tool_outputs`].
#[derive(Debug, Clone)]
pub struct PruneOptions {
    /// Only rows with `timestamp < cutoff_ms` are eligible for `--tool-outputs`.
    pub cutoff_ms: i64,
    /// Replace old `tool_calls.output` values larger than `keep_small_bytes`
    /// with a short marker.
    pub tool_outputs: bool,
    /// Preserve old outputs up to this many bytes (default: 1 KiB).
    pub keep_small_bytes: usize,
    /// Also retroactively cap any `tool_calls.output` larger than `N` bytes
    /// regardless of age.
    pub max_output_bytes: Option<usize>,
    /// Compute counts and estimated savings without mutating the database.
    pub dry_run: bool,
}

impl Default for PruneOptions {
    fn default() -> Self {
        Self {
            cutoff_ms: 0,
            tool_outputs: false,
            keep_small_bytes: DEFAULT_PRUNE_KEEP_BYTES,
            max_output_bytes: None,
            dry_run: false,
        }
    }
}

/// Summary returned by [`Db::prune_tool_outputs`].
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PruneReport {
    pub dry_run: bool,
    pub pruned_rows: usize,
    pub capped_rows: usize,
    pub bytes_reclaimed: usize,
    pub vacuumed: bool,
}

/// Truncate `output` to at most `max_bytes` UTF-8 bytes, keeping ~3/4 head and
/// ~1/4 tail separated by `\n[... truncated N bytes ...]\n`.
///
/// * `max_bytes == 0` disables truncation (unlimited).
/// * Always respects UTF-8 character boundaries.
/// * Output length is strictly `<= max_bytes`, so calling this again on its
///   own output is strictly idempotent.
pub fn truncate_tool_output(output: &str, max_bytes: usize) -> Cow<'_, str> {
    if max_bytes == 0 || output.len() <= max_bytes {
        return Cow::Borrowed(output);
    }

    // Reserve space for the truncation marker so the final byte length is
    // strictly <= max_bytes (making the function strictly idempotent).
    let mut marker = format!("\n[... truncated {} bytes ...]\n", output.len());
    if marker.len() >= max_bytes {
        let end = floor_char_boundary(output, max_bytes);
        return Cow::Owned(output[..end].to_string());
    }

    let mut head_end = 0;
    let mut tail_start = output.len();
    for _ in 0..3 {
        let available = max_bytes.saturating_sub(marker.len());
        let head_budget = (available * 3) / 4;
        let tail_budget = available - head_budget;
        head_end = floor_char_boundary(output, head_budget);
        tail_start = ceil_char_boundary(output, output.len().saturating_sub(tail_budget));
        if tail_start < head_end {
            tail_start = head_end;
        }
        let omitted = tail_start.saturating_sub(head_end);
        let next_marker = format!("\n[... truncated {omitted} bytes ...]\n");
        if next_marker == marker {
            break;
        }
        marker = next_marker;
    }

    // Final safety check in case marker length changed on the last iteration.
    let available = max_bytes.saturating_sub(marker.len());
    if head_end + (output.len() - tail_start) > available {
        let head_budget = (available * 3) / 4;
        let tail_budget = available - head_budget;
        head_end = floor_char_boundary(output, head_budget);
        tail_start = ceil_char_boundary(output, output.len().saturating_sub(tail_budget));
        if tail_start < head_end {
            tail_start = head_end;
        }
    }

    let mut out = String::with_capacity(head_end + marker.len() + (output.len() - tail_start));
    out.push_str(&output[..head_end]);
    out.push_str(&marker);
    out.push_str(&output[tail_start..]);
    Cow::Owned(out)
}

fn floor_char_boundary(s: &str, mut index: usize) -> usize {
    if index >= s.len() {
        return s.len();
    }
    while index > 0 && !s.is_char_boundary(index) {
        index -= 1;
    }
    index
}

fn ceil_char_boundary(s: &str, mut index: usize) -> usize {
    if index >= s.len() {
        return s.len();
    }
    while index < s.len() && !s.is_char_boundary(index) {
        index += 1;
    }
    index
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn session(id: &str, started_at: i64) -> SessionRow {
        SessionRow {
            id: id.to_string(),
            parent_session_id: None,
            root_session_id: None,
            parent_tool_call_id: None,
            agent_name: Some("test-agent".to_string()),
            harness: "pi".to_string(),
            native_id: Some(format!("native-{id}")),
            repo_slug: Some("github.com/acme/tape".to_string()),
            project_path: "/tmp/project".to_string(),
            git_branch: Some("main".to_string()),
            author_id: "alice".to_string(),
            machine_id: "m1".to_string(),
            started_at,
            meta: None,
            first_user_preview: None,
        }
    }

    fn message(id: &str, session_id: &str, role: &str, content: &str) -> MessageRow {
        MessageRow {
            id: id.to_string(),
            session_id: session_id.to_string(),
            parent_id: None,
            role: role.to_string(),
            content: content.to_string(),
            author_id: "alice".to_string(),
            machine_id: "m1".to_string(),
            timestamp: 1_700_000_000_000,
            meta: None,
        }
    }

    fn tool_call(id: &str, session_id: &str, message_id: &str, name: &str) -> ToolCallRow {
        ToolCallRow {
            id: id.to_string(),
            session_id: session_id.to_string(),
            message_id: message_id.to_string(),
            name: name.to_string(),
            args: json!({"cmd": "ls"}),
            output: None,
            is_error: false,
            author_id: "alice".to_string(),
            machine_id: "m1".to_string(),
            timestamp: 1_700_000_000_000,
        }
    }

    fn note(id: &str, content: &str) -> NoteRow {
        NoteRow {
            id: id.to_string(),
            content: content.to_string(),
            scope: "personal".to_string(),
            repo_slug: None,
            source_msg_id: None,
            supersedes_id: None,
            is_tombstone: false,
            author_id: "alice".to_string(),
            machine_id: "m1".to_string(),
            created_at: 1_700_000_000_000,
            expires_at: None,
        }
    }

    #[test]
    fn wal_mode_enabled_for_file_databases() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("memory.db");
        let db = Db::open(&path).unwrap();
        let mode: String = db
            .conn()
            .query_row("PRAGMA journal_mode", [], |row| row.get(0))
            .unwrap();
        assert_eq!(mode, "wal");
        assert!(path.exists());
    }

    #[test]
    fn open_creates_parent_directories() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nested/deeper/memory.db");
        let db = Db::open(&path).unwrap();
        drop(db);
        assert!(path.exists());
    }

    #[test]
    fn session_jsonb_roundtrip() {
        let db = Db::open_in_memory().unwrap();
        let mut s = session("s1", 100);
        s.meta = Some(json!({"model": "gpt", "steps": [1, 2, 3], "ok": true}));
        assert!(db.insert_session(&s).unwrap());

        let storage: String = db
            .conn()
            .query_row(
                "SELECT typeof(meta) FROM sessions WHERE id = 's1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(storage, "blob");

        let got = db.get_session("s1").unwrap().unwrap();
        assert_eq!(got.meta, s.meta);

        let listed = db.list_sessions(&ListSessionsFilter::default()).unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].meta, s.meta);
        assert_eq!(listed[0].harness, "pi");
    }

    #[test]
    fn null_meta_roundtrips_as_none() {
        let db = Db::open_in_memory().unwrap();
        let s = session("s1", 100);
        db.insert_session(&s).unwrap();
        let got = db.get_session("s1").unwrap().unwrap();
        assert!(got.meta.is_none());
    }

    #[test]
    fn duplicate_inserts_are_ignored_and_not_double_indexed() {
        let db = Db::open_in_memory().unwrap();
        db.insert_session(&session("s1", 100)).unwrap();
        let m = message("m1", "s1", "user", "deploy the worker to production");
        assert!(db.insert_message(&m).unwrap());
        assert!(!db.insert_message(&m).unwrap());

        let hits = db
            .search(&SearchFilter {
                query: "deploy".to_string(),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].kind, KIND_MESSAGE);
        assert_eq!(hits[0].session_id.as_deref(), Some("s1"));
        // A root session is its own root.
        assert_eq!(hits[0].root_session_id.as_deref(), Some("s1"));
    }

    #[test]
    fn tool_output_update_refreshes_fts() {
        let db = Db::open_in_memory().unwrap();
        db.insert_session(&session("s1", 100)).unwrap();
        db.insert_message(&message("m1", "s1", "assistant", "running tests"))
            .unwrap();
        let tc = tool_call("t1", "s1", "m1", "bash");
        assert!(db.insert_tool_call(&tc).unwrap());

        let find = |q: &str| {
            db.search(&SearchFilter {
                query: q.to_string(),
                include_tools: true,
                ..Default::default()
            })
            .unwrap()
        };

        assert!(find("panic").is_empty());
        assert!(db
            .update_tool_call_result("t1", "thread panicked at src/main.rs", true)
            .unwrap());
        let hits = find("panic");
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].kind, KIND_TOOL_CALL);
        assert_eq!(hits[0].role_or_name, "bash");
        assert!(!db.update_tool_call_result("missing", "x", false).unwrap());

        // A second update must remove the old terms, not stack them.
        assert!(db
            .update_tool_call_result("t1", "all tests passed", false)
            .unwrap());
        assert!(find("panic").is_empty());
        let hits = find("passed");
        assert_eq!(hits.len(), 1);
        let stored = db.get_tool_call("t1").unwrap().unwrap();
        assert_eq!(stored.output.as_deref(), Some("all tests passed"));
        assert!(!stored.is_error);
    }

    #[test]
    fn tool_calls_are_not_searchable_unless_requested() {
        let db = Db::open_in_memory().unwrap();
        db.insert_session(&session("s1", 100)).unwrap();
        db.insert_message(&message("m1", "s1", "assistant", "running"))
            .unwrap();
        db.insert_tool_call(&tool_call("t1", "s1", "m1", "bash"))
            .unwrap();
        db.update_tool_call_result("t1", "segfault in the parser", true)
            .unwrap();

        let without = db
            .search(&SearchFilter {
                query: "segfault".to_string(),
                include_tools: false,
                ..Default::default()
            })
            .unwrap();
        assert!(without.is_empty());

        let with = db
            .search(&SearchFilter {
                query: "segfault".to_string(),
                include_tools: true,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(with.len(), 1);
    }

    #[test]
    fn active_notes_hide_tombstones_and_superseded_rows() {
        let db = Db::open_in_memory().unwrap();

        let original = note("n-a", "use pool size 4");
        db.insert_note(&original).unwrap();
        let mut replacement = note("n-b", "use pool size 16");
        replacement.supersedes_id = Some("n-a".to_string());
        db.insert_note(&replacement).unwrap();

        let active = db.list_active_notes(None).unwrap();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].id, "n-b");

        let mut tombstone = note("n-c", "deleted");
        tombstone.supersedes_id = Some("n-b".to_string());
        tombstone.is_tombstone = true;
        db.insert_note(&tombstone).unwrap();
        assert!(db.list_active_notes(None).unwrap().is_empty());

        let mut repo_note = note("n-d", "worker uses hono");
        repo_note.repo_slug = Some("github.com/acme/tape".to_string());
        db.insert_note(&repo_note).unwrap();
        let global = note("n-e", "prefer rg over grep");
        db.insert_note(&global).unwrap();

        let all_active = db.list_active_notes(None).unwrap();
        assert_eq!(all_active.len(), 2);

        let repo_active = db.list_active_notes(Some("github.com/acme/tape")).unwrap();
        assert_eq!(repo_active.len(), 2);
        let other = db.list_active_notes(Some("github.com/other/repo")).unwrap();
        assert_eq!(other.len(), 1);
        assert_eq!(other[0].id, "n-e");

        // Context query with None must only return global notes (no repo leaks).
        let ctx_none = db.list_active_notes_for_context(None).unwrap();
        assert_eq!(ctx_none.len(), 1);
        assert_eq!(ctx_none[0].id, "n-e");

        // Context query with a repo returns global + that repo only.
        let mut other_repo_note = note("n-f", "other repo only");
        other_repo_note.repo_slug = Some("github.com/other/repo".to_string());
        db.insert_note(&other_repo_note).unwrap();
        let ctx_acme = db
            .list_active_notes_for_context(Some("github.com/acme/tape"))
            .unwrap();
        let ids: Vec<&str> = ctx_acme.iter().map(|n| n.id.as_str()).collect();
        assert_eq!(ids.len(), 2);
        assert!(ids.contains(&"n-d"));
        assert!(ids.contains(&"n-e"));
        assert!(!ids.contains(&"n-f"));

        // `tape notes` (list_active_notes(None)) still returns all 3 active notes.
        assert_eq!(db.list_active_notes(None).unwrap().len(), 3);
    }

    #[test]
    fn note_search_skips_superseded_notes() {
        let db = Db::open_in_memory().unwrap();
        db.insert_note(&note("n-a", "deployment runs on fly"))
            .unwrap();
        let mut replacement = note("n-b", "deployment moved to cloudflare");
        replacement.supersedes_id = Some("n-a".to_string());
        db.insert_note(&replacement).unwrap();

        let hits = db
            .search(&SearchFilter {
                query: "deployment".to_string(),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].kind, KIND_NOTE);
        assert_eq!(hits[0].id, "n-b");
    }

    #[test]
    fn search_survives_punctuation_and_empty_queries() {
        let db = Db::open_in_memory().unwrap();
        db.insert_session(&session("s1", 100)).unwrap();
        db.insert_message(&message("m1", "s1", "user", "hello world, again!"))
            .unwrap();

        for query in [
            "hello!!!",
            "(world)",
            "hello,wolrd",
            "\"unterminated",
            "hello OR world",
            "!!!",
            "   ",
        ] {
            let hits = db
                .search(&SearchFilter {
                    query: query.to_string(),
                    ..Default::default()
                })
                .unwrap();
            assert!(
                hits.len() <= 1,
                "query {query:?} returned {} hits",
                hits.len()
            );
        }

        let hits = db
            .search(&SearchFilter {
                query: "world".to_string(),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(hits.len(), 1);
    }

    #[test]
    fn search_falls_back_on_fts5_syntax_errors_and_preserves_valid_or() {
        let db = Db::open_in_memory().unwrap();
        db.insert_session(&session("s1", 100)).unwrap();
        db.insert_message(&message(
            "m1",
            "s1",
            "user",
            "ENOENT: /foo/bar-baz (exit 1) alpha beta",
        ))
        .unwrap();
        db.insert_message(&message("m2", "s1", "assistant", "gamma delta"))
            .unwrap();

        // Raw punctuation / error strings never fail.
        let hits = db
            .search(&SearchFilter {
                query: "ENOENT: /foo/bar-baz (exit 1)".to_string(),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].id, "m1");

        // Malformed operator sequences trigger fallback instead of FTS5 error.
        for bad_query in [
            "alpha OR OR beta",
            "alpha OR NOT beta",
            "alpha AND AND beta",
            "alpha NOT AND beta",
            "\"unbalanced (quote: /a-b",
        ] {
            let res = db.search(&SearchFilter {
                query: bad_query.to_string(),
                ..Default::default()
            });
            assert!(
                res.is_ok(),
                "expected fallback for {bad_query:?}, got {:?}",
                res.err()
            );
        }

        // Valid boolean OR still matches both messages (dedupe disabled here so
        // both hits in the same session stay visible).
        let or_hits = db
            .search(&SearchFilter {
                query: "alpha OR gamma".to_string(),
                dedupe_trees: false,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(or_hits.len(), 2);
    }

    #[test]
    fn list_sessions_filters_roots_children_and_trees() {
        let db = Db::open_in_memory().unwrap();
        db.insert_session(&session("root", 100)).unwrap();
        let mut child = session("child", 200);
        child.parent_session_id = Some("root".to_string());
        child.root_session_id = Some("root".to_string());
        db.insert_session(&child).unwrap();
        let mut grandchild = session("grandchild", 300);
        grandchild.parent_session_id = Some("child".to_string());
        grandchild.root_session_id = Some("root".to_string());
        db.insert_session(&grandchild).unwrap();
        let separate = session("separate", 400);
        db.insert_session(&separate).unwrap();

        let roots = db.list_sessions(&ListSessionsFilter::default()).unwrap();
        let ids: Vec<&str> = roots.iter().map(|s| s.id.as_str()).collect();
        assert_eq!(ids, vec!["separate", "root"]);

        let all = db
            .list_sessions(&ListSessionsFilter {
                all: true,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(all.len(), 4);

        let tree = db
            .list_sessions(&ListSessionsFilter {
                tree_session_id: Some("child".to_string()),
                ..Default::default()
            })
            .unwrap();
        let ids: Vec<&str> = tree.iter().map(|s| s.id.as_str()).collect();
        assert_eq!(ids, vec!["root", "child", "grandchild"]);

        let limited = db
            .list_sessions(&ListSessionsFilter {
                limit: Some(1),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(limited.len(), 1);
    }

    #[test]
    fn list_sessions_repo_and_harness_filters() {
        let db = Db::open_in_memory().unwrap();
        db.insert_session(&session("s1", 100)).unwrap();
        let mut other = session("s2", 200);
        other.repo_slug = Some("github.com/acme/other".to_string());
        other.harness = "claude-code".to_string();
        db.insert_session(&other).unwrap();

        let by_tail = db
            .list_sessions(&ListSessionsFilter {
                repo: Some("other".to_string()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(by_tail.len(), 1);
        assert_eq!(by_tail[0].id, "s2");

        let by_harness = db
            .list_sessions(&ListSessionsFilter {
                harness: Some("pi".to_string()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(by_harness.len(), 1);
        assert_eq!(by_harness[0].id, "s1");
    }

    #[test]
    fn get_by_id_resolves_exact_and_prefix_ids() {
        let db = Db::open_in_memory().unwrap();
        db.insert_session(&session("s1", 100)).unwrap();
        let m = message(
            "01234567-89ab-7def-8000-000000000000",
            "s1",
            "user",
            "hello there",
        );
        db.insert_message(&m).unwrap();
        db.insert_message(&message(
            "ffffffff-89ab-7def-8000-000000000000",
            "s1",
            "assistant",
            "hi",
        ))
        .unwrap();

        let exact = db.get_by_id(&m.id, 0).unwrap().unwrap();
        assert_eq!(exact.kind, KIND_MESSAGE);
        assert_eq!(exact.message.as_ref().unwrap().id, m.id);

        let prefixed = db.get_by_id("01234567", 0).unwrap().unwrap();
        assert_eq!(prefixed.id, m.id);

        let with_context = db.get_by_id("01234567", 5).unwrap().unwrap();
        assert_eq!(with_context.around.len(), 2);
        assert!(with_context.around.iter().any(|row| row.id == m.id));

        let session_hit = db.get_by_id("s1", 0).unwrap().unwrap();
        assert_eq!(session_hit.kind, KIND_SESSION);
        assert_eq!(session_hit.around.len(), 2);

        assert!(db.get_by_id("nope", 0).unwrap().is_none());
        assert!(db.get_by_id("   ", 0).unwrap().is_none());
    }

    #[test]
    fn ambiguous_prefix_is_an_error() {
        let db = Db::open_in_memory().unwrap();
        db.insert_session(&session("s1", 100)).unwrap();
        db.insert_message(&message(
            "aaaa1111-0000-7000-8000-000000000000",
            "s1",
            "user",
            "a",
        ))
        .unwrap();
        db.insert_message(&message(
            "aaaa2222-0000-7000-8000-000000000000",
            "s1",
            "user",
            "b",
        ))
        .unwrap();
        let err = db.get_by_id("aaaa", 0).unwrap_err().to_string();
        assert!(err.contains("ambiguous"), "unexpected error: {err}");
    }

    #[test]
    fn get_by_id_finds_tool_calls_and_notes() {
        let db = Db::open_in_memory().unwrap();
        db.insert_session(&session("s1", 100)).unwrap();
        db.insert_message(&message("m1", "s1", "assistant", "checking"))
            .unwrap();
        db.insert_tool_call(&tool_call("t1", "s1", "m1", "bash"))
            .unwrap();
        db.insert_note(&note("n1", "remember the milk")).unwrap();

        let tc = db.get_by_id("t1", 0).unwrap().unwrap();
        assert_eq!(tc.kind, KIND_TOOL_CALL);
        assert_eq!(tc.tool_call.as_ref().unwrap().name, "bash");
        assert_eq!(tc.tool_calls.len(), 1);

        let n = db.get_by_id("n1", 0).unwrap().unwrap();
        assert_eq!(n.kind, KIND_NOTE);
        assert_eq!(n.note.as_ref().unwrap().content, "remember the milk");
    }

    #[test]
    fn session_with_data_collects_edges() {
        let db = Db::open_in_memory().unwrap();
        db.insert_session(&session("s1", 100)).unwrap();
        db.insert_message(&message("m1", "s1", "user", "hi"))
            .unwrap();
        db.insert_note(&note("n1", "a note")).unwrap();
        let edge = EdgeRow {
            id: "e1".to_string(),
            src_id: "m1".to_string(),
            rel: "informs".to_string(),
            dst_id: "n1".to_string(),
            scope: "personal".to_string(),
            author_id: "alice".to_string(),
            machine_id: "m1".to_string(),
            created_at: 1_700_000_000_000,
        };
        assert!(db.insert_edge(&edge).unwrap());
        assert!(!db.insert_edge(&edge).unwrap());

        let (s, messages, tool_calls, edges) = db.get_session_with_data("s1").unwrap().unwrap();
        assert_eq!(s.id, "s1");
        assert_eq!(messages.len(), 1);
        assert!(tool_calls.is_empty());
        assert_eq!(edges.len(), 1);
        assert_eq!(edges[0].rel, "informs");

        assert_eq!(db.get_edges_for_src("m1").unwrap().len(), 1);
        assert!(db.get_edges_for_src("nothing").unwrap().is_empty());
    }

    #[test]
    fn readonly_sql_reads_and_rejects_writes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("memory.db");
        {
            let db = Db::open(&path).unwrap();
            db.insert_note(&note("n1", "hello")).unwrap();
        }

        let (columns, rows) = Db::run_readonly_sql(&path, "SELECT count(*) FROM notes").unwrap();
        assert_eq!(columns.len(), 1);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], json!(1));

        let (columns, rows) =
            Db::run_readonly_sql(&path, "SELECT id, repo_slug FROM notes").unwrap();
        assert_eq!(columns, vec!["id".to_string(), "repo_slug".to_string()]);
        assert_eq!(rows[0][0], json!("n1"));
        assert_eq!(rows[0][1], Value::Null);

        let err = Db::run_readonly_sql(
            &path,
            "INSERT INTO notes (id, content, author_id, machine_id, created_at) \
             VALUES ('n2', 'x', 'a', 'm', 0)",
        )
        .unwrap_err();
        let message = err.to_string().to_lowercase();
        assert!(
            message.contains("read-only") || message.contains("readonly"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn open_read_only_refuses_writes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("memory.db");
        {
            let db = Db::open(&path).unwrap();
            db.insert_note(&note("n1", "hello")).unwrap();
        }
        let db = Db::open_read_only(&path).unwrap();
        let err = db
            .conn()
            .execute(
                "INSERT INTO notes (id, content, author_id, machine_id, created_at) \
                 VALUES ('n2', 'x', 'a', 'm', 0)",
                [],
            )
            .unwrap_err();
        assert!(err.to_string().to_lowercase().contains("readonly"));
    }

    #[test]
    fn ingest_cursor_roundtrip() {
        let db = Db::open_in_memory().unwrap();
        assert!(db.get_ingest_cursor("/tmp/a.jsonl").unwrap().is_none());

        let mut cursor = IngestCursor {
            file_path: "/tmp/a.jsonl".to_string(),
            harness: "pi".to_string(),
            byte_offset: 10,
            file_size: 100,
            mtime_ns: 5,
        };
        db.upsert_ingest_cursor(&cursor).unwrap();
        cursor.byte_offset = 42;
        db.upsert_ingest_cursor(&cursor).unwrap();

        let got = db.get_ingest_cursor("/tmp/a.jsonl").unwrap().unwrap();
        assert_eq!(got.byte_offset, 42);
        assert_eq!(got.harness, "pi");
    }

    #[test]
    fn push_and_pull_cursor_roundtrip() {
        let db = Db::open_in_memory().unwrap();
        assert!(db
            .get_push_cursor("personal", "messages")
            .unwrap()
            .is_none());

        let mut push = PushCursor {
            remote_name: "personal".to_string(),
            table_name: "messages".to_string(),
            last_rowid: 5,
            last_seq: 0,
            updated_at: 1,
        };
        db.upsert_push_cursor(&push).unwrap();
        push.last_rowid = 9;
        push.updated_at = 2;
        db.upsert_push_cursor(&push).unwrap();
        let got = db.get_push_cursor("personal", "messages").unwrap().unwrap();
        assert_eq!(got.last_rowid, 9);
        assert_eq!(got.updated_at, 2);

        let mut pull = PullCursor {
            remote_name: "personal".to_string(),
            prefix: "segments/".to_string(),
            last_segment_key: "a".to_string(),
            updated_at: 1,
        };
        db.upsert_pull_cursor(&pull).unwrap();
        pull.last_segment_key = "b".to_string();
        db.upsert_pull_cursor(&pull).unwrap();
        let got = db
            .get_pull_cursor("personal", "segments/")
            .unwrap()
            .unwrap();
        assert_eq!(got.last_segment_key, "b");
    }

    #[test]
    fn fetch_new_respects_machine_and_repo_filters() {
        let db = Db::open_in_memory().unwrap();
        db.insert_session(&session("s1", 100)).unwrap();
        let mut foreign = session("s2", 200);
        foreign.machine_id = "m2".to_string();
        foreign.repo_slug = Some("github.com/other/repo".to_string());
        db.insert_session(&foreign).unwrap();

        let mine = db.fetch_new_sessions(0, "m1", None).unwrap();
        assert_eq!(mine.len(), 1);
        assert_eq!(mine[0].1.id, "s1");
        assert!(mine[0].0 > 0);

        let after = mine[0].0;
        assert!(db.fetch_new_sessions(after, "m1", None).unwrap().is_empty());

        let filtered = db
            .fetch_new_sessions(0, "m1", Some("github.com/acme/tape"))
            .unwrap();
        assert_eq!(filtered.len(), 1);
        assert!(db
            .fetch_new_sessions(0, "m1", Some("nothing-here"))
            .unwrap()
            .is_empty());

        db.insert_message(&message("m1", "s1", "user", "hello"))
            .unwrap();
        let messages = db.fetch_new_messages(0, "m1", None).unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].1.id, "m1");
        assert_eq!(messages[0].1.content, "hello");

        db.insert_tool_call(&tool_call("t1", "s1", "m1", "bash"))
            .unwrap();
        let calls = db.fetch_new_tool_calls(0, "m1", None).unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].1.name, "bash");
        assert_eq!(calls[0].1.args, json!({"cmd": "ls"}));

        db.insert_note(&note("n1", "a note")).unwrap();
        let notes = db.fetch_new_notes(0, "m1", Some("personal")).unwrap();
        assert_eq!(notes.len(), 1);
        assert!(db
            .fetch_new_notes(0, "m1", Some("team"))
            .unwrap()
            .is_empty());

        let edge = EdgeRow {
            id: "e1".to_string(),
            src_id: "m1".to_string(),
            rel: "informs".to_string(),
            dst_id: "n1".to_string(),
            scope: "personal".to_string(),
            author_id: "alice".to_string(),
            machine_id: "m1".to_string(),
            created_at: 1,
        };
        db.insert_edge(&edge).unwrap();
        let edges = db.fetch_new_edges(0, "m1", None).unwrap();
        assert_eq!(edges.len(), 1);
        assert_eq!(edges[0].1.rel, "informs");
    }

    #[test]
    fn find_session_by_native_id_works() {
        let db = Db::open_in_memory().unwrap();
        db.insert_session(&session("s1", 100)).unwrap();
        let found = db
            .find_session_by_native_id("pi", "native-s1")
            .unwrap()
            .unwrap();
        assert_eq!(found.id, "s1");
        assert!(db
            .find_session_by_native_id("claude-code", "native-s1")
            .unwrap()
            .is_none());
    }

    #[test]
    fn uuid_helpers_are_stable() {
        let a = new_uuid_v7();
        let b = new_uuid_v7();
        assert_ne!(a, b);
        assert_eq!(a.len(), 36);

        let one = deterministic_session_id("pi", "abc");
        let two = deterministic_session_id("pi", "abc");
        let other = deterministic_session_id("pi", "abd");
        assert_eq!(one, two);
        assert_ne!(one, other);
        assert!(Uuid::parse_str(&one).is_ok());
    }

    #[test]
    fn fts_query_sanitizer_output() {
        assert_eq!(
            sanitize_fts_query("hello, world!").as_deref(),
            Some("\"hello\" \"world\"*")
        );
        assert_eq!(
            sanitize_fts_query("foo OR bar").as_deref(),
            Some("\"foo\" OR \"bar\"*")
        );
        assert_eq!(sanitize_fts_query("!!!"), None);
        assert_eq!(sanitize_fts_query("   "), None);
        assert_eq!(
            sanitize_fts_query("\"unterminated").as_deref(),
            Some("\"unterminated\"*")
        );
        assert_eq!(sanitize_fts_query("OR"), None);
        assert_eq!(sanitize_fts_query("_ _ real").as_deref(), Some("\"real\"*"));
    }

    #[test]
    fn truncate_tool_output_leaves_short_and_unlimited_inputs_alone() {
        let short = "hello world";
        assert!(matches!(
            truncate_tool_output(short, 32_768),
            Cow::Borrowed("hello world")
        ));
        let exact = "a".repeat(100);
        assert!(matches!(
            truncate_tool_output(&exact, 100),
            Cow::Borrowed(_)
        ));
        let huge = "x".repeat(100_000);
        assert!(matches!(truncate_tool_output(&huge, 0), Cow::Borrowed(_)));
    }

    #[test]
    fn truncate_tool_output_caps_head_and_tail_and_is_idempotent() {
        let head_marker = "HEAD_START_SENTINEL ";
        let tail_marker = " TAIL_END_SENTINEL";
        let middle = "m".repeat(100_000);
        let input = format!("{head_marker}{middle}{tail_marker}");

        let capped = truncate_tool_output(&input, 32_768);
        assert!(matches!(capped, Cow::Owned(_)));
        assert!(capped.len() <= 32_768, "got len {}", capped.len());
        assert!(capped.starts_with(head_marker));
        assert!(capped.ends_with(tail_marker));
        assert!(capped.contains("\n[... truncated "));
        assert!(capped.contains(" bytes ...]\n"));

        // Strictly idempotent: truncating again returns Borrowed verbatim.
        let second = truncate_tool_output(&capped, 32_768);
        assert!(matches!(second, Cow::Borrowed(_)));
        assert_eq!(second.as_ref(), capped.as_ref());
    }

    #[test]
    fn truncate_tool_output_respects_utf8_char_boundaries() {
        // 4-byte emojis and 3-byte CJK chars force splits inside multi-byte sequences.
        let emojis = "🚀🔥✅".repeat(200);
        let capped = truncate_tool_output(&emojis, 512);
        assert!(capped.len() <= 512);
        assert!(capped.contains("[... truncated "));
        assert!(matches!(
            truncate_tool_output(&capped, 512),
            Cow::Borrowed(_)
        ));

        let cjk = "日本語テスト文字列".repeat(300);
        let capped_cjk = truncate_tool_output(&cjk, 1024);
        assert!(capped_cjk.len() <= 1024);
        assert!(matches!(
            truncate_tool_output(&capped_cjk, 1024),
            Cow::Borrowed(_)
        ));

        // tiny max_bytes smaller than marker falls back cleanly on char boundary.
        let tiny = truncate_tool_output(&emojis, 10);
        assert!(tiny.len() <= 10);
        assert_eq!(tiny.as_ref(), "🚀🔥"); // 8 bytes, third emoji starts at byte 8..12
    }

    #[test]
    fn insert_and_update_tool_call_cap_output() {
        let db = Db::open_in_memory()
            .unwrap()
            .with_max_tool_output_bytes(256);
        db.insert_session(&session("s1", 100)).unwrap();
        db.insert_message(&message("m1", "s1", "assistant", "running"))
            .unwrap();

        let big = format!("BEGIN_{}_END", "x".repeat(2_000));
        let mut tc = tool_call("t1", "s1", "m1", "bash");
        tc.output = Some(big.clone());
        assert!(db.insert_tool_call(&tc).unwrap());

        let stored = db.get_tool_call("t1").unwrap().unwrap();
        let out = stored.output.unwrap();
        assert!(out.len() <= 256);
        assert!(out.starts_with("BEGIN_"));
        assert!(out.ends_with("_END"));

        // update_tool_call_result also caps.
        let big2 = format!("ALPHA_{}_OMEGA", "y".repeat(2_000));
        assert!(db.update_tool_call_result("t1", &big2, true).unwrap());
        let stored2 = db.get_tool_call("t1").unwrap().unwrap();
        let out2 = stored2.output.unwrap();
        assert!(out2.len() <= 256);
        assert!(out2.starts_with("ALPHA_"));
        assert!(out2.ends_with("_OMEGA"));
        assert!(stored2.is_error);

        // 0 = unlimited disables truncation.
        let db_unlim = Db::open_in_memory().unwrap().with_max_tool_output_bytes(0);
        db_unlim.insert_session(&session("s1", 100)).unwrap();
        db_unlim
            .insert_message(&message("m1", "s1", "assistant", "running"))
            .unwrap();
        let mut tc2 = tool_call("t2", "s1", "m1", "bash");
        tc2.output = Some(big.clone());
        db_unlim.insert_tool_call(&tc2).unwrap();
        assert_eq!(
            db_unlim
                .get_tool_call("t2")
                .unwrap()
                .unwrap()
                .output
                .unwrap()
                .len(),
            big.len()
        );
    }

    #[test]
    fn prune_tool_outputs_dry_run_vs_real_and_fts_integrity() {
        let db = Db::open_in_memory().unwrap().with_max_tool_output_bytes(0);
        let now = 2_000_000_000_000i64;
        let day_ms = 86_400_000i64;
        let cutoff = now - 30 * day_ms;

        db.insert_session(&session("s1", now - 60 * day_ms))
            .unwrap();
        db.insert_message(&message("m1", "s1", "assistant", "kept message"))
            .unwrap();
        db.insert_note(&note("n1", "kept note")).unwrap();
        db.insert_edge(&EdgeRow {
            id: "e1".to_string(),
            src_id: "m1".to_string(),
            rel: "informs".to_string(),
            dst_id: "n1".to_string(),
            scope: "personal".to_string(),
            author_id: "alice".to_string(),
            machine_id: "m1".to_string(),
            created_at: now - 60 * day_ms,
        })
        .unwrap();

        // Old large output -> pruned to marker.
        let mut old_big = tool_call("t-old-big", "s1", "m1", "bash");
        old_big.timestamp = now - 45 * day_ms;
        old_big.is_error = true;
        old_big.output = Some(format!("OLDUNIQUEWORD {}", "z".repeat(4_000)));
        db.insert_tool_call(&old_big).unwrap();

        // Old small output (<= 1 KiB) -> preserved verbatim.
        let mut old_small = tool_call("t-old-small", "s1", "m1", "bash");
        old_small.timestamp = now - 45 * day_ms;
        old_small.output = Some("short old error".to_string());
        db.insert_tool_call(&old_small).unwrap();

        // Recent large output -> preserved by --tool-outputs, capped by --max-output-bytes.
        let mut new_big = tool_call("t-new-big", "s1", "m1", "bash");
        new_big.timestamp = now - 2 * day_ms;
        new_big.output = Some(format!("NEWHEAD {} NEWTAIL", "q".repeat(10_000)));
        db.insert_tool_call(&new_big).unwrap();

        // Dry run must NOT mutate anything.
        let dry = db
            .prune_tool_outputs(&PruneOptions {
                cutoff_ms: cutoff,
                tool_outputs: true,
                keep_small_bytes: DEFAULT_PRUNE_KEEP_BYTES,
                max_output_bytes: Some(2_048),
                dry_run: true,
            })
            .unwrap();
        assert!(dry.dry_run);
        assert_eq!(dry.pruned_rows, 1);
        assert_eq!(dry.capped_rows, 1);
        assert!(dry.bytes_reclaimed > 10_000);
        assert!(db
            .get_tool_call("t-old-big")
            .unwrap()
            .unwrap()
            .output
            .unwrap()
            .contains("OLDUNIQUEWORD"));
        assert!(
            db.get_tool_call("t-new-big")
                .unwrap()
                .unwrap()
                .output
                .unwrap()
                .len()
                > 10_000
        );

        // Real prune.
        let real = db
            .prune_tool_outputs(&PruneOptions {
                cutoff_ms: cutoff,
                tool_outputs: true,
                keep_small_bytes: DEFAULT_PRUNE_KEEP_BYTES,
                max_output_bytes: Some(2_048),
                dry_run: false,
            })
            .unwrap();
        assert!(!real.dry_run);
        assert_eq!(real.pruned_rows, 1);
        assert_eq!(real.capped_rows, 1);
        assert_eq!(real.bytes_reclaimed, dry.bytes_reclaimed);

        // Old big is replaced with marker; metadata & is_error preserved.
        let after_old_big = db.get_tool_call("t-old-big").unwrap().unwrap();
        assert!(after_old_big.is_error);
        assert_eq!(after_old_big.name, "bash");
        assert!(after_old_big.output.unwrap().starts_with("[pruned: "));

        // Old small preserved verbatim.
        assert_eq!(
            db.get_tool_call("t-old-small")
                .unwrap()
                .unwrap()
                .output
                .as_deref(),
            Some("short old error")
        );

        // New big capped with head+tail.
        let after_new_big = db
            .get_tool_call("t-new-big")
            .unwrap()
            .unwrap()
            .output
            .unwrap();
        assert!(after_new_big.len() <= 2_048);
        assert!(after_new_big.starts_with("NEWHEAD"));
        assert!(after_new_big.ends_with("NEWTAIL"));

        // Sessions, messages, notes, edges untouched.
        assert!(db.get_session("s1").unwrap().is_some());
        assert!(db.get_message("m1").unwrap().is_some());
        assert!(db.get_note("n1").unwrap().is_some());
        assert_eq!(db.get_edges_for_src("m1").unwrap().len(), 1);

        // FTS5 no longer matches pruned term, still matches preserved/head/tail terms.
        let hits_old = db
            .search(&SearchFilter {
                query: "OLDUNIQUEWORD".to_string(),
                include_tools: true,
                ..Default::default()
            })
            .unwrap();
        assert!(hits_old.is_empty());
        let hits_head = db
            .search(&SearchFilter {
                query: "NEWHEAD".to_string(),
                include_tools: true,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(hits_head.len(), 1);

        // FTS5 integrity check must succeed with no error.
        db.conn()
            .execute(
                "INSERT INTO tool_outputs_fts(tool_outputs_fts) VALUES('integrity-check')",
                [],
            )
            .unwrap();
    }

    #[test]
    fn file_history_matches_exact_suffix_and_substring_fallback() {
        let db = Db::open_in_memory().unwrap();
        let make_session = |id: &str, started_at: i64, repo: &str, branch: &str| {
            db.insert_session(&SessionRow {
                id: id.to_string(),
                parent_session_id: None,
                root_session_id: None,
                parent_tool_call_id: None,
                agent_name: None,
                harness: "pi".to_string(),
                native_id: None,
                repo_slug: Some(repo.to_string()),
                project_path: "/repo".to_string(),
                git_branch: Some(branch.to_string()),
                author_id: "alice".to_string(),
                machine_id: "m1".to_string(),
                started_at,
                meta: None,
                first_user_preview: None,
            })
            .unwrap();
        };
        let make_edge = |src: &str, dst: &str, ts: i64| {
            db.insert_edge(&EdgeRow {
                id: format!("{src}:touched_file:{dst}"),
                src_id: src.to_string(),
                rel: "touched_file".to_string(),
                dst_id: dst.to_string(),
                scope: "personal".to_string(),
                author_id: "alice".to_string(),
                machine_id: "m1".to_string(),
                created_at: ts,
            })
            .unwrap();
        };
        let make_user_msg = |id: &str, sid: &str, content: &str, ts: i64| {
            db.insert_message(&MessageRow {
                id: id.to_string(),
                session_id: sid.to_string(),
                parent_id: None,
                role: "user".to_string(),
                content: content.to_string(),
                author_id: "alice".to_string(),
                machine_id: "m1".to_string(),
                timestamp: ts,
                meta: None,
            })
            .unwrap();
        };

        make_session("s1", 1000, "github.com/acme/tape", "feat/a");
        make_edge("s1", "src/commands.rs", 1000);
        make_edge("s1", "crates/app/src/commands.rs", 1001);
        make_user_msg("u1-first", "s1", "first task in s1", 1000);
        make_user_msg("u1-second", "s1", "second task in s1", 2000);

        make_session("s2", 2000, "github.com/acme/tape", "feat/b");
        make_edge("s2", "apps/cli/src/commands.rs", 2000);
        make_user_msg("u2", "s2", "refactor commands", 2000);

        make_session("s3", 3000, "github.com/acme/other", "main");
        make_edge("s3", "src/commands.rs", 3000);
        make_user_msg("u3", "s3", "other repo change", 3000);

        make_session("s4", 4000, "github.com/acme/tape", "main");
        make_edge("s4", "src/commands_helper.rs", 4000);
        make_user_msg("u4", "s4", "helper change", 4000);

        // Exact + suffix match, most recent first, deduped by session_id.
        let hits = db
            .file_history(&FileHistoryFilter {
                file: "./src/commands.rs".to_string(),
                repo: Some("tape".to_string()),
                limit: Some(10),
            })
            .unwrap();
        assert_eq!(hits.len(), 2);
        assert_eq!(hits[0].session_id, "s2");
        assert_eq!(
            hits[0].first_user_message.as_deref(),
            Some("refactor commands")
        );
        assert_eq!(hits[1].session_id, "s1");
        assert_eq!(hits[1].matched_files.len(), 2);
        assert_eq!(
            hits[1].first_user_message.as_deref(),
            Some("first task in s1")
        );

        // Substring fallback when exact/suffix finds nothing.
        let fallback = db
            .file_history(&FileHistoryFilter {
                file: "commands_help".to_string(),
                repo: Some("tape".to_string()),
                limit: Some(10),
            })
            .unwrap();
        assert_eq!(fallback.len(), 1);
        assert_eq!(fallback[0].session_id, "s4");

        // Limit respected.
        let limited = db
            .file_history(&FileHistoryFilter {
                file: "src/commands.rs".to_string(),
                repo: None,
                limit: Some(2),
            })
            .unwrap();
        assert_eq!(limited.len(), 2);
        assert_eq!(limited[0].session_id, "s3");
        assert_eq!(limited[1].session_id, "s2");
    }

    #[test]
    fn recent_sessions_for_files_dedupes_and_limits() {
        let db = Db::open_in_memory().unwrap();
        for (i, ts) in [(1, 1000), (2, 2000), (3, 3000), (4, 4000)] {
            let sid = format!("s{i}");
            db.insert_session(&SessionRow {
                id: sid.clone(),
                parent_session_id: None,
                root_session_id: None,
                parent_tool_call_id: None,
                agent_name: None,
                harness: "pi".to_string(),
                native_id: None,
                repo_slug: Some("github.com/acme/tape".to_string()),
                project_path: "/repo".to_string(),
                git_branch: None,
                author_id: "alice".to_string(),
                machine_id: "m1".to_string(),
                started_at: ts,
                meta: None,
                first_user_preview: None,
            })
            .unwrap();
            db.insert_edge(&EdgeRow {
                id: format!("e-{i}-a"),
                src_id: sid.clone(),
                rel: "touched_file".to_string(),
                dst_id: "src/a.rs".to_string(),
                scope: "personal".to_string(),
                author_id: "alice".to_string(),
                machine_id: "m1".to_string(),
                created_at: ts,
            })
            .unwrap();
            db.insert_edge(&EdgeRow {
                id: format!("e-{i}-b"),
                src_id: sid,
                rel: "touched_file".to_string(),
                dst_id: "src/b.rs".to_string(),
                scope: "personal".to_string(),
                author_id: "alice".to_string(),
                machine_id: "m1".to_string(),
                created_at: ts,
            })
            .unwrap();
        }
        let entries = db
            .recent_sessions_for_files(
                &["src/a.rs".to_string(), "src/b.rs".to_string()],
                Some("github.com/acme/tape"),
                3,
            )
            .unwrap();
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0].session_id, "s4");
        assert_eq!(entries[0].matched_files, vec!["src/a.rs", "src/b.rs"]);
        assert_eq!(entries[1].session_id, "s3");
        assert_eq!(entries[2].session_id, "s2");
    }

    #[test]
    fn diagnose_combines_failed_cmd_edges_and_tool_errors() {
        let db = Db::open_in_memory().unwrap();
        let add_session = |id: &str, ts: i64, repo: &str| {
            db.insert_session(&SessionRow {
                id: id.to_string(),
                parent_session_id: None,
                root_session_id: None,
                parent_tool_call_id: None,
                agent_name: None,
                harness: "claude-code".to_string(),
                native_id: None,
                repo_slug: Some(repo.to_string()),
                project_path: "/repo".to_string(),
                git_branch: None,
                author_id: "alice".to_string(),
                machine_id: "m1".to_string(),
                started_at: ts,
                meta: None,
                first_user_preview: None,
            })
            .unwrap();
        };
        let add_msg = |id: &str, sid: &str, role: &str, content: &str, ts: i64| {
            db.insert_message(&MessageRow {
                id: id.to_string(),
                session_id: sid.to_string(),
                parent_id: None,
                role: role.to_string(),
                content: content.to_string(),
                author_id: "alice".to_string(),
                machine_id: "m1".to_string(),
                timestamp: ts,
                meta: None,
            })
            .unwrap();
        };

        // Session 1: failed_cmd edge + next assistant resolution.
        add_session("s1", 1000, "github.com/acme/tape");
        db.insert_edge(&EdgeRow {
            id: "fc-1".to_string(),
            src_id: "s1".to_string(),
            rel: "failed_cmd".to_string(),
            dst_id: "cargo clippy --all-targets".to_string(),
            scope: "personal".to_string(),
            author_id: "alice".to_string(),
            machine_id: "m1".to_string(),
            created_at: 1100,
        })
        .unwrap();
        add_msg("m1-early", "s1", "assistant", "before error", 1050);
        add_msg(
            "m1-fix",
            "s1",
            "assistant",
            "fixed unused import and reran clippy",
            1200,
        );

        // Session 2: errored tool_call matching via FTS + next assistant resolution.
        add_session("s2", 2000, "github.com/acme/tape");
        add_msg("m2-call", "s2", "assistant", "running tests", 2100);
        db.insert_tool_call(&ToolCallRow {
            id: "tc-2".to_string(),
            session_id: "s2".to_string(),
            message_id: "m2-call".to_string(),
            name: "bash".to_string(),
            args: serde_json::json!({ "command": "cargo test" }),
            output: Some("error: E0433 failed to resolve clippy lint".to_string()),
            is_error: true,
            author_id: "alice".to_string(),
            machine_id: "m1".to_string(),
            timestamp: 2150,
        })
        .unwrap();
        add_msg(
            "m2-fix",
            "s2",
            "assistant",
            "added the missing crate import",
            2200,
        );

        // Session 3: non-error tool call must NOT appear in diagnose.
        add_session("s3", 3000, "github.com/acme/tape");
        add_msg("m3-call", "s3", "assistant", "ok", 3100);
        db.insert_tool_call(&ToolCallRow {
            id: "tc-3".to_string(),
            session_id: "s3".to_string(),
            message_id: "m3-call".to_string(),
            name: "bash".to_string(),
            args: serde_json::json!({ "command": "cargo clippy" }),
            output: Some("clippy passed cleanly".to_string()),
            is_error: false,
            author_id: "alice".to_string(),
            machine_id: "m1".to_string(),
            timestamp: 3150,
        })
        .unwrap();

        let hits = db
            .diagnose(&DiagnoseFilter {
                query: "clippy".to_string(),
                repo: Some("tape".to_string()),
                limit: Some(8),
            })
            .unwrap();
        assert_eq!(hits.len(), 2);
        assert_eq!(hits[0].session_id, "s2");
        assert_eq!(
            hits[0].resolution_snippet.as_deref(),
            Some("added the missing crate import")
        );
        assert_eq!(hits[1].session_id, "s1");
        assert_eq!(
            hits[1].resolution_snippet.as_deref(),
            Some("fixed unused import and reran clippy")
        );

        // Args-only LIKE match (args are not in tool_outputs_fts).
        add_session("s4", 4000, "github.com/acme/tape");
        add_msg("m4-call", "s4", "assistant", "trying custom arg", 4100);
        db.insert_tool_call(&ToolCallRow {
            id: "tc-4".to_string(),
            session_id: "s4".to_string(),
            message_id: "m4-call".to_string(),
            name: "bash".to_string(),
            args: serde_json::json!({ "command": "wrangler d1 migrate --special-flag" }),
            output: Some("exit status 1".to_string()),
            is_error: true,
            author_id: "alice".to_string(),
            machine_id: "m1".to_string(),
            timestamp: 4150,
        })
        .unwrap();
        let arg_hits = db
            .diagnose(&DiagnoseFilter {
                query: "special-flag".to_string(),
                repo: None,
                limit: Some(8),
            })
            .unwrap();
        assert_eq!(arg_hits.len(), 1);
        assert_eq!(arg_hits[0].session_id, "s4");
    }

    #[test]
    fn search_dedupe_trees_and_roots_only() {
        let db = Db::open_in_memory().unwrap();

        // Root A with two subagents under it
        let root_a = session("root-a", 1_000);
        db.insert_session(&root_a).unwrap();

        let mut sub_a1 = session("sub-a1", 1_100);
        sub_a1.parent_session_id = Some("root-a".to_string());
        sub_a1.root_session_id = Some("root-a".to_string());
        db.insert_session(&sub_a1).unwrap();

        let mut sub_a2 = session("sub-a2", 1_200);
        sub_a2.parent_session_id = Some("root-a".to_string());
        sub_a2.root_session_id = Some("root-a".to_string());
        db.insert_session(&sub_a2).unwrap();

        // Root B (separate tree)
        let root_b = session("root-b", 2_000);
        db.insert_session(&root_b).unwrap();

        // All match "dedupetoken"
        db.insert_message(&message(
            "m-root-a",
            "root-a",
            "user",
            "investigating dedupetoken in root a",
        ))
        .unwrap();
        db.insert_message(&message(
            "m-sub-a1",
            "sub-a1",
            "assistant",
            "found dedupetoken in subagent one",
        ))
        .unwrap();
        db.insert_message(&message(
            "m-sub-a2",
            "sub-a2",
            "assistant",
            "found dedupetoken in subagent two",
        ))
        .unwrap();
        db.insert_message(&message(
            "m-root-b",
            "root-b",
            "user",
            "checking dedupetoken in root b",
        ))
        .unwrap();

        // Also a tool call on sub-a1 matching "dedupetoken"
        let mut tc = tool_call("tc-sub-a1", "sub-a1", "m-sub-a1", "bash");
        tc.output = Some("dedupetoken tool output".to_string());
        db.insert_tool_call(&tc).unwrap();

        // And a note matching "dedupetoken"
        db.insert_note(&note("n-dedupe", "remember dedupetoken convention"))
            .unwrap();

        assert!(
            SearchFilter::default().dedupe_trees,
            "dedupe_trees must default to true"
        );
        assert!(!SearchFilter::default().roots_only);

        // 1. no_dedupe (dedupe_trees = false, roots_only = false): returns all 6 hits
        let all_hits = db
            .search(&SearchFilter {
                query: "dedupetoken".to_string(),
                include_tools: true,
                limit: Some(20),
                dedupe_trees: false,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(all_hits.len(), 6, "expected all 6 hits: {all_hits:?}");

        // 2. Default dedupe_trees = true: collapses tree A into 1 hit (preferring
        //    root-a), keeps root-b and the note => 3 hits total
        let deduped = db
            .search(&SearchFilter {
                query: "dedupetoken".to_string(),
                include_tools: true,
                limit: Some(20),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(deduped.len(), 3, "expected 3 deduped hits: {deduped:?}");
        let ids: Vec<&str> = deduped.iter().map(|h| h.id.as_str()).collect();
        assert!(
            ids.contains(&"m-root-a"),
            "should prefer root hit in tree A: {ids:?}"
        );
        assert!(ids.contains(&"m-root-b"), "should keep root B: {ids:?}");
        assert!(ids.contains(&"n-dedupe"), "should keep note: {ids:?}");

        // 3. roots_only = true (with dedupe disabled): excludes subagent messages
        //    & tool calls, keeps root hits & the note
        let roots = db
            .search(&SearchFilter {
                query: "dedupetoken".to_string(),
                include_tools: true,
                limit: Some(20),
                roots_only: true,
                dedupe_trees: false,
                ..Default::default()
            })
            .unwrap();
        let root_ids: Vec<&str> = roots.iter().map(|h| h.id.as_str()).collect();
        assert_eq!(roots.len(), 3, "expected 3 root/note hits: {root_ids:?}");
        assert!(root_ids.contains(&"m-root-a"));
        assert!(root_ids.contains(&"m-root-b"));
        assert!(root_ids.contains(&"n-dedupe"));
        assert!(!root_ids.contains(&"m-sub-a1"));
        assert!(!root_ids.contains(&"m-sub-a2"));
        assert!(!root_ids.contains(&"tc-sub-a1"));

        // 4. Over-sampling: even with limit = 2 and many hits in tree A, returns 2 distinct items
        let limited = db
            .search(&SearchFilter {
                query: "dedupetoken".to_string(),
                include_tools: true,
                limit: Some(2),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(limited.len(), 2);
        let tree_ids: std::collections::HashSet<Option<&str>> = limited
            .iter()
            .map(|h| h.root_session_id.as_deref().or(h.session_id.as_deref()))
            .collect();
        assert_eq!(
            tree_ids.len(),
            2,
            "limit=2 should return 2 distinct trees/notes"
        );
    }

    #[test]
    fn search_roots_only_still_honors_dedupe_trees() {
        let db = Db::open_in_memory().unwrap();
        db.insert_session(&session("root-a", 1_000)).unwrap();
        let mut child = session("child-a", 1_100);
        child.parent_session_id = Some("root-a".to_string());
        child.root_session_id = Some("root-a".to_string());
        db.insert_session(&child).unwrap();

        db.insert_message(&message(
            "m-root-1",
            "root-a",
            "user",
            "rootonlytoken first root message",
        ))
        .unwrap();
        db.insert_message(&message(
            "m-root-2",
            "root-a",
            "assistant",
            "rootonlytoken second root message",
        ))
        .unwrap();
        db.insert_message(&message(
            "m-child-1",
            "child-a",
            "assistant",
            "rootonlytoken subagent message",
        ))
        .unwrap();

        // Default: one hit per session tree, preferring the root session hit.
        let default_hits = db
            .search(&SearchFilter {
                query: "rootonlytoken".to_string(),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(default_hits.len(), 1, "{default_hits:?}");
        assert_eq!(default_hits[0].session_id.as_deref(), Some("root-a"));

        // roots_only still dedupes multiple matching hits inside one root session.
        let roots_deduped = db
            .search(&SearchFilter {
                query: "rootonlytoken".to_string(),
                roots_only: true,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(roots_deduped.len(), 1, "{roots_deduped:?}");
        assert_eq!(roots_deduped[0].session_id.as_deref(), Some("root-a"));

        // roots_only + no_dedupe returns every root-session hit, but no child hits.
        let roots_all = db
            .search(&SearchFilter {
                query: "rootonlytoken".to_string(),
                roots_only: true,
                dedupe_trees: false,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(roots_all.len(), 2, "{roots_all:?}");
        assert!(roots_all
            .iter()
            .all(|h| h.session_id.as_deref() == Some("root-a")));

        // no_dedupe alone includes the child hit as well.
        let all_hits = db
            .search(&SearchFilter {
                query: "rootonlytoken".to_string(),
                dedupe_trees: false,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(all_hits.len(), 3, "{all_hits:?}");
    }

    #[test]
    fn dedupe_search_hits_prefers_root_within_margin() {
        let make_hit = |id: &str, root: &str, sess: &str| SearchHit {
            kind: KIND_MESSAGE.to_string(),
            id: id.to_string(),
            session_id: Some(sess.to_string()),
            root_session_id: Some(root.to_string()),
            repo_slug: None,
            author_id: "alice".to_string(),
            role_or_name: "user".to_string(),
            timestamp: 0,
            snippet: "s".to_string(),
        };

        // Subagent score -10.0, root score -9.0 (within 15% margin) -> prefer root
        let chosen = dedupe_search_hits(vec![
            (-10.0, false, make_hit("sub", "r1", "s1")),
            (-9.0, true, make_hit("root", "r1", "r1")),
        ]);
        assert_eq!(chosen.len(), 1);
        assert_eq!(chosen[0].1.id, "root");

        // Subagent score -10.0, root score -5.0 (outside 15% margin) -> keep subagent
        let chosen = dedupe_search_hits(vec![
            (-10.0, false, make_hit("sub", "r1", "s1")),
            (-5.0, true, make_hit("root", "r1", "r1")),
        ]);
        assert_eq!(chosen.len(), 1);
        assert_eq!(chosen[0].1.id, "sub");
    }

    #[test]
    fn list_sessions_populates_first_user_preview() {
        let db = Db::open_in_memory().unwrap();
        let s_with_user = session("s-user", 2_000);
        let s_no_user = session("s-nouser", 1_000);
        let s_multiline = session("s-multi", 500);
        db.insert_session(&s_with_user).unwrap();
        db.insert_session(&s_no_user).unwrap();
        db.insert_session(&s_multiline).unwrap();

        // Assistant message arrives before user message; preview must still pick user.
        let mut m_asst = message("m-asst", "s-user", "assistant", "hello there");
        m_asst.timestamp = 2_001;
        db.insert_message(&m_asst).unwrap();
        let long_user_msg = format!("Fix the flaky search ranking {}", "x".repeat(200));
        let mut m_user_1 = message("m-user-1", "s-user", "user", &long_user_msg);
        m_user_1.timestamp = 2_002;
        db.insert_message(&m_user_1).unwrap();
        let mut m_user_2 = message("m-user-2", "s-user", "user", "second message");
        m_user_2.timestamp = 2_003;
        db.insert_message(&m_user_2).unwrap();

        // Only assistant message in s-nouser
        let mut m_only_asst = message("m-only-asst", "s-nouser", "assistant", "no user here");
        m_only_asst.timestamp = 1_001;
        db.insert_message(&m_only_asst).unwrap();

        // Multiline/tabbed first user message in s-multiline.
        let mut m_multi = message(
            "m-multi",
            "s-multi",
            "user",
            "  First line\n\tsecond   line  ",
        );
        m_multi.timestamp = 501;
        db.insert_message(&m_multi).unwrap();

        let listed = db.list_sessions(&ListSessionsFilter::default()).unwrap();
        assert_eq!(listed.len(), 3);
        assert_eq!(listed[0].id, "s-user");
        let preview = listed[0].first_user_preview.as_deref().unwrap();
        assert!(preview.starts_with("Fix the flaky search ranking"));
        assert_eq!(preview.chars().count(), 140);

        assert_eq!(listed[1].id, "s-nouser");
        assert!(listed[1].first_user_preview.is_none());

        assert_eq!(listed[2].id, "s-multi");
        assert_eq!(
            listed[2].first_user_preview.as_deref(),
            Some("First line second line")
        );
    }

    #[test]
    fn migrates_legacy_notes_table_without_expires_at() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy.db");
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE notes (
                id            TEXT PRIMARY KEY,
                content       TEXT NOT NULL,
                scope         TEXT NOT NULL DEFAULT 'personal',
                repo_slug     TEXT,
                source_msg_id TEXT,
                supersedes_id TEXT,
                is_tombstone  INTEGER NOT NULL DEFAULT 0,
                author_id     TEXT NOT NULL,
                machine_id    TEXT NOT NULL,
                created_at    INTEGER NOT NULL
            );
            CREATE VIEW active_notes AS
            SELECT n.id, n.content, n.scope, n.repo_slug, n.source_msg_id,
                   n.supersedes_id, n.is_tombstone, n.author_id, n.machine_id, n.created_at
            FROM notes n
            WHERE n.is_tombstone = 0
              AND NOT EXISTS (SELECT 1 FROM notes s WHERE s.supersedes_id = n.id);
            INSERT INTO notes VALUES ('old-1', 'legacy rule', 'personal', 'github.com/acme/app', NULL, NULL, 0, 'alice', 'm1', 100);",
        )
        .unwrap();
        drop(conn);

        let db = Db::open(&path).unwrap();
        let notes = db.list_active_notes(None).unwrap();
        assert_eq!(notes.len(), 1);
        assert_eq!(notes[0].id, "old-1");
        assert_eq!(notes[0].expires_at, None);
    }

    #[test]
    fn filters_expired_notes_and_serializes_backwards_compatibly() {
        let db = Db::open_in_memory().unwrap();
        let now_ms = 2_000_000_000_000_i64;

        let perm = note("n-perm", "permanent rule");
        let mut active = note("n-active", "active ttl rule");
        active.expires_at = Some(now_ms + 60_000);
        let mut expired = note("n-expired", "expired ttl rule");
        expired.expires_at = Some(now_ms);

        // Backwards-compatible sync serialization: omit expires_at when None.
        let perm_json = serde_json::to_value(&perm).unwrap();
        assert!(perm_json.get("expires_at").is_none());
        let decoded_old: NoteRow = serde_json::from_value(perm_json).unwrap();
        assert_eq!(decoded_old.expires_at, None);

        let active_json = serde_json::to_value(&active).unwrap();
        assert_eq!(active_json["expires_at"], now_ms + 60_000);

        db.insert_note(&perm).unwrap();
        db.insert_note(&active).unwrap();
        db.insert_note(&expired).unwrap();

        let visible: Vec<_> = db
            .list_active_notes_at(None, false, now_ms)
            .unwrap()
            .into_iter()
            .map(|n| n.id)
            .collect();
        assert!(visible.contains(&"n-perm".to_string()));
        assert!(visible.contains(&"n-active".to_string()));
        assert!(!visible.contains(&"n-expired".to_string()));

        let all: Vec<_> = db
            .list_active_notes_at(None, true, now_ms)
            .unwrap()
            .into_iter()
            .map(|n| n.id)
            .collect();
        assert_eq!(all.len(), 3);

        let ctx_visible: Vec<_> = db
            .list_active_notes_for_context_at(None, now_ms)
            .unwrap()
            .into_iter()
            .map(|n| n.id)
            .collect();
        assert!(ctx_visible.contains(&"n-perm".to_string()));
        assert!(ctx_visible.contains(&"n-active".to_string()));
        assert!(!ctx_visible.contains(&"n-expired".to_string()));
    }
}
