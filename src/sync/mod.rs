//! Remote sync: push local rows to object storage, pull remote rows down.
//!
//! Storage layout (all keys are relative to the remote's `prefix`):
//!
//! ```text
//! rules/<author_id>/<machine_id>/<seq:010>.ndjson.zst
//! segments/<repo_key>/<author_id>/<machine_id>/<seq:010>.ndjson.zst
//! segments/<repo_key>/<author_id>/<machine_id>/share-<session_id>.ndjson.zst
//! ```
//!
//! `<repo_key>` is the session's `repo_slug` (`github.com/org/repo`) or
//! `_global` when it has none. Rows are pushed as append-only, zstd-compressed
//! NDJSON segments; each line is a tagged [`SegmentRecord`]. Pulls are
//! order-independent: inserts are `INSERT OR IGNORE`, soft references
//! (`parent_session_id`, `root_session_id`, `parent_tool_call_id`) are not
//! foreign keys, and the pull transaction explicitly disables FK enforcement so
//! a child segment that arrives before its parent never fails.
//!
//! Team remotes only ever receive `scope = 'team'` notes/edges and, when
//! `sync_transcripts = true`, sessions whose `repo_slug` matches `repos`. Every
//! row that goes to a team remote is scrubbed by [`scrub`] first.

use std::collections::{BTreeMap, HashMap};

use anyhow::{anyhow, bail, Context, Result};
use serde::{Deserialize, Serialize};

use crate::config::{Config, RemoteConfig, RemoteKind};
use crate::db::{
    Db, EdgeRow, MessageRow, NoteRow, PullCursor, PushCursor, SessionRow, ToolCallRow,
};
use crate::format::{REL_APPLIES_TO_GLOB, REL_APPLIES_TO_TOOL, REL_LINKED_COMMIT};

#[cfg(all(feature = "iroh", unix))]
pub mod daemon;
#[cfg(feature = "iroh")]
pub mod iroh_store;
pub mod scrub;
pub mod status;
pub mod store;

use store::StoreClient;

/// Zstd compression level used for every segment.
const ZSTD_LEVEL: i32 = 3;
/// Zero-padded width of the monotonically increasing segment number.
const SEQ_WIDTH: usize = 10;
/// Key component used for sessions without a repository.
const GLOBAL_REPO_KEY: &str = "_global";

/// What `tape sync` should do.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SyncOptions {
    /// Ingest local harness transcripts before/without pushing.
    pub local: bool,
    /// Upload new local rows.
    pub push: bool,
    /// Download and apply remote rows.
    pub pull: bool,
    /// Push only notes / edges (team rules), no transcripts.
    pub rules_only: bool,
    pub repo: Option<String>,
    pub remote: Option<String>,
    /// Restrict to team remotes.
    pub team: bool,
}

/// Per-remote counters for one sync run.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteSyncReport {
    pub remote: String,
    pub pushed_segments: usize,
    pub pushed_rows: usize,
    pub pulled_segments: usize,
    pub pulled_rows: usize,
}

/// One row inside a segment, tagged by table name.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "table", content = "row", rename_all = "snake_case")]
pub enum SegmentRecord {
    Session(SessionRow),
    Message(MessageRow),
    ToolCall(ToolCallRow),
    Note(NoteRow),
    Edge(EdgeRow),
}

// ---------------------------------------------------------------------------
// Public entry points
// ---------------------------------------------------------------------------

/// Push and/or pull every selected remote.
///
/// Selection rules:
///
/// * `opts.remote` selects exactly that remote (unknown names are an error);
/// * `opts.team` selects team remotes only (optionally narrowed by `opts.repo`);
/// * `opts.repo` selects remotes that accept that repository;
/// * otherwise every configured remote is selected.
///
/// With neither `push` nor `pull` set, a plain run pushes and pulls, while
/// `--rules-only` defaults to a pull (the CI fast path that only downloads
/// `rules/`).
pub fn run_remote_sync(
    db: &Db,
    config: &Config,
    opts: &SyncOptions,
) -> Result<Vec<RemoteSyncReport>> {
    let (push, pull) = if opts.push || opts.pull {
        (opts.push, opts.pull)
    } else if opts.rules_only {
        (false, true)
    } else {
        (true, true)
    };

    let selected = select_remotes(config, opts)?;
    if selected.is_empty() {
        return Ok(Vec::new());
    }

    // Built here and only here: local CLI commands stay synchronous and never
    // pay for a Tokio runtime unless a remote is actually synced.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("building tokio runtime for remote sync")?;

    let mut reports = Vec::with_capacity(selected.len());
    for (remote_name, remote) in selected {
        let mut report = RemoteSyncReport {
            remote: remote_name.to_string(),
            ..Default::default()
        };
        runtime.block_on(async {
            let store = StoreClient::connect(remote, &config.db_path).await?;
            let mut sync = RemoteSync {
                db,
                config,
                opts,
                remote_name,
                remote,
                store,
                report: &mut report,
            };
            let res = async {
                if push {
                    sync.push_rules().await?;
                    sync.push_transcripts().await?;
                }
                if pull {
                    sync.pull().await?;
                }
                Ok::<(), anyhow::Error>(())
            }
            .await;
            let _ = sync.store.shutdown().await;
            res
        })?;
        reports.push(report);
    }
    Ok(reports)
}

/// Upload one session (and its messages / tool calls / edges) to a remote.
///
/// Used by `tape share`. The explicit `remote_name` wins; otherwise the first
/// team remote configured for the session's repository, then the first
/// personal remote. Team targets are scrubbed before upload.
pub fn share_session(
    db: &Db,
    config: &Config,
    session_id: &str,
    remote_name: Option<&str>,
) -> Result<RemoteSyncReport> {
    let trimmed = session_id.trim();
    if trimmed.is_empty() {
        bail!("a session id is required");
    }

    let (mut session, mut messages, mut tool_calls, mut edges) =
        match db.get_session_with_data(trimmed)? {
            Some(bundle) => bundle,
            None => {
                let hit = db
                    .get_by_id(trimmed, 0)?
                    .ok_or_else(|| anyhow!("session '{trimmed}' not found"))?;
                let session = hit.session.ok_or_else(|| {
                    anyhow!("'{trimmed}' resolves to a {}, not a session", hit.kind)
                })?;
                db.get_session_with_data(&session.id)?
                    .ok_or_else(|| anyhow!("session '{}' disappeared while sharing", session.id))?
            }
        };

    let (remote_name, remote) = pick_share_remote(config, &session, remote_name)?;

    if remote.kind == RemoteKind::Team {
        scrub::scrub_session(&mut session);
        for message in &mut messages {
            scrub::scrub_message(message);
        }
        for tool_call in &mut tool_calls {
            scrub::scrub_tool_call(tool_call);
        }
        for edge in &mut edges {
            scrub::scrub_edge(edge);
        }
    }

    let mut records = Vec::with_capacity(1 + messages.len() + tool_calls.len() + edges.len());
    records.push(SegmentRecord::Session(session.clone()));
    records.extend(messages.into_iter().map(SegmentRecord::Message));
    records.extend(tool_calls.into_iter().map(SegmentRecord::ToolCall));
    records.extend(edges.into_iter().map(SegmentRecord::Edge));

    let repo = repo_key(session.repo_slug.as_deref());
    let key = share_key(&repo, &config.author_id, &config.machine_id, &session.id);
    let payload = encode_segment(&records)?;

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("building tokio runtime for share")?;
    runtime.block_on(async {
        let store = StoreClient::connect(remote, &config.db_path).await?;
        let res = store
            .put_bytes(&key, payload)
            .await
            .with_context(|| format!("sharing session '{}' to {key}", session.id));
        let _ = store.shutdown().await;
        res
    })?;

    Ok(RemoteSyncReport {
        remote: remote_name,
        pushed_segments: 1,
        pushed_rows: records.len(),
        pulled_segments: 0,
        pulled_rows: 0,
    })
}

// ---------------------------------------------------------------------------
// Remote selection
// ---------------------------------------------------------------------------

fn select_remotes<'a>(
    config: &'a Config,
    opts: &SyncOptions,
) -> Result<Vec<(&'a str, &'a RemoteConfig)>> {
    if let Some(requested) = opts.remote.as_deref() {
        let (name, remote) = config.remotes.get_key_value(requested).ok_or_else(|| {
            let known: Vec<&str> = config.remotes.keys().map(String::as_str).collect();
            let known = if known.is_empty() {
                "none configured".to_string()
            } else {
                known.join(", ")
            };
            anyhow!("unknown remote '{requested}' ({known})")
        })?;
        return Ok(vec![(name.as_str(), remote)]);
    }

    if opts.team {
        // A team remote with an empty `repos` list is treated as unrestricted
        // for pull selection; `--repo` only narrows when a list exists.
        let selected = config
            .remotes
            .iter()
            .filter(|(_, remote)| remote.kind == RemoteKind::Team)
            .filter(|(_, remote)| match opts.repo.as_deref() {
                None => true,
                Some(repo) => {
                    let patterns = RepoPatterns::new(&remote.repos);
                    patterns.is_empty() || patterns.matches_repo_or_short(repo)
                }
            })
            .map(|(name, remote)| (name.as_str(), remote))
            .collect();
        return Ok(selected);
    }

    if opts.repo.is_some() {
        return Ok(config.remotes_for_repo(opts.repo.as_deref()));
    }

    Ok(config
        .remotes
        .iter()
        .map(|(name, remote)| (name.as_str(), remote))
        .collect())
}

fn pick_share_remote<'a>(
    config: &'a Config,
    session: &SessionRow,
    remote_name: Option<&str>,
) -> Result<(String, &'a RemoteConfig)> {
    if let Some(name) = remote_name {
        let remote = config.remotes.get(name).ok_or_else(|| {
            anyhow!("unknown remote '{name}' (check the [remotes] section of the config)")
        })?;
        return Ok((name.to_string(), remote));
    }

    let repo = session.repo_slug.as_deref();
    let team = config.remotes.iter().find(|(_, remote)| {
        if remote.kind != RemoteKind::Team {
            return false;
        }
        let patterns = RepoPatterns::new(&remote.repos);
        match repo {
            Some(slug) => !patterns.is_empty() && patterns.matches(slug),
            None => false,
        }
    });
    if let Some((name, remote)) = team {
        return Ok((name.clone(), remote));
    }

    let personal = config
        .remotes
        .iter()
        .find(|(_, remote)| remote.kind == RemoteKind::Personal);
    match personal {
        Some((name, remote)) => Ok((name.clone(), remote)),
        None => {
            bail!("no remote configured for sharing; add a [remotes.<name>] section to the config")
        }
    }
}

// ---------------------------------------------------------------------------
// Push
// ---------------------------------------------------------------------------

struct RemoteSync<'a> {
    db: &'a Db,
    config: &'a Config,
    opts: &'a SyncOptions,
    remote_name: &'a str,
    remote: &'a RemoteConfig,
    store: StoreClient,
    report: &'a mut RemoteSyncReport,
}

impl RemoteSync<'_> {
    /// Push notes and rule-relevant edges (team rules) for this remote.
    async fn push_rules(&mut self) -> Result<()> {
        let scope = match self.remote.kind {
            RemoteKind::Team => Some("team"),
            RemoteKind::Personal => None,
        };

        let notes_cursor = load_push_cursor(self.db, self.remote_name, "notes")?;
        let edges_cursor = load_push_cursor(self.db, self.remote_name, "edges")?;
        let notes =
            self.db
                .fetch_new_notes(notes_cursor.last_rowid, &self.config.machine_id, scope)?;
        let edges =
            self.db
                .fetch_new_edges(edges_cursor.last_rowid, &self.config.machine_id, scope)?;
        if notes.is_empty() && edges.is_empty() {
            return Ok(());
        }

        let patterns = RepoPatterns::new(&self.remote.repos);
        let repo_scoped = self.remote.kind == RemoteKind::Team && !patterns.is_empty();
        let scrubbing = self.remote.kind == RemoteKind::Team;

        let mut records = Vec::new();
        for (_, note) in &notes {
            if repo_scoped && !note_repo_allowed(&patterns, note.repo_slug.as_deref()) {
                continue;
            }
            let mut note = note.clone();
            if scrubbing {
                scrub::scrub_note(&mut note);
            }
            records.push(SegmentRecord::Note(note));
        }
        for (_, edge) in &edges {
            // Transcript-derived edges (`touched_file`, `failed_cmd`, ...) are
            // not rules. Pushing them here made every transcript ingest emit a
            // new `rules/` segment and flooded peers with rule traffic.
            if !is_rule_edge(edge) {
                continue;
            }
            if repo_scoped && !self.edge_in_scope(edge, &patterns)? {
                continue;
            }
            let mut edge = edge.clone();
            if scrubbing {
                scrub::scrub_edge(&mut edge);
            }
            records.push(SegmentRecord::Edge(edge));
        }

        let last_note_rowid = notes.last().map(|(rowid, _)| *rowid);
        let last_edge_rowid = edges.last().map(|(rowid, _)| *rowid);

        if records.is_empty() {
            // Everything was filtered out for this remote. Advance the cursors
            // so the same rows are not re-scanned on every sync.
            save_push_cursor(
                self.db,
                &notes_cursor,
                last_note_rowid.unwrap_or(notes_cursor.last_rowid),
                notes_cursor.last_seq,
            )?;
            save_push_cursor(
                self.db,
                &edges_cursor,
                last_edge_rowid.unwrap_or(edges_cursor.last_rowid),
                edges_cursor.last_seq,
            )?;
            return Ok(());
        }

        let seq = notes_cursor.last_seq.max(edges_cursor.last_seq) + 1;
        let key = rules_key(&self.config.author_id, &self.config.machine_id, seq);
        let payload = encode_segment(&records)?;
        self.store
            .put_bytes(&key, payload)
            .await
            .with_context(|| format!("uploading rules segment {key}"))?;

        self.report.pushed_segments += 1;
        self.report.pushed_rows += records.len();
        save_push_cursor(
            self.db,
            &notes_cursor,
            last_note_rowid.unwrap_or(notes_cursor.last_rowid),
            seq,
        )?;
        save_push_cursor(
            self.db,
            &edges_cursor,
            last_edge_rowid.unwrap_or(edges_cursor.last_rowid),
            seq,
        )?;
        Ok(())
    }

    /// Push sessions, messages and tool calls for this remote.
    async fn push_transcripts(&mut self) -> Result<()> {
        if self.opts.rules_only || !self.config.should_sync_transcripts(self.remote) {
            return Ok(());
        }

        let repo_filter = self.opts.repo.as_deref();
        let sessions_table = cursor_table("sessions", repo_filter);
        let messages_table = cursor_table("messages", repo_filter);
        let tool_calls_table = cursor_table("tool_calls", repo_filter);
        let sessions_cursor = load_push_cursor(self.db, self.remote_name, &sessions_table)?;
        let messages_cursor = load_push_cursor(self.db, self.remote_name, &messages_table)?;
        let tool_calls_cursor = load_push_cursor(self.db, self.remote_name, &tool_calls_table)?;

        let sessions = self.db.fetch_new_sessions(
            sessions_cursor.last_rowid,
            &self.config.machine_id,
            repo_filter,
        )?;
        let messages = self.db.fetch_new_messages(
            messages_cursor.last_rowid,
            &self.config.machine_id,
            repo_filter,
        )?;
        let tool_calls = self.db.fetch_new_tool_calls(
            tool_calls_cursor.last_rowid,
            &self.config.machine_id,
            repo_filter,
        )?;
        if sessions.is_empty() && messages.is_empty() && tool_calls.is_empty() {
            return Ok(());
        }

        // Cache every session's repo so messages and tool calls are routed to
        // the same `repo_key` as their session (falling back to the database
        // for sessions that were pushed in an earlier run).
        let mut repo_cache: HashMap<String, Option<String>> = HashMap::new();
        for (_, session) in &sessions {
            repo_cache.insert(session.id.clone(), session.repo_slug.clone());
        }

        let patterns = RepoPatterns::new(&self.remote.repos);
        let scrubbing = self.remote.kind == RemoteKind::Team;
        let mut groups: BTreeMap<String, Vec<SegmentRecord>> = BTreeMap::new();

        for (_, session) in &sessions {
            if !remote_allows_session_repo(&patterns, session.repo_slug.as_deref()) {
                continue;
            }
            let mut session = session.clone();
            if scrubbing {
                scrub::scrub_session(&mut session);
            }
            groups
                .entry(repo_key(session.repo_slug.as_deref()))
                .or_default()
                .push(SegmentRecord::Session(session));
        }
        for (_, message) in &messages {
            let repo = session_repo_slug(self.db, &mut repo_cache, &message.session_id)?;
            if !remote_allows_session_repo(&patterns, repo.as_deref()) {
                continue;
            }
            let mut message = message.clone();
            if scrubbing {
                scrub::scrub_message(&mut message);
            }
            groups
                .entry(repo_key(repo.as_deref()))
                .or_default()
                .push(SegmentRecord::Message(message));
        }
        for (_, tool_call) in &tool_calls {
            let repo = session_repo_slug(self.db, &mut repo_cache, &tool_call.session_id)?;
            if !remote_allows_session_repo(&patterns, repo.as_deref()) {
                continue;
            }
            let mut tool_call = tool_call.clone();
            if scrubbing {
                scrub::scrub_tool_call(&mut tool_call);
            }
            groups
                .entry(repo_key(repo.as_deref()))
                .or_default()
                .push(SegmentRecord::ToolCall(tool_call));
        }

        let mut seq = sessions_cursor
            .last_seq
            .max(messages_cursor.last_seq)
            .max(tool_calls_cursor.last_seq)
            + 1;
        let mut uploaded = 0usize;
        for (repo, records) in &groups {
            if records.is_empty() {
                continue;
            }
            let key = segments_key(repo, &self.config.author_id, &self.config.machine_id, seq);
            let payload = encode_segment(records)?;
            self.store
                .put_bytes(&key, payload)
                .await
                .with_context(|| format!("uploading transcript segment {key}"))?;
            seq += 1;
            uploaded += 1;
            self.report.pushed_rows += records.len();
        }
        self.report.pushed_segments += uploaded;
        let last_seq = seq - 1;

        // Cursors only move once every upload has succeeded. A repo-scoped
        // push uses `table:<repo>` keys so it never skips rows from other
        // repositories.
        save_push_cursor(
            self.db,
            &sessions_cursor,
            sessions
                .last()
                .map(|(rowid, _)| *rowid)
                .unwrap_or(sessions_cursor.last_rowid),
            last_seq,
        )?;
        save_push_cursor(
            self.db,
            &messages_cursor,
            messages
                .last()
                .map(|(rowid, _)| *rowid)
                .unwrap_or(messages_cursor.last_rowid),
            last_seq,
        )?;
        save_push_cursor(
            self.db,
            &tool_calls_cursor,
            tool_calls
                .last()
                .map(|(rowid, _)| *rowid)
                .unwrap_or(tool_calls_cursor.last_rowid),
            last_seq,
        )?;
        Ok(())
    }

    /// Resolve the repository of an id that appears at the end of an edge.
    fn resolve_edge_repo(&self, id: &str) -> Result<Option<Option<String>>> {
        if let Some(note) = self.db.get_note(id)? {
            return Ok(Some(note.repo_slug));
        }
        if let Some(session) = self.db.get_session(id)? {
            return Ok(Some(session.repo_slug));
        }
        if let Some(message) = self.db.get_message(id)? {
            return Ok(Some(
                self.db
                    .get_session(&message.session_id)?
                    .and_then(|session| session.repo_slug),
            ));
        }
        if let Some(tool_call) = self.db.get_tool_call(id)? {
            return Ok(Some(
                self.db
                    .get_session(&tool_call.session_id)?
                    .and_then(|session| session.repo_slug),
            ));
        }
        Ok(None)
    }

    /// Whether every resolvable endpoint of `edge` belongs to an allowed repo.
    fn edge_in_scope(&self, edge: &EdgeRow, patterns: &RepoPatterns) -> Result<bool> {
        let mut resolved = false;
        for id in [&edge.src_id, &edge.dst_id] {
            if let Some(repo) = self.resolve_edge_repo(id)? {
                resolved = true;
                if !remote_allows_session_repo(patterns, repo.as_deref()) {
                    return Ok(false);
                }
            }
        }
        Ok(resolved)
    }

    /// Pull rules first, then the selected transcript segments.
    async fn pull(&mut self) -> Result<()> {
        pull_prefix(
            self.db,
            self.remote_name,
            &self.store,
            &PullTarget {
                list_prefix: "rules",
                cursor_key: "rules",
                filter: KeyFilter::All,
                class: KeyClass::Segment,
            },
            self.report,
        )
        .await?;

        if self.opts.rules_only {
            return Ok(());
        }

        let filter = if let Some(repo) = self.opts.repo.as_deref() {
            KeyFilter::Repo(repo.trim_matches('/').to_string())
        } else if self.remote.kind == RemoteKind::Team && !self.opts.team {
            // Page 2 default: a team remote only brings down your own
            // transcripts until `--team` (or `--repo`) is passed.
            KeyFilter::Author(self.config.author_id.clone())
        } else {
            KeyFilter::All
        };
        let cursor_key = filter.cursor_key("segments");

        for class in [KeyClass::Segment, KeyClass::Share] {
            pull_prefix(
                self.db,
                self.remote_name,
                &self.store,
                &PullTarget {
                    list_prefix: "segments",
                    cursor_key: &cursor_key,
                    filter: filter.clone(),
                    class,
                },
                self.report,
            )
            .await?;
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Pull
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum KeyFilter {
    All,
    Repo(String),
    Author(String),
}

impl KeyFilter {
    fn matches(&self, key: &str) -> bool {
        match self {
            KeyFilter::All => true,
            KeyFilter::Repo(want) => match segment_repo_key(key) {
                Some(repo) => {
                    repo == *want
                        || repo.ends_with(&format!("/{want}"))
                        || repo.rsplit('/').next() == Some(want.as_str())
                }
                None => false,
            },
            KeyFilter::Author(author) => key.rsplit('/').nth(2) == Some(author.as_str()),
        }
    }

    fn cursor_key(&self, base: &str) -> String {
        match self {
            KeyFilter::All => base.to_string(),
            KeyFilter::Repo(repo) => format!("{base}:repo:{repo}"),
            KeyFilter::Author(author) => format!("{base}:author:{author}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyClass {
    /// Numbered append-only segments.
    Segment,
    /// Explicit `share-<session>` objects.
    Share,
}

struct PullTarget<'a> {
    list_prefix: &'a str,
    cursor_key: &'a str,
    filter: KeyFilter,
    class: KeyClass,
}

async fn pull_prefix(
    db: &Db,
    remote_name: &str,
    store: &StoreClient,
    target: &PullTarget<'_>,
    report: &mut RemoteSyncReport,
) -> Result<()> {
    // Track pull cursors per `(repo, author, machine)` stream directory so a
    // repo or machine whose key sorts alphabetically before an already-pulled
    // stream is never skipped. Share keys still get their own `#share` suffix.
    let cursor_base = match target.class {
        KeyClass::Segment => target.cursor_key.to_string(),
        KeyClass::Share => format!("{}#share", target.cursor_key),
    };

    let mut by_stream: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for key in store.list_keys(target.list_prefix).await? {
        if !key.ends_with(".ndjson.zst") {
            continue;
        }
        if is_share_key(&key) != matches!(target.class, KeyClass::Share) {
            continue;
        }
        if !target.filter.matches(&key) {
            continue;
        }
        let stream = stream_dir(&key).to_string();
        by_stream.entry(stream).or_default().push(key);
    }

    for (stream, mut keys) in by_stream {
        keys.sort();
        let stream_cursor_key = format!("{cursor_base}@{stream}");
        let last = db
            .get_pull_cursor(remote_name, &stream_cursor_key)?
            .map(|cursor| cursor.last_segment_key)
            .unwrap_or_default();

        let mut behind_missing = false;
        for key in keys {
            if key.as_str() <= last.as_str() {
                continue;
            }
            let data = match store.get_bytes(&key).await {
                Ok(data) => data,
                Err(err) => {
                    // In P2P (iroh://) remotes, a peer's metadata entry can arrive
                    // before its blob is available locally. Keep going so later
                    // segments are not permanently blocked; the stream cursor
                    // stays before this gap so the key is retried on the next pass.
                    eprintln!("tape sync: deferring unavailable segment {key}: {err:#}");
                    behind_missing = true;
                    continue;
                }
            };
            let records = decode_segment(&data)?;
            let applied = apply_records(db, &records)?;
            report.pulled_segments += 1;
            report.pulled_rows += applied;
            if !behind_missing {
                db.upsert_pull_cursor(&PullCursor {
                    remote_name: remote_name.to_string(),
                    prefix: stream_cursor_key.clone(),
                    last_segment_key: key.clone(),
                    updated_at: now_ms(),
                })?;
            }
        }
    }
    Ok(())
}

/// Directory portion of a segment key (`<prefix>/<repo>/<author>/<machine>`).
fn stream_dir(key: &str) -> &str {
    match key.rsplit_once('/') {
        Some((dir, _)) => dir,
        None => "",
    }
}

/// Apply one segment's rows in a single transaction.
///
/// Foreign-key enforcement is disabled around the transaction so a child
/// session/message that arrives before its parent (multi-machine, sub-agent
/// transcripts) can never fail the pull. Returns the number of rows that were
/// actually new (or whose tool output changed).
fn apply_records(db: &Db, records: &[SegmentRecord]) -> Result<usize> {
    let conn = db.conn();
    conn.execute_batch("PRAGMA foreign_keys = OFF;")?;

    let applied = (|| -> Result<usize> {
        let tx = conn.unchecked_transaction()?;
        let mut applied = 0usize;
        for record in records {
            match record {
                SegmentRecord::Session(row) => {
                    if db.insert_session(row)? {
                        applied += 1;
                    }
                }
                SegmentRecord::Message(row) => {
                    if db.insert_message(row)? {
                        applied += 1;
                    }
                }
                SegmentRecord::ToolCall(row) => {
                    if db.insert_tool_call(row)? {
                        applied += 1;
                    } else if let Some(output) = &row.output {
                        // Tool output often arrives in a second record; let a
                        // later segment update an already-pulled tool call.
                        if let Some(existing) = db.get_tool_call(&row.id)? {
                            let changed = existing.output.as_deref() != Some(output.as_str())
                                || existing.is_error != row.is_error;
                            if changed
                                && db.update_tool_call_result(&row.id, output, row.is_error)?
                            {
                                applied += 1;
                            }
                        }
                    }
                }
                SegmentRecord::Note(row) => {
                    if db.insert_note(row)? {
                        applied += 1;
                    }
                }
                SegmentRecord::Edge(row) => {
                    if db.insert_edge(row)? {
                        applied += 1;
                    }
                }
            }
        }
        tx.commit()?;
        Ok(applied)
    })();

    // Restore FK enforcement even when applying the segment failed.
    match conn.execute_batch("PRAGMA foreign_keys = ON;") {
        Ok(()) => applied,
        Err(err) => match applied {
            Ok(_) => Err(err.into()),
            Err(apply_err) => Err(apply_err),
        },
    }
}

// ---------------------------------------------------------------------------
// Wire format
// ---------------------------------------------------------------------------

fn encode_segment(records: &[SegmentRecord]) -> Result<Vec<u8>> {
    let mut ndjson = Vec::new();
    for record in records {
        serde_json::to_writer(&mut ndjson, record).context("serializing segment record")?;
        ndjson.push(b'\n');
    }
    zstd::encode_all(ndjson.as_slice(), ZSTD_LEVEL).context("compressing segment")
}

fn decode_segment(data: &[u8]) -> Result<Vec<SegmentRecord>> {
    let raw = zstd::decode_all(data).context("decompressing segment")?;
    let text = std::str::from_utf8(&raw).context("segment is not valid UTF-8")?;
    let mut records = Vec::new();
    for (index, line) in text.lines().enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        let record = serde_json::from_str(line)
            .with_context(|| format!("parsing segment line {}", index + 1))?;
        records.push(record);
    }
    Ok(records)
}

// ---------------------------------------------------------------------------
// Key layout
// ---------------------------------------------------------------------------

fn repo_key(repo_slug: Option<&str>) -> String {
    match repo_slug.map(str::trim).filter(|slug| !slug.is_empty()) {
        Some(slug) => slug.to_string(),
        None => GLOBAL_REPO_KEY.to_string(),
    }
}

fn rules_key(author_id: &str, machine_id: &str, seq: i64) -> String {
    format!("rules/{author_id}/{machine_id}/{seq:0SEQ_WIDTH$}.ndjson.zst")
}

fn segments_key(repo: &str, author_id: &str, machine_id: &str, seq: i64) -> String {
    format!("segments/{repo}/{author_id}/{machine_id}/{seq:0SEQ_WIDTH$}.ndjson.zst")
}

fn share_key(repo: &str, author_id: &str, machine_id: &str, session_id: &str) -> String {
    format!("segments/{repo}/{author_id}/{machine_id}/share-{session_id}.ndjson.zst")
}

fn is_share_key(key: &str) -> bool {
    key.rsplit('/')
        .next()
        .map(|file| file.starts_with("share-"))
        .unwrap_or(false)
}

/// `segments/<repo_key>/<author>/<machine>/<file>` -> `<repo_key>`.
fn segment_repo_key(key: &str) -> Option<String> {
    let rest = key.strip_prefix("segments/")?;
    let mut parts: Vec<&str> = rest.split('/').collect();
    if parts.len() < 4 {
        return None;
    }
    parts.truncate(parts.len() - 3);
    Some(parts.join("/"))
}

// ---------------------------------------------------------------------------
// Cursors, repo matching, small helpers
// ---------------------------------------------------------------------------

fn load_push_cursor(db: &Db, remote_name: &str, table_name: &str) -> Result<PushCursor> {
    Ok(db
        .get_push_cursor(remote_name, table_name)?
        .unwrap_or_else(|| PushCursor {
            remote_name: remote_name.to_string(),
            table_name: table_name.to_string(),
            last_rowid: 0,
            last_seq: 0,
            updated_at: 0,
        }))
}

fn save_push_cursor(db: &Db, cursor: &PushCursor, last_rowid: i64, last_seq: i64) -> Result<()> {
    db.upsert_push_cursor(&PushCursor {
        remote_name: cursor.remote_name.clone(),
        table_name: cursor.table_name.clone(),
        last_rowid,
        last_seq,
        updated_at: now_ms(),
    })
}

fn cursor_table(base: &str, repo: Option<&str>) -> String {
    match repo {
        Some(repo) => format!("{base}:{repo}"),
        None => base.to_string(),
    }
}

fn session_repo_slug(
    db: &Db,
    cache: &mut HashMap<String, Option<String>>,
    session_id: &str,
) -> Result<Option<String>> {
    if let Some(repo) = cache.get(session_id) {
        return Ok(repo.clone());
    }
    let repo = db
        .get_session(session_id)?
        .and_then(|session| session.repo_slug);
    cache.insert(session_id.to_string(), repo.clone());
    Ok(repo)
}

/// Glob matcher for `RemoteConfig::repos`.
struct RepoPatterns {
    matchers: Vec<globset::GlobMatcher>,
    raw: Vec<String>,
}

impl RepoPatterns {
    fn new(patterns: &[String]) -> Self {
        let mut matchers = Vec::new();
        for pattern in patterns {
            if let Ok(glob) = globset::Glob::new(pattern) {
                matchers.push(glob.compile_matcher());
            }
        }
        Self {
            matchers,
            raw: patterns.to_vec(),
        }
    }

    fn is_empty(&self) -> bool {
        self.raw.is_empty()
    }

    fn matches(&self, slug: &str) -> bool {
        self.matchers.iter().any(|matcher| matcher.is_match(slug))
            || self.raw.iter().any(|pattern| pattern == slug)
    }

    /// Match a full slug or a short trailing name (`repo` matches
    /// `github.com/org/repo`).
    fn matches_repo_or_short(&self, repo: &str) -> bool {
        self.matches(repo)
            || self
                .raw
                .iter()
                .any(|pattern| pattern.ends_with(&format!("/{repo}")))
    }
}

fn note_repo_allowed(patterns: &RepoPatterns, repo_slug: Option<&str>) -> bool {
    if patterns.is_empty() {
        return true;
    }
    match repo_slug {
        None => true,
        Some(slug) => patterns.matches(slug),
    }
}

fn remote_allows_session_repo(patterns: &RepoPatterns, repo_slug: Option<&str>) -> bool {
    if patterns.is_empty() {
        return true;
    }
    match repo_slug {
        Some(slug) => patterns.matches(slug),
        None => false,
    }
}

fn is_rule_edge(edge: &EdgeRow) -> bool {
    edge.rel == REL_APPLIES_TO_GLOB
        || edge.rel == REL_APPLIES_TO_TOOL
        || edge.rel == REL_LINKED_COMMIT
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::HarnessPaths;
    use crate::db::{ListSessionsFilter, SearchFilter};
    use serde_json::json;
    use std::path::Path;
    use tempfile::TempDir;

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime")
    }

    fn config_for(
        dir: &Path,
        machine: &str,
        author: &str,
        remotes: Vec<(&str, RemoteConfig)>,
    ) -> Config {
        Config {
            author_id: author.to_string(),
            machine_id: machine.to_string(),
            db_path: dir.join("tape.db"),
            ingest: Default::default(),
            harness_paths: HarnessPaths::default(),
            remotes: remotes
                .into_iter()
                .map(|(name, remote)| (name.to_string(), remote))
                .collect(),
        }
    }

    fn file_remote(root: &Path, kind: RemoteKind) -> RemoteConfig {
        RemoteConfig {
            kind,
            endpoint: Some(format!("file://{}", root.display())),
            ..Default::default()
        }
    }

    fn session_row(id: &str, machine: &str, repo: Option<&str>) -> SessionRow {
        SessionRow {
            id: id.to_string(),
            parent_session_id: None,
            root_session_id: None,
            parent_tool_call_id: None,
            agent_name: None,
            harness: "pi".to_string(),
            native_id: Some(format!("native-{id}")),
            repo_slug: repo.map(str::to_string),
            project_path: "/tmp/tape".to_string(),
            git_branch: Some("main".to_string()),
            author_id: "alice".to_string(),
            machine_id: machine.to_string(),
            started_at: 1_700_000_000_000,
            meta: Some(json!({"source": "test"})),
            first_user_preview: None,
        }
    }

    fn message_row(id: &str, session_id: &str, machine: &str, content: &str) -> MessageRow {
        MessageRow {
            id: id.to_string(),
            session_id: session_id.to_string(),
            parent_id: None,
            role: "user".to_string(),
            content: content.to_string(),
            author_id: "alice".to_string(),
            machine_id: machine.to_string(),
            timestamp: 1_700_000_000_100,
            meta: None,
        }
    }

    fn tool_call_row(id: &str, session_id: &str, message_id: &str, machine: &str) -> ToolCallRow {
        ToolCallRow {
            id: id.to_string(),
            session_id: session_id.to_string(),
            message_id: message_id.to_string(),
            name: "bash".to_string(),
            args: json!({"command": "cargo test"}),
            output: Some("all green".to_string()),
            is_error: false,
            author_id: "alice".to_string(),
            machine_id: machine.to_string(),
            timestamp: 1_700_000_000_200,
        }
    }

    fn note_row(
        id: &str,
        scope: &str,
        repo: Option<&str>,
        machine: &str,
        content: &str,
    ) -> NoteRow {
        NoteRow {
            id: id.to_string(),
            content: content.to_string(),
            scope: scope.to_string(),
            repo_slug: repo.map(str::to_string),
            source_msg_id: None,
            supersedes_id: None,
            is_tombstone: false,
            author_id: "alice".to_string(),
            machine_id: machine.to_string(),
            created_at: 1_700_000_000_300,
            expires_at: None,
        }
    }

    fn edge_row(id: &str, src: &str, dst: &str, scope: &str, machine: &str) -> EdgeRow {
        EdgeRow {
            id: id.to_string(),
            src_id: src.to_string(),
            rel: REL_APPLIES_TO_GLOB.to_string(),
            dst_id: dst.to_string(),
            scope: scope.to_string(),
            author_id: "alice".to_string(),
            machine_id: machine.to_string(),
            created_at: 1_700_000_000_400,
        }
    }

    fn push_only() -> SyncOptions {
        SyncOptions {
            push: true,
            ..Default::default()
        }
    }

    fn pull_only() -> SyncOptions {
        SyncOptions {
            pull: true,
            ..Default::default()
        }
    }

    fn read_all_records(store: &StoreClient, prefix: &str) -> Vec<SegmentRecord> {
        let rt = runtime();
        rt.block_on(async {
            let keys = store.list_keys(prefix).await.unwrap();
            let mut records = Vec::new();
            for key in keys {
                let data = store.get_bytes(&key).await.unwrap();
                records.extend(decode_segment(&data).unwrap());
            }
            records
        })
    }

    fn note_contents(records: &[SegmentRecord]) -> Vec<String> {
        records
            .iter()
            .filter_map(|record| match record {
                SegmentRecord::Note(note) => Some(note.content.clone()),
                _ => None,
            })
            .collect()
    }

    fn message_contents(records: &[SegmentRecord]) -> Vec<String> {
        records
            .iter()
            .filter_map(|record| match record {
                SegmentRecord::Message(message) => Some(message.content.clone()),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn two_machine_round_trip_and_idempotent_repull() {
        let tmp = TempDir::new().unwrap();
        let remote = file_remote(&tmp.path().join("remote"), RemoteKind::Personal);

        let dir_a = tmp.path().join("a");
        std::fs::create_dir_all(&dir_a).unwrap();
        let config_a = config_for(
            &dir_a,
            "machine-a",
            "alice",
            vec![("personal", remote.clone())],
        );
        let db_a = Db::open(&config_a.db_path).unwrap();

        let session = session_row("s-1", "machine-a", Some("github.com/acme/tape"));
        let m1 = message_row("m-1", &session.id, "machine-a", "how do I run the tests");
        let m2 = message_row(
            "m-2",
            &session.id,
            "machine-a",
            "cargo test runs everything",
        );
        let tc = tool_call_row("tc-1", &session.id, &m2.id, "machine-a");
        let note = note_row(
            "n-1",
            "personal",
            Some("github.com/acme/tape"),
            "machine-a",
            "always run cargo test before pushing",
        );
        let edge = edge_row("e-1", &note.id, &m1.id, "personal", "machine-a");

        assert!(db_a.insert_session(&session).unwrap());
        assert!(db_a.insert_message(&m1).unwrap());
        assert!(db_a.insert_message(&m2).unwrap());
        assert!(db_a.insert_tool_call(&tc).unwrap());
        assert!(db_a.insert_note(&note).unwrap());
        assert!(db_a.insert_edge(&edge).unwrap());

        let reports = run_remote_sync(&db_a, &config_a, &push_only()).unwrap();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].remote, "personal");
        assert_eq!(reports[0].pushed_segments, 2, "rules + transcripts");
        assert_eq!(reports[0].pushed_rows, 6);

        let dir_b = tmp.path().join("b");
        std::fs::create_dir_all(&dir_b).unwrap();
        let config_b = config_for(
            &dir_b,
            "machine-b",
            "bob",
            vec![("personal", remote.clone())],
        );
        let db_b = Db::open(&config_b.db_path).unwrap();

        let reports = run_remote_sync(&db_b, &config_b, &pull_only()).unwrap();
        assert_eq!(reports[0].pulled_segments, 2);
        assert_eq!(reports[0].pulled_rows, 6);

        assert!(db_b.get_session(&session.id).unwrap().is_some());
        assert_eq!(db_b.messages_for_session(&session.id).unwrap().len(), 2);
        let tool_calls = db_b.tool_calls_for_session(&session.id).unwrap();
        assert_eq!(tool_calls.len(), 1);
        assert_eq!(tool_calls[0].output.as_deref(), Some("all green"));
        assert_eq!(db_b.get_edges_for_src(&note.id).unwrap().len(), 1);
        assert_eq!(
            db_b.list_active_notes(Some("github.com/acme/tape"))
                .unwrap()
                .len(),
            1
        );
        let hits = db_b
            .search(&SearchFilter {
                query: "cargo".to_string(),
                ..Default::default()
            })
            .unwrap();
        assert!(!hits.is_empty(), "FTS search should find pulled content");

        // Re-running with intact cursors downloads nothing.
        let reports = run_remote_sync(&db_b, &config_b, &pull_only()).unwrap();
        assert_eq!(reports[0].pulled_segments, 0);
        assert_eq!(reports[0].pulled_rows, 0);

        // Even with cursors wiped, applying the same segments is idempotent.
        db_b.conn().execute("DELETE FROM pull_cursors", []).unwrap();
        let reports = run_remote_sync(&db_b, &config_b, &pull_only()).unwrap();
        assert_eq!(reports[0].pulled_segments, 2);
        assert_eq!(reports[0].pulled_rows, 0, "re-pull must not duplicate rows");
    }

    #[test]
    fn out_of_order_child_segment_pull_succeeds() {
        let tmp = TempDir::new().unwrap();
        let remote = file_remote(&tmp.path().join("remote"), RemoteKind::Personal);
        let store = StoreClient::from_remote(&remote).unwrap();
        let rt = runtime();

        let mut child = session_row("child", "machine-a", Some("github.com/acme/tape"));
        child.parent_session_id = Some("parent".to_string());
        child.root_session_id = Some("parent".to_string());
        let mut parent = session_row("parent", "machine-a", Some("github.com/acme/tape"));
        parent.agent_name = Some("sub-agent".to_string());
        let child_message = message_row("m-child", "child", "machine-a", "child speaks first");
        let child_tool_call = tool_call_row("tc-child", "child", &child_message.id, "machine-a");

        // Segment 1 references a parent session that does not exist yet.
        let first = encode_segment(&[
            SegmentRecord::Message(child_message.clone()),
            SegmentRecord::Session(child.clone()),
            SegmentRecord::ToolCall(child_tool_call.clone()),
        ])
        .unwrap();
        let second = encode_segment(&[SegmentRecord::Session(parent.clone())]).unwrap();

        rt.block_on(async {
            store
                .put_bytes(
                    &segments_key("github.com/acme/tape", "alice", "machine-a", 1),
                    first,
                )
                .await
                .unwrap();
            store
                .put_bytes(
                    &segments_key("github.com/acme/tape", "alice", "machine-a", 2),
                    second,
                )
                .await
                .unwrap();
        });

        let dir_b = tmp.path().join("b");
        std::fs::create_dir_all(&dir_b).unwrap();
        let config_b = config_for(&dir_b, "machine-b", "bob", vec![("personal", remote)]);
        let db_b = Db::open(&config_b.db_path).unwrap();

        let reports = run_remote_sync(&db_b, &config_b, &pull_only()).unwrap();
        assert_eq!(reports[0].pulled_rows, 4);
        assert!(db_b.get_session("child").unwrap().is_some());
        assert!(db_b.get_session("parent").unwrap().is_some());
        assert_eq!(db_b.messages_for_session("child").unwrap().len(), 1);
        assert_eq!(db_b.tool_calls_for_session("child").unwrap().len(), 1);
    }

    #[test]
    fn rules_only_pull_skips_segments() {
        let tmp = TempDir::new().unwrap();
        let remote = file_remote(&tmp.path().join("remote"), RemoteKind::Personal);

        let dir_a = tmp.path().join("a");
        std::fs::create_dir_all(&dir_a).unwrap();
        let config_a = config_for(
            &dir_a,
            "machine-a",
            "alice",
            vec![("personal", remote.clone())],
        );
        let db_a = Db::open(&config_a.db_path).unwrap();
        let session = session_row("s-1", "machine-a", Some("github.com/acme/tape"));
        let note = note_row("n-1", "personal", None, "machine-a", "shared rule");
        db_a.insert_session(&session).unwrap();
        db_a.insert_message(&message_row("m-1", &session.id, "machine-a", "hello"))
            .unwrap();
        db_a.insert_note(&note).unwrap();
        run_remote_sync(&db_a, &config_a, &push_only()).unwrap();

        let dir_b = tmp.path().join("b");
        std::fs::create_dir_all(&dir_b).unwrap();
        let config_b = config_for(&dir_b, "machine-b", "bob", vec![("personal", remote)]);
        let db_b = Db::open(&config_b.db_path).unwrap();

        let opts = SyncOptions {
            rules_only: true,
            ..Default::default()
        };
        let reports = run_remote_sync(&db_b, &config_b, &opts).unwrap();
        assert_eq!(reports[0].pulled_segments, 1, "rules only");
        assert_eq!(reports[0].pulled_rows, 1);
        assert_eq!(db_b.list_active_notes(None).unwrap().len(), 1);
        assert!(
            db_b.list_sessions(&ListSessionsFilter::default())
                .unwrap()
                .is_empty(),
            "rules-only must not download transcripts"
        );
    }

    #[test]
    fn repo_scoped_pull_only_downloads_requested_repo() {
        let tmp = TempDir::new().unwrap();
        let remote = file_remote(&tmp.path().join("remote"), RemoteKind::Personal);

        let dir_a = tmp.path().join("a");
        std::fs::create_dir_all(&dir_a).unwrap();
        let config_a = config_for(
            &dir_a,
            "machine-a",
            "alice",
            vec![("personal", remote.clone())],
        );
        let db_a = Db::open(&config_a.db_path).unwrap();
        let one = session_row("s-one", "machine-a", Some("github.com/acme/one"));
        let two = session_row("s-two", "machine-a", Some("github.com/acme/two"));
        db_a.insert_session(&one).unwrap();
        db_a.insert_session(&two).unwrap();
        db_a.insert_message(&message_row("m-one", &one.id, "machine-a", "in repo one"))
            .unwrap();
        db_a.insert_message(&message_row("m-two", &two.id, "machine-a", "in repo two"))
            .unwrap();
        run_remote_sync(&db_a, &config_a, &push_only()).unwrap();

        let dir_b = tmp.path().join("b");
        std::fs::create_dir_all(&dir_b).unwrap();
        let config_b = config_for(&dir_b, "machine-b", "bob", vec![("personal", remote)]);
        let db_b = Db::open(&config_b.db_path).unwrap();

        let opts = SyncOptions {
            pull: true,
            repo: Some("one".to_string()),
            ..Default::default()
        };
        let reports = run_remote_sync(&db_b, &config_b, &opts).unwrap();
        assert_eq!(reports[0].pulled_segments, 1);
        assert!(db_b.get_session("s-one").unwrap().is_some());
        assert!(db_b.get_session("s-two").unwrap().is_none());
        assert!(db_b.get_message("m-one").unwrap().is_some());
        assert!(db_b.get_message("m-two").unwrap().is_none());
    }

    #[test]
    fn team_remote_gets_team_rules_only_by_default() {
        let tmp = TempDir::new().unwrap();
        let personal_remote = file_remote(&tmp.path().join("personal"), RemoteKind::Personal);
        let mut team_remote = file_remote(&tmp.path().join("team"), RemoteKind::Team);
        team_remote.repos = vec!["github.com/acme/team".to_string()];

        let dir = tmp.path().join("a");
        std::fs::create_dir_all(&dir).unwrap();
        let config = config_for(
            &dir,
            "machine-a",
            "alice",
            vec![
                ("personal", personal_remote.clone()),
                ("team", team_remote.clone()),
            ],
        );
        let db = Db::open(&config.db_path).unwrap();

        let personal_note = note_row(
            "n-personal",
            "personal",
            None,
            "machine-a",
            "my private note",
        );
        let team_note = note_row(
            "n-team",
            "team",
            Some("github.com/acme/team"),
            "machine-a",
            "team rule: use nextest",
        );
        let team_session = session_row("s-team", "machine-a", Some("github.com/acme/team"));
        let other_session = session_row("s-other", "machine-a", Some("github.com/acme/other"));
        db.insert_note(&personal_note).unwrap();
        db.insert_note(&team_note).unwrap();
        db.insert_session(&team_session).unwrap();
        db.insert_session(&other_session).unwrap();
        db.insert_message(&message_row(
            "m-team",
            &team_session.id,
            "machine-a",
            "deploy with AKIAIOSFODNN7EXAMPLE",
        ))
        .unwrap();
        db.insert_message(&message_row(
            "m-other",
            &other_session.id,
            "machine-a",
            "other repo secret sk_live_4eC39HqLyjWDarjtT1zdp7dc",
        ))
        .unwrap();

        run_remote_sync(&db, &config, &push_only()).unwrap();

        // Team bucket: rules only (sync_transcripts defaults to false).
        let team_store = StoreClient::from_remote(&team_remote).unwrap();
        let team_keys = runtime().block_on(team_store.list_keys("")).unwrap();
        assert!(!team_keys.is_empty());
        assert!(
            team_keys.iter().all(|key| key.starts_with("rules/")),
            "team remote must not receive transcripts: {team_keys:?}"
        );
        let team_records = read_all_records(&team_store, "rules");
        let contents = note_contents(&team_records);
        assert!(contents.iter().any(|content| content.contains("nextest")));
        assert!(
            !contents
                .iter()
                .any(|content| content.contains("private note")),
            "personal notes must never reach a team remote"
        );

        // Personal bucket: both notes and both repos' transcripts.
        let personal_store = StoreClient::from_remote(&personal_remote).unwrap();
        let personal_keys = runtime().block_on(personal_store.list_keys("")).unwrap();
        assert!(personal_keys
            .iter()
            .any(|key| key.starts_with("segments/github.com/acme/team/")));
        assert!(personal_keys
            .iter()
            .any(|key| key.starts_with("segments/github.com/acme/other/")));
        let personal_notes = note_contents(&read_all_records(&personal_store, "rules"));
        assert_eq!(personal_notes.len(), 2);
    }

    #[test]
    fn team_remote_with_transcripts_filters_repos_and_scrubs_secrets() {
        let tmp = TempDir::new().unwrap();
        let mut team_remote = file_remote(&tmp.path().join("team"), RemoteKind::Team);
        team_remote.repos = vec!["github.com/acme/team".to_string()];
        team_remote.sync_transcripts = Some(true);

        let dir = tmp.path().join("a");
        std::fs::create_dir_all(&dir).unwrap();
        let config = config_for(
            &dir,
            "machine-a",
            "alice",
            vec![("team", team_remote.clone())],
        );
        let db = Db::open(&config.db_path).unwrap();

        let team_session = session_row("s-team", "machine-a", Some("github.com/acme/team"));
        let other_session = session_row("s-other", "machine-a", Some("github.com/acme/other"));
        db.insert_session(&team_session).unwrap();
        db.insert_session(&other_session).unwrap();
        db.insert_message(&message_row(
            "m-team",
            &team_session.id,
            "machine-a",
            "deploy with AKIAIOSFODNN7EXAMPLE",
        ))
        .unwrap();
        db.insert_message(&message_row(
            "m-other",
            &other_session.id,
            "machine-a",
            "other repo secret sk_live_4eC39HqLyjWDarjtT1zdp7dc",
        ))
        .unwrap();
        run_remote_sync(&db, &config, &push_only()).unwrap();

        let store = StoreClient::from_remote(&team_remote).unwrap();
        let keys = runtime().block_on(store.list_keys("segments")).unwrap();
        assert_eq!(keys.len(), 1, "only the matching repo is pushed: {keys:?}");
        assert!(keys[0].starts_with("segments/github.com/acme/team/"));

        let records = read_all_records(&store, "segments");
        let contents = message_contents(&records);
        assert_eq!(contents.len(), 1);
        assert!(
            contents[0].contains("[REDACTED:aws_key]"),
            "{}",
            contents[0]
        );
        assert!(!contents[0].contains("AKIAIOSFODNN7EXAMPLE"));
        assert!(
            !contents.iter().any(|content| content.contains("sk_live_")),
            "other repo transcripts must not leak into the team bucket"
        );
    }

    #[test]
    fn share_session_scrubs_and_is_pulled_by_another_machine() {
        let tmp = TempDir::new().unwrap();
        let mut team_remote = file_remote(&tmp.path().join("team"), RemoteKind::Team);
        team_remote.repos = vec!["github.com/acme/team".to_string()];

        let dir_a = tmp.path().join("a");
        std::fs::create_dir_all(&dir_a).unwrap();
        let config_a = config_for(
            &dir_a,
            "machine-a",
            "alice",
            vec![("team", team_remote.clone())],
        );
        let db_a = Db::open(&config_a.db_path).unwrap();

        let session = session_row("s-share", "machine-a", Some("github.com/acme/team"));
        let message = message_row(
            "m-share",
            &session.id,
            "machine-a",
            "my token is ghp_abcdefghijklmnopqrstuvwxyz0123456789",
        );
        db_a.insert_session(&session).unwrap();
        db_a.insert_message(&message).unwrap();

        let report = share_session(&db_a, &config_a, &session.id, Some("team")).unwrap();
        assert_eq!(report.remote, "team");
        assert_eq!(report.pushed_segments, 1);
        assert_eq!(report.pushed_rows, 2);

        let store = StoreClient::from_remote(&team_remote).unwrap();
        let keys = runtime().block_on(store.list_keys("segments")).unwrap();
        assert_eq!(keys.len(), 1);
        assert!(
            keys[0].ends_with(&format!("share-{}.ndjson.zst", session.id)),
            "unexpected share key {}",
            keys[0]
        );
        let records = read_all_records(&store, "segments");
        let contents = message_contents(&records);
        assert!(
            contents[0].contains("[REDACTED:github_token]"),
            "{}",
            contents[0]
        );
        assert!(!contents[0].contains("ghp_abcdefghijklmnopqrstuvwxyz0123456789"));

        let dir_b = tmp.path().join("b");
        std::fs::create_dir_all(&dir_b).unwrap();
        let config_b = config_for(&dir_b, "machine-b", "bob", vec![("team", team_remote)]);
        let db_b = Db::open(&config_b.db_path).unwrap();
        let opts = SyncOptions {
            pull: true,
            team: true,
            ..Default::default()
        };
        let reports = run_remote_sync(&db_b, &config_b, &opts).unwrap();
        assert_eq!(reports[0].pulled_segments, 1);
        assert_eq!(reports[0].pulled_rows, 2);

        assert!(db_b.get_session(&session.id).unwrap().is_some());
        let pulled = db_b.get_message(&message.id).unwrap().unwrap();
        assert!(pulled.content.contains("[REDACTED:github_token]"));
        assert!(!pulled
            .content
            .contains("ghp_abcdefghijklmnopqrstuvwxyz0123456789"));
    }

    #[test]
    fn share_session_resolves_id_prefixes() {
        let tmp = TempDir::new().unwrap();
        let remote = file_remote(&tmp.path().join("remote"), RemoteKind::Personal);
        let dir = tmp.path().join("a");
        std::fs::create_dir_all(&dir).unwrap();
        let config = config_for(&dir, "machine-a", "alice", vec![("personal", remote)]);
        let db = Db::open(&config.db_path).unwrap();
        let session = session_row("abcdef01-2345-6789-abcd-ef0123456789", "machine-a", None);
        db.insert_session(&session).unwrap();

        let report = share_session(&db, &config, "abcdef01", None).unwrap();
        assert_eq!(report.remote, "personal");
        assert_eq!(report.pushed_rows, 1);
    }

    #[test]
    fn repo_filtered_push_does_not_skip_other_repos() {
        let tmp = TempDir::new().unwrap();
        let remote = file_remote(&tmp.path().join("remote"), RemoteKind::Personal);
        let dir = tmp.path().join("a");
        std::fs::create_dir_all(&dir).unwrap();
        let config = config_for(&dir, "machine-a", "alice", vec![("personal", remote)]);
        let db = Db::open(&config.db_path).unwrap();

        let one = session_row("s-one", "machine-a", Some("github.com/acme/one"));
        let two = session_row("s-two", "machine-a", Some("github.com/acme/two"));
        db.insert_session(&one).unwrap();
        db.insert_session(&two).unwrap();

        let opts = SyncOptions {
            push: true,
            repo: Some("one".to_string()),
            ..Default::default()
        };
        run_remote_sync(&db, &config, &opts).unwrap();
        // The unscoped cursor is untouched, so a full push still sees both.
        let reports = run_remote_sync(&db, &config, &push_only()).unwrap();
        assert_eq!(reports[0].pushed_rows, 2);
    }

    #[test]
    fn rules_push_only_includes_rule_relevant_edges() {
        let tmp = TempDir::new().unwrap();
        let remote = file_remote(&tmp.path().join("remote"), RemoteKind::Personal);
        let dir = tmp.path().join("a");
        std::fs::create_dir_all(&dir).unwrap();
        let config = config_for(
            &dir,
            "machine-a",
            "alice",
            vec![("personal", remote.clone())],
        );
        let db = Db::open(&config.db_path).unwrap();

        let session = session_row("s-rules", "machine-a", Some("github.com/acme/tape"));
        db.insert_session(&session).unwrap();
        let note = note_row("n-rule", "personal", None, "machine-a", "keep it lean");
        db.insert_note(&note).unwrap();
        let rule_edge = EdgeRow {
            id: "e-rule-glob".to_string(),
            src_id: note.id.clone(),
            rel: REL_APPLIES_TO_GLOB.to_string(),
            dst_id: "src/**".to_string(),
            scope: "personal".to_string(),
            author_id: "alice".to_string(),
            machine_id: "machine-a".to_string(),
            created_at: 1_700_000_000_500,
        };
        let transcript_edge = EdgeRow {
            id: "e-touched".to_string(),
            src_id: session.id.clone(),
            rel: "touched_file".to_string(),
            dst_id: "src/lib.rs".to_string(),
            scope: "personal".to_string(),
            author_id: "alice".to_string(),
            machine_id: "machine-a".to_string(),
            created_at: 1_700_000_000_501,
        };
        let failed_edge = EdgeRow {
            id: "e-failed".to_string(),
            src_id: session.id.clone(),
            rel: "failed_cmd".to_string(),
            dst_id: "cargo test".to_string(),
            scope: "personal".to_string(),
            author_id: "alice".to_string(),
            machine_id: "machine-a".to_string(),
            created_at: 1_700_000_000_502,
        };
        db.insert_edge(&rule_edge).unwrap();
        db.insert_edge(&transcript_edge).unwrap();
        db.insert_edge(&failed_edge).unwrap();

        run_remote_sync(&db, &config, &push_only()).unwrap();
        let store = StoreClient::from_remote(&remote).unwrap();
        let rule_keys = runtime().block_on(store.list_keys("rules")).unwrap();
        assert_eq!(
            rule_keys.len(),
            1,
            "one rules segment expected: {rule_keys:?}"
        );
        let records = read_all_records(&store, "rules");
        assert_eq!(note_contents(&records), vec!["keep it lean".to_string()]);
        let edge_rels: Vec<&str> = records
            .iter()
            .filter_map(|record| match record {
                SegmentRecord::Edge(edge) => Some(edge.rel.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(edge_rels, vec![REL_APPLIES_TO_GLOB]);
        assert!(!edge_rels.contains(&"touched_file"));
        assert!(!edge_rels.contains(&"failed_cmd"));

        // The cursor advanced past the filtered edges: a later note is pushed.
        let note2 = note_row("n-rule-2", "personal", None, "machine-a", "second rule");
        db.insert_note(&note2).unwrap();
        run_remote_sync(&db, &config, &push_only()).unwrap();
        let rule_keys = runtime().block_on(store.list_keys("rules")).unwrap();
        assert_eq!(rule_keys.len(), 2);
        let notes = note_contents(&read_all_records(&store, "rules"));
        assert_eq!(
            notes,
            vec!["keep it lean".to_string(), "second rule".to_string()]
        );
    }
}
