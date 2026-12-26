//! Background Iroh sync daemon (`tape daemon`) and local Unix-socket IPC.
//!
//! Because `iroh-docs` and `iroh-blobs` hold exclusive file locks on
//! `docs.redb` and `blobs/`, only one process should open `<db_dir>/iroh/` at
//! a time. `tape daemon` owns that node, stays connected to teammates over
//! QUIC/gossip, and serves a lightweight newline-delimited JSON protocol over
//! `<db_dir>/iroh/daemon.sock` so `tape sync`, `tape share`, and
//! `tape remote init-iroh` can talk to the live node without lock contention.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use futures::TryStreamExt;
use iroh::protocol::Router;
use iroh::EndpointId;
use iroh_blobs::store::fs::FsStore;
use iroh_docs::api::protocol::{AddrInfoOptions, ShareMode};
use iroh_docs::api::Doc;
use iroh_docs::engine::LiveEvent;
use iroh_docs::protocol::Docs;
use iroh_docs::store::Query;
use iroh_docs::{AuthorId, DocTicket, NamespaceId};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{watch, Mutex, Notify};

use crate::adapters;
use crate::config::Config;
use crate::db::Db;
use crate::sync::iroh_store::{
    default_iroh_dir, endpoint_ids, fetch_blob_with_fallback, register_node_addrs, spawn_node,
};
use crate::sync::{run_remote_sync, SyncOptions};

/// Default periodic sync interval for `tape daemon`.
pub const DEFAULT_SYNC_INTERVAL_SECS: u64 = 30;

/// Path to the daemon's Unix domain socket inside the Iroh data directory.
pub fn daemon_socket_path(data_dir: &Path) -> PathBuf {
    data_dir.join("daemon.sock")
}

// ---------------------------------------------------------------------------
// IPC protocol
// ---------------------------------------------------------------------------

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum DaemonRequest {
    Ping,
    InitDoc,
    PutBytes {
        ticket: String,
        key: String,
        data: Vec<u8>,
    },
    GetBytes {
        ticket: String,
        key: String,
    },
    ListKeys {
        ticket: String,
        prefix: String,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum DaemonResponse {
    Ok,
    Endpoint { endpoint: String },
    Bytes { data: Vec<u8> },
    Keys { keys: Vec<String> },
    Error { message: String },
}

// ---------------------------------------------------------------------------
// IPC Client
// ---------------------------------------------------------------------------

/// Client that forwards `IrohStore` operations to a running `tape daemon`.
#[derive(Debug, Clone)]
pub struct DaemonClient {
    socket_path: PathBuf,
    ticket: String,
}

impl DaemonClient {
    /// Try to connect to a running daemon at `data_dir/daemon.sock`.
    /// Returns `Ok(None)` if no daemon is listening.
    pub async fn try_connect(data_dir: &Path, ticket: &str) -> Result<Option<Self>> {
        let socket_path = daemon_socket_path(data_dir);
        if !socket_path.exists() {
            return Ok(None);
        }
        match send_request(&socket_path, &DaemonRequest::Ping).await {
            Ok(DaemonResponse::Ok) => Ok(Some(Self {
                socket_path,
                ticket: ticket.to_string(),
            })),
            _ => Ok(None),
        }
    }

    /// Ask a running daemon to create a new `iroh-docs` namespace.
    /// Returns `Ok(None)` if no daemon is listening.
    pub async fn try_init_doc(data_dir: &Path) -> Result<Option<String>> {
        let socket_path = daemon_socket_path(data_dir);
        if !socket_path.exists() {
            return Ok(None);
        }
        match send_request(&socket_path, &DaemonRequest::InitDoc).await {
            Ok(DaemonResponse::Endpoint { endpoint }) => Ok(Some(endpoint)),
            Ok(DaemonResponse::Error { message }) => bail!("{message}"),
            Ok(_) => bail!("unexpected response from tape daemon"),
            Err(_) => Ok(None),
        }
    }

    pub async fn put_bytes(&self, full_key: &str, data: Vec<u8>) -> Result<()> {
        match send_request(
            &self.socket_path,
            &DaemonRequest::PutBytes {
                ticket: self.ticket.clone(),
                key: full_key.to_string(),
                data,
            },
        )
        .await?
        {
            DaemonResponse::Ok => Ok(()),
            DaemonResponse::Error { message } => bail!("{message}"),
            _ => bail!("unexpected response from tape daemon"),
        }
    }

    pub async fn get_bytes(&self, full_key: &str) -> Result<Vec<u8>> {
        match send_request(
            &self.socket_path,
            &DaemonRequest::GetBytes {
                ticket: self.ticket.clone(),
                key: full_key.to_string(),
            },
        )
        .await?
        {
            DaemonResponse::Bytes { data } => Ok(data),
            DaemonResponse::Error { message } => bail!("{message}"),
            _ => bail!("unexpected response from tape daemon"),
        }
    }

    pub async fn list_keys(&self, full_prefix: &str) -> Result<Vec<String>> {
        match send_request(
            &self.socket_path,
            &DaemonRequest::ListKeys {
                ticket: self.ticket.clone(),
                prefix: full_prefix.to_string(),
            },
        )
        .await?
        {
            DaemonResponse::Keys { keys } => Ok(keys),
            DaemonResponse::Error { message } => bail!("{message}"),
            _ => bail!("unexpected response from tape daemon"),
        }
    }
}

async fn send_request(socket_path: &Path, req: &DaemonRequest) -> Result<DaemonResponse> {
    let stream = UnixStream::connect(socket_path)
        .await
        .with_context(|| format!("connecting to tape daemon at {}", socket_path.display()))?;
    let (read_half, mut write_half) = stream.into_split();
    let mut line = serde_json::to_string(req)?;
    line.push('\n');
    write_half.write_all(line.as_bytes()).await?;
    write_half.flush().await?;

    let mut reader = BufReader::new(read_half);
    let mut resp_line = String::new();
    let n = reader.read_line(&mut resp_line).await?;
    if n == 0 {
        bail!("tape daemon closed connection without responding");
    }
    let resp: DaemonResponse =
        serde_json::from_str(&resp_line).context("decoding response from tape daemon")?;
    Ok(resp)
}

/// Check whether a daemon is currently listening for `db_path`.
pub async fn is_daemon_running(db_path: &Path) -> bool {
    let data_dir = default_iroh_dir(db_path);
    let socket_path = daemon_socket_path(&data_dir);
    if !socket_path.exists() {
        return false;
    }
    matches!(
        send_request(&socket_path, &DaemonRequest::Ping).await,
        Ok(DaemonResponse::Ok)
    )
}

// ---------------------------------------------------------------------------
// Daemon Server
// ---------------------------------------------------------------------------

struct DaemonState {
    router: Router,
    blobs: FsStore,
    docs: Docs,
    author: AuthorId,
    open_docs: Mutex<HashMap<NamespaceId, (Doc, Vec<EndpointId>)>>,
}

impl DaemonState {
    async fn open_or_import(&self, ticket_str: &str) -> Result<(Doc, Vec<EndpointId>)> {
        let raw = ticket_str
            .strip_prefix("iroh://")
            .unwrap_or(ticket_str)
            .trim();
        let ticket =
            DocTicket::from_str(raw).map_err(|err| anyhow!("invalid iroh doc ticket: {err}"))?;
        let ns = ticket.capability.id();
        let mut map = self.open_docs.lock().await;
        if let Some((doc, providers)) = map.get(&ns) {
            return Ok((doc.clone(), providers.clone()));
        }
        let providers = endpoint_ids(&ticket.nodes);
        register_node_addrs(self.router.endpoint(), &ticket.nodes);
        let doc = self
            .docs
            .import(ticket)
            .await
            .context("importing iroh doc ticket in daemon")?;
        map.insert(ns, (doc.clone(), providers.clone()));
        Ok((doc, providers))
    }

    async fn handle_request(&self, req: DaemonRequest) -> DaemonResponse {
        match self.dispatch(req).await {
            Ok(resp) => resp,
            Err(err) => DaemonResponse::Error {
                message: format!("{err:#}"),
            },
        }
    }

    async fn dispatch(&self, req: DaemonRequest) -> Result<DaemonResponse> {
        match req {
            DaemonRequest::Ping => Ok(DaemonResponse::Ok),
            DaemonRequest::InitDoc => {
                self.router.endpoint().online().await;
                let doc = self.docs.create().await.context("creating new iroh doc")?;
                let ticket = doc
                    .share(ShareMode::Write, AddrInfoOptions::RelayAndAddresses)
                    .await
                    .context("minting iroh doc ticket")?;
                let ns = doc.id();
                self.open_docs.lock().await.insert(ns, (doc, Vec::new()));
                Ok(DaemonResponse::Endpoint {
                    endpoint: format!("iroh://{ticket}"),
                })
            }
            DaemonRequest::PutBytes { ticket, key, data } => {
                let (doc, _) = self.open_or_import(&ticket).await?;
                doc.set_bytes(self.author, key.into_bytes(), data).await?;
                Ok(DaemonResponse::Ok)
            }
            DaemonRequest::GetBytes { ticket, key } => {
                let (doc, providers) = self.open_or_import(&ticket).await?;
                let entry = doc
                    .get_one(Query::key_exact(key.as_bytes()))
                    .await?
                    .ok_or_else(|| anyhow!("iroh doc key '{key}' not found"))?;
                let bytes = fetch_blob_with_fallback(
                    &self.blobs,
                    self.router.endpoint(),
                    &doc,
                    entry.content_hash(),
                    &providers,
                )
                .await?;
                Ok(DaemonResponse::Bytes { data: bytes })
            }
            DaemonRequest::ListKeys { ticket, prefix } => {
                let (doc, _) = self.open_or_import(&ticket).await?;
                let query = if prefix.is_empty() {
                    Query::all()
                } else {
                    Query::key_prefix(prefix.as_bytes())
                };
                let stream = doc.get_many(query).await?;
                tokio::pin!(stream);
                let mut keys = std::collections::BTreeSet::new();
                while let Some(entry) = stream.try_next().await? {
                    if let Ok(k) = std::str::from_utf8(entry.key()) {
                        keys.insert(k.to_string());
                    }
                }
                Ok(DaemonResponse::Keys {
                    keys: keys.into_iter().collect(),
                })
            }
        }
    }
}

/// Handle to a running background daemon (used by tests and `tape mcp`).
pub struct RunningDaemon {
    shutdown: watch::Sender<bool>,
    handle: tokio::task::JoinHandle<Result<()>>,
}

impl RunningDaemon {
    /// Signal the daemon to shut down cleanly and wait for it to finish.
    pub async fn shutdown(self) -> Result<()> {
        let _ = self.shutdown.send(true);
        self.handle.await?
    }
}

/// Start the Iroh sync daemon in the background on the current Tokio runtime.
pub async fn start_daemon(config: Config, interval: Duration) -> Result<RunningDaemon> {
    let data_dir = default_iroh_dir(&config.db_path);
    let socket_path = daemon_socket_path(&data_dir);

    if is_daemon_running(&config.db_path).await {
        bail!(
            "tape daemon is already running at {}",
            socket_path.display()
        );
    }
    if socket_path.exists() {
        let _ = std::fs::remove_file(&socket_path);
    }

    let (router, blobs, docs) = spawn_node(&data_dir).await?;
    let author = docs.author_default().await?;
    let state = Arc::new(DaemonState {
        router,
        blobs,
        docs,
        author,
        open_docs: Mutex::new(HashMap::new()),
    });

    let listener = UnixListener::bind(&socket_path)
        .with_context(|| format!("binding tape daemon socket at {}", socket_path.display()))?;

    let (shutdown, shutdown_rx) = watch::channel(false);
    let pull_trigger = Arc::new(Notify::new());

    // Join all configured iroh:// remotes and subscribe to live events.
    let iroh_remotes: Vec<(String, String)> = config
        .remotes
        .iter()
        .filter_map(|(name, remote)| {
            let ep = remote.endpoint.as_deref()?.trim();
            if ep.starts_with("iroh://") {
                Some((name.clone(), ep.to_string()))
            } else {
                None
            }
        })
        .collect();

    for (remote_name, ticket_str) in iroh_remotes {
        match state.open_or_import(&ticket_str).await {
            Ok((doc, _)) => {
                if let Ok(events) = doc.subscribe().await {
                    let trigger = pull_trigger.clone();
                    let mut stop = shutdown_rx.clone();
                    tokio::spawn(async move {
                        tokio::pin!(events);
                        loop {
                            tokio::select! {
                                _ = stop.changed() => break,
                                item = events.try_next() => match item {
                                    Ok(Some(LiveEvent::ContentReady { .. }))
                                    | Ok(Some(LiveEvent::InsertRemote { .. })) => {
                                        trigger.notify_one();
                                    }
                                    Ok(Some(_)) => {}
                                    Ok(None) | Err(_) => break,
                                }
                            }
                        }
                    });
                }
            }
            Err(err) => {
                eprintln!("tape daemon: failed to join remote '{remote_name}': {err:#}");
            }
        }
    }

    // Ingest local transcripts once at startup; every periodic tick also
    // ingests local transcripts before pushing/pulling.
    run_local_ingest(&config).await;

    // Background sync loop: runs on gossip notifications or periodic interval.
    let sync_config = config.clone();
    let mut sync_stop = shutdown_rx.clone();
    let sync_trigger = pull_trigger.clone();
    let sync_task = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = sync_stop.changed() => break,
                _ = sync_trigger.notified() => {
                    run_iroh_sync_pass(&sync_config, false, true, false).await;
                }
                _ = ticker.tick() => {
                    run_iroh_sync_pass(&sync_config, true, true, true).await;
                }
            }
        }
    });

    // Main IPC accept loop.
    let mut shutdown_task = shutdown_rx;
    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = shutdown_task.changed() => break,
                accept = listener.accept() => {
                    let (stream, _) = match accept {
                        Ok(pair) => pair,
                        Err(err) => {
                            eprintln!("tape daemon: accept error: {err}");
                            continue;
                        }
                    };
                    let state = state.clone();
                    tokio::spawn(async move {
                        let _ = serve_ipc_connection(stream, state).await;
                    });
                }
            }
        }

        sync_task.abort();
        let _ = std::fs::remove_file(&socket_path);
        let _ = state.router.shutdown().await;
        Ok(())
    });

    Ok(RunningDaemon { shutdown, handle })
}

/// Run the foreground `tape daemon` command until Ctrl-C.
pub fn run_daemon(config: &Config, interval_secs: u64) -> Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("building tokio runtime for tape daemon")?;

    runtime.block_on(async {
        let data_dir = default_iroh_dir(&config.db_path);
        let daemon =
            start_daemon(config.clone(), Duration::from_secs(interval_secs.max(1))).await?;
        eprintln!(
            "tape daemon listening on {} (sync interval {}s)",
            daemon_socket_path(&data_dir).display(),
            interval_secs.max(1)
        );
        tokio::signal::ctrl_c()
            .await
            .context("waiting for ctrl-c")?;
        eprintln!("tape daemon shutting down...");
        daemon.shutdown().await
    })
}

async fn serve_ipc_connection(stream: UnixStream, state: Arc<DaemonState>) -> Result<()> {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let mut line = String::new();
    while reader.read_line(&mut line).await? > 0 {
        let trimmed = line.trim();
        if !trimmed.is_empty() {
            let resp = match serde_json::from_str::<DaemonRequest>(trimmed) {
                Ok(req) => state.handle_request(req).await,
                Err(err) => DaemonResponse::Error {
                    message: format!("invalid daemon request: {err}"),
                },
            };
            let mut encoded = serde_json::to_string(&resp)?;
            encoded.push('\n');
            write_half.write_all(encoded.as_bytes()).await?;
            write_half.flush().await?;
        }
        line.clear();
    }
    Ok(())
}

/// Run one local transcript ingest pass outside the Iroh node lock.
async fn run_local_ingest(config: &Config) {
    let cfg = config.clone();
    match tokio::task::spawn_blocking(move || -> Result<()> {
        let db = Db::open(&cfg.db_path)
            .with_context(|| format!("opening tape db {}", cfg.db_path.display()))?;
        let stats = adapters::sync_local_all(&db, &cfg)?;
        if stats.files_updated > 0 {
            eprintln!(
                "tape daemon: local ingest updated {} files, +{} sessions, +{} messages",
                stats.files_updated, stats.sessions_added, stats.messages_added
            );
        }
        Ok(())
    })
    .await
    {
        Ok(Ok(())) => {}
        Ok(Err(err)) => eprintln!("tape daemon: local ingest failed: {err:#}"),
        Err(err) => eprintln!("tape daemon: local ingest task failed: {err}"),
    }
}

async fn run_iroh_sync_pass(config: &Config, push: bool, pull: bool, ingest_local: bool) {
    let iroh_names: Vec<String> = config
        .remotes
        .iter()
        .filter(|(_, r)| {
            r.endpoint
                .as_deref()
                .map(|ep| ep.trim().starts_with("iroh://"))
                .unwrap_or(false)
        })
        .map(|(name, _)| name.clone())
        .collect();
    if iroh_names.is_empty() && !ingest_local {
        return;
    }

    let cfg = config.clone();
    match tokio::task::spawn_blocking(move || -> Result<()> {
        let db = Db::open(&cfg.db_path)
            .with_context(|| format!("opening tape db {}", cfg.db_path.display()))?;
        if ingest_local {
            match adapters::sync_local_all(&db, &cfg) {
                Ok(stats) if stats.files_updated > 0 => eprintln!(
                    "tape daemon: local ingest updated {} files, +{} sessions, +{} messages",
                    stats.files_updated, stats.sessions_added, stats.messages_added
                ),
                Ok(_) => {}
                Err(err) => eprintln!("tape daemon: local ingest failed: {err:#}"),
            }
        }
        for name in iroh_names {
            let opts = SyncOptions {
                push,
                pull,
                remote: Some(name.clone()),
                ..Default::default()
            };
            if let Err(err) = run_remote_sync(&db, &cfg, &opts) {
                eprintln!("tape daemon: sync with remote '{name}' failed: {err:#}");
            }
        }
        Ok(())
    })
    .await
    {
        Ok(Ok(())) => {}
        Ok(Err(err)) => eprintln!("tape daemon: sync pass failed: {err:#}"),
        Err(err) => eprintln!("tape daemon: sync task failed: {err}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{HarnessPaths, RemoteConfig, RemoteKind};
    use crate::db::NoteRow;
    use tempfile::TempDir;

    fn empty_harness_paths(tmp: &TempDir) -> HarnessPaths {
        let missing = tmp.path().join("no-harness");
        HarnessPaths {
            pi_sessions_dir: Some(missing.join("pi")),
            claude_projects_dir: Some(missing.join("claude")),
            codex_sessions_dir: Some(missing.join("codex")),
            codex_archived_dir: Some(missing.join("codex-archived")),
            antigravity_dir: Some(missing.join("antigravity")),
            kimi_code_dir: Some(missing.join("kimi-code")),
            kimi_legacy_dir: Some(missing.join("kimi")),
            command_code_dir: Some(missing.join("command-code")),
            zcode_dir: Some(missing.join("zcode")),
            opencode_dir: Some(missing.join("opencode")),
        }
    }

    fn make_config(tmp: &TempDir, author: &str, machine: &str) -> Config {
        Config {
            author_id: author.to_string(),
            machine_id: machine.to_string(),
            db_path: tmp.path().join("tape.db"),
            harness_paths: empty_harness_paths(tmp),
            ..Default::default()
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn daemon_ipc_and_two_peer_sqlite_sync() {
        let tmp_a = TempDir::new().unwrap();
        let tmp_b = TempDir::new().unwrap();

        // Start Peer A's daemon with no remotes yet, then mint a doc via IPC.
        let mut cfg_a = make_config(&tmp_a, "alice", "laptop-a");
        let daemon_a = start_daemon(cfg_a.clone(), Duration::from_secs(60))
            .await
            .unwrap();
        let data_dir_a = default_iroh_dir(&cfg_a.db_path);

        let ticket = DaemonClient::try_init_doc(&data_dir_a)
            .await
            .unwrap()
            .expect("daemon A should be reachable");
        assert!(ticket.starts_with("iroh://"));

        // Configure both peers with the same team iroh:// remote.
        let remote = RemoteConfig {
            kind: RemoteKind::Team,
            endpoint: Some(ticket.clone()),
            repos: vec!["github.com/acme/app".to_string()],
            ..Default::default()
        };
        cfg_a.remotes.insert("team".to_string(), remote.clone());

        let mut cfg_b = make_config(&tmp_b, "bob", "laptop-b");
        cfg_b.remotes.insert("team".to_string(), remote);

        // Start Peer B's daemon: it joins the doc and subscribes to live events.
        let daemon_b = start_daemon(cfg_b.clone(), Duration::from_secs(60))
            .await
            .unwrap();

        // Peer A inserts a team note into SQLite and pushes via run_remote_sync
        // (which transparently talks to daemon A over daemon.sock).
        let db_a = Db::open(&cfg_a.db_path).unwrap();
        db_a.insert_note(&NoteRow {
            id: "note-iroh-1".to_string(),
            content: "Use iroh for team sync — no S3 bucket required".to_string(),
            scope: "team".to_string(),
            repo_slug: Some("github.com/acme/app".to_string()),
            source_msg_id: None,
            supersedes_id: None,
            is_tombstone: false,
            author_id: "alice".to_string(),
            machine_id: "laptop-a".to_string(),
            created_at: 1_700_000_000_000,
            expires_at: None,
        })
        .unwrap();

        let cfg_a_push = cfg_a.clone();
        let reports = tokio::task::spawn_blocking(move || {
            let db = Db::open(&cfg_a_push.db_path).unwrap();
            run_remote_sync(
                &db,
                &cfg_a_push,
                &SyncOptions {
                    push: true,
                    pull: false,
                    remote: Some("team".to_string()),
                    ..Default::default()
                },
            )
            .unwrap()
        })
        .await
        .unwrap();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].pushed_segments, 1);
        assert_eq!(reports[0].pushed_rows, 1);

        // Wait for Peer B's daemon to receive the gossip event and pull into SQLite.
        let mut received = false;
        for _ in 0..80 {
            if let Ok(db_b) = Db::open(&cfg_b.db_path) {
                if let Ok(Some(note)) = db_b.get_note("note-iroh-1") {
                    assert_eq!(
                        note.content,
                        "Use iroh for team sync — no S3 bucket required"
                    );
                    assert_eq!(note.author_id, "alice");
                    received = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        daemon_b.shutdown().await.unwrap();
        daemon_a.shutdown().await.unwrap();
        assert!(
            received,
            "Peer B's daemon did not pull Alice's note into SQLite"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn daemon_ingests_local_transcripts_on_startup() {
        let tmp = TempDir::new().unwrap();
        let mut cfg = make_config(&tmp, "alice", "laptop-a");
        let pi_dir = tmp.path().join("pi");
        let session_path = pi_dir.join("--work-project--").join("session.jsonl");
        std::fs::create_dir_all(session_path.parent().unwrap()).unwrap();
        std::fs::write(
            &session_path,
            concat!(
                "{\"type\":\"session\",\"version\":3,\"id\":\"daemon-local-1\",",
                "\"timestamp\":\"2026-01-01T00:00:00.000Z\",\"cwd\":\"/work/project\"}\n",
                "{\"type\":\"message\",\"id\":\"u1\",\"parentId\":null,",
                "\"timestamp\":\"2026-01-01T00:00:01.000Z\",\"message\":{",
                "\"role\":\"user\",\"content\":[{\"type\":\"text\",\"text\":\"hello daemon\"}],",
                "\"timestamp\":1700000001000}}\n"
            ),
        )
        .unwrap();
        cfg.harness_paths.pi_sessions_dir = Some(pi_dir);

        let daemon = start_daemon(cfg.clone(), Duration::from_secs(60))
            .await
            .unwrap();
        let db = Db::open(&cfg.db_path).unwrap();
        let session_id = crate::db::deterministic_session_id("pi", "daemon-local-1");
        let session = db
            .get_session(&session_id)
            .unwrap()
            .expect("startup ingest");
        assert_eq!(session.harness, "pi");
        let messages = db.messages_for_session(&session_id).unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].content, "hello daemon");
        daemon.shutdown().await.unwrap();
    }
}
