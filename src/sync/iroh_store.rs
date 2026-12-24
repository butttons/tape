//! Iroh P2P remote backend (`iroh-docs` + `iroh-blobs` + `iroh-gossip`).
//!
//! Each `iroh://<ticket>` remote maps to one `iroh-docs` namespace. Segment
//! keys (`rules/...`, `segments/...`) are stored as document entries whose
//! values are BLAKE3-addressed blobs in `iroh-blobs`.
//!
//! Persistent state (node secret key, `docs.redb`, `default-author`, and
//! `blobs/`) lives under a single directory — by default `<db_dir>/iroh`.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use anyhow::{anyhow, Context, Result};
use futures::TryStreamExt;
use iroh::address_lookup::memory::MemoryLookup;
use iroh::endpoint::presets;
use iroh::protocol::Router;
use iroh::{Endpoint, EndpointAddr, EndpointId, PublicKey, SecretKey};
use iroh_blobs::api::downloader::Shuffled;
use iroh_blobs::protocol::GetRequest;
use iroh_blobs::store::fs::FsStore;
use iroh_blobs::{BlobsProtocol, Hash, ALPN as BLOBS_ALPN};
use iroh_docs::api::protocol::{AddrInfoOptions, ShareMode};
use iroh_docs::api::Doc;
use iroh_docs::protocol::Docs;
use iroh_docs::store::Query;
use iroh_docs::{AuthorId, DocTicket, ALPN as DOCS_ALPN};
use iroh_gossip::net::Gossip;
use iroh_gossip::ALPN as GOSSIP_ALPN;

/// Default directory for Iroh persistent state, placed beside the SQLite DB.
pub fn default_iroh_dir(db_path: &Path) -> PathBuf {
    db_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
        .join("iroh")
}

/// Live handle to an Iroh node + opened document for one `iroh://` remote.
pub struct IrohStore {
    router: Router,
    blobs: FsStore,
    doc: Doc,
    author: AuthorId,
    /// Node ids embedded in the ticket. Kept alongside `doc.get_sync_peers()`
    /// as download providers, and their addresses are registered with the
    /// endpoint address lookup so downloads work before the first docs sync.
    ticket_nodes: Vec<EndpointId>,
}

impl std::fmt::Debug for IrohStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IrohStore")
            .field("doc_id", &self.doc.id())
            .finish_non_exhaustive()
    }
}

impl IrohStore {
    /// Open (or create) the persistent Iroh node in `data_dir` and join the
    /// document described by `ticket_str` (with or without the `iroh://`
    /// scheme prefix).
    pub async fn connect(data_dir: &Path, ticket_str: &str) -> Result<Self> {
        let raw_ticket = ticket_str
            .strip_prefix("iroh://")
            .unwrap_or(ticket_str)
            .trim();
        let ticket = DocTicket::from_str(raw_ticket)
            .map_err(|err| anyhow!("invalid iroh doc ticket: {err}"))?;

        let (router, blobs, docs) = spawn_node(data_dir).await?;
        let author = docs.author_default().await?;
        let ticket_nodes = endpoint_ids(&ticket.nodes);
        register_node_addrs(router.endpoint(), &ticket.nodes);
        let doc = docs
            .import(ticket)
            .await
            .context("importing iroh doc ticket")?;

        Ok(Self {
            router,
            blobs,
            doc,
            author,
            ticket_nodes,
        })
    }

    /// Create a brand-new `iroh-docs` namespace in `data_dir` and return a
    /// shareable `iroh://<ticket>` URI with write access.
    pub async fn init_doc(data_dir: &Path) -> Result<String> {
        let (router, _blobs, docs) = spawn_node(data_dir).await?;
        router.endpoint().online().await;
        let doc = docs.create().await.context("creating new iroh doc")?;
        let ticket = doc
            .share(ShareMode::Write, AddrInfoOptions::RelayAndAddresses)
            .await
            .context("minting iroh doc ticket")?;
        let _ = router.shutdown().await;
        Ok(format!("iroh://{ticket}"))
    }

    /// Return a shareable `iroh://<ticket>` URI for this open document.
    pub async fn share_ticket(&self) -> Result<String> {
        self.router.endpoint().online().await;
        let ticket = self
            .doc
            .share(ShareMode::Write, AddrInfoOptions::RelayAndAddresses)
            .await
            .context("minting iroh doc ticket")?;
        Ok(format!("iroh://{ticket}"))
    }

    /// Write `data` at `full_key` in the document.
    pub async fn put_bytes(&self, full_key: &str, data: Vec<u8>) -> Result<()> {
        self.doc
            .set_bytes(self.author, full_key.as_bytes().to_vec(), data)
            .await
            .with_context(|| format!("writing iroh doc key '{full_key}'"))?;
        Ok(())
    }

    /// Read the blob stored at `full_key`.
    ///
    /// If the document entry is present but its content blob has not reached
    /// this node yet (historical/backlogged entries often sync metadata first),
    /// explicitly download it from known doc peers or the ticket nodes.
    pub async fn get_bytes(&self, full_key: &str) -> Result<Vec<u8>> {
        let entry = self
            .doc
            .get_one(Query::key_exact(full_key.as_bytes()))
            .await
            .with_context(|| format!("querying iroh doc key '{full_key}'"))?
            .ok_or_else(|| anyhow!("iroh doc key '{full_key}' not found"))?;
        fetch_blob_with_fallback(
            &self.blobs,
            self.router.endpoint(),
            &self.doc,
            entry.content_hash(),
            &self.ticket_nodes,
        )
        .await
        .with_context(|| format!("reading iroh blob for '{full_key}'"))
    }

    /// List all keys under `full_prefix`, sorted lexicographically.
    pub async fn list_keys(&self, full_prefix: &str) -> Result<Vec<String>> {
        let query = if full_prefix.is_empty() {
            Query::all()
        } else {
            Query::key_prefix(full_prefix.as_bytes())
        };
        let stream = self
            .doc
            .get_many(query)
            .await
            .with_context(|| format!("listing iroh doc prefix '{full_prefix}'"))?;
        tokio::pin!(stream);

        let mut keys = BTreeSet::new();
        while let Some(entry) = stream.try_next().await? {
            if let Ok(key) = std::str::from_utf8(entry.key()) {
                keys.insert(key.to_string());
            }
        }
        Ok(keys.into_iter().collect())
    }

    /// Gracefully shut down the underlying Iroh router and release storage locks.
    pub async fn shutdown(self) -> Result<()> {
        self.router
            .shutdown()
            .await
            .map_err(|err| anyhow!("shutting down iroh router: {err}"))
    }
}

/// Register ticket node addressing info with the endpoint's address lookup so
/// both docs sync and the blob downloader can dial peers by `EndpointId`.
pub(crate) fn register_node_addrs(endpoint: &Endpoint, nodes: &[EndpointAddr]) {
    if nodes.is_empty() {
        return;
    }
    let lookup = MemoryLookup::new();
    for node in nodes {
        lookup.add_endpoint_info(node.clone());
    }
    if let Ok(services) = endpoint.address_lookup() {
        services.add(lookup);
    }
}

/// Stable, deduplicated provider ids from a ticket's endpoint addresses.
pub(crate) fn endpoint_ids(nodes: &[EndpointAddr]) -> Vec<EndpointId> {
    let mut ids = Vec::with_capacity(nodes.len());
    for node in nodes {
        if !ids.contains(&node.id) {
            ids.push(node.id);
        }
    }
    ids
}

/// Read a blob from the local store, falling back to an explicit download from
/// `doc.get_sync_peers()` and any ticket providers.
pub(crate) async fn fetch_blob_with_fallback(
    blobs: &FsStore,
    endpoint: &Endpoint,
    doc: &Doc,
    hash: Hash,
    ticket_providers: &[EndpointId],
) -> Result<Vec<u8>> {
    match blobs.blobs().get_bytes(hash).await {
        Ok(bytes) => Ok(bytes.to_vec()),
        Err(local_err) => {
            let mut providers: Vec<EndpointId> = Vec::new();
            for id in ticket_providers {
                if !providers.contains(id) {
                    providers.push(*id);
                }
            }
            if let Ok(Some(peers)) = doc.get_sync_peers().await {
                for peer in peers {
                    if let Ok(public_key) = PublicKey::from_bytes(&peer) {
                        let id: EndpointId = public_key.into();
                        if !providers.contains(&id) {
                            providers.push(id);
                        }
                    }
                }
            }
            if providers.is_empty() {
                return Err(anyhow!(
                    "reading iroh blob {hash}: local blob unavailable ({local_err:#}) and no peers are known"
                ));
            }

            let store = (*blobs).clone();
            let downloader = store.downloader(endpoint);
            let download = downloader.download(GetRequest::blob(hash), Shuffled::new(providers));
            if let Err(err) = download.await {
                return Err(anyhow!(
                    "downloading missing iroh blob {hash} from peers failed: {err} (local read: {local_err:#})"
                ));
            }
            let bytes = blobs
                .blobs()
                .get_bytes(hash)
                .await
                .map_err(|err| anyhow!("reading iroh blob {hash} after download: {err:#}"))?;
            Ok(bytes.to_vec())
        }
    }
}

pub(crate) async fn spawn_node(data_dir: &Path) -> Result<(Router, FsStore, Docs)> {
    std::fs::create_dir_all(data_dir)
        .with_context(|| format!("creating iroh data directory {}", data_dir.display()))?;

    let secret_key = load_or_create_secret_key(&data_dir.join("secret.key"))?;
    let endpoint = Endpoint::builder(presets::N0)
        .secret_key(secret_key)
        .bind()
        .await
        .context("binding iroh endpoint")?;

    let blobs = FsStore::load(data_dir.join("blobs"))
        .await
        .context("opening iroh blobs store")?;
    let gossip = Gossip::builder().spawn(endpoint.clone());
    let docs = Docs::persistent(data_dir.to_path_buf())
        .spawn(endpoint.clone(), (*blobs).clone(), gossip.clone())
        .await
        .context("spawning iroh docs protocol")?;

    let router = Router::builder(endpoint)
        .accept(BLOBS_ALPN, BlobsProtocol::new(&blobs, None))
        .accept(GOSSIP_ALPN, gossip)
        .accept(DOCS_ALPN, docs.clone())
        .spawn();

    Ok((router, blobs, docs))
}

fn load_or_create_secret_key(path: &Path) -> Result<SecretKey> {
    if path.exists() {
        let bytes = std::fs::read(path)
            .with_context(|| format!("reading iroh secret key {}", path.display()))?;
        let array: [u8; 32] = bytes
            .try_into()
            .map_err(|_| anyhow!("invalid iroh secret key length in {}", path.display()))?;
        return Ok(SecretKey::from_bytes(&array));
    }

    let key = SecretKey::generate();
    std::fs::write(path, key.to_bytes())
        .with_context(|| format!("writing iroh secret key {}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    }
    Ok(key)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tempfile::TempDir;

    #[tokio::test]
    async fn local_round_trip_and_two_peer_sync() {
        let tmp_a = TempDir::new().unwrap();
        let tmp_b = TempDir::new().unwrap();

        // Peer A creates a new doc and connects to it.
        let ticket = IrohStore::init_doc(tmp_a.path()).await.unwrap();
        assert!(ticket.starts_with("iroh://"));

        let peer_a = IrohStore::connect(tmp_a.path(), &ticket).await.unwrap();
        let key = "rules/alice/m1/0000000001.ndjson.zst";
        let payload = b"hello-iroh-segment".to_vec();
        peer_a.put_bytes(key, payload.clone()).await.unwrap();

        assert_eq!(peer_a.list_keys("rules").await.unwrap(), vec![key]);
        assert_eq!(peer_a.get_bytes(key).await.unwrap(), payload);

        // Mint a live ticket from Peer A (includes Peer A's active address) and join from Peer B.
        let live_ticket = peer_a.share_ticket().await.unwrap();
        let peer_b = IrohStore::connect(tmp_b.path(), &live_ticket)
            .await
            .unwrap();

        // Poll briefly for Peer B to complete set reconciliation + blob fetch.
        let mut synced = false;
        for _ in 0..50 {
            if let Ok(keys) = peer_b.list_keys("rules").await {
                if keys.contains(&key.to_string()) {
                    if let Ok(bytes) = peer_b.get_bytes(key).await {
                        assert_eq!(bytes, payload);
                        synced = true;
                        break;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        peer_b.shutdown().await.unwrap();
        peer_a.shutdown().await.unwrap();
        assert!(synced, "peer B did not receive segment from peer A in time");
    }
}
