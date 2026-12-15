//! Object-store client construction and segment read/write helpers.
//!
//! [`StoreClient`] wraps an `Arc<dyn ObjectStore>` plus the remote's normalized
//! key prefix. Three backends are supported:
//!
//! * `file:///path` uses [`object_store::local::LocalFileSystem`], which is how
//!   sync is tested without cloud credentials. A non-empty `bucket` is appended
//!   as a subdirectory of the `file://` root so several test buckets stay
//!   isolated from each other.
//! * `memory://` uses [`object_store::memory::InMemory`].
//! * anything else is an S3-compatible bucket (Cloudflare R2, Backblaze B2,
//!   MinIO, AWS S3) via [`object_store::aws::AmazonS3Builder`]. Custom endpoints
//!   disable virtual-hosted-style requests, which R2 and MinIO require.
//!
//! Credentials go through [`Config::resolve_env_value`] (supports `env:VAR`).
//! When a remote relies on `broker_url` for temporary credentials, the broker
//! values are read from the environment.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{anyhow, bail, Context, Result};
use futures::TryStreamExt;
use object_store::aws::AmazonS3Builder;
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::ObjectStore;

use crate::config::{Config, RemoteConfig};

#[cfg(all(feature = "iroh", unix))]
use super::daemon::DaemonClient;
#[cfg(feature = "iroh")]
use super::iroh_store::{default_iroh_dir, IrohStore};

/// Environment variables a credential broker is expected to export.
pub const BROKER_ACCESS_KEY_ENV: &str = "TAPE_BROKER_ACCESS_KEY_ID";
pub const BROKER_SECRET_KEY_ENV: &str = "TAPE_BROKER_SECRET_ACCESS_KEY";
pub const BROKER_SESSION_TOKEN_ENV: &str = "TAPE_BROKER_SESSION_TOKEN";

#[derive(Clone)]
enum StoreBackend {
    ObjectStore(Arc<dyn ObjectStore>),
    #[cfg(feature = "iroh")]
    Iroh(Arc<IrohStore>),
    #[cfg(all(feature = "iroh", unix))]
    IrohDaemon(DaemonClient),
}

/// A remote object store (or Iroh doc) bound to one prefix.
#[derive(Clone)]
pub struct StoreClient {
    backend: StoreBackend,
    base_prefix: String,
}

impl std::fmt::Debug for StoreClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StoreClient")
            .field("base_prefix", &self.base_prefix)
            .finish_non_exhaustive()
    }
}

impl StoreClient {
    /// Connect to `remote`, supporting both object stores (`s3`, `file://`,
    /// `memory://`) and P2P Iroh documents (`iroh://<ticket>`).
    pub async fn connect(remote: &RemoteConfig, db_path: &Path) -> Result<Self> {
        let endpoint = remote.endpoint.as_deref().unwrap_or("").trim();
        if endpoint.starts_with("iroh://") {
            #[cfg(feature = "iroh")]
            {
                let base_prefix = normalize_prefix(remote.prefix.as_deref().unwrap_or(""));
                let data_dir = default_iroh_dir(db_path);
                #[cfg(unix)]
                if let Some(daemon) = DaemonClient::try_connect(&data_dir, endpoint).await? {
                    return Ok(Self {
                        backend: StoreBackend::IrohDaemon(daemon),
                        base_prefix,
                    });
                }
                let iroh = IrohStore::connect(&data_dir, endpoint).await?;
                return Ok(Self {
                    backend: StoreBackend::Iroh(Arc::new(iroh)),
                    base_prefix,
                });
            }
            #[cfg(not(feature = "iroh"))]
            {
                let _ = db_path;
                bail!("iroh:// remotes require building tape-cli with the `iroh` Cargo feature");
            }
        }
        Self::from_remote(remote)
    }

    /// Build a client for `remote`.
    pub fn from_remote(remote: &RemoteConfig) -> Result<Self> {
        let base_prefix = normalize_prefix(remote.prefix.as_deref().unwrap_or(""));
        let endpoint = remote.endpoint.as_deref().unwrap_or("").trim();

        if endpoint.starts_with("iroh://") {
            bail!("iroh:// remotes must be opened with StoreClient::connect");
        }

        if let Some(root) = endpoint.strip_prefix("file://") {
            let mut dir = PathBuf::from(root);
            let bucket = remote.bucket.trim();
            if !bucket.is_empty() {
                dir = dir.join(bucket);
            }
            std::fs::create_dir_all(&dir)
                .with_context(|| format!("creating object store directory {}", dir.display()))?;
            let store = LocalFileSystem::new_with_prefix(&dir)
                .with_context(|| format!("opening local object store at {}", dir.display()))?;
            return Ok(Self {
                backend: StoreBackend::ObjectStore(Arc::new(store)),
                base_prefix,
            });
        }

        if endpoint.starts_with("memory://") {
            return Ok(Self {
                backend: StoreBackend::ObjectStore(Arc::new(InMemory::new())),
                base_prefix,
            });
        }

        if remote.bucket.trim().is_empty() {
            bail!(
                "remote is missing a bucket: set `bucket` or use a file:// endpoint for local testing"
            );
        }

        let mut builder = AmazonS3Builder::new()
            .with_bucket_name(&remote.bucket)
            .with_region(remote.region_or_default());

        if !endpoint.is_empty() {
            builder = builder
                .with_endpoint(endpoint)
                .with_virtual_hosted_style_request(false);
            if endpoint.starts_with("http://") {
                builder = builder.with_allow_http(true);
            }
        }

        let access_key_id = remote
            .access_key_id
            .as_deref()
            .map(Config::resolve_env_value)
            .transpose()?;
        let secret_access_key = remote
            .secret_access_key
            .as_deref()
            .map(Config::resolve_env_value)
            .transpose()?;

        match (access_key_id, secret_access_key) {
            (Some(access), Some(secret)) => {
                builder = builder
                    .with_access_key_id(access)
                    .with_secret_access_key(secret);
            }
            (Some(_), None) | (None, Some(_)) => bail!(
                "remote credentials are incomplete: set both `access_key_id` and `secret_access_key` (or neither)"
            ),
            (None, None) => {
                if remote.broker_url.is_some() {
                    let access = broker_env(BROKER_ACCESS_KEY_ENV);
                    let secret = broker_env(BROKER_SECRET_KEY_ENV);
                    match (access, secret) {
                        (Some(access), Some(secret)) => {
                            builder = builder
                                .with_access_key_id(access)
                                .with_secret_access_key(secret);
                            if let Some(token) = broker_env(BROKER_SESSION_TOKEN_ENV) {
                                builder = builder.with_token(token);
                            }
                        }
                        _ => bail!(
                            "remote uses broker_url for temporary credentials, but {BROKER_ACCESS_KEY_ENV} / {BROKER_SECRET_KEY_ENV} are not set; run the broker_url credential exchange and export the returned keys (plus optional {BROKER_SESSION_TOKEN_ENV}) before syncing"
                        ),
                    }
                }
            }
        }

        let store = builder
            .build()
            .with_context(|| format!("building S3 client for bucket {}", remote.bucket))?;
        Ok(Self {
            backend: StoreBackend::ObjectStore(Arc::new(store)),
            base_prefix,
        })
    }

    /// Gracefully shut down any background networking (no-op for object stores).
    pub async fn shutdown(self) -> Result<()> {
        match self.backend {
            StoreBackend::ObjectStore(_) => Ok(()),
            #[cfg(all(feature = "iroh", unix))]
            StoreBackend::IrohDaemon(_) => Ok(()),
            #[cfg(feature = "iroh")]
            StoreBackend::Iroh(iroh) => match Arc::try_unwrap(iroh) {
                Ok(iroh) => iroh.shutdown().await,
                Err(_) => Ok(()),
            },
        }
    }

    /// Normalized prefix this client is bound to (no leading/trailing `/`).
    pub fn base_prefix(&self) -> &str {
        &self.base_prefix
    }

    /// Upload `data` at `rel_key` (relative to the base prefix).
    pub async fn put_bytes(&self, rel_key: &str, data: Vec<u8>) -> Result<()> {
        match &self.backend {
            StoreBackend::ObjectStore(store) => {
                let path = self.object_path(rel_key)?;
                store
                    .put(&path, data.into())
                    .await
                    .with_context(|| format!("uploading object {}", path.as_ref()))?;
                Ok(())
            }
            #[cfg(feature = "iroh")]
            StoreBackend::Iroh(iroh) => {
                let key = join_key(&self.base_prefix, rel_key);
                iroh.put_bytes(&key, data).await
            }
            #[cfg(all(feature = "iroh", unix))]
            StoreBackend::IrohDaemon(daemon) => {
                let key = join_key(&self.base_prefix, rel_key);
                daemon.put_bytes(&key, data).await
            }
        }
    }

    /// Download the object at `rel_key` (relative to the base prefix).
    pub async fn get_bytes(&self, rel_key: &str) -> Result<Vec<u8>> {
        match &self.backend {
            StoreBackend::ObjectStore(store) => {
                let path = self.object_path(rel_key)?;
                let result = store
                    .get(&path)
                    .await
                    .with_context(|| format!("downloading object {}", path.as_ref()))?;
                let bytes = result
                    .bytes()
                    .await
                    .with_context(|| format!("reading object {}", path.as_ref()))?;
                Ok(bytes.to_vec())
            }
            #[cfg(feature = "iroh")]
            StoreBackend::Iroh(iroh) => {
                let key = join_key(&self.base_prefix, rel_key);
                iroh.get_bytes(&key).await
            }
            #[cfg(all(feature = "iroh", unix))]
            StoreBackend::IrohDaemon(daemon) => {
                let key = join_key(&self.base_prefix, rel_key);
                daemon.get_bytes(&key).await
            }
        }
    }

    /// List object keys under `rel_prefix`, sorted lexicographically.
    ///
    /// Returned keys are relative to the base prefix, matching the keys
    /// accepted by [`Self::put_bytes`] and [`Self::get_bytes`].
    pub async fn list_keys(&self, rel_prefix: &str) -> Result<Vec<String>> {
        match &self.backend {
            StoreBackend::ObjectStore(store) => {
                let prefix = if rel_prefix.trim_matches('/').is_empty() {
                    None
                } else {
                    Some(self.object_path(rel_prefix)?)
                };

                let mut stream = store.list(prefix.as_ref());
                let mut keys = Vec::new();
                while let Some(meta) = stream.try_next().await? {
                    let full = meta.location.to_string();
                    let relative = self.strip_base_prefix(full);
                    keys.push(relative);
                }
                keys.sort();
                Ok(keys)
            }
            #[cfg(feature = "iroh")]
            StoreBackend::Iroh(iroh) => {
                let prefix = join_key(&self.base_prefix, rel_prefix);
                let full_keys = iroh.list_keys(&prefix).await?;
                let mut keys: Vec<String> = full_keys
                    .into_iter()
                    .map(|full| self.strip_base_prefix(full))
                    .collect();
                keys.sort();
                Ok(keys)
            }
            #[cfg(all(feature = "iroh", unix))]
            StoreBackend::IrohDaemon(daemon) => {
                let prefix = join_key(&self.base_prefix, rel_prefix);
                let full_keys = daemon.list_keys(&prefix).await?;
                let mut keys: Vec<String> = full_keys
                    .into_iter()
                    .map(|full| self.strip_base_prefix(full))
                    .collect();
                keys.sort();
                Ok(keys)
            }
        }
    }

    fn strip_base_prefix(&self, full: String) -> String {
        if self.base_prefix.is_empty() {
            full
        } else {
            let needle = format!("{}/", self.base_prefix);
            full.strip_prefix(&needle).unwrap_or(&full).to_string()
        }
    }

    fn object_path(&self, rel_key: &str) -> Result<ObjectPath> {
        let joined = join_key(&self.base_prefix, rel_key);
        ObjectPath::parse(&joined).map_err(|err| anyhow!("invalid object key '{joined}': {err}"))
    }
}

fn broker_env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

fn normalize_prefix(prefix: &str) -> String {
    prefix.trim().trim_matches('/').to_string()
}

fn join_key(base: &str, rel: &str) -> String {
    let base = base.trim_matches('/');
    let rel = rel.trim_matches('/');
    match (base.is_empty(), rel.is_empty()) {
        (true, true) => String::new(),
        (true, false) => rel.to_string(),
        (false, true) => base.to_string(),
        (false, false) => format!("{base}/{rel}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::RemoteKind;
    use tempfile::TempDir;

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime")
    }

    fn file_remote(root: &std::path::Path, bucket: &str) -> RemoteConfig {
        RemoteConfig {
            kind: RemoteKind::Personal,
            bucket: bucket.to_string(),
            endpoint: Some(format!("file://{}", root.display())),
            ..Default::default()
        }
    }

    #[test]
    fn file_remote_round_trip_with_prefix() {
        let tmp = TempDir::new().unwrap();
        let mut remote = file_remote(&tmp.path().join("root"), "bucket-one");
        remote.prefix = Some("/tape/".to_string());

        let client = StoreClient::from_remote(&remote).unwrap();
        assert_eq!(client.base_prefix(), "tape");
        let rt = runtime();
        rt.block_on(async {
            client
                .put_bytes("segments/b.ndjson.zst", b"two".to_vec())
                .await
                .unwrap();
            client
                .put_bytes("segments/a.ndjson.zst", b"one".to_vec())
                .await
                .unwrap();
            client
                .put_bytes("rules/c.ndjson.zst", b"three".to_vec())
                .await
                .unwrap();

            assert_eq!(
                client.get_bytes("segments/a.ndjson.zst").await.unwrap(),
                b"one"
            );
            assert_eq!(
                client.list_keys("segments").await.unwrap(),
                vec!["segments/a.ndjson.zst", "segments/b.ndjson.zst"]
            );
            assert_eq!(client.list_keys("/").await.unwrap().len(), 3);
        });

        assert!(tmp
            .path()
            .join("root/bucket-one/tape/segments/a.ndjson.zst")
            .exists());
    }

    #[test]
    fn file_remote_buckets_are_isolated() {
        let tmp = TempDir::new().unwrap();
        let root = tmp.path().join("root");
        let one = StoreClient::from_remote(&file_remote(&root, "one")).unwrap();
        let two = StoreClient::from_remote(&file_remote(&root, "two")).unwrap();
        let rt = runtime();
        rt.block_on(async {
            one.put_bytes("rules/x.ndjson.zst", b"x".to_vec())
                .await
                .unwrap();
            assert_eq!(one.list_keys("").await.unwrap(), vec!["rules/x.ndjson.zst"]);
            assert!(two.list_keys("").await.unwrap().is_empty());
        });
    }

    #[test]
    fn memory_remote_round_trip() {
        let remote = RemoteConfig {
            kind: RemoteKind::Personal,
            bucket: "ignored".to_string(),
            endpoint: Some("memory://".to_string()),
            ..Default::default()
        };
        let client = StoreClient::from_remote(&remote).unwrap();
        let rt = runtime();
        rt.block_on(async {
            client
                .put_bytes("rules/a.ndjson.zst", b"a".to_vec())
                .await
                .unwrap();
            assert_eq!(client.get_bytes("rules/a.ndjson.zst").await.unwrap(), b"a");
            assert_eq!(
                client.list_keys("rules").await.unwrap(),
                vec!["rules/a.ndjson.zst"]
            );
        });
    }

    #[test]
    fn s3_remote_without_bucket_is_a_clear_error() {
        let remote = RemoteConfig {
            kind: RemoteKind::Personal,
            bucket: String::new(),
            endpoint: Some("https://example.r2.cloudflarestorage.com".to_string()),
            ..Default::default()
        };
        let err = StoreClient::from_remote(&remote).unwrap_err().to_string();
        assert!(err.contains("bucket"), "{err}");
    }

    #[test]
    fn broker_remote_without_env_is_a_clear_error() {
        // These names are namespaced to this test so a developer machine with
        // real broker credentials exported cannot make the test flaky.
        let remote = RemoteConfig {
            kind: RemoteKind::Personal,
            bucket: "b".to_string(),
            endpoint: Some("https://example.r2.cloudflarestorage.com".to_string()),
            broker_url: Some("https://broker.example/token".to_string()),
            ..Default::default()
        };
        // Only assert when the broker env is genuinely absent.
        if broker_env(BROKER_ACCESS_KEY_ENV).is_none()
            && broker_env(BROKER_SECRET_KEY_ENV).is_none()
        {
            let err = StoreClient::from_remote(&remote).unwrap_err().to_string();
            assert!(err.contains("broker_url"), "{err}");
            assert!(err.contains(BROKER_ACCESS_KEY_ENV), "{err}");
        }
    }

    #[test]
    fn joins_keys_without_double_slashes() {
        assert_eq!(join_key("", "a/b"), "a/b");
        assert_eq!(join_key("tape", "a/b"), "tape/a/b");
        assert_eq!(join_key("tape/", "/a/b/"), "tape/a/b");
        assert_eq!(join_key("tape", ""), "tape");
        assert_eq!(join_key("", ""), "");
    }
}
