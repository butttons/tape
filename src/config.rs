//! Configuration loading and repository detection.
//!
//! Config file resolution order:
//!   1. explicit `--config <path>`
//!   2. `TAPE_CONFIG_PATH`
//!   3. `$XDG_CONFIG_HOME/tape/config.toml`
//!   4. `~/.config/tape/config.toml`
//!
//! A missing config file is not an error: every field falls back to an
//! environment-derived default. An unreadable or invalid file *is* an error.
//!
//! Precedence for the database path: explicit `--db` > config file > env
//! (`TAPE_DB_PATH`) > default. The same "file wins over env" rule applies to
//! `author_id` and `machine_id`, because serde fills unspecified fields from
//! [`Config::default`] and then the file overrides them.

use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{bail, Context, Result};
use globset::Glob;
use serde::{Deserialize, Serialize};

/// Where a remote stores segments.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RemoteKind {
    /// Personal memory: transcripts included, every repo by default.
    #[default]
    #[serde(alias = "Personal", alias = "PERSONAL")]
    Personal,
    /// Team rules: transcripts excluded, only explicitly matched repos.
    #[serde(alias = "Team", alias = "TEAM")]
    Team,
}

impl RemoteKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Personal => "personal",
            Self::Team => "team",
        }
    }
}

/// A single named remote (one bucket / prefix).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct RemoteConfig {
    pub kind: RemoteKind,
    pub bucket: String,
    /// S3-compatible endpoint. `https://<account>.r2.cloudflarestorage.com`
    /// for Cloudflare R2, or `file:///tmp/tape-remote` for local testing.
    pub endpoint: Option<String>,
    /// Defaults to `auto` (the right value for R2).
    pub region: Option<String>,
    /// Literal value or `env:VAR_NAME` indirection.
    pub access_key_id: Option<String>,
    /// Literal value or `env:VAR_NAME` indirection.
    pub secret_access_key: Option<String>,
    /// Optional key prefix inside the bucket.
    pub prefix: Option<String>,
    /// `None` means: true for personal remotes, false for team remotes.
    pub sync_transcripts: Option<bool>,
    /// Glob patterns matched against `repo_slug`. Empty means every repo for
    /// personal remotes and no repos for team remotes.
    pub repos: Vec<String>,
    /// Hook for a Cloudflare Worker that mints temporary credentials.
    pub broker_url: Option<String>,
}

impl RemoteConfig {
    pub fn region_or_default(&self) -> &str {
        self.region.as_deref().unwrap_or("auto")
    }
}

impl Default for RemoteConfig {
    fn default() -> Self {
        Self {
            kind: RemoteKind::default(),
            bucket: String::new(),
            endpoint: None,
            region: Some("auto".to_string()),
            access_key_id: None,
            secret_access_key: None,
            prefix: None,
            sync_transcripts: None,
            repos: Vec::new(),
            broker_url: None,
        }
    }
}

/// Optional per-harness transcript directories. `None` means "use the default".
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct HarnessPaths {
    pub pi_sessions_dir: Option<PathBuf>,
    pub claude_projects_dir: Option<PathBuf>,
    pub codex_sessions_dir: Option<PathBuf>,
    pub codex_archived_dir: Option<PathBuf>,
    /// Antigravity app data root, e.g. `~/.gemini/antigravity-cli`.
    pub antigravity_dir: Option<PathBuf>,
    /// Kimi Code data root (v2 layout with `sessions/` and `workspaces.json`).
    pub kimi_code_dir: Option<PathBuf>,
    /// Legacy Kimi CLI data root (v1 layout with `sessions/<hash>/<uuid>`).
    pub kimi_legacy_dir: Option<PathBuf>,
    /// Command Code projects root (one directory per project).
    pub command_code_dir: Option<PathBuf>,
    /// ZCode data root.
    pub zcode_dir: Option<PathBuf>,
    /// OpenCode data root.
    pub opencode_dir: Option<PathBuf>,
}

impl HarnessPaths {
    pub fn pi_sessions(&self) -> PathBuf {
        self.pi_sessions_dir
            .clone()
            .unwrap_or_else(|| home_join(".pi/agent/sessions"))
    }

    pub fn claude_projects(&self) -> PathBuf {
        self.claude_projects_dir
            .clone()
            .unwrap_or_else(|| home_join(".claude/projects"))
    }

    pub fn codex_sessions(&self) -> PathBuf {
        self.codex_sessions_dir
            .clone()
            .unwrap_or_else(|| home_join(".codex/sessions"))
    }

    pub fn codex_archived(&self) -> PathBuf {
        self.codex_archived_dir
            .clone()
            .unwrap_or_else(|| home_join(".codex/archived_sessions"))
    }

    /// Antigravity app data roots to scan.
    ///
    /// An explicitly configured root wins (a single directory, so tests and
    /// power users can point at one app install). Otherwise both known app
    /// data directories are scanned: the CLI (`~/.gemini/antigravity-cli`) and
    /// the IDE (`~/.gemini/antigravity`). Missing roots are ignored by the
    /// adapter.
    pub fn antigravity_dirs(&self) -> Vec<PathBuf> {
        match &self.antigravity_dir {
            Some(dir) => vec![dir.clone()],
            None => vec![
                home_join(".gemini/antigravity-cli"),
                home_join(".gemini/antigravity"),
            ],
        }
    }

    /// Kimi Code root (`~/.kimi-code`).
    ///
    /// Kimi Code keeps one directory per session under this root, plus a
    /// `workspaces.json` index used to recover a session's cwd when its own
    /// `state.json` omits it.
    pub fn kimi_code_dir(&self) -> PathBuf {
        self.kimi_code_dir
            .clone()
            .unwrap_or_else(|| home_join(".kimi-code"))
    }

    /// Legacy Kimi CLI root (`~/.kimi`), superseded by `~/.kimi-code`.
    pub fn kimi_legacy_dir(&self) -> PathBuf {
        self.kimi_legacy_dir
            .clone()
            .unwrap_or_else(|| home_join(".kimi"))
    }

    /// Command Code projects root (`~/.commandcode/projects`).
    pub fn command_code_dir(&self) -> PathBuf {
        self.command_code_dir
            .clone()
            .unwrap_or_else(|| home_join(".commandcode/projects"))
    }

    /// ZCode root (`~/.zcode`).
    pub fn zcode_dir(&self) -> PathBuf {
        self.zcode_dir
            .clone()
            .unwrap_or_else(|| home_join(".zcode"))
    }

    /// OpenCode root (`~/.local/share/opencode`).
    pub fn opencode_dir(&self) -> PathBuf {
        self.opencode_dir
            .clone()
            .unwrap_or_else(|| home_join(".local/share/opencode"))
    }
}

/// Default maximum byte length stored for a single `tool_calls.output`.
pub const DEFAULT_MAX_TOOL_OUTPUT_BYTES: usize = 32 * 1024;

/// Optional ingest configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct IngestConfig {
    /// Maximum byte length stored for `tool_calls.output` on ingest.
    /// `0` disables truncation (unlimited). Defaults to 32 KiB (32768).
    pub max_tool_output_bytes: usize,
}

impl Default for IngestConfig {
    fn default() -> Self {
        Self {
            max_tool_output_bytes: DEFAULT_MAX_TOOL_OUTPUT_BYTES,
        }
    }
}

/// The whole tape configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    /// Identity recorded on every row this machine writes.
    pub author_id: String,
    /// Machine identity; rows from other machines are never re-pushed.
    pub machine_id: String,
    pub db_path: PathBuf,
    pub ingest: IngestConfig,
    pub harness_paths: HarnessPaths,
    pub remotes: BTreeMap<String, RemoteConfig>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            author_id: env_nonempty("TAPE_AUTHOR")
                .or_else(|| env_nonempty("USER"))
                .or_else(|| env_nonempty("USERNAME"))
                .unwrap_or_else(|| "local".to_string()),
            machine_id: env_nonempty("TAPE_MACHINE")
                .map(|value| sanitize_machine_id(&value))
                .or_else(|| detect_hostname().map(|value| sanitize_machine_id(&value)))
                .unwrap_or_else(|| "local".to_string()),
            db_path: env_nonempty("TAPE_DB_PATH")
                .map(PathBuf::from)
                .unwrap_or_else(default_db_path),
            ingest: IngestConfig::default(),
            harness_paths: HarnessPaths::default(),
            remotes: BTreeMap::new(),
        }
    }
}

impl Config {
    /// Load configuration, optionally overriding the config file and db path.
    ///
    /// `db_override` wins over everything. A missing config file yields
    /// defaults; a malformed one is an error.
    pub fn load(config_override: Option<&Path>, db_override: Option<&Path>) -> Result<Self> {
        let path = match config_override {
            Some(path) => Some(path.to_path_buf()),
            None => match env_nonempty("TAPE_CONFIG_PATH") {
                Some(path) => Some(PathBuf::from(path)),
                None => Some(default_config_path()),
            },
        };

        let mut config = match path {
            Some(path) if path.exists() => {
                let text = fs::read_to_string(&path)
                    .with_context(|| format!("reading config {}", path.display()))?;
                let parsed: Config = toml::from_str(&text)
                    .with_context(|| format!("parsing config {}", path.display()))?;
                parsed
            }
            Some(_) => Config::default(),
            None => Config::default(),
        };

        config.db_path = expand_tilde(&config.db_path);
        if let Some(path) = db_override {
            config.db_path = path.to_path_buf();
        }

        config.harness_paths.pi_sessions_dir = config
            .harness_paths
            .pi_sessions_dir
            .as_deref()
            .map(expand_tilde);
        config.harness_paths.claude_projects_dir = config
            .harness_paths
            .claude_projects_dir
            .as_deref()
            .map(expand_tilde);
        config.harness_paths.codex_sessions_dir = config
            .harness_paths
            .codex_sessions_dir
            .as_deref()
            .map(expand_tilde);
        config.harness_paths.codex_archived_dir = config
            .harness_paths
            .codex_archived_dir
            .as_deref()
            .map(expand_tilde);
        config.harness_paths.antigravity_dir = config
            .harness_paths
            .antigravity_dir
            .as_deref()
            .map(expand_tilde);
        config.harness_paths.kimi_code_dir = config
            .harness_paths
            .kimi_code_dir
            .as_deref()
            .map(expand_tilde);
        config.harness_paths.kimi_legacy_dir = config
            .harness_paths
            .kimi_legacy_dir
            .as_deref()
            .map(expand_tilde);
        config.harness_paths.command_code_dir = config
            .harness_paths
            .command_code_dir
            .as_deref()
            .map(expand_tilde);
        config.harness_paths.zcode_dir =
            config.harness_paths.zcode_dir.as_deref().map(expand_tilde);
        config.harness_paths.opencode_dir = config
            .harness_paths
            .opencode_dir
            .as_deref()
            .map(expand_tilde);

        Ok(config)
    }

    /// Resolve a config value that may use `env:VAR_NAME` indirection.
    ///
    /// Plain values are returned unchanged. A missing or empty environment
    /// variable is an error so sync fails loudly instead of sending an empty
    /// credential.
    pub fn resolve_env_value(value: &str) -> Result<String> {
        match value.strip_prefix("env:") {
            None => Ok(value.to_string()),
            Some(var) => {
                let var = var.trim();
                if var.is_empty() {
                    bail!("invalid credential indirection: 'env:' with no variable name");
                }
                match env::var(var) {
                    Ok(found) if !found.is_empty() => Ok(found),
                    _ => bail!("environment variable {var} is not set (or empty)"),
                }
            }
        }
    }

    /// Remotes that should receive rows for `repo_slug`.
    ///
    /// Personal remotes with no `repos` patterns take every repo; team remotes
    /// with no patterns take none. Sorted by remote name (BTreeMap order).
    pub fn remotes_for_repo(&self, repo_slug: Option<&str>) -> Vec<(&str, &RemoteConfig)> {
        self.remotes
            .iter()
            .filter(|(_, remote)| remote_matches_repo(remote, repo_slug))
            .map(|(name, remote)| (name.as_str(), remote))
            .collect()
    }

    /// Whether transcripts are pushed to this remote.
    pub fn should_sync_transcripts(&self, remote: &RemoteConfig) -> bool {
        remote
            .sync_transcripts
            .unwrap_or(matches!(remote.kind, RemoteKind::Personal))
    }
}

fn remote_matches_repo(remote: &RemoteConfig, repo_slug: Option<&str>) -> bool {
    if remote.repos.is_empty() {
        return matches!(remote.kind, RemoteKind::Personal);
    }
    let Some(slug) = repo_slug else {
        return false;
    };
    remote.repos.iter().any(|pattern| match Glob::new(pattern) {
        Ok(glob) => glob.compile_matcher().is_match(slug),
        // A malformed glob should not silently match everything; treat it as
        // an exact repository name instead.
        Err(_) => pattern == slug,
    })
}

/// Normalize a git remote URL into `host/org/repo`.
///
/// Handles `git@github.com:org/repo.git`, `https://github.com/org/repo.git`,
/// `ssh://git@github.com/org/repo`, ports, trailing slashes and `.git`
/// suffixes. The host is lowercased; the path is preserved.
pub fn normalize_repo_slug(remote_url: &str) -> String {
    let mut rest = remote_url.trim();
    if rest.is_empty() {
        return String::new();
    }

    // Strip scheme (`https://`, `ssh://`, `git://`, `file://`, ...).
    if let Some(idx) = rest.find("://") {
        rest = &rest[idx + 3..];
    }

    // Strip userinfo (`git@`, `user:pass@`) when it precedes the path.
    if let Some(at) = rest.find('@') {
        let first_slash = rest.find('/').unwrap_or(rest.len());
        if at < first_slash {
            rest = &rest[at + 1..];
        }
    }

    let first_slash = rest.find('/');
    let first_colon = rest.find(':');
    let is_scp = match (first_colon, first_slash) {
        (Some(colon), Some(slash)) => colon < slash,
        (Some(_), None) => true,
        _ => false,
    };

    let (host, path) = if is_scp {
        let colon = first_colon.expect("checked above");
        let after = &rest[colon + 1..];
        let segment = after.split('/').next().unwrap_or(after);
        let looks_like_port = !segment.is_empty()
            && segment.chars().all(|ch| ch.is_ascii_digit())
            && after.contains('/');
        if looks_like_port {
            let slash = rest.find('/').expect("checked above");
            (rest[..colon].to_string(), rest[slash + 1..].to_string())
        } else {
            (rest[..colon].to_string(), after.to_string())
        }
    } else if let Some(slash) = first_slash {
        let host_raw = &rest[..slash];
        let host = host_raw.split(':').next().unwrap_or(host_raw);
        (host.to_string(), rest[slash + 1..].to_string())
    } else {
        return trim_repo_path(rest);
    };

    let host = host.trim_end_matches('.').to_ascii_lowercase();
    let path = trim_repo_path(&path);
    if host.is_empty() {
        path
    } else if path.is_empty() {
        host
    } else {
        format!("{host}/{path}")
    }
}

fn trim_repo_path(path: &str) -> String {
    let mut path = path.trim().trim_matches('/').to_string();
    if path.to_ascii_lowercase().ends_with(".git") {
        path.truncate(path.len() - 4);
    }
    path.trim_end_matches('/').to_string()
}

/// Detect repository slug and git branch for `dir`.
///
/// Walks up ancestors looking for `.git` (directory **or** gitdir file, so
/// worktrees and submodules work). Returns `(repo_slug, branch)`; either half
/// may be `None` (detached HEAD, no `origin` remote, not a git checkout).
pub fn detect_repo_info(dir: &Path) -> (Option<String>, Option<String>) {
    let Some(git_dir) = find_git_dir(dir) else {
        return (None, None);
    };

    let branch = read_head_branch(&git_dir);
    let common_dir = read_commondir(&git_dir);
    let repo_slug = read_origin_url(&common_dir.join("config"))
        .map(|url| normalize_repo_slug(&url))
        .filter(|slug| !slug.is_empty());

    (repo_slug, branch)
}

fn find_git_dir(start: &Path) -> Option<PathBuf> {
    for ancestor in start.ancestors() {
        let candidate = ancestor.join(".git");
        match fs::metadata(&candidate) {
            Ok(meta) if meta.is_dir() => return Some(candidate),
            Ok(meta) if meta.is_file() => {
                let contents = fs::read_to_string(&candidate).ok()?;
                let target = contents.trim().strip_prefix("gitdir:")?.trim();
                let target = PathBuf::from(target);
                let resolved = if target.is_absolute() {
                    target
                } else {
                    ancestor.join(target)
                };
                return Some(resolved);
            }
            _ => continue,
        }
    }
    None
}

fn read_commondir(git_dir: &Path) -> PathBuf {
    let commondir = git_dir.join("commondir");
    let Ok(contents) = fs::read_to_string(&commondir) else {
        return git_dir.to_path_buf();
    };
    let value = contents.trim();
    if value.is_empty() {
        return git_dir.to_path_buf();
    }
    let path = PathBuf::from(value);
    if path.is_absolute() {
        path
    } else {
        git_dir.join(path)
    }
}

fn read_head_branch(git_dir: &Path) -> Option<String> {
    let head = fs::read_to_string(git_dir.join("HEAD")).ok()?;
    let head = head.trim();
    let reference = head.strip_prefix("ref:")?.trim();
    reference
        .strip_prefix("refs/heads/")
        .map(|branch| branch.to_string())
        .or_else(|| Some(reference.to_string()))
        .filter(|branch| !branch.is_empty())
}

fn read_origin_url(config_path: &Path) -> Option<String> {
    let contents = fs::read_to_string(config_path).ok()?;
    let mut in_origin = false;
    for raw in contents.lines() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if line.starts_with('[') {
            let header = line.trim_start_matches('[').trim_end_matches(']').trim();
            let mut parts = header.splitn(2, char::is_whitespace);
            let section = parts.next().unwrap_or("").trim();
            let subsection = parts.next().unwrap_or("").trim().trim_matches('"');
            in_origin =
                section.eq_ignore_ascii_case("remote") && subsection.eq_ignore_ascii_case("origin");
            continue;
        }
        if !in_origin {
            continue;
        }
        if let Some((key, value)) = line.split_once('=') {
            if key.trim().eq_ignore_ascii_case("url") {
                let value = value.trim().trim_matches('"');
                if !value.is_empty() {
                    return Some(value.to_string());
                }
            }
        }
    }
    None
}

/// `~/.config/tape/config.toml`, honoring `XDG_CONFIG_HOME`.
pub fn default_config_path() -> PathBuf {
    if let Some(xdg) = env_nonempty("XDG_CONFIG_HOME") {
        return PathBuf::from(xdg).join("tape").join("config.toml");
    }
    home_join(".config/tape/config.toml")
}

/// `~/.local/share/tape/memory.db`.
pub fn default_db_path() -> PathBuf {
    home_join(".local/share/tape/memory.db")
}

fn home_join(relative: &str) -> PathBuf {
    match dirs::home_dir() {
        Some(home) => home.join(relative),
        None => PathBuf::from(relative),
    }
}

fn expand_tilde(path: &Path) -> PathBuf {
    let Some(raw) = path.to_str() else {
        return path.to_path_buf();
    };
    if raw == "~" {
        return dirs::home_dir().unwrap_or_else(|| path.to_path_buf());
    }
    if let Some(rest) = raw.strip_prefix("~/") {
        if let Some(home) = dirs::home_dir() {
            return home.join(rest);
        }
    }
    path.to_path_buf()
}

fn env_nonempty(key: &str) -> Option<String> {
    match env::var(key) {
        Ok(value) if !value.trim().is_empty() => Some(value.trim().to_string()),
        _ => None,
    }
}

fn detect_hostname() -> Option<String> {
    for key in ["HOSTNAME", "HOST"] {
        if let Some(value) = env_nonempty(key) {
            return Some(value);
        }
    }
    for path in ["/etc/hostname", "/proc/sys/kernel/hostname"] {
        if let Ok(value) = fs::read_to_string(path) {
            let value = value.trim();
            if !value.is_empty() {
                return Some(value.to_string());
            }
        }
    }
    let output = Command::new("hostname").output().ok()?;
    if !output.status.success() {
        return None;
    }
    let value = String::from_utf8(output.stdout).ok()?;
    let value = value.trim();
    if value.is_empty() {
        None
    } else {
        Some(value.to_string())
    }
}

/// Machine ids end up in object-store keys, so keep them boring.
fn sanitize_machine_id(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.trim().chars() {
        if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-') {
            out.push(ch.to_ascii_lowercase());
        } else {
            out.push('-');
        }
    }
    let out = out.trim_matches('-').to_string();
    if out.is_empty() {
        "local".to_string()
    } else {
        out
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn write(path: &Path, contents: &str) {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(path, contents).unwrap();
    }

    #[test]
    fn normalize_repo_slug_handles_common_urls() {
        assert_eq!(
            normalize_repo_slug("git@github.com:org/repo.git"),
            "github.com/org/repo"
        );
        assert_eq!(
            normalize_repo_slug("https://github.com/org/repo.git"),
            "github.com/org/repo"
        );
        assert_eq!(
            normalize_repo_slug("ssh://git@github.com/org/repo"),
            "github.com/org/repo"
        );
        assert_eq!(
            normalize_repo_slug("https://GitHub.com/Org/Repo.git/"),
            "github.com/Org/Repo"
        );
        assert_eq!(
            normalize_repo_slug("git@github.com:Org/Repo"),
            "github.com/Org/Repo"
        );
        assert_eq!(
            normalize_repo_slug("ssh://git@github.com:22/org/repo"),
            "github.com/org/repo"
        );
        assert_eq!(
            normalize_repo_slug("https://user:token@github.com/org/repo"),
            "github.com/org/repo"
        );
        assert_eq!(
            normalize_repo_slug("github.com/org/repo"),
            "github.com/org/repo"
        );
        assert_eq!(normalize_repo_slug("  "), "");
    }

    #[test]
    fn detect_repo_info_walks_up_to_git_dir() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("project");
        write(
            &root.join(".git/config"),
            "[core]\n\trepositoryformatversion = 0\n\
             [remote \"origin\"]\n\turl = git@github.com:acme/tape.git\n\tfetch = +refs/heads/*\n\
             [branch \"main\"]\n\tremote = origin\n",
        );
        write(&root.join(".git/HEAD"), "ref: refs/heads/feature/x\n");

        let nested = root.join("src").join("deep");
        fs::create_dir_all(&nested).unwrap();

        let (slug, branch) = detect_repo_info(&nested);
        assert_eq!(slug.as_deref(), Some("github.com/acme/tape"));
        assert_eq!(branch.as_deref(), Some("feature/x"));
    }

    #[test]
    fn detect_repo_info_supports_worktree_gitdir_files() {
        let dir = tempfile::tempdir().unwrap();
        let main = dir.path().join("main");
        let worktree = dir.path().join("worktree");
        // Main checkout metadata: origin lives in the common dir.
        write(
            &main.join(".git/config"),
            "[remote \"origin\"]\n\turl = https://github.com/acme/tape.git\n",
        );
        // Worktree metadata: .git file -> per-worktree gitdir, commondir -> main.
        write(&main.join(".git/worktrees/wt/commondir"), "../..\n");
        write(
            &main.join(".git/worktrees/wt/HEAD"),
            "ref: refs/heads/wt-branch\n",
        );
        fs::create_dir_all(&worktree).unwrap();
        write(
            &worktree.join(".git"),
            &format!("gitdir: {}\n", main.join(".git/worktrees/wt").display()),
        );

        let (slug, branch) = detect_repo_info(&worktree);
        assert_eq!(slug.as_deref(), Some("github.com/acme/tape"));
        assert_eq!(branch.as_deref(), Some("wt-branch"));
    }

    #[test]
    fn detect_repo_info_returns_none_outside_a_repo() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(detect_repo_info(dir.path()), (None, None));
    }

    #[test]
    fn config_loads_from_a_file() {
        let dir = tempfile::tempdir().unwrap();
        let config_path = dir.path().join("config.toml");
        let db_path = dir.path().join("data/memory.db");
        write(
            &config_path,
            &format!(
                "author_id = \"alice\"\n\
                 machine_id = \"laptop\"\n\
                 db_path = \"{}\"\n\
                 \n\
                 [harness_paths]\n\
                 pi_sessions_dir = \"{}\"\n\
                 \n\
                 [remotes.personal]\n\
                 bucket = \"tape-memory\"\n\
                 endpoint = \"https://abc.r2.cloudflarestorage.com\"\n\
                 access_key_id = \"env:TAPE_TEST_ACCESS_KEY\"\n\
                 secret_access_key = \"literal-secret\"\n\
                 prefix = \"memory/\"\n\
                 \n\
                 [remotes.team]\n\
                 kind = \"team\"\n\
                 bucket = \"tape-team\"\n\
                 repos = [\"github.com/acme/*\"]\n",
                db_path.display(),
                dir.path().join("sessions").display()
            ),
        );

        let config = Config::load(Some(&config_path), None).unwrap();
        assert_eq!(config.author_id, "alice");
        assert_eq!(config.machine_id, "laptop");
        assert_eq!(config.db_path, db_path);
        assert_eq!(
            config.harness_paths.pi_sessions(),
            dir.path().join("sessions")
        );
        assert_eq!(
            config.harness_paths.claude_projects(),
            home_join(".claude/projects")
        );

        let personal = &config.remotes["personal"];
        assert_eq!(personal.kind, RemoteKind::Personal);
        assert_eq!(personal.region_or_default(), "auto");
        assert_eq!(personal.bucket, "tape-memory");
        assert!(config.should_sync_transcripts(personal));

        let team = &config.remotes["team"];
        assert_eq!(team.kind, RemoteKind::Team);
        assert!(!config.should_sync_transcripts(team));

        // --db wins over the config file.
        let override_path = dir.path().join("override.db");
        let config = Config::load(Some(&config_path), Some(&override_path)).unwrap();
        assert_eq!(config.db_path, override_path);
    }

    #[test]
    fn missing_config_file_falls_back_to_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("nope.toml");
        let config = Config::load(Some(&missing), None).unwrap();
        assert!(!config.author_id.is_empty());
        assert!(!config.machine_id.is_empty());
        assert!(config.db_path.ends_with("tape/memory.db"));
        assert!(config.remotes.is_empty());
    }

    #[test]
    fn broken_config_file_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        write(&path, "author_id = [not valid toml\n");
        assert!(Config::load(Some(&path), None).is_err());
    }

    #[test]
    fn remotes_for_repo_respects_kind_and_globs() {
        let config = Config {
            remotes: BTreeMap::from([
                (
                    "a-personal".to_string(),
                    RemoteConfig {
                        kind: RemoteKind::Personal,
                        bucket: "p".to_string(),
                        ..Default::default()
                    },
                ),
                (
                    "b-team".to_string(),
                    RemoteConfig {
                        kind: RemoteKind::Team,
                        bucket: "t".to_string(),
                        repos: vec!["github.com/acme/*".to_string()],
                        ..Default::default()
                    },
                ),
                (
                    "c-team-empty".to_string(),
                    RemoteConfig {
                        kind: RemoteKind::Team,
                        bucket: "e".to_string(),
                        ..Default::default()
                    },
                ),
            ]),
            ..Default::default()
        };

        let all = config.remotes_for_repo(Some("github.com/acme/tape"));
        let names: Vec<&str> = all.iter().map(|(name, _)| *name).collect();
        assert_eq!(names, vec!["a-personal", "b-team"]);

        let other = config.remotes_for_repo(Some("github.com/other/repo"));
        let names: Vec<&str> = other.iter().map(|(name, _)| *name).collect();
        assert_eq!(names, vec!["a-personal"]);

        let unknown = config.remotes_for_repo(None);
        let names: Vec<&str> = unknown.iter().map(|(name, _)| *name).collect();
        assert_eq!(names, vec!["a-personal"]);
    }

    #[test]
    fn should_sync_transcripts_can_be_overridden() {
        let mut remote = RemoteConfig::default();
        assert!(Config::default().should_sync_transcripts(&remote));

        remote.kind = RemoteKind::Team;
        assert!(!Config::default().should_sync_transcripts(&remote));

        remote.sync_transcripts = Some(true);
        assert!(Config::default().should_sync_transcripts(&remote));

        let personal = RemoteConfig {
            kind: RemoteKind::Personal,
            sync_transcripts: Some(false),
            ..Default::default()
        };
        assert!(!Config::default().should_sync_transcripts(&personal));
    }

    #[test]
    fn resolve_env_value_supports_indirection() {
        env::set_var("TAPE_TEST_RESOLVE_KEY", "s3cret");
        assert_eq!(
            Config::resolve_env_value("env:TAPE_TEST_RESOLVE_KEY").unwrap(),
            "s3cret"
        );
        assert_eq!(
            Config::resolve_env_value("plain-value").unwrap(),
            "plain-value"
        );
        assert!(Config::resolve_env_value("env:TAPE_TEST_UNSET_KEY").is_err());
        assert!(Config::resolve_env_value("env:").is_err());
    }

    #[test]
    fn tilde_paths_are_expanded() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        write(
            &path,
            "[harness_paths]\npi_sessions_dir = \"~/pi-sessions\"\n",
        );
        let config = Config::load(Some(&path), None).unwrap();
        let expected = dirs::home_dir().unwrap().join("pi-sessions");
        assert_eq!(config.harness_paths.pi_sessions(), expected);
    }

    #[test]
    fn antigravity_dir_expands_tilde_and_wins_over_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        write(&path, "[harness_paths]\nantigravity_dir = \"~/agy\"\n");
        let config = Config::load(Some(&path), None).unwrap();
        assert_eq!(
            config.harness_paths.antigravity_dirs(),
            vec![dirs::home_dir().unwrap().join("agy")]
        );
    }

    #[test]
    fn antigravity_dirs_default_to_both_app_data_roots() {
        let paths = HarnessPaths::default();
        let home = dirs::home_dir().unwrap();
        assert_eq!(
            paths.antigravity_dirs(),
            vec![
                home.join(".gemini/antigravity-cli"),
                home.join(".gemini/antigravity"),
            ]
        );
    }

    #[test]
    fn new_harness_dirs_default_to_home_and_expand_tilde() {
        let paths = HarnessPaths::default();
        let home = dirs::home_dir().unwrap();
        assert_eq!(paths.kimi_code_dir(), home.join(".kimi-code"));
        assert_eq!(paths.kimi_legacy_dir(), home.join(".kimi"));
        assert_eq!(paths.command_code_dir(), home.join(".commandcode/projects"));
        assert_eq!(paths.zcode_dir(), home.join(".zcode"));
        assert_eq!(paths.opencode_dir(), home.join(".local/share/opencode"));

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        write(
            &path,
            "[harness_paths]\n\
             kimi_code_dir = \"~/kc\"\n\
             kimi_legacy_dir = \"~/kl\"\n\
             command_code_dir = \"~/cc\"\n\
             zcode_dir = \"~/zc\"\n\
             opencode_dir = \"~/oc\"\n",
        );
        let config = Config::load(Some(&path), None).unwrap();
        assert_eq!(config.harness_paths.kimi_code_dir(), home.join("kc"));
        assert_eq!(config.harness_paths.kimi_legacy_dir(), home.join("kl"));
        assert_eq!(config.harness_paths.command_code_dir(), home.join("cc"));
        assert_eq!(config.harness_paths.zcode_dir(), home.join("zc"));
        assert_eq!(config.harness_paths.opencode_dir(), home.join("oc"));
    }

    #[test]
    fn machine_ids_are_filesystem_safe() {
        assert_eq!(
            sanitize_machine_id("Alices MacBook Pro.local"),
            "alices-macbook-pro.local"
        );
        assert_eq!(sanitize_machine_id("  "), "local");
        assert_eq!(sanitize_machine_id("BOX-1"), "box-1");
    }

    #[test]
    fn ingest_max_tool_output_bytes_defaults_and_overrides() {
        let default_cfg = Config::default();
        assert_eq!(
            default_cfg.ingest.max_tool_output_bytes,
            DEFAULT_MAX_TOOL_OUTPUT_BYTES
        );
        assert_eq!(DEFAULT_MAX_TOOL_OUTPUT_BYTES, 32_768);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        write(&path, "[ingest]\nmax_tool_output_bytes = 4096\n");
        let cfg = Config::load(Some(&path), None).unwrap();
        assert_eq!(cfg.ingest.max_tool_output_bytes, 4096);

        write(&path, "[ingest]\nmax_tool_output_bytes = 0\n");
        let unlimited = Config::load(Some(&path), None).unwrap();
        assert_eq!(unlimited.ingest.max_tool_output_bytes, 0);
    }
}
