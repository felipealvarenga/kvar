use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

use sha2::{Digest, Sha256};
use thiserror::Error;

const REPO: &str = "felipealvarenga/kvar";
static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Error)]
pub enum UpdateError {
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
    #[error("{0}")]
    Failed(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UpdateOutcome {
    AlreadyUpToDate {
        current: String,
    },
    Available {
        current: String,
        latest: String,
    },
    Updated {
        from: String,
        to: String,
        binary: PathBuf,
    },
}

/// Check GitHub Releases for a newer version than the running binary (non-blocking 2 s timeout).
pub fn check_for_update() -> Option<String> {
    if std::env::var("KVAR_NO_UPDATE_CHECK")
        .is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))
    {
        return None;
    }
    let latest = fetch_latest_tag(2).ok()?;
    is_newer_version(env!("CARGO_PKG_VERSION"), &latest).then_some(latest)
}

/// Check for updates or download, SHA-256 verify, and atomically replace the running `kvar` binary.
pub fn run_update(
    check_only: bool,
    requested_version: Option<&str>,
) -> Result<UpdateOutcome, UpdateError> {
    let current = format!("v{}", env!("CARGO_PKG_VERSION"));
    let tag = match requested_version {
        Some(raw) => normalize_release_tag(raw)?,
        None => fetch_latest_tag(10)?,
    };

    if requested_version.is_none() && !is_newer_version(env!("CARGO_PKG_VERSION"), &tag) {
        return Ok(UpdateOutcome::AlreadyUpToDate { current });
    }
    if check_only {
        return Ok(UpdateOutcome::Available {
            current,
            latest: tag,
        });
    }

    let target = release_target_triple()?;
    let pkg = format!("kvar-{tag}-{target}");
    let asset = format!("{pkg}.tar.gz");
    let base_url = format!("https://github.com/{REPO}/releases/download/{tag}");

    let tmp_dir = TempDirGuard::create()?;
    let archive_path = tmp_dir.path().join(&asset);
    let sums_path = tmp_dir.path().join("SHA256SUMS.txt");

    curl_download(&format!("{base_url}/{asset}"), &archive_path)?;
    curl_download(&format!("{base_url}/SHA256SUMS.txt"), &sums_path)?;

    let sums_text = fs::read_to_string(&sums_path)?;
    verify_archive_checksum(&archive_path, &asset, &sums_text)?;

    let extracted = extract_binary_from_tarball(&archive_path, tmp_dir.path(), &pkg)?;
    let exe = resolve_current_exe_target()?;
    replace_binary_atomic(&extracted, &exe)?;

    Ok(UpdateOutcome::Updated {
        from: current,
        to: tag,
        binary: exe,
    })
}

fn release_target_triple() -> Result<&'static str, UpdateError> {
    match (std::env::consts::OS, std::env::consts::ARCH) {
        ("linux", "x86_64") => Ok("x86_64-unknown-linux-musl"),
        ("linux", "aarch64") => Ok("aarch64-unknown-linux-musl"),
        ("macos", "aarch64") => Ok("aarch64-apple-darwin"),
        ("macos", "x86_64") => Ok("x86_64-apple-darwin"),
        (os, arch) => Err(UpdateError::Failed(format!(
            "no prebuilt binary for {os}/{arch}; update from source with `cargo install --git https://github.com/{REPO}`"
        ))),
    }
}

fn normalize_release_tag(raw: &str) -> Result<String, UpdateError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(UpdateError::Failed("version cannot be empty".into()));
    }
    let tag = if trimmed.starts_with('v') {
        trimmed.to_string()
    } else {
        format!("v{trimmed}")
    };
    if !tag
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
        || tag.contains("..")
    {
        return Err(UpdateError::Failed(format!("invalid release tag: {raw}")));
    }
    Ok(tag)
}

fn fetch_latest_tag(timeout_secs: u64) -> Result<String, UpdateError> {
    let url = format!("https://github.com/{REPO}/releases/latest");
    let timeout = timeout_secs.to_string();
    let out = Command::new("curl")
        .args([
            "-fsSLI",
            "--max-time",
            &timeout,
            "-o",
            "/dev/null",
            "-w",
            "%{url_effective}",
            &url,
        ])
        .output()
        .map_err(|e| UpdateError::Failed(format!("failed to run curl: {e}")))?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        return Err(UpdateError::Failed(format!(
            "failed to check latest release: {}",
            stderr.trim()
        )));
    }
    let effective = String::from_utf8_lossy(&out.stdout);
    parse_tag_from_redirect_url(effective.trim())
        .ok_or_else(|| UpdateError::Failed("could not resolve latest release tag".into()))
}

fn parse_tag_from_redirect_url(url: &str) -> Option<String> {
    let (_, rest) = url.split_once("/releases/tag/")?;
    let tag = rest.split(['/', '?', '#']).next()?.trim();
    if tag.is_empty() {
        None
    } else {
        Some(tag.to_string())
    }
}

fn parse_semver(raw: &str) -> Option<(u64, u64, u64)> {
    let clean = raw.trim().strip_prefix('v').unwrap_or(raw.trim());
    let core = clean.split(['-', '+']).next()?;
    let mut parts = core.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    let patch = parts.next()?.parse().ok()?;
    if parts.next().is_some() {
        return None;
    }
    Some((major, minor, patch))
}

fn is_newer_version(current: &str, candidate: &str) -> bool {
    match (parse_semver(current), parse_semver(candidate)) {
        (Some(cur), Some(cand)) => cand > cur,
        _ => false,
    }
}

fn curl_download(url: &str, dest: &Path) -> Result<(), UpdateError> {
    let status = Command::new("curl")
        .args(["-fsSL", "--max-time", "60", "-o"])
        .arg(dest)
        .arg(url)
        .status()
        .map_err(|e| UpdateError::Failed(format!("failed to run curl: {e}")))?;
    if !status.success() {
        return Err(UpdateError::Failed(format!("download failed: {url}")));
    }
    Ok(())
}

fn parse_checksum_for_asset(sums_text: &str, asset: &str) -> Option<String> {
    for line in sums_text.lines() {
        let mut parts = line.split_whitespace();
        let Some(hash) = parts.next() else {
            continue;
        };
        let Some(name) = parts.next() else {
            continue;
        };
        if name.trim_start_matches('*') == asset && hash.len() == 64 {
            return Some(hash.to_ascii_lowercase());
        }
    }
    None
}

fn sha256_file(path: &Path) -> Result<String, UpdateError> {
    let mut file = File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 16_384];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

fn verify_archive_checksum(
    archive_path: &Path,
    asset: &str,
    sums_text: &str,
) -> Result<(), UpdateError> {
    let expected = parse_checksum_for_asset(sums_text, asset).ok_or_else(|| {
        UpdateError::Failed(format!("checksum for {asset} not found in SHA256SUMS.txt"))
    })?;
    let actual = sha256_file(archive_path)?;
    if actual != expected {
        return Err(UpdateError::Failed(format!(
            "SHA-256 mismatch for {asset} (expected {expected}, got {actual})"
        )));
    }
    Ok(())
}

fn extract_binary_from_tarball(
    archive_path: &Path,
    tmp_dir: &Path,
    pkg: &str,
) -> Result<PathBuf, UpdateError> {
    let member = format!("{pkg}/kvar");
    let status = Command::new("tar")
        .args(["-xzf"])
        .arg(archive_path)
        .arg("-C")
        .arg(tmp_dir)
        .arg(&member)
        .status()
        .map_err(|e| UpdateError::Failed(format!("failed to run tar: {e}")))?;
    if !status.success() {
        return Err(UpdateError::Failed(format!(
            "failed to extract {member} from release archive"
        )));
    }
    let extracted = tmp_dir.join(&member);
    if !extracted.is_file() {
        return Err(UpdateError::Failed(format!(
            "extracted binary missing at {}",
            extracted.display()
        )));
    }
    Ok(extracted)
}

fn resolve_current_exe_target() -> Result<PathBuf, UpdateError> {
    let exe = std::env::current_exe()?;
    if exe
        .symlink_metadata()
        .is_ok_and(|m| m.file_type().is_symlink())
    {
        Ok(fs::canonicalize(exe)?)
    } else {
        Ok(exe)
    }
}

fn replace_binary_atomic(src: &Path, dest: &Path) -> Result<(), UpdateError> {
    let parent = dest
        .parent()
        .ok_or_else(|| UpdateError::Failed(format!("invalid binary path: {}", dest.display())))?;
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let stage = parent.join(format!(".kvar.update-{}-{seq}.tmp", std::process::id()));

    let mut reader = File::open(src)?;
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o755);
    }
    let mut out = opts.open(&stage)?;
    let mut buf = [0u8; 16_384];
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        if let Err(err) = out.write_all(&buf[..n]) {
            let _ = fs::remove_file(&stage);
            return Err(err.into());
        }
    }
    if let Err(err) = out.sync_all() {
        let _ = fs::remove_file(&stage);
        return Err(err.into());
    }
    drop(out);
    if let Err(err) = fs::rename(&stage, dest) {
        let _ = fs::remove_file(&stage);
        return Err(err.into());
    }
    Ok(())
}

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn create() -> Result<Self, UpdateError> {
        let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("kvar-update-{}-{seq}", std::process::id()));
        fs::create_dir(&dir)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))?;
        }
        Ok(Self(dir))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn parses_tags_versions_and_checksums() {
        assert_eq!(
            parse_tag_from_redirect_url(
                "https://github.com/felipealvarenga/kvar/releases/tag/v0.2.0"
            ),
            Some("v0.2.0".to_string())
        );
        assert_eq!(
            parse_tag_from_redirect_url("https://github.com/felipealvarenga/kvar/releases"),
            None
        );

        assert!(is_newer_version("0.1.1", "v0.1.2"));
        assert!(is_newer_version("0.1.2", "v0.1.10"));
        assert!(is_newer_version("0.1.9", "v0.2.0"));
        assert!(!is_newer_version("0.1.1", "v0.1.1"));
        assert!(!is_newer_version("0.2.0", "v0.1.9"));

        let hash = "a".repeat(64);
        let sums = format!("{hash}  kvar-v0.1.2-x86_64-unknown-linux-musl.tar.gz\n");
        assert_eq!(
            parse_checksum_for_asset(&sums, "kvar-v0.1.2-x86_64-unknown-linux-musl.tar.gz"),
            Some(hash)
        );
        assert_eq!(parse_checksum_for_asset(&sums, "other.tar.gz"), None);

        assert_eq!(
            normalize_release_tag("0.1.2").ok().as_deref(),
            Some("v0.1.2")
        );
        assert!(normalize_release_tag("../v0.1.2").is_err());
        assert!(normalize_release_tag("v0.1.2/evil").is_err());
    }

    #[test]
    fn checksum_verification_and_atomic_swap_work() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempDir::new()?;
        let archive = tmp
            .path()
            .join("kvar-v0.1.2-x86_64-unknown-linux-musl.tar.gz");
        fs::write(&archive, b"fake tarball bytes")?;
        let good_hash = sha256_file(&archive)?;
        let good_sums = format!("{good_hash}  kvar-v0.1.2-x86_64-unknown-linux-musl.tar.gz\n");
        verify_archive_checksum(
            &archive,
            "kvar-v0.1.2-x86_64-unknown-linux-musl.tar.gz",
            &good_sums,
        )?;

        let bad_sums = format!(
            "{}  kvar-v0.1.2-x86_64-unknown-linux-musl.tar.gz\n",
            "0".repeat(64)
        );
        assert!(
            verify_archive_checksum(
                &archive,
                "kvar-v0.1.2-x86_64-unknown-linux-musl.tar.gz",
                &bad_sums,
            )
            .is_err()
        );

        let src = tmp.path().join("new-kvar");
        let dst = tmp.path().join("kvar");
        fs::write(&src, b"new-binary")?;
        fs::write(&dst, b"old-binary")?;
        replace_binary_atomic(&src, &dst)?;
        assert_eq!(fs::read(&dst)?, b"new-binary");
        Ok(())
    }
}
