use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use sha2::{Digest, Sha256};

use super::{SubscriptionMode, SubscriptionView, TopicError, TopicSubscription};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GitContext {
    pub worktree_root: PathBuf,
    pub git_dir: PathBuf,
    pub common_dir: PathBuf,
    pub repo_name: String,
    pub branch: String,
}

pub fn normalize_topic(raw: &str) -> Result<String, TopicError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(TopicError::InvalidTopic("topic cannot be empty".into()));
    }
    let mut out = String::with_capacity(trimmed.len());
    let mut prev_slash = false;
    for ch in trimmed.chars() {
        let mapped = match ch {
            'a'..='z' | '0'..='9' | '-' | '_' | '.' => ch,
            'A'..='Z' => ch.to_ascii_lowercase(),
            '/' | '\\' => '/',
            ' ' | ':' => '-',
            _ => continue,
        };
        if mapped == '/' {
            if out.is_empty() || prev_slash {
                continue;
            }
            prev_slash = true;
            out.push('/');
        } else {
            prev_slash = false;
            out.push(mapped);
        }
    }
    let cleaned = out.trim_matches('/').trim_matches('-').to_string();
    if cleaned.is_empty() || cleaned.contains("..") {
        return Err(TopicError::InvalidTopic(format!("invalid topic: {raw}")));
    }
    if cleaned.len() > 120 {
        return Err(TopicError::InvalidTopic(
            "topic exceeds 120 characters".into(),
        ));
    }
    Ok(cleaned)
}

pub fn parse_slot_id(raw: &str) -> Result<(&'static str, String), TopicError> {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("goal") {
        return Ok(("goal", "goal".to_string()));
    }
    let Some((raw_kind, raw_key)) = trimmed.split_once(':') else {
        return Err(TopicError::InvalidInput(format!(
            "slot must be 'goal' or '<kind>:<key>' (e.g. 'rule:currency'), got: {raw}"
        )));
    };
    let kind = normalize_slot_kind(raw_kind)?;
    if kind == "goal" {
        return Ok(("goal", "goal".to_string()));
    }
    let slug = slug_segment(raw_key);
    if slug.is_empty() {
        return Err(TopicError::InvalidInput(format!(
            "slot '{kind}:<key>' requires a non-empty key"
        )));
    }
    Ok((kind, format!("{kind}:{slug}")))
}

pub(super) fn normalize_slot_kind(raw: &str) -> Result<&'static str, TopicError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "goal" => Ok("goal"),
        "rule" => Ok("rule"),
        "decision" => Ok("decision"),
        "dead_end" | "dead-end" | "deadend" => Ok("dead_end"),
        "blocked" | "blocker" => Ok("blocked"),
        other => Err(TopicError::InvalidInput(format!(
            "unknown slot kind '{other}' (expected goal, rule, decision, dead_end, blocked)"
        ))),
    }
}

pub(super) fn normalize_slot_status(raw: &str) -> Result<&'static str, TopicError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "" | "active" => Ok("active"),
        "resolved" | "done" => Ok("resolved"),
        other => Err(TopicError::InvalidInput(format!(
            "unknown slot status '{other}' (expected active or resolved)"
        ))),
    }
}

fn slug_segment(raw: &str) -> String {
    let mut out = String::new();
    let mut prev_dash = false;
    for ch in raw.trim().chars() {
        let mapped = match ch {
            'a'..='z' | '0'..='9' => ch,
            'A'..='Z' => ch.to_ascii_lowercase(),
            '-' | '_' | ' ' | '/' | '.' | ':' => '-',
            _ => continue,
        };
        if mapped == '-' {
            if !out.is_empty() && !prev_dash {
                out.push('-');
                prev_dash = true;
            }
        } else {
            out.push(mapped);
            prev_dash = false;
        }
    }
    out.trim_matches('-').chars().take(64).collect()
}

pub fn parse_topic_spec_list(raw: &str) -> Vec<TopicSubscription> {
    let mut out = Vec::new();
    for part in raw.split([',', '\n', ' ', '\t']) {
        let trimmed = part.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let (name_part, mode) = if let Some(stripped) = trimmed.strip_suffix(":ro") {
            (stripped, SubscriptionMode::ReadOnly)
        } else if let Some(stripped) = trimmed.strip_suffix(":rw") {
            (stripped, SubscriptionMode::ReadWrite)
        } else {
            (trimmed, SubscriptionMode::ReadWrite)
        };
        if let Ok(topic) = normalize_topic(name_part)
            && !out.iter().any(|s: &TopicSubscription| s.topic == topic)
        {
            out.push(TopicSubscription {
                topic,
                mode,
                view: SubscriptionView::All,
            });
        }
    }
    out
}

const MAX_WORKTREE_SLUG_CHARS: usize = 32;

/// The automatic topics of the Git checkout that contains a directory.
pub(super) struct Checkout {
    pub(super) repo_topic: String,
    pub(super) linked: Option<LinkedWorktree>,
}

pub(super) struct LinkedWorktree {
    pub(super) topic: String,
    pub(super) root: PathBuf,
    /// The main checkout, or the Git directory itself in a bare repository.
    pub(super) main_dir: PathBuf,
}

/// Whether a topic has the generated `<repo>/wt-<name>-<6hex>` form, unlike a manual `<repo>/wt-notes`.
pub(super) fn is_worktree_topic(repo_topic: &str, topic: &str) -> bool {
    topic
        .strip_prefix(repo_topic)
        .and_then(|rest| rest.strip_prefix("/wt-"))
        .and_then(|rest| rest.rsplit_once('-'))
        .is_some_and(|(_, hash)| {
            hash.len() == 6 && hash.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        })
}

pub(super) fn detect_checkout(cwd: &Path) -> Option<Checkout> {
    let git = detect_git_context(cwd)?;
    let common_dir = fs::canonicalize(&git.common_dir).unwrap_or(git.common_dir);
    let git_dir = fs::canonicalize(&git.git_dir).unwrap_or(git.git_dir);
    let repo_topic = normalize_topic(&format!(
        "{}-{}",
        slug_or(&git.repo_name, "repo"),
        short_hash(&common_dir.to_string_lossy())
    ))
    .ok()?;
    let linked = if git_dir == common_dir {
        None
    } else {
        Some(LinkedWorktree {
            topic: worktree_topic(&repo_topic, &git_dir)?,
            root: git.worktree_root,
            main_dir: if common_dir.ends_with(".git") {
                common_dir.parent()?.to_path_buf()
            } else {
                common_dir
            },
        })
    };
    Some(Checkout { repo_topic, linked })
}

/// Git writes `commondir` once per `worktree add`, so its mtime tells a recreated worktree from the old one.
fn worktree_topic(repo_topic: &str, git_dir: &Path) -> Option<String> {
    let created_nanos = fs::metadata(git_dir.join("commondir"))
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |d| d.as_nanos());
    let name = git_dir.file_name().and_then(|s| s.to_str()).unwrap_or("");
    let slug: String = slug_or(name, "worktree")
        .chars()
        .take(MAX_WORKTREE_SLUG_CHARS)
        .collect();
    let hash = short_hash(&format!("{}\n{created_nanos}", git_dir.to_string_lossy()));
    normalize_topic(&format!("{repo_topic}/wt-{slug}-{hash}")).ok()
}

fn slug_or(raw: &str, fallback: &str) -> String {
    let slug = slug_segment(raw);
    if slug.is_empty() {
        fallback.to_string()
    } else {
        slug
    }
}

fn short_hash(input: &str) -> String {
    let mut hex = hex::encode(Sha256::digest(input.as_bytes()));
    hex.truncate(6);
    hex
}

pub fn infer_auto_topic(cwd: &Path) -> Option<String> {
    let checkout = detect_checkout(cwd)?;
    Some(
        checkout
            .linked
            .map_or(checkout.repo_topic, |linked| linked.topic),
    )
}

pub fn detect_git_root(start: &Path) -> Option<PathBuf> {
    detect_git_context(start).map(|g| g.worktree_root)
}

pub fn detect_checkout_root_string(cwd: &Path) -> String {
    let root = detect_git_root(cwd).unwrap_or_else(|| cwd.to_path_buf());
    canonical_dir_string(&root).unwrap_or_else(|_| root.to_string_lossy().into_owned())
}

pub fn detect_git_branch(cwd: &Path) -> String {
    detect_git_context(cwd).map_or_else(String::new, |g| g.branch)
}

pub fn detect_git_context(start: &Path) -> Option<GitContext> {
    let mut cur = if start.is_file() {
        start.parent()?.to_path_buf()
    } else {
        start.to_path_buf()
    };
    loop {
        let dot_git = cur.join(".git");
        if dot_git.is_dir() {
            let branch = read_head_branch(&dot_git.join("HEAD")).unwrap_or_default();
            let repo_name = cur
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("repo")
                .to_string();
            return Some(GitContext {
                worktree_root: cur,
                git_dir: dot_git.clone(),
                common_dir: dot_git,
                repo_name,
                branch,
            });
        }
        if dot_git.is_file() {
            let content = read_bounded_string(&dot_git, 4096)?;
            if let Some(gitdir_raw) = content.trim().strip_prefix("gitdir:") {
                let gitdir_path = PathBuf::from(gitdir_raw.trim());
                let resolved_git_dir = if gitdir_path.is_absolute() {
                    gitdir_path
                } else {
                    cur.join(gitdir_path)
                };
                let raw_common = resolve_common_dir(&resolved_git_dir);
                let common_dir = fs::canonicalize(&raw_common).unwrap_or(raw_common);
                let repo_name = common_dir
                    .parent()
                    .and_then(|p| p.file_name())
                    .or_else(|| cur.file_name())
                    .and_then(|s| s.to_str())
                    .unwrap_or("repo")
                    .to_string();
                let branch = read_head_branch(&resolved_git_dir.join("HEAD")).unwrap_or_default();
                return Some(GitContext {
                    worktree_root: cur,
                    git_dir: resolved_git_dir,
                    common_dir,
                    repo_name,
                    branch,
                });
            }
        }
        if !cur.pop() {
            return None;
        }
    }
}

fn resolve_common_dir(git_dir: &Path) -> PathBuf {
    let common_file = git_dir.join("commondir");
    if let Some(raw) = read_bounded_string(&common_file, 4096) {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            let rel = PathBuf::from(trimmed);
            return if rel.is_absolute() {
                rel
            } else {
                git_dir.join(rel)
            };
        }
    }
    git_dir.to_path_buf()
}

fn read_head_branch(head_path: &Path) -> Option<String> {
    let raw = read_bounded_string(head_path, 512)?;
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix("ref: refs/heads/") {
        return Some(rest.to_string());
    }
    if let Some(rest) = trimmed.strip_prefix("ref:") {
        let leaf = rest.trim().rsplit('/').next().unwrap_or("detached");
        return Some(leaf.to_string());
    }
    if trimmed.len() >= 7 && trimmed.chars().all(|c| c.is_ascii_hexdigit()) {
        return Some(format!("detached:{}", &trimmed[..7]));
    }
    None
}

fn read_bounded_string(path: &Path, max_bytes: u64) -> Option<String> {
    let file = fs::File::open(path).ok()?;
    let mut out = String::new();
    file.take(max_bytes).read_to_string(&mut out).ok()?;
    Some(out)
}

pub(super) fn canonical_dir_string(dir: &Path) -> Result<String, TopicError> {
    let resolved = if dir.exists() {
        fs::canonicalize(dir)?
    } else {
        dir.to_path_buf()
    };
    Ok(resolved.to_string_lossy().into_owned())
}
