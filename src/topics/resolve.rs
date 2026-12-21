use std::collections::HashSet;
use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};

use super::{SubscriptionMode, TopicError, TopicSubscription};

const MAX_TOPICS_FILE_BYTES: u64 = 64 * 1024;
const MAX_GIT_META_BYTES: u64 = 16 * 1024;

pub fn normalize_topic(raw: &str) -> Result<String, TopicError> {
    let trimmed = raw.trim().trim_matches('/');
    if trimmed.is_empty() || trimmed.len() > 96 {
        return Err(TopicError::InvalidTopic(format!(
            "topic must be 1..=96 chars: '{raw}'"
        )));
    }
    if trimmed.contains("..") {
        return Err(TopicError::InvalidTopic(
            "topic must not contain '..'".into(),
        ));
    }
    let mut out = String::with_capacity(trimmed.len());
    let mut prev_slash = false;
    for ch in trimmed.chars() {
        let lower = ch.to_ascii_lowercase();
        if lower.is_ascii_alphanumeric() || matches!(lower, '-' | '_' | '.') {
            out.push(lower);
            prev_slash = false;
        } else if lower == '/' {
            if !prev_slash {
                out.push('/');
                prev_slash = true;
            }
        } else if lower.is_whitespace() {
            out.push('-');
            prev_slash = false;
        } else {
            return Err(TopicError::InvalidTopic(format!(
                "unsupported character '{ch}' in topic '{raw}'"
            )));
        }
    }
    let cleaned = out.trim_matches('/').to_string();
    if cleaned.is_empty() {
        return Err(TopicError::InvalidTopic(format!("empty topic: '{raw}'")));
    }
    Ok(cleaned)
}

pub(super) fn normalize_slot_kind(raw: &str) -> Result<&'static str, TopicError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "goal" => Ok("goal"),
        "blocked" | "blocker" => Ok("blocked"),
        "rule" | "business_rule" => Ok("rule"),
        "decision" => Ok("decision"),
        "dead_end" | "dead-end" | "deadend" => Ok("dead_end"),
        "question" | "open_question" => Ok("question"),
        "note" | "fact" => Ok("note"),
        other => Err(TopicError::InvalidSlot(format!(
            "unknown kind '{other}' (expected goal|blocked|rule|decision|dead_end|question|note)"
        ))),
    }
}

pub(super) fn normalize_slot_status(raw: &str) -> Result<&'static str, TopicError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "" | "active" | "open" => Ok("active"),
        "resolved" | "done" | "closed" => Ok("resolved"),
        "superseded" | "obsolete" => Ok("superseded"),
        other => Err(TopicError::InvalidSlot(format!(
            "unknown status '{other}' (expected active|resolved|superseded)"
        ))),
    }
}

pub(super) fn normalize_slot_key(kind: &str, raw_key: Option<&str>) -> Result<String, TopicError> {
    let key = raw_key.map_or("", str::trim);
    if key.is_empty() {
        if kind == "goal" {
            return Ok("goal".to_string());
        }
        return Err(TopicError::InvalidSlot(format!(
            "slot key is required for kind '{kind}'"
        )));
    }
    let slug = slug_segment(key);
    if slug.is_empty() {
        return Err(TopicError::InvalidSlot(format!("invalid slot key '{key}'")));
    }
    let prefix = format!("{kind}:");
    if slug == kind || slug.starts_with(&prefix) {
        Ok(slug)
    } else {
        Ok(format!("{prefix}{slug}"))
    }
}

fn slug_segment(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut last_dash = false;
    for ch in raw.chars() {
        let c = ch.to_ascii_lowercase();
        if c.is_ascii_alphanumeric() || matches!(c, '_' | ':') {
            out.push(c);
            last_dash = false;
        } else if !last_dash && !out.is_empty() {
            out.push('-');
            last_dash = true;
        }
    }
    out.trim_matches('-').to_string()
}

pub fn parse_topic_spec_list(raw: &str) -> Vec<TopicSubscription> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for part in raw.split([',', '\n']) {
        let trimmed = part.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let (topic_raw, mode) = match trimmed.rsplit_once(':') {
            Some((lhs, rhs))
                if rhs.eq_ignore_ascii_case("ro") || rhs.eq_ignore_ascii_case("rw") =>
            {
                (lhs, SubscriptionMode::parse(rhs))
            }
            _ => (trimmed, SubscriptionMode::Rw),
        };
        if let Ok(topic) = normalize_topic(topic_raw)
            && seen.insert(topic.clone())
        {
            out.push(TopicSubscription { topic, mode });
        }
    }
    out
}

pub(super) fn read_nearest_topics_file(cwd: &Path) -> Option<Vec<TopicSubscription>> {
    let mut current = Some(cwd);
    while let Some(dir) = current {
        let candidate = dir.join(".kvar-topics");
        if candidate.is_file()
            && let Some(content) = read_bounded_string(&candidate, MAX_TOPICS_FILE_BYTES)
        {
            let parsed = parse_topic_spec_list(&content);
            if !parsed.is_empty() {
                return Some(parsed);
            }
        }
        current = dir.parent();
    }
    None
}

/// Infer `<git-repo>/<branch>` directly from `.git/HEAD` without spawning a `git` subprocess.
pub fn infer_auto_topic(cwd: &Path) -> Option<String> {
    let (repo_root, branch) = detect_git_repo_and_branch(cwd)?;
    let repo_name = repo_root
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("repo");
    let combined = format!("{repo_name}/{branch}");
    normalize_topic(&combined).ok()
}

pub fn detect_git_root(start: &Path) -> Option<PathBuf> {
    detect_git_repo_and_branch(start).map(|(root, _)| root)
}

fn detect_git_repo_and_branch(start: &Path) -> Option<(PathBuf, String)> {
    let mut current = Some(start);
    while let Some(dir) = current {
        let dot_git = dir.join(".git");
        if dot_git.is_dir() {
            let branch = read_head_branch(&dot_git.join("HEAD")).unwrap_or_else(|| "head".into());
            return Some((dir.to_path_buf(), branch));
        }
        if dot_git.is_file()
            && let Some(content) = read_bounded_string(&dot_git, MAX_GIT_META_BYTES)
            && let Some(gitdir_raw) = content.trim().strip_prefix("gitdir:")
        {
            let gitdir_path = Path::new(gitdir_raw.trim());
            let resolved = if gitdir_path.is_absolute() {
                gitdir_path.to_path_buf()
            } else {
                dir.join(gitdir_path)
            };
            let branch = read_head_branch(&resolved.join("HEAD")).unwrap_or_else(|| "head".into());
            return Some((dir.to_path_buf(), branch));
        }
        current = dir.parent();
    }
    None
}

fn read_head_branch(head_path: &Path) -> Option<String> {
    let raw = read_bounded_string(head_path, MAX_GIT_META_BYTES)?;
    let trimmed = raw.trim();
    if let Some(branch) = trimmed.strip_prefix("ref: refs/heads/") {
        return Some(branch.replace('/', "-"));
    }
    if let Some(rest) = trimmed.strip_prefix("ref: ") {
        let tail = rest.rsplit('/').next().unwrap_or(rest);
        return Some(tail.to_string());
    }
    if trimmed.len() >= 7 {
        return Some(trimmed.chars().take(8).collect());
    }
    None
}

fn read_bounded_string(path: &Path, max_bytes: u64) -> Option<String> {
    let file = File::open(path).ok()?;
    let mut buf = String::new();
    file.take(max_bytes).read_to_string(&mut buf).ok()?;
    Some(buf)
}

pub(super) fn canonical_dir_string(dir: &Path) -> Result<String, TopicError> {
    let canonical = fs::canonicalize(dir)?;
    Ok(canonical.to_string_lossy().into_owned())
}
