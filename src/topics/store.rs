use std::fs;
use std::io::Read;
use std::path::{Component, Path};
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use sha2::{Digest, Sha256};

use crate::db::truncate_utf8;
use crate::secrets;

use super::render::slot_kind_priority;
use super::{
    ACTIVE_SIBLING_WINDOW_SECS, DEFAULT_RECENT_TURNS, MAX_HASH_FILE_BYTES, MAX_TURN_SUMMARY_BYTES,
    SessionPresence, StateSlot, SubscriptionMode, SubscriptionView, TopicBinding, TopicEntry,
    TopicError, TopicSearchHit,
};

const SCHEMA_VERSION: &str = "3";

const STOPWORDS: &[&str] = &[
    "a", "an", "and", "are", "as", "at", "be", "by", "can", "com", "como", "da", "das", "de", "do",
    "does", "dos", "e", "em", "for", "from", "how", "in", "into", "is", "it", "my", "na", "no",
    "o", "of", "on", "or", "os", "our", "para", "por", "pra", "que", "se", "that", "the", "this",
    "to", "um", "uma", "what", "when", "where", "which", "who", "why", "with",
];

pub(super) struct StateWrite<'a> {
    pub(super) topic: &'a str,
    pub(super) slot_key: &'a str,
    pub(super) kind: &'a str,
    pub(super) value: &'a str,
    pub(super) status: &'a str,
    pub(super) author: &'a str,
    pub(super) harness: &'a str,
    pub(super) seq: i64,
    pub(super) now: i64,
    pub(super) prev_seq: i64,
    pub(super) authority: &'a str,
    pub(super) reason: &'a str,
}

pub(super) fn record_state_slot_tx(
    tx: &Connection,
    w: &StateWrite<'_>,
) -> Result<StateSlot, TopicError> {
    if w.prev_seq > 0 {
        let prev_id: Option<i64> = tx
            .query_row(
                "SELECT id FROM topic_entries WHERE topic = ?1 AND seq = ?2",
                params![w.topic, w.prev_seq],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(rowid) = prev_id {
            tx.execute(
                "DELETE FROM topic_entries_fts WHERE rowid = ?1",
                params![rowid],
            )?;
        }
    }

    tx.execute(
        "INSERT INTO topic_state
            (topic, slot_key, kind, value, status, author, updated_seq, updated_at, prev_seq, authority, reason, challenge, challenge_status, challenge_author, challenge_reason, challenge_seq)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, '', '', '', '', 0)
         ON CONFLICT(topic, slot_key) DO UPDATE SET
            kind = excluded.kind,
            value = excluded.value,
            status = excluded.status,
            author = excluded.author,
            updated_seq = excluded.updated_seq,
            updated_at = excluded.updated_at,
            prev_seq = excluded.prev_seq,
            authority = excluded.authority,
            reason = excluded.reason,
            challenge = '',
            challenge_status = '',
            challenge_author = '',
            challenge_reason = '',
            challenge_seq = 0",
        params![
            w.topic,
            w.slot_key,
            w.kind,
            w.value,
            w.status,
            w.author,
            w.seq,
            w.now,
            w.prev_seq,
            w.authority,
            w.reason
        ],
    )?;

    let summary = truncate_utf8(
        &format!("[{}:{}] {} = {}", w.kind, w.status, w.slot_key, w.value),
        MAX_TURN_SUMMARY_BYTES,
    );
    let body = if w.reason.is_empty() {
        w.value.to_string()
    } else {
        format!("{}\nREASON: {}", w.value, w.reason)
    };
    insert_entry_row(
        tx,
        &EntryRow {
            topic: w.topic,
            seq: w.seq,
            author: w.author,
            harness: w.harness,
            kind: "state",
            slot_key: w.slot_key,
            summary: &summary,
            files_json: "[]",
            body: &body,
            event_id: "",
            now: w.now,
        },
        w.status == "active",
    )?;

    Ok(StateSlot {
        topic: w.topic.to_string(),
        slot_key: w.slot_key.to_string(),
        kind: w.kind.to_string(),
        value: w.value.to_string(),
        status: w.status.to_string(),
        author: w.author.to_string(),
        updated_seq: w.seq,
        updated_at: w.now,
        prev_seq: w.prev_seq,
        authority: w.authority.to_string(),
        reason: w.reason.to_string(),
        challenge: String::new(),
        challenge_status: String::new(),
        challenge_author: String::new(),
        challenge_reason: String::new(),
        challenge_seq: 0,
        challenged: false,
    })
}

pub(super) struct SlotChallengeWrite<'a> {
    pub(super) topic: &'a str,
    pub(super) slot_key: &'a str,
    pub(super) kind: &'a str,
    pub(super) current: &'a StateSlot,
    pub(super) proposed_value: &'a str,
    pub(super) proposed_status: &'a str,
    pub(super) author: &'a str,
    pub(super) harness: &'a str,
    pub(super) cwd: &'a str,
    pub(super) branch: &'a str,
    pub(super) reason: &'a str,
    pub(super) now: i64,
}

pub(super) fn apply_slot_challenge_tx(
    tx: &Connection,
    w: &SlotChallengeWrite<'_>,
) -> Result<StateSlot, TopicError> {
    let seq = next_seq(tx, w.topic)?;
    let slot = record_slot_challenge_tx(tx, w, seq)?;
    touch_session_tx(
        tx,
        &SessionTouch {
            session_id: w.author,
            topic: w.topic,
            harness: w.harness,
            cwd: w.cwd,
            branch: w.branch,
            activity: &format!("challenged {}", w.slot_key),
            now: w.now,
        },
    )?;
    Ok(slot)
}

fn record_slot_challenge_tx(
    tx: &Connection,
    w: &SlotChallengeWrite<'_>,
    seq: i64,
) -> Result<StateSlot, TopicError> {
    tx.execute(
        "UPDATE topic_state
         SET challenge = ?1,
             challenge_status = ?2,
             challenge_author = ?3,
             challenge_reason = ?4,
             challenge_seq = ?5
         WHERE topic = ?6 AND slot_key = ?7",
        params![
            w.proposed_value,
            w.proposed_status,
            w.author,
            w.reason,
            seq,
            w.topic,
            w.slot_key
        ],
    )?;
    let summary = truncate_utf8(
        &format!(
            "[challenge:{}:{}] {} => {}",
            w.kind, w.proposed_status, w.slot_key, w.proposed_value
        ),
        MAX_TURN_SUMMARY_BYTES,
    );
    let body = if w.reason.is_empty() {
        format!("CHALLENGE ({}): {}", w.proposed_status, w.proposed_value)
    } else {
        format!(
            "CHALLENGE ({}): {}\nREASON: {}",
            w.proposed_status, w.proposed_value, w.reason
        )
    };
    insert_entry_row(
        tx,
        &EntryRow {
            topic: w.topic,
            seq,
            author: w.author,
            harness: w.harness,
            kind: "challenge",
            slot_key: w.slot_key,
            summary: &summary,
            files_json: "[]",
            body: &body,
            event_id: "",
            now: w.now,
        },
        true,
    )?;

    let mut updated = w.current.clone();
    updated.challenge = w.proposed_value.to_string();
    updated.challenge_status = w.proposed_status.to_string();
    updated.challenge_author = w.author.to_string();
    updated.challenge_reason = w.reason.to_string();
    updated.challenge_seq = seq;
    updated.challenged = true;
    Ok(updated)
}

pub(super) fn stamp_entry_author_tx(
    tx: &Connection,
    topic: &str,
    seq: i64,
    author: &str,
    harness: &str,
) -> Result<bool, TopicError> {
    let row: Option<(String, String, String)> = tx
        .query_row(
            "SELECT author, kind, slot_key FROM topic_entries WHERE topic = ?1 AND seq = ?2",
            params![topic, seq],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let Some((cur_author, kind, slot_key)) = row else {
        return Ok(false);
    };
    if !cur_author.starts_with("mcp:") {
        return Ok(false);
    }
    tx.execute(
        "UPDATE topic_entries SET author = ?1, harness = ?2 WHERE topic = ?3 AND seq = ?4",
        params![author, harness, topic, seq],
    )?;
    if kind == "state" && !slot_key.is_empty() {
        tx.execute(
            "UPDATE topic_state SET author = ?1
             WHERE topic = ?2 AND slot_key = ?3 AND updated_seq = ?4 AND author LIKE 'mcp:%'",
            params![author, topic, slot_key, seq],
        )?;
    } else if kind == "challenge" && !slot_key.is_empty() {
        tx.execute(
            "UPDATE topic_state SET challenge_author = ?1
             WHERE topic = ?2 AND slot_key = ?3 AND challenge_seq = ?4 AND challenge_author LIKE 'mcp:%'",
            params![author, topic, slot_key, seq],
        )?;
    }
    Ok(true)
}

const TOPICS_SCHEMA_SQL: &str = r"
CREATE TABLE IF NOT EXISTS topics_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS topics (
    name TEXT PRIMARY KEY,
    status TEXT NOT NULL DEFAULT 'active',
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS topic_state (
    topic TEXT NOT NULL,
    slot_key TEXT NOT NULL,
    kind TEXT NOT NULL,
    value TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active',
    author TEXT NOT NULL,
    updated_seq INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    prev_seq INTEGER NOT NULL DEFAULT 0,
    authority TEXT NOT NULL DEFAULT 'agent',
    reason TEXT NOT NULL DEFAULT '',
    challenge TEXT NOT NULL DEFAULT '',
    challenge_status TEXT NOT NULL DEFAULT '',
    challenge_author TEXT NOT NULL DEFAULT '',
    challenge_reason TEXT NOT NULL DEFAULT '',
    challenge_seq INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (topic, slot_key)
);

CREATE TABLE IF NOT EXISTS topic_entries (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    topic TEXT NOT NULL,
    seq INTEGER NOT NULL,
    author TEXT NOT NULL,
    harness TEXT NOT NULL,
    kind TEXT NOT NULL,
    slot_key TEXT NOT NULL DEFAULT '',
    summary TEXT NOT NULL,
    files_json TEXT NOT NULL DEFAULT '[]',
    body TEXT NOT NULL DEFAULT '',
    event_id TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL,
    UNIQUE(topic, seq)
);

CREATE INDEX IF NOT EXISTS idx_topic_entries_created
    ON topic_entries(topic, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_topic_entries_event
    ON topic_entries(topic, author, event_id)
    WHERE event_id != '';

CREATE VIRTUAL TABLE IF NOT EXISTS topic_entries_fts USING fts5(
    topic UNINDEXED,
    seq UNINDEXED,
    slot_key,
    summary,
    body,
    files
);

CREATE TABLE IF NOT EXISTS topic_sessions (
    session_id TEXT NOT NULL,
    topic TEXT NOT NULL,
    harness TEXT NOT NULL,
    cwd TEXT NOT NULL,
    branch TEXT NOT NULL DEFAULT '',
    last_seen_seq INTEGER NOT NULL DEFAULT 0,
    bootstrapped INTEGER NOT NULL DEFAULT 0,
    last_activity TEXT NOT NULL DEFAULT '',
    last_active_at INTEGER NOT NULL,
    last_pre_edit_seq INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (session_id, topic)
);

CREATE INDEX IF NOT EXISTS idx_topic_sessions_active
    ON topic_sessions(topic, last_active_at DESC);

CREATE TABLE IF NOT EXISTS topic_session_files (
    session_id TEXT NOT NULL,
    topic TEXT NOT NULL,
    checkout_root TEXT NOT NULL,
    path TEXT NOT NULL,
    last_read_at INTEGER NOT NULL DEFAULT 0,
    last_edit_at INTEGER NOT NULL DEFAULT 0,
    edit_version INTEGER NOT NULL DEFAULT 0,
    content_hash TEXT NOT NULL DEFAULT '',
    content_state TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (session_id, topic, checkout_root, path)
);

CREATE INDEX IF NOT EXISTS idx_topic_session_files_lookup
    ON topic_session_files(topic, checkout_root, path, last_edit_at DESC);

CREATE TABLE IF NOT EXISTS topic_conflict_acks (
    session_id TEXT NOT NULL,
    topic TEXT NOT NULL,
    checkout_root TEXT NOT NULL,
    path TEXT NOT NULL,
    acked_edit_version INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (session_id, topic, checkout_root, path)
);

CREATE TABLE IF NOT EXISTS topic_bindings (
    dir TEXT NOT NULL,
    topic TEXT NOT NULL,
    mode TEXT NOT NULL DEFAULT 'rw',
    created_at INTEGER NOT NULL,
    PRIMARY KEY (dir, topic)
);
";

pub(super) fn init_topics_schema(conn: &mut Connection) -> Result<(), TopicError> {
    if read_schema_version(conn)? == Some(SCHEMA_VERSION.to_string()) {
        return Ok(());
    }
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    match read_schema_version(&tx)? {
        Some(v) if v == SCHEMA_VERSION => {
            tx.commit()?;
            return Ok(());
        }
        Some(other) => {
            return Err(TopicError::UnsupportedSchema(format!(
                "database schema version '{other}' is incompatible with kvar schema v{SCHEMA_VERSION}"
            )));
        }
        None => {}
    }
    tx.execute_batch(TOPICS_SCHEMA_SQL)?;
    tx.execute(
        "INSERT OR REPLACE INTO topics_meta (key, value) VALUES ('schema_version', ?1)",
        params![SCHEMA_VERSION],
    )?;
    tx.commit()?;
    Ok(())
}

fn read_schema_version(conn: &Connection) -> Result<Option<String>, rusqlite::Error> {
    let has_meta: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'topics_meta')",
        [],
        |r| r.get(0),
    )?;
    if !has_meta {
        return Ok(None);
    }
    conn.query_row(
        "SELECT value FROM topics_meta WHERE key = 'schema_version'",
        [],
        |r| r.get(0),
    )
    .optional()
}

pub(super) fn sanitize_turn_text(
    input: &str,
    explicit: bool,
    field: &str,
) -> Result<String, TopicError> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Ok(String::new());
    }
    if explicit {
        if let Some(m) = secrets::scan(trimmed) {
            return Err(TopicError::SecretBlocked {
                field: field.to_string(),
                rule: m.rule,
                line: m.line,
            });
        }
        Ok(trimmed.to_string())
    } else {
        Ok(secrets::redact_lines(trimmed))
    }
}

pub(super) fn ensure_topic_active_or_create(
    tx: &Connection,
    topic: &str,
    now: i64,
) -> Result<bool, TopicError> {
    let existing: Option<String> = tx
        .query_row(
            "SELECT status FROM topics WHERE name = ?1",
            params![topic],
            |r| r.get(0),
        )
        .optional()?;
    match existing.as_deref() {
        Some("active") => {
            tx.execute(
                "UPDATE topics SET updated_at = ?1 WHERE name = ?2",
                params![now, topic],
            )?;
            Ok(true)
        }
        Some(_) => Ok(false),
        None => {
            tx.execute(
                "INSERT INTO topics (name, status, created_at, updated_at) VALUES (?1, 'active', ?2, ?2)",
                params![topic, now],
            )?;
            Ok(true)
        }
    }
}

pub(super) fn current_max_seq(conn: &Connection, topic: &str) -> Result<i64, rusqlite::Error> {
    conn.query_row(
        "SELECT COALESCE(MAX(seq), 0) FROM topic_entries WHERE topic = ?1",
        params![topic],
        |r| r.get(0),
    )
}

pub(super) fn next_seq(tx: &Connection, topic: &str) -> Result<i64, rusqlite::Error> {
    let max = current_max_seq(tx, topic)?;
    Ok(max + 1)
}

pub(super) struct EntryRow<'a> {
    pub(super) topic: &'a str,
    pub(super) seq: i64,
    pub(super) author: &'a str,
    pub(super) harness: &'a str,
    pub(super) kind: &'a str,
    pub(super) slot_key: &'a str,
    pub(super) summary: &'a str,
    pub(super) files_json: &'a str,
    pub(super) body: &'a str,
    pub(super) event_id: &'a str,
    pub(super) now: i64,
}

pub(super) fn insert_entry_row(
    tx: &Connection,
    row: &EntryRow<'_>,
    index_fts: bool,
) -> Result<i64, rusqlite::Error> {
    tx.execute(
        "INSERT INTO topic_entries
            (topic, seq, author, harness, kind, slot_key, summary, files_json, body, event_id, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        params![
            row.topic,
            row.seq,
            row.author,
            row.harness,
            row.kind,
            row.slot_key,
            row.summary,
            row.files_json,
            row.body,
            row.event_id,
            row.now
        ],
    )?;
    let rowid = tx.last_insert_rowid();
    if index_fts {
        let files_text = serde_json::from_str::<Vec<String>>(row.files_json)
            .map(|v| v.join(" "))
            .unwrap_or_default();
        tx.execute(
            "INSERT INTO topic_entries_fts (rowid, topic, seq, slot_key, summary, body, files)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                rowid,
                row.topic,
                row.seq,
                row.slot_key,
                row.summary,
                row.body,
                files_text
            ],
        )?;
    }
    Ok(rowid)
}

pub(super) fn find_entry_by_event_id_tx(
    tx: &Connection,
    topic: &str,
    author: &str,
    event_id: &str,
) -> Result<Option<TopicEntry>, rusqlite::Error> {
    if event_id.is_empty() {
        return Ok(None);
    }
    tx.query_row(
        "SELECT topic, seq, author, harness, kind, slot_key, summary, files_json, created_at
         FROM topic_entries
         WHERE topic = ?1 AND author = ?2 AND event_id = ?3
         LIMIT 1",
        params![topic, author, event_id],
        row_to_entry_compact,
    )
    .optional()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct FileHashResult {
    pub(super) hash: String,
    pub(super) state: &'static str,
}

pub(super) struct PrecomputedFileTouch<'a> {
    pub(super) topic: &'a str,
    pub(super) session_id: &'a str,
    pub(super) checkout_root: &'a str,
    pub(super) path: &'a str,
    pub(super) op: &'a str,
    pub(super) hash: &'a str,
    pub(super) state: &'a str,
    pub(super) now: i64,
}

pub(super) fn upsert_file_touch_tx(
    tx: &Connection,
    touch: &PrecomputedFileTouch<'_>,
) -> Result<(), rusqlite::Error> {
    let is_edit = touch.op == "edit";
    if is_edit {
        let next_ver: i64 = tx.query_row(
            "SELECT COALESCE(MAX(edit_version), 0) + 1 FROM topic_session_files
             WHERE topic = ?1 AND checkout_root = ?2 AND path = ?3",
            params![touch.topic, touch.checkout_root, touch.path],
            |r| r.get(0),
        )?;
        tx.execute(
            "INSERT INTO topic_session_files
                (session_id, topic, checkout_root, path, last_read_at, last_edit_at, edit_version, content_hash, content_state)
             VALUES (?1, ?2, ?3, ?4, 0, ?5, ?6, ?7, ?8)
             ON CONFLICT(session_id, topic, checkout_root, path) DO UPDATE SET
                last_edit_at = excluded.last_edit_at,
                edit_version = excluded.edit_version,
                content_hash = excluded.content_hash,
                content_state = excluded.content_state",
            params![
                touch.session_id,
                touch.topic,
                touch.checkout_root,
                touch.path,
                touch.now,
                next_ver,
                touch.hash,
                touch.state
            ],
        )?;
    } else {
        tx.execute(
            "INSERT INTO topic_session_files
                (session_id, topic, checkout_root, path, last_read_at, last_edit_at, edit_version, content_hash, content_state)
             VALUES (?1, ?2, ?3, ?4, ?5, 0, 0, ?6, ?7)
             ON CONFLICT(session_id, topic, checkout_root, path) DO UPDATE SET
                last_read_at = excluded.last_read_at,
                content_hash = excluded.content_hash,
                content_state = excluded.content_state",
            params![
                touch.session_id,
                touch.topic,
                touch.checkout_root,
                touch.path,
                touch.now,
                touch.hash,
                touch.state
            ],
        )?;
    }
    Ok(())
}

pub(super) fn hash_workspace_file(checkout_root: &str, rel_path: &str) -> FileHashResult {
    if checkout_root.is_empty() || rel_path.is_empty() {
        return FileHashResult {
            hash: String::new(),
            state: "unreadable",
        };
    }
    let root = Path::new(checkout_root);
    let rel = Path::new(rel_path);
    if rel.is_absolute() {
        return FileHashResult {
            hash: String::new(),
            state: "unreadable",
        };
    }
    let mut components = Vec::new();
    for comp in rel.components() {
        match comp {
            Component::Normal(seg) => components.push(seg),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return FileHashResult {
                    hash: String::new(),
                    state: "unreadable",
                };
            }
        }
    }
    if components.is_empty() {
        return FileHashResult {
            hash: String::new(),
            state: "unreadable",
        };
    }

    #[cfg(unix)]
    {
        hash_workspace_file_unix(root, &components)
    }
    #[cfg(not(unix))]
    {
        hash_workspace_file_fallback(root, rel)
    }
}

#[cfg(unix)]
fn hash_workspace_file_unix(root: &Path, components: &[&std::ffi::OsStr]) -> FileHashResult {
    use rustix::fs::{Mode, OFlags, open, openat};
    use rustix::io::Errno;

    let Ok(mut dir_fd) = open(
        root,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    ) else {
        return FileHashResult {
            hash: String::new(),
            state: "unreadable",
        };
    };

    let Some((last, parents)) = components.split_last() else {
        return FileHashResult {
            hash: String::new(),
            state: "unreadable",
        };
    };

    for seg in parents {
        match openat(
            &dir_fd,
            *seg,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        ) {
            Ok(next_fd) => dir_fd = next_fd,
            Err(Errno::NOENT | Errno::NOTDIR) => {
                return FileHashResult {
                    hash: String::new(),
                    state: "missing",
                };
            }
            Err(_) => {
                return FileHashResult {
                    hash: String::new(),
                    state: "unreadable",
                };
            }
        }
    }

    let file_fd = match openat(
        &dir_fd,
        *last,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    ) {
        Ok(fd) => fd,
        Err(Errno::NOENT | Errno::NOTDIR) => {
            return FileHashResult {
                hash: String::new(),
                state: "missing",
            };
        }
        Err(_) => {
            return FileHashResult {
                hash: String::new(),
                state: "unreadable",
            };
        }
    };

    let file = fs::File::from(file_fd);
    hash_opened_file(file)
}

#[cfg(not(unix))]
fn hash_workspace_file_fallback(root: &Path, rel: &Path) -> FileHashResult {
    let Ok(canon_root) = fs::canonicalize(root) else {
        return FileHashResult {
            hash: String::new(),
            state: "unreadable",
        };
    };
    let joined = canon_root.join(rel);
    if !joined.exists() {
        return FileHashResult {
            hash: String::new(),
            state: "missing",
        };
    }
    let Ok(canon_target) = fs::canonicalize(&joined) else {
        return FileHashResult {
            hash: String::new(),
            state: "unreadable",
        };
    };
    if !canon_target.starts_with(&canon_root) {
        return FileHashResult {
            hash: String::new(),
            state: "unreadable",
        };
    }
    let Ok(file) = fs::File::open(&canon_target) else {
        return FileHashResult {
            hash: String::new(),
            state: "unreadable",
        };
    };
    hash_opened_file(file)
}

fn hash_opened_file(file: fs::File) -> FileHashResult {
    let Ok(meta) = file.metadata() else {
        return FileHashResult {
            hash: String::new(),
            state: "unreadable",
        };
    };
    if !meta.is_file() {
        return FileHashResult {
            hash: String::new(),
            state: "unreadable",
        };
    }
    let mut reader = file.take(MAX_HASH_FILE_BYTES + 1);
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 8192];
    let mut total: u64 = 0;
    loop {
        match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                total += n as u64;
                if total > MAX_HASH_FILE_BYTES {
                    return FileHashResult {
                        hash: String::new(),
                        state: "oversized",
                    };
                }
                hasher.update(&buf[..n]);
            }
            Err(_) => {
                return FileHashResult {
                    hash: String::new(),
                    state: "unreadable",
                };
            }
        }
    }
    FileHashResult {
        hash: hex::encode(hasher.finalize()),
        state: "ok",
    }
}

pub(super) struct SessionTouch<'a> {
    pub(super) session_id: &'a str,
    pub(super) topic: &'a str,
    pub(super) harness: &'a str,
    pub(super) cwd: &'a str,
    pub(super) branch: &'a str,
    pub(super) activity: &'a str,
    pub(super) now: i64,
}

pub(super) fn touch_session_tx(
    tx: &Connection,
    touch: &SessionTouch<'_>,
) -> Result<(), rusqlite::Error> {
    if is_transport_caller(touch.session_id, touch.harness) {
        return Ok(());
    }
    tx.execute(
        "INSERT INTO topic_sessions
            (session_id, topic, harness, cwd, branch, last_seen_seq, bootstrapped, last_activity, last_active_at)
         VALUES (?1, ?2, ?3, ?4, ?5, 0, 0, ?6, ?7)
         ON CONFLICT(session_id, topic) DO UPDATE SET
            harness = excluded.harness,
            cwd = CASE WHEN excluded.cwd != '' THEN excluded.cwd ELSE topic_sessions.cwd END,
            branch = CASE WHEN excluded.branch != '' THEN excluded.branch ELSE topic_sessions.branch END,
            last_activity = CASE WHEN excluded.last_activity != '' THEN excluded.last_activity ELSE topic_sessions.last_activity END,
            last_active_at = excluded.last_active_at",
        params![
            touch.session_id,
            touch.topic,
            touch.harness,
            touch.cwd,
            touch.branch,
            touch.activity,
            touch.now
        ],
    )?;
    Ok(())
}

pub(super) fn is_transport_caller(session_id: &str, harness: &str) -> bool {
    session_id.is_empty()
        || session_id == "cli"
        || harness == "cli"
        || session_id.starts_with("mcp:")
        || harness == "mcp"
}

pub(super) fn row_to_state_slot(r: &rusqlite::Row<'_>) -> Result<StateSlot, rusqlite::Error> {
    let challenge: String = r.get(11)?;
    let challenge_status: String = r.get(12)?;
    let challenge_seq: i64 = r.get(15)?;
    Ok(StateSlot {
        topic: r.get(0)?,
        slot_key: r.get(1)?,
        kind: r.get(2)?,
        value: r.get(3)?,
        status: r.get(4)?,
        author: r.get(5)?,
        updated_seq: r.get(6)?,
        updated_at: r.get(7)?,
        prev_seq: r.get(8)?,
        authority: r.get(9)?,
        reason: r.get(10)?,
        challenged: challenge_seq > 0,
        challenge,
        challenge_status,
        challenge_author: r.get(13)?,
        challenge_reason: r.get(14)?,
        challenge_seq,
    })
}

pub(super) fn load_single_state_slot_tx(
    conn: &Connection,
    topic: &str,
    slot_key: &str,
) -> Result<Option<StateSlot>, rusqlite::Error> {
    conn.query_row(
        "SELECT topic, slot_key, kind, value, status, author, updated_seq, updated_at, prev_seq, authority, reason, challenge, challenge_status, challenge_author, challenge_reason, challenge_seq
         FROM topic_state
         WHERE topic = ?1 AND slot_key = ?2",
        params![topic, slot_key],
        row_to_state_slot,
    )
    .optional()
}

pub(super) fn load_active_state_tx(
    conn: &Connection,
    topic: &str,
    view: SubscriptionView,
) -> Result<Vec<StateSlot>, rusqlite::Error> {
    let mut stmt = conn.prepare(
        "SELECT topic, slot_key, kind, value, status, author, updated_seq, updated_at, prev_seq, authority, reason, challenge, challenge_status, challenge_author, challenge_reason, challenge_seq
         FROM topic_state
         WHERE topic = ?1 AND (status = 'active' OR challenge_seq > 0)
           AND (?2 = 0 OR slot_key LIKE 'rule:%')
         ORDER BY updated_seq DESC",
    )?;
    let mut slots: Vec<StateSlot> = stmt
        .query_map(params![topic, view.rules_only()], row_to_state_slot)?
        .collect::<Result<Vec<_>, _>>()?;
    slots.sort_by(|a, b| {
        slot_kind_priority(&a.kind)
            .cmp(&slot_kind_priority(&b.kind))
            .then_with(|| b.updated_seq.cmp(&a.updated_seq))
    });
    Ok(slots)
}

pub(super) fn load_active_siblings_tx(
    conn: &Connection,
    topic: &str,
    exclude_session: &str,
    now: i64,
) -> Result<Vec<SessionPresence>, rusqlite::Error> {
    let cutoff = now - ACTIVE_SIBLING_WINDOW_SECS;
    let mut stmt = conn.prepare(
        "SELECT session_id, harness, cwd, branch, last_seen_seq, last_activity, last_active_at
         FROM topic_sessions
         WHERE topic = ?1 AND session_id != ?2 AND last_active_at >= ?3
         ORDER BY last_active_at DESC
         LIMIT 12",
    )?;
    let rows = stmt
        .query_map(params![topic, exclude_session, cutoff], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, i64>(6)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;

    let mut out = Vec::with_capacity(rows.len());
    for (session_id, harness, cwd, branch, last_seen_seq, last_activity, last_active_at) in rows {
        let (edited_files, read_files) = load_session_files_tx(conn, topic, &session_id)?;
        out.push(SessionPresence {
            session_id,
            harness,
            cwd,
            branch,
            last_seen_seq,
            last_activity,
            last_active_at,
            edited_files,
            read_files,
        });
    }
    Ok(out)
}

fn load_session_files_tx(
    conn: &Connection,
    topic: &str,
    session_id: &str,
) -> Result<(Vec<String>, Vec<String>), rusqlite::Error> {
    let mut stmt = conn.prepare(
        "SELECT path, last_edit_at, last_read_at FROM topic_session_files
         WHERE topic = ?1 AND session_id = ?2
         ORDER BY MAX(last_edit_at, last_read_at) DESC
         LIMIT 10",
    )?;
    let rows = stmt
        .query_map(params![topic, session_id], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let mut edited = Vec::new();
    let mut read = Vec::new();
    for (path, last_edit_at, last_read_at) in rows {
        if last_edit_at > 0 && last_edit_at >= last_read_at {
            if edited.len() < 4 {
                edited.push(path);
            }
        } else if last_edit_at > 0 {
            if edited.len() < 4 {
                edited.push(path.clone());
            }
            if read.len() < 6 {
                read.push(path);
            }
        } else if read.len() < 6 {
            read.push(path);
        }
    }
    Ok((edited, read))
}

pub(super) fn load_recent_turns_tx(
    conn: &Connection,
    topic: &str,
    limit: usize,
) -> Result<Vec<TopicEntry>, rusqlite::Error> {
    let cap = i64::try_from(limit.clamp(1, DEFAULT_RECENT_TURNS * 4)).unwrap_or(5);
    let mut stmt = conn.prepare(
        "SELECT topic, seq, author, harness, kind, slot_key, summary, files_json, created_at
         FROM topic_entries
         WHERE topic = ?1 AND kind IN ('turn', 'note')
         ORDER BY seq DESC
         LIMIT ?2",
    )?;
    let mut rows = stmt
        .query_map(params![topic, cap], row_to_entry_compact)?
        .collect::<Result<Vec<_>, _>>()?;
    rows.reverse();
    Ok(rows)
}

pub(super) fn load_unseen_entries_tx(
    conn: &Connection,
    topic: &str,
    view: SubscriptionView,
    last_seen_seq: i64,
    exclude_session: &str,
    limit: usize,
) -> Result<Vec<TopicEntry>, rusqlite::Error> {
    let cap = i64::try_from(limit.max(1)).unwrap_or(16);
    let mut stmt = conn.prepare(
        "SELECT topic, seq, author, harness, kind, slot_key, summary, files_json, created_at
         FROM topic_entries
         WHERE topic = ?1 AND seq > ?2 AND author != ?3
           AND (?5 = 0 OR slot_key LIKE 'rule:%')
         ORDER BY seq ASC
         LIMIT ?4",
    )?;
    stmt.query_map(
        params![
            topic,
            last_seen_seq,
            exclude_session,
            cap,
            view.rules_only()
        ],
        row_to_entry_compact,
    )?
    .collect::<Result<Vec<_>, _>>()
}

pub(super) fn load_unseen_state_keys_tx(
    conn: &Connection,
    topic: &str,
    view: SubscriptionView,
    last_seen_seq: i64,
    exclude_session: &str,
) -> Result<Vec<String>, rusqlite::Error> {
    let mut stmt = conn.prepare(
        "SELECT DISTINCT slot_key
         FROM topic_entries
         WHERE topic = ?1 AND seq > ?2 AND kind IN ('state', 'challenge')
           AND slot_key != '' AND author != ?3
           AND (?4 = 0 OR slot_key LIKE 'rule:%')
         ORDER BY seq ASC",
    )?;
    stmt.query_map(
        params![topic, last_seen_seq, exclude_session, view.rules_only()],
        |r| r.get(0),
    )?
    .collect::<Result<Vec<_>, _>>()
}

pub(super) fn search_entries_tx(
    conn: &Connection,
    topic: Option<&str>,
    query: &str,
    limit: usize,
) -> Result<Vec<TopicSearchHit>, rusqlite::Error> {
    let tokens = extract_query_tokens(query);
    if tokens.is_empty() {
        return Ok(Vec::new());
    }
    let strict_q = build_fts_query(&tokens, " AND ");
    let mut hits = run_topic_fts(conn, topic, &strict_q, limit)?;
    if hits.is_empty() && tokens.len() > 1 {
        let relaxed_q = build_fts_query(&tokens, " OR ");
        hits = run_topic_fts(conn, topic, &relaxed_q, limit)?;
    }
    Ok(hits)
}

fn run_topic_fts(
    conn: &Connection,
    topic: Option<&str>,
    fts_query: &str,
    limit: usize,
) -> Result<Vec<TopicSearchHit>, rusqlite::Error> {
    let cap = i64::try_from(limit.clamp(1, 25)).unwrap_or(10);
    let mut stmt = conn.prepare(
        "SELECT f.topic, f.seq, e.author, e.kind, e.summary,
                snippet(topic_entries_fts, 4, '[', ']', '...', 18),
                e.created_at
         FROM topic_entries_fts f
         JOIN topic_entries e ON e.id = f.rowid
         WHERE topic_entries_fts MATCH ?1 AND (?2 IS NULL OR f.topic = ?2)
         ORDER BY bm25(topic_entries_fts, 0.0, 0.0, 4.0, 3.0, 1.0, 2.0) ASC, f.seq DESC
         LIMIT ?3",
    )?;
    let rows = stmt.query_map(params![fts_query, topic, cap], |r| {
        Ok(TopicSearchHit {
            topic: r.get(0)?,
            seq: r.get(1)?,
            author: r.get(2)?,
            kind: r.get(3)?,
            summary: r.get(4)?,
            snippet: r.get(5)?,
            created_at: r.get(6)?,
        })
    })?;
    rows.collect()
}

fn extract_query_tokens(query: &str) -> Vec<String> {
    let mut seen = Vec::new();
    for raw in query.split(|c: char| !(c.is_alphanumeric() || c == '_')) {
        let tok = raw.to_ascii_lowercase();
        if tok.len() < 3 || STOPWORDS.contains(&tok.as_str()) {
            continue;
        }
        if !seen.contains(&tok) {
            seen.push(tok);
            if seen.len() >= 6 {
                break;
            }
        }
    }
    seen
}

fn build_fts_query(tokens: &[String], op: &str) -> String {
    tokens
        .iter()
        .map(|t| format!("\"{}\"*", t.replace('"', "")))
        .collect::<Vec<_>>()
        .join(op)
}

pub(super) fn row_to_entry_compact(row: &rusqlite::Row<'_>) -> Result<TopicEntry, rusqlite::Error> {
    let files_json: String = row.get(7)?;
    let files = serde_json::from_str::<Vec<String>>(&files_json).unwrap_or_default();
    Ok(TopicEntry {
        topic: row.get(0)?,
        seq: row.get(1)?,
        author: row.get(2)?,
        harness: row.get(3)?,
        kind: row.get(4)?,
        slot_key: row.get(5)?,
        summary: row.get(6)?,
        files,
        body: None,
        created_at: row.get(8)?,
    })
}

pub(super) fn row_to_entry_full(row: &rusqlite::Row<'_>) -> Result<TopicEntry, rusqlite::Error> {
    let mut entry = row_to_entry_compact(row)?;
    entry.body = Some(row.get(9)?);
    Ok(entry)
}

pub(super) fn row_to_binding(row: &rusqlite::Row<'_>) -> Result<TopicBinding, rusqlite::Error> {
    let mode_str: String = row.get(2)?;
    Ok(TopicBinding {
        dir: row.get(0)?,
        topic: row.get(1)?,
        mode: SubscriptionMode::parse(&mode_str),
        created_at: row.get(3)?,
    })
}

pub(super) fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(0))
}
