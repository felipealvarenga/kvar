use std::collections::HashSet;
use std::fs;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, OptionalExtension, params};
use sha2::{Digest, Sha256};

use crate::db::truncate_utf8;
use crate::secrets;

use super::render::slot_kind_priority;
use super::resolve::detect_git_root;
use super::{
    ACTIVE_SIBLING_WINDOW_SECS, DEDUPE_WINDOW_SECS, DEFAULT_HOT_FILES, DEFAULT_RECENT_TURNS,
    FileTouch, HotFile, MAX_HASH_FILE_BYTES, MAX_TURN_SUMMARY_BYTES, SessionPresence, StateSlot,
    SubscriptionMode, TopicBinding, TopicEntry, TopicError, TopicSearchHit,
};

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
    pub(super) author_session: &'a str,
    pub(super) harness: &'a str,
    pub(super) cwd: &'a str,
    pub(super) authority: &'a str,
    pub(super) reason: &'a str,
    pub(super) seq: i64,
    pub(super) prev_value: &'a str,
    pub(super) prev_seq: i64,
    pub(super) now: i64,
}

pub(super) fn record_state_slot_tx(
    conn: &Connection,
    w: &StateWrite<'_>,
) -> Result<(), rusqlite::Error> {
    conn.execute(
        "INSERT INTO topic_state
            (topic, slot_key, kind, value, status, author, updated_seq, updated_at, prev_value, prev_seq, authority, reason, challenge, challenge_author, challenge_reason, challenge_seq)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, '', '', '', 0)
         ON CONFLICT(topic, slot_key) DO UPDATE SET
            kind = excluded.kind,
            value = excluded.value,
            status = excluded.status,
            author = excluded.author,
            updated_seq = excluded.updated_seq,
            updated_at = excluded.updated_at,
            prev_value = excluded.prev_value,
            prev_seq = excluded.prev_seq,
            authority = excluded.authority,
            reason = excluded.reason,
            challenge = '',
            challenge_author = '',
            challenge_reason = '',
            challenge_seq = 0",
        params![
            w.topic,
            w.slot_key,
            w.kind,
            w.value,
            w.status,
            w.author_session,
            w.seq,
            w.now,
            w.prev_value,
            w.prev_seq,
            w.authority,
            w.reason
        ],
    )?;
    let summary = truncate_utf8(
        &format!("[{}:{}] {} = {}", w.kind, w.status, w.slot_key, w.value),
        MAX_TURN_SUMMARY_BYTES,
    );
    conn.execute(
        "DELETE FROM topic_entries_fts
         WHERE topic = ?1 AND seq IN (
             SELECT seq FROM topic_entries
             WHERE topic = ?1 AND kind = 'state' AND prompt_summary = ?2
         )",
        params![w.topic, w.slot_key],
    )?;
    insert_entry_row(
        conn,
        &EntryRow {
            topic: w.topic,
            seq: w.seq,
            author_session: w.author_session,
            harness: w.harness,
            kind: "state",
            prompt_summary: w.slot_key,
            summary: &summary,
            files: &[],
            full_body: w.value,
            now: w.now,
        },
    )?;
    let presence_note = format!("updated {}", w.slot_key);
    touch_session_tx(
        conn,
        &SessionTouch {
            session_id: w.author_session,
            topic: w.topic,
            harness: w.harness,
            cwd: w.cwd,
            seen_seq: Some(w.seq),
            activity: Some(&presence_note),
            now: w.now,
        },
    )?;
    conn.execute(
        "UPDATE topics SET updated_at = ?1 WHERE name = ?2",
        params![w.now, w.topic],
    )?;
    Ok(())
}

pub(super) struct SlotChallengeWrite<'a> {
    pub(super) topic: &'a str,
    pub(super) slot_key: &'a str,
    pub(super) proposed_value: &'a str,
    pub(super) reason: &'a str,
    pub(super) author_session: &'a str,
    pub(super) harness: &'a str,
    pub(super) cwd: &'a str,
    pub(super) seq: i64,
    pub(super) now: i64,
}

pub(super) fn apply_slot_challenge_tx(
    conn: &Connection,
    cur: &StateSlot,
    w: &SlotChallengeWrite<'_>,
) -> Result<StateSlot, rusqlite::Error> {
    record_slot_challenge_tx(conn, w)?;
    let mut challenged = cur.clone();
    challenged.challenge = w.proposed_value.to_string();
    challenged.challenge_author = w.author_session.to_string();
    challenged.challenge_reason = w.reason.to_string();
    challenged.challenge_seq = w.seq;
    challenged.challenged = true;
    Ok(challenged)
}

fn record_slot_challenge_tx(
    conn: &Connection,
    w: &SlotChallengeWrite<'_>,
) -> Result<(), rusqlite::Error> {
    conn.execute(
        "UPDATE topic_state
         SET challenge = ?1,
             challenge_author = ?2,
             challenge_reason = ?3,
             challenge_seq = ?4,
             updated_at = ?5
         WHERE topic = ?6 AND slot_key = ?7",
        params![
            w.proposed_value,
            w.author_session,
            w.reason,
            w.seq,
            w.now,
            w.topic,
            w.slot_key
        ],
    )?;
    let summary = truncate_utf8(
        &format!("[challenge] {} -> {}", w.slot_key, w.proposed_value),
        MAX_TURN_SUMMARY_BYTES,
    );
    insert_entry_row(
        conn,
        &EntryRow {
            topic: w.topic,
            seq: w.seq,
            author_session: w.author_session,
            harness: w.harness,
            kind: "state",
            prompt_summary: w.slot_key,
            summary: &summary,
            files: &[],
            full_body: w.proposed_value,
            now: w.now,
        },
    )?;
    let presence_note = format!("challenged {}", w.slot_key);
    touch_session_tx(
        conn,
        &SessionTouch {
            session_id: w.author_session,
            topic: w.topic,
            harness: w.harness,
            cwd: w.cwd,
            seen_seq: Some(w.seq),
            activity: Some(&presence_note),
            now: w.now,
        },
    )?;
    conn.execute(
        "UPDATE topics SET updated_at = ?1 WHERE name = ?2",
        params![w.now, w.topic],
    )?;
    Ok(())
}

pub(super) fn stamp_entry_author_tx(
    conn: &Connection,
    topic: &str,
    seq: i64,
    session_id: &str,
    harness: &str,
    cwd: &str,
    now: i64,
) -> Result<bool, rusqlite::Error> {
    let rows = conn.execute(
        "UPDATE topic_entries
         SET author_session = ?1, harness = ?2
         WHERE topic = ?3 AND seq = ?4
           AND author_session = 'stdio' AND harness = 'mcp'",
        params![session_id, harness, topic, seq],
    )?;
    if rows == 0 {
        return Ok(false);
    }
    conn.execute(
        "UPDATE topic_state
         SET author = ?1
         WHERE topic = ?2 AND updated_seq = ?3 AND author = 'stdio'",
        params![session_id, topic, seq],
    )?;
    conn.execute(
        "UPDATE topic_state
         SET challenge_author = ?1
         WHERE topic = ?2 AND challenge_seq = ?3 AND challenge_author = 'stdio'",
        params![session_id, topic, seq],
    )?;
    touch_session_tx(
        conn,
        &SessionTouch {
            session_id,
            topic,
            harness,
            cwd,
            seen_seq: Some(seq),
            activity: None,
            now,
        },
    )?;
    Ok(true)
}

const TOPICS_SCHEMA_SQL: &str = "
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
    prev_value TEXT NOT NULL DEFAULT '',
    prev_seq INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (topic, slot_key)
);
CREATE INDEX IF NOT EXISTS idx_topic_state_active
    ON topic_state(topic, status, updated_seq DESC);

CREATE TABLE IF NOT EXISTS topic_entries (
    topic TEXT NOT NULL,
    seq INTEGER NOT NULL,
    author_session TEXT NOT NULL,
    harness TEXT NOT NULL,
    kind TEXT NOT NULL,
    prompt_summary TEXT NOT NULL DEFAULT '',
    summary TEXT NOT NULL,
    files_json TEXT NOT NULL DEFAULT '[]',
    full_body TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL,
    PRIMARY KEY (topic, seq)
);
CREATE INDEX IF NOT EXISTS idx_topic_entries_created
    ON topic_entries(topic, created_at DESC);

CREATE VIRTUAL TABLE IF NOT EXISTS topic_entries_fts USING fts5(
    topic UNINDEXED,
    seq UNINDEXED,
    prompt_summary,
    summary,
    files_text,
    full_body,
    tokenize='unicode61 remove_diacritics 2'
);

CREATE TABLE IF NOT EXISTS topic_files (
    topic TEXT NOT NULL,
    path TEXT NOT NULL,
    read_count INTEGER NOT NULL DEFAULT 0,
    edit_count INTEGER NOT NULL DEFAULT 0,
    last_op TEXT NOT NULL,
    last_author TEXT NOT NULL,
    last_seq INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (topic, path)
);
CREATE INDEX IF NOT EXISTS idx_topic_files_hot
    ON topic_files(topic, edit_count DESC, read_count DESC, updated_at DESC);

CREATE TABLE IF NOT EXISTS topic_sessions (
    session_id TEXT NOT NULL,
    topic TEXT NOT NULL,
    harness TEXT NOT NULL,
    cwd TEXT NOT NULL DEFAULT '',
    last_seen_seq INTEGER NOT NULL DEFAULT 0,
    bootstrapped INTEGER NOT NULL DEFAULT 0,
    last_activity TEXT NOT NULL DEFAULT '',
    last_active_at INTEGER NOT NULL,
    last_conflict_ts INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (session_id, topic)
);
CREATE INDEX IF NOT EXISTS idx_topic_sessions_active
    ON topic_sessions(topic, last_active_at DESC);

CREATE TABLE IF NOT EXISTS topic_session_files (
    topic TEXT NOT NULL,
    session_id TEXT NOT NULL,
    path TEXT NOT NULL,
    op TEXT NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (topic, session_id, path)
);
CREATE INDEX IF NOT EXISTS idx_topic_session_files_lookup
    ON topic_session_files(topic, path, updated_at DESC);

CREATE TABLE IF NOT EXISTS topic_bindings (
    dir_path TEXT NOT NULL,
    topic TEXT NOT NULL,
    mode TEXT NOT NULL DEFAULT 'rw',
    PRIMARY KEY (dir_path, topic)
);

CREATE TABLE IF NOT EXISTS topics_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);";

const TOPICS_SCHEMA_VERSION: &str = "2";

pub(super) fn init_topics_schema(conn: &Connection) -> Result<(), rusqlite::Error> {
    let current_ver: Option<String> = conn
        .query_row(
            "SELECT value FROM topics_meta WHERE key = 'schema_version'",
            [],
            |r| r.get(0),
        )
        .ok();
    if current_ver.as_deref() == Some(TOPICS_SCHEMA_VERSION) {
        return Ok(());
    }
    conn.execute_batch(TOPICS_SCHEMA_SQL)?;
    for (table, col, def) in [
        ("topic_state", "prev_value", "TEXT NOT NULL DEFAULT ''"),
        ("topic_state", "prev_seq", "INTEGER NOT NULL DEFAULT 0"),
        ("topic_state", "authority", "TEXT NOT NULL DEFAULT 'agent'"),
        ("topic_state", "reason", "TEXT NOT NULL DEFAULT ''"),
        ("topic_state", "challenge", "TEXT NOT NULL DEFAULT ''"),
        (
            "topic_state",
            "challenge_author",
            "TEXT NOT NULL DEFAULT ''",
        ),
        (
            "topic_state",
            "challenge_reason",
            "TEXT NOT NULL DEFAULT ''",
        ),
        ("topic_state", "challenge_seq", "INTEGER NOT NULL DEFAULT 0"),
        (
            "topic_sessions",
            "last_conflict_ts",
            "INTEGER NOT NULL DEFAULT 0",
        ),
        (
            "topic_sessions",
            "last_pre_edit_seq",
            "INTEGER NOT NULL DEFAULT 0",
        ),
        (
            "topic_session_files",
            "content_sha256",
            "TEXT NOT NULL DEFAULT ''",
        ),
    ] {
        ensure_column(conn, table, col, def)?;
    }
    conn.execute(
        "INSERT INTO topics_meta (key, value) VALUES ('schema_version', ?1)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        params![TOPICS_SCHEMA_VERSION],
    )?;
    Ok(())
}

fn ensure_column(
    conn: &Connection,
    table: &str,
    column: &str,
    definition: &str,
) -> Result<(), rusqlite::Error> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let cols: Vec<String> = stmt
        .query_map([], |row| row.get::<_, String>(1))?
        .flatten()
        .collect();
    if !cols.iter().any(|c| c == column) {
        conn.execute_batch(&format!(
            "ALTER TABLE {table} ADD COLUMN {column} {definition};"
        ))?;
    }
    Ok(())
}

pub(super) fn sanitize_turn_text(
    raw_prompt: &str,
    raw_body: &str,
    reject_secrets: bool,
) -> Result<(String, String), TopicError> {
    if !reject_secrets {
        return Ok((
            secrets::redact_lines(raw_prompt),
            secrets::redact_lines(raw_body),
        ));
    }
    if let Some(m) = secrets::scan(raw_prompt) {
        return Err(TopicError::SecretDetected {
            rule: m.rule,
            line: m.line,
        });
    }
    if let Some(m) = secrets::scan(raw_body) {
        return Err(TopicError::SecretDetected {
            rule: m.rule,
            line: m.line,
        });
    }
    Ok((raw_prompt.to_string(), raw_body.to_string()))
}

pub(super) fn ensure_topic_open(
    conn: &Connection,
    topic: &str,
    now: i64,
) -> Result<(), TopicError> {
    let existing: Option<String> = conn
        .query_row(
            "SELECT status FROM topics WHERE name = ?1",
            params![topic],
            |r| r.get(0),
        )
        .optional()?;
    match existing.as_deref() {
        Some("active") => Ok(()),
        Some(_) => Err(TopicError::TopicClosed(topic.to_string())),
        None => {
            conn.execute(
                "INSERT INTO topics (name, status, created_at, updated_at) VALUES (?1, 'active', ?2, ?2)",
                params![topic, now],
            )?;
            Ok(())
        }
    }
}

pub(super) fn topic_is_open_or_create(
    conn: &Connection,
    topic: &str,
    now: i64,
) -> Result<bool, TopicError> {
    let existing: Option<String> = conn
        .query_row(
            "SELECT status FROM topics WHERE name = ?1",
            params![topic],
            |r| r.get(0),
        )
        .optional()?;
    match existing.as_deref() {
        Some("active") => Ok(true),
        Some(_) => Ok(false),
        None => {
            conn.execute(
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

pub(super) fn next_seq(conn: &Connection, topic: &str) -> Result<i64, rusqlite::Error> {
    Ok(current_max_seq(conn, topic)? + 1)
}

pub(super) struct EntryRow<'a> {
    pub(super) topic: &'a str,
    pub(super) seq: i64,
    pub(super) author_session: &'a str,
    pub(super) harness: &'a str,
    pub(super) kind: &'a str,
    pub(super) prompt_summary: &'a str,
    pub(super) summary: &'a str,
    pub(super) files: &'a [FileTouch],
    pub(super) full_body: &'a str,
    pub(super) now: i64,
}

pub(super) fn insert_entry_row(
    conn: &Connection,
    row: &EntryRow<'_>,
) -> Result<(), rusqlite::Error> {
    let files_json = serde_json::to_string(row.files).unwrap_or_else(|_| "[]".to_string());
    let files_text = row
        .files
        .iter()
        .map(|f| f.path.as_str())
        .collect::<Vec<_>>()
        .join(" ");
    conn.execute(
        "INSERT INTO topic_entries
            (topic, seq, author_session, harness, kind, prompt_summary, summary, files_json, full_body, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            row.topic,
            row.seq,
            row.author_session,
            row.harness,
            row.kind,
            row.prompt_summary,
            row.summary,
            files_json,
            row.full_body,
            row.now
        ],
    )?;
    conn.execute(
        "INSERT INTO topic_entries_fts (topic, seq, prompt_summary, summary, files_text, full_body)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            row.topic,
            row.seq,
            row.prompt_summary,
            row.summary,
            files_text,
            row.full_body
        ],
    )?;
    Ok(())
}

pub(super) struct DuplicateMerge<'a> {
    pub(super) topic: &'a str,
    pub(super) author_session: &'a str,
    pub(super) cwd: &'a str,
    pub(super) kind: &'a str,
    pub(super) prompt_summary: &'a str,
    pub(super) summary: &'a str,
    pub(super) full_body: &'a str,
    pub(super) files: &'a [FileTouch],
    pub(super) now: i64,
}

pub(super) fn merge_recent_duplicate_tx(
    conn: &Connection,
    m: &DuplicateMerge<'_>,
) -> Result<bool, rusqlite::Error> {
    let found: Option<(i64, String, String)> = conn
        .query_row(
            "SELECT seq, prompt_summary, files_json FROM topic_entries
             WHERE topic = ?1 AND author_session = ?2 AND kind = ?3 AND summary = ?4
               AND created_at >= ?5
             ORDER BY seq DESC
             LIMIT 1",
            params![
                m.topic,
                m.author_session,
                m.kind,
                m.summary,
                m.now - DEDUPE_WINDOW_SECS
            ],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let Some((seq, existing_prompt, existing_files_json)) = found else {
        return Ok(false);
    };
    let mut merged_files: Vec<FileTouch> =
        serde_json::from_str(&existing_files_json).unwrap_or_default();
    let mut files_changed = false;
    for touch in m.files {
        if !merged_files
            .iter()
            .any(|f| f.path == touch.path && f.op == touch.op)
        {
            merged_files.push(touch.clone());
            upsert_file_touch_tx(
                conn,
                &FileTouchWrite {
                    topic: m.topic,
                    touch,
                    author: m.author_session,
                    cwd: m.cwd,
                    seq,
                    now: m.now,
                },
            )?;
            files_changed = true;
        }
    }
    let prompt_improved = existing_prompt.trim().is_empty() && !m.prompt_summary.trim().is_empty();
    if prompt_improved || files_changed {
        let new_prompt = if prompt_improved {
            m.prompt_summary
        } else {
            &existing_prompt
        };
        let new_files_json =
            serde_json::to_string(&merged_files).unwrap_or_else(|_| "[]".to_string());
        if prompt_improved {
            conn.execute(
                "UPDATE topic_entries
                 SET prompt_summary = ?1, full_body = ?2, files_json = ?3
                 WHERE topic = ?4 AND seq = ?5",
                params![new_prompt, m.full_body, new_files_json, m.topic, seq],
            )?;
        } else {
            conn.execute(
                "UPDATE topic_entries SET files_json = ?1 WHERE topic = ?2 AND seq = ?3",
                params![new_files_json, m.topic, seq],
            )?;
        }
    }
    Ok(true)
}

pub(super) struct FileTouchWrite<'a> {
    pub(super) topic: &'a str,
    pub(super) touch: &'a FileTouch,
    pub(super) author: &'a str,
    pub(super) cwd: &'a str,
    pub(super) seq: i64,
    pub(super) now: i64,
}

pub(super) fn upsert_file_touch_tx(
    conn: &Connection,
    w: &FileTouchWrite<'_>,
) -> Result<(), rusqlite::Error> {
    let path = w.touch.path.trim();
    if path.is_empty() {
        return Ok(());
    }
    let is_edit =
        w.touch.op.eq_ignore_ascii_case("edit") || w.touch.op.eq_ignore_ascii_case("write");
    let op = if is_edit { "edit" } else { "read" };
    let read_inc = i64::from(!is_edit);
    let edit_inc = i64::from(is_edit);
    let sha = hash_workspace_file(w.cwd, path);
    conn.execute(
        "INSERT INTO topic_files
            (topic, path, read_count, edit_count, last_op, last_author, last_seq, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
         ON CONFLICT(topic, path) DO UPDATE SET
            read_count = topic_files.read_count + excluded.read_count,
            edit_count = topic_files.edit_count + excluded.edit_count,
            last_op = excluded.last_op,
            last_author = excluded.last_author,
            last_seq = excluded.last_seq,
            updated_at = excluded.updated_at",
        params![
            w.topic, path, read_inc, edit_inc, op, w.author, w.seq, w.now
        ],
    )?;
    conn.execute(
        "INSERT INTO topic_session_files (topic, session_id, path, op, updated_at, content_sha256)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT(topic, session_id, path) DO UPDATE SET
            op = CASE WHEN topic_session_files.op = 'edit' OR excluded.op = 'edit' THEN 'edit' ELSE 'read' END,
            updated_at = excluded.updated_at,
            content_sha256 = CASE WHEN excluded.content_sha256 != '' THEN excluded.content_sha256 ELSE topic_session_files.content_sha256 END",
        params![w.topic, w.author, path, op, w.now, sha],
    )?;
    Ok(())
}

pub(super) fn hash_workspace_file(cwd: &str, rel_path: &str) -> String {
    let cwd_trimmed = cwd.trim();
    if cwd_trimmed.is_empty() || rel_path.trim().is_empty() {
        return String::new();
    }
    let cwd_path = Path::new(cwd_trimmed);
    let root = detect_git_root(cwd_path).unwrap_or_else(|| cwd_path.to_path_buf());
    let Ok(canon_root) = fs::canonicalize(&root) else {
        return String::new();
    };
    let Ok(canon_candidate) = fs::canonicalize(root.join(rel_path)) else {
        return String::new();
    };
    if !canon_candidate.starts_with(&canon_root) {
        return String::new();
    }
    let Ok(meta) = fs::metadata(&canon_candidate) else {
        return String::new();
    };
    if !meta.is_file() || meta.len() > MAX_HASH_FILE_BYTES {
        return String::new();
    }
    let Ok(bytes) = fs::read(&canon_candidate) else {
        return String::new();
    };
    let digest = Sha256::digest(&bytes);
    hex::encode(digest)
}

pub(super) struct SessionTouch<'a> {
    pub(super) session_id: &'a str,
    pub(super) topic: &'a str,
    pub(super) harness: &'a str,
    pub(super) cwd: &'a str,
    pub(super) seen_seq: Option<i64>,
    pub(super) activity: Option<&'a str>,
    pub(super) now: i64,
}

pub(super) fn touch_session_tx(
    conn: &Connection,
    touch: &SessionTouch<'_>,
) -> Result<(), rusqlite::Error> {
    if is_transport_caller(touch.session_id, touch.harness) {
        return Ok(());
    }
    let existing: Option<(i64, i64)> = conn
        .query_row(
            "SELECT last_seen_seq, bootstrapped FROM topic_sessions
             WHERE session_id = ?1 AND topic = ?2",
            params![touch.session_id, touch.topic],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let (cur_seq, cur_boot) = existing.unwrap_or((0, 0));
    let (seq_val, boot_val) = match touch.seen_seq {
        Some(published_seq) if cur_boot == 1 => {
            let unseen_between: i64 = conn.query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM topic_entries
                    WHERE topic = ?1 AND seq > ?2 AND seq < ?3 AND author_session != ?4
                )",
                params![touch.topic, cur_seq, published_seq, touch.session_id],
                |r| r.get(0),
            )?;
            if unseen_between == 0 {
                (published_seq, 1)
            } else {
                (cur_seq, 1)
            }
        }
        Some(published_seq) => {
            let prior_sibling: i64 = conn.query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM topic_entries
                    WHERE topic = ?1 AND seq < ?2 AND author_session != ?3
                )",
                params![touch.topic, published_seq, touch.session_id],
                |r| r.get(0),
            )?;
            if prior_sibling == 0 {
                (published_seq, 1)
            } else {
                (cur_seq, 0)
            }
        }
        None => (cur_seq, cur_boot),
    };
    let act_val = touch.activity.unwrap_or("");
    conn.execute(
        "INSERT INTO topic_sessions
            (session_id, topic, harness, cwd, last_seen_seq, bootstrapped, last_activity, last_active_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
         ON CONFLICT(session_id, topic) DO UPDATE SET
            harness = excluded.harness,
            cwd = CASE WHEN excluded.cwd != '' THEN excluded.cwd ELSE topic_sessions.cwd END,
            last_seen_seq = MAX(topic_sessions.last_seen_seq, excluded.last_seen_seq),
            bootstrapped = MAX(topic_sessions.bootstrapped, excluded.bootstrapped),
            last_activity = CASE WHEN excluded.last_activity != '' THEN excluded.last_activity ELSE topic_sessions.last_activity END,
            last_active_at = excluded.last_active_at",
        params![
            touch.session_id,
            touch.topic,
            touch.harness,
            touch.cwd,
            seq_val,
            boot_val,
            act_val,
            touch.now
        ],
    )?;
    Ok(())
}

pub(super) fn is_transport_caller(session_id: &str, harness: &str) -> bool {
    matches!(harness, "mcp" | "cli") && matches!(session_id, "stdio" | "cli" | "")
}

pub(super) fn row_to_state_slot(r: &rusqlite::Row<'_>) -> Result<StateSlot, rusqlite::Error> {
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
        challenge: r.get(11)?,
        challenge_author: r.get(12)?,
        challenge_reason: r.get(13)?,
        challenge_seq: r.get(14)?,
        challenged: false,
    })
}

pub(super) fn load_single_state_slot_tx(
    conn: &Connection,
    topic: &str,
    slot_key: &str,
) -> Result<Option<StateSlot>, rusqlite::Error> {
    conn.query_row(
        "SELECT topic, slot_key, kind, value, status, author, updated_seq, updated_at, prev_seq,
                authority, reason, challenge, challenge_author, challenge_reason, challenge_seq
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
) -> Result<Vec<StateSlot>, rusqlite::Error> {
    let mut stmt = conn.prepare(
        "SELECT topic, slot_key, kind, value, status, author, updated_seq, updated_at, prev_seq,
                authority, reason, challenge, challenge_author, challenge_reason, challenge_seq
         FROM topic_state
         WHERE topic = ?1 AND status = 'active'
         ORDER BY updated_seq DESC",
    )?;
    let mut state = Vec::new();
    for item in stmt.query_map(params![topic], row_to_state_slot)? {
        state.push(item?);
    }
    state.sort_by(|a, b| {
        slot_kind_priority(&a.kind)
            .cmp(&slot_kind_priority(&b.kind))
            .then_with(|| b.updated_seq.cmp(&a.updated_seq))
    });
    Ok(state)
}

pub(super) fn load_hot_files_tx(
    conn: &Connection,
    topic: &str,
) -> Result<Vec<HotFile>, rusqlite::Error> {
    let mut stmt = conn.prepare(
        "SELECT path, read_count, edit_count, last_op, last_author, last_seq, updated_at
         FROM topic_files
         WHERE topic = ?1
         ORDER BY edit_count DESC, read_count DESC, updated_at DESC
         LIMIT ?2",
    )?;
    let mut hot_files = Vec::new();
    for item in stmt.query_map(
        params![topic, i64::try_from(DEFAULT_HOT_FILES).unwrap_or(10)],
        |r| {
            Ok(HotFile {
                path: r.get(0)?,
                read_count: r.get(1)?,
                edit_count: r.get(2)?,
                last_op: r.get(3)?,
                last_author: r.get(4)?,
                last_seq: r.get(5)?,
                updated_at: r.get(6)?,
            })
        },
    )? {
        hot_files.push(item?);
    }
    Ok(hot_files)
}

pub(super) fn load_active_siblings_tx(
    conn: &Connection,
    topic: &str,
    exclude_session: &str,
    now: i64,
) -> Result<Vec<SessionPresence>, rusqlite::Error> {
    let cutoff = now - ACTIVE_SIBLING_WINDOW_SECS;
    let mut stmt = conn.prepare(
        "SELECT session_id, harness, cwd, last_seen_seq, last_activity, last_active_at
         FROM topic_sessions
         WHERE topic = ?1
           AND session_id != ?2
           AND harness NOT IN ('mcp', 'cli')
           AND last_active_at >= ?3
         ORDER BY last_active_at DESC
         LIMIT 6",
    )?;
    let mut active_siblings = Vec::new();
    for item in stmt.query_map(params![topic, exclude_session, cutoff], |r| {
        Ok(SessionPresence {
            session_id: r.get(0)?,
            harness: r.get(1)?,
            cwd: r.get(2)?,
            last_seen_seq: r.get(3)?,
            last_activity: r.get(4)?,
            last_active_at: r.get(5)?,
            active_edits: Vec::new(),
            active_reads: Vec::new(),
        })
    })? {
        let mut sibling = item?;
        let (edits, reads) = load_session_files_tx(conn, topic, &sibling.session_id, cutoff)?;
        sibling.active_edits = edits;
        sibling.active_reads = reads;
        active_siblings.push(sibling);
    }
    Ok(active_siblings)
}

fn load_session_files_tx(
    conn: &Connection,
    topic: &str,
    session_id: &str,
    cutoff: i64,
) -> Result<(Vec<String>, Vec<String>), rusqlite::Error> {
    let mut stmt = conn.prepare(
        "SELECT path, op FROM topic_session_files
         WHERE topic = ?1 AND session_id = ?2 AND updated_at >= ?3
         ORDER BY updated_at DESC
         LIMIT 6",
    )?;
    let mut edits = Vec::new();
    let mut reads = Vec::new();
    for item in stmt.query_map(params![topic, session_id, cutoff], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })? {
        let (path, op) = item?;
        if op == "edit" {
            edits.push(path);
        } else {
            reads.push(path);
        }
    }
    Ok((edits, reads))
}

pub(super) fn load_recent_turns_tx(
    conn: &Connection,
    topic: &str,
    exclude_session: &str,
) -> Result<Vec<TopicEntry>, rusqlite::Error> {
    let mut stmt = conn.prepare(
        "SELECT topic, seq, author_session, harness, kind, prompt_summary, summary, files_json, full_body, created_at
         FROM topic_entries
         WHERE topic = ?1 AND kind != 'state' AND (?2 = '' OR author_session != ?2)
         ORDER BY seq DESC
         LIMIT ?3",
    )?;
    let mut recent = Vec::new();
    for item in stmt.query_map(
        params![
            topic,
            exclude_session,
            i64::try_from(DEFAULT_RECENT_TURNS).unwrap_or(3)
        ],
        row_to_entry_compact,
    )? {
        recent.push(item?);
    }
    recent.reverse();
    Ok(recent)
}

pub(super) fn load_unseen_state_keys_tx(
    conn: &Connection,
    topic: &str,
    last_seen_seq: i64,
    self_session: &str,
) -> Result<Vec<String>, rusqlite::Error> {
    let mut stmt = conn.prepare(
        "SELECT DISTINCT prompt_summary
         FROM topic_entries
         WHERE topic = ?1 AND kind = 'state' AND seq > ?2 AND author_session != ?3
         ORDER BY seq ASC",
    )?;
    let rows = stmt.query_map(params![topic, last_seen_seq, self_session], |r| r.get(0))?;
    let mut out = Vec::new();
    for item in rows {
        out.push(item?);
    }
    Ok(out)
}

pub(super) fn load_unseen_recent_turns_tx(
    conn: &Connection,
    topic: &str,
    last_seen_seq: i64,
    self_session: &str,
    limit: usize,
) -> Result<(usize, Vec<TopicEntry>), rusqlite::Error> {
    let total: i64 = conn.query_row(
        "SELECT COUNT(*)
         FROM topic_entries
         WHERE topic = ?1 AND kind != 'state' AND seq > ?2 AND author_session != ?3",
        params![topic, last_seen_seq, self_session],
        |r| r.get(0),
    )?;
    let mut stmt = conn.prepare(
        "SELECT topic, seq, author_session, harness, kind, prompt_summary, summary, files_json, full_body, created_at
         FROM topic_entries
         WHERE topic = ?1 AND kind != 'state' AND seq > ?2 AND author_session != ?3
         ORDER BY seq DESC
         LIMIT ?4",
    )?;
    let rows = stmt.query_map(
        params![
            topic,
            last_seen_seq,
            self_session,
            i64::try_from(limit).unwrap_or(4)
        ],
        row_to_entry_compact,
    )?;
    let mut out = Vec::new();
    for item in rows {
        out.push(item?);
    }
    out.reverse();
    Ok((usize::try_from(total.max(0)).unwrap_or(0), out))
}

pub(super) fn search_entries_tx(
    conn: &Connection,
    topic: Option<&str>,
    query: &str,
    exclude_seqs: &HashSet<i64>,
    turns_only: bool,
    limit: usize,
) -> Result<Vec<TopicSearchHit>, TopicError> {
    let tokens = extract_query_tokens(query);
    if tokens.is_empty() {
        return Ok(Vec::new());
    }
    let and_q = build_fts_query(&tokens, " AND ");
    let mut hits = run_topic_fts(conn, topic, &and_q, exclude_seqs, turns_only, limit)?;
    if hits.is_empty() && tokens.len() > 1 {
        let or_q = build_fts_query(&tokens, " OR ");
        hits = run_topic_fts(conn, topic, &or_q, exclude_seqs, turns_only, limit)?;
    }
    Ok(hits)
}

fn run_topic_fts(
    conn: &Connection,
    topic: Option<&str>,
    fts_query: &str,
    exclude_seqs: &HashSet<i64>,
    turns_only: bool,
    limit: usize,
) -> Result<Vec<TopicSearchHit>, rusqlite::Error> {
    let fetch_limit = i64::try_from(limit.saturating_add(exclude_seqs.len()).max(1)).unwrap_or(25);
    let sql =
        "SELECT e.topic, e.seq, e.author_session, e.harness, e.kind, e.prompt_summary, e.summary,
                      snippet(topic_entries_fts, 5, '', '', '...', 32) AS snip,
                      e.created_at
               FROM topic_entries_fts
               JOIN topic_entries e
                 ON e.topic = topic_entries_fts.topic AND e.seq = topic_entries_fts.seq
               WHERE topic_entries_fts MATCH ?1
                 AND (?2 IS NULL OR e.topic = ?2)
                 AND (?3 = 0 OR e.kind != 'state')
               ORDER BY bm25(topic_entries_fts, 0.0, 0.0, 4.0, 6.0, 5.0, 1.0) ASC, e.seq DESC
               LIMIT ?4";
    let mut stmt = conn.prepare(sql)?;
    let turns_flag = i64::from(turns_only);
    let rows = stmt.query_map(params![fts_query, topic, turns_flag, fetch_limit], |r| {
        Ok(TopicSearchHit {
            topic: r.get(0)?,
            seq: r.get(1)?,
            author_session: r.get(2)?,
            harness: r.get(3)?,
            kind: r.get(4)?,
            prompt_summary: r.get(5)?,
            summary: r.get(6)?,
            snippet: r.get(7)?,
            created_at: r.get(8)?,
        })
    })?;
    let mut out = Vec::new();
    for item in rows {
        let hit = item?;
        if exclude_seqs.contains(&hit.seq) {
            continue;
        }
        out.push(hit);
        if out.len() >= limit {
            break;
        }
    }
    Ok(out)
}

fn extract_query_tokens(query: &str) -> Vec<String> {
    let all: Vec<String> = query
        .split(|c: char| !c.is_alphanumeric() && c != '_' && c != '-')
        .map(str::to_lowercase)
        .filter(|tok| tok.len() >= 2)
        .collect();
    let filtered: Vec<String> = all
        .iter()
        .filter(|tok| !STOPWORDS.contains(&tok.as_str()))
        .cloned()
        .collect();
    let chosen = if filtered.is_empty() { all } else { filtered };
    let mut deduped = Vec::new();
    for tok in chosen {
        if !deduped.contains(&tok) {
            deduped.push(tok);
            if deduped.len() >= 8 {
                break;
            }
        }
    }
    deduped
}

fn build_fts_query(tokens: &[String], op: &str) -> String {
    tokens
        .iter()
        .map(|tok| format!("\"{}\"*", tok.replace('"', "")))
        .collect::<Vec<_>>()
        .join(op)
}

pub(super) fn row_to_entry_compact(row: &rusqlite::Row<'_>) -> Result<TopicEntry, rusqlite::Error> {
    let files_json: String = row.get(7)?;
    let files = serde_json::from_str(&files_json).unwrap_or_default();
    Ok(TopicEntry {
        topic: row.get(0)?,
        seq: row.get(1)?,
        author_session: row.get(2)?,
        harness: row.get(3)?,
        kind: row.get(4)?,
        prompt_summary: row.get(5)?,
        summary: row.get(6)?,
        files,
        full_body: None,
        created_at: row.get(9)?,
    })
}

pub(super) fn row_to_entry_full(row: &rusqlite::Row<'_>) -> Result<TopicEntry, rusqlite::Error> {
    let mut entry = row_to_entry_compact(row)?;
    let full: String = row.get(8)?;
    entry.full_body = Some(full);
    Ok(entry)
}

pub(super) fn row_to_binding(row: &rusqlite::Row<'_>) -> Result<TopicBinding, rusqlite::Error> {
    let mode_str: String = row.get(2)?;
    Ok(TopicBinding {
        dir_path: row.get(0)?,
        topic: row.get(1)?,
        mode: SubscriptionMode::parse(&mode_str),
    })
}

pub(super) fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}
