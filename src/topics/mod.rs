mod poll;
mod render;
mod resolve;
mod store;

use std::collections::HashSet;
use std::fs;
use std::path::Path;
use std::sync::Mutex;

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::db::{
    configure_connection, ensure_private_state_dir, set_private_file_perms, truncate_utf8,
};
use crate::secrets;

use self::poll::{
    PollContext, SingleTopicPoll, build_bootstrap_packet_tx, commit_pre_edit_pending_tx,
    poll_single_topic_tx, scan_pre_edit_topic,
};
use self::render::{
    build_full_body, build_turn_summary, combine_poll_sections, compact_one_line,
    render_bootstrap_markdown,
};
use self::resolve::{
    canonical_dir_string, normalize_slot_key, normalize_slot_kind, normalize_slot_status,
    read_nearest_topics_file,
};
use self::store::{
    DuplicateMerge, EntryRow, FileTouchWrite, SessionTouch, SlotChallengeWrite, StateWrite,
    apply_slot_challenge_tx, current_max_seq, ensure_topic_open, init_topics_schema,
    insert_entry_row, is_transport_caller, load_single_state_slot_tx, merge_recent_duplicate_tx,
    next_seq, record_state_slot_tx, row_to_binding, row_to_entry_compact, row_to_entry_full,
    row_to_state_slot, sanitize_turn_text, search_entries_tx, stamp_entry_author_tx,
    topic_is_open_or_create, touch_session_tx, unix_now, upsert_file_touch_tx,
};

pub use self::resolve::{
    detect_git_root, infer_auto_topic, normalize_topic, parse_topic_spec_list,
};

pub(super) const MAX_STATE_VALUE_BYTES: usize = 2_048;
pub(super) const MAX_REASON_BYTES: usize = 300;
pub(super) const MAX_FULL_BODY_BYTES: usize = 32_768;
pub(super) const MAX_PROMPT_SUMMARY_BYTES: usize = 180;
pub(super) const MAX_TURN_SUMMARY_BYTES: usize = 560;
pub(super) const MAX_DELTA_TURN_PREVIEW_BYTES: usize = 140;
pub(super) const MAX_RECALLED_PREVIEW_BYTES: usize = 140;
pub(super) const MAX_BOOTSTRAP_BYTES: usize = 5_500;
pub(super) const MAX_DELTA_BYTES: usize = 1_800;
pub(super) const MAX_HASH_FILE_BYTES: u64 = 4 * 1024 * 1024;
pub(super) const ACTIVE_SIBLING_WINDOW_SECS: i64 = 15 * 60;
pub(super) const ACTIVE_EDIT_WINDOW_SECS: i64 = 10 * 60;
pub(super) const DEDUPE_WINDOW_SECS: i64 = 30;
pub(super) const DEFAULT_RECENT_TURNS: usize = 3;
pub(super) const DEFAULT_HOT_FILES: usize = 10;
pub(super) const DEFAULT_RECALL_HITS: usize = 2;

#[derive(Debug, Error)]
pub enum TopicError {
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("invalid topic name: {0}")]
    InvalidTopic(String),
    #[error("invalid state slot: {0}")]
    InvalidSlot(String),
    #[error("topic '{0}' is closed")]
    TopicClosed(String),
    #[error("entry not found: {topic}#{seq}")]
    EntryNotFound { topic: String, seq: i64 },
    #[error("blocked write: possible secret ({rule}) detected on line {line}")]
    SecretDetected { rule: &'static str, line: usize },
    #[error("topic store lock poisoned")]
    LockPoisoned,
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubscriptionMode {
    Rw,
    Ro,
}

impl SubscriptionMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Rw => "rw",
            Self::Ro => "ro",
        }
    }

    pub fn parse(raw: &str) -> Self {
        if raw.eq_ignore_ascii_case("ro") || raw.eq_ignore_ascii_case("read-only") {
            Self::Ro
        } else {
            Self::Rw
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicSubscription {
    pub topic: String,
    pub mode: SubscriptionMode,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileTouch {
    pub path: String,
    pub op: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicOverview {
    pub name: String,
    pub status: String,
    pub latest_seq: i64,
    pub active_state_count: usize,
    pub active_sessions: usize,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum StateAuthority {
    Human,
    #[default]
    Agent,
}

impl StateAuthority {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Human => "human",
            Self::Agent => "agent",
        }
    }

    pub fn parse(raw: &str) -> Self {
        if raw.eq_ignore_ascii_case("human") {
            Self::Human
        } else {
            Self::Agent
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StateSlot {
    pub topic: String,
    pub slot_key: String,
    pub kind: String,
    pub value: String,
    pub status: String,
    pub author: String,
    pub updated_seq: i64,
    pub updated_at: i64,
    #[serde(default)]
    pub prev_seq: i64,
    #[serde(default)]
    pub authority: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub reason: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub challenge: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub challenge_author: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub challenge_reason: String,
    #[serde(default)]
    pub challenge_seq: i64,
    #[serde(default)]
    pub challenged: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicEntry {
    pub topic: String,
    pub seq: i64,
    pub author_session: String,
    pub harness: String,
    pub kind: String,
    pub prompt_summary: String,
    pub summary: String,
    pub files: Vec<FileTouch>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub full_body: Option<String>,
    pub created_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HotFile {
    pub path: String,
    pub read_count: i64,
    pub edit_count: i64,
    pub last_op: String,
    pub last_author: String,
    pub last_seq: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileConflict {
    pub path: String,
    pub other_session: String,
    pub other_updated_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionPresence {
    pub session_id: String,
    pub harness: String,
    pub cwd: String,
    pub last_seen_seq: i64,
    pub last_activity: String,
    pub last_active_at: i64,
    #[serde(default)]
    pub active_edits: Vec<String>,
    #[serde(default)]
    pub active_reads: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicSearchHit {
    pub topic: String,
    pub seq: i64,
    pub author_session: String,
    pub harness: String,
    pub kind: String,
    pub prompt_summary: String,
    pub summary: String,
    pub snippet: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicBinding {
    pub dir_path: String,
    pub topic: String,
    pub mode: SubscriptionMode,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BootstrapPacket {
    pub topic: String,
    pub latest_seq: i64,
    #[serde(default)]
    pub conflicts: Vec<FileConflict>,
    pub state: Vec<StateSlot>,
    pub hot_files: Vec<HotFile>,
    pub active_siblings: Vec<SessionPresence>,
    pub recent_entries: Vec<TopicEntry>,
    pub recalled_entries: Vec<TopicSearchHit>,
}

#[derive(Debug, Clone)]
pub struct PublishTurnRequest<'a> {
    pub topic: &'a str,
    pub session_id: &'a str,
    pub harness: &'a str,
    pub cwd: &'a str,
    pub kind: &'a str,
    pub prompt: &'a str,
    pub assistant_text: &'a str,
    pub files: &'a [FileTouch],
    pub reject_secrets: bool,
}

#[derive(Debug, Clone)]
pub struct UpsertStateRequest<'a> {
    pub topic: &'a str,
    pub kind: &'a str,
    pub key: Option<&'a str>,
    pub value: &'a str,
    pub status: &'a str,
    pub author_session: &'a str,
    pub harness: &'a str,
    pub cwd: &'a str,
    pub authority: StateAuthority,
    pub reason: Option<&'a str>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PollDelivery {
    None,
    Inject { is_bootstrap: bool, text: String },
}

pub struct TopicStore {
    conn: Mutex<Connection>,
}

impl TopicStore {
    pub fn open(db_path: &Path) -> Result<Self, TopicError> {
        ensure_private_state_dir(db_path)?;
        let conn = Connection::open(db_path)?;
        configure_connection(&conn)?;
        init_topics_schema(&conn)?;
        set_private_file_perms(db_path);
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    pub fn upsert_state(&self, req: &UpsertStateRequest<'_>) -> Result<StateSlot, TopicError> {
        let topic = normalize_topic(req.topic)?;
        let kind = normalize_slot_kind(req.kind)?;
        let status = normalize_slot_status(req.status)?;
        let slot_key = normalize_slot_key(kind, req.key)?;
        let value = req.value.trim();
        if value.is_empty() {
            return Err(TopicError::InvalidSlot("value must not be empty".into()));
        }
        if let Some(m) = secrets::scan(value) {
            return Err(TopicError::SecretDetected {
                rule: m.rule,
                line: m.line,
            });
        }
        let reason_raw = req.reason.map_or("", str::trim);
        if !reason_raw.is_empty()
            && let Some(m) = secrets::scan(reason_raw)
        {
            return Err(TopicError::SecretDetected {
                rule: m.rule,
                line: m.line,
            });
        }
        let value_bounded = truncate_utf8(value, MAX_STATE_VALUE_BYTES);
        let reason_bounded = compact_one_line(reason_raw, MAX_REASON_BYTES);
        let now = unix_now();

        let mut guard = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        ensure_topic_open(&tx, &topic, now)?;

        let existing = load_single_state_slot_tx(&tx, &topic, &slot_key)?;
        if let Some(cur) = &existing
            && cur.authority == "human"
            && cur.status == "active"
            && req.authority == StateAuthority::Agent
            && (cur.value != value_bounded || cur.status != status)
        {
            let challenged = apply_slot_challenge_tx(
                &tx,
                cur,
                &SlotChallengeWrite {
                    topic: &topic,
                    slot_key: &slot_key,
                    proposed_value: &value_bounded,
                    reason: &reason_bounded,
                    author_session: req.author_session,
                    harness: req.harness,
                    cwd: req.cwd,
                    seq: next_seq(&tx, &topic)?,
                    now,
                },
            )?;
            tx.commit()?;
            return Ok(challenged);
        }

        let (prev_value, prev_seq) = existing
            .as_ref()
            .map_or_else(Default::default, |cur| (cur.value.clone(), cur.updated_seq));
        let seq = next_seq(&tx, &topic)?;
        record_state_slot_tx(
            &tx,
            &StateWrite {
                topic: &topic,
                slot_key: &slot_key,
                kind,
                value: &value_bounded,
                status,
                author_session: req.author_session,
                harness: req.harness,
                cwd: req.cwd,
                authority: req.authority.as_str(),
                reason: &reason_bounded,
                seq,
                prev_value: &prev_value,
                prev_seq,
                now,
            },
        )?;
        tx.commit()?;

        Ok(StateSlot {
            topic,
            slot_key,
            kind: kind.to_string(),
            value: value_bounded,
            status: status.to_string(),
            author: req.author_session.to_string(),
            updated_seq: seq,
            updated_at: now,
            prev_seq,
            authority: req.authority.as_str().to_string(),
            reason: reason_bounded,
            challenge: String::new(),
            challenge_author: String::new(),
            challenge_reason: String::new(),
            challenge_seq: 0,
            challenged: false,
        })
    }

    pub fn publish_turn(
        &self,
        req: &PublishTurnRequest<'_>,
    ) -> Result<Option<TopicEntry>, TopicError> {
        let topic = normalize_topic(req.topic)?;
        let raw_prompt = req.prompt.trim();
        let raw_body = req.assistant_text.trim();
        if raw_prompt.is_empty() && raw_body.is_empty() && req.files.is_empty() {
            return Ok(None);
        }
        let (clean_prompt, clean_body) =
            sanitize_turn_text(raw_prompt, raw_body, req.reject_secrets)?;
        let prompt_summary = compact_one_line(&clean_prompt, MAX_PROMPT_SUMMARY_BYTES);
        let summary = build_turn_summary(&clean_body, req.files);
        let full_body = build_full_body(&clean_prompt, &clean_body);
        let now = unix_now();

        let mut guard = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        ensure_topic_open(&tx, &topic, now)?;

        if merge_recent_duplicate_tx(
            &tx,
            &DuplicateMerge {
                topic: &topic,
                author_session: req.session_id,
                cwd: req.cwd,
                kind: req.kind,
                prompt_summary: &prompt_summary,
                summary: &summary,
                full_body: &full_body,
                files: req.files,
                now,
            },
        )? {
            tx.commit()?;
            return Ok(None);
        }

        let seq = next_seq(&tx, &topic)?;
        insert_entry_row(
            &tx,
            &EntryRow {
                topic: &topic,
                seq,
                author_session: req.session_id,
                harness: req.harness,
                kind: req.kind,
                prompt_summary: &prompt_summary,
                summary: &summary,
                files: req.files,
                full_body: &full_body,
                now,
            },
        )?;
        for touch in req.files {
            upsert_file_touch_tx(
                &tx,
                &FileTouchWrite {
                    topic: &topic,
                    touch,
                    author: req.session_id,
                    cwd: req.cwd,
                    seq,
                    now,
                },
            )?;
        }
        let activity = format!("turn #{seq}");
        touch_session_tx(
            &tx,
            &SessionTouch {
                session_id: req.session_id,
                topic: &topic,
                harness: req.harness,
                cwd: req.cwd,
                seen_seq: Some(seq),
                activity: Some(&activity),
                now,
            },
        )?;
        tx.execute(
            "UPDATE topics SET updated_at = ?1 WHERE name = ?2",
            params![now, topic],
        )?;
        tx.commit()?;

        Ok(Some(TopicEntry {
            topic,
            seq,
            author_session: req.session_id.to_string(),
            harness: req.harness.to_string(),
            kind: req.kind.to_string(),
            prompt_summary,
            summary,
            files: req.files.to_vec(),
            full_body: Some(full_body),
            created_at: now,
        }))
    }

    pub fn record_file_touches(
        &self,
        topics: &[TopicSubscription],
        session_id: &str,
        harness: &str,
        cwd: &str,
        touches: &[FileTouch],
    ) -> Result<(), TopicError> {
        if touches.is_empty() || topics.is_empty() {
            return Ok(());
        }
        let now = unix_now();
        let mut guard = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        for sub in topics {
            if sub.mode == SubscriptionMode::Ro {
                continue;
            }
            let Ok(topic) = normalize_topic(&sub.topic) else {
                continue;
            };
            if !topic_is_open_or_create(&tx, &topic, now)? {
                continue;
            }
            let latest = current_max_seq(&tx, &topic)?;
            for touch in touches {
                upsert_file_touch_tx(
                    &tx,
                    &FileTouchWrite {
                        topic: &topic,
                        touch,
                        author: session_id,
                        cwd,
                        seq: latest,
                        now,
                    },
                )?;
            }
            touch_session_tx(
                &tx,
                &SessionTouch {
                    session_id,
                    topic: &topic,
                    harness,
                    cwd,
                    seen_seq: None,
                    activity: None,
                    now,
                },
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn register_session(
        &self,
        topics: &[TopicSubscription],
        session_id: &str,
        harness: &str,
        cwd: &str,
    ) -> Result<(), TopicError> {
        let now = unix_now();
        let mut guard = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        for sub in topics {
            let Ok(topic) = normalize_topic(&sub.topic) else {
                continue;
            };
            let exists: Option<i64> = tx
                .query_row(
                    "SELECT 1 FROM topics WHERE name = ?1",
                    params![topic],
                    |r| r.get(0),
                )
                .optional()?;
            if exists.is_some() {
                tx.execute(
                    "INSERT INTO topic_sessions
                        (session_id, topic, harness, cwd, last_seen_seq, bootstrapped, last_activity, last_active_at)
                     VALUES (?1, ?2, ?3, ?4, 0, 0, '', ?5)
                     ON CONFLICT(session_id, topic) DO UPDATE SET
                        harness = excluded.harness,
                        cwd = excluded.cwd,
                        last_active_at = excluded.last_active_at",
                    params![session_id, topic, harness, cwd, now],
                )?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Deliver either a compacted Late-Entrance Bootstrap Packet (first prompt) or unseen sibling deltas.
    pub fn poll_for_prompt(
        &self,
        session_id: &str,
        harness: &str,
        cwd: &str,
        subscriptions: &[TopicSubscription],
        user_prompt: &str,
    ) -> Result<PollDelivery, TopicError> {
        if subscriptions.is_empty() {
            return Ok(PollDelivery::None);
        }
        let now = unix_now();
        let mut bootstrap_sections = Vec::new();
        let mut delta_sections = Vec::new();

        let mut guard = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let per_topic_delta_budget = (MAX_DELTA_BYTES / subscriptions.len().max(1)).max(900);
        let ctx = PollContext {
            session_id,
            harness,
            cwd,
            user_prompt,
            delta_budget: per_topic_delta_budget,
            now,
        };
        for sub in subscriptions {
            match poll_single_topic_tx(&tx, sub, &ctx)? {
                SingleTopicPoll::None => {}
                SingleTopicPoll::Bootstrap(section) => bootstrap_sections.push(section),
                SingleTopicPoll::Delta(section) => delta_sections.push(section),
            }
        }
        tx.commit()?;

        Ok(combine_poll_sections(&bootstrap_sections, &delta_sections))
    }

    /// Check right before an edit tool runs for active file conflicts or unseen high-severity state changes.
    pub fn check_pre_edit(
        &self,
        session_id: &str,
        harness: &str,
        cwd: &str,
        subscriptions: &[TopicSubscription],
        edit_paths: &[String],
    ) -> Result<Option<String>, TopicError> {
        if subscriptions.is_empty() || edit_paths.is_empty() {
            return Ok(None);
        }
        let now = unix_now();
        let mut guard = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let mut pending = Vec::new();
        for sub in subscriptions {
            if let Some(alert) = scan_pre_edit_topic(&guard, sub, session_id, cwd, edit_paths, now)?
            {
                pending.push(alert);
            }
        }
        if pending.is_empty() {
            return Ok(None);
        }

        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut sections = Vec::with_capacity(pending.len());
        for item in &pending {
            commit_pre_edit_pending_tx(&tx, item, session_id, harness, cwd, now)?;
            sections.push(item.rendered.clone());
        }
        tx.commit()?;

        let mut body = sections.join("\n\n");
        body.push_str(
            "\n\nReview the changes above, read modified files if needed, then retry your edit.",
        );
        Ok(Some(body))
    }

    /// Stamp a real session author onto a recent MCP `stdio` entry identified by `(topic, seq)`.
    pub fn stamp_entry_author(
        &self,
        topic_raw: &str,
        seq: i64,
        session_id: &str,
        harness: &str,
        cwd: &str,
    ) -> Result<bool, TopicError> {
        if seq <= 0 || is_transport_caller(session_id, harness) {
            return Ok(false);
        }
        let topic = normalize_topic(topic_raw)?;
        let now = unix_now();
        let mut guard = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let updated = stamp_entry_author_tx(&tx, &topic, seq, session_id, harness, cwd, now)?;
        tx.commit()?;
        Ok(updated)
    }

    /// Stamp a real session author onto the most recent MCP `stdio` state write for `(topic, kind, key)`.
    pub fn stamp_recent_slot_author(
        &self,
        topic_raw: &str,
        kind_raw: &str,
        key: Option<&str>,
        session_id: &str,
        harness: &str,
        cwd: &str,
    ) -> Result<bool, TopicError> {
        if is_transport_caller(session_id, harness) {
            return Ok(false);
        }
        let topic = normalize_topic(topic_raw)?;
        let kind = normalize_slot_kind(kind_raw)?;
        let slot_key = normalize_slot_key(kind, key)?;
        let now = unix_now();
        let mut guard = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let recent_seq: Option<i64> = tx
            .query_row(
                "SELECT seq FROM topic_entries
                 WHERE topic = ?1 AND kind = 'state' AND prompt_summary = ?2
                   AND author_session = 'stdio' AND harness = 'mcp'
                   AND created_at >= ?3
                 ORDER BY seq DESC
                 LIMIT 1",
                params![topic, slot_key, now - 20],
                |r| r.get(0),
            )
            .optional()?;
        let updated = match recent_seq {
            Some(seq) => stamp_entry_author_tx(&tx, &topic, seq, session_id, harness, cwd, now)?,
            None => false,
        };
        tx.commit()?;
        Ok(updated)
    }

    pub fn bootstrap_snapshot(
        &self,
        topic_raw: &str,
        query: Option<&str>,
    ) -> Result<BootstrapPacket, TopicError> {
        let topic = normalize_topic(topic_raw)?;
        let now = unix_now();
        let guard = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        build_bootstrap_packet_tx(&guard, &topic, "", query.unwrap_or(""), now)
    }

    pub fn read_entry(&self, topic_raw: &str, seq: i64) -> Result<TopicEntry, TopicError> {
        let topic = normalize_topic(topic_raw)?;
        let guard = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let row = guard
            .query_row(
                "SELECT topic, seq, author_session, harness, kind, prompt_summary, summary, files_json, full_body, created_at
                 FROM topic_entries WHERE topic = ?1 AND seq = ?2",
                params![topic, seq],
                row_to_entry_full,
            )
            .optional()?;
        row.ok_or(TopicError::EntryNotFound { topic, seq })
    }

    pub fn read_since(
        &self,
        topic_raw: &str,
        since_seq: i64,
        limit: usize,
    ) -> Result<Vec<TopicEntry>, TopicError> {
        let topic = normalize_topic(topic_raw)?;
        let limit = limit.clamp(1, 50);
        let guard = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let mut stmt = guard.prepare(
            "SELECT topic, seq, author_session, harness, kind, prompt_summary, summary, files_json, full_body, created_at
             FROM topic_entries
             WHERE topic = ?1 AND seq > ?2
             ORDER BY seq ASC
             LIMIT ?3",
        )?;
        let rows = stmt.query_map(
            params![topic, since_seq, i64::try_from(limit).unwrap_or(50)],
            row_to_entry_compact,
        )?;
        let mut out = Vec::new();
        for item in rows {
            out.push(item?);
        }
        Ok(out)
    }

    pub fn search_entries(
        &self,
        topic_raw: Option<&str>,
        query: &str,
        limit: usize,
    ) -> Result<Vec<TopicSearchHit>, TopicError> {
        let topic = match topic_raw.map(str::trim).filter(|s| !s.is_empty()) {
            Some(t) => Some(normalize_topic(t)?),
            None => None,
        };
        let guard = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        search_entries_tx(
            &guard,
            topic.as_deref(),
            query,
            &HashSet::new(),
            false,
            limit.clamp(1, 25),
        )
    }

    pub fn list_topics(&self, include_closed: bool) -> Result<Vec<TopicOverview>, TopicError> {
        let now = unix_now();
        let active_cutoff = now - ACTIVE_SIBLING_WINDOW_SECS;
        let guard = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let sql = if include_closed {
            "SELECT t.name, t.status, t.updated_at,
                    COALESCE((SELECT MAX(seq) FROM topic_entries e WHERE e.topic = t.name), 0),
                    (SELECT COUNT(*) FROM topic_state s WHERE s.topic = t.name AND s.status = 'active'),
                    (SELECT COUNT(*) FROM topic_sessions sess
                     WHERE sess.topic = t.name
                       AND sess.harness NOT IN ('mcp', 'cli')
                       AND sess.last_active_at >= ?1)
             FROM topics t
             ORDER BY t.updated_at DESC"
        } else {
            "SELECT t.name, t.status, t.updated_at,
                    COALESCE((SELECT MAX(seq) FROM topic_entries e WHERE e.topic = t.name), 0),
                    (SELECT COUNT(*) FROM topic_state s WHERE s.topic = t.name AND s.status = 'active'),
                    (SELECT COUNT(*) FROM topic_sessions sess
                     WHERE sess.topic = t.name
                       AND sess.harness NOT IN ('mcp', 'cli')
                       AND sess.last_active_at >= ?1)
             FROM topics t
             WHERE t.status = 'active'
             ORDER BY t.updated_at DESC"
        };
        let mut stmt = guard.prepare(sql)?;
        let rows = stmt.query_map(params![active_cutoff], |r| {
            Ok(TopicOverview {
                name: r.get(0)?,
                status: r.get(1)?,
                updated_at: r.get(2)?,
                latest_seq: r.get(3)?,
                active_state_count: usize::try_from(r.get::<_, i64>(4)?.max(0)).unwrap_or(0),
                active_sessions: usize::try_from(r.get::<_, i64>(5)?.max(0)).unwrap_or(0),
            })
        })?;
        let mut out = Vec::new();
        for item in rows {
            out.push(item?);
        }
        Ok(out)
    }

    pub fn close_topic(&self, topic_raw: &str) -> Result<bool, TopicError> {
        let topic = normalize_topic(topic_raw)?;
        let now = unix_now();
        let guard = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let rows = guard.execute(
            "UPDATE topics SET status = 'closed', updated_at = ?1 WHERE name = ?2",
            params![now, topic],
        )?;
        Ok(rows > 0)
    }

    pub fn reopen_topic(&self, topic_raw: &str) -> Result<bool, TopicError> {
        let topic = normalize_topic(topic_raw)?;
        let now = unix_now();
        let guard = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let rows = guard.execute(
            "UPDATE topics SET status = 'active', updated_at = ?1 WHERE name = ?2",
            params![now, topic],
        )?;
        Ok(rows > 0)
    }

    pub fn bind_directory(
        &self,
        dir: &Path,
        topic_raw: &str,
        mode: SubscriptionMode,
    ) -> Result<TopicBinding, TopicError> {
        let topic = normalize_topic(topic_raw)?;
        let canonical = canonical_dir_string(dir)?;
        let now = unix_now();
        let mut guard = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        ensure_topic_open(&tx, &topic, now)?;
        tx.execute(
            "INSERT INTO topic_bindings (dir_path, topic, mode)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(dir_path, topic) DO UPDATE SET mode = excluded.mode",
            params![canonical, topic, mode.as_str()],
        )?;
        tx.commit()?;
        Ok(TopicBinding {
            dir_path: canonical,
            topic,
            mode,
        })
    }

    pub fn unbind_directory(
        &self,
        dir: &Path,
        topic_raw: Option<&str>,
    ) -> Result<usize, TopicError> {
        let canonical = canonical_dir_string(dir)?;
        let guard = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let removed = if let Some(raw) = topic_raw {
            let topic = normalize_topic(raw)?;
            guard.execute(
                "DELETE FROM topic_bindings WHERE dir_path = ?1 AND topic = ?2",
                params![canonical, topic],
            )?
        } else {
            guard.execute(
                "DELETE FROM topic_bindings WHERE dir_path = ?1",
                params![canonical],
            )?
        };
        Ok(removed)
    }

    pub fn list_bindings(&self, dir: Option<&Path>) -> Result<Vec<TopicBinding>, TopicError> {
        let guard = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let mut out = Vec::new();
        if let Some(d) = dir {
            let canonical = canonical_dir_string(d)?;
            let mut stmt = guard.prepare(
                "SELECT dir_path, topic, mode FROM topic_bindings WHERE dir_path = ?1 ORDER BY topic ASC",
            )?;
            let rows = stmt.query_map(params![canonical], row_to_binding)?;
            for item in rows {
                out.push(item?);
            }
        } else {
            let mut stmt = guard.prepare(
                "SELECT dir_path, topic, mode FROM topic_bindings ORDER BY dir_path ASC, topic ASC",
            )?;
            let rows = stmt.query_map([], row_to_binding)?;
            for item in rows {
                out.push(item?);
            }
        }
        Ok(out)
    }

    /// Resolve active topic subscriptions for a working directory in deterministic precedence order.
    pub fn resolve_topics_for_cwd(&self, cwd: &Path) -> Result<Vec<TopicSubscription>, TopicError> {
        if let Ok(env_val) = std::env::var("KVAR_TOPICS") {
            let parsed = parse_topic_spec_list(&env_val);
            if !parsed.is_empty() {
                return Ok(parsed);
            }
        }

        let canonical_cwd = fs::canonicalize(cwd).unwrap_or_else(|_| cwd.to_path_buf());

        if let Some(file_subs) = read_nearest_topics_file(&canonical_cwd) {
            return Ok(file_subs);
        }

        let bound = self.lookup_bound_topics(&canonical_cwd)?;
        if !bound.is_empty() {
            return Ok(bound);
        }

        if let Some(auto_topic) = infer_auto_topic(&canonical_cwd) {
            return Ok(vec![TopicSubscription {
                topic: auto_topic,
                mode: SubscriptionMode::Rw,
            }]);
        }
        Ok(Vec::new())
    }

    fn lookup_bound_topics(&self, cwd: &Path) -> Result<Vec<TopicSubscription>, TopicError> {
        let guard = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let mut current = Some(cwd);
        while let Some(dir) = current {
            let dir_str = dir.to_string_lossy().into_owned();
            let mut stmt = guard.prepare(
                "SELECT topic, mode FROM topic_bindings WHERE dir_path = ?1 ORDER BY topic ASC",
            )?;
            let rows = stmt.query_map(params![dir_str], |r| {
                let topic: String = r.get(0)?;
                let mode_str: String = r.get(1)?;
                Ok(TopicSubscription {
                    topic,
                    mode: SubscriptionMode::parse(&mode_str),
                })
            })?;
            let mut found = Vec::new();
            for item in rows {
                found.push(item?);
            }
            if !found.is_empty() {
                return Ok(found);
            }
            current = dir.parent();
        }
        Ok(Vec::new())
    }

    pub fn render_topic_markdown(&self, topic_raw: &str) -> Result<String, TopicError> {
        let packet = self.bootstrap_snapshot(topic_raw, None)?;
        Ok(render_bootstrap_markdown(
            &packet,
            SubscriptionMode::Rw,
            unix_now(),
        ))
    }

    /// Promote a pending agent challenge on a human-authority slot to the new human truth.
    pub fn accept_challenge(
        &self,
        topic_raw: &str,
        slot_key_raw: &str,
        cwd: &str,
    ) -> Result<StateSlot, TopicError> {
        let topic = normalize_topic(topic_raw)?;
        let slot_key = slot_key_raw.trim().to_ascii_lowercase();
        let now = unix_now();
        let mut guard = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        ensure_topic_open(&tx, &topic, now)?;
        let Some(cur) = load_single_state_slot_tx(&tx, &topic, &slot_key)? else {
            return Err(TopicError::InvalidSlot(format!(
                "slot '{slot_key}' not found on topic '{topic}'"
            )));
        };
        if cur.challenge.trim().is_empty() || cur.challenge_seq <= 0 {
            return Err(TopicError::InvalidSlot(format!(
                "slot '{slot_key}' has no pending challenge"
            )));
        }
        let seq = next_seq(&tx, &topic)?;
        record_state_slot_tx(
            &tx,
            &StateWrite {
                topic: &topic,
                slot_key: &cur.slot_key,
                kind: &cur.kind,
                value: &cur.challenge,
                status: &cur.status,
                author_session: "cli",
                harness: "cli",
                cwd,
                authority: StateAuthority::Human.as_str(),
                reason: &cur.challenge_reason,
                seq,
                prev_value: &cur.value,
                prev_seq: cur.updated_seq,
                now,
            },
        )?;
        tx.commit()?;
        Ok(StateSlot {
            topic,
            slot_key: cur.slot_key,
            kind: cur.kind,
            value: cur.challenge,
            status: cur.status,
            author: "cli".to_string(),
            updated_seq: seq,
            updated_at: now,
            prev_seq: cur.updated_seq,
            authority: StateAuthority::Human.as_str().to_string(),
            reason: cur.challenge_reason,
            challenge: String::new(),
            challenge_author: String::new(),
            challenge_reason: String::new(),
            challenge_seq: 0,
            challenged: false,
        })
    }

    /// Clear a pending agent challenge on a human-authority slot while keeping the human truth.
    pub fn dismiss_challenge(
        &self,
        topic_raw: &str,
        slot_key_raw: &str,
    ) -> Result<StateSlot, TopicError> {
        let topic = normalize_topic(topic_raw)?;
        let slot_key = slot_key_raw.trim().to_ascii_lowercase();
        let now = unix_now();
        let mut guard = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let tx = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let Some(mut cur) = load_single_state_slot_tx(&tx, &topic, &slot_key)? else {
            return Err(TopicError::InvalidSlot(format!(
                "slot '{slot_key}' not found on topic '{topic}'"
            )));
        };
        if cur.challenge.trim().is_empty() || cur.challenge_seq <= 0 {
            return Err(TopicError::InvalidSlot(format!(
                "slot '{slot_key}' has no pending challenge"
            )));
        }
        tx.execute(
            "UPDATE topic_state
             SET challenge = '', challenge_author = '', challenge_reason = '', challenge_seq = 0, updated_at = ?1
             WHERE topic = ?2 AND slot_key = ?3",
            params![now, topic, cur.slot_key],
        )?;
        tx.commit()?;
        cur.challenge.clear();
        cur.challenge_author.clear();
        cur.challenge_reason.clear();
        cur.challenge_seq = 0;
        cur.challenged = false;
        Ok(cur)
    }

    /// List active slots that currently have a pending agent challenge awaiting human review.
    pub fn list_pending_challenges(
        &self,
        topic_raw: Option<&str>,
    ) -> Result<Vec<StateSlot>, TopicError> {
        let topic = match topic_raw {
            Some(t) => Some(normalize_topic(t)?),
            None => None,
        };
        let guard = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let mut stmt = guard.prepare(
            "SELECT topic, slot_key, kind, value, status, author, updated_seq, updated_at, prev_seq,
                    authority, reason, challenge, challenge_author, challenge_reason, challenge_seq
             FROM topic_state
             WHERE status = 'active'
               AND challenge != ''
               AND challenge_seq > 0
               AND (?1 IS NULL OR topic = ?1)
             ORDER BY challenge_seq DESC",
        )?;
        let rows = stmt.query_map(params![topic], row_to_state_slot)?;
        let mut out = Vec::new();
        for item in rows {
            out.push(item?);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::poll::DeltaPacket;
    use super::render::render_delta_budgeted;
    use super::*;
    use tempfile::TempDir;

    fn seed_proration_topic(store: &TopicStore) -> Result<(), Box<dyn std::error::Error>> {
        store.publish_turn(&PublishTurnRequest {
            topic: "feat/proration",
            session_id: "claude:sess1",
            harness: "claude",
            cwd: "/repo",
            kind: "turn",
            prompt: "Analyze Notion billing spec for annual downgrade grace period",
            assistant_text: "Annual plan downgrades keep a 7-day grace window before revoking seats.",
            files: &[FileTouch {
                path: "src/billing/proration.rs".into(),
                op: "read".into(),
            }],
            reject_secrets: false,
        })?;
        store.upsert_state(&UpsertStateRequest {
            topic: "feat/proration",
            kind: "rule",
            key: Some("paid-invoice"),
            value: "Recalculate paid invoices automatically.",
            status: "active",
            author_session: "claude:sess1",
            harness: "claude",
            cwd: "/repo",
            authority: StateAuthority::Agent,
            reason: None,
        })?;
        store.upsert_state(&UpsertStateRequest {
            topic: "feat/proration",
            kind: "rule",
            key: Some("paid-invoice"),
            value: "Never mutate already-paid invoices; emit credit note instead.",
            status: "active",
            author_session: "opencode:sess2",
            harness: "opencode",
            cwd: "/repo",
            authority: StateAuthority::Agent,
            reason: Some("Finance compliance forbids mutating settled invoices."),
        })?;
        for i in 1..=4 {
            store.publish_turn(&PublishTurnRequest {
                topic: "feat/proration",
                session_id: "opencode:sess2",
                harness: "opencode",
                cwd: "/repo",
                kind: "turn",
                prompt: &format!("Check webhook step {i}"),
                assistant_text: &format!("Verified stripe webhook handler step {i}."),
                files: &[FileTouch {
                    path: "src/webhooks/stripe.rs".into(),
                    op: "edit".into(),
                }],
                reject_secrets: false,
            })?;
        }
        Ok(())
    }

    #[test]
    fn late_entrance_receives_compacted_state_hot_files_and_prompt_recalled_history()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempDir::new()?;
        let store = TopicStore::open(&tmp.path().join("kvar.db"))?;
        seed_proration_topic(&store)?;
        let subs = vec![TopicSubscription {
            topic: "feat/proration".into(),
            mode: SubscriptionMode::Rw,
        }];

        let delivery = store.poll_for_prompt(
            "agy:sess4",
            "agy",
            "/repo",
            &subs,
            "Implement annual downgrade grace period handling",
        )?;
        let PollDelivery::Inject { is_bootstrap, text } = delivery else {
            return Err("expected late-entrance bootstrap packet".into());
        };
        assert!(is_bootstrap);
        assert!(text.contains("Never mutate already-paid invoices"));
        assert!(!text.contains("Recalculate paid invoices automatically"));
        assert!(text.contains("src/webhooks/stripe.rs"));
        assert!(text.contains("RECALLED"));
        assert!(text.contains("7-day grace window"));

        let fts_recalc = store.search_entries(Some("feat/proration"), "Recalculate", 5)?;
        assert!(fts_recalc.is_empty());
        let fts_paid = store.search_entries(Some("feat/proration"), "paid", 5)?;
        assert!(!fts_paid.is_empty());
        assert!(fts_paid.iter().all(|h| !h.summary.contains("Recalculate")));

        let idle = store.poll_for_prompt("agy:sess4", "agy", "/repo", &subs, "Run cargo test")?;
        assert_eq!(idle, PollDelivery::None);

        store.upsert_state(&UpsertStateRequest {
            topic: "feat/proration",
            kind: "dead_end",
            key: Some("middleware-retry"),
            value: "Do not retry inside HTTP middleware; Stripe times out at 10s.",
            status: "active",
            author_session: "claude:sess1",
            harness: "claude",
            cwd: "/repo",
            authority: StateAuthority::Agent,
            reason: None,
        })?;
        let delta = store.poll_for_prompt("agy:sess4", "agy", "/repo", &subs, "Add retry logic")?;
        let PollDelivery::Inject {
            is_bootstrap: is_boot_2,
            text: delta_text,
        } = delta
        else {
            return Err("expected live sibling delta".into());
        };
        assert!(!is_boot_2);
        assert!(delta_text.contains("Do not retry inside HTTP middleware"));

        let self_poll =
            store.poll_for_prompt("claude:sess1", "claude", "/repo", &subs, "Continue")?;
        let PollDelivery::Inject {
            is_bootstrap: self_boot,
            text: self_text,
        } = self_poll
        else {
            return Err("expected delta for resuming founding session".into());
        };
        assert!(!self_boot);
        assert!(self_text.contains("INVALIDATED"));
        assert!(self_text.contains("NOW: Never mutate already-paid invoices"));
        assert!(self_text.contains("WAS: Recalculate paid invoices automatically."));
        let self_idle =
            store.poll_for_prompt("claude:sess1", "claude", "/repo", &subs, "Next step")?;
        assert_eq!(self_idle, PollDelivery::None);
        Ok(())
    }

    #[test]
    fn automatic_capture_redacts_secrets_while_explicit_rejects()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempDir::new()?;
        let store = TopicStore::open(&tmp.path().join("kvar.db"))?;

        let err = store.upsert_state(&UpsertStateRequest {
            topic: "sec-test",
            kind: "note",
            key: Some("token"),
            value: "ghp_1234567890abcdefghijklmnop",
            status: "active",
            author_session: "cli",
            harness: "cli",
            cwd: "/",
            authority: StateAuthority::Human,
            reason: None,
        });
        assert!(matches!(err, Err(TopicError::SecretDetected { .. })));

        let saved = store.publish_turn(&PublishTurnRequest {
            topic: "sec-test",
            session_id: "claude:1",
            harness: "claude",
            cwd: "/",
            kind: "turn",
            prompt: "Debug auth",
            assistant_text: "Found key:\nghp_1234567890abcdefghijklmnop\nUse env var instead.",
            files: &[],
            reject_secrets: false,
        })?;
        let entry = saved.ok_or("expected saved turn")?;
        let full = entry.full_body.unwrap_or_default();
        assert!(!full.contains("ghp_1234567890"));
        assert!(full.contains("[redacted secret]"));
        assert!(full.contains("Use env var instead."));
        Ok(())
    }

    #[test]
    fn delta_budget_defers_overflow_turns_without_advancing_cursor() {
        let now = unix_now();
        let make_turn = |seq: i64, text: &str| TopicEntry {
            topic: "budget/test".into(),
            seq,
            author_session: "opencode:s2".into(),
            harness: "opencode".into(),
            kind: "turn".into(),
            prompt_summary: String::new(),
            summary: text.into(),
            files: Vec::new(),
            full_body: None,
            created_at: now,
        };
        let delta = DeltaPacket {
            topic: "budget/test".into(),
            from_seq: 4,
            to_seq: 10,
            conflicts: Vec::new(),
            invalidated: Vec::new(),
            challenges: Vec::new(),
            new_state: Vec::new(),
            active_siblings: Vec::new(),
            turn_entries: vec![
                make_turn(
                    8,
                    "First turn summary describing a clean fix for module alpha.",
                ),
                make_turn(
                    9,
                    "Second turn summary describing validation results across tests.",
                ),
                make_turn(
                    10,
                    "Third turn summary that should defer cleanly instead of truncating.",
                ),
            ],
            omitted_turns: 0,
        };
        let (rendered, delivered_seq) = render_delta_budgeted(&delta, 320, now);
        assert!(rendered.contains("#8 [opencode:s2]"));
        assert!(rendered.contains("deferred to next prompt"));
        assert!(!rendered.contains("#10 [opencode:s2]"));
        assert!(delivered_seq < 10);
        assert!(rendered.contains(&format!("(#4 -> #{delivered_seq})")));
    }
}
