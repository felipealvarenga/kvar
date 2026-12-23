mod poll;
mod render;
mod resolve;
mod store;

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Mutex;

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::db::{
    DEFAULT_BUSY_TIMEOUT_MS, HOOK_BUSY_TIMEOUT_MS, configure_connection, ensure_private_state_dir,
    set_private_file_perms, truncate_utf8,
};
use crate::secrets;

use self::poll::{
    GuardKind, PollContext, PreEditSession, SingleTopicPlan, build_bootstrap_packet_tx,
    commit_pre_edit_pending_tx, commit_prompt_commits_tx, plan_single_topic_tx,
    scan_pre_edit_topic,
};
use self::render::{
    build_full_body, build_turn_summary, combine_poll_sections, compact_one_line,
    render_bootstrap_markdown,
};
use self::resolve::{
    Checkout, canonical_dir_string, detect_checkout, detect_checkout_root_string,
    detect_git_branch, is_worktree_topic, normalize_slot_status,
};
use self::store::{
    EntryRow, FileHashResult, PrecomputedFileTouch, SessionTouch, SlotChallengeWrite, StateWrite,
    apply_slot_challenge_tx, ensure_topic_active_or_create, find_entry_by_event_id_tx,
    hash_workspace_file, init_topics_schema, insert_entry_row, load_single_state_slot_tx, next_seq,
    record_state_slot_tx, row_to_binding, row_to_entry_compact, row_to_entry_full,
    row_to_state_slot, sanitize_turn_text, search_entries_tx, stamp_entry_author_tx,
    touch_session_tx, unix_now, upsert_file_touch_tx,
};

pub use self::resolve::{
    GitContext, detect_git_context, detect_git_root, infer_auto_topic, normalize_topic,
    parse_slot_id, parse_topic_spec_list,
};

pub(super) const MAX_STATE_VALUE_BYTES: usize = 2_048;
pub(super) const MAX_REASON_BYTES: usize = 300;
pub(super) const MAX_FULL_BODY_BYTES: usize = 32_768;
pub(super) const MAX_PROMPT_SUMMARY_BYTES: usize = 180;
pub(super) const MAX_TURN_SUMMARY_BYTES: usize = 560;
pub(super) const MAX_DELTA_TURN_PREVIEW_BYTES: usize = 140;
pub(super) const MAX_DELTA_ITEM_PREVIEW_BYTES: usize = 240;
pub(super) const MAX_RECALLED_PREVIEW_BYTES: usize = 140;
pub(super) const MAX_BOOTSTRAP_EXTRAS_BYTES: usize = 3_000;
pub(super) const MAX_DELTA_BYTES: usize = 2_400;
pub(super) const MAX_DELTA_ENTRIES: usize = 16;
pub(super) const MAX_HASH_FILE_BYTES: u64 = 4 * 1024 * 1024;
pub(super) const MAX_COMMIT_GUARD_PATHS: usize = 256;
pub(super) const ACTIVE_SIBLING_WINDOW_SECS: i64 = 15 * 60;
pub(super) const ACTIVE_EDIT_WINDOW_SECS: i64 = 10 * 60;
pub(super) const DEFAULT_RECENT_TURNS: usize = 3;
pub(super) const DEFAULT_RECALL_HITS: usize = 2;

#[derive(Debug, Error)]
pub enum TopicError {
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid topic name: {0}")]
    InvalidTopic(String),
    #[error("invalid input: {0}")]
    InvalidInput(String),
    #[error("topic '{0}' is read-only for this directory")]
    ReadOnly(String),
    #[error("topic '{0}' is closed")]
    Closed(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("unsupported schema: {0}")]
    UnsupportedSchema(String),
    #[error("secret detected in {field} ({rule} on line {line}); remove credentials before saving")]
    SecretBlocked {
        field: String,
        rule: &'static str,
        line: usize,
    },
    #[error("internal lock poisoned")]
    LockPoisoned,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StateAuthority {
    Human,
    Agent,
}

impl StateAuthority {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Human => "human",
            Self::Agent => "agent",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateSlot {
    pub topic: String,
    pub slot_key: String,
    pub kind: String,
    pub value: String,
    pub status: String,
    pub author: String,
    pub updated_seq: i64,
    pub updated_at: i64,
    pub prev_seq: i64,
    pub authority: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub reason: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub challenge: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub challenge_status: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub challenge_author: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub challenge_reason: String,
    pub challenge_seq: i64,
    pub challenged: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SubscriptionMode {
    ReadWrite,
    ReadOnly,
}

impl SubscriptionMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ReadWrite => "rw",
            Self::ReadOnly => "ro",
        }
    }

    pub fn parse(raw: &str) -> Self {
        if raw.eq_ignore_ascii_case("ro") {
            Self::ReadOnly
        } else {
            Self::ReadWrite
        }
    }
}

/// How much of a topic a subscription shows. Computed from Git and bindings, never stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SubscriptionView {
    All,
    /// Only `rule:*` slots: what a linked worktree sees of its main checkout.
    Rules,
}

impl SubscriptionView {
    pub(super) const fn rules_only(self) -> bool {
        match self {
            Self::All => false,
            Self::Rules => true,
        }
    }

    /// `topic_sessions` key that holds this view's cursor. `normalize_topic` strips `#`, so no topic collides.
    pub(super) fn cursor_key(self, topic: &str) -> String {
        match self {
            Self::All => topic.to_string(),
            Self::Rules => format!("{topic}#rules"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicSubscription {
    pub topic: String,
    pub mode: SubscriptionMode,
    pub view: SubscriptionView,
}

impl TopicSubscription {
    /// Whether turns, notes, and file touches from this directory belong in the topic.
    pub const fn records_activity(&self) -> bool {
        match (self.mode, self.view) {
            (SubscriptionMode::ReadWrite, SubscriptionView::All) => true,
            (SubscriptionMode::ReadOnly, _) | (_, SubscriptionView::Rules) => false,
        }
    }
}

/// Subscriptions before the main checkout's topics are narrowed to rules.
struct CheckoutSubscriptions {
    own: Vec<TopicSubscription>,
    /// Topics of the main checkout; empty unless the directory is in a linked worktree.
    main: Vec<TopicSubscription>,
    repo_topic: Option<String>,
}

fn auto_subscription(topic: String) -> TopicSubscription {
    TopicSubscription {
        topic,
        mode: SubscriptionMode::ReadWrite,
        view: SubscriptionView::All,
    }
}

fn first_writable(subs: Vec<TopicSubscription>) -> Result<Option<String>, TopicError> {
    let mut read_only = None;
    for sub in subs {
        match sub.mode {
            SubscriptionMode::ReadWrite => return Ok(Some(sub.topic)),
            SubscriptionMode::ReadOnly => {
                read_only.get_or_insert(sub.topic);
            }
        }
    }
    read_only.map_or(Ok(None), |topic| Err(TopicError::ReadOnly(topic)))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileTouch {
    pub path: String,
    pub op: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicEntry {
    pub topic: String,
    pub seq: i64,
    pub author: String,
    pub harness: String,
    pub kind: String,
    pub slot_key: String,
    pub summary: String,
    pub files: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    pub created_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicOverview {
    pub name: String,
    pub status: String,
    pub latest_seq: i64,
    pub active_state_count: i64,
    pub active_sessions: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicBinding {
    pub dir: String,
    pub topic: String,
    pub mode: SubscriptionMode,
    pub created_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionPresence {
    pub session_id: String,
    pub harness: String,
    pub cwd: String,
    pub branch: String,
    pub last_seen_seq: i64,
    pub last_activity: String,
    pub last_active_at: i64,
    pub edited_files: Vec<String>,
    pub read_files: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileConflict {
    pub path: String,
    pub other_session: String,
    pub other_updated_at: i64,
    pub edit_version: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicSearchHit {
    pub topic: String,
    pub seq: i64,
    pub author: String,
    pub kind: String,
    pub summary: String,
    pub snippet: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BootstrapPacket {
    pub topic: String,
    pub latest_seq: i64,
    pub conflicts: Vec<FileConflict>,
    pub state: Vec<StateSlot>,
    pub active_siblings: Vec<SessionPresence>,
    pub recent_entries: Vec<TopicEntry>,
    pub recalled_entries: Vec<TopicSearchHit>,
}

pub struct UpsertStateRequest<'a> {
    pub topic: &'a str,
    pub slot: &'a str,
    pub value: &'a str,
    pub status: &'a str,
    pub author_session: &'a str,
    pub harness: &'a str,
    pub cwd: &'a str,
    pub authority: StateAuthority,
    pub reason: Option<&'a str>,
}

/// What `write_state` did with a request.
#[derive(Debug, Clone)]
pub enum StateWriteOutcome {
    /// A new state entry was recorded.
    Written(StateSlot),
    /// The human slot was kept and a new challenge entry was recorded.
    Challenged(StateSlot),
    /// The request matched the current human slot, so nothing was recorded.
    Unchanged(StateSlot),
}

impl StateWriteOutcome {
    /// Sequence of the entry this write created, if any.
    pub const fn created_seq(&self) -> Option<i64> {
        match self {
            Self::Written(slot) => Some(slot.updated_seq),
            Self::Challenged(slot) => Some(slot.challenge_seq),
            Self::Unchanged(_) => None,
        }
    }

    pub fn into_slot(self) -> StateSlot {
        match self {
            Self::Written(slot) | Self::Challenged(slot) | Self::Unchanged(slot) => slot,
        }
    }
}

pub struct PublishTurnRequest<'a> {
    pub topic: &'a str,
    pub session_id: &'a str,
    pub harness: &'a str,
    pub cwd: &'a str,
    pub kind: &'a str,
    pub summary: &'a str,
    pub prompt: &'a str,
    pub body: &'a str,
    pub files: &'a [FileTouch],
    pub explicit: bool,
    pub event_id: &'a str,
}

/// Who a freshly written `rule:*` slot belongs to, with its slot key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RuleOwner {
    User(String),
    Agent(String),
}

pub struct TopicStore {
    conn: Mutex<Connection>,
}

impl TopicStore {
    pub fn open(db_path: &Path) -> Result<Self, TopicError> {
        Self::open_with_timeout(db_path, DEFAULT_BUSY_TIMEOUT_MS)
    }

    pub fn open_for_hook(db_path: &Path) -> Result<Self, TopicError> {
        Self::open_with_timeout(db_path, HOOK_BUSY_TIMEOUT_MS)
    }

    fn open_with_timeout(db_path: &Path, busy_timeout_ms: i64) -> Result<Self, TopicError> {
        ensure_private_state_dir(db_path)?;
        let mut conn = Connection::open(db_path)?;
        configure_connection(&conn, busy_timeout_ms)?;
        init_topics_schema(&mut conn)?;
        set_private_file_perms(db_path)?;
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    pub fn ensure_topic_writable_for_cwd(&self, cwd: &Path, topic: &str) -> Result<(), TopicError> {
        let normalized = normalize_topic(topic)?;
        let subs = self.resolve_topics_for_cwd(cwd)?;
        if subs
            .iter()
            .any(|s| s.topic == normalized && s.mode == SubscriptionMode::ReadOnly)
        {
            return Err(TopicError::ReadOnly(normalized));
        }
        Ok(())
    }

    /// Topic that receives a write from `cwd`, or `None` outside any topic.
    /// Rules from a linked worktree go to the main checkout's topic; everything else stays in the worktree.
    pub fn resolve_write_topic(
        &self,
        cwd: &Path,
        explicit: Option<&str>,
        slot: Option<&str>,
    ) -> Result<Option<String>, TopicError> {
        let is_rule = match slot {
            Some(raw) => parse_slot_id(raw)?.0 == "rule",
            None => false,
        };
        let subs = self.checkout_subscriptions(cwd)?;
        if let Some(raw) = explicit.filter(|t| !t.trim().is_empty()) {
            let topic = normalize_topic(raw)?;
            let in_worktree_topic = subs
                .repo_topic
                .as_deref()
                .is_some_and(|repo| is_worktree_topic(repo, &topic));
            if !(is_rule && in_worktree_topic) {
                self.ensure_topic_writable_for_cwd(cwd, &topic)?;
                return Ok(Some(topic));
            }
        }
        if is_rule && !subs.main.is_empty() {
            return first_writable(subs.main);
        }
        first_writable(subs.own)
    }

    pub fn upsert_state(&self, req: &UpsertStateRequest<'_>) -> Result<StateSlot, TopicError> {
        self.write_state(req).map(StateWriteOutcome::into_slot)
    }

    pub fn write_state(
        &self,
        req: &UpsertStateRequest<'_>,
    ) -> Result<StateWriteOutcome, TopicError> {
        let validated = validate_state_request(req)?;
        let branch = if req.cwd.is_empty() {
            String::new()
        } else {
            detect_git_branch(Path::new(req.cwd))
        };
        let now = unix_now();

        let mut conn = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if !ensure_topic_active_or_create(&tx, &validated.topic, now)? {
            return Err(TopicError::Closed(validated.topic));
        }
        let existing = load_single_state_slot_tx(&tx, &validated.topic, &validated.slot_key)?;

        if let Some(cur) = existing.as_ref()
            && cur.authority == "human"
            && req.authority == StateAuthority::Agent
        {
            if cur.status == validated.status && cur.value == validated.value {
                tx.commit()?;
                return Ok(StateWriteOutcome::Unchanged(cur.clone()));
            }
            let slot = apply_slot_challenge_tx(
                &tx,
                &SlotChallengeWrite {
                    topic: &validated.topic,
                    slot_key: &validated.slot_key,
                    kind: validated.kind,
                    current: cur,
                    proposed_value: &validated.value,
                    proposed_status: validated.status,
                    author: req.author_session,
                    harness: req.harness,
                    cwd: req.cwd,
                    branch: &branch,
                    reason: &validated.reason,
                    now,
                },
            )?;
            tx.commit()?;
            return Ok(StateWriteOutcome::Challenged(slot));
        }

        let prev_seq = existing.as_ref().map_or(0, |s| s.updated_seq);
        let seq = next_seq(&tx, &validated.topic)?;
        let slot = record_state_slot_tx(
            &tx,
            &StateWrite {
                topic: &validated.topic,
                slot_key: &validated.slot_key,
                kind: validated.kind,
                value: &validated.value,
                status: validated.status,
                author: req.author_session,
                harness: req.harness,
                seq,
                now,
                prev_seq,
                authority: req.authority.as_str(),
                reason: &validated.reason,
            },
        )?;
        touch_session_tx(
            &tx,
            &SessionTouch {
                session_id: req.author_session,
                topic: &validated.topic,
                harness: req.harness,
                cwd: req.cwd,
                branch: &branch,
                activity: &format!("set {}", validated.slot_key),
                now,
            },
        )?;
        tx.commit()?;
        Ok(StateWriteOutcome::Written(slot))
    }

    pub fn publish_turn(
        &self,
        req: &PublishTurnRequest<'_>,
    ) -> Result<Option<TopicEntry>, TopicError> {
        let Some(prepared) = prepare_turn_request(req)? else {
            return Ok(None);
        };
        let now = unix_now();

        let mut conn = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if !ensure_topic_active_or_create(&tx, &prepared.topic, now)? {
            return if req.explicit {
                Err(TopicError::Closed(prepared.topic))
            } else {
                tx.commit()?;
                Ok(None)
            };
        }

        if let Some(existing) =
            find_entry_by_event_id_tx(&tx, &prepared.topic, req.session_id, req.event_id)?
        {
            tx.commit()?;
            return Ok(Some(existing));
        }

        let seq = next_seq(&tx, &prepared.topic)?;
        let kind = if req.kind.is_empty() {
            "turn"
        } else {
            req.kind
        };
        insert_entry_row(
            &tx,
            &EntryRow {
                topic: &prepared.topic,
                seq,
                author: req.session_id,
                harness: req.harness,
                kind,
                slot_key: "",
                summary: &prepared.summary,
                files_json: &prepared.files_json,
                body: &prepared.full_body,
                event_id: req.event_id,
                now,
            },
            true,
        )?;

        if !prepared.checkout_root.is_empty() {
            for f in &prepared.clean_files {
                let h = prepared
                    .hashes
                    .get(&f.path)
                    .cloned()
                    .unwrap_or(FileHashResult {
                        hash: String::new(),
                        state: "unreadable",
                    });
                upsert_file_touch_tx(
                    &tx,
                    &PrecomputedFileTouch {
                        topic: &prepared.topic,
                        session_id: req.session_id,
                        checkout_root: &prepared.checkout_root,
                        path: &f.path,
                        op: &f.op,
                        hash: &h.hash,
                        state: h.state,
                        now,
                    },
                )?;
            }
        }

        let activity = if prepared.file_paths.is_empty() {
            compact_one_line(&prepared.summary, 80)
        } else {
            format!("touched {}", prepared.file_paths.join(", "))
        };
        touch_session_tx(
            &tx,
            &SessionTouch {
                session_id: req.session_id,
                topic: &prepared.topic,
                harness: req.harness,
                cwd: req.cwd,
                branch: &prepared.branch,
                activity: &activity,
                now,
            },
        )?;
        tx.commit()?;

        Ok(Some(TopicEntry {
            topic: prepared.topic,
            seq,
            author: req.session_id.to_string(),
            harness: req.harness.to_string(),
            kind: kind.to_string(),
            slot_key: String::new(),
            summary: prepared.summary,
            files: prepared.file_paths,
            body: None,
            created_at: now,
        }))
    }

    pub fn record_file_touches(
        &self,
        topics: &[TopicSubscription],
        session_id: &str,
        harness: &str,
        cwd: &str,
        files: &[FileTouch],
    ) -> Result<(), TopicError> {
        let clean_files = sanitize_file_touches(files, false)?;
        if clean_files.is_empty() || topics.is_empty() {
            return Ok(());
        }
        let checkout_root = detect_checkout_root_string(Path::new(cwd));
        let branch = detect_git_branch(Path::new(cwd));
        let mut precomputed_hashes: HashMap<String, FileHashResult> = HashMap::new();
        for f in &clean_files {
            precomputed_hashes
                .entry(f.path.clone())
                .or_insert_with(|| hash_workspace_file(&checkout_root, &f.path));
        }

        let now = unix_now();
        let mut conn = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        for sub in topics {
            if !sub.records_activity() {
                continue;
            }
            let Ok(topic) = normalize_topic(&sub.topic) else {
                continue;
            };
            if !ensure_topic_active_or_create(&tx, &topic, now)? {
                continue;
            }
            for f in &clean_files {
                let h = precomputed_hashes
                    .get(&f.path)
                    .cloned()
                    .unwrap_or(FileHashResult {
                        hash: String::new(),
                        state: "unreadable",
                    });
                upsert_file_touch_tx(
                    &tx,
                    &PrecomputedFileTouch {
                        topic: &topic,
                        session_id,
                        checkout_root: &checkout_root,
                        path: &f.path,
                        op: &f.op,
                        hash: &h.hash,
                        state: h.state,
                        now,
                    },
                )?;
            }
            let summary_paths: Vec<&str> = clean_files
                .iter()
                .take(3)
                .map(|f| f.path.as_str())
                .collect();
            let op_word = if clean_files.iter().any(|f| f.op == "edit") {
                "editing"
            } else {
                "reading"
            };
            touch_session_tx(
                &tx,
                &SessionTouch {
                    session_id,
                    topic: &topic,
                    harness,
                    cwd,
                    branch: &branch,
                    activity: &format!("{op_word} {}", summary_paths.join(", ")),
                    now,
                },
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Deliver either a Late-Entrance Bootstrap Packet (first prompt) or lossless unseen sibling deltas.
    pub fn poll_for_prompt(
        &self,
        topics: &[TopicSubscription],
        session_id: &str,
        harness: &str,
        cwd: &str,
        user_prompt: &str,
    ) -> Result<Option<String>, TopicError> {
        if topics.is_empty() {
            return Ok(None);
        }
        let checkout_root = detect_checkout_root_string(Path::new(cwd));
        let branch = detect_git_branch(Path::new(cwd));
        let now = unix_now();
        let ctx = PollContext {
            session_id,
            harness,
            cwd,
            checkout_root: &checkout_root,
            branch: &branch,
            user_prompt,
            now,
        };

        let mut conn = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let read_tx = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;
        let mut bootstrap_sections = Vec::new();
        let mut delta_sections = Vec::new();
        let mut commits = Vec::new();
        let mut remaining_delta_budget = MAX_DELTA_BYTES;

        // Rules go first, so a busy worktree feed cannot crowd them out of the budget.
        let (rules, rest): (Vec<_>, Vec<_>) = topics.iter().partition(|s| s.view.rules_only());
        for sub in rules.into_iter().chain(rest) {
            match plan_single_topic_tx(&read_tx, sub, &ctx, remaining_delta_budget)? {
                SingleTopicPlan::None(commit) => {
                    if let Some(c) = commit {
                        commits.push(c);
                    }
                }
                SingleTopicPlan::Bootstrap(md, commit) => {
                    bootstrap_sections.push(md);
                    commits.push(commit);
                }
                SingleTopicPlan::Delta(md, commit) => {
                    remaining_delta_budget = remaining_delta_budget.saturating_sub(md.len() + 2);
                    delta_sections.push(md);
                    commits.push(commit);
                }
            }
        }
        read_tx.commit()?;

        if !commits.is_empty() {
            let write_tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            commit_prompt_commits_tx(&write_tx, &ctx, &commits)?;
            write_tx.commit()?;
        }

        Ok(combine_poll_sections(&bootstrap_sections, &delta_sections))
    }

    /// Check right before an edit tool runs for active file conflicts, disk drift, or unseen state changes.
    pub fn check_pre_edit(
        &self,
        topics: &[TopicSubscription],
        session_id: &str,
        harness: &str,
        cwd: &str,
        edit_paths: &[String],
    ) -> Result<Option<String>, TopicError> {
        if edit_paths.is_empty() {
            return Ok(None);
        }
        self.run_guard(
            topics,
            session_id,
            harness,
            cwd,
            GuardKind::Edit,
            edit_paths,
        )
    }

    /// Check right before `git commit` runs for unseen state changes or sibling edits overlapping staged or own-edited files.
    pub fn check_pre_commit(
        &self,
        topics: &[TopicSubscription],
        session_id: &str,
        harness: &str,
        cwd: &str,
        staged_paths: &[String],
    ) -> Result<Option<String>, TopicError> {
        self.run_guard(
            topics,
            session_id,
            harness,
            cwd,
            GuardKind::Commit,
            staged_paths,
        )
    }

    fn run_guard(
        &self,
        topics: &[TopicSubscription],
        session_id: &str,
        harness: &str,
        cwd: &str,
        guard: GuardKind,
        guard_paths: &[String],
    ) -> Result<Option<String>, TopicError> {
        if topics.is_empty() {
            return Ok(None);
        }
        let checkout_root = detect_checkout_root_string(Path::new(cwd));
        let branch = detect_git_branch(Path::new(cwd));
        let mut precomputed_hashes: HashMap<String, FileHashResult> = HashMap::new();
        if guard == GuardKind::Edit {
            for path in guard_paths {
                precomputed_hashes
                    .entry(path.clone())
                    .or_insert_with(|| hash_workspace_file(&checkout_root, path));
            }
        }

        let sess = PreEditSession {
            session_id,
            harness,
            cwd,
            checkout_root: &checkout_root,
            branch: &branch,
            now: unix_now(),
        };
        let mut conn = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let read_tx = conn.transaction_with_behavior(TransactionBehavior::Deferred)?;
        let mut pending = Vec::new();
        for sub in topics {
            if let Some(p) = scan_pre_edit_topic(
                &read_tx,
                sub,
                &sess,
                guard,
                guard_paths,
                &precomputed_hashes,
            )? {
                pending.push(p);
            }
        }
        read_tx.commit()?;

        if pending.is_empty() {
            return Ok(None);
        }

        let write_tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        commit_pre_edit_pending_tx(&write_tx, &sess, &pending)?;
        write_tx.commit()?;

        let sections: Vec<&str> = pending.iter().map(|p| p.rendered.as_str()).collect();
        Ok(Some(sections.join("\n\n")))
    }

    /// Stamp a real session author onto a recent MCP entry identified by an exact `(topic, seq)` write receipt.
    pub fn stamp_entry_author(
        &self,
        topic_raw: &str,
        seq: i64,
        author_session: &str,
        harness: &str,
    ) -> Result<bool, TopicError> {
        let topic = normalize_topic(topic_raw)?;
        let mut conn = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let updated = stamp_entry_author_tx(&tx, &topic, seq, author_session, harness)?;
        tx.commit()?;
        Ok(updated)
    }

    /// Turn the active agent rule written at `(topic, seq)` into a human rule if `is_users` accepts its value.
    /// Returns `None` when that write did not set an agent rule.
    pub fn protect_agent_rule(
        &self,
        topic_raw: &str,
        seq: i64,
        is_users: impl FnOnce(&str) -> bool,
    ) -> Result<Option<RuleOwner>, TopicError> {
        let topic = normalize_topic(topic_raw)?;
        let conn = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let rule: Option<(String, String)> = conn
            .query_row(
                "SELECT slot_key, value FROM topic_state
                 WHERE topic = ?1 AND updated_seq = ?2 AND kind = 'rule'
                   AND status = 'active' AND authority = 'agent'",
                params![topic, seq],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((slot_key, value)) = rule else {
            return Ok(None);
        };
        if !is_users(&value) {
            return Ok(Some(RuleOwner::Agent(slot_key)));
        }
        let updated = conn.execute(
            "UPDATE topic_state SET authority = 'human'
             WHERE topic = ?1 AND slot_key = ?2 AND updated_seq = ?3 AND authority = 'agent'",
            params![topic, slot_key, seq],
        )?;
        Ok((updated > 0).then_some(RuleOwner::User(slot_key)))
    }

    pub fn bootstrap_snapshot(
        &self,
        topic_raw: &str,
        query: Option<&str>,
    ) -> Result<BootstrapPacket, TopicError> {
        let topic = normalize_topic(topic_raw)?;
        let conn = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        build_bootstrap_packet_tx(
            &conn,
            &topic,
            SubscriptionView::All,
            "",
            "",
            query.unwrap_or(""),
            unix_now(),
        )
    }

    pub fn render_topic_markdown(
        &self,
        topic_raw: &str,
        query: Option<&str>,
    ) -> Result<String, TopicError> {
        let packet = self.bootstrap_snapshot(topic_raw, query)?;
        Ok(render_bootstrap_markdown(
            &packet,
            SubscriptionMode::ReadWrite,
            SubscriptionView::All,
            unix_now(),
        ))
    }

    /// Snapshot every topic visible from a directory. A rules-only topic without rules is left out.
    fn visible_packets(
        &self,
        cwd: &Path,
        query: Option<&str>,
    ) -> Result<Vec<(TopicSubscription, BootstrapPacket)>, TopicError> {
        let subs = self.resolve_topics_for_cwd(cwd)?;
        let conn = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let mut out = Vec::with_capacity(subs.len());
        for sub in subs {
            let packet = build_bootstrap_packet_tx(
                &conn,
                &sub.topic,
                sub.view,
                "",
                "",
                query.unwrap_or(""),
                unix_now(),
            )?;
            if !(sub.view.rules_only() && packet.state.is_empty()) {
                out.push((sub, packet));
            }
        }
        Ok(out)
    }

    /// Render every topic visible from a directory, or `None` outside any topic.
    pub fn render_visible_markdown(
        &self,
        cwd: &Path,
        query: Option<&str>,
    ) -> Result<Option<String>, TopicError> {
        let sections: Vec<String> = self
            .visible_packets(cwd, query)?
            .iter()
            .map(|(sub, packet)| render_bootstrap_markdown(packet, sub.mode, sub.view, unix_now()))
            .collect();
        Ok((!sections.is_empty()).then(|| sections.join("\n\n")))
    }

    /// Snapshot of a directory's first topic, with the rules of its other visible topics added to its state.
    pub fn visible_snapshot(&self, cwd: &Path) -> Result<Option<BootstrapPacket>, TopicError> {
        let mut packets = self.visible_packets(cwd, None)?.into_iter();
        let Some((_, mut first)) = packets.next() else {
            return Ok(None);
        };
        for (_, packet) in packets {
            let rules = packet.state.into_iter().filter(|slot| slot.kind == "rule");
            first.state.extend(rules);
        }
        Ok(Some(first))
    }

    pub fn read_entry(&self, topic_raw: &str, seq: i64) -> Result<TopicEntry, TopicError> {
        let topic = normalize_topic(topic_raw)?;
        let conn = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let entry = conn
            .query_row(
                "SELECT topic, seq, author, harness, kind, slot_key, summary, files_json, created_at, body
                 FROM topic_entries WHERE topic = ?1 AND seq = ?2",
                params![topic, seq],
                row_to_entry_full,
            )
            .optional()?;
        entry.ok_or_else(|| TopicError::NotFound(format!("entry {topic}#{seq}")))
    }

    pub fn read_since(
        &self,
        topic_raw: &str,
        since_seq: i64,
        limit: usize,
    ) -> Result<Vec<TopicEntry>, TopicError> {
        let topic = normalize_topic(topic_raw)?;
        let conn = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let cap = i64::try_from(limit.clamp(1, 50)).unwrap_or(20);
        let mut stmt = conn.prepare(
            "SELECT topic, seq, author, harness, kind, slot_key, summary, files_json, created_at
             FROM topic_entries
             WHERE topic = ?1 AND seq > ?2
             ORDER BY seq ASC
             LIMIT ?3",
        )?;
        let rows = stmt.query_map(params![topic, since_seq, cap], row_to_entry_compact)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    pub fn search_entries(
        &self,
        topic_raw: Option<&str>,
        query: &str,
        limit: usize,
    ) -> Result<Vec<TopicSearchHit>, TopicError> {
        let topic = match topic_raw {
            Some(raw) if !raw.trim().is_empty() => Some(normalize_topic(raw)?),
            _ => None,
        };
        let conn = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        search_entries_tx(&conn, topic.as_deref(), query, limit).map_err(TopicError::from)
    }

    pub fn list_topics(&self, include_closed: bool) -> Result<Vec<TopicOverview>, TopicError> {
        let conn = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let cutoff = unix_now() - ACTIVE_SIBLING_WINDOW_SECS;
        let show_all = i64::from(include_closed);
        let mut stmt = conn.prepare(
            "SELECT t.name, t.status,
                    COALESCE((SELECT MAX(seq) FROM topic_entries e WHERE e.topic = t.name), 0),
                    (SELECT COUNT(*) FROM topic_state s WHERE s.topic = t.name AND s.status = 'active'),
                    (SELECT COUNT(*) FROM topic_sessions se WHERE se.topic = t.name AND se.last_active_at >= ?1),
                    t.updated_at
             FROM topics t
             WHERE (?2 != 0 OR t.status = 'active')
             ORDER BY t.updated_at DESC",
        )?;
        let rows = stmt.query_map(params![cutoff, show_all], |r| {
            Ok(TopicOverview {
                name: r.get(0)?,
                status: r.get(1)?,
                latest_seq: r.get(2)?,
                active_state_count: r.get(3)?,
                active_sessions: r.get(4)?,
                updated_at: r.get(5)?,
            })
        })?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(TopicError::from)
    }

    /// Permanently delete a topic and all its stored turns, state, presence, and bindings.
    pub fn purge_topic(&self, topic_raw: &str) -> Result<bool, TopicError> {
        let topic = normalize_topic(topic_raw)?;
        let mut conn = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "DELETE FROM topic_entries_fts WHERE rowid IN (SELECT id FROM topic_entries WHERE topic = ?1)",
            params![topic],
        )?;
        tx.execute("DELETE FROM topic_entries WHERE topic = ?1", params![topic])?;
        tx.execute("DELETE FROM topic_state WHERE topic = ?1", params![topic])?;
        tx.execute(
            "DELETE FROM topic_sessions WHERE topic IN (?1, ?2)",
            params![topic, SubscriptionView::Rules.cursor_key(&topic)],
        )?;
        tx.execute(
            "DELETE FROM topic_session_files WHERE topic = ?1",
            params![topic],
        )?;
        tx.execute(
            "DELETE FROM topic_conflict_acks WHERE topic = ?1",
            params![topic],
        )?;
        tx.execute(
            "DELETE FROM topic_bindings WHERE topic = ?1",
            params![topic],
        )?;
        let removed = tx.execute("DELETE FROM topics WHERE name = ?1", params![topic])?;
        tx.commit()?;
        Ok(removed > 0)
    }

    /// Worktree topics that a default purge from `cwd` clears along with `topic`: all of them when `cwd` is
    /// the main checkout and `topic` is its automatic repo topic, otherwise none.
    pub fn worktree_topics_cleared_with(
        &self,
        cwd: &Path,
        topic: &str,
    ) -> Result<Vec<String>, TopicError> {
        let subs = self.checkout_subscriptions(cwd)?;
        if !subs.main.is_empty() || subs.repo_topic.as_deref() != Some(topic) {
            return Ok(Vec::new());
        }
        let mut topics = self.list_topics(true)?;
        topics.retain(|t| is_worktree_topic(topic, &t.name));
        Ok(topics.into_iter().map(|t| t.name).collect())
    }

    pub fn bind_directory(
        &self,
        dir: &Path,
        topic_raw: &str,
        mode: SubscriptionMode,
    ) -> Result<TopicBinding, TopicError> {
        let topic = normalize_topic(topic_raw)?;
        let dir_str = canonical_dir_string(dir)?;
        let now = unix_now();
        let mut conn = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT INTO topic_bindings (dir, topic, mode, created_at)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(dir, topic) DO UPDATE SET mode = excluded.mode",
            params![dir_str, topic, mode.as_str(), now],
        )?;
        tx.commit()?;
        Ok(TopicBinding {
            dir: dir_str,
            topic,
            mode,
            created_at: now,
        })
    }

    pub fn unbind_directory(
        &self,
        dir: &Path,
        topic_raw: Option<&str>,
    ) -> Result<usize, TopicError> {
        let dir_str = canonical_dir_string(dir)?;
        let conn = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let removed = if let Some(raw) = topic_raw {
            let topic = normalize_topic(raw)?;
            conn.execute(
                "DELETE FROM topic_bindings WHERE dir = ?1 AND topic = ?2",
                params![dir_str, topic],
            )?
        } else {
            conn.execute(
                "DELETE FROM topic_bindings WHERE dir = ?1",
                params![dir_str],
            )?
        };
        Ok(removed)
    }

    pub fn list_bindings(&self, dir: Option<&Path>) -> Result<Vec<TopicBinding>, TopicError> {
        let dir_filter = dir.map(canonical_dir_string).transpose()?;
        let conn = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let mut stmt = conn.prepare(
            "SELECT dir, topic, mode, created_at FROM topic_bindings
             WHERE (?1 IS NULL OR dir = ?1)
             ORDER BY dir ASC, topic ASC",
        )?;
        stmt.query_map(params![dir_filter], row_to_binding)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(TopicError::from)
    }

    /// Resolve active topic subscriptions for a working directory in deterministic precedence order.
    pub fn resolve_topics_for_cwd(&self, cwd: &Path) -> Result<Vec<TopicSubscription>, TopicError> {
        let CheckoutSubscriptions { mut own, main, .. } = self.checkout_subscriptions(cwd)?;
        for sub in main {
            if !own.iter().any(|s| s.topic == sub.topic) {
                own.push(TopicSubscription {
                    view: SubscriptionView::Rules,
                    ..sub
                });
            }
        }
        Ok(own)
    }

    fn checkout_subscriptions(&self, cwd: &Path) -> Result<CheckoutSubscriptions, TopicError> {
        if let Ok(env_val) = std::env::var("KVAR_TOPICS") {
            let own = parse_topic_spec_list(&env_val);
            if !own.is_empty() {
                return Ok(CheckoutSubscriptions {
                    own,
                    main: Vec::new(),
                    repo_topic: None,
                });
            }
        }
        let Some(Checkout { repo_topic, linked }) = detect_checkout(cwd) else {
            return Ok(CheckoutSubscriptions {
                own: self.lookup_bound_topics(cwd, None)?,
                main: Vec::new(),
                repo_topic: None,
            });
        };
        let or_auto = |bound: Vec<TopicSubscription>, topic: &str| {
            if bound.is_empty() {
                vec![auto_subscription(topic.to_string())]
            } else {
                bound
            }
        };
        let (mut own, mut main) = match linked {
            None => {
                let bound = self.lookup_bound_topics(cwd, None)?;
                (or_auto(bound, &repo_topic), Vec::new())
            }
            Some(wt) => {
                let bound = self.lookup_bound_topics(cwd, Some(&wt.root))?;
                let main_bound = self.lookup_bound_topics(&wt.main_dir, None)?;
                (or_auto(bound, &wt.topic), or_auto(main_bound, &repo_topic))
            }
        };
        for a in &mut own {
            for b in main.iter_mut().filter(|b| b.topic == a.topic) {
                if a.mode != b.mode {
                    a.mode = SubscriptionMode::ReadOnly;
                    b.mode = SubscriptionMode::ReadOnly;
                }
            }
        }
        Ok(CheckoutSubscriptions {
            own,
            main,
            repo_topic: Some(repo_topic),
        })
    }

    /// Bindings of the closest bound directory at or above `cwd`, stopping at `within` when given.
    fn lookup_bound_topics(
        &self,
        cwd: &Path,
        within: Option<&Path>,
    ) -> Result<Vec<TopicSubscription>, TopicError> {
        let canon = canonical_dir_string(cwd)?;
        let min_len = within
            .map(canonical_dir_string)
            .transpose()?
            .map_or(0, |root| root.len());
        let conn = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let mut stmt = conn.prepare(
            "SELECT dir, topic, mode FROM topic_bindings ORDER BY length(dir) DESC, topic ASC",
        )?;
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        let mut best_len: Option<usize> = None;
        let mut matched = Vec::new();
        for (dir, topic, mode) in rows {
            let is_match = canon == dir
                || (canon.starts_with(&dir)
                    && canon
                        .as_bytes()
                        .get(dir.len())
                        .is_some_and(|&b| b == b'/' || b == b'\\'));
            if !is_match || dir.len() < min_len {
                continue;
            }
            match best_len {
                None => best_len = Some(dir.len()),
                Some(len) if dir.len() < len => break,
                Some(_) => {}
            }
            matched.push(TopicSubscription {
                topic,
                mode: SubscriptionMode::parse(&mode),
                view: SubscriptionView::All,
            });
        }
        Ok(matched)
    }

    /// Promote a pending agent challenge on a human-authority slot to the new human truth.
    pub fn accept_challenge(
        &self,
        topic_raw: &str,
        slot_key_raw: &str,
        cwd: &str,
    ) -> Result<StateSlot, TopicError> {
        let topic = normalize_topic(topic_raw)?;
        let (_, slot_key) = parse_slot_id(slot_key_raw)?;
        let branch = if cwd.is_empty() {
            String::new()
        } else {
            detect_git_branch(Path::new(cwd))
        };
        let now = unix_now();
        let mut conn = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if !ensure_topic_active_or_create(&tx, &topic, now)? {
            return Err(TopicError::Closed(topic));
        }
        let Some(cur) = load_single_state_slot_tx(&tx, &topic, &slot_key)? else {
            return Err(TopicError::NotFound(format!("slot {topic}:{slot_key}")));
        };
        if !cur.challenged {
            return Err(TopicError::NotFound(format!(
                "no pending challenge on {topic}:{slot_key}"
            )));
        }
        let next_status = if cur.challenge_status.is_empty() {
            cur.status.as_str()
        } else {
            cur.challenge_status.as_str()
        };
        let seq = next_seq(&tx, &topic)?;
        let slot = record_state_slot_tx(
            &tx,
            &StateWrite {
                topic: &topic,
                slot_key: &cur.slot_key,
                kind: &cur.kind,
                value: &cur.challenge,
                status: next_status,
                author: "cli",
                harness: "cli",
                seq,
                now,
                prev_seq: cur.updated_seq,
                authority: StateAuthority::Human.as_str(),
                reason: &cur.challenge_reason,
            },
        )?;
        touch_session_tx(
            &tx,
            &SessionTouch {
                session_id: "cli",
                topic: &topic,
                harness: "cli",
                cwd,
                branch: &branch,
                activity: &format!("accepted challenge on {}", cur.slot_key),
                now,
            },
        )?;
        tx.commit()?;
        Ok(slot)
    }

    /// Clear a pending agent challenge on a human-authority slot while keeping the human truth.
    pub fn dismiss_challenge(
        &self,
        topic_raw: &str,
        slot_key_raw: &str,
    ) -> Result<StateSlot, TopicError> {
        let topic = normalize_topic(topic_raw)?;
        let (_, slot_key) = parse_slot_id(slot_key_raw)?;
        let mut conn = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let Some(mut cur) = load_single_state_slot_tx(&tx, &topic, &slot_key)? else {
            return Err(TopicError::NotFound(format!("slot {topic}:{slot_key}")));
        };
        if !cur.challenged {
            return Err(TopicError::NotFound(format!(
                "no pending challenge on {topic}:{slot_key}"
            )));
        }
        tx.execute(
            "UPDATE topic_state
             SET challenge = '', challenge_status = '', challenge_author = '', challenge_reason = '', challenge_seq = 0
             WHERE topic = ?1 AND slot_key = ?2",
            params![topic, slot_key],
        )?;
        tx.commit()?;
        cur.challenge.clear();
        cur.challenge_status.clear();
        cur.challenge_author.clear();
        cur.challenge_reason.clear();
        cur.challenge_seq = 0;
        cur.challenged = false;
        Ok(cur)
    }

    /// List slots that currently have a pending agent challenge awaiting human review.
    pub fn list_pending_challenges(
        &self,
        topic_raw: Option<&str>,
    ) -> Result<Vec<StateSlot>, TopicError> {
        let topic_filter = topic_raw.map(normalize_topic).transpose()?;
        let conn = self.conn.lock().map_err(|_| TopicError::LockPoisoned)?;
        let mut stmt = conn.prepare(
            "SELECT topic, slot_key, kind, value, status, author, updated_seq, updated_at, prev_seq, authority, reason, challenge, challenge_status, challenge_author, challenge_reason, challenge_seq
             FROM topic_state
             WHERE (?1 IS NULL OR topic = ?1) AND challenge_seq > 0
             ORDER BY challenge_seq DESC",
        )?;
        stmt.query_map(params![topic_filter], row_to_state_slot)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(TopicError::from)
    }
}

struct ValidatedStateRequest {
    topic: String,
    kind: &'static str,
    slot_key: String,
    status: &'static str,
    value: String,
    reason: String,
}

fn validate_state_request(
    req: &UpsertStateRequest<'_>,
) -> Result<ValidatedStateRequest, TopicError> {
    let topic = normalize_topic(req.topic)?;
    if let Some(m) = secrets::scan(req.slot) {
        return Err(TopicError::SecretBlocked {
            field: "slot".into(),
            rule: m.rule,
            line: m.line,
        });
    }
    let (kind, slot_key) = parse_slot_id(req.slot)?;
    let status = normalize_slot_status(req.status)?;
    let value = req.value.trim();
    if value.is_empty() {
        return Err(TopicError::InvalidInput("value cannot be empty".into()));
    }
    if let Some(m) = secrets::scan(value) {
        return Err(TopicError::SecretBlocked {
            field: "value".into(),
            rule: m.rule,
            line: m.line,
        });
    }
    let reason_raw = req.reason.unwrap_or("").trim();
    if !reason_raw.is_empty()
        && let Some(m) = secrets::scan(reason_raw)
    {
        return Err(TopicError::SecretBlocked {
            field: "reason".into(),
            rule: m.rule,
            line: m.line,
        });
    }
    Ok(ValidatedStateRequest {
        topic,
        kind,
        slot_key,
        status,
        value: truncate_utf8(value, MAX_STATE_VALUE_BYTES),
        reason: truncate_utf8(reason_raw, MAX_REASON_BYTES),
    })
}

struct PreparedTurnRequest {
    topic: String,
    summary: String,
    full_body: String,
    clean_files: Vec<FileTouch>,
    file_paths: Vec<String>,
    files_json: String,
    checkout_root: String,
    branch: String,
    hashes: HashMap<String, FileHashResult>,
}

fn prepare_turn_request(
    req: &PublishTurnRequest<'_>,
) -> Result<Option<PreparedTurnRequest>, TopicError> {
    let topic = normalize_topic(req.topic)?;
    let summary_in = sanitize_turn_text(req.summary, req.explicit, "summary")?;
    let prompt = sanitize_turn_text(req.prompt, req.explicit, "prompt")?;
    let body = sanitize_turn_text(req.body, req.explicit, "body")?;
    let clean_files = sanitize_file_touches(req.files, req.explicit)?;

    let file_paths: Vec<String> = clean_files.iter().map(|f| f.path.clone()).collect();
    let summary = if !summary_in.is_empty() {
        truncate_utf8(&summary_in, MAX_TURN_SUMMARY_BYTES)
    } else if !body.is_empty() {
        build_turn_summary(&body, &file_paths)
    } else if !prompt.is_empty() {
        compact_one_line(&prompt, MAX_PROMPT_SUMMARY_BYTES)
    } else if !file_paths.is_empty() {
        format!("Touched {}", file_paths.join(", "))
    } else {
        return Ok(None);
    };

    let full_body = if !prompt.is_empty() || !body.is_empty() {
        build_full_body(&prompt, &body)
    } else {
        summary.clone()
    };

    let checkout_root = if req.cwd.is_empty() {
        String::new()
    } else {
        detect_checkout_root_string(Path::new(req.cwd))
    };
    let branch = if req.cwd.is_empty() {
        String::new()
    } else {
        detect_git_branch(Path::new(req.cwd))
    };

    let mut hashes = HashMap::new();
    if !checkout_root.is_empty() {
        for f in &clean_files {
            hashes
                .entry(f.path.clone())
                .or_insert_with(|| hash_workspace_file(&checkout_root, &f.path));
        }
    }

    let files_json = serde_json::to_string(&file_paths).unwrap_or_else(|_| "[]".to_string());
    Ok(Some(PreparedTurnRequest {
        topic,
        summary,
        full_body,
        clean_files,
        file_paths,
        files_json,
        checkout_root,
        branch,
        hashes,
    }))
}

fn sanitize_file_touches(
    files: &[FileTouch],
    explicit: bool,
) -> Result<Vec<FileTouch>, TopicError> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for f in files {
        let trimmed = f.path.trim();
        if trimmed.is_empty() {
            continue;
        }
        let clean = if explicit {
            if let Some(m) = secrets::scan(trimmed) {
                return Err(TopicError::SecretBlocked {
                    field: "files".into(),
                    rule: m.rule,
                    line: m.line,
                });
            }
            trimmed.to_string()
        } else if secrets::scan(trimmed).is_some() {
            "[redacted path]".to_string()
        } else {
            trimmed.to_string()
        };
        if seen.insert(clean.clone()) {
            let op = if f.op.eq_ignore_ascii_case("edit") {
                "edit"
            } else {
                "read"
            };
            out.push(FileTouch {
                path: clean,
                op: op.to_string(),
            });
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn seed_proration_topic(store: &TopicStore) -> Result<(), Box<dyn std::error::Error>> {
        let topic = "billing-a1b2c3";
        store.upsert_state(&UpsertStateRequest {
            topic,
            slot: "goal",
            value: "Implement annual downgrade proration with 7-day grace window.",
            status: "active",
            author_session: "claude:s1",
            harness: "claude",
            cwd: "/repo",
            authority: StateAuthority::Agent,
            reason: None,
        })?;
        store.upsert_state(&UpsertStateRequest {
            topic,
            slot: "rule:paid-invoice",
            value: "Never mutate already-settled invoices; emit a credit note.",
            status: "active",
            author_session: "claude:s1",
            harness: "claude",
            cwd: "/repo",
            authority: StateAuthority::Agent,
            reason: None,
        })?;
        store.publish_turn(&PublishTurnRequest {
            topic,
            session_id: "claude:s1",
            harness: "claude",
            cwd: "/repo",
            kind: "turn",
            summary: "",
            prompt: "Investigate proration rounding edge cases",
            body: "Checked billing/proration.rs and billing/credits.rs. Proration rounds up to integer cents.",
            files: &[FileTouch {
                path: "billing/proration.rs".into(),
                op: "edit".into(),
            }],
            explicit: false,
            event_id: "",
        })?;
        Ok(())
    }

    #[test]
    fn late_entrance_receives_compacted_state_and_recalled_history()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempDir::new()?;
        let store = TopicStore::open(&tmp.path().join("kvar.db"))?;
        seed_proration_topic(&store)?;
        let subs = vec![TopicSubscription {
            topic: "billing-a1b2c3".into(),
            mode: SubscriptionMode::ReadWrite,
            view: SubscriptionView::All,
        }];

        let text = store
            .poll_for_prompt(
                &subs,
                "opencode:s2",
                "opencode",
                tmp.path().to_str().unwrap_or("/tmp"),
                "Implement webhook handler for proration credit notes",
            )?
            .ok_or("expected bootstrap text")?;
        assert!(text.contains("TOPIC billing-a1b2c3"));
        assert!(text.contains("GOAL goal"));
        assert!(text.contains("Never mutate already-settled invoices"));
        assert!(text.contains("billing/proration.rs"));
        assert!(!text.contains("HOT_FILES"));

        let second = store.poll_for_prompt(
            &subs,
            "opencode:s2",
            "opencode",
            tmp.path().to_str().unwrap_or("/tmp"),
            "Next step",
        )?;
        assert!(second.is_none());

        store.upsert_state(&UpsertStateRequest {
            topic: "billing-a1b2c3",
            slot: "decision:rounding",
            value: "Round prorated refunds up to nearest integer cent.",
            status: "active",
            author_session: "agy:s3",
            harness: "agy",
            cwd: "/repo",
            authority: StateAuthority::Agent,
            reason: None,
        })?;

        let delta = store
            .poll_for_prompt(
                &subs,
                "opencode:s2",
                "opencode",
                tmp.path().to_str().unwrap_or("/tmp"),
                "Check rounding",
            )?
            .ok_or("expected delta text")?;
        assert!(delta.contains("DELTA billing-a1b2c3"));
        assert!(delta.contains("Round prorated refunds up to nearest integer cent."));
        Ok(())
    }

    #[test]
    fn automatic_capture_redacts_secrets_while_explicit_rejects()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempDir::new()?;
        let store = TopicStore::open(&tmp.path().join("kvar.db"))?;
        let fake_token = format!("{}{}", "ghp_", "1234567890abcdefghijklmnop");

        let blocked = store.upsert_state(&UpsertStateRequest {
            topic: "app-123456",
            slot: "rule:auth",
            value: &format!("Use token {fake_token}"),
            status: "active",
            author_session: "cli",
            harness: "cli",
            cwd: "/repo",
            authority: StateAuthority::Human,
            reason: None,
        });
        assert!(matches!(blocked, Err(TopicError::SecretBlocked { .. })));

        let blocked_path = store.publish_turn(&PublishTurnRequest {
            topic: "app-123456",
            session_id: "cli",
            harness: "cli",
            cwd: "/repo",
            kind: "note",
            summary: "note",
            prompt: "",
            body: "",
            files: &[FileTouch {
                path: format!("{fake_token}.txt"),
                op: "read".into(),
            }],
            explicit: true,
            event_id: "",
        });
        assert!(matches!(
            blocked_path,
            Err(TopicError::SecretBlocked { .. })
        ));

        let entry = store
            .publish_turn(&PublishTurnRequest {
                topic: "app-123456",
                session_id: "claude:s1",
                harness: "claude",
                cwd: "/repo",
                kind: "turn",
                summary: "",
                prompt: "Check auth",
                body: &format!("Found key {fake_token} in logs"),
                files: &[],
                explicit: false,
                event_id: "",
            })?
            .ok_or("expected redacted entry")?;
        let full = store.read_entry("app-123456", entry.seq)?;
        assert!(!full.summary.contains(&fake_token));
        assert!(full.body.unwrap_or_default().contains("[redacted secret]"));
        Ok(())
    }

    #[test]
    fn lossless_oldest_first_delta_drains_all_entries_without_skipping()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempDir::new()?;
        let store = TopicStore::open(&tmp.path().join("kvar.db"))?;
        let topic = "burst-123456";
        let subs = vec![TopicSubscription {
            topic: topic.into(),
            mode: SubscriptionMode::ReadWrite,
            view: SubscriptionView::All,
        }];

        store.upsert_state(&UpsertStateRequest {
            topic,
            slot: "goal",
            value: "Drain all unseen turns without skipping.",
            status: "active",
            author_session: "claude:s1",
            harness: "claude",
            cwd: "/repo",
            authority: StateAuthority::Agent,
            reason: None,
        })?;
        let _ = store.poll_for_prompt(&subs, "opencode:s2", "opencode", "/tmp", "start")?;

        for i in 1..=25 {
            store.publish_turn(&PublishTurnRequest {
                topic,
                session_id: "claude:s1",
                harness: "claude",
                cwd: "/repo",
                kind: "turn",
                summary: &format!("Ordered event #{i} for billing reconciliation verification."),
                prompt: "",
                body: "",
                files: &[],
                explicit: true,
                event_id: "",
            })?;
        }

        let mut seen = Vec::new();
        for _ in 0..10 {
            let Some(delta) =
                store.poll_for_prompt(&subs, "opencode:s2", "opencode", "/tmp", "next")?
            else {
                break;
            };
            for i in 1..=25 {
                if delta.contains(&format!("Ordered event #{i} ")) {
                    seen.push(i);
                }
            }
        }
        assert_eq!(seen, (1..=25).collect::<Vec<_>>());
        Ok(())
    }
}
