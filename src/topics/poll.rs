use std::collections::{HashMap, HashSet};

use rusqlite::{Connection, OptionalExtension, params};

use super::render::{
    append_challenges_section, append_conflicts_section, append_drift_section,
    append_invalidated_section, append_new_state_section, render_bootstrap_markdown,
    render_delta_budgeted,
};
use super::resolve::normalize_topic;
use super::store::{
    FileHashResult, current_max_seq, load_active_siblings_tx, load_active_state_tx,
    load_recent_turns_tx, load_single_state_slot_tx, load_unseen_entries_tx,
    load_unseen_state_keys_tx, search_entries_tx,
};
use super::{
    ACTIVE_EDIT_WINDOW_SECS, BootstrapPacket, DEFAULT_RECALL_HITS, DEFAULT_RECENT_TURNS,
    FileConflict, MAX_COMMIT_GUARD_PATHS, MAX_DELTA_ENTRIES, SessionPresence, StateSlot,
    SubscriptionView, TopicEntry, TopicError, TopicSubscription,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum GuardKind {
    Edit,
    Commit,
}

impl GuardKind {
    const fn title(self) -> &'static str {
        match self {
            Self::Edit => "PRE-EDIT GUARD",
            Self::Commit => "PRE-COMMIT GUARD",
        }
    }

    const fn action(self) -> &'static str {
        match self {
            Self::Edit => "editing",
            Self::Commit => "committing",
        }
    }
}

pub(super) struct PollContext<'a> {
    pub(super) session_id: &'a str,
    pub(super) harness: &'a str,
    pub(super) cwd: &'a str,
    pub(super) checkout_root: &'a str,
    pub(super) branch: &'a str,
    pub(super) user_prompt: &'a str,
    pub(super) now: i64,
}

pub(super) struct PromptCommit {
    pub(super) topic: String,
    pub(super) cursor_key: String,
    pub(super) last_seen_seq: i64,
    pub(super) bootstrapped: bool,
    pub(super) conflict_acks: Vec<(String, i64)>,
}

pub(super) enum SingleTopicPlan {
    None(Option<PromptCommit>),
    Bootstrap(String, PromptCommit),
    Delta(String, PromptCommit),
}

#[derive(Debug, Clone)]
pub(super) struct InvalidatedSlot {
    pub(super) slot_key: String,
    pub(super) status: String,
    pub(super) author: String,
    pub(super) authority: String,
    pub(super) reason: String,
    pub(super) new_seq: i64,
    pub(super) prev_seq: i64,
    pub(super) now_value: String,
    pub(super) was_value: String,
}

#[derive(Debug, Clone)]
pub(super) struct ChallengeNotice {
    pub(super) slot_key: String,
    pub(super) human_value: String,
    pub(super) human_status: String,
    pub(super) proposed_value: String,
    pub(super) proposed_status: String,
    pub(super) author: String,
    pub(super) reason: String,
    pub(super) seq: i64,
}

#[derive(Debug, Clone)]
pub(super) struct DriftWarning {
    pub(super) path: String,
    pub(super) message: String,
}

pub(super) struct DriftCommit {
    pub(super) path: String,
    pub(super) old_hash: String,
    pub(super) old_state: String,
    pub(super) new_hash: String,
    pub(super) new_state: String,
}

#[derive(Debug, Clone)]
pub(super) enum DeltaItem {
    Invalidated(InvalidatedSlot),
    Challenge(ChallengeNotice),
    NewState(StateSlot),
    Turn(TopicEntry),
}

impl DeltaItem {
    pub(super) const fn seq(&self) -> i64 {
        match self {
            Self::Invalidated(v) => v.new_seq,
            Self::Challenge(v) => v.seq,
            Self::NewState(v) => v.updated_seq,
            Self::Turn(v) => v.seq,
        }
    }
}

/// A delta item paired with the unseen log entry it covers.
/// The cursor advances by `source_seq`; the item shows the slot's current value, which may be newer.
pub(super) struct SourcedDeltaItem {
    pub(super) source_seq: i64,
    pub(super) item: DeltaItem,
}

pub(super) struct DeltaPlan {
    pub(super) topic: String,
    pub(super) view: SubscriptionView,
    pub(super) from_seq: i64,
    pub(super) to_seq: i64,
    pub(super) conflicts: Vec<FileConflict>,
    pub(super) items: Vec<SourcedDeltaItem>,
    pub(super) has_more_unfetched: bool,
    pub(super) active_siblings: Vec<SessionPresence>,
}

pub(super) fn plan_single_topic_tx(
    conn: &Connection,
    sub: &TopicSubscription,
    ctx: &PollContext<'_>,
    delta_budget: usize,
) -> Result<SingleTopicPlan, TopicError> {
    let Ok(topic) = normalize_topic(&sub.topic) else {
        return Ok(SingleTopicPlan::None(None));
    };
    let topic_status: Option<String> = conn
        .query_row(
            "SELECT status FROM topics WHERE name = ?1",
            params![topic],
            |r| r.get(0),
        )
        .optional()?;
    if topic_status.as_deref() != Some("active") {
        return Ok(SingleTopicPlan::None(None));
    }

    let cursor = load_cursor_tx(conn, ctx.session_id, &topic, sub.view)?;
    let latest_seq = current_max_seq(conn, &topic)?;

    if !cursor.bootstrapped {
        return plan_bootstrap_tx(conn, &topic, sub, ctx, latest_seq);
    }
    plan_delta_tx(
        conn,
        &topic,
        sub.view,
        ctx,
        cursor.last_seen_seq,
        latest_seq,
        delta_budget,
    )
}

struct Cursor {
    last_seen_seq: i64,
    last_pre_edit_seq: i64,
    bootstrapped: bool,
}

/// The rules view also counts what the session saw in the full topic, so entering a worktree repeats nothing.
/// The full view ignores the rules cursor, which says nothing about decisions and turns.
fn load_cursor_tx(
    conn: &Connection,
    session_id: &str,
    topic: &str,
    view: SubscriptionView,
) -> Result<Cursor, rusqlite::Error> {
    conn.query_row(
        "SELECT COALESCE(MAX(last_seen_seq), 0), COALESCE(MAX(last_pre_edit_seq), 0), COALESCE(MAX(bootstrapped), 0)
         FROM topic_sessions
         WHERE session_id = ?1 AND (topic = ?2 OR (?3 AND topic = ?4))",
        params![
            session_id,
            view.cursor_key(topic),
            view.rules_only(),
            topic
        ],
        |r| {
            Ok(Cursor {
                last_seen_seq: r.get(0)?,
                last_pre_edit_seq: r.get(1)?,
                bootstrapped: r.get(2)?,
            })
        },
    )
}

/// Rules that ended since this session saw them, in a worktree or a guard. A bootstrap lists only active slots.
fn render_ended_rules_tx(
    conn: &Connection,
    topic: &str,
    session_id: &str,
) -> Result<String, TopicError> {
    let view = SubscriptionView::Rules;
    let seen = load_cursor_tx(conn, session_id, topic, view)?;
    let cursor_seq = seen.last_seen_seq.max(seen.last_pre_edit_seq);
    if cursor_seq == 0 {
        return Ok(String::new());
    }
    let mut invalidated = Vec::new();
    let mut updates = Vec::new();
    for key in load_unseen_state_keys_tx(conn, topic, view, cursor_seq, session_id)? {
        match classify_slot_change_tx(conn, topic, &key, cursor_seq, false)? {
            Some(DeltaItem::Invalidated(inv)) if inv.status != "active" => invalidated.push(inv),
            Some(DeltaItem::NewState(slot)) if slot.status != "active" => updates.push(slot),
            _ => {}
        }
    }
    let mut out = String::new();
    append_invalidated_section(&mut out, &invalidated);
    append_new_state_section(&mut out, &updates);
    Ok(out)
}

fn plan_bootstrap_tx(
    conn: &Connection,
    topic: &str,
    sub: &TopicSubscription,
    ctx: &PollContext<'_>,
    latest_seq: i64,
) -> Result<SingleTopicPlan, TopicError> {
    let packet = build_bootstrap_packet_tx(
        conn,
        topic,
        sub.view,
        ctx.session_id,
        ctx.checkout_root,
        ctx.user_prompt,
        ctx.now,
    )?;
    let ended_rules = render_ended_rules_tx(conn, topic, ctx.session_id)?;
    let acks = conflict_acks(&packet.conflicts);
    let commit = PromptCommit {
        topic: topic.to_string(),
        cursor_key: sub.view.cursor_key(topic),
        last_seen_seq: latest_seq,
        bootstrapped: true,
        conflict_acks: acks,
    };
    let has_signal = !packet.conflicts.is_empty()
        || !packet.state.is_empty()
        || !packet.active_siblings.is_empty()
        || !packet.recent_entries.is_empty()
        || !packet.recalled_entries.is_empty()
        || !ended_rules.is_empty();
    if has_signal {
        let mut rendered = render_bootstrap_markdown(&packet, sub.mode, sub.view, ctx.now);
        if !ended_rules.is_empty() {
            rendered.push('\n');
            rendered.push_str(ended_rules.trim_end());
        }
        return Ok(SingleTopicPlan::Bootstrap(rendered, commit));
    }
    Ok(SingleTopicPlan::None(Some(commit)))
}

fn plan_delta_tx(
    conn: &Connection,
    topic: &str,
    view: SubscriptionView,
    ctx: &PollContext<'_>,
    last_seen_seq: i64,
    latest_seq: i64,
    delta_budget: usize,
) -> Result<SingleTopicPlan, TopicError> {
    if delta_budget == 0 {
        return Ok(SingleTopicPlan::None(None));
    }
    let conflicts = detect_conflicts_tx(conn, topic, ctx.session_id, ctx.checkout_root, ctx.now)?;
    let fetched = load_unseen_entries_tx(
        conn,
        topic,
        view,
        last_seen_seq,
        ctx.session_id,
        MAX_DELTA_ENTRIES + 1,
    )?;
    let has_more_unfetched = fetched.len() > MAX_DELTA_ENTRIES;
    let window = if has_more_unfetched {
        &fetched[..MAX_DELTA_ENTRIES]
    } else {
        &fetched[..]
    };

    if window.is_empty() && conflicts.is_empty() {
        let commit = PromptCommit {
            topic: topic.to_string(),
            cursor_key: view.cursor_key(topic),
            last_seen_seq: latest_seq,
            bootstrapped: true,
            conflict_acks: Vec::new(),
        };
        return Ok(SingleTopicPlan::None(Some(commit)));
    }

    let items = build_ordered_delta_items_tx(conn, topic, last_seen_seq, window)?;
    if items.is_empty() && conflicts.is_empty() {
        let adv = if has_more_unfetched {
            window.last().map_or(last_seen_seq, |e| e.seq)
        } else {
            latest_seq
        };
        let commit = PromptCommit {
            topic: topic.to_string(),
            cursor_key: view.cursor_key(topic),
            last_seen_seq: adv,
            bootstrapped: true,
            conflict_acks: Vec::new(),
        };
        return Ok(SingleTopicPlan::None(Some(commit)));
    }

    let active_siblings = if view.rules_only() {
        Vec::new()
    } else {
        load_active_siblings_tx(conn, topic, ctx.session_id, ctx.now)?
    };
    let to_seq = if has_more_unfetched {
        window.last().map_or(last_seen_seq, |e| e.seq)
    } else {
        latest_seq
    };
    let acks = conflict_acks(&conflicts);
    let plan = DeltaPlan {
        topic: topic.to_string(),
        view,
        from_seq: last_seen_seq,
        to_seq,
        conflicts,
        items,
        has_more_unfetched,
        active_siblings,
    };
    let Some((rendered, delivered_seq)) = render_delta_budgeted(&plan, delta_budget, ctx.now)
    else {
        return Ok(SingleTopicPlan::None(None));
    };
    let commit = PromptCommit {
        topic: topic.to_string(),
        cursor_key: view.cursor_key(topic),
        last_seen_seq: delivered_seq,
        bootstrapped: true,
        conflict_acks: acks,
    };
    Ok(SingleTopicPlan::Delta(rendered, commit))
}

fn build_ordered_delta_items_tx(
    conn: &Connection,
    topic: &str,
    from_seq: i64,
    window: &[TopicEntry],
) -> Result<Vec<SourcedDeltaItem>, TopicError> {
    let mut last_idx_by_slot: HashMap<&str, usize> = HashMap::new();
    for (idx, entry) in window.iter().enumerate() {
        if (entry.kind == "state" || entry.kind == "challenge") && !entry.slot_key.is_empty() {
            last_idx_by_slot.insert(entry.slot_key.as_str(), idx);
        }
    }

    let mut items = Vec::with_capacity(window.len());
    for (idx, entry) in window.iter().enumerate() {
        if entry.kind == "turn" || entry.kind == "note" {
            items.push(SourcedDeltaItem {
                source_seq: entry.seq,
                item: DeltaItem::Turn(entry.clone()),
            });
            continue;
        }
        if entry.slot_key.is_empty() {
            continue;
        }
        if last_idx_by_slot.get(entry.slot_key.as_str()).copied() != Some(idx) {
            continue;
        }
        if let Some(item) = classify_slot_change_tx(conn, topic, &entry.slot_key, from_seq, false)?
        {
            items.push(SourcedDeltaItem {
                source_seq: entry.seq,
                item,
            });
        }
    }
    Ok(items)
}

fn classify_slot_change_tx(
    conn: &Connection,
    topic: &str,
    slot_key: &str,
    cursor_seq: i64,
    high_severity_only: bool,
) -> Result<Option<DeltaItem>, TopicError> {
    let Some(slot) = load_single_state_slot_tx(conn, topic, slot_key)? else {
        return Ok(None);
    };
    if high_severity_only && !matches!(slot.kind.as_str(), "rule" | "decision" | "blocked" | "goal")
    {
        return Ok(None);
    }
    if slot.challenged && slot.challenge_seq > cursor_seq {
        return Ok(Some(DeltaItem::Challenge(ChallengeNotice {
            slot_key: slot.slot_key,
            human_value: slot.value,
            human_status: slot.status,
            proposed_value: slot.challenge,
            proposed_status: slot.challenge_status,
            author: slot.challenge_author,
            reason: slot.challenge_reason,
            seq: slot.challenge_seq,
        })));
    }
    if slot.updated_seq <= cursor_seq {
        return Ok(None);
    }
    if slot.prev_seq > 0 && slot.prev_seq <= cursor_seq {
        let was_value = lookup_prior_slot_value_tx(conn, topic, slot.prev_seq)?;
        return Ok(Some(DeltaItem::Invalidated(InvalidatedSlot {
            slot_key: slot.slot_key,
            status: slot.status,
            author: slot.author,
            authority: slot.authority,
            reason: slot.reason,
            new_seq: slot.updated_seq,
            prev_seq: slot.prev_seq,
            now_value: slot.value,
            was_value,
        })));
    }
    Ok(Some(DeltaItem::NewState(slot)))
}

pub(super) fn commit_prompt_commits_tx(
    tx: &Connection,
    ctx: &PollContext<'_>,
    commits: &[PromptCommit],
) -> Result<(), TopicError> {
    for c in commits {
        let boot = i64::from(c.bootstrapped);
        tx.execute(
            "INSERT INTO topic_sessions
                (session_id, topic, harness, cwd, branch, last_seen_seq, bootstrapped, last_activity, last_active_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, '', ?8)
             ON CONFLICT(session_id, topic) DO UPDATE SET
                harness = excluded.harness,
                cwd = CASE WHEN excluded.cwd != '' THEN excluded.cwd ELSE topic_sessions.cwd END,
                branch = CASE WHEN excluded.branch != '' THEN excluded.branch ELSE topic_sessions.branch END,
                last_seen_seq = MAX(topic_sessions.last_seen_seq, excluded.last_seen_seq),
                bootstrapped = MAX(topic_sessions.bootstrapped, excluded.bootstrapped),
                last_active_at = excluded.last_active_at",
            params![
                ctx.session_id,
                c.cursor_key,
                ctx.harness,
                ctx.cwd,
                ctx.branch,
                c.last_seen_seq,
                boot,
                ctx.now
            ],
        )?;
        upsert_conflict_acks_tx(
            tx,
            ctx.session_id,
            &c.topic,
            ctx.checkout_root,
            &c.conflict_acks,
        )?;
    }
    Ok(())
}

pub(super) struct PreEditPending {
    pub(super) topic: String,
    pub(super) cursor_key: String,
    pub(super) conflict_acks: Vec<(String, i64)>,
    pub(super) new_pre_edit_seq: i64,
    pub(super) drift_commits: Vec<DriftCommit>,
    pub(super) rendered: String,
}

pub(super) fn scan_pre_edit_topic(
    conn: &Connection,
    sub: &TopicSubscription,
    sess: &PreEditSession<'_>,
    guard: GuardKind,
    guard_paths: &[String],
    precomputed_hashes: &HashMap<String, FileHashResult>,
) -> Result<Option<PreEditPending>, TopicError> {
    let (session_id, checkout_root, now) = (sess.session_id, sess.checkout_root, sess.now);
    let Ok(topic) = normalize_topic(&sub.topic) else {
        return Ok(None);
    };
    let active: Option<String> = conn
        .query_row(
            "SELECT status FROM topics WHERE name = ?1",
            params![topic],
            |r| r.get(0),
        )
        .optional()?;
    if active.as_deref() != Some("active") {
        return Ok(None);
    }
    let cursor = load_cursor_tx(conn, session_id, &topic, sub.view)?;
    let warn_cursor = cursor.last_seen_seq.max(cursor.last_pre_edit_seq);

    let commit_paths;
    let edit_paths = match guard {
        GuardKind::Edit => guard_paths,
        GuardKind::Commit => {
            commit_paths =
                with_session_edited_paths_tx(conn, &topic, session_id, checkout_root, guard_paths)?;
            commit_paths.as_slice()
        }
    };

    let conflicts =
        detect_pre_edit_conflicts_tx(conn, &topic, session_id, checkout_root, edit_paths, now)?;
    let conflict_paths: HashSet<&str> = conflicts.iter().map(|c| c.path.as_str()).collect();
    let (drift_warnings, drift_commits) = detect_pre_edit_drift_readonly(
        conn,
        &topic,
        session_id,
        checkout_root,
        edit_paths,
        &conflict_paths,
        precomputed_hashes,
    )?;

    let changed_keys = load_unseen_state_keys_tx(conn, &topic, sub.view, warn_cursor, session_id)?;
    let mut invalidated = Vec::new();
    let mut challenges = Vec::new();
    let mut high_updates = Vec::new();
    let mut max_state_seq = warn_cursor;
    for key in &changed_keys {
        if let Some(item) = classify_slot_change_tx(conn, &topic, key, warn_cursor, true)? {
            max_state_seq = max_state_seq.max(item.seq());
            match item {
                DeltaItem::Invalidated(inv) => invalidated.push(inv),
                DeltaItem::Challenge(ch) => challenges.push(ch),
                DeltaItem::NewState(slot) => high_updates.push(slot),
                DeltaItem::Turn(_) => {}
            }
        }
    }

    if conflicts.is_empty()
        && drift_warnings.is_empty()
        && invalidated.is_empty()
        && challenges.is_empty()
        && high_updates.is_empty()
    {
        return Ok(None);
    }

    let mut out = format!("{} ({topic})", guard.title());
    append_conflicts_section(&mut out, &conflicts, now, guard.action());
    append_drift_section(&mut out, &drift_warnings);
    append_invalidated_section(&mut out, &invalidated);
    append_challenges_section(&mut out, &challenges);
    append_new_state_section(&mut out, &high_updates);

    Ok(Some(PreEditPending {
        cursor_key: sub.view.cursor_key(&topic),
        topic,
        conflict_acks: conflict_acks(&conflicts),
        new_pre_edit_seq: max_state_seq,
        drift_commits,
        rendered: out,
    }))
}

pub(super) struct PreEditSession<'a> {
    pub(super) session_id: &'a str,
    pub(super) harness: &'a str,
    pub(super) cwd: &'a str,
    pub(super) checkout_root: &'a str,
    pub(super) branch: &'a str,
    pub(super) now: i64,
}

pub(super) fn commit_pre_edit_pending_tx(
    tx: &Connection,
    sess: &PreEditSession<'_>,
    pending: &[PreEditPending],
) -> Result<(), TopicError> {
    for p in pending {
        for drift in &p.drift_commits {
            tx.execute(
                "UPDATE topic_session_files
                 SET content_hash = ?1, content_state = ?2
                 WHERE session_id = ?3 AND topic = ?4 AND checkout_root = ?5
                   AND path = ?6 AND content_hash = ?7 AND content_state = ?8",
                params![
                    drift.new_hash,
                    drift.new_state,
                    sess.session_id,
                    p.topic,
                    sess.checkout_root,
                    drift.path,
                    drift.old_hash,
                    drift.old_state
                ],
            )?;
        }
        upsert_conflict_acks_tx(
            tx,
            sess.session_id,
            &p.topic,
            sess.checkout_root,
            &p.conflict_acks,
        )?;
        tx.execute(
            "INSERT INTO topic_sessions
                (session_id, topic, harness, cwd, branch, last_seen_seq, bootstrapped, last_activity, last_active_at, last_pre_edit_seq)
             VALUES (?1, ?2, ?3, ?4, ?5, 0, 0, '', ?6, ?7)
             ON CONFLICT(session_id, topic) DO UPDATE SET
                last_pre_edit_seq = MAX(topic_sessions.last_pre_edit_seq, excluded.last_pre_edit_seq),
                last_active_at = excluded.last_active_at",
            params![
                sess.session_id,
                p.cursor_key,
                sess.harness,
                sess.cwd,
                sess.branch,
                sess.now,
                p.new_pre_edit_seq
            ],
        )?;
    }
    Ok(())
}

fn upsert_conflict_acks_tx(
    tx: &Connection,
    session_id: &str,
    topic: &str,
    checkout_root: &str,
    acks: &[(String, i64)],
) -> Result<(), rusqlite::Error> {
    for (path, ver) in acks {
        tx.execute(
            "INSERT INTO topic_conflict_acks
                (session_id, topic, checkout_root, path, acked_edit_version)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(session_id, topic, checkout_root, path) DO UPDATE SET
                acked_edit_version = MAX(topic_conflict_acks.acked_edit_version, excluded.acked_edit_version)",
            params![session_id, topic, checkout_root, path, ver],
        )?;
    }
    Ok(())
}

fn conflict_acks(conflicts: &[FileConflict]) -> Vec<(String, i64)> {
    let mut by_path: HashMap<String, i64> = HashMap::new();
    for c in conflicts {
        by_path
            .entry(c.path.clone())
            .and_modify(|v| *v = (*v).max(c.edit_version))
            .or_insert(c.edit_version);
    }
    by_path.into_iter().collect()
}

fn detect_pre_edit_drift_readonly(
    conn: &Connection,
    topic: &str,
    session_id: &str,
    checkout_root: &str,
    edit_paths: &[String],
    skip_paths: &HashSet<&str>,
    precomputed_hashes: &HashMap<String, FileHashResult>,
) -> Result<(Vec<DriftWarning>, Vec<DriftCommit>), rusqlite::Error> {
    let mut warnings = Vec::new();
    let mut commits = Vec::new();
    let mut stmt = conn.prepare(
        "SELECT content_hash, content_state FROM topic_session_files
         WHERE session_id = ?1 AND topic = ?2 AND checkout_root = ?3 AND path = ?4",
    )?;
    for path in edit_paths {
        if skip_paths.contains(path.as_str()) {
            continue;
        }
        let stored: Option<(String, String)> = stmt
            .query_row(params![session_id, topic, checkout_root, path], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .optional()?;
        let Some((old_hash, old_state)) = stored else {
            continue;
        };
        if old_state != "ok" || old_hash.is_empty() {
            continue;
        }
        let Some(cur) = precomputed_hashes.get(path) else {
            continue;
        };
        if cur.state == "ok" && !cur.hash.is_empty() && cur.hash != old_hash {
            warnings.push(DriftWarning {
                path: path.clone(),
                message: format!(
                    "file content changed on disk since you last read or edited it. Read {path} before editing."
                ),
            });
            commits.push(DriftCommit {
                path: path.clone(),
                old_hash,
                old_state,
                new_hash: cur.hash.clone(),
                new_state: cur.state.to_string(),
            });
        } else if cur.state == "missing" {
            warnings.push(DriftWarning {
                path: path.clone(),
                message: format!(
                    "file was deleted on disk since you last read or edited it. Verify {path} before writing."
                ),
            });
            commits.push(DriftCommit {
                path: path.clone(),
                old_hash,
                old_state,
                new_hash: String::new(),
                new_state: cur.state.to_string(),
            });
        }
    }
    Ok((warnings, commits))
}

fn with_session_edited_paths_tx(
    conn: &Connection,
    topic: &str,
    session_id: &str,
    checkout_root: &str,
    staged_paths: &[String],
) -> Result<Vec<String>, rusqlite::Error> {
    let cap = i64::try_from(MAX_COMMIT_GUARD_PATHS).unwrap_or(256);
    let mut stmt = conn.prepare(
        "SELECT path FROM topic_session_files
         WHERE session_id = ?1 AND topic = ?2 AND checkout_root = ?3 AND edit_version > 0
         ORDER BY last_edit_at DESC
         LIMIT ?4",
    )?;
    let own_edits = stmt
        .query_map(params![session_id, topic, checkout_root, cap], |r| {
            r.get::<_, String>(0)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let mut seen = HashSet::new();
    Ok(staged_paths
        .iter()
        .cloned()
        .chain(own_edits)
        .filter(|p| seen.insert(p.clone()))
        .take(MAX_COMMIT_GUARD_PATHS)
        .collect())
}

fn detect_pre_edit_conflicts_tx(
    conn: &Connection,
    topic: &str,
    session_id: &str,
    checkout_root: &str,
    edit_paths: &[String],
    now: i64,
) -> Result<Vec<FileConflict>, rusqlite::Error> {
    let cutoff = now - ACTIVE_EDIT_WINDOW_SECS;
    let mut conflicts = Vec::new();
    let mut stmt = conn.prepare(
        "SELECT o.session_id, o.last_edit_at, o.edit_version
         FROM topic_session_files o
         LEFT JOIN topic_conflict_acks a
           ON a.session_id = ?4
          AND a.topic = o.topic
          AND a.checkout_root = o.checkout_root
          AND a.path = o.path
         WHERE o.topic = ?1
           AND o.checkout_root = ?2
           AND o.path = ?3
           AND o.session_id != ?4
           AND o.last_edit_at >= ?5
           AND o.edit_version > COALESCE(a.acked_edit_version, 0)
         ORDER BY o.edit_version DESC
         LIMIT 1",
    )?;
    for path in edit_paths {
        let hit: Option<(String, i64, i64)> = stmt
            .query_row(
                params![topic, checkout_root, path, session_id, cutoff],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        if let Some((other_session, other_updated_at, edit_version)) = hit {
            conflicts.push(FileConflict {
                path: path.clone(),
                other_session,
                other_updated_at,
                edit_version,
            });
        }
    }
    Ok(conflicts)
}

fn detect_conflicts_tx(
    conn: &Connection,
    topic: &str,
    session_id: &str,
    checkout_root: &str,
    now: i64,
) -> Result<Vec<FileConflict>, rusqlite::Error> {
    let cutoff = now - ACTIVE_EDIT_WINDOW_SECS;
    let mut stmt = conn.prepare(
        "SELECT me.path, other.session_id, other.last_edit_at, other.edit_version
         FROM topic_session_files me
         JOIN topic_session_files other
           ON other.topic = me.topic
          AND other.checkout_root = me.checkout_root
          AND other.path = me.path
          AND other.session_id != me.session_id
          AND other.last_edit_at >= ?4
         LEFT JOIN topic_conflict_acks a
           ON a.session_id = me.session_id
          AND a.topic = me.topic
          AND a.checkout_root = me.checkout_root
          AND a.path = me.path
         WHERE me.topic = ?1
           AND me.session_id = ?2
           AND me.checkout_root = ?3
           AND MAX(me.last_read_at, me.last_edit_at) >= ?4
           AND other.edit_version > COALESCE(a.acked_edit_version, 0)
           AND other.edit_version > me.edit_version
         ORDER BY other.edit_version DESC
         LIMIT 6",
    )?;
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    let rows = stmt.query_map(params![topic, session_id, checkout_root, cutoff], |r| {
        Ok(FileConflict {
            path: r.get(0)?,
            other_session: r.get(1)?,
            other_updated_at: r.get(2)?,
            edit_version: r.get(3)?,
        })
    })?;
    for row in rows {
        let c = row?;
        if seen.insert(c.path.clone()) {
            out.push(c);
        }
    }
    Ok(out)
}

fn lookup_prior_slot_value_tx(
    conn: &Connection,
    topic: &str,
    prev_seq: i64,
) -> Result<String, rusqlite::Error> {
    let body: Option<String> = conn
        .query_row(
            "SELECT body FROM topic_entries WHERE topic = ?1 AND seq = ?2",
            params![topic, prev_seq],
            |r| r.get(0),
        )
        .optional()?;
    Ok(body
        .and_then(|b| b.lines().next().map(ToString::to_string))
        .unwrap_or_default())
}

pub(super) fn build_bootstrap_packet_tx(
    conn: &Connection,
    topic: &str,
    view: SubscriptionView,
    self_session: &str,
    checkout_root: &str,
    user_prompt: &str,
    now: i64,
) -> Result<BootstrapPacket, TopicError> {
    let latest_seq = current_max_seq(conn, topic)?;
    let state = load_active_state_tx(conn, topic, view)?;
    if view.rules_only() {
        return Ok(BootstrapPacket {
            topic: topic.to_string(),
            latest_seq,
            conflicts: Vec::new(),
            state,
            active_siblings: Vec::new(),
            recent_entries: Vec::new(),
            recalled_entries: Vec::new(),
        });
    }
    let conflicts = if self_session.is_empty() || checkout_root.is_empty() {
        Vec::new()
    } else {
        detect_conflicts_tx(conn, topic, self_session, checkout_root, now)?
    };
    let active_siblings = load_active_siblings_tx(conn, topic, self_session, now)?;
    let recent_entries = load_recent_turns_tx(conn, topic, DEFAULT_RECENT_TURNS)?;
    let recent_seqs: HashSet<i64> = recent_entries.iter().map(|e| e.seq).collect();
    let recalled_entries = if user_prompt.trim().is_empty() {
        Vec::new()
    } else {
        search_entries_tx(conn, Some(topic), user_prompt, DEFAULT_RECALL_HITS + 3)?
            .into_iter()
            .filter(|h| !recent_seqs.contains(&h.seq))
            .take(DEFAULT_RECALL_HITS)
            .collect()
    };

    Ok(BootstrapPacket {
        topic: topic.to_string(),
        latest_seq,
        conflicts,
        state,
        active_siblings,
        recent_entries,
        recalled_entries,
    })
}
