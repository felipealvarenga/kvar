use std::collections::HashSet;
use std::fmt::Write as _;

use rusqlite::{Connection, OptionalExtension, params};

use super::render::{
    append_conflicts_section, append_invalidated_section, append_new_state_section,
    render_bootstrap_markdown, render_delta_budgeted,
};
use super::resolve::normalize_topic;
use super::store::{
    current_max_seq, hash_workspace_file, load_active_siblings_tx, load_active_state_tx,
    load_hot_files_tx, load_recent_turns_tx, load_single_state_slot_tx,
    load_unseen_recent_turns_tx, load_unseen_state_keys_tx, search_entries_tx,
};
use super::{
    ACTIVE_EDIT_WINDOW_SECS, ACTIVE_SIBLING_WINDOW_SECS, BootstrapPacket, DEFAULT_RECALL_HITS,
    FileConflict, SessionPresence, StateSlot, SubscriptionMode, TopicEntry, TopicError,
    TopicSubscription,
};

pub(super) struct PollContext<'a> {
    pub(super) session_id: &'a str,
    pub(super) harness: &'a str,
    pub(super) cwd: &'a str,
    pub(super) user_prompt: &'a str,
    pub(super) delta_budget: usize,
    pub(super) now: i64,
}

pub(super) enum SingleTopicPoll {
    None,
    Bootstrap(String),
    Delta(String),
}

pub(super) struct InvalidatedSlot {
    pub(super) slot_key: String,
    pub(super) kind: String,
    pub(super) status: String,
    pub(super) author: String,
    pub(super) authority: String,
    pub(super) reason: String,
    pub(super) new_seq: i64,
    pub(super) prev_seq: i64,
    pub(super) now_value: String,
    pub(super) was_value: String,
}

pub(super) struct ChallengeNotice {
    pub(super) slot_key: String,
    pub(super) human_value: String,
    pub(super) proposed_value: String,
    pub(super) author: String,
    pub(super) reason: String,
    pub(super) seq: i64,
}

pub(super) struct DeltaPacket {
    pub(super) topic: String,
    pub(super) from_seq: i64,
    pub(super) to_seq: i64,
    pub(super) conflicts: Vec<FileConflict>,
    pub(super) invalidated: Vec<InvalidatedSlot>,
    pub(super) challenges: Vec<ChallengeNotice>,
    pub(super) new_state: Vec<StateSlot>,
    pub(super) active_siblings: Vec<SessionPresence>,
    pub(super) turn_entries: Vec<TopicEntry>,
    pub(super) omitted_turns: usize,
}

pub(super) fn poll_single_topic_tx(
    tx: &Connection,
    sub: &TopicSubscription,
    ctx: &PollContext<'_>,
) -> Result<SingleTopicPoll, TopicError> {
    let Ok(topic) = normalize_topic(&sub.topic) else {
        return Ok(SingleTopicPoll::None);
    };
    let topic_status: Option<String> = tx
        .query_row(
            "SELECT status FROM topics WHERE name = ?1",
            params![topic],
            |r| r.get(0),
        )
        .optional()?;
    if topic_status.as_deref() != Some("active") {
        return Ok(SingleTopicPoll::None);
    }

    let session_row: Option<(i64, i64, i64)> = tx
        .query_row(
            "SELECT last_seen_seq, bootstrapped, last_conflict_ts FROM topic_sessions
             WHERE session_id = ?1 AND topic = ?2",
            params![ctx.session_id, topic],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let (last_seen_seq, bootstrapped, last_conflict_ts) = session_row.unwrap_or((0, 0, 0));
    let latest_seq = current_max_seq(tx, &topic)?;

    if bootstrapped == 0 {
        return poll_bootstrap_tx(tx, &topic, sub.mode, ctx, latest_seq, last_conflict_ts);
    }
    poll_delta_tx(tx, &topic, ctx, last_seen_seq, latest_seq, last_conflict_ts)
}

fn poll_bootstrap_tx(
    tx: &Connection,
    topic: &str,
    mode: SubscriptionMode,
    ctx: &PollContext<'_>,
    latest_seq: i64,
    last_conflict_ts: i64,
) -> Result<SingleTopicPoll, TopicError> {
    let packet = build_bootstrap_packet_tx(tx, topic, ctx.session_id, ctx.user_prompt, ctx.now)?;
    let conflict_ts = max_conflict_ts(&packet.conflicts, last_conflict_ts);
    tx.execute(
        "INSERT INTO topic_sessions
            (session_id, topic, harness, cwd, last_seen_seq, bootstrapped, last_activity, last_active_at, last_conflict_ts)
         VALUES (?1, ?2, ?3, ?4, ?5, 1, '', ?6, ?7)
         ON CONFLICT(session_id, topic) DO UPDATE SET
            harness = excluded.harness,
            cwd = excluded.cwd,
            last_seen_seq = MAX(topic_sessions.last_seen_seq, excluded.last_seen_seq),
            bootstrapped = 1,
            last_active_at = excluded.last_active_at,
            last_conflict_ts = MAX(topic_sessions.last_conflict_ts, excluded.last_conflict_ts)",
        params![
            ctx.session_id,
            topic,
            ctx.harness,
            ctx.cwd,
            latest_seq,
            ctx.now,
            conflict_ts
        ],
    )?;
    let has_signal = !packet.conflicts.is_empty()
        || !packet.state.is_empty()
        || !packet.hot_files.is_empty()
        || !packet.active_siblings.is_empty()
        || !packet.recent_entries.is_empty()
        || !packet.recalled_entries.is_empty();
    if has_signal {
        return Ok(SingleTopicPoll::Bootstrap(render_bootstrap_markdown(
            &packet, mode, ctx.now,
        )));
    }
    Ok(SingleTopicPoll::None)
}

fn poll_delta_tx(
    tx: &Connection,
    topic: &str,
    ctx: &PollContext<'_>,
    last_seen_seq: i64,
    latest_seq: i64,
    last_conflict_ts: i64,
) -> Result<SingleTopicPoll, TopicError> {
    let changed_keys = load_unseen_state_keys_tx(tx, topic, last_seen_seq, ctx.session_id)?;
    let (total_unseen_turns, recent_unseen_turns) =
        load_unseen_recent_turns_tx(tx, topic, last_seen_seq, ctx.session_id, 4)?;
    let all_conflicts = detect_conflicts_tx(tx, topic, ctx.session_id, ctx.now)?;
    let fresh_conflicts: Vec<FileConflict> = all_conflicts
        .into_iter()
        .filter(|c| c.other_updated_at > last_conflict_ts)
        .collect();
    let new_conflict_ts = max_conflict_ts(&fresh_conflicts, last_conflict_ts);

    if changed_keys.is_empty() && recent_unseen_turns.is_empty() && fresh_conflicts.is_empty() {
        tx.execute(
            "UPDATE topic_sessions
             SET last_seen_seq = MAX(last_seen_seq, ?1),
                 last_active_at = ?2,
                 last_conflict_ts = MAX(last_conflict_ts, ?3)
             WHERE session_id = ?4 AND topic = ?5",
            params![latest_seq, ctx.now, new_conflict_ts, ctx.session_id, topic],
        )?;
        return Ok(SingleTopicPoll::None);
    }

    let delta = build_delta_packet_tx(
        tx,
        &DeltaRequest {
            topic,
            from_seq: last_seen_seq,
            to_seq: latest_seq,
            self_session: ctx.session_id,
            changed_keys: &changed_keys,
            turn_entries: recent_unseen_turns,
            omitted_turns: total_unseen_turns.saturating_sub(4),
            conflicts: fresh_conflicts,
            now: ctx.now,
        },
    )?;
    if delta.conflicts.is_empty()
        && delta.invalidated.is_empty()
        && delta.challenges.is_empty()
        && delta.new_state.is_empty()
        && delta.turn_entries.is_empty()
    {
        tx.execute(
            "UPDATE topic_sessions
             SET last_seen_seq = MAX(last_seen_seq, ?1),
                 last_active_at = ?2,
                 last_conflict_ts = MAX(last_conflict_ts, ?3)
             WHERE session_id = ?4 AND topic = ?5",
            params![latest_seq, ctx.now, new_conflict_ts, ctx.session_id, topic],
        )?;
        return Ok(SingleTopicPoll::None);
    }
    let (rendered, delivered_seq) = render_delta_budgeted(&delta, ctx.delta_budget, ctx.now);
    tx.execute(
        "UPDATE topic_sessions
         SET last_seen_seq = MAX(last_seen_seq, ?1),
             last_active_at = ?2,
             last_conflict_ts = MAX(last_conflict_ts, ?3)
         WHERE session_id = ?4 AND topic = ?5",
        params![
            delivered_seq,
            ctx.now,
            new_conflict_ts,
            ctx.session_id,
            topic
        ],
    )?;
    Ok(SingleTopicPoll::Delta(rendered))
}

pub(super) struct PreEditPending {
    pub(super) topic: String,
    pub(super) new_conflict_ts: i64,
    pub(super) new_pre_edit_seq: i64,
    pub(super) drifted_updates: Vec<(String, String)>,
    pub(super) rendered: String,
}

pub(super) fn scan_pre_edit_topic(
    conn: &Connection,
    sub: &TopicSubscription,
    session_id: &str,
    cwd: &str,
    edit_paths: &[String],
    now: i64,
) -> Result<Option<PreEditPending>, TopicError> {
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
    let session_row: Option<(i64, i64, i64)> = conn
        .query_row(
            "SELECT last_seen_seq, last_conflict_ts, last_pre_edit_seq FROM topic_sessions
             WHERE session_id = ?1 AND topic = ?2",
            params![session_id, topic],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let (last_seen_seq, last_conflict_ts, last_pre_edit_seq) = session_row.unwrap_or((0, 0, 0));
    let warn_cursor = last_seen_seq.max(last_pre_edit_seq);

    let conflicts =
        detect_pre_edit_conflicts_tx(conn, &topic, session_id, edit_paths, last_conflict_ts, now)?;
    let conflict_paths: HashSet<&str> = conflicts.iter().map(|c| c.path.as_str()).collect();
    let drift =
        detect_pre_edit_drift_readonly(conn, &topic, session_id, cwd, edit_paths, &conflict_paths)?;
    let changed_keys = load_unseen_state_keys_tx(conn, &topic, warn_cursor, session_id)?;
    let (invalidated, high_updates, max_state_seq) =
        load_pre_edit_state_alerts_tx(conn, &topic, warn_cursor, session_id, &changed_keys)?;

    if conflicts.is_empty()
        && drift.paths.is_empty()
        && invalidated.is_empty()
        && high_updates.is_empty()
    {
        return Ok(None);
    }

    let mut out = format!("PRE-EDIT GUARD ({topic})");
    append_conflicts_section(&mut out, &conflicts, now);
    if !drift.paths.is_empty() {
        out.push_str("\nDRIFT\n");
        for path in &drift.paths {
            let _ = writeln!(
                out,
                "- {path}: file content changed on disk since you last read or edited it. Read {path} before editing."
            );
        }
    }
    append_invalidated_section(&mut out, &invalidated);
    append_new_state_section(&mut out, &high_updates);

    Ok(Some(PreEditPending {
        topic,
        new_conflict_ts: max_conflict_ts(&conflicts, last_conflict_ts),
        new_pre_edit_seq: max_state_seq.max(warn_cursor),
        drifted_updates: drift.updates,
        rendered: out,
    }))
}

pub(super) fn commit_pre_edit_pending_tx(
    tx: &Connection,
    pending: &PreEditPending,
    session_id: &str,
    harness: &str,
    cwd: &str,
    now: i64,
) -> Result<(), rusqlite::Error> {
    for (path, current_sha) in &pending.drifted_updates {
        tx.execute(
            "UPDATE topic_session_files
             SET content_sha256 = ?1
             WHERE topic = ?2 AND session_id = ?3 AND path = ?4",
            params![current_sha, pending.topic, session_id, path],
        )?;
    }
    tx.execute(
        "INSERT INTO topic_sessions
            (session_id, topic, harness, cwd, last_seen_seq, bootstrapped, last_activity, last_active_at, last_conflict_ts, last_pre_edit_seq)
         VALUES (?1, ?2, ?3, ?4, 0, 0, '', ?5, ?6, ?7)
         ON CONFLICT(session_id, topic) DO UPDATE SET
            last_active_at = excluded.last_active_at,
            last_conflict_ts = MAX(topic_sessions.last_conflict_ts, excluded.last_conflict_ts),
            last_pre_edit_seq = MAX(topic_sessions.last_pre_edit_seq, excluded.last_pre_edit_seq)",
        params![
            session_id,
            pending.topic,
            harness,
            cwd,
            now,
            pending.new_conflict_ts,
            pending.new_pre_edit_seq
        ],
    )?;
    Ok(())
}

struct DriftScan {
    paths: Vec<String>,
    updates: Vec<(String, String)>,
}

fn detect_pre_edit_drift_readonly(
    conn: &Connection,
    topic: &str,
    self_session: &str,
    cwd: &str,
    edit_paths: &[String],
    skip_paths: &HashSet<&str>,
) -> Result<DriftScan, rusqlite::Error> {
    let mut paths = Vec::new();
    let mut updates = Vec::new();
    for path in edit_paths {
        let recorded_sha: Option<String> = conn
            .query_row(
                "SELECT content_sha256 FROM topic_session_files
                 WHERE topic = ?1 AND session_id = ?2 AND path = ?3",
                params![topic, self_session, path],
                |r| r.get(0),
            )
            .optional()?;
        let Some(prev_sha) = recorded_sha.filter(|s| !s.is_empty()) else {
            continue;
        };
        let current_sha = hash_workspace_file(cwd, path);
        if current_sha.is_empty() || current_sha == prev_sha {
            continue;
        }
        updates.push((path.clone(), current_sha));
        if !skip_paths.contains(path.as_str()) {
            paths.push(path.clone());
        }
    }
    Ok(DriftScan { paths, updates })
}

fn detect_pre_edit_conflicts_tx(
    conn: &Connection,
    topic: &str,
    self_session: &str,
    edit_paths: &[String],
    last_conflict_ts: i64,
    now: i64,
) -> Result<Vec<FileConflict>, rusqlite::Error> {
    let edit_cutoff = now - ACTIVE_EDIT_WINDOW_SECS;
    let mut out = Vec::new();
    let mut stmt = conn.prepare(
        "SELECT path, session_id, updated_at
         FROM topic_session_files
         WHERE topic = ?1
           AND path = ?2
           AND session_id != ?3
           AND op = 'edit'
           AND updated_at >= ?4
           AND updated_at > ?5
         ORDER BY updated_at DESC
         LIMIT 4",
    )?;
    for path in edit_paths {
        let rows = stmt.query_map(
            params![topic, path, self_session, edit_cutoff, last_conflict_ts],
            |r| {
                Ok(FileConflict {
                    path: r.get(0)?,
                    other_session: r.get(1)?,
                    other_updated_at: r.get(2)?,
                })
            },
        )?;
        for item in rows {
            out.push(item?);
        }
    }
    Ok(out)
}

fn load_pre_edit_state_alerts_tx(
    conn: &Connection,
    topic: &str,
    warn_cursor: i64,
    self_session: &str,
    changed_keys: &[String],
) -> Result<(Vec<InvalidatedSlot>, Vec<StateSlot>, i64), rusqlite::Error> {
    let mut invalidated = Vec::new();
    let mut updates = Vec::new();
    let mut max_seq = warn_cursor;
    for slot_key in changed_keys {
        let Some(current) = load_single_state_slot_tx(conn, topic, slot_key)? else {
            continue;
        };
        if current.author == self_session {
            continue;
        }
        let high_sev = matches!(
            current.kind.as_str(),
            "rule" | "decision" | "blocked" | "dead_end"
        ) || current.status != "active";
        if !high_sev || current.updated_seq <= warn_cursor {
            continue;
        }
        max_seq = max_seq.max(current.updated_seq);
        if let Some((prior_seq, prior_val)) = lookup_prior_slot_value_tx(
            conn,
            topic,
            slot_key,
            current.updated_seq,
            warn_cursor,
            self_session,
        )? {
            invalidated.push(InvalidatedSlot {
                slot_key: current.slot_key,
                kind: current.kind,
                status: current.status,
                author: current.author,
                authority: current.authority,
                reason: current.reason,
                new_seq: current.updated_seq,
                prev_seq: prior_seq,
                now_value: current.value,
                was_value: prior_val,
            });
        } else {
            updates.push(current);
        }
    }
    Ok((invalidated, updates, max_seq))
}

fn max_conflict_ts(conflicts: &[FileConflict], baseline: i64) -> i64 {
    conflicts
        .iter()
        .map(|c| c.other_updated_at)
        .fold(baseline, i64::max)
}

struct DeltaRequest<'a> {
    topic: &'a str,
    from_seq: i64,
    to_seq: i64,
    self_session: &'a str,
    changed_keys: &'a [String],
    turn_entries: Vec<TopicEntry>,
    omitted_turns: usize,
    conflicts: Vec<FileConflict>,
    now: i64,
}

fn build_delta_packet_tx(
    conn: &Connection,
    req: &DeltaRequest<'_>,
) -> Result<DeltaPacket, rusqlite::Error> {
    let mut invalidated = Vec::new();
    let mut challenges = Vec::new();
    let mut new_state = Vec::new();
    for slot_key in req.changed_keys {
        let Some(current) = load_single_state_slot_tx(conn, req.topic, slot_key)? else {
            continue;
        };
        if current.challenge_seq > req.from_seq
            && current.challenge_seq > current.updated_seq
            && current.challenge_author != req.self_session
        {
            challenges.push(ChallengeNotice {
                slot_key: current.slot_key.clone(),
                human_value: current.value.clone(),
                proposed_value: current.challenge.clone(),
                author: current.challenge_author.clone(),
                reason: current.challenge_reason.clone(),
                seq: current.challenge_seq,
            });
            continue;
        }
        if current.author == req.self_session || current.updated_seq <= req.from_seq {
            continue;
        }
        let prior = lookup_prior_slot_value_tx(
            conn,
            req.topic,
            slot_key,
            current.updated_seq,
            req.from_seq,
            req.self_session,
        )?;
        if let Some((prior_seq, prior_val)) = prior {
            invalidated.push(InvalidatedSlot {
                slot_key: current.slot_key,
                kind: current.kind,
                status: current.status,
                author: current.author,
                authority: current.authority,
                reason: current.reason,
                new_seq: current.updated_seq,
                prev_seq: prior_seq,
                now_value: current.value,
                was_value: prior_val,
            });
        } else {
            new_state.push(current);
        }
    }

    let active_siblings = load_active_siblings_tx(conn, req.topic, req.self_session, req.now)?;
    Ok(DeltaPacket {
        topic: req.topic.to_string(),
        from_seq: req.from_seq,
        to_seq: req.to_seq,
        conflicts: req.conflicts.clone(),
        invalidated,
        challenges,
        new_state,
        active_siblings,
        turn_entries: req.turn_entries.clone(),
        omitted_turns: req.omitted_turns,
    })
}

fn lookup_prior_slot_value_tx(
    conn: &Connection,
    topic: &str,
    slot_key: &str,
    updated_seq: i64,
    from_seq: i64,
    self_session: &str,
) -> Result<Option<(i64, String)>, rusqlite::Error> {
    conn.query_row(
        "SELECT seq, full_body FROM topic_entries
         WHERE topic = ?1 AND kind = 'state' AND prompt_summary = ?2
           AND summary NOT LIKE '[challenge]%'
           AND seq < ?3
           AND (seq <= ?4 OR author_session = ?5)
         ORDER BY seq DESC
         LIMIT 1",
        params![topic, slot_key, updated_seq, from_seq, self_session],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .optional()
}

fn detect_conflicts_tx(
    conn: &Connection,
    topic: &str,
    self_session: &str,
    now: i64,
) -> Result<Vec<FileConflict>, rusqlite::Error> {
    if self_session.is_empty() {
        return Ok(Vec::new());
    }
    let self_cutoff = now - ACTIVE_SIBLING_WINDOW_SECS;
    let edit_cutoff = now - ACTIVE_EDIT_WINDOW_SECS;
    let mut stmt = conn.prepare(
        "SELECT o.path, o.session_id, o.updated_at
         FROM topic_session_files s
         JOIN topic_session_files o
           ON o.topic = s.topic AND o.path = s.path
         WHERE s.topic = ?1
           AND s.session_id = ?2
           AND s.updated_at >= ?3
           AND o.session_id != ?2
           AND o.op = 'edit'
           AND o.updated_at >= ?4
         ORDER BY o.updated_at DESC
         LIMIT 8",
    )?;
    let rows = stmt.query_map(
        params![topic, self_session, self_cutoff, edit_cutoff],
        |r| {
            Ok(FileConflict {
                path: r.get(0)?,
                other_session: r.get(1)?,
                other_updated_at: r.get(2)?,
            })
        },
    )?;
    let mut out = Vec::new();
    for item in rows {
        out.push(item?);
    }
    Ok(out)
}

pub(super) fn build_bootstrap_packet_tx(
    conn: &Connection,
    topic: &str,
    exclude_session: &str,
    user_prompt: &str,
    now: i64,
) -> Result<BootstrapPacket, TopicError> {
    let latest_seq = current_max_seq(conn, topic)?;
    let conflicts = detect_conflicts_tx(conn, topic, exclude_session, now)?;
    let state = load_active_state_tx(conn, topic)?;
    let hot_files = load_hot_files_tx(conn, topic)?;
    let active_siblings = load_active_siblings_tx(conn, topic, exclude_session, now)?;
    let recent_entries = load_recent_turns_tx(conn, topic, exclude_session)?;

    let exclude_seqs: HashSet<i64> = recent_entries.iter().map(|e| e.seq).collect();
    let recalled_entries = if user_prompt.trim().is_empty() {
        Vec::new()
    } else {
        search_entries_tx(
            conn,
            Some(topic),
            user_prompt,
            &exclude_seqs,
            true,
            DEFAULT_RECALL_HITS,
        )?
    };

    Ok(BootstrapPacket {
        topic: topic.to_string(),
        latest_seq,
        conflicts,
        state,
        hot_files,
        active_siblings,
        recent_entries,
        recalled_entries,
    })
}
