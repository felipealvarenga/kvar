use std::fmt::Write as _;

use crate::db::truncate_utf8;

use super::poll::{ChallengeNotice, DeltaItem, DeltaPlan, DriftWarning, InvalidatedSlot};
use super::{
    ACTIVE_EDIT_WINDOW_SECS, BootstrapPacket, FileConflict, MAX_BOOTSTRAP_EXTRAS_BYTES,
    MAX_DELTA_BYTES, MAX_DELTA_ITEM_PREVIEW_BYTES, MAX_DELTA_TURN_PREVIEW_BYTES,
    MAX_FULL_BODY_BYTES, MAX_RECALLED_PREVIEW_BYTES, MAX_TURN_SUMMARY_BYTES, SessionPresence,
    StateSlot, SubscriptionMode, SubscriptionView, TopicEntry, TopicSearchHit,
};

pub(super) fn combine_poll_sections(
    bootstrap_sections: &[String],
    delta_sections: &[String],
) -> Option<String> {
    if bootstrap_sections.is_empty() && delta_sections.is_empty() {
        return None;
    }
    let mut combined = String::new();
    if !bootstrap_sections.is_empty() {
        combined.push_str(&bootstrap_sections.join("\n\n"));
        combined.push_str(
            "\n\nPROTOCOL\n\
             - Call context_set(slot, value, reason?) for goal, rule:<k>, decision:<k>, dead_end:<k>, or blocked:<k> changes.\n\
             - Write one short active-voice sentence (20 words max). Put conditions first. Name exact files or symbols.\n\
             - When the user states a lasting rule, save their whole sentence as rule:<k> exactly as typed; kvar protects it as theirs if they typed it, not if they pasted it.\n\
             - Human-set slots cannot be overwritten by agents; context_set records a challenge for human review.\n\
             - Call context_read(seq, topic?) for full text and context_search(query, topic?) for older turns.",
        );
    }
    if !delta_sections.is_empty() {
        if !combined.is_empty() {
            combined.push_str("\n\n");
        }
        combined.push_str(&delta_sections.join("\n\n"));
    }
    Some(combined)
}

pub(super) fn render_bootstrap_markdown(
    packet: &BootstrapPacket,
    mode: SubscriptionMode,
    view: SubscriptionView,
    now: i64,
) -> String {
    let mut out = String::new();
    let mode_tag = if mode == SubscriptionMode::ReadOnly {
        " [ro]"
    } else {
        ""
    };
    if view.rules_only() {
        let _ = writeln!(
            out,
            "REPO RULES {}{mode_tag} (shared by every worktree, seq {})",
            packet.topic, packet.latest_seq
        );
        append_state_section(&mut out, &packet.state);
        return out.trim_end().to_string();
    }
    let sib_count = packet.active_siblings.len();
    let sib_word = if sib_count == 1 {
        "sibling"
    } else {
        "siblings"
    };
    let _ = writeln!(
        out,
        "TOPIC {}{mode_tag} (seq {}, {} {sib_word})",
        packet.topic, packet.latest_seq, sib_count
    );

    append_conflicts_section(&mut out, &packet.conflicts, now, "editing");
    append_state_section(&mut out, &packet.state);

    let mut extras = String::new();
    let mut working_buf = String::new();
    append_siblings_section(&mut working_buf, &packet.active_siblings, now);
    if working_buf.len() <= MAX_BOOTSTRAP_EXTRAS_BYTES {
        extras.push_str(&working_buf);
    }

    let mut recalled_buf = String::new();
    append_recalled_section(&mut recalled_buf, &packet.topic, &packet.recalled_entries);
    if !recalled_buf.is_empty() && extras.len() + recalled_buf.len() <= MAX_BOOTSTRAP_EXTRAS_BYTES {
        extras.push_str(&recalled_buf);
    }

    let mut recent_buf = String::new();
    append_recent_section(&mut recent_buf, &packet.topic, &packet.recent_entries);
    if !recent_buf.is_empty() && extras.len() + recent_buf.len() <= MAX_BOOTSTRAP_EXTRAS_BYTES {
        extras.push_str(&recent_buf);
    }

    out.push_str(&extras);
    out.trim_end().to_string()
}

pub(super) fn append_conflicts_section(
    out: &mut String,
    conflicts: &[FileConflict],
    now: i64,
    action: &str,
) {
    if conflicts.is_empty() {
        return;
    }
    let _ = writeln!(
        out,
        "\nCONFLICT (sibling edited same file recently; re-read before {action})"
    );
    for c in conflicts {
        let age = format_age(now.saturating_sub(c.other_updated_at));
        let _ = writeln!(
            out,
            "- {}: edited by {} ({age} ago) in this checkout. Re-read {} before {action}.",
            c.path,
            short_author(&c.other_session),
            c.path
        );
    }
}

pub(super) fn append_drift_section(out: &mut String, warnings: &[DriftWarning]) {
    if warnings.is_empty() {
        return;
    }
    out.push_str("\nDRIFT\n");
    for w in warnings {
        let _ = writeln!(out, "- {}: {}", w.path, w.message);
    }
}

fn append_state_section(out: &mut String, state: &[StateSlot]) {
    let active: Vec<&StateSlot> = state.iter().filter(|s| s.status == "active").collect();
    let challenges: Vec<&StateSlot> = state.iter().filter(|s| s.challenged).collect();
    if !active.is_empty() {
        out.push_str("\nSTATE (current truth; older values are replaced)\n");
        for slot in &active {
            let label = match slot.kind.as_str() {
                "goal" => "GOAL",
                "rule" => "RULE",
                "decision" => "DECISION",
                "dead_end" => "DEAD_END",
                "blocked" => "BLOCKED",
                _ => "STATE",
            };
            let _ = writeln!(
                out,
                "- {label} {} [{}, {} #{}]: {}",
                slot.slot_key,
                slot.authority,
                short_author(&slot.author),
                slot.updated_seq,
                slot.value
            );
            if !slot.reason.is_empty() {
                let _ = writeln!(out, "  REASON: {}", slot.reason);
            }
        }
    }
    if !challenges.is_empty() {
        out.push_str(
            "\nPENDING CHALLENGES (human slot kept until human runs kvar accept/dismiss)\n",
        );
        for slot in &challenges {
            let status_note =
                if !slot.challenge_status.is_empty() && slot.challenge_status != slot.status {
                    format!(" [status -> {}]", slot.challenge_status)
                } else {
                    String::new()
                };
            let _ = writeln!(
                out,
                "- {} [kept: {}]: {} proposed{status_note} (#{}): {}",
                slot.slot_key,
                slot.value,
                short_author(&slot.challenge_author),
                slot.challenge_seq,
                slot.challenge
            );
            if !slot.challenge_reason.is_empty() {
                let _ = writeln!(out, "  REASON: {}", slot.challenge_reason);
            }
        }
    }
}

fn append_siblings_section(out: &mut String, siblings: &[SessionPresence], now: i64) {
    if siblings.is_empty() {
        return;
    }
    out.push_str("\nWORKING (active siblings, 15m lease)\n");
    for s in siblings {
        let age = format_age(now.saturating_sub(s.last_active_at));
        let branch_tag = if s.branch.is_empty() {
            String::new()
        } else {
            format!(" [{}]", s.branch)
        };
        let work = format_sibling_working(s);
        let _ = writeln!(
            out,
            "- {}{branch_tag} ({age} ago): {work}",
            short_author(&s.session_id)
        );
    }
}

fn format_sibling_working(s: &SessionPresence) -> String {
    let mut parts = Vec::new();
    if !s.edited_files.is_empty() {
        parts.push(format!("edited {}", s.edited_files.join(", ")));
    }
    if !s.read_files.is_empty() {
        parts.push(format!("read {}", s.read_files.join(", ")));
    }
    if parts.is_empty() && !s.last_activity.is_empty() {
        return s.last_activity.clone();
    }
    if parts.is_empty() {
        return "active".to_string();
    }
    parts.join("; ")
}

fn append_recalled_section(out: &mut String, topic: &str, recalled: &[TopicSearchHit]) {
    if recalled.is_empty() {
        return;
    }
    out.push_str("\nRECALLED (matched your prompt; call context_read for full text)\n");
    for hit in recalled {
        let preview = compact_one_line(&hit.summary, MAX_RECALLED_PREVIEW_BYTES);
        let _ = writeln!(
            out,
            "- #{} [{}]: {preview} -> context_read(\"{topic}\", {})",
            hit.seq,
            short_author(&hit.author),
            hit.seq
        );
    }
}

fn append_recent_section(out: &mut String, topic: &str, recent: &[TopicEntry]) {
    if recent.is_empty() {
        return;
    }
    let _ = writeln!(
        out,
        "\nRECENT ({} turns; call context_read for full text)",
        recent.len()
    );
    for entry in recent {
        let preview = compact_one_line(&entry.summary, MAX_DELTA_TURN_PREVIEW_BYTES);
        let _ = writeln!(
            out,
            "- #{} [{}]: {preview} -> context_read(\"{topic}\", {})",
            entry.seq,
            short_author(&entry.author),
            entry.seq
        );
    }
}

/// Render what fits and the last entry it covers, or `None` to leave the whole topic for the next prompt.
pub(super) fn render_delta_budgeted(
    plan: &DeltaPlan,
    budget: usize,
    now: i64,
) -> Option<(String, i64)> {
    let mut out = String::new();
    append_conflicts_section(&mut out, &plan.conflicts, now, "editing");

    let mut invalidated = Vec::new();
    let mut challenges = Vec::new();
    let mut new_state = Vec::new();
    let mut turns = Vec::new();
    let mut delivered_seq = plan.from_seq;
    let mut admitted_count = 0usize;
    let mut used_bytes = out.len() + 64;

    for (idx, sourced) in plan.items.iter().enumerate() {
        let preview_cost = estimate_delta_item_bytes(&sourced.item);
        if used_bytes + preview_cost > budget {
            if idx == 0 && budget < MAX_DELTA_BYTES {
                return None;
            }
            if idx > 0 {
                break;
            }
        }
        used_bytes += preview_cost;
        admitted_count += 1;
        delivered_seq = delivered_seq.max(sourced.source_seq);
        match &sourced.item {
            DeltaItem::Invalidated(inv) => invalidated.push(inv.clone()),
            DeltaItem::Challenge(ch) => challenges.push(ch.clone()),
            DeltaItem::NewState(slot) => new_state.push(slot.clone()),
            DeltaItem::Turn(entry) => turns.push(entry.clone()),
        }
    }

    let remaining = plan.items.len().saturating_sub(admitted_count);
    let has_deferred = remaining > 0 || plan.has_more_unfetched;
    if !has_deferred {
        delivered_seq = delivered_seq.max(plan.to_seq);
    }

    let mut body = String::new();
    let _ = writeln!(
        body,
        "DELTA {} (seq {} -> {})",
        plan.topic, plan.from_seq, delivered_seq
    );
    body.push_str(&out);
    append_invalidated_section(&mut body, &invalidated);
    append_challenges_section(&mut body, &challenges);
    append_new_state_section(&mut body, &new_state);
    append_delta_turns(&mut body, &plan.topic, &turns);

    if has_deferred {
        let count = if plan.has_more_unfetched {
            format!("{}+", remaining.max(1))
        } else {
            remaining.to_string()
        };
        let read_hint = match plan.view {
            SubscriptionView::All => format!(
                " or call context_read(\"{}\", since_seq={delivered_seq})",
                plan.topic
            ),
            SubscriptionView::Rules => String::new(),
        };
        let _ = writeln!(
            body,
            "- (+{count} more unseen updates; delivered on next turn{read_hint})"
        );
    }

    if body.len() + 200 <= budget {
        append_delta_working_section(&mut body, &plan.active_siblings, now);
    }

    Some((body.trim_end().to_string(), delivered_seq))
}

fn estimate_delta_item_bytes(item: &DeltaItem) -> usize {
    match item {
        DeltaItem::Invalidated(inv) => {
            80 + inv.slot_key.len()
                + inv.now_value.len().min(MAX_DELTA_ITEM_PREVIEW_BYTES)
                + inv.was_value.len().min(MAX_DELTA_ITEM_PREVIEW_BYTES)
                + inv.reason.len().min(MAX_DELTA_ITEM_PREVIEW_BYTES)
        }
        DeltaItem::Challenge(ch) => {
            90 + ch.slot_key.len()
                + ch.human_value.len().min(MAX_DELTA_ITEM_PREVIEW_BYTES)
                + ch.proposed_value.len().min(MAX_DELTA_ITEM_PREVIEW_BYTES)
                + ch.reason.len().min(MAX_DELTA_ITEM_PREVIEW_BYTES)
        }
        DeltaItem::NewState(slot) => {
            60 + slot.slot_key.len()
                + slot.value.len().min(MAX_DELTA_ITEM_PREVIEW_BYTES)
                + slot.reason.len().min(MAX_DELTA_ITEM_PREVIEW_BYTES)
        }
        DeltaItem::Turn(entry) => {
            64 + entry.topic.len() + entry.summary.len().min(MAX_DELTA_TURN_PREVIEW_BYTES)
        }
    }
}

pub(super) fn append_invalidated_section(out: &mut String, invalidated: &[InvalidatedSlot]) {
    if invalidated.is_empty() {
        return;
    }
    out.push_str("\nINVALIDATED (supersedes what you saw earlier)\n");
    for inv in invalidated {
        let status_note = if inv.status == "active" {
            String::new()
        } else {
            format!(" [{}]", inv.status)
        };
        let now_txt = compact_one_line(&inv.now_value, MAX_DELTA_ITEM_PREVIEW_BYTES);
        let _ = writeln!(
            out,
            "- {}{status_note} NOW [{}, {} #{}]: {now_txt}",
            inv.slot_key,
            inv.authority,
            short_author(&inv.author),
            inv.new_seq
        );
        if !inv.was_value.is_empty() {
            let was_txt = compact_one_line(&inv.was_value, MAX_DELTA_ITEM_PREVIEW_BYTES);
            let _ = writeln!(out, "  WAS (#{}): {was_txt}", inv.prev_seq);
        }
        if !inv.reason.is_empty() {
            let reason_txt = compact_one_line(&inv.reason, MAX_DELTA_ITEM_PREVIEW_BYTES);
            let _ = writeln!(out, "  REASON: {reason_txt}");
        }
    }
}

pub(super) fn append_challenges_section(out: &mut String, challenges: &[ChallengeNotice]) {
    if challenges.is_empty() {
        return;
    }
    out.push_str("\nCHALLENGES (human slot kept until human runs kvar accept/dismiss)\n");
    for ch in challenges {
        let kept = compact_one_line(&ch.human_value, MAX_DELTA_ITEM_PREVIEW_BYTES);
        let prop = compact_one_line(&ch.proposed_value, MAX_DELTA_ITEM_PREVIEW_BYTES);
        let status_note = if !ch.proposed_status.is_empty() && ch.proposed_status != ch.human_status
        {
            format!(" [status -> {}]", ch.proposed_status)
        } else {
            String::new()
        };
        let _ = writeln!(
            out,
            "- {} [human kept: {kept}]: {} proposed{status_note} (#{}): {prop}",
            ch.slot_key,
            short_author(&ch.author),
            ch.seq
        );
        if !ch.reason.is_empty() {
            let reason_txt = compact_one_line(&ch.reason, MAX_DELTA_ITEM_PREVIEW_BYTES);
            let _ = writeln!(out, "  REASON: {reason_txt}");
        }
    }
}

pub(super) fn append_new_state_section(out: &mut String, slots: &[StateSlot]) {
    if slots.is_empty() {
        return;
    }
    out.push_str("\nUPDATES\n");
    for slot in slots {
        let label = match slot.kind.as_str() {
            "goal" => "GOAL",
            "rule" => "RULE",
            "decision" => "DECISION",
            "dead_end" => "DEAD_END",
            "blocked" => "BLOCKED",
            _ => "STATE",
        };
        let status_note = if slot.status == "active" {
            String::new()
        } else {
            format!(" [{}]", slot.status)
        };
        let val = compact_one_line(&slot.value, MAX_DELTA_ITEM_PREVIEW_BYTES);
        let _ = writeln!(
            out,
            "- {label} {}{status_note} [{}, {} #{}]: {val}",
            slot.slot_key,
            slot.authority,
            short_author(&slot.author),
            slot.updated_seq
        );
        if !slot.reason.is_empty() {
            let reason_txt = compact_one_line(&slot.reason, MAX_DELTA_ITEM_PREVIEW_BYTES);
            let _ = writeln!(out, "  REASON: {reason_txt}");
        }
    }
}

fn append_delta_turns(out: &mut String, topic: &str, turns: &[TopicEntry]) {
    if turns.is_empty() {
        return;
    }
    out.push_str("\nSIBLING TURNS\n");
    for entry in turns {
        let preview = compact_one_line(&entry.summary, MAX_DELTA_TURN_PREVIEW_BYTES);
        let _ = writeln!(
            out,
            "- #{} [{}]: {preview} -> context_read(\"{topic}\", {})",
            entry.seq,
            short_author(&entry.author),
            entry.seq
        );
    }
}

fn append_delta_working_section(out: &mut String, siblings: &[SessionPresence], now: i64) {
    let active: Vec<&SessionPresence> = siblings
        .iter()
        .filter(|s| {
            now.saturating_sub(s.last_active_at) <= ACTIVE_EDIT_WINDOW_SECS
                && (!s.edited_files.is_empty() || !s.read_files.is_empty())
        })
        .take(3)
        .collect();
    if active.is_empty() {
        return;
    }
    out.push_str("\nWORKING\n");
    for s in active {
        let age = format_age(now.saturating_sub(s.last_active_at));
        let branch_tag = if s.branch.is_empty() {
            String::new()
        } else {
            format!(" [{}]", s.branch)
        };
        let _ = writeln!(
            out,
            "- {}{branch_tag} ({age} ago): {}",
            short_author(&s.session_id),
            format_sibling_working(s)
        );
    }
}

pub(super) fn build_turn_summary(body: &str, files: &[String]) -> String {
    let stripped = strip_fenced_code_blocks(body);
    let collapsed = stripped.split_whitespace().collect::<Vec<_>>().join(" ");
    let base = if collapsed.is_empty() {
        if files.is_empty() {
            String::new()
        } else {
            format!("Touched {}", files.join(", "))
        }
    } else {
        head_tail_summary(&collapsed, MAX_TURN_SUMMARY_BYTES)
    };
    truncate_utf8(&base, MAX_TURN_SUMMARY_BYTES)
}

fn head_tail_summary(input: &str, max_bytes: usize) -> String {
    if input.len() <= max_bytes {
        return input.to_string();
    }
    let sep = " ... ";
    if max_bytes <= sep.len() + 20 {
        return compact_word_boundary(input, max_bytes);
    }
    let avail = max_bytes - sep.len();
    let head_budget = (avail * 55) / 100;
    let tail_budget = avail - head_budget;
    let head = word_prefix(input, head_budget);
    let tail = word_suffix(input, tail_budget);
    if tail.is_empty() || head.len() + tail.len() >= input.len() {
        return compact_word_boundary(input, max_bytes);
    }
    format!("{head}{sep}{tail}")
}

fn compact_word_boundary(input: &str, max_bytes: usize) -> String {
    let prefix = word_prefix(input, max_bytes.saturating_sub(3));
    if prefix.len() < input.len() {
        format!("{prefix}...")
    } else {
        prefix
    }
}

fn word_prefix(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    let slice = &s[..end];
    if let Some(sp) = slice.rfind(' ')
        && sp > end / 2
    {
        return slice[..sp].trim_end().to_string();
    }
    slice.trim_end().to_string()
}

fn word_suffix(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut start = s.len().saturating_sub(max_bytes);
    while start < s.len() && !s.is_char_boundary(start) {
        start += 1;
    }
    let slice = &s[start..];
    if let Some(sp) = slice.find(' ')
        && sp < slice.len() / 2
    {
        return slice[sp + 1..].trim_start().to_string();
    }
    slice.trim_start().to_string()
}

pub(super) fn build_full_body(prompt: &str, body: &str) -> String {
    let combined = if prompt.is_empty() {
        body.to_string()
    } else if body.is_empty() {
        prompt.to_string()
    } else {
        format!("User: {prompt}\n\nAssistant:\n{body}")
    };
    truncate_utf8(&combined, MAX_FULL_BODY_BYTES)
}

fn strip_fenced_code_blocks(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut in_fence = false;
    for line in input.lines() {
        if line.trim_start().starts_with("```") {
            in_fence = !in_fence;
            continue;
        }
        if !in_fence {
            out.push_str(line);
            out.push('\n');
        }
    }
    out
}

pub(super) fn compact_one_line(input: &str, max_bytes: usize) -> String {
    let collapsed = input.split_whitespace().collect::<Vec<_>>().join(" ");
    truncate_utf8(&collapsed, max_bytes)
}

fn short_author(author: &str) -> String {
    if let Some((prefix, rest)) = author.split_once(':') {
        let short_id: String = rest.chars().take(6).collect();
        if !short_id.is_empty() {
            return format!("{prefix}:{short_id}");
        }
    }
    author.chars().take(16).collect()
}

fn format_age(secs: i64) -> String {
    if secs < 60 {
        format!("{secs}s")
    } else if secs < 3600 {
        format!("{}m", secs / 60)
    } else {
        format!("{}h", secs / 3600)
    }
}

pub(super) fn slot_kind_priority(kind: &str) -> u8 {
    match kind {
        "goal" => 0,
        "blocked" => 1,
        "rule" => 2,
        "decision" => 3,
        "dead_end" => 4,
        _ => 5,
    }
}
