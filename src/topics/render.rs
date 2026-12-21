use std::collections::BTreeMap;
use std::fmt::Write as _;

use crate::db::truncate_utf8;

use super::poll::{ChallengeNotice, DeltaPacket, InvalidatedSlot};
use super::{
    ACTIVE_EDIT_WINDOW_SECS, BootstrapPacket, FileConflict, FileTouch, HotFile,
    MAX_BOOTSTRAP_BYTES, MAX_DELTA_TURN_PREVIEW_BYTES, MAX_FULL_BODY_BYTES,
    MAX_RECALLED_PREVIEW_BYTES, MAX_TURN_SUMMARY_BYTES, PollDelivery, SessionPresence, StateSlot,
    SubscriptionMode, TopicEntry, TopicSearchHit,
};

pub(super) fn combine_poll_sections(
    bootstrap_sections: &[String],
    delta_sections: &[String],
) -> PollDelivery {
    if bootstrap_sections.is_empty() && delta_sections.is_empty() {
        return PollDelivery::None;
    }
    let any_bootstrap = !bootstrap_sections.is_empty();
    let mut combined = String::new();
    if any_bootstrap {
        combined.push_str(&bootstrap_sections.join("\n\n"));
        combined.push_str(
            "\n\nPROTOCOL (ASD-STE100)\n\
             - Call context_set for goal, rule, decision, dead_end, or blocked changes. Include a short reason when reversing a slot.\n\
             - Write one short active-voice sentence per entry (20 words max). Put conditions first. Name exact files or symbols.\n\
             - Human-set slots cannot be overwritten by agents; context_set records a challenge for human review.\n\
             - Call context_read(topic, seq) for full turn text. Call context_search(topic, query) for older turns.",
        );
        combined = truncate_utf8(&combined, MAX_BOOTSTRAP_BYTES);
    }
    if !delta_sections.is_empty() {
        if !combined.is_empty() {
            combined.push_str("\n\n");
        }
        combined.push_str(&delta_sections.join("\n\n"));
    }
    PollDelivery::Inject {
        is_bootstrap: any_bootstrap,
        text: combined,
    }
}

pub(super) fn render_bootstrap_markdown(
    packet: &BootstrapPacket,
    mode: SubscriptionMode,
    now: i64,
) -> String {
    let mut out = String::new();
    let mode_tag = if mode == SubscriptionMode::Ro {
        ", read-only"
    } else {
        ""
    };
    let _ = writeln!(
        out,
        "TOPIC {} (seq {}, {} active sessions{})",
        packet.topic,
        packet.latest_seq,
        packet.active_siblings.len(),
        mode_tag
    );
    append_conflicts_section(&mut out, &packet.conflicts, now);
    append_state_section(&mut out, &packet.state);
    append_siblings_section(&mut out, &packet.active_siblings, now);
    append_hot_files_section(&mut out, &packet.hot_files, now);
    append_recalled_section(&mut out, &packet.topic, &packet.recalled_entries);
    append_recent_section(&mut out, &packet.topic, &packet.recent_entries);
    out.trim_end().to_string()
}

pub(super) fn append_conflicts_section(out: &mut String, conflicts: &[FileConflict], now: i64) {
    if conflicts.is_empty() {
        return;
    }
    out.push_str("\nCONFLICT\n");
    for c in conflicts {
        let age = format_age(now - c.other_updated_at);
        let _ = writeln!(
            out,
            "- {}: you touched this file; {} edited it {age} ago. Read this file before you edit it.",
            c.path,
            short_author(&c.other_session)
        );
    }
}

fn append_state_section(out: &mut String, state: &[StateSlot]) {
    if state.is_empty() {
        return;
    }
    out.push_str("\nSTATE (current truth; older values are replaced)\n");
    let mut grouped: BTreeMap<(u8, &str), Vec<&StateSlot>> = BTreeMap::new();
    for slot in state {
        grouped
            .entry((slot_kind_priority(&slot.kind), slot.kind.as_str()))
            .or_default()
            .push(slot);
    }
    for ((_, kind), slots) in grouped {
        let label = kind.to_ascii_uppercase();
        for slot in slots {
            let auth_tag = if slot.authority == "human" {
                "human, "
            } else {
                ""
            };
            let replaces = if slot.prev_seq > 0 {
                format!(", replaces #{}", slot.prev_seq)
            } else {
                String::new()
            };
            let _ = writeln!(
                out,
                "- {label} {} [{auth_tag}{} #{}{}]: {}",
                slot.slot_key,
                short_author(&slot.author),
                slot.updated_seq,
                replaces,
                slot.value
            );
            if !slot.reason.is_empty() {
                let _ = writeln!(out, "  REASON: {}", slot.reason);
            }
            if !slot.challenge.is_empty() && slot.challenge_seq > 0 {
                let reason_tail = if slot.challenge_reason.is_empty() {
                    String::new()
                } else {
                    format!(" (reason: {})", slot.challenge_reason)
                };
                let _ = writeln!(
                    out,
                    "  CHALLENGE [{} #{}]: {}{}",
                    short_author(&slot.challenge_author),
                    slot.challenge_seq,
                    slot.challenge,
                    reason_tail
                );
            }
        }
    }
}

fn append_hot_files_section(out: &mut String, hot_files: &[HotFile], now: i64) {
    if hot_files.is_empty() {
        return;
    }
    out.push_str("\nHOT_FILES\n");
    for f in hot_files {
        let hot_edit = f.last_op == "edit" && now - f.updated_at <= ACTIVE_EDIT_WINDOW_SECS;
        let badge = if hot_edit {
            format!("; active edit by {}", short_author(&f.last_author))
        } else {
            String::new()
        };
        let _ = writeln!(
            out,
            "- {} (edits: {}, reads: {}{})",
            f.path, f.edit_count, f.read_count, badge
        );
    }
}

fn append_siblings_section(out: &mut String, siblings: &[SessionPresence], now: i64) {
    if siblings.is_empty() {
        return;
    }
    out.push_str("\nWORKING (active sessions, 15m lease)\n");
    for s in siblings {
        let age = format_age(now - s.last_active_at);
        let activity = format_sibling_working(s);
        let _ = writeln!(
            out,
            "- {} ({age} ago): {activity}",
            short_author(&s.session_id)
        );
    }
}

fn format_sibling_working(s: &SessionPresence) -> String {
    if !s.active_edits.is_empty() {
        return format!("edit {}", s.active_edits.join(", "));
    }
    if !s.active_reads.is_empty() {
        return format!("read {}", s.active_reads.join(", "));
    }
    if !s.last_activity.is_empty() {
        return compact_word_boundary(&s.last_activity, 80);
    }
    "idle".to_string()
}

fn append_recalled_section(out: &mut String, topic: &str, recalled: &[TopicSearchHit]) {
    if recalled.is_empty() {
        return;
    }
    out.push_str("\nRECALLED (matched your prompt; call context_read for full text)\n");
    for h in recalled {
        let detail = if h.snippet.trim().is_empty() {
            compact_word_boundary(&h.summary, MAX_RECALLED_PREVIEW_BYTES)
        } else {
            compact_word_boundary(&h.snippet, MAX_RECALLED_PREVIEW_BYTES)
        };
        let _ = writeln!(
            out,
            "- #{} [{}]: {} -> context_read(\"{}\", {})",
            h.seq,
            short_author(&h.author_session),
            detail,
            topic,
            h.seq
        );
    }
}

fn append_recent_section(out: &mut String, topic: &str, recent: &[TopicEntry]) {
    if recent.is_empty() {
        return;
    }
    let noun = if recent.len() == 1 { "turn" } else { "turns" };
    let _ = writeln!(
        out,
        "\nRECENT ({} {noun}; call context_read for full text)",
        recent.len()
    );
    for e in recent {
        let _ = writeln!(
            out,
            "- #{} [{}]: {} -> context_read(\"{}\", {})",
            e.seq,
            short_author(&e.author_session),
            e.summary,
            topic,
            e.seq
        );
    }
}

pub(super) fn render_delta_budgeted(delta: &DeltaPacket, budget: usize, now: i64) -> (String, i64) {
    let mut body = String::new();
    append_conflicts_section(&mut body, &delta.conflicts, now);
    append_invalidated_section(&mut body, &delta.invalidated);
    append_challenges_section(&mut body, &delta.challenges);
    append_new_state_section(&mut body, &delta.new_state);
    append_delta_working_section(&mut body, &delta.active_siblings, now);

    let header_reserve = 64usize;
    let delivered_seq =
        append_delta_turns_budgeted(&mut body, delta, budget.saturating_sub(header_reserve));
    let rendered = format!(
        "DELTA {} (#{} -> #{})\n{}",
        delta.topic,
        delta.from_seq,
        delivered_seq,
        body.trim_end()
    );
    (rendered, delivered_seq)
}

pub(super) fn append_invalidated_section(out: &mut String, invalidated: &[InvalidatedSlot]) {
    if invalidated.is_empty() {
        return;
    }
    out.push_str("\nINVALIDATED (previous truth changed; update your plan)\n");
    for inv in invalidated {
        let label = inv.kind.to_ascii_uppercase();
        let auth_tag = if inv.authority == "human" {
            "human, "
        } else {
            ""
        };
        let status_tag = if inv.status == "active" {
            String::new()
        } else {
            format!(" [{}]", inv.status)
        };
        let _ = writeln!(
            out,
            "- {label} {} [{auth_tag}{} #{}, replaces #{}]{status_tag}\n  NOW: {}\n  WAS: {}",
            inv.slot_key,
            short_author(&inv.author),
            inv.new_seq,
            inv.prev_seq,
            inv.now_value,
            inv.was_value
        );
        if !inv.reason.is_empty() {
            let _ = writeln!(out, "  REASON: {}", inv.reason);
        }
    }
}

fn append_challenges_section(out: &mut String, challenges: &[ChallengeNotice]) {
    if challenges.is_empty() {
        return;
    }
    out.push_str("\nCHALLENGES (human truth kept; review agent proposals)\n");
    for ch in challenges {
        let _ = writeln!(
            out,
            "- {} [{} #{}] proposes: {}\n  HUMAN TRUTH: {}",
            ch.slot_key,
            short_author(&ch.author),
            ch.seq,
            ch.proposed_value,
            ch.human_value
        );
        if !ch.reason.is_empty() {
            let _ = writeln!(out, "  REASON: {}", ch.reason);
        }
    }
}

pub(super) fn append_new_state_section(out: &mut String, slots: &[StateSlot]) {
    if slots.is_empty() {
        return;
    }
    out.push_str("\nUPDATES\n");
    for slot in slots {
        let label = slot.kind.to_ascii_uppercase();
        let auth_tag = if slot.authority == "human" {
            "human, "
        } else {
            ""
        };
        let _ = writeln!(
            out,
            "- {label} {} [{auth_tag}{} #{}]: {}",
            slot.slot_key,
            short_author(&slot.author),
            slot.updated_seq,
            slot.value
        );
        if !slot.reason.is_empty() {
            let _ = writeln!(out, "  REASON: {}", slot.reason);
        }
    }
}

fn append_delta_working_section(out: &mut String, siblings: &[SessionPresence], now: i64) {
    let active: Vec<&SessionPresence> = siblings
        .iter()
        .filter(|s| !s.active_edits.is_empty() || !s.active_reads.is_empty())
        .collect();
    if active.is_empty() {
        return;
    }
    out.push_str("\nWORKING\n");
    for s in active {
        let age = format_age(now - s.last_active_at);
        let _ = writeln!(
            out,
            "- {} ({age} ago): {}",
            short_author(&s.session_id),
            format_sibling_working(s)
        );
    }
}

fn append_delta_turns_budgeted(out: &mut String, delta: &DeltaPacket, budget: usize) -> i64 {
    if delta.turn_entries.is_empty() {
        return delta.to_seq;
    }
    out.push_str("\nTURNS\n");
    if delta.omitted_turns > 0 {
        let _ = writeln!(
            out,
            "- {} earlier turns omitted. Call context_search(\"{}\", query) if needed.",
            delta.omitted_turns, delta.topic
        );
    }
    let footer_reserve = 72usize;
    let mut last_rendered_seq = delta.from_seq;
    let mut deferred_seq: Option<i64> = None;

    for (idx, e) in delta.turn_entries.iter().enumerate() {
        let files_hint = if e.files.is_empty() {
            String::new()
        } else {
            let paths: Vec<&str> = e.files.iter().take(4).map(|f| f.path.as_str()).collect();
            format!(" [files: {}]", paths.join(", "))
        };
        let preview = compact_word_boundary(&e.summary, MAX_DELTA_TURN_PREVIEW_BYTES);
        let line = format!(
            "- #{} [{}]: {preview}{files_hint} -> context_read(\"{}\", {})\n",
            e.seq,
            short_author(&e.author_session),
            delta.topic,
            e.seq
        );
        if idx > 0 && out.len() + line.len() + footer_reserve > budget {
            deferred_seq = Some(e.seq);
            break;
        }
        out.push_str(&line);
        last_rendered_seq = last_rendered_seq.max(e.seq);
    }

    if let Some(next_unrendered) = deferred_seq {
        let _ = writeln!(
            out,
            "- Remaining turns from #{next_unrendered} deferred to next prompt (or call context_read)."
        );
        return (next_unrendered - 1).max(last_rendered_seq);
    }
    delta.to_seq
}

pub(super) fn build_turn_summary(body: &str, files: &[FileTouch]) -> String {
    let stripped = strip_fenced_code_blocks(body);
    let compact = head_tail_summary(&stripped, MAX_TURN_SUMMARY_BYTES);
    if !compact.is_empty() {
        return compact;
    }
    if !files.is_empty() {
        let names: Vec<String> = files
            .iter()
            .take(5)
            .map(|f| format!("{}:{}", f.op, f.path))
            .collect();
        return compact_word_boundary(
            &format!("Touched {}", names.join(", ")),
            MAX_TURN_SUMMARY_BYTES,
        );
    }
    "(empty turn)".to_string()
}

fn head_tail_summary(input: &str, max_bytes: usize) -> String {
    let collapsed = input.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.len() <= max_bytes {
        return collapsed;
    }
    let sep = " ... ";
    let budget = max_bytes.saturating_sub(sep.len());
    let head_budget = budget / 2;
    let tail_budget = budget - head_budget;

    let head = word_prefix(&collapsed, head_budget);
    let tail = word_suffix(&collapsed, tail_budget);
    if tail.is_empty() {
        head
    } else {
        format!("{head}{sep}{tail}")
    }
}

fn compact_word_boundary(input: &str, max_bytes: usize) -> String {
    let collapsed = input.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.len() <= max_bytes {
        return collapsed;
    }
    let prefix = word_prefix(&collapsed, max_bytes.saturating_sub(3));
    format!("{prefix}...")
}

fn word_prefix(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut end = max_bytes.min(s.len());
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    let slice = &s[..end];
    if let Some(space) = slice.rfind(' ')
        && space >= end / 2
    {
        return slice[..space].trim_end().to_string();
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
    if let Some(space) = slice.find(' ')
        && space <= slice.len() / 2
    {
        return slice[space + 1..].trim_start().to_string();
    }
    slice.trim_start().to_string()
}

pub(super) fn build_full_body(prompt: &str, body: &str) -> String {
    let combined = match (prompt.is_empty(), body.is_empty()) {
        (true, true) => String::new(),
        (false, true) => format!("User: {prompt}"),
        (true, false) => body.to_string(),
        (false, false) => format!("User: {prompt}\n\nAssistant:\n{body}"),
    };
    truncate_utf8(&combined, MAX_FULL_BODY_BYTES)
}

fn strip_fenced_code_blocks(input: &str) -> String {
    let mut out = Vec::new();
    let mut in_fence = false;
    for line in input.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("```") || trimmed.starts_with("~~~") {
            in_fence = !in_fence;
            continue;
        }
        if !in_fence {
            out.push(trimmed);
        }
    }
    out.join(" ")
}

pub(super) fn compact_one_line(input: &str, max_bytes: usize) -> String {
    let collapsed = input.split_whitespace().collect::<Vec<_>>().join(" ");
    truncate_utf8(&collapsed, max_bytes)
}

fn short_author(author: &str) -> String {
    if let Some((prefix, rest)) = author.split_once(':') {
        let tail: String = rest.chars().take(6).collect();
        if tail.is_empty() {
            prefix.to_string()
        } else {
            format!("{prefix}:{tail}")
        }
    } else {
        author.chars().take(16).collect()
    }
}

fn format_age(secs: i64) -> String {
    let s = secs.max(0);
    if s < 60 {
        format!("{s}s")
    } else if s < 3600 {
        format!("{}m", s / 60)
    } else {
        format!("{}h", s / 3600)
    }
}

pub(super) fn slot_kind_priority(kind: &str) -> u8 {
    match kind {
        "goal" => 0,
        "blocked" => 1,
        "rule" => 2,
        "decision" => 3,
        "dead_end" => 4,
        "question" => 5,
        _ => 6,
    }
}
