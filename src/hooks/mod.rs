mod install;
mod parse;

use std::path::Path;

use serde_json::{Map, Value, json};
use thiserror::Error;

use crate::topics::{
    FileTouch, PollDelivery, PublishTurnRequest, SubscriptionMode, TopicError, TopicStore,
};

use self::parse::{
    extract_explicit_files_array, extract_tool_file_touches, parse_agy_transcript_last_turn,
    parse_claude_transcript_last_turn,
};

pub use self::install::{
    ConnectOptions, HarnessDiagnosis, InstallReport, InstallScope, connect_harnesses,
    diagnose_harnesses, disconnect_harnesses,
};

#[derive(Debug, Error)]
pub enum HookError {
    #[error("topic store error: {0}")]
    Topic(#[from] TopicError),
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("{0}")]
    Config(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Harness {
    Agy,
    Claude,
    Codex,
    Opencode,
}

impl Harness {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Agy => "agy",
            Self::Claude => "claude",
            Self::Codex => "codex",
            Self::Opencode => "opencode",
        }
    }

    pub const fn all() -> [Self; 4] {
        [Self::Agy, Self::Claude, Self::Codex, Self::Opencode]
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookEvent {
    SessionStart,
    UserPrompt,
    PreInvocation,
    PreTool,
    PostTool,
    Stop,
}

/// Process one lifecycle hook stdin JSON payload and return the stdout JSON response (if any).
pub fn handle_hook_event(
    store: &TopicStore,
    harness: Harness,
    event: HookEvent,
    stdin_raw: &str,
) -> Result<Option<String>, HookError> {
    let payload: Value = if stdin_raw.trim().is_empty() {
        Value::Object(Map::new())
    } else {
        match serde_json::from_str(stdin_raw) {
            Ok(v) => v,
            Err(_) => return Ok(default_empty_response(harness, event)),
        }
    };

    match (harness, event) {
        (Harness::Agy | Harness::Opencode, HookEvent::SessionStart) => {
            handle_session_start(store, harness, &payload)?;
            Ok(Some("{}".to_string()))
        }
        (Harness::Agy, HookEvent::PreTool) => handle_agy_pre_tool(store, &payload),
        (Harness::Opencode, HookEvent::PreTool) => handle_opencode_pre_tool(store, &payload),
        (Harness::Agy | Harness::Opencode, HookEvent::PostTool) => {
            handle_post_tool(store, harness, &payload)?;
            Ok(Some("{}".to_string()))
        }
        (Harness::Agy, HookEvent::PreInvocation | HookEvent::UserPrompt) => {
            handle_agy_pre_invocation(store, &payload)
        }
        (Harness::Agy, HookEvent::Stop) => {
            handle_agy_stop(store, &payload)?;
            Ok(Some(json!({ "decision": "stop" }).to_string()))
        }

        (Harness::Claude | Harness::Codex, HookEvent::SessionStart) => {
            handle_session_start(store, harness, &payload)?;
            Ok(None)
        }
        (Harness::Claude | Harness::Codex, HookEvent::UserPrompt | HookEvent::PreInvocation) => {
            handle_claude_codex_prompt(store, harness, &payload)
        }
        (Harness::Claude | Harness::Codex, HookEvent::PreTool) => {
            handle_claude_codex_pre_tool(store, harness, &payload)
        }
        (Harness::Claude | Harness::Codex, HookEvent::PostTool) => {
            handle_post_tool(store, harness, &payload)?;
            Ok(None)
        }
        (Harness::Claude | Harness::Codex, HookEvent::Stop) => {
            handle_claude_codex_stop(store, harness, &payload)?;
            Ok(None)
        }

        (Harness::Opencode, HookEvent::UserPrompt | HookEvent::PreInvocation) => {
            handle_opencode_prompt(store, &payload)
        }
        (Harness::Opencode, HookEvent::Stop) => {
            handle_opencode_stop(store, &payload)?;
            Ok(Some("{}".to_string()))
        }
    }
}

fn default_empty_response(harness: Harness, event: HookEvent) -> Option<String> {
    match (harness, event) {
        (Harness::Agy, HookEvent::Stop) => Some(json!({ "decision": "stop" }).to_string()),
        (Harness::Agy, HookEvent::PreTool) => Some(json!({ "decision": "allow" }).to_string()),
        (Harness::Agy | Harness::Opencode, _) => Some("{}".to_string()),
        (Harness::Claude | Harness::Codex, _) => None,
    }
}

fn handle_session_start(
    store: &TopicStore,
    harness: Harness,
    payload: &Value,
) -> Result<(), HookError> {
    let cwd = extract_cwd(payload);
    let Some(cwd_path) = cwd.as_deref().map(Path::new) else {
        return Ok(());
    };
    let subs = store.resolve_topics_for_cwd(cwd_path)?;
    let session_id = prefixed_session_id(harness, payload);
    store.register_session(
        &subs,
        &session_id,
        harness.as_str(),
        cwd.as_deref().unwrap_or(""),
    )?;
    Ok(())
}

fn handle_agy_pre_invocation(
    store: &TopicStore,
    payload: &Value,
) -> Result<Option<String>, HookError> {
    if payload
        .get("invocationNum")
        .and_then(Value::as_i64)
        .unwrap_or(0)
        != 0
    {
        return Ok(Some("{}".to_string()));
    }
    let cwd = extract_cwd(payload);
    let Some(cwd_str) = cwd.as_deref() else {
        return Ok(Some("{}".to_string()));
    };
    let subs = store.resolve_topics_for_cwd(Path::new(cwd_str))?;
    let session_id = prefixed_session_id(Harness::Agy, payload);
    let prompt = first_str(payload, &["lastUserInput", "prompt"]).unwrap_or("");
    match store.poll_for_prompt(&session_id, Harness::Agy.as_str(), cwd_str, &subs, prompt)? {
        PollDelivery::None => Ok(Some("{}".to_string())),
        PollDelivery::Inject { text, .. } => {
            let out = json!({
                "injectSteps": [
                    {
                        "systemMessage": {
                            "systemMessage": text
                        }
                    }
                ]
            });
            Ok(Some(out.to_string()))
        }
    }
}

fn handle_claude_codex_prompt(
    store: &TopicStore,
    harness: Harness,
    payload: &Value,
) -> Result<Option<String>, HookError> {
    let cwd = extract_cwd(payload);
    let Some(cwd_str) = cwd.as_deref() else {
        return Ok(None);
    };
    let subs = store.resolve_topics_for_cwd(Path::new(cwd_str))?;
    let session_id = prefixed_session_id(harness, payload);
    let prompt = first_str(payload, &["prompt", "user_prompt", "lastUserInput"]).unwrap_or("");
    match store.poll_for_prompt(&session_id, harness.as_str(), cwd_str, &subs, prompt)? {
        PollDelivery::None => Ok(None),
        PollDelivery::Inject { text, .. } => {
            let event_name = first_str(payload, &["hook_event_name"]).unwrap_or("UserPromptSubmit");
            let out = json!({
                "hookSpecificOutput": {
                    "hookEventName": event_name,
                    "additionalContext": text
                }
            });
            Ok(Some(out.to_string()))
        }
    }
}

fn handle_opencode_prompt(
    store: &TopicStore,
    payload: &Value,
) -> Result<Option<String>, HookError> {
    let cwd = extract_cwd(payload);
    let Some(cwd_str) = cwd.as_deref() else {
        return Ok(Some("{}".to_string()));
    };
    let subs = store.resolve_topics_for_cwd(Path::new(cwd_str))?;
    let session_id = prefixed_session_id(Harness::Opencode, payload);
    let prompt = first_str(payload, &["prompt", "text"]).unwrap_or("");
    match store.poll_for_prompt(
        &session_id,
        Harness::Opencode.as_str(),
        cwd_str,
        &subs,
        prompt,
    )? {
        PollDelivery::None => Ok(Some("{}".to_string())),
        PollDelivery::Inject { is_bootstrap, text } => {
            let out = json!({
                "additionalContext": text,
                "isBootstrap": is_bootstrap
            });
            Ok(Some(out.to_string()))
        }
    }
}

fn evaluate_pre_edit(
    store: &TopicStore,
    harness: Harness,
    payload: &Value,
) -> Result<Option<String>, HookError> {
    let cwd = extract_cwd(payload);
    let Some(cwd_str) = cwd.as_deref() else {
        return Ok(None);
    };
    let edit_paths: Vec<String> = extract_tool_file_touches(harness, payload, cwd_str)
        .into_iter()
        .filter(|t| t.op == "edit")
        .map(|t| t.path)
        .collect();
    if edit_paths.is_empty() {
        return Ok(None);
    }
    let subs = store.resolve_topics_for_cwd(Path::new(cwd_str))?;
    let session_id = prefixed_session_id(harness, payload);
    Ok(store.check_pre_edit(&session_id, harness.as_str(), cwd_str, &subs, &edit_paths)?)
}

fn handle_agy_pre_tool(store: &TopicStore, payload: &Value) -> Result<Option<String>, HookError> {
    match evaluate_pre_edit(store, Harness::Agy, payload)? {
        Some(reason) => Ok(Some(
            json!({ "decision": "deny", "reason": reason }).to_string(),
        )),
        None => Ok(Some(json!({ "decision": "allow" }).to_string())),
    }
}

fn handle_claude_codex_pre_tool(
    store: &TopicStore,
    harness: Harness,
    payload: &Value,
) -> Result<Option<String>, HookError> {
    match evaluate_pre_edit(store, harness, payload)? {
        Some(reason) => {
            let out = json!({
                "hookSpecificOutput": {
                    "hookEventName": "PreToolUse",
                    "permissionDecision": "deny",
                    "permissionDecisionReason": reason
                }
            });
            Ok(Some(out.to_string()))
        }
        None => Ok(None),
    }
}

fn handle_opencode_pre_tool(
    store: &TopicStore,
    payload: &Value,
) -> Result<Option<String>, HookError> {
    match evaluate_pre_edit(store, Harness::Opencode, payload)? {
        Some(reason) => Ok(Some(json!({ "block": true, "reason": reason }).to_string())),
        None => Ok(Some("{}".to_string())),
    }
}

fn handle_post_tool(
    store: &TopicStore,
    harness: Harness,
    payload: &Value,
) -> Result<(), HookError> {
    let cwd = extract_cwd(payload);
    let Some(cwd_str) = cwd.as_deref() else {
        return Ok(());
    };
    let session_id = prefixed_session_id(harness, payload);
    stamp_mcp_authors_from_post_tool(store, harness, payload, &session_id, cwd_str)?;

    let touches = extract_tool_file_touches(harness, payload, cwd_str);
    if touches.is_empty() {
        return Ok(());
    }
    let subs = store.resolve_topics_for_cwd(Path::new(cwd_str))?;
    store.record_file_touches(&subs, &session_id, harness.as_str(), cwd_str, &touches)?;
    Ok(())
}

fn stamp_mcp_authors_from_post_tool(
    store: &TopicStore,
    harness: Harness,
    payload: &Value,
    session_id: &str,
    cwd: &str,
) -> Result<(), HookError> {
    let (tool_name, args, response) = match harness {
        Harness::Agy => {
            let tc = payload.get("toolCall");
            let name = tc
                .and_then(|v| v.get("name"))
                .and_then(Value::as_str)
                .unwrap_or("");
            let a = tc.and_then(|v| v.get("args"));
            (name, a, None)
        }
        Harness::Claude | Harness::Codex | Harness::Opencode => {
            let name = first_str(payload, &["tool_name", "tool", "name"]).unwrap_or("");
            let a = payload.get("tool_input").or_else(|| payload.get("args"));
            let r = payload
                .get("tool_response")
                .or_else(|| payload.get("result"));
            (name, a, r)
        }
    };

    let lower = tool_name.to_ascii_lowercase();
    let mut stamped = 0usize;
    if let Some(resp) = response
        && (lower.contains("context_set") || lower.contains("context_post") || lower == "execute")
    {
        let mut refs = Vec::new();
        collect_topic_seq_refs(resp, &mut refs, 0);
        for (topic, seq) in refs {
            if store.stamp_entry_author(&topic, seq, session_id, harness.as_str(), cwd)? {
                stamped += 1;
            }
        }
    }

    if stamped > 0 {
        return Ok(());
    }

    let slot_args = if lower.contains("context_set") {
        args.and_then(Value::as_object)
    } else if lower == "call_mcp_tool" {
        args.and_then(Value::as_object).and_then(|obj| {
            let server = obj.get("ServerName").and_then(Value::as_str).unwrap_or("");
            let tname = obj.get("ToolName").and_then(Value::as_str).unwrap_or("");
            if server.contains("kvar") && tname == "context_set" {
                obj.get("Arguments").and_then(Value::as_object)
            } else {
                None
            }
        })
    } else {
        None
    };

    if let Some(obj) = slot_args
        && let (Some(topic), Some(kind)) = (
            obj.get("topic").and_then(Value::as_str),
            obj.get("kind").and_then(Value::as_str),
        )
    {
        let key = obj.get("key").and_then(Value::as_str);
        let _ = store.stamp_recent_slot_author(topic, kind, key, session_id, harness.as_str(), cwd);
    }
    Ok(())
}

fn collect_topic_seq_refs(val: &Value, out: &mut Vec<(String, i64)>, depth: usize) {
    if depth > 6 {
        return;
    }
    match val {
        Value::Object(map) => {
            if let Some(topic) = map.get("topic").and_then(Value::as_str) {
                let seq = if map.get("challenged").and_then(Value::as_bool) == Some(true) {
                    map.get("challenge_seq").and_then(Value::as_i64)
                } else {
                    map.get("updated_seq")
                        .and_then(Value::as_i64)
                        .or_else(|| map.get("seq").and_then(Value::as_i64))
                };
                if let Some(s) = seq
                    && s > 0
                {
                    out.push((topic.to_string(), s));
                }
            }
            for child in map.values() {
                collect_topic_seq_refs(child, out, depth + 1);
            }
        }
        Value::Array(arr) => {
            for item in arr {
                collect_topic_seq_refs(item, out, depth + 1);
            }
        }
        Value::String(s) => {
            let trimmed = s.trim();
            if (trimmed.starts_with('{') || trimmed.starts_with('['))
                && let Ok(parsed) = serde_json::from_str::<Value>(trimmed)
            {
                collect_topic_seq_refs(&parsed, out, depth + 1);
            }
        }
        _ => {}
    }
}

fn handle_agy_stop(store: &TopicStore, payload: &Value) -> Result<(), HookError> {
    if payload
        .get("continuationActive")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return Ok(());
    }
    if let Some(reason) = first_str(payload, &["terminationReason"])
        && !reason.is_empty()
        && reason != "NO_TOOL_CALL"
    {
        return Ok(());
    }
    let cwd = extract_cwd(payload);
    let Some(cwd_str) = cwd.as_deref() else {
        return Ok(());
    };
    let subs = store.resolve_topics_for_cwd(Path::new(cwd_str))?;
    let session_id = prefixed_session_id(Harness::Agy, payload);

    let (tx_prompt, tx_assistant, tx_files) = first_str(payload, &["transcriptPath"])
        .map(|p| parse_agy_transcript_last_turn(Path::new(p), cwd_str))
        .unwrap_or_default();
    let prompt = first_str(payload, &["lastUserInput"])
        .filter(|s| !s.trim().is_empty())
        .map_or(tx_prompt, str::to_string);
    let assistant = first_str(payload, &["lastAssistantMessage", "last_assistant_message"])
        .filter(|s| !s.trim().is_empty())
        .map_or(tx_assistant, str::to_string);

    publish_to_rw_topics(
        store,
        &subs,
        &TurnCapture {
            session_id: &session_id,
            harness: Harness::Agy,
            cwd: cwd_str,
            prompt: &prompt,
            assistant: &assistant,
            files: &tx_files,
        },
    )
}

fn handle_claude_codex_stop(
    store: &TopicStore,
    harness: Harness,
    payload: &Value,
) -> Result<(), HookError> {
    if payload
        .get("stop_hook_active")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return Ok(());
    }
    let cwd = extract_cwd(payload);
    let Some(cwd_str) = cwd.as_deref() else {
        return Ok(());
    };
    let subs = store.resolve_topics_for_cwd(Path::new(cwd_str))?;
    let session_id = prefixed_session_id(harness, payload);

    let (tx_prompt, tx_assistant, tx_files) =
        first_str(payload, &["transcript_path", "transcriptPath"])
            .map(|p| parse_claude_transcript_last_turn(Path::new(p), cwd_str))
            .unwrap_or_default();

    let prompt = first_str(payload, &["prompt", "last_user_prompt"])
        .filter(|s| !s.trim().is_empty())
        .map_or(tx_prompt, str::to_string);
    let assistant = first_str(payload, &["last_assistant_message", "assistant_message"])
        .filter(|s| !s.trim().is_empty())
        .map_or(tx_assistant, str::to_string);

    publish_to_rw_topics(
        store,
        &subs,
        &TurnCapture {
            session_id: &session_id,
            harness,
            cwd: cwd_str,
            prompt: &prompt,
            assistant: &assistant,
            files: &tx_files,
        },
    )
}

fn handle_opencode_stop(store: &TopicStore, payload: &Value) -> Result<(), HookError> {
    let cwd = extract_cwd(payload);
    let Some(cwd_str) = cwd.as_deref() else {
        return Ok(());
    };
    let subs = store.resolve_topics_for_cwd(Path::new(cwd_str))?;
    let session_id = prefixed_session_id(Harness::Opencode, payload);
    let prompt = first_str(payload, &["prompt", "last_user_prompt"]).unwrap_or("");
    let assistant =
        first_str(payload, &["assistant_message", "last_assistant_message"]).unwrap_or("");
    let files = extract_explicit_files_array(payload, cwd_str);

    publish_to_rw_topics(
        store,
        &subs,
        &TurnCapture {
            session_id: &session_id,
            harness: Harness::Opencode,
            cwd: cwd_str,
            prompt,
            assistant,
            files: &files,
        },
    )
}

struct TurnCapture<'a> {
    session_id: &'a str,
    harness: Harness,
    cwd: &'a str,
    prompt: &'a str,
    assistant: &'a str,
    files: &'a [FileTouch],
}

fn publish_to_rw_topics(
    store: &TopicStore,
    subs: &[crate::topics::TopicSubscription],
    capture: &TurnCapture<'_>,
) -> Result<(), HookError> {
    for sub in subs {
        if sub.mode == SubscriptionMode::Ro {
            continue;
        }
        match store.publish_turn(&PublishTurnRequest {
            topic: &sub.topic,
            session_id: capture.session_id,
            harness: capture.harness.as_str(),
            cwd: capture.cwd,
            kind: "turn",
            prompt: capture.prompt,
            assistant_text: capture.assistant,
            files: capture.files,
            reject_secrets: false,
        }) {
            Ok(_) | Err(TopicError::TopicClosed(_)) => {}
            Err(err) => return Err(err.into()),
        }
    }
    Ok(())
}

fn extract_cwd(payload: &Value) -> Option<String> {
    if let Some(s) = first_str(payload, &["cwd", "directory"])
        && !s.trim().is_empty()
    {
        return Some(s.trim().to_string());
    }
    if let Some(arr) = payload.get("workspacePaths").and_then(Value::as_array)
        && let Some(first) = arr.first().and_then(Value::as_str)
        && !first.trim().is_empty()
    {
        return Some(first.trim().to_string());
    }
    std::env::current_dir()
        .ok()
        .map(|p| p.to_string_lossy().into_owned())
}

fn prefixed_session_id(harness: Harness, payload: &Value) -> String {
    let fallback = fallback_session_id();
    let raw = first_str(
        payload,
        &["session_id", "sessionId", "sessionID", "conversationId"],
    )
    .map(str::trim)
    .filter(|s| !s.is_empty())
    .unwrap_or(&fallback);
    let prefix = format!("{}:", harness.as_str());
    if raw.starts_with(&prefix) {
        raw.to_string()
    } else {
        format!("{prefix}{raw}")
    }
}

fn fallback_session_id() -> String {
    if let Ok(env_id) = std::env::var("KVAR_SESSION_ID")
        && !env_id.trim().is_empty()
    {
        return env_id.trim().to_string();
    }
    #[cfg(unix)]
    {
        format!("pid-{}", std::os::unix::process::parent_id())
    }
    #[cfg(not(unix))]
    {
        format!("pid-{}", std::process::id())
    }
}

fn first_str<'a>(val: &'a Value, keys: &[&str]) -> Option<&'a str> {
    for key in keys {
        if let Some(s) = val.get(*key).and_then(Value::as_str) {
            return Some(s);
        }
    }
    None
}
