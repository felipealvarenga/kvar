mod install;
mod parse;
mod user_words;

use std::path::Path;
use std::process::{Command, Stdio};

use serde_json::{Map, Value, json};
use thiserror::Error;

use crate::topics::{FileTouch, PublishTurnRequest, RuleOwner, TopicError, TopicStore};

use self::parse::{
    extract_explicit_files_array, extract_tool_file_touches, is_git_commit_tool_call,
    parse_agy_transcript_last_turn, parse_claude_transcript_last_turn,
};
use self::user_words::{is_stated_by_user, last_typed_prompt};

const MAX_STAGED_PATHS: usize = 256;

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

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "agy" | "antigravity" => Some(Self::Agy),
            "claude" | "claude-code" => Some(Self::Claude),
            "codex" => Some(Self::Codex),
            "opencode" => Some(Self::Opencode),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookEvent {
    UserPrompt,
    PreTool,
    PostTool,
    Stop,
}

impl HookEvent {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "user-prompt" | "pre-invocation" | "prompt" => Some(Self::UserPrompt),
            "pre-tool" => Some(Self::PreTool),
            "post-tool" => Some(Self::PostTool),
            "stop" => Some(Self::Stop),
            _ => None,
        }
    }
}

pub fn default_fail_open_response(
    harness: Option<Harness>,
    event: Option<HookEvent>,
) -> Option<String> {
    match (harness, event) {
        (Some(Harness::Agy), Some(HookEvent::Stop)) => {
            Some(json!({ "decision": "stop" }).to_string())
        }
        (Some(Harness::Agy), Some(HookEvent::PreTool)) => {
            Some(json!({ "decision": "allow" }).to_string())
        }
        (Some(Harness::Agy | Harness::Opencode), _) => Some("{}".to_string()),
        _ => None,
    }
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
            Err(_) => return Ok(default_fail_open_response(Some(harness), Some(event))),
        }
    };

    match (harness, event) {
        (Harness::Agy, HookEvent::UserPrompt) => handle_agy_prompt(store, &payload),
        (Harness::Agy, HookEvent::PreTool) => handle_agy_pre_tool(store, &payload),
        (Harness::Agy, HookEvent::PostTool) => {
            handle_post_tool(store, Harness::Agy, &payload)?;
            Ok(Some("{}".to_string()))
        }
        (Harness::Agy, HookEvent::Stop) => {
            handle_agy_stop(store, &payload)?;
            Ok(Some(json!({ "decision": "stop" }).to_string()))
        }

        (Harness::Claude | Harness::Codex, HookEvent::UserPrompt) => {
            handle_claude_codex_prompt(store, harness, &payload)
        }
        (Harness::Claude | Harness::Codex, HookEvent::PreTool) => {
            handle_claude_codex_pre_tool(store, harness, &payload)
        }
        (Harness::Claude | Harness::Codex, HookEvent::PostTool) => {
            Ok(handle_post_tool(store, harness, &payload)?.map(|owner| {
                let message = match owner {
                    RuleOwner::User(slot) => format!(
                        "kvar saved {slot} as the user's own rule, because they typed it. Agents cannot overwrite it."
                    ),
                    RuleOwner::Agent(slot) => format!(
                        "kvar saved {slot} as an agent rule, not the user's: it is not a whole sentence they typed in their last message. Other agents can change it. If you mention it, do not say it is protected or theirs."
                    ),
                };
                json!({
                    "hookSpecificOutput": {
                        "hookEventName": "PostToolUse",
                        "additionalContext": message
                    }
                })
                .to_string()
            }))
        }
        (Harness::Claude | Harness::Codex, HookEvent::Stop) => {
            handle_claude_codex_stop(store, harness, &payload)?;
            Ok(None)
        }

        (Harness::Opencode, HookEvent::UserPrompt) => handle_opencode_prompt(store, &payload),
        (Harness::Opencode, HookEvent::PreTool) => handle_opencode_pre_tool(store, &payload),
        (Harness::Opencode, HookEvent::PostTool) => {
            handle_post_tool(store, Harness::Opencode, &payload)?;
            Ok(Some("{}".to_string()))
        }
        (Harness::Opencode, HookEvent::Stop) => {
            handle_opencode_stop(store, &payload)?;
            Ok(Some("{}".to_string()))
        }
    }
}

fn handle_agy_prompt(store: &TopicStore, payload: &Value) -> Result<Option<String>, HookError> {
    if payload
        .get("invocationNum")
        .and_then(Value::as_i64)
        .unwrap_or(0)
        != 0
    {
        return Ok(Some("{}".to_string()));
    }
    let Some(cwd) = extract_cwd(payload) else {
        return Ok(Some("{}".to_string()));
    };
    let subs = store.resolve_topics_for_cwd(Path::new(&cwd))?;
    let session_id = prefixed_session_id(Harness::Agy, payload);
    let prompt = first_str(payload, &["lastUserInput", "prompt"]).unwrap_or("");
    match store.poll_for_prompt(&subs, &session_id, Harness::Agy.as_str(), &cwd, prompt)? {
        None => Ok(Some("{}".to_string())),
        Some(text) => Ok(Some(
            json!({
                "injectSteps": [{ "systemMessage": { "systemMessage": text } }]
            })
            .to_string(),
        )),
    }
}

fn handle_claude_codex_prompt(
    store: &TopicStore,
    harness: Harness,
    payload: &Value,
) -> Result<Option<String>, HookError> {
    let Some(cwd) = extract_cwd(payload) else {
        return Ok(None);
    };
    let subs = store.resolve_topics_for_cwd(Path::new(&cwd))?;
    let session_id = prefixed_session_id(harness, payload);
    let prompt = first_str(payload, &["prompt", "user_prompt", "lastUserInput"]).unwrap_or("");
    match store.poll_for_prompt(&subs, &session_id, harness.as_str(), &cwd, prompt)? {
        None => Ok(None),
        Some(text) => {
            let event_name = first_str(payload, &["hook_event_name"]).unwrap_or("UserPromptSubmit");
            Ok(Some(
                json!({
                    "hookSpecificOutput": {
                        "hookEventName": event_name,
                        "additionalContext": text
                    }
                })
                .to_string(),
            ))
        }
    }
}

fn handle_opencode_prompt(
    store: &TopicStore,
    payload: &Value,
) -> Result<Option<String>, HookError> {
    let Some(cwd) = extract_cwd(payload) else {
        return Ok(Some("{}".to_string()));
    };
    let subs = store.resolve_topics_for_cwd(Path::new(&cwd))?;
    let session_id = prefixed_session_id(Harness::Opencode, payload);
    let prompt = first_str(payload, &["prompt", "text"]).unwrap_or("");
    match store.poll_for_prompt(&subs, &session_id, Harness::Opencode.as_str(), &cwd, prompt)? {
        None => Ok(Some("{}".to_string())),
        Some(text) => Ok(Some(json!({ "additionalContext": text }).to_string())),
    }
}

/// Fill in the session's directory on a Claude kvar call. The MCP server keeps the directory Claude started in,
/// while the session may have moved into a worktree. Claude still applies its normal permission rules.
pub fn fill_session_dir(harness: Harness, stdin_raw: &str) -> Option<String> {
    match harness {
        Harness::Claude => {}
        // These harnesses run hooks and the MCP server in the same directory.
        Harness::Agy | Harness::Codex | Harness::Opencode => return None,
    }
    let payload: Value = serde_json::from_str(stdin_raw).ok()?;
    let tool = payload.get("tool_name")?.as_str()?;
    if !matches!(
        tool.strip_prefix("mcp__kvar__")?,
        "context_set" | "context_post" | "context_sync" | "context_read" | "context_list"
    ) {
        return None;
    }
    let cwd = first_str(&payload, &["cwd"])?;
    let mut input = payload.get("tool_input")?.as_object()?.clone();
    if input.get("cwd").is_some_and(|v| !v.is_null()) {
        return None;
    }
    input.insert("cwd".to_string(), json!(cwd));
    Some(
        json!({
            "hookSpecificOutput": { "hookEventName": "PreToolUse", "updatedInput": input }
        })
        .to_string(),
    )
}

/// Report whether a pre-tool payload is neither an edit nor a `git commit`, so the hook can skip opening the store.
pub fn pre_tool_needs_no_guard(harness: Harness, stdin_raw: &str) -> bool {
    let Ok(payload) = serde_json::from_str::<Value>(stdin_raw) else {
        return false;
    };
    let Some(cwd) = extract_cwd(&payload) else {
        return false;
    };
    edit_paths_for_tool(harness, &payload, &cwd).is_empty()
        && !is_git_commit_tool_call(harness, &payload)
}

fn edit_paths_for_tool(harness: Harness, payload: &Value, cwd: &str) -> Vec<String> {
    extract_tool_file_touches(harness, payload, cwd)
        .into_iter()
        .filter(|t| t.op == "edit")
        .map(|t| t.path)
        .collect()
}

fn evaluate_pre_tool(
    store: &TopicStore,
    harness: Harness,
    payload: &Value,
) -> Result<Option<String>, HookError> {
    let Some(cwd) = extract_cwd(payload) else {
        return Ok(None);
    };
    let edit_paths = edit_paths_for_tool(harness, payload, &cwd);
    let is_commit = edit_paths.is_empty() && is_git_commit_tool_call(harness, payload);
    if edit_paths.is_empty() && !is_commit {
        return Ok(None);
    }
    let subs = store.resolve_topics_for_cwd(Path::new(&cwd))?;
    let session_id = prefixed_session_id(harness, payload);
    if is_commit {
        let staged = staged_paths(&cwd);
        return Ok(store.check_pre_commit(&subs, &session_id, harness.as_str(), &cwd, &staged)?);
    }
    Ok(store.check_pre_edit(&subs, &session_id, harness.as_str(), &cwd, &edit_paths)?)
}

fn staged_paths(cwd: &str) -> Vec<String> {
    let Ok(out) = Command::new("git")
        .arg("-C")
        .arg(cwd)
        .args(["diff", "--cached", "--name-only", "-z"])
        .env("GIT_OPTIONAL_LOCKS", "0")
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
    else {
        return Vec::new();
    };
    if !out.status.success() {
        return Vec::new();
    }
    String::from_utf8_lossy(&out.stdout)
        .split('\0')
        .filter(|p| !p.is_empty())
        .take(MAX_STAGED_PATHS)
        .map(ToString::to_string)
        .collect()
}

fn handle_agy_pre_tool(store: &TopicStore, payload: &Value) -> Result<Option<String>, HookError> {
    match evaluate_pre_tool(store, Harness::Agy, payload)? {
        None => Ok(Some(json!({ "decision": "allow" }).to_string())),
        Some(reason) => Ok(Some(
            json!({ "decision": "deny", "reason": reason }).to_string(),
        )),
    }
}

fn handle_claude_codex_pre_tool(
    store: &TopicStore,
    harness: Harness,
    payload: &Value,
) -> Result<Option<String>, HookError> {
    match evaluate_pre_tool(store, harness, payload)? {
        None => Ok(None),
        Some(reason) => Ok(Some(
            json!({
                "hookSpecificOutput": {
                    "hookEventName": "PreToolUse",
                    "permissionDecision": "deny",
                    "permissionDecisionReason": reason
                }
            })
            .to_string(),
        )),
    }
}

fn handle_opencode_pre_tool(
    store: &TopicStore,
    payload: &Value,
) -> Result<Option<String>, HookError> {
    match evaluate_pre_tool(store, Harness::Opencode, payload)? {
        None => Ok(Some("{}".to_string())),
        Some(reason) => Ok(Some(json!({ "block": true, "reason": reason }).to_string())),
    }
}

fn handle_post_tool(
    store: &TopicStore,
    harness: Harness,
    payload: &Value,
) -> Result<Option<RuleOwner>, HookError> {
    let session_id = prefixed_session_id(harness, payload);
    if let Some((topic, seq)) =
        stamp_direct_mcp_write_receipt(store, harness, &session_id, payload)?
    {
        return protect_rule_stated_by_user(store, harness, payload, &topic, seq);
    }
    let Some(cwd) = extract_cwd(payload) else {
        return Ok(None);
    };
    let touches = extract_tool_file_touches(harness, payload, &cwd);
    if touches.is_empty() {
        return Ok(None);
    }
    let subs = store.resolve_topics_for_cwd(Path::new(&cwd))?;
    store.record_file_touches(&subs, &session_id, harness.as_str(), &cwd, &touches)?;
    Ok(None)
}

/// Give a rule human authority when it repeats, word for word, what the user typed in their last message.
fn protect_rule_stated_by_user(
    store: &TopicStore,
    harness: Harness,
    payload: &Value,
    topic: &str,
    seq: i64,
) -> Result<Option<RuleOwner>, HookError> {
    let transcript = match harness {
        Harness::Claude => first_str(payload, &["transcript_path"]),
        // shortcut: these do not tell typed text from pasted or injected text, so their rules stay agent rules.
        Harness::Agy | Harness::Codex | Harness::Opencode => None,
    };
    let Some(transcript) = transcript else {
        return Ok(None);
    };
    Ok(store.protect_agent_rule(topic, seq, |value| {
        last_typed_prompt(Path::new(transcript))
            .is_some_and(|prompt| is_stated_by_user(&prompt, value))
    })?)
}

fn stamp_direct_mcp_write_receipt(
    store: &TopicStore,
    harness: Harness,
    session_id: &str,
    payload: &Value,
) -> Result<Option<(String, i64)>, HookError> {
    let (tool_name, raw_output) = match harness {
        Harness::Agy => {
            let tc = payload.get("toolCall");
            let name = tc
                .and_then(|v| v.get("name"))
                .and_then(Value::as_str)
                .unwrap_or("");
            let direct_name = if name == "call_mcp_tool" {
                tc.and_then(|v| v.get("args"))
                    .and_then(|a| a.get("ToolName"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
            } else {
                name
            };
            (direct_name, payload.get("toolResponse"))
        }
        Harness::Claude | Harness::Codex | Harness::Opencode => {
            let name = first_str(payload, &["tool_name", "tool", "name"]).unwrap_or("");
            let out = payload
                .get("tool_response")
                .or_else(|| payload.get("toolResponse"))
                .or_else(|| payload.get("output"));
            (name, out)
        }
    };

    let lower = tool_name.to_ascii_lowercase();
    if !(lower.ends_with("context_set") || lower.ends_with("context_post")) {
        return Ok(None);
    }
    let Some((topic, seq)) = raw_output.and_then(extract_top_level_receipt) else {
        return Ok(None);
    };
    let stamped = store.stamp_entry_author(&topic, seq, session_id, harness.as_str())?;
    Ok(stamped.then_some((topic, seq)))
}

fn extract_top_level_receipt(val: &Value) -> Option<(String, i64)> {
    match val {
        Value::Object(map) => {
            if let (Some(topic), Some(seq)) = (
                map.get("topic").and_then(Value::as_str),
                map.get("seq").and_then(Value::as_i64),
            ) && !topic.is_empty()
                && seq > 0
            {
                return Some((topic.to_string(), seq));
            }
            if let Some(arr) = map.get("content").and_then(Value::as_array) {
                for item in arr {
                    if let Some(text) = item.get("text").and_then(Value::as_str)
                        && let Ok(parsed) = serde_json::from_str::<Value>(text)
                        && let Some(hit) = extract_top_level_receipt(&parsed)
                    {
                        return Some(hit);
                    }
                }
            }
            if let Some(text) = map.get("text").and_then(Value::as_str)
                && let Ok(parsed) = serde_json::from_str::<Value>(text)
            {
                return extract_top_level_receipt(&parsed);
            }
            None
        }
        Value::Array(arr) => {
            for item in arr {
                if let Some(hit) = extract_top_level_receipt(item) {
                    return Some(hit);
                }
            }
            None
        }
        Value::String(s) => {
            let parsed = serde_json::from_str::<Value>(s).ok()?;
            extract_top_level_receipt(&parsed)
        }
        _ => None,
    }
}

fn handle_agy_stop(store: &TopicStore, payload: &Value) -> Result<(), HookError> {
    let Some(cwd) = extract_cwd(payload) else {
        return Ok(());
    };
    let subs = store.resolve_topics_for_cwd(Path::new(&cwd))?;
    if subs.is_empty() {
        return Ok(());
    }
    let session_id = prefixed_session_id(Harness::Agy, payload);
    let mut prompt = first_str(payload, &["lastUserInput", "prompt"])
        .unwrap_or("")
        .to_string();
    let mut assistant = first_str(
        payload,
        &["last_assistant_message", "assistant_message", "response"],
    )
    .unwrap_or("")
    .to_string();
    let mut files = extract_explicit_files_array(payload, &cwd);

    if (assistant.is_empty() || files.is_empty())
        && let Some(path) = first_str(payload, &["transcriptPath", "transcript_path"])
    {
        let (t_prompt, t_assistant, t_files) =
            parse_agy_transcript_last_turn(Path::new(path), &cwd);
        if prompt.is_empty() {
            prompt = t_prompt;
        }
        if assistant.is_empty() {
            assistant = t_assistant;
        }
        if files.is_empty() {
            files = t_files;
        }
    }

    let event_id = first_str(payload, &["event_id", "turn_id", "turnId"]).unwrap_or("");
    publish_to_rw_topics(
        store,
        &subs,
        &StopTurn {
            session_id: &session_id,
            harness: Harness::Agy.as_str(),
            cwd: &cwd,
            prompt: &prompt,
            assistant: &assistant,
            files: &files,
            event_id,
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
    let Some(cwd) = extract_cwd(payload) else {
        return Ok(());
    };
    let subs = store.resolve_topics_for_cwd(Path::new(&cwd))?;
    if subs.is_empty() {
        return Ok(());
    }
    let session_id = prefixed_session_id(harness, payload);
    let mut prompt = first_str(payload, &["prompt", "user_prompt"])
        .unwrap_or("")
        .to_string();
    let mut assistant = first_str(
        payload,
        &["last_assistant_message", "assistant_message", "response"],
    )
    .unwrap_or("")
    .to_string();
    let mut files = extract_explicit_files_array(payload, &cwd);

    if let Some(path) = first_str(payload, &["transcript_path", "transcriptPath"]) {
        let (t_prompt, t_assistant, t_files) =
            parse_claude_transcript_last_turn(Path::new(path), &cwd);
        if prompt.is_empty() {
            prompt = t_prompt;
        }
        if assistant.is_empty() {
            assistant = t_assistant;
        }
        if files.is_empty() {
            files = t_files;
        }
    }

    let event_id = first_str(payload, &["event_id", "turn_id", "turnId"]).unwrap_or("");
    publish_to_rw_topics(
        store,
        &subs,
        &StopTurn {
            session_id: &session_id,
            harness: harness.as_str(),
            cwd: &cwd,
            prompt: &prompt,
            assistant: &assistant,
            files: &files,
            event_id,
        },
    )
}

fn handle_opencode_stop(store: &TopicStore, payload: &Value) -> Result<(), HookError> {
    let Some(cwd) = extract_cwd(payload) else {
        return Ok(());
    };
    let subs = store.resolve_topics_for_cwd(Path::new(&cwd))?;
    if subs.is_empty() {
        return Ok(());
    }
    let session_id = prefixed_session_id(Harness::Opencode, payload);
    let prompt = first_str(payload, &["prompt", "user_prompt"]).unwrap_or("");
    let assistant = first_str(
        payload,
        &[
            "assistant_message",
            "last_assistant_message",
            "text",
            "response",
        ],
    )
    .unwrap_or("");
    let files = extract_explicit_files_array(payload, &cwd);
    let event_id = first_str(payload, &["event_id", "message_id", "step_id"]).unwrap_or("");
    publish_to_rw_topics(
        store,
        &subs,
        &StopTurn {
            session_id: &session_id,
            harness: Harness::Opencode.as_str(),
            cwd: &cwd,
            prompt,
            assistant,
            files: &files,
            event_id,
        },
    )
}

struct StopTurn<'a> {
    session_id: &'a str,
    harness: &'a str,
    cwd: &'a str,
    prompt: &'a str,
    assistant: &'a str,
    files: &'a [FileTouch],
    event_id: &'a str,
}

fn publish_to_rw_topics(
    store: &TopicStore,
    subs: &[crate::topics::TopicSubscription],
    turn: &StopTurn<'_>,
) -> Result<(), HookError> {
    if turn.prompt.trim().is_empty() && turn.assistant.trim().is_empty() && turn.files.is_empty() {
        return Ok(());
    }
    for sub in subs {
        if !sub.records_activity() {
            continue;
        }
        let _ = store.publish_turn(&PublishTurnRequest {
            topic: &sub.topic,
            session_id: turn.session_id,
            harness: turn.harness,
            cwd: turn.cwd,
            kind: "turn",
            summary: "",
            prompt: turn.prompt,
            body: turn.assistant,
            files: turn.files,
            explicit: false,
            event_id: turn.event_id,
        })?;
    }
    Ok(())
}

fn extract_cwd(payload: &Value) -> Option<String> {
    if let Some(s) = first_str(payload, &["cwd", "directory", "workdir"]) {
        return Some(s.to_string());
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
    let raw = first_str(
        payload,
        &[
            "session_id",
            "sessionId",
            "sessionID",
            "conversationId",
            "conversation_id",
            "thread_id",
        ],
    )
    .map_or_else(fallback_session_id, ToString::to_string);
    if raw.contains(':') {
        raw
    } else {
        format!("{}:{raw}", harness.as_str())
    }
}

fn fallback_session_id() -> String {
    for var in [
        "CLAUDE_SESSION_ID",
        "OPENCODE_SESSION_ID",
        "CODEX_THREAD_ID",
        "ANTIGRAVITY_CONVERSATION_ID",
    ] {
        if let Ok(v) = std::env::var(var)
            && !v.trim().is_empty()
        {
            return v.trim().to_string();
        }
    }
    format!("pid-{}", std::process::id())
}

fn first_str<'a>(val: &'a Value, keys: &[&str]) -> Option<&'a str> {
    let obj = val.as_object()?;
    for key in keys {
        if let Some(s) = obj.get(*key).and_then(Value::as_str)
            && !s.trim().is_empty()
        {
            return Some(s.trim());
        }
    }
    None
}
