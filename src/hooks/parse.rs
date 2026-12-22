use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Component, Path, PathBuf};

use serde_json::Value;

use crate::topics::{FileTouch, detect_git_root};

use super::{Harness, first_str};

const MAX_TRANSCRIPT_TAIL_BYTES: u64 = 128 * 1024;

pub(super) fn extract_explicit_files_array(payload: &Value, cwd: &str) -> Vec<FileTouch> {
    let mut out = Vec::new();
    let Some(arr) = payload.get("files").and_then(Value::as_array) else {
        return out;
    };
    for item in arr {
        if let Some(path) = item.as_str() {
            if let Some(rel) = workspace_relative_path(path, cwd) {
                out.push(FileTouch {
                    path: rel,
                    op: "read".to_string(),
                });
            }
        } else if let Some(obj) = item.as_object()
            && let Some(path) = obj.get("path").and_then(Value::as_str)
            && let Some(rel) = workspace_relative_path(path, cwd)
        {
            let op = obj
                .get("op")
                .and_then(Value::as_str)
                .unwrap_or("read")
                .to_string();
            out.push(FileTouch { path: rel, op });
        }
    }
    out
}

pub(super) fn extract_tool_file_touches(
    harness: Harness,
    payload: &Value,
    cwd: &str,
) -> Vec<FileTouch> {
    let explicit = extract_explicit_files_array(payload, cwd);
    if !explicit.is_empty() {
        return explicit;
    }
    let (tool_name, args) = tool_name_and_args(harness, payload);
    let Some(op) = classify_tool_op(tool_name) else {
        return Vec::new();
    };
    let Some(args_obj) = args.and_then(Value::as_object) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for key in [
        "file_path",
        "notebook_path",
        "Path",
        "path",
        "TargetFile",
        "AbsolutePath",
        "filePath",
    ] {
        if let Some(p) = args_obj.get(key).and_then(Value::as_str)
            && let Some(rel) = workspace_relative_path(p, cwd)
        {
            out.push(FileTouch {
                path: rel,
                op: op.to_string(),
            });
        }
    }
    if op == "edit" {
        for patch_key in ["patchText", "patch", "diff", "command"] {
            if let Some(patch_str) = args_obj.get(patch_key).and_then(Value::as_str) {
                for rel in extract_patch_paths(patch_str, cwd) {
                    out.push(FileTouch {
                        path: rel,
                        op: "edit".to_string(),
                    });
                }
            }
        }
    }
    dedupe_file_touches(out)
}

fn tool_name_and_args(harness: Harness, payload: &Value) -> (&str, Option<&Value>) {
    match harness {
        Harness::Agy => {
            let tc = payload.get("toolCall");
            let name = tc
                .and_then(|v| v.get("name"))
                .and_then(Value::as_str)
                .unwrap_or("");
            (name, tc.and_then(|v| v.get("args")))
        }
        Harness::Claude | Harness::Codex | Harness::Opencode => {
            let name = first_str(payload, &["tool_name", "tool", "name"]).unwrap_or("");
            (
                name,
                payload.get("tool_input").or_else(|| payload.get("args")),
            )
        }
    }
}

pub(super) fn is_git_commit_tool_call(harness: Harness, payload: &Value) -> bool {
    let (tool_name, args) = tool_name_and_args(harness, payload);
    if classify_tool_op(tool_name).is_some() {
        return false;
    }
    let Some(args_obj) = args.and_then(Value::as_object) else {
        return false;
    };
    ["command", "cmd", "CommandLine"]
        .iter()
        .filter_map(|key| args_obj.get(*key))
        .any(|val| match val {
            Value::String(s) => is_git_commit_command(s),
            Value::Array(parts) => {
                let joined = parts
                    .iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join(" ");
                is_git_commit_command(&joined)
            }
            _ => false,
        })
}

fn is_git_commit_command(command: &str) -> bool {
    command
        .split(['\n', ';', '&', '|', '(', ')'])
        .any(segment_is_git_commit)
}

fn segment_is_git_commit(segment: &str) -> bool {
    let mut tokens = segment
        .split_whitespace()
        .skip_while(|t| is_env_assignment(t) || matches!(*t, "sudo" | "command" | "exec" | "time"));
    let Some(bin) = tokens.next() else {
        return false;
    };
    if bin != "git" && !bin.ends_with("/git") {
        return false;
    }
    while let Some(tok) = tokens.next() {
        if matches!(
            tok,
            "-C" | "-c" | "--git-dir" | "--work-tree" | "--namespace"
        ) {
            let _ = tokens.next();
        } else if !tok.starts_with('-') {
            return tok == "commit";
        }
    }
    false
}

fn is_env_assignment(token: &str) -> bool {
    token.split_once('=').is_some_and(|(name, _)| {
        !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
    })
}

fn extract_patch_paths(patch_text: &str, cwd: &str) -> Vec<String> {
    let mut out = Vec::new();
    for line in patch_text.lines() {
        let trimmed = line.trim();
        let raw = trimmed
            .strip_prefix("*** Update File: ")
            .or_else(|| trimmed.strip_prefix("*** Add File: "))
            .or_else(|| trimmed.strip_prefix("*** Delete File: "))
            .or_else(|| trimmed.strip_prefix("*** Move to: "));
        if let Some(p) = raw
            && let Some(rel) = workspace_relative_path(p, cwd)
        {
            out.push(rel);
        }
    }
    out
}

fn classify_tool_op(tool_name: &str) -> Option<&'static str> {
    let lower = tool_name.to_ascii_lowercase();
    if matches!(
        lower.as_str(),
        "edit"
            | "write"
            | "multiedit"
            | "notebookedit"
            | "edit_file"
            | "write_file"
            | "replace_file_content"
            | "multi_replace_file_content"
            | "write_to_file"
            | "apply_patch"
            | "patch"
    ) {
        Some("edit")
    } else if matches!(
        lower.as_str(),
        "read" | "read_file" | "view_file" | "view_code_item"
    ) {
        Some("read")
    } else {
        None
    }
}

fn workspace_relative_path(raw: &str, cwd: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let p = Path::new(trimmed);
    let cwd_trimmed = cwd.trim();
    let rel_str = if cwd_trimmed.is_empty() {
        if p.is_absolute() {
            return None;
        }
        normalize_lexical_path(p)
            .to_string_lossy()
            .replace('\\', "/")
    } else {
        let cwd_path = Path::new(cwd_trimmed);
        let root = detect_git_root(cwd_path).unwrap_or_else(|| cwd_path.to_path_buf());
        let norm_root = normalize_lexical_path(&root);
        let norm_target = normalize_lexical_path(&cwd_path.join(p));
        let stripped = norm_target
            .strip_prefix(&norm_root)
            .or_else(|_| norm_target.strip_prefix(normalize_lexical_path(cwd_path)))
            .ok()?;
        stripped.to_string_lossy().replace('\\', "/")
    };
    if rel_str.is_empty() || rel_str.starts_with("../") || rel_str == ".." {
        return None;
    }
    let first_seg = rel_str.split('/').next().unwrap_or("");
    if matches!(
        first_seg,
        ".git" | ".claude" | ".agents" | ".codex" | ".opencode" | ".gemini"
    ) {
        return None;
    }
    Some(rel_str)
}

fn normalize_lexical_path(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                if !out.pop() {
                    out.push(comp);
                }
            }
            other => out.push(other),
        }
    }
    out
}

fn read_tail_lines(path: &Path) -> Vec<String> {
    let Ok(mut file) = File::open(path) else {
        return Vec::new();
    };
    let Ok(meta) = file.metadata() else {
        return Vec::new();
    };
    let len = meta.len();
    let skipped = len > MAX_TRANSCRIPT_TAIL_BYTES;
    if skipped
        && file
            .seek(SeekFrom::Start(len - MAX_TRANSCRIPT_TAIL_BYTES))
            .is_err()
    {
        return Vec::new();
    }
    let mut buf = String::new();
    if file.read_to_string(&mut buf).is_err() {
        return Vec::new();
    }
    let mut lines = buf.lines();
    if skipped {
        let _ = lines.next();
    }
    lines.map(ToString::to_string).collect()
}

pub(super) fn parse_agy_transcript_last_turn(
    path: &Path,
    cwd: &str,
) -> (String, String, Vec<FileTouch>) {
    let lines = read_tail_lines(path);
    let mut parsed: Vec<Value> = Vec::new();
    for line in &lines {
        if let Ok(v) = serde_json::from_str::<Value>(line) {
            parsed.push(v);
        }
    }
    let last_user_idx = parsed
        .iter()
        .rposition(|v| v.get("type").and_then(Value::as_str) == Some("USER_INPUT"));
    let slice = match last_user_idx {
        Some(idx) => &parsed[idx..],
        None => &parsed[..],
    };

    let mut prompt = String::new();
    let mut assistant = String::new();
    let mut files = Vec::new();

    for entry in slice {
        match entry.get("type").and_then(Value::as_str) {
            Some("USER_INPUT") => {
                if let Some(c) = entry.get("content").and_then(Value::as_str) {
                    prompt = c.to_string();
                }
            }
            Some("PLANNER_RESPONSE") => {
                if let Some(c) = entry.get("content").and_then(Value::as_str)
                    && !c.trim().is_empty()
                {
                    assistant = c.to_string();
                }
                if let Some(tcs) = entry.get("tool_calls").and_then(Value::as_array) {
                    for tc in tcs {
                        let name = tc.get("name").and_then(Value::as_str).unwrap_or("");
                        if let Some(op) = classify_tool_op(name)
                            && let Some(args) = tc.get("args").and_then(Value::as_object)
                        {
                            for key in ["Path", "path", "file_path", "TargetFile"] {
                                if let Some(p) = args.get(key).and_then(Value::as_str)
                                    && let Some(rel) = workspace_relative_path(p, cwd)
                                {
                                    files.push(FileTouch {
                                        path: rel,
                                        op: op.to_string(),
                                    });
                                }
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    }

    (prompt, assistant, dedupe_file_touches(files))
}

pub(super) fn parse_claude_transcript_last_turn(
    path: &Path,
    cwd: &str,
) -> (String, String, Vec<FileTouch>) {
    let lines = read_tail_lines(path);
    let mut parsed: Vec<Value> = Vec::new();
    for line in &lines {
        if let Ok(v) = serde_json::from_str::<Value>(line) {
            parsed.push(v);
        }
    }

    let last_user_idx = parsed.iter().rposition(|v| {
        let is_user_type = v.get("type").and_then(Value::as_str) == Some("user")
            || v.get("role").and_then(Value::as_str) == Some("user");
        is_user_type && !extract_text_from_message(v).is_empty()
    });
    let slice = match last_user_idx {
        Some(idx) => &parsed[idx..],
        None => &parsed[..],
    };

    let mut prompt = String::new();
    let mut assistant = String::new();
    let mut files = Vec::new();

    for entry in slice {
        let role = entry
            .get("type")
            .and_then(Value::as_str)
            .or_else(|| entry.get("role").and_then(Value::as_str));
        if role == Some("user") {
            let text = extract_text_from_message(entry);
            if !text.is_empty() {
                prompt = text;
            }
        } else if role == Some("assistant") {
            let text = extract_text_from_message(entry);
            if !text.is_empty() {
                assistant = text;
            }
            if let Some(parts) = entry
                .get("message")
                .and_then(|m| m.get("content"))
                .and_then(Value::as_array)
            {
                for part in parts {
                    if part.get("type").and_then(Value::as_str) == Some("tool_use") {
                        let name = part.get("name").and_then(Value::as_str).unwrap_or("");
                        if let Some(op) = classify_tool_op(name)
                            && let Some(input) = part.get("input").and_then(Value::as_object)
                        {
                            for key in ["file_path", "path", "Path"] {
                                if let Some(p) = input.get(key).and_then(Value::as_str)
                                    && let Some(rel) = workspace_relative_path(p, cwd)
                                {
                                    files.push(FileTouch {
                                        path: rel,
                                        op: op.to_string(),
                                    });
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    (prompt, assistant, dedupe_file_touches(files))
}

fn extract_text_from_message(entry: &Value) -> String {
    let content = entry
        .get("message")
        .and_then(|m| m.get("content"))
        .or_else(|| entry.get("content"));
    match content {
        Some(Value::String(s)) => s.trim().to_string(),
        Some(Value::Array(parts)) => {
            let mut texts = Vec::new();
            for p in parts {
                if p.get("type").and_then(Value::as_str) == Some("text")
                    && let Some(t) = p.get("text").and_then(Value::as_str)
                    && !t.trim().is_empty()
                {
                    texts.push(t.trim());
                }
            }
            texts.join("\n")
        }
        _ => String::new(),
    }
}

fn dedupe_file_touches(touches: Vec<FileTouch>) -> Vec<FileTouch> {
    let mut out: Vec<FileTouch> = Vec::new();
    for t in touches {
        if let Some(existing) = out.iter_mut().find(|e| e.path == t.path) {
            if t.op == "edit" {
                existing.op = "edit".to_string();
            }
        } else {
            out.push(t);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::{extract_tool_file_touches, is_git_commit_command, is_git_commit_tool_call};
    use crate::hooks::Harness;

    fn shell_payload(harness: Harness, command: &str) -> Value {
        match harness {
            Harness::Claude => json!({
                "session_id": "s",
                "cwd": "/repo",
                "hook_event_name": "PreToolUse",
                "tool_name": "Bash",
                "tool_input": { "command": command, "description": "run" }
            }),
            Harness::Codex => json!({
                "session_id": "s",
                "turn_id": "t",
                "cwd": "/repo",
                "hook_event_name": "PreToolUse",
                "model": "gpt-5",
                "permission_mode": "default",
                "tool_name": "Bash",
                "tool_use_id": "call_1",
                "tool_input": { "command": command }
            }),
            Harness::Agy => json!({
                "conversationId": "c",
                "workspacePaths": ["/repo"],
                "cwd": "/repo",
                "hookEventName": "PreToolUse",
                "stepIdx": 3,
                "toolCall": {
                    "id": "toolu_01",
                    "name": "run_command",
                    "args": { "CommandLine": command }
                }
            }),
            Harness::Opencode => json!({
                "session_id": "s",
                "cwd": "/repo",
                "tool": "shell",
                "args": { "command": command }
            }),
        }
    }

    #[test]
    fn shell_tool_commit_is_detected_in_every_harness_payload_shape() {
        for harness in Harness::all() {
            assert!(
                is_git_commit_tool_call(
                    harness,
                    &shell_payload(harness, "git add -A && git commit -m 'fix: rounding'")
                ),
                "{} commit must be detected",
                harness.as_str()
            );
            assert!(
                !is_git_commit_tool_call(
                    harness,
                    &shell_payload(harness, "git status && cargo test")
                ),
                "{} non-commit must be ignored",
                harness.as_str()
            );
        }
    }

    #[test]
    fn edit_tools_are_never_treated_as_commits() {
        let codex_patch = json!({
            "tool_name": "apply_patch",
            "tool_input": { "command": "*** Begin Patch\n*** Update File: notes.md\n@@\n+git commit -m wip\n*** End Patch" }
        });
        assert!(!is_git_commit_tool_call(Harness::Codex, &codex_patch));
        let agy_write = json!({
            "toolCall": {
                "name": "write_to_file",
                "args": { "TargetFile": "/repo/a.sh", "CommandLine": "git commit -m wip" }
            }
        });
        assert!(!is_git_commit_tool_call(Harness::Agy, &agy_write));
    }

    #[test]
    fn codex_apply_patch_command_field_yields_edited_paths() {
        let payload = json!({
            "tool_name": "apply_patch",
            "tool_input": { "command": "*** Begin Patch\n*** Update File: src/refunds.rs\n@@\n-a\n+b\n*** Add File: src/fx.rs\n+c\n*** End Patch" }
        });
        let touches = extract_tool_file_touches(Harness::Codex, &payload, "");
        let paths: Vec<(&str, &str)> = touches
            .iter()
            .map(|t| (t.path.as_str(), t.op.as_str()))
            .collect();
        assert_eq!(paths, [("src/refunds.rs", "edit"), ("src/fx.rs", "edit")]);
    }

    #[test]
    fn git_commit_detection_matches_real_commits_only() {
        for cmd in [
            "git commit -m 'fix: rounding'",
            "git add -A && git commit -m wip",
            "cd billing; GIT_AUTHOR_NAME=x git -c user.name=x commit --amend",
            "/usr/bin/git -C ../repo commit -am msg",
            "cargo test\ngit commit -m done",
        ] {
            assert!(is_git_commit_command(cmd), "expected commit: {cmd}");
        }
        for cmd in [
            "git status",
            "git log --grep commit",
            "git commit-tree HEAD^{tree}",
            "git show commit",
            "echo git commit",
            "cat docs/git-commit.md",
        ] {
            assert!(!is_git_commit_command(cmd), "unexpected commit: {cmd}");
        }
    }
}
