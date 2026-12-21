use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::{Map, Value, json};

use crate::db::set_private_file_perms;

use super::{Harness, HookError};

const KVAR_HOOK_MARKER: &str = "kvar hook ";
const KVAR_TOML_START: &str = "# BEGIN kvar managed mcp";
const KVAR_TOML_END: &str = "# END kvar managed mcp";
static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstallScope {
    Global,
    Project,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnectOptions {
    pub hooks: bool,
    pub mcp: bool,
    pub dry_run: bool,
}

impl Default for ConnectOptions {
    fn default() -> Self {
        Self {
            hooks: true,
            mcp: true,
            dry_run: false,
        }
    }
}

#[derive(Debug, Clone)]
pub struct InstallReport {
    pub harness: Harness,
    pub component: &'static str,
    pub path: PathBuf,
    pub action: String,
}

#[derive(Debug, Clone)]
pub struct HarnessDiagnosis {
    pub harness: Harness,
    pub binary_on_path: bool,
    pub hooks_installed: bool,
    pub mcp_installed: bool,
    pub hooks_path: PathBuf,
    pub mcp_path: PathBuf,
}

pub fn connect_harnesses(
    targets: &[Harness],
    scope: InstallScope,
    project_dir: Option<&Path>,
    kvar_bin: &str,
    opts: ConnectOptions,
) -> Result<Vec<InstallReport>, HookError> {
    let mut reports = Vec::new();
    for &harness in targets {
        if opts.hooks {
            reports.push(match harness {
                Harness::Claude => {
                    install_claude_hooks(scope, project_dir, kvar_bin, opts.dry_run)?
                }
                Harness::Codex => install_codex_hooks(scope, project_dir, kvar_bin, opts.dry_run)?,
                Harness::Agy => install_agy_hooks(scope, project_dir, kvar_bin, opts.dry_run)?,
                Harness::Opencode => {
                    install_opencode_plugin(scope, project_dir, kvar_bin, opts.dry_run)?
                }
            });
        }
        if opts.mcp {
            reports.push(match harness {
                Harness::Claude => install_claude_mcp(scope, project_dir, kvar_bin, opts.dry_run)?,
                Harness::Codex => install_codex_mcp(scope, project_dir, kvar_bin, opts.dry_run)?,
                Harness::Agy => install_agy_mcp(scope, project_dir, kvar_bin, opts.dry_run)?,
                Harness::Opencode => {
                    install_opencode_mcp(scope, project_dir, kvar_bin, opts.dry_run)?
                }
            });
        }
    }
    Ok(reports)
}

pub fn disconnect_harnesses(
    targets: &[Harness],
    scope: InstallScope,
    project_dir: Option<&Path>,
    opts: ConnectOptions,
) -> Result<Vec<InstallReport>, HookError> {
    let mut reports = Vec::new();
    for &harness in targets {
        if opts.hooks {
            reports.push(match harness {
                Harness::Claude => uninstall_claude_hooks(scope, project_dir, opts.dry_run)?,
                Harness::Codex => uninstall_codex_hooks(scope, project_dir, opts.dry_run)?,
                Harness::Agy => uninstall_agy_hooks(scope, project_dir, opts.dry_run)?,
                Harness::Opencode => uninstall_opencode_plugin(scope, project_dir, opts.dry_run)?,
            });
        }
        if opts.mcp {
            reports.push(match harness {
                Harness::Claude => uninstall_claude_mcp(scope, project_dir, opts.dry_run)?,
                Harness::Codex => uninstall_codex_mcp(scope, project_dir, opts.dry_run)?,
                Harness::Agy => uninstall_agy_mcp(scope, project_dir, opts.dry_run)?,
                Harness::Opencode => uninstall_opencode_mcp(scope, project_dir, opts.dry_run)?,
            });
        }
    }
    Ok(reports)
}

pub fn diagnose_harnesses(
    scope: InstallScope,
    project_dir: Option<&Path>,
) -> Result<Vec<HarnessDiagnosis>, HookError> {
    let mut out = Vec::new();
    for harness in Harness::all() {
        let bin_name = match harness {
            Harness::Claude => "claude",
            Harness::Opencode => "opencode",
            Harness::Agy => "agy",
            Harness::Codex => "codex",
        };
        let (hooks_path, hooks_installed) = inspect_hooks(harness, scope, project_dir)?;
        let (mcp_path, mcp_installed) = inspect_mcp(harness, scope, project_dir)?;
        out.push(HarnessDiagnosis {
            harness,
            binary_on_path: binary_exists_on_path(bin_name),
            hooks_installed,
            mcp_installed,
            hooks_path,
            mcp_path,
        });
    }
    Ok(out)
}

fn inspect_hooks(
    harness: Harness,
    scope: InstallScope,
    project_dir: Option<&Path>,
) -> Result<(PathBuf, bool), HookError> {
    match harness {
        Harness::Claude => {
            let p = base_dir(scope, project_dir)?
                .join(".claude")
                .join("settings.json");
            let ok =
                p.is_file() && fs::read_to_string(&p).is_ok_and(|s| s.contains(KVAR_HOOK_MARKER));
            Ok((p, ok))
        }
        Harness::Codex => {
            let p = codex_dir(scope, project_dir)?.join("hooks.json");
            let ok =
                p.is_file() && fs::read_to_string(&p).is_ok_and(|s| s.contains(KVAR_HOOK_MARKER));
            Ok((p, ok))
        }
        Harness::Agy => {
            let p = agy_hooks_path(scope, project_dir)?;
            let ok =
                p.is_file() && read_json_object_or_empty(&p).is_ok_and(|m| m.contains_key("kvar"));
            Ok((p, ok))
        }
        Harness::Opencode => {
            let p = opencode_plugin_dir(scope, project_dir)?.join("index.ts");
            Ok((p.clone(), p.is_file()))
        }
    }
}

fn inspect_mcp(
    harness: Harness,
    scope: InstallScope,
    project_dir: Option<&Path>,
) -> Result<(PathBuf, bool), HookError> {
    match harness {
        Harness::Claude => {
            let p = claude_mcp_path(scope, project_dir)?;
            let ok = p.is_file()
                && read_json_object_or_empty(&p).is_ok_and(|m| {
                    m.get("mcpServers")
                        .and_then(Value::as_object)
                        .is_some_and(|s| s.contains_key("kvar"))
                });
            Ok((p, ok))
        }
        Harness::Agy => {
            let p = agy_mcp_path(scope, project_dir)?;
            let ok = p.is_file()
                && read_json_object_or_empty(&p).is_ok_and(|m| {
                    m.get("mcpServers")
                        .and_then(Value::as_object)
                        .is_some_and(|s| s.contains_key("kvar"))
                });
            Ok((p, ok))
        }
        Harness::Opencode => {
            let p = opencode_config_path(scope, project_dir)?;
            let ok = p.is_file()
                && read_json_object_or_empty(&p).is_ok_and(|m| {
                    m.get("mcp").and_then(Value::as_object).is_some_and(|mcp| {
                        mcp.get("servers")
                            .and_then(Value::as_object)
                            .is_some_and(|s| s.contains_key("kvar"))
                            || mcp.contains_key("kvar")
                    })
                });
            Ok((p, ok))
        }
        Harness::Codex => {
            let p = codex_dir(scope, project_dir)?.join("config.toml");
            let ok = p.is_file()
                && fs::read_to_string(&p).is_ok_and(|s| s.contains("[mcp_servers.kvar]"));
            Ok((p, ok))
        }
    }
}

fn binary_exists_on_path(bin: &str) -> bool {
    let Some(path_var) = std::env::var_os("PATH") else {
        return false;
    };
    std::env::split_paths(&path_var).any(|dir| dir.join(bin).is_file())
}

fn home_dir() -> Result<PathBuf, HookError> {
    std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .map(PathBuf::from)
        .map_err(|_| HookError::Config("cannot determine HOME directory".into()))
}

fn base_dir(scope: InstallScope, project_dir: Option<&Path>) -> Result<PathBuf, HookError> {
    match scope {
        InstallScope::Global => home_dir(),
        InstallScope::Project => match project_dir {
            Some(p) => Ok(p.to_path_buf()),
            None => Ok(std::env::current_dir()?),
        },
    }
}

fn codex_dir(scope: InstallScope, project_dir: Option<&Path>) -> Result<PathBuf, HookError> {
    match scope {
        InstallScope::Global => Ok(std::env::var("CODEX_HOME").map_or_else(
            |_| home_dir().unwrap_or_default().join(".codex"),
            PathBuf::from,
        )),
        InstallScope::Project => Ok(base_dir(scope, project_dir)?.join(".codex")),
    }
}

fn claude_mcp_path(scope: InstallScope, project_dir: Option<&Path>) -> Result<PathBuf, HookError> {
    match scope {
        InstallScope::Global => Ok(home_dir()?.join(".claude.json")),
        InstallScope::Project => Ok(base_dir(scope, project_dir)?.join(".mcp.json")),
    }
}

fn agy_hooks_path(scope: InstallScope, project_dir: Option<&Path>) -> Result<PathBuf, HookError> {
    match scope {
        InstallScope::Global => Ok(home_dir()?
            .join(".gemini")
            .join("config")
            .join("hooks.json")),
        InstallScope::Project => Ok(base_dir(scope, project_dir)?
            .join(".agents")
            .join("hooks.json")),
    }
}

fn agy_mcp_path(scope: InstallScope, project_dir: Option<&Path>) -> Result<PathBuf, HookError> {
    match scope {
        InstallScope::Global => Ok(home_dir()?
            .join(".gemini")
            .join("config")
            .join("mcp_config.json")),
        InstallScope::Project => Ok(base_dir(scope, project_dir)?
            .join(".agents")
            .join("mcp_config.json")),
    }
}

fn opencode_plugin_dir(
    scope: InstallScope,
    project_dir: Option<&Path>,
) -> Result<PathBuf, HookError> {
    match scope {
        InstallScope::Global => Ok(home_dir()?
            .join(".config")
            .join("opencode")
            .join("plugins")
            .join("kvar")),
        InstallScope::Project => Ok(base_dir(scope, project_dir)?
            .join(".opencode")
            .join("plugins")
            .join("kvar")),
    }
}

fn opencode_config_path(
    scope: InstallScope,
    project_dir: Option<&Path>,
) -> Result<PathBuf, HookError> {
    match scope {
        InstallScope::Global => Ok(home_dir()?
            .join(".config")
            .join("opencode")
            .join("opencode.json")),
        InstallScope::Project => Ok(base_dir(scope, project_dir)?.join("opencode.json")),
    }
}

fn hook_cmd(bin: &str, harness: Harness, event: &str) -> String {
    let escaped_bin = shell_escape_posix(bin);
    format!("{escaped_bin} hook {} {event}", harness.as_str())
}

fn shell_escape_posix(raw: &str) -> String {
    let is_safe = !raw.is_empty()
        && raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'/' | b'-' | b':'));
    if is_safe {
        raw.to_string()
    } else {
        format!("'{}'", raw.replace('\'', "'\\''"))
    }
}

fn action_label(dry_run: bool, verb: &str) -> String {
    if dry_run {
        format!("would {verb}")
    } else {
        format!("{verb}ed")
    }
}

fn install_claude_hooks(
    scope: InstallScope,
    project_dir: Option<&Path>,
    kvar_bin: &str,
    dry_run: bool,
) -> Result<InstallReport, HookError> {
    let path = base_dir(scope, project_dir)?
        .join(".claude")
        .join("settings.json");
    let mut root = read_json_object_or_empty(&path)?;
    let hooks = ensure_object_field(&mut root, "hooks")?;

    upsert_claude_style_event(
        hooks,
        "SessionStart",
        "",
        &hook_cmd(kvar_bin, Harness::Claude, "session-start"),
    );
    upsert_claude_style_event(
        hooks,
        "UserPromptSubmit",
        "",
        &hook_cmd(kvar_bin, Harness::Claude, "user-prompt"),
    );
    upsert_claude_style_event(
        hooks,
        "PreToolUse",
        "Edit|Write|MultiEdit|NotebookEdit",
        &hook_cmd(kvar_bin, Harness::Claude, "pre-tool"),
    );
    upsert_claude_style_event(
        hooks,
        "PostToolUse",
        "Read|Edit|Write|MultiEdit|NotebookEdit|mcp__.*context_set|mcp__.*context_post",
        &hook_cmd(kvar_bin, Harness::Claude, "post-tool"),
    );
    upsert_claude_style_event(
        hooks,
        "Stop",
        "",
        &hook_cmd(kvar_bin, Harness::Claude, "stop"),
    );

    if !dry_run {
        write_json_pretty(&path, &Value::Object(root))?;
    }
    Ok(InstallReport {
        harness: Harness::Claude,
        component: "hooks",
        path,
        action: action_label(dry_run, "install"),
    })
}

fn uninstall_claude_hooks(
    scope: InstallScope,
    project_dir: Option<&Path>,
    dry_run: bool,
) -> Result<InstallReport, HookError> {
    let path = base_dir(scope, project_dir)?
        .join(".claude")
        .join("settings.json");
    if !path.is_file() {
        return Ok(InstallReport {
            harness: Harness::Claude,
            component: "hooks",
            path,
            action: "not present".into(),
        });
    }
    let mut root = read_json_object_or_empty(&path)?;
    if let Some(hooks) = root.get_mut("hooks").and_then(Value::as_object_mut) {
        strip_kvar_claude_style(hooks);
    }
    if !dry_run {
        write_json_pretty(&path, &Value::Object(root))?;
    }
    Ok(InstallReport {
        harness: Harness::Claude,
        component: "hooks",
        path,
        action: action_label(dry_run, "uninstall"),
    })
}

fn install_claude_mcp(
    scope: InstallScope,
    project_dir: Option<&Path>,
    kvar_bin: &str,
    dry_run: bool,
) -> Result<InstallReport, HookError> {
    let path = claude_mcp_path(scope, project_dir)?;
    let mut root = read_json_object_or_empty(&path)?;
    let servers = ensure_object_field(&mut root, "mcpServers")?;
    servers.insert(
        "kvar".to_string(),
        json!({ "type": "stdio", "command": kvar_bin, "args": ["mcp"] }),
    );
    if !dry_run {
        write_json_pretty(&path, &Value::Object(root))?;
    }
    Ok(InstallReport {
        harness: Harness::Claude,
        component: "mcp",
        path,
        action: action_label(dry_run, "install"),
    })
}

fn uninstall_claude_mcp(
    scope: InstallScope,
    project_dir: Option<&Path>,
    dry_run: bool,
) -> Result<InstallReport, HookError> {
    let path = claude_mcp_path(scope, project_dir)?;
    if !path.is_file() {
        return Ok(InstallReport {
            harness: Harness::Claude,
            component: "mcp",
            path,
            action: "not present".into(),
        });
    }
    let mut root = read_json_object_or_empty(&path)?;
    if let Some(servers) = root.get_mut("mcpServers").and_then(Value::as_object_mut) {
        servers.remove("kvar");
    }
    if !dry_run {
        write_json_pretty(&path, &Value::Object(root))?;
    }
    Ok(InstallReport {
        harness: Harness::Claude,
        component: "mcp",
        path,
        action: action_label(dry_run, "uninstall"),
    })
}

fn install_codex_hooks(
    scope: InstallScope,
    project_dir: Option<&Path>,
    kvar_bin: &str,
    dry_run: bool,
) -> Result<InstallReport, HookError> {
    let path = codex_dir(scope, project_dir)?.join("hooks.json");
    let mut root = read_json_object_or_empty(&path)?;
    let hooks = ensure_object_field(&mut root, "hooks")?;

    upsert_claude_style_event(
        hooks,
        "SessionStart",
        "",
        &hook_cmd(kvar_bin, Harness::Codex, "session-start"),
    );
    upsert_claude_style_event(
        hooks,
        "UserPromptSubmit",
        "",
        &hook_cmd(kvar_bin, Harness::Codex, "user-prompt"),
    );
    upsert_claude_style_event(
        hooks,
        "PreToolUse",
        "edit|write|apply_patch|patch",
        &hook_cmd(kvar_bin, Harness::Codex, "pre-tool"),
    );
    upsert_claude_style_event(
        hooks,
        "PostToolUse",
        "read|edit|write|apply_patch|patch|.*context_set|.*context_post",
        &hook_cmd(kvar_bin, Harness::Codex, "post-tool"),
    );
    upsert_claude_style_event(
        hooks,
        "Stop",
        "",
        &hook_cmd(kvar_bin, Harness::Codex, "stop"),
    );

    if !dry_run {
        write_json_pretty(&path, &Value::Object(root))?;
    }
    Ok(InstallReport {
        harness: Harness::Codex,
        component: "hooks",
        path,
        action: action_label(dry_run, "install"),
    })
}

fn uninstall_codex_hooks(
    scope: InstallScope,
    project_dir: Option<&Path>,
    dry_run: bool,
) -> Result<InstallReport, HookError> {
    let path = codex_dir(scope, project_dir)?.join("hooks.json");
    if !path.is_file() {
        return Ok(InstallReport {
            harness: Harness::Codex,
            component: "hooks",
            path,
            action: "not present".into(),
        });
    }
    let mut root = read_json_object_or_empty(&path)?;
    if let Some(hooks) = root.get_mut("hooks").and_then(Value::as_object_mut) {
        strip_kvar_claude_style(hooks);
    }
    if !dry_run {
        write_json_pretty(&path, &Value::Object(root))?;
    }
    Ok(InstallReport {
        harness: Harness::Codex,
        component: "hooks",
        path,
        action: action_label(dry_run, "uninstall"),
    })
}

fn install_codex_mcp(
    scope: InstallScope,
    project_dir: Option<&Path>,
    kvar_bin: &str,
    dry_run: bool,
) -> Result<InstallReport, HookError> {
    let path = codex_dir(scope, project_dir)?.join("config.toml");
    let existing = if path.is_file() {
        fs::read_to_string(&path)?
    } else {
        String::new()
    };
    let cleaned = strip_managed_toml_block(&existing);
    let bin_escaped = serde_json::to_string(kvar_bin)?;
    let block = format!(
        "{KVAR_TOML_START}\n[mcp_servers.kvar]\ncommand = {bin_escaped}\nargs = [\"mcp\"]\n{KVAR_TOML_END}\n"
    );
    let merged = if cleaned.trim().is_empty() {
        block
    } else {
        format!("{}\n\n{block}", cleaned.trim_end())
    };
    if !dry_run {
        write_text_atomic(&path, &merged)?;
    }
    Ok(InstallReport {
        harness: Harness::Codex,
        component: "mcp",
        path,
        action: action_label(dry_run, "install"),
    })
}

fn uninstall_codex_mcp(
    scope: InstallScope,
    project_dir: Option<&Path>,
    dry_run: bool,
) -> Result<InstallReport, HookError> {
    let path = codex_dir(scope, project_dir)?.join("config.toml");
    if !path.is_file() {
        return Ok(InstallReport {
            harness: Harness::Codex,
            component: "mcp",
            path,
            action: "not present".into(),
        });
    }
    let existing = fs::read_to_string(&path)?;
    let cleaned = strip_managed_toml_block(&existing);
    if !dry_run {
        write_text_atomic(&path, &cleaned)?;
    }
    Ok(InstallReport {
        harness: Harness::Codex,
        component: "mcp",
        path,
        action: action_label(dry_run, "uninstall"),
    })
}

fn strip_managed_toml_block(input: &str) -> String {
    let mut out = Vec::new();
    let mut in_block = false;
    for line in input.lines() {
        if line.trim() == KVAR_TOML_START {
            in_block = true;
            continue;
        }
        if line.trim() == KVAR_TOML_END {
            in_block = false;
            continue;
        }
        if !in_block {
            out.push(line);
        }
    }
    let joined = out.join("\n").trim_end().to_string();
    if joined.is_empty() {
        String::new()
    } else {
        format!("{joined}\n")
    }
}

fn install_agy_hooks(
    scope: InstallScope,
    project_dir: Option<&Path>,
    kvar_bin: &str,
    dry_run: bool,
) -> Result<InstallReport, HookError> {
    let path = agy_hooks_path(scope, project_dir)?;
    let mut root = read_json_object_or_empty(&path)?;
    root.insert(
        "kvar".to_string(),
        json!({
            "SessionStart": [
                {
                    "type": "command",
                    "command": hook_cmd(kvar_bin, Harness::Agy, "session-start"),
                    "timeout": 5
                }
            ],
            "PreInvocation": [
                {
                    "type": "command",
                    "command": hook_cmd(kvar_bin, Harness::Agy, "pre-invocation"),
                    "timeout": 5
                }
            ],
            "PreToolUse": [
                {
                    "matcher": "edit_file|write_file|replace_file_content|multi_replace_file_content|write_to_file",
                    "hooks": [
                        {
                            "type": "command",
                            "command": hook_cmd(kvar_bin, Harness::Agy, "pre-tool"),
                            "timeout": 5
                        }
                    ]
                }
            ],
            "PostToolUse": [
                {
                    "matcher": "read_file|edit_file|write_file|view_file|replace_file_content|multi_replace_file_content|call_mcp_tool",
                    "hooks": [
                        {
                            "type": "command",
                            "command": hook_cmd(kvar_bin, Harness::Agy, "post-tool"),
                            "timeout": 5
                        }
                    ]
                }
            ],
            "Stop": [
                {
                    "type": "command",
                    "command": hook_cmd(kvar_bin, Harness::Agy, "stop"),
                    "timeout": 10
                }
            ]
        }),
    );

    if !dry_run {
        write_json_pretty(&path, &Value::Object(root))?;
    }
    Ok(InstallReport {
        harness: Harness::Agy,
        component: "hooks",
        path,
        action: action_label(dry_run, "install"),
    })
}

fn uninstall_agy_hooks(
    scope: InstallScope,
    project_dir: Option<&Path>,
    dry_run: bool,
) -> Result<InstallReport, HookError> {
    let path = agy_hooks_path(scope, project_dir)?;
    if !path.is_file() {
        return Ok(InstallReport {
            harness: Harness::Agy,
            component: "hooks",
            path,
            action: "not present".into(),
        });
    }
    let mut root = read_json_object_or_empty(&path)?;
    root.remove("kvar");
    if !dry_run {
        write_json_pretty(&path, &Value::Object(root))?;
    }
    Ok(InstallReport {
        harness: Harness::Agy,
        component: "hooks",
        path,
        action: action_label(dry_run, "uninstall"),
    })
}

fn install_agy_mcp(
    scope: InstallScope,
    project_dir: Option<&Path>,
    kvar_bin: &str,
    dry_run: bool,
) -> Result<InstallReport, HookError> {
    let path = agy_mcp_path(scope, project_dir)?;
    let mut root = read_json_object_or_empty(&path)?;
    let servers = ensure_object_field(&mut root, "mcpServers")?;
    servers.insert(
        "kvar".to_string(),
        json!({ "command": kvar_bin, "args": ["mcp"], "disabled": false }),
    );
    if !dry_run {
        write_json_pretty(&path, &Value::Object(root))?;
    }
    Ok(InstallReport {
        harness: Harness::Agy,
        component: "mcp",
        path,
        action: action_label(dry_run, "install"),
    })
}

fn uninstall_agy_mcp(
    scope: InstallScope,
    project_dir: Option<&Path>,
    dry_run: bool,
) -> Result<InstallReport, HookError> {
    let path = agy_mcp_path(scope, project_dir)?;
    if !path.is_file() {
        return Ok(InstallReport {
            harness: Harness::Agy,
            component: "mcp",
            path,
            action: "not present".into(),
        });
    }
    let mut root = read_json_object_or_empty(&path)?;
    if let Some(servers) = root.get_mut("mcpServers").and_then(Value::as_object_mut) {
        servers.remove("kvar");
    }
    if !dry_run {
        write_json_pretty(&path, &Value::Object(root))?;
    }
    Ok(InstallReport {
        harness: Harness::Agy,
        component: "mcp",
        path,
        action: action_label(dry_run, "uninstall"),
    })
}

fn install_opencode_plugin(
    scope: InstallScope,
    project_dir: Option<&Path>,
    kvar_bin: &str,
    dry_run: bool,
) -> Result<InstallReport, HookError> {
    let plugin_dir = opencode_plugin_dir(scope, project_dir)?;
    let plugin_file = plugin_dir.join("index.ts");
    let source = render_opencode_v2_plugin(kvar_bin);

    if !dry_run {
        fs::create_dir_all(&plugin_dir)?;
        write_text_atomic(&plugin_file, &source)?;
        if scope == InstallScope::Global {
            let cfg_path = opencode_config_path(scope, project_dir)?;
            let mut root = read_json_object_or_empty(&cfg_path)?;
            let plugins = root
                .entry("plugins")
                .or_insert_with(|| Value::Array(Vec::new()));
            if let Some(arr) = plugins.as_array_mut() {
                let entry = "./plugins/kvar";
                if !arr.iter().any(|v| v.as_str() == Some(entry)) {
                    arr.push(Value::String(entry.to_string()));
                }
            }
            write_json_pretty(&cfg_path, &Value::Object(root))?;
        }
    }

    Ok(InstallReport {
        harness: Harness::Opencode,
        component: "hooks",
        path: plugin_file,
        action: action_label(dry_run, "install"),
    })
}

fn uninstall_opencode_plugin(
    scope: InstallScope,
    project_dir: Option<&Path>,
    dry_run: bool,
) -> Result<InstallReport, HookError> {
    let plugin_dir = opencode_plugin_dir(scope, project_dir)?;
    if !dry_run {
        if plugin_dir.is_dir() {
            fs::remove_dir_all(&plugin_dir)?;
        }
        if scope == InstallScope::Global {
            let cfg_path = opencode_config_path(scope, project_dir)?;
            if cfg_path.is_file() {
                let mut root = read_json_object_or_empty(&cfg_path)?;
                if let Some(arr) = root.get_mut("plugins").and_then(Value::as_array_mut) {
                    arr.retain(|v| v.as_str() != Some("./plugins/kvar"));
                }
                write_json_pretty(&cfg_path, &Value::Object(root))?;
            }
        }
    }
    Ok(InstallReport {
        harness: Harness::Opencode,
        component: "hooks",
        path: plugin_dir,
        action: action_label(dry_run, "uninstall"),
    })
}

fn install_opencode_mcp(
    scope: InstallScope,
    project_dir: Option<&Path>,
    kvar_bin: &str,
    dry_run: bool,
) -> Result<InstallReport, HookError> {
    let path = opencode_config_path(scope, project_dir)?;
    let mut root = read_json_object_or_empty(&path)?;
    let mcp = ensure_object_field(&mut root, "mcp")?;
    let entry = json!({ "type": "local", "command": [kvar_bin, "mcp"] });
    let is_legacy_flat = !mcp.contains_key("servers")
        && mcp
            .values()
            .any(|v| v.as_object().is_some_and(|o| o.contains_key("type")));
    if is_legacy_flat {
        mcp.insert("kvar".to_string(), entry);
    } else {
        let servers = ensure_object_field(mcp, "servers")?;
        servers.insert("kvar".to_string(), entry);
    }
    if !dry_run {
        write_json_pretty(&path, &Value::Object(root))?;
    }
    Ok(InstallReport {
        harness: Harness::Opencode,
        component: "mcp",
        path,
        action: action_label(dry_run, "install"),
    })
}

fn uninstall_opencode_mcp(
    scope: InstallScope,
    project_dir: Option<&Path>,
    dry_run: bool,
) -> Result<InstallReport, HookError> {
    let path = opencode_config_path(scope, project_dir)?;
    if !path.is_file() {
        return Ok(InstallReport {
            harness: Harness::Opencode,
            component: "mcp",
            path,
            action: "not present".into(),
        });
    }
    let mut root = read_json_object_or_empty(&path)?;
    if let Some(mcp) = root.get_mut("mcp").and_then(Value::as_object_mut) {
        mcp.remove("kvar");
        if let Some(servers) = mcp.get_mut("servers").and_then(Value::as_object_mut) {
            servers.remove("kvar");
        }
    }
    if !dry_run {
        write_json_pretty(&path, &Value::Object(root))?;
    }
    Ok(InstallReport {
        harness: Harness::Opencode,
        component: "mcp",
        path,
        action: action_label(dry_run, "uninstall"),
    })
}

const OPENCODE_V2_PLUGIN_TEMPLATE: &str = r#"import { execFileSync } from "node:child_process";
import { Plugin } from "@opencode/plugin";

const KVAR_BIN = __KVAR_BIN__;

function callKvar(event: string, payload: Record<string, unknown>): Record<string, unknown> {
  try {
    const stdout = execFileSync(KVAR_BIN, ["hook", "opencode", event], {
      input: JSON.stringify(payload),
      encoding: "utf8",
      timeout: 5000,
    });
    return stdout.trim() ? (JSON.parse(stdout) as Record<string, unknown>) : {};
  } catch {
    return {};
  }
}

function asString(val: unknown): string {
  return typeof val === "string" ? val : "";
}

export default Plugin.define({
  id: "kvar",
  async setup(ctx) {
    const defaultCwd = ctx.location?.directory ?? process.cwd();
    const lastPromptBySession = new Map<string, string>();
    const lastAssistantBySession = new Map<string, string>();
    const lastFlushedBySession = new Map<string, string>();
    const filesBySession = new Map<string, Array<{ path: string; op: string }>>();

    const promptReg = await ctx.session.hook("prompt", (event) => {
      const sessionID = event.sessionID;
      const rawText = event.prompt?.text ?? "";
      lastPromptBySession.set(sessionID, rawText);
      lastAssistantBySession.delete(sessionID);
      lastFlushedBySession.delete(sessionID);
      filesBySession.set(sessionID, []);
      const res = callKvar("user-prompt", {
        session_id: sessionID,
        cwd: defaultCwd,
        prompt: rawText,
      });
      const extra = asString(res.additionalContext).trim();
      if (extra) {
        event.prompt.text = `${rawText}\n\n<kvar-context>\n${extra}\n</kvar-context>`;
      }
    });

    const preToolReg = await ctx.tool.hook("execute.before", (event) => {
      const ev = event as {
        sessionID?: string;
        tool?: string;
        input?: Record<string, unknown>;
      };
      const sessionID = ev.sessionID ?? "";
      const toolName = (ev.tool ?? "").toLowerCase();
      if (!sessionID || !["edit", "write", "multiedit", "apply_patch", "patch"].includes(toolName)) return;
      const res = callKvar("pre-tool", {
        session_id: sessionID,
        cwd: defaultCwd,
        tool_name: ev.tool ?? "",
        args: ev.input ?? {},
      });
      if (res.block === true) {
        const reason = asString(res.reason).trim();
        if (reason) throw new Error(reason);
      }
    });

    const toolReg = await ctx.tool.hook("execute.after", (event) => {
      const ev = event as {
        sessionID?: string;
        tool?: string;
        status?: string;
        input?: Record<string, unknown>;
        result?: unknown;
      };
      const sessionID = ev.sessionID ?? "";
      const toolName = (ev.tool ?? "").toLowerCase();
      const input = ev.input ?? {};
      if (!sessionID) return;
      if (
        ev.status === "completed" &&
        (toolName === "execute" || toolName.includes("context_set") || toolName.includes("context_post"))
      ) {
        callKvar("post-tool", {
          session_id: sessionID,
          cwd: defaultCwd,
          tool_name: ev.tool ?? "",
          args: input,
          result: ev.result ?? null,
        });
      }
      if (toolName === "apply_patch" || toolName === "patch") {
        const patchText = asString(input.patchText) || asString(input.patch);
        const list = filesBySession.get(sessionID) ?? [];
        const patchFiles: Array<{ path: string; op: string }> = [];
        for (const line of patchText.split(/\r?\n/)) {
          const m = line.trim().match(/^\*\*\* (?:Update File|Add File|Delete File|Move to): (.+)$/);
          if (m && m[1]?.trim()) {
            patchFiles.push({ path: m[1].trim(), op: "edit" });
          }
        }
        const metaFiles = (ev.result as { metadata?: { files?: unknown } } | undefined)?.metadata?.files;
        if (Array.isArray(metaFiles)) {
          for (const item of metaFiles) {
            const p = typeof item === "string"
              ? item.trim()
              : asString((item as Record<string, unknown>)?.filePath || (item as Record<string, unknown>)?.relativePath || (item as Record<string, unknown>)?.path).trim();
            if (p) patchFiles.push({ path: p, op: "edit" });
          }
        }
        for (const f of patchFiles) list.push(f);
        filesBySession.set(sessionID, list);
        callKvar("post-tool", {
          session_id: sessionID,
          cwd: defaultCwd,
          tool_name: ev.tool ?? "",
          args: input,
          files: patchFiles,
        });
        return;
      }
      const filePath =
        asString(input.filePath) ||
        asString(input.file_path) ||
        asString(input.path) ||
        asString(input.Path);
      if (!filePath) return;
      const op = ["edit", "write", "multiedit", "apply_patch"].includes(toolName)
        ? "edit"
        : ["read", "view_file"].includes(toolName)
          ? "read"
          : "";
      if (!op) return;
      const list = filesBySession.get(sessionID) ?? [];
      list.push({ path: filePath, op });
      filesBySession.set(sessionID, list);
      callKvar("post-tool", {
        session_id: sessionID,
        cwd: defaultCwd,
        files: [{ path: filePath, op }],
      });
    });

    const flushStop = (sessionID: string, cwd: string, extraFiles: unknown) => {
      const assistant = (lastAssistantBySession.get(sessionID) ?? "").trim();
      const tracked = filesBySession.get(sessionID) ?? [];
      const files = [...tracked];
      if (Array.isArray(extraFiles)) {
        for (const f of extraFiles) {
          if (typeof f === "string" && f.trim()) {
            files.push({ path: f.trim(), op: "edit" });
          }
        }
      }
      if (!assistant && files.length === 0) return;
      if (assistant && lastFlushedBySession.get(sessionID) === assistant && files.length === 0) {
        lastAssistantBySession.delete(sessionID);
        return;
      }
      lastAssistantBySession.delete(sessionID);
      if (assistant) lastFlushedBySession.set(sessionID, assistant);
      filesBySession.set(sessionID, []);
      callKvar("stop", {
        session_id: sessionID,
        cwd,
        prompt: lastPromptBySession.get(sessionID) ?? "",
        assistant_message: assistant,
        files,
      });
    };

    const controller = new AbortController();
    void (async () => {
      try {
        for await (const rawEv of ctx.event.subscribe({
          types: ["session.text.ended", "session.step.ended", "session.execution.succeeded"],
          signal: controller.signal,
        })) {
          const ev = rawEv as {
            type?: string;
            location?: { directory?: string };
            data?: Record<string, unknown>;
          };
          const data = ev.data ?? {};
          const sessionID = asString(data.sessionID);
          if (!sessionID) continue;
          const cwd = ev.location?.directory ?? defaultCwd;
          if (ev.type === "session.text.ended") {
            const text = asString(data.text).trim();
            if (text) lastAssistantBySession.set(sessionID, text);
          } else if (ev.type === "session.step.ended") {
            if (asString(data.finish) === "stop") {
              flushStop(sessionID, cwd, data.files);
            }
          } else if (ev.type === "session.execution.succeeded") {
            flushStop(sessionID, cwd, []);
          }
        }
      } catch {
      }
    })();

    return async () => {
      controller.abort();
      await preToolReg.dispose();
      await toolReg.dispose();
      await promptReg.dispose();
    };
  },
});
"#;

fn render_opencode_v2_plugin(kvar_bin: &str) -> String {
    let bin_json = serde_json::to_string(kvar_bin).unwrap_or_else(|_| "\"kvar\"".to_string());
    OPENCODE_V2_PLUGIN_TEMPLATE.replace("__KVAR_BIN__", &bin_json)
}

fn upsert_claude_style_event(
    hooks: &mut Map<String, Value>,
    event_name: &str,
    matcher: &str,
    command: &str,
) {
    let arr = hooks
        .entry(event_name.to_string())
        .or_insert_with(|| Value::Array(Vec::new()));
    let Some(list) = arr.as_array_mut() else {
        return;
    };
    list.retain(|item| !group_contains_kvar(item));
    list.push(json!({
        "matcher": matcher,
        "hooks": [
            {
                "type": "command",
                "command": command,
                "timeout": 10
            }
        ]
    }));
}

fn strip_kvar_claude_style(hooks: &mut Map<String, Value>) {
    for val in hooks.values_mut() {
        if let Some(list) = val.as_array_mut() {
            list.retain(|item| !group_contains_kvar(item));
        }
    }
}

fn group_contains_kvar(group: &Value) -> bool {
    group
        .get("hooks")
        .and_then(Value::as_array)
        .is_some_and(|arr| {
            arr.iter().any(|h| {
                h.get("command")
                    .and_then(Value::as_str)
                    .is_some_and(|c| c.contains(KVAR_HOOK_MARKER))
            })
        })
}

fn read_json_object_or_empty(path: &Path) -> Result<Map<String, Value>, HookError> {
    if !path.is_file() {
        return Ok(Map::new());
    }
    let raw = fs::read_to_string(path)?;
    if raw.trim().is_empty() {
        return Ok(Map::new());
    }
    let val: Value = serde_json::from_str(&raw)?;
    val.as_object()
        .cloned()
        .ok_or_else(|| HookError::Config(format!("expected JSON object in {}", path.display())))
}

fn ensure_object_field<'a>(
    parent: &'a mut Map<String, Value>,
    key: &str,
) -> Result<&'a mut Map<String, Value>, HookError> {
    if !parent.get(key).is_some_and(Value::is_object) {
        parent.insert(key.to_string(), Value::Object(Map::new()));
    }
    parent
        .get_mut(key)
        .and_then(Value::as_object_mut)
        .ok_or_else(|| HookError::Config(format!("failed to initialize '{key}' object")))
}

fn write_json_pretty(path: &Path, val: &Value) -> Result<(), HookError> {
    let rendered = format!("{}\n", serde_json::to_string_pretty(val)?);
    write_text_atomic(path, &rendered)
}

fn write_text_atomic(path: &Path, rendered: &str) -> Result<(), HookError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let existing_perms = fs::metadata(path).ok().map(|m| m.permissions());
    let seq = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("config");
    let tmp = path.with_file_name(format!(
        ".{file_name}.kvar-{}-{seq}.tmp",
        std::process::id()
    ));
    let mut file = OpenOptions::new().write(true).create_new(true).open(&tmp)?;
    if let Err(err) = file
        .write_all(rendered.as_bytes())
        .and_then(|()| file.sync_all())
    {
        let _ = fs::remove_file(&tmp);
        return Err(err.into());
    }
    drop(file);
    if let Some(perms) = existing_perms {
        let _ = fs::set_permissions(&tmp, perms);
    } else {
        set_private_file_perms(&tmp);
    }
    if let Err(err) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(err.into());
    }
    Ok(())
}
