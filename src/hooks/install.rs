use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::{Map, Value, json};

use super::{Harness, HookError};

const CODEX_TOML_BEGIN: &str = "# BEGIN kvar";
const CODEX_TOML_END: &str = "# END kvar";
static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstallScope {
    Global,
    Project,
}

#[derive(Debug, Clone, Copy)]
pub struct ConnectOptions {
    pub hooks: bool,
    pub mcp: bool,
    pub dry_run: bool,
    pub explicit_targets: bool,
}

impl Default for ConnectOptions {
    fn default() -> Self {
        Self {
            hooks: true,
            mcp: true,
            dry_run: false,
            explicit_targets: true,
        }
    }
}

#[derive(Debug, Clone)]
pub struct InstallReport {
    pub harness: Harness,
    pub component: &'static str,
    pub path: PathBuf,
    pub action: String,
    pub error: Option<String>,
}

#[derive(Debug, Clone)]
pub struct HarnessDiagnosis {
    pub harness: Harness,
    pub cli_found: bool,
    pub hooks_installed: bool,
    pub mcp_installed: bool,
    pub hooks_path: PathBuf,
    pub mcp_path: PathBuf,
}

pub fn connect_harnesses(
    harnesses: &[Harness],
    scope: InstallScope,
    project_dir: Option<&Path>,
    kvar_bin: &str,
    opts: ConnectOptions,
) -> Result<Vec<InstallReport>, HookError> {
    let mut reports = Vec::new();
    for &harness in harnesses {
        if !opts.explicit_targets
            && scope == InstallScope::Global
            && !harness_detected(harness, scope, project_dir)
        {
            reports.push(InstallReport {
                harness,
                component: "all",
                path: hooks_path(harness, scope, project_dir)?,
                action: "skipped (not installed)".into(),
                error: None,
            });
            continue;
        }
        if opts.hooks {
            reports.push(run_install_step(harness, "hooks", || {
                install_hooks(harness, scope, project_dir, kvar_bin, opts.dry_run)
            }));
        }
        if opts.mcp {
            reports.push(run_install_step(harness, "mcp", || {
                install_mcp(harness, scope, project_dir, kvar_bin, opts.dry_run)
            }));
        }
    }
    Ok(reports)
}

pub fn disconnect_harnesses(
    harnesses: &[Harness],
    scope: InstallScope,
    project_dir: Option<&Path>,
    opts: ConnectOptions,
) -> Result<Vec<InstallReport>, HookError> {
    let mut reports = Vec::new();
    for &harness in harnesses {
        if opts.hooks {
            reports.push(run_install_step(harness, "hooks", || {
                uninstall_hooks(harness, scope, project_dir, opts.dry_run)
            }));
        }
        if opts.mcp {
            reports.push(run_install_step(harness, "mcp", || {
                uninstall_mcp(harness, scope, project_dir, opts.dry_run)
            }));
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
        let hp = hooks_path(harness, scope, project_dir)?;
        let mp = mcp_path(harness, scope, project_dir)?;
        let hooks_ok = inspect_hooks(harness, &hp);
        let mcp_ok = inspect_mcp(harness, &mp);
        out.push(HarnessDiagnosis {
            harness,
            cli_found: binary_exists_on_path(harness.as_str()),
            hooks_installed: hooks_ok,
            mcp_installed: mcp_ok,
            hooks_path: hp,
            mcp_path: mp,
        });
    }
    Ok(out)
}

fn run_install_step<F>(harness: Harness, component: &'static str, f: F) -> InstallReport
where
    F: FnOnce() -> Result<InstallReport, HookError>,
{
    match f() {
        Ok(rep) => rep,
        Err(err) => InstallReport {
            harness,
            component,
            path: PathBuf::new(),
            action: "error".into(),
            error: Some(err.to_string()),
        },
    }
}

fn harness_detected(harness: Harness, scope: InstallScope, project_dir: Option<&Path>) -> bool {
    if binary_exists_on_path(harness.as_str()) {
        return true;
    }
    let dir_present = |p: Result<PathBuf, HookError>| {
        p.ok()
            .and_then(|path| path.parent().map(Path::is_dir))
            .unwrap_or(false)
    };
    dir_present(hooks_path(harness, scope, project_dir))
        || mcp_path(harness, scope, project_dir).is_ok_and(|p| p.is_file())
}

fn hooks_path(
    harness: Harness,
    scope: InstallScope,
    project_dir: Option<&Path>,
) -> Result<PathBuf, HookError> {
    match harness {
        Harness::Claude => Ok(base_dir(scope, project_dir)?
            .join(".claude")
            .join("settings.json")),
        Harness::Codex => Ok(codex_dir(scope, project_dir)?.join("hooks.json")),
        Harness::Agy => match scope {
            InstallScope::Global => Ok(home_dir()?
                .join(".gemini")
                .join("config")
                .join("hooks.json")),
            InstallScope::Project => Ok(base_dir(scope, project_dir)?
                .join(".agents")
                .join("hooks.json")),
        },
        Harness::Opencode => Ok(opencode_plugin_dir(scope, project_dir)?.join("index.ts")),
    }
}

fn mcp_path(
    harness: Harness,
    scope: InstallScope,
    project_dir: Option<&Path>,
) -> Result<PathBuf, HookError> {
    match harness {
        Harness::Claude => match scope {
            InstallScope::Global => Ok(home_dir()?.join(".claude.json")),
            InstallScope::Project => Ok(base_dir(scope, project_dir)?.join(".mcp.json")),
        },
        Harness::Codex => Ok(codex_dir(scope, project_dir)?.join("config.toml")),
        Harness::Agy => match scope {
            InstallScope::Global => Ok(home_dir()?
                .join(".gemini")
                .join("config")
                .join("mcp_config.json")),
            InstallScope::Project => Ok(base_dir(scope, project_dir)?
                .join(".agents")
                .join("mcp_config.json")),
        },
        Harness::Opencode => opencode_config_path(scope, project_dir),
    }
}

fn inspect_hooks(harness: Harness, path: &Path) -> bool {
    if !path.is_file() {
        return false;
    }
    match harness {
        Harness::Claude | Harness::Codex => {
            fs::read_to_string(path).is_ok_and(|raw| contains_kvar_hook_in_text(&raw))
        }
        Harness::Agy => read_json_object_or_empty(path).is_ok_and(|m| m.contains_key("kvar")),
        Harness::Opencode => true,
    }
}

fn inspect_mcp(harness: Harness, path: &Path) -> bool {
    if !path.is_file() {
        return false;
    }
    match harness {
        Harness::Claude | Harness::Agy => read_json_object_or_empty(path).is_ok_and(|m| {
            m.get("mcpServers")
                .and_then(Value::as_object)
                .is_some_and(|s| s.contains_key("kvar"))
        }),
        Harness::Opencode => read_json_object_or_empty(path).is_ok_and(|m| {
            m.get("mcp").and_then(Value::as_object).is_some_and(|mcp| {
                mcp.get("servers")
                    .and_then(Value::as_object)
                    .is_some_and(|s| s.contains_key("kvar"))
                    || mcp.contains_key("kvar")
            })
        }),
        Harness::Codex => fs::read_to_string(path).is_ok_and(|s| has_codex_kvar_table(&s)),
    }
}

fn install_hooks(
    harness: Harness,
    scope: InstallScope,
    project_dir: Option<&Path>,
    kvar_bin: &str,
    dry_run: bool,
) -> Result<InstallReport, HookError> {
    let path = hooks_path(harness, scope, project_dir)?;
    match harness {
        Harness::Claude | Harness::Codex => {
            let mut root = read_json_object_or_empty(&path)?;
            let hooks = ensure_object_field(&mut root, "hooks", &path)?;
            strip_kvar_claude_style(hooks);
            let (pre_matcher, post_matcher) = if harness == Harness::Claude {
                (
                    "Edit|Write|MultiEdit|NotebookEdit|Bash",
                    "Read|Edit|Write|MultiEdit|NotebookEdit|mcp__.*context_set|mcp__.*context_post",
                )
            } else {
                (
                    "edit|write|apply_patch|patch|Bash|bash|shell",
                    "read|edit|write|apply_patch|patch|.*context_set|.*context_post",
                )
            };
            upsert_claude_style_event(
                hooks,
                "UserPromptSubmit",
                "",
                &hook_cmd(kvar_bin, harness, "user-prompt"),
            );
            upsert_claude_style_event(
                hooks,
                "PreToolUse",
                pre_matcher,
                &hook_cmd(kvar_bin, harness, "pre-tool"),
            );
            upsert_claude_style_event(
                hooks,
                "PostToolUse",
                post_matcher,
                &hook_cmd(kvar_bin, harness, "post-tool"),
            );
            upsert_claude_style_event(hooks, "Stop", "", &hook_cmd(kvar_bin, harness, "stop"));
            if !dry_run {
                write_json_pretty(&path, &Value::Object(root))?;
            }
        }
        Harness::Agy => {
            let mut root = read_json_object_or_empty(&path)?;
            let kvar_block = json!({
                "PreInvocation": [
                    { "command": hook_cmd(kvar_bin, Harness::Agy, "user-prompt"), "timeout": 5 }
                ],
                "PreToolUse": [
                    {
                        "matcher": "edit_file|write_file|replace_file_content|multi_replace_file_content|write_to_file|run_command",
                        "hooks": [{ "type": "command", "command": hook_cmd(kvar_bin, Harness::Agy, "pre-tool"), "timeout": 5 }]
                    }
                ],
                "PostToolUse": [
                    {
                        "matcher": "read_file|edit_file|write_file|write_to_file|view_file|replace_file_content|multi_replace_file_content|call_mcp_tool",
                        "hooks": [{ "type": "command", "command": hook_cmd(kvar_bin, Harness::Agy, "post-tool"), "timeout": 5 }]
                    }
                ],
                "Stop": [
                    { "command": hook_cmd(kvar_bin, Harness::Agy, "stop"), "timeout": 10 }
                ]
            });
            root.insert("kvar".to_string(), kvar_block);
            if !dry_run {
                write_json_pretty(&path, &Value::Object(root))?;
            }
        }
        Harness::Opencode => {
            let source = render_opencode_v2_plugin(kvar_bin);
            if !dry_run {
                write_text_atomic(&path, &source)?;
                if scope == InstallScope::Global {
                    let cfg_path = opencode_config_path(scope, project_dir)?;
                    let mut root = read_json_object_or_empty(&cfg_path)?;
                    let plugins = ensure_array_field(&mut root, "plugins", &cfg_path)?;
                    if !plugins.iter().any(|v| v.as_str() == Some("./plugins/kvar")) {
                        plugins.push(Value::String("./plugins/kvar".to_string()));
                    }
                    write_json_pretty(&cfg_path, &Value::Object(root))?;
                }
            }
        }
    }
    Ok(InstallReport {
        harness,
        component: "hooks",
        path,
        action: action_label(dry_run, "install"),
        error: None,
    })
}

fn uninstall_hooks(
    harness: Harness,
    scope: InstallScope,
    project_dir: Option<&Path>,
    dry_run: bool,
) -> Result<InstallReport, HookError> {
    let path = hooks_path(harness, scope, project_dir)?;
    if !path.is_file() {
        return Ok(InstallReport {
            harness,
            component: "hooks",
            path,
            action: "not present".into(),
            error: None,
        });
    }
    match harness {
        Harness::Claude | Harness::Codex => {
            let mut root = read_json_object_or_empty(&path)?;
            if let Some(hooks) = root.get_mut("hooks").and_then(Value::as_object_mut) {
                strip_kvar_claude_style(hooks);
            }
            if !dry_run {
                write_json_pretty(&path, &Value::Object(root))?;
            }
        }
        Harness::Agy => {
            let mut root = read_json_object_or_empty(&path)?;
            root.remove("kvar");
            if !dry_run {
                write_json_pretty(&path, &Value::Object(root))?;
            }
        }
        Harness::Opencode => {
            if !dry_run {
                let _ = fs::remove_file(&path);
                if let Some(parent) = path.parent() {
                    let _ = fs::remove_dir(parent);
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
        }
    }
    Ok(InstallReport {
        harness,
        component: "hooks",
        path,
        action: action_label(dry_run, "uninstall"),
        error: None,
    })
}

fn install_mcp(
    harness: Harness,
    scope: InstallScope,
    project_dir: Option<&Path>,
    kvar_bin: &str,
    dry_run: bool,
) -> Result<InstallReport, HookError> {
    let path = mcp_path(harness, scope, project_dir)?;
    match harness {
        Harness::Claude | Harness::Agy => {
            let mut root = read_json_object_or_empty(&path)?;
            let servers = ensure_object_field(&mut root, "mcpServers", &path)?;
            let entry = if harness == Harness::Claude {
                json!({ "type": "stdio", "command": kvar_bin, "args": ["mcp"] })
            } else {
                json!({ "command": kvar_bin, "args": ["mcp"], "disabled": false })
            };
            servers.insert("kvar".to_string(), entry);
            if !dry_run {
                write_json_pretty(&path, &Value::Object(root))?;
            }
        }
        Harness::Opencode => {
            let mut root = read_json_object_or_empty(&path)?;
            let mcp = ensure_object_field(&mut root, "mcp", &path)?;
            let entry = json!({ "type": "local", "command": [kvar_bin, "mcp"] });
            let is_legacy_flat = !mcp.contains_key("servers")
                && mcp
                    .values()
                    .any(|v| v.as_object().is_some_and(|o| o.contains_key("type")));
            if is_legacy_flat {
                mcp.insert("kvar".to_string(), entry);
            } else {
                let servers = ensure_object_field(mcp, "servers", &path)?;
                servers.insert("kvar".to_string(), entry);
            }
            if !dry_run {
                write_json_pretty(&path, &Value::Object(root))?;
            }
        }
        Harness::Codex => {
            let existing = if path.is_file() {
                fs::read_to_string(&path)?
            } else {
                String::new()
            };
            let stripped = strip_managed_toml_block(&existing, &path)?;
            if has_codex_kvar_table(&stripped) {
                return Ok(InstallReport {
                    harness,
                    component: "mcp",
                    path,
                    action: "kept existing unmanaged [mcp_servers.kvar]".into(),
                    error: None,
                });
            }
            let cmd_toml = serde_json::to_string(kvar_bin)?;
            let block = format!(
                "{CODEX_TOML_BEGIN}\n[mcp_servers.kvar]\ncommand = {cmd_toml}\nargs = [\"mcp\"]\n{CODEX_TOML_END}\n"
            );
            let mut updated = stripped;
            if !updated.is_empty() && !updated.ends_with('\n') {
                updated.push('\n');
            }
            if !updated.is_empty() && !updated.ends_with("\n\n") {
                updated.push('\n');
            }
            updated.push_str(&block);
            if !dry_run {
                write_text_atomic(&path, &updated)?;
            }
        }
    }
    Ok(InstallReport {
        harness,
        component: "mcp",
        path,
        action: action_label(dry_run, "install"),
        error: None,
    })
}

fn uninstall_mcp(
    harness: Harness,
    scope: InstallScope,
    project_dir: Option<&Path>,
    dry_run: bool,
) -> Result<InstallReport, HookError> {
    let path = mcp_path(harness, scope, project_dir)?;
    if !path.is_file() {
        return Ok(InstallReport {
            harness,
            component: "mcp",
            path,
            action: "not present".into(),
            error: None,
        });
    }
    match harness {
        Harness::Claude | Harness::Agy => {
            let mut root = read_json_object_or_empty(&path)?;
            if let Some(servers) = root.get_mut("mcpServers").and_then(Value::as_object_mut) {
                servers.remove("kvar");
            }
            if !dry_run {
                write_json_pretty(&path, &Value::Object(root))?;
            }
        }
        Harness::Opencode => {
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
        }
        Harness::Codex => {
            let existing = fs::read_to_string(&path)?;
            let updated = strip_managed_toml_block(&existing, &path)?;
            if !dry_run {
                write_text_atomic(&path, &updated)?;
            }
        }
    }
    Ok(InstallReport {
        harness,
        component: "mcp",
        path,
        action: action_label(dry_run, "uninstall"),
        error: None,
    })
}

fn strip_managed_toml_block(input: &str, path: &Path) -> Result<String, HookError> {
    let has_begin = input.lines().any(|l| l.trim() == CODEX_TOML_BEGIN);
    let has_end = input.lines().any(|l| l.trim() == CODEX_TOML_END);
    if has_begin && !has_end {
        return Err(HookError::Config(format!(
            "{}: found '{CODEX_TOML_BEGIN}' without matching '{CODEX_TOML_END}'; refusing to truncate file",
            path.display()
        )));
    }
    let mut out = String::new();
    let mut skipping = false;
    for line in input.lines() {
        if line.trim() == CODEX_TOML_BEGIN {
            skipping = true;
            continue;
        }
        if line.trim() == CODEX_TOML_END && skipping {
            skipping = false;
            continue;
        }
        if !skipping {
            out.push_str(line);
            out.push('\n');
        }
    }
    while out.ends_with("\n\n") {
        out.pop();
    }
    Ok(out)
}

fn has_codex_kvar_table(input: &str) -> bool {
    input
        .lines()
        .any(|line| line.trim().starts_with("[mcp_servers.kvar]"))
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
        InstallScope::Global => std::env::var("CODEX_HOME")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .map(PathBuf::from)
            .map_or_else(|| Ok(home_dir()?.join(".codex")), Ok),
        InstallScope::Project => Ok(base_dir(scope, project_dir)?.join(".codex")),
    }
}

fn opencode_global_dir() -> Result<PathBuf, HookError> {
    let cfg_home = std::env::var("XDG_CONFIG_HOME")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .map_or_else(
            || home_dir().map(|h| h.join(".config")),
            |v| Ok(PathBuf::from(v)),
        )?;
    Ok(cfg_home.join("opencode"))
}

fn opencode_plugin_dir(
    scope: InstallScope,
    project_dir: Option<&Path>,
) -> Result<PathBuf, HookError> {
    match scope {
        InstallScope::Global => Ok(opencode_global_dir()?.join("plugins").join("kvar")),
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
        InstallScope::Global => Ok(opencode_global_dir()?.join("opencode.json")),
        InstallScope::Project => Ok(base_dir(scope, project_dir)?.join("opencode.json")),
    }
}

fn hook_cmd(bin: &str, harness: Harness, event: &str) -> String {
    let escaped_bin = shell_escape_posix(bin);
    format!("{escaped_bin} hook {} {event}", harness.as_str())
}

fn shell_escape_posix(raw: &str) -> String {
    if !raw.is_empty()
        && raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'.' | b'-' | b'_' | b':'))
    {
        return raw.to_string();
    }
    let escaped = raw.replace('\'', "'\\''");
    format!("'{escaped}'")
}

fn is_kvar_hook_command(cmd: &str) -> bool {
    let has_hook_subcmd = cmd.contains(" hook claude ")
        || cmd.contains(" hook codex ")
        || cmd.contains(" hook agy ")
        || cmd.contains(" hook opencode ");
    has_hook_subcmd
        && (cmd.contains("kvar hook ")
            || cmd.contains("kvar' hook ")
            || cmd.contains("kvar\" hook "))
}

fn contains_kvar_hook_in_text(raw: &str) -> bool {
    raw.contains("kvar hook ") || raw.contains("kvar' hook ") || raw.contains("kvar\\\" hook ")
}

fn action_label(dry_run: bool, verb: &str) -> String {
    if dry_run {
        format!("would {verb}")
    } else {
        format!("{verb}ed")
    }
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
    strip_kvar_from_group_list(list);
    list.push(json!({
        "matcher": matcher,
        "hooks": [{ "type": "command", "command": command, "timeout": 10 }]
    }));
}

fn strip_kvar_claude_style(hooks: &mut Map<String, Value>) {
    for val in hooks.values_mut() {
        if let Some(list) = val.as_array_mut() {
            strip_kvar_from_group_list(list);
        }
    }
}

fn strip_kvar_from_group_list(list: &mut Vec<Value>) {
    for group in list.iter_mut() {
        if let Some(arr) = group.get_mut("hooks").and_then(Value::as_array_mut) {
            arr.retain(|h| {
                !h.get("command")
                    .and_then(Value::as_str)
                    .is_some_and(is_kvar_hook_command)
            });
        }
    }
    list.retain(|group| {
        group
            .get("hooks")
            .and_then(Value::as_array)
            .is_none_or(|arr| !arr.is_empty())
    });
}

fn read_json_object_or_empty(path: &Path) -> Result<Map<String, Value>, HookError> {
    if !path.is_file() {
        return Ok(Map::new());
    }
    let raw = fs::read_to_string(path)?;
    if raw.trim().is_empty() {
        return Ok(Map::new());
    }
    let cleaned = strip_jsonc(&raw);
    let val: Value = serde_json::from_str(&cleaned).map_err(|e| {
        HookError::Config(format!("failed to parse JSON in {}: {e}", path.display()))
    })?;
    val.as_object()
        .cloned()
        .ok_or_else(|| HookError::Config(format!("expected JSON object in {}", path.display())))
}

fn strip_jsonc(input: &str) -> String {
    let chars: Vec<char> = input.chars().collect();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    let mut in_str = false;
    let mut escaped = false;
    while i < chars.len() {
        let ch = chars[i];
        if in_str {
            out.push(ch);
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_str = false;
            }
            i += 1;
            continue;
        }
        if ch == '"' {
            in_str = true;
            out.push('"');
            i += 1;
            continue;
        }
        if ch == '/' && i + 1 < chars.len() && chars[i + 1] == '/' {
            i += 2;
            while i < chars.len() && chars[i] != '\n' {
                i += 1;
            }
            continue;
        }
        if ch == '/' && i + 1 < chars.len() && chars[i + 1] == '*' {
            i += 2;
            while i + 1 < chars.len() && !(chars[i] == '*' && chars[i + 1] == '/') {
                i += 1;
            }
            i = (i + 2).min(chars.len());
            continue;
        }
        out.push(ch);
        i += 1;
    }
    strip_trailing_json_commas(&out)
}

fn strip_trailing_json_commas(input: &str) -> String {
    let chars: Vec<char> = input.chars().collect();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    let mut in_str = false;
    let mut escaped = false;
    while i < chars.len() {
        let ch = chars[i];
        if in_str {
            out.push(ch);
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_str = false;
            }
            i += 1;
            continue;
        }
        if ch == '"' {
            in_str = true;
            out.push('"');
            i += 1;
            continue;
        }
        if ch == ',' {
            let mut j = i + 1;
            while j < chars.len() && chars[j].is_ascii_whitespace() {
                j += 1;
            }
            if j < chars.len() && matches!(chars[j], '}' | ']') {
                i += 1;
                continue;
            }
        }
        out.push(ch);
        i += 1;
    }
    out
}

fn ensure_object_field<'a>(
    parent: &'a mut Map<String, Value>,
    key: &str,
    path: &Path,
) -> Result<&'a mut Map<String, Value>, HookError> {
    if let Some(existing) = parent.get(key)
        && !existing.is_object()
    {
        return Err(HookError::Config(format!(
            "{}: expected '{key}' to be a JSON object",
            path.display()
        )));
    }
    if !parent.contains_key(key) {
        parent.insert(key.to_string(), Value::Object(Map::new()));
    }
    parent
        .get_mut(key)
        .and_then(Value::as_object_mut)
        .ok_or_else(|| HookError::Config(format!("{}: failed to access '{key}'", path.display())))
}

fn ensure_array_field<'a>(
    parent: &'a mut Map<String, Value>,
    key: &str,
    path: &Path,
) -> Result<&'a mut Vec<Value>, HookError> {
    if let Some(existing) = parent.get(key)
        && !existing.is_array()
    {
        return Err(HookError::Config(format!(
            "{}: expected '{key}' to be a JSON array",
            path.display()
        )));
    }
    if !parent.contains_key(key) {
        parent.insert(key.to_string(), Value::Array(Vec::new()));
    }
    parent
        .get_mut(key)
        .and_then(Value::as_array_mut)
        .ok_or_else(|| HookError::Config(format!("{}: failed to access '{key}'", path.display())))
}

fn write_json_pretty(path: &Path, val: &Value) -> Result<(), HookError> {
    let rendered = format!("{}\n", serde_json::to_string_pretty(val)?);
    write_text_atomic(path, &rendered)
}

fn write_text_atomic(path: &Path, rendered: &str) -> Result<(), HookError> {
    let target = if path
        .symlink_metadata()
        .is_ok_and(|m| m.file_type().is_symlink())
    {
        fs::canonicalize(path)?
    } else {
        path.to_path_buf()
    };

    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent)?;
    }

    let existing_mode = existing_unix_mode(&target);
    let seq = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let file_name = target
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("config");
    let tmp = target.with_file_name(format!(
        ".{file_name}.kvar-{}-{seq}.tmp",
        std::process::id()
    ));

    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(existing_mode.unwrap_or(0o600));
    }
    let mut file = opts.open(&tmp)?;
    if let Err(err) = file
        .write_all(rendered.as_bytes())
        .and_then(|()| file.sync_all())
    {
        let _ = fs::remove_file(&tmp);
        return Err(err.into());
    }
    drop(file);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Some(mode) = existing_mode {
            fs::set_permissions(&tmp, fs::Permissions::from_mode(mode))?;
        }
    }
    if let Err(err) = fs::rename(&tmp, &target) {
        let _ = fs::remove_file(&tmp);
        return Err(err.into());
    }
    Ok(())
}

#[cfg(unix)]
fn existing_unix_mode(path: &Path) -> Option<u32> {
    use std::os::unix::fs::PermissionsExt;
    fs::metadata(path)
        .ok()
        .map(|m| m.permissions().mode() & 0o777)
}

#[cfg(not(unix))]
fn existing_unix_mode(_path: &Path) -> Option<u32> {
    None
}

const OPENCODE_V2_PLUGIN_TEMPLATE: &str = r#"import { execFileSync } from "node:child_process";
import { Plugin } from "@opencode/plugin";

const KVAR_BIN = __KVAR_BIN__;

function callKvar(event: string, payload: Record<string, unknown>): Record<string, unknown> {
  try {
    const stdout = execFileSync(KVAR_BIN, ["hook", "opencode", event], {
      input: JSON.stringify(payload),
      encoding: "utf8",
      timeout: 4500,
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
    const turnCounterBySession = new Map<string, number>();
    const filesBySession = new Map<string, Array<{ path: string; op: string }>>();

    const promptReg = await ctx.session.hook("prompt", (event) => {
      const sessionID = event.sessionID;
      const rawText = event.prompt?.text ?? "";
      lastPromptBySession.set(sessionID, rawText);
      lastAssistantBySession.delete(sessionID);
      turnCounterBySession.set(sessionID, (turnCounterBySession.get(sessionID) ?? 0) + 1);
      filesBySession.set(sessionID, []);
      const res = callKvar("user-prompt", {
        session_id: sessionID,
        cwd: defaultCwd,
        prompt: rawText,
      });
      const extra = asString(res.additionalContext).trim();
      if (!extra) return;
      return {
        prompt: {
          ...event.prompt,
          text: `<kvar-context>\n${extra}\n</kvar-context>\n\n${rawText}`,
        },
      };
    });

    const preToolReg = await ctx.tool.hook("before", (event) => {
      const toolName = asString(event.tool).toLowerCase();
      const args = (event.args ?? {}) as Record<string, unknown>;
      const isCommit = toolName === "bash" && /\bgit\b[\s\S]*\bcommit\b/.test(asString(args.command));
      if (!isCommit && !["edit", "write", "patch", "apply_patch"].includes(toolName)) return;
      const res = callKvar("pre-tool", {
        session_id: event.sessionID,
        cwd: defaultCwd,
        tool: toolName,
        args,
      });
      if (res.block === true) {
        const reason = asString(res.reason) || "kvar pre-tool guard triggered";
        return { error: reason };
      }
    });

    const toolReg = await ctx.tool.hook("after", (event) => {
      const toolName = asString(event.tool).toLowerCase();
      const args = (event.args ?? {}) as Record<string, unknown>;
      if (!["read", "edit", "write", "patch", "apply_patch"].includes(toolName)) return;
      const res = callKvar("post-tool", {
        session_id: event.sessionID,
        cwd: defaultCwd,
        tool: toolName,
        args,
      });
      void res;
      const filePath = asString(args.filePath || args.file_path || args.path);
      if (filePath) {
        const op = toolName === "read" ? "read" : "edit";
        const list = filesBySession.get(event.sessionID) ?? [];
        list.push({ path: filePath, op });
        filesBySession.set(event.sessionID, list);
      }
    });

    const flushStop = (sessionID: string, cwd: string, extraFiles: unknown, clearAll: boolean) => {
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
      if (assistant || files.length > 0) {
        const turnNo = turnCounterBySession.get(sessionID) ?? 0;
        callKvar("stop", {
          session_id: sessionID,
          cwd,
          event_id: `${sessionID}:turn-${turnNo}`,
          prompt: lastPromptBySession.get(sessionID) ?? "",
          assistant_message: assistant,
          files,
        });
      }
      if (clearAll) {
        lastPromptBySession.delete(sessionID);
        lastAssistantBySession.delete(sessionID);
        filesBySession.delete(sessionID);
      }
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
              flushStop(sessionID, cwd, data.files, false);
            }
          } else if (ev.type === "session.execution.succeeded") {
            flushStop(sessionID, cwd, [], true);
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
