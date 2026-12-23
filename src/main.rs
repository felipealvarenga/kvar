use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use clap::{Parser, Subcommand, ValueEnum};

use kvar::hooks::{
    ConnectOptions, Harness, HookEvent, InstallScope, connect_harnesses,
    default_fail_open_response, diagnose_harnesses, disconnect_harnesses, fill_session_dir,
    handle_hook_event, pre_tool_needs_no_guard,
};
use kvar::mcp::serve_stdio;
use kvar::topics::{
    FileTouch, PublishTurnRequest, StateAuthority, SubscriptionMode, SubscriptionView, TopicStore,
    UpsertStateRequest,
};
use kvar::update::{UpdateOutcome, check_for_update, run_update};

const MAX_HOOK_STDIN_BYTES: u64 = 2 * 1024 * 1024;

const ADVANCED_HELP: &str = "\
Advanced (run `kvar <command> --help`):
  Look closer:   ls, read, search, note
  Share topics:  bind, unbind
  Maintain:      update, disconnect, purge
  Integrate:     mcp";

#[derive(Debug, Parser)]
#[command(
    name = "kvar",
    version,
    about = "Local shared working context and belief invalidation across parallel AI coding agents",
    after_help = ADVANCED_HELP
)]
struct Cli {
    /// Directory storing `kvar.db` (defaults to `$XDG_STATE_HOME/kvar` or `~/.local/state/kvar`).
    #[arg(long, env = "KVAR_STATE", global = true)]
    state: Option<PathBuf>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Connect your coding agents to kvar. Run once.
    Connect {
        /// Target harness (all, claude, opencode, agy, codex). Default connects detected harnesses.
        target: Option<CliTarget>,
        /// Install globally (~/) or inside a project directory.
        #[arg(long, default_value = "global")]
        scope: CliScope,
        /// Project directory when `--scope project` is used (defaults to current directory).
        #[arg(long)]
        dir: Option<PathBuf>,
        /// Path to the kvar executable written into configs (defaults to current executable).
        #[arg(long)]
        bin: Option<String>,
        /// Install hooks only without touching MCP configs.
        #[arg(long, default_value_t = false, conflicts_with = "mcp_only")]
        hooks_only: bool,
        /// Register stdio MCP only without installing lifecycle hooks.
        #[arg(long, default_value_t = false, conflicts_with = "hooks_only")]
        mcp_only: bool,
        /// Show what would change without modifying any files.
        #[arg(long, default_value_t = false)]
        dry_run: bool,
    },

    /// Disconnect kvar hooks and stdio MCP from local coding harnesses.
    #[command(hide = true)]
    Disconnect {
        /// Target harness (all, claude, opencode, agy, codex).
        #[arg(default_value = "all")]
        target: CliTarget,
        /// Uninstall from global (~/) or project directory configs.
        #[arg(long, default_value = "global")]
        scope: CliScope,
        /// Project directory when `--scope project` is used.
        #[arg(long)]
        dir: Option<PathBuf>,
        /// Remove hooks only.
        #[arg(long, default_value_t = false, conflicts_with = "mcp_only")]
        hooks_only: bool,
        /// Remove stdio MCP only.
        #[arg(long, default_value_t = false, conflicts_with = "hooks_only")]
        mcp_only: bool,
        /// Show what would change without modifying any files.
        #[arg(long, default_value_t = false)]
        dry_run: bool,
    },

    /// Check that everything is connected.
    Doctor {
        /// Inspect global (~/) or project configs.
        #[arg(long, default_value = "global")]
        scope: CliScope,
        /// Directory to inspect (defaults to current directory).
        #[arg(long)]
        dir: Option<PathBuf>,
    },

    /// Update kvar to the latest GitHub release (verifies SHA-256 and swaps atomically).
    #[command(hide = true)]
    Update {
        /// Only check whether a newer release is available without installing.
        #[arg(long, default_value_t = false)]
        check: bool,
        /// Install a specific release version (e.g. `v0.1.1`).
        #[arg(long)]
        version: Option<String>,
    },

    /// See what your agents know and who is working.
    Status {
        /// Topic name (defaults to the current directory's topic).
        #[arg(long, short = 't')]
        topic: Option<String>,
        /// Continuously refresh every second when topic output changes.
        #[arg(long, short = 'w', default_value_t = false)]
        watch: bool,
        /// Print structured JSON instead of Markdown.
        #[arg(long, default_value_t = false)]
        json: bool,
    },

    /// Set a rule, goal, or decision that agents cannot overwrite.
    Set {
        /// `rule:<key>`, `goal`, `decision:<key>`, `dead_end:<key>`, or `blocked:<key>`.
        slot: String,
        /// Concise active-voice statement.
        value: String,
        /// Topic name (defaults to the current directory's topic).
        #[arg(long, short = 't')]
        topic: Option<String>,
        /// Lifecycle status: `active` or `resolved`.
        #[arg(long, default_value = "active")]
        status: String,
        /// Short reason or evidence.
        #[arg(long, short = 'r')]
        reason: Option<String>,
    },

    /// Accept an agent's proposed change to something you set.
    Accept {
        /// Slot id, such as `rule:currency`. Optional when only one challenge is pending.
        slot: Option<String>,
        /// Topic name (defaults to the current directory's topic).
        #[arg(long, short = 't')]
        topic: Option<String>,
    },

    /// Dismiss an agent's proposed change and keep yours.
    Dismiss {
        /// Slot id, such as `rule:currency`. Optional when only one challenge is pending.
        slot: Option<String>,
        /// Topic name (defaults to the current directory's topic).
        #[arg(long, short = 't')]
        topic: Option<String>,
    },

    /// Post a note or pasted spec into the topic feed.
    #[command(hide = true)]
    Note {
        summary: String,
        #[arg(long)]
        body: Option<String>,
        #[arg(long = "file")]
        files: Vec<String>,
        /// Topic name (defaults to the current directory's topic).
        #[arg(long, short = 't')]
        topic: Option<String>,
    },

    /// List active (or all) live topics.
    #[command(hide = true)]
    Ls {
        #[arg(long, default_value_t = false)]
        all: bool,
        #[arg(long, default_value_t = false)]
        json: bool,
    },

    /// Read a full entry body by sequence number, or tail entries after `--since`.
    #[command(hide = true)]
    Read {
        seq: Option<i64>,
        /// Topic name (defaults to the current directory's topic).
        #[arg(long, short = 't')]
        topic: Option<String>,
        #[arg(long, default_value_t = 0)]
        since: i64,
        #[arg(long, default_value_t = 20)]
        limit: usize,
        #[arg(long, default_value_t = false)]
        json: bool,
    },

    /// Search topic history using SQLite FTS5.
    #[command(hide = true)]
    Search {
        query: String,
        /// Optional topic filter; omit to search across all topics.
        #[arg(long, short = 't')]
        topic: Option<String>,
        #[arg(long, default_value_t = 10)]
        limit: usize,
        #[arg(long, default_value_t = false)]
        json: bool,
    },

    /// Bind a directory to one or more explicit topics (supports `:ro` suffix for read-only).
    #[command(hide = true)]
    Bind {
        #[arg(required = true)]
        topics: Vec<String>,
        #[arg(long)]
        dir: Option<PathBuf>,
        #[arg(long, default_value_t = false)]
        ro: bool,
    },

    /// Remove explicit topic binding(s) for a directory.
    #[command(hide = true)]
    Unbind {
        topic: Option<String>,
        #[arg(long)]
        dir: Option<PathBuf>,
    },

    /// Permanently delete a topic and all its stored turns, state, and bindings.
    #[command(hide = true)]
    Purge {
        /// Topic name (defaults to the current directory's topic).
        #[arg(long, short = 't')]
        topic: Option<String>,
    },

    /// Run the universal stdio MCP server (for any MCP client).
    #[command(hide = true)]
    Mcp {
        /// Expose only read/sync/search tools and block all writes.
        #[arg(long, env = "KVAR_READ_ONLY", default_value_t = false)]
        read_only: bool,
    },

    /// Process a single lifecycle hook event from stdin (invoked automatically by connected harnesses).
    #[command(hide = true)]
    Hook { harness: String, event: String },
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliTarget {
    All,
    Agy,
    Claude,
    Codex,
    Opencode,
}

impl CliTarget {
    fn expand(self) -> Vec<Harness> {
        match self {
            Self::All => Harness::all().to_vec(),
            Self::Agy => vec![Harness::Agy],
            Self::Claude => vec![Harness::Claude],
            Self::Codex => vec![Harness::Codex],
            Self::Opencode => vec![Harness::Opencode],
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliScope {
    Global,
    Project,
}

impl From<CliScope> for InstallScope {
    fn from(value: CliScope) -> Self {
        match value {
            CliScope::Global => Self::Global,
            CliScope::Project => Self::Project,
        }
    }
}

fn main() {
    let cli = Cli::parse();
    if let Err(err) = run(cli) {
        eprintln!("kvar: {err}");
        std::process::exit(1);
    }
}

fn run(cli: Cli) -> Result<(), Box<dyn std::error::Error>> {
    let state_dir = cli.state.unwrap_or_else(default_state_dir);
    let db_path = state_dir.join("kvar.db");

    match cli.command {
        Command::Hook { harness, event } => {
            handle_hook_cmd(&db_path, &harness, &event);
            Ok(())
        }
        Command::Mcp { read_only } => {
            let store = Arc::new(TopicStore::open(&db_path)?);
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()?;
            rt.block_on(serve_stdio(store, read_only))
        }
        Command::Connect {
            target,
            scope,
            dir,
            bin,
            hooks_only,
            mcp_only,
            dry_run,
        } => {
            let explicit_targets = target.is_some();
            let harnesses = target.unwrap_or(CliTarget::All).expand();
            cmd_connect(
                &harnesses,
                scope.into(),
                dir.as_deref(),
                bin,
                ConnectOptions {
                    hooks: !mcp_only,
                    mcp: !hooks_only,
                    dry_run,
                    explicit_targets,
                },
            )
        }
        Command::Disconnect {
            target,
            scope,
            dir,
            hooks_only,
            mcp_only,
            dry_run,
        } => cmd_disconnect(
            &target.expand(),
            scope.into(),
            dir.as_deref(),
            ConnectOptions {
                hooks: !mcp_only,
                mcp: !hooks_only,
                dry_run,
                explicit_targets: true,
            },
        ),
        Command::Doctor { scope, dir } => cmd_doctor(&db_path, scope.into(), dir.as_deref()),
        Command::Update { check, version } => cmd_update(check, version.as_deref()),
        other => run_topic_cmd(&db_path, other),
    }
}

fn run_topic_cmd(db_path: &Path, command: Command) -> Result<(), Box<dyn std::error::Error>> {
    let store = TopicStore::open(db_path)?;
    match command {
        Command::Status { topic, watch, json } => cmd_status(&store, topic, watch, json),
        Command::Set {
            slot,
            value,
            topic,
            status,
            reason,
        } => cmd_set(
            &store,
            topic.as_deref(),
            &slot,
            &value,
            &status,
            reason.as_deref(),
        ),
        Command::Accept { slot, topic } => cmd_accept(&store, topic.as_deref(), slot),
        Command::Dismiss { slot, topic } => cmd_dismiss(&store, topic.as_deref(), slot),
        Command::Note {
            summary,
            body,
            files,
            topic,
        } => cmd_note(&store, topic.as_deref(), &summary, body.as_deref(), files),
        Command::Ls { all, json } => cmd_ls(&store, all, json),
        Command::Read {
            seq,
            topic,
            since,
            limit,
            json,
        } => cmd_read(&store, topic, seq, since, limit, json),
        Command::Search {
            query,
            topic,
            limit,
            json,
        } => cmd_search(&store, &query, topic.as_deref(), limit, json),
        Command::Bind { topics, dir, ro } => cmd_bind(&store, topics, dir, ro),
        Command::Unbind { topic, dir } => cmd_unbind(&store, topic.as_deref(), dir),
        Command::Purge { topic } => cmd_purge(&store, topic),
        Command::Connect { .. }
        | Command::Disconnect { .. }
        | Command::Doctor { .. }
        | Command::Update { .. }
        | Command::Mcp { .. }
        | Command::Hook { .. } => Ok(()),
    }
}

fn handle_hook_cmd(db_path: &Path, harness_raw: &str, event_raw: &str) {
    let harness = Harness::parse(harness_raw);
    let event = HookEvent::parse(event_raw);
    let (Some(h), Some(ev)) = (harness, event) else {
        eprintln!("kvar hook warning: ignored unknown hook '{harness_raw} {event_raw}'");
        if let Some(fallback) = default_fail_open_response(harness, event) {
            println!("{fallback}");
        }
        return;
    };

    let mut stdin_raw = String::new();
    let _ = io::stdin()
        .take(MAX_HOOK_STDIN_BYTES)
        .read_to_string(&mut stdin_raw);

    if ev == HookEvent::PreTool
        && let Some(rewrite) = fill_session_dir(h, &stdin_raw)
    {
        println!("{rewrite}");
        return;
    }

    if ev == HookEvent::PreTool && pre_tool_needs_no_guard(h, &stdin_raw) {
        if let Some(fallback) = default_fail_open_response(Some(h), Some(ev)) {
            println!("{fallback}");
        }
        return;
    }

    let result = TopicStore::open_for_hook(db_path)
        .map_err(kvar::hooks::HookError::from)
        .and_then(|store| handle_hook_event(&store, h, ev, &stdin_raw));

    match result {
        Ok(Some(out)) => println!("{out}"),
        Ok(None) => {}
        Err(err) => {
            eprintln!("kvar hook warning: {err}");
            if let Some(fallback) = default_fail_open_response(Some(h), Some(ev)) {
                println!("{fallback}");
            }
        }
    }
}

fn cmd_connect(
    harnesses: &[Harness],
    scope: InstallScope,
    dir: Option<&Path>,
    bin: Option<String>,
    opts: ConnectOptions,
) -> Result<(), Box<dyn std::error::Error>> {
    let kvar_bin = bin.unwrap_or_else(resolve_current_bin_string);
    let reports = connect_harnesses(harnesses, scope, dir, &kvar_bin, opts)?;
    let mut had_error = false;
    for r in &reports {
        if let Some(err) = &r.error {
            had_error = true;
            eprintln!("{:<9} {:<6} error: {err}", r.harness.as_str(), r.component);
        } else {
            println!(
                "{:<9} {:<6} {:<18} {}",
                r.harness.as_str(),
                r.component,
                r.action,
                r.path.display()
            );
        }
    }
    println!();
    println!("For Hermes, OpenClaw, Cursor, or any MCP client, point stdio MCP to:");
    println!("  command: {kvar_bin}");
    println!("  args:    [\"mcp\"]");
    if had_error {
        return Err("one or more harness configs failed to update".into());
    }
    Ok(())
}

fn cmd_disconnect(
    harnesses: &[Harness],
    scope: InstallScope,
    dir: Option<&Path>,
    opts: ConnectOptions,
) -> Result<(), Box<dyn std::error::Error>> {
    let reports = disconnect_harnesses(harnesses, scope, dir, opts)?;
    let mut had_error = false;
    for r in &reports {
        if let Some(err) = &r.error {
            had_error = true;
            eprintln!("{:<9} {:<6} error: {err}", r.harness.as_str(), r.component);
        } else {
            println!(
                "{:<9} {:<6} {:<18} {}",
                r.harness.as_str(),
                r.component,
                r.action,
                r.path.display()
            );
        }
    }
    if had_error {
        return Err("one or more harness configs failed to update".into());
    }
    Ok(())
}

fn cmd_doctor(
    db_path: &Path,
    scope: InstallScope,
    dir: Option<&Path>,
) -> Result<(), Box<dyn std::error::Error>> {
    let diags = diagnose_harnesses(scope, dir)?;
    println!("Harnesses:");
    for d in diags {
        let cli = if d.cli_found { "found" } else { "not on PATH" };
        let hooks = if d.hooks_installed { "ok" } else { "missing" };
        let mcp = if d.mcp_installed { "ok" } else { "missing" };
        println!(
            "  {:<9} cli={:<11} hooks={:<7} mcp={:<7}",
            d.harness.as_str(),
            cli,
            hooks,
            mcp
        );
    }

    let inspect_dir = match dir {
        Some(p) => p.to_path_buf(),
        None => std::env::current_dir()?,
    };
    let store = TopicStore::open(db_path)?;
    let subs = store.resolve_topics_for_cwd(&inspect_dir)?;
    let bindings = store.list_bindings(Some(&inspect_dir))?;
    println!();
    println!("Directory: {}", inspect_dir.display());
    println!("Database:  {}", db_path.display());
    if subs.is_empty() {
        println!("Topics:    (none — not inside a Git repo and no `kvar bind` set)");
    } else {
        let rendered: Vec<String> = subs
            .iter()
            .map(|s| match s.view {
                SubscriptionView::All => format!("{} ({})", s.topic, s.mode.as_str()),
                SubscriptionView::Rules => format!("{} (rules, {})", s.topic, s.mode.as_str()),
            })
            .collect();
        println!("Topics:    {}", rendered.join(", "));
    }
    if !bindings.is_empty() {
        let rendered: Vec<String> = bindings
            .iter()
            .map(|b| format!("{} ({})", b.topic, b.mode.as_str()))
            .collect();
        println!("Bindings:  {}", rendered.join(", "));
    }

    let challenges = store.list_pending_challenges(None)?;
    println!("Challenges: {} pending", challenges.len());
    for c in challenges {
        println!(
            "  {} {} -> {} (by {})",
            c.topic, c.slot_key, c.challenge, c.challenge_author
        );
    }
    if let Some(latest) = check_for_update() {
        println!(
            "Update:    v{} -> {latest} available (run 'kvar update')",
            env!("CARGO_PKG_VERSION")
        );
    }
    Ok(())
}

fn cmd_update(check_only: bool, version: Option<&str>) -> Result<(), Box<dyn std::error::Error>> {
    let existing_connections: Vec<(Harness, bool, bool)> = if check_only {
        Vec::new()
    } else {
        diagnose_harnesses(InstallScope::Global, None)
            .unwrap_or_default()
            .into_iter()
            .filter(|h| h.hooks_installed || h.mcp_installed)
            .map(|h| (h.harness, h.hooks_installed, h.mcp_installed))
            .collect()
    };
    match run_update(check_only, version)? {
        UpdateOutcome::AlreadyUpToDate { current } => {
            println!("kvar {current} is already up to date.");
        }
        UpdateOutcome::Available { current, latest } => {
            println!("Update available: {current} -> {latest} (run 'kvar update')");
        }
        UpdateOutcome::Updated { from, to, binary } => {
            println!("Updated kvar {from} -> {to} ({})", binary.display());
            for (harness, hooks, mcp) in existing_connections {
                let mut cmd = std::process::Command::new(&binary);
                cmd.args(["connect", harness.as_str()]);
                if hooks && !mcp {
                    cmd.arg("--hooks-only");
                } else if mcp && !hooks {
                    cmd.arg("--mcp-only");
                }
                let status = cmd.status()?;
                if !status.success() {
                    eprintln!(
                        "kvar: updated binary, but 'kvar connect {}' exited with {status}",
                        harness.as_str()
                    );
                }
            }
        }
    }
    Ok(())
}

const NO_INFERRED_TOPIC: &str =
    "could not infer topic from current directory; pass `-t <topic>` or run `kvar bind <topic>`";

fn resolve_cli_topic(
    store: &TopicStore,
    explicit: Option<String>,
) -> Result<String, Box<dyn std::error::Error>> {
    if let Some(t) = explicit
        && !t.trim().is_empty()
    {
        return Ok(t);
    }
    let cwd = std::env::current_dir()?;
    let subs = store.resolve_topics_for_cwd(&cwd)?;
    if let Some(first) = subs.into_iter().next() {
        return Ok(first.topic);
    }
    Err(NO_INFERRED_TOPIC.into())
}

fn resolve_cli_write_topic(
    store: &TopicStore,
    explicit: Option<&str>,
    slot: Option<&str>,
) -> Result<String, Box<dyn std::error::Error>> {
    store
        .resolve_write_topic(&std::env::current_dir()?, explicit, slot)?
        .ok_or_else(|| NO_INFERRED_TOPIC.into())
}

fn cmd_status(
    store: &TopicStore,
    topic: Option<String>,
    watch: bool,
    json: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let cwd = std::env::current_dir()?;
    let explicit = topic.filter(|t| !t.trim().is_empty());
    let render = || -> Result<String, Box<dyn std::error::Error>> {
        if json {
            let packet = match &explicit {
                Some(t) => Some(store.bootstrap_snapshot(t, None)?),
                None => store.visible_snapshot(&cwd)?,
            };
            return Ok(serde_json::to_string_pretty(
                &packet.ok_or(NO_INFERRED_TOPIC)?,
            )?);
        }
        let markdown = match &explicit {
            Some(t) => Some(store.render_topic_markdown(t, None)?),
            None => store.render_visible_markdown(&cwd, None)?,
        };
        Ok(markdown.ok_or(NO_INFERRED_TOPIC)?)
    };
    if !watch {
        println!("{}", render()?);
        return Ok(());
    }

    let mut last = String::new();
    loop {
        let rendered = render()?;
        if rendered != last {
            println!("\x1b[2J\x1b[H{rendered}");
            let _ = io::stdout().flush();
            last = rendered;
        }
        thread::sleep(Duration::from_secs(1));
    }
}

fn cmd_set(
    store: &TopicStore,
    topic: Option<&str>,
    slot_id: &str,
    value: &str,
    status: &str,
    reason: Option<&str>,
) -> Result<(), Box<dyn std::error::Error>> {
    let resolved = resolve_cli_write_topic(store, topic, Some(slot_id))?;
    let cwd = std::env::current_dir()?;
    let slot = store.upsert_state(&UpsertStateRequest {
        topic: &resolved,
        slot: slot_id,
        value,
        status,
        author_session: "cli",
        harness: "cli",
        cwd: &cwd.to_string_lossy(),
        authority: StateAuthority::Human,
        reason,
    })?;
    println!(
        "Set {} [{}, {}] {} = {} (seq={})",
        slot.topic, slot.authority, slot.status, slot.slot_key, slot.value, slot.updated_seq
    );
    Ok(())
}

/// The topic and slot of the named challenge, or of the only one pending in this directory.
fn resolve_challenge(
    store: &TopicStore,
    topic: Option<&str>,
    slot: Option<String>,
) -> Result<(String, String), Box<dyn std::error::Error>> {
    if let Some(slot) = slot {
        let topic = resolve_cli_write_topic(store, topic, Some(&slot))?;
        return Ok((topic, slot));
    }
    let mut pending = Vec::new();
    if let Some(topic) = topic {
        let topic = resolve_cli_write_topic(store, Some(topic), None)?;
        pending = store.list_pending_challenges(Some(&topic))?;
    } else {
        for sub in store.resolve_topics_for_cwd(&std::env::current_dir()?)? {
            if sub.mode == SubscriptionMode::ReadOnly {
                continue;
            }
            let mut found = store.list_pending_challenges(Some(&sub.topic))?;
            found.retain(|c| sub.view == SubscriptionView::All || c.kind == "rule");
            pending.extend(found);
        }
    }
    match pending.as_slice() {
        [] => Err("no pending challenges here".into()),
        [only] => Ok((only.topic.clone(), only.slot_key.clone())),
        several => {
            let list: Vec<String> = several
                .iter()
                .map(|c| {
                    format!(
                        "  -t {} {}: {} -> {}",
                        c.topic, c.slot_key, c.value, c.challenge
                    )
                })
                .collect();
            Err(format!(
                "several challenges are pending; pass one as shown before the colon:\n{}",
                list.join("\n")
            )
            .into())
        }
    }
}

fn cmd_accept(
    store: &TopicStore,
    topic: Option<&str>,
    slot: Option<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    let (resolved, slot_key) = resolve_challenge(store, topic, slot)?;
    let cwd = std::env::current_dir()?;
    let slot = store.accept_challenge(&resolved, &slot_key, &cwd.to_string_lossy())?;
    println!(
        "Accepted challenge on {} [human, {}] {} = {} (seq={})",
        slot.topic, slot.status, slot.slot_key, slot.value, slot.updated_seq
    );
    Ok(())
}

fn cmd_dismiss(
    store: &TopicStore,
    topic: Option<&str>,
    slot: Option<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    let (resolved, slot_key) = resolve_challenge(store, topic, slot)?;
    let slot = store.dismiss_challenge(&resolved, &slot_key)?;
    println!(
        "Dismissed challenge on {} (kept human {} = {})",
        slot.topic, slot.slot_key, slot.value
    );
    Ok(())
}

fn cmd_note(
    store: &TopicStore,
    topic: Option<&str>,
    summary: &str,
    body: Option<&str>,
    files: Vec<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    let resolved = resolve_cli_write_topic(store, topic, None)?;
    let cwd = std::env::current_dir()?;
    let touches: Vec<FileTouch> = files
        .into_iter()
        .map(|p| FileTouch {
            path: p,
            op: "read".into(),
        })
        .collect();
    if let Some(entry) = store.publish_turn(&PublishTurnRequest {
        topic: &resolved,
        session_id: "cli",
        harness: "cli",
        cwd: &cwd.to_string_lossy(),
        kind: "note",
        summary,
        prompt: "",
        body: body.unwrap_or(""),
        files: &touches,
        explicit: true,
        event_id: "",
    })? {
        println!("Posted {}#{}: {}", entry.topic, entry.seq, entry.summary);
    }
    Ok(())
}

fn cmd_ls(store: &TopicStore, all: bool, json: bool) -> Result<(), Box<dyn std::error::Error>> {
    let list = store.list_topics(all)?;
    if json {
        println!("{}", serde_json::to_string_pretty(&list)?);
    } else if list.is_empty() {
        println!("No topics yet.");
    } else {
        for t in list {
            println!(
                "{:<36} {:<8} seq={:<5} state={:<3} active_sessions={}",
                t.name, t.status, t.latest_seq, t.active_state_count, t.active_sessions
            );
        }
    }
    Ok(())
}

fn cmd_read(
    store: &TopicStore,
    topic: Option<String>,
    seq: Option<i64>,
    since: i64,
    limit: usize,
    json: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let resolved = resolve_cli_topic(store, topic)?;
    if let Some(n) = seq {
        let entry = store.read_entry(&resolved, n)?;
        if json {
            println!("{}", serde_json::to_string_pretty(&entry)?);
        } else {
            println!(
                "#{} [{}] ({}) {}",
                entry.seq, entry.author, entry.kind, entry.summary
            );
            if let Some(body) = entry.body
                && !body.is_empty()
            {
                println!("\n{body}");
            }
        }
    } else {
        let entries = store.read_since(&resolved, since, limit)?;
        if json {
            println!("{}", serde_json::to_string_pretty(&entries)?);
        } else if entries.is_empty() {
            println!("No entries after seq {since}.");
        } else {
            for e in entries {
                println!("#{} [{}] ({}): {}", e.seq, e.author, e.kind, e.summary);
            }
        }
    }
    Ok(())
}

fn cmd_search(
    store: &TopicStore,
    query: &str,
    topic: Option<&str>,
    limit: usize,
    json: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let hits = store.search_entries(topic, query, limit)?;
    if json {
        println!("{}", serde_json::to_string_pretty(&hits)?);
    } else if hits.is_empty() {
        println!("No matches.");
    } else {
        for h in hits {
            println!(
                "{}#{} [{}] ({}): {}",
                h.topic, h.seq, h.author, h.kind, h.summary
            );
            if !h.snippet.is_empty() {
                println!("  {}", h.snippet);
            }
        }
    }
    Ok(())
}

fn cmd_bind(
    store: &TopicStore,
    topics: Vec<String>,
    dir: Option<PathBuf>,
    ro: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let target_dir = match dir {
        Some(p) => p,
        None => std::env::current_dir()?,
    };
    for raw in topics {
        let (name, mode) = if let Some(stripped) = raw.strip_suffix(":ro") {
            (stripped, SubscriptionMode::ReadOnly)
        } else if let Some(stripped) = raw.strip_suffix(":rw") {
            (stripped, SubscriptionMode::ReadWrite)
        } else if ro {
            (raw.as_str(), SubscriptionMode::ReadOnly)
        } else {
            (raw.as_str(), SubscriptionMode::ReadWrite)
        };
        let b = store.bind_directory(&target_dir, name, mode)?;
        println!("Bound {} -> {} ({})", b.dir, b.topic, b.mode.as_str());
    }
    Ok(())
}

fn cmd_unbind(
    store: &TopicStore,
    topic: Option<&str>,
    dir: Option<PathBuf>,
) -> Result<(), Box<dyn std::error::Error>> {
    let target_dir = match dir {
        Some(p) => p,
        None => std::env::current_dir()?,
    };
    let removed = store.unbind_directory(&target_dir, topic)?;
    println!("Removed {removed} binding(s) for {}", target_dir.display());
    Ok(())
}

fn cmd_purge(store: &TopicStore, topic: Option<String>) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(named) = topic.filter(|t| !t.trim().is_empty()) {
        return purge_and_report(store, &named);
    }
    let resolved = resolve_cli_write_topic(store, None, None)?;
    let worktrees = store.worktree_topics_cleared_with(&std::env::current_dir()?, &resolved)?;
    purge_and_report(store, &resolved)?;
    for worktree in worktrees {
        purge_and_report(store, &worktree)?;
    }
    Ok(())
}

fn purge_and_report(store: &TopicStore, topic: &str) -> Result<(), Box<dyn std::error::Error>> {
    if store.purge_topic(topic)? {
        println!("Purged topic {topic} and all its stored history.");
    } else {
        println!("Topic {topic} not found.");
    }
    Ok(())
}

fn resolve_current_bin_string() -> String {
    std::env::current_exe()
        .ok()
        .and_then(|p| p.to_str().map(ToString::to_string))
        .unwrap_or_else(|| "kvar".to_string())
}

fn default_state_dir() -> PathBuf {
    if let Ok(xdg) = std::env::var("XDG_STATE_HOME")
        && !xdg.trim().is_empty()
    {
        return PathBuf::from(xdg).join("kvar");
    }
    if let Ok(home) = std::env::var("HOME")
        && !home.trim().is_empty()
    {
        return PathBuf::from(home)
            .join(".local")
            .join("state")
            .join("kvar");
    }
    PathBuf::from(".kvar-state")
}
