use std::fs;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use clap::{Parser, Subcommand, ValueEnum};

use kvar::hooks::{
    ConnectOptions, Harness, HookEvent, InstallScope, connect_harnesses, diagnose_harnesses,
    disconnect_harnesses, handle_hook_event,
};
use kvar::mcp::serve_stdio;
use kvar::topics::{
    FileTouch, PublishTurnRequest, StateAuthority, SubscriptionMode, TopicStore, UpsertStateRequest,
};

const MAX_HOOK_STDIN_BYTES: u64 = 2 * 1024 * 1024;

#[derive(Debug, Parser)]
#[command(
    name = "kvar",
    version,
    about = "Local shared working context and belief invalidation across parallel AI coding agents"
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
    /// Connect local coding harnesses (installs lifecycle hooks and stdio MCP in one command).
    Connect {
        /// Target harness (all, claude, opencode, agy, codex).
        #[arg(default_value = "all")]
        target: CliHookTarget,
        /// Install globally (~/) or inside a project directory.
        #[arg(long, default_value = "global")]
        scope: CliInstallScope,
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
    Disconnect {
        /// Target harness (all, claude, opencode, agy, codex).
        #[arg(default_value = "all")]
        target: CliHookTarget,
        /// Uninstall from global (~/) or project directory configs.
        #[arg(long, default_value = "global")]
        scope: CliInstallScope,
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

    /// Check harness wiring, current directory topic resolution, active sessions, and pending challenges.
    Doctor {
        /// Inspect global (~/) or project configs.
        #[arg(long, default_value = "global")]
        scope: CliInstallScope,
        /// Directory to inspect (defaults to current directory).
        #[arg(long)]
        dir: Option<PathBuf>,
    },

    /// Show live compacted context (state, challenges, active siblings, hot files, recent turns).
    Status {
        /// Topic name (defaults to the first resolved topic for current directory).
        topic: Option<String>,
        /// Continuously refresh every second when topic output changes.
        #[arg(long, short = 'w', default_value_t = false)]
        watch: bool,
        /// Print structured JSON instead of Markdown.
        #[arg(long, default_value_t = false)]
        json: bool,
    },

    /// Set a human-authority business or technical rule (agents can challenge, only humans replace).
    Rule {
        /// Short stable key (e.g. "paid-invoice").
        key: String,
        /// Concise active-voice rule statement.
        value: String,
        /// Topic name (defaults to current directory topic).
        #[arg(long, short = 't')]
        topic: Option<String>,
        /// Short reason or evidence.
        #[arg(long, short = 'r')]
        reason: Option<String>,
    },

    /// Set a human-authority decision (agents can challenge, only humans replace).
    Decision {
        /// Short stable key (e.g. "cursor-commit").
        key: String,
        /// Concise active-voice decision statement.
        value: String,
        /// Topic name (defaults to current directory topic).
        #[arg(long, short = 't')]
        topic: Option<String>,
        /// Short reason or evidence.
        #[arg(long, short = 'r')]
        reason: Option<String>,
    },

    /// Set the current human-authority goal for the topic.
    Goal {
        /// Concise goal statement.
        value: String,
        /// Topic name (defaults to current directory topic).
        #[arg(long, short = 't')]
        topic: Option<String>,
    },

    /// Upsert any state slot (`goal`, `rule`, `decision`, `dead_end`, `blocked`, `question`, `note`).
    Set {
        kind: String,
        value: String,
        /// Stable key within kind (required unless kind is `goal`).
        #[arg(long, short = 'k')]
        key: Option<String>,
        /// Topic name (defaults to current directory topic).
        #[arg(long, short = 't')]
        topic: Option<String>,
        /// Lifecycle status: active, resolved, or superseded.
        #[arg(long, default_value = "active")]
        status: String,
        /// Authority level: human (default for CLI) or agent.
        #[arg(long, default_value = "human")]
        authority: String,
        /// Short reason or evidence.
        #[arg(long, short = 'r')]
        reason: Option<String>,
    },

    /// Accept a pending agent challenge on a human slot, promoting it to human truth.
    Accept {
        /// Full slot key (e.g. "rule:currency" or "decision:rounding").
        slot_key: String,
        /// Topic name (defaults to current directory topic).
        #[arg(long, short = 't')]
        topic: Option<String>,
    },

    /// Dismiss a pending agent challenge on a human slot while keeping the current human truth.
    Dismiss {
        /// Full slot key (e.g. "rule:currency").
        slot_key: String,
        /// Topic name (defaults to current directory topic).
        #[arg(long, short = 't')]
        topic: Option<String>,
    },

    /// Post a note or pasted spec into the topic feed.
    Note {
        summary: String,
        #[arg(long)]
        body: Option<String>,
        #[arg(long = "file")]
        files: Vec<String>,
        /// Topic name (defaults to current directory topic).
        #[arg(long, short = 't')]
        topic: Option<String>,
    },

    /// List active (or all) live topics.
    Ls {
        #[arg(long, default_value_t = false)]
        all: bool,
        #[arg(long, default_value_t = false)]
        json: bool,
    },

    /// Read a full unabridged entry by sequence number, or tail entries after `--since`.
    Read {
        seq: Option<i64>,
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
    Search {
        query: String,
        #[arg(long, short = 't')]
        topic: Option<String>,
        #[arg(long, default_value_t = 10)]
        limit: usize,
        #[arg(long, default_value_t = false)]
        json: bool,
    },

    /// Bind a directory to one or more shared topics (supports `:ro` suffix for listen-only).
    Bind {
        #[arg(required = true)]
        topics: Vec<String>,
        #[arg(long)]
        dir: Option<PathBuf>,
        #[arg(long, default_value_t = false)]
        ro: bool,
    },

    /// Remove explicit topic binding(s) for a directory.
    Unbind {
        topic: Option<String>,
        #[arg(long)]
        dir: Option<PathBuf>,
    },

    /// List explicit directory bindings and resolved topics for current directory.
    Bindings {
        #[arg(long)]
        dir: Option<PathBuf>,
    },

    /// Close a finished topic so it stops injecting into new sessions.
    Close { topic: Option<String> },

    /// Reopen a closed topic.
    Reopen { topic: Option<String> },

    /// Export compacted topic state to Markdown (stdout or `--out file.md`) for archiving into a wiki.
    Export {
        topic: Option<String>,
        /// Write Markdown to a file instead of stdout.
        #[arg(long, short = 'o')]
        out: Option<PathBuf>,
        /// Also close the topic after exporting it.
        #[arg(long, default_value_t = false)]
        close: bool,
    },

    /// Run the universal stdio MCP server (for Claude Code, `OpenCode`, Antigravity, Codex, Hermes, `OpenClaw`, Cursor).
    Mcp {
        /// Expose only read/sync/search tools and block all writes.
        #[arg(long, env = "KVAR_READ_ONLY", default_value_t = false)]
        read_only: bool,
    },

    /// Process a single lifecycle hook event from stdin (invoked automatically by connected harnesses).
    #[command(hide = true)]
    Hook {
        harness: CliHarness,
        event: CliHookEvent,
    },
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliHarness {
    Agy,
    Claude,
    Codex,
    Opencode,
}

impl From<CliHarness> for Harness {
    fn from(value: CliHarness) -> Self {
        match value {
            CliHarness::Agy => Self::Agy,
            CliHarness::Claude => Self::Claude,
            CliHarness::Codex => Self::Codex,
            CliHarness::Opencode => Self::Opencode,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliHookTarget {
    All,
    Agy,
    Claude,
    Codex,
    Opencode,
}

impl CliHookTarget {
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
enum CliHookEvent {
    SessionStart,
    UserPrompt,
    PreInvocation,
    PreTool,
    PostTool,
    Stop,
}

impl From<CliHookEvent> for HookEvent {
    fn from(value: CliHookEvent) -> Self {
        match value {
            CliHookEvent::SessionStart => Self::SessionStart,
            CliHookEvent::UserPrompt => Self::UserPrompt,
            CliHookEvent::PreInvocation => Self::PreInvocation,
            CliHookEvent::PreTool => Self::PreTool,
            CliHookEvent::PostTool => Self::PostTool,
            CliHookEvent::Stop => Self::Stop,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliInstallScope {
    Global,
    Project,
}

impl From<CliInstallScope> for InstallScope {
    fn from(value: CliInstallScope) -> Self {
        match value {
            CliInstallScope::Global => Self::Global,
            CliInstallScope::Project => Self::Project,
        }
    }
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    if let Err(err) = run(cli).await {
        eprintln!("kvar: {err}");
        std::process::exit(1);
    }
}

async fn run(cli: Cli) -> Result<(), Box<dyn std::error::Error>> {
    let state_dir = cli.state.unwrap_or_else(default_state_dir);
    let db_path = state_dir.join("kvar.db");

    match cli.command {
        Command::Hook { harness, event } => {
            handle_hook_cmd(&db_path, harness.into(), event.into());
            Ok(())
        }
        Command::Mcp { read_only } => {
            let store = Arc::new(TopicStore::open(&db_path)?);
            serve_stdio(store, read_only).await?;
            Ok(())
        }
        Command::Connect {
            target,
            scope,
            dir,
            bin,
            hooks_only,
            mcp_only,
            dry_run,
        } => cmd_connect(
            &target.expand(),
            scope.into(),
            dir.as_deref(),
            bin,
            ConnectOptions {
                hooks: !mcp_only,
                mcp: !hooks_only,
                dry_run,
            },
        ),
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
            },
        ),
        Command::Doctor { scope, dir } => cmd_doctor(&db_path, scope.into(), dir.as_deref()),
        other => run_topic_cmd(&db_path, other),
    }
}

fn run_topic_cmd(db_path: &Path, command: Command) -> Result<(), Box<dyn std::error::Error>> {
    let store = TopicStore::open(db_path)?;
    match command {
        Command::Status { topic, watch, json } => cmd_status(&store, topic, watch, json),
        Command::Rule {
            key,
            value,
            topic,
            reason,
        } => cmd_set(
            &store,
            &CliSet::human(topic, "rule", Some(key), value, reason),
        ),
        Command::Decision {
            key,
            value,
            topic,
            reason,
        } => cmd_set(
            &store,
            &CliSet::human(topic, "decision", Some(key), value, reason),
        ),
        Command::Goal { value, topic } => {
            cmd_set(&store, &CliSet::human(topic, "goal", None, value, None))
        }
        Command::Set {
            kind,
            value,
            key,
            topic,
            status,
            authority,
            reason,
        } => cmd_set(
            &store,
            &CliSet {
                topic,
                kind,
                key,
                value,
                status,
                authority: StateAuthority::parse(&authority),
                reason,
            },
        ),
        Command::Accept { slot_key, topic } => cmd_accept(&store, topic, &slot_key),
        Command::Dismiss { slot_key, topic } => cmd_dismiss(&store, topic, &slot_key),
        Command::Note {
            summary,
            body,
            files,
            topic,
        } => cmd_note(&store, topic, &summary, body.as_deref(), files),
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
        Command::Bindings { dir } => cmd_bindings(&store, dir),
        Command::Close { topic } => cmd_toggle_close(&store, topic, true),
        Command::Reopen { topic } => cmd_toggle_close(&store, topic, false),
        Command::Export { topic, out, close } => cmd_export(&store, topic, out, close),
        Command::Connect { .. }
        | Command::Disconnect { .. }
        | Command::Doctor { .. }
        | Command::Mcp { .. }
        | Command::Hook { .. } => Ok(()),
    }
}

fn handle_hook_cmd(db_path: &Path, harness: Harness, event: HookEvent) {
    let mut stdin_raw = String::new();
    let _ = io::stdin()
        .take(MAX_HOOK_STDIN_BYTES)
        .read_to_string(&mut stdin_raw);

    let result = TopicStore::open(db_path)
        .map_err(kvar::hooks::HookError::from)
        .and_then(|store| handle_hook_event(&store, harness, event, &stdin_raw));

    match result {
        Ok(Some(out)) => println!("{out}"),
        Ok(None) => {}
        Err(err) => {
            eprintln!("kvar hook warning: {err}");
            if matches!(harness, Harness::Agy) {
                if matches!(event, HookEvent::Stop) {
                    println!(r#"{{"decision":"stop"}}"#);
                } else if matches!(event, HookEvent::PreTool) {
                    println!(r#"{{"decision":"allow"}}"#);
                } else {
                    println!("{{}}");
                }
            } else if matches!(harness, Harness::Opencode) {
                println!("{{}}");
            }
        }
    }
}

fn cmd_connect(
    targets: &[Harness],
    scope: InstallScope,
    dir: Option<&Path>,
    bin: Option<String>,
    opts: ConnectOptions,
) -> Result<(), Box<dyn std::error::Error>> {
    let kvar_bin = bin.unwrap_or_else(resolve_current_bin_string);
    let reports = connect_harnesses(targets, scope, dir, &kvar_bin, opts)?;
    for r in reports {
        println!(
            "{:<9} {:<6} {:<15} {}",
            r.harness.as_str(),
            r.component,
            r.action,
            r.path.display()
        );
    }
    println!(
        "\nFor Hermes, OpenClaw, Cursor, or any MCP client, point stdio MCP to:\n  command: {kvar_bin}\n  args:    [\"mcp\"]"
    );
    Ok(())
}

fn cmd_disconnect(
    targets: &[Harness],
    scope: InstallScope,
    dir: Option<&Path>,
    opts: ConnectOptions,
) -> Result<(), Box<dyn std::error::Error>> {
    let reports = disconnect_harnesses(targets, scope, dir, opts)?;
    for r in reports {
        println!(
            "{:<9} {:<6} {:<15} {}",
            r.harness.as_str(),
            r.component,
            r.action,
            r.path.display()
        );
    }
    Ok(())
}

fn cmd_doctor(
    db_path: &Path,
    scope: InstallScope,
    dir: Option<&Path>,
) -> Result<(), Box<dyn std::error::Error>> {
    let diag = diagnose_harnesses(scope, dir)?;
    println!("Harnesses:");
    for d in diag {
        let cli_state = if d.binary_on_path {
            "found"
        } else {
            "not on PATH"
        };
        let hooks_state = if d.hooks_installed { "ok" } else { "missing" };
        let mcp_state = if d.mcp_installed { "ok" } else { "missing" };
        println!(
            "  {:<9} cli={:<11} hooks={:<7} mcp={:<7}",
            d.harness.as_str(),
            cli_state,
            hooks_state,
            mcp_state
        );
    }

    let target_dir = match dir {
        Some(p) => p.to_path_buf(),
        None => std::env::current_dir()?,
    };
    let store = TopicStore::open(db_path)?;
    let subs = store.resolve_topics_for_cwd(&target_dir)?;
    println!("\nDirectory: {}", target_dir.display());
    println!("Database:  {}", db_path.display());
    if subs.is_empty() {
        println!(
            "Topic:     none (not a git repo and no explicit binding; run `kvar bind <topic>`)"
        );
    } else {
        let names: Vec<String> = subs
            .iter()
            .map(|s| format!("{} ({})", s.topic, s.mode.as_str()))
            .collect();
        println!("Topics:    {}", names.join(", "));
        if let Some(primary) = subs.first() {
            let pending = store.list_pending_challenges(Some(&primary.topic))?;
            if pending.is_empty() {
                println!("Challenges: 0 pending");
            } else {
                println!("Challenges: {} pending", pending.len());
                for ch in pending {
                    println!(
                        "  - {} -> \"{}\" (run `kvar accept {}` or `kvar dismiss {}`)",
                        ch.slot_key, ch.challenge, ch.slot_key, ch.slot_key
                    );
                }
            }
        }
    }
    Ok(())
}

fn resolve_cli_topic(
    store: &TopicStore,
    explicit: Option<String>,
) -> Result<String, Box<dyn std::error::Error>> {
    if let Some(t) = explicit {
        return Ok(t);
    }
    let cwd = std::env::current_dir()?;
    let subs = store.resolve_topics_for_cwd(&cwd)?;
    if let Some(rw) = subs.iter().find(|s| s.mode == SubscriptionMode::Rw) {
        return Ok(rw.topic.clone());
    }
    if let Some(first) = subs.into_iter().next() {
        return Ok(first.topic);
    }
    Err(format!(
        "no active topic for {} (pass --topic <name> or run `kvar bind <name>`)",
        cwd.display()
    )
    .into())
}

fn cmd_status(
    store: &TopicStore,
    topic: Option<String>,
    watch: bool,
    json: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let resolved = resolve_cli_topic(store, topic)?;
    if !watch {
        if json {
            let packet = store.bootstrap_snapshot(&resolved, None)?;
            println!("{}", serde_json::to_string_pretty(&packet)?);
        } else {
            println!("{}", store.render_topic_markdown(&resolved)?);
        }
        return Ok(());
    }

    let mut last = String::new();
    loop {
        let rendered = if json {
            let packet = store.bootstrap_snapshot(&resolved, None)?;
            serde_json::to_string_pretty(&packet)?
        } else {
            store.render_topic_markdown(&resolved)?
        };
        if rendered != last {
            println!("\x1b[2J\x1b[H{rendered}");
            let _ = io::stdout().flush();
            last = rendered;
        }
        thread::sleep(Duration::from_secs(1));
    }
}

struct CliSet {
    topic: Option<String>,
    kind: String,
    key: Option<String>,
    value: String,
    status: String,
    authority: StateAuthority,
    reason: Option<String>,
}

impl CliSet {
    fn human(
        topic: Option<String>,
        kind: &str,
        key: Option<String>,
        value: String,
        reason: Option<String>,
    ) -> Self {
        Self {
            topic,
            kind: kind.into(),
            key,
            value,
            status: "active".into(),
            authority: StateAuthority::Human,
            reason,
        }
    }
}

fn cmd_set(store: &TopicStore, args: &CliSet) -> Result<(), Box<dyn std::error::Error>> {
    let topic = resolve_cli_topic(store, args.topic.clone())?;
    let cwd = std::env::current_dir()
        .ok()
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_default();
    let slot = store.upsert_state(&UpsertStateRequest {
        topic: &topic,
        kind: &args.kind,
        key: args.key.as_deref(),
        value: &args.value,
        status: &args.status,
        author_session: "cli",
        harness: "cli",
        cwd: &cwd,
        authority: args.authority,
        reason: args.reason.as_deref(),
    })?;
    if slot.challenged {
        println!(
            "Challenged human slot {} {} (seq={}); human truth kept: {}",
            slot.topic, slot.slot_key, slot.challenge_seq, slot.value
        );
    } else {
        println!(
            "Set {} [{}, {}] {} = {} (seq={})",
            slot.topic, slot.authority, slot.status, slot.slot_key, slot.value, slot.updated_seq
        );
    }
    Ok(())
}

fn cmd_accept(
    store: &TopicStore,
    topic: Option<String>,
    slot_key: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let resolved = resolve_cli_topic(store, topic)?;
    let cwd = std::env::current_dir()
        .ok()
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_default();
    let slot = store.accept_challenge(&resolved, slot_key, &cwd)?;
    println!(
        "Accepted challenge on {} {} -> {} (human, seq={})",
        slot.topic, slot.slot_key, slot.value, slot.updated_seq
    );
    Ok(())
}

fn cmd_dismiss(
    store: &TopicStore,
    topic: Option<String>,
    slot_key: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let resolved = resolve_cli_topic(store, topic)?;
    let slot = store.dismiss_challenge(&resolved, slot_key)?;
    println!(
        "Dismissed challenge on {} {}; human truth kept: {}",
        slot.topic, slot.slot_key, slot.value
    );
    Ok(())
}

fn cmd_note(
    store: &TopicStore,
    topic: Option<String>,
    summary: &str,
    body: Option<&str>,
    files: Vec<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    let resolved = resolve_cli_topic(store, topic)?;
    let cwd = std::env::current_dir()
        .ok()
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_default();
    let touches: Vec<FileTouch> = files
        .into_iter()
        .map(|p| FileTouch {
            path: p,
            op: "read".to_string(),
        })
        .collect();
    let full = body.unwrap_or(summary);
    if let Some(entry) = store.publish_turn(&PublishTurnRequest {
        topic: &resolved,
        session_id: "cli",
        harness: "cli",
        cwd: &cwd,
        kind: "note",
        prompt: summary,
        assistant_text: full,
        files: &touches,
        reject_secrets: true,
    })? {
        println!("Posted {}#{}", entry.topic, entry.seq);
    } else {
        println!("Skipped (empty or recent duplicate).");
    }
    Ok(())
}

fn cmd_ls(store: &TopicStore, all: bool, json: bool) -> Result<(), Box<dyn std::error::Error>> {
    let list = store.list_topics(all)?;
    if json {
        println!("{}", serde_json::to_string_pretty(&list)?);
    } else if list.is_empty() {
        println!("No topics.");
    } else {
        for t in list {
            println!(
                "{}\t{}\tseq={}\tstate={}\tsessions={}",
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
    if let Some(s) = seq {
        let entry = store.read_entry(&resolved, s)?;
        if json {
            println!("{}", serde_json::to_string_pretty(&entry)?);
        } else {
            println!(
                "#{} [{}] ({})\n{}\n",
                entry.seq,
                entry.author_session,
                entry.kind,
                entry.full_body.unwrap_or(entry.summary)
            );
        }
    } else {
        let entries = store.read_since(&resolved, since, limit)?;
        if json {
            println!("{}", serde_json::to_string_pretty(&entries)?);
        } else if entries.is_empty() {
            println!("No entries.");
        } else {
            for e in entries {
                println!(
                    "#{} [{}] ({}): {}",
                    e.seq, e.author_session, e.kind, e.summary
                );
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
                "{}#{} [{}]: {}",
                h.topic,
                h.seq,
                h.author_session,
                if h.snippet.trim().is_empty() {
                    h.summary
                } else {
                    h.snippet
                }
            );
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
        Some(d) => d,
        None => std::env::current_dir()?,
    };
    for raw in topics {
        let (name, mode) = match raw.rsplit_once(':') {
            Some((lhs, rhs))
                if rhs.eq_ignore_ascii_case("ro") || rhs.eq_ignore_ascii_case("rw") =>
            {
                (lhs, SubscriptionMode::parse(rhs))
            }
            _ => (
                raw.as_str(),
                if ro {
                    SubscriptionMode::Ro
                } else {
                    SubscriptionMode::Rw
                },
            ),
        };
        let b = store.bind_directory(&target_dir, name, mode)?;
        println!("Bound {} -> {} ({})", b.dir_path, b.topic, b.mode.as_str());
    }
    Ok(())
}

fn cmd_unbind(
    store: &TopicStore,
    topic: Option<&str>,
    dir: Option<PathBuf>,
) -> Result<(), Box<dyn std::error::Error>> {
    let target_dir = match dir {
        Some(d) => d,
        None => std::env::current_dir()?,
    };
    let removed = store.unbind_directory(&target_dir, topic)?;
    println!("Removed {removed} binding(s) for {}.", target_dir.display());
    Ok(())
}

fn cmd_bindings(
    store: &TopicStore,
    dir: Option<PathBuf>,
) -> Result<(), Box<dyn std::error::Error>> {
    let bindings = store.list_bindings(dir.as_deref())?;
    if bindings.is_empty() {
        println!("No explicit bindings.");
    } else {
        for b in bindings {
            println!("{}\t{}\t{}", b.dir_path, b.topic, b.mode.as_str());
        }
    }
    let cwd = match dir {
        Some(d) => d,
        None => std::env::current_dir()?,
    };
    let active = store.resolve_topics_for_cwd(&cwd)?;
    let summary: Vec<String> = active
        .into_iter()
        .map(|s| format!("{} ({})", s.topic, s.mode.as_str()))
        .collect();
    if summary.is_empty() {
        println!("\nResolved for {}: none", cwd.display());
    } else {
        println!("\nResolved for {}: {}", cwd.display(), summary.join(", "));
    }
    Ok(())
}

fn cmd_toggle_close(
    store: &TopicStore,
    topic: Option<String>,
    close: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let resolved = resolve_cli_topic(store, topic)?;
    let changed = if close {
        store.close_topic(&resolved)?
    } else {
        store.reopen_topic(&resolved)?
    };
    if changed {
        println!(
            "{} topic '{resolved}'.",
            if close { "Closed" } else { "Reopened" }
        );
    } else {
        println!("Topic '{resolved}' not found.");
    }
    Ok(())
}

fn cmd_export(
    store: &TopicStore,
    topic: Option<String>,
    out: Option<PathBuf>,
    close: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let resolved = resolve_cli_topic(store, topic)?;
    let md = store.render_topic_markdown(&resolved)?;
    if let Some(path) = out {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        fs::write(&path, format!("{md}\n"))?;
        println!("Exported '{resolved}' -> {}", path.display());
    } else {
        println!("{md}");
    }
    if close {
        let _ = store.close_topic(&resolved)?;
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
        return Path::new(&xdg).join("kvar");
    }
    if let Ok(home) = std::env::var("HOME")
        && !home.trim().is_empty()
    {
        return Path::new(&home).join(".local/state/kvar");
    }
    if let Ok(local_app_data) = std::env::var("LOCALAPPDATA")
        && !local_app_data.trim().is_empty()
    {
        return Path::new(&local_app_data).join("kvar");
    }
    PathBuf::from(".kvar")
}
