use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::thread;

use kvar::hooks::{
    ConnectOptions, Harness, HookEvent, InstallScope, connect_harnesses, diagnose_harnesses,
    disconnect_harnesses, handle_hook_event,
};
use kvar::topics::{
    FileTouch, PublishTurnRequest, StateAuthority, SubscriptionMode, TopicError, TopicStore,
    TopicSubscription, UpsertStateRequest, infer_auto_topic,
};
use serde_json::{Value, json};
use tempfile::TempDir;

fn make_git_repo(dir: &Path, branch: &str) -> Result<(), Box<dyn std::error::Error>> {
    fs::create_dir_all(dir.join(".git"))?;
    fs::write(dir.join(".git/HEAD"), format!("ref: refs/heads/{branch}\n"))?;
    Ok(())
}

fn make_linked_worktree(
    main_repo: &Path,
    wt_dir: &Path,
    wt_name: &str,
    branch: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let wt_git_dir = main_repo.join(".git/worktrees").join(wt_name);
    fs::create_dir_all(&wt_git_dir)?;
    fs::write(
        wt_git_dir.join("HEAD"),
        format!("ref: refs/heads/{branch}\n"),
    )?;
    fs::write(wt_git_dir.join("commondir"), "../..\n")?;
    fs::create_dir_all(wt_dir)?;
    fs::write(
        wt_dir.join(".git"),
        format!("gitdir: {}\n", wt_git_dir.display()),
    )?;
    Ok(())
}

#[test]
fn repo_identity_separates_same_named_repos_survives_branch_switch_and_scopes_worktree_conflicts()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let store = TopicStore::open(&tmp.path().join("kvar.db"))?;

    let repo_a = tmp.path().join("work/api");
    let repo_b = tmp.path().join("personal/api");
    let wt_a2 = tmp.path().join("work/api-wt2");
    make_git_repo(&repo_a, "main")?;
    make_git_repo(&repo_b, "main")?;
    make_linked_worktree(&repo_a, &wt_a2, "wt2", "feat/webhooks")?;

    fs::write(repo_a.join("main.rs"), "fn a() {}\n")?;
    fs::write(wt_a2.join("main.rs"), "fn wt2() {}\n")?;

    let work_topic = infer_auto_topic(&repo_a).ok_or("expected repo_a topic")?;
    let personal_topic = infer_auto_topic(&repo_b).ok_or("expected repo_b topic")?;
    assert_ne!(work_topic, personal_topic);

    fs::write(repo_a.join(".git/HEAD"), "ref: refs/heads/feat/billing\n")?;
    let feat_topic = infer_auto_topic(&repo_a).ok_or("expected feat topic")?;
    assert_eq!(work_topic, feat_topic);

    fs::write(
        repo_a.join(".git/HEAD"),
        "0123456789abcdef0123456789abcdef01234567\n",
    )?;
    let detached_topic = infer_auto_topic(&repo_a).ok_or("expected detached topic")?;
    assert_eq!(work_topic, detached_topic);

    let wt2_topic = infer_auto_topic(&wt_a2).ok_or("expected linked worktree topic")?;
    assert_eq!(work_topic, wt2_topic);

    fs::write(repo_b.join(".kvar-topics"), format!("{work_topic}\n"))?;
    let resolved_b = store.resolve_topics_for_cwd(&repo_b)?;
    assert_eq!(resolved_b.len(), 1);
    assert_eq!(resolved_b[0].topic, personal_topic);

    let non_git = tmp.path().join("scratch");
    fs::create_dir_all(&non_git)?;
    assert_eq!(store.resolve_topics_for_cwd(&non_git)?.len(), 0);

    let subs_a = store.resolve_topics_for_cwd(&repo_a)?;
    store.record_file_touches(
        &subs_a,
        "claude:s1",
        "claude",
        &repo_a.to_string_lossy(),
        &[FileTouch {
            path: "main.rs".into(),
            op: "edit".into(),
        }],
    )?;
    let same_wt_block = store.check_pre_edit(
        &subs_a,
        "opencode:s2",
        "opencode",
        &repo_a.to_string_lossy(),
        &["main.rs".into()],
    )?;
    assert!(same_wt_block.is_some());

    let subs_wt2 = store.resolve_topics_for_cwd(&wt_a2)?;
    let other_wt_block = store.check_pre_edit(
        &subs_wt2,
        "opencode:s3",
        "opencode",
        &wt_a2.to_string_lossy(),
        &["main.rs".into()],
    )?;
    assert!(other_wt_block.is_none());
    Ok(())
}

#[test]
fn human_authority_resists_identical_agent_replay_and_preserves_status_challenges()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let store = TopicStore::open(&tmp.path().join("kvar.db"))?;
    let topic = "billing-111111";

    store.upsert_state(&UpsertStateRequest {
        topic,
        slot: "rule:currency",
        value: "Store amounts in integer cents.",
        status: "active",
        author_session: "cli",
        harness: "cli",
        cwd: "/",
        authority: StateAuthority::Human,
        reason: Some("Exact math."),
    })?;

    let replay = store.upsert_state(&UpsertStateRequest {
        topic,
        slot: "rule:currency",
        value: "Store amounts in integer cents.",
        status: "active",
        author_session: "claude:s1",
        harness: "claude",
        cwd: "/",
        authority: StateAuthority::Agent,
        reason: None,
    })?;
    assert_eq!(replay.authority, "human");
    assert!(!replay.challenged);

    let challenged = store.upsert_state(&UpsertStateRequest {
        topic,
        slot: "rule:currency",
        value: "Store amounts in micro-cents.",
        status: "active",
        author_session: "claude:s1",
        harness: "claude",
        cwd: "/",
        authority: StateAuthority::Agent,
        reason: Some("Sub-cent FX."),
    })?;
    assert_eq!(challenged.authority, "human");
    assert_eq!(challenged.value, "Store amounts in integer cents.");
    assert!(challenged.challenged);
    assert_eq!(challenged.challenge, "Store amounts in micro-cents.");

    let replay_after_challenge = store.upsert_state(&UpsertStateRequest {
        topic,
        slot: "rule:currency",
        value: "Store amounts in integer cents.",
        status: "active",
        author_session: "claude:s1",
        harness: "claude",
        cwd: "/",
        authority: StateAuthority::Agent,
        reason: None,
    })?;
    assert_eq!(replay_after_challenge.authority, "human");
    assert!(replay_after_challenge.challenged);

    let dismissed = store.dismiss_challenge(topic, "rule:currency")?;
    assert!(!dismissed.challenged);
    assert_eq!(dismissed.value, "Store amounts in integer cents.");

    let status_challenge = store.upsert_state(&UpsertStateRequest {
        topic,
        slot: "rule:currency",
        value: "Store amounts in integer cents.",
        status: "resolved",
        author_session: "opencode:s2",
        harness: "opencode",
        cwd: "/",
        authority: StateAuthority::Agent,
        reason: Some("Migrated to ledger library."),
    })?;
    assert!(status_challenge.challenged);
    assert_eq!(status_challenge.status, "active");
    assert_eq!(status_challenge.challenge_status, "resolved");

    let accepted = store.accept_challenge(topic, "rule:currency", "/")?;
    assert_eq!(accepted.authority, "human");
    assert_eq!(accepted.status, "resolved");
    assert!(!accepted.challenged);
    Ok(())
}

#[test]
fn bootstrap_never_truncates_rules_and_delta_drains_60_entries_losslessly()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let store = TopicStore::open(&tmp.path().join("kvar.db"))?;
    let topic = "rules-222222";
    let subs = vec![TopicSubscription {
        topic: topic.into(),
        mode: SubscriptionMode::ReadWrite,
    }];

    for idx in 1..=4 {
        let filler = "x".repeat(1_600);
        store.upsert_state(&UpsertStateRequest {
            topic,
            slot: &format!("rule:long-{idx}"),
            value: &format!("RULE_MARKER_{idx} {filler}"),
            status: "active",
            author_session: "cli",
            harness: "cli",
            cwd: "/",
            authority: StateAuthority::Human,
            reason: None,
        })?;
    }

    let boot = store
        .poll_for_prompt(&subs, "claude:s1", "claude", "/tmp", "start")?
        .ok_or("expected bootstrap")?;
    for idx in 1..=4 {
        assert!(
            boot.contains(&format!("RULE_MARKER_{idx}")),
            "missing rule {idx} in bootstrap"
        );
    }
    assert!(boot.contains("PROTOCOL"));

    for i in 1..=60 {
        if i % 15 == 0 {
            store.upsert_state(&UpsertStateRequest {
                topic,
                slot: &format!("decision:d{i}"),
                value: &format!("DECISION_ITEM_{i} confirmed across services."),
                status: "active",
                author_session: "opencode:s2",
                harness: "opencode",
                cwd: "/",
                authority: StateAuthority::Agent,
                reason: None,
            })?;
        } else {
            store.publish_turn(&PublishTurnRequest {
                topic,
                session_id: "opencode:s2",
                harness: "opencode",
                cwd: "/",
                kind: "turn",
                summary: &format!("TURN_ITEM_{i} completed step for audit."),
                prompt: "",
                body: "",
                files: &[],
                explicit: true,
                event_id: "",
            })?;
        }
    }

    let mut seen = Vec::new();
    for _ in 0..30 {
        let Some(delta) =
            store.poll_for_prompt(&subs, "claude:s1", "claude", "/tmp", "continue")?
        else {
            break;
        };
        for i in 1..=60 {
            let marker = if i % 15 == 0 {
                format!("DECISION_ITEM_{i} ")
            } else {
                format!("TURN_ITEM_{i} ")
            };
            if delta.contains(&marker) {
                seen.push(i);
            }
        }
    }
    assert_eq!(seen, (1..=60).collect::<Vec<_>>());
    Ok(())
}

#[test]
fn pre_edit_guard_per_path_versions_and_read_after_edit() -> Result<(), Box<dyn std::error::Error>>
{
    let tmp = TempDir::new()?;
    let store = TopicStore::open(&tmp.path().join("kvar.db"))?;
    let repo = tmp.path().join("repo");
    make_git_repo(&repo, "main")?;
    fs::write(repo.join("a.rs"), "pub fn a() {}\n")?;
    fs::write(repo.join("b.rs"), "pub fn b() {}\n")?;

    let cwd = repo.to_string_lossy().into_owned();
    let subs = store.resolve_topics_for_cwd(&repo)?;

    store.record_file_touches(
        &subs,
        "claude:s1",
        "claude",
        &cwd,
        &[
            FileTouch {
                path: "b.rs".into(),
                op: "edit".into(),
            },
            FileTouch {
                path: "a.rs".into(),
                op: "edit".into(),
            },
        ],
    )?;

    let warn_a = store.check_pre_edit(&subs, "opencode:s2", "opencode", &cwd, &["a.rs".into()])?;
    assert!(warn_a.as_deref().is_some_and(|w| w.contains("a.rs")));
    assert!(
        store
            .check_pre_edit(&subs, "opencode:s2", "opencode", &cwd, &["a.rs".into()])?
            .is_none()
    );

    let warn_b = store.check_pre_edit(&subs, "opencode:s2", "opencode", &cwd, &["b.rs".into()])?;
    assert!(warn_b.as_deref().is_some_and(|w| w.contains("b.rs")));

    store.record_file_touches(
        &subs,
        "claude:s1",
        "claude",
        &cwd,
        &[FileTouch {
            path: "a.rs".into(),
            op: "read".into(),
        }],
    )?;
    assert!(
        store
            .check_pre_edit(&subs, "opencode:s2", "opencode", &cwd, &["a.rs".into()])?
            .is_none()
    );
    Ok(())
}

#[test]
fn pre_edit_guard_drift_deletion_symlink_and_mid_turn_rule()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let store = TopicStore::open(&tmp.path().join("kvar.db"))?;
    let repo = tmp.path().join("repo");
    make_git_repo(&repo, "main")?;
    fs::write(repo.join("a.rs"), "pub fn a() {}\n")?;
    fs::write(repo.join("c.rs"), "pub fn c() {}\n")?;
    fs::write(repo.join("d.rs"), "pub fn d() {}\n")?;

    let outside = tmp.path().join("outside-secret.txt");
    fs::write(&outside, "outside content")?;
    #[cfg(unix)]
    std::os::unix::fs::symlink(&outside, repo.join("escape.txt"))?;

    let cwd = repo.to_string_lossy().into_owned();
    let subs = store.resolve_topics_for_cwd(&repo)?;

    store.record_file_touches(
        &subs,
        "opencode:s2",
        "opencode",
        &cwd,
        &[
            FileTouch {
                path: "c.rs".into(),
                op: "read".into(),
            },
            FileTouch {
                path: "d.rs".into(),
                op: "read".into(),
            },
            FileTouch {
                path: "escape.txt".into(),
                op: "read".into(),
            },
        ],
    )?;

    fs::write(repo.join("c.rs"), "pub fn c() { 42 }\n")?;
    let drift_c = store.check_pre_edit(&subs, "opencode:s2", "opencode", &cwd, &["c.rs".into()])?;
    assert!(drift_c.as_deref().is_some_and(|w| w.contains("DRIFT")));
    assert!(
        store
            .check_pre_edit(&subs, "opencode:s2", "opencode", &cwd, &["c.rs".into()])?
            .is_none()
    );

    fs::remove_file(repo.join("d.rs"))?;
    let drift_del =
        store.check_pre_edit(&subs, "opencode:s2", "opencode", &cwd, &["d.rs".into()])?;
    assert!(
        drift_del
            .as_deref()
            .is_some_and(|w| w.contains("deleted on disk"))
    );

    fs::write(&outside, "mutated outside content")?;
    assert!(
        store
            .check_pre_edit(
                &subs,
                "opencode:s2",
                "opencode",
                &cwd,
                &["escape.txt".into()]
            )?
            .is_none()
    );

    store.upsert_state(&UpsertStateRequest {
        topic: &subs[0].topic,
        slot: "rule:refunds",
        value: "Always emit credit notes for paid invoices.",
        status: "active",
        author_session: "claude:s1",
        harness: "claude",
        cwd: &cwd,
        authority: StateAuthority::Agent,
        reason: None,
    })?;
    let rule_guard =
        store.check_pre_edit(&subs, "opencode:s2", "opencode", &cwd, &["a.rs".into()])?;
    assert!(
        rule_guard
            .as_deref()
            .is_some_and(|w| w.contains("credit notes"))
    );
    assert!(
        store
            .check_pre_edit(&subs, "opencode:s2", "opencode", &cwd, &["a.rs".into()])?
            .is_none()
    );
    Ok(())
}

#[test]
fn direct_mcp_receipt_stamping_preserves_summary_ignores_reads_and_event_id_dedupes()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let store = TopicStore::open(&tmp.path().join("kvar.db"))?;
    let repo = tmp.path().join("repo");
    make_git_repo(&repo, "main")?;
    let cwd = repo.to_string_lossy().into_owned();
    let topic = infer_auto_topic(&repo).ok_or("expected topic")?;

    let posted = store
        .publish_turn(&PublishTurnRequest {
            topic: &topic,
            session_id: "mcp:11223344",
            harness: "mcp",
            cwd: &cwd,
            kind: "note",
            summary: "Exact user summary stays intact",
            prompt: "",
            body: "Detailed spec body with long technical notes.",
            files: &[],
            explicit: true,
            event_id: "",
        })?
        .ok_or("expected entry")?;
    assert_eq!(posted.summary, "Exact user summary stays intact");

    let _ = handle_hook_event(
        &store,
        Harness::Opencode,
        HookEvent::PostTool,
        &json!({
            "session_id": "ses-reader",
            "cwd": cwd,
            "tool": "execute",
            "output": { "topic": topic, "seq": posted.seq }
        })
        .to_string(),
    )?;
    let still_mcp = store.read_entry(&topic, posted.seq)?;
    assert_eq!(still_mcp.author, "mcp:11223344");

    let _ = handle_hook_event(
        &store,
        Harness::Claude,
        HookEvent::PostTool,
        &json!({
            "session_id": "ses-writer",
            "cwd": cwd,
            "tool_name": "mcp__kvar__context_post",
            "tool_response": [{ "type": "text", "text": json!({ "topic": topic, "seq": posted.seq }).to_string() }]
        })
        .to_string(),
    )?;
    let stamped = store.read_entry(&topic, posted.seq)?;
    assert_eq!(stamped.author, "claude:ses-writer");

    let stop_payload = json!({
        "session_id": "oc-1",
        "cwd": cwd,
        "event_id": "oc-1:turn-1",
        "prompt": "Fix tax rounding",
        "assistant_message": "Updated tax.rs to round half-even.",
        "files": []
    })
    .to_string();
    let _ = handle_hook_event(&store, Harness::Opencode, HookEvent::Stop, &stop_payload)?;
    let _ = handle_hook_event(&store, Harness::Opencode, HookEvent::Stop, &stop_payload)?;
    let all = store.read_since(&topic, posted.seq, 10)?;
    assert_eq!(all.len(), 1);
    Ok(())
}

#[test]
fn read_only_binding_blocks_writes_and_purge_wipes_all_history()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let store = TopicStore::open(&tmp.path().join("kvar.db"))?;
    let client_dir = tmp.path().join("client-a");
    fs::create_dir_all(&client_dir)?;

    store.bind_directory(&client_dir, "product-core", SubscriptionMode::ReadOnly)?;
    let ro_err = store.ensure_topic_writable_for_cwd(&client_dir, "product-core");
    assert!(matches!(ro_err, Err(TopicError::ReadOnly(_))));

    store.upsert_state(&UpsertStateRequest {
        topic: "product-core",
        slot: "rule:auth",
        value: "Use OAuth2 PKCE everywhere.",
        status: "active",
        author_session: "cli",
        harness: "cli",
        cwd: "/",
        authority: StateAuthority::Human,
        reason: None,
    })?;
    assert!(
        !store
            .search_entries(Some("product-core"), "PKCE", 5)?
            .is_empty()
    );

    assert!(store.purge_topic("product-core")?);
    assert!(store.list_topics(true)?.is_empty());
    assert!(
        store
            .search_entries(Some("product-core"), "PKCE", 5)?
            .is_empty()
    );
    assert!(store.list_bindings(Some(&client_dir))?.is_empty());
    Ok(())
}

#[test]
fn installer_preserves_symlinks_hook_groups_jsonc_quoted_paths_and_codex_toml()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let proj = tmp.path().join("proj");
    fs::create_dir_all(proj.join(".claude"))?;
    fs::create_dir_all(proj.join(".codex"))?;

    let dotfiles = tmp.path().join("dotfiles-claude-settings.json");
    fs::write(
        &dotfiles,
        json!({
            "hooks": {
                "PreToolUse": [{
                    "matcher": "Edit",
                    "hooks": [
                        { "type": "command", "command": "/usr/local/bin/my-linter" },
                        { "type": "command", "command": "/old/kvar hook claude pre-tool" }
                    ]
                }]
            }
        })
        .to_string(),
    )?;
    #[cfg(unix)]
    std::os::unix::fs::symlink(&dotfiles, proj.join(".claude/settings.json"))?;
    #[cfg(not(unix))]
    fs::copy(&dotfiles, proj.join(".claude/settings.json"))?;

    fs::write(
        proj.join("opencode.json"),
        "// user comment\n{\n  /* block comment */\n  \"mcp\": {\n    \"servers\": {\n      \"other\": { \"type\": \"local\", \"command\": [\"x\"], },\n    },\n  },\n}\n",
    )?;
    fs::write(
        proj.join(".codex/config.toml"),
        "model = \"gpt-5\"\n\n[mcp_servers.kvar]\ncommand = \"/custom/kvar\"\nargs = [\"mcp\"]\n",
    )?;

    let spaced_bin = "/tmp/my kvar dir/kvar";
    let reports = connect_harnesses(
        &Harness::all(),
        InstallScope::Project,
        Some(&proj),
        spaced_bin,
        ConnectOptions::default(),
    )?;
    assert!(reports.iter().all(|r| r.error.is_none()));

    #[cfg(unix)]
    assert!(
        proj.join(".claude/settings.json")
            .symlink_metadata()?
            .file_type()
            .is_symlink()
    );

    let claude_after: Value =
        serde_json::from_str(&fs::read_to_string(proj.join(".claude/settings.json"))?)?;
    let pre_str = claude_after["hooks"]["PreToolUse"].to_string();
    assert!(pre_str.contains("/usr/local/bin/my-linter"));
    assert!(pre_str.contains("NotebookEdit|Bash"));
    assert!(pre_str.contains("'/tmp/my kvar dir/kvar' hook claude pre-tool"));

    let oc_cfg: Value = serde_json::from_str(&fs::read_to_string(proj.join("opencode.json"))?)?;
    assert!(oc_cfg["mcp"]["servers"].get("other").is_some());
    assert_eq!(oc_cfg["mcp"]["servers"]["kvar"]["type"], "local");

    let codex_toml = fs::read_to_string(proj.join(".codex/config.toml"))?;
    assert_eq!(codex_toml.matches("[mcp_servers.kvar]").count(), 1);

    let diag = diagnose_harnesses(InstallScope::Project, Some(&proj))?;
    assert!(diag.iter().all(|d| d.hooks_installed && d.mcp_installed));

    fs::write(
        proj.join(".opencode/plugins/kvar/user-extra.txt"),
        "keep me",
    )?;
    let disc = disconnect_harnesses(
        &Harness::all(),
        InstallScope::Project,
        Some(&proj),
        ConnectOptions::default(),
    )?;
    assert!(disc.iter().all(|r| r.error.is_none()));
    assert!(proj.join(".opencode/plugins/kvar/user-extra.txt").is_file());
    assert!(!proj.join(".opencode/plugins/kvar/index.ts").exists());

    let claude_disc: Value =
        serde_json::from_str(&fs::read_to_string(proj.join(".claude/settings.json"))?)?;
    let disc_str = claude_disc["hooks"]["PreToolUse"].to_string();
    assert!(disc_str.contains("/usr/local/bin/my-linter"));
    assert!(!disc_str.contains("kvar"));

    fs::write(
        proj.join(".codex/config.toml"),
        "model = \"gpt-5\"\n# BEGIN kvar\n[mcp_servers.kvar]\nimportant = true\n",
    )?;
    let broken = disconnect_harnesses(
        &[Harness::Codex],
        InstallScope::Project,
        Some(&proj),
        ConnectOptions {
            hooks: false,
            mcp: true,
            dry_run: false,
            explicit_targets: true,
        },
    )?;
    assert!(broken[0].error.is_some());
    assert!(fs::read_to_string(proj.join(".codex/config.toml"))?.contains("important = true"));
    Ok(())
}

#[test]
fn four_harnesses_hooks_notebook_edit_and_unknown_event_exits_zero()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let store = TopicStore::open(&tmp.path().join("kvar.db"))?;
    let repo = tmp.path().join("repo");
    make_git_repo(&repo, "feat/nb")?;
    fs::write(repo.join("analysis.ipynb"), "{}\n")?;
    let cwd = repo.to_string_lossy().into_owned();

    let _ = handle_hook_event(
        &store,
        Harness::Claude,
        HookEvent::PostTool,
        &json!({
            "session_id": "c1",
            "cwd": cwd,
            "tool_name": "NotebookEdit",
            "tool_input": { "notebook_path": repo.join("analysis.ipynb") }
        })
        .to_string(),
    )?;

    let pre = handle_hook_event(
        &store,
        Harness::Agy,
        HookEvent::PreTool,
        &json!({
            "conversationId": "a1",
            "workspacePaths": [cwd],
            "toolCall": {
                "name": "write_to_file",
                "args": { "TargetFile": repo.join("analysis.ipynb") }
            }
        })
        .to_string(),
    )?
    .ok_or("expected agy pre-tool deny")?;
    assert!(pre.contains("deny"));
    assert!(pre.contains("analysis.ipynb"));

    let kvar_bin = PathBuf::from(env!("CARGO_BIN_EXE_kvar"));
    let out = Command::new(&kvar_bin)
        .args([
            "--state",
            &tmp.path().join("state").to_string_lossy(),
            "hook",
            "claude",
            "unknown-future-event",
        ])
        .output()?;
    assert!(
        out.status.success(),
        "unknown hook event must exit 0 to fail open, got {:?}",
        out.status
    );
    Ok(())
}

#[test]
fn multi_process_concurrent_init_and_writes_stay_consistent()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let db_path = tmp.path().join("concurrent.db");
    let mut handles = Vec::new();
    for worker in 0..6 {
        let p = db_path.clone();
        handles.push(thread::spawn(move || -> Result<(), String> {
            let store = TopicStore::open(&p).map_err(|e| e.to_string())?;
            for i in 0..5 {
                store
                    .publish_turn(&PublishTurnRequest {
                        topic: "race-999999",
                        session_id: &format!("claude:w{worker}"),
                        harness: "claude",
                        cwd: "/",
                        kind: "turn",
                        summary: &format!("worker {worker} msg {i}"),
                        prompt: "",
                        body: "",
                        files: &[],
                        explicit: true,
                        event_id: "",
                    })
                    .map_err(|e| e.to_string())?;
            }
            Ok(())
        }));
    }
    for h in handles {
        h.join().map_err(|_| "thread panicked")??;
    }
    let store = TopicStore::open(&db_path)?;
    let entries = store.read_since("race-999999", 0, 50)?;
    assert_eq!(entries.len(), 30);
    Ok(())
}

fn run_hook_binary(
    state_dir: &Path,
    harness: &str,
    event: &str,
    payload: &Value,
) -> Result<Output, Box<dyn std::error::Error>> {
    let mut child = Command::new(env!("CARGO_BIN_EXE_kvar"))
        .arg("--state")
        .arg(state_dir)
        .args(["hook", harness, event])
        .env_remove("KVAR_TOPICS")
        .env_remove("KVAR_STATE")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    child
        .stdin
        .take()
        .ok_or("missing hook stdin")?
        .write_all(payload.to_string().as_bytes())?;
    Ok(child.wait_with_output()?)
}

fn assert_silent(out: &Output, context: &str) {
    assert!(out.status.success(), "{context}: exit {:?}", out.status);
    assert!(
        out.stdout.is_empty(),
        "{context}: unexpected stdout {}",
        String::from_utf8_lossy(&out.stdout)
    );
    assert!(
        out.stderr.is_empty(),
        "{context}: unexpected stderr {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

fn commit_payload(session: &str, cwd: &str) -> Value {
    json!({
        "session_id": session,
        "cwd": cwd,
        "hook_event_name": "PreToolUse",
        "tool_name": "Bash",
        "tool_input": { "command": "git add -A && git commit -m 'test: cover refund rounding'" }
    })
}

struct PausedSessionB {
    _tmp: TempDir,
    state_dir: PathBuf,
    repo: PathBuf,
    cwd: String,
    topic: String,
}

fn pause_session_b_after_editing_refunds_test() -> Result<PausedSessionB, Box<dyn std::error::Error>>
{
    let tmp = TempDir::new()?;
    let state_dir = tmp.path().join("state");
    let repo = tmp.path().join("billing");
    make_git_repo(&repo, "feat/refunds")?;
    fs::write(repo.join("refunds.test.ts"), "test('refund', () => {});\n")?;
    fs::write(repo.join("README.md"), "# billing\n")?;
    let cwd = repo.to_string_lossy().into_owned();
    let topic = infer_auto_topic(&repo).ok_or("expected repo topic")?;

    TopicStore::open(&state_dir.join("kvar.db"))?.upsert_state(&UpsertStateRequest {
        topic: &topic,
        slot: "decision:rounding",
        value: "Round prorated refunds up to integer cents.",
        status: "active",
        author_session: "claude:session-a",
        harness: "claude",
        cwd: &cwd,
        authority: StateAuthority::Agent,
        reason: None,
    })?;

    let briefing = run_hook_binary(
        &state_dir,
        "claude",
        "user-prompt",
        &json!({ "session_id": "session-b", "cwd": cwd, "prompt": "Add refund tests" }),
    )?;
    assert!(String::from_utf8_lossy(&briefing.stdout).contains("decision:rounding"));

    let edit = run_hook_binary(
        &state_dir,
        "claude",
        "post-tool",
        &json!({
            "session_id": "session-b",
            "cwd": cwd,
            "tool_name": "Edit",
            "tool_input": { "file_path": repo.join("refunds.test.ts") }
        }),
    )?;
    assert_silent(&edit, "session B post-tool edit");

    Ok(PausedSessionB {
        _tmp: tmp,
        state_dir,
        repo,
        cwd,
        topic,
    })
}

#[test]
fn pre_commit_guard_warns_once_naming_decision_changed_while_session_was_paused()
-> Result<(), Box<dyn std::error::Error>> {
    let b = pause_session_b_after_editing_refunds_test()?;

    TopicStore::open(&b.state_dir.join("kvar.db"))?.upsert_state(&UpsertStateRequest {
        topic: &b.topic,
        slot: "decision:rounding",
        value: "Use banker rounding on FX refunds.",
        status: "active",
        author_session: "claude:session-a",
        harness: "claude",
        cwd: &b.cwd,
        authority: StateAuthority::Agent,
        reason: Some("Matches Stripe settlement totals."),
    })?;

    let unrelated_bash = run_hook_binary(
        &b.state_dir,
        "claude",
        "pre-tool",
        &json!({
            "session_id": "session-b",
            "cwd": b.cwd,
            "tool_name": "Bash",
            "tool_input": { "command": "git status && git log --grep commit" }
        }),
    )?;
    assert_silent(&unrelated_bash, "non-commit Bash command");

    let first = run_hook_binary(
        &b.state_dir,
        "claude",
        "pre-tool",
        &commit_payload("session-b", &b.cwd),
    )?;
    assert!(first.status.success());
    assert_eq!(String::from_utf8_lossy(&first.stderr), "");
    let response: Value = serde_json::from_slice(&first.stdout)?;
    let hook_output = &response["hookSpecificOutput"];
    assert_eq!(hook_output["hookEventName"], "PreToolUse");
    assert_eq!(hook_output["permissionDecision"], "deny");
    let warning = hook_output["permissionDecisionReason"]
        .as_str()
        .ok_or("expected warning text")?;
    assert!(warning.contains("PRE-COMMIT GUARD"), "{warning}");
    assert!(warning.contains("INVALIDATED"), "{warning}");
    assert!(warning.contains("decision:rounding NOW"), "{warning}");
    assert!(
        warning.contains("Use banker rounding on FX refunds."),
        "{warning}"
    );
    assert!(
        warning.contains("WAS (#1): Round prorated refunds up to integer cents."),
        "{warning}"
    );
    assert!(
        warning.contains("REASON: Matches Stripe settlement totals."),
        "{warning}"
    );

    let retry = run_hook_binary(
        &b.state_dir,
        "claude",
        "pre-tool",
        &commit_payload("session-b", &b.cwd),
    )?;
    assert_silent(&retry, "second commit attempt after delivered warning");
    Ok(())
}

#[test]
fn pre_commit_guard_is_silent_when_sibling_only_edited_unrelated_readme()
-> Result<(), Box<dyn std::error::Error>> {
    let b = pause_session_b_after_editing_refunds_test()?;

    let sibling_edit = run_hook_binary(
        &b.state_dir,
        "claude",
        "post-tool",
        &json!({
            "session_id": "session-a",
            "cwd": b.cwd,
            "tool_name": "Edit",
            "tool_input": { "file_path": b.repo.join("README.md") }
        }),
    )?;
    assert_silent(&sibling_edit, "session A post-tool edit");
    let sibling_stop = run_hook_binary(
        &b.state_dir,
        "claude",
        "stop",
        &json!({
            "session_id": "session-a",
            "cwd": b.cwd,
            "prompt": "Document the refund flow",
            "last_assistant_message": "Updated README.md with the refund flow overview.",
            "files": [{ "path": "README.md", "op": "edit" }]
        }),
    )?;
    assert_silent(&sibling_stop, "session A stop");

    let commit = run_hook_binary(
        &b.state_dir,
        "claude",
        "pre-tool",
        &commit_payload("session-b", &b.cwd),
    )?;
    assert_silent(&commit, "commit after unrelated sibling README edit");
    Ok(())
}

#[test]
fn pre_commit_guard_flags_staged_and_own_files_overlapping_sibling_edits_once()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let state_dir = tmp.path().join("state");
    let repo = tmp.path().join("billing");
    fs::create_dir_all(&repo)?;
    let init = Command::new("git")
        .arg("-C")
        .arg(&repo)
        .args(["init", "-q"])
        .output()?;
    assert!(init.status.success(), "git init failed");
    fs::write(repo.join("proration.ts"), "export const a = 1;\n")?;
    fs::write(repo.join("credits.ts"), "export const b = 1;\n")?;
    fs::write(repo.join("README.md"), "# billing\n")?;
    let cwd = repo.to_string_lossy().into_owned();

    for (session, file) in [
        ("session-b", "credits.ts"),
        ("session-a", "credits.ts"),
        ("session-a", "proration.ts"),
        ("session-a", "README.md"),
    ] {
        let edit = run_hook_binary(
            &state_dir,
            "claude",
            "post-tool",
            &json!({
                "session_id": session,
                "cwd": cwd,
                "tool_name": "Write",
                "tool_input": { "file_path": repo.join(file) }
            }),
        )?;
        assert_silent(&edit, "post-tool edit");
    }

    let add = Command::new("git")
        .arg("-C")
        .arg(&repo)
        .args(["add", "proration.ts"])
        .output()?;
    assert!(add.status.success(), "git add failed");

    let first = run_hook_binary(
        &state_dir,
        "claude",
        "pre-tool",
        &json!({
            "session_id": "session-b",
            "cwd": cwd,
            "tool_name": "Bash",
            "tool_input": { "command": "git commit -m 'feat: proration'" }
        }),
    )?;
    assert!(first.status.success());
    let warning = String::from_utf8_lossy(&first.stdout).into_owned();
    assert!(warning.contains("PRE-COMMIT GUARD"), "{warning}");
    assert!(warning.contains("CONFLICT"), "{warning}");
    assert!(warning.contains("- proration.ts: edited by claude:sessio"));
    assert!(warning.contains("- credits.ts: edited by claude:sessio"));
    assert!(warning.contains("before committing"), "{warning}");
    assert!(!warning.contains("README.md"), "{warning}");

    let retry = run_hook_binary(
        &state_dir,
        "claude",
        "pre-tool",
        &json!({
            "session_id": "session-b",
            "cwd": cwd,
            "tool_name": "Bash",
            "tool_input": { "command": "git commit -m 'feat: proration'" }
        }),
    )?;
    assert_silent(&retry, "second commit attempt after conflict warning");
    Ok(())
}

#[test]
fn pre_commit_guard_fails_open_on_broken_store_and_malformed_payload()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let state_dir = tmp.path().join("state");
    let repo = tmp.path().join("billing");
    make_git_repo(&repo, "main")?;
    let cwd = repo.to_string_lossy().into_owned();
    fs::create_dir_all(&state_dir)?;
    fs::write(state_dir.join("kvar.db"), "this is not a sqlite database")?;

    let claude = run_hook_binary(
        &state_dir,
        "claude",
        "pre-tool",
        &commit_payload("session-b", &cwd),
    )?;
    assert!(claude.status.success());
    assert_eq!(String::from_utf8_lossy(&claude.stdout), "");

    let agy = run_hook_binary(
        &state_dir,
        "agy",
        "pre-tool",
        &json!({
            "conversationId": "a1",
            "workspacePaths": [cwd],
            "toolCall": { "name": "run_command", "args": { "CommandLine": "git commit -m wip" } }
        }),
    )?;
    assert!(agy.status.success());
    let agy_response: Value = serde_json::from_slice(&agy.stdout)?;
    assert_eq!(agy_response["decision"], "allow");

    let malformed = run_hook_binary(
        &state_dir,
        "claude",
        "pre-tool",
        &json!({ "session_id": "session-b", "cwd": cwd, "tool_name": "Bash", "tool_input": "git commit" }),
    )?;
    assert_silent(&malformed, "malformed tool_input");
    Ok(())
}
