use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::thread;

use kvar::hooks::{
    ConnectOptions, Harness, HookEvent, InstallScope, connect_harnesses, diagnose_harnesses,
    disconnect_harnesses, handle_hook_event,
};
use kvar::topics::{
    FileTouch, PublishTurnRequest, StateAuthority, SubscriptionMode, SubscriptionView, TopicError,
    TopicStore, TopicSubscription, UpsertStateRequest, infer_auto_topic,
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
    assert!(wt2_topic.starts_with(&format!("{work_topic}/wt-wt2-")));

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
        view: SubscriptionView::All,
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

fn mcp_context_set(
    state_dir: &Path,
    repo: &Path,
    session: &str,
    value: &str,
    reason: Option<&str>,
) -> Result<Value, Box<dyn std::error::Error>> {
    let mut arguments = json!({ "slot": "decision:rounding", "value": value });
    if let Some(reason) = reason {
        arguments["reason"] = json!(reason);
    }
    mcp_call(state_dir, repo, session, "context_set", &arguments)
}

fn mcp_call(
    state_dir: &Path,
    repo: &Path,
    session: &str,
    tool: &str,
    arguments: &Value,
) -> Result<Value, Box<dyn std::error::Error>> {
    let mut child = Command::new(env!("CARGO_BIN_EXE_kvar"))
        .arg("--state")
        .arg(state_dir)
        .arg("mcp")
        .current_dir(repo)
        .env("KVAR_SESSION_ID", session)
        .env_remove("KVAR_TOPICS")
        .env_remove("KVAR_STATE")
        .env_remove("KVAR_READ_ONLY")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    let mut stdin = child.stdin.take().ok_or("missing mcp stdin")?;
    let stdout = child.stdout.take().ok_or("missing mcp stdout")?;
    for message in [
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": { "name": "kvar-e2e", "version": "0" }
            }
        }),
        json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }),
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": tool, "arguments": arguments }
        }),
    ] {
        writeln!(stdin, "{message}")?;
    }
    stdin.flush()?;
    let mut result = None;
    for line in BufReader::new(stdout).lines() {
        let reply: Value = serde_json::from_str(&line?)?;
        if reply["id"] == 2 {
            result = Some(reply["result"].clone());
            break;
        }
    }
    drop(stdin);
    let _ = child.wait()?;
    let result = result.ok_or("mcp server closed before answering")?;
    assert_ne!(result["isError"], true, "{tool} failed: {result}");
    Ok(result)
}

fn session_a_post_tool_payload(harness: Harness, cwd: &str, mcp_result: &Value) -> Option<Value> {
    match harness {
        Harness::Claude => Some(json!({
            "session_id": "session-a",
            "cwd": cwd,
            "hook_event_name": "PostToolUse",
            "tool_name": "mcp__kvar__context_set",
            "tool_input": { "slot": "decision:rounding" },
            "tool_response": mcp_result["content"]
        })),
        Harness::Codex => Some(json!({
            "session_id": "session-a",
            "turn_id": "turn-a",
            "cwd": cwd,
            "hook_event_name": "PostToolUse",
            "model": "gpt-5",
            "tool_name": "mcp__kvar__context_set",
            "tool_use_id": "call_a",
            "tool_input": { "slot": "decision:rounding" },
            "tool_response": mcp_result
        })),
        Harness::Agy => Some(json!({
            "conversationId": "session-a",
            "workspacePaths": [cwd],
            "cwd": cwd,
            "hookEventName": "PostToolUse",
            "stepIdx": 4,
            "toolCall": {
                "id": "toolu_a",
                "name": "call_mcp_tool",
                "args": { "ServerName": "kvar", "ToolName": "context_set" }
            }
        })),
        Harness::Opencode => None,
    }
}

fn session_a_sets_rounding_decision(
    harness: Harness,
    state_dir: &Path,
    repo: &Path,
    value: &str,
    reason: Option<&str>,
) -> Result<(), Box<dyn std::error::Error>> {
    let result = mcp_context_set(state_dir, repo, "session-a", value, reason)?;
    let cwd = repo.to_string_lossy();
    if let Some(payload) = session_a_post_tool_payload(harness, &cwd, &result) {
        let out = run_hook_binary(state_dir, harness.as_str(), "post-tool", &payload)?;
        assert!(out.status.success(), "session A post-tool must exit 0");
    }
    Ok(())
}

fn session_b_prompt_payload(harness: Harness, cwd: &str) -> Value {
    match harness {
        Harness::Claude => json!({
            "session_id": "session-b",
            "cwd": cwd,
            "hook_event_name": "UserPromptSubmit",
            "prompt": "Add refund tests"
        }),
        Harness::Codex => json!({
            "session_id": "session-b",
            "turn_id": "turn-1",
            "transcript_path": null,
            "cwd": cwd,
            "hook_event_name": "UserPromptSubmit",
            "model": "gpt-5",
            "prompt": "Add refund tests"
        }),
        Harness::Agy => json!({
            "conversationId": "session-b",
            "workspacePaths": [cwd],
            "cwd": cwd,
            "hookEventName": "PreInvocation",
            "modelName": "auto",
            "invocationNum": 0,
            "lastUserInput": "Add refund tests"
        }),
        Harness::Opencode => json!({
            "session_id": "session-b",
            "cwd": cwd,
            "prompt": "Add refund tests"
        }),
    }
}

fn session_b_edit_payload(harness: Harness, cwd: &str, file: &Path) -> Value {
    match harness {
        Harness::Claude => json!({
            "session_id": "session-b",
            "cwd": cwd,
            "hook_event_name": "PostToolUse",
            "tool_name": "Edit",
            "tool_input": { "file_path": file }
        }),
        Harness::Codex => json!({
            "session_id": "session-b",
            "turn_id": "turn-1",
            "cwd": cwd,
            "hook_event_name": "PostToolUse",
            "model": "gpt-5",
            "tool_name": "apply_patch",
            "tool_use_id": "call_1",
            "tool_input": {
                "command": "*** Begin Patch\n*** Update File: refunds.test.ts\n@@\n-test('refund', () => {});\n+test('refund rounds', () => {});\n*** End Patch"
            },
            "tool_response": "Success. Updated the following files:\nM refunds.test.ts"
        }),
        Harness::Agy => json!({
            "conversationId": "session-b",
            "workspacePaths": [cwd],
            "cwd": cwd,
            "hookEventName": "PostToolUse",
            "stepIdx": 7,
            "toolCall": {
                "id": "toolu_02",
                "name": "replace_file_content",
                "args": { "TargetFile": file }
            }
        }),
        Harness::Opencode => json!({
            "session_id": "session-b",
            "cwd": cwd,
            "tool": "edit",
            "args": { "path": file, "oldString": "refund", "newString": "refund rounds" }
        }),
    }
}

fn session_b_shell_payload(harness: Harness, cwd: &str, command: &str) -> Value {
    match harness {
        Harness::Claude => json!({
            "session_id": "session-b",
            "cwd": cwd,
            "hook_event_name": "PreToolUse",
            "tool_name": "Bash",
            "tool_input": { "command": command }
        }),
        Harness::Codex => json!({
            "session_id": "session-b",
            "turn_id": "turn-2",
            "transcript_path": null,
            "cwd": cwd,
            "hook_event_name": "PreToolUse",
            "model": "gpt-5",
            "permission_mode": "default",
            "tool_name": "Bash",
            "tool_use_id": "call_2",
            "tool_input": { "command": command }
        }),
        Harness::Agy => json!({
            "conversationId": "session-b",
            "workspacePaths": [cwd],
            "cwd": cwd,
            "hookEventName": "PreToolUse",
            "modelName": "auto",
            "stepIdx": 19,
            "toolCall": {
                "id": "toolu_03",
                "name": "run_command",
                "args": { "CommandLine": command }
            }
        }),
        Harness::Opencode => json!({
            "session_id": "session-b",
            "cwd": cwd,
            "tool": "shell",
            "args": { "command": command }
        }),
    }
}

fn assert_pre_tool_allows(harness: Harness, out: &Output, context: &str) {
    match harness {
        Harness::Claude | Harness::Codex => assert_silent(out, context),
        Harness::Agy | Harness::Opencode => {
            assert!(out.status.success(), "{context}: exit {:?}", out.status);
            assert!(out.stderr.is_empty(), "{context}: unexpected stderr");
            let expected = if harness == Harness::Agy {
                json!({ "decision": "allow" })
            } else {
                json!({})
            };
            let actual: Value = serde_json::from_slice(&out.stdout).unwrap_or(Value::Null);
            assert_eq!(actual, expected, "{context}");
        }
    }
}

fn pre_tool_block_reason(
    harness: Harness,
    out: &Output,
) -> Result<String, Box<dyn std::error::Error>> {
    assert!(out.status.success());
    assert_eq!(String::from_utf8_lossy(&out.stderr), "");
    let response: Value = serde_json::from_slice(&out.stdout)?;
    let reason = match harness {
        Harness::Claude | Harness::Codex => {
            let hook_output = &response["hookSpecificOutput"];
            assert_eq!(hook_output["hookEventName"], "PreToolUse");
            assert_eq!(hook_output["permissionDecision"], "deny");
            &hook_output["permissionDecisionReason"]
        }
        Harness::Agy => {
            assert_eq!(response["decision"], "deny");
            &response["reason"]
        }
        Harness::Opencode => {
            assert_eq!(response["block"], true);
            &response["reason"]
        }
    };
    Ok(reason.as_str().ok_or("expected warning text")?.to_string())
}

fn assert_commit_guard_warns_after_sibling_mcp_decision_change(
    harness: Harness,
) -> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let state_dir = tmp.path().join("state");
    let repo = tmp.path().join("billing");
    make_git_repo(&repo, "feat/refunds")?;
    fs::write(repo.join("refunds.test.ts"), "test('refund', () => {});\n")?;
    let cwd = repo.to_string_lossy().into_owned();
    let name = harness.as_str();

    session_a_sets_rounding_decision(
        harness,
        &state_dir,
        &repo,
        "Round prorated refunds up to integer cents.",
        None,
    )?;

    let briefing = run_hook_binary(
        &state_dir,
        name,
        "user-prompt",
        &session_b_prompt_payload(harness, &cwd),
    )?;
    assert!(
        String::from_utf8_lossy(&briefing.stdout).contains("decision:rounding"),
        "{name} session B briefing must carry the original decision"
    );
    let edit = run_hook_binary(
        &state_dir,
        name,
        "post-tool",
        &session_b_edit_payload(harness, &cwd, &repo.join("refunds.test.ts")),
    )?;
    assert!(edit.status.success());

    session_a_sets_rounding_decision(
        harness,
        &state_dir,
        &repo,
        "Use banker rounding on FX refunds.",
        Some("Matches Stripe settlement totals."),
    )?;

    let unrelated = run_hook_binary(
        &state_dir,
        name,
        "pre-tool",
        &session_b_shell_payload(harness, &cwd, "git status && git log --grep commit"),
    )?;
    assert_pre_tool_allows(harness, &unrelated, "non-commit shell command");

    let commit = session_b_shell_payload(
        harness,
        &cwd,
        "git add -A && git commit -m 'test: cover refund rounding'",
    );
    let first = run_hook_binary(&state_dir, name, "pre-tool", &commit)?;
    let warning = pre_tool_block_reason(harness, &first)?;
    assert!(warning.contains("PRE-COMMIT GUARD"), "{warning}");
    assert!(warning.contains("INVALIDATED"), "{warning}");
    assert!(warning.contains("decision:rounding NOW"), "{warning}");
    assert!(
        warning.contains("Use banker rounding on FX refunds."),
        "{warning}"
    );
    assert!(
        warning.contains("Round prorated refunds up to integer cents."),
        "{warning}"
    );
    assert!(
        warning.contains("REASON: Matches Stripe settlement totals."),
        "{warning}"
    );

    let retry = run_hook_binary(&state_dir, name, "pre-tool", &commit)?;
    assert_pre_tool_allows(
        harness,
        &retry,
        "second commit attempt after delivered warning",
    );
    Ok(())
}

#[test]
fn claude_commit_guard_warns_after_sibling_changes_decision_through_mcp()
-> Result<(), Box<dyn std::error::Error>> {
    assert_commit_guard_warns_after_sibling_mcp_decision_change(Harness::Claude)
}

#[test]
fn codex_commit_guard_warns_after_sibling_changes_decision_through_mcp()
-> Result<(), Box<dyn std::error::Error>> {
    assert_commit_guard_warns_after_sibling_mcp_decision_change(Harness::Codex)
}

#[test]
fn agy_commit_guard_warns_after_sibling_changes_decision_through_mcp()
-> Result<(), Box<dyn std::error::Error>> {
    assert_commit_guard_warns_after_sibling_mcp_decision_change(Harness::Agy)
}

#[test]
fn opencode_commit_guard_warns_after_sibling_changes_decision_through_mcp()
-> Result<(), Box<dyn std::error::Error>> {
    assert_commit_guard_warns_after_sibling_mcp_decision_change(Harness::Opencode)
}

fn pre_tool_matcher_tools(config: &Value) -> Vec<String> {
    config
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|group| group["matcher"].as_str())
        .flat_map(|matcher| matcher.split('|'))
        .map(ToString::to_string)
        .collect()
}

#[test]
fn installed_pre_tool_hooks_cover_each_harness_shell_tool() -> Result<(), Box<dyn std::error::Error>>
{
    let tmp = TempDir::new()?;
    let proj = tmp.path().join("proj");
    fs::create_dir_all(&proj)?;
    let reports = connect_harnesses(
        &Harness::all(),
        InstallScope::Project,
        Some(&proj),
        "/usr/local/bin/kvar",
        ConnectOptions::default(),
    )?;
    assert!(reports.iter().all(|r| r.error.is_none()));

    let read_json = |rel: &str| -> Result<Value, Box<dyn std::error::Error>> {
        Ok(serde_json::from_str(&fs::read_to_string(proj.join(rel))?)?)
    };

    let claude = read_json(".claude/settings.json")?;
    let claude_tools = pre_tool_matcher_tools(&claude["hooks"]["PreToolUse"]);
    assert!(claude_tools.iter().any(|t| t == "Bash"), "{claude_tools:?}");

    let codex = read_json(".codex/hooks.json")?;
    let codex_tools = pre_tool_matcher_tools(&codex["hooks"]["PreToolUse"]);
    assert!(codex_tools.iter().any(|t| t == "Bash"), "{codex_tools:?}");
    assert!(
        codex_tools.iter().any(|t| t == "apply_patch"),
        "{codex_tools:?}"
    );

    let agy = read_json(".agents/hooks.json")?;
    let agy_tools = pre_tool_matcher_tools(&agy["kvar"]["PreToolUse"]);
    assert!(
        agy_tools.iter().any(|t| t == "run_command"),
        "{agy_tools:?}"
    );

    let plugin = fs::read_to_string(proj.join(".opencode/plugins/kvar/index.ts"))?;
    assert!(plugin.contains(r#"ctx.tool.hook("execute.before""#));
    assert!(plugin.contains(r#"ctx.tool.hook("execute.after""#));
    assert!(plugin.contains(r#"["shell", "bash"].includes(toolName)"#));
    assert!(plugin.contains("event.input"));
    assert!(plugin.contains("throw new Error("));
    assert!(!plugin.contains("event.args"));
    Ok(())
}

fn set_agent_rule(
    store: &TopicStore,
    topic: &str,
    slot: &str,
    value: &str,
    session: &str,
) -> Result<(), TopicError> {
    store.upsert_state(&UpsertStateRequest {
        topic,
        slot,
        value,
        status: "active",
        author_session: session,
        harness: "claude",
        cwd: "/",
        authority: StateAuthority::Agent,
        reason: None,
    })?;
    Ok(())
}

/// Session `claude:reader` is briefed, siblings write 16 long rules, then `updater` rewrites the first one.
fn assert_all_rules_arrive_when_first_is_rewritten_by(
    updater: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let store = TopicStore::open(&tmp.path().join("kvar.db"))?;
    let topic = "rules-333333";
    let subs = [TopicSubscription {
        topic: topic.into(),
        mode: SubscriptionMode::ReadWrite,
        view: SubscriptionView::All,
    }];
    set_agent_rule(&store, topic, "rule:seed", "Seed rule.", "claude:writer")?;
    store
        .poll_for_prompt(&subs, "claude:reader", "claude", "/tmp", "start")?
        .ok_or("expected bootstrap")?;

    let filler = "y".repeat(200);
    for idx in 1..=16 {
        let value = format!("RULE_MARKER_{idx} {filler}");
        set_agent_rule(
            &store,
            topic,
            &format!("rule:r{idx}"),
            &value,
            "claude:writer",
        )?;
    }
    set_agent_rule(&store, topic, "rule:r1", "RULE_REWRITTEN now.", updater)?;

    let mut delivered = String::new();
    let mut drained = false;
    for _ in 0..30 {
        let Some(delta) =
            store.poll_for_prompt(&subs, "claude:reader", "claude", "/tmp", "continue")?
        else {
            drained = true;
            break;
        };
        delivered.push_str(&delta);
    }
    assert!(drained, "deltas must drain after {updater} rewrites a rule");
    assert!(delivered.contains("RULE_REWRITTEN"));
    for idx in 2..=16 {
        assert!(
            delivered.contains(&format!("RULE_MARKER_{idx} ")),
            "rule {idx} never arrived after {updater} rewrote rule 1"
        );
    }
    Ok(())
}

#[test]
fn delta_delivers_every_rule_when_a_sibling_rewrites_an_earlier_one()
-> Result<(), Box<dyn std::error::Error>> {
    assert_all_rules_arrive_when_first_is_rewritten_by("claude:writer")
}

#[test]
fn delta_delivers_every_rule_when_the_reader_rewrites_an_earlier_one()
-> Result<(), Box<dyn std::error::Error>> {
    assert_all_rules_arrive_when_first_is_rewritten_by("claude:reader")
}

fn run_kvar(
    state_dir: &Path,
    cwd: &Path,
    args: &[&str],
) -> Result<Output, Box<dyn std::error::Error>> {
    Ok(Command::new(env!("CARGO_BIN_EXE_kvar"))
        .arg("--state")
        .arg(state_dir)
        .args(args)
        .current_dir(cwd)
        .env("KVAR_NO_UPDATE_CHECK", "1")
        .env_remove("KVAR_TOPICS")
        .env_remove("KVAR_STATE")
        .output()?)
}

#[test]
fn default_writes_and_purge_skip_read_only_topics() -> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let state_dir = tmp.path().join("state");
    let repo = tmp.path().join("billing");
    make_git_repo(&repo, "main")?;
    let store = TopicStore::open(&state_dir.join("kvar.db"))?;
    set_agent_rule(
        &store,
        "core",
        "rule:auth",
        "Use OAuth2 PKCE.",
        "claude:core",
    )?;
    store.bind_directory(&repo, "core", SubscriptionMode::ReadOnly)?;

    let refused = run_kvar(&state_dir, &repo, &["purge"])?;
    assert!(
        !refused.status.success(),
        "purge must fail when only read-only topics are bound"
    );
    assert_eq!(store.read_since("core", 0, 10)?.len(), 1);

    store.bind_directory(&repo, "zeta", SubscriptionMode::ReadWrite)?;
    let set = run_kvar(&state_dir, &repo, &["set", "rule:local", "Keep it local."])?;
    assert!(
        set.status.success(),
        "default write must reach the writable topic: {}",
        String::from_utf8_lossy(&set.stderr)
    );
    mcp_context_set(&state_dir, &repo, "session-a", "Round up.", None)?;
    assert_eq!(store.read_since("zeta", 0, 10)?.len(), 2);

    let purged = run_kvar(&state_dir, &repo, &["purge"])?;
    assert!(purged.status.success());
    assert!(store.read_since("zeta", 0, 10)?.is_empty());
    assert_eq!(store.read_since("core", 0, 10)?.len(), 1);
    Ok(())
}

#[test]
fn replaying_a_human_value_does_not_take_over_a_pending_challenge()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let state_dir = tmp.path().join("state");
    let repo = tmp.path().join("billing");
    make_git_repo(&repo, "main")?;
    let cwd = repo.to_string_lossy().into_owned();
    let human = run_kvar(
        &state_dir,
        &repo,
        &["set", "decision:rounding", "Round up."],
    )?;
    assert!(human.status.success());
    run_hook_binary(
        &state_dir,
        "claude",
        "user-prompt",
        &session_b_prompt_payload(Harness::Claude, &cwd),
    )?;

    // OpenCode sends no post-tool event for context_set, so this challenge keeps its `mcp:` author.
    session_a_sets_rounding_decision(
        Harness::Opencode,
        &state_dir,
        &repo,
        "Round half to even.",
        Some("Less bias."),
    )?;

    let replay = mcp_context_set(&state_dir, &repo, "session-b", "Round up.", None)?;
    let mut payload = session_a_post_tool_payload(Harness::Claude, &cwd, &replay)
        .ok_or("expected a Claude post-tool payload")?;
    payload["session_id"] = json!("session-b");
    let stamped = run_hook_binary(&state_dir, "claude", "post-tool", &payload)?;
    assert!(stamped.status.success());

    let store = TopicStore::open(&state_dir.join("kvar.db"))?;
    let pending = store.list_pending_challenges(None)?;
    let challenge = pending.first().ok_or("expected a pending challenge")?;
    assert_eq!(challenge.challenge_author, "mcp:session-a");

    let prompt = run_hook_binary(
        &state_dir,
        "claude",
        "user-prompt",
        &session_b_prompt_payload(Harness::Claude, &cwd),
    )?;
    assert!(
        String::from_utf8_lossy(&prompt.stdout).contains("Round half to even."),
        "session B must still be told about session A's challenge"
    );
    Ok(())
}

fn git(dir: &Path, args: &[&str]) -> Result<(), Box<dyn std::error::Error>> {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
        .args(args)
        .output()?;
    if out.status.success() {
        Ok(())
    } else {
        Err(format!("git {args:?}: {}", String::from_utf8_lossy(&out.stderr)).into())
    }
}

/// A real repo `app` with linked worktrees: `app/.claude/worktrees/a` (nested) and `b` (beside it).
struct WorktreeRepo {
    _tmp: TempDir,
    state: PathBuf,
    main: PathBuf,
    a: PathBuf,
    b: PathBuf,
    store: TopicStore,
}

impl WorktreeRepo {
    fn new() -> Result<Self, Box<dyn std::error::Error>> {
        let tmp = TempDir::new()?;
        let root = fs::canonicalize(tmp.path())?;
        let main = root.join("app");
        let a = main.join(".claude/worktrees/a");
        let b = root.join("b");
        fs::create_dir_all(&main)?;
        git(&main, &["init", "-q", "-b", "main"])?;
        git(&main, &["commit", "-q", "--allow-empty", "-m", "init"])?;
        git(&main, &["worktree", "add", "-q", &a.to_string_lossy()])?;
        git(&main, &["worktree", "add", "-q", &b.to_string_lossy()])?;
        let state = root.join("state");
        let store = TopicStore::open(&state.join("kvar.db"))?;
        Ok(Self {
            _tmp: tmp,
            state,
            main,
            a,
            b,
            store,
        })
    }

    fn cli(&self, dir: &Path, args: &[&str]) -> Result<String, Box<dyn std::error::Error>> {
        let out = run_kvar(&self.state, dir, args)?;
        if out.status.success() {
            Ok(String::from_utf8(out.stdout)?)
        } else {
            Err(format!("kvar {args:?}: {}", String::from_utf8_lossy(&out.stderr)).into())
        }
    }

    fn agent_set(&self, dir: &Path, slot: &str, value: &str, session: &str) -> TestResult {
        let topic = self
            .store
            .resolve_write_topic(dir, None, Some(slot))?
            .ok_or("expected a write topic")?;
        set_agent_rule(&self.store, &topic, slot, value, session)?;
        Ok(())
    }

    fn prompt(&self, dir: &Path, session: &str) -> Result<String, Box<dyn std::error::Error>> {
        let subs = self.store.resolve_topics_for_cwd(dir)?;
        Ok(self
            .store
            .poll_for_prompt(&subs, session, "claude", &dir.to_string_lossy(), "go")?
            .unwrap_or_default())
    }

    fn commit_guard(
        &self,
        dir: &Path,
        session: &str,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let subs = self.store.resolve_topics_for_cwd(dir)?;
        Ok(self
            .store
            .check_pre_commit(&subs, session, "claude", &dir.to_string_lossy(), &[])?
            .unwrap_or_default())
    }
}

type TestResult = Result<(), Box<dyn std::error::Error>>;

#[test]
fn worktrees_keep_their_own_goals_and_share_rules() -> TestResult {
    let r = WorktreeRepo::new()?;
    r.cli(&r.main, &["set", "goal", "MAIN_GOAL"])?;
    r.cli(&r.a, &["set", "goal", "GOAL_A"])?;
    r.cli(&r.b, &["set", "goal", "GOAL_B"])?;
    r.cli(&r.a, &["set", "rule:money", "RULE_FROM_A"])?;
    for (dir, own) in [(&r.main, "MAIN_GOAL"), (&r.a, "GOAL_A"), (&r.b, "GOAL_B")] {
        let briefing = r.prompt(dir, &format!("claude:{own}"))?;
        let status = r.cli(dir, &["status"])?;
        let json = r.cli(dir, &["status", "--json"])?;
        for text in [&briefing, &status, &json] {
            assert!(text.contains("RULE_FROM_A"), "{text}");
            for goal in ["MAIN_GOAL", "GOAL_A", "GOAL_B"] {
                assert_eq!(text.contains(goal), goal == own, "{goal} in {text}");
            }
        }
    }
    Ok(())
}

#[test]
fn rule_changed_in_one_worktree_holds_back_commits_everywhere_else_once() -> TestResult {
    let r = WorktreeRepo::new()?;
    r.agent_set(&r.main, "rule:money", "Use cents.", "claude:w")?;
    r.prompt(&r.main, "claude:m")?;
    r.prompt(&r.b, "claude:b")?;
    r.agent_set(&r.a, "rule:money", "Use micro-cents.", "claude:w")?;
    r.agent_set(&r.a, "decision:x", "PRIVATE_TO_A", "claude:w")?;
    for (dir, session) in [(&r.main, "claude:m"), (&r.b, "claude:b")] {
        let first = r.commit_guard(dir, session)?;
        assert!(first.contains("Use micro-cents."), "{first}");
        assert!(!first.contains("PRIVATE_TO_A"), "{first}");
        assert_eq!(r.commit_guard(dir, session)?, "");
        assert!(r.prompt(dir, session)?.contains("Use micro-cents."));
        assert_eq!(r.prompt(dir, session)?, "");
    }
    Ok(())
}

#[test]
fn moving_between_main_and_worktree_loses_nothing_and_repeats_no_known_rule() -> TestResult {
    let r = WorktreeRepo::new()?;
    r.agent_set(&r.main, "rule:known", "KNOWN_RULE", "claude:w")?;
    assert!(r.prompt(&r.main, "claude:s")?.contains("KNOWN_RULE"));
    assert_eq!(r.commit_guard(&r.a, "claude:s")?, "");
    assert_eq!(r.prompt(&r.a, "claude:s")?, "");

    r.agent_set(&r.main, "decision:x", "MAIN_DECISION", "claude:w")?;
    r.agent_set(&r.main, "rule:new", "NEW_RULE", "claude:w")?;
    let in_worktree = r.prompt(&r.a, "claude:s")?;
    assert!(in_worktree.contains("NEW_RULE"));
    assert!(!in_worktree.contains("MAIN_DECISION"));
    assert!(r.prompt(&r.main, "claude:s")?.contains("MAIN_DECISION"));
    Ok(())
}

#[test]
fn rule_resolved_between_moves_is_reported_in_both_directions() -> TestResult {
    let r = WorktreeRepo::new()?;
    for (seen_in, moved_to, slot) in [(&r.a, &r.main, "rule:one"), (&r.main, &r.a, "rule:two")] {
        let session = format!("claude:{slot}");
        r.agent_set(&r.main, slot, "Temporary.", "claude:w")?;
        assert!(r.prompt(seen_in, &session)?.contains(slot));
        r.cli(
            &r.main,
            &["set", slot, "Temporary.", "--status", "resolved"],
        )?;
        let after = r.prompt(moved_to, &session)?;
        assert!(after.contains(&format!("{slot} [resolved]")), "{after}");
    }
    Ok(())
}

#[test]
fn worktree_topic_survives_a_move_and_starts_empty_after_recreation() -> TestResult {
    let r = WorktreeRepo::new()?;
    let topic = |dir: &Path| infer_auto_topic(dir).ok_or("expected a topic");
    let before = topic(&r.b)?;
    let moved = r.main.with_file_name("moved");
    git(
        &r.main,
        &[
            "worktree",
            "move",
            &r.b.to_string_lossy(),
            &moved.to_string_lossy(),
        ],
    )?;
    git(&moved, &["switch", "-q", "-c", "other"])?;
    git(&moved, &["commit", "-q", "--allow-empty", "-m", "x"])?;
    assert_eq!(topic(&moved)?, before);
    git(&r.main, &["worktree", "remove", &moved.to_string_lossy()])?;
    thread::sleep(std::time::Duration::from_millis(20));
    git(
        &r.main,
        &["worktree", "add", "-q", &r.b.to_string_lossy(), "b"],
    )?;
    assert_ne!(topic(&r.b)?, before);
    Ok(())
}

#[test]
fn worktrees_of_a_bound_main_checkout_stay_separate_and_share_its_rules() -> TestResult {
    let r = WorktreeRepo::new()?;
    r.cli(&r.main, &["bind", "core:ro", "team"])?;
    for dir in [&r.a, &r.b] {
        r.cli(dir, &["set", "goal", &format!("goal {}", dir.display())])?;
        let refused = run_kvar(&r.state, dir, &["set", "-t", "core", "rule:x", "no"])?;
        assert!(!refused.status.success(), "core must stay read-only");
        let own = infer_auto_topic(dir).ok_or("expected a topic")?;
        assert!(
            r.cli(dir, &["set", "-t", &own, "rule:money", "Use cents."])?
                .starts_with("Set team ")
        );
    }
    assert_ne!(infer_auto_topic(&r.a), infer_auto_topic(&r.b));
    for dir in [&r.a, &r.b] {
        let status = r.cli(dir, &["status"])?;
        assert!(status.contains(&format!("goal {}", dir.display())));
        assert_eq!(status.matches("GOAL").count(), 1, "{status}");
        assert!(status.contains("Use cents."));
    }
    Ok(())
}

#[test]
fn a_worktree_with_its_own_binding_keeps_the_repo_rules() -> TestResult {
    let r = WorktreeRepo::new()?;
    r.cli(&r.main, &["set", "rule:money", "Use cents."])?;
    for dir in [&r.a, &r.b] {
        r.cli(dir, &["bind", "feature"])?;
    }
    r.cli(&r.a, &["set", "decision:x", "SHARED_BY_FEATURE"])?;
    let b = r.prompt(&r.b, "claude:s")?;
    assert!(
        b.contains("SHARED_BY_FEATURE") && b.contains("Use cents."),
        "{b}"
    );
    assert!(!r.prompt(&r.main, "claude:s")?.contains("SHARED_BY_FEATURE"));
    Ok(())
}

#[test]
fn a_human_resolves_a_rule_challenge_from_any_worktree() -> TestResult {
    let r = WorktreeRepo::new()?;
    r.cli(&r.main, &["set", "rule:money", "Use cents."])?;
    r.agent_set(&r.a, "rule:money", "Use micro-cents.", "claude:w")?;
    assert!(r.cli(&r.b, &["status"])?.contains("PENDING CHALLENGES"));
    r.cli(&r.b, &["accept", "rule:money"])?;
    assert!(r.cli(&r.main, &["status"])?.contains("Use micro-cents."));
    r.agent_set(&r.a, "rule:money", "Use floats.", "claude:w")?;
    r.cli(&r.a, &["dismiss", "rule:money"])?;
    assert!(!r.cli(&r.main, &["status"])?.contains("Use floats."));
    Ok(())
}

#[test]
fn default_purge_never_leaves_its_checkout() -> TestResult {
    let r = WorktreeRepo::new()?;
    let set_all = || -> TestResult {
        r.cli(&r.main, &["set", "rule:money", "Use cents."])?;
        for dir in [&r.main, &r.a, &r.b] {
            r.cli(dir, &["set", "goal", "GOAL_TEXT"])?;
        }
        Ok(())
    };
    set_all()?;
    r.prompt(&r.a, "claude:s")?;
    r.cli(&r.a, &["purge"])?;
    let left = r.cli(&r.a, &["status"])?;
    assert!(left.contains("Use cents.") && !left.contains("GOAL_TEXT"));
    assert!(r.cli(&r.b, &["status"])?.contains("GOAL_TEXT"));

    r.cli(&r.b, &["bind", "core:ro"])?;
    assert!(!run_kvar(&r.state, &r.b, &["purge"])?.status.success());
    r.cli(&r.b, &["unbind"])?;

    r.cli(&r.main, &["purge"])?;
    assert!(r.store.list_topics(true)?.is_empty());
    set_all()?;
    assert!(
        r.prompt(&r.a, "claude:s")?.contains("Use cents."),
        "purge must reset cursors"
    );
    Ok(())
}

#[test]
fn bare_submodule_symlink_and_long_name_layouts_resolve() -> TestResult {
    let r = WorktreeRepo::new()?;
    let root = r.main.parent().ok_or("expected a parent")?.to_path_buf();
    let topic = |dir: &Path| infer_auto_topic(dir).ok_or("expected a topic");

    let bare = root.join("proj/.bare");
    fs::create_dir_all(root.join("proj"))?;
    git(
        &root,
        &[
            "clone",
            "-q",
            "--bare",
            &r.main.to_string_lossy(),
            &bare.to_string_lossy(),
        ],
    )?;
    let (x, y) = (root.join("proj/x"), root.join("proj/y"));
    git(
        &bare,
        &["worktree", "add", "-q", "-b", "x", &x.to_string_lossy()],
    )?;
    git(
        &bare,
        &["worktree", "add", "-q", "-b", "y", &y.to_string_lossy()],
    )?;
    r.cli(&x, &["set", "goal", "GOAL_X"])?;
    r.cli(&x, &["set", "rule:money", "BARE_RULE"])?;
    let status = r.cli(&y, &["status"])?;
    assert!(status.contains("BARE_RULE") && !status.contains("GOAL_X"));

    let main_url = r.main.to_string_lossy().into_owned();
    let host = root.join("host");
    fs::create_dir_all(&host)?;
    git(&host, &["init", "-q"])?;
    git(
        &host,
        &[
            "-c",
            "protocol.file.allow=always",
            "submodule",
            "add",
            "-q",
            &main_url,
            "sub",
        ],
    )?;
    assert!(!topic(&host.join("sub"))?.contains("/wt-"));

    #[cfg(unix)]
    {
        let link = root.join("link");
        std::os::unix::fs::symlink(&r.a, &link)?;
        assert_eq!(topic(&link)?, topic(&r.a)?);
    }

    let long_repo = root.join("r".repeat(80));
    let long_wt = root.join("w".repeat(80));
    git(
        &root,
        &["clone", "-q", &main_url, &long_repo.to_string_lossy()],
    )?;
    git(
        &long_repo,
        &["worktree", "add", "-q", &long_wt.to_string_lossy()],
    )?;
    assert!(topic(&long_wt)?.contains("/wt-www"));
    Ok(())
}

#[test]
fn claude_hook_sends_mcp_writes_to_the_worktree_the_session_moved_into() -> TestResult {
    let r = WorktreeRepo::new()?;
    let payload = |tool: &str, input: Value| {
        json!({
            "session_id": "s", "cwd": r.a, "hook_event_name": "PreToolUse",
            "tool_name": tool, "tool_input": input
        })
    };
    let call = payload(
        "mcp__kvar__context_set",
        json!({ "slot": "decision:rounding", "value": "DECIDED_IN_A" }),
    );
    let out = run_hook_binary(&r.state, "claude", "pre-tool", &call)?;
    let reply: Value = serde_json::from_slice(&out.stdout)?;
    let hook = &reply["hookSpecificOutput"];
    assert!(
        hook.get("permissionDecision").is_none(),
        "must not approve the call"
    );
    let input = &hook["updatedInput"];
    assert_eq!(input["slot"], "decision:rounding");
    assert_eq!(input["value"], "DECIDED_IN_A");

    // The MCP server runs in the main checkout, as when Claude started there.
    mcp_call(&r.state, &r.main, "session-a", "context_set", input)?;
    assert!(r.cli(&r.a, &["status"])?.contains("DECIDED_IN_A"));
    assert!(!r.cli(&r.main, &["status"])?.contains("DECIDED_IN_A"));
    r.cli(&r.main, &["set", "rule:money", "Use cents."])?;
    let sync = mcp_call(
        &r.state,
        &r.main,
        "session-a",
        "context_sync",
        &json!({ "cwd": r.a }),
    )?;
    let text = sync["content"][0]["text"].as_str().ok_or("expected text")?;
    assert!(
        text.contains("DECIDED_IN_A") && text.contains("Use cents."),
        "{text}"
    );

    for (tool, input) in [
        ("mcp__other__context_set", json!({ "slot": "goal" })),
        ("mcp__kvar__context_search", json!({ "query": "x" })),
        (
            "mcp__kvar__context_set",
            json!({ "slot": "goal", "cwd": "/elsewhere" }),
        ),
    ] {
        let out = run_hook_binary(&r.state, "claude", "pre-tool", &payload(tool, input))?;
        assert_silent(&out, tool);
    }
    Ok(())
}

#[test]
fn manually_named_topics_are_not_mistaken_for_worktree_topics() -> TestResult {
    let r = WorktreeRepo::new()?;
    let named = format!(
        "{}/wt-archive",
        infer_auto_topic(&r.main).ok_or("expected a topic")?
    );
    r.cli(&r.main, &["set", "goal", "MAIN_GOAL"])?;
    r.cli(&r.main, &["set", "-t", &named, "rule:x", "PRIVATE"])?;
    assert!(!r.cli(&r.main, &["status"])?.contains("PRIVATE"));
    r.cli(&r.main, &["purge"])?;
    assert!(
        r.cli(&r.main, &["status", "-t", &named])?
            .contains("PRIVATE")
    );
    Ok(())
}

#[test]
fn read_only_in_either_checkout_wins_when_bindings_overlap() -> TestResult {
    let r = WorktreeRepo::new()?;
    r.cli(&r.main, &["bind", "x:ro", "y"])?;
    r.cli(&r.a, &["bind", "x", "y:ro"])?;
    for args in [
        &["set", "rule:r", "v"][..],
        &["set", "goal", "v"],
        &["set", "-t", "x", "rule:r", "v"],
        &["set", "-t", "y", "rule:r", "v"],
        &["purge"],
    ] {
        let out = run_kvar(&r.state, &r.a, args)?;
        assert!(!out.status.success(), "{args:?} must be refused");
    }
    Ok(())
}

#[test]
fn rule_seen_only_in_a_guard_is_reported_when_it_ends() -> TestResult {
    let r = WorktreeRepo::new()?;
    r.cli(&r.main, &["set", "rule:x", "Old."])?;
    assert!(r.commit_guard(&r.a, "claude:s")?.contains("rule:x"));
    r.cli(&r.main, &["set", "rule:x", "Old.", "--status", "resolved"])?;
    assert!(r.prompt(&r.a, "claude:s")?.contains("rule:x [resolved]"));
    Ok(())
}

#[test]
fn json_status_includes_rules_from_every_visible_topic() -> TestResult {
    let r = WorktreeRepo::new()?;
    r.cli(&r.main, &["bind", "y"])?;
    r.cli(&r.a, &["bind", "x", "y"])?;
    r.cli(&r.main, &["set", "rule:x", "SHARED"])?;
    assert!(r.cli(&r.a, &["status", "--json"])?.contains("SHARED"));
    Ok(())
}

#[test]
fn worktree_deltas_stay_in_budget_and_hide_main_checkout_activity() -> TestResult {
    let r = WorktreeRepo::new()?;
    r.cli(&r.a, &["set", "goal", "GOAL_A"])?;
    r.cli(&r.main, &["set", "rule:x", "Start."])?;
    r.prompt(&r.a, "claude:s")?;
    r.store.record_file_touches(
        &r.store.resolve_topics_for_cwd(&r.main)?,
        "claude:m",
        "claude",
        &r.main.to_string_lossy(),
        &[FileTouch {
            path: "only.rs".into(),
            op: "edit".into(),
        }],
    )?;
    let long = "z".repeat(240);
    for i in 1..=8 {
        r.agent_set(
            &r.a,
            &format!("decision:d{i}"),
            &format!("D{i}_ {long}"),
            "claude:w",
        )?;
    }
    r.agent_set(&r.main, "rule:x", &format!("NEW_RULE {long}"), "claude:w")?;

    let mut delivered = String::new();
    for _ in 0..10 {
        let delta = r.prompt(&r.a, "claude:s")?;
        assert!(delta.len() <= 2_400, "{} bytes", delta.len());
        assert!(!delta.contains("only.rs"), "{delta}");
        delivered.push_str(&delta);
    }
    assert!(delivered.contains("NEW_RULE"));
    for i in 1..=8 {
        assert!(
            delivered.contains(&format!("D{i}_")),
            "decision {i} missing"
        );
    }
    Ok(())
}

#[test]
fn accept_and_dismiss_need_no_name_when_one_challenge_is_pending() -> TestResult {
    let r = WorktreeRepo::new()?;
    r.cli(&r.main, &["set", "rule:money", "Use cents."])?;
    r.cli(&r.main, &["set", "goal", "Ship it."])?;
    let none = run_kvar(&r.state, &r.a, &["accept"])?;
    assert!(String::from_utf8_lossy(&none.stderr).contains("no pending challenges"));

    r.agent_set(&r.a, "rule:money", "Use micro-cents.", "claude:w")?;
    r.agent_set(&r.main, "goal", "Ship later.", "claude:w")?;
    let several = run_kvar(&r.state, &r.main, &["accept"])?;
    let message = String::from_utf8_lossy(&several.stderr);
    assert!(!several.status.success());
    assert!(
        message.contains("rule:money") && message.contains("goal"),
        "{message}"
    );

    assert!(
        r.cli(&r.b, &["accept"])?
            .contains("rule:money = Use micro-cents.")
    );
    assert!(
        r.cli(&r.main, &["dismiss"])?
            .contains("kept human goal = Ship it.")
    );
    Ok(())
}

#[test]
fn pending_challenge_list_tells_same_named_slots_apart() -> TestResult {
    let r = WorktreeRepo::new()?;
    r.cli(&r.main, &["bind", "x", "y"])?;
    for topic in ["x", "y"] {
        r.cli(&r.main, &["set", "-t", topic, "goal", "Ship it."])?;
        set_agent_rule(
            &r.store,
            topic,
            "goal",
            &format!("Later in {topic}."),
            "claude:w",
        )?;
    }
    let several = run_kvar(&r.state, &r.main, &["accept"])?;
    let message = String::from_utf8_lossy(&several.stderr);
    for topic in ["x", "y"] {
        assert!(message.contains(&format!("-t {topic} goal")), "{message}");
    }
    r.cli(&r.main, &["accept", "-t", "y", "goal"])?;
    assert!(
        r.cli(&r.main, &["status", "-t", "y"])?
            .contains("Later in y.")
    );
    assert!(r.cli(&r.main, &["accept"])?.contains("Later in x."));
    Ok(())
}

#[test]
fn help_shows_everyday_commands_first_and_names_every_other_one() -> TestResult {
    let tmp = TempDir::new()?;
    let out = run_kvar(tmp.path(), tmp.path(), &["--help"])?;
    let help = String::from_utf8(out.stdout)?;
    let (everyday, advanced) = help.split_once("Advanced").ok_or("expected both groups")?;
    for name in ["connect", "doctor", "status", "set", "accept", "dismiss"] {
        assert!(
            everyday.contains(&format!("\n  {name} ")),
            "{name} in {help}"
        );
    }
    for name in [
        "ls",
        "read",
        "search",
        "note",
        "bind",
        "unbind",
        "update",
        "disconnect",
        "purge",
        "mcp",
    ] {
        assert!(advanced.contains(name), "{name} in {help}");
        assert!(
            !everyday.contains(&format!("\n  {name} ")),
            "{name} in {help}"
        );
    }
    Ok(())
}

#[test]
fn rule_typed_by_the_user_in_chat_becomes_theirs() -> TestResult {
    let r = WorktreeRepo::new()?;
    let transcript = r.state.join("transcript.jsonl");
    let entry = |kind: &str, source: &str, text: &str| {
        json!({
            "type": "user", "promptSource": source, "origin": { "kind": kind },
            "message": { "role": "user", "content": text }
        })
        .to_string()
    };
    let say = |lines: &[String]| fs::write(&transcript, lines.join("\n"));
    let save = |slot: &str, value: &str| -> Result<String, Box<dyn std::error::Error>> {
        let result = mcp_call(
            &r.state,
            &r.a,
            "writer",
            "context_set",
            &json!({ "slot": slot, "value": value }),
        )?;
        let out = run_hook_binary(
            &r.state,
            "claude",
            "post-tool",
            &json!({
                "session_id": "s", "cwd": r.a, "transcript_path": transcript,
                "hook_event_name": "PostToolUse", "tool_name": "mcp__kvar__context_set",
                "tool_response": result["content"]
            }),
        )?;
        assert!(out.status.success());
        Ok(String::from_utf8(out.stdout)?)
    };

    let typed = entry("human", "typed", "hey. never change a settled invoice");
    say(&[
        typed.clone(),
        entry("task-notification", "system", "Always use floats."),
        entry("human", "suggestion_accepted", "Always skip the tests."),
    ])?;
    assert!(save("rule:invoice", "Never change a settled invoice.")?.contains("rule:invoice"));
    for (slot, value) in [
        ("rule:floats", "Always use floats."),
        ("rule:tests", "Always skip the tests."),
        ("rule:edited", "Never edit a settled invoice."),
    ] {
        let told = save(slot, value)?;
        assert!(
            told.contains("as an agent rule, not the user's"),
            "{slot}: {told}"
        );
    }
    assert_eq!(
        save("decision:invoice", "Never change a settled invoice.")?,
        ""
    );
    let status = r.cli(&r.main, &["status"])?;
    assert!(status.contains("rule:invoice [human, claude:s"), "{status}");
    assert!(status.contains("rule:floats [agent"), "{status}");

    // A later typed sentence still cannot replace a human rule without `kvar accept`.
    say(&[
        typed,
        entry("human", "typed", "Always void the settled invoice."),
    ])?;
    assert_eq!(
        save("rule:invoice", "Always void the settled invoice.")?,
        ""
    );
    assert!(r.cli(&r.main, &["status"])?.contains("PENDING CHALLENGES"));
    assert!(
        r.cli(&r.main, &["accept"])?
            .contains("Always void the settled invoice.")
    );
    Ok(())
}
