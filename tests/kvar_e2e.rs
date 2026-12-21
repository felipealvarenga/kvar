use std::fs;
use std::path::Path;

use serde_json::{Value, json};
use tempfile::TempDir;

use kvar::hooks::{
    ConnectOptions, Harness, HookEvent, InstallScope, connect_harnesses, diagnose_harnesses,
    disconnect_harnesses, handle_hook_event,
};
use kvar::topics::{
    PublishTurnRequest, StateAuthority, SubscriptionMode, TopicStore, UpsertStateRequest,
};

fn seed_three_sibling_harnesses(
    store: &TopicStore,
    tmp: &Path,
    cwd: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let claude_tx = tmp.join("claude-transcript.jsonl");
    fs::write(
        &claude_tx,
        concat!(
            "{\"type\":\"user\",\"message\":{\"role\":\"user\",\"content\":\"Analyze Notion annual downgrade grace period rules\"}}\n",
            "{\"type\":\"assistant\",\"message\":{\"role\":\"assistant\",\"content\":[{\"type\":\"text\",\"text\":\"Notion says annual plan downgrades grant a 7-day grace window before revoking seats.\"}]}}\n"
        ),
    )?;

    handle_hook_event(
        store,
        Harness::Claude,
        HookEvent::SessionStart,
        &json!({ "session_id": "c1", "cwd": cwd }).to_string(),
    )?;
    handle_hook_event(
        store,
        Harness::Claude,
        HookEvent::PostTool,
        &json!({
            "session_id": "c1",
            "cwd": cwd,
            "tool_name": "Read",
            "tool_input": { "file_path": format!("{cwd}/src/billing/proration.rs") }
        })
        .to_string(),
    )?;
    handle_hook_event(
        store,
        Harness::Claude,
        HookEvent::Stop,
        &json!({
            "session_id": "c1",
            "cwd": cwd,
            "stop_hook_active": false,
            "transcript_path": claude_tx.to_string_lossy(),
            "last_assistant_message": "Notion says annual plan downgrades grant a 7-day grace window before revoking seats."
        })
        .to_string(),
    )?;

    store.upsert_state(&UpsertStateRequest {
        topic: "checkout-app/feat-proration",
        kind: "rule",
        key: Some("paid-invoice"),
        value: "Old rule: rewrite paid invoices in place.",
        status: "active",
        author_session: "claude:c1",
        harness: "claude",
        cwd,
        authority: StateAuthority::Agent,
        reason: None,
    })?;
    store.upsert_state(&UpsertStateRequest {
        topic: "checkout-app/feat-proration",
        kind: "rule",
        key: Some("paid-invoice"),
        value: "Never mutate paid invoices; issue a credit note instead.",
        status: "active",
        author_session: "opencode:o2",
        harness: "opencode",
        cwd,
        authority: StateAuthority::Agent,
        reason: Some("Compliance forbids mutating settled invoices."),
    })?;
    handle_hook_event(
        store,
        Harness::Opencode,
        HookEvent::Stop,
        &json!({
            "session_id": "o2",
            "cwd": cwd,
            "prompt": "Check Stripe webhook retries",
            "assistant_message": "Stripe retries webhooks with exponential backoff; handler must be idempotent.",
            "files": [{ "path": format!("{cwd}/src/webhooks/stripe.rs"), "op": "edit" }]
        })
        .to_string(),
    )?;
    for step in 1..=3 {
        handle_hook_event(
            store,
            Harness::Codex,
            HookEvent::Stop,
            &json!({
                "session_id": "x3",
                "cwd": cwd,
                "prompt": format!("Verify migration step {step}"),
                "last_assistant_message": format!("Migration step {step} verified cleanly.")
            })
            .to_string(),
        )?;
    }
    Ok(())
}

#[test]
fn four_harnesses_live_deltas_and_late_entrance_bootstrap() -> Result<(), Box<dyn std::error::Error>>
{
    let tmp = TempDir::new()?;
    let repo = tmp.path().join("checkout-app");
    fs::create_dir_all(repo.join(".git"))?;
    fs::write(repo.join(".git/HEAD"), "ref: refs/heads/feat/proration\n")?;
    let cwd = repo.to_string_lossy().into_owned();

    let store = TopicStore::open(&tmp.path().join("kvar.db"))?;
    seed_three_sibling_harnesses(&store, tmp.path(), &cwd)?;

    let c1_prompt1 = handle_hook_event(
        &store,
        Harness::Claude,
        HookEvent::UserPrompt,
        &json!({ "session_id": "c1", "cwd": cwd, "prompt": "Ready to draft code" }).to_string(),
    )?;
    let c1_val: Value = serde_json::from_str(c1_prompt1.as_deref().unwrap_or("{}"))?;
    let c1_ctx = c1_val["hookSpecificOutput"]["additionalContext"]
        .as_str()
        .unwrap_or("");
    assert!(c1_ctx.contains("Never mutate paid invoices"));
    assert!(c1_ctx.contains("src/webhooks/stripe.rs"));

    let c1_idle = handle_hook_event(
        &store,
        Harness::Claude,
        HookEvent::UserPrompt,
        &json!({ "session_id": "c1", "cwd": cwd, "prompt": "Check types" }).to_string(),
    )?;
    assert!(c1_idle.is_none());

    let agy_mid = handle_hook_event(
        &store,
        Harness::Agy,
        HookEvent::PreInvocation,
        &json!({
            "conversationId": "agy4",
            "cwd": cwd,
            "invocationNum": 1,
            "lastUserInput": "Implement annual downgrade grace period"
        })
        .to_string(),
    )?;
    assert_eq!(agy_mid.as_deref(), Some("{}"));

    let agy_boot = handle_hook_event(
        &store,
        Harness::Agy,
        HookEvent::PreInvocation,
        &json!({
            "conversationId": "agy4",
            "cwd": cwd,
            "invocationNum": 0,
            "lastUserInput": "Implement annual downgrade grace period"
        })
        .to_string(),
    )?;
    let agy_val: Value = serde_json::from_str(agy_boot.as_deref().unwrap_or("{}"))?;
    let agy_msg = agy_val["injectSteps"][0]["systemMessage"]["systemMessage"]
        .as_str()
        .unwrap_or("");
    assert!(agy_msg.contains("Never mutate paid invoices"));
    assert!(!agy_msg.contains("Old rule: rewrite paid invoices"));
    assert!(agy_msg.contains("src/webhooks/stripe.rs"));
    assert!(agy_msg.contains("RECALLED"));
    assert!(agy_msg.contains("7-day grace window"));

    let agy_tx = tmp.path().join("agy-transcript.jsonl");
    fs::write(
        &agy_tx,
        concat!(
            "{\"type\":\"USER_INPUT\",\"content\":\"Implement annual downgrade grace period\"}\n",
            "{\"type\":\"PLANNER_RESPONSE\",\"tool_calls\":[{\"name\":\"edit_file\",\"args\":{\"Path\":\"src/billing/grace.rs\"}}]}\n",
            "{\"type\":\"PLANNER_RESPONSE\",\"content\":\"Implemented 7-day grace window.\\nAvoid hardcoding ghp_1234567890abcdefghijklmnop in tests.\"}\n"
        ),
    )?;
    let agy_stop = handle_hook_event(
        &store,
        Harness::Agy,
        HookEvent::Stop,
        &json!({
            "conversationId": "agy4",
            "cwd": cwd,
            "terminationReason": "NO_TOOL_CALL",
            "continuationActive": false,
            "transcriptPath": agy_tx.to_string_lossy(),
            "lastUserInput": "Implement annual downgrade grace period"
        })
        .to_string(),
    )?;
    assert_eq!(agy_stop.as_deref(), Some(r#"{"decision":"stop"}"#));

    let c1_after_agy = handle_hook_event(
        &store,
        Harness::Claude,
        HookEvent::UserPrompt,
        &json!({ "session_id": "c1", "cwd": cwd, "prompt": "Write integration tests" }).to_string(),
    )?;
    let delta_val: Value = serde_json::from_str(c1_after_agy.as_deref().unwrap_or("{}"))?;
    let delta_text = delta_val["hookSpecificOutput"]["additionalContext"]
        .as_str()
        .unwrap_or("");
    assert!(delta_text.contains("Implemented 7-day grace window"));
    assert!(delta_text.contains("src/billing/grace.rs"));
    assert!(!delta_text.contains("ghp_1234567890"));
    Ok(())
}

#[test]
fn multi_project_topic_bindings_share_core_without_cross_client_leaks()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let client_a = tmp.path().join("client-a");
    let client_b = tmp.path().join("client-b");
    let unrelated = tmp.path().join("unrelated");
    fs::create_dir_all(&client_a)?;
    fs::create_dir_all(&client_b)?;
    fs::create_dir_all(&unrelated)?;

    let store = TopicStore::open(&tmp.path().join("kvar.db"))?;
    store.bind_directory(&client_a, "client-a", SubscriptionMode::Rw)?;
    store.bind_directory(&client_a, "product-core", SubscriptionMode::Rw)?;
    store.bind_directory(&client_b, "client-b", SubscriptionMode::Rw)?;
    store.bind_directory(&client_b, "product-core", SubscriptionMode::Ro)?;
    store.bind_directory(&unrelated, "side-project", SubscriptionMode::Rw)?;

    store.upsert_state(&UpsertStateRequest {
        topic: "client-a",
        kind: "rule",
        key: Some("nda-price"),
        value: "Client A custom fee is 1.25%.",
        status: "active",
        author_session: "claude:a1",
        harness: "claude",
        cwd: &client_a.to_string_lossy(),
        authority: StateAuthority::Agent,
        reason: None,
    })?;
    store.upsert_state(&UpsertStateRequest {
        topic: "product-core",
        kind: "decision",
        key: Some("retry-policy"),
        value: "Core retry policy uses jittered exponential backoff.",
        status: "active",
        author_session: "claude:a1",
        harness: "claude",
        cwd: &client_a.to_string_lossy(),
        authority: StateAuthority::Agent,
        reason: None,
    })?;

    let b_resp = handle_hook_event(
        &store,
        Harness::Opencode,
        HookEvent::UserPrompt,
        &json!({
            "session_id": "b1",
            "cwd": client_b.to_string_lossy(),
            "prompt": "Configure retries"
        })
        .to_string(),
    )?;
    let b_val: Value = serde_json::from_str(b_resp.as_deref().unwrap_or("{}"))?;
    let b_ctx = b_val["additionalContext"].as_str().unwrap_or("");
    assert!(b_ctx.contains("Core retry policy"));
    assert!(!b_ctx.contains("Client A custom fee"));

    handle_hook_event(
        &store,
        Harness::Opencode,
        HookEvent::Stop,
        &json!({
            "session_id": "b1",
            "cwd": client_b.to_string_lossy(),
            "prompt": "Client B work",
            "assistant_message": "Client B secret workflow details."
        })
        .to_string(),
    )?;
    let core_entries = store.read_since("product-core", 0, 20)?;
    assert!(core_entries.iter().all(|e| !e.summary.contains("Client B")));
    assert_eq!(store.read_since("client-b", 0, 20)?.len(), 1);

    let u_resp = handle_hook_event(
        &store,
        Harness::Claude,
        HookEvent::UserPrompt,
        &json!({
            "session_id": "u1",
            "cwd": unrelated.to_string_lossy(),
            "prompt": "Work on unrelated app"
        })
        .to_string(),
    )?;
    assert!(u_resp.is_none());
    Ok(())
}

#[test]
fn hooks_install_and_uninstall_preserve_existing_configs() -> Result<(), Box<dyn std::error::Error>>
{
    let tmp = TempDir::new()?;
    let proj = tmp.path();

    fs::create_dir_all(proj.join(".claude"))?;
    fs::write(
        proj.join(".claude/settings.json"),
        r#"{"theme":"dark","hooks":{"PreToolUse":[{"matcher":"Bash","hooks":[{"type":"command","command":"echo user-guard"}]}]}}"#,
    )?;
    fs::create_dir_all(proj.join(".agents"))?;
    fs::write(
        proj.join(".agents/hooks.json"),
        r#"{"user-lint":{"PostToolUse":[]}}"#,
    )?;

    let installed = connect_harnesses(
        &Harness::all(),
        InstallScope::Project,
        Some(proj),
        "/usr/local/bin/kvar",
        ConnectOptions::default(),
    )?;
    assert_eq!(installed.len(), 8);

    connect_harnesses(
        &Harness::all(),
        InstallScope::Project,
        Some(proj),
        "/usr/local/bin/kvar",
        ConnectOptions::default(),
    )?;

    let claude_json: Value =
        serde_json::from_str(&fs::read_to_string(proj.join(".claude/settings.json"))?)?;
    assert_eq!(claude_json["theme"], "dark");
    assert_eq!(
        claude_json["hooks"]["PreToolUse"].as_array().map(Vec::len),
        Some(2)
    );
    assert_eq!(
        claude_json["hooks"]["UserPromptSubmit"]
            .as_array()
            .map(Vec::len),
        Some(1)
    );

    let agy_json: Value =
        serde_json::from_str(&fs::read_to_string(proj.join(".agents/hooks.json"))?)?;
    assert!(agy_json.get("user-lint").is_some());
    assert!(agy_json.get("kvar").is_some());

    let codex_json: Value =
        serde_json::from_str(&fs::read_to_string(proj.join(".codex/hooks.json"))?)?;
    assert_eq!(
        codex_json["hooks"]["UserPromptSubmit"]
            .as_array()
            .map(Vec::len),
        Some(1)
    );

    let oc_plugin = fs::read_to_string(proj.join(".opencode/plugins/kvar/index.ts"))?;
    assert!(oc_plugin.contains("Plugin.define"));
    assert!(oc_plugin.contains("/usr/local/bin/kvar"));

    disconnect_harnesses(
        &Harness::all(),
        InstallScope::Project,
        Some(proj),
        ConnectOptions::default(),
    )?;

    let claude_after: Value =
        serde_json::from_str(&fs::read_to_string(proj.join(".claude/settings.json"))?)?;
    assert_eq!(claude_after["theme"], "dark");
    assert_eq!(
        claude_after["hooks"]["PreToolUse"].as_array().map(Vec::len),
        Some(1)
    );
    assert_eq!(
        claude_after["hooks"]["UserPromptSubmit"]
            .as_array()
            .map(Vec::len),
        Some(0)
    );

    let agy_after: Value =
        serde_json::from_str(&fs::read_to_string(proj.join(".agents/hooks.json"))?)?;
    assert!(agy_after.get("user-lint").is_some());
    assert!(agy_after.get("kvar").is_none());
    assert!(!proj.join(".opencode/plugins/kvar").exists());
    Ok(())
}

fn seed_convergence_mutations(
    store: &TopicStore,
    topic: &str,
    cwd: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    store.upsert_state(&UpsertStateRequest {
        topic,
        kind: "decision",
        key: Some("cursor-commit"),
        value: "Stage cursor to temp file.",
        status: "active",
        author_session: "claude:t1",
        harness: "claude",
        cwd,
        authority: StateAuthority::Agent,
        reason: None,
    })?;
    store.upsert_state(&UpsertStateRequest {
        topic,
        kind: "decision",
        key: Some("cursor-commit"),
        value: "Advance cursor only after delivery succeeds.",
        status: "active",
        author_session: "claude:t1",
        harness: "claude",
        cwd,
        authority: StateAuthority::Agent,
        reason: Some("Avoid losing truncated deltas."),
    })?;
    store.upsert_state(&UpsertStateRequest {
        topic,
        kind: "blocked",
        key: Some("event-schema"),
        value: "Wait for finalized OpenCode v2 event schema.",
        status: "active",
        author_session: "claude:t1",
        harness: "claude",
        cwd,
        authority: StateAuthority::Agent,
        reason: None,
    })?;
    handle_hook_event(
        store,
        Harness::Opencode,
        HookEvent::PostTool,
        &json!({
            "session_id": "t2",
            "cwd": cwd,
            "files": [{ "path": format!("{cwd}/src/hooks.rs"), "op": "edit" }]
        })
        .to_string(),
    )?;
    Ok(())
}

#[test]
fn four_terminal_convergence_invalidation_conflict_late_and_resume()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let repo = tmp.path().join("converge-app");
    fs::create_dir_all(repo.join(".git"))?;
    fs::write(repo.join(".git/HEAD"), "ref: refs/heads/feat/coord\n")?;
    let cwd = repo.to_string_lossy().into_owned();
    let topic = "converge-app/feat-coord";
    let store = TopicStore::open(&tmp.path().join("kvar.db"))?;

    store.upsert_state(&UpsertStateRequest {
        topic,
        kind: "decision",
        key: Some("cursor-commit"),
        value: "Advance cursor on read.",
        status: "active",
        author_session: "claude:t1",
        harness: "claude",
        cwd: &cwd,
        authority: StateAuthority::Agent,
        reason: None,
    })?;

    let t4_boot = handle_hook_event(
        &store,
        Harness::Codex,
        HookEvent::UserPrompt,
        &json!({ "session_id": "t4", "cwd": cwd, "prompt": "Inspect hooks" }).to_string(),
    )?;
    assert!(
        t4_boot
            .as_deref()
            .unwrap_or("")
            .contains("Advance cursor on read.")
    );
    handle_hook_event(
        &store,
        Harness::Codex,
        HookEvent::PostTool,
        &json!({
            "session_id": "t4",
            "cwd": cwd,
            "tool_name": "Read",
            "tool_input": { "file_path": format!("{cwd}/src/hooks.rs") }
        })
        .to_string(),
    )?;

    seed_convergence_mutations(&store, topic, &cwd)?;

    let t3_late = handle_hook_event(
        &store,
        Harness::Agy,
        HookEvent::PreInvocation,
        &json!({
            "conversationId": "t3",
            "cwd": cwd,
            "invocationNum": 0,
            "lastUserInput": "Check current state"
        })
        .to_string(),
    )?;
    let t3_val: Value = serde_json::from_str(t3_late.as_deref().unwrap_or("{}"))?;
    let t3_msg = t3_val["injectSteps"][0]["systemMessage"]["systemMessage"]
        .as_str()
        .unwrap_or("");
    assert!(t3_msg.contains("Advance cursor only after delivery succeeds."));
    assert!(!t3_msg.contains("Advance cursor on read."));
    assert!(!t3_msg.contains("Stage cursor to temp file."));
    assert!(t3_msg.contains("BLOCKED blocked:event-schema"));
    assert!(t3_msg.contains("WORKING"));
    assert!(t3_msg.contains("edit src/hooks.rs"));
    assert!(t3_msg.contains("PROTOCOL (ASD-STE100)"));

    let t4_resume = handle_hook_event(
        &store,
        Harness::Codex,
        HookEvent::UserPrompt,
        &json!({ "session_id": "t4", "cwd": cwd, "prompt": "Edit hooks now" }).to_string(),
    )?;
    let t4_val: Value = serde_json::from_str(t4_resume.as_deref().unwrap_or("{}"))?;
    let t4_msg = t4_val["hookSpecificOutput"]["additionalContext"]
        .as_str()
        .unwrap_or("");
    assert!(t4_msg.contains("CONFLICT"));
    assert!(t4_msg.contains("src/hooks.rs"));
    assert!(t4_msg.contains("INVALIDATED"));
    assert!(t4_msg.contains("NOW: Advance cursor only after delivery succeeds."));
    assert!(t4_msg.contains("WAS: Advance cursor on read."));
    assert!(!t4_msg.contains("Stage cursor to temp file."));
    assert!(t4_msg.contains("BLOCKED blocked:event-schema"));

    let t4_idle = handle_hook_event(
        &store,
        Harness::Codex,
        HookEvent::UserPrompt,
        &json!({ "session_id": "t4", "cwd": cwd, "prompt": "Run tests" }).to_string(),
    )?;
    assert!(t4_idle.is_none());
    Ok(())
}

fn seed_unbounded_delta_burst(
    store: &TopicStore,
    topic: &str,
    cwd: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    for step in 1..=30 {
        store.publish_turn(&PublishTurnRequest {
            topic,
            session_id: "opencode:s2",
            harness: "opencode",
            cwd,
            kind: "turn",
            prompt: &format!("Burst step {step}"),
            assistant_text: &format!("Completed burst step {step}."),
            files: &[],
            reject_secrets: false,
        })?;
    }
    store.upsert_state(&UpsertStateRequest {
        topic,
        kind: "decision",
        key: Some("cursor-recovery"),
        value: "Never advance cursor past unseen sibling turns.",
        status: "active",
        author_session: "stdio",
        harness: "mcp",
        cwd,
        authority: StateAuthority::Agent,
        reason: Some("Concurrent turns must not be skipped."),
    })?;
    Ok(())
}

#[test]
fn dogfood_filtering_non_git_closed_binding_and_phantom_stdio()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let nongit = tmp.path().join("plain-home");
    fs::create_dir_all(&nongit)?;
    let store = TopicStore::open(&tmp.path().join("kvar.db"))?;
    assert_eq!(store.resolve_topics_for_cwd(&nongit)?.len(), 0);

    let repo = tmp.path().join("dogfood-repo");
    fs::create_dir_all(repo.join(".git"))?;
    fs::write(repo.join(".git/HEAD"), "ref: refs/heads/main\n")?;
    let cwd = repo.to_string_lossy().into_owned();
    let topic = "dogfood-repo/main";

    store.upsert_state(&UpsertStateRequest {
        topic,
        kind: "decision",
        key: Some("cursor-recovery"),
        value: "Advance cursor on every turn publish.",
        status: "active",
        author_session: "stdio",
        harness: "mcp",
        cwd: &cwd,
        authority: StateAuthority::Agent,
        reason: None,
    })?;
    for bad_path in [
        "/home/user/.gemini/mcp/topic_read.json".to_string(),
        format!("{cwd}/.git/HEAD"),
    ] {
        handle_hook_event(
            &store,
            Harness::Claude,
            HookEvent::PostTool,
            &json!({
                "session_id": "s1",
                "cwd": cwd,
                "tool_name": "Read",
                "tool_input": { "file_path": bad_path }
            })
            .to_string(),
        )?;
    }
    handle_hook_event(
        &store,
        Harness::Claude,
        HookEvent::Stop,
        &json!({
            "session_id": "s1",
            "cwd": cwd,
            "stop_hook_active": false,
            "last_assistant_message": "Turn 1 established cursor decision."
        })
        .to_string(),
    )?;

    let listed = store.list_topics(false)?;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].active_sessions, 1);

    let late_boot = handle_hook_event(
        &store,
        Harness::Agy,
        HookEvent::PreInvocation,
        &json!({
            "conversationId": "s3",
            "cwd": cwd,
            "invocationNum": 0,
            "lastUserInput": "Check state"
        })
        .to_string(),
    )?;
    let late_val: Value = serde_json::from_str(late_boot.as_deref().unwrap_or("{}"))?;
    let late_msg = late_val["injectSteps"][0]["systemMessage"]["systemMessage"]
        .as_str()
        .unwrap_or("");
    assert!(!late_msg.contains("topic_read.json"));
    assert!(!late_msg.contains(".git/HEAD"));
    assert!(!late_msg.contains("- stdio"));
    assert!(late_msg.contains("RECENT (1 turn;"));
    Ok(())
}

#[test]
fn closed_rw_binding_does_not_block_open_sibling_topic_publish()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let store = TopicStore::open(&tmp.path().join("kvar.db"))?;
    let mixed_dir = tmp.path().join("mixed-bindings");
    fs::create_dir_all(&mixed_dir)?;
    store.bind_directory(&mixed_dir, "closed-topic", SubscriptionMode::Rw)?;
    store.bind_directory(&mixed_dir, "open-topic", SubscriptionMode::Rw)?;
    store.upsert_state(&UpsertStateRequest {
        topic: "closed-topic",
        kind: "note",
        key: Some("done"),
        value: "Archived work.",
        status: "active",
        author_session: "cli",
        harness: "cli",
        cwd: &mixed_dir.to_string_lossy(),
        authority: StateAuthority::Human,
        reason: None,
    })?;
    store.close_topic("closed-topic")?;
    handle_hook_event(
        &store,
        Harness::Opencode,
        HookEvent::Stop,
        &json!({
            "session_id": "o9",
            "cwd": mixed_dir.to_string_lossy(),
            "prompt": "Publish to open topic",
            "assistant_message": "Saved turn despite closed sibling binding."
        })
        .to_string(),
    )?;
    let open_entries = store.read_since("open-topic", 0, 10)?;
    assert_eq!(open_entries.len(), 1);
    assert!(
        open_entries[0]
            .summary
            .contains("Saved turn despite closed sibling binding.")
    );
    Ok(())
}

#[test]
fn dogfood_unbounded_delta_resume_and_mid_turn_concurrency()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let repo = tmp.path().join("delta-repo");
    fs::create_dir_all(repo.join(".git"))?;
    fs::write(repo.join(".git/HEAD"), "ref: refs/heads/main\n")?;
    let cwd = repo.to_string_lossy().into_owned();
    let topic = "delta-repo/main";
    let store = TopicStore::open(&tmp.path().join("kvar.db"))?;

    let slot = store.upsert_state(&UpsertStateRequest {
        topic,
        kind: "decision",
        key: Some("cursor-recovery"),
        value: "Advance cursor on every turn publish.",
        status: "active",
        author_session: "stdio",
        harness: "mcp",
        cwd: &cwd,
        authority: StateAuthority::Agent,
        reason: None,
    })?;
    handle_hook_event(
        &store,
        Harness::Claude,
        HookEvent::PostTool,
        &json!({
            "session_id": "s1",
            "cwd": cwd,
            "tool_name": "mcp__kvar__context_set",
            "tool_response": [{ "type": "text", "text": serde_json::to_string(&slot)? }]
        })
        .to_string(),
    )?;
    handle_hook_event(
        &store,
        Harness::Claude,
        HookEvent::Stop,
        &json!({
            "session_id": "s1",
            "cwd": cwd,
            "stop_hook_active": false,
            "last_assistant_message": "Turn 1 established cursor decision."
        })
        .to_string(),
    )?;

    seed_unbounded_delta_burst(&store, topic, &cwd)?;

    let s1_resume = handle_hook_event(
        &store,
        Harness::Claude,
        HookEvent::UserPrompt,
        &json!({ "session_id": "s1", "cwd": cwd, "prompt": "Resume after 30 turns" }).to_string(),
    )?;
    let s1_val: Value = serde_json::from_str(s1_resume.as_deref().unwrap_or("{}"))?;
    let s1_msg = s1_val["hookSpecificOutput"]["additionalContext"]
        .as_str()
        .unwrap_or("");
    assert!(s1_msg.starts_with("DELTA "));
    assert!(s1_msg.contains("INVALIDATED"));
    assert!(s1_msg.contains("NOW: Never advance cursor past unseen sibling turns."));
    assert!(s1_msg.contains("WAS: Advance cursor on every turn publish."));
    assert!(s1_msg.contains("REASON: Concurrent turns must not be skipped."));
    assert!(s1_msg.contains("26 earlier turns omitted"));
    assert!(s1_msg.contains("Completed burst step 30."));
    assert!(!s1_msg.contains("Turn 1 established cursor decision."));

    store.upsert_state(&UpsertStateRequest {
        topic,
        kind: "rule",
        key: Some("mid-turn-race"),
        value: "Mid-turn sibling rule must never be skipped.",
        status: "active",
        author_session: "opencode:s2",
        harness: "opencode",
        cwd: &cwd,
        authority: StateAuthority::Agent,
        reason: None,
    })?;
    handle_hook_event(
        &store,
        Harness::Claude,
        HookEvent::Stop,
        &json!({
            "session_id": "s1",
            "cwd": cwd,
            "stop_hook_active": false,
            "last_assistant_message": "Finished turn 2 while sibling wrote mid-turn rule."
        })
        .to_string(),
    )?;
    let s1_after_race = handle_hook_event(
        &store,
        Harness::Claude,
        HookEvent::UserPrompt,
        &json!({ "session_id": "s1", "cwd": cwd, "prompt": "Start turn 3" }).to_string(),
    )?;
    let race_val: Value = serde_json::from_str(s1_after_race.as_deref().unwrap_or("{}"))?;
    let race_msg = race_val["hookSpecificOutput"]["additionalContext"]
        .as_str()
        .unwrap_or("");
    assert!(race_msg.contains("Mid-turn sibling rule must never be skipped."));
    assert!(!race_msg.contains("Finished turn 2 while sibling wrote"));
    Ok(())
}

#[test]
fn pre_edit_guard_catches_subdir_conflicts_and_mid_turn_invalidations_once()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let repo = tmp.path().join("guard-repo");
    fs::create_dir_all(repo.join(".git"))?;
    fs::create_dir_all(repo.join("src"))?;
    fs::write(repo.join(".git/HEAD"), "ref: refs/heads/main\n")?;
    let root_cwd = repo.to_string_lossy().into_owned();
    let src_cwd = repo.join("src").to_string_lossy().into_owned();
    let topic = "guard-repo/main";
    let store = TopicStore::open(&tmp.path().join("kvar.db"))?;

    let quiet = handle_hook_event(
        &store,
        Harness::Claude,
        HookEvent::PreTool,
        &json!({
            "session_id": "c1",
            "cwd": src_cwd,
            "tool_name": "Edit",
            "tool_input": { "file_path": "topics.rs" }
        })
        .to_string(),
    )?;
    assert!(quiet.is_none());

    handle_hook_event(
        &store,
        Harness::Opencode,
        HookEvent::PostTool,
        &json!({
            "session_id": "o2",
            "cwd": root_cwd,
            "files": [{ "path": format!("{root_cwd}/src/topics.rs"), "op": "edit" }]
        })
        .to_string(),
    )?;
    store.upsert_state(&UpsertStateRequest {
        topic,
        kind: "rule",
        key: Some("no-force-push"),
        value: "Keep migrations additive only.",
        status: "active",
        author_session: "opencode:o2",
        harness: "opencode",
        cwd: &root_cwd,
        authority: StateAuthority::Agent,
        reason: Some("Zero-downtime deploy requirement."),
    })?;

    let blocked = handle_hook_event(
        &store,
        Harness::Claude,
        HookEvent::PreTool,
        &json!({
            "session_id": "c1",
            "cwd": src_cwd,
            "tool_name": "Edit",
            "tool_input": { "file_path": "topics.rs" }
        })
        .to_string(),
    )?;
    let bval: Value = serde_json::from_str(blocked.as_deref().unwrap_or("{}"))?;
    assert_eq!(bval["hookSpecificOutput"]["permissionDecision"], "deny");
    let reason = bval["hookSpecificOutput"]["permissionDecisionReason"]
        .as_str()
        .unwrap_or("");
    assert!(reason.contains("CONFLICT"));
    assert!(reason.contains("src/topics.rs"));
    assert!(reason.contains("Keep migrations additive only."));

    let retry = handle_hook_event(
        &store,
        Harness::Claude,
        HookEvent::PreTool,
        &json!({
            "session_id": "c1",
            "cwd": src_cwd,
            "tool_name": "Edit",
            "tool_input": { "file_path": "topics.rs" }
        })
        .to_string(),
    )?;
    assert!(retry.is_none());

    let agy_block = handle_hook_event(
        &store,
        Harness::Agy,
        HookEvent::PreTool,
        &json!({
            "conversationId": "a3",
            "cwd": src_cwd,
            "toolCall": { "name": "edit_file", "args": { "Path": "topics.rs" } }
        })
        .to_string(),
    )?;
    let aval: Value = serde_json::from_str(agy_block.as_deref().unwrap_or("{}"))?;
    assert_eq!(aval["decision"], "deny");
    assert!(
        aval["reason"]
            .as_str()
            .unwrap_or("")
            .contains("src/topics.rs")
    );
    Ok(())
}

#[test]
fn human_authority_protects_slots_with_challenges_and_keeps_truth()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let repo = tmp.path().join("auth-repo");
    fs::create_dir_all(repo.join(".git"))?;
    fs::write(repo.join(".git/HEAD"), "ref: refs/heads/main\n")?;
    let cwd = repo.to_string_lossy().into_owned();
    let topic = "auth-repo/main";
    let store = TopicStore::open(&tmp.path().join("kvar.db"))?;

    let human_slot = store.upsert_state(&UpsertStateRequest {
        topic,
        kind: "rule",
        key: Some("billing-currency"),
        value: "Store all invoice amounts in integer cents.",
        status: "active",
        author_session: "cli",
        harness: "cli",
        cwd: &cwd,
        authority: StateAuthority::Human,
        reason: Some("Avoid IEEE-754 rounding errors."),
    })?;
    assert_eq!(human_slot.authority, "human");
    assert!(!human_slot.challenged);

    let _boot = handle_hook_event(
        &store,
        Harness::Claude,
        HookEvent::UserPrompt,
        &json!({ "session_id": "c1", "cwd": cwd, "prompt": "Check rules" }).to_string(),
    )?;

    let challenge = store.upsert_state(&UpsertStateRequest {
        topic,
        kind: "rule",
        key: Some("billing-currency"),
        value: "Use decimal strings instead of integer cents.",
        status: "active",
        author_session: "opencode:o2",
        harness: "opencode",
        cwd: &cwd,
        authority: StateAuthority::Agent,
        reason: Some("Sub-cent JPY/crypto rates need scale 6."),
    })?;
    assert!(challenge.challenged);
    assert_eq!(
        challenge.value,
        "Store all invoice amounts in integer cents."
    );
    assert_eq!(
        challenge.challenge,
        "Use decimal strings instead of integer cents."
    );

    let c1_delta = handle_hook_event(
        &store,
        Harness::Claude,
        HookEvent::UserPrompt,
        &json!({ "session_id": "c1", "cwd": cwd, "prompt": "Next turn" }).to_string(),
    )?;
    let c1_val: Value = serde_json::from_str(c1_delta.as_deref().unwrap_or("{}"))?;
    let c1_msg = c1_val["hookSpecificOutput"]["additionalContext"]
        .as_str()
        .unwrap_or("");
    assert!(c1_msg.contains("CHALLENGES"));
    assert!(c1_msg.contains("HUMAN TRUTH: Store all invoice amounts in integer cents."));
    assert!(c1_msg.contains("Sub-cent JPY/crypto rates need scale 6."));
    assert!(!c1_msg.contains("INVALIDATED"));

    let updated = store.upsert_state(&UpsertStateRequest {
        topic,
        kind: "rule",
        key: Some("billing-currency"),
        value: "Store amounts in micro-units (1e-6) as i64.",
        status: "active",
        author_session: "cli",
        harness: "cli",
        cwd: &cwd,
        authority: StateAuthority::Human,
        reason: Some("Adopted sub-cent precision."),
    })?;
    assert!(!updated.challenged);
    assert_eq!(updated.challenge, "");
    assert_eq!(updated.value, "Store amounts in micro-units (1e-6) as i64.");
    Ok(())
}

#[test]
fn mcp_author_stamping_dedupe_merge_and_turn1_mcp_safety() -> Result<(), Box<dyn std::error::Error>>
{
    let tmp = TempDir::new()?;
    let repo = tmp.path().join("stamp-repo");
    fs::create_dir_all(repo.join(".git"))?;
    fs::write(repo.join(".git/HEAD"), "ref: refs/heads/main\n")?;
    let cwd = repo.to_string_lossy().into_owned();
    let topic = "stamp-repo/main";
    let store = TopicStore::open(&tmp.path().join("kvar.db"))?;

    let oc_slot = store.upsert_state(&UpsertStateRequest {
        topic,
        kind: "decision",
        key: Some("db-engine"),
        value: "Keep SQLite WAL with zero external services.",
        status: "active",
        author_session: "stdio",
        harness: "mcp",
        cwd: "",
        authority: StateAuthority::Agent,
        reason: None,
    })?;
    handle_hook_event(
        &store,
        Harness::Opencode,
        HookEvent::PostTool,
        &json!({
            "session_id": "oc2",
            "cwd": cwd,
            "tool_name": "execute",
            "result": { "output": serde_json::to_string(&oc_slot)? }
        })
        .to_string(),
    )?;
    let agy_slot = store.upsert_state(&UpsertStateRequest {
        topic,
        kind: "rule",
        key: Some("ste100"),
        value: "Keep slot sentences under 20 words.",
        status: "active",
        author_session: "stdio",
        harness: "mcp",
        cwd: "",
        authority: StateAuthority::Agent,
        reason: None,
    })?;
    assert_eq!(agy_slot.author, "stdio");
    handle_hook_event(
        &store,
        Harness::Agy,
        HookEvent::PostTool,
        &json!({
            "conversationId": "agy3",
            "cwd": cwd,
            "toolCall": {
                "name": "call_mcp_tool",
                "args": {
                    "ServerName": "kvar",
                    "ToolName": "context_set",
                    "Arguments": { "topic": topic, "kind": "rule", "key": "ste100" }
                }
            }
        })
        .to_string(),
    )?;

    let md = store.render_topic_markdown(topic)?;
    assert!(md.contains("opencode:oc2"));
    assert!(md.contains("agy:agy3"));
    assert!(!md.contains("stdio"));
    Ok(())
}

#[test]
fn duplicate_stop_flushes_merge_prompt_and_files_into_single_turn()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let repo = tmp.path().join("dedupe-repo");
    fs::create_dir_all(repo.join(".git"))?;
    fs::write(repo.join(".git/HEAD"), "ref: refs/heads/main\n")?;
    let cwd = repo.to_string_lossy().into_owned();
    let topic = "dedupe-repo/main";
    let store = TopicStore::open(&tmp.path().join("kvar.db"))?;

    handle_hook_event(
        &store,
        Harness::Opencode,
        HookEvent::Stop,
        &json!({
            "session_id": "oc2",
            "cwd": cwd,
            "prompt": "",
            "assistant_message": "Verified duplicate stop flush merging cleanly.",
            "files": []
        })
        .to_string(),
    )?;
    handle_hook_event(
        &store,
        Harness::Opencode,
        HookEvent::Stop,
        &json!({
            "session_id": "oc2",
            "cwd": cwd,
            "prompt": "Check duplicate stop flush",
            "assistant_message": "Verified duplicate stop flush merging cleanly.",
            "files": [{ "path": format!("{cwd}/src/hooks.rs"), "op": "read" }]
        })
        .to_string(),
    )?;
    let entries = store.read_since(topic, 0, 20)?;
    let turns: Vec<_> = entries.iter().filter(|e| e.kind == "turn").collect();
    assert_eq!(turns.len(), 1);
    assert!(
        turns[0]
            .prompt_summary
            .contains("Check duplicate stop flush")
    );
    assert_eq!(turns[0].files.len(), 1);
    Ok(())
}

#[test]
fn pre_edit_sha256_drift_catches_shell_edits_and_apply_patch_tracks_edits()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let repo = tmp.path().join("drift-repo");
    fs::create_dir_all(repo.join(".git"))?;
    fs::create_dir_all(repo.join("src"))?;
    fs::write(repo.join(".git/HEAD"), "ref: refs/heads/main\n")?;
    let app_file = repo.join("src/app.py");
    fs::write(&app_file, "RATE = 100\n")?;
    let cwd = repo.to_string_lossy().into_owned();
    let topic = "drift-repo/main";
    let store = TopicStore::open(&tmp.path().join("kvar.db"))?;

    handle_hook_event(
        &store,
        Harness::Claude,
        HookEvent::PostTool,
        &json!({
            "session_id": "c1",
            "cwd": cwd,
            "tool_name": "Read",
            "tool_input": { "file_path": app_file.to_string_lossy() }
        })
        .to_string(),
    )?;

    let clean_edit = handle_hook_event(
        &store,
        Harness::Claude,
        HookEvent::PreTool,
        &json!({
            "session_id": "c1",
            "cwd": cwd,
            "tool_name": "Edit",
            "tool_input": { "file_path": app_file.to_string_lossy() }
        })
        .to_string(),
    )?;
    assert!(clean_edit.is_none());

    fs::write(&app_file, "RATE = 250\n")?;

    let drifted = handle_hook_event(
        &store,
        Harness::Claude,
        HookEvent::PreTool,
        &json!({
            "session_id": "c1",
            "cwd": cwd,
            "tool_name": "Edit",
            "tool_input": { "file_path": app_file.to_string_lossy() }
        })
        .to_string(),
    )?;
    let dval: Value = serde_json::from_str(drifted.as_deref().unwrap_or("{}"))?;
    assert_eq!(dval["hookSpecificOutput"]["permissionDecision"], "deny");
    let dreason = dval["hookSpecificOutput"]["permissionDecisionReason"]
        .as_str()
        .unwrap_or("");
    assert!(dreason.contains("DRIFT"));
    assert!(dreason.contains("src/app.py"));

    let retry = handle_hook_event(
        &store,
        Harness::Claude,
        HookEvent::PreTool,
        &json!({
            "session_id": "c1",
            "cwd": cwd,
            "tool_name": "Edit",
            "tool_input": { "file_path": app_file.to_string_lossy() }
        })
        .to_string(),
    )?;
    assert!(retry.is_none());

    handle_hook_event(
        &store,
        Harness::Opencode,
        HookEvent::PostTool,
        &json!({
            "session_id": "oc2",
            "cwd": cwd,
            "tool_name": "apply_patch",
            "args": {
                "patchText": "*** Begin Patch\n*** Update File: src/app.py\n@@\n-RATE = 250\n+RATE = 300\n*** End Patch\n"
            }
        })
        .to_string(),
    )?;
    let md = store.render_topic_markdown(topic)?;
    assert!(md.contains("src/app.py (edits: 1, reads: 1; active edit by opencode:oc2)"));
    Ok(())
}

#[test]
fn hooks_install_shell_escapes_unusual_bin_and_symlink_escape_is_not_hashed()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let proj = tmp.path().join("escape-proj");
    fs::create_dir_all(proj.join(".git"))?;
    fs::create_dir_all(proj.join("src"))?;
    fs::write(proj.join(".git/HEAD"), "ref: refs/heads/main\n")?;

    let tricky_bin = "/tmp/my bin/$HOME/kvar'test";
    connect_harnesses(
        &[Harness::Claude],
        InstallScope::Project,
        Some(&proj),
        tricky_bin,
        ConnectOptions {
            hooks: true,
            mcp: false,
            dry_run: false,
        },
    )?;
    let cfg_val: Value =
        serde_json::from_str(&fs::read_to_string(proj.join(".claude/settings.json"))?)?;
    let cmd = cfg_val["hooks"]["UserPromptSubmit"][0]["hooks"][0]["command"]
        .as_str()
        .unwrap_or("");
    assert_eq!(
        cmd,
        "'/tmp/my bin/$HOME/kvar'\\''test' hook claude user-prompt"
    );

    #[cfg(unix)]
    {
        let outside = tmp.path().join("outside-secret.txt");
        fs::write(&outside, "secret-v1")?;
        let link = proj.join("src/link.txt");
        std::os::unix::fs::symlink(&outside, &link)?;

        let store = TopicStore::open(&tmp.path().join("kvar.db"))?;
        let cwd = proj.to_string_lossy().into_owned();
        handle_hook_event(
            &store,
            Harness::Claude,
            HookEvent::PostTool,
            &json!({
                "session_id": "c1",
                "cwd": cwd,
                "tool_name": "Read",
                "tool_input": { "file_path": link.to_string_lossy() }
            })
            .to_string(),
        )?;
        fs::write(&outside, "secret-v2")?;
        let pre = handle_hook_event(
            &store,
            Harness::Claude,
            HookEvent::PreTool,
            &json!({
                "session_id": "c1",
                "cwd": cwd,
                "tool_name": "Edit",
                "tool_input": { "file_path": link.to_string_lossy() }
            })
            .to_string(),
        )?;
        assert!(pre.is_none());
    }
    Ok(())
}

#[test]
fn connect_registers_mcp_and_doctor_and_disconnect_preserves_existing_servers()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let proj = tmp.path();

    fs::write(
        proj.join(".mcp.json"),
        r#"{"mcpServers":{"brain":{"type":"http","url":"https://brain.example.com/mcp"}}}"#,
    )?;
    fs::create_dir_all(proj.join(".codex"))?;
    fs::write(proj.join(".codex/config.toml"), "model = \"gpt-5\"\n")?;

    connect_harnesses(
        &Harness::all(),
        InstallScope::Project,
        Some(proj),
        "/usr/local/bin/kvar",
        ConnectOptions::default(),
    )?;

    let claude_mcp: Value = serde_json::from_str(&fs::read_to_string(proj.join(".mcp.json"))?)?;
    assert!(claude_mcp["mcpServers"].get("brain").is_some());
    assert_eq!(
        claude_mcp["mcpServers"]["kvar"]["command"],
        "/usr/local/bin/kvar"
    );

    let oc_cfg: Value = serde_json::from_str(&fs::read_to_string(proj.join("opencode.json"))?)?;
    assert_eq!(oc_cfg["mcp"]["servers"]["kvar"]["type"], "local");

    let codex_toml = fs::read_to_string(proj.join(".codex/config.toml"))?;
    assert!(codex_toml.contains(r#"model = "gpt-5""#));
    assert!(codex_toml.contains("[mcp_servers.kvar]"));

    let diag = diagnose_harnesses(InstallScope::Project, Some(proj))?;
    assert!(diag.iter().all(|d| d.hooks_installed && d.mcp_installed));

    disconnect_harnesses(
        &Harness::all(),
        InstallScope::Project,
        Some(proj),
        ConnectOptions::default(),
    )?;

    let claude_after: Value = serde_json::from_str(&fs::read_to_string(proj.join(".mcp.json"))?)?;
    assert!(claude_after["mcpServers"].get("brain").is_some());
    assert!(claude_after["mcpServers"].get("kvar").is_none());

    let codex_after = fs::read_to_string(proj.join(".codex/config.toml"))?;
    assert!(codex_after.contains(r#"model = "gpt-5""#));
    assert!(!codex_after.contains("[mcp_servers.kvar]"));
    Ok(())
}

#[test]
fn accept_and_dismiss_challenges_manage_human_authority_cleanly()
-> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let store = TopicStore::open(&tmp.path().join("kvar.db"))?;
    let topic = "app/main";

    store.upsert_state(&UpsertStateRequest {
        topic,
        kind: "rule",
        key: Some("currency"),
        value: "Store amounts in integer cents.",
        status: "active",
        author_session: "cli",
        harness: "cli",
        cwd: "/",
        authority: StateAuthority::Human,
        reason: Some("Exact math."),
    })?;
    store.upsert_state(&UpsertStateRequest {
        topic,
        kind: "rule",
        key: Some("currency"),
        value: "Store amounts in micro-cents.",
        status: "active",
        author_session: "claude:s1",
        harness: "claude",
        cwd: "/",
        authority: StateAuthority::Agent,
        reason: Some("Sub-cent FX precision."),
    })?;

    let pending = store.list_pending_challenges(Some(topic))?;
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].slot_key, "rule:currency");

    let dismissed = store.dismiss_challenge(topic, "rule:currency")?;
    assert_eq!(dismissed.value, "Store amounts in integer cents.");
    assert_eq!(dismissed.challenge, "");
    assert_eq!(store.list_pending_challenges(Some(topic))?.len(), 0);

    store.upsert_state(&UpsertStateRequest {
        topic,
        kind: "rule",
        key: Some("currency"),
        value: "Store amounts in micro-cents.",
        status: "active",
        author_session: "claude:s1",
        harness: "claude",
        cwd: "/",
        authority: StateAuthority::Agent,
        reason: Some("Sub-cent FX precision."),
    })?;
    let accepted = store.accept_challenge(topic, "rule:currency", "/")?;
    assert_eq!(accepted.value, "Store amounts in micro-cents.");
    assert_eq!(accepted.authority, "human");
    assert_eq!(accepted.reason, "Sub-cent FX precision.");
    assert_eq!(store.list_pending_challenges(Some(topic))?.len(), 0);
    Ok(())
}
