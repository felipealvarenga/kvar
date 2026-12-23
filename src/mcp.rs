use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{CallToolResult, ContentBlock, Implementation, ServerCapabilities, ServerConfig};
use rmcp::{ServerHandler, ServiceExt, tool, tool_handler, tool_router};
use schemars::JsonSchema;
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::topics::{
    FileTouch, PublishTurnRequest, StateAuthority, TopicError, TopicStore, UpsertStateRequest,
};

#[derive(Debug, Deserialize, JsonSchema)]
struct ContextSetArgs {
    /// Slot id: `goal`, `rule:<key>`, `decision:<key>`, `dead_end:<key>`, or `blocked:<key>`.
    slot: String,
    /// Concise current truth (1 short active-voice sentence, 20 words max).
    value: String,
    /// Optional topic name (defaults to the session's repo or worktree).
    topic: Option<String>,
    /// Slot lifecycle status: `active` (default) or `resolved`.
    status: Option<String>,
    /// Short reason or evidence when reversing a slot or challenging a human slot.
    reason: Option<String>,
    /// Directory the session works in. Hooks fill this in; omit it to use the server's directory.
    cwd: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
struct ContextPostArgs {
    /// Short summary of what was discovered or changed.
    summary: String,
    /// Optional topic name (defaults to the session's repo or worktree).
    topic: Option<String>,
    /// Optional detailed body (capped at 32 KiB), retrievable via `context_read`.
    body: Option<String>,
    /// Optional list of relevant file paths touched or mapped.
    files: Option<Vec<String>>,
    /// Directory the session works in. Hooks fill this in; omit it to use the server's directory.
    cwd: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
struct ContextReadArgs {
    /// Optional topic name (defaults to the session's repo or worktree).
    topic: Option<String>,
    /// Exact sequence number to fetch with its full body.
    seq: Option<i64>,
    /// Fetch compact entries after this sequence number when `seq` is omitted.
    since_seq: Option<i64>,
    /// Maximum entries returned for `since_seq` queries (1-50, default 20).
    limit: Option<usize>,
    /// Directory the session works in. Hooks fill this in; omit it to use the server's directory.
    cwd: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
struct ContextSearchArgs {
    /// Keywords to search across topic history (SQLite FTS5).
    query: String,
    /// Optional topic filter; omit to search across all topics.
    topic: Option<String>,
    /// Maximum hits (1-25, default 10).
    limit: Option<usize>,
}

#[derive(Debug, Deserialize, JsonSchema)]
struct ContextSyncArgs {
    /// Optional topic name (defaults to the session's repo or worktree).
    topic: Option<String>,
    /// Optional task prompt or question used to recall matching historical turns via FTS5.
    query: Option<String>,
    /// Directory the session works in. Hooks fill this in; omit it to use the server's directory.
    cwd: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
struct ContextListArgs {
    /// Include closed topics as well as active ones.
    include_closed: Option<bool>,
    /// Directory the session works in. Hooks fill this in; omit it to use the server's directory.
    cwd: Option<String>,
}

#[derive(Clone)]
pub struct KvarServer {
    topics: Arc<TopicStore>,
    session_id: String,
    read_only: bool,
    tool_router: ToolRouter<Self>,
}

#[tool_router]
impl KvarServer {
    pub fn new(topics: Arc<TopicStore>, read_only: bool) -> Self {
        let mut router = Self::tool_router();
        if read_only {
            router.remove_route("context_set");
            router.remove_route("context_post");
        }
        Self {
            topics,
            session_id: generate_mcp_session_id(),
            read_only,
            tool_router: router,
        }
    }

    async fn run_store<T, F>(&self, op: F) -> Result<T, rmcp::ErrorData>
    where
        T: Send + 'static,
        F: FnOnce(&TopicStore) -> Result<T, TopicError> + Send + 'static,
    {
        let store = Arc::clone(&self.topics);
        tokio::task::spawn_blocking(move || op(&store))
            .await
            .map_err(|e| rmcp::ErrorData::internal_error(format!("join error: {e}"), None))?
            .map_err(|e| rmcp::ErrorData::invalid_params(e.to_string(), None))
    }

    #[tool(
        name = "context_sync",
        description = "Sync with a live shared topic: returns compact Markdown with current state slots, pending challenges, active siblings, recent turns, and optional FTS5 recall."
    )]
    async fn context_sync(
        &self,
        Parameters(args): Parameters<ContextSyncArgs>,
    ) -> Result<CallToolResult, rmcp::ErrorData> {
        let markdown = self
            .run_store(move |store| {
                if let Some(topic) = args.topic.filter(|t| !t.trim().is_empty()) {
                    return store.render_topic_markdown(&topic, args.query.as_deref());
                }
                let cwd = session_dir(store, args.cwd)?;
                store
                    .render_visible_markdown(&cwd, args.query.as_deref())?
                    .ok_or_else(no_inferred_topic)
            })
            .await?;
        Ok(CallToolResult::success(vec![ContentBlock::text(markdown)]))
    }

    #[tool(
        name = "context_set",
        description = "Upsert a compacted state slot (`goal`, `rule:<key>`, `decision:<key>`, `dead_end:<key>`, `blocked:<key>`). Write one short active-voice sentence (20 words max). When the user states a lasting rule, save their whole sentence exactly as typed; kvar protects it as theirs if they typed it, not if they pasted it. In a linked Git worktree, `rule:` slots are shared by the whole repo and all other slots stay in that worktree. Pass `reason` when reversing a slot or challenging a human slot. Blocks secrets."
    )]
    async fn context_set(
        &self,
        Parameters(args): Parameters<ContextSetArgs>,
    ) -> Result<CallToolResult, rmcp::ErrorData> {
        let session_id = self.session_id.clone();
        let outcome = self
            .run_store(move |store| {
                let cwd = session_dir(store, args.cwd)?;
                let topic = store
                    .resolve_write_topic(&cwd, args.topic.as_deref(), Some(&args.slot))?
                    .ok_or_else(no_inferred_topic)?;
                let status = args.status.unwrap_or_else(|| "active".to_string());
                store.write_state(&UpsertStateRequest {
                    topic: &topic,
                    slot: &args.slot,
                    value: &args.value,
                    status: &status,
                    author_session: &session_id,
                    harness: "mcp",
                    cwd: &cwd.to_string_lossy(),
                    authority: StateAuthority::Agent,
                    reason: args.reason.as_deref(),
                })
            })
            .await?;
        // `seq` is a write receipt: hooks stamp the calling session as the author of that entry.
        let seq = outcome.created_seq();
        let slot = outcome.into_slot();
        json_tool_result(&json!({
            "topic": slot.topic,
            "seq": seq,
            "slot": slot,
        }))
    }

    #[tool(
        name = "context_post",
        description = "Publish a note or detailed update into a live shared topic feed. Siblings receive the summary on their next turn and can fetch the body via `context_read`. Blocks secrets."
    )]
    async fn context_post(
        &self,
        Parameters(args): Parameters<ContextPostArgs>,
    ) -> Result<CallToolResult, rmcp::ErrorData> {
        let session_id = self.session_id.clone();
        let entry = self
            .run_store(move |store| {
                let cwd = session_dir(store, args.cwd)?;
                let topic = store
                    .resolve_write_topic(&cwd, args.topic.as_deref(), None)?
                    .ok_or_else(no_inferred_topic)?;
                let files: Vec<FileTouch> = args
                    .files
                    .unwrap_or_default()
                    .into_iter()
                    .map(|p| FileTouch {
                        path: p,
                        op: "read".to_string(),
                    })
                    .collect();
                let body = args.body.unwrap_or_default();
                store.publish_turn(&PublishTurnRequest {
                    topic: &topic,
                    session_id: &session_id,
                    harness: "mcp",
                    cwd: &cwd.to_string_lossy(),
                    kind: "note",
                    summary: &args.summary,
                    prompt: "",
                    body: &body,
                    files: &files,
                    explicit: true,
                    event_id: "",
                })
            })
            .await?;
        json_tool_result(&entry)
    }

    #[tool(
        name = "context_read",
        description = "Read a topic entry's full body by `seq`, or fetch compact entries after `since_seq`."
    )]
    async fn context_read(
        &self,
        Parameters(args): Parameters<ContextReadArgs>,
    ) -> Result<CallToolResult, rmcp::ErrorData> {
        let val = self
            .run_store(move |store| {
                let topic = resolve_mcp_topic(store, args.topic, args.cwd)?;
                if let Some(seq) = args.seq {
                    let entry = store.read_entry(&topic, seq)?;
                    Ok(json!(entry))
                } else {
                    let entries = store.read_since(
                        &topic,
                        args.since_seq.unwrap_or(0),
                        args.limit.unwrap_or(20),
                    )?;
                    Ok(json!({ "topic": topic, "entries": entries }))
                }
            })
            .await?;
        json_tool_result(&val)
    }

    #[tool(
        name = "context_search",
        description = "Search historical turns and active state across live shared topics using SQLite FTS5."
    )]
    async fn context_search(
        &self,
        Parameters(args): Parameters<ContextSearchArgs>,
    ) -> Result<CallToolResult, rmcp::ErrorData> {
        let hits = self
            .run_store(move |store| {
                store.search_entries(args.topic.as_deref(), &args.query, args.limit.unwrap_or(10))
            })
            .await?;
        json_tool_result(&json!({ "hits": hits }))
    }

    #[tool(
        name = "context_list",
        description = "List live shared context topics with sequence counts, active state counts, and the recommended topic for this working directory."
    )]
    async fn context_list(
        &self,
        Parameters(args): Parameters<ContextListArgs>,
    ) -> Result<CallToolResult, rmcp::ErrorData> {
        let val = self
            .run_store(move |store| {
                let topics = store.list_topics(args.include_closed.unwrap_or(false))?;
                let cwd = session_dir(store, args.cwd)?;
                let current_topics = store.resolve_topics_for_cwd(&cwd)?;
                Ok(json!({
                    "current_dir_topics": current_topics,
                    "topics": topics,
                }))
            })
            .await?;
        json_tool_result(&val)
    }
}

// rmcp::tool_handler macro generates an async trait method without `.await`.
#[allow(clippy::unused_async_trait_impl)]
#[tool_handler(router = self.tool_router)]
impl ServerHandler for KvarServer {
    fn get_info(&self) -> ServerConfig {
        let instructions = if self.read_only {
            String::from(
                "You are connected to kvar in read-only mode (local shared working context across parallel AI sessions). \
                 Call `context_sync` to read current state and active siblings (topic defaults to the current repo). \
                 Call `context_read(seq, topic?)` for full entry text and `context_search(query, topic?)` for older turns.",
            )
        } else {
            String::from(
                "You are connected to kvar (local shared working context across parallel AI sessions). \
                 If you did not receive an injected context packet, call `context_sync` before starting work (topic defaults to the current repo). \
                 Call `context_set(slot, value, reason?)` for goal, rule:<k>, decision:<k>, dead_end:<k>, or blocked:<k> changes. \
                 Write one short active-voice sentence (20 words max), conditions first, exact file paths or symbols. \
                 When the user states a lasting rule, save their whole sentence as `rule:<k>` exactly as typed; kvar protects it as theirs if they typed it, not if they pasted it. \
                 Human-set slots cannot be overwritten by agents; `context_set` records a challenge for human review. \
                 Call `context_read(seq, topic?)` for full text and `context_search(query, topic?)` for older turns.",
            )
        };
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new("kvar", env!("CARGO_PKG_VERSION")))
            .with_instructions(instructions)
    }
}

fn resolve_mcp_topic(
    store: &TopicStore,
    explicit: Option<String>,
    cwd: Option<String>,
) -> Result<String, TopicError> {
    if let Some(t) = explicit
        && !t.trim().is_empty()
    {
        return Ok(t);
    }
    let cwd = session_dir(store, cwd)?;
    let subs = store.resolve_topics_for_cwd(&cwd)?;
    subs.into_iter()
        .next()
        .map(|s| s.topic)
        .ok_or_else(no_inferred_topic)
}

/// The session's directory, or the server's when the session's has no topic of its own.
fn session_dir(store: &TopicStore, cwd: Option<String>) -> Result<PathBuf, TopicError> {
    if let Some(dir) = cwd.map(PathBuf::from).filter(|d| d.is_absolute())
        && !store.resolve_topics_for_cwd(&dir)?.is_empty()
    {
        return Ok(dir);
    }
    Ok(current_dir_path())
}

fn no_inferred_topic() -> TopicError {
    TopicError::InvalidTopic(
        "could not infer topic from working directory; pass `topic` explicitly or run `kvar bind <topic>`"
            .into(),
    )
}

fn current_dir_path() -> PathBuf {
    std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
}

fn generate_mcp_session_id() -> String {
    if let Ok(explicit) = std::env::var("KVAR_SESSION_ID")
        && !explicit.trim().is_empty()
    {
        return format!("mcp:{}", explicit.trim());
    }
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let mut hasher = Sha256::new();
    hasher.update(std::process::id().to_le_bytes());
    hasher.update(nanos.to_le_bytes());
    let hex = hex::encode(hasher.finalize());
    format!("mcp:{}", &hex[..8])
}

fn json_tool_result<T: serde::Serialize>(val: &T) -> Result<CallToolResult, rmcp::ErrorData> {
    let text = serde_json::to_string_pretty(val)
        .map_err(|e| rmcp::ErrorData::internal_error(format!("json encode failed: {e}"), None))?;
    Ok(CallToolResult::success(vec![ContentBlock::text(text)]))
}

pub async fn serve_stdio(
    topics: Arc<TopicStore>,
    read_only: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let service = KvarServer::new(topics, read_only)
        .serve(rmcp::transport::stdio())
        .await?;
    service.waiting().await?;
    Ok(())
}
