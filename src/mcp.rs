use std::sync::Arc;

use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{CallToolResult, ContentBlock, Implementation, ServerCapabilities, ServerConfig};
use rmcp::{ServerHandler, ServiceExt, tool, tool_handler, tool_router};
use schemars::JsonSchema;
use serde::Deserialize;

use crate::topics::{
    FileTouch, PublishTurnRequest, StateAuthority, TopicStore, UpsertStateRequest,
};

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ContextSetArgs {
    /// Topic name (e.g. "my-repo/feat-auth" or "product-core").
    pub topic: String,
    /// Slot kind: `goal` | `rule` | `decision` | `dead_end` | `blocked` (or `question` | `note`).
    pub kind: String,
    /// Stable slot key within kind (required unless kind is "goal"), e.g. "paid-invoice".
    pub key: Option<String>,
    /// Concise current truth (1 short active-voice sentence, 20 words max). Supersedes agent slots or challenges human slots.
    pub value: String,
    /// Slot lifecycle status: active (default), resolved, or superseded.
    pub status: Option<String>,
    /// Short reason or evidence when reversing an existing slot or challenging a human slot.
    pub reason: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ContextPostArgs {
    /// Topic name to publish into.
    pub topic: String,
    /// Short summary of what was discovered or changed.
    pub summary: String,
    /// Optional unabridged body (e.g. pasted spec or detailed reasoning), retrievable via `context_read`.
    pub body: Option<String>,
    /// Optional list of relevant file paths touched or mapped.
    pub files: Option<Vec<String>>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ContextReadArgs {
    /// Topic name.
    pub topic: String,
    /// Exact sequence number to fetch with its full unabridged body.
    pub seq: Option<i64>,
    /// Fetch compact entries after this sequence number when `seq` is omitted.
    pub since_seq: Option<i64>,
    /// Maximum entries returned for `since_seq` queries (1-50, default 20).
    pub limit: Option<usize>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ContextSearchArgs {
    /// Keywords to search across topic history (FTS5).
    pub query: String,
    /// Optional topic filter; omit to search across all topics.
    pub topic: Option<String>,
    /// Maximum hits (1-25, default 10).
    pub limit: Option<usize>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ContextSyncArgs {
    /// Topic name to sync (e.g. "my-repo/main").
    pub topic: String,
    /// Optional task prompt or question used to recall matching historical turns via FTS5.
    pub query: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ContextListArgs {
    /// Include closed topics as well as active ones.
    pub include_closed: Option<bool>,
}

#[derive(Clone)]
pub struct KvarServer {
    topics: Arc<TopicStore>,
    read_only: bool,
    tool_router: ToolRouter<Self>,
}

#[tool_router]
impl KvarServer {
    pub fn new(topics: Arc<TopicStore>, read_only: bool) -> Self {
        let mut tool_router = Self::tool_router();
        if read_only {
            tool_router.remove_route("context_set");
            tool_router.remove_route("context_post");
        }
        Self {
            topics,
            read_only,
            tool_router,
        }
    }

    #[tool(
        description = "Sync with a live shared topic: returns current compacted state slots, pending challenges, hot codebase files, active sibling sessions, recent turns, and optional prompt-matched recall."
    )]
    async fn context_sync(
        &self,
        Parameters(args): Parameters<ContextSyncArgs>,
    ) -> Result<CallToolResult, rmcp::ErrorData> {
        let store = Arc::clone(&self.topics);
        let res = tokio::task::spawn_blocking(move || {
            store.bootstrap_snapshot(&args.topic, args.query.as_deref())
        })
        .await
        .map_err(|e| rmcp::ErrorData::internal_error(format!("task failed: {e}"), None))?;

        match res {
            Ok(packet) => json_tool_result(&packet),
            Err(err) => Ok(CallToolResult::error(vec![ContentBlock::text(
                err.to_string(),
            )])),
        }
    }

    #[tool(
        description = "Upsert a compacted state slot (goal, rule, decision, dead_end, blocked) on a live shared topic. Write one short active-voice sentence (20 words max, condition first, exact file paths). Pass `reason` when reversing a slot or challenging a human slot. Blocks secrets."
    )]
    async fn context_set(
        &self,
        Parameters(args): Parameters<ContextSetArgs>,
    ) -> Result<CallToolResult, rmcp::ErrorData> {
        if self.read_only {
            return Ok(CallToolResult::error(vec![ContentBlock::text(
                "kvar MCP server is running in read-only mode",
            )]));
        }
        let store = Arc::clone(&self.topics);
        let status = args.status.unwrap_or_else(|| "active".to_string());
        let res = tokio::task::spawn_blocking(move || {
            store.upsert_state(&UpsertStateRequest {
                topic: &args.topic,
                kind: &args.kind,
                key: args.key.as_deref(),
                value: &args.value,
                status: &status,
                author_session: "stdio",
                harness: "mcp",
                cwd: "",
                authority: StateAuthority::Agent,
                reason: args.reason.as_deref(),
            })
        })
        .await
        .map_err(|e| rmcp::ErrorData::internal_error(format!("task failed: {e}"), None))?;

        match res {
            Ok(slot) => json_tool_result(&slot),
            Err(err) => Ok(CallToolResult::error(vec![ContentBlock::text(
                err.to_string(),
            )])),
        }
    }

    #[tool(
        description = "Publish an update or detailed context note into a live shared topic feed. Sibling sessions receive the compact summary on their next turn and can fetch the full body via `context_read`. Blocks secrets."
    )]
    async fn context_post(
        &self,
        Parameters(args): Parameters<ContextPostArgs>,
    ) -> Result<CallToolResult, rmcp::ErrorData> {
        if self.read_only {
            return Ok(CallToolResult::error(vec![ContentBlock::text(
                "kvar MCP server is running in read-only mode",
            )]));
        }
        let store = Arc::clone(&self.topics);
        let files: Vec<FileTouch> = args
            .files
            .unwrap_or_default()
            .into_iter()
            .map(|p| FileTouch {
                path: p,
                op: "read".to_string(),
            })
            .collect();
        let body = args.body.unwrap_or_else(|| args.summary.clone());
        let res = tokio::task::spawn_blocking(move || {
            store.publish_turn(&PublishTurnRequest {
                topic: &args.topic,
                session_id: "stdio",
                harness: "mcp",
                cwd: "",
                kind: "note",
                prompt: &args.summary,
                assistant_text: &body,
                files: &files,
                reject_secrets: true,
            })
        })
        .await
        .map_err(|e| rmcp::ErrorData::internal_error(format!("task failed: {e}"), None))?;

        match res {
            Ok(Some(entry)) => json_tool_result(&entry),
            Ok(None) => json_tool_result(&serde_json::json!({ "status": "deduplicated_or_empty" })),
            Err(err) => Ok(CallToolResult::error(vec![ContentBlock::text(
                err.to_string(),
            )])),
        }
    }

    #[tool(
        description = "Read a full unabridged topic entry by `seq`, or fetch compact entries after `since_seq`."
    )]
    async fn context_read(
        &self,
        Parameters(args): Parameters<ContextReadArgs>,
    ) -> Result<CallToolResult, rmcp::ErrorData> {
        let store = Arc::clone(&self.topics);
        let res = tokio::task::spawn_blocking(move || {
            if let Some(seq) = args.seq {
                store
                    .read_entry(&args.topic, seq)
                    .map(|e| serde_json::json!(e))
            } else {
                let since = args.since_seq.unwrap_or(0);
                let limit = args.limit.unwrap_or(20);
                store
                    .read_since(&args.topic, since, limit)
                    .map(|entries| serde_json::json!({ "topic": args.topic, "entries": entries }))
            }
        })
        .await
        .map_err(|e| rmcp::ErrorData::internal_error(format!("task failed: {e}"), None))?;

        match res {
            Ok(val) => json_tool_result(&val),
            Err(err) => Ok(CallToolResult::error(vec![ContentBlock::text(
                err.to_string(),
            )])),
        }
    }

    #[tool(
        description = "Search historical turns and state updates across live shared topics using SQLite FTS5."
    )]
    async fn context_search(
        &self,
        Parameters(args): Parameters<ContextSearchArgs>,
    ) -> Result<CallToolResult, rmcp::ErrorData> {
        let store = Arc::clone(&self.topics);
        let limit = args.limit.unwrap_or(10);
        let res = tokio::task::spawn_blocking(move || {
            store.search_entries(args.topic.as_deref(), &args.query, limit)
        })
        .await
        .map_err(|e| rmcp::ErrorData::internal_error(format!("task failed: {e}"), None))?;

        match res {
            Ok(hits) => json_tool_result(&serde_json::json!({ "hits": hits })),
            Err(err) => Ok(CallToolResult::error(vec![ContentBlock::text(
                err.to_string(),
            )])),
        }
    }

    #[tool(
        description = "List live shared context topics with sequence counts and active sessions."
    )]
    async fn context_list(
        &self,
        Parameters(args): Parameters<ContextListArgs>,
    ) -> Result<CallToolResult, rmcp::ErrorData> {
        let store = Arc::clone(&self.topics);
        let include_closed = args.include_closed.unwrap_or(false);
        let res = tokio::task::spawn_blocking(move || store.list_topics(include_closed))
            .await
            .map_err(|e| rmcp::ErrorData::internal_error(format!("task failed: {e}"), None))?;

        match res {
            Ok(topics) => json_tool_result(&serde_json::json!({ "topics": topics })),
            Err(err) => Ok(CallToolResult::error(vec![ContentBlock::text(
                err.to_string(),
            )])),
        }
    }
}

// rmcp::tool_handler macro generates an async trait method without `.await`.
#[allow(clippy::unused_async_trait_impl)]
#[tool_handler(router = self.tool_router)]
impl ServerHandler for KvarServer {
    fn get_info(&self) -> ServerConfig {
        let instructions = String::from(
            "You are connected to kvar (local shared working context across parallel AI sessions). \
             If you did not receive an injected context packet, call `context_list` and `context_sync(topic)` before starting work. \
             Call `context_set` for goal, rule, decision, dead_end, or blocked changes, and pass `reason` when reversing a slot. \
             Follow ASD-STE100 style: one short active-voice sentence (20 words max), conditions first, exact file paths or symbols. \
             Human-set slots cannot be overwritten by agents; `context_set` records a challenge for human review. \
             Call `context_read(topic, seq)` for full turn text and `context_search(query)` for older turns.",
        );
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new("kvar", env!("CARGO_PKG_VERSION")))
            .with_instructions(instructions)
    }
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
    let server = KvarServer::new(topics, read_only);
    let running = server.serve(rmcp::transport::stdio()).await?;
    running.waiting().await?;
    Ok(())
}
