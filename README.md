# kvar

**Local shared working context and belief invalidation across parallel AI coding sessions.**

*(Swedish: "what remains")*

When you run 2–6 coding terminals on the same feature (or related repos) across **Claude Code, OpenCode, Antigravity, Codex, Hermes, OpenClaw, or Cursor**, each session starts blind to decisions made in sibling terminals, late joiners miss business rules discovered earlier, and resumed sessions keep coding against invalidated assumptions.

**`kvar`** keeps only **what remains true** — one tiny Rust binary, one local SQLite WAL file, zero cloud, ~7ms warm hook latency:

- **Late-entrance briefings:** New sessions get compacted current truth (`STATE`), `HOT_FILES`, active siblings (`WORKING`), and crisp turn pointers — never raw transcript replay.
- **Targeted `INVALIDATED` deltas:** Resumed sessions receive explicit `NOW` / `WAS` / `REASON` diffs whenever a sibling reverses a rule or decision.
- **Human vs. agent authority:** Rules and decisions you set via CLI (`kvar rule ...`) cannot be overwritten by agents — agent writes become `CHALLENGE` proposals for you to `kvar accept` or `kvar dismiss`.
- **Point-of-edit guard (`PreToolUse`):** Silent when clean; blocks once if a sibling recently edited the same file, if on-disk SHA-256 drifted (even via `Bash` or a human save), or if a high-severity rule changed mid-turn.
- **Universal MCP + optional auto-hooks:** Works in **any** MCP client (Hermes, OpenClaw, Cursor, Claude Desktop) via `kvar mcp`, and adds zero-effort automatic hooks for Claude Code, OpenCode v2, Antigravity, and Codex in one command.

---

## Quick Start (30 seconds)

```bash
cargo install --path .
kvar connect
kvar doctor
```

`kvar connect` wires both **stdio MCP** and **lifecycle hooks** cleanly (preserving all existing configs and MCP servers).

For **Hermes, OpenClaw, Cursor, or any MCP-only agent**, point stdio MCP at:

```json
{
  "mcpServers": {
    "kvar": {
      "command": "kvar",
      "args": ["mcp"]
    }
  }
}
```

Then just open two terminals in the same Git repo — `kvar` auto-resolves `<repo>/<branch>` with zero setup.

---

## Day-to-Day Commands

Every command auto-resolves the topic for your current Git repo/branch (pass `-t <topic>` to override):

```bash
# Watch live shared truth, active sessions, and challenges in a corner pane
kvar status --watch

# Pin human-authority rules & decisions (agents can challenge, only humans replace)
kvar rule paid-invoice "Never mutate settled invoices; emit a credit note instead." -r "Finance compliance"
kvar decision rounding "Round prorated refunds up to integer cents."
kvar goal "Ship annual downgrade proration with 7-day grace window."

# Resolve pending agent challenges in one command
kvar accept rule:paid-invoice
kvar dismiss rule:paid-invoice

# Share one core topic across multiple repos (e.g., client-a + read-only product-core)
kvar bind client-a product-core:ro --dir ~/dev/client-a

# Archive finished working context into Markdown (or pipe into your long-term wiki like braind)
kvar export --out ~/vault/Projects/annual-downgrade.md --close
```

---

## MCP Tools

| Tool | Purpose |
|---|---|
| `context_sync` | Get compacted `STATE`, `CHALLENGES`, `HOT_FILES`, `WORKING`, recent turns, and optional FTS5 recall |
| `context_set` | Upsert an agent slot (`goal`, `rule`, `decision`, `dead_end`, `blocked`) or challenge a human slot |
| `context_post` | Publish a note or pasted spec into the topic feed |
| `context_read` | Fetch full unabridged body by `seq` or tail entries after `since_seq` |
| `context_search` | Full-text search (SQLite FTS5) across topic history |
| `context_list` | List active (or closed) topics |

---

## Security & Local Privacy

- **100% local:** Data lives in `$XDG_STATE_HOME/kvar/kvar.db` (`0700` dir / `0600` file).
- **Secret protection:** Explicit MCP/CLI writes block detected API keys, tokens, DB URLs, and private keys; automatic hook captures redact secrets line-by-line (including PEM blocks) before storing.
- **Symlink-safe drift hashing:** File hashes never follow symlinks outside the repository root.
- **Fail-open hooks:** Hook errors never break or stall your coding terminal.

## License

MIT
