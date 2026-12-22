# kvar

**Local shared working context and belief invalidation across parallel AI coding sessions.**

*(Swedish: "what remains")*

When you run 2–6 coding terminals on the same repository (or related repos) across **Claude Code, OpenCode, Antigravity, Codex, Hermes, OpenClaw, or Cursor**, each session starts blind to decisions made in sibling terminals, late joiners miss business rules discovered earlier, and resumed sessions keep coding against invalidated assumptions.

**`kvar`** keeps only **what remains true** — one tiny Rust binary, one local SQLite WAL file, zero cloud, zero background daemon:

- **Late-entrance briefings:** New sessions get compacted current truth (`STATE`), active siblings (`WORKING` with branch), and crisp turn pointers — never raw transcript replay.
- **Lossless `INVALIDATED` deltas:** Resumed sessions receive explicit `NOW` / `WAS` / `REASON` diffs oldest-first within a bounded budget, advancing their cursor only through what was actually delivered.
- **Human vs. agent authority:** Slots set from your CLI (`kvar set ...`) are marked `human`; agent MCP writes become `CHALLENGE` proposals for you to `kvar accept` or `kvar dismiss`. *(Note: this is a workflow boundary — any agent granted unrestricted shell access can run `kvar` CLI commands.)*
- **Point-of-edit guard (`PreToolUse`):** Silent when clean; blocks once if a sibling recently edited the same file in the same checkout, if on-disk SHA-256 drifted or the file was deleted, or if a rule/decision/goal changed mid-turn.
- **Universal MCP + optional native hooks:**
  - **Any MCP client** (Hermes, OpenClaw, Cursor, Claude Desktop, etc.) gets shared working context via `kvar mcp` (`context_sync`, `context_set`, `context_post`, `context_read`, `context_search`, `context_list`).
  - **Native hooks** (Claude Code, OpenCode v2, Antigravity, Codex) add automatic prompt injection, turn capture, and point-of-edit protection in one command.

---

## Quick Start (10 seconds)

### Prebuilt binary (macOS & Linux — no Rust needed)

```bash
curl -fsSL https://raw.githubusercontent.com/felipealvarenga/kvar/main/install.sh | sh -s -- --connect
```

Or install without auto-connecting first:

```bash
curl -fsSL https://raw.githubusercontent.com/felipealvarenga/kvar/main/install.sh | sh
kvar connect
kvar doctor
```

<details>
<summary>Install from source (requires Rust 1.89+)</summary>

```bash
cargo install --git https://github.com/felipealvarenga/kvar
kvar connect
kvar doctor
```

</details>

`kvar connect` wires both **stdio MCP** and **lifecycle hooks** for every detected local harness (preserving existing configs, symlinks, hook groups, and MCP servers). Pass an explicit target such as `kvar connect codex` to configure a specific harness.

For **Hermes, OpenClaw, Cursor, or any MCP-only client**, point stdio MCP at:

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

Then open two terminals in the same Git repo — `kvar` automatically keys one topic per repository (by canonical Git common dir), so switching branches, rebasing, or using Git worktrees keeps your repo rules intact without colliding unrelated folders that share a name. File edit conflicts stay scoped to the same checkout/worktree path.

---

## Day-to-Day Commands

Every topic command auto-resolves the repository topic for your current directory (pass `-t <topic>` to override):

```bash
# Watch live shared truth, active siblings, and challenges in a corner pane
kvar status --watch

# Pin human-authority slots (goal, rule:<key>, decision:<key>, dead_end:<key>, blocked:<key>)
kvar set rule:paid-invoice "Never mutate settled invoices; emit a credit note instead." -r "Finance compliance"
kvar set decision:rounding "Round prorated refunds up to integer cents."
kvar set goal "Ship annual downgrade proration with 7-day grace window."

# Resolve pending agent challenges in one command
kvar accept rule:paid-invoice
kvar dismiss rule:paid-invoice

# Share one core topic across multiple repos (e.g., client-a + read-only product-core)
kvar bind client-a product-core:ro --dir ~/dev/client-a

# Export compacted Markdown for archiving, or purge stored history when finished
kvar status > ~/notes/annual-downgrade.md
kvar purge
```

---

## MCP Tools

`topic` is optional on every tool and defaults to the repository topic for the server's working directory.

| Tool | Purpose |
|---|---|
| `context_sync` | Compact Markdown snapshot of `STATE`, pending `CHALLENGES`, `WORKING`, recent turns, and optional FTS5 recall |
| `context_set` | Upsert an agent slot (`goal`, `rule:<k>`, `decision:<k>`, `dead_end:<k>`, `blocked:<k>`) or challenge a human slot |
| `context_post` | Publish a note or pasted spec into the topic feed |
| `context_read` | Fetch a full entry body (up to 32 KiB) by `seq` or tail entries after `since_seq` |
| `context_search` | Full-text search (SQLite FTS5) across topic history |
| `context_list` | List active topics and the recommended topic for the current directory |

---

## Security, Privacy & Retention

- **100% local:** Data lives in `$XDG_STATE_HOME/kvar/kvar.db` (`0700` dir / `0600` file). Every prompt and final reply captured by hooks is stored locally until you run `kvar purge`.
- **Secret protection:** Explicit MCP/CLI writes block detected API keys, tokens, inline/JSON credentials, DB URLs, and private keys across values, reasons, slots, notes, and file paths; automatic hook captures redact secrets line-by-line (including PEM blocks) before storing.
- **Race-safe symlink-free drift hashing:** On Unix, files are opened component-by-component beneath the checkout root with `openat` + `O_NOFOLLOW` and hashed with a bounded stream (`unsafe_code = "forbid"`).
- **Fail-open hooks:** Hook invocations run synchronously without a Tokio runtime, use a short lock timeout, and always exit `0` so hook issues never block your coding terminal.

## License

MIT
