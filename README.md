# kvar

[![CI](https://github.com/felipealvarenga/kvar/actions/workflows/ci.yml/badge.svg)](https://github.com/felipealvarenga/kvar/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/felipealvarenga/kvar)](https://github.com/felipealvarenga/kvar/releases/latest)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**Local shared working context and belief invalidation across parallel AI coding sessions.**

*(Swedish: "what remains")*

When you run 2–6 coding terminals on the same repository across **Claude Code, OpenCode, Antigravity, Codex, Hermes, OpenClaw, or Cursor**, every session starts blind to decisions made in sibling terminals:

- **Late joiners** miss business rules and edge cases discovered 10 minutes ago in another terminal.
- **Resumed sessions** keep coding against assumptions that another agent already reversed.
- **Parallel edits** overwrite each other's files or edit stale copies after a shell script or human save.

**`kvar`** keeps only **what remains true** — one **~6 MB** Rust binary (statically linked on Linux), one local SQLite WAL file, zero cloud, zero background daemon, **~2.9 ms** warm hook latency.

---

## Install (10 seconds)

### macOS & Linux (no Rust needed)

```bash
curl -fsSL https://raw.githubusercontent.com/felipealvarenga/kvar/main/install.sh | sh -s -- --connect
```

Or install without auto-connecting first (if `~/.local/bin` isn't on your `PATH` yet, add it or run `~/.local/bin/kvar connect`):

```bash
curl -fsSL https://raw.githubusercontent.com/felipealvarenga/kvar/main/install.sh | sh
export PATH="$HOME/.local/bin:$PATH"
kvar connect
kvar doctor
```

<details>
<summary>Install from source (Rust 1.89+)</summary>

```bash
cargo install --git https://github.com/felipealvarenga/kvar
kvar connect
kvar doctor
```

</details>

To upgrade later (verifies SHA-256, swaps atomically, and refreshes hooks):

```bash
kvar update
```

`kvar connect` auto-detects installed harnesses and wires both **stdio MCP** and **lifecycle hooks** cleanly (preserving symlinks, JSONC comments, existing hook groups, and existing MCP servers). Pass a specific harness such as `kvar connect codex` to configure one explicitly.

---

## What It Actually Looks Like

Open two terminals in the same Git repo. No config files, no topic setup.

### 1. Late joiner opens Terminal 2 — briefed automatically
```text
TOPIC billing-a2cf78 (seq 14, 1 sibling)

STATE (current truth; older values are replaced)
- GOAL goal [human, cli #1]: Ship annual downgrade proration with 7-day grace window.
- RULE rule:paid-invoice [human, cli #2]: Never mutate settled invoices; emit a credit note.
  REASON: Finance compliance.
- DECISION decision:rounding [agent, claude:77322b #9]: Round prorated refunds up to integer cents.

WORKING (active siblings, 15m lease)
- claude:77322b [feat/proration] (18s ago): edited billing/proration.rs; read billing/credits.rs

RECENT (2 turns; call context_read for full text)
- #14 [claude:77322b]: Implemented credit note generator and integer-cent rounding. -> context_read("billing-a2cf78", 14)
```

### 2. Terminal 1 reverses a decision — Terminal 2 gets an explicit invalidation diff
```text
DELTA billing-a2cf78 (seq 14 -> 15)

INVALIDATED (supersedes what you saw earlier)
- decision:rounding NOW [agent, claude:77322b #15]: Use banker rounding on FX refunds.
  WAS (#9): Round prorated refunds up to integer cents.
  REASON: Matches Stripe settlement totals across EUR/BRL invoices.
```

### 3. Terminal 2 tries to edit a file Terminal 1 just changed (or modified on disk)
```text
PRE-EDIT GUARD (billing-a2cf78)

CONFLICT (sibling edited same file recently; re-read before editing)
- billing/proration.rs: edited by claude:77322b (12s ago) in this checkout. Re-read billing/proration.rs before editing.
```
Silent when clean; warns once per file version so your agent never loops.

### 4. Terminal 2 runs `git commit` after Terminal 1 changed a rule it never re-synced
```text
PRE-COMMIT GUARD (billing-a2cf78)

INVALIDATED (supersedes what you saw earlier)
- decision:rounding NOW [agent, claude:77322b #15]: Use banker rounding on FX refunds.
  WAS (#9): Round prorated refunds up to integer cents.
  REASON: Matches Stripe settlement totals across EUR/BRL invoices.
```
The first `git commit` attempt is held back with this notice, even if the session only touched `refunds.test.ts` and never wrote again; the retry goes through. It also flags staged or session-edited files a sibling edited more recently. A sibling editing an unrelated `README.md` produces no output at all.

---

## Supported Harnesses

| Harness | Mode | Setup |
|---|---|---|
| **Claude Code** | Native hooks + stdio MCP | `kvar connect` |
| **OpenCode v2** | Native plugin + stdio MCP | `kvar connect` |
| **Antigravity (`agy`)** | Native hooks + stdio MCP | `kvar connect` |
| **Codex** | Native hooks + stdio MCP | `kvar connect` |
| **Hermes, OpenClaw, Cursor, Claude Desktop, any MCP client** | Universal stdio MCP | Point MCP config to `kvar mcp` |

For MCP-only clients, add:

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

> **Note:** Universal MCP clients get shared working context (`context_sync`, `context_set`, `context_post`, `context_read`, `context_search`, `context_list`). Native hooks add automatic prompt briefings, turn capture, and the `PreToolUse` edit and `git commit` guards. Re-run `kvar connect` after upgrading so new hook matchers are installed.

---

## Core Design

```text
  Claude Code / OpenCode / Antigravity / Codex     Hermes / OpenClaw / Cursor / CLI
         (hooks + stdio MCP)                             (stdio MCP / CLI)
                  │                                              │
                  └──────────────────────┬───────────────────────┘
                                         ▼
                                    kvar (~6 MB)
                             Sync CLI/hooks · Stdio MCP
                                         │
                                         ▼
                       $XDG_STATE_HOME/kvar/kvar.db (SQLite WAL + FTS5)
                     Immutable event log · Current-state projection · Per-path edit versions
```

- **Rules belong to the repo, everything else belongs to the worktree:** Each linked Git worktree gets its own goal, decisions, and turns automatically, and sees the `rule:*` slots of the main checkout. To share a decision with every worktree, make it a rule. Topics are keyed by canonical Git directory (`<repo>-<6hex>`, plus `/wt-<name>-<6hex>` in a worktree), so switching branches or rebasing never wipes context and unrelated repos with the same folder name never collide. See [the design](docs/design/worktree-scopes.md).
- **Lossless bounded delivery:** Bootstrap never truncates `STATE` or `PROTOCOL`. Deltas page oldest-first within a global byte budget and advance a session's cursor strictly through delivered entries.
- **Human vs. agent authority:** Slots written from your CLI (`kvar set ...`) and rules you typed in Claude Code are marked `human`. Identical agent replays are no-ops; differing agent proposals become `CHALLENGE` records until you run `kvar accept` or `kvar dismiss`. *(Workflow guard — any agent granted unrestricted shell access can run CLI commands.)*

---

## Day-to-Day Commands

Your agents are briefed automatically and record their own goals and decisions. To set a rule, just say it in chat:

> Never change a settled invoice, emit a credit note instead.

The agent saves your sentence, every worktree gets it, and in Claude Code it becomes *your* rule: agents can propose a change but not overwrite it. That happens only when the saved text is a whole sentence you typed in your last message. Questions, list items, quotes, code, longer pastes and reworded text stay agent rules, which other agents can change. A short one-line paste looks like typing.

A few commands cover the rest:

```bash
# See what your agents know and who is working (add --watch to keep it open)
kvar status

# Set a protected rule yourself (needed for OpenCode, Codex, and agy, where chat rules stay agent rules)
kvar set rule:paid-invoice "Never mutate settled invoices; emit a credit note instead."

# An agent disagrees with something you set: take its version, or keep yours
kvar accept
kvar dismiss
```

`accept` and `dismiss` ask for a name, such as `rule:paid-invoice`, only when several challenges are pending. `kvar set` also takes `goal`, `decision:<k>`, `dead_end:<k>` and `blocked:<k>`.

<details>
<summary>Advanced</summary>

Every command uses the topic for your current directory (pass `-t <topic>` to override):

```bash
# Share one core topic across multiple repos (read-only prevents accidental writes)
kvar bind client-a product-core:ro --dir ~/dev/client-a

# Inspect wiring, resolved topics, and pending challenges
kvar doctor

# Search history, read a full entry, or post a note
kvar search "refund rounding"
kvar read 42
kvar note "Finance signed off on credit notes."

# Export compacted Markdown, or permanently wipe stored history (from the main checkout: its worktrees too)
kvar status > ~/notes/annual-downgrade.md
kvar purge
```

</details>

---

## MCP Tools

`topic` is optional on every tool and defaults to the repository or worktree of the session. `cwd` tells the server where the session works; the Claude Code hook fills it in, and it defaults to the server's working directory.

| Tool | Purpose |
|---|---|
| `context_sync` | Compact Markdown snapshot of `STATE`, `CHALLENGES`, `WORKING`, recent turns, and optional FTS5 recall |
| `context_set` | Upsert an agent slot (`goal`, `rule:<k>`, `decision:<k>`, `dead_end:<k>`, `blocked:<k>`) or challenge a human slot |
| `context_post` | Publish a note or pasted spec into the topic feed |
| `context_read` | Fetch an entry's full body (up to 32 KiB) by `seq`, or tail entries after `since_seq` |
| `context_search` | Full-text search (SQLite FTS5) across topic history |
| `context_list` | List active topics and the recommended topic for the current working directory |

---

## Security, Privacy & Reliability

- **100% local:** Stored in `$XDG_STATE_HOME/kvar/kvar.db` (`0700` dir / `0600` file). Captured prompts and final replies stay local until you run `kvar purge`.
- **Secret protection:** Explicit MCP/CLI writes block API keys, tokens, inline/JSON credentials, DB URLs, and private keys across values, reasons, slots, notes, and file paths. Automatic hook captures redact secrets line-by-line (including PEM blocks) before storing.
- **Race-safe symlink-free drift hashing:** On Unix, files are opened component-by-component beneath the checkout root with `openat` + `O_NOFOLLOW` and hashed with a bounded 4 MiB stream (`#![forbid(unsafe_code)]`).
- **Fail-open hooks:** Hook commands run synchronously with no async runtime startup, a short 1.5 s SQLite lock budget, and always exit `0` so hook errors never block your coding terminal.

## License

MIT
