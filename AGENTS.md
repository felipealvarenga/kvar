# AGENTS.md

Guidance for coding agents and automated PR reviewers (including Codex) working on `kvar`.

## Architecture

- Single Rust binary + one local SQLite WAL/FTS5 database (`$XDG_STATE_HOME/kvar/kvar.db`). No background daemon, no cloud sync, no HTTP/TLS client crates.
- `main()` is synchronous for CLI and hook commands; Tokio is only instantiated inside `kvar mcp`.
- Topic resolution precedence: `KVAR_TOPICS` env var -> local SQLite `topic_bindings` -> auto topic: `<repo>-<6hex>` keyed by canonical Git common dir, or `<repo>-<6hex>/wt-<name>-<6hex>` in a linked worktree. A linked worktree also reads and writes the main checkout's `rule:*` slots; a binding above its root reaches it only that way (`docs/design/worktree-scopes.md`). Never read repo-committed topic files.

## Review Checklist & Non-Negotiable Invariants

Flag any PR change that weakens these guarantees:

1. **Strict Rust safety:** `unsafe_code = "forbid"`, `unwrap_used = "deny"`, `expect_used = "deny"`, `panic = "deny"`, `clippy::all` + `clippy::pedantic` with `-D warnings`.
2. **Human slot authority:** Agents must never overwrite, downgrade, or clear challenges on a `human` slot. Identical agent replays are no-ops; any differing value or status records a `CHALLENGE` preserving `challenge_status`. An agent-written `rule:*` gains human authority only when its value is one or more whole sentences from the user's last typed message (`src/hooks/user_words.rs`), checked against transcript provenance (`promptSource: typed`, `origin: human`), never against text an agent or hook payload claims the user said.
3. **Lossless bounded delivery:** Bootstrap must never truncate `STATE` or `PROTOCOL`. Deltas must query oldest-first (`ORDER BY seq ASC`) within a global byte budget and advance `last_seen_seq` strictly through actually rendered items.
4. **Pre-edit conflict & drift guard:** Conflicts must stay scoped to the same `checkout_root` with per-path monotonic `edit_version` acknowledgments; reads must not bump edit timestamps/versions; drift hashing must open beneath `checkout_root` without following symlinks (`openat` + `O_NOFOLLOW` on Unix) using bounded streaming SHA-256 and compare-and-set commits.
   The pre-commit guard reuses the same scan and `last_pre_edit_seq` warn-once cursor on shell-tool `git commit` calls: it never hashes files, exits before opening the store for other shell commands and for kvar MCP calls (which only get the session `cwd` filled in, never a permission decision), and its only subprocess is a local read-only `git diff --cached --name-only`.
5. **Fail-open sync hooks:** `kvar hook` must stay synchronous (no Tokio, no network calls), use `HOOK_BUSY_TIMEOUT_MS`, keep `BEGIN IMMEDIATE` write transactions minimal, and always exit `0` (never exit code `2` on unknown events or errors).
6. **Secret protection:** Explicit CLI/MCP writes must reject secrets across all persisted fields (values, reasons, slots, notes, file paths). Automatic hook captures must redact line-by-line (including multiline PEM blocks). Never commit literal secret-like strings in tests; assemble test tokens dynamically at runtime.
7. **Non-destructive config edits:** `kvar connect` / `disconnect` must preserve symlinks (write atomically to symlink target), JSONC comments/trailing commas, user hooks inside shared matcher groups, unmanaged Codex `[mcp_servers.kvar]` tables, and private file modes (`0600`) from file creation.
8. **Explicit updates only:** Never introduce silent background network calls or auto-updates. Network access is strictly opt-in (`kvar update`, or non-blocking 2 s check in `kvar doctor` disableable via `KVAR_NO_UPDATE_CHECK=1`).

## Style & Verification

- Keep solutions minimal ("as simple as possible, but not simpler"). Avoid speculative abstractions, redundant CLI flags, and dead columns/migrations.
- Default to no comments and no inline `#[allow(...)]` suppressions; only allow one-line public/CLI/MCP doc comments or proven external-macro constraints explained in one line.
- Every PR must pass:
  - `cargo fmt --all -- --check`
  - `cargo clippy --all-targets --locked -- -D warnings`
  - `cargo test --locked`
