# Worktree scopes

Status: implemented

## Problem

Up to v0.1.3, every worktree of a repo shared one topic. That topic had one `goal`, one set of decisions, and one feed of turns. Two unrelated features in two worktrees overwrote each other's goal and briefed each other with irrelevant decisions.

The only answer was `kvar bind <topic> --dir <worktree>`. The user had to know it existed and run it before the contexts mixed. It also hid the repo's rules from that worktree.

## The rule users learn

> Rules belong to the repo. Everything else belongs to the worktree.

| Data | Visible to |
|---|---|
| `rule:*` | Every worktree of the repo |
| `goal`, `decision:*`, `blocked:*`, `dead_end:*`, notes, turns | Sessions in the same worktree |
| File conflicts and drift | Sessions in the same checkout (unchanged) |

There is no setup, no new command and no schema change. To share a decision with every worktree, make it a rule.

The main checkout works as before, with or without bindings.

## Design

### Topics

The repo topic (`bags-4ef3a5`) stays the topic of the main checkout, with its history.

A linked worktree gets its own topic: `bags-4ef3a5/wt-<name>-<6hex>`.

- A checkout is linked when its git dir differs from its common dir. Submodules and separate git dirs are not linked.
- `<name>` is the slug of the directory under `.git/worktrees/`, cut to 32 characters. The repo slug is cut to 64, so the topic stays under the 120-character limit.
- `<6hex>` hashes the canonical git dir and the modification time of its `commondir` file, which Git writes once. Tested: it survives `worktree move`, `repair`, commits and branch switches, and it changes when a worktree is removed and recreated with the same name. This is best effort: a restore that changes timestamps starts a new topic.

### Subscriptions

A linked worktree sees its own work, plus the rules the main checkout sees.

| Situation | Subscriptions |
|---|---|
| `KVAR_TOPICS` set | Exactly those topics (isolation) |
| Main checkout, or outside a repo | Unchanged: its bindings, else the repo topic |
| Linked worktree | Its own topic, then every topic of the main checkout as rules only |
| Linked worktree with its own binding | Its bound topics, then every topic of the main checkout as rules only |

The main checkout is the parent of the common `.git` directory. In a bare repo not named `.git`, it is the Git directory itself, so its worktrees use the repo topic for rules unless a binding covers that directory. The result does not depend on where the worktree is on disk.

A worktree's own binding is one set at or below its root. A binding on a parent directory reaches it only through the main checkout, as rules. It cannot merge the worktrees nested under it, such as `.claude/worktrees/*`. A topic that appears twice keeps its full entry, and is `ro` if either checkout binds it `ro`.

`TopicSubscription` gains a `view`: `All` or `Rules`. It is computed, never stored. The existing `mode` keeps its meaning, so a topic bound `ro` in the main checkout is still `ro` in every worktree.

### Default target

One resolver takes the slot kind and returns the topic. `set`, `accept`, `dismiss` and the MCP tools all use it.

- In a linked worktree, `rule:*` goes to the main checkout's first `rw` topic. Everything else goes to the worktree's first `rw` topic.
- Everywhere else, every slot goes to the first `rw` topic.

So rules have one home per repo, and an agent that changes a human rule from a worktree creates a challenge instead of a second rule.

An explicit topic wins, except that a rule sent to a `wt-` topic goes to the rule home. `view` limits default routing and reads. Only `mode` limits writes. Automatic turns and file touches go only to `rw` topics with the `All` view.

### Reading

With no explicit topic, `kvar status` and `context_sync` render every subscription, not only the first. Otherwise MCP-only clients in a worktree would lose the repo's rules. `kvar status --json` keeps its shape: the first topic, with the rules of the other visible topics added to `state`.

The `Rules` view loads active `rule` slots and their pending challenges. Deltas and guards see only `rule:*` entries, so a changed rule still holds back the next commit in every worktree. Its "more updates" line omits the `context_read` hint, which would return unfiltered entries. The rest arrives on the next prompt. Rules are delivered before the worktree's own updates, so a busy feed cannot crowd them out of the budget.

`context_search` without a topic stays global, as documented. Each hit names its topic.

### Cursor

A session can visit both the main checkout (all entries) and a worktree (rules only). One shared cursor would skip the main checkout's decisions.

The rules view writes its progress to `topic_sessions` under `<topic>#rules`. `normalize_topic` strips `#`, so no real topic collides. It reads the higher value of the `<topic>` and `<topic>#rules` rows, for `last_seen_seq`, `last_pre_edit_seq` and `bootstrapped`.

The `All` view reads only its own row. If a session reaches the main checkout for the first time after a worktree, it gets the normal bootstrap plus any rule changed or resolved since its `#rules` cursor. Without that, a resolved rule would vanish silently, because a bootstrap lists only active slots.

- Entering a worktree does not repeat or block on rules already seen in the main checkout.
- Returning to the main checkout may repeat a rule already seen in a worktree. It never loses one.

### MCP working directory

The MCP server keeps the directory where the harness started. In Claude Code the session can move: after `cd`, after entering a worktree, and in subagents with their own worktree. An unqualified `context_set goal` would then land in the wrong topic.

The tools `context_set`, `context_post`, `context_sync`, `context_read` and `context_list` take an optional `cwd`. The server resolves subscriptions, default target and permissions from it. Claude's pre-tool hook fills it in with the session's directory by returning `updatedInput`. The agent does nothing and no call is blocked.

- The hook returns no `permissionDecision`, so Claude still asks for permission as usual.
- It matches `mcp__kvar__*` only, runs before the store opens, and prints nothing if it cannot read the payload.
- A directory with no topic of its own, such as `/tmp`, falls back to the server's directory.

Checked in live sessions on 2026-12-23:

| Harness | Session directory after `cd` into a worktree | Needs the hook |
|---|---|---|
| Claude Code 2.1.357 | Moves, also for subagents in their own worktree | Yes |
| OpenCode 2.6.7 | Stays where it started, same as its MCP server | No |
| agy 1.6.3 | Stays where it started, same as its MCP server | No |
| Codex 0.180.0 | Not checked | Unknown |

In OpenCode and agy, a session belongs to the directory it started in. Start it inside the worktree.

### Purge

With no explicit topic, `kvar purge` removes the first topic that is `rw` with the `All` view, and fails if there is none. It must never fall through to the main checkout's topic from a worktree. When that is the repo topic, purged from the main checkout, it also removes the repo's `wt-` topics, so it still clears every worktree. An explicit `-t` removes exactly that topic. Both remove the matching `#rules` rows.

## Upgrade

No data migration. `kvar update` refreshes the hooks; anyone who installs another way re-runs `kvar connect`.

Existing goals and decisions stay in the repo topic, which the main checkout keeps showing. Linked worktrees keep the rules and start without a goal or decisions. In a bare-repo layout every checkout is linked, so old entries are reachable only with `-t`. The release note says so.

## Tradeoffs

- Two worktrees on one feature stop sharing decisions. Bind both to one topic, or use a rule. A missing decision is easier to notice than a wrong one from unrelated work.
- Sessions in other worktrees leave the `WORKING` list.
- Reviewers in their own worktree stop receiving the builder's decisions. This is a benefit.
- A rule set in a feature-bound worktree reaches the whole repo, not only that feature.

## Not included

- Branch scopes. Switching branches must not lose context.
- A list of other worktrees in the briefing. `context_list` shows them.
- Automatic cleanup of deleted worktrees' topics. They are never resolved again.
- Separate cursors for subagents. A subagent shares its parent's session id, so one can use up a warning meant for the other. It needs its own change.
- `git -C <other worktree> commit`. The guard already checks the session's directory instead.

## Alternatives considered

A separate `<repo>/rules` topic would remove the `Rules` view and the second cursor. It needs a data migration, splits the briefing for single-checkout users, and loses rules written by older kvar processes that are still running.

Blocking a misdirected call and telling the agent the right topic also works, but it costs a retry and needs rules for what counts as misdirected.
