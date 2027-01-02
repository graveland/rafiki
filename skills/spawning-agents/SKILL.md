---
name: spawning-agents
description: Use before an agent_spawn call that forks another agent's history (fork_from, from_tag), pins standing rules, picks executors or a workspace mode, sets notify, pre-fills files, or needs its own git worktree. Covers what each of those fields does and the mistakes that cost work.
---

# Spawning one agent

The `agent_spawn` tool covers a plain spawn: a prompt that stands alone, a
`preset`, a budget. This skill covers the fields it only names. To run several
agents, read `coordinating-agents`; for `sandbox`, `sandboxed-execution`.

## Forking: `fork_from` and `from_tag`

A fork starts with another agent's conversation already in its history. Use it
when the worker needs what that agent has read and decided, which a prompt
would have to repeat. Do not use it for an independent review: a fork inherits
the reasoning it is meant to check.

- `fork_from: {child_id}` takes yourself or an agent beneath you, closed ones
  included. `from_tag` takes the name of a tagged turn (`agent_tag` creates one,
  `agent_tags` lists them). Set one of the two, never both.
- **The fork starts after the source's last completed turn**, a reply with no
  tool call in it. When you fork yourself, the turn you are in is not included:
  put anything you learned in it into `prompt`.
- A `cursor` names an earlier completed turn, as `agent_view` prints it
  (`m:<ordinal>`). A message that calls a tool is refused.
- The fork runs as `kind: fundi`, whatever the source was, so a `claude` preset
  conflicts with it.
- The whole inherited history is input on every call the fork makes. Forking a
  long conversation costs more than a prompt and a `prefill` list.
- With `fork_from` and no `append_system_prompt`, the fork takes the source's.
  A `from_tag` fork takes none.

## Files: `prefill`

Each entry is a string: a path, a path with a line range (`CLAUDE.md:1-60`), or
a glob. Relative paths resolve against the new agent's `cwd`.

- A fundi agent gets the contents in its history before its first turn. It does
  not need the `read` tool.
- A claude agent gets the list in its system prompt and reads the files itself,
  so it sees them as they are at that moment.
- The total is capped at 60% of the model's context window.
- Give every worker of a wave the same list, so they share the cached prefix.

## Rules that must last: `pins` and `append_system_prompt`

Both end up in the system prompt. Text in `prompt` can be summarised away when
the agent compacts; these are not.

- `pins`: at most 32, each with a `why` and exactly one of `text` or `memory`
  (the path of a memory the agent can read). Use them for a rule one worker must
  never lose: a directory it may not touch, a command it must not run.
- `append_system_prompt`: text shared by a whole wave. It must be identical for
  every worker, or each one pays for its own prompt cache.

## Where it runs: `executor`, `executors`, `workspace`

- Name one machine with `executor` unless the work needs several. An agent with
  more than one must name one on every file and shell call.
- Omitting both gives it your home executor. A top-level caller's default is
  every executor.
- `workspace: "pinned"` limits it to machines declared permanent, `"ephemeral"`
  to machines declared disposable. When a pinned machine disconnects, the agent
  keeps running, its calls there fail until the machine is back, and uncommitted
  work may be gone. When an ephemeral one is lost, the agent moves to another
  machine of its set.
- **Neither mode gives the agent its own checkout.** Two agents on one machine
  share its files.

## Its own checkout: a git worktree

```
git worktree add -b <branch> <repo>/.worktrees/<name> <base>
agent_spawn(cwd: "<repo>/.worktrees/<name>", ...)
```

`cwd` alone does not keep the agent there. File tools can write into the
worktree while shell commands run and commit in the main checkout. So put this
block in the prompt of every agent that needs isolation:

- Start **every** shell command with `cd <absolute worktree path> &&`.
- Use absolute paths under the worktree for every read, write and edit.
- Before the first edit, run `pwd`, `git rev-parse --show-toplevel` and
  `git branch --show-current`. Report **BLOCKED** on any mismatch; do not work
  around it.
- Before committing, check again. The commit output must name the worktree's
  branch.

Then check from outside: diff in the worktree instead of trusting the report.

**A worktree holds code and nothing else.** Plans, ledgers, briefs and reports
live in the main checkout at absolute paths, because the worktree is deleted
when its work merges.

## When it wakes you: `notify`

- `all` (default): every finished turn, plus a periodic ping. Right for a short
  worker whose result you act on.
- `result`: a recorded `agent_result`, a question, an error, its own budget cap,
  or its exit. Right for a coordinator or anything long-running. Its prompt must
  tell it to end with `agent_result`, or you hear nothing when it finishes.
- Under both, a turn that ends while a background job or a subagent of the
  agent is still working does not wake you.
- `notify` is not inherited: a worker under a quiet coordinator wakes that
  coordinator as usual.
