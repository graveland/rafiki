# Executors, daraja and sandboxes

## Daraja

An ordinary `rafiki create --kind claude` routes through daraja automatically
whenever the daemon has an executor pool configured and one of its executors
declares `claude` in `--launch` — no operator action needed. A daraja-routed
claude child is proxied through the daemon (capture, cost accounting, routing
visibility) while still billing the user's own Claude subscription by default
(`--passthrough-auth auto|on|off`, mirroring `rafiki claude --passthrough-auth`).

`--launch` takes the child protocol the executor will host: `claude` (implying
the skill corpus sync) or `script` (implying the owner's pymodule corpus sync
and repo refreshes, so script children can resolve their pymodules from
that machine's synced cache). They are independent opt-ins; an executor that
declares neither hosts nothing.

`rafiki daraja launch` is the manual entry point — useful for debugging the
launch path without a full spawn. It resolves an executor matching the
selector and supporting claude, mints a one-shot ticket, and waits for the
daraja to reverse-dial back before returning the child id:

```
rafiki daraja launch --cwd <dir> --model <provider/model> [--executor <selector>] [--resume <session-id>]
```

See `docs/reference/control-protocol.md` for the three Connect RPCs behind
this (`DarajaLaunch`, `DarajaSend`, `DarajaWatch`).

## Executor

RPCs to a busy executor wait on its existing connection instead of opening
another. Each connection admits up to 250 calls; long-lived streams occupy
capacity too. A queued call can still be canceled or hit its own deadline.

**`rafiki create` defaults to a workspace that can serve the kind you asked
for.** For `fundi` that's your own machine: the client starts an in-process
executor and points the spawn at it, so `read`/`write`/`bash` run where your
files are. A kind that must be *launched* (`claude`) can't use that
throwaway executor, so with nothing explicit on the command line it's
resolved across every live, admitted executor that declares the kind —
asking you when ambiguous. `--no-local-executor` turns the local offer off;
`--executor <machine-or-id>` / `--executor-selector <labels>` target one.

There are two kinds of executor:

- **Durable** — enrolled with `rafiki executor enroll`, created outright with
  `rafiki executor create`, or installed on another machine over ssh with
  `rafiki executor install` ("Installing an executor over ssh" below). Has a
  database row with operator-written labels, admission, isolation, and
  workspace mode; lives until deleted.
  Naming one is two steps on two machines — name the machine where it will
  run, then mint the enrollment token wherever the operator is:

  ```sh
  rafiki executor name laptop                 # on the machine the executor runs on
  rafiki executor enroll --name laptop         # wherever the operator is; carry the token over
  ```
- **Transient** — started automatically by `rafiki create`/`rafiki attach`.
  No database row, authenticated by a one-shot ticket over the already
  authenticated control connection; dies when that connection closes.

If a durable executor already covers this machine and user, the client uses
that instead of starting its own, so an agent keeps working after you detach.

**Without an executor, an agent has no workspace tools at all** —
`read`/`write`/`edit`/`Glob`/`Grep`/`ls`/`bash`/`lsp_*` simply aren't
registered, never silently running against the daemon's own filesystem. What
remains is the daemon tier: web fetch/search, the task ledger, skills, and the
agent-control verbs. MCP servers are the exception that either tier can serve: a central
`mcp.json` entry runs on the daemon by default and on an executor when it says
`via_executor`; a user definition with no executor connects from the daemon,
and one naming an executor runs there (see "MCP servers on an executor").

```bash
go build -o bin/rafiki ./cmd/rafiki
rafiki executor serve --connect-socket "$XDG_RUNTIME_DIR/rafiki/executor.sock" \
  --enroll-token <token> --root "$PWD"
```

**Flags:** `--connect host:port` (remote reverse-dial) / `--connect-socket`
(local reverse-dial) — one is required; `--root` (working directory root,
default cwd); `--concurrency` (default 6); `--proxy name=base_url`
(repeatable — forward an HTTP endpoint only this machine can reach; an LLM
endpoint for "The executor relay" below, or an MCP one, see "MCP servers on an
executor"); `--mcp-command name=argv…` (repeatable — host an MCP server process
by NAME, its argv never leaving this machine); `--mcp-declared-only` (refuse
user MCP definitions sent by the daemon, leaving only `--mcp-command` and
`--proxy`); `--launch kind` (repeatable — opt this machine into
hosting a launched child kind, e.g. `claude`); `--lsp-config` / `--no-lsp`
(language servers auto-detect from `PATH` by default; a configured-but-absent
server just drops its `lsp_*` tools rather than advertising broken ones).

**Instances.** `-P/--profile` on an executor verb names an executor
*instance*, not a daemon. Only the **data and cache** directories are
namespaced: for any name but `default` they become
`<dir>/rafiki/profiles/<name>`, which is where the credential, this machine's
executor name and the caches the pymodule sync prunes live. The config, state
and runtime directories stay shared — that is where the daemon's sockets and
the client's own preferences live — so what differs inside them is the FILE
NAME: `executor-<name>.env`, `executor-overrides-<name>.env` and
`executor-<name>.log`, with the unit `rafiki-executor-<name>` and the launchd
label `dev.graveland.rafiki-executor-<name>`. `default` keeps every unprefixed
path and unit name, so nothing migrates, and two instances on one OS user are
two independent services with two credentials. The instance comes from the
DECLARED value — `-P/--profile`, else a non-empty `$RAFIKI_PROFILE`, else
`default` — never from the `current-profile` pointer, so `rafiki profile use`
cannot move an executor's state or change which service gets installed,
stopped or restarted: `rafiki -P work executor setup` installs
`rafiki-executor-work`, and `rafiki -P work service refresh` restarts it.
`rafiki create` reads this machine's executor name from the same declared
instance (so the name it reports and the unit `executor setup` installs
agree), and `service status|stop|…`, `executor name` and `rafiki upgrade`
follow it too — `rafiki -P work upgrade` refreshes the `work` unit and a bare
`rafiki upgrade` refreshes `default`. A declared name that cannot be an
instance name (it must be a single path component of letters, digits, `-`, `_`
and `.`) is FATAL for the verbs that change this machine's executor state —
`executor serve`, `executor setup`, `executor service install|uninstall|start|stop|restart`,
`executor name <name>`, `setup` and `upgrade` — because falling back would
retarget the act at the `default` instance. Everywhere else (the read-only
`executor service status|logs|tail`, `create`, `executor install`) it warns once
on stderr and uses `default`.

**Skills sync is off for a non-default instance unless that instance has its
own `CLAUDE_CONFIG_DIR`.** Every instance writes the same `~/.claude/skills`,
so a second one would rewrite one corpus under the first one's children: the
implied forms (`--launch claude`, `RAFIKI_EXECUTOR_SKILLS_SYNC`) are silently
switched off, and an explicit `--skills-sync=true` without a
`CLAUDE_CONFIG_DIR` is refused with the variable that fixes it.

### What an agent can address

Every agent has an **executor set**: a list of executor ids, or `all` (every
enabled executor you own, resolved at call time). Workspace tools reach only
the executors in it.

- **Choosing it.** A spawner picks the set with `executor` (one machine name or
  id) or `executors` (several, or `["all"]`), always from its own set. A name
  outside the spawner's set is refused, and `all` is available only to an agent
  whose own set is `all`. Omitted, the child gets its spawner's home executor
  (or a copy of the spawner's set when that home cannot launch the child's
  kind). A top-level spawn (CLI, cockpit, MCP client) defaults to `all`, and
  the session executor default (`rafiki create` without flags) only picks where
  the child is placed: the child's set is still `all`. That is a limit, not
  an oversight: a selector that matches a session executor under an `all`
  spawner stores `all`, so a user who wants a finite set names it with
  `executors`. A session executor ends with its terminal, so its id is never
  stored in any set: a worker spawned with no executor from a child homed on it
  gets `all` (or its spawner's set without the session executor, and a refusal
  when nothing durable is left). Under a spawner whose set is finite, a
  selector that matches a session executor stores only the durable matches and
  the child's home is chosen within them. Installed executors are
  never a lazy home. Spawn resolution counts enrolled executors that are
  offline, so naming one that is not connected still succeeds. Enroll,
  disable, enable and removal notices to `all` agents reach only the agents
  whose labels the executor's own `Admits` selector accepts.
  `rafiki create --executors a,b` (comma-separated or repeated; exclusive with
  `--executor-selector` and with `-i`) names a set, and the Python SDK's
  `spawn(executors=[...])` does the same.
- **Children that predate executor sets.** A child row with no stored set is
  interpreted at read time (`childstore.ResolveSetSpec`), with no backfill and
  nothing frozen at load. With no stored selector its set is `all`, exactly
  what an unselected child could reach before; with a stored selector the
  selector is still resolved dynamically, as before.
- **One member, no argument; more, name one.** Whether a call may omit the
  `executor` argument is decided from the child's declared set, not from how
  many executors are connected. A set with exactly one member needs no
  argument. A set with two or more members, or `all`, always requires one,
  even when only one of them is live: a command never lands on a machine
  because an argument was forgotten.
- **A selector picks placement.** `executor` given a label selector
  (`os=linux`) is matched at spawn against the spawner's set, and every
  matching member that is connected or installed over ssh is frozen into the
  child's set (an enrolled executor that is merely offline is not, so a selector
  never freezes stale rows). A selector that matches
  nothing in the spawner's set refuses the spawn. The frozen set is what the
  child may address, and the selector never grants an executor the spawner
  could not address. A selector still places within the set: it is matched
  again when an executor is chosen for the child and when the child resumes, but
  only ever among the members of that set. When `executors` is given it decides the set and the selector is not
  used.
- **`Admits` is read against the child.** An executor's `Admits` selector is
  evaluated against the CHILD's labels, both when the set is fixed and on every
  call, so an executor that excludes a child cannot be put in its set.
- **A sandboxed child addresses its own sandbox and nothing else.**
- **A resumed child keeps the set stored on its row.** Neither a changed preset
  nor a shrunk parent set alters it, and a spawner's set shrinking later changes
  no descendant. The operator can also replace a running agent's set with
  `rafiki settings <agent> --executors ...` or `e` in the cockpit; only the
  operator may do so (a child credential is refused).
- **No daemon-local fallback for a bounded child.** When no executor can launch
  a `claude` or `script` child, the daemon would fork it on its own host; that
  is refused for any child whose set is not `all`.

The set changes while the agent runs, and each change reaches a live agent as an
`executor` notice (`<rafiki-event source="executor">`):

- **Install** (`executor_install`, including a reinstall) adds the executor to
  the installer's set; the notice says that workspace tools now require
  `executor` once the set has more than one member. An installer whose set is
  `all` changes nothing and is told like any other `all` agent.
- **Uninstall, delete, or removing a sandbox** removes the id from the set of
  every non-closed holder. Live holders get a notice; exited ones are updated
  silently, so a resume does not bring the dead id back.
- **Enrolling or installing an executor yourself** notifies every live `all`
  agent whose labels the executor admits. Their set already includes it.
- **Disabling or re-enabling** an executor changes no set (admission excludes a
  disabled executor, and enabling restores it); live `all` agents are told. The
  state change and its notice are serialised per executor, so two disables
  produce one notice and a notice never contradicts the final state.
- **Operator edit (`rafiki settings --executors`, the cockpit's `e`).** The
  operator may replace one child's stored set with an explicit list of machine
  names or ids, or `all`; an empty list is refused, and the set may not drop the
  child's home executor. A legacy selector row is converted to an explicit set
  and its selector cleared. Only this child changes: descendants keep their own
  stored sets. A live child is steered with one `EXECUTOR SET CHANGED` notice
  (an `executor` notice) naming the added, removed and resulting executors;
  removing an executor stops no job already running there, the child simply
  cannot address it afterwards. A notify or secret edit rides the same
  operator-only verb; a secret change gets its own `SECRET SET CHANGED` notice
  (see `docs/guide/secrets.md`). An exited child's edit applies on resume
  without a notice.

A set change is written to the child's row as the `executor_set` column alone,
never as a whole-row write, so a late write cannot reopen a closed child or
overwrite a newer status. Every wait on the store or on another operation about
the same executor has a deadline: a stuck store costs a skipped or unordered
notice, never a hung install, uninstall, enable or disable.

`Admits` on an executor is evaluated against the labels the child's row carries,
the same at spawn and afterwards: your own labels, the owner, and the
`rafiki/*` labels the daemon writes before the process starts (`rafiki/kind`,
`rafiki/cwd`, `rafiki/parent`, and so on). Labels that exist only after the
process does (`rafiki/pid`, the workspace binding labels) are not part of
admission.

Within one owner, executors are not isolated from each other: an agent with a
shell on one of your machines can usually reach the others with your own
credentials. The executor set prevents mistakes, not access. `Admits` on an
executor steers which children it serves, also not a security boundary. The
only isolation is a sandbox that carries none of your credentials; rafiki does
not yet verify that a sandbox carries none (see "Sandboxes" below), so do not
give one your SSH agent, `~/.ssh` or cloud credentials if it is meant to
isolate.

This replaces the earlier model in which a selector (and the launch host)
confined a child and its descendants. A selector is no longer a fence: for
steering use `Admits` plus child labels, and for isolation use a sandbox.

### Installing an executor over ssh

If one of your executors can `ssh X`, an executor can be put on X with one
command — no binary to carry, no token to paste, no route from the daemon to
the machine:

```sh
rafiki executor install ublk-s2 --root /srv/work
rafiki executor uninstall ublk-s2
```

`<target>` is an ssh destination (`host` or `user@host`). The ssh is run by one
of YOUR executors — `--via <machine|id>`, defaulting to this machine's executor
name — with THAT machine's ssh config, so `ProxyJump`, `User`, keys, host-key
policy and `Include` all come from there. There is no host-key flag and no
`--force`: if ssh refuses (host key, auth), the error carries ssh's own message
verbatim, and you fix it on the `--via` machine.

**`--mode` picks how the installed executor reaches the daemon**, and the choice
is made once, at install, then stored:

- **`direct`** — what `auto` picks when the target can reach the daemon: a
  detached process on the target that dials the daemon itself, over TLS, with a
  credential minted for that launch.
- **`tunnel`**: the launcher relays the executor's stdio over its own ssh
  session, so the target dials nothing at all.
- **`auto`** (the default) probes the target from ITS side — the address probed
  is the launcher's own `--connect`, so it asks the right question — and picks
  `direct` only on a clean answer. **Force `tunnel` when the target cannot dial
  the daemon**: a cloud VM with no route back, a launcher that dials the daemon
  over a unix socket (it has no address to hand over, and its probe says so), or
  a network you would rather not open. A `direct` executor verifies the daemon
  against the target's **system roots** — a self-signed daemon certificate is not
  an installable option, so the probe answers `no` and `auto` relays. Forcing
  `direct` onto a target that fails the probe is refused with the probe's own
  words, which name `--mode tunnel` as the way forward.

**What survives what.** A launcher that sleeps, restarts or disconnects no
longer takes a `direct` executor down: once started it is on its own. A
target reboot or VM reset does kill it, and the next call that names the
executor relaunches it lazily with a fresh ticket — which still needs the
launcher, in both modes, because the launcher is what runs the ssh. A `tunnel`
executor lives exactly as long as that session, so a sleeping launcher takes it
with it. Both modes check for the daemon's current binary on the target and
stage it before launch if it is missing. A relaunch uses the stored mode without
testing reachability; reinstall to recheck the route and pick a different mode.

**After `rafiki upgrade`.** When an eligible launcher connects, rafikid checks
its down installed executors in the background. It attempts to bring one back
on its own if the target does not already have the new build. If the target
already has that build, the executor stays down until a call needs it. Live
executors are never restarted: an executor that stays connected across a
same-epoch upgrade keeps its old binary until its next relaunch. See **last
launch** in `rafiki executor list` for the most recent attempt by this daemon,
including staging or launch failures.

- `--name` is the new executor's machine name (default: the destination's host
  part). `--root` defaults to the target's home directory, `--label k=v` is
  repeatable, and `--admits` takes the usual executor-side selector.
- The installed or relaunched executor starts with **exactly this daemon's version** — the daemon is the
  epoch authority, so it ships its own binary. Source order: an operator build
  at `$RAFIKI_EXECUTOR_BINARIES/<goos>-<goarch>/rafiki`, else the signed GitHub
  release for the daemon's own tag, verified against the embedded trusted keys
  before the archive is fetched. An untagged (dev) daemon with no override
  refuses, naming the `go build` that fills the directory.
- **Reinstalling the same name reuses the executor** (same row, same id, so a
  pinned `executor: <name>` keeps working) and ignores the new labels/root;
  change those with `rafiki executor label`. An install proceeds only onto a
  target that is empty for its namespace or that carries this executor's own
  install; clearing someone else's is the one `ssh <target> rm -f …` command
  the refusal spells out.
- Only a NATIVE executor can be a launcher: a container-isolated executor is
  refused. Whether a machine can ssh anywhere is a matter of its keys and
  firewall, not an executor setting.
- A down installed executor **restarts on its next use** — lazily, on the first
  workspace call that names it, which carries a note saying it was restarted.
  The restart goes through the launcher, so a launcher that is offline is why a
  RELAUNCH fails; an executor that is already running is unaffected in `direct`
  mode.
- **The remote executor keeps a log at `<data dir>/executor.log` on the target**
  (rotated to `executor.log.1` at 4 MiB), and that is where a `direct` launch's
  failure is read from: when the executor does not connect in time, the error
  carries the tail of that file rather than an empty relay. `--mode direct` also
  leaves `<data dir>/executor.pid`, `executor.lock` and `executor.cred` beside
  it, all under the target's data dir for the instance.
- `rafiki executor list` shows where each executor came from in its `VIA`
  column, and `-j`/`-J` carry each installed row's `install_mode` and
  `last_launch` (the daemon's outcome for the most recent launch — kept in
  memory, so empty after a daemon restart until it launches again). `uninstall`
  ends the ssh session, removes the target's install marker (only when it holds
  this install's id), and deletes the row; for a `direct` executor it also stops
  the detached process first, and when that stop cannot be CONFIRMED it leaves
  the marker, the credential and the pid file in place and says so — a removed
  marker beside an orphan credential is what makes a later install fail with
  nothing to explain it. The target keeps the shared binary cache, so installing
  there again pushes nothing. An executor that was
  *enrolled* rather than installed is refused here — use `rafiki executor
  delete`.
- **Uninstalling while the launcher is unreachable still works**: the row is
  deleted and the recipe tombstoned, and a `direct` executor left running on the
  target stops itself on its next reconnect — its credential now names a deleted
  row, and the daemon answers 401. The leftover install marker is named by the
  next install's clobber guard, with the command that clears it.
- Agents get the same pair as `executor_install` / `executor_uninstall` on both
  the fundi and the MCP face, bound to the calling agent, so a coordinator can
  provision a worker's machine. A child may install only through a launcher in
  its own executor set, and may uninstall only what it or an ancestor
  installed. A successful install adds the executor to the installer's set
  ("What an agent can address" above); the uninstall rule is the only thing
  the installer record decides, never what a child can reach.
- `executor_list` is the read that goes with that pair, on both faces: each
  executor in the caller's own set, with whether it is connected right now, when
  it last joined the pool and when it was last seen, its roots, the child kinds
  it can launch, its labels and annotations, and, for an installed one, the
  launcher and ssh destination it came from, the transport it was installed
  with (`direct`/`tunnel`) and the daemon's last launch outcome. It takes no
  arguments and is scoped by the daemon. A **child** sees the executors in its
  own set (all of its owner's for `all`), never its owner's wider fleet: the
  borrowed identity Connect's `userOnly` `ListExecutors` refuses a child. A
  **human** sees the executors it owns, what `rafiki executor list` shows that
  credential, except that an admin's extra view of the unowned rows is not
  included, because this is the read half of the install pair and install
  authority is owner-scoped. A down executor is not necessarily broken: an
  installed one restarts on its next use while its launcher is reachable, and a
  disabled one never connects.

On the target the launcher starts one of two commands. `--mode direct` runs
`rafiki executor serve --connect <the launcher's own address> -P <instance>
[--root <root>] --install-id <id> --ticket-stdin --detach`: it takes the
instance lock, reads the one-shot ticket as the FIRST LINE of stdin (never argv
— `ps` on the target is world-readable), re-execs itself detached with its
output appended to `<data dir>/executor.log`, and prints `started pid=<n>` — or
`running pid=<n>` when an executor is already there, in which case no ticket is
spent. `--mode tunnel` runs `rafiki executor serve --stdio -P <instance>
[--root <root>] --install-id <id>` and relays its stdio, so stdout there carries
only the protocol. Either way `<data dir>/installed-executor` names the install
— written once a request has been served for a relayed executor, and once its
credential is on disk for a direct one — which is what marks the target as this
install's. The target's login shell must be **POSIX sh** — a csh or fish login
shell fails opaquely. Wire detail: `docs/reference/executor-protocol.md` →
"Installing over ssh".

For ordinary reverse-dial `executor serve`, `--launch` is opt-in: no flags
means no hosted children. Repeat it for both `claude` and `script`; other
values are refused. An executor hosting Claude acquires the instance flock
before sweeping its Claude launch evidence and serving Admin; a second Claude
executor using that instance is refused. Without Claude, foreground serve does
not open the lock or sweep launch evidence. In particular, the sandbox's
`--launch script` command with an injected credential needs no writable data
directory at startup (its work root still needs to be writable). This does not
change the detached install handshake above or the stdio transport.

**OpenBSD** archives carry `rafiki` and `rafikid` (not `rafiki-hooks`).
`pkg/embedpg` has no OpenBSD build, so `rafikid` there needs an external
PostgreSQL DSN, never `RAFIKI_DB=embedded`. `rafiki service`, `rafiki upgrade`
and `scripts/install.sh` do not support OpenBSD: unpack the archive by hand and
run the daemon under your own supervisor. An executor can still be put on an
OpenBSD host over ssh.

No certificate is involved for a local socket. **Socket permissions are the
only access control**: the socket is `0600` when published, and
the daemon refuses a second executor on a path already served by a live one.
Anyone who can open the socket gets arbitrary `bash` and filesystem access
inside `--root`.

**Executor owner labels follow the enrolling connection.** A machine enrolled
while its profile carries no token is labelled `owner=<the daemon's OS user>`.
Once the profile has a token, its verbs authenticate as that token's username,
and a spawn selecting `owner=<username>` will not match the machine enrolled
under the OS-user label — admission refuses the spawn. Re-enroll from the
authenticated profile (or relabel `owner=`) so the two agree.

**The executor's environment.** launchd/systemd --user don't inherit a login
shell, so `executor service install` captures the installing shell's
environment into `<config dir>/executor.env` (0600) at install time — a
few classes are skipped (rafiki's own `RAFIKI_*`/provider keys, `PATH`, and
per-session residue: `PWD`/`TERM*`/`DIRENV_*`, `SSH_*` other than
`SSH_AUTH_SOCK` — `SSH_CLIENT` makes bash source `~/.bashrc` in every tool
shell — an enclosing Claude Code session's `CLAUDE_CODE_*`/`ANTHROPIC_*`
routing, and zsh/zplug/starship interactive state). A second,
hand-maintained file, `<config dir>/executor-overrides.env`, sets variables
**unconditionally** — needed for anything the service manager itself seeds
wrong, like launchd's per-session `SSH_AUTH_SOCK`. See `.env.example` and
`RAFIKI_EXECUTOR_ENV_FILE`/`RAFIKI_EXECUTOR_OVERRIDES_FILE`.

**Background execution** is the immediate win over plain `bash`: a long-running
`bash` call is PROMOTED to a background job instead of being killed at its
timeout, so work is not lost to a timeout. An agent can also start a job
explicitly and get a handle immediately:

| Tool | Purpose |
|---|---|
| `bash_start` | start a command in the background, return a handle immediately |
| `bash_output` | read everything the job has printed; reports running/exited and exit code |
| `bash_kill` | stop the job and its whole process group |

Completion is **pushed, not polled** — the executor pushes every job's
lifecycle over one `WatchJobs` stream per connection, and the daemon injects a
fragment into the child's next turn when a job exits, through the same
coalescing path subagent settlements use. An exit is acked only AFTER the
fragment is handed to the event buffer, which persists it to the inbox, and an
unacked exit is replayed on the next subscribe, so a daemon crash does not lose
it — a graceful stop, by contrast, tears the job down and acks it. Output is
written to a file on the executor with a per-workspace byte budget
(`--job-output-budget-mb`, default 256 MB, drop-oldest-finished-first) and
**no time-based expiry** — a turn can end and resume hours later, so a job's
output lives until its workspace is released, not until a wall-clock window
elapses. See `docs/reference/executor-protocol.md` for the full wire protocol.

### The executor relay

A provider in `providers.toml` can be reached through an executor's own
localhost instead of the daemon dialing it directly — for a local inference
server (vmlx, Ollama, …) the daemon usually can't reach:

```toml
[providers.vmlx]
kind = "anthropic"
base_url = "http://localhost:8005"

[providers.vmlx.via_executor]
selector = "role=workstation"   # which executor(s)
proxy = "vmlx"                  # matches a --proxy name on that executor
```

The executor side is the allowlist (`rafiki executor serve --proxy
vmlx=http://localhost:8005` declares exactly what it forwards to); a request
naming an undeclared name never reaches the network. A `via_executor`
provider with no matching executor is a hard failure on every spawn, never a
silent direct dial (which would have the daemon reach its own localhost
instead). The relay carries request headers over the executor's connection,
so a keyed provider's credential transits whatever machine relays it — treat
`via_executor` like any other tool call an executor already runs on your
behalf.

**Which executors may relay.** For a provider and for a central MCP entry
alike, an agent uses only its owner's own executors and unowned ones, its
owner's first and then by lowest id. A user's MCP definition is stricter: it
runs only on an executor owned by that same user, never an unowned one. An
executor owned by another user is never used, even when it is the only match.
An agent with no owner can use unowned executors only, so an older agent whose
row records no owner cannot reach an MCP server on an owned executor. A
sandbox never relays, because the agent that creates one chooses what it
advertises.

To serve one local model or MCP server to every user, enroll that executor
unowned: run `rafiki executor enroll` or `rafiki executor create` over the
daemon's local socket with a profile that has no token. Its `owner` label still
shows your OS username, but the executor belongs to no user and **every** user's
agents may relay through it for central entries and providers; a user MCP
definition still needs an executor that user owns.

When nothing usable is found and a matching executor belongs to another user, the
daemon log says so. The warning the agent carries does not name it.

### MCP servers on an executor

A provider is one thing a `via_executor` entry can name; an MCP server is the
other, and for the same reason: a stdio MCP server that reads
`~/.config/hesabu/config.yaml` exists only on the operator's laptop, and the
cluster's daemon has no route to it.

There are two ways a server reaches an executor.

**User definitions (the normal case).** A user writes a definition with
`rafiki mcp add` naming their own executor and either a command (`argv`) or a
complete URL; the daemon sends the argv or URL to that executor when the agent
connects. An executor accepts that by default. `rafiki executor serve
--mcp-declared-only` turns it off, leaving only the names its command line
declares:

```bash
rafiki executor serve --connect ... --root ... \
  --mcp-command 'hesabu=/Users/you/go/bin/hesabu mcp --stdio'
```

The value is whitespace-separated argv, with a backslash escaping a space, a
backslash or a quote. **No shell is involved**: a glob or `$(…)` in an argument
is literal text, which is what makes a declaration an allowlist rather than a
promise. A definition's argv is executed the same way (never through a shell),
under the executor's `--root` with the executor's environment minus rafiki-owned
names (`RAFIKI_*`, `FUNDI_*`, `PI_CONTROLLER_*`, the provider keys and the
database credentials), plus the definition's own `env`.

**Central `via_executor` entries.** The cluster's `mcp.json` can still name a
server by a name the executor's operator declared, and the argv stays on the
executor:

```json
{
  "mcpServers": {
    "hesabu":   { "via_executor": { "selector": "name=greyshift", "command": "hesabu" } },
    "codescan": { "via_executor": { "selector": "name=greyshift", "proxy":   "codescan" } }
  }
}
```

`command` names a `--mcp-command` on the executor (stdio); `proxy` names a
`--proxy` on it (an HTTP MCP endpoint) — exactly one of the two, and neither
`command`/`args`/`env`/`url` at the entry's own level. A malformed entry is
refused at LOAD time, by name; a malformed global file or one bad entry in it
is a warning, not a refused spawn.

**Resolution and failures.** A central `via_executor` entry resolves its
executor when the server dials, against the executors live then; a user
definition names its executor at write time and is checked at dial time (live,
owned by the child's owner, not a sandbox, advertising `mcp_definitions`). A
child's MCP server cannot hop machines mid-life. An unreachable server never
blocks a spawn:

| Situation | What you get |
|---|---|
| Selector matches no live executor | server left out with a spawn warning; tools appear after a rebuild once an executor matches |
| Executor live, name not declared | same warning, telling you to start it with `--mcp-command name=…` |
| Executor live, name declared, more than one matches | the owner's own executor wins over an unowned one, then the lowest executor ID, deterministically |
| The only match belongs to another user | never used; the server is treated as having no executor |
| A user definition's executor is offline, not owned by its owner, a sandbox, or does not accept definitions | the definition is unavailable; a call names the reason, and the spawn still starts |
| The server dies mid-session | the CALL fails with its exit status and stderr tail, and is **not** retried; the next call redials |
| The daemon disconnects, or the child is killed | the executor kills the process group (SIGTERM, then SIGKILL) |
| The hosted process forks a helper and exits | the leftover group is swept too; nothing outlives the stream |

A user definition runs only on an executor owned by the same user (never an
unowned one); a central entry or provider relay may use the owner's own
executors or an unowned one. An executor owned by another user is never used,
and never a sandbox. To serve one central MCP server to every user, enroll that
executor unowned.

The hosted process runs in the executor's `--root` directory under the
executor's own environment — never the daemon's, plus a definition's own `env`
when it has one.

A crash-looping server (3 failures inside 60 s) is refused for a minute with its
last stderr, so ten children retrying at once cannot spin a shared laptop.
Kills the executor performed itself are not failures: ending a stream is how a
child shuts down normally, and three of those in a minute must not quarantine a
healthy server. A user definition's crash-loop and concurrent-stream budget is
counted per definition (64 streams), not per server name, so one bad definition
cannot block another definition or another user of the same server. A declared
name keeps 8 streams.

An executor that does not advertise `mcp_definitions` (one started with
`--mcp-declared-only`, or an older binary) is sent no definition: the daemon
refuses with `executor <name> does not accept MCP definitions: upgrade it, or
remove --mcp-declared-only`. Claude children can still use the daemon's
`/mcp/s/<name>` gateway on such an executor, because the daemon, not the
executor, connects to the server.

`via_executor` requires the executor plane: a daemon without one (and
`rafikid agent`) leaves the server out with that reason, never a silent direct
dial.

### Container executors

An executor serves whatever filesystem it can see; whether that's a
container is decided by how the operator starts it, not by a flag:

```
docker run -d --name rafiki-executor -v /home/user/worktrees:/work \
  rafiki-executor:latest \
  rafiki executor serve --connect daemon.example.com:443 --enroll-token <token>
```

`--root` sets the working directory — it is **not** a sandbox; the
container's mounts (or the host user's permissions, for a native executor)
are the boundary. The executor asserts nothing about itself: `isolation`,
`workspace_mode`, `roots`, `labels` all live on the database row set at
token-mint time, so the row is where you declare a container:

```
rafiki executor create --isolation container --workspace-mode ephemeral \
  --root /work --label env=ci
```

There is deliberately no path vocabulary narrower than a whole executor:
`docker run -v` expresses the ro/rw model for containers, and for native
executors a userspace path check on the file tools would be fake since
`bash` could still escape it. Native access is gated by **admission**
(label-selection), not by paths.

### Workspace lifecycle

Each child gets a workspace provisioned before it starts and released when it
exits, at the child's cwd.

- **ephemeral** — the operator declares these machines interchangeable; if
  the executor is lost, the child keeps running and the set is untouched. The
  child's home (the executor that owns its primary workspace binding) moves the next time a
  call names a surviving member of its set: that member becomes the new home.
  Nothing moves it implicitly. A child whose set is `all` or names two or more
  executors still has to name one on every call, and only a set with exactly
  one member needs no argument. Until a call names a surviving member, the
  daemon's own reads of the home (project context, skills, the spawn pre-fill)
  fail because the home is gone.
- **pinned** — the executor exposes an existing tree. Losing it never ends the
  child: calls to that executor fail until it reconnects, and the workspace is
  re-provisioned only on that same executor when it returns.

This says nothing about filesystem isolation, which comes from the
operator's composition (containers) or from git worktrees passed as cwd.

For a fresh fundi spawn, the daemon checks the requested directory on the
eligible executors. If at least one answers but none has the directory, the
spawn is refused. If no executor answers, the child starts unbound with a
warning, whether the cwd was explicit, inherited or defaulted.

An executor that lacks the directory uses its configured `--root`. Each call
in fallback reports where it ran. Once the directory is available, the next
call that observes it reports the switch once; existing jobs keep their
original directory. Project context comes from the verified home if possible,
otherwise from the first verified executor in set order. If no snapshot was
loaded at spawn, the first usable workspace can load and save the project
instructions later. A Claude process still requires its launch directory to exist.


### Sandboxes

A **sandbox** is a container the daemon creates on your behalf, through a
**launcher** executor you declare, so an agent's workspace tools run inside a
container instead of on the host. The daemon never touches a container runtime
itself; the launcher is the only process that speaks to Docker.

A child spawned with a sandbox has an executor set of its own sandbox only and
cannot be handed another. The container's filesystem is the boundary the agent
works inside. Whether the container is also free of your credentials is not
something rafiki checks: it has not verified that a sandbox carries no
`SSH_AUTH_SOCK`, no mounted `~/.ssh` and no cloud credentials, so a sandbox is
only an isolation boundary if you keep those out of it (a mount root or image
that carries them undoes it).

Declare a launcher where the Docker engine is reachable — a durable executor
started with three flags: a proxy named exactly `docker` pointing at the
(Docker) socket, the host directories a sandbox may bind-mount, and the relay
directory the sandbox uses to reach the daemon:

```sh
rafiki executor serve --connect-socket "$XDG_RUNTIME_DIR/rafiki/executor.sock" \
  --proxy docker=unix:///var/run/docker.sock \
  --sandbox-mount-root /srv/repos \
  --relay-dir "$XDG_RUNTIME_DIR/rafiki/relay"
```

- `--sandbox-mount-root` (repeatable) is the ONLY set of host paths a sandbox
  may bind-mount; a `host_path` mount outside every root is refused, both by
  the daemon (pre-check) and by the launcher (re-check). With no root, no host
  path may be mounted. A root is a read grant of EVERYTHING under it, to every
  child of the owner, so a root must not contain a socket or a credential: a
  bind source that is not a regular file or a directory (a socket, device or
  fifo) is refused by the launcher, because an `ro` bind of a unix socket still
  permits `connect()`.
- `--relay-dir` makes the launcher bind `<dir>/daemon.sock` and splice each
  sandbox's connection to a fresh dial of the daemon (TLS/pin applied when the
  daemon is remote; nothing authenticates the LAUNCHER on the relayed
  connection — the sandbox's own credential is the only auth). It
  requires `--connect`/`--connect-socket` (or a remote `RAFIKI_URL`) — a relay
  with no daemon to dial refuses to start, because a sandbox's only link back
  is that socket. The relay re-exports the executor's own `0600` socket at
  `0666` inside a `0755` directory, so every local user on the launcher host
  (and every container that can see the relay dir) can reach the executor and
  daraja Upgrade routes through it — credential-gated, but a deliberate
  widening worth knowing about. Foothold mode widens it further: the relay is
  then a loopback TCP port every container on the docker host can reach
  through `host.docker.internal` — non-rafiki containers included, not just
  local users.
- The launcher's `docker` proxy inspects every container-create body against a
  fail-closed allowlist (exactly the fields the daemon emits, no duplicate
  keys, bind sources symlink-resolved under a mount root), so a body that asks
  for `Binds`, `Privileged`, a device, etc. is refused. See
  `docs/reference/executor-protocol.md` → "Sandbox launchers".

**The relay.** The sandbox reaches the daemon through a relay socket inside
it. On Linux that socket is a host unix socket the launcher bind-mounts into
the container (`--relay-dir`, defaulting to `<runtime dir>/relay` when the
`docker` proxy is a local unix socket), and the sandbox dials
`/run/rafiki-relay/daemon.sock`. A docker host in **another kernel** — OrbStack
or Docker Desktop on macOS — cannot see a host bind-mount, so select
**foothold mode** instead. It is the default on a non-Linux host with a
`unix://` `docker` proxy and no `--relay-dir`, running the published image
`ghcr.io/graveland/rafiki-sandbox:latest`; `--relay-foothold-image <ref>`
overrides the image (mutually exclusive with `--relay-dir`; it requires a
`unix://` `docker` proxy and a daemon address). Foothold mode works
only where the docker runtime maps `host.docker.internal` to this host's
loopback (Docker Desktop, OrbStack): the foothold's bridge dials its OWN
host's loopback, so a plain lima VM or a remote docker context — which cannot
see the bind-mount either — has no working foothold. The launcher then
runs one **foothold container** per docker host, inside the docker host's own
kernel (`rafiki-foothold-<key>`, volume `rafiki.relay.<key>`), which serves the
relay socket in the volume and splices it to a loopback TCP relay on the
launcher. The sandbox mounts that volume read-only at `/run/rafiki-relay`, so
it still reaches the daemon with **`network: none`**. The foothold is recreated
automatically whenever the container spec changes — the image or the bridge
command (which carries the relay port) — and the change is picked up on the
next sandbox create, so a *fixed tag* needs a manual `docker pull` to take
effect.

Two accepted residuals of foothold mode, not protections: the hop from the
foothold to the launcher's loopback TCP relay is plaintext and carries each
sandbox's durable executor credential, and the foothold keeps running while the
launcher is down (`RestartPolicy` `unless-stopped`) still dialing that
ephemeral port — so a local process that binds the port while the launcher is
stopped would receive those credentials. And the foothold's key is the launcher
host name, so renaming the host orphans the old volume and foothold, stranding
sandboxes already created on the old volume without a relay.

**The image must run `rafiki`.** A sandbox runs `rafiki executor serve
--connect-socket /run/rafiki-relay/daemon.sock` as its entrypoint, so the image
must have the `rafiki` binary on `PATH` (and whatever the agent's tools need);
the daemon pulls the image if it is absent. `RAFIKI_SANDBOX_IMAGE` overrides the default image
(`ghcr.io/graveland/rafiki-sandbox:latest`, the Dockerfile's `sandbox` target,
published by `.github/workflows/images.yml`); a create may still pass `--image`.
The default image is a general-purpose working machine: common process,
network and archive tools, a C toolchain, Python with `uv`, Node, and the
latest stable Go and Rust (Rust and the user-level `PATH` live under the
non-root `rafiki` user's home, so `cargo install`, `go install` and `npm -g`
work without root). It is rebuilt without cache every Monday so Debian security
fixes and new Go/Rust releases land without a merge.

Create, list and remove **named** sandboxes from the CLI (they go through the
daemon — the client never dials a sandbox directly):

```sh
rafiki sandbox create --name work --mount ro:/work=host:/srv/repos/app
rafiki sandbox list
rafiki sandbox rm work
```

A named sandbox has a TTL and always expires. A sandbox bound to a child as a
**spawn block** (`SpawnRequest.sandbox`; fundi/MCP expose it as an
`agent_spawn` field) is created and removed with its child, but it is not
invisible to the CLI: `rafiki sandbox list` shows spawn-block rows too (their
`owner_child` names the child), and `rafiki sandbox rm <id>` removes one (the
spawning child, or any of its ancestors, may also remove it). A spawn block is
unnamed and has no TTL.

**Syncing code in and out.** Move a tree or a committed git branch between
executors (a host executor and a sandbox, or two sandboxes) through the daemon
— the client never dials an executor directly:

```sh
rafiki sandbox sync <executor>:<path> <executor>:<path>
rafiki sandbox sync-repo <executor>:<repo> <executor>:<repo> <branch>
```

`sync` copies a tree (or a single file); `--overwrite` replaces the destination
and is allowed only on a container-isolated destination, and `--max-bytes` caps
the transfer — it counts the bytes of the tar STREAM (headers and padding
included), while the `bytes` reported for a transfer is regular-file content.
Do NOT use `sync` to copy a repository directory: its `.git` carries config,
hooks and alternates the source planted, which would land at the destination —
use `sync-repo` for a repository. `sync-repo` moves only COMMITTED work: it
bundles the branch on the source, relays the bundle and fetches it at the
destination — a checked-out branch and a non-fast-forward update are refused
unless `--force`. A bundle carries objects and refs only, and every git call
the executor makes runs under its git hardening and a fixed environment, so the
source's config and hooks are never read or run. A fetch never touches the
working tree of an existing repository; a repository that does not exist is
created with the branch checked out. No credentials need
enter a sandbox: it authenticates to the daemon with its own executor
credential, and the daemon brokers both ends.

Agents reach the same verbs as tools, on both the fundi and the MCP face:
`sandbox_create`, `sandbox_list`, `sandbox_remove`, and the two transfer tools
— `sandbox_sync` (`src_executor`, `src_path`, `dst_executor`, `dst_path`;
optional `overwrite`, `max_bytes`) copies a file or directory between two
executors, and `sandbox_sync_repo` (`src_executor`, `src_repo`, `dst_executor`,
`dst_repo`, `branch`; optional `force`) fetches one committed git branch
between two repositories. A child reaches only the executors and sandboxes
`resolve` permits, and `overwrite` is allowed only on a container-isolated
destination.

A sandboxed child's working directory is a path **inside the container**: the
executor runs in the container and cannot see a host path, so a spawn block's
`cwd` is rewritten to the sandbox's `workdir` (the container root when the spec
names none), and a NAMED sandbox's `workdir` is resolved from its row. Nothing
else needs to be done; passing a host `cwd` cannot break a sandboxed child.

Defaults and limits come from the daemon's environment — `RAFIKI_SANDBOX_IMAGE`,
`_NETWORK`, `_TTL`, `_MAX_TTL`, `_MAX_PER_OWNER`, `_SWEEP_INTERVAL`, and the
per-child caps `_CHILD_MAX_MEMORY_BYTES`/`_CHILD_MAX_CPUS`/`_CHILD_MAX_PIDS`
(see `.env.example`). `RAFIKI_SANDBOX_MAX_PER_OWNER` caps the live sandboxes one
owner may hold and **counts spawn blocks too** (a block holds a cap slot like a
named sandbox); 0 means unlimited. Mounts, network, resource limits,
`--read-only-rootfs`, user, env and labels are all per-create flags on
`rafiki sandbox create`.

**Development image.** `make sandbox-dev-image` builds `rafiki-sandbox-dev:latest`
(`docker/sandbox-dev.Dockerfile`) on the local docker engine: the published
sandbox image plus `protoc` and `golangci-lint` at pinned versions, and
`GOCACHE`, `GOMODCACHE` and `CARGO_TARGET_DIR` set to fixed paths under `/cache`
so build output has one home. Nothing from the repo is copied in (the build
context is empty), so it cannot go stale against `go.mod`. Pass it per sandbox
(`rafiki sandbox create --image rafiki-sandbox-dev:latest`, or the spawn block's
`image`) — not as `RAFIKI_SANDBOX_IMAGE`, since it exists only in the engine that
built it. The daemon pulls an image only when it is missing locally.

### Instance ownership and Claude launch recovery

Foreground `executor serve` (including an installed service) and detached
serve hold the same exclusive lock for the instance's data directory. If a
second serve reports an existing holder, stop the service or use a different
executor instance; changing `--root` alone does not change instance ownership.

An executor crash closes its lifeline pipes; the Daraja hosts stop their
managed Claude children when those pipes close.

Managed Claude launch records live in `claude-launches/` inside that data
directory, not in a workspace or socket directory. A supervisor checks them
once at startup, before reconnecting: it verifies the recorded boot and
process-start identity and, for a matching survivor, signals just that PID
and waits briefly to confirm it is gone. OpenBSD does not supply this boot UUID
check; crash recovery there cannot confirm launch evidence. This is not a
process-tree census. A missing or unresolved record does not block ordinary
Launch, Resume, or Kill. Before restarting or respawning Claude in the same
host, the host clears the previous PID record, unlinking it if truncation
fails. If neither operation is safe, the host refuses to start the replacement.
If the daemon cannot confirm the old launch for a managed relaunch, use
ordinary Resume when the child is stopped; it starts a fresh launch and does
not prove the uncertain old process was reaped.
