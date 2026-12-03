# SPDX-License-Identifier: Apache-2.0
"""rafiki's Python SDK client.

Three ways to build one, per the script-children design:

- ``Client.inside()`` — inside a script child: connects through the
  per-child unix socket in ``RAFIKI_CHILD_CONNECT``. The socket IS the
  credential (the daemon's proxy injects the child's secret per request and
  strips anything a caller sends), so no token is ever set and no
  Authorization header is ever sent. Identity = the child.
- ``Client.from_profile(name=None)`` — standalone (tools, CI, drivers):
  shells out to ``rafiki profile show [name] -o json`` and builds the client
  from the resolved record — pkg/profile stays the only resolver, and the
  SDK parses no profile files. Identity = the profile's user.
- ``Client(url, token=...)`` — explicit: a unix socket path, ``unix://``,
  ``http+unix://``, or an ``http(s)://`` URL.

Every control-plane method maps to one Connect RPC of ``rafiki.v1.Control``
(see docs/reference/control-protocol.md); arguments and returns are the
generated dataclasses in ``rafiki._gen``.
"""

from __future__ import annotations

import dataclasses
import datetime
import json
import os
import shutil
import subprocess
import time
import warnings
from typing import Iterable, Iterator, Literal

from . import _gen
from .connect import ConnectClient
from .errors import (
    CODE_DEADLINE_EXCEEDED,
    CODE_NOT_FOUND,
    ClientSetupError,
    ConnectError,
    StreamEnded,
)

# Ceiling on an untimed settled() watch's idle read over a remote (TCP)
# endpoint: 0.0 would mean an infinite read timeout, and a silently-dropped
# TCP connection looks exactly like a quiet stream — the watch would hang
# forever. Unix sockets keep the unbounded wait (death is EOF). See
# _settle_one.remaining.
REMOTE_IDLE_CEILING = 60.0

# The daemon's Kill-handler defaults (cmd/rafikid/controller.go: Kill passes
# durOrDefault(shutdownTimeout, defaultKillShutdown) and
# durOrDefault(killTimeout, defaultKillTimeout); pinned by
# TestKillTimeoutDefaults in cmd/rafikid). stop() mirrors them so its per-call
# read timeout covers exactly the work the daemon may do before answering.
DEFAULT_SHUTDOWN = datetime.timedelta(seconds=2)
DEFAULT_KILL = datetime.timedelta(seconds=30)

# Slack on top of the two windows above: the daemon answers only after the
# ladder completes AND the exit is persisted (waitForChildRemoval), so the
# read timeout is the two windows plus headroom, not the windows exactly.
STOP_TIMEOUT_SLACK = datetime.timedelta(seconds=30)

# The states that mean "settled": a fundi child sits idle between turns
# (agent_settled is pi's true-idle event; the daemon maps it to idle), and
# exited is terminal. Everything else (spawning, streaming, running,
# tool_running, compacting, blocked_ui, shutting_down) is still working --
# "running" is a script child's steady state between spawn and exit.
SETTLED_STATES = ("idle", "exited")

# CLOSED_STATE is the settle a CLOSE reports, and it is deliberately not a
# protocol.Status: the child has left the daemon's store, so it has no status
# left to report and can never be resumed. Reporting it as "exited" would be a
# lie in the other direction -- Settle.exit_code documents None as "signalled",
# and a closed child's exit code is simply gone.
CLOSED_STATE = "closed"

# The durable event types a settle arrives as. A fundi or claude child
# publishes agent_status (idle is the settle; exited the terminal form); a
# SCRIPT child has no turns — its whole life is one run — so its settle is
# the child_exited event alone. Watching both is the kind-agnostic way.
# child_closed is the third: a child closed (finalized) by anyone — another
# client, the CLI, the daemon's grace reaper — publishes no further event, so
# without it a wait() on that child would block until its timeout.
SETTLE_EVENT_TYPES = ["agent_status", "child_exited", "child_closed"]


def _latest_ordinal(summary) -> int:
    """A child's latest event-log ordinal as a replay cursor: -1 when it has
    no events. 0 is a real ordinal, so an unset latest_ordinal must never
    read as 0 — a cursor of 0 would skip the child's first event."""
    return -1 if summary.latest_ordinal is None else summary.latest_ordinal


def _mode_wire(mode: str) -> str:
    """Accept "prompt"/"steer"/"abort" (any case, with - or _) and return the
    proto enum name."""
    name = mode.strip().replace("-", "_").upper()
    if not name.startswith("SEND_MODE_"):
        name = "SEND_MODE_" + name
    return name


# ListChildren's scope names, mapped to the wire enum. "owner" widens a CHILD
# credential's list from its own subtree to every agent its owner owns; a user,
# admin or unix-socket caller has no position in the tree, so both values are
# no-ops there (their root is already everything they may see). None leaves the
# field unset (LIST_SCOPE_UNSPECIFIED), which resolves to the caller's default.
_LIST_SCOPE_WIRE = {
    "subtree": _gen.control_pb.ListScope.LIST_SCOPE_SUBTREE,
    "owner": _gen.control_pb.ListScope.LIST_SCOPE_OWNER,
}


def _list_scope_wire(scope: "Literal['subtree', 'owner'] | None") -> str:
    """Map "subtree"/"owner"/None to the ListScope enum name; anything else is
    a ValueError rather than a silently ignored argument."""
    if scope is None:
        return _gen.control_pb.ListScope.LIST_SCOPE_UNSPECIFIED
    try:
        return _LIST_SCOPE_WIRE[scope]
    except (KeyError, TypeError):
        raise ValueError('scope %r is not "subtree" or "owner"' % (scope,)) from None


def _tag_scope_wire(scope) -> str:
    """Accept a TagScope number (0-3) or name ("lineage", "TAG_SCOPE_TREE")
    and return the proto enum name. 0 is TAG_SCOPE_UNSPECIFIED, the wire's
    unset — lineage at create time — which the daemon never stores."""
    if isinstance(scope, int) and not isinstance(scope, bool):
        names = {
            0: "TAG_SCOPE_UNSPECIFIED",
            1: "TAG_SCOPE_LINEAGE",
            2: "TAG_SCOPE_TREE",
            3: "TAG_SCOPE_OWNER",
        }
        if scope not in names:
            raise ValueError("scope %r is not a TagScope (0-3)" % (scope,))
        return names[scope]
    name = str(scope).strip().replace("-", "_").upper()
    if not name.startswith("TAG_SCOPE_"):
        name = "TAG_SCOPE_" + name
    return name


def _labels_wire(labels: dict | None) -> dict:
    if labels is None:
        return {}
    return {str(k): str(v) for k, v in labels.items()}


def _conversation_sort_wire(sort) -> str:
    """Accept a sort name ("recent", "created", "relevance", with or without
    its CONVERSATION_SORT_ prefix) and return the proto enum name; ``None``
    stays the unset the daemon reads as RECENT."""
    if sort is None:
        return _gen.control_pb.ConversationSort.CONVERSATION_SORT_UNSPECIFIED
    name = str(sort).strip().replace("-", "_").upper()
    if not name.startswith("CONVERSATION_SORT_"):
        name = "CONVERSATION_SORT_" + name
    known = name == "CONVERSATION_SORT_UNSPECIFIED" or hasattr(
        _gen.control_pb.ConversationSort, name
    )
    if not known:
        raise ValueError('sort %r is not "recent", "created" or "relevance"' % (sort,))
    return name


def _conversation_states_wire(states) -> list:
    """Map an iterable of state names ("open", "exited", "closed", "no_agent",
    with or without their CONVERSATION_STATE_ prefix) to the proto enum names.
    UNSPECIFIED is refused here rather than forwarded: the daemon refuses it
    too, since it is not a state and silently dropping it would widen the
    answer."""
    names = []
    for state in states or ():
        name = str(state).strip().replace("-", "_").upper()
        if not name.startswith("CONVERSATION_STATE_"):
            name = "CONVERSATION_STATE_" + name
        known = name != "CONVERSATION_STATE_UNSPECIFIED" and hasattr(
            _gen.control_pb.ConversationState, name
        )
        if not known:
            raise ValueError('state %r is not "open", "exited", "closed" or "no_agent"' % (state,))
        names.append(name)
    return names


def _as_timedelta(value: "datetime.timedelta | float | int | None") -> "datetime.timedelta | None":
    """Coerce a ``timedelta`` or a number of seconds to a ``timedelta``; None
    stays None (the wire's unset, which the daemon reads as its own default)."""
    if value is None:
        return None
    if isinstance(value, datetime.timedelta):
        return value
    return datetime.timedelta(seconds=float(value))


class Settle:
    """One child's settle: the state it landed in (see SETTLED_STATES), or
    ``"closed"`` when the child was closed (finalized) during the watch — it
    left the daemon's store, so it can never be resumed and no further event
    will ever arrive for it. ``exit_code`` is set only when the settle arrived
    as child_exited (None when the child was signalled, and always None for a
    close, whose exit code is gone with the row)."""

    def __init__(self, child_id: str, state: str, exit_code: "int | None" = None):
        self.child_id = child_id
        self.state = state
        self.exit_code = exit_code

    def __repr__(self) -> str:
        return "Settle(child_id=%r, state=%r, exit_code=%r)" % (self.child_id, self.state, self.exit_code)


class RafikiSpawnWarning(UserWarning):
    """A non-fatal spawn diagnostic (``SpawnResponse.warnings``): the child
    started, but something the caller asked for could not be honoured — a
    selector matching no live executor yet (the child starts unbound), no home
    executor resolved, or a home executor that is not connected.
    :meth:`Client.spawn` emits one of these per warning the daemon reports."""


class RafikiResumeWarning(UserWarning):
    """A non-fatal relaunch diagnostic from ``ResumeResponse.warnings``."""


class RafikiMemoryReviewWarning(UserWarning):
    """A legacy memory mutation saved a proposal that requires user approval.

    Python's default warning filter shows this reminder once per legacy verb
    per process. Scripts relaying every pending save should use the
    ``memory_*_result`` methods instead.
    """


def _warn_if_memory_pending(disposition: str | None) -> None:
    if disposition == _gen.control_pb.MemoryReviewDisposition.MEMORY_REVIEW_DISPOSITION_PENDING:
        # Point to the legacy wrapper, not the caller's source line: the latter
        # might contain literal proposal text that warning formatting would echo.
        warnings.warn(
            "Saved. This entry takes effect only after the user approves it; tell the user.",
            RafikiMemoryReviewWarning,
            stacklevel=2,
        )


class Client:
    """A Connect client for rafiki's control plane. See the module docstring
    for the three constructors."""

    def __init__(
        self,
        url: str | None = None,
        token: str | None = None,
        *,
        child: bool = False,
        max_attempts: int = 6,
    ):
        if url is None:
            raise ClientSetupError("Client(url, token=...) needs a URL: a unix socket path, unix:///path, http+unix:///path, or an http(s):// URL")
        self._conn = ConnectClient(url, token, send_auth=not child, max_attempts=max_attempts)
        # inside() clients never carry a token (the socket is the credential);
        # remember why for the error messages that matter.
        self._child = child
        # child_id -> the child's event-log ordinal just before this client's
        # latest prompt Send. While set, a settle must be a busy -> idle
        # transition AFTER that ordinal: a fundi child reports idle between
        # the Send and its turn starting, and settling on that idle reads a
        # transcript the prompt has not reached. See _settle_one.
        self._prompt_floor: dict = {}

    # ── constructors ─────────────────────────────────────────────────────────

    @classmethod
    def inside(cls) -> "Client":
        """Build the client a script child uses: the per-child unix socket
        from ``RAFIKI_CHILD_CONNECT``, no token ever sent."""
        sock = os.environ.get("RAFIKI_CHILD_CONNECT")
        if not sock:
            raise ClientSetupError(
                "RAFIKI_CHILD_CONNECT is not set: Client.inside() only works inside a "
                "script child, which the daemon launches with exactly that one "
                "control variable. Standalone callers want Client.from_profile()."
            )
        return cls("unix://" + sock, child=True)

    @classmethod
    def from_profile(cls, name: "str | None" = None) -> "Client":
        """Build the standalone client from a rafiki profile, resolved the
        only way profiles resolve: ``rafiki profile show [name] -o json``.

        The record's ``connect_socket`` (a local profile) or ``url`` (a
        remote one) names the endpoint; ``token`` carries the resolved
        credential — empty on a local profile with none, in which case the
        socket admits anonymously (per-user reads resolve to nobody).
        """
        rafiki = shutil.which("rafiki")
        if rafiki is None:
            raise ClientSetupError(
                "rafiki is not on PATH: Client.from_profile() shells out to "
                "`rafiki profile show -o json` and lets pkg/profile do the resolving"
            )
        argv = [rafiki, "profile", "show"]
        if name:
            argv.append(name)
        argv += ["-o", "json"]
        proc = subprocess.run(argv, capture_output=True, text=True)
        if proc.returncode != 0:
            raise ClientSetupError(
                "rafiki profile show %s failed (exit %d): %s"
                % (name or "", proc.returncode, (proc.stderr or proc.stdout).strip())
            )
        try:
            rec = json.loads(proc.stdout)
        except ValueError as exc:
            head = proc.stdout.strip()[:80]
            raise ClientSetupError(
                "rafiki profile show printed %sJSON (%s): the rafiki on PATH likely "
                "predates -o json on profile show — rebuild and reinstall rafiki "
                "from this tree" % ("no " if not head else "malformed ", head or "empty output")
            ) from exc
        if not isinstance(rec, dict):
            raise ClientSetupError("rafiki profile show printed %r, expected one JSON record" % rec)
        token = rec.get("token") or None
        connect_socket = rec.get("connect_socket")
        url = rec.get("url")
        if connect_socket:
            return cls("unix://" + connect_socket, token)
        if url:
            if not token:
                raise ClientSetupError(
                    "profile %r names a remote daemon (%s) with no token: standalone SDK "
                    "calls would 401. Write the token file or re-add the profile with one."
                    % (rec.get("name"), url)
                )
            return cls(url, token)
        raise ClientSetupError("profile %r names no endpoint (neither socket nor url)" % rec.get("name"))

    # ── low-level ────────────────────────────────────────────────────────────

    def _call(self, method: str, request, response_cls, timeout: "float | None" = None):
        return self._conn.call(method, request.to_dict(), lambda d: response_cls.from_dict(d), timeout)

    def _call_memory_once(self, method: str, request, response_cls):
        # Do not replay a write whose outcome is uncertain, or retry part
        # of a capability-checked operation against a different peer. An
        # unwired lifecycle reader likewise must not spin on Unavailable.
        return self._conn.call(method, request.to_dict(), response_cls.from_dict, retry_unavailable=False)

    def _require_memory_preview_support(self) -> None:
        # Legacy RenderMemory rejects this section instead of silently ignoring
        # a new field. Do not send pending, profile, or project facts in the probe.
        self._call_memory_once(
            "RenderMemory", _gen.control_pb.RenderMemoryRequest(section="auto-load"),
            _gen.control_pb.RenderMemoryResponse,
        )

    def _require_memory_delete_lift_support(self) -> None:
        # This read requires a named human and an installed review adapter.
        self._call_memory_once(
            "ListPendingMemories", _gen.control_pb.ListPendingMemoriesRequest(limit=1),
            _gen.control_pb.ListPendingMemoriesResponse,
        )

    # ── lifecycle ────────────────────────────────────────────────────────────

    def spawn(
        self,
        prompt: "str | None" = None,
        *,
        preset: "str | None" = None,
        kind: "str | None" = None,
        name: "str | None" = None,
        model: "str | None" = None,
        cwd: "str | None" = None,
        labels: "dict | None" = None,
        parent_child_id: "str | None" = None,
        executor: "str | None" = None,
        executor_ref: "str | None" = None,
        executors: "list[str] | None" = None,
        home_executor: "str | None" = None,
        script: "dict | _gen.control_pb.SpawnRequest.ScriptSpec | None" = None,
        prefill: "Iterable | None" = None,
        max_cost: "float | None" = None,
        max_depth: "int | None" = None,
        max_children: "int | None" = None,
        skip_derived_index: bool = False,
        fork_from: "dict | _gen.control_pb.SpawnRequest.ForkFrom | None" = None,
        from_tag: "str | None" = None,
        notify: "Literal['all', 'result'] | None" = None,
        workspace_tools: "Literal['native', 'rafiki'] | None" = None,
    ) -> str:
        """Spawn a child; returns its id. ``prompt``, when given, is sent as
        the child's first message (a spawn alone starts no work — fundi
        children idle until prompted, script children run their module).
        A managed Daraja error reporting an uncertain reservation includes the
        allocated child id and confirms that no launch RPC was sent.

        ``script`` is the ScriptSpec for kind="script": a dict
        ``{"repo": ..., "script": ..., "modules": [...], "args": [...]}`` or
        a generated ``SpawnRequest.ScriptSpec``.

        From a child credential, ``parent_child_id`` is forced to the
        caller's own id by the daemon; from a user credential it names the
        parent under which to spawn (empty = top level). ``cwd`` defaults
        to the calling process's working directory — the daemon refuses an
        empty one.

        ``skip_derived_index``: True means the recall indexer will not embed
        or summarise this child's conversations or its descendants'; keyword
        search still works; inherited by the subtree.

        ``fork_from`` starts the child from a point in another child's
        history — a dict ``{"child_id": ..., "cursor": ...}`` or a generated
        ``SpawnRequest.ForkFrom``; ``cursor`` is ``"m:<ordinal>"`` and empty
        means the source's last completed turn. ``from_tag`` names a tag
        instead, resolved once here, nearest scope first. The two are
        mutually exclusive, and only ``kind="fundi"`` can be forked to. A
        child may fork only what it could already read, and a foreign or
        unknown tag answers the same permission_denied as one it cannot see.

        ``notify`` is the child's wake policy for its spawner, fixed at spawn
        and not inherited. ``None`` leaves it unset, which the daemon reads as
        ``"all"``: every settle and heartbeat wakes the spawner. ``"result"``
        wakes it only for a recorded result (``agent_result``), a pending
        question, a turn error, the child's own budget cap, or the child
        exiting or failing; plain turn ends and heartbeats are dropped. It
        matters to anything with a parent link or an MCP session, since that
        is who is woken. Any other value raises ``ValueError``.

        ``workspace_tools``, for a claude child, chooses where its file and
        shell work happens. ``"rafiki"`` disallows Claude Code's built-in
        ``Read``/``Write``/``Edit``/``Bash`` and serves rafiki's executor-routed
        tools over MCP instead, so every local effect names an executor;
        ``"native"`` pins the built-ins. ``None`` (left unset) is the daemon's
        DEFAULT — ``"rafiki"`` wherever that daemon can serve it (an executor
        pool and a proxied claude), the built-ins where it cannot — so the same
        call may resolve either way on two daemons; read ``workspace_tools`` on
        the child to see what it got. The mode is fixed at spawn — it is launch
        argv — and ``"rafiki"`` is refused for other kinds and without an
        executor pool (never downgraded). Any other value raises
        ``ValueError``.

        ``executors`` names the executors the child may address (machine labels
        or ids from the caller's own set, or ``["all"]``). A bare string raises
        ``TypeError``.

        ``home_executor`` names (machine label or id) the executor where
        ``cwd`` applies and project context (CLAUDE.md/AGENTS.md) and project
        skills are read from. It is NOT a default for tool calls, and it must
        be in the child's reachable set or the daemon refuses the spawn.
        ``None`` lets the daemon resolve a home itself — or leaves the child
        without one. Non-fatal spawn diagnostics (a selector matching no live
        executor yet, no home executor resolved, a home executor not
        connected) arrive as :class:`RafikiSpawnWarning` warnings rather than
        raising.
        """
        if notify is not None and notify not in ("all", "result"):
            raise ValueError('notify must be "all" or "result"')
        if workspace_tools is not None and workspace_tools not in ("native", "rafiki"):
            raise ValueError('workspace_tools must be "native" or "rafiki"')
        if isinstance(executors, (str, bytes)):
            # list("greyshift") would silently address eight one-letter executors.
            raise TypeError("executors must be a list of strings, not a single string")
        req = _gen.control_pb.SpawnRequest(
            cwd=cwd if cwd else os.getcwd(),
            name=name or "",
            model=model or "",
            kind=kind or "",
            labels=_labels_wire(labels),
            parent_child_id=parent_child_id or "",
            executor_selector=executor or "",
            executor_ref=executor_ref or "",
            executors=list(executors or []),
            home_executor=home_executor or "",
            preset=preset or "",
            max_depth=max_depth,
            max_cost=max_cost,
            max_children=max_children,
            skip_derived_index=skip_derived_index,
        )
        if script is not None:
            req.script = _script_spec(script)
        if prefill is not None:
            req.prefill = [
                p if isinstance(p, _gen.control_pb.PrefillRead) else _gen.control_pb.PrefillRead(**p)
                for p in prefill
            ]
        if fork_from is not None:
            req.fork_from = (
                fork_from
                if isinstance(fork_from, _gen.control_pb.SpawnRequest.ForkFrom)
                else _gen.control_pb.SpawnRequest.ForkFrom(**fork_from)
            )
        if from_tag:
            req.from_tag = from_tag
        if notify is not None:
            req.notify = notify
        if workspace_tools is not None:
            req.workspace_tools = workspace_tools
        resp = self._call("Spawn", req, _gen.control_pb.SpawnResponse)
        child_id = resp.child_id
        for w in resp.warnings:
            warnings.warn(w, RafikiSpawnWarning, stacklevel=2)
        if prompt:
            self.send(child_id, prompt)
        return child_id

    def resume(self, child_id: str, *, api_key: "str | None" = None) -> str:
        """Resume an exited child and return its id, emitting non-fatal warnings.

        A memory omission warning indicates a withheld saved, eligible, nonempty block.
        """
        req = _gen.control_pb.ResumeRequest(child_id=child_id, api_key=api_key or "")
        resp = self._call("Resume", req, _gen.control_pb.ResumeResponse)
        for warning in resp.warnings:
            warnings.warn(warning, RafikiResumeWarning, stacklevel=2)
        return resp.child_id

    def get(self, child_id: str) -> _gen.control_pb.ChildSummary:
        """One child's summary: status, cost, labels, latest_ordinal, and —
        for a script child that called result() — its stored result JSON.
        ``result`` is a script-child field only: it is empty for fundi and
        claude children, whose answer is the last assistant turn of
        :meth:`export`."""
        return self._call("GetChild", _gen.control_pb.GetChildRequest(child_id=child_id), _gen.control_pb.GetChildResponse).child

    def list(
        self,
        *,
        statuses: "Iterable[str] | None" = None,
        labels: "dict | None" = None,
        scope: "Literal['subtree', 'owner'] | None" = None,
    ):
        """The caller's children — a user's whole tree, a child's subtree —
        optionally narrowed to statuses and, client-side, to children whose
        labels carry every given pair (ListChildrenRequest filters by status
        only; labels are filtered here, on the summaries it returns).

        ``scope`` changes only a CHILD credential's list: ``"subtree"`` is its
        own subtree (the default when unset), ``"owner"`` every agent its
        owner owns — which may include agents outside that subtree. For a
        user, admin or unix-socket caller both values are no-ops: they have no
        position in the tree, so their root is everything they may see. The
        summaries themselves carry ``in_subtree`` (set on a child credential's
        ``"owner"`` list, unset everywhere else) unchanged."""
        req = _gen.control_pb.ListChildrenRequest(
            statuses=list(statuses) if statuses else [],
            scope=_list_scope_wire(scope),
        )
        children = self._call("ListChildren", req, _gen.control_pb.ListChildrenResponse).children
        if labels:
            want = {str(k): str(v) for k, v in labels.items()}
            children = [c for c in children if all(c.labels.get(k) == v for k, v in want.items())]
        return children

    def send(self, child_id: str, msg: str, *, mode: str = "prompt", attachments: "Iterable | None" = None) -> str:
        """Submit work to a child via its inbox: prompt (queues), steer
        (injects into a running turn) or abort (cancels it — blocks ignored).
        Returns the durable inbox row id. ``attachments`` are extra blocks
        beside the text, each ``{"image": {"mediaType": ..., "data": bytes}}``
        or a generated ContentBlock."""
        blocks = [_gen.event_pb.ContentBlock(index=0, text=_gen.event_pb.TextBlock(text=msg))]
        for a in attachments or []:
            blocks.append(a if isinstance(a, _gen.event_pb.ContentBlock) else _block_from_dict(a))
        req = _gen.control_pb.SendRequest(child_id=child_id, mode=_mode_wire(mode), blocks=blocks)
        # A prompt starts new work, so a later settled()/wait() on this child
        # must see that work's turn end, not the idle the child sits in until
        # the prompt is picked up. The floor is read BEFORE the Send so a turn
        # that starts and ends immediately still lands above it.
        floor = _latest_ordinal(self.get(child_id)) if mode == "prompt" else None
        message_id = self._call("Send", req, _gen.control_pb.SendResponse).message_id
        if floor is not None:
            self._prompt_floor[child_id] = floor
        return message_id

    def get_history(
        self,
        child_id: "str | None" = None,
        *,
        conversation_id: "str | None" = None,
        limit: "int | None" = None,
        before: "datetime.datetime | None" = None,
        after_ordinal: "int | None" = None,
    ) -> "list":
        """One page of a conversation's transcript as durable events, oldest
        first, each carrying ``ts`` (its row's created_at). Injected block
        kinds, such as the factual ``worker-silence`` advisory, are preserved
        as opaque strings. The conversation is
        named by a child id or directly by ``conversation_id`` (the ``id`` of a
        :meth:`list_conversations` or :meth:`conversation_search` row):
        exactly one of the two, ``ValueError`` otherwise, before any call.
        Page backwards with ``limit`` for the newest N, then again with
        ``before`` set to the oldest ``ts`` held; an empty page is the start.
        A page never splits events that share a ``ts``, so it can hold more
        than ``limit``. ``before`` is an aware ``datetime``. Ordinals here are
        conversation_message ordinals, never the event feed's. A
        conversation-keyed read answers through the same server-derived scope
        every conversation verb uses, never a child relationship, so a
        conversation outside it is ``not_found`` like an unknown one."""
        if bool(child_id) == bool(conversation_id):
            raise ValueError("exactly one of child_id and conversation_id is required")
        req = _gen.control_pb.GetHistoryRequest(
            child_id=child_id or "",
            conversation_id=conversation_id or "",
            limit=limit,
            before=before,
            after_ordinal=after_ordinal,
        )
        return list(self._call("GetHistory", req, _gen.control_pb.GetHistoryResponse).events)

    def stop(self, child_id: str, *, shutdown_timeout: "datetime.timedelta | float | None" = None, kill_timeout: "datetime.timedelta | float | None" = None):
        """Stop a child: the graceful window first, then the SIGTERM/SIGKILL
        rungs of the kill ladder at the caller's timeouts. Returns the
        KillResponse (exit_code is None for a signalled child). The child's
        own daemon-managed descendants are NOT swept.

        ``shutdown_timeout`` and ``kill_timeout`` are each a ``timedelta`` or a
        number of seconds; None (or zero) leaves the daemon's own default —
        2 s graceful, then 30 s to kill. The call carries a per-call read
        timeout of ``(shutdown_timeout or DEFAULT_SHUTDOWN) +
        (kill_timeout or DEFAULT_KILL) + STOP_TIMEOUT_SLACK`` — the daemon may
        legitimately spend the whole graceful window on a child that cannot
        answer the shutdown (a script that never reads its Receive stream),
        then the kill rung, then the reap, before answering; the default 30 s
        read timeout would fire while the stop was still working.
        """
        shutdown = _as_timedelta(shutdown_timeout)
        kill = _as_timedelta(kill_timeout)
        req = _gen.control_pb.KillRequest(
            child_id=child_id,
            shutdown_timeout=shutdown or None,
            kill_timeout=kill or None,
        )
        timeout_s = (
            (shutdown or DEFAULT_SHUTDOWN)
            + (kill or DEFAULT_KILL)
            + STOP_TIMEOUT_SLACK
        ).total_seconds()
        return self._call("Kill", req, _gen.control_pb.KillResponse, timeout_s)

    def export(self, child_id: str) -> _gen.control_pb.ConversationExportResponse:
        """One child's decomposed transcript, by child id. Works for every
        child that has a captured conversation, live or exited — fundi and
        claude children alike (the daemon resolves the child id to its
        conversation; a claude child's session id is claude's own and names no
        conversation, so it is never used here). Only a child's main thread is
        returned. A child that has not yet had a model request captured
        answers not_found with a message saying to retry. Script children make
        no model requests and have no conversation."""
        return self.export_conversation(child_id)

    def export_conversation(self, conversation_id: str) -> _gen.control_pb.ConversationExportResponse:
        """One conversation's decomposed transcript, by conversation id (the
        ``id`` of a ``conversation_search`` row, or a recall hit's
        ``conversation_id``) or by child id (see :meth:`export`). A user
        credential reads any of its owner's conversations; a child credential
        reads its owner's whole corpus — its own, its subtree's and other
        agents' alike — or only its subtree when its lineage has no owner. A
        conversation outside that scope is not_found."""
        req = _gen.control_pb.ConversationExportRequest(conversation_id=conversation_id)
        return self._call("ConversationExport", req, _gen.control_pb.ConversationExportResponse)

    def conversation_search(
        self,
        *,
        text: str = "",
        owner: str = "",
        persona: str = "",
        source: str = "",
        model: str = "",
        status: str = "",
        path: str = "",
        min_tokens: int = 0,
        since: "datetime.datetime | None" = None,
        until: "datetime.datetime | None" = None,
        limit: int = 0,
    ) -> "list":
        """Captured conversations matching the filters, newest first, as
        ``ConversationSummary`` rows (id, name, source, model, status, turns,
        token and cost totals, ``first_message``, ``created_at`` and
        ``closed_at`` as tz-aware UTC ``datetime``s — ``closed_at`` is ``None``
        while the conversation is open). 0 for ``limit`` is the daemon default
        (the server clamps to a maximum). ``since``/``until`` bound turn
        activity (``None`` is unbounded). A user credential searches every
        conversation it may read; a child credential reads its owner's whole
        corpus — its own, its subtree's and other agents' alike — or only its
        subtree when its lineage has no owner."""
        req = _gen.control_pb.ConversationSearchRequest(
            since=since,
            until=until,
            owner=owner,
            persona=persona,
            source=source,
            model=model,
            status=status,
            path=path,
            min_tokens=min_tokens,
            text=text,
            limit=limit,
        )
        return self._call("ConversationSearch", req, _gen.control_pb.ConversationSearchResponse).rows

    def list_conversations(
        self,
        *,
        limit: int = 0,
        cursor: str = "",
        sort=None,
        parent_conversation_id: str = "",
        query: str = "",
        states: "Iterable[str] | None" = (),
        kinds: "Iterable[str] | None" = (),
        name_contains: str = "",
        cwd_contains: str = "",
        labels: "dict | None" = None,
        since: "datetime.datetime | None" = None,
        until: "datetime.datetime | None" = None,
    ) -> _gen.control_pb.ListConversationsResponse:
        """One tree level of the conversations the caller may read, as
        ``ConversationListing`` rows (``id``, ``name``, ``model``, ``owner``,
        ``created_at``, ``last_activity``, ``closed_at``, ``turns``,
        ``cost_usd``, ``parent_conversation_id``, ``child_count``, and the
        linked agent's ``child_id``/``child_name``/``kind``/``state``;
        datetimes are tz-aware UTC, ``closed_at`` is ``None`` while the
        conversation is open) plus ``next_cursor``, empty on the last page. 0
        for ``limit`` is the daemon default (50; the server clamps to a
        maximum), negative is refused.

        ``parent_conversation_id`` lists one level's members: the rows whose
        parent is that conversation. Empty means the TOP LEVEL, so there is no
        "everything" answer: walk the tree level by level through
        ``child_count`` and each row's id. ``cursor`` continues after the
        previous page's last row (the opaque ``next_cursor`` it returned) and
        is valid only for a request whose ``sort`` and
        ``parent_conversation_id`` match the one that produced it.

        ``sort`` is ``None`` (most recently active first), ``"recent"``,
        ``"created"`` or ``"relevance"``; relevance orders by best match for
        ``query`` and is refused without one. ``states`` narrows to
        conversations whose linked agent is in one of
        ``"open"``/``"exited"``/``"closed"``/``"no_agent"``; ``kinds`` to ones
        whose linked agent has one of those child kinds (a non-empty list
        excludes conversations with no linked agent); ``name_contains`` and
        ``cwd_contains`` are case-insensitive substring matches; ``labels``
        requires every given pair on the linked agent; ``since``/``until``
        bound last activity (``None`` is unbounded). An unknown ``sort`` or
        ``state`` name raises ``ValueError``. The scope is the server-derived
        one every conversation verb uses: a user credential reads all of its
        owner's conversations, and a child credential reads its owner's whole
        corpus (its own, its subtree's and other agents' alike) or only its
        subtree when its lineage has no owner.

        ``states`` and ``kinds`` each take one state or kind as a bare string,
        the same as a list of them: a string is one value, never a sequence of
        its characters (``kinds="fundi"`` is the fundi kind, not
        ``["f", "u", "n", "d", "i"]``)."""
        # A bare string is ONE value. Iterating it would filter on its
        # characters: kinds="fundi" silently matched nothing, and states="open"
        # at least raised.
        if isinstance(states, str):
            states = [states]
        if isinstance(kinds, str):
            kinds = [kinds]
        req = _gen.control_pb.ListConversationsRequest(
            limit=limit,
            cursor=cursor,
            sort=_conversation_sort_wire(sort),
            parent_conversation_id=parent_conversation_id,
            query=query,
            states=_conversation_states_wire(states),
            kinds=[str(k) for k in kinds] if kinds else [],
            name_contains=name_contains,
            cwd_contains=cwd_contains,
            labels=_labels_wire(labels),
            since=since,
            until=until,
        )
        return self._call("ListConversations", req, _gen.control_pb.ListConversationsResponse)

    def iter_conversations(self, **kwargs) -> "Iterator[_gen.control_pb.ConversationListing]":
        """Every conversation of one tree level,
        :meth:`list_conversations` page by page: yields each page's rows, then
        follows ``next_cursor`` until it is empty. Takes the same keyword
        arguments; a ``cursor`` starts the walk there instead of at the
        level's first page. The cursor is valid only for the ``sort`` and
        ``parent_conversation_id`` that produced it, so keep those identical
        across the walk."""
        kwargs = dict(kwargs)
        cursor = kwargs.pop("cursor", "") or ""
        while True:
            page = self.list_conversations(cursor=cursor, **kwargs)
            yield from page.rows
            if not page.next_cursor:
                return
            cursor = page.next_cursor

    def status(self) -> _gen.control_pb.StatusResponse:
        """The daemon's status: ``version``, ``started_at`` (a tz-aware UTC
        ``datetime``), child counts. A user credential only: a child credential
        is refused permission_denied (callers recording a build tolerate that)."""
        return self._call("Status", _gen.control_pb.StatusRequest(), _gen.control_pb.StatusResponse)

    # ── tags and forks ───────────────────────────────────────────────────────

    def tag(
        self,
        name: str = "",
        *,
        child_id: str = "",
        cursor: str = "",
        scope=0,
        note: str = "",
        tag_id: str = "",
        expect_node_id: str = "",
        replace: bool = False,
    ) -> _gen.control_pb.TagRow:
        """Create a tag on a node, or move an existing one, and return the
        stored ``TagRow``. A tag is a named, scoped handle to a node: naming
        it is the grant to fork from it, and ``scope`` says who holds it —
        ``"lineage"`` (the default) for the source's subtree and its
        ancestors, ``"tree"`` for everything under the tagger's top-level
        ancestor, ``"owner"`` for every agent of the owner. Anyone who can
        read a node may tag it; only the tag's creator, that creator's
        ancestors or a user credential may move or untag it.

        With ``tag_id`` empty this CREATES: ``name`` (1-64 of
        ``[a-z0-9._-]``, starting with a letter or digit) names the node
        ``child_id`` + ``cursor`` points at (``"m:<ordinal>"``, or
        ``"m:<ordinal>.<n>"``; empty means the last completed turn). A name
        already live in that scope raises already_exists; ``replace=True``
        tombstones the holder first, and only a user credential may do that
        (a child credential is permission_denied).

        With ``tag_id`` set this MOVES it: ``expect_node_id`` is required and
        must be the node the tag currently points at (compare-and-swap),
        while ``name``, ``scope`` and ``replace`` must be unset. A stale
        expectation raises failed_precondition — re-read the tag and retry.
        Every move appends a row, so a tag's history is never overwritten.

        Tags are the connection owner's alone: another owner's tag id answers
        the same not_found an unknown one does, so no caller can probe which
        tags exist."""
        req = _gen.control_pb.TagRequest(
            name=name,
            scope=_tag_scope_wire(scope),
            child_id=child_id,
            cursor=cursor,
            note=note,
            tag_id=tag_id,
            expect_node_id=expect_node_id,
            replace=replace,
        )
        return self._call("Tag", req, _gen.control_pb.TagResponse).tag

    def untag(self, tag_id: str) -> None:
        """Tombstone a tag's live row — the tag is revoked; nothing it
        pointed at is deleted. Only the tag's creator, that creator's
        ancestors or a user credential may untag it (permission_denied).
        An unknown tag id and another owner's look the same: not_found."""
        req = _gen.control_pb.UntagRequest(tag_id=tag_id)
        self._call("Untag", req, _gen.control_pb.UntagResponse)

    def list_tags(self, name_prefix: str = "", limit: int = 0, tag_id: str = "") -> "list":
        """The tags visible to the caller, nearest scope first (lineage, then
        tree, then owner), optionally narrowed to a name prefix; ``limit`` 0
        means the daemon's default of 50 (anything above 500 is clamped).
        With ``tag_id`` set the answer is that one tag's whole history, oldest
        first. Only the connection owner's tags are ever answered, so an
        unknown tag id and a foreign (another owner's) one look the same:
        not_found."""
        req = _gen.control_pb.ListTagsRequest(name_prefix=name_prefix, limit=limit, tag_id=tag_id)
        return self._call("ListTags", req, _gen.control_pb.ListTagsResponse).rows

    # ── presets ──────────────────────────────────────────────────────────────

    def list_presets(self, prefix: "str | None" = None) -> "list":
        """The caller's live presets (latest row per name), optionally
        narrowed to a name prefix such as ``"review:"``. Readable by a child
        credential; presets resolve against the connection's owner."""
        req = _gen.control_pb.ListPresetsRequest(prefix=prefix or "")
        return self._call("ListPresets", req, _gen.control_pb.ListPresetsResponse).rows

    def get_preset(self, name: str) -> _gen.control_pb.PresetRow:
        """One preset's latest live row; an unknown name raises ConnectError
        not_found."""
        req = _gen.control_pb.GetPresetRequest(name=name)
        return self._call("GetPreset", req, _gen.control_pb.GetPresetResponse).rows[0]

    def put_preset(self, preset) -> _gen.control_pb.PresetRow:
        """Save a new version of a preset (a user credential only). ``preset``
        is a PresetRow or a dict in ``rafiki preset get -j``'s shape: snake_case
        fields, and tools/skills/mcp_servers as plain lists — absent means the
        kind's default (all), ``[]`` means none. Returns the stored row."""
        row = preset if isinstance(preset, _gen.control_pb.PresetRow) else _preset_from_dict(preset)
        req = _gen.control_pb.PutPresetRequest(preset=row)
        return self._call("PutPreset", req, _gen.control_pb.PutPresetResponse).preset

    # ── recall and memories ──────────────────────────────────────────────────

    def recall(
        self,
        query: str,
        *,
        sources: "Iterable[str] | None" = None,
        under: str = "",
        repo: str = "",
        since: "datetime.datetime | None" = None,
        until: "datetime.datetime | None" = None,
        limit: int = 0,
        meta=None,
        verified_since: "datetime.datetime | None" = None,
        exclude_expired: bool = False,
    ) -> "list":
        """Hybrid search over the caller's memories and its owner's captured
        conversations. ``sources`` narrows to some of ``"memory"``,
        ``"summary"``, ``"window"``; ``since``/``until`` bound activity by an
        aware ``datetime`` (``None`` = unbounded) and 0 for ``limit`` is the
        daemon default. For memory hits, ``meta`` filters by JSON object
        containment, ``verified_since`` bounds verification time, and
        ``exclude_expired`` excludes expired memories. A child credential
        searches its OWNER's own rows, never
        other users'. Each hit's ``id`` is the key ``recall_context`` expands.
        The daemon rejects ``under="shared"`` and ``under="shared.<label>"`` with
        ``invalid_argument``."""
        req = _gen.control_pb.RecallRequest(
            query=query,
            sources=list(sources or []),
            under=under,
            repo=repo,
            since=since,
            until=until,
            limit=limit,
            meta_json="" if meta is None else json.dumps(meta),
            verified_since=verified_since,
            exclude_expired=exclude_expired,
        )
        return self._call("Recall", req, _gen.control_pb.RecallResponse).hits

    def recall_context(self, hit_id: str, *, before: int = 0, after: int = 0, max_chars: int = 0) -> str:
        """Expand one ``recall`` hit id (``m:``/``s:``/``w:`` prefixed) to its
        text. 0 for ``max_chars`` is uncapped. Only a child credential can
        refresh a stale memory read timestamp."""
        req = _gen.control_pb.RecallContextRequest(id=hit_id, before=before, after=after, max_chars=max_chars)
        return self._call("RecallContext", req, _gen.control_pb.RecallContextResponse).text

    def list_tasks(
        self, *, conversation_id: str | None = None, owner_child_id: str | None = None,
        ledger: str | None = None, scope_under: str | None = None,
        child_id: str = "", status: str = "", include_dropped: bool = False, limit: int = 0,
    ) -> list[_gen.control_pb.TaskRow]:
        """List tasks by one selector. ``ledger`` and ``scope_under`` are owner-bound.

        A per-child secret without a user owner cannot authenticate.
        ``child_id`` filters by assignee, not ledger owner.
        """
        return self.list_tasks_page(
            conversation_id=conversation_id, owner_child_id=owner_child_id,
            ledger=ledger, scope_under=scope_under, child_id=child_id,
            status=status, include_dropped=include_dropped, limit=limit,
        ).tasks

    def list_tasks_page(
        self, *, conversation_id: str | None = None, owner_child_id: str | None = None,
        ledger: str | None = None, scope_under: str | None = None,
        child_id: str = "", status: str = "", include_dropped: bool = False, limit: int = 0,
        page_token: str = "",
    ) -> _gen.control_pb.ListTasksResponse:
        """Fetch one page. Pass ``next_page_token`` back with the same owner,
        ledger/scope selector and filters. Only explicit scopes have a continuation.
        """
        req = _gen.control_pb.ListTasksRequest(
            conversation_id=conversation_id or "", owner_child_id=owner_child_id or "",
            ledger=ledger or "", scope_under=scope_under or "", child_id=child_id,
            status=status, include_dropped=include_dropped, limit=limit, page_token=page_token,
        )
        return self._call("ListTasks", req, _gen.control_pb.ListTasksResponse)

    def add_tasks(
        self, ledger: str, items: Iterable[_gen.control_pb.NewTaskItem], *, parent: str = "",
    ) -> list[_gen.control_pb.TaskRow]:
        """Append tasks. The daemon rejects scopes rooted at ``shared`` and
        scopes containing an exact ``auto-load`` label with ``invalid_argument``.
        """
        req = _gen.control_pb.AddTasksRequest(ledger=ledger, items=list(items), parent=parent)
        return self._call("AddTasks", req, _gen.control_pb.AddTasksResponse).tasks

    def update_tasks(
        self, ledger: str, changes: Iterable[_gen.control_pb.TaskStatusChange],
    ) -> list[_gen.control_pb.TaskRow]:
        req = _gen.control_pb.UpdateTasksRequest(ledger=ledger, changes=list(changes))
        return self._call("UpdateTasks", req, _gen.control_pb.UpdateTasksResponse).tasks

    def drop_task(self, ledger: str, ref: str, reason: str) -> list[_gen.control_pb.TaskRow]:
        req = _gen.control_pb.DropTaskRequest(ledger=ledger, ref=ref, reason=reason)
        return self._call("DropTask", req, _gen.control_pb.DropTaskResponse).tasks

    def claim_task(self, ledger: str, ref: str) -> _gen.control_pb.TaskRow:
        req = _gen.control_pb.ClaimTaskRequest(ledger=ledger, ref=ref)
        return self._call("ClaimTask", req, _gen.control_pb.ClaimTaskResponse).task

    def release_task(self, ledger: str, ref: str) -> _gen.control_pb.TaskRow:
        req = _gen.control_pb.ReleaseTaskRequest(ledger=ledger, ref=ref)
        return self._call("ReleaseTask", req, _gen.control_pb.ReleaseTaskResponse).task

    def set_task_blocked_by(self, ledger: str, ref: str, blockers: Iterable[str]) -> _gen.control_pb.TaskRow:
        req = _gen.control_pb.SetTaskBlockedByRequest(ledger=ledger, ref=ref, blockers=list(blockers))
        return self._call("SetTaskBlockedBy", req, _gen.control_pb.SetTaskBlockedByResponse).task

    def set_task_content(self, ledger: str, ref: str, content: str) -> _gen.control_pb.TaskRow:
        """Replace only the content of an existing task in the caller's ledger."""
        req = _gen.control_pb.SetTaskContentRequest(ledger=ledger, ref=ref, content=content)
        return self._call("SetTaskContent", req, _gen.control_pb.SetTaskContentResponse).task

    def set_task_name(self, ledger: str, ref: str, name: str) -> _gen.control_pb.TaskRow:
        req = _gen.control_pb.SetTaskNameRequest(ledger=ledger, ref=ref, name=name)
        return self._call("SetTaskName", req, _gen.control_pb.SetTaskNameResponse).task

    def task_frontier(
        self, ledger: str, *, metadata: dict[str, str] | None = None, limit: int = 0,
    ) -> list[_gen.control_pb.TaskRow]:
        req = _gen.control_pb.TaskFrontierRequest(ledger=ledger, metadata=metadata or {}, limit=limit)
        return self._call("TaskFrontier", req, _gen.control_pb.TaskFrontierResponse).tasks

    def list_ledgers(self, under: str = "") -> list[_gen.control_pb.LedgerRow]:
        req = _gen.control_pb.ListLedgersRequest(under=under)
        return self._call("ListLedgers", req, _gen.control_pb.ListLedgersResponse).ledgers

    def memory_get(self, path: str, name: str) -> _gen.control_pb.MemoryRow:
        """One of the caller's saved memories; an unknown path/name raises
        ConnectError not_found. Does not refresh its stored read timestamp."""
        req = _gen.control_pb.GetMemoryRequest(path=path, name=name)
        return self._call("GetMemory", req, _gen.control_pb.GetMemoryResponse).memory

    def watch_tree(self, prefix: str = "") -> "Iterator[_gen.control_pb.TreeChange]":
        """Yield live changes in your owner's tree, optionally under a path prefix.

        Subtree deletions include prefixes above, at, or below the deleted root.
        There is no replay cursor. Re-read the tree after a disconnect or
        resource_exhausted before opening another stream.
        """
        req = _gen.control_pb.WatchTreeRequest(prefix=prefix)
        for payload in self._conn.stream("WatchTree", req.to_dict(), read_timeout=0.0):
            yield _gen.control_pb.TreeChange.from_dict(payload)

    def render_memory(
        self,
        facts: _gen.control_pb.MemoryProjectFacts | None = None,
        *,
        facts_error: str = "",
        section: str = "all",
        include_pending: bool = False,
        preview_profile: _gen.control_pb.MemoryPreviewProfile | None = None,
    ) -> _gen.control_pb.RenderMemoryResponse:
        """Preview the caller's memory block using project facts gathered locally.

        With section="index", text is only the index; stats still describe the
        full block. Other sections are "all" and "auto-load". Pending preview
        is a named-human diagnostic and does not approve any proposals.
        Leave preview_profile absent for interactive defaults; a present empty
        tool_subset means no tools. Set facts.machine_name to the executor
        machine name (not its ID); empty matches only wildcard directory maps.
        Set facts_error when gathering facts failed. The daemon
        rejects fact payloads exceeding four markers, 1,024 remotes, or
        512 KiB of aggregate fact string data with invalid_argument.
        The daemon truncates facts_error to at most 1 KiB of valid UTF-8
        and can echo it in the response. Do not send paths or secrets.
        """
        needs_probe = include_pending or preview_profile is not None or (
            facts is not None and bool(facts.machine_name)
        )
        req = _gen.control_pb.RenderMemoryRequest(
            facts=facts, facts_error=facts_error, section=section,
            include_pending=include_pending, preview_profile=preview_profile,
        )
        if needs_probe:
            self._require_memory_preview_support()
        if needs_probe or section == "auto-load":
            return self._call_memory_once("RenderMemory", req, _gen.control_pb.RenderMemoryResponse)
        return self._call("RenderMemory", req, _gen.control_pb.RenderMemoryResponse)

    def memory_tree_page(
        self, path: str = "", *, depth: int = 0, omit_body: bool = False,
        limit: int = 0, page_token: str = "", expired_only: bool = False,
        unverified_since: "datetime.datetime | None" = None,
        unread_since: "datetime.datetime | None" = None,
        meta: "dict | None" = None,
    ) -> _gen.control_pb.MemoryTreeResponse:
        """Read one page without refreshing read timestamps.

        Reuse the query with ``next_page_token`` until it is empty. The limit
        is 200 by default and at most 200, and large rows can shorten pages.
        ``meta`` filters by JSON object containment. Each page sees current
        rows, not a snapshot of the first page. Require ``filters_applied``
        on every page used for filtered pruning.
        """
        req = _gen.control_pb.MemoryTreeRequest(
            path=path, depth=depth, omit_body=omit_body, limit=200 if limit == 0 else limit,
            page_token=page_token, expired_only=expired_only,
            unverified_since=unverified_since, unread_since=unread_since,
            meta_json="" if meta is None else json.dumps(meta),
        )
        return self._call("MemoryTree", req, _gen.control_pb.MemoryTreeResponse)

    def memory_tree(
        self, path: str = "", *, depth: int = 0, omit_body: bool = False,
        limit: int = 0, expired_only: bool = False,
        unverified_since: "datetime.datetime | None" = None,
        unread_since: "datetime.datetime | None" = None,
        meta: "dict | None" = None,
    ) -> "list[_gen.control_pb.MemoryRow]":
        """Collect every page under ``path`` (empty means the owner root).

        ``depth=0`` is unlimited; ``limit`` is a page size, not a total cap.
        Filters combine with AND. Read timestamps are not refreshed.
        """
        rows = []
        token = ""
        while True:
            page = self.memory_tree_page(
                path, depth=depth, omit_body=omit_body, limit=limit, page_token=token,
                expired_only=expired_only, unverified_since=unverified_since,
                unread_since=unread_since, meta=meta,
            )
            rows.extend(page.memories)
            if not page.next_page_token:
                return rows
            if page.next_page_token == token:
                raise RuntimeError("MemoryTree repeated a page token")
            token = page.next_page_token

    def memory_put(
        self, path: str, name: str, body: str, meta=None, *,
        expect_version: "int | None" = None,
        expect_memory_id: "str | None" = None,
        valid_until: "datetime.datetime | None" = None,
    ) -> _gen.control_pb.MemoryRow:
        """Save or replace a memory at ``(path, name)`` under the caller's
        owner. ``meta`` is any JSON-serialisable object (default ``{}``).
        A body over 16,384 bytes returns InvalidArgument. Use ``meta["ref"]``
        to point to a larger document. Paths rooted at ``shared`` return
        ``invalid_argument``. Puts under ``child`` require
        ``child.c_<id>``; reads, listings, and deletes accept legacy paths.
        A put replaces the live row in place, sets expiry (None clears it), and refreshes
        verification. An identical put leaves the update timestamp unchanged.
        Pass ``expect_memory_id`` with the read version to refuse a missing or
        recreated row, even if its version matches. Explicit version zero with
        no ID creates only. A positive version alone cannot detect a replacement
        at the same version. Supplying either guard uses the guarded RPC without
        falling back on older daemons; the guarded RPC requires a version.
        Use :meth:`memory_put_result` to inspect the review disposition."""
        result = self.memory_put_result(
            path, name, body, meta, expect_version=expect_version,
            expect_memory_id=expect_memory_id, valid_until=valid_until,
        )
        _warn_if_memory_pending(result.review_disposition)
        return result.memory

    def memory_put_result(
        self, path: str, name: str, body: str, meta=None, *,
        expect_version: "int | None" = None,
        expect_memory_id: "str | None" = None,
        valid_until: "datetime.datetime | None" = None,
    ) -> _gen.control_pb.PutMemoryResponse:
        """Save as in :meth:`memory_put`, returning the full receipt without a warning."""
        req = _gen.control_pb.PutMemoryRequest(
            path=path, name=name, body=body, meta_json="" if meta is None else json.dumps(meta),
            expect_version=expect_version, expect_memory_id=expect_memory_id, valid_until=valid_until,
        )
        method = "PutMemory"
        if expect_memory_id is not None or expect_version is not None:
            method = "PutMemoryGuarded"
        return self._call_memory_once(method, req, _gen.control_pb.PutMemoryResponse)

    def memory_delete(self, path: str, name: str) -> None:
        """Tombstone one of the caller's memories.

        Use :meth:`memory_delete_result` to inspect the review disposition.
        """
        result = self.memory_delete_result(path, name)
        _warn_if_memory_pending(result.review_disposition)

    def memory_delete_result(
        self, path: str, name: str,
    ) -> _gen.control_pb.DeleteMemoryResponse:
        """Mutate as in :meth:`memory_delete`, returning the full receipt without a warning."""
        req = _gen.control_pb.DeleteMemoryRequest(path=path, name=name)
        return self._call_memory_once("DeleteMemory", req, _gen.control_pb.DeleteMemoryResponse)

    def memory_edit(self, path: str, name: str, old_string: str, new_string: str) -> _gen.control_pb.MemoryRow:
        """Replace one exact, unique substring atomically.

        Use :meth:`memory_edit_result` to inspect the review disposition.
        """
        result = self.memory_edit_result(path, name, old_string, new_string)
        _warn_if_memory_pending(result.review_disposition)
        return result.memory

    def memory_edit_result(
        self, path: str, name: str, old_string: str, new_string: str,
    ) -> _gen.control_pb.EditMemoryResponse:
        """Mutate as in :meth:`memory_edit`, returning the full receipt without a warning."""
        req = _gen.control_pb.EditMemoryRequest(path=path, name=name, old_string=old_string, new_string=new_string)
        return self._call_memory_once("EditMemory", req, _gen.control_pb.EditMemoryResponse)

    def memory_append(self, path: str, name: str, text: str) -> _gen.control_pb.MemoryRow:
        """Append text atomically, creating the memory if absent.

        Use :meth:`memory_append_result` to inspect the review disposition.
        """
        result = self.memory_append_result(path, name, text)
        _warn_if_memory_pending(result.review_disposition)
        return result.memory

    def memory_append_result(
        self, path: str, name: str, text: str,
    ) -> _gen.control_pb.AppendMemoryResponse:
        """Mutate as in :meth:`memory_append`, returning the full receipt without a warning."""
        req = _gen.control_pb.AppendMemoryRequest(path=path, name=name, text=text)
        return self._call_memory_once("AppendMemory", req, _gen.control_pb.AppendMemoryResponse)

    def memory_verify(self, path: str, name: str) -> _gen.control_pb.MemoryRow:
        """Refresh verification without changing the body or version."""
        req = _gen.control_pb.VerifyMemoryRequest(path=path, name=name)
        return self._call_memory_once("VerifyMemory", req, _gen.control_pb.VerifyMemoryResponse).memory

    def memory_paths(self, prefix: str = "", *, depth: int = 0) -> "list[_gen.control_pb.MemoryPath]":
        """List stored paths with counts of live memories and task rows under ``prefix``.

        An expired caller deadline returns ``deadline_exceeded`` without a
        page timeout message.
        """
        req = _gen.control_pb.MemoryPathsRequest(prefix=prefix, depth=depth)
        return self._call("MemoryPaths", req, _gen.control_pb.MemoryPathsResponse).paths

    def memory_paths_page(
        self, prefix: str = "", *, depth: int = 0, children: bool = False,
        include_memories: bool = False, limit: int = 200, page_token: str = "",
    ) -> _gen.control_pb.MemoryPathsResponse:
        """Fetch one page, never automatically following the token.

        ``children=True`` groups immediate child paths and counts live memories
        and task rows separately across each subtree. With ``include_memories=True``, direct memory
        previews follow the paths in the same page. Pass ``next_page_token``
        to fetch another page. An empty token means there is no next page.
        A page read that times out raises ``ConnectError`` with code
        ``deadline_exceeded`` and message ``memory path page timed out``.
        """
        req = _gen.control_pb.MemoryPathsRequest(
            prefix=prefix, depth=depth, children=children, include_memories=include_memories,
            limit=200 if limit == 0 else limit, page_token=page_token,
        )
        return self._call("MemoryPaths", req, _gen.control_pb.MemoryPathsResponse)

    def memory_move(
        self, from_path: str, from_name: str, to_path: str, to_name: str,
        *, expect_source_id: "str | None" = None,
    ) -> _gen.control_pb.MemoryRow:
        """Move a memory to an unused destination, optionally guarding its source UUID.

        Use :meth:`memory_move_result` to inspect the review disposition.
        """
        result = self.memory_move_result(from_path, from_name, to_path, to_name, expect_source_id=expect_source_id)
        _warn_if_memory_pending(result.review_disposition)
        return result.memory

    def memory_move_result(
        self, from_path: str, from_name: str, to_path: str, to_name: str,
        *, expect_source_id: "str | None" = None,
    ) -> _gen.control_pb.MoveMemoryResponse:
        """Move as in :meth:`memory_move`, returning the full receipt without a warning."""
        req = _gen.control_pb.MoveMemoryRequest(
            from_path=from_path, from_name=from_name, to_path=to_path, to_name=to_name,
            expect_source_id=expect_source_id,
        )
        return self._call_memory_once("MoveMemory", req, _gen.control_pb.MoveMemoryResponse)

    def memory_copy(self, from_path: str, from_name: str, to_path: str, to_name: str) -> _gen.control_pb.MemoryRow:
        """Copy a memory to an unused destination.

        Use :meth:`memory_copy_result` to inspect the review disposition.
        """
        result = self.memory_copy_result(from_path, from_name, to_path, to_name)
        _warn_if_memory_pending(result.review_disposition)
        return result.memory

    def memory_copy_result(
        self, from_path: str, from_name: str, to_path: str, to_name: str,
    ) -> _gen.control_pb.CopyMemoryResponse:
        """Mutate as in :meth:`memory_copy`, returning the full receipt without a warning."""
        req = _gen.control_pb.CopyMemoryRequest(from_path=from_path, from_name=from_name, to_path=to_path, to_name=to_name)
        return self._call_memory_once("CopyMemory", req, _gen.control_pb.CopyMemoryResponse)

    def memory_delete_tree(
        self, path: str, *, expect_count: int, lift_caps: bool | None = None,
    ) -> _gen.control_pb.DeleteMemoryTreeResponse:
        """Tombstone a subtree after confirming its live count (including zero).

        Use the target child row's aggregate from ``memory_paths_page(children=True)``.
        Inspect ``actual_count`` (None when absent) and ``conflicts`` before
        treating the receipt as a deletion. Only named humans may lift caps.
        """
        if expect_count is None or expect_count < 0:
            raise ValueError("expect_count is required and must be nonnegative")
        req = _gen.control_pb.DeleteMemoryTreeRequest(path=path, expect_count=expect_count, lift_caps=lift_caps)
        if lift_caps is True:
            self._require_memory_delete_lift_support()
        return self._call_memory_once("DeleteMemoryTree", req, _gen.control_pb.DeleteMemoryTreeResponse)

    def memory_delete_ids(self, ids: Iterable[str]) -> int:
        """Tombstone owned memories by ID and return the number removed.

        The legacy count hides conflicts; zero is ambiguous. Use
        ``memory_delete_ids_result`` for the batch ID and typed conflicts.
        """
        return self.memory_delete_ids_result(ids).deleted

    def memory_delete_ids_result(
        self, ids: Iterable[str], *, lift_caps: bool | None = None,
    ) -> _gen.control_pb.DeleteMemoriesResponse:
        """Tombstone owned memories by ID; return the full receipt including conflicts."""
        req = _gen.control_pb.DeleteMemoriesRequest(ids=list(ids), lift_caps=lift_caps)
        if lift_caps is True:
            self._require_memory_delete_lift_support()
        return self._call_memory_once("DeleteMemories", req, _gen.control_pb.DeleteMemoriesResponse)

    def list_pending_memories(
        self, *, limit: int = 0, page_token: str = "",
    ) -> _gen.control_pb.ListPendingMemoriesResponse:
        """Read one named-human review page and its opaque continuation token."""
        req = _gen.control_pb.ListPendingMemoriesRequest(limit=limit, page_token=page_token)
        return self._call_memory_once("ListPendingMemories", req, _gen.control_pb.ListPendingMemoriesResponse)

    def approve_memory(
        self, id: str, *, expect_review_generation: int, expect_pending_sha256: str, expect_live_sha256: str,
    ) -> _gen.control_pb.ApproveMemoryResponse:
        """Approve exactly the reviewed proposal; a stale proof is not retried."""
        req = _gen.control_pb.ApproveMemoryRequest(
            id=id, expect_review_generation=expect_review_generation,
            expect_pending_sha256=expect_pending_sha256, expect_live_sha256=expect_live_sha256,
        )
        return self._call_memory_once("ApproveMemory", req, _gen.control_pb.ApproveMemoryResponse)

    def reject_memory(
        self, id: str, *, expect_review_generation: int, expect_pending_sha256: str, expect_live_sha256: str,
    ) -> _gen.control_pb.RejectMemoryResponse:
        """Reject exactly the reviewed proposal; a stale proof is not retried."""
        req = _gen.control_pb.RejectMemoryRequest(
            id=id, expect_review_generation=expect_review_generation,
            expect_pending_sha256=expect_pending_sha256, expect_live_sha256=expect_live_sha256,
        )
        return self._call_memory_once("RejectMemory", req, _gen.control_pb.RejectMemoryResponse)

    def put_project_identity(
        self, slug: str, *, dirs: Iterable[str], remotes: Iterable[str],
    ) -> _gen.control_pb.PutProjectIdentityResponse:
        """Replace both sets of mappings for a project; empty sets clear mappings."""
        req = _gen.control_pb.PutProjectIdentityRequest(slug=slug, dirs=list(dirs), remotes=list(remotes))
        return self._call_memory_once("PutProjectIdentity", req, _gen.control_pb.PutProjectIdentityResponse)

    def list_memory_trash(
        self, *, limit: int = 0, page_token: str = "", batch_id: str | None = None,
    ) -> _gen.control_pb.ListMemoryTrashResponse:
        """Read one named-human trash page, optionally scoped to a delete batch."""
        req = _gen.control_pb.ListMemoryTrashRequest(limit=limit, page_token=page_token, batch_id=batch_id)
        return self._call_memory_once("ListMemoryTrash", req, _gen.control_pb.ListMemoryTrashResponse)

    def restore_memory(
        self, *, id: str | None = None, batch_id: str | None = None,
        selected_ids: Iterable[str] = (), restore_as_path: str | None = None, restore_as_name: str | None = None,
    ) -> _gen.control_pb.RestoreMemoryResponse:
        """Restore a memory or batch atomically; return any conflicts without retrying.

        Choose exactly one target. Selection applies only to batches; an
        empty selection restores the whole batch. Restore-as must give both
        path and name and target only one memory.
        """
        if (id is None) == (batch_id is None):
            raise ValueError("restore requires exactly one of id and batch_id")
        req = _gen.control_pb.RestoreMemoryRequest(
            id=id, batch_id=batch_id, selected_ids=list(selected_ids),
            restore_as_path=restore_as_path, restore_as_name=restore_as_name,
        )
        return self._call_memory_once("RestoreMemory", req, _gen.control_pb.RestoreMemoryResponse)

    def move_memory_tree(
        self, source: str = "", destination: str = "", *, inverse_batch_id: str = "",
        expect_count: int | None = None, lift_caps: bool | None = None,
    ) -> _gen.control_pb.MoveMemoryTreeResponse:
        """Move a subtree, or undo a rename by batch ID instead of naming paths.

        A present ``actual_count`` or nonempty ``conflicts`` means nothing moved.
        """
        req = _gen.control_pb.MoveMemoryTreeRequest(
            source=source, destination=destination, inverse_batch_id=inverse_batch_id,
            expect_count=expect_count, lift_caps=lift_caps,
        )
        return self._call_memory_once("MoveMemoryTree", req, _gen.control_pb.MoveMemoryTreeResponse)

    # ── model catalog ────────────────────────────────────────────────────────

    def list_models(self, provider: str = "", kind: str = "") -> "list":
        """The daemon's model catalog as ``ModelRow``s (``id`` is the
        ``provider/model`` string ``spawn`` takes). ``context_window`` and
        ``max_completion_tokens`` are optional fields: test with
        ``HasField("context_window")`` — absent means the daemon does not
        know, not zero. ``provider`` narrows to one provider; ``kind`` scopes
        which models that child kind can actually use ("" is the fundi
        default; a "claude" child resolves only Anthropic ids)."""
        req = _gen.control_pb.ListModelsRequest(provider=provider, kind=kind)
        return self._call("ListModels", req, _gen.control_pb.ListModelsResponse).models

    # ── routing policy rows ──────────────────────────────────────────────────

    def list_routes(self) -> "list":
        """The live routing-policy rows, one per model line, ordered by line.
        Readable by any caller — routing defaults name providers, not users.
        A row's line matches model ids equal to it or extending it with "-"
        ("z-ai/glm-5.3" also governs "z-ai/glm-5.3-flash")."""
        req = _gen.control_pb.ListRoutesRequest()
        return self._call("ListRoutes", req, _gen.control_pb.ListRoutesResponse).rows

    def set_route(self, model_line: str, spec: str) -> _gen.control_pb.RouteRow:
        """Write (or replace) the routing spec a model line resolves to, and
        return the stored row. ``spec`` is the bracket grammar of a model
        string, e.g. ``"sort=price,quant=fp8+"`` — the daemon validates it
        (the empty string is the zero spec) and refuses what it cannot parse
        with invalid_argument. Writing needs a user credential or the local
        socket."""
        req = _gen.control_pb.SetRouteRequest(model_line=model_line, spec=spec)
        return self._call("SetRoute", req, _gen.control_pb.SetRouteResponse).row

    def delete_route(self, model_line: str) -> None:
        """Remove the routing-policy row for a model line (appended as a
        tombstone — the history is kept). not_found when the line has no
        live row."""
        req = _gen.control_pb.DeleteRouteRequest(model_line=model_line)
        self._call("DeleteRoute", req, _gen.control_pb.DeleteRouteResponse)

    # ── model aliases ────────────────────────────────────────────────────────

    def list_model_aliases(self) -> "list":
        """The calling connection owner's model aliases as ``ModelAliasRow``s,
        ordered by name. An alias is a slash-free model name the owner (and
        the owner's children) resolves through: ``ds`` means whatever
        ``put_model_alias`` stored for it. Strictly per owner — no daemon-wide
        or fallback layer — and readable by any caller for its own owner."""
        req = _gen.control_pb.ListModelAliasesRequest()
        return self._call("ListModelAliases", req, _gen.control_pb.ListModelAliasesResponse).rows

    def put_model_alias(self, name: str, target: str) -> _gen.control_pb.ModelAliasRow:
        """Create or replace one alias for the calling connection's owner, and
        return the stored row (``created_at`` survives a replace). ``name`` is
        ``^[a-z0-9][a-z0-9._-]*$`` — no ``/``, no ``[``; ``target`` is a model
        string whose base names a provider (``openrouter/~deepseek/...``), so
        an alias never chains to another alias. Neither is resolved against
        the catalog at put; the daemon refuses a bad name or target with
        invalid_argument. Writing needs a user credential or the local socket:
        a child credential is permission_denied."""
        req = _gen.control_pb.PutModelAliasRequest(name=name, target=target)
        return self._call("PutModelAlias", req, _gen.control_pb.PutModelAliasResponse).row

    def delete_model_alias(self, name: str) -> None:
        """Remove one of the calling owner's aliases. not_found when the owner
        has no alias by that name; needs a user credential or the local
        socket, like ``put_model_alias``."""
        req = _gen.control_pb.DeleteModelAliasRequest(name=name)
        self._call("DeleteModelAlias", req, _gen.control_pb.DeleteModelAliasResponse)

    # ── executors installed over ssh ─────────────────────────────────────────

    def install_executor(
        self,
        target: str,
        *,
        via: "str | None" = None,
        name: "str | None" = None,
        root: "str | None" = None,
        labels: "dict | None" = None,
        admits: "str | None" = None,
        mode: str = "",
    ) -> dict:
        """Install an executor on the ssh ``target`` through a launcher
        executor, and return the new executor row as a dict once it has
        connected. ``via`` names the launcher (machine name or id; unset = the
        caller's default native executor), ``name`` the machine name (unset =
        the destination's host part), ``root`` the remote workspace root, and
        ``labels``/``admits`` the row's admission facts. A child may install
        through a launcher it can reach.

        ``mode`` picks the transport: ``""`` (the default) or ``"auto"`` probes
        the target for a route to the daemon and starts a self-dialling process
        when it has one, ``"direct"`` requires that form, and ``"tunnel"`` relays
        through the launcher. The value is sent unchanged — the daemon validates
        it and its message is the error a bad value raises. The row it returns
        carries ``install_mode`` and, once this daemon has launched it,
        ``last_launch``."""
        req = _gen.control_pb.InstallExecutorRequest(
            target=target,
            via=via or "",
            name=name or "",
            root=root or "",
            labels=_labels_wire(labels),
            admits=admits or "",
            mode=mode,
        )
        row = self._call(
            "InstallExecutor", req, _gen.control_pb.InstallExecutorResponse
        ).executor
        return row.to_dict() if row is not None else {}

    def uninstall_executor(self, executor: str) -> None:
        """Remove an executor installed over ssh, named by machine name or id.
        A child may uninstall only what its lineage installed."""
        req = _gen.control_pb.UninstallExecutorRequest(executor=executor)
        self._call("UninstallExecutor", req, _gen.control_pb.UninstallExecutorResponse)

    # ── provider login (per-user provider credentials) ───────────────────────

    def begin_provider_login(self, provider: str) -> _gen.control_pb.BeginProviderLoginResponse:
        """Start an OAuth login for one provider. ``provider`` is the NAME of a
        providers.toml entry whose KIND authenticates by login (e.g.
        ``openai-responses-chatgpt``). Returns the ``login_id`` to complete
        with, the ``authorize_url`` to open in a browser, and where the
        provider sends the browser back: listen on ``redirect_port`` at
        ``callback_path`` on every host in ``redirect_hosts`` (the redirect URI
        is fixed by the provider's registration) or accept a pasted redirect
        URL. The credential is stored against the calling user and is never
        returned: the daemon holds the tokens. Needs a user credential:
        ``failed_precondition`` when the profile has none, ``permission_denied``
        for a child's credential. A provider that is unknown, or whose entry
        does not login-authenticate, is ``invalid_argument``."""
        req = _gen.control_pb.BeginProviderLoginRequest(provider=provider)
        return self._call("BeginProviderLogin", req, _gen.control_pb.BeginProviderLoginResponse)

    def complete_provider_login(
        self, login_id: str, callback_query: str
    ) -> _gen.control_pb.CompleteProviderLoginResponse:
        """Finish the login ``begin_provider_login`` started, handing back the
        raw query string the provider redirected to loopback with
        (``callback_query``, leading ``?`` optional). Returns the ``provider``
        and the authenticated ``account_id``; the tokens stay in the daemon.
        ``not_found`` for a login id that is unknown, expired, or was begun by
        another user: one identical answer for all three, so no caller can
        probe which logins exist."""
        req = _gen.control_pb.CompleteProviderLoginRequest(login_id=login_id, callback_query=callback_query)
        return self._call("CompleteProviderLogin", req, _gen.control_pb.CompleteProviderLoginResponse)

    def delete_provider_credential(self, provider: str) -> None:
        """Delete the calling user's stored credential for one provider, so
        that provider's ``login``-authenticated kind stops resolving for this
        user's children, whose next turn then fails with the re-login error.
        ``not_found`` when the user has no credential stored for that provider
        name, whether or not the provider is configured: the delete never
        resolves the provider entry, so a login stored under a name removed
        from providers.toml can still be cleared."""
        req = _gen.control_pb.DeleteProviderCredentialRequest(provider=provider)
        self._call("DeleteProviderCredential", req, _gen.control_pb.DeleteProviderCredentialResponse)

    # ── MCP OAuth (per-user credentials for remote MCP servers) ──────────────

    def begin_mcp_login(
        self,
        config_path: str,
        server: str,
        scopes: "Iterable[str] | None" = None,
    ) -> _gen.control_pb.BeginMcpLoginResponse:
        """Start an OAuth login for one direct-url entry of an MCP config file.
        ``config_path`` is an ABSOLUTE path ON THE DAEMON HOST — the daemon
        reads that exact file and that exact ``mcpServers`` entry, so a client
        on another machine cannot upload its project config here. ``scopes``
        overrides what discovery would request; empty (the default) asks for
        the challenged scopes, else the resource's advertised ones.

        Returns the ``login_id`` to complete with, the ``authorize_url`` to open
        in a browser, and where the server sends the browser back: listen on
        ``redirect_port`` at ``callback_path`` on every host in
        ``redirect_hosts``, or accept a pasted redirect URL. The grant is stored
        against the CALLING USER and is never returned: no token, no client
        secret and no callback code crosses this seam.

        Needs a user credential: ``failed_precondition`` when the profile has
        none, ``permission_denied`` for a child's credential. A path the daemon
        cannot read, an entry it does not declare, and an entry that cannot log
        in here (a stdio server, a via_executor server, an entry with its own
        Authorization header) are all ``invalid_argument``. This call performs
        no network work until discovery starts, and it never prompts during a
        spawn — an explicit login is the only way a grant exists."""
        req = _gen.control_pb.BeginMcpLoginRequest(
            config_path=config_path, server=server, scopes=list(scopes) if scopes else []
        )
        return self._call("BeginMcpLogin", req, _gen.control_pb.BeginMcpLoginResponse)

    def complete_mcp_login(
        self, login_id: str, callback_query: str
    ) -> _gen.control_pb.CompleteMcpLoginResponse:
        """Finish one consent round of the login :meth:`begin_mcp_login`
        started, handing back the raw query string the server redirected to
        loopback with (``callback_query``, WITHOUT the leading ``?``: the daemon
        parses it as a query string, so a ``"?"`` would become part of the first
        key and the callback would be refused). A callback code is single use:
        replaying one is ``invalid_argument``.

        EXACTLY ONE OUTCOME. When ``continuation`` is set the login is not
        finished: nothing is stored yet, the same ``login_id`` carries on, and
        the continuation is another Begin-shaped descriptor (authorize URL, port,
        path, hosts) to drive another round. Only a response with no
        continuation is a success, and then ``server``, ``resource``,
        ``account_id`` (empty unless a validated source names one) and the sorted
        tool NAMES it serves are set.

        ``not_found`` for a login id that is unknown, expired, or was begun by
        another user: one identical answer for all three, so no caller can probe
        which logins exist. A refused consent round, a replayed callback and a
        callback that does not match the login's state/issuer are all
        ``invalid_argument``: the login is over and must be started again."""
        req = _gen.control_pb.CompleteMcpLoginRequest(login_id=login_id, callback_query=callback_query)
        return self._call("CompleteMcpLogin", req, _gen.control_pb.CompleteMcpLoginResponse)

    def delete_mcp_credential(
        self, config_path: str = "", server: str = "", resource: str = ""
    ) -> None:
        """Delete one of the calling user's stored MCP grants. Two exclusive
        forms: ``config_path`` + ``server`` resolves the configured direct-url
        entry and invalidates its endpoint (which also fences a first login
        still in flight), or ``resource`` names the canonical resource URL
        directly and touches no config at all — that is how a grant is removed
        once its project file is gone. Passing both, or neither, is
        ``invalid_argument``.

        A grant the caller does not have is ``not_found``. The local
        invalidation is what logout means: an upstream revocation that fails
        does not restore the grant, and the next authenticated MCP request from
        the user's children fails with the re-login hint."""
        req = _gen.control_pb.DeleteMcpCredentialRequest(
            config_path=config_path, server=server, resource=resource
        )
        self._call("DeleteMcpCredential", req, _gen.control_pb.DeleteMcpCredentialResponse)

    # ── script-child verbs (Report / Receive / SetResult) ────────────────────

    def report(self, kind: str, data) -> None:
        """Publish one progress report from a script child to its parent's
        event buffer (a top-level script appends to its own event log). The
        data — any JSON value — is serialized compactly; the daemon parses
        it after trimming whitespace, stores the trimmed value, and refuses
        anything over 4 KiB or malformed with invalid_argument (never
        truncated)."""
        if not isinstance(kind, str) or not kind:
            raise ValueError("report(kind, data): kind is required")
        req = _gen.control_pb.ReportRequest(kind=kind, data_json=json.dumps(data, separators=(",", ":")))
        self._call("Report", req, _gen.control_pb.ReportResponse)

    def note(self, child_id: str, text: str) -> None:
        """Send another agent a non-steering note: a daemon-injected,
        prompt-mode inbox row: an idle recipient starts a turn for it, and a busy
        recipient gets it when its current turn ends, which it does not
        interrupt. The target must be an agent the caller may
        READ (its own subtree, or another agent of the same owner) and never
        the caller itself: a foreign, unknown or ownerless-lineage target all
        get the same ``permission_denied``.

        Child credentials only (an operator has ``send``). ``text`` is
        delivered trimmed and capped at 4 KiB, so an empty or oversized note
        is ``invalid_argument`` and is never truncated. ``failed_precondition``
        for an exited recipient (a note does not resume it), and for a second
        note while the previous one to that same agent is still undelivered."""
        req = _gen.control_pb.NoteRequest(child_id=child_id, text=text)
        self._call("Note", req, _gen.control_pb.NoteResponse)

    def result(self, obj) -> None:
        """Store the calling script child's structured final result — verbatim
        JSON, ≤4 KiB, last write wins; the value present when the child
        settles rides the settle fragment and GetChild().result. Self-only:
        a user credential has no result to set."""
        req = _gen.control_pb.SetResultRequest(result_json=json.dumps(obj, separators=(",", ":")))
        self._call("SetResult", req, _gen.control_pb.SetResultResponse)

    def receive(self, child_id: "str | None" = None):
        """Yield the calling script child's inbox as it is delivered:
        ``ScriptMessage.Text`` rows (text, prompt/steer mode, the durable
        row id on ``message_ids``, attachments) and ``ScriptMessage.Stop``
        when the daemon stops the child — an inbox abort, the child entering
        shutting_down, or its exit. Each stop ENDS the stream, and the text
        rows ahead of an abort row in the same batch are delivered before it
        (work first, stop last; rows behind it are discarded) — so this
        generator ends right after a Stop and a caller reads it as the
        shutdown signal.

        Delivery is at-most-once: rows are consumed at the pull, so a stream
        that dies between pull and wire loses what it had not yet yielded.
        Unavailable gaps (a daemon restarting) are retried with bounded
        backoff per that contract.
        """
        req = _gen.control_pb.ReceiveRequest(child_id=child_id or "")
        while True:
            try:
                for payload in self._conn.stream(
                    "Receive", req.to_dict(), on_resume=lambda: None
                ):
                    msg = _gen.control_pb.ScriptMessage.from_dict(payload)
                    yield msg
                    if msg.stop is not None:
                        return
                return  # clean stream end without a stop: the run is over
            except StreamEnded:
                # A stream truncated without its end-of-stream envelope is
                # not caller-visible (see StreamEnded's docstring): treat it
                # as the clean end it can only mean here — the run is over.
                return
            except ConnectError as exc:
                if exc.code != CODE_DEADLINE_EXCEEDED:
                    raise
                # A quiet window (the idle-read budget) — not an error: the
                # stream re-opens and pulls again. Unavailable gaps restart
                # inside stream() on the bounded budget.

    # ── settling ─────────────────────────────────────────────────────────────

    def settled(self, children: "Iterable[str] | None" = None):
        """Yield a Settle per child as it settles (reaches ``idle`` or
        ``exited``), watching each with a server-stream of its durable
        settle events — agent_status for a fundi or claude child,
        child_exited for a script child (whose whole life is one run, so its
        exit is its settle).

        A child CLOSED during the watch settles as ``"closed"``: closing
        finalizes a child (another client's close, ``rafiki forget``, the
        daemon's grace reaper), it leaves the daemon's store, and nothing more
        is ever published for it — so this is the terminal outcome a wait must
        not sit past. A child that had ALREADY left the store when the watch
        began is not settled but raised (``not_found``), like any other read of
        a child that no longer exists.

        Each child is polled first (GetChild): one that has already settled
        is reported at once; the rest are streamed from the child's current
        latest_ordinal, so a settle that lands between the poll and the
        stream's open is replayed by the cursor rather than missed. Children
        are watched in the order given — ``settled()`` yields in watch
        order, not settle order; ``wait()`` is the all-at-once form.

        A child this client sent a prompt (``send()``, or ``spawn()`` with a
        prompt) settles only on the turn that prompt started: its idle
        counts once a busy status follows the send, so the idle a fresh
        child reports before its prompt is picked up is not a settle.
        """
        ids = list(children) if children is not None else []
        if not ids:
            ids = [c.child_id for c in self.list()]
        for child_id in ids:
            yield from self._settle_one(child_id)

    def wait(self, children: "Iterable[str]", *, timeout: "float | None" = None) -> "dict[str, str]":
        """Block until every named child has settled; returns child_id →
        final state (``"idle"``, ``"exited"``, or ``"closed"`` for a child
        closed during the wait). ``timeout`` bounds the WHOLE wait (seconds)."""
        ids = list(children)
        out: dict = {}
        deadline = None if timeout is None else time.monotonic() + timeout
        for child_id in ids:
            budget = None if deadline is None else max(0.0, deadline - time.monotonic())
            for settle in self._settle_one(child_id, timeout=budget):
                out[settle.child_id] = settle.state
        return out

    def _settle_one(self, child_id: str, *, timeout: "float | None" = None):
        """Watch one child to its settle, cursor-replayed so a settle that
        lands during a reconnect is seen rather than waited past forever.

        After this client sent the child a prompt, idle only counts once a
        busy status has been seen above the prompt's floor ordinal — the same
        working -> idle transition the daemon's own subagent-settled
        notification fires on. Exited always settles."""
        floor = self._prompt_floor.get(child_id)
        busy = False

        def settles(state: str) -> bool:
            return state == "exited" or (state in SETTLED_STATES and (floor is None or busy))

        def done(state: str, exit_code=None) -> Settle:
            self._prompt_floor.pop(child_id, None)
            return Settle(child_id, state, exit_code)

        def poll_after_a_stream() -> "object | None":
            """The child's summary, or None when it has left the store.

            Only used AFTER the first poll succeeded, so NotFound here can only
            mean a close landed during the watch: that is a terminal settle, not
            an error. The first poll still raises, because a child this client
            never had (a typo, someone else's id) is not a close."""
            try:
                return self.get(child_id)
            except ConnectError as exc:
                if exc.code == CODE_NOT_FOUND:
                    return None
                raise

        summary = self.get(child_id)
        if settles(summary.status):
            yield done(summary.status)
            return
        last_ordinal = floor if floor is not None else _latest_ordinal(summary)
        deadline = None if timeout is None else time.monotonic() + timeout

        seen = last_ordinal

        def remaining() -> float:
            # The idle-read budget for one attempt: the WAIT budget's
            # remainder when there is one (a quiet child raises
            # deadline_exceeded when the budget is spent). Untimed, the
            # budget is 0.0 — which _stream_once turns into read=None, an
            # INFINITE read timeout, NOT the transport's stream_idle
            # default. That unbounded wait is deliberate on a unix socket
            # (death is EOF, so the read always ends), but on a remote TCP
            # endpoint a silently-dropped connection would hang it forever,
            # so untimed watches there get REMOTE_IDLE_CEILING instead.
            if deadline is None:
                return 0.0 if self._conn.is_unix else REMOTE_IDLE_CEILING
            return max(0.05, deadline - time.monotonic())

        def request() -> dict:
            # Built per attempt from the last ordinal seen, so a re-open after
            # a mid-stream unavailability (a daemon restarting) replays only
            # what this watch has not had.
            return _gen.control_pb.StreamEventsRequest(
                subject=_gen.control_pb.EventSubject(child=child_id),
                tier="EVENT_TIER_DURABLE",
                types=SETTLE_EVENT_TYPES,
                cursor=_gen.control_pb.EventCursor(ordinals={child_id: seen}),
            ).to_dict()

        while True:
            try:
                for event in self._conn.stream(
                    "StreamEvents", request, read_timeout=remaining(), on_resume=lambda: None
                ):
                    ev = _gen.event_pb.Event.from_dict(event)
                    state = None
                    exit_code = None
                    if ev.agent_status is not None:
                        state = ev.agent_status.state
                    elif ev.child_exited is not None:
                        # A script child's settle: its exit IS its result.
                        state = "exited"
                        exit_code = ev.child_exited.exit_code
                    elif ev.child_closed is not None:
                        # Closed, not exited: the child left the daemon's
                        # store, so nothing more will ever be published for it.
                        # This is terminal and unrecoverable -- the child can
                        # never be resumed -- and without it the watch would sit
                        # here until its timeout.
                        yield done(CLOSED_STATE)
                        return
                    if state is None:
                        continue
                    if ev.ordinal is not None:
                        seen = max(seen, ev.ordinal)
                    if state not in SETTLED_STATES:
                        busy = True
                    elif settles(state):
                        yield done(state, exit_code)
                        return
                # Clean stream end without a settle: poll once more, in case
                # the terminal status -- or a close -- raced the stream closed.
                summary = poll_after_a_stream()
                if summary is None:
                    yield done(CLOSED_STATE)
                    return
                if settles(summary.status):
                    yield done(summary.status)
                    return
                continue
            except StreamEnded:
                # Truncated without an end-of-stream envelope: not
                # caller-visible (StreamEnded's docstring). Treat it as the
                # clean end it can only mean here: poll once for a settle
                # that raced the stream closed, else keep watching.
                summary = poll_after_a_stream()
                if summary is None:
                    yield done(CLOSED_STATE)
                    return
                if settles(summary.status):
                    yield done(summary.status)
                    return
                continue
            except ConnectError as exc:
                if exc.code != CODE_DEADLINE_EXCEEDED:
                    raise
                if deadline is not None and time.monotonic() >= deadline:
                    raise TimeoutError(
                        "child %s did not settle within the wait timeout" % child_id
                    ) from exc
                # A quiet window inside an untimed wait: re-open and keep
                # watching from the last ordinal seen.


# Fields a stored preset row carries that a put never sets: accepted (so a
# `rafiki preset get -j` document round-trips) and dropped.
_PRESET_READ_ONLY = ("version", "written_by_child", "created_at", "deleted_at")
_PRESET_LISTS = ("tools", "skills", "mcp_servers")


def _preset_from_dict(d: dict) -> _gen.control_pb.PresetRow:
    fields = {f.name for f in dataclasses.fields(_gen.control_pb.PresetRow)}
    unknown = sorted(set(d) - fields)
    if unknown:
        raise ValueError("preset: unknown field(s) %s" % ", ".join(unknown))
    kw = {k: v for k, v in d.items() if k not in _PRESET_READ_ONLY}
    for k in _PRESET_LISTS:
        # Tri-state: absent/None stays None (the kind's default, everything);
        # a list — empty included — is an explicit allowlist.
        if kw.get(k) is not None:
            kw[k] = _gen.control_pb.StringList(items=[str(x) for x in kw[k]])
    return _gen.control_pb.PresetRow(**kw)


def _script_spec(spec) -> _gen.control_pb.SpawnRequest.ScriptSpec:
    if isinstance(spec, _gen.control_pb.SpawnRequest.ScriptSpec):
        return spec
    if isinstance(spec, dict):
        return _gen.control_pb.SpawnRequest.ScriptSpec(
            repo=str(spec.get("repo", "")),
            script=str(spec.get("script", "")),
            modules=[str(m) for m in spec.get("modules") or []],
            args=[str(a) for a in spec.get("args") or []],
        )
    raise ValueError("script spec: a dict {repo, script, modules, args} or a SpawnRequest.ScriptSpec")


def _block_from_dict(d: dict) -> _gen.event_pb.ContentBlock:
    """One content block from a dict shaped like the wire: {"text": {...}} /
    {"image": {...}} / a full ContentBlock mapping."""
    if "text" in d and isinstance(d["text"], dict):
        return _gen.event_pb.ContentBlock(index=d.get("index", 0), text=_gen.event_pb.TextBlock(**d["text"]))
    if "image" in d and isinstance(d["image"], dict):
        img = dict(d["image"])
        return _gen.event_pb.ContentBlock(index=d.get("index", 0), image=_gen.event_pb.ImageBlock(**img))
    return _gen.event_pb.ContentBlock.from_dict(d)
