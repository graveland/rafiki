# SPDX-License-Identifier: Apache-2.0

import base64
import datetime
import json
import threading
import warnings
from collections import deque
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

import rafiki.client as sdk_client
from rafiki import Client, ConnectError, RafikiMemoryReviewWarning, control_pb as pb
from rafiki.connect import EPOCH, EPOCH_HEADER


@pytest.fixture
def wire(monkeypatch, request):
    seen, replies = [], deque()
    fallback, token = getattr(request, "param", (lambda *_: (500, {"code": "internal"}), "fixture-user"))

    class Stub(BaseHTTPRequestHandler):
        def do_POST(self):
            assert self.headers[EPOCH_HEADER] == EPOCH
            assert self.headers["Authorization"] == f"Bearer {token}"
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            seen.append((self.path, payload))
            status, body = replies.popleft() if replies else fallback(self.path, payload)
            if status is None:
                # The server consumed the request but never delivered a response.
                self.close_connection = True
                return
            self.send_response(status)
            self.send_header(EPOCH_HEADER, EPOCH)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(body).encode())

    monkeypatch.setenv("no_proxy", "127.0.0.1")
    with HTTPServer(("127.0.0.1", 0), Stub) as server:
        worker = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
        worker.start()
        client = Client(f"http://127.0.0.1:{server.server_port}", token=token, max_attempts=3)
        try:
            yield client, seen, replies
        finally:
            client._conn.close()
            server.shutdown()
            worker.join()


GEN = 2**53 + 1
PENDING_SHA = "a" * 64
LIVE_SHA = "b" * 64
WHEN = "2026-12-02T12:13:14.125Z"
TIME = datetime.datetime(2026, 12, 2, 12, 13, 14, 125000, tzinfo=datetime.timezone.utc)
OCCUPIED = {"kind": "MEMORY_CONFLICT_KIND_OCCUPIED", "id": "other", "path": "user.work.note"}
PROOF = dict(expect_review_generation=GEN, expect_pending_sha256=PENDING_SHA, expect_live_sha256=LIVE_SHA)


def assert_requests(seen, expected):
    assert seen == [(f"/rafiki.v1.Control/{rpc}", request) for rpc, request in expected]


def test_memory_paths_page_sends_node_query(wire):
    c, seen, reply = wire
    reply.append((200, {"paths": [{"path": "user.work", "memory": True, "memories": 3, "tasks": 2},
                                  {"path": "user.other", "tasks": 1}], "nextPageToken": "next"}))
    page = c.memory_paths_page("user", children=True, limit=2, page_token="previous")
    assert page.paths == [pb.MemoryPath(path="user.work", memory=True, memories=3, tasks=2),
                          pb.MemoryPath(path="user.other", tasks=1)]
    assert page.next_page_token == "next"
    assert_requests(seen, [("MemoryPaths", {"prefix": "user", "children": True,
                                            "limit": 2, "pageToken": "previous"})])


def test_review_and_identity_wire(wire):
    c, seen, reply = wire
    reply.extend([
        (200, {"pending": [{"id": "m", "reviewGeneration": str(GEN), "pendingSha256": PENDING_SHA,
                            "liveSha256": LIVE_SHA, "pendingDelete": True, "pendingAt": WHEN,
                            "pendingByKind": "MEMORY_ACTOR_KIND_CHILD_AGENT"}], "nextPageToken": "next"}),
        (200, {"batchId": "batch"}),
        (200, {}),
        (200, {"memory": {"path": "projects.demo.identity"}}),
    ])
    page = c.list_pending_memories(limit=1, page_token="previous")
    assert page.next_page_token == "next"
    row, = page.pending
    assert row.pending_at == TIME
    assert row.pending_delete and row.pending_by_kind == "MEMORY_ACTOR_KIND_CHILD_AGENT"
    proof = dict(expect_review_generation=row.review_generation,
                 expect_pending_sha256=row.pending_sha256, expect_live_sha256=row.live_sha256)
    assert c.approve_memory(row.id, **proof) == pb.ApproveMemoryResponse(batch_id="batch")
    assert c.reject_memory(row.id, **proof).memory is None
    identity = c.put_project_identity("demo", dirs=["box:/home/demo"], remotes=["team/demo"])
    assert identity.memory.path == "projects.demo.identity"
    expected_proof = {"id": "m", "expectReviewGeneration": str(GEN),
                      "expectPendingSha256": PENDING_SHA, "expectLiveSha256": LIVE_SHA}
    assert_requests(seen, [
        ("ListPendingMemories", {"limit": 1, "pageToken": "previous"}),
        ("ApproveMemory", expected_proof), ("RejectMemory", expected_proof),
        ("PutProjectIdentity", {"slug": "demo", "dirs": ["box:/home/demo"], "remotes": ["team/demo"]}),
    ])


def test_trash_restore_move_and_delete_wire(wire):
    c, seen, reply = wire
    reply.extend([
        (200, {"nextPageToken": "next", "entries": [{"id": "m", "batchId": "b", "deletedAt": WHEN,
                                                    "moveTombstone": True}]}),
        (200, {"conflicts": [OCCUPIED]}),
        (200, {"restored": "1", "batchId": "b"}),
        (200, {"actualCount": "0"}),
        (200, {"movedMemories": str(GEN), "movedTasks": "3", "batchId": "rn", "warnings": ["old slug"]}),
        (200, {"actualCount": "0"}),
        (200, {}),  # named-human review probe
        (200, {"deleted": 1, "batchId": "b"}),
        (200, {"deleted": 2}),
    ])
    page = c.list_memory_trash(limit=2, page_token="previous", batch_id="b")
    assert page.next_page_token == "next"
    assert page.entries[0].deleted_at == TIME and page.entries[0].move_tombstone
    with pytest.raises(ValueError, match="exactly one"):
        c.restore_memory(id="m", batch_id="b")
    conflict = c.restore_memory(id="m")
    assert conflict.restored == 0 and conflict.conflicts == [pb.MemoryConflict.from_dict(OCCUPIED)]
    restored = c.restore_memory(batch_id="b", selected_ids=["m"], restore_as_path="user.work.new")
    assert restored == pb.RestoreMemoryResponse(restored=1, batch_id="b")
    assert c.move_memory_tree("user.work", "user.other", expect_count=0, lift_caps=False).actual_count == 0
    inverse = c.move_memory_tree(inverse_batch_id="older")
    assert inverse == pb.MoveMemoryTreeResponse(moved_memories=GEN, moved_tasks=3, batch_id="rn", warnings=["old slug"])
    assert c.memory_delete_tree("user.work", expect_count=0, lift_caps=False).actual_count == 0
    assert c.memory_delete_ids_result(["m"], lift_caps=True) == pb.DeleteMemoriesResponse(deleted=1, batch_id="b")
    assert c.memory_delete_ids(["m", "n"]) == 2
    assert_requests(seen, [
        ("ListMemoryTrash", {"batchId": "b", "pageToken": "previous", "limit": 2}),
        ("RestoreMemory", {"id": "m"}),
        ("RestoreMemory", {"batchId": "b", "selectedIds": ["m"], "restoreAsPath": "user.work.new"}),
        ("MoveMemoryTree", {"source": "user.work", "destination": "user.other", "expectCount": "0", "liftCaps": False}),
        ("MoveMemoryTree", {"inverseBatchId": "older"}),
        ("DeleteMemoryTree", {"path": "user.work", "expectCount": 0, "liftCaps": False}),
        ("ListPendingMemories", {"limit": 1}),
        ("DeleteMemories", {"ids": ["m"], "liftCaps": True}),
        ("DeleteMemories", {"ids": ["m", "n"]}),
    ])


@pytest.mark.parametrize("status,code,message", [
    (400, "failed_precondition", "memory review is stale; refresh before deciding again"),
    (404, "unimplemented", "unknown procedure"),
    (503, "unavailable", "response unavailable"),
])
def test_mutation_error_never_replays_or_falls_back(wire, status, code, message):
    c, seen, reply = wire
    reply.append((status, {"code": code, "message": message}))
    with pytest.raises(ConnectError) as exc:
        c.approve_memory("m", **PROOF)
    assert (exc.value.code, exc.value.status, exc.value.message, exc.value.reason) == (code, status, message, "")
    assert_requests(seen, [("ApproveMemory", {"id": "m", "expectReviewGeneration": str(GEN),
                                              "expectPendingSha256": PENDING_SHA, "expectLiveSha256": LIVE_SHA})])


def test_opt_in_preview_wire(wire):
    c, seen, reply = wire
    reply.append((200, {}))  # valid empty probe, not the returned preview
    reply.append((200, {
        "text": "instruction", "project": "demo",
        "stats": {"autoLoadBytes": "11", "autoLoadBudgetBytes": "1024", "omittedCount": "1"},
        "entries": [{"id": "m", "section": "auto-load", "bytes": "11"}],
        "candidates": [{"rule": "identity-dir", "slug": "demo", "detail": "box:/work"}],
        "pending": [{"id": "m", "pendingBody": "instruction", "reviewGeneration": str(GEN)}],
    }))
    preview = c.render_memory(
        pb.MemoryProjectFacts(cwd="/work", machine_name="box"), section="auto-load", include_pending=True,
        preview_profile=pb.MemoryPreviewProfile(kind="MEMORY_PREVIEW_KIND_CHILD", tool_subset=pb.MemoryPreviewToolSubset()),
    )
    assert preview.text == "instruction" and preview.stats.auto_load_bytes == 11
    assert preview.stats.auto_load_budget_bytes == 1024 and preview.stats.omitted_count == 1
    assert preview.entries[0].bytes == 11 and preview.candidates[0].slug == "demo"
    assert preview.pending[0].pending_body == "instruction" and preview.pending[0].review_generation == GEN
    assert_requests(seen, [("RenderMemory", {"section": "auto-load"}), ("RenderMemory", {
        "facts": {"cwd": "/work", "machineName": "box"}, "section": "auto-load", "includePending": True,
        "previewProfile": {"kind": "MEMORY_PREVIEW_KIND_CHILD", "toolSubset": {}},
    })])


@pytest.mark.parametrize("status,code", [(403, "permission_denied"), (503, "unavailable")])
def test_capability_failure_stops_before_legacy_routes(wire, status, code):
    c, seen, reply = wire
    for invoke, probe in [
        (lambda: c.render_memory(include_pending=True), ("RenderMemory", {"section": "auto-load"})),
        (lambda: c.render_memory(section="auto-load"), ("RenderMemory", {"section": "auto-load"})),
        (lambda: c.render_memory(preview_profile=pb.MemoryPreviewProfile()), ("RenderMemory", {"section": "auto-load"})),
        (lambda: c.render_memory(pb.MemoryProjectFacts(machine_name="box")), ("RenderMemory", {"section": "auto-load"})),
        (lambda: c.memory_delete_tree("user.work", expect_count=1, lift_caps=True), ("ListPendingMemories", {"limit": 1})),
        (lambda: c.memory_delete_ids_result(["m"], lift_caps=True), ("ListPendingMemories", {"limit": 1})),
    ]:
        seen.clear()
        reply.append((status, {"code": code, "message": "probe refused"}))
        with pytest.raises(ConnectError) as exc:
            invoke()
        assert (exc.value.code, exc.value.status, exc.value.message) == (code, status, "probe refused")
        assert_requests(seen, [probe])


def old_daemon(path, payload):
    method = path.rsplit("/", 1)[-1]
    if method == "RenderMemory":
        if payload.get("section", "") not in ("", "all", "index"):
            return 400, {"code": "invalid_argument", "message": "section must be all or index"}
        # Ignores pending/profile/machine fields; a direct call lies about the preview.
        return 200, {"text": "legacy interactive preview"}
    if method in ("DeleteMemoryTree", "DeleteMemories"):
        # Ignores liftCaps; an unsafe client would reach a successful old write.
        return 200, {"deleted": 1}
    return 404, {"code": "unimplemented", "message": "unknown procedure"}


@pytest.mark.parametrize("wire", [(old_daemon, "fixture-user")], indirect=True)
def test_old_daemon_never_receives_opted_in_legacy_requests(wire):
    c, seen, _ = wire
    assert c.render_memory().text == "legacy interactive preview"
    for options in [{"include_pending": True}, {"preview_profile": pb.MemoryPreviewProfile()}]:
        with pytest.raises(ConnectError) as exc:
            c.render_memory(**options)
        assert (exc.value.code, exc.value.status, exc.value.message) == (
            "invalid_argument", 400, "section must be all or index",
        )
    for delete in [lambda: c.memory_delete_tree("user.work", expect_count=1, lift_caps=True),
                   lambda: c.memory_delete_ids_result(["m"], lift_caps=True)]:
        with pytest.raises(ConnectError) as exc:
            delete()
        assert (exc.value.code, exc.value.status, exc.value.message) == ("unimplemented", 404, "unknown procedure")
    assert_requests(seen, [
        ("RenderMemory", {"section": "all"}),
        ("RenderMemory", {"section": "auto-load"}), ("RenderMemory", {"section": "auto-load"}),
        ("ListPendingMemories", {"limit": 1}), ("ListPendingMemories", {"limit": 1}),
    ])


def test_success_is_not_cached_and_render_error_is_not_retried(wire):
    c, seen, reply = wire
    reply.extend([
        (200, {}), (503, {"code": "unavailable", "message": "render reply unavailable"}),
        (200, {}), (403, {"code": "permission_denied", "message": "named human required for pending"}),
        (400, {"code": "invalid_argument", "message": "section must be all or index"}),
    ])
    for code in ["unavailable", "permission_denied", "invalid_argument"]:
        with pytest.raises(ConnectError) as exc:
            c.render_memory(include_pending=True)
        assert exc.value.code == code
    assert_requests(seen, [
        ("RenderMemory", {"section": "auto-load"}),
        ("RenderMemory", {"section": "all", "includePending": True}),
        ("RenderMemory", {"section": "auto-load"}),
        ("RenderMemory", {"section": "all", "includePending": True}),
        ("RenderMemory", {"section": "auto-load"}),
    ])


def test_lifted_delete_is_not_retried_after_successful_probe(wire):
    c, seen, reply = wire
    reply.extend([(200, {}), (503, {"code": "unavailable", "message": "delete reply unavailable"})])
    with pytest.raises(ConnectError) as exc:
        c.memory_delete_tree("user.work", expect_count=1, lift_caps=True)
    assert (exc.value.code, exc.value.message) == ("unavailable", "delete reply unavailable")
    assert_requests(seen, [
        ("ListPendingMemories", {"limit": 1}),
        ("DeleteMemoryTree", {"path": "user.work", "expectCount": 1, "liftCaps": True}),
    ])


def interactive_preview_daemon(path, payload):
    if not path.endswith("/RenderMemory") or payload.get("includePending"):
        return 403, {"code": "permission_denied", "message": "named human required"}
    return 200, {"text": "owner-only preview"}


@pytest.mark.parametrize("wire", [(interactive_preview_daemon, "fixture-interactive")], indirect=True)
def test_interactive_caller_simulates_child_but_cannot_read_pending(wire):
    c, seen, _ = wire
    profile = pb.MemoryPreviewProfile(kind="MEMORY_PREVIEW_KIND_CHILD")
    assert c.render_memory(preview_profile=profile).text == "owner-only preview"
    with pytest.raises(ConnectError) as exc:
        c.render_memory(preview_profile=profile, include_pending=True)
    assert (exc.value.code, exc.value.status, exc.value.message) == ("permission_denied", 403, "named human required")
    expected = {"section": "all", "previewProfile": {"kind": "MEMORY_PREVIEW_KIND_CHILD"}}
    assert_requests(seen, [
        ("RenderMemory", {"section": "auto-load"}),
        ("RenderMemory", expected),
        ("RenderMemory", {"section": "auto-load"}),
        ("RenderMemory", {**expected, "includePending": True}),
    ])


def deny_child_render(path, _payload):
    assert path == "/rafiki.v1.Control/RenderMemory"
    return 403, {"code": "permission_denied", "message": "user credential required"}


@pytest.mark.parametrize("wire", [(deny_child_render, "fixture-child")], indirect=True)
def test_child_credential_does_not_gain_authority_from_child_profile(wire):
    c, seen, _ = wire
    profile = pb.MemoryPreviewProfile(kind="MEMORY_PREVIEW_KIND_CHILD")
    with pytest.raises(ConnectError) as exc:
        c.render_memory(preview_profile=profile)
    assert (exc.value.code, exc.value.status, exc.value.message) == (
        "permission_denied", 403, "user credential required",
    )
    assert_requests(seen, [("RenderMemory", {"section": "auto-load"})])


REVIEW_REMINDER = "Saved. This entry takes effect only after the user approves it; tell the user."
PENDING = "MEMORY_REVIEW_DISPOSITION_PENDING"
INSTRUCTION = "user.auto-load.m"
ORDINARY = "user.work.m"
PROPOSAL = "unapproved proposal text"
KEY = {"path": INSTRUCTION}
TRANSFER = {"fromPath": ORDINARY, "toPath": INSTRUCTION}


@pytest.mark.parametrize("full_receipt", [False, True], ids=["legacy", "receipt"])
@pytest.mark.parametrize("outcome", ["pending", "absent", "live", "disconnect", "unavailable"])
@pytest.mark.parametrize("verb,args,kwargs,rpc,payload,response_cls", [
    pytest.param("put", (INSTRUCTION, PROPOSAL), {"meta": {"tag": "x"}, "valid_until": TIME},
                 "PutMemory", {**KEY, "body": PROPOSAL, "metaJson": '{"tag": "x"}', "validUntil": "2026-12-02T12:13:14.125000Z"},
                 pb.PutMemoryResponse, id="put"),
    pytest.param("put", (INSTRUCTION, PROPOSAL), {"expect_version": 0},
                 "PutMemoryGuarded", {**KEY, "body": PROPOSAL, "expectVersion": "0"},
                 pb.PutMemoryResponse, id="put-guarded-create"),
    pytest.param("put", (INSTRUCTION, PROPOSAL), {"expect_version": GEN},
                 "PutMemoryGuarded", {**KEY, "body": PROPOSAL, "expectVersion": str(GEN)},
                 pb.PutMemoryResponse, id="put-version-only"),
    pytest.param("put", (INSTRUCTION, PROPOSAL), {"expect_version": GEN, "expect_memory_id": "id"},
                 "PutMemoryGuarded", {**KEY, "body": PROPOSAL, "expectVersion": str(GEN), "expectMemoryId": "id"},
                 pb.PutMemoryResponse, id="put-guarded-update"),
    pytest.param("edit", (INSTRUCTION, "old", PROPOSAL), {},
                 "EditMemory", {**KEY, "oldString": "old", "newString": PROPOSAL},
                 pb.EditMemoryResponse, id="edit"),
    pytest.param("append", (INSTRUCTION, PROPOSAL), {},
                 "AppendMemory", {**KEY, "text": PROPOSAL}, pb.AppendMemoryResponse, id="append"),
    pytest.param("delete", (INSTRUCTION,), {}, "DeleteMemory", KEY, pb.DeleteMemoryResponse, id="delete"),
    pytest.param("move", (ORDINARY, INSTRUCTION), {"expect_source_id": "id"},
                 "MoveMemory", {**TRANSFER, "expectSourceId": "id"}, pb.MoveMemoryResponse, id="move-in"),
    pytest.param("move", (ORDINARY, INSTRUCTION), {},
                 "MoveMemory", TRANSFER, pb.MoveMemoryResponse, id="move-unguarded"),
    pytest.param("copy", (ORDINARY, INSTRUCTION), {},
                 "CopyMemory", TRANSFER, pb.CopyMemoryResponse, id="copy-in"),
    pytest.param("copy", (INSTRUCTION, ORDINARY), {},
                 "CopyMemory", {**TRANSFER, "fromPath": INSTRUCTION, "toPath": ORDINARY},
                 pb.CopyMemoryResponse, id="copy-out"),
])
def test_memory_mutation_receipts(wire, verb, args, kwargs, rpc, payload, response_cls, full_receipt, outcome):
    # These are transport fixtures, not a daemon policy emulator: only the
    # response indicates review, even when a key looks like an instruction.
    c, seen, reply = wire
    invoke = getattr(c, f"memory_{verb}" + ("_result" if full_receipt else ""))
    pending = outcome == "pending"
    disposition = {
        "pending": PENDING, "live": "MEMORY_REVIEW_DISPOSITION_UNSPECIFIED",
    }.get(outcome)
    body, expected = {}, {}
    row = None
    if verb != "delete":
        live = {"id": "id", "path": payload.get("toPath", INSTRUCTION), "body": "live text"}
        body["memory"] = live
        row = expected["memory"] = pb.MemoryRow.from_dict(live)
    if disposition is not None:
        body["reviewDisposition"] = expected["review_disposition"] = disposition
    if outcome == "live" and verb in ("delete", "move"):
        body["batchId"] = expected["batch_id"] = "tombstone-batch"
    if outcome == "disconnect":
        reply.append((None, None))
    elif outcome == "unavailable":
        reply.append((503, {"code": "unavailable", "message": "reply unavailable"}))
    else:
        reply.append((200, body))

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        if outcome in ("disconnect", "unavailable"):
            with pytest.raises(ConnectError) as exc:
                invoke(*args, **kwargs)
            assert exc.value.code == "unavailable"
            assert exc.value.status == (None if outcome == "disconnect" else 503)
        else:
            result = invoke(*args, **kwargs)
            if full_receipt:
                assert result == response_cls(**expected)
                assert result.to_dict() == body  # absent fields stay absent
            elif row is None:
                assert result is None
            else:
                assert isinstance(result, pb.MemoryRow) and result == row

    assert [(w.category, str(w.message)) for w in caught] == (
        [(RafikiMemoryReviewWarning, REVIEW_REMINDER)] if pending and not full_receipt else []
    )
    assert_requests(seen, [(rpc, payload)])


@pytest.mark.parametrize("method", ["memory_put", "memory_put_result"])
def test_guarded_put_does_not_fall_back_on_old_daemon(wire, method):
    c, seen, reply = wire
    reply.append((404, {"code": "unimplemented", "message": "unknown procedure"}))
    with pytest.raises(ConnectError) as exc:
        getattr(c, method)(INSTRUCTION, PROPOSAL, expect_version=0)
    assert exc.value.code == "unimplemented"
    assert_requests(seen, [("PutMemoryGuarded", {**KEY, "body": PROPOSAL, "expectVersion": "0"})])


def test_legacy_pending_warning_does_not_echo_caller_source(wire):
    c, seen, reply = wire
    reply.append((200, {"reviewDisposition": PENDING}))
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", RafikiMemoryReviewWarning)
        assert c.memory_append(INSTRUCTION, "literal private proposal") is None
    warning, = caught
    rendered = warnings.formatwarning(warning.message, warning.category, warning.filename, warning.lineno)
    assert f"RafikiMemoryReviewWarning: {REVIEW_REMINDER}" in rendered
    assert "literal private proposal" not in rendered
    assert_requests(seen, [("AppendMemory", {**KEY, "text": "literal private proposal"})])


def test_default_review_warning_filter_shows_first_pending_call_per_verb(wire, monkeypatch):
    c, seen, reply = wire
    reply.extend([(200, {"reviewDisposition": PENDING})] * 4)
    # Restore the module registry and pytest's warning filters after exercising
    # Python's default action for this warning category.
    with monkeypatch.context() as patch, warnings.catch_warnings(record=True) as caught:
        patch.setattr(sdk_client, "__warningregistry__", {}, raising=False)
        warnings.simplefilter("default", RafikiMemoryReviewWarning)
        c.memory_put("user.auto-load.m1", PROPOSAL)
        assert len(caught) == 1
        c.memory_put("user.auto-load.m2", PROPOSAL, expect_version=0)
        assert len(caught) == 1
        c.memory_append("user.auto-load.m3", PROPOSAL)
        assert len(caught) == 2
        c.memory_append("user.auto-load.m4", PROPOSAL)
        assert len(caught) == 2
    assert [(w.category, str(w.message)) for w in caught] == [(RafikiMemoryReviewWarning, REVIEW_REMINDER)] * 2
    assert_requests(seen, [
        ("PutMemory", {"path": "user.auto-load.m1", "body": PROPOSAL}),
        ("PutMemoryGuarded", {"path": "user.auto-load.m2", "body": PROPOSAL, "expectVersion": "0"}),
        ("AppendMemory", {"path": "user.auto-load.m3", "text": PROPOSAL}),
        ("AppendMemory", {"path": "user.auto-load.m4", "text": PROPOSAL}),
    ])


def test_warning_filter_error_is_after_the_mutation(wire):
    c, seen, reply = wire
    reply.extend([(200, {"reviewDisposition": PENDING}), (200, {"reviewDisposition": PENDING})])
    with warnings.catch_warnings():
        warnings.simplefilter("error", RafikiMemoryReviewWarning)
        with pytest.raises(RafikiMemoryReviewWarning) as exc:
            c.memory_delete(INSTRUCTION)
        assert str(exc.value) == REVIEW_REMINDER
        assert_requests(seen, [("DeleteMemory", KEY)])
        receipt = c.memory_delete_result("user.auto-load.m2")
        assert receipt.review_disposition == PENDING
    assert_requests(seen, [("DeleteMemory", KEY), ("DeleteMemory", {"path": "user.auto-load.m2"})])


# Pin the same single-attempt behavior for the remaining SDK memory writes.
@pytest.mark.parametrize("failure", ["disconnect", "unavailable"])
@pytest.mark.parametrize("invoke,probes,rpc", [
    pytest.param(lambda c: c.memory_verify(ORDINARY), (), "VerifyMemory", id="verify"),
    pytest.param(lambda c: c.approve_memory("m", **PROOF), (), "ApproveMemory", id="approve"),
    pytest.param(lambda c: c.reject_memory("m", **PROOF), (), "RejectMemory", id="reject"),
    pytest.param(lambda c: c.put_project_identity("demo", dirs=[], remotes=[]), (), "PutProjectIdentity", id="put-identity"),
    pytest.param(lambda c: c.restore_memory(id="m"), (), "RestoreMemory", id="restore"),
    pytest.param(lambda c: c.move_memory_tree("user.work", "user.other", lift_caps=True), (), "MoveMemoryTree", id="lifted-move"),
    pytest.param(lambda c: c.memory_delete_tree("user.work", expect_count=1), (), "DeleteMemoryTree", id="delete-tree"),
    pytest.param(lambda c: c.memory_delete_tree("user.work", expect_count=1, lift_caps=True), ("ListPendingMemories",), "DeleteMemoryTree", id="lifted-tree"),
    pytest.param(lambda c: c.memory_delete_ids(["m"]), (), "DeleteMemories", id="delete-ids-legacy"),
    pytest.param(lambda c: c.memory_delete_ids_result(["m"]), (), "DeleteMemories", id="delete-ids-result"),
    pytest.param(lambda c: c.memory_delete_ids_result(["m"], lift_caps=True), ("ListPendingMemories",), "DeleteMemories", id="lifted-bulk"),
])
def test_other_memory_mutations_are_single_attempt(wire, failure, invoke, probes, rpc):
    c, seen, reply = wire
    reply.extend((200, {}) for _ in probes)
    reply.append((None, None) if failure == "disconnect" else (503, {
        "code": "unavailable", "message": "reply unavailable",
    }))
    with pytest.raises(ConnectError) as exc:
        invoke(c)
    assert exc.value.code == "unavailable"
    if failure == "disconnect":
        assert exc.value.status is None
    else:
        assert (exc.value.status, exc.value.message) == (503, "reply unavailable")
    assert [path for path, _ in seen] == [f"/rafiki.v1.Control/{name}" for name in (*probes, rpc)]
    assert [payload for _, payload in seen[:len(probes)]] == [{"limit": 1} for _ in probes]
    if rpc == "MoveMemoryTree":
        assert seen[0][1] == {"source": "user.work", "destination": "user.other", "liftCaps": True}


@pytest.mark.parametrize("method,rpc", [("list_pending_memories", "ListPendingMemories"), ("list_memory_trash", "ListMemoryTrash")])
def test_direct_lifecycle_reads_surface_unwired_once(wire, method, rpc):
    c, seen, reply = wire
    reply.append((503, {"code": "unavailable", "message": "memory lifecycle backend not wired"}))
    with pytest.raises(ConnectError) as exc:
        getattr(c, method)(limit=1)
    assert (exc.value.code, exc.value.status, exc.value.message) == ("unavailable", 503, "memory lifecycle backend not wired")
    assert_requests(seen, [(rpc, {"limit": 1})])


@pytest.mark.parametrize("reason,invoke,rpc", [
    ("memory_stale_review", lambda c: c.approve_memory("m", **PROOF), "ApproveMemory"),
    ("memory_pending_locked", lambda c: c.memory_append(ORDINARY, "more"), "AppendMemory"),
    ("memory_lifecycle_conflict", lambda c: c.restore_memory(id="m"), "RestoreMemory"),
])
def test_lifecycle_failure_reads_error_info_not_message(wire, reason, invoke, rpc):
    c, seen, reply = wire
    domain = b"rafiki"
    # Connect-Go includes the ErrorInfo bytes and protobuf JSON debug object.
    raw = bytes([0x0a, len(reason)]) + reason.encode() + bytes([0x12, len(domain)]) + domain
    reply.append((400, {"code": "failed_precondition", "message": "refused", "details": [{
        "type": "google.rpc.ErrorInfo", "value": base64.b64encode(raw).decode().rstrip("="),
        "debug": {"reason": reason, "domain": domain.decode()},
    }]}))
    with pytest.raises(ConnectError) as exc:
        invoke(c)
    assert (exc.value.code, exc.value.status, exc.value.message, exc.value.reason) == (
        "failed_precondition", 400, "refused", reason,
    )
    assert [path for path, _ in seen] == [f"/rafiki.v1.Control/{rpc}"]
