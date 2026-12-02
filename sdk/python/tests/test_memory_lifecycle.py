# SPDX-License-Identifier: Apache-2.0

import datetime
import json
import threading
from collections import deque
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from rafiki import Client, ConnectError, control_pb as pb
from rafiki.connect import EPOCH, EPOCH_HEADER


@pytest.fixture
def wire(monkeypatch):
    seen, replies = [], deque()

    class Stub(BaseHTTPRequestHandler):
        def do_POST(self):
            seen.append((self.path, json.loads(self.rfile.read(int(self.headers["Content-Length"])))))
            status, body = replies.popleft() if replies else (500, {"code": "internal"})
            self.send_response(status)
            self.send_header(EPOCH_HEADER, EPOCH)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(body).encode())

    monkeypatch.setenv("no_proxy", "127.0.0.1")
    with HTTPServer(("127.0.0.1", 0), Stub) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        client = Client(f"http://127.0.0.1:{server.server_port}", max_attempts=3)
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
OCCUPIED = {"kind": "MEMORY_CONFLICT_KIND_OCCUPIED", "id": "other", "path": "user.work", "name": "note"}
PROOF = dict(expect_review_generation=GEN, expect_pending_sha256=PENDING_SHA, expect_live_sha256=LIVE_SHA)


def assert_requests(seen, expected):
    assert seen == [(f"/rafiki.v1.Control/{rpc}", request) for rpc, request in expected]


def test_review_and_identity_wire(wire):
    c, seen, reply = wire
    reply.extend([
        (200, {"pending": [{"id": "m", "reviewGeneration": str(GEN), "pendingSha256": PENDING_SHA,
                            "liveSha256": LIVE_SHA, "pendingDelete": True, "pendingAt": WHEN,
                            "pendingByKind": "MEMORY_ACTOR_KIND_CHILD_AGENT"}], "nextPageToken": "next"}),
        (200, {"batchId": "batch"}),
        (200, {}),
        (200, {"memory": {"path": "projects.demo", "name": "identity"}}),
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
    assert identity.memory.name == "identity"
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
        (200, {}),  # named-human trash probe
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
    restored = c.restore_memory(batch_id="b", selected_ids=["m"], restore_as_path="user.work", restore_as_name="new")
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
        ("RestoreMemory", {"batchId": "b", "selectedIds": ["m"], "restoreAsPath": "user.work", "restoreAsName": "new"}),
        ("MoveMemoryTree", {"source": "user.work", "destination": "user.other", "expectCount": "0", "liftCaps": False}),
        ("MoveMemoryTree", {"inverseBatchId": "older"}),
        ("DeleteMemoryTree", {"path": "user.work", "expectCount": 0, "liftCaps": False}),
        ("ListMemoryTrash", {"limit": 1}),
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
    reply.append((200, {}))  # empty review page is still successful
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
    assert_requests(seen, [("ListPendingMemories", {"limit": 1}), ("RenderMemory", {
        "facts": {"cwd": "/work", "machineName": "box"}, "section": "auto-load", "includePending": True,
        "previewProfile": {"kind": "MEMORY_PREVIEW_KIND_CHILD", "toolSubset": {}},
    })])


@pytest.mark.parametrize("status,code", [(404, "unimplemented"), (403, "permission_denied"), (503, "unavailable")])
def test_capability_failure_stops_before_legacy_routes(wire, status, code):
    c, seen, reply = wire
    for invoke, probe in [
        (lambda: c.render_memory(include_pending=True), "ListPendingMemories"),
        (lambda: c.render_memory(section="auto-load"), "ListPendingMemories"),
        (lambda: c.render_memory(preview_profile=pb.MemoryPreviewProfile()), "ListPendingMemories"),
        (lambda: c.render_memory(pb.MemoryProjectFacts(machine_name="box")), "ListPendingMemories"),
        (lambda: c.memory_delete_tree("user.work", expect_count=1, lift_caps=True), "ListMemoryTrash"),
        (lambda: c.memory_delete_ids_result(["m"], lift_caps=True), "ListMemoryTrash"),
    ]:
        seen.clear()
        reply.append((status, {"code": code, "message": "probe refused"}))
        with pytest.raises(ConnectError) as exc:
            invoke()
        assert (exc.value.code, exc.value.status, exc.value.message) == (code, status, "probe refused")
        assert_requests(seen, [(probe, {"limit": 1})])


def test_success_is_not_cached_and_render_error_is_not_retried(wire):
    c, seen, reply = wire
    reply.extend([
        (200, {}), (503, {"code": "unavailable", "message": "render not wired"}),
        (404, {"code": "unimplemented", "message": "old daemon"}),
    ])
    for code in ["unavailable", "unimplemented"]:
        with pytest.raises(ConnectError) as exc:
            c.render_memory(include_pending=True)
        assert exc.value.code == code
    assert_requests(seen, [
        ("ListPendingMemories", {"limit": 1}),
        ("RenderMemory", {"section": "all", "includePending": True}),
        ("ListPendingMemories", {"limit": 1}),
    ])
