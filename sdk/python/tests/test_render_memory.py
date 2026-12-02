# SPDX-License-Identifier: Apache-2.0

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

from rafiki import Client, control_pb
from rafiki.connect import EPOCH, EPOCH_HEADER


def test_render_memory_round_trips_the_wire(monkeypatch):
    seen = []
    reply = {
        "text": "user/note: hook",
        "rule": "none",
        "problems": ["project lookup failed: git timed out"],
        "stats": {
            "totalBytes": "955",
            "budgetBytes": "49152",
            "indexBytes": "67",
            "indexBudgetBytes": "12288",
            "indexEntries": "1",
            "estimatedTokens": "238",
        },
    }
    payload = json.dumps(reply).encode("utf-8")

    class Stub(BaseHTTPRequestHandler):
        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            seen.append((self.path, request))
            self.send_response(200)
            self.send_header(EPOCH_HEADER, EPOCH)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    monkeypatch.setenv("no_proxy", "127.0.0.1")
    with HTTPServer(("127.0.0.1", 0), Stub) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            client = Client(f"http://127.0.0.1:{server.server_port}", max_attempts=1)
            try:
                response = client.render_memory(
                    control_pb.MemoryProjectFacts(
                        cwd="/workspace",
                        remotes=[control_pb.MemoryProjectRemote(
                            name="origin", url="https://example.org/team/demo.git",
                        )],
                    ),
                    facts_error="git timed out",
                    section="index",
                )
                default = client.render_memory()
            finally:
                client._conn.close()
        finally:
            server.shutdown()
            worker.join()

    assert seen == [("/rafiki.v1.Control/RenderMemory", {
        "facts": {
            "cwd": "/workspace",
            "remotes": [{"name": "origin", "url": "https://example.org/team/demo.git"}],
        },
        "factsError": "git timed out",
        "section": "index",
    }), ("/rafiki.v1.Control/RenderMemory", {"section": "all"})]
    assert response == control_pb.RenderMemoryResponse(
        text="user/note: hook",
        rule="none",
        problems=["project lookup failed: git timed out"],
        stats=control_pb.MemoryRenderStats(
            total_bytes=955,
            budget_bytes=49152,
            index_bytes=67,
            index_budget_bytes=12288,
            index_entries=1,
            estimated_tokens=238,
        ),
    )
    assert default == response
