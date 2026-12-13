# SPDX-License-Identifier: Apache-2.0
"""Unit tests for the two tree/memory watch iterators' stream ends.

A watch is a long-lived server stream, so how it ends IS its contract: a clean
close or a dropped connection both mean the caller must re-read, and neither
may surface the SDK's internal truncation error (``StreamEnded`` is documented
as never raised to callers).
"""

import json
import struct

import httpx

from rafiki import Client
from rafiki.connect import EPOCH, EPOCH_HEADER


def _envelope(body, *, end=False):
    data = json.dumps(body).encode()
    return struct.pack(">BI", 2 if end else 0, len(data)) + data


# A Connect server stream terminates with an end-of-stream envelope whose
# payload is the trailer (an empty one is a clean close).
END_OF_STREAM = _envelope({}, end=True)


def _watch_tree(monkeypatch, content):
    headers = {EPOCH_HEADER: EPOCH}

    def respond(request):
        return httpx.Response(200, headers=headers, content=content)

    url = "http://127.0.0.1:1"
    with httpx.Client(transport=httpx.MockTransport(respond)) as wire:
        monkeypatch.setattr(httpx, "Client", lambda **options: wire)
        return list(Client(url).watch_tree("ops"))


def test_watch_tree_decodes_a_change_and_ends_cleanly(monkeypatch):
    content = _envelope({"kind": "memory", "path": "ops.note", "op": "put"}) + END_OF_STREAM
    changes = _watch_tree(monkeypatch, content)
    assert [(c.kind, c.path, c.op) for c in changes] == [("memory", "ops.note", "put")]


def test_watch_tree_ends_on_a_truncated_stream(monkeypatch):
    # No end-of-stream envelope: the connection died mid-stream, so the caller
    # re-reads the tree. It must not see the internal truncation error.
    content = _envelope({"kind": "memory", "path": "ops.note", "op": "put"})
    changes = _watch_tree(monkeypatch, content)
    assert [c.path for c in changes] == ["ops.note"]
