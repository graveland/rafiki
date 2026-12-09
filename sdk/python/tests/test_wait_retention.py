# SPDX-License-Identifier: Apache-2.0

import json
import struct
from types import SimpleNamespace

import httpx
import pytest

from rafiki import Client
from rafiki import client as client_module
from rafiki.connect import EPOCH, EPOCH_HEADER
from rafiki.errors import ConnectError


def test_remote_idle_ceiling_alias():
    assert client_module.REMOTE_IDLE_CEILING == client_module.SETTLE_IDLE_CEILING


def envelope(body, *, end=False):
    data = json.dumps(body).encode()
    return struct.pack(">BI", 2 if end else 0, len(data)) + data


WORKING = envelope({"childId": "c_x", "ordinal": 8, "agentStatus": {"state": "working"}})
UNAVAILABLE = envelope({"error": {"code": "unavailable", "message": "restart"}}, end=True)


class QuietStream(httpx.SyncByteStream):
    def __iter__(self):
        yield WORKING
        raise httpx.ReadTimeout("no retained terminal event")


@pytest.mark.parametrize("interruption", ["resume", "retry_exhausted", "truncated", "deadline"])
@pytest.mark.parametrize("lookup", ["closed", "idle", "denied"])
def test_wait_reconciles_without_a_terminal_event(monkeypatch, interruption, lookup):
    calls = []
    now = [0.0]
    monkeypatch.setattr(client_module, "time", SimpleNamespace(monotonic=lambda: now[0]))
    headers = {EPOCH_HEADER: EPOCH}

    def respond(request):
        method = request.url.path.rsplit("/", 1)[-1]
        calls.append(method)
        if calls == ["GetChild"]:
            return httpx.Response(200, headers=headers, json={"child": {
                "childId": "c_x", "status": "working", "latestOrdinal": 5,
            }})
        if calls == ["GetChild", "StreamEvents"]:
            assert json.loads(request.content[5:])["cursor"]["ordinals"] == {"c_x": 5}
            if interruption == "deadline":
                assert request.extensions["timeout"]["read"] == 2.0
                now[0] = 2.0  # Deadline already expired when the SDK polls.
                return httpx.Response(200, headers=headers, stream=QuietStream())
            assert request.extensions["timeout"]["read"] == 60.0
            content = WORKING + (UNAVAILABLE if interruption in ("resume", "retry_exhausted") else b"")
            return httpx.Response(200, headers=headers, content=content)
        assert calls == ["GetChild", "StreamEvents", "GetChild"]
        if lookup == "closed":
            return httpx.Response(404, headers=headers, json={"code": "not_found"})
        if lookup == "denied":
            return httpx.Response(403, headers=headers, json={"code": "permission_denied"})
        return httpx.Response(200, headers=headers, json={"child": {"status": "idle"}})

    with httpx.Client(transport=httpx.MockTransport(respond)) as wire:
        monkeypatch.setattr(httpx, "Client", lambda **options: wire)
        client = Client("/tmp/rafiki-wait-test.sock", max_attempts=1 if interruption == "retry_exhausted" else 2)
        assert client._conn.is_unix
        timeout = 2.0 if interruption == "deadline" else None
        if lookup == "denied":
            with pytest.raises(ConnectError) as denied:
                client.wait(["c_x"], timeout=timeout)
            assert denied.value.code == "permission_denied"
        else:
            assert client.wait(["c_x"], timeout=timeout) == {"c_x": lookup}
    assert calls == ["GetChild", "StreamEvents", "GetChild"]


def test_wait_reopens_from_last_event_when_reconciliation_is_not_terminal(monkeypatch):
    calls = []
    headers = {EPOCH_HEADER: EPOCH}

    def respond(request):
        method = request.url.path.rsplit("/", 1)[-1]
        calls.append(method)
        if method == "GetChild":
            return httpx.Response(200, headers=headers, json={"child": {
                "childId": "c_x", "status": "working", "latestOrdinal": 12,
            }})
        cursor = json.loads(request.content[5:])["cursor"]["ordinals"]["c_x"]
        if len(calls) == 2:
            assert cursor == 12
            working = envelope({"childId": "c_x", "ordinal": 14, "agentStatus": {"state": "working"}})
            return httpx.Response(200, headers=headers, content=working + UNAVAILABLE)
        assert cursor == 14  # GetChild does not replace the event cursor.
        closed = envelope({"childId": "c_x", "ordinal": 19, "childClosed": {}})
        return httpx.Response(200, headers=headers, content=closed)

    with httpx.Client(transport=httpx.MockTransport(respond)) as wire:
        monkeypatch.setattr(httpx, "Client", lambda **options: wire)
        client = Client("/tmp/rafiki-wait-test.sock")
        monkeypatch.setattr("rafiki.connect.time.sleep", lambda _: None)
        assert client.wait(["c_x"]) == {"c_x": "closed"}
    assert calls == ["GetChild", "StreamEvents", "GetChild", "StreamEvents"]


@pytest.mark.parametrize(
    "effective_mode, status_at_wait, expected_cursor, events",
    [
        pytest.param("STEER", "working", 6, [(8, "idle")], id="agent-mid-turn"),
        pytest.param("STEER", "idle", None, [], id="agent-idle-before-pickup"),
        pytest.param(
            "PROMPT", "idle", 5, [(6, "idle"), (7, "working"), (8, "idle")],
            id="queued-user-or-script-prompt",
        ),
    ],
)
def test_wait_uses_effective_send_mode(monkeypatch, effective_mode, status_at_wait, expected_cursor, events):
    headers = {EPOCH_HEADER: EPOCH}
    calls = []
    read_ordinals = []

    class StatusStream(httpx.SyncByteStream):
        def __iter__(self):
            for ordinal, state in events:
                read_ordinals.append(ordinal)
                yield envelope({"childId": "c_x", "ordinal": ordinal, "agentStatus": {"state": state}})

    def respond(request):
        method = request.url.path.rsplit("/", 1)[-1]
        calls.append(method)
        if method == "GetChild":
            # The same working target before send, regardless of sender.
            status, ordinal = ("working", 5) if len(calls) == 1 else (status_at_wait, 6)
            return httpx.Response(200, headers=headers, json={"child": {
                "childId": "c_x", "status": status, "latestOrdinal": ordinal,
            }})
        if method == "Send":
            assert json.loads(request.content)["mode"] == "SEND_MODE_PROMPT"
            return httpx.Response(200, headers=headers, json={
                "messageId": "r1", "effectiveMode": "SEND_MODE_" + effective_mode,
            })
        assert method == "StreamEvents"
        assert json.loads(request.content[5:])["cursor"]["ordinals"] == {"c_x": expected_cursor}
        return httpx.Response(200, headers=headers, stream=StatusStream())

    with httpx.Client(transport=httpx.MockTransport(respond)) as wire:
        monkeypatch.setattr(httpx, "Client", lambda **options: wire)
        client = Client("/tmp/rafiki-wait-test.sock", max_attempts=1)
        assert client.send("c_x", "go") == "r1"
        assert client.wait(["c_x"], timeout=1) == {"c_x": "idle"}
    assert calls == ["GetChild", "Send", "GetChild"] + (["StreamEvents"] if events else [])
    assert read_ordinals == [ordinal for ordinal, _ in events]
