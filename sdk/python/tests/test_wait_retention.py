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


@pytest.mark.parametrize("command", ["/clear", "/compact"])
def test_wait_settles_queued_maintenance_command(monkeypatch, command):
    """A queued fundi /clear (or a /compact with nothing to summarise) runs no
    model turn: its only busy status is maintenance, and wait() must count it
    as the busy half of the settle rather than hang on the floor."""
    calls = []
    headers = {EPOCH_HEADER: EPOCH}

    def respond(request):
        method = request.url.path.rsplit("/", 1)[-1]
        calls.append(method)
        if method == "GetChild":
            return httpx.Response(200, headers=headers, json={"child": {
                "childId": "c_x", "status": "idle", "latestOrdinal": 5,
            }})
        if method == "Send":
            payload = json.loads(request.content)
            assert payload["mode"] == "SEND_MODE_PROMPT"
            assert payload["blocks"][0]["text"]["text"] == command
            return httpx.Response(200, headers=headers, json={"messageId": "row"})
        assert method == "StreamEvents"
        assert json.loads(request.content[5:])["cursor"]["ordinals"] == {"c_x": 5}
        stream = b"".join(envelope({"childId": "c_x", "ordinal": ordinal, "agentStatus": {"state": state}})
                          for ordinal, state in [(6, "maintenance"), (7, "idle")])
        return httpx.Response(200, headers=headers, content=stream)

    with httpx.Client(transport=httpx.MockTransport(respond)) as wire:
        monkeypatch.setattr(httpx, "Client", lambda **options: wire)
        client = Client("/tmp/rafiki-wait-test.sock", max_attempts=1)
        assert client.send("c_x", command) == "row"
        assert client.wait(["c_x"], timeout=1) == {"c_x": "idle"}
    assert calls == ["GetChild", "Send", "GetChild", "StreamEvents"]


_MODE_NUMBERS = {"PROMPT": 1, "STEER": 2, "ABORT": 3}


@pytest.mark.parametrize("wire_type", [str, int, float], ids=["enum-name", "enum-int", "enum-float"])
@pytest.mark.parametrize(
    "request_mode, text, row_id, effective_mode, status_at_wait, expected_cursor, events",
    [
        pytest.param("PROMPT", "go", "r1", "STEER", "working", 6, [(8, "idle")], id="agent-mid-turn"),
        pytest.param("PROMPT", "go", "r1", "STEER", "idle", None, [], id="agent-idle-before-pickup"),
        pytest.param(
            "PROMPT", "go", "r1", "PROMPT", "idle", 5, [(6, "idle"), (7, "working"), (8, "idle")],
            id="queued-user-or-script-prompt",
        ),
        pytest.param("PROMPT", "/model claude-opus-4-6", "", "PROMPT", "idle", None, [], id="handled-model"),
        pytest.param("PROMPT", "/exit", "", "PROMPT", "exited", None, [], id="handled-exit"),
        pytest.param("STEER", "go", "r1", "STEER", "idle", None, [], id="explicit-steer"),
        pytest.param("ABORT", "", "", "ABORT", "idle", None, [], id="abort"),
    ],
)
def test_wait_uses_effective_send_mode(
    monkeypatch, wire_type, request_mode, text, row_id, effective_mode, status_at_wait, expected_cursor, events
):
    """Only a Send the daemon applied as a queued PROMPT (non-empty row id)
    makes wait() require a busy status before idle. An applied STEER, an
    ABORT and a handled slash command settle on the child's current status."""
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
            # The same working target before the send, whoever the sender is.
            status, ordinal = ("working", 5) if len(calls) == 1 and request_mode == "PROMPT" else (status_at_wait, 6)
            return httpx.Response(200, headers=headers, json={"child": {
                "childId": "c_x", "status": status, "latestOrdinal": ordinal,
            }})
        if method == "Send":
            payload = json.loads(request.content)
            assert payload["mode"] == "SEND_MODE_" + request_mode
            assert payload["blocks"][0]["text"].get("text", "") == text
            wire_mode = ("SEND_MODE_" + effective_mode if wire_type is str
                         else wire_type(_MODE_NUMBERS[effective_mode]))
            body = {"effectiveMode": wire_mode}
            if row_id:
                body["messageId"] = row_id
            return httpx.Response(200, headers=headers, json=body)
        assert method == "StreamEvents"
        assert json.loads(request.content[5:])["cursor"]["ordinals"] == {"c_x": expected_cursor}
        return httpx.Response(200, headers=headers, stream=StatusStream())

    with httpx.Client(transport=httpx.MockTransport(respond)) as wire:
        monkeypatch.setattr(httpx, "Client", lambda **options: wire)
        client = Client("/tmp/rafiki-wait-test.sock", max_attempts=1)
        assert client.send("c_x", text, mode=request_mode.lower()) == row_id
        assert client.wait(["c_x"], timeout=1) == {"c_x": events[-1][1] if events else status_at_wait}
    assert calls == (["GetChild"] if request_mode == "PROMPT" else []) + ["Send", "GetChild"] + (
        ["StreamEvents"] if events else []
    )
    assert read_ordinals == [ordinal for ordinal, _ in events]


_UNREPORTED_MODES = [
    pytest.param({}, id="absent"),
    pytest.param({"effectiveMode": "SEND_MODE_UNSPECIFIED"}, id="unspecified"),
    pytest.param({"effectiveMode": "SEND_MODE_FUTURE"}, id="unknown-name"),
    pytest.param({"effectiveMode": 0}, id="unspecified-number"),
    pytest.param({"effectiveMode": 99}, id="unknown-number"),
    pytest.param({"effectiveMode": True}, id="not-an-enum-number"),
    pytest.param({"effectiveMode": 0.0}, id="unspecified-float"),
    pytest.param({"effectiveMode": 99.0}, id="unknown-float"),
    pytest.param({"effectiveMode": 1.5}, id="fraction"),
    pytest.param({"effectiveMode": float("inf")}, id="positive-infinity"),
    pytest.param({"effectiveMode": float("-inf")}, id="negative-infinity"),
]


@pytest.mark.parametrize("mode_fields", _UNREPORTED_MODES)
def test_send_without_a_known_effective_mode_uses_the_requested_prompt(monkeypatch, mode_fields):
    """A Send whose applied mode is absent or not one this SDK knows is not an
    error: the requested PROMPT decides, so wait() still requires the busy
    status that prompt starts. Nothing is retried."""
    calls = []
    headers = {EPOCH_HEADER: EPOCH}

    def respond(request):
        method = request.url.path.rsplit("/", 1)[-1]
        calls.append(method)
        if method == "GetChild":
            return httpx.Response(200, headers=headers, json={"child": {
                "childId": "c_x", "status": "idle", "latestOrdinal": 5,
            }})
        if method == "Send":
            assert json.loads(request.content)["mode"] == "SEND_MODE_PROMPT"
            # Raw JSON bytes exercise the real decoder even for nonfinite
            # values, which httpx's json= encoder refuses.
            body = {"messageId": "accepted-row", **mode_fields}
            return httpx.Response(200, headers=headers, content=json.dumps(body).encode())
        assert method == "StreamEvents"
        assert json.loads(request.content[5:])["cursor"]["ordinals"] == {"c_x": 5}
        stream = b"".join(envelope({"childId": "c_x", "ordinal": ordinal, "agentStatus": {"state": state}})
                          for ordinal, state in [(6, "idle"), (7, "working"), (8, "idle")])
        return httpx.Response(200, headers=headers, content=stream)

    with httpx.Client(transport=httpx.MockTransport(respond)) as wire:
        monkeypatch.setattr(httpx, "Client", lambda **options: wire)
        client = Client("/tmp/rafiki-wait-test.sock", max_attempts=3)
        assert client.send("c_x", "go") == "accepted-row"
        assert client.wait(["c_x"], timeout=1) == {"c_x": "idle"}
    assert calls == ["GetChild", "Send", "GetChild", "StreamEvents"]


@pytest.mark.parametrize("mode_fields", _UNREPORTED_MODES)
def test_send_without_a_known_effective_mode_uses_the_requested_steer(monkeypatch, mode_fields):
    """The same fallback for a requested STEER: no new-turn check is armed, so
    wait() settles on the child's current idle."""
    calls = []
    headers = {EPOCH_HEADER: EPOCH}

    def respond(request):
        method = request.url.path.rsplit("/", 1)[-1]
        calls.append(method)
        if method == "GetChild":
            return httpx.Response(200, headers=headers, json={"child": {
                "childId": "c_x", "status": "idle", "latestOrdinal": 5,
            }})
        assert method == "Send"
        assert json.loads(request.content)["mode"] == "SEND_MODE_STEER"
        body = {"messageId": "accepted-row", **mode_fields}
        return httpx.Response(200, headers=headers, content=json.dumps(body).encode())

    with httpx.Client(transport=httpx.MockTransport(respond)) as wire:
        monkeypatch.setattr(httpx, "Client", lambda **options: wire)
        client = Client("/tmp/rafiki-wait-test.sock", max_attempts=3)
        assert client.send("c_x", "go", mode="steer") == "accepted-row"
        assert client.wait(["c_x"], timeout=1) == {"c_x": "idle"}
    assert calls == ["Send", "GetChild"]


@pytest.mark.parametrize("second_mode", ["prompt", "steer"])
def test_nonqueued_send_preserves_previous_prompt_floor(monkeypatch, second_mode):
    """A later Send that queues nothing (a handled slash command) or is applied
    as a STEER leaves an earlier queued prompt's new-turn check in place."""
    calls = []
    headers = {EPOCH_HEADER: EPOCH}

    def respond(request):
        method = request.url.path.rsplit("/", 1)[-1]
        calls.append(method)
        if method == "GetChild":
            ordinal = 5 if len(calls) == 1 else 9
            return httpx.Response(200, headers=headers, json={"child": {
                "childId": "c_x", "status": "idle", "latestOrdinal": ordinal,
            }})
        if method == "Send":
            payload = json.loads(request.content)
            if calls.count("Send") == 1:
                assert payload["mode"] == "SEND_MODE_PROMPT"
                body = {"messageId": "queued", "effectiveMode": "SEND_MODE_PROMPT"}
            elif second_mode == "prompt":
                assert payload["blocks"][0]["text"]["text"] == "/model claude-opus-4-6"
                assert payload["mode"] == "SEND_MODE_PROMPT"
                body = {"effectiveMode": "SEND_MODE_PROMPT"}
            else:
                assert payload["mode"] == "SEND_MODE_STEER"
                body = {"messageId": "steered", "effectiveMode": "SEND_MODE_STEER"}
            return httpx.Response(200, headers=headers, json=body)
        assert method == "StreamEvents"
        assert json.loads(request.content[5:])["cursor"]["ordinals"] == {"c_x": 5}
        stream = b"".join(envelope({"childId": "c_x", "ordinal": ordinal, "agentStatus": {"state": status}})
                          for ordinal, status in [(7, "working"), (8, "idle")])
        return httpx.Response(200, headers=headers, content=stream)

    with httpx.Client(transport=httpx.MockTransport(respond)) as wire:
        monkeypatch.setattr(httpx, "Client", lambda **options: wire)
        client = Client("/tmp/rafiki-wait-test.sock", max_attempts=1)
        assert client.send("c_x", "go") == "queued"
        if second_mode == "prompt":
            assert client.send("c_x", "/model claude-opus-4-6") == ""
        else:
            assert client.send("c_x", "another message", mode="steer") == "steered"
        assert client.wait(["c_x"], timeout=1) == {"c_x": "idle"}
    assert calls == ["GetChild", "Send"] + (["GetChild"] if second_mode == "prompt" else []) + [
        "Send", "GetChild", "StreamEvents",
    ]
