# SPDX-License-Identifier: Apache-2.0

import json
import struct
from pathlib import Path

import httpx
import pytest

from rafiki import Client, ConnectError
from rafiki.connect import (
    API_LEVEL,
    API_LEVEL_HEADER,
    BASE_API_LEVEL,
    ConnectClient,
    EPOCH,
    EPOCH_HEADER,
    MIN_DAEMON_LEVEL,
)


def _envelope(flags, payload=b""):
    return struct.pack(">BI", flags, len(payload)) + payload


def _mock(monkeypatch, handler):
    """Install an httpx MockTransport as every httpx.Client the SDK builds."""
    mock = httpx.Client(transport=httpx.MockTransport(handler))
    monkeypatch.setattr(httpx, "Client", lambda **options: mock)
    return mock


def _headers(level=None):
    headers = {EPOCH_HEADER: EPOCH}
    if level is not None:
        headers[API_LEVEL_HEADER] = level
    return headers


def test_constants_match_go():
    source = Path(__file__).resolve().parents[3] / "pkg" / "protocol" / "epoch.go"
    lines = [line.strip() for line in source.read_text(encoding="utf-8").splitlines()]
    for wanted in [
        "const Epoch = %s" % EPOCH,
        'const EpochHeader = "%s"' % EPOCH_HEADER,
        "const APILevel = %s" % API_LEVEL,
        'const APILevelHeader = "%s"' % API_LEVEL_HEADER,
        "const MinDaemonLevel = %d" % MIN_DAEMON_LEVEL,
        "const BaseAPILevel = %d" % BASE_API_LEVEL,
    ]:
        assert wanted in lines, "pkg/protocol/epoch.go has no %r line" % wanted


def test_requests_carry_the_api_level_and_expose_the_daemons(monkeypatch):
    seen = []

    def respond(request):
        seen.append(request.headers[API_LEVEL_HEADER])
        return httpx.Response(
            200,
            headers=_headers(str(MIN_DAEMON_LEVEL)),
            json={"child": {"childId": "c_1"}},
        )

    _mock(monkeypatch, respond)
    client = Client("http://127.0.0.1:1")
    assert client.daemon_api_level is None
    client.get("c_1")
    assert seen == [API_LEVEL]
    assert client.daemon_api_level == MIN_DAEMON_LEVEL


def test_a_daemon_with_no_level_header_is_the_base_level(monkeypatch):
    def respond(request):
        assert request.headers[API_LEVEL_HEADER] == API_LEVEL
        return httpx.Response(200, headers=_headers(None), json={"child": {"childId": "c_1"}})

    _mock(monkeypatch, respond)
    client = Client("http://127.0.0.1:1")
    client.get("c_1")
    assert client.daemon_api_level == BASE_API_LEVEL


def test_a_daemon_far_above_the_minimum_is_served(monkeypatch):
    far = MIN_DAEMON_LEVEL + 1000

    def respond(request):
        return httpx.Response(200, headers=_headers(str(far)), json={"child": {"childId": "c_1"}})

    _mock(monkeypatch, respond)
    client = Client("http://127.0.0.1:1")
    client.get("c_1")
    assert client.daemon_api_level == far


@pytest.mark.parametrize("level", ["7", "abc", "0", "9.5", ""])
def test_a_daemon_below_the_minimum_or_malformed_is_refused(monkeypatch, level):
    def respond(request):
        return httpx.Response(200, headers=_headers(level), json={"child": {"childId": "c_1"}})

    _mock(monkeypatch, respond)
    client = Client("http://127.0.0.1:1")
    with pytest.raises(ConnectError) as caught:
        client.get("c_1")
    err = caught.value
    assert err.code == "failed_precondition"
    assert err.reason == "protocol_mismatch"
    assert "upgrade the daemon" in err.message
    assert str(MIN_DAEMON_LEVEL) in err.message
    assert level == "" or level in err.message
    want_level = int(level) if level.isdigit() else 0
    assert client.daemon_api_level == want_level


def test_a_stream_from_a_daemon_below_the_minimum_is_refused(monkeypatch):
    body = _envelope(0, b"{}") + _envelope(2, b"{}")

    def respond(request):
        return httpx.Response(200, headers=_headers("7"), content=body)

    _mock(monkeypatch, respond)
    connect = ConnectClient("http://127.0.0.1:1", max_attempts=1)
    with pytest.raises(ConnectError) as caught:
        list(connect.stream("StreamEvents", {"subject": {"all": True}}))
    assert caught.value.code == "failed_precondition"
    assert caught.value.reason == "protocol_mismatch"
    assert "upgrade the daemon" in caught.value.message
    assert connect.daemon_api_level == 7


def test_a_stream_with_no_level_header_works_and_exposes_the_base_level(monkeypatch):
    body = _envelope(0, b"{}") + _envelope(2, b"{}")

    def respond(request):
        assert request.headers[API_LEVEL_HEADER] == API_LEVEL
        return httpx.Response(200, headers=_headers(None), content=body)

    _mock(monkeypatch, respond)
    connect = ConnectClient("http://127.0.0.1:1", max_attempts=1)
    assert list(connect.stream("StreamEvents", {"subject": {"all": True}})) == [{}]
    assert connect.daemon_api_level == BASE_API_LEVEL


def test_a_proxy_error_without_the_epoch_is_the_existing_epoch_refusal(monkeypatch):
    # A proxy's own 502 has no rafiki headers. The Python client's present rule
    # refuses a missing epoch header as failed_precondition, and no daemon
    # level is recorded from a response that was never checked as the daemon's.
    def respond(request):
        return httpx.Response(502, headers={"Content-Type": "text/html"}, content=b"<html>bad gateway</html>")

    _mock(monkeypatch, respond)
    connect = ConnectClient("http://127.0.0.1:1", max_attempts=1)
    with pytest.raises(ConnectError) as caught:
        connect.call("GetChild", {"childId": "c_1"}, lambda d: d)
    assert caught.value.code == "failed_precondition"
    assert caught.value.reason == "protocol_mismatch"
    assert connect.daemon_api_level is None


def test_a_proxy_error_with_the_epoch_and_no_level_stays_unavailable(monkeypatch):
    def respond(request):
        return httpx.Response(
            502,
            headers={"Content-Type": "text/html", EPOCH_HEADER: EPOCH},
            content=b"<html>bad gateway</html>",
        )

    _mock(monkeypatch, respond)
    connect = ConnectClient("http://127.0.0.1:1", max_attempts=1)
    with pytest.raises(ConnectError) as caught:
        connect.call("GetChild", {"childId": "c_1"}, lambda d: d)
    assert caught.value.code == "unavailable"
    assert connect.daemon_api_level == BASE_API_LEVEL
