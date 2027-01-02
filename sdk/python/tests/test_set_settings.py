# SPDX-License-Identifier: Apache-2.0
"""Unit tests for the set_settings verb, with no daemon involved.

The verb is thin: it validates its arguments, builds a SetSettingsRequest,
calls _call, and returns the response. These tests capture that request and
pin the optional-field presence rules and the no-I/O guard.
"""

import pytest

from rafiki import Client
from rafiki._gen import control_pb


def _client(**responses):
    """A Client whose _call answers from ``responses`` keyed by method name."""
    client = Client("unix:///nonexistent/rafiki.sock")
    seen = {}

    def fake_call(method, request, response_cls, timeout=None):
        seen["method"] = method
        seen["request"] = request
        answer = responses.get(method)
        if answer is not None:
            return answer
        return response_cls()

    client._call = fake_call
    return client, seen


def test_set_settings_omits_absent_fields():
    client, seen = _client(
        SetSettings=control_pb.SetSettingsResponse(child_id="c_1", notify="result")
    )
    resp = client.set_settings("c_1", notify="result")
    req = seen["request"]
    assert seen["method"] == "SetSettings"
    assert req.child_id == "c_1"
    assert req.notify == "result"
    assert req.executors is None
    assert req.secrets is None
    wire = req.to_dict()
    assert wire == {"childId": "c_1", "notify": "result"}
    assert resp.notify == "result"

    client, seen = _client(
        SetSettings=control_pb.SetSettingsResponse(child_id="c_1")
    )
    client.set_settings("c_1", executors=["pima", "silvershift"])
    req = seen["request"]
    assert list(req.executors.items) == ["pima", "silvershift"]
    assert req.secrets is None
    assert req.notify is None
    wire = req.to_dict()
    assert set(wire) == {"childId", "executors"}
    assert wire["executors"] == {"items": ["pima", "silvershift"]}


def test_set_settings_present_empty_secrets_is_sent():
    client, seen = _client(
        SetSettings=control_pb.SetSettingsResponse(
            child_id="c_1", secrets=control_pb.StringList(items=[])
        )
    )
    resp = client.set_settings("c_1", secrets=[])
    req = seen["request"]
    assert req.secrets is not None
    assert list(req.secrets.items) == []
    # Presence is the message itself: an empty StringList still serialises as
    # a "secrets" key, which the daemon reads as "none", never as absent.
    assert req.to_dict()["secrets"] == {}
    assert req.executors is None
    assert req.notify is None
    assert resp.secrets is not None
    assert list(resp.secrets.items) == []


def test_set_settings_requires_a_field_before_io():
    client = Client("unix:///nonexistent/rafiki.sock")
    calls = []

    def fake_call(method, request, response_cls, timeout=None):
        calls.append(method)
        return response_cls()

    client._call = fake_call
    with pytest.raises(ValueError, match="set at least one of executors, secrets, claude_mcp_servers, claude_tools, tools, mcp_servers, skills, provider_keys, notify, context_warning"):
        client.set_settings("c_1")
    assert calls == []


def test_set_settings_context_warning_number_is_sent():
    client, seen = _client(
        SetSettings=control_pb.SetSettingsResponse(child_id="c_1", context_warning="0.6")
    )
    resp = client.set_settings("c_1", context_warning="0.6")
    req = seen["request"]
    assert seen["method"] == "SetSettings"
    assert req.child_id == "c_1"
    assert req.context_warning == "0.6"
    assert req.executors is None
    assert req.secrets is None
    assert req.notify is None
    wire = req.to_dict()
    assert wire == {"childId": "c_1", "contextWarning": "0.6"}
    assert resp.context_warning == "0.6"


def test_set_settings_context_warning_default_is_sent():
    client, seen = _client(
        SetSettings=control_pb.SetSettingsResponse(child_id="c_1", context_warning="default")
    )
    resp = client.set_settings("c_1", context_warning="default")
    req = seen["request"]
    assert req.context_warning == "default"
    assert req.to_dict()["contextWarning"] == "default"
    assert resp.context_warning == "default"


@pytest.mark.parametrize("bad", ["", "0", "0.2", "0.95", "abc"])
def test_set_settings_context_warning_refuses_bad_values_before_io(bad):
    client = Client("unix:///nonexistent/rafiki.sock")
    calls = []

    def fake_call(method, request, response_cls, timeout=None):
        calls.append(method)
        return response_cls()

    client._call = fake_call
    with pytest.raises(
        ValueError, match='context_warning must be "default" or a number from 0.3 to 0.9'
    ):
        client.set_settings("c_1", context_warning=bad)
    assert calls == []
