# SPDX-License-Identifier: Apache-2.0
"""Unit tests for the claude child's own tool selection on the Python SDK: the
spawn and settings arguments, the preset lists, and the list_claude_tools verb,
with no daemon involved.

The verb is thin: it validates its arguments, builds a request, calls _call,
and returns the response. These tests capture that request and pin the
tri-state, the procedure names, and the mapping.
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


def _capture_spawn(**kwargs):
    client, seen = _client(Spawn=control_pb.SpawnResponse(child_id="c_1"))
    client.spawn(cwd="/work", **kwargs)
    return seen["request"]


# -- spawn -------------------------------------------------------------------


def test_spawn_claude_tools_absent_leaves_both_fields_unset():
    req = _capture_spawn()
    assert req.claude_mcp_servers is None
    assert req.claude_tools is None
    wire = req.to_dict()
    assert "claudeMcpServers" not in wire
    assert "claudeTools" not in wire


@pytest.mark.parametrize("arg", ["claude_mcp_servers", "claude_tools"])
def test_spawn_claude_tools_empty_is_an_explicit_none(arg):
    req = _capture_spawn(**{arg: []})
    assert getattr(req, arg) is not None
    assert list(getattr(req, arg).items) == []
    wire = req.to_dict()
    key = "claudeMcpServers" if arg == "claude_mcp_servers" else "claudeTools"
    assert wire[key] == {}


@pytest.mark.parametrize(
    "arg,values",
    [
        ("claude_mcp_servers", ["all", "linear", "docs/tool"]),
        ("claude_tools", ["all", "Read"]),
    ],
)
def test_spawn_claude_tools_items_are_carried_in_order(arg, values):
    req = _capture_spawn(**{arg: values})
    assert list(getattr(req, arg).items) == values


@pytest.mark.parametrize("arg", ["claude_mcp_servers", "claude_tools"])
def test_spawn_claude_tools_bare_string_is_refused(arg):
    with pytest.raises(TypeError):
        _capture_spawn(**{arg: "all"})


# -- settings ----------------------------------------------------------------


def test_set_settings_claude_tools_absent_leaves_both_fields_unset():
    client, seen = _client(
        SetSettings=control_pb.SetSettingsResponse(child_id="c_1", notify="result")
    )
    client.set_settings("c_1", notify="result")
    req = seen["request"]
    assert req.claude_mcp_servers is None
    assert req.claude_tools is None
    wire = req.to_dict()
    assert "claudeMcpServers" not in wire
    assert "claudeTools" not in wire


@pytest.mark.parametrize("arg", ["claude_mcp_servers", "claude_tools"])
def test_set_settings_claude_tools_empty_is_an_explicit_none(arg):
    client, seen = _client(
        SetSettings=control_pb.SetSettingsResponse(
            child_id="c_1", **{arg: control_pb.StringList(items=[])}
        )
    )
    resp = client.set_settings("c_1", **{arg: []})
    req = seen["request"]
    assert getattr(req, arg) is not None
    assert list(getattr(req, arg).items) == []
    wire = req.to_dict()
    key = "claudeMcpServers" if arg == "claude_mcp_servers" else "claudeTools"
    assert wire[key] == {}
    assert getattr(resp, arg) is not None
    assert list(getattr(resp, arg).items) == []


@pytest.mark.parametrize(
    "arg,values",
    [
        ("claude_mcp_servers", ["all", "linear", "docs/tool"]),
        ("claude_tools", ["Read", "Bash"]),
    ],
)
def test_set_settings_claude_tools_items_are_carried_in_order(arg, values):
    client, seen = _client(
        SetSettings=control_pb.SetSettingsResponse(
            child_id="c_1", **{arg: control_pb.StringList(items=values)}
        )
    )
    client.set_settings("c_1", **{arg: values})
    req = seen["request"]
    assert list(getattr(req, arg).items) == values


@pytest.mark.parametrize("arg", ["claude_mcp_servers", "claude_tools"])
def test_set_settings_claude_tools_bare_string_is_refused(arg):
    client, _ = _client()
    with pytest.raises(TypeError):
        client.set_settings("c_1", **{arg: "all"})


# -- presets -----------------------------------------------------------------


def test_put_preset_maps_claude_tool_lists():
    client, seen = _client(PutPreset=control_pb.PutPresetResponse(preset=control_pb.PresetRow()))
    client.put_preset(
        {
            "name": "seat",
            "kind": "claude",
            "claude_mcp_servers": ["linear", "docs/tool"],
            "claude_tools": [],
        }
    )
    preset = seen["request"].preset
    assert list(preset.claude_mcp_servers.items) == ["linear", "docs/tool"]
    assert preset.claude_tools is not None
    assert list(preset.claude_tools.items) == []

    client, seen = _client(PutPreset=control_pb.PutPresetResponse(preset=control_pb.PresetRow()))
    client.put_preset({"name": "seat", "kind": "claude"})
    preset = seen["request"].preset
    assert preset.claude_mcp_servers is None
    assert preset.claude_tools is None


# -- list_builtin_tools ------------------------------------------------------


def test_list_builtin_tools_returns_the_rows():
    answer = control_pb.ListBuiltinToolsResponse(
        tools=[control_pb.BuiltinTool(name="read", summary="Read a file.")]
    )
    client, seen = _client(ListBuiltinTools=answer)
    out = client.list_builtin_tools()
    assert seen["method"] == "ListBuiltinTools"
    assert [(t.name, t.summary) for t in out] == [("read", "Read a file.")]


# -- list_claude_tools -------------------------------------------------------


def test_list_claude_tools_sends_child_id_and_default_refresh_false():
    server = control_pb.ClaudeMcpServer(
        name="linear",
        short_name="linear",
        status="connected",
        tools=[control_pb.ClaudeTool(name="create_issue", bytes=42)],
    )
    answer = control_pb.ListClaudeToolsResponse(
        servers=[server], builtins=[control_pb.ClaudeTool(name="Read", bytes=10)]
    )
    client, seen = _client(ListClaudeTools=answer)
    out = client.list_claude_tools("c_1")
    assert seen["method"] == "ListClaudeTools"
    assert seen["request"].child_id == "c_1"
    assert seen["request"].refresh is False
    assert [s.name for s in out.servers] == ["linear"]
    assert out.servers[0].short_name == "linear"
    assert out.servers[0].status == "connected"
    assert [t.name for t in out.servers[0].tools] == ["create_issue"]
    assert [t.name for t in out.builtins] == ["Read"]


def test_list_claude_tools_refresh_true_is_sent():
    client, seen = _client(ListClaudeTools=control_pb.ListClaudeToolsResponse())
    client.list_claude_tools("c_1", refresh=True)
    assert seen["request"].child_id == "c_1"
    assert seen["request"].refresh is True
    assert seen["request"].to_dict()["refresh"] is True


def test_list_claude_tools_planned_spawn_and_choice_only():
    answer = control_pb.ListClaudeToolsResponse(
        chosen_mcp_servers=control_pb.StringList(items=["claude_docs"]),
        chosen_tools=control_pb.StringList(items=[]),
        choice_source="default",
        machine="tools-machine",
    )
    client, seen = _client(ListClaudeTools=answer)
    out = client.list_claude_tools(
        spawn={"cwd": "/tmp/w", "kind": "claude", "parent_child_id": "c_p"},
        choice_only=True,
    )
    assert seen["method"] == "ListClaudeTools"
    req = seen["request"]
    assert req.child_id == ""
    assert req.choice_only is True
    assert isinstance(req.spawn, control_pb.SpawnRequest)
    assert req.spawn.cwd == "/tmp/w"
    assert req.spawn.kind == "claude"
    assert req.spawn.parent_child_id == "c_p"
    assert req.to_dict()["spawn"]["parentChildId"] == "c_p"
    assert req.to_dict()["choiceOnly"] is True
    assert out.choice_source == "default"
    assert out.machine == "tools-machine"
    assert list(out.chosen_mcp_servers.items) == ["claude_docs"]
    assert out.chosen_tools is not None
    assert list(out.chosen_tools.items) == []


def test_list_claude_tools_accepts_a_spawn_request_message():
    client, seen = _client(ListClaudeTools=control_pb.ListClaudeToolsResponse())
    spawn = control_pb.SpawnRequest(cwd="/tmp/w", kind="claude")
    client.list_claude_tools(spawn=spawn)
    assert seen["request"].spawn is spawn
    assert seen["request"].choice_only is False
    assert "choiceOnly" not in seen["request"].to_dict()
