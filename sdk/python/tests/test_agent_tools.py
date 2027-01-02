# SPDX-License-Identifier: Apache-2.0
"""Unit tests for a fundi agent's tool selection on the Python SDK: the
set_settings arguments and the list_agent_tools verb, with no daemon involved.

The verb is thin: it validates its arguments, builds a request, calls _call,
and returns the response. These tests capture that request and pin the
tri-state, the procedure name, and the mapping.
"""

import pytest

from rafiki import Client
from rafiki._gen import control_pb

ARGS = ["tools", "mcp_servers", "skills"]

WIRE_KEYS = {"tools": "tools", "mcp_servers": "mcpServers", "skills": "skills"}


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


# -- settings ----------------------------------------------------------------


def test_set_settings_agent_tools_absent_leaves_all_three_fields_unset():
    client, seen = _client(
        SetSettings=control_pb.SetSettingsResponse(child_id="c_1", notify="result")
    )
    client.set_settings("c_1", notify="result")
    req = seen["request"]
    for arg in ARGS:
        assert getattr(req, arg) is None
    wire = req.to_dict()
    for arg in ARGS:
        assert WIRE_KEYS[arg] not in wire


@pytest.mark.parametrize("arg", ARGS)
def test_set_settings_agent_tools_empty_is_an_explicit_none(arg):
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
    assert wire[WIRE_KEYS[arg]] == {}
    assert getattr(resp, arg) is not None
    assert list(getattr(resp, arg).items) == []


@pytest.mark.parametrize(
    "arg,values",
    [
        ("tools", ["all", "bash", "read"]),
        ("mcp_servers", ["all", "linear", "docs/search"]),
        ("skills", ["all", "review", "rafiki:plan"]),
    ],
)
def test_set_settings_agent_tools_items_are_carried_in_order(arg, values):
    client, seen = _client(
        SetSettings=control_pb.SetSettingsResponse(
            child_id="c_1", **{arg: control_pb.StringList(items=values)}
        )
    )
    client.set_settings("c_1", **{arg: values})
    req = seen["request"]
    assert list(getattr(req, arg).items) == values


@pytest.mark.parametrize("arg", ARGS)
def test_set_settings_agent_tools_bare_string_is_refused(arg):
    client, _ = _client()
    with pytest.raises(TypeError):
        client.set_settings("c_1", **{arg: "all"})


def test_set_settings_agent_tools_alone_counts_as_a_field():
    # "all" is a list of one name, not a bare string, so this is a valid call.
    client, seen = _client(SetSettings=control_pb.SetSettingsResponse(child_id="c_1"))
    client.set_settings("c_1", tools=["all"])
    assert list(seen["request"].tools.items) == ["all"]


# -- list_agent_tools --------------------------------------------------------


def test_list_agent_tools_sends_child_id_and_default_refresh_false():
    answer = control_pb.ListAgentToolsResponse(
        tools=[
            control_pb.AgentTool(
                name="bash", description="Run a shell command.", bytes=120, active=True
            )
        ],
        servers=[
            control_pb.AgentMcpServer(
                name="linear",
                listed=True,
                tools=[control_pb.AgentTool(name="create_issue", bytes=42, active=True)],
                active=True,
            )
        ],
        skills=[
            control_pb.AgentSkill(name="review", description="Review a change.", active=False)
        ],
        chosen_tools=control_pb.StringList(items=["bash"]),
        chosen_mcp_servers=control_pb.StringList(items=[]),
        chosen_skills=control_pb.StringList(items=["all"]),
    )
    client, seen = _client(ListAgentTools=answer)
    out = client.list_agent_tools("c_1")
    assert seen["method"] == "ListAgentTools"
    assert seen["request"].child_id == "c_1"
    assert seen["request"].refresh is False
    assert "refresh" not in seen["request"].to_dict()
    assert [(t.name, t.bytes, t.active) for t in out.tools] == [("bash", 120, True)]
    assert [s.name for s in out.servers] == ["linear"]
    assert out.servers[0].listed is True
    assert [t.name for t in out.servers[0].tools] == ["create_issue"]
    assert [(s.name, s.active) for s in out.skills] == [("review", False)]
    assert list(out.chosen_tools.items) == ["bash"]
    assert out.chosen_mcp_servers is not None
    assert list(out.chosen_mcp_servers.items) == []
    assert list(out.chosen_skills.items) == ["all"]


def test_list_agent_tools_refresh_true_is_sent():
    client, seen = _client(ListAgentTools=control_pb.ListAgentToolsResponse())
    client.list_agent_tools("c_1", refresh=True)
    assert seen["request"].child_id == "c_1"
    assert seen["request"].refresh is True
    assert seen["request"].to_dict()["refresh"] is True


def test_list_agent_tools_absent_choice_fields_pass_through():
    # The layer adds nothing of its own: a response with no chosen lists
    # leaves them None rather than inventing an empty selection.
    client, seen = _client(ListAgentTools=control_pb.ListAgentToolsResponse())
    out = client.list_agent_tools("c_1")
    assert out.chosen_tools is None
    assert out.chosen_mcp_servers is None
    assert out.chosen_skills is None
    assert "childId" in seen["request"].to_dict()
