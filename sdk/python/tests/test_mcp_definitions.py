# SPDX-License-Identifier: Apache-2.0
"""Unit tests for the per-user MCP definition verbs and the spawn
``mcp_servers`` option, with no daemon involved.

The verbs are thin: they build a request, call ``_call``, and answer part of the
response. These tests capture the request and pin the tri-state, the procedure
names, and the definition mapping.
"""

import datetime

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


# -- spawn mcp_servers --------------------------------------------------------


def _capture_spawn(**kwargs):
    client, seen = _client(Spawn=control_pb.SpawnResponse(child_id="c_1"))
    client.spawn(cwd="/work", **kwargs)
    return seen["request"]


def test_spawn_mcp_servers_absent_leaves_the_field_unset():
    req = _capture_spawn()
    assert req.mcp_servers is None
    assert "mcpServers" not in req.to_dict()


def test_spawn_mcp_servers_empty_is_an_explicit_none():
    req = _capture_spawn(mcp_servers=[])
    assert req.mcp_servers is not None
    assert list(req.mcp_servers.items) == []
    assert req.to_dict()["mcpServers"] == {}


def test_spawn_mcp_servers_items_are_carried_in_order():
    req = _capture_spawn(mcp_servers=["all", "linear-*", "wiki"])
    assert list(req.mcp_servers.items) == ["all", "linear-*", "wiki"]
    assert req.to_dict()["mcpServers"]["items"] == ["all", "linear-*", "wiki"]


def test_spawn_mcp_servers_bare_string_is_refused():
    with pytest.raises(TypeError):
        _capture_spawn(mcp_servers="all")


# -- the four verbs -----------------------------------------------------------


def test_list_mcp_definitions_answers_rows_and_central():
    row = control_pb.McpDefinitionRow(
        definition=control_pb.McpDefinition(name="linear-acme", method="http"),
        version=3,
        tool_count=7,
        executor_connected=True,
    )
    central = control_pb.McpCentralEntry(name="hesabu", method="stdio", replaced=False)
    client, seen = _client(
        ListMcpDefinitions=control_pb.ListMcpDefinitionsResponse(rows=[row], central=[central])
    )
    out = client.list_mcp_definitions()
    assert seen["method"] == "ListMcpDefinitions"
    assert [r.definition.name for r in out.rows] == ["linear-acme"]
    assert out.rows[0].version == 3
    assert out.rows[0].tool_count == 7
    assert out.rows[0].executor_connected is True
    assert [(c.name, c.method, c.replaced) for c in out.central] == [("hesabu", "stdio", False)]


def test_put_mcp_definition_maps_a_dict():
    stored = control_pb.McpDefinitionRow(
        definition=control_pb.McpDefinition(name="linear-acme", method="http", executor="greyshift"),
        version=2,
    )
    client, seen = _client(PutMcpDefinition=control_pb.PutMcpDefinitionResponse(row=stored))
    got = client.put_mcp_definition(
        {
            "name": "linear-acme",
            "method": "http",
            "url": "https://mcp.example.com/mcp",
            "argv": [],
            "executor": "greyshift-id",
            "headers": {"Authorization": "Bearer {secret:linear.token}"},
        }
    )
    assert seen["method"] == "PutMcpDefinition"
    definition = seen["request"].definition
    assert definition.name == "linear-acme"
    assert definition.method == "http"
    assert definition.url == "https://mcp.example.com/mcp"
    assert definition.executor == "greyshift-id"
    assert definition.headers == {"Authorization": "Bearer {secret:linear.token}"}
    assert got.version == 2
    assert got.definition.executor == "greyshift"


def test_put_mcp_definition_accepts_a_definition_instance():
    definition = control_pb.McpDefinition(
        name="hesabu", method="stdio", argv=["hesabu", "mcp"], executor="greyshift",
        env={"LINEAR_TOKEN": "{secret:linear.token}"},
    )
    client, seen = _client()
    client.put_mcp_definition(definition)
    assert seen["request"].definition == definition


def test_put_mcp_definition_unknown_field_is_refused():
    client, _ = _client()
    with pytest.raises(ValueError):
        client.put_mcp_definition({"name": "linear-acme", "bogus": "x"})


def test_delete_mcp_definition_sends_the_name():
    client, seen = _client()
    assert client.delete_mcp_definition("linear-acme") is None
    assert seen["method"] == "DeleteMcpDefinition"
    assert seen["request"].name == "linear-acme"


def test_test_mcp_definition_maps_ok_and_failure():
    client, seen = _client(
        TestMcpDefinition=control_pb.TestMcpDefinitionResponse(
            ok=False, error="connection refused", tools=[], took=datetime.timedelta(seconds=1)
        )
    )
    out = client.test_mcp_definition("linear-acme")
    assert seen["method"] == "TestMcpDefinition"
    assert seen["request"].name == "linear-acme"
    assert out.ok is False
    assert out.error == "connection refused"
    assert out.took == datetime.timedelta(seconds=1)

    client, _ = _client(
        TestMcpDefinition=control_pb.TestMcpDefinitionResponse(
            ok=True, tools=["create_issue", "list_issues"], took=datetime.timedelta(milliseconds=1500)
        )
    )
    out = client.test_mcp_definition("linear-acme")
    assert out.ok is True
    assert list(out.tools) == ["create_issue", "list_issues"]
    assert out.took == datetime.timedelta(milliseconds=1500)


# -- MCP OAuth selectors for a user's own definition --------------------------


def test_begin_mcp_login_with_empty_config_path_names_the_own_definition():
    client, seen = _client()
    client.begin_mcp_login("", "linear-acme")
    assert seen["method"] == "BeginMcpLogin"
    assert seen["request"].config_path == ""
    assert seen["request"].server == "linear-acme"


def test_delete_mcp_credential_server_alone_names_the_own_definition():
    client, seen = _client()
    client.delete_mcp_credential(server="linear-acme")
    assert seen["method"] == "DeleteMcpCredential"
    assert seen["request"].config_path == ""
    assert seen["request"].server == "linear-acme"
    assert seen["request"].resource == ""
