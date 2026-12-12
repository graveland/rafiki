# SPDX-License-Identifier: Apache-2.0
"""Unit tests for the secret-definition verbs and the spawn ``secrets``
option, with no daemon involved.

The verbs are thin: they build a request, call ``_call``, and answer part of the
response. These tests capture the request and pin the tri-state, the owner-free
wire, and the rule that a value is never echoed.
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


# -- spawn secrets ------------------------------------------------------------


def _capture_spawn(**kwargs):
    client, seen = _client(Spawn=control_pb.SpawnResponse(child_id="c_1"))
    client.spawn(cwd="/work", **kwargs)
    return seen["request"]


def test_spawn_secrets_absent_leaves_the_field_unset():
    req = _capture_spawn()
    assert req.secrets is None
    assert "secrets" not in req.to_dict()


def test_spawn_secrets_empty_is_an_explicit_none():
    req = _capture_spawn(secrets=[])
    assert req.secrets is not None
    assert list(req.secrets.items) == []
    # Presence is the message itself: an empty StringList still serialises as
    # a "secrets" key, which the daemon reads as "none", never as absent.
    assert req.to_dict()["secrets"] == {}


def test_spawn_secrets_items_are_carried_in_order():
    req = _capture_spawn(secrets=["all", "aws-*", "github"])
    assert list(req.secrets.items) == ["all", "aws-*", "github"]
    assert req.to_dict()["secrets"]["items"] == ["all", "aws-*", "github"]


def test_spawn_secrets_bare_string_is_refused():
    with pytest.raises(TypeError):
        _capture_spawn(secrets="all")


# -- the four verbs -----------------------------------------------------------


def test_list_secret_definitions_answers_rows():
    row = control_pb.SecretDefinition(name="github", source="rafiki", version=3, has_value=["token"])
    client, seen = _client(ListSecretDefinitions=control_pb.ListSecretDefinitionsResponse(rows=[row]))
    rows = client.list_secret_definitions()
    assert seen["method"] == "ListSecretDefinitions"
    assert [r.name for r in rows] == ["github"]
    assert list(rows[0].has_value) == ["token"]


def test_put_secret_definition_maps_a_dict():
    stored = control_pb.SecretDefinition(name="staging-db", source="rafiki", version=1)
    client, seen = _client(PutSecretDefinition=control_pb.PutSecretDefinitionResponse(definition=stored))
    got = client.put_secret_definition(
        {
            "name": "staging-db",
            "description": "read-only role",
            "source": "rafiki",
            "fields": [
                {"key": "username", "env": "PGUSER", "no_scrub": True},
                {"key": "password", "env": "PGPASSWORD"},
            ],
        }
    )
    assert seen["method"] == "PutSecretDefinition"
    definition = seen["request"].definition
    assert definition.name == "staging-db"
    assert [f.key for f in definition.fields] == ["username", "password"]
    assert definition.fields[0].no_scrub is True
    assert definition.fields[1].no_scrub is False
    assert got.version == 1


def test_put_secret_definition_drops_read_only_fields():
    client, seen = _client()
    client.put_secret_definition(
        {
            "name": "github",
            "source": "rafiki",
            "fields": [{"key": "token", "env": "GH_TOKEN"}],
            "version": 9,
            "has_value": ["token"],
            "updated_at": None,
        }
    )
    assert seen["request"].definition.version == 0
    assert list(seen["request"].definition.has_value) == []


def test_put_secret_definition_refuses_unknown_fields():
    client, _ = _client()
    with pytest.raises(ValueError):
        client.put_secret_definition({"name": "github", "owner": "u1"})
    with pytest.raises(ValueError):
        client.put_secret_definition(
            {"name": "github", "source": "rafiki", "fields": [{"key": "k", "env": "E", "scrub": True}]}
        )


def test_delete_secret_definition_names_the_definition():
    client, seen = _client()
    client.delete_secret_definition("github")
    assert seen["method"] == "DeleteSecretDefinition"
    assert seen["request"].name == "github"


def test_put_secret_value_accepts_bytes_and_str():
    client, seen = _client(PutSecretValue=control_pb.PutSecretValueResponse(version=4))
    assert client.put_secret_value("github", "token", b"hunter2-hunter2") == 4
    assert seen["request"].value == b"hunter2-hunter2"

    client, seen = _client(PutSecretValue=control_pb.PutSecretValueResponse(version=5))
    assert client.put_secret_value("github", "token", "hunter2-hunter2") == 5
    assert seen["request"].value == b"hunter2-hunter2"


def test_put_secret_value_refuses_a_non_bytes_value():
    client, _ = _client()
    with pytest.raises(TypeError):
        client.put_secret_value("github", "token", 1234)


def test_put_secret_value_answer_carries_only_the_version():
    client, _ = _client(PutSecretValue=control_pb.PutSecretValueResponse(version=4))
    value = client.put_secret_value("github", "token", "hunter2-hunter2")
    assert value == 4


# -- presets ------------------------------------------------------------------


def test_put_preset_wraps_secrets_tri_state():
    client, seen = _client()
    client.put_preset({"name": "researcher", "kind": "fundi", "secrets": ["all"]})
    assert list(seen["request"].preset.secrets.items) == ["all"]

    client, seen = _client()
    client.put_preset({"name": "researcher", "kind": "fundi", "secrets": []})
    assert list(seen["request"].preset.secrets.items) == []

    client, seen = _client()
    client.put_preset({"name": "researcher", "kind": "fundi"})
    assert seen["request"].preset.secrets is None


# -- import -------------------------------------------------------------------


def test_import_secret_definitions_carries_the_prefix():
    client, seen = _client()
    client.import_secret_definitions("secret/data/team/creds")
    assert seen["method"] == "ImportSecretDefinitions"
    assert seen["request"].prefix == "secret/data/team/creds"


def test_import_secret_definitions_carries_update_and_an_empty_prefix():
    client, seen = _client()
    client.import_secret_definitions(update=True)
    assert seen["request"].update is True
    assert seen["request"].prefix == ""


def test_import_secret_definitions_defaults_to_no_update():
    client, seen = _client()
    client.import_secret_definitions("secret/data/team/creds")
    assert seen["request"].update is False


def test_import_secret_definitions_answers_updated_and_missing():
    answer = control_pb.ImportSecretDefinitionsResponse(
        updated=["omada"],
        missing=[control_pb.ImportSkipped(key="gone", reason="no such entry in Vault")],
    )
    client, _ = _client(ImportSecretDefinitions=answer)
    out = client.import_secret_definitions(update=True)
    assert list(out.updated) == ["omada"]
    assert [(m.key, m.reason) for m in out.missing] == [("gone", "no such entry in Vault")]


def test_import_secret_definitions_answers_the_whole_outcome():
    answer = control_pb.ImportSecretDefinitionsResponse(
        created=["db"],
        existing=["old"],
        skipped=[control_pb.ImportSkipped(key="github/", reason="folder (import is one level deep)")],
    )
    client, _ = _client(ImportSecretDefinitions=answer)
    out = client.import_secret_definitions("secret/data/team/creds")
    assert list(out.created) == ["db"]
    assert list(out.existing) == ["old"]
    assert [s.key for s in out.skipped] == ["github/"]
    assert out.skipped[0].reason == "folder (import is one level deep)"
