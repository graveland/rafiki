# SPDX-License-Identifier: Apache-2.0
"""Unit tests for the provider-key verbs and the spawn/set_settings/preset
``provider_keys`` options, with no daemon involved.

The verbs are thin: they build a request, call ``_call``, and answer part of the
response. These tests pin the tri-state, the owner-free wire, and the rule that
a value is never echoed.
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


KEY_VALUE = "sk-value-never-echoed-0123456789"


# -- the five verbs -----------------------------------------------------------


def test_put_provider_key_maps_fields_and_returns_row():
    row = control_pb.ProviderKeyRow(
        provider="openrouter", name="acme", hint="6789", is_default=True, version=2
    )
    client, seen = _client(PutProviderKey=control_pb.PutProviderKeyResponse(row=row))
    got = client.put_provider_key("openrouter", "acme", KEY_VALUE, make_default=True)
    assert seen["method"] == "PutProviderKey"
    req = seen["request"]
    assert req.provider == "openrouter"
    assert req.name == "acme"
    assert req.value == KEY_VALUE
    assert req.make_default is True
    assert got.hint == "6789"
    assert got.is_default is True
    assert KEY_VALUE not in str(got.to_dict())


def test_put_provider_key_accepts_bytes():
    client, seen = _client()
    client.put_provider_key("openrouter", "acme", b"sk-bytes-value-0123456789")
    assert seen["request"].value == "sk-bytes-value-0123456789"


def test_list_provider_keys_answers_rows_background_and_central():
    row = control_pb.ProviderKeyRow(provider="openrouter", name="acme", hint="6789")
    client, seen = _client(
        ListProviderKeys=control_pb.ListProviderKeysResponse(
            rows=[row], background_spend=True, central_providers=["anthropic"]
        )
    )
    got = client.list_provider_keys()
    assert seen["method"] == "ListProviderKeys"
    assert [r.name for r in got.rows] == ["acme"]
    assert got.background_spend is True
    assert list(got.central_providers) == ["anthropic"]


def test_set_default_provider_key_sends_provider_and_name():
    client, seen = _client()
    client.set_default_provider_key("openrouter", "acme")
    assert seen["method"] == "SetDefaultProviderKey"
    assert seen["request"].provider == "openrouter"
    assert seen["request"].name == "acme"


def test_delete_provider_key_passes_force_and_answers_in_use_by():
    answer = control_pb.DeleteProviderKeyResponse(deleted=False, in_use_by=["c_live"])
    client, seen = _client(DeleteProviderKey=answer)
    got = client.delete_provider_key("openrouter", "acme", force=True)
    assert seen["method"] == "DeleteProviderKey"
    assert seen["request"].provider == "openrouter"
    assert seen["request"].name == "acme"
    assert seen["request"].force is True
    assert got.deleted is False
    assert list(got.in_use_by) == ["c_live"]


def test_set_background_spend_sends_enabled():
    client, seen = _client()
    client.set_background_spend(True)
    assert seen["method"] == "SetBackgroundSpend"
    assert seen["request"].enabled is True


# -- spawn provider_keys tri-state -------------------------------------------


def _capture_spawn(**kwargs):
    client, seen = _client(Spawn=control_pb.SpawnResponse(child_id="c_1"))
    client.spawn(cwd="/work", **kwargs)
    return seen["request"]


def test_spawn_provider_keys_absent_leaves_the_field_unset():
    req = _capture_spawn()
    assert req.provider_keys is None
    assert "providerKeys" not in req.to_dict()


def test_spawn_provider_keys_empty_is_an_explicit_empty_selection():
    req = _capture_spawn(provider_keys={})
    assert req.provider_keys is not None
    assert req.to_dict()["providerKeys"] == {}


def test_spawn_provider_keys_map_is_carried():
    req = _capture_spawn(provider_keys={"openrouter": "acme"})
    assert req.provider_keys.keys == {"openrouter": "acme"}
    assert req.to_dict()["providerKeys"]["keys"] == {"openrouter": "acme"}


def test_spawn_provider_keys_instance_passes_through():
    keys = control_pb.ProviderKeys(keys={"anthropic": "work"})
    req = _capture_spawn(provider_keys=keys)
    assert req.provider_keys is keys


def test_spawn_provider_keys_bad_type_is_refused():
    with pytest.raises(TypeError):
        _capture_spawn(provider_keys="openrouter/acme")


# -- set_settings provider_keys ----------------------------------------------


def test_set_settings_provider_keys_alone_is_accepted():
    client, seen = _client()
    client.set_settings("c_1", provider_keys={"openrouter": "acme"})
    assert seen["method"] == "SetSettings"
    assert seen["request"].provider_keys.keys == {"openrouter": "acme"}


def test_set_settings_provider_keys_absent_is_unset():
    client, seen = _client()
    client.set_settings("c_1", notify="result")
    assert seen["request"].provider_keys is None
    assert "providerKeys" not in seen["request"].to_dict()


def test_set_settings_provider_keys_empty_is_present_empty():
    client, seen = _client()
    client.set_settings("c_1", provider_keys={})
    assert seen["request"].provider_keys is not None
    assert seen["request"].to_dict()["providerKeys"] == {}


def test_set_settings_provider_keys_bad_type_is_refused():
    client, _ = _client()
    with pytest.raises(TypeError):
        client.set_settings("c_1", provider_keys=["openrouter/acme"])


# -- presets -------------------------------------------------------------------


def test_put_preset_carries_provider_keys_from_a_dict():
    client, seen = _client(PutPreset=control_pb.PutPresetResponse())
    client.put_preset(
        {"name": "seat", "kind": "fundi", "provider_keys": {"openrouter": "acme"}}
    )
    assert seen["request"].preset.provider_keys.keys == {"openrouter": "acme"}


def test_put_preset_absent_provider_keys_stays_none():
    client, seen = _client(PutPreset=control_pb.PutPresetResponse())
    client.put_preset({"name": "seat", "kind": "fundi"})
    assert seen["request"].preset.provider_keys is None
