# SPDX-License-Identifier: Apache-2.0
"""Unit tests for the get_context_breakdown verb, with no daemon involved.

The verb is thin: it builds a GetContextBreakdownRequest carrying the child id,
calls _call, and returns the response.
"""

from rafiki import Client
from rafiki._gen import control_pb


def test_get_context_breakdown_sends_the_child_id():
    client = Client("unix:///nonexistent/rafiki.sock")
    seen = {}

    def fake_call(method, request, response_cls, timeout=None):
        seen["method"] = method
        seen["request"] = request
        seen["response_cls"] = response_cls
        return control_pb.GetContextBreakdownResponse(
            prompt_tokens=1200,
            overhead_tokens=850,
            context_window=200000,
            warning="overhead is 43% of the window",
        )

    client._call = fake_call

    resp = client.get_context_breakdown("c_1")

    assert seen["method"] == "GetContextBreakdown"
    assert seen["response_cls"] is control_pb.GetContextBreakdownResponse
    req = seen["request"]
    assert isinstance(req, control_pb.GetContextBreakdownRequest)
    assert req.child_id == "c_1"
    assert req.to_dict() == {"childId": "c_1"}
    assert resp.prompt_tokens == 1200
    assert resp.overhead_tokens == 850
    assert resp.context_window == 200000
    assert resp.warning == "overhead is 43% of the window"
