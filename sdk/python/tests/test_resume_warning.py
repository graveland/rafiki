# SPDX-License-Identifier: Apache-2.0

import pytest

from rafiki import Client, RafikiResumeWarning
from rafiki._gen import control_pb


def test_resume_read_and_emit_wire_warnings():
    client = Client("unix:///nonexistent/rafiki.sock")

    def fake_call(method, request, response_cls):
        assert method == "Resume"
        assert request.to_dict() == {"childId": "c_1", "apiKey": "explicit"}
        assert response_cls is control_pb.ResumeResponse
        return response_cls.from_dict({"childId": "c_1", "warnings": ["memory block omitted"]})

    client._call = fake_call
    with pytest.warns(RafikiResumeWarning, match="memory block omitted"):
        assert client.resume("c_1", api_key="explicit") == "c_1"
