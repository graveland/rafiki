# SPDX-License-Identifier: Apache-2.0

import json
import struct

import httpx

from rafiki import Client
from rafiki._gen import event_pb


def test_worker_silence_kind_survives_history_and_stream():
    body = "No model output observed; inspect the worker before acting."
    event = {"childId": "parent", "userMessage": {"injected": [
        {"index": 1, "injectedKind": "worker-silence", "text": {"text": body}},
    ]}}
    data = json.dumps(event).encode()
    envelope = struct.pack(">BI", 0, len(data)) + data + struct.pack(">BI", 2, 0)

    def respond(request):
        headers = {"Rafiki-Protocol": "4"}
        if request.url.path.endswith("/GetHistory"):
            return httpx.Response(200, headers=headers, json={"events": [event]})
        assert request.url.path.endswith("/StreamEvents")
        return httpx.Response(200, headers=headers, content=envelope)

    client = Client("http://127.0.0.1:1")
    client._conn._http.close()
    with httpx.Client(transport=httpx.MockTransport(respond)) as mock:
        client._conn._http = mock
        history = client.get_history("parent")
        streamed = [event_pb.Event.from_dict(item) for item in client._conn.stream("StreamEvents", {})]
        for decoded in (history, streamed):
            assert len(decoded) == 1
            message = decoded[0].user_message
            assert not message.content
            assert len(message.injected) == 1
            block = message.injected[0]
            assert block.injected_kind == "worker-silence"
            assert block.index == 1
            assert block.text.text == body
