# SPDX-License-Identifier: Apache-2.0

import json
import struct

import httpx

from rafiki import Client
from rafiki._gen import event_pb
from rafiki.connect import ConnectClient, EPOCH, EPOCH_HEADER


def test_worker_silence_kind_survives_history_and_stream(monkeypatch):
    body = "No model output observed; inspect the worker before acting."
    event = {"childId": "parent", "userMessage": {"injected": [
        {"index": 1, "injectedKind": "worker-silence", "text": {"text": body}},
    ]}}
    data = json.dumps(event).encode()
    envelope = struct.pack(">BI", 0, len(data)) + data + struct.pack(">BI", 2, 0)

    def respond(request):
        assert request.headers[EPOCH_HEADER] == EPOCH
        headers = {EPOCH_HEADER: EPOCH}
        if request.url.path.endswith("/GetHistory"):
            return httpx.Response(200, headers=headers, json={"events": [event]})
        assert request.url.path.endswith("/StreamEvents")
        return httpx.Response(200, headers=headers, content=envelope)

    url = "http://127.0.0.1:1"
    with httpx.Client(transport=httpx.MockTransport(respond)) as mock:
        monkeypatch.setattr(httpx, "Client", lambda **options: mock)
        history = Client(url).get_history("parent")
        # The high-level Client offers settled(), not a general raw event
        # feed. Use the public low-level Connect client for StreamEvents.
        connect = ConnectClient(url, max_attempts=1)
        streamed = [event_pb.Event.from_dict(item) for item in connect.stream(
            "StreamEvents", {"subject": {"child": "parent"}}
        )]
    for decoded in (history, streamed):
        assert len(decoded) == 1
        message = decoded[0].user_message
        assert not message.content
        assert len(message.injected) == 1
        block = message.injected[0]
        assert block.injected_kind == "worker-silence"
        assert block.index == 1
        assert block.text.text == body
