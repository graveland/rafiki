# SPDX-License-Identifier: Apache-2.0
"""Unit tests for the push notification verbs, with no daemon involved."""

from rafiki import Client
from rafiki._gen import control_pb


def _client(**responses):
    client = Client("unix:///nonexistent/rafiki.sock")
    seen = []

    def fake_call(method, request, response_cls, timeout=None):
        seen.append((method, request))
        return responses.get(method) or response_cls()

    client._call = fake_call
    return client, seen


def test_put_push_device_maps_fields_and_returns_the_device():
    device = control_pb.PushDevice(id="d1", state=control_pb.PushDeviceState.PUSH_DEVICE_STATE_ACTIVE)
    client, seen = _client(PutPushDevice=control_pb.PutPushDeviceResponse(device=device))
    got = client.put_push_device(
        "i1", "Phone", relay="https://r.example", permit="p", message_key=b"k" * 32, badge=False
    )
    method, req = seen[0]
    assert method == "PutPushDevice"
    assert (req.install_id, req.name, req.relay, req.permit) == ("i1", "Phone", "https://r.example", "p")
    assert req.message_key == b"k" * 32
    assert list(req.kinds) == ["question"]
    assert req.badge is False
    assert got.id == "d1"


def test_the_other_push_verbs_address_their_procedures():
    client, seen = _client(
        ListPushDevices=control_pb.ListPushDevicesResponse(devices=[control_pb.PushDevice(id="d1")])
    )
    client.push_setup()
    assert [d.id for d in client.list_push_devices()] == ["d1"]
    client.delete_push_device("d1")
    client.test_push("d2")
    client.report_activity()
    client.report_activity(False)
    client.see_notice("n_1")
    assert [m for m, _ in seen] == [
        "GetPushSetup",
        "ListPushDevices",
        "DeletePushDevice",
        "TestPush",
        "ReportActivity",
        "ReportActivity",
        "SeeNotice",
    ]
    assert seen[2][1].id == "d1"
    assert seen[3][1].id == "d2"
    assert [seen[4][1].active, seen[5][1].active] == [True, False]
    assert seen[6][1].id == "n_1"


def test_watch_notices_asks_for_the_later_ones_and_yields_events():
    client, _ = _client()
    asked = []

    class Conn:
        def stream(self, method, body, read_timeout=None):
            asked.append((method, body))
            yield {"notice": {"id": "n_2", "title": "Deployed"}}
            yield {"heartbeat": True}

    client._conn = Conn()
    events = list(client.watch_notices("n_1"))
    assert asked == [("WatchNotices", {"afterId": "n_1"})]
    assert events[0].notice.title == "Deployed"
    assert events[1].heartbeat is True
    list(client.watch_notices("n_", kinds=["result"]))
    assert asked[1] == ("WatchNotices", {"afterId": "n_", "kinds": ["result"]})
