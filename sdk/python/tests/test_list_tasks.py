# SPDX-License-Identifier: Apache-2.0

from rafiki import Client
from rafiki._gen import control_pb


def test_list_tasks_page_exposes_continuation_without_changing_legacy_list():
    client = Client("unix:///nonexistent/rafiki.sock")
    requests = []
    row = control_pb.TaskRow(handle="2.1", scope="project.release")

    def fake_call(method, req, response_cls):
        assert method == "ListTasks"
        requests.append(req.to_dict())
        return response_cls(tasks=[row], next_page_token="next")

    client._call = fake_call
    page = client.list_tasks_page(ledger="project.release", limit=1, page_token="old")
    assert page.next_page_token == "next"
    assert page.tasks == [row]
    assert requests[0]["pageToken"] == "old"
    assert client.list_tasks(owner_child_id="c_one") == [row]
    assert "pageToken" not in requests[1]
