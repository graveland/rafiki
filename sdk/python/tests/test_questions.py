# SPDX-License-Identifier: Apache-2.0
"""Unit tests for the operator-question verbs, with no daemon involved.

Each verb builds one generated request and hands it to ``_call``; these tests
capture that request and assert the wire shape it carries. The watch rides the
stream transport instead, so its test scripts the envelopes a daemon sends and
checks what the iterator yields, including the snapshot-end marker.
"""

import json
import struct

import httpx
import pytest

from rafiki import Client
from rafiki._gen import control_pb
from rafiki.connect import EPOCH, EPOCH_HEADER
from rafiki.errors import ConnectError


def _capture(method, response=None, **kwargs):
    """Run one verb against a captured ``_call``; return the request it built."""
    client = Client("unix:///nonexistent/rafiki.sock")
    seen = {}

    def fake_call(called, request, response_cls, timeout=None):
        seen["method"] = called
        seen["request"] = request
        seen["body"] = request.to_dict()
        seen["result"] = response if response is not None else response_cls()
        return seen["result"]

    client._call = fake_call
    seen["value"] = getattr(client, method)(**kwargs)
    return seen


# ── reads ────────────────────────────────────────────────────────────────────


def test_list_questions_carries_every_filter():
    seen = _capture(
        "list_questions_page",
        state="open",
        turn="operator",
        ledger="ops",
        group_id="g_1",
        asked_by="c_1",
        limit=25,
        page_token="tok",
    )
    assert seen["method"] == "ListQuestions"
    body = seen["body"]
    assert body["state"] == "open"
    assert body["turn"] == "operator"
    assert body["ledger"] == "ops"
    assert body["groupId"] == "g_1"
    assert body["askedBy"] == "c_1"
    assert body["limit"] == 25
    assert body["pageToken"] == "tok"


def test_list_questions_unset_filters_are_absent():
    seen = _capture("list_questions")
    assert seen["method"] == "ListQuestions"
    # An absent field is the daemon's "no filter", never an empty-string match.
    assert seen["body"] == {}


def test_list_questions_returns_the_page_rows():
    response = control_pb.ListQuestionsResponse(
        questions=[control_pb.Question(id="q_1", title="ship it?", rev=2)],
        next_page_token="",
    )
    seen = _capture("list_questions", response=response)
    assert [q.id for q in seen["value"]] == ["q_1"]


def test_get_question_names_the_id():
    response = control_pb.GetQuestionResponse(
        question=control_pb.Question(id="q_1", turn="operator", state="open")
    )
    seen = _capture("get_question", response=response, id="q_1")
    assert seen["method"] == "GetQuestion"
    assert seen["body"] == {"id": "q_1"}
    assert seen["value"].turn == "operator"


# ── the asker's verbs ────────────────────────────────────────────────────────


def test_create_question_maps_every_field():
    seen = _capture(
        "create_question",
        title="ship it?",
        body="the template is gone",
        ledger="ops",
        options=[
            {"key": "yes", "label": "ship", "detail": "today"},
            control_pb.QuestionOption(key="no", label="hold"),
        ],
        recommended="yes",
        reason="it is ready",
        group_id="g_1",
        new_group=False,
    )
    assert seen["method"] == "CreateQuestion"
    body = seen["body"]
    assert body["title"] == "ship it?"
    assert body["body"] == "the template is gone"
    assert body["ledger"] == "ops"
    assert body["options"] == [
        {"key": "yes", "label": "ship", "detail": "today"},
        {"key": "no", "label": "hold"},
    ]
    assert body["recommended"] == "yes"
    assert body["reason"] == "it is ready"
    assert body["groupId"] == "g_1"
    # False is the wire's unset: the daemon mints no group.
    assert "newGroup" not in body


def test_create_question_new_group_and_no_options():
    seen = _capture("create_question", title="t", body="b", new_group=True)
    assert seen["body"]["newGroup"] is True
    assert "options" not in seen["body"]


def test_create_question_refuses_an_unknown_option_field():
    with pytest.raises(ValueError, match="question option: unknown field"):
        _capture(
            "create_question",
            title="t",
            body="b",
            options=[{"key": "yes", "label": "ship", "details": "typo"}],
        )


def test_update_question_replaces_the_content():
    seen = _capture(
        "update_question",
        id="q_1",
        expect_rev=3,
        title="ship it today?",
        body="revised",
        options=[{"key": "yes", "label": "ship"}],
        recommended="yes",
        reason="because",
    )
    assert seen["method"] == "UpdateQuestion"
    body = seen["body"]
    assert body["id"] == "q_1"
    assert body["expectRev"] == "3"
    assert body["title"] == "ship it today?"
    assert body["body"] == "revised"
    assert body["options"] == [{"key": "yes", "label": "ship"}]
    assert body["recommended"] == "yes"
    assert body["reason"] == "because"


def test_update_question_omitted_fields_are_cleared():
    seen = _capture("update_question", id="q_1", expect_rev=1, title="t", body="b")
    # An update rewrites the record: no options, recommendation or reason means
    # the daemon stores none, which is why the fields are absent, not stale.
    assert "options" not in seen["body"]
    assert "recommended" not in seen["body"]
    assert "reason" not in seen["body"]


def test_withdraw_question_carries_the_revision():
    response = control_pb.WithdrawQuestionResponse(
        question=control_pb.Question(id="q_1", state="withdrawn")
    )
    seen = _capture("withdraw_question", response=response, id="q_1", expect_rev=4)
    assert seen["method"] == "WithdrawQuestion"
    assert seen["body"] == {"id": "q_1", "expectRev": "4"}
    assert seen["value"].state == "withdrawn"


def test_reply_question_carries_the_revision_and_text():
    seen = _capture("reply_question", id="q_1", rev=2, text="which env?")
    assert seen["method"] == "ReplyQuestion"
    assert seen["body"] == {"id": "q_1", "rev": "2", "text": "which env?"}


# ── the operator's verbs ─────────────────────────────────────────────────────


def test_answer_question_carries_the_option_key():
    response = control_pb.AnswerQuestionResponse(
        question=control_pb.Question(id="q_1", state="answered", answer_key="yes")
    )
    seen = _capture("answer_question", response=response, id="q_1", rev=3, key="yes")
    assert seen["method"] == "AnswerQuestion"
    assert seen["body"] == {"id": "q_1", "rev": "3", "key": "yes"}
    assert seen["value"].answer_key == "yes"


def test_answer_question_carries_free_text():
    seen = _capture("answer_question", id="q_1", rev=1, text="do it on friday")
    assert seen["body"] == {"id": "q_1", "rev": "1", "text": "do it on friday"}


def test_answer_question_requires_a_key_or_text():
    with pytest.raises(ValueError, match="a key or text is required"):
        _capture("answer_question", id="q_1", rev=1)
    with pytest.raises(ValueError, match="a key or text is required"):
        _capture("answer_question", id="q_1", rev=1, key="", text="")


def test_answer_group_takes_id_revision_pairs():
    response = control_pb.AnswerGroupResponse(
        questions=[control_pb.Question(id="q_1"), control_pb.Question(id="q_2")]
    )
    seen = _capture(
        "answer_group", response=response, group_id="g_1", items=[("q_2", 5), ("q_1", 2)]
    )
    assert seen["method"] == "AnswerGroup"
    assert seen["body"] == {
        "groupId": "g_1",
        "items": [{"id": "q_2", "rev": "5"}, {"id": "q_1", "rev": "2"}],
    }
    # The daemon answers exactly what was listed, in its own order.
    assert [q.id for q in seen["value"]] == ["q_1", "q_2"]


def test_answer_group_accepts_generated_rows_and_dicts():
    seen = _capture(
        "answer_group",
        group_id="g_1",
        items=[control_pb.QuestionRev(id="q_1", rev=2), {"id": "q_2", "rev": 5}],
    )
    assert seen["body"]["items"] == [{"id": "q_1", "rev": "2"}, {"id": "q_2", "rev": "5"}]


@pytest.mark.parametrize("bad", [("q_1",), ("q_1", 2, 3), "q_1", {"id": "q_1", "revision": 2}])
def test_answer_group_refuses_a_malformed_item(bad):
    with pytest.raises(ValueError, match="answer_group item"):
        _capture("answer_group", group_id="g_1", items=[bad])


# ── the watch ────────────────────────────────────────────────────────────────


def _envelope(body, *, end=False):
    data = json.dumps(body).encode()
    return struct.pack(">BI", 2 if end else 0, len(data)) + data


# A Connect server stream terminates with an end-of-stream envelope, so a
# scripted stream that stops mid-message is a TRUNCATED one.
END_OF_STREAM = _envelope({}, end=True)


def _watch(monkeypatch, frames, ledger="ops"):
    """Yield every change ``watch_questions`` decodes from ``frames``."""
    requests = []
    headers = {EPOCH_HEADER: EPOCH}

    def respond(request):
        requests.append(request)
        return httpx.Response(200, headers=headers, content=b"".join(frames) + END_OF_STREAM)

    url = "http://127.0.0.1:1"
    with httpx.Client(transport=httpx.MockTransport(respond)) as wire:
        monkeypatch.setattr(httpx, "Client", lambda **options: wire)
        changes = list(Client(url).watch_questions(ledger))
    return requests, changes


def test_watch_questions_sends_the_ledger_and_never_idles_out(monkeypatch):
    requests, _ = _watch(monkeypatch, [_envelope({"snapshotEnd": True})])
    assert len(requests) == 1
    request = requests[0]
    assert request.url.path.endswith("/WatchQuestions")
    assert json.loads(request.content[5:]) == {"ledger": "ops"}
    # A watch is quiet by nature: no read budget may end it as if it were dead.
    assert request.extensions["timeout"]["read"] is None


def test_watch_questions_decodes_a_snapshot_then_live_changes(monkeypatch):
    frames = [
        _envelope({"seq": "2", "upsert": {"id": "q_1", "seq": "2", "state": "open"}}),
        _envelope({"seq": "5", "upsert": {"id": "q_2", "seq": "5", "state": "open"}}),
        # The marker carries no seq and no arm but snapshot_end.
        _envelope({"snapshotEnd": True}),
        _envelope({"seq": "7", "removedId": "q_1"}),
        _envelope({"seq": "8", "upsert": {"id": "q_2", "seq": "8", "state": "open"}}),
    ]
    _, changes = _watch(monkeypatch, frames)
    assert [(c.seq, c.upsert.id if c.upsert else None, c.removed_id) for c in changes] == [
        (2, "q_1", None),
        (5, "q_2", None),
        (0, None, None),
        (7, None, "q_1"),
        (8, "q_2", None),
    ]
    assert [c.snapshot_end for c in changes] == [None, None, True, None, None]
    # seq is what a client compares: only a HIGHER seq for a question is applied.
    assert changes[4].seq > changes[1].seq


def test_watch_questions_marks_an_empty_snapshot(monkeypatch):
    _, changes = _watch(monkeypatch, [_envelope({"snapshotEnd": True})], ledger="")
    assert len(changes) == 1
    assert changes[0].snapshot_end is True
    assert changes[0].seq == 0
    assert changes[0].upsert is None
    assert changes[0].removed_id is None


def test_watch_questions_ends_on_a_truncated_stream(monkeypatch):
    # No end-of-stream envelope: the connection died mid-stream. That is a hole
    # in the caller's view, so the iterator ends (the caller re-opens and
    # resnapshots) rather than raising the internal transport error.
    headers = {EPOCH_HEADER: EPOCH}
    frames = _envelope({"seq": "1", "upsert": {"id": "q_1", "seq": "1"}})

    def respond(request):
        return httpx.Response(200, headers=headers, content=frames)

    url = "http://127.0.0.1:1"
    with httpx.Client(transport=httpx.MockTransport(respond)) as wire:
        monkeypatch.setattr(httpx, "Client", lambda **options: wire)
        changes = list(Client(url).watch_questions())
    assert [c.upsert.id for c in changes] == ["q_1"]


def test_a_stale_revision_arrives_as_failed_precondition(monkeypatch):
    """The code a caller tests for "the question changed" is the wire's own:
    the daemon's refusal is never wrapped or remapped by the SDK."""
    headers = {EPOCH_HEADER: EPOCH}

    def respond(request):
        return httpx.Response(
            400,
            headers=headers,
            json={"code": "failed_precondition", "message": "question changed; reload it"},
        )

    url = "http://127.0.0.1:1"
    with httpx.Client(transport=httpx.MockTransport(respond)) as wire:
        monkeypatch.setattr(httpx, "Client", lambda **options: wire)
        with pytest.raises(ConnectError) as changed:
            Client(url, token="t").answer_question("q_1", 2, key="yes")
    assert changed.value.code == "failed_precondition"


def test_watch_questions_surfaces_a_refusal(monkeypatch):
    headers = {EPOCH_HEADER: EPOCH}

    def respond(request):
        return httpx.Response(
            403, headers=headers, json={"code": "permission_denied", "message": "named user only"}
        )

    url = "http://127.0.0.1:1"
    with httpx.Client(transport=httpx.MockTransport(respond)) as wire:
        monkeypatch.setattr(httpx, "Client", lambda **options: wire)
        with pytest.raises(ConnectError) as refused:
            list(Client(url, token="per-token").watch_questions())
    assert refused.value.code == "permission_denied"


@pytest.mark.parametrize(
    "reason,flag",
    [
        ("question_stale", "question_stale"),
        ("question_not_open", "question_not_open"),
        ("question_group", "question_group"),
    ],
)
def test_question_refusals_expose_their_reason(monkeypatch, reason, flag):
    """The three question refusals share one Connect code, so the ErrorInfo
    reason is what tells them apart. Each property is exact about both halves."""
    headers = {EPOCH_HEADER: EPOCH}

    def respond(request):
        return httpx.Response(
            400,
            headers=headers,
            json={
                "code": "failed_precondition",
                "message": "refused",
                "details": [{"debug": {"reason": reason, "domain": "rafiki"}}],
            },
        )

    url = "http://127.0.0.1:1"
    with httpx.Client(transport=httpx.MockTransport(respond)) as wire:
        monkeypatch.setattr(httpx, "Client", lambda **options: wire)
        with pytest.raises(ConnectError) as refused:
            Client(url, token="t").answer_question("q_1", 2, key="yes")

    err = refused.value
    assert err.reason == reason
    for name in ("question_stale", "question_not_open", "question_group"):
        assert getattr(err, name) is (name == flag)

    # The right reason on another code is not this refusal.
    assert getattr(ConnectError("invalid_argument", "refused", 400, reason), flag) is False
    # And the code without the reason is not it either.
    assert getattr(ConnectError("failed_precondition", "refused", 400), flag) is False
