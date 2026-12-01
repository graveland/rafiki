# SPDX-License-Identifier: Apache-2.0
"""Unit tests for ``note``'s wire call, with no daemon involved.

``Client.note`` builds a ``NoteRequest`` from its two arguments and hands it to
``_call``; these tests capture that call and assert the method string and the
request it carries. The daemon owns the target boundary, the size cap and every
refusal, so the SDK sends both values unchanged: ``text`` included when it is
empty or only whitespace, which the daemon refuses rather than the client
inventing a rule it does not own.
"""

from rafiki import Client
from rafiki._gen import control_pb


def _capture(child_id="c_other", text="the build is green"):
    """Run Client.note against a captured _call; return what it saw."""
    client = Client("unix:///nonexistent/rafiki.sock")
    seen = {}

    def fake_call(method, request, response_cls, timeout=None):
        seen["method"] = method
        seen["request"] = request
        seen["response_cls"] = response_cls
        return response_cls()

    client._call = fake_call
    seen["result"] = client.note(child_id, text)
    return seen


def test_note_sends_the_control_method():
    # The method string IS the wire address: a rename here is a silently
    # unimplemented RPC on every daemon.
    assert _capture()["method"] == "Note"


def test_note_carries_both_arguments():
    seen = _capture(child_id="c-other.1", text="the build is green")
    assert seen["request"].child_id == "c-other.1"
    assert seen["request"].text == "the build is green"
    assert seen["request"].to_dict() == {
        "childId": "c-other.1",
        "text": "the build is green",
    }


def test_note_forwards_text_verbatim():
    # Whitespace, newlines and non-ASCII travel as written: the daemon trims
    # the value before delivering and before checking the cap, so trimming it
    # here would hide which bytes were actually sent.
    text = "  line one\nline two: ünïcode  "
    seen = _capture(text=text)
    assert seen["request"].text == text
    assert seen["request"].to_dict()["text"] == text


def test_note_sends_text_the_daemon_will_refuse_unchanged():
    for text in ["", "   "]:
        assert _capture(text=text)["request"].text == text
    # An empty body field is omitted from the wire, which the daemon reads as
    # absent and refuses; nothing is substituted for it here.
    assert "text" not in _capture(text="")["request"].to_dict()


def test_note_answers_the_empty_response_with_none():
    seen = _capture()
    assert seen["response_cls"] is control_pb.NoteResponse
    assert seen["result"] is None
