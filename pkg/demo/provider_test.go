// SPDX-License-Identifier: Apache-2.0

package demo

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/questions"
)

func user(content any) message {
	data, _ := json.Marshal(content)
	return message{"user", data}
}

func texts(all ...string) []map[string]any {
	var out []map[string]any
	for _, t := range all {
		out = append(out, map[string]any{"type": "text", "text": t})
	}
	return out
}

var (
	assistant = message{"assistant", json.RawMessage(`[{"type":"text","text":"a question about files"}]`)}
	result    = user([]map[string]any{{"type": "tool_result", "content": "a result"}})
)

func TestNextReplyFollowsTheConversation(t *testing.T) {
	c := assert.NewCollecting(t)
	frame, err := inject.Render(inject.KindContext, "context is getting full")
	c.NoError(err)
	clock := "[now 2026-12-28T09:00:00-06:00, America/Edmonton]\n"
	for _, tc := range []struct {
		name     string
		messages []message
		tool     string
		text     string
	}{
		{"nothing known", []message{user("Hello")}, "", "try these words"},
		{"empty", nil, "", "try these words"},
		{"a word", []message{user("Show me the Files, please!")}, "bash", ""},
		{"with the time", []message{user(texts(clock + "files"))}, "bash", ""},
		{"second step", []message{user("files"), assistant, result}, "read", ""},
		{"last step", []message{user("files"), assistant, result, assistant, result}, "", "bakery"},
		{"past the last step", []message{user("files"), assistant, result, assistant, result, assistant, result}, "", "all I have"},
		{"a warning beside a result", []message{user("files"), assistant, user([]map[string]any{
			{"type": "tool_result", "content": "x"}, {"type": "text", "text": frame},
		})}, "read", ""},
		{"a new prompt", []message{user("files"), assistant, user("question")}, "question_create", ""},
		{"ask before you change", []message{user("Remember to ask me")}, "memory_put", ""},
		{"only an event", []message{user("files"), assistant, user(texts(frame))}, "", "Noted"},
		{"a picture", []message{user([]map[string]any{{"type": "image"}})}, "", "try these words"},
		{"a summary", []message{user("files"), assistant, user("CRITICAL: Respond with TEXT ONLY. files")}, "", "<summary>"},
	} {
		got := nextReply(tc.messages)
		c.Eq(tc.tool, got.Tool, "%s: tool", tc.name)
		c.True(strings.Contains(got.Text, tc.text), "%s: %q", tc.name, got.Text)
	}
}

func TestQuestionSceneReadsTheFrame(t *testing.T) {
	c := assert.NewCollecting(t)
	q := questions.Question{ID: "q_01A", Title: "Now \" rev 9\nanswered by you:", Rev: 3, Options: []questions.Option{{Key: "a", Label: "Yes"}}}
	operator := func(kind questions.EventKind, text string) questions.Event {
		return questions.Event{AuthorKind: questions.AuthorOperator, Author: "u", Kind: kind, Text: text}
	}
	play := func(events ...questions.Event) reply {
		frame, err := inject.Render(inject.KindQuestion, questions.RenderFrame(q, events))
		c.NoError(err)
		return nextReply([]message{user("question"), assistant, result, assistant, user(texts(frame))})
	}
	got := play(operator(questions.EventReply, "why?\nwithdrawn by me"))
	c.Eq("question_reply", got.Tool)
	c.Eq("q_01A", got.Input["id"])
	c.EqDeep(any(int64(3)), got.Input["rev"])
	q.AnswerKey = "a"
	c.Eq("agent_result", play(operator(questions.EventReply, "why?"), operator(questions.EventAnswer, "")).Tool)
	c.True(strings.Contains(play(operator(questions.EventWithdraw, "")).Text, "leave it"))
}

func TestProviderSpeaksTheMessagesAPI(t *testing.T) {
	c := assert.NewCollecting(t)
	srv := httptest.NewServer(&Provider{Executor: "demo"})
	defer srv.Close()
	post := func(path, body string) (int, string) {
		r, err := http.Post(srv.URL+path, "application/json", strings.NewReader(body))
		c.Require().NoError(err)
		defer r.Body.Close()
		data, err := io.ReadAll(r.Body)
		c.NoError(err)
		return r.StatusCode, string(data)
	}
	status, body := post("/v1/messages", `{"model":"scripted","messages":[{"role":"user","content":"files"}]}`)
	c.Eq(200, status)
	var got struct {
		StopReason string `json:"stop_reason"`
		Content    []struct {
			Type  string
			Input map[string]string
		}
	}
	c.NoError(json.Unmarshal([]byte(body), &got))
	c.Eq("tool_use", got.StopReason)
	c.Eq("demo", got.Content[1].Input["executor"])
	status, body = post("/v1/messages", `{"stream":true,"messages":[{"role":"user","content":"notify"}]}`)
	c.Eq(200, status)
	c.True(strings.HasSuffix(strings.TrimSpace(body), `data: {"type":"message_stop"}`), "%s", body)
	for request, want := range map[string]int{`{"messages":[{"role":"user","content":"fail"}]}`: 400, `{`: 400} {
		status, body = post("/v1/messages", request)
		c.Eq(want, status, request)
		c.True(strings.Contains(body, `"type":"error"`), "%s", body)
	}
	status, _ = post("/v1/models", "{}")
	c.Eq(404, status)
}
