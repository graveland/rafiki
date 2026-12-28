// SPDX-License-Identifier: Apache-2.0

package demo

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"go.graveland.dev/rafiki/pkg/inject"
)

// maxRequest bounds a request. The context window in the provider entry keeps real
// ones far below it.
const maxRequest = 16 << 20

// Provider is a model provider that speaks the Anthropic Messages API and answers
// from the scenes. It keeps nothing between requests: the conversation in a request
// says which reply is next.
type Provider struct {
	// Pace is the time between two words of an answer.
	Pace time.Duration
	// Executor is the name of the one that has the sample project. An agent that may
	// use every executor has to say which.
	Executor string
}

type message struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
}

type block struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

func (p *Provider) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.Path != "/v1/messages" {
		refuse(w, http.StatusNotFound, "not_found_error", "this provider only has POST /v1/messages")
		return
	}
	var req struct {
		Model    string    `json:"model"`
		Messages []message `json:"messages"`
		Stream   bool      `json:"stream"`
	}
	body := http.MaxBytesReader(w, r.Body, maxRequest)
	if err := json.NewDecoder(body).Decode(&req); err != nil {
		refuse(w, http.StatusBadRequest, "invalid_request_error", "the request cannot be read: "+err.Error())
		return
	}
	next := nextReply(req.Messages)
	if next.Refusal != "" {
		refuse(w, http.StatusBadRequest, "invalid_request_error", next.Refusal)
		return
	}
	if next.Tool == "bash" || next.Tool == "read" {
		next.Input["executor"] = p.Executor
	}
	size := 0
	for _, m := range req.Messages {
		size += len(m.Content)
	}
	a := answer{reply: next, model: req.Model, input: size / 4}
	if !req.Stream {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(a.message(a.blocks(), a.stop()))
		return
	}
	a.stream(r.Context(), w, p.Pace)
}

func refuse(w http.ResponseWriter, status int, kind, text string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"type": "error", "error": map[string]any{"type": kind, "message": text}})
}

// nextReply finds the message that began the turn and counts the answers since.
func nextReply(messages []message) reply {
	answered := 0
	for i := len(messages) - 1; i >= 0; i-- {
		if messages[i].Role == "assistant" {
			answered++
			continue
		}
		replies, ok := sceneOf(messages[i].Content)
		if !ok {
			continue
		}
		if answered < len(replies) {
			return replies[answered]
		}
		break
	}
	return reply{Text: "That is all I have for this. " + help}
}

// sceneOf returns the scene that a user message starts. One that only carries the
// result of a tool starts none, also when rafiki added something to it.
func sceneOf(content json.RawMessage) ([]reply, bool) {
	var blocks []block
	if err := json.Unmarshal(content, &blocks); err != nil {
		var text string
		if json.Unmarshal(content, &text) != nil {
			return nil, false
		}
		blocks = []block{{Type: "text", Text: text}}
	}
	var typed []string
	var injected []reply
	continues := false
	for _, b := range blocks {
		switch b.Type {
		case "tool_result":
			continues = true
		case "text":
			kind, body, ok := inject.Classify(b.Text)
			switch {
			case !ok:
				text := b.Text
				if _, rest, clock := inject.SplitClock(text); clock {
					text = rest
				}
				if text = strings.TrimSpace(text); text != "" {
					typed = append(typed, text)
				}
			case kind == inject.KindQuestion || injected == nil:
				injected = injectedScene(kind, body)
			}
		case "image":
			typed = append(typed, "")
		}
	}
	prompt := strings.Join(typed, "\n")
	switch {
	case strings.Contains(prompt, "Respond with TEXT ONLY"):
		// rafiki asks for the summary of a compaction (pkg/llm/compact_prompt.go).
		return []reply{{Text: "<analysis>The visitor tried the scenes of the demonstration.</analysis>\n<summary>The visitor of a demonstration server tried the scripted scenes. Nothing is in flight.</summary>"}}, true
	case len(typed) > 0:
		return sceneFor(prompt), true
	case injected != nil && !continues:
		return injected, true
	}
	return nil, false
}

// answer is one reply on the wire.
type answer struct {
	reply
	model string
	input int
}

func (a answer) stop() string {
	if a.Tool != "" {
		return "tool_use"
	}
	return "end_turn"
}

func (a answer) output() int { return 1 + len(a.Text)/4 }

func (a answer) blocks() []map[string]any {
	var out []map[string]any
	if a.Text != "" {
		out = append(out, map[string]any{"type": "text", "text": a.Text})
	}
	if a.Tool != "" {
		out = append(out, map[string]any{"type": "tool_use", "id": "toolu_" + rand.Text(), "name": a.Tool, "input": a.Input})
	}
	return out
}

func (a answer) message(content []map[string]any, stop any) map[string]any {
	return map[string]any{
		"id": "msg_" + rand.Text(), "type": "message", "role": "assistant", "model": a.model, "content": content,
		"stop_reason": stop, "stop_sequence": nil, "usage": map[string]any{"input_tokens": a.input, "output_tokens": a.output()},
	}
}

func (a answer) stream(ctx context.Context, w http.ResponseWriter, pace time.Duration) {
	w.Header().Set("Content-Type", "text/event-stream")
	flush := http.NewResponseController(w)
	send := func(kind string, fields map[string]any) {
		fields["type"] = kind
		data, _ := json.Marshal(fields)
		fmt.Fprintf(w, "event: %s\ndata: %s\n\n", kind, data)
		_ = flush.Flush()
	}
	send("message_start", map[string]any{"message": a.message([]map[string]any{}, nil)})
	for i, b := range a.blocks() {
		if b["type"] == "text" {
			send("content_block_start", map[string]any{"index": i, "content_block": map[string]any{"type": "text", "text": ""}})
			for _, word := range strings.SplitAfter(a.Text, " ") {
				select {
				case <-ctx.Done():
					return
				case <-time.After(pace):
				}
				send("content_block_delta", map[string]any{"index": i, "delta": map[string]any{"type": "text_delta", "text": word}})
			}
		} else {
			input, _ := json.Marshal(b["input"])
			b["input"] = map[string]any{}
			send("content_block_start", map[string]any{"index": i, "content_block": b})
			send("content_block_delta", map[string]any{"index": i, "delta": map[string]any{"type": "input_json_delta", "partial_json": string(input)}})
		}
		send("content_block_stop", map[string]any{"index": i})
	}
	send("message_delta", map[string]any{
		"delta": map[string]any{"stop_reason": a.stop(), "stop_sequence": nil}, "usage": map[string]any{"output_tokens": a.output()},
	})
	send("message_stop", map[string]any{})
}
