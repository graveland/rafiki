// SPDX-License-Identifier: Apache-2.0

package demo

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/protocol"
)

//go:embed sample
var sample embed.FS

// WriteSample puts the project that the agents look at into dir, over what a visitor
// may have changed there.
func WriteSample(dir string) error {
	files, err := fs.Sub(sample, "sample")
	if err != nil {
		return err
	}
	return fs.WalkDir(files, ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		data, err := fs.ReadFile(files, name)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(dir, name), data, 0o644)
	})
}

// Server is the demonstration server as its visitor sees it. All visitors share one
// user.
type Server struct {
	client rafikiv1connect.ControlClient
	// dir is the project's directory on the executor.
	dir string
}

// Connect returns the server at url for the user of token.
func Connect(url, token, dir string) *Server {
	h := &http.Client{Transport: userTransport{token}}
	return &Server{client: rafikiv1connect.NewControlClient(h, strings.TrimRight(url, "/")), dir: dir}
}

type userTransport struct{ token string }

func (t userTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+t.token)
	r.Header.Set(protocol.EpochHeader, strconv.Itoa(protocol.Epoch))
	r.Header.Set(protocol.APILevelHeader, strconv.Itoa(protocol.APILevel))
	return http.DefaultTransport.RoundTrip(r)
}

// Reset removes what visitors left: all agents, notices, open questions and memories. The
// login and the phones stay.
func (s *Server) Reset(ctx context.Context) error {
	children, err := s.children(ctx)
	if err != nil {
		return err
	}
	for _, c := range children {
		if c.GetLabels()["rafiki/parent"] == "" {
			if err := s.remove(ctx, c.GetChildId()); err != nil {
				return err
			}
		}
	}
	if err := s.closeNotices(ctx, ""); err != nil {
		return err
	}
	for {
		open, err := s.client.ListQuestions(ctx, connect.NewRequest(&rafikiv1.ListQuestionsRequest{State: "open"}))
		if err != nil {
			return fmt.Errorf("list questions: %w", err)
		}
		if len(open.Msg.GetQuestions()) == 0 {
			break
		}
		for _, q := range open.Msg.GetQuestions() {
			_, err := s.client.WithdrawQuestion(ctx, connect.NewRequest(&rafikiv1.WithdrawQuestionRequest{Id: q.GetId(), ExpectRev: q.GetRev()}))
			if err != nil {
				return fmt.Errorf("withdraw question %s: %w", q.GetId(), err)
			}
		}
	}
	for {
		pending, err := s.client.ListPendingMemories(ctx, connect.NewRequest(&rafikiv1.ListPendingMemoriesRequest{}))
		if err != nil {
			return fmt.Errorf("list proposals: %w", err)
		}
		if len(pending.Msg.GetPending()) == 0 {
			break
		}
		for _, m := range pending.Msg.GetPending() {
			_, err := s.client.RejectMemory(ctx, connect.NewRequest(&rafikiv1.RejectMemoryRequest{
				Id: m.GetId(), ExpectReviewGeneration: m.GetReviewGeneration(),
				ExpectPendingSha256: m.GetPendingSha256(), ExpectLiveSha256: m.GetLiveSha256(),
			}))
			if err != nil {
				return fmt.Errorf("reject proposal %s: %w", m.GetPath(), err)
			}
		}
	}
	return s.removeMemories(ctx)
}

// closeNotices closes the open notices, results and failures of an agent, or of all
// with an empty agent. They outlive the agent.
func (s *Server) closeNotices(ctx context.Context, agent string) error {
	for after := "n_"; after != ""; {
		ids, last, err := s.openNotices(ctx, after, agent)
		if err != nil {
			return fmt.Errorf("list notices: %w", err)
		}
		for _, id := range ids {
			if _, err := s.client.SeeNotice(ctx, connect.NewRequest(&rafikiv1.SeeNoticeRequest{Id: id})); err != nil {
				return fmt.Errorf("close notice %s: %w", id, err)
			}
		}
		after = last
	}
	return nil
}

// openNotices returns the agent's notices from one page of the open ones, and the last
// ID of that page, which is empty for an empty page.
func (s *Server) openNotices(ctx context.Context, after, agent string) (ids []string, last string, err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := s.client.WatchNotices(ctx, connect.NewRequest(&rafikiv1.WatchNoticesRequest{
		AfterId: after, Kinds: []string{"notice", "trouble", "result"},
	}))
	if err != nil {
		return nil, "", err
	}
	defer func() { _ = stream.Close() }()
	for stream.Receive() {
		if stream.Msg().GetHeartbeat() {
			return ids, last, nil
		}
		if n := stream.Msg().GetNotice(); n != nil {
			last = n.GetId()
			if agent == "" || n.GetAgentId() == agent {
				ids = append(ids, last)
			}
		}
	}
	if err := stream.Err(); err != nil {
		return nil, "", err
	}
	return nil, "", errors.New("the server ended the stream")
}

func (s *Server) removeMemories(ctx context.Context) error {
	var paths []string
	for token := ""; ; {
		page, err := s.client.MemoryPaths(ctx, connect.NewRequest(&rafikiv1.MemoryPathsRequest{PageToken: token}))
		if err != nil {
			return fmt.Errorf("list memories: %w", err)
		}
		for _, p := range page.Msg.GetPaths() {
			if p.GetMemory() {
				paths = append(paths, p.GetPath())
			}
		}
		if token = page.Msg.GetNextPageToken(); token == "" {
			break
		}
	}
	for _, path := range paths {
		if _, err := s.client.DeleteMemory(ctx, connect.NewRequest(&rafikiv1.DeleteMemoryRequest{Path: path})); err != nil {
			return fmt.Errorf("delete memory %s: %w", path, err)
		}
	}
	return nil
}

func (s *Server) children(ctx context.Context) ([]*rafikiv1.ChildSummary, error) {
	r, err := s.client.ListChildren(ctx, connect.NewRequest(&rafikiv1.ListChildrenRequest{}))
	if err != nil {
		return nil, fmt.Errorf("list agents: %w", err)
	}
	return r.Msg.GetChildren(), nil
}

// remove stops and closes an agent with its subagents.
func (s *Server) remove(ctx context.Context, id string) error {
	scope := rafikiv1.DescendantScope_DESCENDANT_SCOPE_TARGET_AND_DESCENDANTS
	// One that is not running refuses the first call and takes the second.
	_, killErr := s.client.Kill(ctx, connect.NewRequest(&rafikiv1.KillRequest{ChildId: id, Scope: scope}))
	if _, err := s.client.Close(ctx, connect.NewRequest(&rafikiv1.CloseRequest{ChildId: id, Scope: scope})); err != nil {
		return fmt.Errorf("close agent %s: %w", id, errors.Join(err, killErr))
	}
	return nil
}

// start makes an agent and gives it prompts, one after the other.
func (s *Server) start(ctx context.Context, name string, prompts ...string) (string, error) {
	r, err := s.client.Spawn(ctx, connect.NewRequest(&rafikiv1.SpawnRequest{Name: name, Kind: protocol.KindFundi, Model: Model, Cwd: s.dir}))
	if err != nil {
		return "", fmt.Errorf("start agent %s: %w", name, err)
	}
	id := r.Msg.GetChildId()
	for _, prompt := range prompts {
		if err := s.say(ctx, id, prompt); err != nil {
			return "", fmt.Errorf("agent %s, %q: %w", name, prompt, err)
		}
	}
	return id, nil
}

// say sends a prompt and waits for the end of the turn.
func (s *Server) say(ctx context.Context, id, prompt string) error {
	before, err := s.history(ctx, id)
	if err != nil {
		return err
	}
	_, err = s.client.Send(ctx, connect.NewRequest(&rafikiv1.SendRequest{
		ChildId: id, Mode: rafikiv1.SendMode_SEND_MODE_PROMPT,
		Blocks: []*rafikiv1.ContentBlock{{Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: prompt}}}},
	}))
	if err != nil {
		return err
	}
	return s.settled(ctx, id, len(before))
}

func (s *Server) child(ctx context.Context, id string) (*rafikiv1.ChildSummary, error) {
	r, err := s.client.GetChild(ctx, connect.NewRequest(&rafikiv1.GetChildRequest{ChildId: id}))
	if err != nil {
		return nil, err
	}
	return r.Msg.GetChild(), nil
}

func (s *Server) history(ctx context.Context, id string) ([]*rafikiv1.Event, error) {
	r, err := s.client.GetHistory(ctx, connect.NewRequest(&rafikiv1.GetHistoryRequest{ChildId: id}))
	if err != nil {
		return nil, fmt.Errorf("read the conversation: %w", err)
	}
	return r.Msg.GetEvents(), nil
}

// settled waits until the conversation has a finished answer after its first before
// events, or the agent failed.
func (s *Server) settled(ctx context.Context, id string, before int) error {
	return poll(ctx, func() (bool, error) {
		c, err := s.child(ctx, id)
		if err != nil {
			return false, err
		}
		switch protocol.DisplayState(c.GetDisplayState()) {
		case protocol.DisplayExited:
			return false, errors.New("the agent has exited")
		case protocol.DisplayWorking:
			return false, nil
		case protocol.DisplayFailed:
			return true, nil
		}
		events, err := s.history(ctx, id)
		if err != nil || len(events) <= before {
			return false, err
		}
		blocks := events[len(events)-1].GetAssistantMessage().GetContent()
		return len(blocks) > 0 && blocks[len(blocks)-1].GetToolUse() == nil, nil
	})
}

// ready waits for the executor, which connects a moment after the server or itself
// started.
func (s *Server) ready(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	err := poll(ctx, func() (bool, error) {
		r, err := s.client.ListExecutors(ctx, connect.NewRequest(&rafikiv1.ListExecutorsRequest{}))
		if err != nil {
			return false, err
		}
		return slices.ContainsFunc(r.Msg.GetRows(), (*rafikiv1.ExecutorRow).GetConnected), nil
	})
	if err != nil {
		return fmt.Errorf("wait for the executor: %w", err)
	}
	return nil
}

func poll(ctx context.Context, done func() (bool, error)) error {
	for {
		ok, err := done()
		if ok || err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// Seed makes the agents a visitor finds, one for each thing the app shows.
func (s *Server) Seed(ctx context.Context) error {
	if err := s.ready(ctx); err != nil {
		return err
	}
	for _, a := range []struct {
		name    string
		prompts []string
	}{
		{"start-here", []string{"Hello, what can you do?"}},
		{"menu-page", []string{"Look at the files of the project", "Explain how the page works"}},
		{"price-check", []string{"Check the prices and report the result"}},
		{"house-rules", []string{"Remember to ask me before you change a price"}},
		{"publish", []string{"Prepare the new menu page and ask me before you publish"}},
	} {
		if _, err := s.start(ctx, a.name, a.prompts...); err != nil {
			return err
		}
	}
	return nil
}

// Check plays every scene as a visitor would and says what did not happen. It leaves
// nothing behind.
func (s *Server) Check(ctx context.Context) (err error) {
	if err := s.ready(ctx); err != nil {
		return err
	}
	id, err := s.start(ctx, "self-check", "Hello")
	if err != nil {
		return err
	}
	defer func() {
		clean, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		err = errors.Join(err, s.remove(clean, id), s.closeNotices(clean, id))
	}()
	for _, step := range []struct {
		prompt string
		check  func() error
	}{
		{"files", func() error { return s.answered(ctx, id, "bakery") }},
		{"notify", func() error { return s.answered(ctx, id, "Sent.") }},
		{"explain", func() error { return s.answered(ctx, id, "three steps") }},
		{"result", func() error {
			c, err := s.child(ctx, id)
			if err == nil && !strings.Contains(c.GetResult(), "all prices") {
				err = fmt.Errorf("the result is %q", c.GetResult())
			}
			return err
		}},
		{"remember", func() error { return s.checkProposal(ctx, id) }},
		{"question", func() error { return s.checkQuestion(ctx, id) }},
		{"fail", func() error {
			c, err := s.child(ctx, id)
			if err == nil && c.GetDisplayState() != string(protocol.DisplayFailed) {
				err = fmt.Errorf("the agent is %s and not failed", c.GetDisplayState())
			}
			return err
		}},
	} {
		if err := s.say(ctx, id, step.prompt); err != nil {
			return fmt.Errorf("scene %s: %w", step.prompt, err)
		}
		if err := step.check(); err != nil {
			return fmt.Errorf("scene %s: %w", step.prompt, err)
		}
	}
	return nil
}

// answered checks that no tool failed and that the last answer has want.
func (s *Server) answered(ctx context.Context, id, want string) error {
	events, err := s.history(ctx, id)
	if err != nil {
		return err
	}
	last := ""
	for _, e := range events {
		for _, b := range e.GetUserMessage().GetContent() {
			if t := b.GetToolResult(); t.GetIsError() {
				return fmt.Errorf("a tool failed: %v", t.GetContent())
			}
		}
		for _, b := range e.GetAssistantMessage().GetContent() {
			if text := b.GetText().GetText(); text != "" {
				last = text
			}
		}
	}
	if !strings.Contains(last, want) {
		return fmt.Errorf("the last answer is %q", last)
	}
	return nil
}

func (s *Server) checkProposal(ctx context.Context, id string) error {
	r, err := s.client.ListPendingMemories(ctx, connect.NewRequest(&rafikiv1.ListPendingMemoriesRequest{}))
	if err != nil {
		return err
	}
	for _, m := range r.Msg.GetPending() {
		if m.GetPendingByChild() == id {
			_, err := s.client.RejectMemory(ctx, connect.NewRequest(&rafikiv1.RejectMemoryRequest{
				Id: m.GetId(), ExpectReviewGeneration: m.GetReviewGeneration(),
				ExpectPendingSha256: m.GetPendingSha256(), ExpectLiveSha256: m.GetLiveSha256(),
			}))
			return err
		}
	}
	return errors.New("the agent proposed nothing")
}

// checkQuestion replies to the question, waits for the agent's reply, and answers.
func (s *Server) checkQuestion(ctx context.Context, id string) error {
	question := func() (*rafikiv1.Question, error) {
		r, err := s.client.ListQuestions(ctx, connect.NewRequest(&rafikiv1.ListQuestionsRequest{State: "open", AskedBy: id}))
		if err != nil {
			return nil, err
		}
		if len(r.Msg.GetQuestions()) == 0 {
			return nil, errors.New("there is no question of the agent")
		}
		return r.Msg.GetQuestions()[0], nil
	}
	q, err := question()
	if err != nil {
		return err
	}
	_, err = s.client.ReplyQuestion(ctx, connect.NewRequest(&rafikiv1.ReplyQuestionRequest{Id: q.GetId(), Rev: q.GetRev(), Text: "How long does it take?"}))
	if err != nil {
		return fmt.Errorf("reply: %w", err)
	}
	err = poll(ctx, func() (bool, error) {
		q, err = question()
		return err == nil && q.GetTurn() == "operator" && slices.ContainsFunc(q.GetEvents(), func(e *rafikiv1.QuestionEvent) bool {
			return e.GetAuthorKind() == "asker" && e.GetKind() == "reply"
		}), err
	})
	if err != nil {
		return fmt.Errorf("wait for the agent's reply: %w", err)
	}
	if err := s.settled(ctx, id, 0); err != nil {
		return err
	}
	before, err := s.history(ctx, id)
	if err != nil {
		return err
	}
	_, err = s.client.AnswerQuestion(ctx, connect.NewRequest(&rafikiv1.AnswerQuestionRequest{Id: q.GetId(), Rev: q.GetRev(), Key: "test"}))
	if err != nil {
		return fmt.Errorf("answer: %w", err)
	}
	if err := s.settled(ctx, id, len(before)); err != nil {
		return err
	}
	return s.answered(ctx, id, "went on with your answer")
}
