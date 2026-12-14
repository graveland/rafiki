package fundi

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/routing"
	"go.graveland.dev/rafiki/pkg/store"

	"github.com/multigres/testkit/assert"
)

const slashSummaryBody = `{"id":"msg_s","type":"message","role":"assistant","model":"claude-x","stop_reason":"end_turn",
 "content":[{"type":"text","text":"<summary>handover</summary>"}],
 "usage":{"input_tokens":200,"output_tokens":20}}`

func compactionPolicyOpt(cfg *EngineConfig) {
	cfg.ConvOpts = append(cfg.ConvOpts, llm.WithCompaction(llm.CompactionPolicy{
		ContextWindowFn: func() int { return 1_000_000 },
	}))
}

func seedFourRows(t *testing.T, eng *Engine) {
	t.Helper()
	assert.NewAborting(t).NoError(eng.conv.SeedHistory(context.Background(), []msg.Message{
		{Role: msg.User, Content: []msg.Block{msg.Text{Text: "a"}}},
		{Role: msg.Assistant, Content: []msg.Block{msg.Text{Text: "b"}}},
		{Role: msg.User, Content: []msg.Block{msg.Text{Text: "c"}}},
		{Role: msg.Assistant, Content: []msg.Block{msg.Text{Text: "d"}}},
	}))
}

func boundaryTriggers(sink *recordingSink) []string {
	var out []string
	for _, ev := range sink.events {
		if cb := ev.GetCompactionBoundary(); cb != nil {
			out = append(out, cb.GetTrigger())
		}
	}
	return out
}

// A /compact prompt compacts and a /clear prompt clears, both in queue order and
// neither as a turn: no agent_start, no assistant call beyond the summary.
func TestSlashCompactAndClearPromptsRunWithoutATurn(t *testing.T) {
	c := assert.NewCollecting(t)
	sink := &recordingSink{}
	eng, out := newTestEngineWithConfig(t, fakeToolSet{}, scriptedSender(t, slashSummaryBody), func(cfg *EngineConfig) {
		compactionPolicyOpt(cfg)
		cfg.NativeSink = sink
	})
	seedFourRows(t, eng)

	eng.HandlePrompt("/compact keep the schema")
	eng.HandlePrompt("/clear")
	eng.Wait()

	types := frameTypes(t, out.String())
	c.Require().GreaterOrEqual(0, indexOf(types, "compaction_end"), "no compaction frames; got %v", types)
	c.Eq(-1, indexOf(types, "agent_start"), "a slash command must not start a turn; got %v", types)
	c.EqDeep([]string{"compaction_start", "compaction_end", "maintenance_start", "maintenance_end"}, slashActivityFrames(types),
		"clear activity is balanced and follows the preceding compact")
	c.EqDeep([]string{"manual", "clear"}, boundaryTriggers(sink), "native boundaries in order")
	for _, ev := range sink.events {
		c.Nil(ev.GetError(), "successful maintenance emits no native error")
	}

	hist, err := eng.conv.History(context.Background())
	c.Require().NoError(err)
	c.Require().Len(hist, 1, "working set after /clear")
	c.True(conv.IsClearBoundary(hist[0]), "working set is the clear boundary")
}

// slashActivityFrames selects frames that bracket a queued command's work.
func slashActivityFrames(types []string) []string {
	var picked []string
	for _, typ := range types {
		switch typ {
		case "compaction_start", "compaction_end", "maintenance_start", "maintenance_end", "agent_error":
			picked = append(picked, typ)
		}
	}
	return picked
}

// The daemon never classifies steer text, so the engine must not either: a steer
// that falls back to a prompt while idle runs as an ordinary turn.
func TestSlashSteerTextIsNotACommand(t *testing.T) {
	c := assert.NewCollecting(t)
	sink := &recordingSink{}
	eng, out := newTestEngineWithConfig(t, fakeToolSet{}, scriptedSender(t, sampleEndTurn), func(cfg *EngineConfig) {
		compactionPolicyOpt(cfg)
		cfg.NativeSink = sink
	})

	eng.HandleSteer("/clear")
	eng.Wait()

	types := frameTypes(t, out.String())
	c.GreaterOrEqual(0, indexOf(types, "agent_start"), "an idle steer must run as a turn; got %v", types)
	c.Empty(boundaryTriggers(sink), "a steer must never clear or compact")
}

// Orphaned steers share one requeued turn, which must not be interpreted as
// a command either.
func TestSlashRequeuedSteersAreNotCommands(t *testing.T) {
	c := assert.NewCollecting(t)
	eng, _ := newTestEngineWithConfig(t, fakeToolSet{}, scriptedSender(t), nil)
	eng.requeueSteers([]queued{{ids: []string{"a"}, text: "/clear"}, {ids: []string{"b"}, text: "fix the tests"}})
	eng.mu.Lock()
	defer eng.mu.Unlock()
	c.Require().Len(eng.pending, 1, "pending after requeue")
	c.False(eng.pending[0].command, "a requeued steer batch is not a command")
	c.EqDeep([]string{"a", "b"}, eng.pending[0].ids, "ids of every requeued steer")
}

// A prompt carrying attachments is a literal turn, never a command.
func TestSlashWithAttachmentsIsNotACommand(t *testing.T) {
	c := assert.NewCollecting(t)
	eng, _ := newTestEngineWithConfig(t, fakeToolSet{}, scriptedSender(t), nil)
	c.False(eng.runSlash("/clear", []llm.UserImage{{MediaType: "image/png", Data: []byte("x")}}), "runSlash consumed an attachment prompt")
}

// /compact on a conversation with no compaction policy is reported, not silent.
func TestSlashCompactWithoutPolicyEmitsAgentError(t *testing.T) {
	c := assert.NewCollecting(t)
	sink := &recordingSink{}
	eng, out := newTestEngineWithConfig(t, fakeToolSet{}, scriptedSender(t), func(cfg *EngineConfig) {
		cfg.NativeSink = sink
	})
	seedFourRows(t, eng)

	eng.HandlePrompt("/compact")
	eng.Wait()

	c.EqDeep([]string{"maintenance_start", "agent_error", "maintenance_end"}, slashActivityFrames(frameTypes(t, out.String())),
		"disabled /compact must report its error before settling, with exactly one activity pair")
	// The framed agent_error reaches only the child's stdout; a StreamEvents
	// subscriber sees the failure only through the durable native error.
	c.Require().Len(sink.events, 1, "one durable native error and nothing else")
	c.Eq("agent_error", sink.events[0].GetError().GetCode())
	c.Eq(llm.ErrCompactionDisabled.Error(), sink.events[0].GetError().GetMessage(),
		"the durable error carries the framed message")
	c.StrContains(out.String(), llm.ErrCompactionDisabled.Error())
}

// The sender fails only when invoked, so this exercises an attempted summary,
// not a policy/history early return. The mounted test exercises an HTTP error.
func TestSlashCompactAttemptErrorPrecedesEnd(t *testing.T) {
	c := assert.NewAborting(t)
	eng, out := newTestEngineWithConfig(t, fakeToolSet{}, scriptedSender(t), compactionPolicyOpt)
	seedFourRows(t, eng)
	eng.HandlePrompt("/compact")
	eng.Wait()
	c.EqDeep([]string{"compaction_start", "agent_error", "compaction_end"},
		slashActivityFrames(frameTypes(t, out.String())), "exactly one error before end")
	c.StrContains(out.String(), "scripted turns exhausted")
}

// ctxBlockingSender holds every call until its context is cancelled.
type ctxBlockingSender struct {
	started chan struct{}
	once    sync.Once
	calls   atomic.Int32
}

func (s *ctxBlockingSender) Send(ctx context.Context, _ *msg.Request, _ msg.EncodeOptions) (*msg.Response, error) {
	s.calls.Add(1)
	s.once.Do(func() { close(s.started) })
	<-ctx.Done()
	return nil, ctx.Err()
}

func (s *ctxBlockingSender) Stream(ctx context.Context, _ *msg.Request, _ msg.EncodeOptions) (msg.StreamDecoder, error) {
	s.calls.Add(1)
	s.once.Do(func() { close(s.started) })
	<-ctx.Done()
	return nil, ctx.Err()
}

// An abort reaches a running /compact, and the engine carries on afterwards: no
// agent_error, and a steer that arrived meanwhile is requeued, not stranded.
func TestSlashCompactIsAbortable(t *testing.T) {
	c := assert.NewCollecting(t)
	bs := &ctxBlockingSender{started: make(chan struct{})}
	eng, out := newTestEngineWithConfig(t, fakeToolSet{}, bs, compactionPolicyOpt)
	seedFourRows(t, eng)

	eng.HandlePrompt("/compact")
	select {
	case <-bs.started:
	case <-time.After(10 * time.Second):
		t.Fatal("the summary call never started")
	}
	eng.HandleSteerID("S1", "while compacting")
	eng.mu.Lock()
	buffered := len(eng.steerBuf)
	eng.mu.Unlock()
	c.Eq(1, buffered, "a steer during /compact buffers like one during a turn")

	eng.HandleAbort()
	// The requeued steer becomes the next turn and reaches the sender (the
	// second call); the first call was the aborted summary.
	deadline := time.Now().Add(10 * time.Second)
	for bs.calls.Load() < 2 {
		if time.Now().After(deadline) {
			t.Fatal("abort did not release /compact and requeue the steer as a turn")
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.Eq(-1, indexOf(frameTypes(t, out.String()), "agent_error"), "an abort is not an error:\n%s", out.String())
	eng.HandleAbort() // release the steer's turn so the engine can shut down
	eng.Wait()
	c.EqDeep([]string{"compaction_start", "compaction_end"}, slashActivityFrames(frameTypes(t, out.String())),
		"aborted summary attempt must emit exactly one compaction pair")
}

func TestEndsAtBoundary(t *testing.T) {
	user := func(s string) msg.Message {
		return msg.Message{Role: msg.User, Content: []msg.Block{msg.Text{Text: s}}}
	}
	assistant := func(s string) msg.Message {
		return msg.Message{Role: msg.Assistant, Content: []msg.Block{msg.Text{Text: s}}}
	}
	cases := []struct {
		name string
		h    []*conv.Node
		want bool
	}{
		{"empty", nil, false},
		{"ordinary tail", []*conv.Node{{Msg: user("hi")}}, false},
		{"clear boundary", []*conv.Node{{Ref: conv.Ref{Kind: conv.KindClear}, Msg: user(store.ClearBoundaryText)}}, true},
		{"claude clear row is a real message", []*conv.Node{{Ref: conv.Ref{Kind: conv.KindClear}, Msg: user("real head")}}, false},
		{"compaction summary alone", []*conv.Node{{Ref: conv.Ref{Kind: conv.KindCompactionSummary}, Msg: user("s")}}, true},
		{"summary then tail", []*conv.Node{
			{Ref: conv.Ref{Kind: conv.KindCompactionSummary}, Msg: user("s")},
			{Ref: conv.Ref{Kind: conv.KindCompactionTail}, Msg: assistant("t")},
		}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.NewCollecting(t).Eq(tc.want, endsAtBoundary(tc.h), "endsAtBoundary")
		})
	}
}

// After a /clear, a restart's auto-resume must not call the model: the working
// set is the boundary alone and there is nothing to answer.
func TestSlashStartupResumeSkipsAfterClear(t *testing.T) {
	c := assert.NewCollecting(t)
	silenceSlog(t)
	bs := &ctxBlockingSender{started: make(chan struct{})}
	client, err := llm.NewClient(llm.WithProviderSender("anthropic", bs), llm.WithDefaultModel("claude-x"))
	c.Require().NoError(err)
	out := &syncBuffer{}
	fe := NewFrontend(strings.NewReader(""), out, nil)
	eng, err := NewEngine(EngineConfig{
		Client: client, Tools: fakeToolSet{}, Provider: "anthropic", ModelID: "claude-x", Name: "w1",
		ConvOpts:   []llm.ConvOption{llm.NewConversation("", "agent")},
		AutoResume: true,
	}, fe)
	c.Require().NoError(err)
	seedFourRows(t, eng)
	c.Require().NoError(eng.conv.Clear(context.Background()))

	eng.Start()
	eng.HandlePrompt("/clear") // a command makes no model call; it runs after startup resume
	eng.Wait()

	c.Eq(int32(0), bs.calls.Load(), "resume after /clear called the model")
	c.Eq(-1, indexOf(frameTypes(t, out.String()), "agent_start"), "resume after /clear started a turn")
}

// systemRecordingSender records the system prompt each request carries, beside
// the scripted response the engine actually runs on.
type systemRecordingSender struct {
	inner   llm.Sender
	mu      sync.Mutex
	systems []string
}

func (s *systemRecordingSender) record(req *msg.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var parts []string
	for _, b := range req.System {
		parts = append(parts, b.Text)
	}
	s.systems = append(s.systems, strings.Join(parts, "\n"))
}

func (s *systemRecordingSender) last() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.systems) == 0 {
		return ""
	}
	return s.systems[len(s.systems)-1]
}

func (s *systemRecordingSender) Send(ctx context.Context, req *msg.Request, opts msg.EncodeOptions) (*msg.Response, error) {
	s.record(req)
	return s.inner.Send(ctx, req, opts)
}

func (s *systemRecordingSender) Stream(ctx context.Context, req *msg.Request, opts msg.EncodeOptions) (msg.StreamDecoder, error) {
	s.record(req)
	return s.inner.Stream(ctx, req, opts)
}

// A /clear is the one moment a running agent may change its system prompt: the
// conversation just started a fresh root, so rebuilt context files cannot bust
// a live prompt cache. The turn AFTER the clear must carry the rebuilt prompt.
func TestSlashClearRebuildsTheSystemPrompt(t *testing.T) {
	c := assert.NewCollecting(t)
	rec := &systemRecordingSender{inner: scriptedSender(t, sampleEndTurn)}
	eng, _ := newTestEngineWithConfig(t, fakeToolSet{}, rec, func(cfg *EngineConfig) {
		cfg.ConvOpts = append(cfg.ConvOpts, llm.SystemText("SPAWN_TIME_PROMPT"))
		cfg.RefreshSystemPrompt = func(context.Context) (llm.PreparedSystemPrompt, error) {
			return llm.PreparedSystemPrompt{Text: "CLEAR_REBUILT_PROMPT"}, nil
		}
	})
	seedFourRows(t, eng)

	eng.HandlePrompt("/clear")
	eng.Wait()
	eng.HandlePrompt("go")
	eng.Wait()

	c.Eq("CLEAR_REBUILT_PROMPT", rec.last(), "the turn after /clear must run on the rebuilt prompt")
}

// A cancellation error returned by the executor while the refresh context
// is still live is a real rebuild failure, not an operator abort.
func TestSlashClearKeepsTheSpawnPromptWhenRebuildFails(t *testing.T) {
	c := assert.NewCollecting(t)
	rec := &systemRecordingSender{inner: scriptedSender(t, sampleEndTurn)}
	sink := &recordingSink{}
	eng, out := newTestEngineWithConfig(t, fakeToolSet{}, rec, func(cfg *EngineConfig) {
		cfg.NativeSink = sink
		cfg.ConvOpts = append(cfg.ConvOpts, llm.SystemText("SPAWN_TIME_PROMPT"))
		cfg.RefreshSystemPrompt = func(ctx context.Context) (llm.PreparedSystemPrompt, error) {
			if ctx.Err() != nil {
				t.Errorf("unexpectedly canceled refresh context: %v", ctx.Err())
			}
			return llm.PreparedSystemPrompt{}, context.Canceled
		}
	})
	seedFourRows(t, eng)

	eng.HandlePrompt("/clear")
	eng.Wait()
	const diagnostic = "clear: rebuild system prompt: context canceled"
	c.StrContains(out.String(), diagnostic, "the failure must be reported")
	c.Require().Len(sink.events, 2, "expected one native error followed by the clear boundary")
	c.Eq(diagnostic, sink.events[0].GetError().GetMessage(), "the live-context failure reaches the durable plane")
	c.EqDeep([]string{"maintenance_start", "agent_error", "maintenance_end"}, slashActivityFrames(frameTypes(t, out.String())),
		"the failure stays visible before clear activity settles")

	eng.HandlePrompt("go")
	eng.Wait()
	c.Eq("SPAWN_TIME_PROMPT", rec.last(), "a failed rebuild must leave the previous prompt in place")
}

// The rebuild reads the workspace over an executor RPC, so an operator's abort
// must cancel it instead of leaving the queue wedged behind a stuck executor.
// The conversation is already cleared, so the previous prompt stays.
func TestSlashClearRefreshIsAbortable(t *testing.T) {
	c := assert.NewCollecting(t)
	rec := &systemRecordingSender{inner: scriptedSender(t, sampleEndTurn)}
	started := make(chan struct{})
	sink := &recordingSink{}
	eng, out := newTestEngineWithConfig(t, fakeToolSet{}, rec, func(cfg *EngineConfig) {
		cfg.NativeSink = sink
		cfg.ConvOpts = append(cfg.ConvOpts, llm.SystemText("SPAWN_TIME_PROMPT"))
		cfg.RefreshSystemPrompt = func(ctx context.Context) (llm.PreparedSystemPrompt, error) {
			close(started)
			<-ctx.Done()
			// Simulate an RPC layer that does not preserve the context error.
			return llm.PreparedSystemPrompt{}, errors.New("executor request interrupted")
		}
	})
	seedFourRows(t, eng)

	eng.HandlePrompt("/clear")
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("the refresh never started")
	}
	eng.HandleAbort()
	eng.Wait()
	c.EqDeep([]string{"maintenance_start", "maintenance_end"}, frameTypes(t, out.String()))
	c.Require().Len(sink.events, 1, "abort leaves only the committed clear boundary")
	c.Eq("clear", sink.events[0].GetCompactionBoundary().GetTrigger())

	eng.HandlePrompt("go")
	eng.Wait()
	c.Eq("SPAWN_TIME_PROMPT", rec.last(), "an aborted rebuild must leave the previous prompt in place")
}

// Let the production refresh timer expire on synctest's clock. The error the
// executor returns need not wrap DeadlineExceeded for this to be a failure.
func TestSlashClearRefreshDeadlineIsNotAbort(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := assert.NewAborting(t)
		sink := &recordingSink{}
		const reason = "executor did not finish refreshing"
		var contextErr error
		// Seed the catalog so startup warming does not do network I/O in the bubble.
		cat := routing.NewModelCatalog(nil, time.Hour, nil)
		cat.SeedForTest([]routing.CatalogEntry{{ID: "anthropic/claude-x"}})
		client, err := llm.NewClient(llm.WithCatalog(cat), llm.WithProviderSender("anthropic", neverSender{}), llm.WithDefaultModel("claude-x"))
		c.NoError(err)
		out := &syncBuffer{}
		eng, err := NewEngine(EngineConfig{
			Client: client, Tools: fakeToolSet{}, Provider: "anthropic", ModelID: "claude-x",
			ConvOpts:   []llm.ConvOption{llm.NewConversation("", "agent")},
			NativeSink: sink,
			RefreshSystemPrompt: func(ctx context.Context) (llm.PreparedSystemPrompt, error) {
				<-ctx.Done()
				contextErr = ctx.Err()
				return llm.PreparedSystemPrompt{}, errors.New(reason)
			},
		}, NewFrontend(strings.NewReader(""), out, nil))
		c.NoError(err)
		eng.Start()
		defer eng.Close()
		seedFourRows(t, eng)

		eng.HandlePrompt("/clear")
		eng.Wait()

		c.ErrorIs(contextErr, context.DeadlineExceeded, "the actual refresh context must expire")
		c.Len(sink.events, 2, "deadline must publish one native error followed by the clear boundary")
		c.Eq("agent_error", sink.events[0].GetError().GetCode())
		const diagnostic = "clear: rebuild system prompt: " + reason
		c.Eq(diagnostic, sink.events[0].GetError().GetMessage())
		c.Eq("clear", sink.events[1].GetCompactionBoundary().GetTrigger())
		c.EqDeep([]string{"maintenance_start", "agent_error", "maintenance_end"}, frameTypes(t, out.String()))
		c.StrContains(out.String(), diagnostic, "the deadline must also be reported in the frame")
	})
}
