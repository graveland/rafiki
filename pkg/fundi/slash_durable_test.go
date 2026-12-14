// SPDX-License-Identifier: Apache-2.0

package fundi

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/eventlog"
	"go.graveland.dev/rafiki/pkg/eventlogdb"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/llm"
)

type durableSlashSink func(*rafikiv1.Event)

func (s durableSlashSink) Publish(ev *rafikiv1.Event) { s(ev) }

type slashFrameObserver struct {
	syncBuffer
	onMaintenanceEnd func()
}

func (w *slashFrameObserver) Write(p []byte) (int, error) {
	var frame struct{ Type string }
	if json.Unmarshal(p, &frame) == nil && frame.Type == "maintenance_end" {
		w.onMaintenanceEnd()
	}
	return w.syncBuffer.Write(p)
}

func TestSlashClearFailureDurableBeforeIdle(t *testing.T) {
	pool, _ := dbTestPool(t)
	log := eventlogdb.New(pool)
	for _, mode := range []string{"store", "refresh"} {
		t.Run(mode, func(t *testing.T) {
			c := assert.NewAborting(t)
			ctx := t.Context()
			if mode == "store" {
				// Fail just the clear's conversation commit, not the log append
				// or ordinary conversation writes. This pool owns a scratch DB.
				_, err := pool.Exec(ctx, `ALTER TABLE conversations.conversation_message
					ADD CONSTRAINT injected_clear_failure CHECK (kind <> 'clear')`)
				c.NoError(err)
				t.Cleanup(func() {
					_, err := pool.Exec(context.Background(), `ALTER TABLE conversations.conversation_message
						DROP CONSTRAINT injected_clear_failure`)
					if err != nil {
						t.Error(err)
					}
				})
			}
			childID := "clear-" + mode
			read := func() []eventlog.Record {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				rows, err := log.Read(ctx, childID, -1, 100)
				if err != nil {
					t.Errorf("replay durable events: %v", err)
				}
				return rows
			}
			var atEnd []eventlog.Record
			// Read committed rows at the exact frame that lets the child enter
			// idle. Reading only after Wait would miss a late publication.
			out := &slashFrameObserver{onMaintenanceEnd: func() { atEnd = read() }}
			sender := &systemRecordingSender{inner: scriptedSender(t, sampleEndTurn)}
			client, err := llm.NewClient(llm.WithStore(pool), llm.WithProviderSender("anthropic", sender), llm.WithDefaultModel("claude-x"))
			c.NoError(err)
			refreshCalls := 0
			eng, err := NewEngine(EngineConfig{
				Client: client, Tools: fakeToolSet{}, Provider: "anthropic", ModelID: "claude-x", Name: childID,
				ConvOpts: []llm.ConvOption{llm.NewConversation("", "agent"), llm.SystemText("SPAWN_TIME_PROMPT")},
				RefreshSystemPrompt: func(context.Context) (llm.PreparedSystemPrompt, error) {
					refreshCalls++
					return llm.PreparedSystemPrompt{Text: "do not install this partial prompt"}, errors.New("executor unreachable")
				},
				NativeSink: durableSlashSink(func(ev *rafikiv1.Event) {
					if eventlog.TierOf(ev) != eventlog.TierDurable {
						return
					}
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					if _, err := log.Append(ctx, childID, ev); err != nil {
						t.Errorf("append native event: %v", err)
					}
				}),
			}, NewFrontend(strings.NewReader(""), out, nil))
			c.NoError(err)
			eng.Start()
			t.Cleanup(eng.Close)
			seedFourRows(t, eng)
			before, err := eng.conv.History(ctx)
			c.NoError(err)

			eng.HandlePrompt("/clear")
			eng.Wait()

			c.EqDeep([]string{"maintenance_start", "agent_error", "maintenance_end"}, frameTypes(t, out.String()))
			rows := read()
			c.EqDeep(atEnd, rows, "all maintenance rows must be committed before idle")
			hist, err := eng.conv.History(ctx)
			c.NoError(err)
			if mode == "store" {
				c.Len(rows, 1, "store failure produces only one durable error")
				c.Eq(0, refreshCalls, "must not refresh after clear failed")
				c.EqDeep(before, hist, "failed clear leaves the working set intact")
			} else {
				c.Len(rows, 2, "refresh failure produces one durable error plus the committed clear boundary")
				boundary, err := rows[1].Decode()
				c.NoError(err)
				c.Eq("clear", boundary.GetCompactionBoundary().GetTrigger())
				c.Eq(1, refreshCalls)
				c.Len(hist, 1)
				c.True(conv.IsClearBoundary(hist[0]), "failed refresh keeps the new clear root")
			}
			failure, err := rows[0].Decode()
			c.NoError(err)
			c.Eq("agent_error", failure.GetError().GetCode())
			var framed struct{ Error string }
			c.NoError(json.Unmarshal([]byte(strings.Split(out.String(), "\n")[1]), &framed))
			c.Eq(framed.Error, failure.GetError().GetMessage(), "native and framed diagnostics match")
			if mode == "store" {
				c.StrContains(framed.Error, "injected_clear_failure")
				c.True(strings.HasPrefix(framed.Error, "llm: clear: "))
			} else {
				c.Eq("clear: rebuild system prompt: executor unreachable", framed.Error)
			}

			eng.HandlePrompt("go")
			eng.Wait()
			c.Eq("SPAWN_TIME_PROMPT", sender.last(), "the next turn still uses the previous prompt")
		})
	}
}
