// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/clock"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inboxdb"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/sched"
)

func roundTripChildFrame(raw []byte) ([]byte, error) {
	var pipe bytes.Buffer
	if err := protocol.WriteFrame(&pipe, raw); err != nil {
		return nil, err
	}
	return protocol.NewFrameReader(&pipe, protocol.MaxFrameBytes).ReadFrame()
}

func TestFundiInboxLineBoundary(t *testing.T) {
	for _, peer := range []bool{false, true} {
		for _, delta := range []int{-1, 0, 1} {
			t.Run(fmt.Sprintf("peer=%v/wire=cap%+d", peer, delta), func(t *testing.T) {
				ck := assert.NewAborting(t)
				h := peerFixture(t, protocol.StatusRunning)
				const target = "recipient"
				prefix, err := renderAgentMessage("A", "one", "first")
				ck.NoError(err)
				padded, err := renderAgentMessage("A", "one", "second")
				ck.NoError(err)
				frags := []string{padded}
				if peer {
					frags = []string{prefix, padded}
				}
				frameID, err := inbox.NewID()
				ck.NoError(err)
				b := inbox.Batch{Mode: inbox.ModeSteer, Peer: peer, Frags: frags}
				raw, err := buildInjectionFrame(b, frameID, "")
				ck.NoError(err)
				pad := strings.Repeat("x", protocol.MaxFrameBytes+delta-len(raw)-1)
				padded = strings.Replace(padded, "second", "second"+pad, 1)
				frags[len(frags)-1] = padded
				raw, err = buildInjectionFrame(b, frameID, "")
				ck.NoError(err)
				ck.Eq(protocol.MaxFrameBytes+delta-1, len(raw), "position relative to cap excludes the LF")
				_, err = roundTripChildFrame(raw)
				if delta > 0 {
					ck.True(errors.Is(err, protocol.ErrFrameTooLarge))
				} else {
					ck.NoError(err)
				}

				var got, readIDs []string
				var readerErr error
				h.sendFrameFn = func(_ string, raw json.RawMessage) error {
					// The daemon's handoff cannot know that stdin dropped the
					// line. Still report enqueue success to expose poisoned sent rows.
					line, err := roundTripChildFrame((child.IdentityProvider{}).EncodeOutbound(raw))
					if err != nil {
						readerErr = err
						return nil
					}
					var f struct{ ID, Message string }
					ck.NoError(json.Unmarshal(line, &f))
					got = append(got, f.Message)
					readIDs = append(readIDs, f.ID)
					return nil
				}
				var rowIDs []string
				for _, body := range frags {
					in := inbox.Inbound{ChildID: target, Mode: inbox.ModeSteer, Text: body}
					if peer {
						in.Source, in.Key = inbox.PeerSource, "A"
					}
					id, err := h.acceptAndDeliver(t.Context(), in)
					if !peer && delta > 0 {
						var codeErr *connectapi.ControllerError
						ck.True(errors.As(err, &codeErr))
						ck.Eq(protocol.ErrPayloadTooLarge, codeErr.Code)
						ck.Eq("", id)
					} else {
						ck.NoError(err)
						rowIDs = append(rowIDs, id)
					}
				}
				h.f.Advance(peerQuiet)
				ck.NoError(readerErr, "a successfully enqueued frame must reach the reader")
				switch {
				case peer && delta > 0:
					ck.Len(got, 2)
					ck.True(got[0] == prefix && got[1] == padded, "split only between rows")
				case peer:
					want, err := renderPeerMessage(frags)
					ck.NoError(err)
					ck.Len(got, 1)
					ck.True(want == got[0], "one exact, untruncated batch")
				case delta <= 0:
					ck.Len(got, 1)
					ck.True(got[0] == padded)
				default:
					ck.Empty(got)
				}
				var represented []string
				for _, id := range readIDs {
					represented = append(represented, h.sentFrames[id].rowIDs...)
				}
				ck.EqDiff(rowIDs, represented, "every admitted row reached the recipient's frame reader")
				h.consumeFrames(readIDs)
				n, err := h.inbox.Reset(t.Context(), target)
				ck.NoError(err)
				ck.Eq(0, n, "no sent-but-undelivered rows")
				ck.Empty(h.pending(t))
			})
		}
	}
}

// Substitute only the UUID and message content in the recorded text echo.
// For image coverage exercise the actual outbound block encoding in that
// envelope; this is synthetic block content, not a recorded image echo.
func claudeFixtureEcho(t *testing.T, fixture, input []byte) []byte {
	t.Helper()
	ck := assert.NewAborting(t)
	var sent, replay map[string]json.RawMessage
	ck.NoError(json.Unmarshal(input, &sent))
	ck.NoError(json.Unmarshal(fixture, &replay))
	ck.Eq(string(replay["type"]), string(sent["type"]))
	ck.Eq("true", string(replay["isReplay"]))
	ck.True(len(replay) > len(sent), "recording has extra stdout metadata")
	replay["uuid"], replay["message"] = sent["uuid"], sent["message"]
	raw, err := json.Marshal(replay)
	ck.NoError(err)
	return raw
}

func TestClaudePeerReplayBudgetPreservesReceiptsAndCarry(t *testing.T) {
	ck := assert.NewAborting(t)
	fixtureFile, err := os.ReadFile("../../pkg/child/testdata/claude/delivery_echo.jsonl")
	ck.NoError(err)
	fixture, _, _ := bytes.Cut(fixtureFile, []byte{'\n'})
	line, err := roundTripChildFrame(fixture)
	ck.NoError(err)
	provider := child.ClaudeProvider{}
	ck.Len(provider.Parse(line).Events, 1, "unmodified recorded stdout parses")
	for _, images := range []bool{false, true} {
		t.Run(fmt.Sprintf("images=%v", images), func(t *testing.T) {
			ck := assert.NewAborting(t)
			const target = "recipient"
			h := newClaudeDeliveryHarness(t, target)
			f := clock.NewFakeClock(time.Unix(1000, 0))
			h.c.clk, h.c.sched = f, sched.New(f, time.Second)
			t.Cleanup(h.c.sched.Stop)
			h.c.schedGate.open = true
			h.c.inbox = h.c.newInboxQueue(&peerTestStore{Store: h.store})
			spec := child.SpawnSpec{ChildID: target}
			h.c.installChildHooks(&spec, protocol.KindClaude)
			var atts []inbox.Attachment
			if images {
				atts = []inbox.Attachment{{MediaType: "image/png", Data: bytes.Repeat([]byte{0xab, 0xfe, 0x01}, 256)}}
			}
			one, err := renderAgentMessage("A", "alpha", "first")
			ck.NoError(err)
			two, err := renderAgentMessage("B", "beta", "second")
			ck.NoError(err)
			base := inbox.Batch{Mode: inbox.ModeSteer, Peer: true, Frags: []string{one, two}, Attachments: atts}
			measure, err := buildInjectionFrame(base, "", "00000000-0000-0000-0000-000000000000")
			ck.NoError(err)
			echo := claudeFixtureEcho(t, fixture, provider.EncodeOutbound(measure))
			// Prove the old normalized cap misses this return-frame overflow.
			// Split the padding evenly so both standalone rows still fit.
			pad := (protocol.MaxFrameBytes-len(echo))/2 + 1
			base.Frags[0] = strings.Replace(one, "first", "first"+strings.Repeat("x", pad), 1)
			base.Frags[1] = strings.Replace(two, "second", "second"+strings.Repeat("y", pad), 1)
			measure, err = buildInjectionFrame(base, "", "00000000-0000-0000-0000-000000000000")
			ck.NoError(err)
			echo = claudeFixtureEcho(t, fixture, provider.EncodeOutbound(measure))
			_, err = roundTripChildFrame(echo)
			ck.True(errors.Is(err, protocol.ErrFrameTooLarge), "combined stdout echo must overflow")
			if !images {
				oldID, err := inbox.NewID()
				ck.NoError(err)
				old, err := buildInjectionFrame(base, oldID, "")
				ck.NoError(err)
				ck.True(len(old)+1 < protocol.MaxFrameBytes, "old fundi-based cap would accept this combined batch")
			}

			var accepted []string
			var frames [][]byte
			h.c.sendFrameFn = func(_ string, raw json.RawMessage) error {
				out := provider.EncodeOutbound(raw)
				frames = append(frames, out)
				return nil
			}
			for i, body := range base.Frags {
				r := inbox.Inbound{ChildID: target, Mode: inbox.ModeSteer, Source: inbox.PeerSource, Text: body, Key: []string{"A", "B"}[i]}
				if i == 1 {
					r.Attachments = atts
				}
				rowID, err := h.c.acceptAndDeliver(t.Context(), r)
				ck.NoError(err)
				accepted = append(accepted, rowID)
			}
			// Dispatch both rows through the scheduler, queue and registry before
			// either return frame arrives.
			f.Advance(peerQuiet)
			rows, err := h.store.Pending(t.Context(), target)
			ck.NoError(err)
			ck.Empty(rows, "Claude keeps its existing consume-on-handoff contract")
			ck.Len(frames, 2)
			for i, frame := range frames {
				if images && i == 1 {
					var outbound struct {
						Message struct {
							Content []struct {
								Type, Text string
								Source     struct {
									Type, Data string
									MediaType  string `json:"media_type"`
								}
							}
						}
					}
					ck.NoError(json.Unmarshal(frame, &outbound))
					blocks := outbound.Message.Content
					ck.Len(blocks, 2)
					ck.Eq("image", blocks[0].Type)
					ck.Eq("base64", blocks[0].Source.Type)
					ck.Eq(atts[0].MediaType, blocks[0].Source.MediaType)
					ck.Eq(base64.StdEncoding.EncodeToString(atts[0].Data), blocks[0].Source.Data)
					ck.Eq("text", blocks[1].Type)
					ck.True(blocks[1].Text == base.Frags[1])
				}
				line, err := roundTripChildFrame(claudeFixtureEcho(t, fixture, frame))
				ck.NoError(err)
				events := provider.Parse(line).Events
				ck.Len(events, 1)
				ck.Eq("user_replay", events[0].Type)
				spec.OnUserReplay(events[0].DeliveryUUID)
				// Only the first echo has a subsequent assistant request
				// witness. The second remains eligible for normal abort carry.
				if i == 0 {
					spec.OnAssistantMessage("response-1")
				}
			}
			ck.EqDiff(accepted, receipts(h.drain()))
			carry := h.c.claudeDeliveries.retireOutstanding(target)
			ck.Len(carry.messages, 1)
			ck.Eq(accepted[1], carry.messages[0].rowID)
			ck.True(base.Frags[1] == carry.messages[0].text, "carry must keep the second attributed body intact")
			ck.EqDiff(atts, carry.messages[0].attachments)
		})
	}
}

// Cancel exactly after the INSERT returns (and is committed), before delivery
// can perform its first read. PostgreSQL supplies the actual durable row.
type cancelAfterInboxAccept struct {
	inbox.Store
	cancel                   context.CancelFunc
	deadline                 time.Duration
	acceptCtxErr, readCtxErr error
	reads                    int
}

func (s *cancelAfterInboxAccept) Accept(ctx context.Context, in inbox.Inbound) (inbox.Inbound, error) {
	s.acceptCtxErr = ctx.Err()
	if deadline, ok := ctx.Deadline(); ok {
		s.deadline = time.Until(deadline)
	}
	r, err := s.Store.Accept(ctx, in)
	if err == nil {
		s.cancel()
	}
	return r, err
}

func (s *cancelAfterInboxAccept) PendingOrdinary(ctx context.Context, id string, source *string) ([]inbox.Inbound, error) {
	s.reads++
	s.readCtxErr = ctx.Err()
	return s.Store.PendingOrdinary(ctx, id, source)
}

func TestAgentSendDirectIdleAfterCommittedCancellation(t *testing.T) {
	pool := scratchPool(t)
	for _, before := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancel-before=%t", before), func(t *testing.T) {
			ck := assert.NewAborting(t)
			h := peerFixture(t, protocol.StatusIdle)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if before {
				cancel()
			}
			st := &cancelAfterInboxAccept{Store: inboxdb.New(pool), cancel: cancel}
			h.inbox = h.newInboxQueue(st)
			observe := h.sendFrameFn
			h.sendFrameFn = func(target string, raw json.RawMessage) error {
				line, err := roundTripChildFrame(raw)
				if err != nil {
					return err
				}
				return observe(target, line)
			}
			sp := newControllerSpawner(h.Controller, "ancestor")
			res, err := sp.Send(ctx, tools.SendSpec{ChildID: "recipient", Message: "delivered despite cancellation"})
			ck.NoError(err)
			ck.Eq("", res.MessageID, "direct tool response keeps its prior shape")
			ck.NotNil(ctx.Err(), "caller is cancelled before the delivery read")
			ck.NoError(st.acceptCtxErr)
			ck.NoError(st.readCtxErr)
			ck.Eq(1, st.reads)
			ck.True(st.deadline > 25*time.Second && st.deadline <= 30*time.Second, "bounded parity with Controller.Send")
			ck.Len(h.frames, 1, "actual handoff to idle child, no other wake required")
			ck.Eq("from ancestor: delivered despite cancellation", h.frames[0].Message)
			for id := range h.sentFrames {
				h.consumeFrames([]string{id})
			}
		})
	}
}

func TestPeerHeldPostgresBacklogBoundsPayloadReads(t *testing.T) {
	ck := assert.NewAborting(t)
	base := scratchPool(t)
	ctx := t.Context()
	_, err := base.Exec(ctx, `INSERT INTO conversations.child(child_id,kind,status,spawned_at) VALUES('recipient','fundi','idle',now())`)
	ck.NoError(err)
	trace := &inboxReadTrace{}
	cfg := base.Config()
	cfg.ConnConfig.Tracer = trace
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	ck.NoError(err)
	defer pool.Close()
	old := peerFixture(t, protocol.StatusIdle)
	old.inbox = old.newInboxQueue(inboxdb.New(pool))
	for range peerBurst {
		old.send(t, "A", "wake")
		old.f.Advance(peerQuiet)
	}
	ck.Len(old.frames, peerBurst)
	ackAll := func(h *peerHarness) {
		for id := range h.sentFrames {
			h.consumeFrames([]string{id})
		}
	}
	ackAll(old)
	trace.clear()
	body := strings.Repeat("x", 1<<20)
	var heldIDs []string
	for i := range 32 {
		heldIDs = append(heldIDs, old.send(t, "A", fmt.Sprintf("%02d:", i)+body))
		old.f.Advance(0) // force any premature admission kick to finish
	}
	ck.Empty(trace.reads, "zero payload queries on 32 sequential quiet admissions")
	// Exercise the actual DB candidate predicates with a held key before, after,
	// and between additional senders. Additional pending depths exceed the
	// metadata page size, so LIMIT-before-exclusion cannot make B starve.
	_, err = base.Exec(ctx, `INSERT INTO conversations.agent_inbox(id,child_id,mode,source,coalesce_key,body,peer_payload_bytes)
SELECT 'held-'||n,'recipient','steer','!agent-message','A',n::text,8 FROM generate_series(1,512) n`)
	ck.NoError(err)
	old.f.Advance(peerQuiet)
	ck.Len(trace.reads, 1)
	ck.Eq(int64(0), trace.reads[0].rows)
	ck.StrContains(trace.reads[0].sql, "coalesce_key > s.key", "seek over the held sender's index range")
	ck.Len(old.frames, peerBurst)
	trace.clear()
	other := old.send(t, "B", "other sender")
	old.f.Advance(peerQuiet)
	ck.Len(old.frames, peerBurst+1)
	ck.Eq("other sender", old.frames[peerBurst].Message)
	ck.Eq(int64(1), trace.totalRows(), "only the eligible peer payload crossed the DB connection")
	ackAll(old)
	trace.clear()
	old.send(t, "", "direct prompt")
	ck.Len(old.frames, peerBurst+2)
	ck.Eq("direct prompt", old.frames[peerBurst+1].Message)
	ck.Len(trace.reads, 1)
	ck.Eq(int64(1), trace.totalRows())
	ck.StrContains(trace.reads[0].sql, "source <> '!agent-message'")
	ackAll(old)
	old.sched.Stop()

	// Fresh controller has no old bucket or window. Prove page bounds at the
	// actual store, and that all the durable pending rows retain FIFO across
	// that page boundary and a controller restart.
	db := inboxdb.New(pool)
	page, err := db.PendingPeers(ctx, "recipient", nil, nil, inbox.PeerCursor{})
	ck.NoError(err)
	ck.Len(page, 31, "byte bound includes text prefix; 32 MiB plus headers cannot fit")
	for i, r := range page {
		ck.Eq(heldIDs[i], r.ID)
	}
	fresh := peerFixture(t, protocol.StatusRunning)
	fresh.inbox = fresh.newInboxQueue(db)
	var represented []string
	fresh.sendFrameFn = func(_ string, raw json.RawMessage) error {
		var f struct{ ID string }
		ck.NoError(json.Unmarshal(raw, &f))
		represented = append(represented, fresh.sentFrames[f.ID].rowIDs...)
		return nil
	}
	trace.clear()
	fresh.recoverPeerInbox("recipient")
	fresh.f.Advance(0)
	ck.Len(represented, 32+512)
	ck.EqDiff(heldIDs, represented[:len(heldIDs)], "same-sender order across size and row pages")
	for _, read := range trace.reads {
		ck.True(read.rows <= inbox.PeerPageRows, "each payload read fits one page")
	}
	ck.True(len(trace.reads) < 20, "large backlog made progress without one round trip per row")
	ackAll(fresh)
	var consumed, pending int
	ck.NoError(base.QueryRow(ctx, `SELECT count(*) FILTER(WHERE state='consumed'), count(*) FILTER(WHERE state!='consumed')
FROM conversations.agent_inbox WHERE child_id='recipient' AND source='!agent-message'`).Scan(&consumed, &pending))
	ck.Eq(peerBurst+1+32+512, consumed)
	ck.Eq(0, pending)
	ck.NoError(base.QueryRow(ctx, `SELECT count(*) FROM conversations.agent_inbox WHERE id=$1 AND state='consumed'`, other).Scan(&consumed))
	ck.Eq(1, consumed)
}

type inboxReadTrace struct {
	reads []inboxTraceRead
}

type inboxTraceRead struct {
	sql  string
	rows int64
}

type inboxReadTraceKey struct{}

func (*inboxReadTrace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	if strings.Contains(d.SQL, "attachments, accepted_at") && !strings.Contains(d.SQL, "INSERT") {
		return context.WithValue(ctx, inboxReadTraceKey{}, d.SQL)
	}
	return ctx
}

func (tr *inboxReadTrace) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryEndData) {
	if sql, ok := ctx.Value(inboxReadTraceKey{}).(string); ok {
		tr.reads = append(tr.reads, inboxTraceRead{sql, d.CommandTag.RowsAffected()})
	}
}

func (tr *inboxReadTrace) clear() { tr.reads = nil }

func (tr *inboxReadTrace) totalRows() (n int64) {
	for _, r := range tr.reads {
		n += r.rows
	}
	return n
}

func TestClaudePeerRefusesOversizeSingleBeforeQueueing(t *testing.T) {
	ck := assert.NewAborting(t)
	h := peerFixture(t, protocol.StatusRunning)
	ck.NoError(h.st.Update("recipient", func(s *childstore.Session) { s.Kind = protocol.KindClaude }))
	// Below the old normalized limit, above the conservative replay budget.
	body, err := renderAgentMessage("A", "alpha", strings.Repeat("x", protocol.MaxFrameBytes-1024))
	ck.NoError(err)
	in := inbox.Inbound{ChildID: "recipient", Source: inbox.PeerSource, Key: "A", Mode: inbox.ModeSteer, Text: body}
	n, err := promptFrameBytes(in)
	ck.NoError(err)
	ck.True(n < protocol.MaxFrameBytes)
	id, err := h.acceptAndDeliver(t.Context(), in)
	var ce *connectapi.ControllerError
	ck.True(errors.As(err, &ce))
	ck.Eq(protocol.ErrPayloadTooLarge, ce.Code)
	ck.Eq("", id)
	ck.Empty(h.pending(t))
	ck.Empty(h.frames)
}

func TestLegacyFundiPeerAtPayloadLimitStillDelivered(t *testing.T) {
	ck := assert.NewAborting(t)
	h := peerFixture(t, protocol.StatusRunning)
	msg, err := renderAgentMessage("A", "alpha", "placeholder")
	ck.NoError(err)
	row := inbox.Inbound{ChildID: "recipient", Source: inbox.PeerSource, Key: "A", Mode: inbox.ModeSteer, Text: msg}
	n, err := promptFrameBytes(row)
	ck.NoError(err)
	row.Text = strings.Replace(msg, "placeholder", "placeholder"+strings.Repeat("<", (protocol.MaxFrameBytes-n)/6)+strings.Repeat("x", (protocol.MaxFrameBytes-n)%6+1), 1)
	n, err = promptFrameBytes(row)
	ck.NoError(err)
	ck.Eq(protocol.MaxFrameBytes+1, n, "accepted at the pre-fix payload-only limit")
	saved, err := h.rows.Accept(t.Context(), row)
	ck.NoError(err)
	var frameID string
	h.sendFrameFn = func(_ string, frame json.RawMessage) error {
		line, err := roundTripChildFrame(frame)
		ck.NoError(err)
		var f struct{ ID, Message string }
		ck.NoError(json.Unmarshal(line, &f))
		ck.True(f.Message == row.Text, "shorter JSON spelling keeps the entire original message")
		frameID = f.ID
		return nil
	}
	h.flushPeers(h.inbox, "recipient")
	ck.NotEq("", frameID)
	ck.EqDiff([]string{saved.ID}, h.sentFrames[frameID].rowIDs)
	h.consumeFrames([]string{frameID})
	ck.Empty(h.pending(t))
	n, err = h.inbox.Reset(t.Context(), "recipient")
	ck.NoError(err)
	ck.Eq(0, n)
}
