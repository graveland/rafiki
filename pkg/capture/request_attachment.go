// SPDX-License-Identifier: Apache-2.0

package capture

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"go.graveland.dev/rafiki/pkg/anthropicreq"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/convtree"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/slashcmd"
)

// RequestAttachment is the finalized turn's committed request side, not the
// current conversation head or a time-window query. Path excludes the reply
// and stops at the request's root (it does not cross derived-from edges).
type RequestAttachment struct {
	TurnID, ConversationID, HeadID string
	CreatedAt                      time.Time
	Path                           []*conv.Node
}

func (s *CaptureStore) CompletedRequestAttachment(ctx context.Context, convID, turnID string, createdAt time.Time) (*RequestAttachment, error) {
	a := &RequestAttachment{TurnID: turnID, ConversationID: convID, CreatedAt: createdAt}
	err := s.pool.QueryRow(ctx, `SELECT request_head_id::text FROM conversations.conversation_turn
 WHERE conversation_id=$1::uuid AND id=$2::uuid AND created_at=$3 AND protocol='anthropic'
 AND status='complete' AND error IS NULL AND request_head_id IS NOT NULL`, convID, turnID, createdAt).Scan(&a.HeadID)
	if err != nil {
		return nil, err
	}
	a.Path, err = s.handle(convID).RequestAt(ctx, a.HeadID, nil, nil)
	if err != nil {
		return nil, err
	}
	if len(a.Path) == 0 || a.Path[len(a.Path)-1].ID != a.HeadID {
		return nil, errors.New("capture: incomplete request attachment")
	}
	return a, nil
}

// MatchesHandoverRequest checks the actual wire message as well as the
// attachment. A predecessor attach can reuse unchecked prefix positions, and
// an empty request can inherit a head without sending that prefix at all.
func (a *RequestAttachment) MatchesHandoverRequest(req *anthropicreq.Request, text string) bool {
	ms, err := requestMessages(req)
	return err == nil && matchesHandoverEnvelope(ms, text) && len(a.Path) >= 2 &&
		convtree.Equal(ms[0], convtree.Msg{Role: a.Path[1].Msg.Role.String(), Content: a.Path[1].Content})
}

// HandoverNodes qualifies the synthetic clear and its first real user node
// against the phase driver's exact envelope and the head that was cut.
func (a *RequestAttachment) HandoverNodes(text, previousHead string) (boundary, handover *conv.Node) {
	if a == nil || text == "" || previousHead == "" || len(a.Path) < 2 {
		return nil, nil
	}
	root, user := a.Path[0], a.Path[1]
	if !conv.IsClearBoundary(root) || root.ParentID != "" || root.DerivedFromID != previousHead || user.ParentID != root.ID ||
		!matchesHandoverEnvelope([]convtree.Msg{{Role: user.Msg.Role.String(), Content: user.Content}}, text) {
		return nil, nil
	}
	return root, user
}

// The recorded Claude /clear request has reminder and local-command blocks
// before the prompt. Require its entire last block, not a substring or a
// flattened transcript. Reject any competing handover envelope in the request.
func matchesHandoverEnvelope(msgs []convtree.Msg, envelope string) bool {
	if envelope == "" || len(msgs) == 0 || msgs[0].Role != "user" {
		return false
	}
	found := false
	for i, m := range msgs {
		var blocks []struct {
			Type string
			Text string
		}
		if err := json.Unmarshal(m.Content, &blocks); err != nil {
			var text string
			if json.Unmarshal(m.Content, &text) != nil {
				continue
			}
			blocks = append(blocks, struct{ Type, Text string }{"text", text})
		}
		for j, b := range blocks {
			if b.Type != "text" {
				continue
			}
			kind, _, _ := inject.Classify(b.Text)
			if b.Text == envelope || kind == inject.KindHandover {
				if i != 0 || j != len(blocks)-1 || b.Text != envelope {
					return false
				}
				found = true
			}
		}
	}
	return found
}

type replacementClearKey struct{}
type replacementClear struct{ handover string }

// WithReplacementClear limits the main replacement's clear_pending write to
// the clean handover completion. An empty handover is used on error fallback:
// it cannot open the clear root. The value never reaches the provider.
func WithReplacementClear(ctx context.Context, handover string) context.Context {
	return context.WithValue(ctx, replacementClearKey{}, replacementClear{handover})
}

func replacementClearMessages(ctx context.Context, msgs []convtree.Msg) ([]convtree.Msg, error) {
	cfg, ok := ctx.Value(replacementClearKey{}).(replacementClear)
	if !ok {
		return msgs, nil
	}
	if !matchesHandoverEnvelope(msgs, cfg.handover) {
		return nil, errors.New("capture: pending replacement clear requires the handover request")
	}
	marker, _ := json.Marshal(slashcmd.ClearBoundaryText)
	return append([]convtree.Msg{{Role: "user", Content: marker}}, msgs...), nil
}
