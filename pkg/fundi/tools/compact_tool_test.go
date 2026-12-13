// SPDX-License-Identifier: Apache-2.0

package tools

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/multigres/testkit/assert"
)

type fakeCompactService struct {
	calls   [][3]string
	endTurn bool
	err     error
}

func (f *fakeCompactService) Compact(_ context.Context, handover, file, memory string) (string, bool, error) {
	f.calls = append(f.calls, [3]string{handover, file, memory})
	return "admitted", f.endTurn, f.err
}

func TestCompactDeclinesWithoutService(t *testing.T) {
	r := DefaultBlueprint.MaterializeOnly(ToolOpts{}, []string{"compact"})
	assert.NewAborting(t).Len(r.Definitions(), 0)
}

func TestCompactValidatesAndForwardsEndTurn(t *testing.T) {
	c := assert.NewAborting(t)
	f := &fakeCompactService{endTurn: true}
	r := DefaultBlueprint.MaterializeOnly(ToolOpts{Compact: f}, []string{"compact"})
	ctx := context.Background()
	for _, input := range []string{`{}`, `{"handover":"a","file":"b"}`, `{"file":"b","memory":"c"}`, `{"handover":"a","memory":"c"}`, `{"handover":"a","file":"b","memory":"c"}`} {
		got, err := r.Execute(ctx, "compact", json.RawMessage(input))
		c.Eq("compact: provide exactly one of handover, file, or memory", contextToolErrorText(err))
		c.False(got.EndTurn)
	}
	c.Len(f.calls, 0)
	for _, input := range []string{`{"handover":" state "}`, `{"file":"state.md"}`, `{"memory":"project.state"}`} {
		got, err := r.Execute(ctx, "compact", json.RawMessage(input))
		c.NoError(err)
		c.Eq("admitted", got.Text)
		c.True(got.EndTurn)
	}
	c.EqDeep([][3]string{{" state ", "", ""}, {"", "state.md", ""}, {"", "", "project.state"}}, f.calls)
	f.endTurn = false
	got, err := r.Execute(ctx, "compact", json.RawMessage(`{"handover":"state"}`))
	c.NoError(err)
	c.False(got.EndTurn)
	f.endTurn = true
	f.err = errors.New("refused")
	got, err = r.Execute(ctx, "compact", json.RawMessage(`{"handover":"state"}`))
	c.Eq(f.err, err)
	c.False(got.EndTurn)
}
