// SPDX-License-Identifier: Apache-2.0

package tools

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/multigres/testkit/assert"
)

type fakePinService struct {
	pinned   [][3]string
	unpinned []string
	listed   int
}

func (f *fakePinService) Pin(_ context.Context, text, memory, why string) (PinResult, error) {
	f.pinned = append(f.pinned, [3]string{text, memory, why})
	return PinResult{ID: "p1", Text: "p1 is pending"}, nil
}
func (f *fakePinService) Unpin(_ context.Context, id string) (string, error) {
	f.unpinned = append(f.unpinned, id)
	return "removed p1", nil
}
func (f *fakePinService) List(context.Context) (string, error) {
	f.listed++
	return "active: none; pending: p1", nil
}

func TestPinToolsDeclineWithoutService(t *testing.T) {
	r := DefaultBlueprint.MaterializeOnly(ToolOpts{}, []string{"pin", "unpin", "pins"})
	assert.NewAborting(t).Len(r.Definitions(), 0)
}

func TestPinToolsValidateAndDispatch(t *testing.T) {
	c := assert.NewAborting(t)
	f := &fakePinService{}
	r := DefaultBlueprint.MaterializeOnly(ToolOpts{Pins: f}, []string{"pin", "unpin", "pins"})
	ctx := context.Background()
	for _, input := range []string{`{"why":"decision"}`, `{"text":"a","memory":"b","why":"decision"}`} {
		_, err := r.Execute(ctx, "pin", json.RawMessage(input))
		c.Eq("pin: provide exactly one of text or memory", contextToolErrorText(err))
	}
	_, err := r.Execute(ctx, "pin", json.RawMessage(`{"text":"a"}`))
	c.Eq("pin: why is required", contextToolErrorText(err))
	c.Len(f.pinned, 0)
	for _, input := range []string{`{"text":" verbatim ","why":"decision"}`, `{"memory":"project.rules","why":"reference"}`} {
		got, err := r.Execute(ctx, "pin", json.RawMessage(input))
		c.NoError(err)
		c.Eq("p1 is pending", got.Text)
	}
	c.EqDeep([][3]string{{" verbatim ", "", "decision"}, {"", "project.rules", "reference"}}, f.pinned)
	_, err = r.Execute(ctx, "unpin", json.RawMessage(`{}`))
	c.Eq("unpin: id is required", contextToolErrorText(err))
	c.Len(f.unpinned, 0)
	got, err := r.Execute(ctx, "unpin", json.RawMessage(`{"id":"p1"}`))
	c.NoError(err)
	c.Eq("removed p1", got.Text)
	c.EqDeep([]string{"p1"}, f.unpinned)
	got, err = r.Execute(ctx, "pins", json.RawMessage(`{}`))
	c.NoError(err)
	c.Eq("active: none; pending: p1", got.Text)
	c.Eq(1, f.listed)
}

func contextToolErrorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
