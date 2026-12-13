// SPDX-License-Identifier: Apache-2.0

package tools

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/multigres/testkit/assert"
)

type fakeContextService struct {
	text string
	err  error
}

func (f fakeContextService) Usage(context.Context) (string, error) { return f.text, f.err }

func TestContextUsageDeclinesWithoutService(t *testing.T) {
	r := DefaultBlueprint.MaterializeOnly(ToolOpts{}, []string{"context_usage"})
	assert.NewAborting(t).Len(r.Definitions(), 0)
}

func TestContextUsageReturnsServiceResult(t *testing.T) {
	c := assert.NewAborting(t)
	for _, service := range []fakeContextService{{text: "unknown"}, {err: errors.New("unavailable")}} {
		r := DefaultBlueprint.MaterializeOnly(ToolOpts{Context: service}, []string{"context_usage"})
		got, err := r.Execute(context.Background(), "context_usage", json.RawMessage(`{}`))
		c.Eq(service.err, err)
		c.Eq(service.text, got.Text)
	}
}
