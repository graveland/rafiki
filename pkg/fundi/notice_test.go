package fundi

import (
	"context"
	"testing"

	"go.graveland.dev/rafiki/pkg/fundi/tools"

	"github.com/multigres/testkit/assert"
)

func TestNoticeSurvivesEngineToolSetWrapper(t *testing.T) {
	c := assert.NewAborting(t)
	r := tools.DefaultBlueprint.MaterializeOnly(tools.ToolOpts{Notices: func(context.Context, int) (string, func(bool)) {
		return "notice", func(ok bool) { c.True(ok) }
	}}, nil)
	wrapped := toolSetWithConvID{ToolSet: r, convID: "fixture"}
	text, finish := wrapped.PrepareToolNotice(context.Background(), "result")
	c.Eq("result\n\nnotice", text)
	finish(true)
}
