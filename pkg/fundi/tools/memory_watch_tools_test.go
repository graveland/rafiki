package tools

import (
	"testing"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/recall"
)

type watchBindingStub struct{ WatchBinding }

func TestMemoryWatchToolsDeclineWithoutBinding(t *testing.T) {
	ck := assert.NewAborting(t)
	for _, bp := range MemoryWatchBlueprints() {
		tool, err := bp.(Materializer).Materialize(ToolOpts{})
		ck.NoError(err)
		ck.Nil(tool)
	}
}

func TestMemoryWatchToolsRejectInvalidPrefix(t *testing.T) {
	ck := assert.NewAborting(t)
	for _, bp := range MemoryWatchBlueprints() {
		if bp.Name() == "memory_watches" {
			continue
		}
		tool, err := bp.(Materializer).Materialize(ToolOpts{Watches: watchBindingStub{}})
		ck.NoError(err)
		for _, input := range []ToolInput{ToolInput(`{}`), ToolInput(`{"prefix":"child..x"}`)} {
			_, err := tool.Execute(t.Context(), input)
			ck.ErrorIs(err, recall.ErrInvalidPath)
		}
		_, err = tool.Execute(t.Context(), ToolInput(`{"prefix":"shared.x"}`))
		ck.ErrorIs(err, recall.ErrReservedPath)
	}
}

func TestMemoryWatchDescriptionWarnsAgainstLoop(t *testing.T) {
	ck := assert.NewAborting(t)
	for _, bp := range MemoryWatchBlueprints() {
		if bp.Name() == "memory_watch" {
			ck.StrContains(bp.Description(), "A notification is information, not a request: do not write under a path you watch just because it changed, or two watchers can wake each other until their budgets stop them.")
			return
		}
	}
	ck.True(false, "memory_watch blueprint is missing")
}
