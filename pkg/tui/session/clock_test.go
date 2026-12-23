// SPDX-License-Identifier: Apache-2.0

package session

import (
	"testing"

	"github.com/multigres/testkit/assert"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inject"
)

func TestClockLineIsNotShown(t *testing.T) {
	c := assert.NewAborting(t)
	injected := func(kind inject.Kind, text string) *rafikiv1.ContentBlock {
		return &rafikiv1.ContentBlock{
			Block:        &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: text}},
			InjectedKind: string(kind),
		}
	}
	s := &Session{}
	s.applyUserMessage(&rafikiv1.UserMessage{Injected: []*rafikiv1.ContentBlock{
		injected(inject.KindClock, "[now 2026-12-23T16:39:03-06:00]"),
		injected(inject.KindJob, "job done"),
	}})

	c.Require().Len(s.Blocks, 1, "only the event is shown")
	c.Eq(string(inject.KindJob), s.Blocks[0].InjectedKind, "kind")
}
