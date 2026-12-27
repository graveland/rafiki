package agentloop

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/store"
	"go.graveland.dev/rafiki/pkg/toolmeta"

	"github.com/multigres/testkit/assert"
)

type appendToolRow func(context.Context, []msg.Block) (store.Appended, error)

func (f appendToolRow) AppendUser(ctx context.Context, b []msg.Block) (store.Appended, error) {
	return f(ctx, b)
}

func (f appendToolRow) AppendUserWithToolTimes(ctx context.Context, b []msg.Block, _ map[string]conv.ToolTime) (store.Appended, error) {
	return f(ctx, b)
}

type noticeTools struct {
	fakeTools
	source toolmeta.NoticeSource
}

func (f *noticeTools) PrepareToolNotice(ctx context.Context, body string) (string, func(bool)) {
	return toolmeta.PrepareNotice(ctx, body, f.source, nil)
}

func (f *noticeTools) Execute(ctx context.Context, name string, input json.RawMessage) (toolmeta.Result, error) {
	out, err := f.fakeTools.Execute(ctx, name, input)
	out.EndTurn = name == "compact"
	if name == "bad" {
		err = errors.New("failed tool")
	}
	return out, err
}

func TestNoticeSurvivesTerminalAndFailedResultWrites(t *testing.T) {
	c := assert.NewAborting(t)
	pending, claimed := true, false
	attempts, ack, released := 0, 0, 0
	f := &noticeTools{source: func(_ context.Context, _ int) (string, func(bool)) {
		attempts++
		if !pending || claimed {
			return "", nil
		}
		claimed = true
		return "notice", func(ok bool) {
			claimed = false
			if ok {
				pending = false
				ack++
			} else {
				released++
			}
		}
	}}
	ctx := context.Background()
	stored := []string{}
	save := appendToolRow(func(_ context.Context, b []msg.Block) (store.Appended, error) {
		stored = append(stored, b[0].(msg.ToolResult).Content[0].(msg.Text).Text)
		return store.Appended{}, nil
	})
	ended, err := executeBatch(ctx, save, f, nil, []toolUse{{name: "compact", id: "compact"}})
	c.NoError(err)
	c.True(ended)
	_, err = executeBatch(ctx, save, f, nil, []toolUse{{name: "bad", id: "bad"}})
	c.NoError(err)
	c.Eq(0, attempts)
	c.True(pending)
	c.EqDeep([]string{"result of compact", "result of bad"}, stored)
	writeErr := errors.New("append failed")
	_, err = executeBatch(ctx, appendToolRow(func(_ context.Context, b []msg.Block) (store.Appended, error) {
		c.Eq("result of alpha\n\nnotice", b[0].(msg.ToolResult).Content[0].(msg.Text).Text)
		c.True(claimed)
		c.Eq(0, ack)
		return store.Appended{}, writeErr
	}), f, nil, []toolUse{{name: "alpha", id: "a"}, {name: "beta", id: "b"}})
	c.Eq(writeErr, err)
	c.Eq(1, attempts, "the unwritten tail never reserves")
	c.Eq(1, released)
	c.True(pending)
	c.False(claimed)
	_, err = executeBatch(ctx, save, f, nil, []toolUse{{name: "alpha", id: "retry"}, {name: "beta", id: "next"}})
	c.NoError(err)
	c.EqDeep([]string{"result of compact", "result of bad", "result of alpha\n\nnotice", "result of beta"}, stored)
	c.Eq(1, ack)
	c.False(pending)
}
