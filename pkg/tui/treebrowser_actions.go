// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/tui/session"
)

func (c *Cockpit) submitTreeMeta(p *treePrompt) tea.Cmd {
	value := strings.TrimSpace(p.input.Value())
	if value != "" && (value[0] != '{' || !json.Valid([]byte(value))) {
		c.treePrompt = p
		c.setNotice("metadata filter must be a JSON object, or blank to clear")
		return nil
	}
	b := c.tree
	b.prepareFilterChange()
	b.meta = value
	b.rebuild()
	if q := b.openFilter(time.Now(), false); q != nil {
		return c.treeReadCmd(*q)
	}
	return nil
}

type treeWriterResult struct {
	browser *treeBrowser
	seq     uint64
	key     string
	child   string
	events  []*rafikiv1.Event
	err     error
}

func (c *Cockpit) readTreeWriter() tea.Cmd {
	b := c.tree
	row := b.opened
	if row == nil || row.GetPath() != b.current().path {
		c.setNotice("open the memory to read its last writer")
		return nil
	}
	// A stored conversation ID identifies the actual writer even after close.
	// A child-only attribution uses the same authorized history route, without
	// inferring an ID from the current rail, scope, or a similarly named child.
	req := &rafikiv1.GetHistoryRequest{ConversationId: row.GetUpdatedByConversationId()}
	id := req.GetConversationId()
	if id == "" {
		req.ChildId = row.GetUpdatedByChildId()
		id = req.GetChildId()
	}
	if id == "" {
		c.setNotice("no writer attribution for this memory")
		return nil
	}
	// History has its own request sequence so an in-flight detail refresh
	// can still complete while the transcript is open.
	b.writerSeq++
	result := treeWriterResult{browser: b, seq: b.writerSeq, key: "writer:" + id, child: req.GetChildId()}
	client, parent := c.client, b.live.ctx
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(parent, treeReadTimeout)
		defer cancel()
		resp, err := client.GetHistory(ctx, connect.NewRequest(req))
		result.err = err
		if err == nil {
			result.events = resp.Msg.GetEvents()
		}
		return result
	}
}

func (c *Cockpit) applyTreeWriter(result treeWriterResult) {
	b := c.tree
	if b == nil || b != result.browser || b.writerSeq != result.seq || c.treePrompt != nil || c.treeAsk != nil || c.treeDraft.busy || c.treeDraft.fresh != nil || c.treeDraft.discardAsk {
		return
	}
	if result.err != nil {
		c.setNotice("writer history unavailable: " + trimRPCError(result.err))
		return
	}
	s := session.New(result.child)
	for _, ev := range result.events {
		s.ApplyHistory(ev)
	}
	c.sessions[result.key] = s
	c.touch(result.key)
	b.writerTranscript = result.key
}
