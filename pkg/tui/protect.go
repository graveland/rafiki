// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"strconv"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/rpcreason"
)

// protectedMsg is the outcome of toggling an agent's protection from close.
type protectedMsg struct {
	childID string
	name    string
	on      bool
	err     error
}

// toggleProtection implements `l` on the agents pane.
func (c *Cockpit) toggleProtection() tea.Cmd {
	node, ok := c.rail.Get(c.selected)
	if !ok {
		return nil
	}
	name := node.Name
	if name == "" {
		name = node.ChildID
	}
	if node.Native {
		c.setNotice(name + " closes with its parent; protect that instead")
		return nil
	}
	on := !node.CloseProtected
	id := node.ChildID
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), lifecycleTimeout)
		defer cancel()
		req := &rafikiv1.SetLabelsRequest{ChildId: id}
		if on {
			req.Set = map[string]string{protocol.LabelCloseProtection: protocol.CloseProtectionOn}
		} else {
			req.Remove = []string{protocol.LabelCloseProtection}
		}
		_, err := c.client.SetLabels(ctx, connect.NewRequest(req))
		return protectedMsg{childID: id, name: name, on: on, err: err}
	}
}

func (c *Cockpit) applyProtected(m protectedMsg) {
	switch {
	case m.err == nil:
		c.rail.SetCloseProtected(m.childID, m.on)
		if m.on {
			c.setNotice(m.name + " is protected from close")
		} else {
			c.setNotice(m.name + " can be closed again")
		}
	case rpcreason.Reason(m.err) == protocol.ErrInvalidArgs:
		// A daemon that does not know the label refuses it as a reserved one.
		c.setAlert("this daemon cannot protect agents from close; upgrade it")
	default:
		c.setAlert("could not change the protection of " + m.name + ": " + trimRPCError(m.err))
	}
}

// keptNotice adds the agents a close left alone to its notice.
func keptNotice(notice string, kept int) string {
	if kept == 0 {
		return notice
	}
	return notice + "; kept " + strconv.Itoa(kept) + " protected from close"
}

// protectedExited counts the exited agents the fleet-wide close leaves alone.
func (c *Cockpit) protectedExited() int {
	n := 0
	for _, node := range c.rail.Nodes() {
		if node.Exited && !node.Native && node.CloseProtected {
			n++
		}
	}
	return n
}
