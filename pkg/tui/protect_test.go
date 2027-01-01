// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"testing"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/rpcreason"
)

func protectedSummary(s *rafikiv1.ChildSummary) *rafikiv1.ChildSummary {
	if s.Labels == nil {
		s.Labels = map[string]string{}
	}
	s.Labels[protocol.LabelCloseProtection] = protocol.CloseProtectionOn
	return s
}

func TestProtectTogglesTheSelectedAgent(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, rc := endScopeCockpit(t, summaryFor("c_a", "alpha", 0))

	c.Update(pressKey(c, "l")())
	ck.Require().Len(rc.labels, 1, "one RPC")
	ck.EqDeep(map[string]string{protocol.LabelCloseProtection: protocol.CloseProtectionOn}, rc.labels[0].GetSet(), "set")
	node, _ := c.rail.Get("c_a")
	ck.True(node.CloseProtected, "the row shows it")
	ck.StrContains(renderRail(c.rail.Nodes(), "", "", 60, false, nil, 0), "alpha ᴸ", "the mark")

	c.Update(pressKey(c, "l")())
	ck.Require().Len(rc.labels, 2, "the second press clears")
	ck.EqDeep([]string{protocol.LabelCloseProtection}, rc.labels[1].GetRemove(), "remove")
	node, _ = c.rail.Get("c_a")
	ck.False(node.CloseProtected, "cleared")
}

func TestProtectRefusedLeavesTheRowAlone(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, rc := endScopeCockpit(t, summaryFor("c_a", "alpha", 0))
	rc.labelsErr = rpcreason.Attach(connect.NewError(connect.CodeInvalidArgument, nil), protocol.ErrInvalidArgs)
	msg, ok := pressKey(c, "l")().(protectedMsg)
	ck.Require().True(ok, "a protectedMsg")
	ck.Eq(protocol.ErrInvalidArgs, rpcreason.Reason(msg.err), "the reason travels")
	c.applyProtected(msg)
	node, _ := c.rail.Get("c_a")
	ck.False(node.CloseProtected, "nothing changed")
}

func TestEndingAProtectedAgent(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, rc := endScopeCockpit(t, protectedSummary(exitedSummary(summaryFor("c_a", "alpha", 0))))
	ck.Nil(pressKey(c, "x"), "no command")
	ck.Nil(c.confirmAsk, "an exited one is not asked about")
	ck.StrContains(c.notice, "protected from close", "the notice says why")
	ck.Empty(rc.calls, "nothing is sent")

	live, _ := endScopeCockpit(t, protectedSummary(summaryFor("c_a", "alpha", 0)))
	pressKey(live, "x")
	ck.Require().NotNil(live.confirmAsk, "a running one can still be stopped")
	ck.StrContains(live.askPrompt(), "stop alpha", "the question")
}

func TestCloseAllExitedCountsAndReportsTheProtected(t *testing.T) {
	ck := assert.NewCollecting(t)
	c, rc := endScopeCockpit(t,
		protectedSummary(exitedSummary(summaryFor("c_a", "alpha", 0))),
		exitedSummary(summaryFor("c_b", "bravo", 0)),
		protectedSummary(summaryFor("c_c", "charlie", 0)))
	rc.closeAll, rc.kept = []string{"c_b"}, []string{"c_a"}
	pressKey(c, "X")
	ck.StrContains(c.askPrompt(), "but the 1 protected", "only an exited one counts")
	c.Update(pressKey(c, "X")())
	ck.StrContains(c.notice, "kept 1 protected from close", "notice")
	_, ok := c.rail.Get("c_a")
	ck.True(ok, "the kept row stays")
}
