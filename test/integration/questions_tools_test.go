// SPDX-License-Identifier: Apache-2.0

package integration_test

// The question tools on the two faces that offer them.
//
// The rule they share (CLAUDE.md, "a child credential on Connect gets exactly
// what the MCP face gives it") is one asking-capable check evaluated from ONE
// snapshot of the caller's child row: registered, non-native, kind fundi or
// claude, top-level and owned. A top-level claude child is that shape, so its
// MCP session lists all six question tools and can ask; a child spawned BY it
// is parented, so its session lists none and the daemon refuses it even when it
// calls the Control RPC directly with its own credential.
//
// The fundi half of the same check is a unit test
// (cmd/rafikid/questions_binding_test.go): a fundi child's tools come from
// tools.ToolOpts.Questions, which is the same binding materialized by the same
// blueprints, and building a real fundi runtime here would add a second daemon
// process to prove nothing the materialization does not.
//
// Same rules as the rest of this package: -count=1 always, and every fatal
// carries the daemon's stderr.

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"

	"github.com/multigres/testkit/assert"
)

// questionToolNames is the set the design registers for an asking child.
var questionToolNames = []string{
	"question_create", "question_update", "question_withdraw",
	"question_reply", "question_list", "question_get",
}

// mcpToolNamesOf lists one MCP session's tool names, sorted for comparison.
func mcpToolNamesOf(t *testing.T, sess *mcp.ClientSession) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	res, err := sess.ListTools(ctx, nil)
	assert.NewAborting(t).NoError(err, "tools/list")
	names := make([]string, 0, len(res.Tools))
	for _, tool := range res.Tools {
		names = append(names, tool.Name)
	}
	slices.Sort(names)
	return names
}

// questionToolsIn returns the question tools present in names.
func questionToolsIn(names []string) []string {
	var out []string
	for _, want := range questionToolNames {
		if slices.Contains(names, want) {
			out = append(out, want)
		}
	}
	return out
}

// TestQuestionToolsOnTheMCPChildSurface drives a real MCP session with a real
// child credential: the six tools are listed, question_create really asks (the
// named user reads the record back over Connect), and a child the top-level
// agent spawned is offered none of them and refused by the daemon even when it
// calls the Control RPC directly.
func TestQuestionToolsOnTheMCPChildSurface(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	d, dumps := bootMCPChildDaemon(t)
	userToken := d.createMCPUser(t)

	// The asking child: a top-level claude child owned by the first user.
	child := mcpSpawnClaudeChild(t, mcpConnect(t, d.proxyURL, userToken), "questions-tools-asker")
	dump := waitClaudeDump(t, d, dumps, child)
	mcpToken := dump.envValue("RAFIKI_MCP_TOKEN")
	ck.NotEq("", mcpToken, "the child's environment carries no RAFIKI_MCP_TOKEN")

	childSess := mcpConnect(t, d.proxyURL, mcpToken)
	names := mcpToolNamesOf(t, childSess)
	ck.EqDeep(questionToolNames, questionToolsIn(names),
		"a top-level owned claude child must be offered every question tool")

	// The tools work: the question really is asked, as this child.
	text := mcpOK(t, childSess, "question_create", map[string]any{
		"ledger":      "tools",
		"title":       "which way for the template?",
		"body":        "The design says drop the template condition; dropping it costs one clause in the ask set.",
		"options":     []any{map[string]any{"key": "yes", "label": "drop it"}, map[string]any{"key": "no", "label": "keep it"}},
		"recommended": "yes",
		"reason":      "smaller ask set",
	})
	ck.StrContains(text, "which way for the template?", "question_create returns the record it wrote")
	ck.StrContains(text, "rev 1", "a new question starts at rev 1")

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	listed, err := d.connectClient().ListQuestions(ctx, questionCall(connect.NewRequest(&rafikiv1.ListQuestionsRequest{
		Ledger: "tools",
	}), userToken))
	ck.NoError(err, "ListQuestions as the named user")
	ck.Require().Len(listed.Msg.GetQuestions(), 1, "the question the tool asked must be in the owner's queue")
	asked := listed.Msg.GetQuestions()[0]
	ck.Eq(child, asked.GetAskedBy(), "asked_by must be the child whose tool asked")
	ck.Eq("operator", asked.GetTurn(), "a new question waits on the operator")
	ck.Eq("yes", asked.GetRecommended(), "the recommendation rides the record")

	// question_get reads the same record back through the tool.
	got := mcpOK(t, childSess, "question_get", map[string]any{"id": asked.GetId()})
	ck.StrContains(got, asked.GetId(), "question_get returns the record")
	ck.StrContains(got, "drop it", "the options ride the record")

	// A child the asker spawned is PARENTED, so it may not ask: no tools, and
	// the Control RPC refuses its real credential too.
	parented := mcpSpawnClaudeChild(t, childSess, "questions-tools-parented")
	parentedDump := waitClaudeDump(t, d, dumps, parented)
	parentedToken := parentedDump.envValue("RAFIKI_MCP_TOKEN")
	ck.NotEq("", parentedToken, "the parented child carries no per-child secret")

	parentedNames := mcpToolNamesOf(t, mcpConnect(t, d.proxyURL, parentedToken))
	ck.Empty(questionToolsIn(parentedNames),
		"a parented child must be offered no question tool; got %v", questionToolsIn(parentedNames))

	_, err = d.connectClient().CreateQuestion(ctx, questionCall(connect.NewRequest(&rafikiv1.CreateQuestionRequest{
		Ledger: "sub", Title: "from a parented child", Body: "b",
	}), parentedToken))
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err),
		"the daemon must refuse a parented child's own credential, not just hide the tools")
	ck.False(strings.Contains(err.Error(), "sub"),
		"the refusal must not echo the request body")
}
