package tools_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"go.graveland.dev/rafiki/pkg/executorclient"
	"go.graveland.dev/rafiki/pkg/fundi/tools"

	"github.com/multigres/testkit/assert"
)

func TestRoutedToolsGoToTheExecutor(t *testing.T) {
	c := assert.NewAborting(t)
	fake := executorclient.NewFake()
	fake.SetResult("read", "from executor")
	reg := tools.DefaultBlueprint.MaterializeAll(tools.ToolOpts{
		Cwd: t.TempDir(), Executor: fake,
	})
	outRes, err := reg.Execute(context.Background(), "read", json.RawMessage(`{"file_path":"/x"}`))
	out := outRes.Text
	c.NoError(err)
	c.Eq("from executor", out, "read did not route to the executor; got")
}

// The routed set is exactly the machine-local tools and nothing else.
// Asserting the SET rather than probing one unrouted tool keeps this test
// independent of which other tools happen to be registered — phase 02 adds
// task_* and phase 06 must not start routing them.
func TestOnlyMachineLocalToolsAreRouted(t *testing.T) {
	want := map[string]bool{
		"read": true, "write": true, "edit": true, "Glob": true, "Grep": true,
		"ls": true, "bash": true, "bash_start": true, "bash_output": true, "bash_kill": true, "download": true,
		"lsp_call_hierarchy": true, "lsp_definition": true, "lsp_diagnostics": true,
		"lsp_references": true, "lsp_rename": true, "lsp_replace_symbol": true, "lsp_restart": true, "lsp_symbols": true,
		"pymodule_run": true,
	}
	for _, name := range tools.RoutedToExecutor() {
		if !want[name] {
			t.Errorf("tool %q is routed to the executor but is not machine-local; "+
				"anything holding credentials or a DB pool must stay in the parent", name)
		}
		delete(want, name)
	}
	for name := range want {
		t.Errorf("tool %q should be routed to the executor but is not", name)
	}
}

// With no executor there is no workspace, so the tools that touch one are not
// registered at all — not registered and failing, and above all not running
// against the daemon's own filesystem. This is the rule the whole executor
// architecture exists to establish; everything else is plumbing.
func TestNoExecutorMeansNoWorkspaceTools(t *testing.T) {
	c := assert.NewCollecting(t)
	reg := tools.DefaultBlueprint.MaterializeAll(tools.ToolOpts{
		Cwd:         t.TempDir(),
		FileTracker: tools.NewFileTracker(),
	})

	names := map[string]bool{}
	for _, def := range reg.Definitions() {
		names[def.Name] = true
	}

	for _, name := range tools.WorkspaceTools() {
		c.False(names[name], "%q was registered with no executor; it would run on the daemon's own filesystem", name)
	}

	// The daemon tier is unaffected: an agent with no workspace is still an
	// agent. The task ledger is the sentinel — it materializes with a bare
	// ToolOpts, while agent_spawn would decline without an AgentSpawner and
	// webfetch/websearch decline without ToolsWeb.
	for _, name := range []string{"task_add", "task_list", "task_update", "task_drop"} {
		c.False(!names[name], "%q is missing; a workspace-less agent still has the daemon tier", name)
	}
}

// TestServedSetKeepsUnknownDistinguishableFromNothing pins the nil-vs-empty
// contract every routing filter depends on: nil (no Describe) must leave a
// caller unfiltered, while an EMPTY non-nil slice means the machine reported
// serving nothing and every routed tool is dropped. Collapsing the two would
// silently unadvertise the whole workspace tier on a machine that merely has
// not answered yet.
func TestServedSetKeepsUnknownDistinguishableFromNothing(t *testing.T) {
	c := assert.NewAborting(t)

	c.True(tools.ServedSet(nil) == nil, "nil must stay nil: unknown is not 'serves nothing'")

	empty := tools.ServedSet([]string{})
	c.True(empty != nil, "an empty non-nil slice is a real answer and must not collapse to nil")
	c.Eq(0, len(empty))

	got := tools.ServedSet([]string{"read", "glob", "read"})
	c.True(got["read"])
	c.True(got["glob"])
	c.Eq(2, len(got), "duplicates collapse to one entry")
}

func TestWarnPredatedSearchTools(t *testing.T) {
	cases := []struct {
		name   string
		served []string
		warn   bool
	}{
		{"old executor serves lowercase", []string{"read", "grep", "glob"}, true},
		{"old executor serves only grep", []string{"read", "grep"}, true},
		{"current executor", []string{"read", "Grep", "Glob"}, false},
		{"no search tools at all", []string{"read", "bash"}, false},
		{"unknown set", nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			var buf strings.Builder
			logger := slog.New(slog.NewTextHandler(&buf, nil))
			c.Eq(tc.warn, tools.WarnPredatedSearchTools(logger, "exec-old", tc.served))
			if !tc.warn {
				c.Eq("", buf.String(), "no log line for an up-to-date or unknown set")
				return
			}
			c.StrContains(buf.String(), "level=WARN")
			c.StrContains(buf.String(), "executor=exec-old", "the warning names the executor")
			c.StrContains(buf.String(), "predates Grep/Glob")
		})
	}
}
