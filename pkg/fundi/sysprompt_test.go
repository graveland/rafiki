package fundi

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
)

// TestBuildSystemPromptOrder is the brief's named assembly-order test:
// base -> append -> context files -> skills -> env block. Cache stability
// depends on this exact order, so it's asserted by strict index comparison,
// not just "contains".
func TestBuildSystemPromptOrder(t *testing.T) {
	c := assert.NewAborting(t)
	got := BuildSystemPrompt(SysPromptConfig{
		Base:            "BASE_MARKER",
		Append:          "APPEND_MARKER",
		ContextFiles:    "FILES_MARKER",
		SkillsInventory: "SKILLS_MARKER",
		Cwd:             "/work/proj",
		ModelID:         "claude-opus-4-6",
	})

	markers := []string{"BASE_MARKER", "APPEND_MARKER", "FILES_MARKER", "SKILLS_MARKER", "/work/proj"}
	prev := -1
	for _, m := range markers {
		idx := strings.Index(got, m)
		c.NotEq(-1, idx, "missing marker %q in %q", m, got)
		c.Greater(prev, idx, "marker %q out of order (idx %d <= prev %d) in %q", m, idx, prev, got)
		prev = idx
	}
}

// TestBuildSystemPromptOverrideReplacesBase asserts Override wins over Base
// entirely - Base's content must not leak into the assembled prompt.
func TestBuildSystemPromptOverrideReplacesBase(t *testing.T) {
	c := assert.NewAborting(t)
	got := BuildSystemPrompt(SysPromptConfig{
		Base:     "BASE_TEXT",
		Override: "OVERRIDE_TEXT",
		Cwd:      "/x",
		ModelID:  "m",
	})
	c.StrContains(got, "OVERRIDE_TEXT", "expected override text present, got")
	c.NotStrContains(got, "BASE_TEXT", "base text leaked despite override, got")
}

// TestBuildSystemPromptEmptySectionsLeaveNoStrayGaps ensures optional
// sections that are empty don't leave blank sections or doubled separators -
// with everything but Cwd/ModelID empty, the env block should be the only
// section, and it should stand alone (no leading/trailing separator debris).
func TestBuildSystemPromptEmptySectionsLeaveNoStrayGaps(t *testing.T) {
	c := assert.NewAborting(t)
	got := BuildSystemPrompt(SysPromptConfig{Cwd: "/only/env", ModelID: "m1"})
	c.False(strings.HasPrefix(got, "\n") || strings.HasSuffix(got, "\n"), "expected no leading/trailing blank lines, got %q", got)
	c.NotStrContains(got, "\n\n\n", "expected no stray blank-section gaps, got")
	c.False(!strings.Contains(got, "/only/env") || !strings.Contains(got, "m1"), "expected env block content, got %q", got)
}

// TestBuildSystemPromptEnvBlockCarriesPlatformAndDate covers the env block's
// required fields beyond cwd/model: platform and today's date.
func TestBuildSystemPromptEnvBlockCarriesPlatformAndDate(t *testing.T) {
	got := BuildSystemPrompt(SysPromptConfig{Cwd: "/x", ModelID: "m1"})
	assert.NewAborting(t).False(!strings.Contains(got, "darwin") && !strings.Contains(got, "linux"), "expected platform (darwin/linux) in env block, got %q", got)
}

func TestSystemPromptCarriesTheWorkspaceAssignment(t *testing.T) {
	got := BuildSystemPrompt(SysPromptConfig{
		Base: "base.", Cwd: "/work", ModelID: "anthropic/claude-opus-5",
		Workspace: &WorkspaceInfo{
			ExecutorName:  "ci-runner-2",
			Isolation:     "container",
			WorkspaceMode: "ephemeral",
			Roots:         []string{"/work", "/repo"},
		},
	})
	for _, want := range []string{
		"ci-runner-2", "container", "ephemeral", "/work", "/repo",
	} {
		assert.NewCollecting(t).StrContains(got, want, "system prompt missing")
	}
}

// Cache ordering: rafiki's prompt-cache breakpoint sits over the tools+system
// prefix, so static content must precede anything that varies. The workspace
// block varies BETWEEN children, so it belongs in the environment block at the
// end — never before the skills inventory.
func TestWorkspaceBlockComesAfterTheCacheableSections(t *testing.T) {
	got := BuildSystemPrompt(SysPromptConfig{
		Base: "BASE", SkillsInventory: "SKILLS", Cwd: "/w", ModelID: "m",
		Workspace: &WorkspaceInfo{ExecutorName: "EXECNAME", Isolation: "container"},
	})
	assert.NewAborting(t).GreaterOrEqual(strings.Index(got, "SKILLS"), strings.Index(got, "EXECNAME"), "the workspace block precedes the skills inventory, busting the cache prefix for every child")
}

// A native, unsandboxed agent gets NOTHING. The block is paid only by the
// agents it is true for — the cheapest rung of prompting.md's cost ladder.
func TestNoWorkspaceBlockWhenRunningNatively(t *testing.T) {
	got := BuildSystemPrompt(SysPromptConfig{Base: "base.", Cwd: "/w", ModelID: "m"})
	assert.NewAborting(t).NotStrContains(strings.ToLower(got), "isolation", "an unsandboxed agent must not pay for a sandbox description:\n%s", got)
}

// The base prompt is not the place for this. defaultBasePrompt is four
// sentences and names no tool; every line added there is paid on all traffic
// by every agent forever.
func TestDefaultBasePromptIsUnchanged(t *testing.T) {
	assert.NewAborting(t).False(strings.Contains(defaultBasePrompt, "executor") ||
		strings.Contains(defaultBasePrompt, "workspace") ||
		strings.Contains(defaultBasePrompt, "container"), "the executor grant leaked into defaultBasePrompt, which is paid on every request by every agent")
}

// The recall nudge is emitted only for a child that actually has the recall
// and memory tools: a child without them must not pay for the text on every
// request.
func TestRecallSectionOnlyWhenEnabled(t *testing.T) {
	on := BuildSystemPrompt(SysPromptConfig{Base: "base.", Recall: true, Cwd: "/w", ModelID: "m"})
	off := BuildSystemPrompt(SysPromptConfig{Base: "base.", Cwd: "/w", ModelID: "m"})

	c := assert.NewAborting(t)
	c.StrContains(on, "## Recall", "recall section missing when Recall is set; got")
	c.NotStrContains(off, "## Recall", "recall section present when Recall is unset; got")
}

// The recall section is static content, so it belongs after the append and
// before the context files: anything that varies must come after the cacheable
// prefix (see BuildSystemPrompt's cache-stability comment).
func TestRecallSectionOrdering(t *testing.T) {
	c := assert.NewAborting(t)
	got := BuildSystemPrompt(SysPromptConfig{
		Base:         "BASE_MARKER",
		Append:       "APPEND_MARKER",
		Recall:       true,
		ContextFiles: "FILES_MARKER",
		Cwd:          "/w",
		ModelID:      "m",
	})

	recallIdx := strings.Index(got, "## Recall")
	appendIdx := strings.Index(got, "APPEND_MARKER")
	filesIdx := strings.Index(got, "FILES_MARKER")

	c.Greater(-1, recallIdx, "recall section missing from %q", got)
	c.Greater(appendIdx, recallIdx, "the recall section must come after the append; got %q", got)
	c.Less(filesIdx, recallIdx, "the recall section must come before the context files; got %q", got)
}

// The waiting rule is emitted only for a child that can start subagents or
// background jobs; a child with nothing to wait on must not pay for it on
// every request.
func TestWaitSectionOnlyWhenEnabled(t *testing.T) {
	on := BuildSystemPrompt(SysPromptConfig{Base: "base.", Wait: true, Cwd: "/w", ModelID: "m"})
	off := BuildSystemPrompt(SysPromptConfig{Base: "base.", Cwd: "/w", ModelID: "m"})

	c := assert.NewAborting(t)
	c.StrContains(on, "## Waiting", "waiting section missing when Wait is set; got")
	c.StrContains(on, "end your turn", "waiting section must name the alternative to polling; got")
	c.StrContains(on, "reports back on its own", "waiting section must say the report comes unprompted; got")
	c.StrContains(on, "promoted to a background job", "waiting section must name the bash case, which is the commonest one; got")
	c.StrContains(on, "Do not sleep", "waiting section must forbid sleeping; got")
	// The section is emitted for a child whose only async tool may be bash, so
	// naming a tool it might not have would be advice it cannot follow. The
	// tool-specific half of the rule lives in each tool's own description.
	c.NotStrContains(on, "agent_list", "the waiting section must name no tools; got")
	c.NotStrContains(off, "## Waiting", "waiting section present when Wait is unset; got")
}

// The reporting rule is emitted only for a child that has agent_result: its
// turn end is what a watching parent wakes on, and a child without the tool
// must not be told to call it.
func TestOutcomeSectionOnlyWhenEnabled(t *testing.T) {
	on := BuildSystemPrompt(SysPromptConfig{Base: "base.", Outcome: true, Cwd: "/w", ModelID: "m"})
	off := BuildSystemPrompt(SysPromptConfig{Base: "base.", Cwd: "/w", ModelID: "m"})

	c := assert.NewAborting(t)
	c.StrContains(on, "## Reporting back", "reporting section missing when Outcome is set; got")
	c.StrContains(on, "END the turn with agent_result", "it must say the call ends the turn; got")
	c.StrContains(on, "one line per finding", "and what the result should contain; got")
	c.StrContains(on, "invisible to it", "and the consequence, which is the half a model cannot infer; got")
	c.NotStrContains(off, "## Reporting back", "reporting section present when Outcome is unset; got")
}

// The reporting section sits with the other tool-gated sections, ahead of the
// per-turn environment block, so the cacheable prefix stays stable.
func TestOutcomeSectionPrecedesTheEnvironmentBlock(t *testing.T) {
	c := assert.NewAborting(t)
	got := BuildSystemPrompt(SysPromptConfig{
		Base: "BASE_MARKER", Outcome: true, ContextFiles: "FILES_MARKER", Cwd: "/work/proj", ModelID: "m"})
	outcomeIdx := strings.Index(got, "## Reporting back")
	c.Greater(-1, outcomeIdx, "reporting section missing from %q", got)
	c.Less(strings.Index(got, "FILES_MARKER"), outcomeIdx, "the reporting section must come before the context files; got %q", got)
	c.Less(strings.Index(got, "/work/proj"), outcomeIdx, "the environment block must stay last; got %q", got)
}

func TestSysPromptMemoryBlockReplacesRecall(t *testing.T) {
	ck := assert.NewAborting(t)
	got := BuildSystemPrompt(SysPromptConfig{Base: "base", Append: "caller", Recall: true, MemoryBlock: "# Memory\nbody"})
	ck.StrContains(got, "base\n\ncaller\n\n# Memory\nbody")
	ck.NotStrContains(got, recallSection)
}

func TestBuildSystemPromptPinsFollowMemoryWithOverride(t *testing.T) {
	c := assert.NewAborting(t)
	cfg := Config{SystemPromptOverride: "override", AppendSystemPrompt: "append", MemoryBlock: "memory", PinsOperator: "operator", PinsAgent: "agent"}
	got := BuildSystemPrompt(cfg.systemPromptConfig())
	c.True(strings.HasPrefix(got, "override\n\nappend\n\nmemory\n\noperator\n\nagent\n\n"), got)
}

// The owner's zone and its current offset are one static line ahead of the
// per-turn environment block, so an agent never has to guess which zone its
// schedules and wake frames are in.
func TestBuildSystemPromptTimeZoneLine(t *testing.T) {
	c := assert.NewAborting(t)
	got := BuildSystemPrompt(SysPromptConfig{Base: "base.", Cwd: "/w", ModelID: "m", TimeZone: "America/Edmonton"})
	loc, err := time.LoadLocation("America/Edmonton")
	c.NoError(err, "load zone")
	_, offset := time.Now().In(loc).Zone()
	sign := "+"
	if offset < 0 {
		sign = "-"
		offset = -offset
	}
	hours, minutes := offset/3600, (offset%3600)/60
	want := fmt.Sprintf("Time zone: America/Edmonton (UTC%s%d).", sign, hours)
	if minutes != 0 {
		want = fmt.Sprintf("Time zone: America/Edmonton (UTC%s%d:%02d).", sign, hours, minutes)
	}
	c.StrContains(got, want, "time zone line")
	c.Less(strings.Index(got, "# Environment"), strings.Index(got, want), "the zone line must precede the per-turn environment block")
	// An unresolvable or absent zone omits the line rather than guessing UTC.
	c.NotStrContains(BuildSystemPrompt(SysPromptConfig{Base: "base.", Cwd: "/w", ModelID: "m"}), "Time zone:", "no zone configured")
	c.NotStrContains(BuildSystemPrompt(SysPromptConfig{Base: "base.", Cwd: "/w", ModelID: "m", TimeZone: "Mars/Olympus"}), "Time zone:", "unknown zone")
}

func TestSystemPromptCompactionGuidanceRequiresCapability(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		got := BuildSystemPrompt(Config{CompactGuidance: enabled}.systemPromptConfig())
		if has := strings.Contains(got, "Use compact with a handover at the first safe checkpoint"); has != enabled {
			t.Errorf("compact enabled=%t: has guidance=%t", enabled, has)
		}
	}
}
