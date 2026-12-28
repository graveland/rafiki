package fundi

import (
	"fmt"
	"runtime"
	"strings"
	"time"

	"go.graveland.dev/rafiki/pkg/inject"
)

// defaultBasePrompt is the default base system prompt for fundi's native
// agent runtime, used when a spawn request supplies no override. It is
// intentionally short: identity, tool conventions, and the reminder that
// this isn't a human terminal session - its output streams to a controller
// (pi's TUI or another agent), so verbosity has a cost.
const defaultBasePrompt = `You are fundi, a coding agent working directly against a real project checkout via file and shell tools. Make the requested change, verify it, and stop - don't narrate every intermediate step. Prefer the provided tools over asking the user to do something manually. Your output streams to a controller, not a human terminal: be concise.`

// recallSection nudges a child that actually has the recall and memory tools
// to use them. defaultBasePrompt is paid on every request by every agent, so
// this lives in its own section, emitted only when SysPromptConfig.Recall is
// true.
const recallSection = "## Recall\n\nBefore non-trivial work, search past conversations and saved memories with recall, expand a promising hit with recall_context, and save durable facts with memory_put."

// waitSection tells a child that can leave work running how to wait for it.
// Tool descriptions already say "do not poll", but a rule there only forbids;
// this names the alternative. A turn kept alive by `sleep` cannot receive a
// settlement until the sleep returns, so the child that waits by polling is the
// one that hears about nothing.
//
// It deliberately names NO tools. The gate (canWait, runtime.go) is "any tool
// that can leave work running", so a child reading this may have `bash` alone
// and no agent_* tools at all — naming one it does not have is worse than
// naming none. The tool-specific instruction lives in each tool's own
// description, which is emitted only when that tool is.
const waitSection = "## Waiting\n\n" +
	"Everything you start reports back on its own: a subagent, a bash command still running " +
	"after 60s (promoted to a background job), and a script child each settle into a message to you, and " +
	"if your turn has ended that message starts a new turn. So when waiting is all that is " +
	"left, end your turn and say what you are waiting for. Do not sleep, poll in a loop, or " +
	"re-check the tools that would tell you it finished, and do not schedule a wakeup as a " +
	"polling clock: a turn held open by sleeping cannot receive the message until it ends, so " +
	"polling is the one behaviour guaranteed to miss it. If you cannot end your turn, look " +
	"once and act on what you see."

// outcomeSection tells a child that can report to a parent how a turn ends. The
// tool description already says it, but a description is consulted when the tool
// is chosen, and this is the one tool that has to be chosen at the END of a turn
// the model has mentally finished. Naming the consequence (a silent parent) is
// the half a model cannot infer.
const outcomeSection = "## Reporting back\n\n" +
	"When you have finished the work your parent gave you, END the turn with agent_result: a " +
	"status line (DONE, DONE_WITH_CONCERNS, NEEDS_CONTEXT or BLOCKED) then one line per finding. " +
	"That call is what wakes your parent and what it reads first; a turn that ends in prose is " +
	"invisible to it, however complete the answer looked to you. Use agent_report only for a " +
	"mid-flight note that changes what your parent should do next, never for your final summary."

// questionsSection tells a top-level agent how to reach the operator. It is
// emitted only when the child actually has the question tools
// (SysPromptConfig.Questions): a parented child asks its coordinator with
// agent_report, and a child with no tools at all must not be told to use them.
//
// It carries the Evidence rule and the question_get habit because both are what
// a phone-answered question depends on: a body that points at an executor-local
// path cannot be answered, and an answer read without the record is a retelling
// again. The last sentence is the fallback for a refusal (a secret in the body,
// a stale revision) or a daemon without the tools.
//
// A thread reply leaves the record open with turn=asker; without the reply
// sentence a model reads an open question as still waiting on the operator.
const questionsSection = "## Asking the operator\n\n" +
	"When a decision is the operator's, ask with question_create rather than guessing or " +
	"stopping: it opens a record they answer from their queue, on a phone or in the TUI, and " +
	"the answer comes back to you as a new turn. The body must be answerable on its own: quote " +
	"the design statement, the case and the cost the decision depends on, because a file path " +
	"is a pointer for further reading and never a substitute. Offer options with keys when the " +
	"answer is a choice, and a recommendation with its reason. Read the record with " +
	"question_get before acting on an answer whose detail is no longer in your context. An " +
	"operator reply on the thread is addressed to you and leaves the question open: answer it " +
	"with question_reply. For something the operator should know now and need not answer, use " +
	"notify_operator, and rarely. If the question tools are unavailable or refuse, state the question " +
	"in your reply instead."

// WorkspaceInfo describes where a child actually landed. Every field is
// resolved by the daemon at spawn; none of it is asked of the model.
type WorkspaceInfo struct {
	ExecutorName  string
	Isolation     string // "none" | "container"
	WorkspaceMode string // "pinned" | "ephemeral"
	Roots         []string
}

// SysPromptConfig is the input to BuildSystemPrompt. Base is the runtime's
// default prompt; Override, when non-empty, is SpawnRequest.SystemPrompt and
// REPLACES Base rather than supplementing it. ContextFiles and
// SkillsInventory are pre-rendered sections (produced by LoadContextFiles and
// Task 12's skills loader respectively) and are omitted entirely when empty.
type SysPromptConfig struct {
	Base, Override, Append  string
	MemoryBlock             string
	PinsOperator, PinsAgent string
	ContextFiles            string
	SkillsInventory         string
	// Recall, when true, emits the recall section: the child has the recall
	// and memory tools. It is false for a child that does not, which must not
	// pay for the nudge.
	Recall bool
	// Wait, when true, emits the waiting section: the child has at least one
	// tool that can leave work running (canWait, runtime.go).
	Wait bool
	// Outcome, when true, emits the reporting section: the child has agent_result,
	// so how its turn ends is something its parent is watching (canReport). A
	// top-level agent has no parent watching, so BuildRuntime leaves it false
	// for one even though agent_result is registered.
	Outcome bool
	// Questions, when true, emits the asking-the-operator section: the child has
	// the question tools, so it can open a record the operator answers.
	Questions    bool
	Compact      bool
	Cwd, ModelID string
	// TimeZone is the owner's IANA zone name, resolved by the daemon from the
	// same source cron uses. Empty omits the line (standalone runs with no
	// resolvable zone).
	TimeZone string
	// Workspace, when non-nil and Isolation != "none", appends a per-child
	// machine block to the environment section. It varies BETWEEN children, so
	// it belongs at the end — after everything cacheable across children.
	Workspace *WorkspaceInfo
}

// BuildSystemPrompt assembles the sections of the system prompt in the exact
// order cache stability requires - rafiki places its prompt-cache breakpoint
// over the tools+system prefix, so static content (base, append, context
// files, skills) MUST precede anything that changes turn to turn, and the
// per-turn environment block (which includes today's date) goes last:
//
//	base (Override if set, else Base) -> Append -> MemoryBlock or Recall -> PinsOperator -> PinsAgent -> Wait -> Outcome ->
//	Questions -> Compaction -> ContextFiles -> SkillsInventory -> time zone -> environment block
//
// Empty optional sections are omitted entirely - no stray blank sections or
// doubled separators.
func BuildSystemPrompt(c SysPromptConfig) string {
	base := c.Base
	if c.Override != "" {
		base = c.Override
	}

	optional := []string{base, c.Append, c.MemoryBlock}
	if c.Recall && c.MemoryBlock == "" {
		optional = append(optional, recallSection)
	}
	optional = append(optional, c.PinsOperator, c.PinsAgent)
	if c.Wait {
		optional = append(optional, waitSection)
	}
	if c.Outcome {
		optional = append(optional, outcomeSection)
	}
	if c.Questions {
		optional = append(optional, questionsSection)
	}
	if c.Compact {
		optional = append(optional, "## Compaction\n\n"+inject.CompactionGuidance("compact"))
	}
	optional = append(optional, c.ContextFiles, c.SkillsInventory, timeZoneLine(c.TimeZone))

	var sections []string
	for _, s := range optional {
		if strings.TrimSpace(s) != "" {
			sections = append(sections, s)
		}
	}
	sections = append(sections, environmentBlock(c.Cwd, c.ModelID))
	if c.Workspace != nil && c.Workspace.Isolation != "none" {
		sections = append(sections, workspaceBlock(c.Workspace))
	}

	return strings.Join(sections, "\n\n")
}

// timeZoneLine renders the owner's zone and the offset in effect now, as one
// static line ahead of the per-turn environment block. The offset moves only
// at a DST transition, so the cached prefix is stable across ordinary turns.
func timeZoneLine(zone string) string {
	if zone == "" {
		return ""
	}
	loc, err := time.LoadLocation(zone)
	if err != nil {
		return ""
	}
	_, offset := time.Now().In(loc).Zone()
	sign := "+"
	if offset < 0 {
		sign = "-"
		offset = -offset
	}
	hours, minutes := offset/3600, (offset%3600)/60
	if minutes != 0 {
		return fmt.Sprintf("Time zone: %s (UTC%s%d:%02d).", zone, sign, hours, minutes)
	}
	return fmt.Sprintf("Time zone: %s (UTC%s%d).", zone, sign, hours)
}

// environmentBlock renders the per-turn environment section: cwd, platform
// (darwin/linux), the model in use, and today's date. This is the one
// section BuildSystemPrompt never omits.
func environmentBlock(cwd, modelID string) string {
	return fmt.Sprintf(
		"# Environment\ncwd: %s\nplatform: %s\nmodel: %s\ndate: %s",
		cwd, runtime.GOOS, modelID, time.Now().Format("2006-01-02"))
}

// workspaceBlock renders the per-child machine section. It is only appended
// for sandboxed children (Isolation != "none"): a native pinned agent is in
// the situation every agent was in before this phase, and telling it so costs
// tokens to convey nothing.
//
// The wording is operationally useful, not decorative — and the last sentence
// is the whole point of the phase: a sandboxed worker that does not know it is
// sandboxed misreads its first denial as a broken repository. Keep it.
func workspaceBlock(w *WorkspaceInfo) string {
	var sb strings.Builder
	sb.WriteString("## Your machine\n\n")

	noun := "machine"
	if w.Isolation == "container" {
		noun = "a container"
	}
	fmt.Fprintf(&sb, "You are running on %s, inside %s. ", w.ExecutorName, noun)

	switch w.WorkspaceMode {
	case "ephemeral":
		sb.WriteString("Your workspace is ephemeral: it was built for you and will be discarded. Anything you do not commit is lost when this agent ends.")
	case "pinned":
		sb.WriteString("Your workspace is pinned to this machine: it will not be moved, and your uncommitted changes live on the host's filesystem.")
	}
	sb.WriteString("\n")

	// Roots are the operator's description of what this machine exposes, from
	// the executor's row. rafiki does not build the mounts and so cannot say
	// which are read-only or whether there is a network — an earlier version
	// labelled every root "read-write / your checkout" from data the daemon
	// derived itself, and that data no longer exists. Better to name the paths
	// and let the kernel's refusals speak than to assert a mode we do not know.
	if len(w.Roots) > 0 {
		sb.WriteString("\n")
		for _, root := range w.Roots {
			fmt.Fprintf(&sb, "  %s\n", root)
		}
		sb.WriteString("\nNothing outside those paths exists for you — not the host's home directory,\nnot other checkouts. A \"no such file or directory\" outside them is the sandbox\nworking, not a broken repository.")
	}

	return strings.TrimRight(sb.String(), "\n")
}
