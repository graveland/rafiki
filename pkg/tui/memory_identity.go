// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"charm.land/bubbles/v2/textarea"
	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/projectctx"
	"go.graveland.dev/rafiki/pkg/recall"
)

func (c *Cockpit) promptMemoryField(label, value string, submit func(string) tea.Cmd) tea.Cmd {
	cmd := c.promptTree("memory panel", label, value)
	c.treePrompt.submit = submit
	return cmd
}

type memoryIdentityMappings struct {
	Dirs    []string `json:"dirs"`
	Remotes []string `json:"remotes"`
}

func (c *Cockpit) openMemoryIdentity(path string) tea.Cmd {
	p := &memoryPanel{mode: "identity"}
	c.tree.panel = p
	parts := strings.Split(path, ".")
	if len(parts) >= 2 && parts[0] == "projects" {
		return c.readMemoryIdentity(parts[1])
	}
	return c.promptMemoryField("Project slug: ", "", c.readMemoryIdentity)
}

func (c *Cockpit) readMemoryIdentity(slug string) tea.Cmd {
	p, client := c.tree.panel, c.client
	p.identitySlug = slug
	return c.memoryPanelCmd(false, func(ctx context.Context) func() tea.Cmd {
		r, err := client.GetMemory(ctx, connect.NewRequest(&pb.GetMemoryRequest{Path: "projects." + slug, Name: "identity"}))
		return func() tea.Cmd {
			value := memoryIdentityMappings{Dirs: []string{}, Remotes: []string{}}
			if err != nil && connect.CodeOf(err) != connect.CodeNotFound {
				p.status = memoryPanelError("Read identity", err)
				return nil
			}
			if err == nil && r.Msg.GetMemory().GetMetaJson() != "" && json.Unmarshal([]byte(r.Msg.GetMemory().GetMetaJson()), &value) != nil {
				p.status = "Stored identity is invalid; review the raw entry before replacing it"
				return nil
			}
			body, err := json.MarshalIndent(value, "", "  ")
			if err != nil {
				p.status = "Could not open identity editor"
				return nil
			}
			return c.editMemoryIdentity(string(body))
		}
	})
}

func (c *Cockpit) editMemoryIdentity(body string) tea.Cmd {
	input := textarea.New()
	input.ShowLineNumbers = false
	input.CharLimit = 0
	input.SetValue(body)
	p := c.tree.panel
	c.treePrompt = &treePrompt{kind: "identity mappings", content: &input, submit: func(next string) tea.Cmd {
		var value memoryIdentityMappings
		// Require both arrays: a typo or null must not wipe the other mapping.
		d := json.NewDecoder(strings.NewReader(next))
		d.DisallowUnknownFields()
		if !json.Valid([]byte(next)) || d.Decode(&value) != nil || value.Dirs == nil || value.Remotes == nil {
			p.status = "Provide a JSON object with both dirs and remotes arrays (empty arrays clear mappings)"
			return c.editMemoryIdentity(next)
		}
		return c.saveMemoryIdentity(value, next)
	}}
	return c.treePrompt.content.Focus()
}

func (c *Cockpit) saveMemoryIdentity(value memoryIdentityMappings, draft string) tea.Cmd {
	p, client := c.tree.panel, c.client
	req := &pb.PutProjectIdentityRequest{Slug: p.identitySlug, Dirs: value.Dirs, Remotes: value.Remotes}
	return c.memoryPanelCmd(true, func(ctx context.Context) func() tea.Cmd {
		_, err := client.PutProjectIdentity(ctx, connect.NewRequest(req))
		return func() tea.Cmd {
			if err != nil {
				p.status = memoryPanelError("Replace identity", err)
				switch connect.CodeOf(err) {
				case connect.CodeInvalidArgument:
					p.status += "; check the slug, machine:/absolute/path mappings and remote keys; a mapping may already be assigned to another project"
				case connect.CodeAlreadyExists, connect.CodeFailedPrecondition:
					p.status += "; check for a mapping already assigned to another project"
				}
				return c.editMemoryIdentity(draft)
			}
			p.status = "Identity replaced; future sessions use the new mappings"
			return c.treeReadCmd(c.tree.refresh())
		}
	})
}

func (c *Cockpit) openMemoryPreview() tea.Cmd {
	cwd, _ := os.Getwd()
	c.tree.panel = &memoryPanel{mode: "preview", cwd: cwd, renderProfile: "interactive"}
	return c.readMemoryPreview()
}

func (c *Cockpit) memoryPreviewKey(k string) tea.Cmd {
	p := c.tree.panel
	switch k {
	case "r":
		return c.readMemoryPreview()
	case "p":
		p.prospective = !p.prospective
		return c.readMemoryPreview()
	case "c":
		switch p.renderProfile {
		case "interactive":
			p.renderProfile = "child"
		case "child":
			p.renderProfile = "child (no tools)"
		default:
			p.renderProfile = "interactive"
		}
		return c.readMemoryPreview()
	case "m":
		return c.promptMemoryField("Machine name for directory mappings (blank: wildcard only): ", p.machine, func(value string) tea.Cmd { p.machine = strings.TrimSpace(value); return c.readMemoryPreview() })
	case "t":
		if p.renderProfile != "child" {
			p.status = "Switch to the child profile to configure its tools"
			return nil
		}
		old := ""
		if p.tools != nil {
			old = strings.Join(p.tools.Names, ", ")
		}
		return c.promptMemoryField("Child tool names, comma separated (blank: defaults): ", old, func(value string) tea.Cmd {
			p.tools = nil
			if strings.TrimSpace(value) != "" {
				p.tools = &pb.MemoryPreviewToolSubset{}
				for _, name := range strings.Split(value, ",") {
					if name = strings.TrimSpace(name); name != "" {
						p.tools.Names = append(p.tools.Names, name)
					}
				}
			}
			return c.readMemoryPreview()
		})
	case "/":
		return c.promptMemoryField("Local checkout directory (blank: user only): ", p.cwd, func(value string) tea.Cmd { p.cwd = value; return c.readMemoryPreview() })
	}
	return nil
}

func (c *Cockpit) readMemoryPreview() tea.Cmd {
	p, client := c.tree.panel, c.client
	cwd, machine, profile := p.cwd, p.machine, p.renderProfile
	req := &pb.RenderMemoryRequest{IncludePending: p.prospective}
	if profile != "interactive" {
		req.PreviewProfile = &pb.MemoryPreviewProfile{Kind: pb.MemoryPreviewKind_MEMORY_PREVIEW_KIND_CHILD, ToolSubset: p.tools}
		if profile == "child (no tools)" {
			req.PreviewProfile.ToolSubset = &pb.MemoryPreviewToolSubset{}
		}
	}
	p.status, p.render, p.top = "", nil, 0
	return c.memoryPanelCmd(false, func(ctx context.Context) func() tea.Cmd {
		if cwd != "" {
			factsCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			if f, err := memoryPreviewFacts(factsCtx, cwd); err == nil {
				f.MachineName = machine
				req.Facts = f
			} else {
				req.FactsError = "local project facts unavailable; showing user-only preview"
			}
		}
		needsProbe := req.GetIncludePending() || req.GetPreviewProfile() != nil || req.GetFacts().GetMachineName() != ""
		if needsProbe {
			// Same-epoch daemons can ignore additive fields and still send a
			// successful ordinary render with a nonzero budget. Like the CLI,
			// require a selector they can't ignore, without opting into data.
			probe, err := client.RenderMemory(ctx, connect.NewRequest(&pb.RenderMemoryRequest{Section: "auto-load"}))
			if err != nil || probe.Msg.GetStats().GetAutoLoadBudgetBytes() <= 0 {
				return func() tea.Cmd {
					p.status = "Could not verify advanced memory preview support; check the daemon or switch to published interactive mode"
					return nil
				}
			}
		}
		r, err := client.RenderMemory(ctx, connect.NewRequest(req))
		return func() tea.Cmd {
			if err != nil {
				p.status = memoryPanelError("Render preview", err)
			} else if needsProbe && r.Msg.GetStats().GetAutoLoadBudgetBytes() <= 0 {
				p.status = "The daemon did not acknowledge the advanced memory preview"
			} else {
				p.render = r.Msg
			}
			return nil
		}
	})
}

func memoryPreviewFacts(ctx context.Context, cwd string) (*pb.MemoryProjectFacts, error) {
	abs, err := filepath.Abs(cwd)
	if err != nil {
		return nil, err
	}
	facts, err := projectctx.LoadFacts(ctx, abs)
	if err != nil {
		return nil, err
	}
	if err = projectctx.ValidateRenderFacts(facts); err != nil {
		return nil, err
	}
	f := &pb.MemoryProjectFacts{Cwd: facts.Cwd, InGit: facts.InGit, GitToplevel: facts.GitToplevel, MainCheckout: facts.MainCheckout, GitConfigProject: facts.GitConfigProject}
	for _, r := range facts.Remotes {
		f.Remotes = append(f.Remotes, &pb.MemoryProjectRemote{Name: r.Name, Url: r.URL})
	}
	for _, m := range facts.Markers {
		f.Markers = append(f.Markers, &pb.MemoryProjectMarker{Dir: m.Dir, File: m.File, Slug: m.Slug})
	}
	return f, nil
}

func memoryRenderLines(p *memoryPanel, width int) []string {
	r := p.render
	if r == nil {
		// Desired selectors are not evidence of what the daemon rendered.
		return nil
	}
	mode := "Published only"
	if p.prospective {
		mode = "Prospective approval (preview only)"
	}
	rows := memoryPanelWrap(mode+" | "+p.renderProfile+"\nLocal cwd: "+p.cwd, width)
	if p.machine != "" {
		rows = append(rows, memoryPanelWrap("Machine: "+p.machine, width)...)
	}
	if p.renderProfile == "child" && p.tools != nil {
		rows = append(rows, memoryPanelWrap("Child tools: "+strings.Join(p.tools.Names, ", "), width)...)
	}
	s := r.GetStats()
	rows = append(rows, memoryPanelWrap("Project: "+r.GetProject()+" | "+r.GetRule(), width)...)
	rows = append(rows, memoryPanelWrap(memoryBudget("Total", s.GetTotalBytes(), s.GetBudgetBytes())+"\n"+memoryBudget("Auto-load", s.GetAutoLoadBytes(), s.GetAutoLoadBudgetBytes())+"\n"+memoryBudget("Index", s.GetIndexBytes(), s.GetIndexBudgetBytes()), width)...)
	rows = append(rows, memoryPanelWrap(fmt.Sprintf("Directory: %d B | omitted: %d | estimated tokens: %d", s.GetDirectoryBytes(), s.GetOmittedCount(), s.GetEstimatedTokens()), width)...)
	for _, problem := range r.GetProblems() {
		rows = append(rows, memoryPanelWrap("Problem: "+problem, width)...)
	}
	rows = append(rows, "", "Rendered text:")
	visible, count := memoryVisibleText(r.GetText())
	rows = append(rows, memoryNonPrintingLine("Rendered text", count, width)...)
	rows = append(rows, memoryWrapEscaped(visible, width)...)
	rows = append(rows, "", "Project matching candidates:")
	for _, candidate := range r.GetCandidates() {
		rows = append(rows, memoryPanelWrap(candidate.GetRule()+": "+candidate.GetSlug()+"; "+candidate.GetDetail(), width)...)
	}
	rows = append(rows, "", "Entry sizes:")
	for _, e := range r.GetEntries() {
		omitted := ""
		if e.GetOmitted() {
			omitted = " (omitted)"
		}
		rows = append(rows, memoryPanelWrap(fmt.Sprintf("%s %s/%s: %d B%s", e.GetSection(), e.GetPath(), e.GetName(), e.GetBytes(), omitted), width)...)
	}
	return rows
}

func memoryBudget(label string, used, budget int64) string {
	const cells = 12
	filled := 0
	if budget > 0 {
		filled = int(float64(max(0, min(used, budget))) / float64(budget) * cells)
	}
	return fmt.Sprintf("%s [%s%s] %d / %d B", label, strings.Repeat("█", filled), strings.Repeat("░", cells-filled), used, budget)
}

type memoryTreeMoveReceipt struct {
	id, from, to    string
	memories, tasks int64
}

func (c *Cockpit) openMemoryTreeMove(line treeLine) tea.Cmd {
	if line.node == nil || line.path == "" {
		c.setNotice("Select a non-root subtree first")
		return nil
	}
	p := &memoryPanel{mode: "move"}
	c.tree.panel = p
	return c.promptMemoryField("Move "+line.path+" to subtree: ", "", func(dest string) tea.Cmd {
		if recall.ValidWritePath(dest) != nil || dest == line.path || strings.HasPrefix(dest, line.path+".") || strings.HasPrefix(line.path, dest+".") {
			p.status = "Destination must be a valid, non-overlapping subtree"
			return nil
		}
		source := c.tree.nodes[line.path]
		if source == nil {
			p.status = "Source changed; refresh the tree and preview again"
			return nil
		}
		if existing := c.tree.nodes[dest]; existing != nil && (existing.total > 0 || existing.taskTotal > 0) {
			p.status = "Destination conflicts with a populated subtree in this snapshot; nothing moved"
			return nil
		}
		c.askMemoryTreeMove(&pb.MoveMemoryTreeRequest{Source: line.path, Destination: dest, LiftCaps: new(true)}, line.path, dest, source.total, int64(source.taskTotal))
		return nil
	})
}

func (c *Cockpit) openMemoryTreeInverse() tea.Cmd {
	rec := c.memoryMove
	if rec.id == "" {
		c.setNotice("No tree move receipt in this cockpit session")
		return nil
	}
	c.tree.panel = &memoryPanel{mode: "move"}
	c.askMemoryTreeMove(&pb.MoveMemoryTreeRequest{InverseBatchId: rec.id, LiftCaps: new(true)}, rec.to, rec.from, rec.memories, rec.tasks)
	return nil
}

func (c *Cockpit) askMemoryTreeMove(req *pb.MoveMemoryTreeRequest, from, to string, memories, tasks int64) {
	p, client := c.tree.panel, c.client
	verb := "Move"
	forward := req.GetInverseBatchId() == ""
	p.status = "Partial, unverified client estimate: unloaded rows (including task-only ledgers) may be missing; counts may be stale. This is not a daemon dry-run."
	if !forward {
		verb = "Reverse move"
		p.status = "Counts from the prior move receipt, not a check of the current trees."
	}
	p.status += " The daemon checks count and conflicts before committing."
	if strings.HasPrefix(from, "projects.") {
		p.status += " Live agents using the old slug can recreate it and split ledgers; check them before moving."
	}
	preview := fmt.Sprintf("%s %s → %s (%d memories + %d tasks)", verb, from, to, memories, tasks)
	commit := func() tea.Cmd {
		return c.memoryPanelCmd(true, func(ctx context.Context) func() tea.Cmd {
			r, err := client.MoveMemoryTree(ctx, connect.NewRequest(req))
			return func() tea.Cmd {
				switch {
				case err != nil:
					if memoryWriteOutcomeUnknown(err) {
						c.memoryMove = memoryTreeMoveReceipt{}
						p.status = fmt.Sprintf("Move outcome unknown (%s); it may have committed. Refreshing the tree. Check both paths; any previous inverse receipt was cleared.", connect.CodeOf(err))
						return c.treeReadCmd(c.tree.refresh())
					}
					p.status = memoryPanelError("Move tree", err)
				case r.Msg.ActualCount != nil:
					p.status = fmt.Sprintf("Count changed to %d; nothing moved. Return to the tree, refresh and preview again.", r.Msg.GetActualCount())
				case len(r.Msg.GetConflicts()) > 0:
					p.status = "Nothing moved.  PgUp/PgDn scroll conflicts"
					p.conflicts, p.top = memoryConflictLines(r.Msg.GetConflicts()), 0
				default:
					c.memoryMove = memoryTreeMoveReceipt{r.Msg.GetBatchId(), from, to, r.Msg.GetMovedMemories(), r.Msg.GetMovedTasks()}
					p.status = fmt.Sprintf("Moved %d memories + %d tasks (batch %s)", r.Msg.GetMovedMemories(), r.Msg.GetMovedTasks(), r.Msg.GetBatchId())
					for _, w := range r.Msg.GetWarnings() {
						p.status += "\n" + w
					}
					return c.treeReadCmd(c.tree.refresh())
				}
				return nil
			}
		})
	}
	arm := func() tea.Cmd {
		// The estimate is only a CAS input, never a read-only probe or an
		// authoritative count. Forward moves arm only after explicit opt-in.
		req.ExpectCount = new(memories + tasks)
		if forward {
			p.confirm = fmt.Sprintf("%s using estimate %d as the count guard; lift normal caps? y/n", preview, *req.ExpectCount)
		} else {
			p.confirm = preview + " from the prior receipt; lift normal caps? y/n"
		}
		p.commit = commit
		return nil
	}
	if forward {
		p.confirm = preview + ": partial estimate. e use estimate as the count guard; Esc cancels"
		p.confirmKey, p.commit = "e", arm
	} else {
		arm()
	}
}
