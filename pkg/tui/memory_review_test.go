// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"testing"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	"github.com/charmbracelet/x/ansi"
	"github.com/multigres/testkit/assert"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/rpcreason"
)

type memoryPanelControl struct {
	treeTestControl
	pending                           []*pb.PendingMemory
	pendingErr, approveErr, rejectErr error
	listCalls                         int
	pendingPages                      map[string]*pb.ListPendingMemoriesResponse
	pendingTokens                     []string
	decideCalls                       int
	approve                           *pb.ApproveMemoryRequest
	reject                            *pb.RejectMemoryRequest
	save                              *pb.PutMemoryRequest
	trash                             []*pb.MemoryTrashEntry
	trashErr                          error
	trashRequests                     []*pb.ListMemoryTrashRequest
	restores                          []*pb.RestoreMemoryRequest
	restoreResult                     *pb.RestoreMemoryResponse
	moves                             []*pb.MoveMemoryTreeRequest
	moveResult                        *pb.MoveMemoryTreeResponse
	moveErr                           error
	prospectiveText                   string
	previews                          []*pb.RenderMemoryRequest
	previewProbes                     []*pb.RenderMemoryRequest
	previewSupport                    string
	identity                          *pb.PutProjectIdentityRequest
	identityErr                       error
}

func (s *memoryPanelControl) ListPendingMemories(_ context.Context, r *connect.Request[pb.ListPendingMemoriesRequest]) (*connect.Response[pb.ListPendingMemoriesResponse], error) {
	s.listCalls++
	s.pendingTokens = append(s.pendingTokens, r.Msg.GetPageToken())
	if s.pendingErr != nil {
		return nil, s.pendingErr
	}
	if page := s.pendingPages[r.Msg.GetPageToken()]; page != nil {
		return connect.NewResponse(page), nil
	}
	return connect.NewResponse(&pb.ListPendingMemoriesResponse{Pending: s.pending}), nil
}
func (s *memoryPanelControl) ApproveMemory(_ context.Context, r *connect.Request[pb.ApproveMemoryRequest]) (*connect.Response[pb.ApproveMemoryResponse], error) {
	s.decideCalls++
	s.approve = r.Msg
	if s.approveErr != nil {
		return nil, s.approveErr
	}
	s.pending = nil
	return connect.NewResponse(&pb.ApproveMemoryResponse{}), nil
}
func (s *memoryPanelControl) RejectMemory(_ context.Context, r *connect.Request[pb.RejectMemoryRequest]) (*connect.Response[pb.RejectMemoryResponse], error) {
	s.decideCalls++
	s.reject = r.Msg
	if s.rejectErr != nil {
		return nil, s.rejectErr
	}
	s.pending = nil
	return connect.NewResponse(&pb.RejectMemoryResponse{}), nil
}
func (s *memoryPanelControl) PutMemoryGuarded(_ context.Context, r *connect.Request[pb.PutMemoryRequest]) (*connect.Response[pb.PutMemoryResponse], error) {
	s.save = r.Msg
	return nil, rpcreason.Attach(connect.NewError(connect.CodeFailedPrecondition, errors.New("private pending text")), protocol.ErrMemoryPendingLocked)
}
func (s *memoryPanelControl) ListMemoryTrash(_ context.Context, r *connect.Request[pb.ListMemoryTrashRequest]) (*connect.Response[pb.ListMemoryTrashResponse], error) {
	s.trashRequests = append(s.trashRequests, r.Msg)
	if s.trashErr != nil {
		return nil, s.trashErr
	}
	return connect.NewResponse(&pb.ListMemoryTrashResponse{Entries: s.trash}), nil
}
func (s *memoryPanelControl) RestoreMemory(_ context.Context, r *connect.Request[pb.RestoreMemoryRequest]) (*connect.Response[pb.RestoreMemoryResponse], error) {
	s.restores = append(s.restores, r.Msg)
	return connect.NewResponse(s.restoreResult), nil
}
func (s *memoryPanelControl) MoveMemoryTree(_ context.Context, r *connect.Request[pb.MoveMemoryTreeRequest]) (*connect.Response[pb.MoveMemoryTreeResponse], error) {
	s.moves = append(s.moves, r.Msg)
	if s.moveErr != nil {
		return nil, s.moveErr
	}
	return connect.NewResponse(s.moveResult), nil
}
func (s *memoryPanelControl) RenderMemory(_ context.Context, r *connect.Request[pb.RenderMemoryRequest]) (*connect.Response[pb.RenderMemoryResponse], error) {
	if r.Msg.GetSection() == "auto-load" {
		s.previewProbes = append(s.previewProbes, r.Msg)
		switch s.previewSupport {
		case "selector-refused":
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("not a supported selector"))
		case "selector-ignored":
			return connect.NewResponse(&pb.RenderMemoryResponse{Text: "unacknowledged probe body"}), nil
		default:
			return connect.NewResponse(&pb.RenderMemoryResponse{
				Text: "probe body must never be displayed", Stats: &pb.MemoryRenderStats{AutoLoadBudgetBytes: 2048},
			}), nil
		}
	}
	s.previews = append(s.previews, r.Msg)
	if s.previewSupport != "" {
		// The legacy empty selector succeeds and silently ignores the opt-ins.
		stats := &pb.MemoryRenderStats{AutoLoadBudgetBytes: 2048}
		if s.previewSupport == "render-unacknowledged" && (r.Msg.GetIncludePending() || r.Msg.GetPreviewProfile() != nil) {
			stats.AutoLoadBudgetBytes = 0
		}
		return connect.NewResponse(&pb.RenderMemoryResponse{Text: "legacy live body", Stats: stats}), nil
	}
	text := "猫\n"
	if r.Msg.IncludePending {
		text = "新\n"
		if s.prospectiveText != "" {
			text = s.prospectiveText
		}
	}
	return connect.NewResponse(&pb.RenderMemoryResponse{Text: text, Stats: &pb.MemoryRenderStats{TotalBytes: int64(len(text)), BudgetBytes: 8, AutoLoadBudgetBytes: 2048}}), nil
}
func (s *memoryPanelControl) GetMemory(context.Context, *connect.Request[pb.GetMemoryRequest]) (*connect.Response[pb.GetMemoryResponse], error) {
	return connect.NewResponse(&pb.GetMemoryResponse{Memory: &pb.MemoryRow{MetaJson: `{"dirs":["*: /old"],"remotes":["org/old"]}`}}), nil
}
func (s *memoryPanelControl) PutProjectIdentity(_ context.Context, r *connect.Request[pb.PutProjectIdentityRequest]) (*connect.Response[pb.PutProjectIdentityResponse], error) {
	s.identity = r.Msg
	if s.identityErr != nil {
		return nil, s.identityErr
	}
	return connect.NewResponse(&pb.PutProjectIdentityResponse{}), nil
}

func memoryPanelFixture(t *testing.T, s *memoryPanelControl) *Cockpit {
	t.Helper()
	c := newTreeTestCockpit(t, s)
	_, cmd := c.Update(tea.KeyPressMsg{Code: 'z', Mod: tea.ModCtrl})
	parts := cmd().(tea.BatchMsg)
	c.Update(parts[0]())
	c.Update(parts[2]()) // Authorized pending read, independent of the skipped WatchTree stream.
	return c
}

func memoryProposal(id string, gen int64, live, next string) *pb.PendingMemory {
	return &pb.PendingMemory{Id: id, Path: "user.auto-load", Name: id, LiveBody: live, PendingBody: next, ReviewGeneration: gen, LiveSha256: fmt.Sprintf("%x", sha256.Sum256([]byte(live))), PendingSha256: fmt.Sprintf("%x", sha256.Sum256([]byte(next)))}
}

func TestMemoryReviewExactProofAndStaleDecision(t *testing.T) {
	a := assert.NewAborting(t)
	first := memoryProposal("first", 3, "é\r\n", "é\r\n")
	s := &memoryPanelControl{pending: []*pb.PendingMemory{first}}
	c := memoryPanelFixture(t, s)
	a.StrContains(c.View().Content, "Pending: 1")
	runTreeTestCmd(c, treeKey(c, 'P'))
	treeKey(c, tea.KeyEnter)
	a.StrContains(c.View().Content, "No change (identical bytes)")
	a.Eq("", c.viewing())
	a.Eq(0, c.railCols())
	c.Update(tea.PasteMsg{Content: "secret proposal"})
	a.Eq("", c.ta.Value())
	treeKey(c, 'a')
	a.Nil(s.approve, "the action key asks; it does not commit")
	s.approveErr = rpcreason.Attach(connect.NewError(connect.CodeFailedPrecondition, errors.New("private pending text")), protocol.ErrMemoryStaleReview)
	second := memoryProposal("first", 4, "é\r\n", "")
	second.PendingDelete = true
	s.pending = []*pb.PendingMemory{second}
	runTreeTestCmd(c, treeKey(c, 'y'))
	a.Eq(first.GetId(), s.approve.GetId())
	a.Eq(int64(3), s.approve.GetExpectReviewGeneration())
	a.Eq(first.GetLiveSha256(), s.approve.GetExpectLiveSha256())
	a.Eq(first.GetPendingSha256(), s.approve.GetExpectPendingSha256())
	a.StrContains(c.View().Content, "decide again")
	a.False(strings.Contains(c.View().Content, "private pending text"))
	a.Nil(treeKey(c, 'y'), "must reopen the refreshed proposal")
	treeKey(c, tea.KeyEnter)
	a.StrContains(c.View().Content, "live text struck out")
	a.StrContains(c.View().Content, "\x1b[9m")
	treeKey(c, 'x')
	runTreeTestCmd(c, treeKey(c, 'y'))
	a.Eq(int64(4), s.reject.GetExpectReviewGeneration())
	a.Eq(second.GetLiveSha256(), s.reject.GetExpectLiveSha256())
	a.Eq(second.GetPendingSha256(), s.reject.GetExpectPendingSha256())
	a.StrContains(c.View().Content, "No pending changes")
	a.Eq(4, s.listCalls, "explicit open, review open, stale and resolve")
}

func TestMemoryReviewRefreshDiscardsDelayedListAndLockedSaveRetainsDraft(t *testing.T) {
	a := assert.NewAborting(t)
	s := &memoryPanelControl{}
	c := memoryPanelFixture(t, s)
	s.pending = []*pb.PendingMemory{memoryProposal("late", 2, "a", "b")}
	late := treeKey(c, 'r')().(tea.BatchMsg)[1]()
	s.pending = nil
	runTreeTestCmd(c, treeKey(c, 'P'))
	c.Update(late)
	a.StrContains(c.View().Content, "No pending changes")
	treeKey(c, tea.KeyEscape)
	edit := treeEdit{base: &pb.MemoryRow{Id: "row", Version: 5, Path: "user.auto-load", Name: "rule"}, body: "draft content"}
	runTreeTestCmd(c, c.saveTreeEdit(edit))
	a.Eq("draft content", c.treeDraft.edit.body)
	a.Nil(c.treeDraft.fresh, "pending lock is not a version conflict or rebase offer")
	a.Eq(int64(5), s.save.GetExpectVersion())
	a.StrContains(c.View().Content, "draft retained")
	a.False(strings.Contains(c.View().Content, "private pending text"))
}

func TestMemoryLifecycleUnavailableIsNotEmpty(t *testing.T) {
	a := assert.NewAborting(t)
	for _, code := range []connect.Code{connect.CodePermissionDenied, connect.CodeUnauthenticated, connect.CodeUnimplemented, connect.CodeUnavailable} {
		err := connect.NewError(code, errors.New("opaque"))
		s := &memoryPanelControl{pendingErr: err, trashErr: err}
		c := memoryPanelFixture(t, s)
		a.StrContains(c.View().Content, "Pending: unavailable")
		runTreeTestCmd(c, treeKey(c, 'P'))
		help := "named owner"
		switch code {
		case connect.CodeUnimplemented:
			help = "upgrade the daemon"
		case connect.CodeUnavailable:
			help = "daemon may be offline or lack this feature"
		}
		a.StrContains(c.View().Content, help)
		a.False(strings.Contains(c.View().Content, "No pending changes"))
		treeKey(c, tea.KeyEscape)
		runTreeTestCmd(c, treeKey(c, 'S'))
		a.StrContains(c.View().Content, help)
		a.False(strings.Contains(c.View().Content, "Trash is empty"))
	}
	c := memoryPanelFixture(t, &memoryPanelControl{})
	runTreeTestCmd(c, treeKey(c, 'S'))
	a.StrContains(c.View().Content, "Trash is empty")
}

func TestMemoryLifecycleTrashSelectionAndRestoreConflict(t *testing.T) {
	a := assert.NewAborting(t)
	s := &memoryPanelControl{trash: []*pb.MemoryTrashEntry{{Id: "one", Path: "user", Name: "before", BatchId: "batch", MoveTombstone: true}, {Id: "two", Path: "user", Name: "other", BatchId: "batch"}}, restoreResult: &pb.RestoreMemoryResponse{Conflicts: []*pb.MemoryConflict{{Kind: pb.MemoryConflictKind_MEMORY_CONFLICT_KIND_OCCUPIED, Path: "user", Name: "before"}}}}
	c := memoryPanelFixture(t, s)
	runTreeTestCmd(c, treeKey(c, 'S'))
	a.StrContains(c.View().Content, "move source")
	runTreeTestCmd(c, treeKey(c, tea.KeyEnter))
	a.Eq("batch", s.trashRequests[1].GetBatchId())
	treeKey(c, tea.KeySpace)
	treeKey(c, 'R')
	a.Len(s.restores, 0)
	cmd := treeKey(c, 'y')
	a.Len(c.tree.panel.trash, 2, "no optimistic row deletion")
	runTreeTestCmd(c, cmd)
	a.EqDeep([]string{"one"}, s.restores[0].GetSelectedIds())
	a.Eq("batch", s.restores[0].GetBatchId())
	a.StrContains(c.View().Content, "occupied: user/before")
	a.Len(c.tree.panel.trash, 2, "atomic refusal leaves rows and marks")
	treeKey(c, 'a')
	c.treePrompt.input.SetValue("user.auto-load/new")
	treeKey(c, tea.KeyEnter)
	runTreeTestCmd(c, treeKey(c, 'y'))
	a.Eq("one", s.restores[1].GetId())
	a.Eq("user.auto-load", s.restores[1].GetRestoreAsPath())
	a.Eq("new", s.restores[1].GetRestoreAsName())
	treeKey(c, tea.KeySpace) // Clear selection, then choose entire batch.
	treeKey(c, 'R')
	runTreeTestCmd(c, treeKey(c, 'y'))
	a.Eq("batch", s.restores[2].GetBatchId())
	a.Len(s.restores[2].GetSelectedIds(), 0)
	treeKey(c, 's')
	s.restoreResult = &pb.RestoreMemoryResponse{Restored: 1}
	s.trash = nil
	cmd = treeKey(c, 'y')
	a.Len(c.tree.panel.trash, 2)
	runTreeTestCmd(c, cmd)
	a.Eq("one", s.restores[3].GetId())
	a.Len(c.tree.panel.trash, 0)
}

func TestMemoryLifecycleRestoreReloadsTrashAndLiveIDs(t *testing.T) {
	for _, as := range []bool{false, true} {
		name := "in place"
		if as {
			name = "restore as"
		}
		t.Run(name, func(t *testing.T) {
			a := assert.NewAborting(t)
			const sourceID = "tombstone-id"
			original := &pb.MemoryTrashEntry{Id: sourceID, Path: "user", Name: "original", BatchId: "batch"}
			s := &memoryPanelControl{
				trash:         []*pb.MemoryTrashEntry{original},
				restoreResult: &pb.RestoreMemoryResponse{Restored: 1, BatchId: "batch"},
			}
			c := memoryPanelFixture(t, s)
			runTreeTestCmd(c, treeKey(c, 'S'))
			runTreeTestCmd(c, treeKey(c, tea.KeyEnter))
			live := &pb.MemoryRow{Id: sourceID, Path: "user", Name: "original"}
			if as {
				treeKey(c, 'a')
				c.treePrompt.input.SetValue("user/different")
				treeKey(c, tea.KeyEnter)
				live.Id, live.Name = "new-live-id", "different"
			} else {
				treeKey(c, 's')
			}
			cmd := treeKey(c, 'y')
			a.Len(c.tree.panel.trash, 1, "do not remove rows before the receipt")
			s.paths = []*pb.MemoryPath{{Path: "user", Memories: 1}}
			s.rows = []*pb.MemoryRow{live}
			// The list contract excludes the original tombstone once consumed,
			// even if restore-as kept that row in storage for audit.
			s.trash = nil
			s.trashErr = connect.NewError(connect.CodeUnavailable, errors.New("offline after commit"))
			runTreeTestCmd(c, cmd)
			a.Len(s.trashRequests, 3, "after success reload the same batch from page one")
			a.Eq("batch", s.trashRequests[2].GetBatchId())
			a.Eq("", s.trashRequests[2].GetPageToken())
			a.Eq(sourceID, s.restores[0].GetId())
			a.StrContains(c.View().Content, "Restored 1 memories")
			a.StrContains(c.View().Content, "Trash list unavailable")
			a.False(strings.Contains(c.View().Content, "Trash is empty"))
			a.False(strings.Contains(c.View().Content, "user/original"))
			for _, key := range []rune{'s', 'a', 'R', 'y'} {
				a.Nil(treeKey(c, key), "do not offer targets from a failed relist")
			}
			s.trashErr = nil
			runTreeTestCmd(c, treeKey(c, 'r'))
			a.StrContains(c.View().Content, "Trash is empty")
			a.Nil(treeKey(c, 's'), "the consumed tombstone is not a restore target")
			a.Len(s.restores, 1)
			runTreeTestCmd(c, treeKey(c, tea.KeyEscape))
			treeKey(c, tea.KeyEscape)
			a.Eq("user", c.tree.current().path, "live tree was reloaded independently")
			runTreeTestCmd(c, treeKey(c, 'l'))
			a.EqDeep([]string{live.GetId()}, treeMemoryIDs(c.tree), "render the ID returned by the live snapshot, not the restore target")
		})
	}
}

func TestMemoryLifecycleRenderDoesNotInstallDelayedMode(t *testing.T) {
	a := assert.NewAborting(t)
	s := &memoryPanelControl{}
	c := memoryPanelFixture(t, s)
	old := treeKey(c, 'B')()
	runTreeTestCmd(c, treeKey(c, 'p'))
	c.Update(old)
	a.Eq(false, s.previews[0].GetIncludePending())
	a.Eq(true, s.previews[1].GetIncludePending())
	a.StrContains(c.View().Content, "Prospective approval (preview only)")
	a.StrContains(c.View().Content, "4 / 8 B")
	a.StrContains(c.View().Content, "新")
	a.False(strings.Contains(c.View().Content, "猫"))
	runTreeTestCmd(c, treeKey(c, 'c'))
	runTreeTestCmd(c, treeKey(c, 'c'))
	a.NotNil(s.previews[3].GetPreviewProfile().GetToolSubset())
	a.Len(s.previews[3].GetPreviewProfile().GetToolSubset().GetNames(), 0)
	a.Len(s.previewProbes, 3)
	a.StrContains(c.View().Content, "child (no tools)")
	a.NotStrContains(c.View().Content, "probe body must never be displayed")
}

func TestMemoryLifecycleRenderRefusesUnacknowledgedPreview(t *testing.T) {
	for _, name := range []string{"selector-refused", "selector-ignored", "render-unacknowledged"} {
		t.Run(name, func(t *testing.T) {
			a := assert.NewCollecting(t)
			s := &memoryPanelControl{previewSupport: name}
			c := memoryPanelFixture(t, s)
			runTreeTestCmd(c, treeKey(c, 'B'))
			a.StrContains(c.View().Content, "Published only | interactive")
			a.StrContains(c.View().Content, "legacy live body", "ordinary preview still works")
			refusal := "Could not verify advanced memory preview support"
			if name == "render-unacknowledged" {
				refusal = "The daemon did not acknowledge the advanced memory preview"
			}
			assertRefused := func() {
				view := c.View().Content
				a.StrContains(view, refusal)
				for _, falsePreview := range []string{"Prospective approval (preview only)", "Published only | child", "child (no tools)", "legacy live body", "probe body"} {
					a.NotStrContains(view, falsePreview)
				}
				a.Nil(treeKey(c, 'y'), "a preview refusal cannot arm a decision")
			}
			runTreeTestCmd(c, treeKey(c, 'p'))
			assertRefused()
			runTreeTestCmd(c, treeKey(c, 'p'))
			a.StrContains(c.View().Content, "legacy live body", "can return to published interactive mode")
			runTreeTestCmd(c, treeKey(c, 'c'))
			assertRefused()
			runTreeTestCmd(c, treeKey(c, 'c'))
			assertRefused()
			a.Eq(0, s.decideCalls, "preview failures must never trigger a review mutation")
			a.Len(s.previewProbes, 3)
			for _, probe := range s.previewProbes {
				a.Eq("auto-load", probe.GetSection())
				a.False(probe.GetIncludePending())
				a.Nil(probe.GetPreviewProfile())
				a.Nil(probe.GetFacts())
			}
			if name == "render-unacknowledged" {
				a.Len(s.previews, 5)
			} else {
				a.Len(s.previews, 2, "do not send advanced requests without a verified probe")
			}
		})
	}
}

func TestMemoryLifecycleRenderCandidateLine(t *testing.T) {
	a := assert.NewAborting(t)
	p := &memoryPanel{render: &pb.RenderMemoryResponse{Candidates: []*pb.MemoryProjectCandidate{
		{Rule: "remote", Slug: "alpha", Detail: "matched org/repo"},
	}}}
	a.StrContains(strings.Join(memoryRenderLines(p, 100), "\n"), "remote: alpha; matched org/repo")
}

func TestMemoryLifecycleIdentityReplacesAndRetainsRejectedInput(t *testing.T) {
	a := assert.NewAborting(t)
	s := &memoryPanelControl{treeTestControl: treeTestControl{paths: []*pb.MemoryPath{{Path: "projects"}, {Path: "projects.alpha"}}}}
	c := memoryPanelFixture(t, s)
	runTreeTestCmd(c, treeKey(c, 'l'))
	treeKey(c, 'j')
	runTreeTestCmd(c, treeKey(c, 'I'))
	a.StrContains(c.treePrompt.content.Value(), "org/old")
	draft := `{"dirs":[],"remotes":["org/new"]}`
	c.treePrompt.content.SetValue(draft)
	submit := func() { _, cmd := c.Update(tea.KeyPressMsg{Code: 's', Mod: tea.ModCtrl}); runTreeTestCmd(c, cmd) }
	s.identityErr = connect.NewError(connect.CodeInvalidArgument, errors.New("private URL"))
	submit()
	a.Eq("alpha", s.identity.GetSlug())
	a.Len(s.identity.GetDirs(), 0)
	a.EqDeep([]string{"org/new"}, s.identity.GetRemotes())
	a.Eq(draft, c.treePrompt.content.Value())
	a.StrContains(c.View().Content, "check the slug")
	a.StrContains(strings.Join(strings.Fields(c.View().Content), " "), "may already be assigned to another project")
	a.False(strings.Contains(c.View().Content, "private URL"))
	s.identityErr = nil
	submit()
	a.StrContains(c.View().Content, "Identity replaced")
}

func TestMemoryLifecycleMovePreviewAndInverse(t *testing.T) {
	a := assert.NewAborting(t)
	s := &memoryPanelControl{treeTestControl: treeTestControl{paths: []*pb.MemoryPath{{Path: "projects"}, {Path: "projects.alpha", Memories: 2, Tasks: 3}, {Path: "projects.alpha.unloaded", Memories: 6, Tasks: 7}}}, moveResult: &pb.MoveMemoryTreeResponse{ActualCount: new(int64(0))}}
	c := memoryPanelFixture(t, s)
	runTreeTestCmd(c, treeKey(c, 'l'))
	treeKey(c, 'j')
	preview := func() { treeKey(c, 'M'); c.treePrompt.input.SetValue("projects.beta"); treeKey(c, tea.KeyEnter) }
	preview()
	a.StrContains(strings.Join(strings.Fields(c.View().Content), " "), "(2 memories + 3 tasks): partial estimate.")
	a.StrContains(c.View().Content, "Partial, unverified client estimate")
	a.StrContains(c.View().Content, "task-only ledgers")
	a.StrContains(strings.Join(strings.Fields(c.View().Content), " "), "not a daemon dry-run")
	a.StrContains(strings.Join(strings.Fields(c.View().Content), " "), "Live agents using the old slug can recreate it and split ledgers")
	a.False(strings.Contains(c.View().Content, "old slug is in use"), "daemon advisory only after commit")
	a.Len(s.moves, 0)
	a.Nil(treeKey(c, 'y'), "a bare yes cannot select the incomplete estimate")
	a.Len(s.moves, 0)
	treeKey(c, tea.KeyEscape)
	preview()
	a.Nil(treeKey(c, 'e'), "selecting the estimate only arms confirmation")
	a.StrContains(c.View().Content, "using estimate 5 as the count guard")
	a.Len(s.moves, 0)
	a.Nil(c.tree.nodes["projects.beta"], "no optimistic move during preview")
	runTreeTestCmd(c, treeKey(c, 'y'))
	a.NotNil(s.moves[0].ExpectCount)
	a.Eq(int64(5), s.moves[0].GetExpectCount())
	a.NotNil(c.tree.nodes["projects.alpha"], "count conflict keeps source intact")
	a.Nil(c.tree.nodes["projects.beta"], "count conflict installs no destination")
	a.StrContains(c.View().Content, "Count changed to 0")
	a.Nil(treeKey(c, 'y'))
	a.Len(s.moves, 1)
	a.Eq("", c.memoryMove.id)
	treeKey(c, tea.KeyEscape)
	s.moveResult = &pb.MoveMemoryTreeResponse{BatchId: "receipt", MovedMemories: 2, MovedTasks: 3, Warnings: []string{"old slug is in use"}}
	preview()
	treeKey(c, 'e')
	runTreeTestCmd(c, treeKey(c, 'y'))
	a.StrContains(c.View().Content, "old slug is in use")
	treeKey(c, tea.KeyEscape)
	treeKey(c, 'U')
	a.StrContains(c.View().Content, "projects.beta → projects.alpha")
	s.moveResult = &pb.MoveMemoryTreeResponse{Conflicts: []*pb.MemoryConflict{{Kind: pb.MemoryConflictKind_MEMORY_CONFLICT_KIND_DIVERGED, Path: "projects.beta"}}}
	cmd := treeKey(c, 'y')
	a.Eq("receipt", c.memoryMove.id)
	a.Len(s.moves, 2)
	runTreeTestCmd(c, cmd)
	a.Eq("receipt", s.moves[2].GetInverseBatchId())
	a.Eq("", s.moves[2].GetSource())
	a.Eq(int64(5), s.moves[2].GetExpectCount())
	a.StrContains(c.View().Content, "diverged: projects.beta")
	a.Eq("receipt", c.memoryMove.id, "refusal doesn't retire receipt")
}

func TestMemoryLifecycleMovePartialSnapshotOmitsTaskOnlyLedger(t *testing.T) {
	a := assert.NewAborting(t)
	const source = "projects.alpha"
	const dest = "projects.beta"
	const ledger = source + ".tasks-only"
	s := &memoryPanelControl{treeTestControl: treeTestControl{paths: []*pb.MemoryPath{
		{Path: "projects"}, {Path: source, Memories: 1},
	}}}
	c := memoryPanelFixture(t, s)
	runTreeTestCmd(c, treeKey(c, 'l'))
	treeKey(c, 'j')
	a.Eq(source, c.tree.current().path)
	a.Nil(c.tree.nodes[ledger], "task-only descendant is not loaded")
	treeKey(c, 'M')
	c.treePrompt.input.SetValue(dest)
	treeKey(c, tea.KeyEnter)
	view := strings.Join(strings.Fields(c.View().Content), " ")
	a.StrContains(view, "Partial, unverified client estimate")
	a.StrContains(view, "unloaded rows (including task-only ledgers) may be missing; counts may be stale")
	a.StrContains(view, "1 memories + 0 tasks")
	a.Nil(treeKey(c, 'e'))
	a.Len(s.moves, 0, "opting into the CAS estimate is not confirmation")

	// A task-only ledger is now present on the daemon. The loaded snapshot
	// and the operator's chosen guard have not observed it.
	s.paths = append(s.paths, &pb.MemoryPath{Path: ledger, Tasks: 4})
	s.moveResult = &pb.MoveMemoryTreeResponse{ActualCount: new(int64(1 + s.paths[len(s.paths)-1].GetTasks()))}
	cmd := treeKey(c, 'y')
	a.NotNil(cmd)
	a.Len(s.moves, 0)
	a.Nil(c.tree.nodes[dest])
	runTreeTestCmd(c, cmd)
	a.Len(s.moves, 1)
	a.NotNil(s.moves[0].ExpectCount)
	a.Eq(int64(1), s.moves[0].GetExpectCount(), "send the opted-in snapshot, not a fabricated current count")
	a.StrContains(c.View().Content, "Count changed to 5; nothing moved")
	a.NotNil(c.tree.nodes[source])
	a.Nil(c.tree.nodes[dest])
	a.Eq("", c.memoryMove.id)
	a.Nil(treeKey(c, 'y'))
	a.Len(s.moves, 1, "server mismatch never automatically retries or re-arms")
}

func TestMemoryReviewEscapesNonPrintingText(t *testing.T) {
	a := assert.NewAborting(t)
	payload := "foo\t\nbar\U000E0041\u202e\x1b[8m\r\u200b\u0085\x00\u2066\ufeff⟨CR⟩"
	s := &memoryPanelControl{
		pending:         []*pb.PendingMemory{memoryProposal("hidden", 1, "foo", payload), memoryProposal("newline", 2, "foo\r\n", "foo\n")},
		prospectiveText: payload,
	}
	c := memoryPanelFixture(t, s)
	assertVisible := func(view, label string) {
		for _, escape := range []string{"⟨U+E0041⟩", "⟨U+202E⟩", "⟨ESC⟩[8m", "⟨CR⟩", "⟨U+200B⟩", "⟨U+0085⟩", "⟨U+0000⟩", "⟨U+2066⟩", "⟨U+FEFF⟩", "⟨U+27E8⟩CR⟩"} {
			a.StrContains(view, escape)
		}
		for _, ordinary := range []string{"⟨TAB⟩", "⟨LF⟩"} {
			a.NotStrContains(view, ordinary, "ordinary layout is displayed, not marked")
		}
		a.StrContains(view, label+" contains 9 non-printing characters")
		for _, hidden := range []rune{'\U000E0041', '\u202e', '\r', '\u200b', '\u0085', '\x00', '\u2066', '\ufeff'} {
			a.False(strings.ContainsRune(view, hidden), fmt.Sprintf("no raw U+%04X", hidden))
		}
		a.False(strings.Contains(view, "\x1b[8m"), "stored ESC must not conceal the terminal")
	}
	runTreeTestCmd(c, treeKey(c, 'P'))
	treeKey(c, tea.KeyEnter)
	assertVisible(c.View().Content, "Proposed text")
	treeKey(c, tea.KeyEscape)
	treeKey(c, 'j')
	treeKey(c, tea.KeyEnter)
	a.StrContains(c.View().Content, "− foo⟨CR⟩")
	a.StrContains(c.View().Content, "+ foo")
	a.StrContains(c.View().Content, "\nLive text contains 1 non-printing character\n")
	a.False(strings.Contains(c.View().Content, "Proposed text contains"), "ordinary LF does not warn")
	treeKey(c, tea.KeyEscape)
	treeKey(c, tea.KeyEscape)
	runTreeTestCmd(c, treeKey(c, 'B'))
	runTreeTestCmd(c, treeKey(c, 'p'))
	assertVisible(c.View().Content, "Rendered text")
}

func TestMemoryReviewRejectsMismatchedDigestsBeforeArming(t *testing.T) {
	for _, live := range []bool{false, true} {
		name := "proposed"
		if live {
			name = "live"
		}
		t.Run(name, func(t *testing.T) {
			a := assert.NewAborting(t)
			item := memoryProposal("bad", 1, "body\r\n", "proposal\r\n")
			if live {
				item.LiveBody = "body\n"
			} else {
				item.PendingBody = "proposal\n"
			}
			s := &memoryPanelControl{pending: []*pb.PendingMemory{item}}
			c := memoryPanelFixture(t, s)
			runTreeTestCmd(c, treeKey(c, 'P'))
			treeKey(c, tea.KeyEnter)
			for _, decision := range []rune{'a', 'x'} {
				a.Nil(treeKey(c, decision))
				a.Nil(c.tree.panel.commit)
				a.StrContains(c.View().Content, "proof does not match its text; refresh")
				a.Nil(treeKey(c, 'y'))
			}
			a.Nil(s.approve)
			a.Nil(s.reject)
		})
	}
}

func TestMemoryReviewNonStaleErrorRefreshesWithoutRetry(t *testing.T) {
	for _, tc := range []struct {
		name        string
		key         rune
		err         error
		want        string
		refreshTree bool
	}{
		{"approve_deadline", 'a', connect.NewError(connect.CodeDeadlineExceeded, errors.New("private proposal")), "outcome unknown (deadline_exceeded)", true},
		{"reject_unavailable", 'x', connect.NewError(connect.CodeUnavailable, errors.New("private proposal")), "outcome unknown (unavailable)", true},
		{"reject_transport", 'x', errors.New("private proposal: connection reset"), "outcome unknown (unknown)", true},
		{"approve_refused", 'a', connect.NewError(connect.CodePermissionDenied, errors.New("private proposal")), "requires the named owner", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := assert.NewAborting(t)
			item := memoryProposal("one", 2, "body", "proposal")
			s := &memoryPanelControl{pending: []*pb.PendingMemory{item}, approveErr: tc.err, rejectErr: tc.err}
			c := memoryPanelFixture(t, s)
			runTreeTestCmd(c, treeKey(c, 'P'))
			treeKey(c, tea.KeyEnter)
			treeKey(c, tc.key)
			cmd := treeKey(c, 'y')
			readsBefore := len(s.pathCalls)
			// The next live snapshot can differ even though the write receipt was lost.
			s.paths = []*pb.MemoryPath{{Path: "user", Memories: 1}}
			a.Nil(c.tree.nodes["user"])
			runTreeTestCmd(c, cmd)
			a.Eq(tc.key == 'a', s.approve != nil)
			a.Eq(tc.key == 'x', s.reject != nil)
			a.Eq(3, s.listCalls)
			a.Nil(c.tree.panel.pendingDetail)
			view := strings.Join(strings.Fields(c.View().Content), " ")
			a.StrContains(view, tc.want)
			a.StrContains(strings.ToLower(view), "check the refreshed")
			a.False(strings.Contains(view, "private proposal"))
			a.False(strings.Contains(view, "rolled back"))
			a.Nil(treeKey(c, 'y'))
			a.Eq(3, s.listCalls)
			a.Eq(1, s.decideCalls)
			if tc.refreshTree {
				a.Len(s.pathCalls, readsBefore+1)
				a.NotNil(c.tree.nodes["user"])
			} else {
				a.Len(s.pathCalls, readsBefore)
			}
		})
	}
}

func TestMemoryVisibleTextKeepsOrdinaryLayout(t *testing.T) {
	a := assert.NewAborting(t)
	visible, count := memoryVisibleText("a\tb\n\nc\r\n")
	a.Eq("a b\n\nc⟨CR⟩\n", visible, "TAB is a space, LF a real break, CR still marked")
	a.Eq(1, count, "only the CR is non-printing")
	a.EqDeep([]string{"a b", "", "c⟨CR⟩"}, memoryWrapEscaped(strings.TrimSuffix(visible, "\n"), 40),
		"intentional blank lines survive and no phantom row follows the final LF")
}

func TestMemoryReviewSelectedRowIsHighlighted(t *testing.T) {
	a := assert.NewAborting(t)
	s := &memoryPanelControl{pending: []*pb.PendingMemory{memoryProposal("first", 1, "a", "b"), memoryProposal("second", 1, "c", "d")}}
	c := memoryPanelFixture(t, s)
	runTreeTestCmd(c, treeKey(c, 'P'))
	row := func(id string) string {
		for _, line := range strings.Split(c.View().Content, "\n") {
			if strings.Contains(ansi.Strip(line), "user.auto-load/"+id) {
				return line
			}
		}
		t.Fatalf("row for %s is not on screen", id)
		return ""
	}
	selected, other := row("first"), row("second")
	a.StrContains(selected, "\x1b[", "the cursor row carries a style, not a bare marker")
	a.StrContains(ansi.Strip(selected), "> user.auto-load/first")
	a.NotStrContains(other, "\x1b[", "an unselected row is plain")
	a.StrContains(ansi.Strip(other), "  user.auto-load/second")
	treeKey(c, tea.KeyDown)
	a.StrContains(row("second"), "\x1b[", "the highlight follows the cursor")
	a.NotStrContains(row("first"), "\x1b[")
}

func TestMemoryReviewPendingPagesOnMovement(t *testing.T) {
	a := assert.NewAborting(t)
	s := &memoryPanelControl{pendingPages: map[string]*pb.ListPendingMemoriesResponse{
		"":    {Pending: []*pb.PendingMemory{memoryProposal("one", 1, "", "first")}, NextPageToken: "two"},
		"two": {Pending: []*pb.PendingMemory{memoryProposal("two", 1, "", "second")}},
	}}
	c := memoryPanelFixture(t, s)
	a.StrContains(c.View().Content, "Pending: 1+")
	runTreeTestCmd(c, treeKey(c, 'P'))
	a.EqDeep([]string{"", ""}, s.pendingTokens)
	more := treeKey(c, tea.KeyDown)
	a.NotNil(more)
	a.Nil(treeKey(c, tea.KeyDown), "edge motion while busy does not stack a second page")
	runTreeTestCmd(c, more)
	a.StrContains(c.View().Content, "Pending: 2")
	a.False(strings.Contains(c.View().Content, "Pending: 2+"))
	a.EqDeep([]string{"", "", "two"}, s.pendingTokens)
	treeKey(c, tea.KeyDown)
	a.Nil(treeKey(c, tea.KeyDown), "terminal page never fetches")
	treeKey(c, tea.KeyEnter)
	a.StrContains(c.View().Content, "second")
}

func TestMemoryLifecycleAmbiguousMoveRefreshesWithoutRetry(t *testing.T) {
	a := assert.NewAborting(t)
	s := &memoryPanelControl{treeTestControl: treeTestControl{paths: []*pb.MemoryPath{{Path: "alpha", Memories: 1}}}, moveErr: connect.NewError(connect.CodeDeadlineExceeded, errors.New("private diagnostic"))}
	c := memoryPanelFixture(t, s)
	treeKey(c, 'M')
	c.treePrompt.input.SetValue("beta")
	treeKey(c, tea.KeyEnter)
	treeKey(c, 'e')
	cmd := treeKey(c, 'y')
	a.Len(s.pathCalls, 1)
	a.Len(s.moves, 0)
	a.Nil(c.tree.nodes["beta"])
	// The server committed but the receipt was lost. Only the new snapshot can tell.
	s.paths = []*pb.MemoryPath{{Path: "beta", Memories: 1}}
	runTreeTestCmd(c, cmd)
	a.StrContains(c.View().Content, "Move outcome unknown (deadline_exceeded); it may have committed")
	a.False(strings.Contains(c.View().Content, "private diagnostic"))
	a.Len(s.pathCalls, 2)
	a.NotNil(c.tree.nodes["beta"])
	a.Eq("", c.memoryMove.id)
	a.Nil(treeKey(c, 'y'))
	a.Len(s.moves, 1)
}

func TestMemoryLifecycleAmbiguousInverseRetiresReceipt(t *testing.T) {
	a := assert.NewAborting(t)
	s := &memoryPanelControl{
		treeTestControl: treeTestControl{paths: []*pb.MemoryPath{{Path: "alpha", Memories: 1}}},
		moveResult:      &pb.MoveMemoryTreeResponse{BatchId: "forward", MovedMemories: 1},
	}
	c := memoryPanelFixture(t, s)
	treeKey(c, 'M')
	c.treePrompt.input.SetValue("beta")
	treeKey(c, tea.KeyEnter)
	treeKey(c, 'e')
	s.paths = []*pb.MemoryPath{{Path: "beta", Memories: 1}}
	runTreeTestCmd(c, treeKey(c, 'y'))
	a.Eq("forward", c.memoryMove.id)
	treeKey(c, tea.KeyEscape)
	treeKey(c, 'U')
	a.Len(s.moves, 1, "U only arms the inverse")
	s.moveErr = connect.NewError(connect.CodeDeadlineExceeded, errors.New("lost inverse receipt"))
	s.paths = []*pb.MemoryPath{{Path: "alpha", Memories: 1}}
	runTreeTestCmd(c, treeKey(c, 'y'))
	a.Len(s.moves, 2)
	a.Eq("forward", s.moves[1].GetInverseBatchId())
	a.Eq(true, s.moves[1].GetLiftCaps())
	a.StrContains(c.View().Content, "Move outcome unknown (deadline_exceeded)")
	a.Eq("", c.memoryMove.id)
	a.NotNil(c.tree.nodes["alpha"], "refresh installs the post-inverse snapshot")
	treeKey(c, tea.KeyEscape)
	a.Nil(treeKey(c, 'U'))
	a.Nil(c.tree.panel, "U must not re-arm an ambiguous inverse")
	a.Nil(treeKey(c, 'y'))
	a.Len(s.moves, 2)
}

func TestMemoryLifecycleErrorReasonsAreSafeAndDistinct(t *testing.T) {
	a := assert.NewAborting(t)
	for _, tc := range []struct {
		reason  string
		code    connect.Code
		want    string
		unknown bool
	}{
		{protocol.ErrMemoryLifecycleConflict, connect.CodeFailedPrecondition, "memory state conflicts", false},
		{protocol.ErrMemoryPendingLocked, connect.CodeFailedPrecondition, "resolve the pending change", false},
		{memoryWriteTimeoutReason, connect.CodeUnavailable, "rolled back; nothing changed", false},
		{"", connect.CodeUnavailable, "daemon may be offline or lack this feature", true},
		{"", connect.CodeUnknown, "returned an unknown error", true},
	} {
		err := connect.NewError(tc.code, errors.New("private diagnostic"))
		if tc.reason != "" {
			err = rpcreason.Attach(err, tc.reason)
		}
		a.StrContains(memoryPanelError("Request", err), tc.want)
		a.False(strings.Contains(memoryPanelError("Request", err), "private diagnostic"))
		a.Eq(tc.unknown, memoryWriteOutcomeUnknown(err))
	}
}
