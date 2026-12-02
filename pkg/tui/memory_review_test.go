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
	"github.com/multigres/testkit/assert"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/rpcreason"
)

type memoryPanelControl struct {
	treeTestControl
	pending               []*pb.PendingMemory
	pendingErr, decideErr error
	listCalls             int
	approve               *pb.ApproveMemoryRequest
	reject                *pb.RejectMemoryRequest
	save                  *pb.PutMemoryRequest
	trash                 []*pb.MemoryTrashEntry
	trashErr              error
	trashRequests         []*pb.ListMemoryTrashRequest
	restores              []*pb.RestoreMemoryRequest
	restoreResult         *pb.RestoreMemoryResponse
	moves                 []*pb.MoveMemoryTreeRequest
	moveResult            *pb.MoveMemoryTreeResponse
	previews              []*pb.RenderMemoryRequest
	identity              *pb.PutProjectIdentityRequest
	identityErr           error
}

func (s *memoryPanelControl) ListPendingMemories(context.Context, *connect.Request[pb.ListPendingMemoriesRequest]) (*connect.Response[pb.ListPendingMemoriesResponse], error) {
	s.listCalls++
	if s.pendingErr != nil {
		return nil, s.pendingErr
	}
	return connect.NewResponse(&pb.ListPendingMemoriesResponse{Pending: s.pending}), nil
}
func (s *memoryPanelControl) ApproveMemory(_ context.Context, r *connect.Request[pb.ApproveMemoryRequest]) (*connect.Response[pb.ApproveMemoryResponse], error) {
	s.approve = r.Msg
	if s.decideErr != nil {
		return nil, s.decideErr
	}
	s.pending = nil
	return connect.NewResponse(&pb.ApproveMemoryResponse{}), nil
}
func (s *memoryPanelControl) RejectMemory(_ context.Context, r *connect.Request[pb.RejectMemoryRequest]) (*connect.Response[pb.RejectMemoryResponse], error) {
	s.reject = r.Msg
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
	return connect.NewResponse(s.moveResult), nil
}
func (s *memoryPanelControl) RenderMemory(_ context.Context, r *connect.Request[pb.RenderMemoryRequest]) (*connect.Response[pb.RenderMemoryResponse], error) {
	s.previews = append(s.previews, r.Msg)
	text := "猫\n"
	if r.Msg.IncludePending {
		text = "新\n"
	}
	return connect.NewResponse(&pb.RenderMemoryResponse{Text: text, Stats: &pb.MemoryRenderStats{TotalBytes: int64(len(text)), BudgetBytes: 8}}), nil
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
	s.decideErr = rpcreason.Attach(connect.NewError(connect.CodeFailedPrecondition, errors.New("private pending text")), protocol.ErrMemoryStaleReview)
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
	for _, code := range []connect.Code{connect.CodePermissionDenied, connect.CodeUnauthenticated, connect.CodeUnimplemented} {
		err := connect.NewError(code, errors.New("opaque"))
		s := &memoryPanelControl{pendingErr: err, trashErr: err}
		c := memoryPanelFixture(t, s)
		a.StrContains(c.View().Content, "Pending: unavailable")
		runTreeTestCmd(c, treeKey(c, 'P'))
		help := "named owner"
		if code == connect.CodeUnimplemented {
			help = "upgrade the daemon"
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
			a.StrContains(c.View().Content, "Trash list failed")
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
	a.StrContains(c.View().Content, "Prospective approval")
	a.StrContains(c.View().Content, "4 / 8 B")
	a.StrContains(c.View().Content, "新")
	a.False(strings.Contains(c.View().Content, "猫"))
	runTreeTestCmd(c, treeKey(c, 'c'))
	runTreeTestCmd(c, treeKey(c, 'c'))
	a.NotNil(s.previews[3].GetPreviewProfile().GetToolSubset())
	a.Len(s.previews[3].GetPreviewProfile().GetToolSubset().GetNames(), 0)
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
	a.StrContains(c.View().Content, "2 memories + 3 tasks")
	a.StrContains(c.View().Content, "Partial, unverified client estimate")
	a.StrContains(c.View().Content, "task-only ledgers")
	a.StrContains(strings.Join(strings.Fields(c.View().Content), " "), "not a daemon dry-run")
	a.StrContains(strings.Join(strings.Fields(c.View().Content), " "), "old slug")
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
