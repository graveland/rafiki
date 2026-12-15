// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/compactops"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/store"
	"go.graveland.dev/rafiki/pkg/tags"
	"go.graveland.dev/rafiki/pkg/users"
	"go.graveland.dev/rafiki/pkg/usersdb"
)

func tagCaller(ownerUserID, childID string) connectapi.TagCaller {
	return connectapi.TagCaller{Owner: users.Identity{UserID: ownerUserID}, ChildID: childID}
}

func (f *forkFixture) createTag(t *testing.T, caller connectapi.TagCaller, in connectapi.TagInput) tags.Tag {
	t.Helper()
	got, err := f.manager().Tag(context.Background(), caller, in)
	assert.NewAborting(t).NoError(err, "create tag %q", in.Name)
	return got
}

// lineage is one T -> P -> C tree plus a sibling of C, each with a completed
// turn in its own conversation.
type lineage struct {
	top, parent, child, sibling string
	childConv                   string
}

func (f *forkFixture) lineageTree(t *testing.T) lineage {
	t.Helper()
	l := lineage{
		top:     uniqueForkName("top"),
		parent:  uniqueForkName("parent"),
		child:   uniqueForkName("child"),
		sibling: uniqueForkName("sib"),
	}
	f.forkableChild(t, l.top, "", l.top, f.owner, 1)
	f.forkableChild(t, l.parent, l.top, l.top, f.owner, 1)
	l.childConv, _ = f.forkableChild(t, l.child, l.parent, l.top, f.owner, 1)
	f.forkableChild(t, l.sibling, l.parent, l.top, f.owner, 1)
	return l
}

// turns appends n completed turns to convID and returns the reply rows.
func (f *forkFixture) turns(t *testing.T, convID string, n int) []store.Appended {
	t.Helper()
	out := make([]store.Appended, 0, n)
	for range n {
		out = append(out, f.turn(t, convID))
	}
	return out
}

func cursorAt(n store.Appended) string { return fmt.Sprintf("m:%d", n.Ordinal) }

func TestTagNonCreatorInScopeCanForkButNotMove(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := newForkFixture(t)
	ctx := context.Background()
	l := f.lineageTree(t)
	name := uniqueForkName("shared")

	// The parent creates the tag on itself, so the tag's lineage root is the
	// parent: its child is in scope but is neither the creator nor an ancestor
	// of it.
	created := f.createTag(t, tagCaller(f.owner, l.parent), connectapi.TagInput{Name: name, ChildID: l.parent})
	node, _, err := f.ctrl.resolveFork(ctx, forkRequest(l.child, nil, name), users.Identity{UserID: f.owner})
	ck.Require().NoError(err, "an in-scope non-creator may fork from the tag")
	ck.Eq(created.NodeID, node, "the tag's node")

	refusal := fmt.Sprintf("only the tag's creator, its ancestors or a user credential may move or delete tag %q", name)
	_, err = f.manager().Tag(ctx, tagCaller(f.owner, l.child), connectapi.TagInput{
		TagID: created.TagID, ExpectNodeID: created.NodeID,
	})
	requireExactControllerError(t, err, protocol.ErrPermissionDenied, refusal)

	requireExactControllerError(t, f.manager().Untag(ctx, tagCaller(f.owner, l.child), created.TagID),
		protocol.ErrPermissionDenied, refusal)
}

func TestTagAncestorOfClosedCreatorCanMove(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := newForkFixture(t)
	ctx := context.Background()
	l := f.lineageTree(t)
	nodes := f.turns(t, l.childConv, 2)

	created := f.createTag(t, tagCaller(f.owner, l.child), connectapi.TagInput{
		Name: uniqueForkName("closed"), ChildID: l.child, Cursor: cursorAt(nodes[0]),
	})
	ck.Require().NoError(f.store.Delete(ctx, l.child), "close the creator")

	moved, err := f.manager().Tag(ctx, tagCaller(f.owner, l.parent), connectapi.TagInput{
		TagID: created.TagID, ExpectNodeID: nodes[0].ID, Cursor: cursorAt(nodes[1]),
	})
	ck.Require().NoError(err, "an ancestor of a CLOSED creator may still move the tag")
	ck.Eq(nodes[1].ID, moved.NodeID, "the tag moved")
}

func TestTagMoveWithStaleExpectedNodeFails(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := newForkFixture(t)
	ctx := context.Background()
	self := uniqueForkName("stale")
	_, nodes := f.forkableChild(t, self, "", self, f.owner, 2)
	name := uniqueForkName("stale")

	created := f.createTag(t, tagCaller(f.owner, self), connectapi.TagInput{Name: name, ChildID: self})
	ck.Eq(nodes[1].ID, created.NodeID, "the tag is on the last completed turn")

	_, err := f.manager().Tag(ctx, tagCaller(f.owner, self), connectapi.TagInput{
		TagID: created.TagID, ExpectNodeID: nodes[0].ID, Cursor: cursorAt(nodes[0]),
	})
	requireExactControllerError(t, err, protocol.ErrFailedPrecondition,
		fmt.Sprintf("tag %q points at %s, not %s; re-read it and retry", name, nodes[1].ID, nodes[0].ID))
}

func TestTagShadowingLineageBeatsTreeBeatsOwner(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := newForkFixture(t)
	ctx := context.Background()
	l := f.lineageTree(t)
	nodes := f.turns(t, l.childConv, 3)
	name := uniqueForkName("shadow")
	caller := tagCaller(f.owner, l.child)

	lineageTag := f.createTag(t, caller, connectapi.TagInput{Name: name, ChildID: l.child, Cursor: cursorAt(nodes[0])})
	treeTag := f.createTag(t, caller, connectapi.TagInput{
		Name: name, ChildID: l.child, Scope: tags.ScopeTree, Cursor: cursorAt(nodes[1]),
	})
	ownerTag := f.createTag(t, caller, connectapi.TagInput{
		Name: name, ChildID: l.child, Scope: tags.ScopeOwner, Cursor: cursorAt(nodes[2]),
	})

	for _, want := range []struct {
		drop   string
		nodeID string
		label  string
	}{
		{lineageTag.TagID, nodes[0].ID, "lineage wins"},
		{treeTag.TagID, nodes[1].ID, "tree is next"},
		{ownerTag.TagID, nodes[2].ID, "owner is last"},
	} {
		got, _, err := f.ctrl.resolveFork(ctx, forkRequest(l.child, nil, name), users.Identity{UserID: f.owner})
		ck.Require().NoError(err, want.label)
		ck.Eq(want.nodeID, got, want.label)
		ck.Require().NoError(f.manager().Untag(ctx, caller, want.drop), "untag %s", want.label)
	}
}

func TestTagTreeScopeVisibleToCousin(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := newForkFixture(t)
	ctx := context.Background()
	l := f.lineageTree(t)

	name := uniqueForkName("tree")
	created := f.createTag(t, tagCaller(f.owner, l.child), connectapi.TagInput{
		Name: name, ChildID: l.child, Scope: tags.ScopeTree,
	})
	node, _, err := f.ctrl.resolveFork(ctx, forkRequest(l.sibling, nil, name), users.Identity{UserID: f.owner})
	ck.Require().NoError(err, "a cousin in the same tree is in scope")
	ck.Eq(created.NodeID, node, "the tree tag's node")
}

func TestTagLineageScopeNotVisibleToSibling(t *testing.T) {
	f := newForkFixture(t)
	l := f.lineageTree(t)
	name := uniqueForkName("lineage")
	f.createTag(t, tagCaller(f.owner, l.child), connectapi.TagInput{Name: name, ChildID: l.child})

	_, _, err := f.ctrl.resolveFork(context.Background(), forkRequest(l.sibling, nil, name),
		users.Identity{UserID: f.owner})
	requireExactControllerError(t, err, protocol.ErrPermissionDenied,
		fmt.Sprintf("tag %q is not visible to you", name))
}

func TestTagUserWithoutParentSeesOwnerScopeOnly(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := newForkFixture(t)
	ctx := context.Background()
	self := uniqueForkName("owneronly")
	_, nodes := f.forkableChild(t, self, "", self, f.owner, 2)
	name := uniqueForkName("mine")
	user := tagCaller(f.owner, "")

	f.createTag(t, user, connectapi.TagInput{Name: name, ChildID: self, Cursor: cursorAt(nodes[0])})
	_, _, err := f.ctrl.resolveFork(ctx, forkRequest("", nil, name), users.Identity{UserID: f.owner})
	requireExactControllerError(t, err, protocol.ErrPermissionDenied,
		fmt.Sprintf("tag %q is not visible to you", name))

	ownerTag := f.createTag(t, user, connectapi.TagInput{
		Name: name, ChildID: self, Scope: tags.ScopeOwner, Cursor: cursorAt(nodes[1]),
	})
	node, _, err := f.ctrl.resolveFork(ctx, forkRequest("", nil, name), users.Identity{UserID: f.owner})
	ck.Require().NoError(err, "a user with no parent resolves the owner-scope tag")
	ck.Eq(ownerTag.NodeID, node, "the owner-scope tag's node")
}

func TestTagReplaceRefusedToChild(t *testing.T) {
	f := newForkFixture(t)
	self := uniqueForkName("replace")
	f.forkableChild(t, self, "", self, f.owner, 1)

	_, err := f.manager().Tag(context.Background(), tagCaller(f.owner, self), connectapi.TagInput{
		Name: uniqueForkName("taken"), ChildID: self, Replace: true,
	})
	requireExactControllerError(t, err, protocol.ErrPermissionDenied,
		"only a user credential may take a tag name over")
}

func TestTagCrossOwnerResolutionIsIdenticalPermissionDenied(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := newForkFixture(t)
	ctx := context.Background()
	self := uniqueForkName("crossthing")
	f.forkableChild(t, self, "", self, f.owner, 1)
	name := uniqueForkName("theirs")
	f.createTag(t, tagCaller(f.owner, ""), connectapi.TagInput{Name: name, ChildID: self, Scope: tags.ScopeOwner})

	other, _, err := usersdb.NewPostgresStore(f.pool).Create(ctx,
		users.NewUser{Username: uniqueForkName("other")})
	ck.Require().NoError(err, "create the other owner")
	unknown := uniqueForkName("nobody")

	_, _, foreignErr := f.ctrl.resolveFork(ctx, forkRequest("", nil, name), users.Identity{UserID: other.ID})
	_, _, unknownErr := f.ctrl.resolveFork(ctx, forkRequest("", nil, unknown), users.Identity{UserID: other.ID})
	// The two texts differ only in the name the caller itself supplied, so it
	// learns nothing about which tags exist: one template answers both.
	requireExactControllerError(t, foreignErr, protocol.ErrPermissionDenied,
		fmt.Sprintf("tag %q is not visible to you", name))
	requireExactControllerError(t, unknownErr, protocol.ErrPermissionDenied,
		fmt.Sprintf("tag %q is not visible to you", unknown))
}

func TestListTagsNearestFirstAndLimited(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := newForkFixture(t)
	ctx := context.Background()
	l := f.lineageTree(t)
	user := tagCaller(f.owner, "")

	atSelf := f.createTag(t, user, connectapi.TagInput{Name: uniqueForkName("a"), ChildID: l.child})
	atParent := f.createTag(t, user, connectapi.TagInput{Name: uniqueForkName("b"), ChildID: l.parent})
	atTop := f.createTag(t, user, connectapi.TagInput{Name: uniqueForkName("c"), ChildID: l.top})
	atTree := f.createTag(t, user, connectapi.TagInput{
		Name: uniqueForkName("d"), ChildID: l.top, Scope: tags.ScopeTree,
	})
	atOwner := f.createTag(t, user, connectapi.TagInput{
		Name: uniqueForkName("e"), ChildID: l.top, Scope: tags.ScopeOwner,
	})

	all, err := f.manager().ListTags(ctx, tagCaller(f.owner, l.child), "", 500, "")
	ck.Require().NoError(err, "list")
	ck.EqDeep([]string{atSelf.TagID, atParent.TagID, atTop.TagID, atTree.TagID, atOwner.TagID},
		tagIDs(all), "lineage nearest first, then tree, then owner")

	limited, err := f.manager().ListTags(ctx, tagCaller(f.owner, l.child), "", 2, "")
	ck.Require().NoError(err, "list with a limit")
	ck.EqDeep([]string{atSelf.TagID, atParent.TagID}, tagIDs(limited), "the limit keeps the nearest")
}

// An untag tombstones the tag's live row, so a history read must not go
// through the live-only lookup: the tombstone is part of the audit trail.
func TestListTagsReadsAnUntaggedTagsHistory(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := newForkFixture(t)
	ctx := context.Background()
	l := f.lineageTree(t)
	caller := tagCaller(f.owner, l.child)

	created := f.createTag(t, caller, connectapi.TagInput{Name: uniqueForkName("history"), ChildID: l.child})
	ck.Require().NoError(f.manager().Untag(ctx, caller, created.TagID), "untag")

	hist, err := f.manager().ListTags(ctx, caller, "", 0, created.TagID)
	ck.Require().NoError(err, "an untagged tag's history is still readable")
	ck.Require().Eq(1, len(hist), "one version")
	ck.Eq(created.TagID, hist[0].TagID, "the same tag id")
	ck.Eq(created.NodeID, hist[0].NodeID, "the node it named")
	ck.NotNil(hist[0].DeletedAt, "the tombstone is part of the history")
}

// A move appends a row and supersedes the one it replaces, so a history read
// lists every version of the tag, oldest first, live row included.
func TestListTagsReadsEveryVersionOfAMovedTag(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := newForkFixture(t)
	ctx := context.Background()
	l := f.lineageTree(t)
	nodes := f.turns(t, l.childConv, 2)
	caller := tagCaller(f.owner, l.child)

	created := f.createTag(t, caller, connectapi.TagInput{
		Name: uniqueForkName("moved"), ChildID: l.child, Cursor: cursorAt(nodes[0]),
	})
	_, err := f.manager().Tag(ctx, caller, connectapi.TagInput{
		TagID: created.TagID, ExpectNodeID: nodes[0].ID, Cursor: cursorAt(nodes[1]),
	})
	ck.Require().NoError(err, "move")

	hist, err := f.manager().ListTags(ctx, caller, "", 0, created.TagID)
	ck.Require().NoError(err, "list")
	ck.Require().Eq(2, len(hist), "both versions")
	ck.EqDeep([]string{nodes[0].ID, nodes[1].ID}, tagNodeIDs(hist), "oldest first")
	ck.NotNil(hist[0].SupersededAt, "the first row is superseded")
	ck.True(hist[1].SupersededAt == nil && hist[1].DeletedAt == nil, "the last row is live")
}

// The history fallback must not widen what a caller may probe: an id that has
// no row at all and another owner's id answer the one not-found.
func TestListTagsUnknownAndForeignTagIDsAreNotFound(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := newForkFixture(t)
	ctx := context.Background()
	l := f.lineageTree(t)
	created := f.createTag(t, tagCaller(f.owner, l.child), connectapi.TagInput{
		Name: uniqueForkName("mine"), ChildID: l.child,
	})

	other, _, err := usersdb.NewPostgresStore(f.pool).Create(ctx,
		users.NewUser{Username: uniqueForkName("other")})
	ck.Require().NoError(err, "create the other owner")

	for _, want := range []struct {
		tagID string
		label string
	}{
		{uuid.Must(uuid.NewV7()).String(), "an unknown id"},
		{created.TagID, "a foreign owner's id"},
	} {
		_, err := f.manager().ListTags(ctx, tagCaller(other.ID, ""), "", 0, want.tagID)
		ck.True(err != nil, "%s must not answer a history", want.label)
		requireExactControllerError(t, err, protocol.ErrNotFound,
			fmt.Sprintf("tag %s not found", want.tagID))
	}
}

func tagNodeIDs(rows []tags.Tag) []string {
	out := make([]string, 0, len(rows))
	for _, t := range rows {
		out = append(out, t.NodeID)
	}
	return out
}

func tagIDs(rows []tags.Tag) []string {
	out := make([]string, 0, len(rows))
	for _, t := range rows {
		out = append(out, t.TagID)
	}
	return out
}

// liveChild registers id in the controller's in-memory store with the fixture's
// owner. A spawner built over the fixture resolves its owner through
// OwnerUserIDForChild, which reads that store rather than the database, so a
// fixture child without this entry would look unowned to the tag authority.
func (f *forkFixture) liveChild(t *testing.T, id string) {
	t.Helper()
	f.ctrl.st.Insert(&childstore.Session{ChildID: id, OwnerUserID: f.owner, Kind: protocol.KindFundi})
	t.Cleanup(func() { f.ctrl.st.Delete(id) })
}

// TestAgentTagToolRoundTripMovesByReportedNode pins the tool face's move end to
// end: the node id agent_tags renders is exactly the one a move's
// expect_node_id takes, so a model can re-point a tag without provoking a
// refusal just to read the current node out of its error.
func TestAgentTagToolRoundTripMovesByReportedNode(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := newForkFixture(t)
	ctx := context.Background()
	self := uniqueForkName("roundtrip")
	_, nodes := f.forkableChild(t, self, "", self, f.owner, 2)
	name := uniqueForkName("move")
	f.liveChild(t, self)
	sp := newControllerSpawner(f.ctrl, self)

	created, err := sp.Tag(ctx, tools.TagSpec{Name: name})
	ck.Require().NoError(err, "agent_tag create")
	ck.Eq(nodes[1].ID, created.NodeID, "a create with no cursor marks the last completed turn")

	rows, err := sp.Tags(ctx, tools.TagQuery{NamePrefix: name})
	ck.Require().NoError(err, "agent_tags")
	ck.Require().Eq(1, len(rows), "one tag named %q", name)
	ck.Eq(created.NodeID, rows[0].NodeID, "the listing carries the node id")
	ck.StrContains(tools.RenderTags(rows), "node "+created.NodeID, "the rendered row carries the node id a move needs")

	moved, err := sp.Tag(ctx, tools.TagSpec{TagID: created.TagID, ExpectNodeID: rows[0].NodeID, Cursor: cursorAt(nodes[0])})
	ck.Require().NoError(err, "a move taking expect_node_id from the listing")
	ck.Eq(nodes[0].ID, moved.NodeID, "the tag moved to the node the cursor named")

	ck.Require().NoError(sp.Untag(ctx, moved.TagID), "untag an ordinary tag")
	_, ok, err := f.tags.Get(ctx, f.owner, moved.TagID)
	ck.Require().NoError(err, "check the tag after untag")
	ck.False(ok, "the ordinary tag is no longer live")
}

func TestCompactionTagToolsRefuseMutation(t *testing.T) {
	f := newForkFixture(t)
	ctx := context.Background()
	l := f.lineageTree(t)
	nodes := f.turns(t, l.childConv, 2)
	for _, id := range []string{l.child, l.parent, l.sibling} {
		f.liveChild(t, id)
	}
	owner := users.Identity{UserID: f.owner}
	other, _, err := usersdb.NewPostgresStore(f.pool).Create(ctx,
		users.NewUser{Username: uniqueForkName("compact_foreign")})
	assert.NewAborting(t).NoError(err, "create foreign owner")

	for _, actor := range []struct {
		name string
		sp   tools.AgentSpawner
	}{
		{"creator", newControllerSpawner(f.ctrl, l.child)},
		{"ancestor", newControllerSpawner(f.ctrl, l.parent)},
		{"user", newUserSpawner(f.ctrl, owner)},
		{"sibling", newControllerSpawner(f.ctrl, l.sibling)},
		{"foreign_owner", newUserSpawner(f.ctrl, users.Identity{UserID: other.ID})},
		{"unknown_tag", newUserSpawner(f.ctrl, owner)},
	} {
		t.Run(actor.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			op := compactops.Op{ID: "cop_" + uuid.NewString(), OwnerUserID: f.owner, ChildID: l.child, HeadNodeID: nodes[0].ID}
			ck.NoError(f.ctrl.ensureCompactionTag(ctx, op, l.childConv), "write the daemon's pre-compaction tag")
			name := "compact-" + op.ID
			rows, err := f.tags.ByName(ctx, f.owner, name)
			ck.NoError(err, "load the persisted tag")
			ck.Eq(1, len(rows), "one compaction tag")
			tag := rows[0]
			ck.Eq(nodes[0].ID, tag.NodeID, "original pre-compaction head")

			id := tag.TagID
			code, message := protocol.ErrInvalidArgs, "compact- tag prefix is reserved"
			switch actor.name {
			case "unknown_tag":
				id = uuid.NewString()
				fallthrough
			case "foreign_owner":
				code, message = protocol.ErrNotFound, fmt.Sprintf("tag %s not found", id)
			case "sibling":
				code, message = protocol.ErrPermissionDenied, fmt.Sprintf("only the tag's creator, its ancestors or a user credential may move or delete tag %q", name)
			}
			t.Run("move", func(t *testing.T) {
				_, err := actor.sp.Tag(ctx, tools.TagSpec{TagID: id, ExpectNodeID: tag.NodeID, Cursor: cursorAt(nodes[1])})
				requireExactControllerError(t, err, code, message)
			})
			t.Run("untag", func(t *testing.T) {
				requireExactControllerError(t, actor.sp.Untag(ctx, id), code, message)
			})
			live, ok, err := f.tags.Get(ctx, f.owner, tag.TagID)
			ck.NoError(err, "read the live tag after refusal")
			ck.True(ok, "the compaction tag is still live")
			ck.Eq(tag.NodeID, live.NodeID, "the compaction tag still points at the old head")
		})
	}
}

// TestAgentTagsToolPathIsBounded pins that the tool face applies the same list
// bound as the Connect handler: a model that omits `limit` gets the default 50,
// not the store's 2000-row ceiling, and a negative limit is refused the same way.
func TestAgentTagsToolPathIsBounded(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := newForkFixture(t)
	ctx := context.Background()
	self := uniqueForkName("bounded")
	_, nodes := f.forkableChild(t, self, "", self, f.owner, 1)
	prefix := uniqueForkName("many")
	f.liveChild(t, self)
	sp := newControllerSpawner(f.ctrl, self)
	for i := range 51 {
		_, err := sp.Tag(ctx, tools.TagSpec{Name: fmt.Sprintf("%s-%02d", prefix, i), Cursor: cursorAt(nodes[0])})
		ck.Require().NoError(err, "create tag %d", i)
	}

	rows, err := sp.Tags(ctx, tools.TagQuery{NamePrefix: prefix})
	ck.Require().NoError(err, "agent_tags with no limit")
	ck.Eq(50, len(rows), "an omitted limit is the default 50, not every row")

	rows, err = sp.Tags(ctx, tools.TagQuery{NamePrefix: prefix, Limit: 500})
	ck.Require().NoError(err, "agent_tags at the cap")
	ck.Eq(51, len(rows), "a limit at the cap shows every row")

	_, err = sp.Tags(ctx, tools.TagQuery{NamePrefix: prefix, Limit: -1})
	ck.Error(err, "a negative limit is refused, as on the Connect face")
}

// An untagged tag has no live row left, so its history is answered from the
// NEWEST row the history still holds — and that row must carry the same
// visibility check the live row would. A same-owner child outside the tag's
// lineage scope (and unable to modify it) must learn nothing from it, while
// the creator and a user credential still read the whole history.
func TestListTagsUntaggedHistoryKeepsTheLeakGuard(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := newForkFixture(t)
	ctx := context.Background()
	l := f.lineageTree(t)

	created := f.createTag(t, tagCaller(f.owner, l.child), connectapi.TagInput{
		Name: uniqueForkName("leak"), ChildID: l.child,
	})
	ck.Require().NoError(f.manager().Untag(ctx, tagCaller(f.owner, l.child), created.TagID), "untag")

	// The sibling shares the owner and the tree but is outside the tag's
	// lineage (rooted at the creator) and is not its creator or an ancestor.
	_, err := f.manager().ListTags(ctx, tagCaller(f.owner, l.sibling), "", 0, created.TagID)
	requireExactControllerError(t, err, protocol.ErrNotFound,
		fmt.Sprintf("tag %s not found", created.TagID))

	for _, reader := range []struct {
		label  string
		caller connectapi.TagCaller
	}{
		{"the creator", tagCaller(f.owner, l.child)},
		{"a user credential", tagCaller(f.owner, "")},
	} {
		hist, err := f.manager().ListTags(ctx, reader.caller, "", 0, created.TagID)
		ck.Require().NoError(err, "%s reads the untagged history", reader.label)
		ck.Require().Eq(1, len(hist), "%s sees the one version", reader.label)
		ck.Eq(created.NodeID, hist[0].NodeID, "%s sees the node it named", reader.label)
		ck.NotNil(hist[0].DeletedAt, "%s sees the tombstone", reader.label)
	}
}

// A child whose whole ancestry has no owner is the UNOWNED daemon shape: zero
// users, the unix socket as local trust. OwnerUserIDForChild answers ("", false)
// for it, and that "" is a legitimate NULL-owner identity rather than a broken
// one — the tag store keys it as SQL NULL — so the tool face must act as it, not
// refuse. Tag creation lands a NULL-owner tag, listing and untagging work on it,
// and agent_models answers too.
func TestAgentTagToolsActAsTheNullOwnerWhenUnowned(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := newForkFixture(t)
	ctx := context.Background()
	orphan := uniqueForkName("unowned")
	// A durable row with NO owner and no in-memory session: the controller
	// resolves no owner for it, which is exactly the local-trust case.
	f.forkableChild(t, orphan, "", orphan, "", 1)
	_, known := f.ctrl.st.Get(orphan)
	ck.False(known, "the fixture child is unknown to the in-memory store")
	sp := newControllerSpawner(f.ctrl, orphan)
	name := uniqueForkName("nullowner")

	created, err := sp.Tag(ctx, tools.TagSpec{Name: name})
	ck.Require().NoError(err, "an unowned child may still create a tag")
	ck.Eq(orphan, created.ChildID, "the tag marks the caller")

	// It landed in the NULL-owner namespace, not a real owner's.
	live, err := f.tags.ByName(ctx, "", name)
	ck.Require().NoError(err, "by name as the NULL owner")
	ck.Require().Eq(1, len(live), "the NULL owner holds the new tag")
	ck.Eq(created.TagID, live[0].TagID, "the tag the tool created")
	ck.Eq("", live[0].OwnerUserID, "the row stores SQL NULL")

	rows, err := sp.Tags(ctx, tools.TagQuery{NamePrefix: name})
	ck.Require().NoError(err, "agent_tags on an unowned child")
	ck.Require().Eq(1, len(rows), "the listing sees exactly its own tag")
	ck.Eq(created.TagID, rows[0].TagID, "the tag the tool created")

	models, err := sp.Models(ctx, tools.ModelQuery{})
	ck.Require().NoError(err, "agent_models on an unowned child")
	ck.NotEmpty(models, "agent_models still lists the models it can see")

	ck.Require().NoError(sp.Untag(ctx, created.TagID), "agent_untag on an unowned child")
	live, err = f.tags.ByName(ctx, "", name)
	ck.Require().NoError(err, "by name after untag")
	ck.Len(live, 0, "the untag tombstoned the NULL-owner tag")
}
