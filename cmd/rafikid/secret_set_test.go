// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/darajapool"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/secretsdb"

	"github.com/multigres/testkit/assert"
)

// secretTestController is the bare Controller resolveSecretSet and secretChain
// need: a live child store (for the parent's stored set and RootOf) and,
// optionally, a real secrets store.
func secretTestController(store *secretsdb.Store) *Controller {
	c := &Controller{st: childstore.New(), cm: newChildManager()}
	if store != nil {
		c.SetSecretStore(store)
	}
	return c
}

// insertSecretChild puts a live session in the store with a lineage edge and a
// secret set, which is all the spawn-time inheritance and the chain walk read.
func insertSecretChild(c *Controller, id, parent, root string, set []string) {
	labels := map[string]string{}
	if parent != "" {
		labels[childstore.LabelParent] = parent
	}
	if root != "" {
		labels[childstore.LabelRoot] = root
	}
	c.st.Insert(&childstore.Session{
		ChildID:   id,
		Kind:      protocol.KindFundi,
		Status:    protocol.StatusIdle,
		StartedAt: time.Now(),
		Labels:    labels,
		SecretSet: set,
	})
}

// secretTestStore returns a secrets store over the shared scratch database and
// an owner unique to this run, deleting every definition it wrote. It skips
// the test when there is no database: only the typo check needs one.
func secretTestStore(t *testing.T) (*secretsdb.Store, string) {
	t.Helper()
	pool := openTestPool(t)
	owner := fmt.Sprintf("secret-set-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(),
			`DELETE FROM conversations.secret_definition WHERE owner = $1`, owner); err != nil {
			t.Logf("cleanup secret definitions: %v", err)
		}
	})
	// A nil box is enough: definitions are written without sealing anything.
	return secretsdb.New(pool, nil), owner
}

// putSecretDefinition writes one live definition of owner so the typo check
// has a name to find.
func putSecretDefinition(t *testing.T, st *secretsdb.Store, owner, name string) {
	t.Helper()
	_, err := st.PutDefinition(context.Background(), owner, secrets.Definition{
		Name:   name,
		Source: secrets.SourceRafiki,
		Fields: []secrets.Field{{Key: "token", Env: "TOKEN", Scrub: true}},
	})
	assert.NewAborting(t).NoError(err, "PutDefinition(%s)", name)
}

// TestSecretSetInheritsFromParentWhenAbsent pins the default: a spawn that
// names no set takes a COPY of its parent's stored set, so a child can never
// quietly lose the access its spawner had.
func TestSecretSetInheritsFromParentWhenAbsent(t *testing.T) {
	ck := assert.NewAborting(t)
	c := secretTestController(nil)
	insertSecretChild(c, "c_parent", "", "", []string{"all"})

	got, err := c.resolveSecretSet(context.Background(),
		protocol.SpawnRequest{ParentChildID: "c_parent"}, protocol.KindFundi, "", "u1")
	ck.NoError(err)
	ck.EqDiff([]string{"all"}, got, "a parented spawn with no field inherits its parent's set")

	got[0] = "mutated"
	parent, ok := c.st.Get("c_parent")
	ck.True(ok, "parent missing")
	ck.Eq("all", parent.SecretSet[0], "the inherited set must be a copy, not the parent's slice")
}

// TestSecretSetExplicitEmptyIsNone pins the tri-state: an explicit empty set is
// "none" and is NOT widened by an `all` parent.
func TestSecretSetExplicitEmptyIsNone(t *testing.T) {
	ck := assert.NewAborting(t)
	c := secretTestController(nil)
	insertSecretChild(c, "c_parent", "", "", []string{"all"})

	empty := []string{}
	got, err := c.resolveSecretSet(context.Background(),
		protocol.SpawnRequest{ParentChildID: "c_parent", Secrets: &empty}, protocol.KindFundi, "", "u1")
	ck.NoError(err)
	ck.Empty(got, "an explicit empty set must stay empty under an `all` parent")
}

// TestSecretSetTopLevelSpawnStoresEmpty pins the daemon default for a spawn
// with no parent and no field: the empty set, never an error.
func TestSecretSetTopLevelSpawnStoresEmpty(t *testing.T) {
	ck := assert.NewAborting(t)
	c := secretTestController(nil)

	got, err := c.resolveSecretSet(context.Background(), protocol.SpawnRequest{}, protocol.KindFundi, "", "u1")
	ck.NoError(err)
	ck.Empty(got, "a top-level spawn with no field stores the empty set")
}

// TestSecretSetInvalidPatternRefused pins that a malformed pattern is refused
// at spawn even though the Connect plane already checked it: the inherited path
// never crosses that plane, and a stored bad pattern would fail at every call.
func TestSecretSetInvalidPatternRefused(t *testing.T) {
	c := secretTestController(nil)
	bad := []string{"a**b"}
	_, err := c.resolveSecretSet(context.Background(),
		protocol.SpawnRequest{Secrets: &bad}, protocol.KindFundi, "", "u1")
	msg := wantInvalidArgs(t, err)
	assert.NewAborting(t).StrContains(msg, "**", "the refusal must name the pattern rule")
}

// TestSecretSetOwnerlessRefused pins that a non-empty set needs an owned agent:
// an ownerless child has no namespace to resolve a definition from and no
// executor to send a value to.
func TestSecretSetOwnerlessRefused(t *testing.T) {
	c := secretTestController(nil)
	all := []string{"all"}
	_, err := c.resolveSecretSet(context.Background(),
		protocol.SpawnRequest{Secrets: &all}, protocol.KindFundi, "", "")
	msg := wantInvalidArgs(t, err)
	assert.NewAborting(t).Eq("secrets require an owned agent", msg, "ownerless refusal")
}

// TestSecretSetNativeClaudeRefused pins both ways a claude child ends up on
// Claude Code's own tools: a pinned native mode and the daemon's fallback when
// it has the executor pool but no MCP face to serve rafiki's tools through. A
// rafiki-mode child takes the same set.
func TestSecretSetNativeClaudeRefused(t *testing.T) {
	ck := assert.NewAborting(t)
	all := []string{"all"}
	req := protocol.SpawnRequest{Secrets: &all}

	t.Run("pinned native", func(t *testing.T) {
		c := secretTestController(nil)
		_, err := c.resolveSecretSet(context.Background(), req, protocol.KindClaude, protocol.WorkspaceToolsNative, "u1")
		msg := wantInvalidArgs(t, err)
		ck.Eq(secretSetNativeRefusal, msg, "pinned native refusal")
	})

	t.Run("fallen back", func(t *testing.T) {
		// The pool exists, so the default is rafiki mode, but this daemon
		// serves no proxy for claude children: resolveWorkspaceTools answers
		// native and says why.
		c := secretTestController(nil)
		c.execPoolConn = &execpool.Pool{}
		c.darajaPool = &darajapool.Pool{}
		mode, refusal, degraded := c.resolveWorkspaceTools(protocol.KindClaude, "")
		ck.Eq("", refusal, "fixture must not refuse the default")
		ck.Eq("", mode, "fixture must fall back to native (the stored spelling of the built-ins)")
		ck.NotEq("", degraded, "fixture must report the degraded default")

		_, err := c.resolveSecretSet(context.Background(), req, protocol.KindClaude, mode, "u1")
		msg := wantInvalidArgs(t, err)
		ck.Eq(secretSetNativeRefusal, msg, "fallen-back refusal")
	})

	t.Run("rafiki mode accepts the same set", func(t *testing.T) {
		c := secretTestController(nil)
		c.execPoolConn = &execpool.Pool{}
		c.darajaPool = &darajapool.Pool{}
		c.proxyURL = "http://127.0.0.1:1"
		mode, refusal, _ := c.resolveWorkspaceTools(protocol.KindClaude, "")
		ck.Eq("", refusal, "a served daemon must not refuse rafiki mode")
		ck.Eq(protocol.WorkspaceToolsRafiki, mode, "mode")

		got, err := c.resolveSecretSet(context.Background(), req, protocol.KindClaude, mode, "u1")
		ck.NoError(err)
		ck.EqDiff(all, got, "a rafiki-mode claude child keeps its set")
	})
}

// TestSecretSetTypoRefusedAndGlobAccepted pins the one literal rule: a literal
// naming no live definition is a typo, while a glob and `all` are accepted
// because they may match a definition created later.
func TestSecretSetTypoRefusedAndGlobAccepted(t *testing.T) {
	ck := assert.NewAborting(t)
	st, owner := secretTestStore(t)
	putSecretDefinition(t, st, owner, "github")
	c := secretTestController(st)

	typo := []string{"gihtub"}
	_, err := c.resolveSecretSet(context.Background(), protocol.SpawnRequest{Secrets: &typo}, protocol.KindFundi, "", owner)
	msg := wantInvalidArgs(t, err)
	ck.StrContains(msg, `unknown secret "gihtub"`, "typo refusal must name the pattern")

	for _, accepted := range []string{"nope-*", "all"} {
		set := []string{accepted}
		got, err := c.resolveSecretSet(context.Background(), protocol.SpawnRequest{Secrets: &set}, protocol.KindFundi, "", owner)
		ck.NoError(err, "%q must be accepted without a match", accepted)
		ck.EqDiff(set, got, "accepted set %q", accepted)
	}

	// The definition that does exist is accepted as a literal.
	real := []string{"github"}
	got, err := c.resolveSecretSet(context.Background(), protocol.SpawnRequest{Secrets: &real}, protocol.KindFundi, "", owner)
	ck.NoError(err, "an existing literal must be accepted")
	ck.EqDiff(real, got, "existing literal")
}

// TestSecretSetLiteralOutsideParentChainRefused pins that the typo check is the
// CHAIN's, not the owner's: a name that exists but that any ancestor does not
// allow is refused at spawn rather than resolving nothing at the first call.
//
// The parent sits under a grandparent, so the chain has to be read from the
// tree's ROOT: a lineage read of the parent alone returns the parent's own
// line and would stop the walk there, letting the child widen past its
// grandparent. The fake records which id it was asked for, which is what fails
// if the read is rooted at the parent.
func TestSecretSetLiteralOutsideParentChainRefused(t *testing.T) {
	ck := assert.NewAborting(t)
	st, owner := secretTestStore(t)
	putSecretDefinition(t, st, owner, "github")
	putSecretDefinition(t, st, owner, "staging")
	c := secretTestController(st)
	insertSecretChild(c, "c_grand", "", "c_grand", []string{"github", "staging"})
	insertSecretChild(c, "c_parent", "c_grand", "c_grand", []string{"github"})
	// The chain comes from the lineage source, which in production is the same
	// database the definitions live in.
	lineage := &fakeLineageSource{rows: []childstore.LineageRow{
		{Member: childstore.LineageMember{ChildID: "c_grand", SecretSet: []string{"github", "staging"}},
			Labels: map[string]string{childstore.LabelRoot: "c_grand"}},
		{Member: childstore.LineageMember{ChildID: "c_parent", SecretSet: []string{"github"}},
			Labels: map[string]string{childstore.LabelParent: "c_grand", childstore.LabelRoot: "c_grand"}},
	}}
	c.lineage = lineage

	outside := []string{"staging"}
	_, err := c.resolveSecretSet(context.Background(),
		protocol.SpawnRequest{ParentChildID: "c_parent", Secrets: &outside}, protocol.KindFundi, "", owner)
	msg := wantInvalidArgs(t, err)
	ck.StrContains(msg, `unknown secret "staging"`, "outside-the-chain refusal")
	ck.Eq("c_grand", lineage.gotAncestor,
		"the chain must be read from the tree's root, or the walk stops at the parent and misses its ancestors")

	inside := []string{"github"}
	got, err := c.resolveSecretSet(context.Background(),
		protocol.SpawnRequest{ParentChildID: "c_parent", Secrets: &inside}, protocol.KindFundi, "", owner)
	ck.NoError(err, "a literal every ancestor allows must be accepted")
	ck.EqDiff(inside, got, "inside the chain")
}

// TestSecretSetLiteralNeedsADatabase pins the nil-store rule: a non-empty
// literal set on a daemon with no database is refused rather than stored,
// because nothing could ever resolve it.
func TestSecretSetLiteralNeedsADatabase(t *testing.T) {
	c := secretTestController(nil)
	literal := []string{"github"}
	_, err := c.resolveSecretSet(context.Background(), protocol.SpawnRequest{Secrets: &literal}, protocol.KindFundi, "", "u1")
	msg := wantInvalidArgs(t, err)
	assert.NewAborting(t).Eq("secrets need a database", msg, "nil-store refusal")
}

// TestSecretSetResumeNativeClaudeRefused pins the resume half at the call site,
// not just the predicate: a claude child whose stored mode is native and whose
// stored set is non-empty cannot be relaunched, and the same row with a rafiki
// mode can.
func TestSecretSetResumeNativeClaudeRefused(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := context.Background()

	newRow := func(id, mode string) *Controller {
		c := secretTestController(nil)
		c.st.Insert(&childstore.Session{
			ChildID: id, Kind: protocol.KindClaude, Status: protocol.StatusExited,
			SessionID: "sess-1", WorkspaceTools: mode, SecretSet: []string{"all"},
			StartedAt: time.Now(),
		})
		return c
	}

	for _, tc := range []struct {
		name string
		call func(c *Controller, id string) error
	}{
		{"Resume", func(c *Controller, id string) error {
			_, err := c.Resume(ctx, id, "")
			return err
		}},
		{"RespawnChild", func(c *Controller, id string) error {
			_, err := c.RespawnChild(ctx, id, "")
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.call(newRow("c_native", protocol.WorkspaceToolsNative), "c_native")
			ck.Error(err, "%s must refuse a native-mode claude child carrying a set", tc.name)
			cerr, ok := err.(*connectapi.ControllerError)
			ck.True(ok, "%s: want a ControllerError, got %T: %v", tc.name, err, err)
			if ok {
				ck.Eq(protocol.ErrNotResumable, cerr.Code, "%s: code", tc.name)
				ck.Eq(secretSetNativeRefusal, cerr.Message, "%s: message", tc.name)
			}
		})
	}
}

// TestSecretSetResumeRefusalPredicate pins the predicate itself: only a claude
// child, only a non-empty set, only a mode other than rafiki.
func TestSecretSetResumeRefusalPredicate(t *testing.T) {
	ck := assert.NewAborting(t)
	ck.Eq(secretSetNativeRefusal, secretSetResumeRefusal(protocol.KindClaude, protocol.WorkspaceToolsNative, []string{"all"}), "native claude with a set")
	ck.Eq(secretSetNativeRefusal, secretSetResumeRefusal(protocol.KindClaude, "", []string{"all"}), "empty mode is native")
	ck.Eq("", secretSetResumeRefusal(protocol.KindClaude, protocol.WorkspaceToolsRafiki, []string{"all"}), "rafiki mode")
	ck.Eq("", secretSetResumeRefusal(protocol.KindClaude, protocol.WorkspaceToolsNative, nil), "no set")
	ck.Eq("", secretSetResumeRefusal(protocol.KindFundi, protocol.WorkspaceToolsNative, []string{"all"}), "fundi")
}

// TestSecretSetChainWalksClosedAncestors pins secretChain's shape and its one
// source: the child's own set first, then each ancestor's, nearest first, with
// a CLOSED ancestor still in the chain. A live-store walk would drop it.
func TestSecretSetChainWalksClosedAncestors(t *testing.T) {
	ck := assert.NewAborting(t)
	c := secretTestController(nil)
	// The live store holds the child and its parent; the lineage source holds
	// the whole line, with the grandparent closed.
	insertSecretChild(c, "c_root", "", "c_root", []string{"prod.*"})
	insertSecretChild(c, "c_mid", "c_root", "c_root", []string{"all"})
	insertSecretChild(c, "c_leaf", "c_mid", "c_root", []string{"aws-*"})
	c.st.SetStatus("c_root", protocol.StatusExited)
	assert.NewAborting(t).NoError(c.st.Update("c_leaf", func(s *childstore.Session) { s.OwnerUserID = "u-owner" }), "set the leaf's owner")

	lineage := &fakeLineageSource{rows: []childstore.LineageRow{
		{Member: childstore.LineageMember{ChildID: "c_root", Closed: true, SecretSet: []string{"prod.*"}},
			Labels: map[string]string{childstore.LabelRoot: "c_root"}},
		{Member: childstore.LineageMember{ChildID: "c_mid", SecretSet: []string{"all"}},
			Labels: map[string]string{childstore.LabelParent: "c_root", childstore.LabelRoot: "c_root"}},
		{Member: childstore.LineageMember{ChildID: "c_leaf", SecretSet: []string{"aws-*"}},
			Labels: map[string]string{childstore.LabelParent: "c_mid", childstore.LabelRoot: "c_root"}},
	}}
	c.lineage = lineage

	owner, chain, err := c.secretChain(context.Background(), "c_leaf")
	ck.NoError(err)
	ck.Eq("c_root", lineage.gotAncestor, "the chain must be read from the tree's root, not the child's own subtree")
	ck.Eq("u-owner", owner, "the chain's owner")
	ck.Eq(3, len(chain), "chain length")
	ck.EqDiff([]string{"aws-*"}, chain[0], "own set first")
	ck.EqDiff([]string{"all"}, chain[1], "then the parent")
	ck.EqDiff([]string{"prod.*"}, chain[2], "then the closed grandparent")
}

// TestSecretSetChainRefusesAMissingAncestorRow pins the fail-closed walk: a
// lineage read that omits an intermediate row must REFUSE, not answer with the
// rows above the gap dropped. Dropping them widens the child past every
// ancestor above the gap, which is the one direction a chain must never fail.
func TestSecretSetChainRefusesAMissingAncestorRow(t *testing.T) {
	ck := assert.NewAborting(t)
	c := secretTestController(nil)
	insertSecretChild(c, "c_root", "", "c_root", []string{"prod.*"})
	insertSecretChild(c, "c_mid", "c_root", "c_root", []string{"all"})
	insertSecretChild(c, "c_leaf", "c_mid", "c_root", []string{"aws-*"})
	assert.NewAborting(t).NoError(c.st.Update("c_leaf", func(s *childstore.Session) { s.OwnerUserID = "u-owner" }), "set the leaf's owner")

	// The read holds the root and the leaf, but not the middle row the leaf's
	// parent label names.
	c.lineage = &fakeLineageSource{rows: []childstore.LineageRow{
		{Member: childstore.LineageMember{ChildID: "c_root", SecretSet: []string{"prod.*"}},
			Labels: map[string]string{childstore.LabelRoot: "c_root"}},
		{Member: childstore.LineageMember{ChildID: "c_leaf", SecretSet: []string{"aws-*"}},
			Labels: map[string]string{childstore.LabelParent: "c_mid", childstore.LabelRoot: "c_root"}},
	}}

	owner, chain, err := c.secretChain(context.Background(), "c_leaf")
	ck.Error(err, "a missing intermediate row must refuse, never widen the set")
	ck.StrContains(err.Error(), "c_mid", "the refusal names the missing ancestor")
	ck.Eq("", owner, "no owner on the error path")
	ck.Nil(chain, "no chain on the error path")
}

// TestSecretSetChainNeedsALineageSource pins that a nil lineage source is an
// ERROR, never an empty chain: "no sets" would deny every name, and "no
// ancestors" would widen the child past its parents.
func TestSecretSetChainNeedsALineageSource(t *testing.T) {
	c := secretTestController(nil)
	insertSecretChild(c, "c_leaf", "", "", []string{"all"})
	_, _, err := c.secretChain(context.Background(), "c_leaf")
	assert.NewAborting(t).Error(err, "a nil lineage source must be an error")
}

// TestSecretSetPresetFillsOnlyWhenAbsent pins the preset's tri-state against a
// spawn: a preset that sets secrets fills an absent field (empty included, as
// "none"), a spawn that named its own set keeps it, and a preset that sets
// nothing leaves the field absent so the spawn inherits its spawner's.
func TestSecretSetPresetFillsOnlyWhenAbsent(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := context.Background()

	rec := presetFixture("secrets-seat")
	rec.Secrets = []string{"github", "aws-*"}
	c := presetController(newFakePresetStore("owner-1", rec))

	got, _, err := c.applyPreset(ctx, protocol.SpawnRequest{Preset: "secrets-seat"}, "owner-1")
	ck.NoError(err)
	ck.Require().NotNil(got.Secrets, "a preset's set must fill an absent field")
	ck.EqDiff([]string{"github", "aws-*"}, *got.Secrets, "preset set")

	// The request wins: a preset never widens or replaces a declared set.
	declared := []string{"staging"}
	got, _, err = c.applyPreset(ctx, protocol.SpawnRequest{Preset: "secrets-seat", Secrets: &declared}, "owner-1")
	ck.NoError(err)
	ck.Require().NotNil(got.Secrets, "the request's set survives")
	ck.EqDiff([]string{"staging"}, *got.Secrets, "the request's set must not be replaced by the preset's")

	// A non-nil empty preset value is "none" and is copied as such.
	none := presetFixture("secrets-none")
	none.Secrets = []string{}
	c = presetController(newFakePresetStore("owner-1", none))
	got, _, err = c.applyPreset(ctx, protocol.SpawnRequest{Preset: "secrets-none"}, "owner-1")
	ck.NoError(err)
	ck.Require().NotNil(got.Secrets, "a preset's explicit empty set must fill an absent field")
	ck.Empty(*got.Secrets, "a preset's empty set is none")

	// A preset that sets nothing leaves the field absent.
	c = presetController(newFakePresetStore("owner-1", presetFixture("plain")))
	got, _, err = c.applyPreset(ctx, protocol.SpawnRequest{Preset: "plain"}, "owner-1")
	ck.NoError(err)
	ck.Nil(got.Secrets, "a preset with no secrets must leave the field absent for inheritance")
}

// TestSecretSetInheritedLiteralSurvivesADeletedDefinition pins the line between
// a typo and an inheritance. The literal check exists to catch a name someone
// just typed, so a set INHERITED from the parent is not re-checked: a
// definition deleted after the parent was spawned must not stop that parent
// spawning workers, because the use-time chain already refuses the name. An
// explicit copy of the same literal is still refused.
func TestSecretSetInheritedLiteralSurvivesADeletedDefinition(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := context.Background()
	st, owner := secretTestStore(t)
	putSecretDefinition(t, st, owner, "github")
	ck.NoError(st.DeleteDefinition(ctx, owner, "github"), "delete the definition")
	c := secretTestController(st)
	insertSecretChild(c, "c_parent", "", "c_parent", []string{"github"})
	c.lineage = &fakeLineageSource{rows: []childstore.LineageRow{{
		Member: childstore.LineageMember{ChildID: "c_parent", SecretSet: []string{"github"}},
		Labels: map[string]string{childstore.LabelRoot: "c_parent"},
	}}}

	got, err := c.resolveSecretSet(ctx,
		protocol.SpawnRequest{ParentChildID: "c_parent"}, protocol.KindFundi, "", owner)
	ck.NoError(err, "an inherited literal whose definition is gone must not refuse the spawn")
	ck.EqDiff([]string{"github"}, got, "the inherited set is stored as it was")

	explicit := []string{"github"}
	_, err = c.resolveSecretSet(ctx,
		protocol.SpawnRequest{ParentChildID: "c_parent", Secrets: &explicit}, protocol.KindFundi, "", owner)
	msg := wantInvalidArgs(t, err)
	ck.StrContains(msg, `unknown secret "github"`, "an explicit literal with no live definition is still a typo")
}

// TestSecretSetChainNeedsAnOwner pins that an ownerless or unknown child is an
// ERROR, never an empty owner beside a valid chain: a caller that passed the
// empty owner on would read another owner's definitions or fail confusingly.
func TestSecretSetChainNeedsAnOwner(t *testing.T) {
	ck := assert.NewAborting(t)
	c := secretTestController(nil)
	insertSecretChild(c, "c_ownerless", "", "c_ownerless", []string{"all"})
	c.lineage = &fakeLineageSource{rows: []childstore.LineageRow{{
		Member: childstore.LineageMember{ChildID: "c_ownerless", SecretSet: []string{"all"}},
		Labels: map[string]string{childstore.LabelRoot: "c_ownerless"},
	}}}

	owner, chain, err := c.secretChain(context.Background(), "c_ownerless")
	ck.Error(err, "an ownerless child must be an error")
	ck.StrContains(err.Error(), "no owner", "ownerless refusal")
	ck.Eq("", owner, "no owner on the error path")
	ck.Nil(chain, "no chain on the error path")

	_, _, err = c.secretChain(context.Background(), "c_unknown")
	ck.Error(err, "an unknown child must be an error")
	ck.StrContains(err.Error(), "no owner", "unknown-child refusal")
}

// TestSecretSetLineageNeedsALiveRoot pins the root read's failure: a child with
// no live row has no readable tree root, and falling back to its own id would
// answer with a one-link chain that looks valid.
func TestSecretSetLineageNeedsALiveRoot(t *testing.T) {
	ck := assert.NewAborting(t)
	c := secretTestController(nil)
	c.lineage = &fakeLineageSource{}

	_, err := c.secretLineageRows(context.Background(), "c_gone")
	ck.Error(err, "a child with no live row must be an error")
	ck.StrContains(err.Error(), "no live child row", "root refusal")
}

// TestSecretSetPresetLiteralRunsTheTypoCheck pins that a PRESET-filled set is
// treated as DECLARED. It runs the two steps Controller.spawn runs in order:
// applyPreset, then the secret-set resolution. So a preset's literal goes
// through the typo check exactly as the caller's own would: refused when no
// definition has that name, accepted when one does.
//
// It fails if the declared-only check is narrowed to the request field the
// caller wrote, which a preset never sets: the preset-filled set would then
// skip the check and the typo would be accepted.
func TestSecretSetPresetLiteralRunsTheTypoCheck(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := context.Background()
	st, owner := secretTestStore(t)
	putSecretDefinition(t, st, owner, "github")

	// spawnStep is the spawn path's order for a preset spawn: resolve the
	// preset into the request, then resolve the child's set from it.
	spawnStep := func(t *testing.T, c *Controller, preset string) ([]string, error) {
		t.Helper()
		req, _, err := c.applyPreset(ctx, protocol.SpawnRequest{Preset: preset}, owner)
		ck.NoError(err, "applyPreset(%s)", preset)
		ck.Require().NotNil(req.Secrets, "preset %s must fill the absent field", preset)
		return c.resolveSecretSet(ctx, req, protocol.KindFundi, "", owner)
	}

	// A preset literal naming a live definition is accepted.
	exists := presetFixture("secrets-literal")
	exists.Secrets = []string{"github"}
	c := secretTestController(st)
	c.presetStore = newFakePresetStore(owner, exists)
	got, err := spawnStep(t, c, "secrets-literal")
	ck.NoError(err, "a preset literal with a live definition must be accepted")
	ck.EqDiff([]string{"github"}, got, "the preset's set is what the child stores")

	// A preset literal naming nothing is a typo, refused like a declared one.
	typo := presetFixture("secrets-typo")
	typo.Secrets = []string{"gihtub"}
	c = secretTestController(st)
	c.presetStore = newFakePresetStore(owner, typo)
	_, err = spawnStep(t, c, "secrets-typo")
	msg := wantInvalidArgs(t, err)
	ck.StrContains(msg, `unknown secret "gihtub"`, "a preset's literal must be checked exactly as the caller's own")
}
