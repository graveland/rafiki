// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providerkeys"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/skills"
	"go.graveland.dev/rafiki/pkg/users"

	"github.com/multigres/testkit/assert"
)

const settingsOtherOwner = "u_settings_other"

// recordingSettingsWriter stands in for the targeted settings-column writer.
// err, when set, makes every write fail so a test can pin the persist-failure
// contract.
type recordingSettingsWriter struct {
	err    error
	ids    []string
	writes []childstore.SettingsWrite
}

func (w *recordingSettingsWriter) SetChildSettings(_ context.Context, childID string, write childstore.SettingsWrite) error {
	w.ids = append(w.ids, childID)
	w.writes = append(w.writes, write)
	return w.err
}

func (w *recordingSettingsWriter) calls() int { return len(w.writes) }

func (w *recordingSettingsWriter) last() childstore.SettingsWrite {
	if len(w.writes) == 0 {
		return childstore.SettingsWrite{}
	}
	return w.writes[len(w.writes)-1]
}

// settingsStoredLineage answers a lineage read from the live child store,
// including each row's stored SecretSet, the way the production lineage source
// reads the child table. A secret chain test needs the own set to change after
// the settings write without rebuilding the fixture.
type settingsStoredLineage struct{ c *Controller }

func (l settingsStoredLineage) Lineage(_ context.Context, childID string) ([]childstore.LineageRow, error) {
	if childID == "" {
		return nil, nil
	}
	var rows []childstore.LineageRow
	add := func(snap childstore.Snapshot) {
		rows = append(rows, childstore.LineageRow{
			Member: childstore.LineageMember{
				ChildID:   snap.ChildID,
				SessionID: snap.SessionID,
				SecretSet: snap.SecretSet,
			},
			Labels: snap.Labels,
		})
	}
	if snap, ok := l.c.st.Get(childID); ok {
		add(snap)
	}
	for _, snap := range l.c.st.Descendants(childID) {
		add(snap)
	}
	return rows, nil
}

// settingsExecutorFixture is an install fixture with exec-A/exec-B/exec-C of
// the fixture owner and one child holding childSet. The child is built through
// seedSetChild, the production spawn resolver's stored set.
func settingsExecutorFixture(t *testing.T, childSet []string) (*installFixture, *steerLog, *setRecordStore) {
	t.Helper()
	f := newInstallFixture(t)
	log := attachSteerLog(f.ctrl)
	store := &setRecordStore{}
	f.ctrl.setWriter = store
	seedSetExecutor(f, "exec-A", "alpha", installTestOwner)
	seedSetExecutor(f, "exec-B", "beta", installTestOwner)
	seedSetExecutor(f, "exec-C", "gamma", installTestOwner)
	seedSetChild(t, f, "c_kid", installTestOwner, protocol.StatusIdle, childSet)
	return f, log, store
}

func settingsSnapshot(t *testing.T, c *Controller, childID string) childstore.Snapshot {
	t.Helper()
	snap, ok := c.st.Get(childID)
	assert.NewAborting(t).True(ok, "child %s not found", childID)
	return snap
}

func settingsControllerError(t *testing.T, err error) *connectapi.ControllerError {
	t.Helper()
	ck := assert.NewAborting(t)
	ck.Error(err, "expected an error, got nil")
	ce, ok := err.(*connectapi.ControllerError)
	ck.True(ok, "expected *connectapi.ControllerError, got %T: %v", err, err)
	return ce
}

func TestSetChildSettingsAtomicOnInvalidField(t *testing.T) {
	ck := assert.NewAborting(t)
	f, log, _ := settingsExecutorFixture(t, []string{"exec-A"})

	newExecs := []string{"exec-B"}
	badNotify := "sometimes"
	_, err := f.ctrl.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{
		Executors: &newExecs,
		Notify:    &badNotify,
	})
	msg := wantInvalidArgs(t, err)
	ck.Eq(`notify "sometimes" is not one of "all", "result"`, msg, "notify refusal")

	snap := settingsSnapshot(t, f.ctrl, "c_kid")
	ck.EqDeep([]string{"exec-A"}, snap.ExecutorSet, "a valid executor edit must not be stored when notify is invalid")
	ck.Eq("", snap.NotifyPolicy, "the invalid notify must not be stored")
	ck.Empty(log.of("c_kid"), "nothing changed, so no notice may be sent")
}

// TestSetChildSettingsAtomicOnInvalidContextWarning pins validation ordering:
// an invalid context_warning refuses the whole change before any valid
// executor, secret or notify field is applied or persisted.
func TestSetChildSettingsAtomicOnInvalidContextWarning(t *testing.T) {
	ck := assert.NewAborting(t)
	f, log, _ := settingsExecutorFixture(t, []string{"exec-A"})
	writer := &recordingSettingsWriter{}
	f.ctrl.settingsWriter = writer

	newExecs := []string{"exec-B"}
	newSecrets := []string{"all"}
	notify := protocol.NotifyResult
	badWarning := "0.95"
	_, err := f.ctrl.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{
		Executors:      &newExecs,
		Secrets:        &newSecrets,
		Notify:         &notify,
		ContextWarning: &badWarning,
	})
	msg := wantInvalidArgs(t, err)
	ck.Eq(`context_warning "0.95" is not "default" or a number from 0.3 to 0.9`, msg, "context_warning refusal")
	ck.Eq(0, writer.calls(), "no settings write happens on refusal")

	snap := settingsSnapshot(t, f.ctrl, "c_kid")
	ck.EqDeep([]string{"exec-A"}, snap.ExecutorSet, "the valid executor edit must not be stored")
	ck.True(snap.SecretSet == nil, "the valid secrets edit must not be stored")
	ck.Eq("", snap.NotifyPolicy, "the valid notify edit must not be stored")
	ck.Eq(0.0, snap.ContextWarning, "the invalid context_warning must not be stored")
	ck.Empty(log.of("c_kid"), "nothing changed, so no notice may be sent")
}

func TestSetChildSettingsRequiresAField(t *testing.T) {
	c := secretTestController(nil)
	insertSecretChild(c, "c_kid", "", "c_kid", nil)
	_, err := c.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{})
	msg := wantInvalidArgs(t, err)
	assert.NewAborting(t).Eq("set at least one of executors, secrets, notify, context_warning, provider_keys, claude_mcp_servers, claude_tools, tools, mcp_servers, skills", msg, "empty change refusal")
}

func TestSetChildSettingsRefusesDroppingHomeExecutor(t *testing.T) {
	ck := assert.NewAborting(t)
	f, log, _ := settingsExecutorFixture(t, []string{"exec-A", "exec-B"})
	_, err := f.ctrl.st.SetLabels("c_kid", map[string]string{homeExecutorLabel: "exec-A"}, nil)
	ck.Require().NoError(err, "seed home executor")

	newExecs := []string{"exec-B"}
	_, err = f.ctrl.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{Executors: &newExecs})
	msg := wantInvalidArgs(t, err)
	ck.Eq("executor set: alpha is this agent's home executor and must stay in its set; include it", msg, "home refusal")

	snap := settingsSnapshot(t, f.ctrl, "c_kid")
	ck.EqDeep([]string{"exec-A", "exec-B"}, snap.ExecutorSet, "the stored set must be unchanged")
	ck.Empty(log.of("c_kid"), "a refused edit sends no notice")
}

func TestSetChildSettingsRefusesEmptyExecutorSet(t *testing.T) {
	ck := assert.NewAborting(t)
	f, log, _ := settingsExecutorFixture(t, []string{"exec-A"})

	for name, refs := range map[string][]string{
		"empty":  {},
		"blanks": {" ", ""},
	} {
		t.Run(name, func(t *testing.T) {
			sub := assert.NewAborting(t)
			_, err := f.ctrl.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{Executors: &refs})
			msg := wantInvalidArgs(t, err)
			sub.Eq("executor set: an executor set cannot be empty; name at least one executor or all", msg, "empty refusal")
			snap := settingsSnapshot(t, f.ctrl, "c_kid")
			sub.EqDeep([]string{"exec-A"}, snap.ExecutorSet, "the stored set must be unchanged")
		})
	}
	ck.Empty(log.of("c_kid"), "refused edits send no notice")
}

func TestSetChildSettingsRefusesAllWithOtherNames(t *testing.T) {
	ck := assert.NewAborting(t)
	f, _, _ := settingsExecutorFixture(t, []string{"exec-A"})

	refs := []string{"all", "exec-A"}
	_, err := f.ctrl.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{Executors: &refs})
	msg := wantInvalidArgs(t, err)
	ck.Eq(`executor set: "all" cannot be combined with other names`, msg, "all combined refusal")
	snap := settingsSnapshot(t, f.ctrl, "c_kid")
	ck.EqDeep([]string{"exec-A"}, snap.ExecutorSet, "the stored set must be unchanged")
}

func TestSetChildSettingsRefusesForeignLiveAndNonAdmittingExecutors(t *testing.T) {
	f, log, _ := settingsExecutorFixture(t, []string{"exec-A"})
	// exec-F is another owner's LIVE executor and exec-picky is the child owner's
	// own LIVE executor whose admission selector excludes this child. Neither
	// may resolve, and neither may appear in the refusal's "yours:" list.
	f.pool.live = append(f.pool.live,
		exOwned("exec-F", map[string]string{"machine": "foreign-machine"}, "", settingsOtherOwner),
		exOwned("exec-picky", map[string]string{"machine": "picky-machine"}, "owner=someone-else", installTestOwner),
	)

	cases := []struct {
		name string
		ref  string
	}{
		{name: "foreign live executor id", ref: "exec-F"},
		{name: "foreign live executor machine", ref: "foreign-machine"},
		{name: "own non-admitting executor id", ref: "exec-picky"},
		{name: "own non-admitting executor machine", ref: "picky-machine"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			refs := []string{tc.ref}
			_, err := f.ctrl.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{Executors: &refs})
			msg := wantInvalidArgs(t, err)
			ck.Eq("executor set: executor \""+tc.ref+"\" is not one of your executors; yours: alpha, beta, gamma, greyshift",
				msg, "the refusal lists only the owner's admitted executors")
			if tc.ref != "foreign-machine" {
				ck.False(strings.Contains(msg, "foreign-machine"), "a foreign live executor's name must not reach the refusal")
			}
			if tc.ref != "picky-machine" {
				ck.False(strings.Contains(msg, "picky-machine"), "a non-admitting executor's name must not reach the refusal")
			}
			ck.EqDeep([]string{"exec-A"}, settingsSnapshot(t, f.ctrl, "c_kid").ExecutorSet, "nothing may be stored")
		})
	}
	ck := assert.NewAborting(t)
	ck.Empty(log.of("c_kid"), "refused edits send no notice")
}

func TestSetChildSettingsRefusesAnExecutorOutsideTheOwnersRows(t *testing.T) {
	ck := assert.NewAborting(t)
	f, _, _ := settingsExecutorFixture(t, []string{"exec-A"})
	seedSetExecutor(f, "exec-F", "foreign", settingsOtherOwner)

	refs := []string{"foreign"}
	_, err := f.ctrl.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{Executors: &refs})
	msg := wantInvalidArgs(t, err)
	ck.StrContains(msg, `executor "foreign" is not one of your executors`, "outside row refusal")
	snap := settingsSnapshot(t, f.ctrl, "c_kid")
	ck.EqDeep([]string{"exec-A"}, snap.ExecutorSet, "the stored set must be unchanged")
}

func TestSetChildSettingsExecutorsReplaceAndClearLegacySelector(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newInstallFixture(t)
	writer := &recordingSettingsWriter{}
	f.ctrl.settingsWriter = writer
	seedSetExecutor(f, "exec-A", "alpha", installTestOwner)
	seedLegacyChild(t, f, "c_kid", "role=w")

	refs := []string{"exec-A"}
	_, err := f.ctrl.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{Executors: &refs})
	ck.Require().NoError(err, "set executors")

	snap := settingsSnapshot(t, f.ctrl, "c_kid")
	ck.EqDeep([]string{"exec-A"}, snap.ExecutorSet, "a legacy selector child gets an explicit set")
	ck.Eq("", snap.ExecutorSelector, "the legacy selector must be cleared")
	ck.Eq(1, writer.calls(), "the cleared selector is persisted through the targeted writer")
	ck.Eq("c_kid", writer.ids[0], "targeted write child id")
	ck.True(writer.last().ClearSelector, "the targeted write clears the legacy selector")
	ck.Nil(writer.last().SecretSet, "an absent secrets field writes no secret column")
	ck.Nil(writer.last().NotifyPolicy, "an absent notify field writes no notify column")
}

func TestSetChildSettingsCombinedExecutorEditSendsOneNotice(t *testing.T) {
	ck := assert.NewAborting(t)
	f, log, store := settingsExecutorFixture(t, []string{"exec-A", "exec-B"})

	refs := []string{"exec-B", "exec-C"}
	_, err := f.ctrl.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{Executors: &refs})
	ck.Require().NoError(err, "set executors")
	waitPersists(t, f.ctrl)

	ck.EqDeep([]string{"exec-B", "exec-C"}, settingsSnapshot(t, f.ctrl, "c_kid").ExecutorSet, "stored set")
	want := executorSetChangedNotice([]string{"gamma"}, []string{"alpha"}, []string{"beta", "gamma"})
	ck.EqDeep([]string{want}, log.of("c_kid"), "one notice naming both the added and removed executor")
	stored, ok := store.stored("c_kid")
	ck.True(ok, "the set must be persisted")
	ck.EqDeep([]string{"exec-B", "exec-C"}, stored, "persisted set")
}

func TestSetChildSettingsExecutorsPersist(t *testing.T) {
	ck := assert.NewAborting(t)
	f, _, store := settingsExecutorFixture(t, []string{"exec-A"})

	refs := []string{"exec-B", "exec-C"}
	_, err := f.ctrl.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{Executors: &refs})
	ck.Require().NoError(err, "set executors")
	waitPersists(t, f.ctrl)

	stored, ok := store.stored("c_kid")
	ck.True(ok, "the child's row must be written")
	ck.EqDeep([]string{"exec-B", "exec-C"}, stored, "the stored executor_set column reflects the edit")
}

func TestSetChildSettingsAllChildNarrowsReach(t *testing.T) {
	ck := assert.NewAborting(t)
	f, log, _ := settingsExecutorFixture(t, []string{childstore.ExecutorSetAll})

	refs := []string{"exec-A"}
	_, err := f.ctrl.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{Executors: &refs})
	ck.Require().NoError(err, "set executors")

	all, ids, selector := f.ctrl.executorSetSpec("c_kid")
	ck.False(all, "the child must not address every executor after the edit")
	ck.Eq("", selector, "no selector")
	ck.EqDeep([]string{"exec-A"}, ids, "the reach is now the named executor only")
	ck.Len(log.of("c_kid"), 1, "the narrowing is announced once")
}

func TestSetChildSettingsSecretTypoRefused(t *testing.T) {
	t.Run("without a database", func(t *testing.T) {
		ck := assert.NewAborting(t)
		c := secretTestController(nil)
		insertSecretChild(c, "c_kid", "", "c_kid", nil)
		ck.Require().NoError(c.st.Update("c_kid", func(s *childstore.Session) { s.OwnerUserID = "u_settings" }))

		literal := []string{"github"}
		_, err := c.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{Secrets: &literal})
		msg := wantInvalidArgs(t, err)
		ck.Eq("secrets need a database", msg, "a literal with no store is refused")
		ck.True(settingsSnapshot(t, c, "c_kid").SecretSet == nil, "nothing is stored on refusal")
	})

	t.Run("unknown literal against live definitions", func(t *testing.T) {
		ck := assert.NewAborting(t)
		st, owner := secretTestStore(t)
		putSecretDefinition(t, st, owner, "github")
		c := secretTestController(st)
		insertSecretChild(c, "c_kid", "", "c_kid", nil)
		ck.Require().NoError(c.st.Update("c_kid", func(s *childstore.Session) { s.OwnerUserID = owner }))

		typo := []string{"gihtub"}
		_, err := c.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{Secrets: &typo})
		msg := wantInvalidArgs(t, err)
		ck.StrContains(msg, `unknown secret "gihtub"`, "typo refusal")
		ck.True(settingsSnapshot(t, c, "c_kid").SecretSet == nil, "the typo must not be stored")

		known := []string{"github"}
		res, err := c.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{Secrets: &known})
		ck.Require().NoError(err, "a live literal is accepted")
		ck.Require().NotNil(res.Secrets, "result echoes the secrets")
		ck.EqDeep(known, *res.Secrets, "result secrets")
		ck.EqDeep(known, settingsSnapshot(t, c, "c_kid").SecretSet, "stored secret set")
	})
}

func TestSetChildSettingsSecretsStillNarrowedByAncestors(t *testing.T) {
	ck := assert.NewAborting(t)
	c := secretTestController(nil)
	insertSecretChild(c, "c_parent", "", "c_parent", []string{"github"})
	insertSecretChild(c, "c_child", "c_parent", "c_parent", []string{"github"})
	ck.Require().NoError(c.st.Update("c_child", func(s *childstore.Session) { s.OwnerUserID = "u_settings" }))
	c.lineage = settingsStoredLineage{c: c}

	all := []string{"all"}
	_, err := c.SetChildSettings(context.Background(), "c_child", protocol.SettingsChange{Secrets: &all})
	ck.Require().NoError(err, "widen the child's own set")

	owner, chain, err := c.secretChain(context.Background(), "c_child")
	ck.Require().NoError(err, "secret chain")
	ck.Eq("u_settings", owner, "chain owner")
	ck.Require().Len(chain, 2, "own set then the parent's")
	ck.EqDeep([]string{"all"}, chain[0], "the child's widened own set")
	ck.EqDeep([]string{"github"}, chain[1], "the parent's narrowing")
	ck.False(secrets.ChainAllows(chain, "npm"), "a name the parent does not hold stays refused")
	ck.True(secrets.ChainAllows(chain, "github"), "a name the parent holds is allowed")
}

func TestSetChildSettingsSecretsRefusedForNativeClaudeAndOwnerless(t *testing.T) {
	ctx := context.Background()
	secretSet := []string{"all"}

	t.Run("ownerless", func(t *testing.T) {
		ck := assert.NewAborting(t)
		ctrl := newTestController(t)
		res, err := ctrl.Spawn(ctx, spawnNotifyReq(t, "", ""), users.Identity{})
		ck.Require().NoError(err, "spawn ownerless claude child")
		ck.Eq("", settingsSnapshot(t, ctrl, res.ChildID).OwnerUserID, "the fixture child must be ownerless")

		_, err = ctrl.SetChildSettings(ctx, res.ChildID, protocol.SettingsChange{Secrets: &secretSet})
		msg := wantInvalidArgs(t, err)
		ck.Eq("secrets require an owned agent", msg, "ownerless refusal")
	})

	t.Run("native claude", func(t *testing.T) {
		ck := assert.NewAborting(t)
		ctrl := newTestController(t)
		res, err := ctrl.Spawn(ctx, spawnNotifyReq(t, "", ""), users.Identity{UserID: "u_owner"})
		ck.Require().NoError(err, "spawn owned claude child")
		snap := settingsSnapshot(t, ctrl, res.ChildID)
		ck.Eq(protocol.KindClaude, snap.Kind, "fixture kind")
		ck.NotEq(protocol.WorkspaceToolsRafiki, snap.WorkspaceTools, "fixture child must be in native mode")

		_, err = ctrl.SetChildSettings(ctx, res.ChildID, protocol.SettingsChange{Secrets: &secretSet})
		msg := wantInvalidArgs(t, err)
		ck.Eq(secretSetNativeRefusal, msg, "native claude refusal")
	})
}

func TestSetChildSettingsSecretsApplyToNextChainRead(t *testing.T) {
	ck := assert.NewAborting(t)
	c := secretTestController(nil)
	insertSecretChild(c, "c_kid", "", "c_kid", []string{"github"})
	ck.Require().NoError(c.st.Update("c_kid", func(s *childstore.Session) { s.OwnerUserID = "u_settings" }))
	c.lineage = settingsStoredLineage{c: c}

	all := []string{"all"}
	_, err := c.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{Secrets: &all})
	ck.Require().NoError(err, "set secrets")

	owner, chain, err := c.secretChain(context.Background(), "c_kid")
	ck.Require().NoError(err, "the next chain read")
	ck.Eq("u_settings", owner, "chain owner")
	ck.Require().Len(chain, 1, "own set only")
	ck.EqDeep([]string{"all"}, chain[0], "the chain read sees the new own set with no restart")
}

func TestSetChildSettingsPresentEmptySecretsClears(t *testing.T) {
	ck := assert.NewAborting(t)
	c := secretTestController(nil)
	insertSecretChild(c, "c_kid", "", "c_kid", []string{"github"})
	ck.Require().NoError(c.st.Update("c_kid", func(s *childstore.Session) { s.OwnerUserID = "u_settings" }))
	c.lineage = settingsStoredLineage{c: c}

	notify := protocol.NotifyAll
	_, err := c.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{Notify: &notify})
	ck.Require().NoError(err, "absent secrets change")
	ck.EqDeep([]string{"github"}, settingsSnapshot(t, c, "c_kid").SecretSet, "absent secrets must leave the stored set")

	empty := []string{}
	res, err := c.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{Secrets: &empty})
	ck.Require().NoError(err, "present-empty secrets clears")
	ck.Require().NotNil(res.Secrets, "result echoes the cleared set")
	ck.Len(*res.Secrets, 0, "result secrets are empty")
	snap := settingsSnapshot(t, c, "c_kid")
	ck.True(snap.SecretSet != nil, "the stored set must be non-nil empty, not absent")
	ck.Len(snap.SecretSet, 0, "the stored set is cleared")
}

func TestSetChildSettingsNotifyGatesTurnEnd(t *testing.T) {
	ck := assert.NewAborting(t)
	c, clk, cap := settleFixture(t)

	quiet := protocol.NotifyResult
	res, err := c.SetChildSettings(context.Background(), "c_w1", protocol.SettingsChange{Notify: &quiet})
	ck.Require().NoError(err, "set notify result")
	ck.Require().NotNil(res.Notify, "result echoes notify")
	ck.Eq(protocol.NotifyResult, *res.Notify, "result notify")
	ck.Eq(protocol.NotifyResult, settingsSnapshot(t, c, "c_w1").NotifyPolicy, "stored notify")

	c.notifyTurnEnd("c_w1")
	clk.Advance(6 * time.Second)
	ck.Empty(coordBatches(cap), "a quiet child's clean turn-end settle must be dropped")

	all := protocol.NotifyAll
	res, err = c.SetChildSettings(context.Background(), "c_w1", protocol.SettingsChange{Notify: &all})
	ck.Require().NoError(err, "set notify all")
	ck.Eq(protocol.NotifyAll, *res.Notify, "result notify is normalized")
	ck.Eq("", settingsSnapshot(t, c, "c_w1").NotifyPolicy, "all is stored as the empty default")

	c.notifyTurnEnd("c_w1")
	clk.Advance(6 * time.Second)
	ck.Len(coordBatches(cap), 1, "clearing the quiet policy delivers the turn-end settle")
}

func TestSetChildSettingsNotifyInvalid(t *testing.T) {
	ck := assert.NewAborting(t)
	c, _, _ := settleFixture(t)

	bad := "none"
	_, err := c.SetChildSettings(context.Background(), "c_w1", protocol.SettingsChange{Notify: &bad})
	msg := wantInvalidArgs(t, err)
	ck.Eq(`notify "none" is not one of "all", "result"`, msg, "invalid notify refusal")
	ck.Eq("", settingsSnapshot(t, c, "c_w1").NotifyPolicy, "the stored notify is unchanged")
}

func TestSetChildSettingsExitedChildSendsNoNotice(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newInstallFixture(t)
	log := attachSteerLog(f.ctrl)
	store := &setRecordStore{}
	f.ctrl.setWriter = store
	seedSetExecutor(f, "exec-A", "alpha", installTestOwner)
	seedSetExecutor(f, "exec-B", "beta", installTestOwner)
	seedSetChild(t, f, "c_kid", installTestOwner, protocol.StatusExited, []string{"exec-A"})

	refs := []string{"exec-B"}
	_, err := f.ctrl.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{Executors: &refs})
	ck.Require().NoError(err, "edit an exited child")
	waitPersists(t, f.ctrl)

	ck.EqDeep([]string{"exec-B"}, settingsSnapshot(t, f.ctrl, "c_kid").ExecutorSet, "the edit lands on the row")
	ck.Empty(log.of("c_kid"), "an exited child is sent no notice")
	stored, ok := store.stored("c_kid")
	ck.True(ok, "the exited child's set is persisted for resume")
	ck.EqDeep([]string{"exec-B"}, stored, "persisted set")
}

func TestSetChildSettingsNativeRefused(t *testing.T) {
	ck := assert.NewAborting(t)
	f, _, _ := settingsExecutorFixture(t, []string{"exec-A"})
	thread := seedNativeThread(t, f, "c_kid", "t1")

	notify := protocol.NotifyResult
	_, err := f.ctrl.SetChildSettings(context.Background(), thread, protocol.SettingsChange{Notify: &notify})
	msg := wantInvalidArgs(t, err)
	ck.Eq("native subagents have no settings of their own; change their parent", msg, "native refusal")
	ck.Eq("", settingsSnapshot(t, f.ctrl, thread).NotifyPolicy, "nothing is stored")
}

func TestSetChildSettingsUnknownChildNotFound(t *testing.T) {
	ck := assert.NewAborting(t)
	c := secretTestController(nil)

	notify := protocol.NotifyResult
	_, err := c.SetChildSettings(context.Background(), "c_missing", protocol.SettingsChange{Notify: &notify})
	ce := settingsControllerError(t, err)
	ck.Eq(protocol.ErrNotFound, ce.Code, "unknown child code")
	ck.Eq("agent c_missing is not registered", ce.Message, "unknown child message")
}

func TestSetChildSettingsPersistsSecretsAndNotifyThroughTargetedWriter(t *testing.T) {
	ck := assert.NewAborting(t)
	c := secretTestController(nil)
	insertSecretChild(c, "c_kid", "", "c_kid", []string{"github"})
	ck.Require().NoError(c.st.Update("c_kid", func(s *childstore.Session) { s.OwnerUserID = "u_settings" }))
	writer := &recordingSettingsWriter{}
	c.settingsWriter = writer

	quiet := protocol.NotifyResult
	all := []string{"all"}
	_, err := c.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{Secrets: &all, Notify: &quiet})
	ck.Require().NoError(err, "set secrets and notify")
	ck.Eq(1, writer.calls(), "one combined targeted write for both fields")
	got := writer.last()
	ck.Eq("c_kid", writer.ids[0], "targeted write child id")
	ck.False(got.ClearSelector, "an executor-free edit clears no selector")
	ck.Require().NotNil(got.SecretSet, "the secrets field is present")
	ck.EqDeep([]string{"all"}, *got.SecretSet, "secret set written")
	ck.Require().NotNil(got.NotifyPolicy, "the notify field is present")
	ck.Eq(protocol.NotifyResult, *got.NotifyPolicy, "notify policy written")
}

func TestSetChildSettingsPersistFailureIsReported(t *testing.T) {
	ck := assert.NewAborting(t)
	c := secretTestController(nil)
	insertSecretChild(c, "c_kid", "", "c_kid", nil)
	c.settingsWriter = &recordingSettingsWriter{err: errors.New("child store settings write failed")}

	notify := protocol.NotifyResult
	_, err := c.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{Notify: &notify})
	ce := settingsControllerError(t, err)
	ck.Eq(protocol.ErrInternal, ce.Code, "persist failure code")
	ck.StrContains(ce.Message, "could not be persisted", "persist failure names the loss on restart")
	ck.StrContains(ce.Message, "child store settings write failed", "persist failure carries the cause")
	ck.Eq(protocol.NotifyResult, settingsSnapshot(t, c, "c_kid").NotifyPolicy, "the in-memory setting is applied")
}

// TestSetChildSettingsPersistFailureStillAnnouncesSecrets pins the notice order:
// the in-memory change is live, so a live child is told before the RPC reports
// the persist failure.
func TestSetChildSettingsPersistFailureStillAnnouncesSecrets(t *testing.T) {
	ck := assert.NewAborting(t)
	c := secretTestController(nil)
	insertSecretChild(c, "c_kid", "", "c_kid", []string{"github"})
	ck.Require().NoError(c.st.Update("c_kid", func(s *childstore.Session) { s.OwnerUserID = "u_settings" }))
	log := attachSteerLog(c)
	c.settingsWriter = &recordingSettingsWriter{err: errors.New("child store settings write failed")}

	all := []string{"all"}
	_, err := c.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{Secrets: &all})
	ce := settingsControllerError(t, err)
	ck.Eq(protocol.ErrInternal, ce.Code, "persist failure code")
	ck.StrContains(ce.Message, "could not be persisted", "persist failure message")
	ck.EqDeep([]string{"all"}, settingsSnapshot(t, c, "c_kid").SecretSet, "the in-memory secret set is applied")
	ck.EqDeep([]string{secretSetChangedNotice(all)}, log.of("c_kid"), "a live child is still told about the live secret change")
}

func TestSetChildSettingsNoticeNeverCarriesAValue(t *testing.T) {
	t.Run("patterns only", func(t *testing.T) {
		ck := assert.NewAborting(t)
		c := secretTestController(nil)
		insertSecretChild(c, "c_kid", "", "c_kid", nil)
		ck.Require().NoError(c.st.Update("c_kid", func(s *childstore.Session) { s.OwnerUserID = "u_settings" }))
		log := attachSteerLog(c)

		all := []string{"all"}
		_, err := c.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{Secrets: &all})
		ck.Require().NoError(err, "set secrets")
		ck.EqDeep([]string{secretSetChangedNotice(all)}, log.of("c_kid"), "the notice names the patterns")
	})

	t.Run("definition value never reaches the notice", func(t *testing.T) {
		ck := assert.NewAborting(t)
		f := newSecretResolveFixture(t, nil)
		log := attachSteerLog(f.c)
		f.putSealedSecret(t, "github", "GitHub token",
			[]secrets.Field{{Key: "token", Env: "GH_TOKEN", Scrub: true}},
			map[string]string{"token": "ghp_secret_value"})

		patterns := []string{"github"}
		_, err := f.c.SetChildSettings(context.Background(), "c_child", protocol.SettingsChange{Secrets: &patterns})
		ck.Require().NoError(err, "set secrets")
		got := log.of("c_child")
		ck.Require().Len(got, 1, "one secret notice")
		ck.Eq(secretSetChangedNotice(patterns), got[0], "the notice names the pattern")
		ck.StrContains(got[0], "github", "the notice names the pattern")
		ck.False(strings.Contains(got[0], "ghp_secret_value"), "the notice must not carry a secret value")
	})
}

func TestSettingsMutationContextWarningStoresAndEchoes(t *testing.T) {
	ck := assert.NewAborting(t)
	c := secretTestController(nil)
	insertSecretChild(c, "c_kid", "", "c_kid", nil)
	writer := &recordingSettingsWriter{}
	c.settingsWriter = writer

	value := "0.6"
	res, err := c.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{ContextWarning: &value})
	ck.Require().NoError(err, "set context warning")
	ck.Require().NotNil(res.ContextWarning, "result echoes context_warning")
	ck.Eq("0.6", *res.ContextWarning, "result context_warning")
	ck.Eq(0.6, settingsSnapshot(t, c, "c_kid").ContextWarning, "stored context warning")
	ck.Eq(1, writer.calls(), "one targeted write")
	got := writer.last()
	ck.Require().NotNil(got.ContextWarning, "the context_warning field is present")
	ck.Eq(0.6, *got.ContextWarning, "context warning written")
}

func TestSettingsMutationContextWarningDefaultClears(t *testing.T) {
	ck := assert.NewAborting(t)
	c := secretTestController(nil)
	insertSecretChild(c, "c_kid", "", "c_kid", nil)
	writer := &recordingSettingsWriter{}
	c.settingsWriter = writer

	value := "0.6"
	_, err := c.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{ContextWarning: &value})
	ck.Require().NoError(err, "set context warning")

	def := protocol.ContextWarningDefault
	res, err := c.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{ContextWarning: &def})
	ck.Require().NoError(err, "clear context warning")
	ck.Require().NotNil(res.ContextWarning, "result echoes context_warning")
	ck.Eq("default", *res.ContextWarning, "result context_warning")
	ck.Eq(0.0, settingsSnapshot(t, c, "c_kid").ContextWarning, "stored context warning is the adaptive default")
	got := writer.last()
	ck.Require().NotNil(got.ContextWarning, "the context_warning field is present")
	ck.Eq(0.0, *got.ContextWarning, "zero is written to clear the column")
}

func TestSettingsMutationContextWarningRefusals(t *testing.T) {
	ck := assert.NewAborting(t)
	c := secretTestController(nil)
	insertSecretChild(c, "c_kid", "", "c_kid", nil)
	writer := &recordingSettingsWriter{}
	c.settingsWriter = writer

	value := "0.6"
	_, err := c.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{ContextWarning: &value})
	ck.Require().NoError(err, "seed context warning")

	for _, bad := range []string{"", "0", "0.2", "0.95", "abc"} {
		t.Run(fmt.Sprintf("%q", bad), func(t *testing.T) {
			sub := assert.NewAborting(t)
			_, err := c.SetChildSettings(context.Background(), "c_kid", protocol.SettingsChange{ContextWarning: &bad})
			msg := wantInvalidArgs(t, err)
			sub.Eq(fmt.Sprintf("context_warning %q is not %q or a number from %g to %g", bad, protocol.ContextWarningDefault, protocol.ContextWarningMin, protocol.ContextWarningMax),
				msg, "invalid context_warning refusal")
			sub.Eq(0.6, settingsSnapshot(t, c, "c_kid").ContextWarning, "the stored level is unchanged")
			sub.Eq(1, writer.calls(), "a refusal writes nothing")
		})
	}
}

func TestSettingsMutationContextWarningSummaryShowsIt(t *testing.T) {
	ck := assert.NewAborting(t)
	snap := childstore.Snapshot{ChildID: "c_1", Status: protocol.StatusIdle, ContextWarning: 0.6}
	cs := snapshotToSummary(snap, nil, nil)
	ck.Eq("0.6", cs.ContextWarning, "summary context warning")

	snap.ContextWarning = 0
	cs = snapshotToSummary(snap, nil, nil)
	ck.Eq("", cs.ContextWarning, "the adaptive default is empty on the summary")
}

// TestSetChildSettingsProviderKeysUpdatesNativeChildren pins that a provider
// key selection change on a parent also updates its live native Task subagent
// rows, while other descendants stay unchanged.
func TestSetChildSettingsProviderKeysUpdatesNativeChildren(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := server.WithIdentity(context.Background(), &server.Identity{UserID: "owner-a", Username: "owner-a", Via: server.ProvenanceUser})
	store := newFakeProviderKeyStore()
	store.add("owner-a", "anthropic", "acme", "sk-acme-123456", false)
	store.add("owner-a", "anthropic", "personal", "sk-personal-123456", false)
	ctrl := newTestController(t)
	ctrl.providers = providerKeyTestSet("http://127.0.0.1:1")
	ctrl.SetProviderKeys(newProviderKeys(store, func() *providers.Set { return ctrl.providers }))
	recorder := &recordingSettingsWriter{}
	ctrl.settingsWriter = recorder

	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_parent", Kind: protocol.KindClaude, Status: protocol.StatusIdle,
		OwnerUserID: "owner-a", ProviderKeys: map[string]string{"anthropic": "acme"},
		Labels: map[string]string{},
	})
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_native", Kind: protocol.KindClaude, Status: protocol.StatusIdle, Native: true,
		OwnerUserID: "owner-a", ProviderKeys: map[string]string{"anthropic": "acme"},
		Labels: map[string]string{childstore.LabelParent: "c_parent"},
	})
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_desc", Kind: protocol.KindClaude, Status: protocol.StatusIdle,
		OwnerUserID: "owner-a", ProviderKeys: map[string]string{"anthropic": "acme"},
		Labels: map[string]string{childstore.LabelParent: "c_parent"},
	})

	change := map[string]string{"anthropic": "personal"}
	res, err := ctrl.SetChildSettings(ctx, "c_parent", protocol.SettingsChange{ProviderKeys: &change})
	ck.Require().NoError(err, "SetChildSettings")
	ck.EqDeep(map[string]string{"anthropic": "personal"}, *res.ProviderKeys, "result")
	ck.Eq("personal", providerKeysOf(t, ctrl, "c_parent")["anthropic"], "parent updated")
	ck.Eq("personal", providerKeysOf(t, ctrl, "c_native")["anthropic"], "native child updated")
	ck.Eq("acme", providerKeysOf(t, ctrl, "c_desc")["anthropic"], "descendant unchanged")
	ck.True(recorder.calls() >= 2, "settings writes for parent and native child = %d", recorder.calls())
	wroteNative := false
	for _, w := range recorder.writes {
		if w.ProviderKeys != nil && (*w.ProviderKeys)["anthropic"] == "personal" {
			wroteNative = true
		}
	}
	ck.True(wroteNative, "the native child's provider_keys column was persisted")
}

// TestSetChildSettingsProviderKeysOwnership pins the F5 rule: on an owned
// child only that child's owner may change provider_keys, including to
// central, and a refusal leaves every other setting in the request unapplied.
func TestSetChildSettingsProviderKeysOwnership(t *testing.T) {
	setup := func(t *testing.T) (*Controller, *fakeProviderKeyStore) {
		t.Helper()
		store := newFakeProviderKeyStore()
		store.add("owner-a", "anthropic", "acme", "sk-acme-123456", false)
		store.add("owner-a", "anthropic", "personal", "sk-personal-123456", false)
		ctrl, _ := newProviderKeyFixture(t, store)
		ctrl.st.Insert(&childstore.Session{
			ChildID: "c_kid", Kind: protocol.KindClaude, Status: protocol.StatusIdle, OwnerUserID: "owner-a",
			ProviderKeys: map[string]string{"anthropic": "acme"}, Labels: map[string]string{},
		})
		return ctrl, store
	}
	ownerCtx := server.WithIdentity(context.Background(), &server.Identity{UserID: "owner-a", Username: "owner-a", Via: server.ProvenanceUser})
	otherCtx := server.WithIdentity(context.Background(), &server.Identity{UserID: "owner-b", Username: "owner-b", Via: server.ProvenanceUser})
	adminCtx := server.WithIdentity(context.Background(), &server.Identity{UserID: "admin-x", Username: "admin-x", IsAdmin: true, Via: server.ProvenanceUser})

	const exact = "provider keys can only be changed by this agent's owner"

	t.Run("owner allowed", func(t *testing.T) {
		ck := assert.NewAborting(t)
		ctrl, _ := setup(t)
		change := map[string]string{"anthropic": "personal"}
		_, err := ctrl.SetChildSettings(ownerCtx, "c_kid", protocol.SettingsChange{ProviderKeys: &change})
		ck.Require().NoError(err, "owner change")
		ck.Eq("personal", providerKeysOf(t, ctrl, "c_kid")["anthropic"], "owner's change applied")
	})

	for _, tc := range []struct {
		name string
		ctx  context.Context
	}{
		{"other user refused", otherCtx},
		{"admin refused", adminCtx},
		{"local socket nil identity refused", context.Background()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ctrl, _ := setup(t)
			change := map[string]string{"anthropic": "personal"}
			_, err := ctrl.SetChildSettings(tc.ctx, "c_kid", protocol.SettingsChange{ProviderKeys: &change})
			ck.Eq(protocol.ErrPermissionDenied, controllerErrorCode(t, err), "error code (%v)", err)
			ck.Eq(exact, err.Error(), "exact refusal text")
			ck.Eq("acme", providerKeysOf(t, ctrl, "c_kid")["anthropic"], "refused change applied")
		})
	}

	t.Run("central change refused", func(t *testing.T) {
		ck := assert.NewAborting(t)
		ctrl, _ := setup(t)
		change := map[string]string{"anthropic": providerkeys.Central}
		_, err := ctrl.SetChildSettings(otherCtx, "c_kid", protocol.SettingsChange{ProviderKeys: &change})
		ck.Eq(protocol.ErrPermissionDenied, controllerErrorCode(t, err), "error code (%v)", err)
		ck.Eq(exact, err.Error(), "exact refusal text")
		ck.Eq("acme", providerKeysOf(t, ctrl, "c_kid")["anthropic"], "refused central change applied")
	})

	t.Run("mixed admin request changes nothing", func(t *testing.T) {
		ck := assert.NewAborting(t)
		ctrl, _ := setup(t)
		keys := map[string]string{"anthropic": "personal"}
		notify := protocol.NotifyResult
		_, err := ctrl.SetChildSettings(adminCtx, "c_kid", protocol.SettingsChange{
			ProviderKeys: &keys,
			Notify:       &notify,
		})
		ck.Eq(protocol.ErrPermissionDenied, controllerErrorCode(t, err), "error code (%v)", err)
		ck.Eq(exact, err.Error(), "exact refusal text")
		snap, ok := ctrl.st.Get("c_kid")
		ck.Require().True(ok, "child still present")
		ck.Eq("", snap.NotifyPolicy, "notify setting was not applied")
		ck.Eq("acme", snap.ProviderKeys["anthropic"], "provider keys were not applied")
	})

	t.Run("ownerless child keeps existing callers", func(t *testing.T) {
		ck := assert.NewAborting(t)
		store := newFakeProviderKeyStore()
		ctrl, _ := newProviderKeyFixture(t, store)
		ctrl.st.Insert(&childstore.Session{
			ChildID: "c_unowned", Kind: protocol.KindClaude, Status: protocol.StatusIdle,
			OwnerUserID: "", ProviderKeys: nil, Labels: map[string]string{},
		})
		central := map[string]string{"anthropic": providerkeys.Central}
		_, err := ctrl.SetChildSettings(context.Background(), "c_unowned", protocol.SettingsChange{ProviderKeys: &central})
		ck.Require().NoError(err, "ownerless central change by the local socket")
	})
}

// gatedSettingsWriter lets a test hold the first persist inside the settings
// critical section and then inspect the durable writes in completion order.
type gatedSettingsWriter struct {
	mu           sync.Mutex
	calls        int
	childIDs     []string
	writes       []childstore.SettingsWrite
	firstEntered chan struct{}
	releaseFirst chan struct{}
}

func (w *gatedSettingsWriter) SetChildSettings(_ context.Context, childID string, write childstore.SettingsWrite) error {
	w.mu.Lock()
	w.calls++
	call := w.calls
	w.mu.Unlock()
	if call == 1 {
		close(w.firstEntered)
		<-w.releaseFirst
	}
	w.mu.Lock()
	w.childIDs = append(w.childIDs, childID)
	w.writes = append(w.writes, write)
	w.mu.Unlock()
	return nil
}

func (w *gatedSettingsWriter) lastKeysFor(childID string) map[string]string {
	w.mu.Lock()
	defer w.mu.Unlock()
	for i := len(w.writes) - 1; i >= 0; i-- {
		if w.childIDs[i] == childID && w.writes[i].ProviderKeys != nil {
			return *w.writes[i].ProviderKeys
		}
	}
	return nil
}

// TestSetChildSettingsSerializesPersistAndNative pins that the merge, persist
// and native-row propagation are one serialized critical section: a second
// partial change cannot run while the first persist is still in flight, so
// memory, durable rows and native rows agree with the last accepted change.
func TestSetChildSettingsSerializesPersistAndNative(t *testing.T) {
	ck := assert.NewAborting(t)
	store := newFakeProviderKeyStore()
	store.add("owner-a", "anthropic", "personal", "sk-personal-123456", false)
	store.add("owner-a", "openrouter", "other", "sk-other-123456", false)
	store.add("owner-a", "anthropic", "acme", "sk-acme-123456", false)
	store.add("owner-a", "openrouter", "work", "sk-work-123456", false)
	ctrl, _ := newProviderKeyFixture(t, store)
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_conc", Kind: protocol.KindClaude, Status: protocol.StatusIdle, OwnerUserID: "owner-a",
		ProviderKeys: map[string]string{"anthropic": "acme", "openrouter": "work"}, Labels: map[string]string{},
	})
	ctrl.st.Insert(&childstore.Session{
		ChildID: "c_native", Kind: protocol.KindClaude, Status: protocol.StatusIdle, Native: true, OwnerUserID: "owner-a",
		ProviderKeys: map[string]string{"anthropic": "acme", "openrouter": "work"},
		Labels:       map[string]string{childstore.LabelParent: "c_conc"},
	})
	writer := &gatedSettingsWriter{firstEntered: make(chan struct{}), releaseFirst: make(chan struct{})}
	ctrl.settingsWriter = writer

	sem := make(chan struct{}, 1)
	var gateCalls atomic.Int32
	attempts := make(chan int32, 4)
	releaseSecond := make(chan struct{})
	ctrl.settingsLock = func() func() {
		n := gateCalls.Add(1)
		attempts <- n
		if n == 2 {
			<-releaseSecond
		}
		sem <- struct{}{}
		return func() { <-sem }
	}

	ownerCtx := server.WithIdentity(context.Background(), &server.Identity{UserID: "owner-a", Username: "owner-a", Via: server.ProvenanceUser})
	changeA := map[string]string{"anthropic": "personal"}
	changeB := map[string]string{"openrouter": "other"}
	aDone := make(chan error, 1)
	go func() {
		_, err := ctrl.SetChildSettings(ownerCtx, "c_conc", protocol.SettingsChange{ProviderKeys: &changeA})
		aDone <- err
	}()
	<-writer.firstEntered

	bDone := make(chan error, 1)
	go func() {
		_, err := ctrl.SetChildSettings(ownerCtx, "c_conc", protocol.SettingsChange{ProviderKeys: &changeB})
		bDone <- err
	}()
	for {
		select {
		case n := <-attempts:
			if n == 2 {
				goto secondAtGate
			}
		case err := <-bDone:
			t.Fatalf("second settings change ran while the first persist was blocked: err=%v", err)
		}
	}
secondAtGate:
	close(writer.releaseFirst)
	ck.NoError(<-aDone, "first change")
	close(releaseSecond)
	ck.NoError(<-bDone, "second change")

	want := map[string]string{"anthropic": "personal", "openrouter": "other"}
	ck.EqDeep(want, providerKeysOf(t, ctrl, "c_conc"), "parent memory selection")
	ck.EqDeep(want, providerKeysOf(t, ctrl, "c_native"), "native memory selection")
	ck.EqDeep(want, writer.lastKeysFor("c_conc"), "parent durable selection")
	ck.EqDeep(want, writer.lastKeysFor("c_native"), "native durable selection")
}

// TestSetChildSettingsClaudeSelectionStoresAndEchoes pins the store half of a
// claude tool-selection edit: both lists land on the session, in the targeted
// column write, and in the result, with nil and empty kept distinct.
func TestSetChildSettingsClaudeSelectionStoresAndEchoes(t *testing.T) {
	ck := assert.NewAborting(t)
	c := secretTestController(nil)
	c.st.Insert(&childstore.Session{
		ChildID: "c_claude", Kind: protocol.KindClaude, Status: protocol.StatusIdle,
		StartedAt: time.Now(), ClaudeMCPServers: []string{"linear"}, ClaudeTools: []string{"Skill"},
	})
	writer := &recordingSettingsWriter{}
	c.settingsWriter = writer

	servers := []string{"linear", "claude_docs"}
	tools := []string{"Skill", "WebSearch"}
	res, err := c.SetChildSettings(context.Background(), "c_claude", protocol.SettingsChange{
		ClaudeMCPServers: &servers,
		ClaudeTools:      &tools,
	})
	ck.Require().NoError(err, "set claude selection")
	ck.Require().NotNil(res.ClaudeMCPServers, "result echoes claude_mcp_servers")
	ck.EqDeep(servers, *res.ClaudeMCPServers, "result servers")
	ck.Require().NotNil(res.ClaudeTools, "result echoes claude_tools")
	ck.EqDeep(tools, *res.ClaudeTools, "result tools")

	snap := settingsSnapshot(t, c, "c_claude")
	ck.EqDeep(servers, snap.ClaudeMCPServers, "stored servers")
	ck.EqDeep(tools, snap.ClaudeTools, "stored tools")
	ck.Eq(1, writer.calls(), "one targeted write")
	got := writer.last()
	ck.Require().NotNil(got.ClaudeMCPServers, "the servers field is present in the write")
	ck.EqDeep(servers, *got.ClaudeMCPServers, "servers written")
	ck.Require().NotNil(got.ClaudeTools, "the tools field is present in the write")
	ck.EqDeep(tools, *got.ClaudeTools, "tools written")

	// An absent list is left as stored; a present empty list stores none.
	empty := []string{}
	res, err = c.SetChildSettings(context.Background(), "c_claude", protocol.SettingsChange{ClaudeTools: &empty})
	ck.Require().NoError(err, "clear claude_tools")
	ck.Require().NotNil(res.ClaudeTools, "result echoes the cleared list")
	ck.Len(*res.ClaudeTools, 0, "result tools are empty")
	ck.Nil(res.ClaudeMCPServers, "an absent servers field is not echoed")
	snap = settingsSnapshot(t, c, "c_claude")
	ck.EqDeep(servers, snap.ClaudeMCPServers, "absent servers leave the stored list")
	ck.True(snap.ClaudeTools != nil, "the cleared list is present-and-empty, not absent")
	ck.Len(snap.ClaudeTools, 0, "stored tools are cleared")
	ck.Require().NotNil(writer.last().ClaudeTools, "tools present in the write")
	ck.Len(*writer.last().ClaudeTools, 0, "empty tools written")
	ck.Nil(writer.last().ClaudeMCPServers, "absent servers write no server column")
}

// A claude child's mcp_servers is the gateway server list its launch lists, so
// it is stored like the other two claude lists, echoed, and routed to the
// claude relaunch check rather than the fundi engine's tools frame.
func TestSetChildSettingsClaudeGatewayServersStoresAndEchoes(t *testing.T) {
	ck := assert.NewAborting(t)
	c := secretTestController(nil)
	c.st.Insert(&childstore.Session{
		ChildID: "c_claude_gw", Kind: protocol.KindClaude, Status: protocol.StatusIdle,
		StartedAt: time.Now(),
		MCPConfig: writeMCPConfig(t, `{"mcpServers":{"linear":{"command":"echo"}}}`),
	})
	frames := attachToolFrameLog(c)
	writer := &recordingSettingsWriter{}
	c.settingsWriter = writer

	servers := []string{"linear", "linear/get_issue"}
	res, err := c.SetChildSettings(context.Background(), "c_claude_gw", protocol.SettingsChange{MCPServerSet: &servers})
	ck.Require().NoError(err, "edit a claude child's gateway servers")
	ck.Require().NotNil(res.MCPServerSet, "result echoes mcp_servers")
	ck.EqDeep(servers, *res.MCPServerSet, "result servers")
	ck.EqDeep(servers, settingsSnapshot(t, c, "c_claude_gw").MCPServerSet, "stored servers")
	ck.Eq(1, writer.calls(), "one targeted write")
	ck.Require().NotNil(writer.last().MCPServerSet, "the mcp_servers column is written")
	ck.EqDeep(servers, *writer.last().MCPServerSet, "servers written")
	ck.Len(frames.snapshot(), 0, "a claude edit sends no fundi tools frame")

	// A present empty list stores none, never absent.
	empty := []string{}
	res, err = c.SetChildSettings(context.Background(), "c_claude_gw", protocol.SettingsChange{MCPServerSet: &empty})
	ck.Require().NoError(err, "clear the claude gateway servers")
	ck.Require().NotNil(res.MCPServerSet, "result echoes the cleared list")
	ck.Len(*res.MCPServerSet, 0, "result servers are empty")
	snap := settingsSnapshot(t, c, "c_claude_gw")
	ck.True(snap.MCPServerSet != nil, "the cleared list is present-and-empty, not absent")
	ck.Len(snap.MCPServerSet, 0, "stored servers are cleared")
	ck.Require().NotNil(writer.last().MCPServerSet, "the cleared list is written")
	ck.Len(*writer.last().MCPServerSet, 0, "empty servers written")
}

// An extra_args flag that wins over the selection flags makes a tool-selection
// edit a stored choice the process would not run with, so the edit is refused
// naming the flag; --mcp-config still allows the edit.
func TestSetChildSettingsClaudeSelectionRefusedWhileExtraArgsOwnsTheFlags(t *testing.T) {
	ck := assert.NewAborting(t)
	c := secretTestController(nil)
	writer := &recordingSettingsWriter{}
	c.settingsWriter = writer
	servers := []string{"linear"}
	tools := []string{"Skill"}
	for _, tc := range []struct {
		name   string
		status protocol.Status
		extra  []string
		change protocol.SettingsChange
		want   string
	}{
		{"servers with --tools", protocol.StatusIdle, []string{"--tools=Skill"},
			protocol.SettingsChange{ClaudeMCPServers: &servers},
			"claude_mcp_servers cannot be changed while extra_args carries --tools"},
		{"tools with --strict-mcp-config", protocol.StatusIdle, []string{"--strict-mcp-config"},
			protocol.SettingsChange{ClaudeTools: &tools},
			"claude_tools cannot be changed while extra_args carries --strict-mcp-config"},
		{"exited child keeps its extra_args", protocol.StatusExited, []string{"--tools", "Skill"},
			protocol.SettingsChange{ClaudeTools: &tools},
			"claude_tools cannot be changed while extra_args carries --tools"},
		{"both lists names the servers field", protocol.StatusIdle, []string{"-strict-mcp-config"},
			protocol.SettingsChange{ClaudeMCPServers: &servers, ClaudeTools: &tools},
			"claude_mcp_servers cannot be changed while extra_args carries --strict-mcp-config"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := "c_extra_" + strings.ReplaceAll(tc.name, " ", "_")
			c.st.Insert(&childstore.Session{
				ChildID: id, Kind: protocol.KindClaude, Status: tc.status,
				StartedAt: time.Now(), ExtraArgs: tc.extra,
				ClaudeMCPServers: []string{"claude_docs"}, ClaudeTools: []string{"Skill"},
			})
			_, err := c.SetChildSettings(context.Background(), id, tc.change)
			ck.Eq(tc.want, wantInvalidArgs(t, err), "refusal")
			ck.Eq(0, writer.calls(), "a refused edit writes nothing")
			snap := settingsSnapshot(t, c, id)
			ck.EqDeep([]string{"claude_docs"}, snap.ClaudeMCPServers, "servers left as stored")
		})
	}

	// --mcp-config does not replace the selection flags, so an edit is stored.
	c.st.Insert(&childstore.Session{
		ChildID: "c_extra_mcp_config", Kind: protocol.KindClaude, Status: protocol.StatusIdle,
		StartedAt: time.Now(), ExtraArgs: []string{"--mcp-config", "/tmp/mcp.json"},
	})
	_, err := c.SetChildSettings(context.Background(), "c_extra_mcp_config", protocol.SettingsChange{ClaudeTools: &tools})
	ck.Require().NoError(err, "--mcp-config leaves the selection flags in charge")
	ck.EqDeep([]string{"Skill"}, settingsSnapshot(t, c, "c_extra_mcp_config").ClaudeTools, "tools stored")
	ck.Eq(1, writer.calls(), "the allowed edit persisted")
}

// TestSetChildSettingsClaudeSelectionRefusals pins the kind gate and the
// validation: both happen before anything is stored.
func TestSetChildSettingsClaudeSelectionRefusals(t *testing.T) {
	ck := assert.NewAborting(t)
	c := secretTestController(nil)
	insertSecretChild(c, "c_fundi", "", "c_fundi", nil)
	c.st.Insert(&childstore.Session{
		ChildID: "c_claude", Kind: protocol.KindClaude, Status: protocol.StatusIdle,
		StartedAt: time.Now(), ClaudeTools: []string{"Skill"},
	})
	writer := &recordingSettingsWriter{}
	c.settingsWriter = writer

	servers := []string{"linear"}
	tools := []string{"Skill"}
	_, err := c.SetChildSettings(context.Background(), "c_fundi", protocol.SettingsChange{ClaudeMCPServers: &servers})
	ck.Eq("claude_mcp_servers applies only to claude children", wantInvalidArgs(t, err), "servers kind refusal")
	_, err = c.SetChildSettings(context.Background(), "c_fundi", protocol.SettingsChange{ClaudeTools: &tools})
	ck.Eq("claude_tools applies only to claude children", wantInvalidArgs(t, err), "tools kind refusal")

	badServers := []string{"not a server"}
	_, err = c.SetChildSettings(context.Background(), "c_claude", protocol.SettingsChange{ClaudeMCPServers: &badServers})
	ck.StrContains(wantInvalidArgs(t, err), "claude_mcp_servers entry", "invalid server refused")
	badTools := []string{"all", "Skill"}
	_, err = c.SetChildSettings(context.Background(), "c_claude", protocol.SettingsChange{ClaudeTools: &badTools})
	ck.StrContains(wantInvalidArgs(t, err), "cannot be combined", "invalid tools refused")
	ck.Eq(0, writer.calls(), "a refused edit writes nothing")
	snap := settingsSnapshot(t, c, "c_claude")
	ck.True(snap.ClaudeMCPServers == nil, "a refused servers edit stores nothing")
	ck.EqDeep([]string{"Skill"}, snap.ClaudeTools, "a refused tools edit leaves the stored list")
}

// toolFrameLog records the frames sendChildFrame writes, so a test can prove a
// tool edit sends exactly the tools frame and nothing else.
type toolFrameLog struct {
	mu     sync.Mutex
	frames []sentToolFrame
	err    error
}

type sentToolFrame struct {
	childID string
	body    string
}

func attachToolFrameLog(c *Controller) *toolFrameLog {
	l := &toolFrameLog{}
	c.sendFrameFn = func(childID string, frame json.RawMessage) error {
		l.mu.Lock()
		defer l.mu.Unlock()
		if l.err != nil {
			return l.err
		}
		l.frames = append(l.frames, sentToolFrame{childID: childID, body: string(frame)})
		return nil
	}
	return l
}

func (l *toolFrameLog) snapshot() []sentToolFrame {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]sentToolFrame(nil), l.frames...)
}

func (l *toolFrameLog) fail(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.err = err
}

// TestSetChildSettingsToolSelectionStoresAndTellsTheEngine pins the three
// states through the targeted settings write, the response echo and the one
// tools frame a live fundi child gets. It is a frame, not a steer: the engine
// writes its own message and must not start a turn.
func TestSetChildSettingsToolSelectionStoresAndTellsTheEngine(t *testing.T) {
	ck := assert.NewAborting(t)
	c := secretTestController(nil)
	insertSecretChild(c, "c_fundi", "", "c_fundi", nil)
	c.cm.Add("c_fundi", &child.Child{})
	frames := attachToolFrameLog(c)
	steers := attachSteerLog(c)
	writer := &recordingSettingsWriter{}
	c.settingsWriter = writer

	none := []string{}
	servers := []string{"lin*"}
	all := []string{"all"}
	res, err := c.SetChildSettings(context.Background(), "c_fundi", protocol.SettingsChange{
		ToolSet: &none, MCPServerSet: &servers, SkillSet: &all,
	})
	ck.Require().NoError(err, "SetChildSettings")

	snap := settingsSnapshot(t, c, "c_fundi")
	ck.Require().NotNil(snap.ToolSet, "present-empty stays none, never NULL")
	ck.Len(snap.ToolSet, 0, "none")
	ck.EqDeep([]string{"lin*"}, snap.MCPServerSet, "mcp servers")
	ck.EqDeep([]string{"all"}, snap.SkillSet, "skills")

	write := writer.last()
	ck.Require().NotNil(write.ToolSet, "the targeted writer carries tool_set")
	ck.Len(*write.ToolSet, 0, "writer none")
	ck.Require().NotNil(write.MCPServerSet, "the targeted writer carries mcp_server_set")
	ck.EqDeep([]string{"lin*"}, *write.MCPServerSet, "writer mcp servers")
	ck.Require().NotNil(write.SkillSet, "the targeted writer carries skill_set")
	ck.EqDeep([]string{"all"}, *write.SkillSet, "writer skills")

	ck.Require().NotNil(res.ToolSet, "the response echoes tools")
	ck.Len(*res.ToolSet, 0, "echo none")
	ck.Require().NotNil(res.MCPServerSet, "the response echoes mcp_servers")
	ck.EqDeep([]string{"lin*"}, *res.MCPServerSet, "echo mcp_servers")
	ck.Require().NotNil(res.SkillSet, "the response echoes skills")
	ck.EqDeep([]string{"all"}, *res.SkillSet, "echo skills")

	ck.EqDeep([]sentToolFrame{{childID: "c_fundi", body: `{"type":"tools"}`}}, frames.snapshot(),
		"a live fundi child gets the one tools frame")
	ck.Empty(steers.of("c_fundi"), "a tool edit never sends a steer")

	// An absent field leaves the stored lists alone and is not echoed.
	notify := "result"
	res, err = c.SetChildSettings(context.Background(), "c_fundi", protocol.SettingsChange{Notify: &notify})
	ck.Require().NoError(err, "a notify-only change")
	snap = settingsSnapshot(t, c, "c_fundi")
	ck.Len(snap.ToolSet, 0, "absent tools left the stored none")
	ck.EqDeep([]string{"lin*"}, snap.MCPServerSet, "absent mcp_servers left the stored list")
	ck.EqDeep([]string{"all"}, snap.SkillSet, "absent skills left the stored list")
	ck.Nil(res.ToolSet, "absent tools is not echoed")
	ck.Nil(writer.last().ToolSet, "absent tools is not written")
	ck.Len(frames.snapshot(), 1, "an unrelated change sends no tools frame")

	// Mid-turn is still live: the engine applies the edit when the turn ends.
	ck.Require().NoError(c.st.Update("c_fundi", func(s *childstore.Session) { s.Status = protocol.StatusStreaming }), "status")
	read := []string{"read"}
	_, err = c.SetChildSettings(context.Background(), "c_fundi", protocol.SettingsChange{ToolSet: &read})
	ck.Require().NoError(err, "an edit while streaming")
	ck.Len(frames.snapshot(), 2, "a mid-turn edit still sends the frame")
}

// TestSetChildSettingsToolSelectionUnchangedSendsNoFrame pins that a list sent
// back unchanged does not tell the engine anything.
func TestSetChildSettingsToolSelectionUnchangedSendsNoFrame(t *testing.T) {
	ck := assert.NewAborting(t)
	c := secretTestController(nil)
	insertSecretChild(c, "c_fundi", "", "c_fundi", nil)
	c.cm.Add("c_fundi", &child.Child{})
	frames := attachToolFrameLog(c)

	all := []string{"all"}
	_, err := c.SetChildSettings(context.Background(), "c_fundi", protocol.SettingsChange{ToolSet: &all})
	ck.Require().NoError(err, "first edit")
	ck.Len(frames.snapshot(), 1, "the first edit sends the frame")
	_, err = c.SetChildSettings(context.Background(), "c_fundi", protocol.SettingsChange{ToolSet: &all})
	ck.Require().NoError(err, "the same list again")
	ck.Len(frames.snapshot(), 1, "an unchanged list sends no frame")
}

// TestSetChildSettingsToolSelectionExitedChildSendsNoFrame pins that an exited
// child's edit is stored only: the next resume builds from it.
func TestSetChildSettingsToolSelectionExitedChildSendsNoFrame(t *testing.T) {
	ck := assert.NewAborting(t)
	c := secretTestController(nil)
	insertSecretChild(c, "c_fundi", "", "c_fundi", nil)
	frames := attachToolFrameLog(c)
	ck.Require().NoError(c.st.Update("c_fundi", func(s *childstore.Session) { s.Status = protocol.StatusExited }), "status")

	tools := []string{"bash"}
	res, err := c.SetChildSettings(context.Background(), "c_fundi", protocol.SettingsChange{ToolSet: &tools})
	ck.Require().NoError(err, "an exited child's edit")
	ck.EqDeep([]string{"bash"}, settingsSnapshot(t, c, "c_fundi").ToolSet, "stored for the resume")
	ck.Len(res.Warnings, 0, "no warning: nothing had to be sent")
	ck.Len(frames.snapshot(), 0, "an exited child has no engine to tell")
}

// TestSetChildSettingsToolSelectionSendFailureWarns pins that a stored edit
// whose frame could not be sent still succeeds, with the warning that names
// when it will apply.
func TestSetChildSettingsToolSelectionSendFailureWarns(t *testing.T) {
	ck := assert.NewAborting(t)
	c := secretTestController(nil)
	insertSecretChild(c, "c_fundi", "", "c_fundi", nil)
	c.cm.Add("c_fundi", &child.Child{})
	frames := attachToolFrameLog(c)
	frames.fail(errors.New("write failed"))

	tools := []string{"bash"}
	res, err := c.SetChildSettings(context.Background(), "c_fundi", protocol.SettingsChange{ToolSet: &tools})
	ck.Require().NoError(err, "a failed send does not fail the edit")
	ck.EqDeep([]string{"bash"}, settingsSnapshot(t, c, "c_fundi").ToolSet, "the change is stored")
	ck.Require().Len(res.Warnings, 1, "one warning")
	ck.Eq("the change is stored and applies when the agent is next resumed", res.Warnings[0], "warning text")
}

// TestSetChildSettingsToolSelectionRefusalsStoreNothing pins that every
// refusal happens before anything is stored, persisted or sent.
func TestSetChildSettingsToolSelectionRefusalsStoreNothing(t *testing.T) {
	ck := assert.NewAborting(t)
	c := secretTestController(nil)
	insertSecretChild(c, "c_fundi", "", "c_fundi", nil)
	c.cm.Add("c_fundi", &child.Child{})
	c.st.Insert(&childstore.Session{
		ChildID: "c_claude", Kind: protocol.KindClaude, Status: protocol.StatusIdle, StartedAt: time.Now(),
	})
	c.st.Insert(&childstore.Session{
		ChildID: "c_script", Kind: protocol.KindScript, Status: protocol.StatusIdle, StartedAt: time.Now(),
	})
	c.st.Insert(&childstore.Session{
		ChildID: "c_extra", Kind: protocol.KindFundi, Status: protocol.StatusIdle, StartedAt: time.Now(),
		ExtraArgs: []string{"--tools", "bash"},
	})
	c.st.Insert(&childstore.Session{
		ChildID: "c_claude_extra", Kind: protocol.KindClaude, Status: protocol.StatusIdle, StartedAt: time.Now(),
		ExtraArgs: []string{"--strict-mcp-config"},
	})
	frames := attachToolFrameLog(c)
	writer := &recordingSettingsWriter{}
	c.settingsWriter = writer

	one := []string{"bash"}
	allAndOne := []string{"all", "bash"}
	for _, tc := range []struct {
		child  string
		change protocol.SettingsChange
		want   string
	}{
		{"c_claude", protocol.SettingsChange{ToolSet: &one}, "tools applies only to fundi agents"},
		{"c_claude", protocol.SettingsChange{MCPServerSet: stringsP("nope")}, `no MCP server is named "nope"; run: rafiki mcp ls`},
		{"c_claude", protocol.SettingsChange{SkillSet: &one}, "skills applies only to fundi agents"},
		{"c_script", protocol.SettingsChange{ToolSet: &one}, "tools applies only to fundi agents"},
		{"c_script", protocol.SettingsChange{MCPServerSet: &one}, "mcp_servers applies only to fundi and claude agents"},
		{"c_script", protocol.SettingsChange{SkillSet: &one}, "skills applies only to fundi agents"},
		{"c_extra", protocol.SettingsChange{ToolSet: &one}, "tools cannot be changed while extra_args carries --tools"},
		{"c_claude_extra", protocol.SettingsChange{MCPServerSet: stringsP("linear")}, "mcp_servers cannot be changed while extra_args carries --strict-mcp-config"},
		{"c_fundi", protocol.SettingsChange{ToolSet: &allAndOne}, `tools: "all" cannot be combined with other names`},
		{"c_fundi", protocol.SettingsChange{ToolSet: stringsP("bsah")}, `no tool is named "bsah"`},
		{"c_fundi", protocol.SettingsChange{ToolSet: stringsP("call_tool")}, `no tool is named "call_tool"`},
		{"c_fundi", protocol.SettingsChange{MCPServerSet: stringsP("all", "lin*")}, `mcp_servers: "all" cannot be combined with other names`},
		{"c_fundi", protocol.SettingsChange{SkillSet: stringsP("all", "demo")}, `skills: "all" cannot be combined with other names`},
		{"c_fundi", protocol.SettingsChange{SkillSet: stringsP("nope")}, `no skill is named "nope"`},
	} {
		t.Run(tc.child+"/"+tc.want, func(t *testing.T) {
			_, err := c.SetChildSettings(context.Background(), tc.child, tc.change)
			ck.Eq(tc.want, wantInvalidArgs(t, err), "refusal text")
		})
	}
	ck.Eq(0, writer.calls(), "a refused edit writes nothing")
	ck.Len(frames.snapshot(), 0, "a refused edit sends no frame")
	fundi := settingsSnapshot(t, c, "c_fundi")
	ck.Nil(fundi.ToolSet, "a refused edit stores no tools")
	ck.Nil(fundi.MCPServerSet, "a refused edit stores no mcp servers")
	ck.Nil(fundi.SkillSet, "a refused edit stores no skills")
	claude := settingsSnapshot(t, c, "c_claude")
	ck.Nil(claude.ToolSet, "a refused claude edit stores no tools")
	ck.Nil(claude.MCPServerSet, "a refused claude edit stores no mcp servers")
	ck.Nil(settingsSnapshot(t, c, "c_claude_extra").MCPServerSet, "a refused flag edit stores no mcp servers")
	script := settingsSnapshot(t, c, "c_script")
	ck.Nil(script.MCPServerSet, "a refused script edit stores no mcp servers")

	// The refusal is atomic across fields: a valid notify beside an invalid
	// tools list is stored nowhere.
	notify := "result"
	_, err := c.SetChildSettings(context.Background(), "c_fundi", protocol.SettingsChange{
		Notify: &notify, ToolSet: stringsP("bsah"),
	})
	ck.Eq(`no tool is named "bsah"`, wantInvalidArgs(t, err), "atomic refusal")
	ck.Eq("", settingsSnapshot(t, c, "c_fundi").NotifyPolicy, "the valid half must not be stored")
}

// TestCarryLiveToolSelectionKeepsAnEditThatLandedDuringTheResume pins the
// replacement row's keep: an edit stored on the row a resume replaces survives
// on the resumed row, while an unedited row keeps all three absent.
func TestCarryLiveToolSelectionKeepsAnEditThatLandedDuringTheResume(t *testing.T) {
	ck := assert.NewAborting(t)
	sess := &childstore.Session{}
	current := childstore.Snapshot{
		ToolSet:      []string{"read"},
		MCPServerSet: []string{},
		SkillSet:     []string{"all"},
		ClaudeTools:  []string{"Skill"},
	}
	carryLiveToolSelection(sess, current)
	ck.EqDeep([]string{"read"}, sess.ToolSet, "tools kept")
	ck.Require().NotNil(sess.MCPServerSet, "present-empty kept as present-empty")
	ck.Len(sess.MCPServerSet, 0, "present-empty kept as none")
	ck.EqDeep([]string{"all"}, sess.SkillSet, "skills kept")
	ck.EqDeep([]string{"Skill"}, sess.ClaudeTools, "claude's list kept too")
	// The copy is independent of the snapshot it came from.
	current.ToolSet[0] = "MUTATED"
	ck.Eq("read", sess.ToolSet[0], "the kept list must not alias the old row")

	// A row that was never edited keeps NULL: a resume never turns NULL into a
	// value.
	plain := &childstore.Session{}
	carryLiveToolSelection(plain, childstore.Snapshot{})
	ck.Nil(plain.ToolSet, "NULL tools stays absent")
	ck.Nil(plain.MCPServerSet, "NULL mcp servers stays absent")
	ck.Nil(plain.SkillSet, "NULL skills stays absent")
}

// TestResumeNeedsToolsFrame pins the rule the end of a resume reads: any of
// the three lists set on a fundi child's row gets the tools frame; none, or
// another kind, does not.
func TestResumeNeedsToolsFrame(t *testing.T) {
	ck := assert.NewAborting(t)
	ck.False(resumeNeedsToolsFrame(protocol.KindFundi, childstore.Snapshot{}), "an unedited row needs no frame")
	ck.True(resumeNeedsToolsFrame(protocol.KindFundi, childstore.Snapshot{ToolSet: []string{}}), "present-empty tools needs the frame")
	ck.True(resumeNeedsToolsFrame(protocol.KindFundi, childstore.Snapshot{MCPServerSet: []string{"lin*"}}), "an MCP server edit needs the frame")
	ck.True(resumeNeedsToolsFrame(protocol.KindFundi, childstore.Snapshot{SkillSet: []string{"all"}}), "a skill edit needs the frame")
	ck.True(resumeNeedsToolsFrame("", childstore.Snapshot{ToolSet: []string{"read"}}), "a legacy empty kind is fundi")
	ck.False(resumeNeedsToolsFrame(protocol.KindClaude, childstore.Snapshot{ToolSet: []string{"read"}}), "a claude child has no fundi selection")
}

// TestResumeSendsTheToolsFrameForAStoredSelection drives a real resume: a
// fundi child whose row carries an operator's edit is launched, registered and
// then sent the tools frame, so the engine re-reads the selection. A child
// whose row was never edited gets no frame and keeps its lists absent.
func TestResumeSendsTheToolsFrameForAStoredSelection(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	frames := attachToolFrameLog(c)

	const edited = "c_resume_tools_edited"
	seedExitedFundiChild(t, c, edited, "", nil)
	ck.Require().NoError(c.st.Update(edited, func(s *childstore.Session) {
		s.ToolSet = []string{"read"}
		s.MCPServerSet = []string{"lin*"}
		s.SkillSet = []string{"all"}
	}), "seed the stored edit")

	const plain = "c_resume_tools_plain"
	seedExitedFundiChild(t, c, plain, "", nil)

	for _, id := range []string{edited, plain} {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		_, err := c.Resume(ctx, id, "")
		cancel()
		ck.Require().NoError(err, "resume %s", id)
	}

	row := mustSnapshot(t, c, edited)
	ck.EqDeep([]string{"read"}, row.ToolSet, "resume keeps the tools list")
	ck.EqDeep([]string{"lin*"}, row.MCPServerSet, "resume keeps the MCP server list")
	ck.EqDeep([]string{"all"}, row.SkillSet, "resume keeps the skill list")
	ck.True(c.childLive(edited), "the resumed child is registered")

	plainRow := mustSnapshot(t, c, plain)
	ck.Nil(plainRow.ToolSet, "an unedited resumed row keeps NULL tools")
	ck.Nil(plainRow.MCPServerSet, "an unedited resumed row keeps NULL mcp servers")
	ck.Nil(plainRow.SkillSet, "an unedited resumed row keeps NULL skills")

	sent := frames.snapshot()
	ck.Require().Len(sent, 1, "only the edited child gets the tools frame")
	ck.Eq(edited, sent[0].childID, "the frame names the edited child")
	ck.Eq(`{"type":"tools"}`, sent[0].body, "the frame is the tools frame")
}

// resumeEditSkillStore answers an empty skill list, and on its first call lands
// the operator's edit through SetChildSettings. The launch build reads this
// store during a resume, after the resume took its snapshot and before the
// child is registered, so the edit lands inside that window.
type resumeEditSkillStore struct {
	skills.Store
	c       *Controller
	childID string
	change  protocol.SettingsChange
	once    sync.Once
	ran     bool
	err     error
}

func (s *resumeEditSkillStore) List(context.Context, bool) ([]skills.Record, error) {
	s.once.Do(func() {
		s.ran = true
		_, s.err = s.c.SetChildSettings(context.Background(), s.childID, s.change)
	})
	return nil, nil
}

// TestResumeAppliesAnEditStoredBetweenSnapshotAndRegistration lands an edit
// inside a real Resume: the row the resume snapshotted had no selection, the
// edit is stored while the resume is building, and the resumed row and its
// post-registration tools frame carry it.
func TestResumeAppliesAnEditStoredBetweenSnapshotAndRegistration(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	frames := attachToolFrameLog(c)
	const childID = "c_resume_race"
	seedExitedFundiChild(t, c, childID, "", nil)
	ck.Require().True(settingsSnapshot(t, c, childID).ToolSet == nil, "the snapshot starts unedited")

	tools := []string{"read"}
	servers := []string{"lin*"}
	fake := &resumeEditSkillStore{c: c, childID: childID, change: protocol.SettingsChange{
		ToolSet: &tools, MCPServerSet: &servers,
	}}
	c.skillStore = fake

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	_, err := c.Resume(ctx, childID, "")
	cancel()
	ck.Require().NoError(err, "resume")
	ck.Require().NoError(fake.err, "the edit stored during the resume")
	ck.True(fake.ran, "the edit ran while the resume was in flight")

	row := mustSnapshot(t, c, childID)
	ck.EqDeep([]string{"read"}, row.ToolSet, "the edit is kept on the resumed row")
	ck.EqDeep([]string{"lin*"}, row.MCPServerSet, "the mcp server edit is kept")
	sent := frames.snapshot()
	ck.Require().Len(sent, 1, "the resumed child gets the tools frame for the carried edit")
	ck.Eq(childID, sent[0].childID, "the frame names the child")
	ck.Eq(`{"type":"tools"}`, sent[0].body, "the tools frame")
}

// TestResumeReplacementTakesTheSettingsGate pins F7: the read-carry-replace of
// a resume holds the settings mutation gate, so an edit cannot land between the
// row read and the replacement row (in that gap the edit would be stored on the
// replaced row and lost in memory). Production takes the controller's settings
// mutex; a recording seam shows the replacement took the gate.
func TestResumeReplacementTakesTheSettingsGate(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	const childID = "c_resume_gate"
	seedExitedFundiChild(t, c, childID, "", nil)
	var (
		mu       sync.Mutex
		takes    int
		atLock   childstore.Snapshot
		atUnlock childstore.Snapshot
		locked   bool
		unlocked bool
	)
	// The gate's lock and unlock record the row the store holds at each
	// moment: at lock it must still be the exited row the resume replaces, and
	// at unlock it must be the replacement row. Moving the unlock above the
	// read, or between the read and the replace, reads the exited row at
	// unlock and fails.
	c.settingsLock = func() func() {
		row, ok := c.st.Get(childID)
		mu.Lock()
		takes++
		atLock, locked = row, ok
		mu.Unlock()
		return func() {
			row, ok := c.st.Get(childID)
			mu.Lock()
			atUnlock, unlocked = row, ok
			mu.Unlock()
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	_, err := c.Resume(ctx, childID, "")
	cancel()
	ck.Require().NoError(err, "resume")
	mu.Lock()
	got, gotLocked, gotUnlocked := takes, locked, unlocked
	lockRow, unlockRow := atLock, atUnlock
	mu.Unlock()
	ck.Eq(1, got, "the resume replacement must take the settings mutation gate exactly once")
	ck.True(gotLocked && gotUnlocked, "the replacement took and released the gate")
	ck.Eq(protocol.StatusExited, lockRow.Status, "at lock the store still holds the exited row")
	ck.NotEq(protocol.StatusExited, unlockRow.Status, "at unlock the store holds the replacement row")
	ck.Eq(settingsSnapshot(t, c, childID).Status, unlockRow.Status, "the row at unlock is the resumed row")
}
