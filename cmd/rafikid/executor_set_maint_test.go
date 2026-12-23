// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/clock"
	"go.graveland.dev/rafiki/pkg/eventbuf"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/sandbox"
)

const notifyOtherOwner = "u_other"

// steerLog records every steer the controller pushed, per child, the
// way the event buffer hands them to delivery.
type steerLog struct {
	mu   sync.Mutex
	byID map[string][]string
}

func (l *steerLog) of(childID string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.byID[childID]...)
}

// attachSteerLog gives a controller an event buffer whose flush is recorded.
// PushSteer flushes immediately, so a notice is visible on return.
func attachSteerLog(ctrl *Controller) *steerLog {
	l := &steerLog{byID: map[string][]string{}}
	buf := eventbuf.New(eventbuf.Config{}, clock.NewFakeClock(time.Now()))
	buf.SetFlush(func(childID, _ string, orphans []inbox.Inbound) {
		for _, o := range orphans {
			l.mu.Lock()
			l.byID[childID] = append(l.byID[childID], o.Text)
			l.mu.Unlock()
		}
	})
	buf.SetBusy(func(string) bool { return false })
	ctrl.evbuf = buf
	return l
}

// seedSetExecutor adds a plain enrolled executor row owned by owner.
func seedSetExecutor(f *installFixture, id, machine, owner string) {
	f.execs.execs[id] = executors.Executor{
		ID: id, Labels: map[string]string{"machine": machine, "role": "w"},
		OwnerUserID: owner, Enabled: true, Isolation: "none",
		WorkspaceMode: "pinned", Roots: []string{"~"},
	}
}

// resolveSetThroughSpawn is the set the production spawn resolver
// (resolveSpawnExecutorSet) fixes for a top-level child of owner that names refs.
// The named rows are made live for the resolution only, the way the pool lists
// them, so the resolver reads them exactly as it does at a real spawn.
func resolveSetThroughSpawn(t *testing.T, f *installFixture, owner string, refs []string) []string {
	t.Helper()
	saved := f.pool.live
	live := slices.Clone(saved)
	for _, ref := range refs {
		row, ok := f.execs.execs[ref]
		if !ok {
			continue
		}
		if !slices.ContainsFunc(live, func(le execpool.LiveExecutor) bool { return le.Executor.ID == ref }) {
			live = append(live, execpool.LiveExecutor{Executor: row})
		}
	}
	f.pool.live = live
	defer func() { f.pool.live = saved }()
	req, err := f.ctrl.resolveSpawnExecutorSet(
		protocol.SpawnRequest{Kind: protocol.KindFundi, Executors: refs},
		executorOwner{Name: installTestOwnerName, UserID: owner})
	assert.NewAborting(t).Require().NoError(err, "resolve the spawn's executor set")
	return req.Executors
}

// seedSetChild inserts a live child whose stored set is the one the production
// spawn resolver produces for refs: a nil refs is a legacy row (written before
// sets existed, which no builder can produce), an empty one addresses nothing,
// and a non-empty one is resolved. A child of another owner cannot resolve this
// owner's executors, which is the point of the foreign-owner rows, so its set is
// stored as given.
func seedSetChild(t *testing.T, f *installFixture, id, owner string, status protocol.Status, refs []string) {
	t.Helper()
	f.ctrl.st.Insert(&childstore.Session{
		ChildID: id, Status: status, StartedAt: time.Now(), OwnerUserID: owner,
		Labels: map[string]string{"owner": installTestOwnerName, childstore.LabelRoot: id},
	})
	set := refs
	if len(refs) > 0 && owner == installTestOwner {
		set = resolveSetThroughSpawn(t, f, owner, refs)
	}
	if set != nil {
		assert.NewAborting(t).Require().NoError(f.ctrl.st.SetExecutorSet(id, set), "seed set")
	}
}

// seedLegacyChild is a child written before sets existed: no set, a selector.
func seedLegacyChild(t *testing.T, f *installFixture, id, selector string) {
	t.Helper()
	seedSetChild(t, f, id, installTestOwner, protocol.StatusIdle, nil)
	assert.NewAborting(t).Require().NoError(
		f.ctrl.st.Update(id, func(s *childstore.Session) { s.ExecutorSelector = selector }), "legacy selector")
}

// seedNativeThread creates a native subagent row through EnsureThreadChild, the
// production builder, which clones the parent's set. thread is the id the row
// takes ("<parent>~<thread>").
func seedNativeThread(t *testing.T, f *installFixture, parent, thread string) string {
	t.Helper()
	assert.NewAborting(t).Require().NoError(f.ctrl.EnsureThreadChild(parent, thread, ""), "EnsureThreadChild")
	return threadChildID(parent, thread)
}

func setOf(f *installFixture, id string) []string {
	s, _ := f.ctrl.st.Get(id)
	return s.ExecutorSet
}

// connectHook makes the fixture's tunnel stand in for the pool: the session
// fires the daemon's real on-connect hook, the one main.go registers.
func connectHook(f *installFixture, id func() string) {
	f.state.serve = func(ctx context.Context, _ net.Conn) error {
		f.ctrl.onExecutorConnect(ctx, id())
		<-ctx.Done()
		return ctx.Err()
	}
}

func childInstallCaller(id string) installCaller {
	return installCaller{OwnerUserID: installTestOwner, OwnerName: installTestOwnerName, ChildID: id}
}

// setRecordStore is the executor-set writer the controller persists through. It
// keeps the set of each row it is asked to write. err fails every write; block
// holds every write until it is closed (or the write's context ends).
type setRecordStore struct {
	mu    sync.Mutex
	sets  map[string][]string
	calls int
	err   error
	block chan struct{}
	// hook, when set, runs with the 1-based call number before the write
	// is recorded and may block it.
	hook func(call int, set []string)
}

func (s *setRecordStore) SetExecutorSet(ctx context.Context, childID string, set []string) error {
	s.mu.Lock()
	block, err, hook := s.block, s.err, s.hook
	s.calls++
	call := s.calls
	s.mu.Unlock()
	if hook != nil {
		hook(call, set)
	}
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		return err
	}
	if s.sets == nil {
		s.sets = map[string][]string{}
	}
	s.sets[childID] = slices.Clone(set)
	return nil
}

func (s *setRecordStore) stored(childID string) ([]string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	set, ok := s.sets[childID]
	return set, ok
}

func (s *setRecordStore) writes() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// listGatedStore is the fixture's executor store with gates a test can close:
// a List that fails or blocks, a Get that blocks (every call, or only the first
// one, which reports that it arrived), a SetEnabled/Delete/SetLabels that block
// until their context ends, and a Get rendezvous that waits for several callers
// to be inside at once. dataMu makes the underlying map safe for the concurrent
// tests, and SetEnabled really flips the row, unlike the plain fake.
type listGatedStore struct {
	*installExecStore
	dataMu sync.Mutex

	mu          sync.Mutex
	listErr     error
	listHold    chan struct{}
	getHold     chan struct{}
	writeStalls bool

	firstGetHold     chan struct{}
	firstGetEntered  chan struct{}
	firstListHold    chan struct{}
	firstListEntered chan struct{}

	rendezvous        int
	rendezvousTimeout time.Duration
	arrivals          int
}

func (s *listGatedStore) gates() (listHold, getHold chan struct{}, listErr error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.listHold, s.getHold, s.listErr
}

func (s *listGatedStore) failList(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.listErr = err
}

// takeFirst returns the one-shot hold and its entered signal, clearing them.
func takeFirst(mu *sync.Mutex, hold, entered *chan struct{}) (h, e chan struct{}) {
	mu.Lock()
	defer mu.Unlock()
	h, e = *hold, *entered
	*hold, *entered = nil, nil
	return h, e
}

func (s *listGatedStore) List(ctx context.Context) ([]executors.Executor, error) {
	if h, e := takeFirst(&s.mu, &s.firstListHold, &s.firstListEntered); h != nil {
		close(e)
		select {
		case <-h:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	hold, _, listErr := s.gates()
	if hold != nil {
		select {
		case <-hold:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if listErr != nil {
		return nil, listErr
	}
	s.dataMu.Lock()
	defer s.dataMu.Unlock()
	return s.installExecStore.List(ctx)
}

// enterGet is the rendezvous: Get calls are grouped in arrival order into
// groups of n, and a call returns once its whole group has arrived, or after the
// timeout (the serialised case, where the group can never assemble).
func (s *listGatedStore) enterGet() {
	s.mu.Lock()
	n, d := s.rendezvous, s.rendezvousTimeout
	if n == 0 {
		s.mu.Unlock()
		return
	}
	s.arrivals++
	target := (s.arrivals + n - 1) / n * n
	s.mu.Unlock()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		together := s.arrivals >= target
		s.mu.Unlock()
		if together {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

func (s *listGatedStore) Get(ctx context.Context, id string) (executors.Executor, error) {
	if h, e := takeFirst(&s.mu, &s.firstGetHold, &s.firstGetEntered); h != nil {
		s.dataMu.Lock()
		row, err := s.installExecStore.Get(ctx, id)
		s.dataMu.Unlock()
		close(e)
		select {
		case <-h:
		case <-ctx.Done():
			return executors.Executor{}, ctx.Err()
		}
		return row, err
	}
	_, hold, _ := s.gates()
	if hold != nil {
		select {
		case <-hold:
		case <-ctx.Done():
			return executors.Executor{}, ctx.Err()
		}
	}
	// The row is read before the rendezvous, so callers that meet here all hold
	// a value read before any of them writes.
	s.dataMu.Lock()
	row, err := s.installExecStore.Get(ctx, id)
	s.dataMu.Unlock()
	s.enterGet()
	return row, err
}

func (s *listGatedStore) stallWrites() {
	s.mu.Lock()
	s.writeStalls = true
	s.mu.Unlock()
}

// stalled blocks until ctx ends when writes are stalled, and reports whether it did.
func (s *listGatedStore) stalled(ctx context.Context) (bool, error) {
	s.mu.Lock()
	st := s.writeStalls
	s.mu.Unlock()
	if !st {
		return false, nil
	}
	<-ctx.Done()
	return true, ctx.Err()
}

func (s *listGatedStore) SetEnabled(ctx context.Context, id string, enabled bool) error {
	if ok, err := s.stalled(ctx); ok {
		return err
	}
	s.dataMu.Lock()
	defer s.dataMu.Unlock()
	e, ok := s.execs[id]
	if !ok {
		return executors.ErrNotFound
	}
	e.Enabled = enabled
	s.execs[id] = e
	return nil
}

func (s *listGatedStore) Delete(ctx context.Context, id string) error {
	if ok, err := s.stalled(ctx); ok {
		return err
	}
	s.dataMu.Lock()
	defer s.dataMu.Unlock()
	return s.installExecStore.Delete(ctx, id)
}

func (s *listGatedStore) SetLabels(ctx context.Context, id string, set map[string]string, remove []string) (executors.Executor, error) {
	if ok, err := s.stalled(ctx); ok {
		return executors.Executor{}, err
	}
	s.dataMu.Lock()
	defer s.dataMu.Unlock()
	return s.installExecStore.SetLabels(ctx, id, set, remove)
}

func gateExecStore(f *installFixture) *listGatedStore {
	g := &listGatedStore{installExecStore: f.execs}
	f.ctrl.execStore = g
	return g
}

// waitPersists waits for the background set writes, failing the test instead of
// hanging when one never finishes.
func waitPersists(t *testing.T, ctrl *Controller) {
	t.Helper()
	within(t, 5*time.Second, "the background set writes", ctrl.execSets.persists.Wait)
}

// within fails the test unless fn returns before d.
func within(t *testing.T, d time.Duration, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("%s did not return within %v", what, d)
	}
}

func TestInstallAddsToTheInstallersSet(t *testing.T) {
	c := assert.NewAborting(t)
	f := newInstallFixture(t)
	log := attachSteerLog(f.ctrl)
	store := &setRecordStore{}
	f.ctrl.setWriter = store
	seedSetExecutor(f, "exec-A", "alpha", installTestOwner)
	seedSetChild(t, f, "c_kid", installTestOwner, protocol.StatusIdle, []string{installTestLauncher, "exec-A"})
	connectHook(f, func() string { return "exec-1" })

	_, err := f.ctrl.InstallExecutor(context.Background(), childInstallCaller("c_kid"), installReq(installTestLauncherN))
	c.Require().NoError(err, "install")
	waitPersists(t, f.ctrl)

	want := []string{installTestLauncher, "exec-A", "exec-1"}
	c.EqDeep(want, setOf(f, "c_kid"), "the installer's set")
	stored, ok := store.stored("c_kid")
	c.Require().True(ok, "the child's row was written")
	c.EqDeep(want, stored, "the persisted set")
	c.Empty(log.of("c_kid"), "no notice")
}

// A script an agent runs authenticates as the operator; grant_child_id is how
// its install still joins that agent's finite set.
func TestInstallGrantsTheNamedChildForAUserCaller(t *testing.T) {
	c := assert.NewAborting(t)
	f := newInstallFixture(t)
	log := attachSteerLog(f.ctrl)
	store := &setRecordStore{}
	f.ctrl.setWriter = store
	seedSetChild(t, f, "c_kid", installTestOwner, protocol.StatusIdle, []string{installTestLauncher})
	connectHook(f, func() string { return "exec-1" })

	req := installReq(installTestLauncherN)
	req.GrantChildId = "c_kid"
	_, err := f.ctrl.InstallExecutor(context.Background(), installUserCaller(), req)
	c.Require().NoError(err, "install")
	waitPersists(t, f.ctrl)

	want := []string{installTestLauncher, "exec-1"}
	c.EqDeep(want, setOf(f, "c_kid"), "the named child's set")
	stored, ok := store.stored("c_kid")
	c.Require().True(ok, "the child's row was written")
	c.EqDeep(want, stored, "the persisted set")
	c.Empty(log.of("c_kid"), "no notice")
}

// Without grant_child_id a user caller's install grants no one: the operator's
// own installs leave every finite set alone.
func TestInstallByAUserGrantsNoOneByDefault(t *testing.T) {
	c := assert.NewAborting(t)
	f := newInstallFixture(t)
	seedSetChild(t, f, "c_kid", installTestOwner, protocol.StatusIdle, []string{installTestLauncher})
	connectHook(f, func() string { return "exec-1" })

	_, err := f.ctrl.InstallExecutor(context.Background(), installUserCaller(), installReq(installTestLauncherN))
	c.Require().NoError(err, "install")
	c.EqDeep([]string{installTestLauncher}, setOf(f, "c_kid"), "the set is unchanged")
}

// Every refused grant runs no ssh: a wrong id must never leave an installed
// executor behind that nobody asked to use.
func TestInstallGrantRefusals(t *testing.T) {
	for _, tc := range []struct {
		name   string
		caller installCaller
		grant  string
		want   string
	}{
		{"unknown child", installUserCaller(), "c_ghost", "grant_child_id c_ghost is not a running agent you own"},
		{"another owner's child", installUserCaller(), "c_foreign", "grant_child_id c_foreign is not a running agent you own"},
		{"exited child", installUserCaller(), "c_gone", "grant_child_id c_gone is not a running agent you own"},
		{"native subagent", installUserCaller(), "c_native", "grant_child_id c_native is not a running agent you own"},
		{"a child naming another child", childInstallCaller("c_kid"), "c_other", "grant_child_id must be empty or your own id: an agent's install joins only its own executor set"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newInstallFixture(t)
			seedSetChild(t, f, "c_kid", installTestOwner, protocol.StatusIdle, []string{installTestLauncher})
			seedSetChild(t, f, "c_other", installTestOwner, protocol.StatusIdle, []string{installTestLauncher})
			seedSetChild(t, f, "c_foreign", "u_someone_else", protocol.StatusIdle, nil)
			seedSetChild(t, f, "c_gone", installTestOwner, protocol.StatusExited, []string{installTestLauncher})
			f.ctrl.st.Insert(&childstore.Session{
				ChildID: "c_native", Status: protocol.StatusIdle, StartedAt: time.Now(),
				OwnerUserID: installTestOwner, Native: true,
			})
			req := installReq(installTestLauncherN)
			req.GrantChildId = tc.grant
			_, err := f.ctrl.InstallExecutor(context.Background(), tc.caller, req)
			expectControllerError(t, err, protocol.ErrPermissionDenied, tc.want)
			assert.NewAborting(t).Eq(0, f.launcher.probeCalls(), "a refused grant runs no ssh")
		})
	}
}

// The unix socket's unattributed caller is local trust: it may name any
// running child, whoever owns it.
func TestInstallGrantFromTheUnixSocketNamesAnyRunningChild(t *testing.T) {
	c := assert.NewAborting(t)
	f := newInstallFixture(t)
	seedSetChild(t, f, "c_kid", installTestOwner, protocol.StatusIdle, []string{installTestLauncher})
	connectHook(f, func() string { return "exec-1" })

	grantee, err := f.ctrl.installGrantee(installCaller{}, "c_kid")
	c.Require().NoError(err, "the socket caller may grant")
	c.Eq("c_kid", grantee, "grantee")
}

// A child naming itself is the same as naming no one.
func TestInstallGrantOfItselfByAChild(t *testing.T) {
	c := assert.NewAborting(t)
	f := newInstallFixture(t)
	seedSetChild(t, f, "c_kid", installTestOwner, protocol.StatusIdle, []string{installTestLauncher})
	for _, grant := range []string{"", "c_kid"} {
		grantee, err := f.ctrl.installGrantee(childInstallCaller("c_kid"), grant)
		c.Require().NoError(err, "grant %q", grant)
		c.Eq("c_kid", grantee, "grantee for %q", grant)
	}
}

// The row's author does not decide who may use it: a reinstall of a row the CLI
// made still joins the reinstaller's set.
func TestReinstallAddsToTheReinstallersSet(t *testing.T) {
	c := assert.NewAborting(t)
	f := newInstallFixture(t)
	log := attachSteerLog(f.ctrl)
	seedSetExecutor(f, "exec-A", "alpha", installTestOwner)
	f.seedInstalledExecutor()
	seedSetChild(t, f, "c_kid", installTestOwner, protocol.StatusIdle, []string{installTestLauncher, "exec-A"})
	connectHook(f, func() string { return "exec-1" })
	f.launcher.probeResults = nil

	_, err := f.ctrl.InstallExecutor(context.Background(), childInstallCaller("c_kid"), installReq(installTestLauncherN))
	c.Require().NoError(err, "reinstall")

	c.Eq("", f.installs.liveRows()[0].InstalledByChild, "the recipe's author is unchanged")
	c.EqDeep([]string{installTestLauncher, "exec-A", "exec-1"}, setOf(f, "c_kid"), "the reinstaller's set")
	c.Empty(log.of("c_kid"), "no notice")
}

// A reinstall by a child that already holds the executor changes nothing, so it
// nothing is written.
func TestReinstallByAMemberChangesNothing(t *testing.T) {
	c := assert.NewAborting(t)
	f := newInstallFixture(t)
	log := attachSteerLog(f.ctrl)
	store := &setRecordStore{}
	f.ctrl.setWriter = store
	f.seedInstalledExecutor()
	seedSetChild(t, f, "c_kid", installTestOwner, protocol.StatusIdle, []string{installTestLauncher, "exec-1"})
	connectHook(f, func() string { return "exec-1" })
	f.launcher.probeResults = nil

	_, err := f.ctrl.InstallExecutor(context.Background(), childInstallCaller("c_kid"), installReq(installTestLauncherN))
	c.Require().NoError(err, "reinstall")
	waitPersists(t, f.ctrl)

	c.EqDeep([]string{installTestLauncher, "exec-1"}, setOf(f, "c_kid"), "the set is unchanged")
	c.Empty(log.of("c_kid"), "no notice")
	c.Eq(0, store.writes(), "nothing is written")
}

func TestInstallByAnAllChildChangesNothing(t *testing.T) {
	c := assert.NewAborting(t)
	f := newInstallFixture(t)
	log := attachSteerLog(f.ctrl)
	seedSetChild(t, f, "c_all", installTestOwner, protocol.StatusIdle, []string{childstore.ExecutorSetAll})
	connectHook(f, func() string { return "exec-1" })

	_, err := f.ctrl.InstallExecutor(context.Background(), childInstallCaller("c_all"), installReq(installTestLauncherN))
	c.Require().NoError(err, "install")

	c.EqDeep([]string{childstore.ExecutorSetAll}, setOf(f, "c_all"), "an all set stays all")
	c.Empty(log.of("c_all"), "no notice")
}

func TestLegacyRowMaterializesOnInstall(t *testing.T) {
	c := assert.NewAborting(t)
	f := newInstallFixture(t)
	log := attachSteerLog(f.ctrl)
	seedSetExecutor(f, "exec-A", "alpha", installTestOwner)
	seedSetExecutor(f, "exec-B", "beta", installTestOwner)
	seedLegacyChild(t, f, "c_old", "role=w")
	connectHook(f, func() string { return "exec-1" })
	// The legacy child reaches its launcher through the same selector.
	f.pool.live[0].Executor.Labels["role"] = "w"

	_, err := f.ctrl.InstallExecutor(context.Background(), childInstallCaller("c_old"), installReq(installTestLauncherN))
	c.Require().NoError(err, "install")

	got := slices.Clone(setOf(f, "c_old"))
	slices.Sort(got)
	c.EqDeep([]string{"exec-1", "exec-A", "exec-B"}, got, "the selector's members plus the install")
	c.Empty(log.of("c_old"), "no notice")
}

// A listing that fails after the install connected must not turn a legacy child
// into a child that addresses only the new executor.
func TestLegacyInstallWithUnlistableExecutorsLeavesTheSetUntouched(t *testing.T) {
	c := assert.NewAborting(t)
	f := newInstallFixture(t)
	log := attachSteerLog(f.ctrl)
	gate := gateExecStore(f)
	seedSetExecutor(f, "exec-A", "alpha", installTestOwner)
	seedLegacyChild(t, f, "c_old", "role=w")
	f.pool.live[0].Executor.Labels["role"] = "w"
	f.state.serve = func(ctx context.Context, _ net.Conn) error {
		gate.failList(errors.New("store down"))
		f.ctrl.onExecutorConnect(ctx, "exec-1")
		<-ctx.Done()
		return ctx.Err()
	}

	_, err := f.ctrl.InstallExecutor(context.Background(), childInstallCaller("c_old"), installReq(installTestLauncherN))
	c.Require().NoError(err, "the install itself succeeds")

	c.Eq(true, setOf(f, "c_old") == nil, "the legacy set stays legacy (nil)")
	c.Empty(log.of("c_old"), "no notice")
}

func TestLegacyInstallWithUnparsableSelectorLeavesTheSetUntouched(t *testing.T) {
	c := assert.NewAborting(t)
	f := newInstallFixture(t)
	log := attachSteerLog(f.ctrl)
	seedLegacyChild(t, f, "c_bad", "role in (")

	f.ctrl.addToExecutorSet("c_bad", "exec-1")

	c.Eq(true, setOf(f, "c_bad") == nil, "the set is untouched")
	c.Empty(log.of("c_bad"), "no notice")
}

// removalFixture is one owner's children plus a foreign one, all holding the
// soon-removed executor exec-1 in the shapes a set can take.
func removalFixture(t *testing.T) (*installFixture, *steerLog, *setRecordStore) {
	f := newInstallFixture(t)
	log := attachSteerLog(f.ctrl)
	store := &setRecordStore{}
	f.ctrl.setWriter = store
	seedSetExecutor(f, "exec-A", "alpha", installTestOwner)
	f.seedInstalledExecutor()
	seedSetChild(t, f, "c_ap", installTestOwner, protocol.StatusIdle, []string{"exec-A", "exec-1"})
	seedSetChild(t, f, "c_p", installTestOwner, protocol.StatusStreaming, []string{"exec-1"})
	seedSetChild(t, f, "c_all", installTestOwner, protocol.StatusIdle, []string{childstore.ExecutorSetAll})
	seedSetChild(t, f, "c_a", installTestOwner, protocol.StatusIdle, []string{"exec-A"})
	seedSetChild(t, f, "c_foreign", notifyOtherOwner, protocol.StatusIdle, []string{"exec-1"})
	seedSetChild(t, f, "c_gone", installTestOwner, protocol.StatusExited, []string{"exec-A", "exec-1"})
	seedNativeThread(t, f, "c_ap", "t1")
	seedNativeThread(t, f, "c_foreign", "t1")
	return f, log, store
}

func assertRemovedEverywhere(t *testing.T, f *installFixture, log *steerLog, store *setRecordStore) {
	waitPersists(t, f.ctrl)
	c := assert.NewCollecting(t)
	c.EqDeep([]string{"exec-A"}, setOf(f, "c_ap"), "c_ap")
	c.EqDeep([]string{}, setOf(f, "c_p"), "c_p becomes empty, not nil")
	c.EqDeep([]string{childstore.ExecutorSetAll}, setOf(f, "c_all"), "c_all")
	c.EqDeep([]string{"exec-A"}, setOf(f, "c_a"), "c_a")
	c.EqDeep([]string{"exec-1"}, setOf(f, "c_foreign"), "another owner's child is untouched")
	c.Eq(true, setOf(f, "c_p") != nil, "c_p is non-nil")
	// An exited child is resumable and reads its stored set on resume.
	c.EqDeep([]string{"exec-A"}, setOf(f, "c_gone"), "an exited child's stored set loses the id")
	// A native subagent row has no owner of its own: its parent's decides.
	c.EqDeep([]string{"exec-A"}, setOf(f, "c_ap:t1"), "a native thread of an owned parent loses the id")
	c.EqDeep([]string{"exec-1"}, setOf(f, "c_foreign:t1"), "a native thread of another owner's parent is untouched")

	for _, id := range []string{"c_ap", "c_p", "c_all", "c_a", "c_foreign", "c_gone", "c_ap:t1"} {
		c.Empty(log.of(id), "%s: a removal is announced to nobody", id)
	}

	stored, ok := store.stored("c_gone")
	c.Eq(true, ok, "the exited child's row was written")
	c.EqDeep([]string{"exec-A"}, stored, "the exited child's persisted set")
	storedThread, wroteThread := store.stored("c_ap:t1")
	c.Eq(true, wroteThread, "a native row is a persisted child, so the removal reaches its stored set too")
	c.EqDeep([]string{"exec-A"}, storedThread, "the native thread's persisted set")
}

func TestUninstallRemovesFromEverySet(t *testing.T) {
	f, log, store := removalFixture(t)
	assert.NewAborting(t).Require().NoError(
		f.ctrl.UninstallExecutor(context.Background(), installUserCaller(), "ublk-s2"), "uninstall")
	assertRemovedEverywhere(t, f, log, store)
}

func TestDeleteRemovesFromEverySet(t *testing.T) {
	f, log, store := removalFixture(t)
	a := connectExecutorAdmin{c: f.ctrl}
	assert.NewAborting(t).Require().NoError(a.Delete(context.Background(), "exec-1"), "delete")
	assertRemovedEverywhere(t, f, log, store)
}

func TestDeleteRemovesALegacySelectorMember(t *testing.T) {
	c := assert.NewAborting(t)
	f := newInstallFixture(t)
	log := attachSteerLog(f.ctrl)
	seedSetExecutor(f, "exec-A", "alpha", installTestOwner)
	seedSetExecutor(f, "exec-B", "beta", installTestOwner)
	// A sandbox matches the selector's labels but is reached by ownership, never
	// by selection, so it is never part of a materialized set.
	f.execs.execs["exec-S"] = executors.Executor{
		ID: "exec-S", Labels: map[string]string{"machine": "sbx", "role": "w", sandbox.RowLabelSandbox: "1"},
		OwnerUserID: installTestOwner, Enabled: true,
	}
	seedLegacyChild(t, f, "c_old", "role=w")
	seedLegacyChild(t, f, "c_other", "role=gpu")

	c.Require().NoError(connectExecutorAdmin{c: f.ctrl}.Delete(context.Background(), "exec-B"), "delete")

	c.EqDeep([]string{"exec-A"}, setOf(f, "c_old"), "materialized minus the removed id, sandbox excluded")
	c.Empty(log.of("c_old"), "no notice")
	c.Eq(true, setOf(f, "c_other") == nil, "a legacy child whose selector never reached the row is untouched")
}

// A removal that cannot compute a legacy child's remaining set leaves the set
// alone.
func TestRemovalWithUnlistableExecutorsLeavesTheLegacySet(t *testing.T) {
	c := assert.NewAborting(t)
	f := newInstallFixture(t)
	log := attachSteerLog(f.ctrl)
	gate := gateExecStore(f)
	seedSetExecutor(f, "exec-A", "alpha", installTestOwner)
	seedSetExecutor(f, "exec-B", "beta", installTestOwner)
	seedLegacyChild(t, f, "c_old", "role=w")
	row := f.execs.execs["exec-B"]
	delete(f.execs.execs, "exec-B")
	gate.failList(errors.New("store down"))

	f.ctrl.removeFromExecutorSets(row.ID, row.OwnerUserID, row.Labels)

	c.Eq(true, setOf(f, "c_old") == nil, "the legacy set is untouched")
	c.Empty(log.of("c_old"), "no notice")
}

// A stale id left in a stored set addresses nothing: reach is computed from the
// rows that exist, so a removed id that a late write restored changes no call.
func TestStaleExecutorIDInAStoredSetAddressesNothing(t *testing.T) {
	c := assert.NewAborting(t)
	f := newInstallFixture(t)
	seedSetExecutor(f, "exec-A", "alpha", installTestOwner)
	seedSetExecutor(f, "exec-gone", "gone", installTestOwner)
	seedSetChild(t, f, "c_kid", installTestOwner, protocol.StatusIdle, []string{"exec-gone", "exec-A"})
	// The row disappears without set maintenance, as a stale stored write can
	// leave it.
	delete(f.execs.execs, "exec-gone")

	all, ids, selector := f.ctrl.executorSetSpec("c_kid")
	rows, err := f.execs.List(context.Background())
	c.Require().NoError(err, "list")
	kept := filterBySet(rows, all, ids, selector)

	c.EqDeep([]string{"exec-A"}, idsOf(kept), "only the row that exists is addressable")
}

func TestInstallUninstallReinstallTransitions(t *testing.T) {
	c := assert.NewAborting(t)
	f := newInstallFixture(t)
	log := attachSteerLog(f.ctrl)
	seedSetExecutor(f, "exec-A", "alpha", installTestOwner)
	seedSetChild(t, f, "c_kid", installTestOwner, protocol.StatusIdle, []string{installTestLauncher, "exec-A"})
	cur := "exec-1"
	connectHook(f, func() string { return cur })
	caller := childInstallCaller("c_kid")
	base := []string{installTestLauncher, "exec-A"}

	_, err := f.ctrl.InstallExecutor(context.Background(), caller, installReq(installTestLauncherN))
	c.Require().NoError(err, "install")
	c.EqDeep(append(slices.Clone(base), "exec-1"), setOf(f, "c_kid"), "after install")

	c.Require().NoError(f.ctrl.UninstallExecutor(context.Background(), caller, "ublk-s2"), "uninstall")
	c.EqDeep(base, setOf(f, "c_kid"), "after uninstall")

	cur = "exec-2"
	_, err = f.ctrl.InstallExecutor(context.Background(), caller, installReq(installTestLauncherN))
	c.Require().NoError(err, "reinstall")
	c.EqDeep(append(slices.Clone(base), "exec-2"), setOf(f, "c_kid"), "after reinstall")

	c.Empty(log.of("c_kid"), "no step is announced")
}

// With no event buffer the install and uninstall still succeed and the set
// still updates.
func TestSetUpdatesWithoutAnEventBuffer(t *testing.T) {
	c := assert.NewAborting(t)
	f := newInstallFixture(t)
	seedSetExecutor(f, "exec-A", "alpha", installTestOwner)
	seedSetChild(t, f, "c_kid", installTestOwner, protocol.StatusIdle, []string{installTestLauncher, "exec-A"})
	connectHook(f, func() string { return "exec-1" })
	f.ctrl.evbuf = nil

	_, err := f.ctrl.InstallExecutor(context.Background(), childInstallCaller("c_kid"), installReq(installTestLauncherN))
	c.Require().NoError(err, "install without a buffer")
	c.Require().NoError(f.ctrl.UninstallExecutor(context.Background(), childInstallCaller("c_kid"), "ublk-s2"), "uninstall without a buffer")
	c.EqDeep([]string{installTestLauncher, "exec-A"}, setOf(f, "c_kid"), "set still updates without a buffer")
}

// A failed row write is logged and never fails the install or uninstall whose
// set it was persisting.
func TestPersistFailureNeverFailsTheInstallOrUninstall(t *testing.T) {
	c := assert.NewAborting(t)
	f := newInstallFixture(t)
	store := &setRecordStore{err: errors.New("child store down")}
	f.ctrl.setWriter = store
	seedSetExecutor(f, "exec-A", "alpha", installTestOwner)
	seedSetChild(t, f, "c_kid", installTestOwner, protocol.StatusIdle, []string{installTestLauncher, "exec-A"})
	connectHook(f, func() string { return "exec-1" })
	caller := childInstallCaller("c_kid")

	_, err := f.ctrl.InstallExecutor(context.Background(), caller, installReq(installTestLauncherN))
	c.Require().NoError(err, "install with a failing store")
	c.Require().NoError(f.ctrl.UninstallExecutor(context.Background(), caller, "ublk-s2"), "uninstall with a failing store")
	waitPersists(t, f.ctrl)

	c.Eq(true, store.writes() >= 2, "the writes were attempted")
	c.EqDeep([]string{installTestLauncher, "exec-A"}, setOf(f, "c_kid"), "the in-memory set is right regardless")
}

// A child store that never answers must not hold the install or uninstall.
func TestStuckChildStoreDoesNotHangTheInstallOrUninstall(t *testing.T) {
	c := assert.NewAborting(t)
	f := newInstallFixture(t)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	f.ctrl.setWriter = &setRecordStore{block: release}
	seedSetExecutor(f, "exec-A", "alpha", installTestOwner)
	seedSetChild(t, f, "c_kid", installTestOwner, protocol.StatusIdle, []string{installTestLauncher, "exec-A"})
	connectHook(f, func() string { return "exec-1" })
	caller := childInstallCaller("c_kid")

	within(t, 2*time.Second, "install with a stuck child store", func() {
		_, err := f.ctrl.InstallExecutor(context.Background(), caller, installReq(installTestLauncherN))
		c.NoError(err, "install")
	})
	within(t, 2*time.Second, "uninstall with a stuck child store", func() {
		c.NoError(f.ctrl.UninstallExecutor(context.Background(), caller, "ublk-s2"), "uninstall")
	})
}

// An executor store that never answers a listing must not hold a removal, and
// one that never answers a read must not hold the on-connect hook.
func TestStuckExecutorStoreDoesNotHangRemovalOrTheConnectHook(t *testing.T) {
	c := assert.NewAborting(t)
	f := newInstallFixture(t)
	f.ctrl.executorSetLookupTimeout = 50 * time.Millisecond
	log := attachSteerLog(f.ctrl)
	gate := gateExecStore(f)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	seedSetExecutor(f, "exec-A", "alpha", installTestOwner)
	seedLegacyChild(t, f, "c_old", "role=w")
	seedSetChild(t, f, "c_all", installTestOwner, protocol.StatusIdle, []string{childstore.ExecutorSetAll})

	gate.mu.Lock()
	gate.listHold, gate.getHold = release, release
	gate.mu.Unlock()

	within(t, 2*time.Second, "removal with a stuck listing", func() {
		f.ctrl.removeFromExecutorSets("exec-B", installTestOwner, map[string]string{"role": "w"})
	})
	c.Eq(true, setOf(f, "c_old") == nil, "the legacy set is untouched")

	within(t, 2*time.Second, "the on-connect hook with a stuck row read", func() {
		f.ctrl.onExecutorConnect(context.Background(), "exec-NEW")
	})
	c.Empty(log.of("c_old"), "no notice")
	c.Empty(log.of("c_all"), "no notice")
}

// A spawn-block sandbox is a member of its child's set. Removing it takes it out
// of that set and announces nothing.
func TestSandboxRemovalUpdatesTheHoldersSet(t *testing.T) {
	c := assert.NewAborting(t)
	env := newSandboxEnv(t)
	log := attachSteerLog(env.ctrl)
	owner := sandboxOwner()
	env.pool.live = []execpool.LiveExecutor{sandboxLauncher("launcher", "box", owner.UserID)}
	env.exec.execs["exec-created"] = executors.Executor{
		ID: "exec-created", Enabled: true, OwnerUserID: owner.UserID,
		Labels: map[string]string{"machine": "sbx", sandbox.RowLabelSandbox: "1"},
	}
	row := sandbox.Row{
		ID: "sbx-1", OwnerUserID: owner.UserID, Name: "", ExecutorID: "exec-created",
		LauncherExecutorID: "launcher", ContainerID: "ctr-1", State: sandboxStateReady, OwnerChild: "c_holder",
	}
	c.Require().NoError(env.store.Insert(context.Background(), row), "seed sandbox row")
	insert := func(id string, set []string) {
		env.ctrl.st.Insert(&childstore.Session{
			ChildID: id, Status: protocol.StatusIdle, StartedAt: time.Now(), OwnerUserID: owner.UserID,
			Labels: map[string]string{childstore.LabelRoot: id},
		})
		c.Require().NoError(env.ctrl.st.SetExecutorSet(id, set), "seed set")
	}
	insert("c_holder", []string{"exec-created"})
	insert("c_all", []string{childstore.ExecutorSetAll})

	c.Require().NoError(env.ctrl.removeSandboxRow(context.Background(), row), "remove the sandbox")

	held, _ := env.ctrl.st.Get("c_holder")
	c.EqDeep([]string{}, held.ExecutorSet, "the holder lost the sandbox")
	c.Empty(log.of("c_holder"), "no notice")
	c.Empty(log.of("c_all"), "no notice")
}

// eventually polls cond until it holds, failing the test at the deadline.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// rowUpsertForbidden is a child store that fails the test on any full-row
// write: a set update must touch the executor_set column only.
type rowUpsertForbidden struct {
	stubChildStore
	t *testing.T
}

func (s rowUpsertForbidden) Upsert(_ context.Context, rec childstore.ChildRecord) error {
	s.t.Errorf("a full-row upsert of %s: a set update must write the executor_set column only", rec.ChildID)
	return nil
}

// A set update never writes the row. A full-row write from a stale snapshot,
// landing after a Close or an exit, clears closed_at or overwrites a newer
// status and resurrects the child.
func TestSetUpdateNeverUpsertsTheRow(t *testing.T) {
	c := assert.NewAborting(t)
	f := newInstallFixture(t)
	attachSteerLog(f.ctrl)
	f.ctrl.children = rowUpsertForbidden{t: t}
	store := &setRecordStore{}
	f.ctrl.setWriter = store
	seedSetExecutor(f, "exec-A", "alpha", installTestOwner)
	f.seedInstalledExecutor()
	seedSetChild(t, f, "c_kid", installTestOwner, protocol.StatusIdle, []string{"exec-A", "exec-1"})
	seedSetChild(t, f, "c_gone", installTestOwner, protocol.StatusExited, []string{"exec-A", "exec-1"})

	f.ctrl.removeFromExecutorSets("exec-1", installTestOwner, map[string]string{"machine": "ublk-s2"})
	f.ctrl.addToExecutorSet("c_kid", "exec-B")
	waitPersists(t, f.ctrl)

	for _, id := range []string{"c_kid", "c_gone"} {
		got, ok := store.stored(id)
		c.Require().True(ok, "%s's set was written", id)
		snap, _ := f.ctrl.st.Get(id)
		c.EqDeep(snap.ExecutorSet, got, "%s: the stored set is the in-memory one", id)
	}
}

// A closed child is gone from memory, so a write queued for it finds nothing to
// write; the store's own closed_at guard covers a write already in flight.
func TestSetUpdateOfAChildClosedMeanwhileWritesNothing(t *testing.T) {
	c := assert.NewAborting(t)
	f := newInstallFixture(t)
	store := &setRecordStore{}
	f.ctrl.setWriter = store
	seedSetExecutor(f, "exec-A", "alpha", installTestOwner)
	seedSetChild(t, f, "c_kid", installTestOwner, protocol.StatusExited, []string{"exec-A"})
	f.ctrl.st.Delete("c_kid")

	f.ctrl.persistExecutorSets([]string{"c_kid"})
	waitPersists(t, f.ctrl)

	c.Eq(0, store.writes(), "nothing is written for a child that is no longer open")
}

// Two removals from one child's set, whose writes reach the store out of order:
// the first write is held while the second removal updates memory and queues its
// own write. The stored set must end as the newest in-memory set, not as the
// stale snapshot the older write carries.
func TestConcurrentRemovalsPersistTheNewestSet(t *testing.T) {
	c := assert.NewAborting(t)
	f := newInstallFixture(t)
	attachSteerLog(f.ctrl)
	seedSetExecutor(f, "exec-A", "alpha", installTestOwner)
	seedSetExecutor(f, "exec-B", "beta", installTestOwner)
	seedSetExecutor(f, "exec-C", "gamma", installTestOwner)
	seedSetChild(t, f, "c_kid", installTestOwner, protocol.StatusIdle, []string{"exec-A", "exec-B", "exec-C"})

	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	store := &setRecordStore{hook: func(call int, _ []string) {
		if call == 1 {
			close(firstEntered)
			<-releaseFirst
		}
	}}
	f.ctrl.setWriter = store

	f.ctrl.removeFromExecutorSets("exec-A", installTestOwner, map[string]string{"machine": "alpha"})
	select {
	case <-firstEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("the first write never reached the store")
	}
	f.ctrl.removeFromExecutorSets("exec-B", installTestOwner, map[string]string{"machine": "beta"})
	// The second write is queued behind the first on the child's write lock.
	eventually(t, "the second write to queue", func() bool {
		k := &f.ctrl.execSets.persistLocks
		k.mu.Lock()
		defer k.mu.Unlock()
		e := k.entries["c_kid"]
		return e != nil && e.refs == 2
	})
	close(releaseFirst)
	waitPersists(t, f.ctrl)

	c.EqDeep([]string{"exec-C"}, setOf(f, "c_kid"), "memory lost both")
	stored, ok := store.stored("c_kid")
	c.Require().True(ok, "written")
	c.EqDeep([]string{"exec-C"}, stored, "the last write is the newest set")
}

// Concurrent installs and removals by many children never lose a member.
func TestConcurrentRemovalsOfDifferentExecutorsLoseNoMember(t *testing.T) {
	c := assert.NewAborting(t)
	f := newInstallFixture(t)
	attachSteerLog(f.ctrl)
	store := &setRecordStore{}
	f.ctrl.setWriter = store
	ids := []string{"exec-A", "exec-B", "exec-C", "exec-D", "exec-E", "exec-F"}
	for _, id := range ids {
		seedSetExecutor(f, id, "m-"+id, installTestOwner)
	}
	seedSetChild(t, f, "c_kid", installTestOwner, protocol.StatusIdle, ids)

	var wg sync.WaitGroup
	for _, id := range ids[:5] {
		wg.Add(1)
		go func() {
			defer wg.Done()
			f.ctrl.removeFromExecutorSets(id, installTestOwner, map[string]string{"machine": "m-" + id})
		}()
	}
	within(t, 5*time.Second, "the removals", wg.Wait)
	waitPersists(t, f.ctrl)

	c.EqDeep([]string{"exec-F"}, setOf(f, "c_kid"), "only the one never removed remains")
	stored, _ := store.stored("c_kid")
	c.EqDeep([]string{"exec-F"}, stored, "and the stored set agrees")
}

// Two removals race over one legacy child: X's materialization lists the owner's
// executors while Y's removal already converted the row to a finite set. The row
// keeps the true remainder.
func TestConcurrentLegacyRemovalsKeepTheTrueRemainder(t *testing.T) {
	c := assert.NewAborting(t)
	f := newInstallFixture(t)
	attachSteerLog(f.ctrl)
	gate := gateExecStore(f)
	seedSetExecutor(f, "exec-Z", "zeta", installTestOwner)
	seedLegacyChild(t, f, "c_old", "role=w")
	labels := map[string]string{"role": "w"}

	hold, entered := make(chan struct{}), make(chan struct{})
	gate.mu.Lock()
	gate.firstListHold, gate.firstListEntered = hold, entered
	gate.mu.Unlock()

	done := make(chan struct{}, 2)
	go func() {
		defer func() { done <- struct{}{} }()
		f.ctrl.removeFromExecutorSets("exec-X", installTestOwner, labels)
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the first removal never listed the executors")
	}
	f.ctrl.removeFromExecutorSets("exec-Y", installTestOwner, labels)
	close(hold)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the first removal did not finish")
	}

	c.EqDeep([]string{"exec-Z"}, setOf(f, "c_old"), "the stored set")
}

// Every administrative executor call ends with its deadline when the store
// never answers, including reference resolution and the row write.
func TestAdminExecutorCallsAreBoundedByTheirDeadline(t *testing.T) {
	prev := executorAdminTimeout
	executorAdminTimeout = 80 * time.Millisecond
	t.Cleanup(func() { executorAdminTimeout = prev })
	f := newInstallFixture(t)
	gate := gateExecStore(f)
	seedSetExecutor(f, "exec-A", "alpha", installTestOwner)
	gate.stallWrites()

	within(t, 3*time.Second, "disable with a stuck write", func() {
		assert.NewAborting(t).Error(f.ctrl.ExecutorDisable(protocol.ExecutorDisableRequest{ExecutorID: "exec-A"}), "disable")
	})
	within(t, 3*time.Second, "enable with a stuck write", func() {
		assert.NewAborting(t).Error(f.ctrl.ExecutorEnable(protocol.ExecutorEnableRequest{ExecutorID: "exec-A"}), "enable")
	})
	within(t, 3*time.Second, "delete with a stuck write", func() {
		assert.NewAborting(t).Error(f.ctrl.ExecutorDelete(protocol.ExecutorDeleteRequest{ExecutorID: "exec-A"}), "delete")
	})
	within(t, 3*time.Second, "label with a stuck write", func() {
		_, err := f.ctrl.ExecutorLabel(protocol.ExecutorLabelRequest{ExecutorID: "exec-A", Set: map[string]string{"k": "v"}})
		assert.NewAborting(t).Error(err, "label")
	})

	hold := make(chan struct{})
	t.Cleanup(func() { close(hold) })
	gate.mu.Lock()
	gate.getHold = hold
	gate.mu.Unlock()
	within(t, 3*time.Second, "reference resolution with a stuck read", func() {
		assert.NewAborting(t).Error(f.ctrl.ExecutorDisable(protocol.ExecutorDisableRequest{ExecutorID: "exec-A"}), "disable")
	})
}
