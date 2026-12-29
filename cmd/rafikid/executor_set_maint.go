// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/sandbox"
)

// executorSetLookupDeadline bounds executor-store reads during set maintenance.
// A stuck store costs a skipped update, not a hung call.
func (c *Controller) executorSetLookupDeadline() time.Duration {
	if c.executorSetLookupTimeout > 0 {
		return c.executorSetLookupTimeout
	}
	return installLookupTimeout
}

// executorAdminTimeout (a variable so a test can shorten it) bounds one whole
// administrative executor operation: reference resolution and the row write.
var executorAdminTimeout = 30 * time.Second

// executorSetPersistTimeout bounds one targeted set write.
var executorSetPersistTimeout = 5 * time.Second

// Set maintenance tells no agent: a changed fleet shows up in the next tool call
// and in executor_list, and a steer would wake an idle agent for a turn. Only an
// operator's edit of one agent's set is announced (settings_mutation.go).

// executorSetState is the state the set-maintenance paths share. persistLocks
// serialises the stored-set write of one child, which makes the last write the
// one carrying the newest in-memory set. persists tracks the background writes.
type executorSetState struct {
	persistLocks keyedMutex
	persists     sync.WaitGroup
}

// keyedMutex is a mutex per key whose acquisition ends with its context. An
// entry exists only while someone holds or awaits it, so the map does not grow
// with every key ever seen.
type keyedMutex struct {
	mu      sync.Mutex
	entries map[string]*keyedEntry
}

type keyedEntry struct {
	token chan struct{}
	refs  int
}

// lock takes key's mutex or gives up when ctx ends. The returned unlock is
// always safe to call; ok reports whether the mutex is held.
func (k *keyedMutex) lock(ctx context.Context, key string) (unlock func(), ok bool) {
	k.mu.Lock()
	if k.entries == nil {
		k.entries = map[string]*keyedEntry{}
	}
	e := k.entries[key]
	if e == nil {
		e = &keyedEntry{token: make(chan struct{}, 1)}
		k.entries[key] = e
	}
	e.refs++
	k.mu.Unlock()

	release := func() {
		k.mu.Lock()
		e.refs--
		if e.refs == 0 {
			delete(k.entries, key)
		}
		k.mu.Unlock()
	}
	select {
	case e.token <- struct{}{}:
		return func() {
			<-e.token
			release()
		}, true
	case <-ctx.Done():
		release()
		return func() {}, false
	}
}

// binderDisplayName is the name an operator and the model see for executorID:
// the one the binder's DisplayName gives, so a notice names what the tools do.
func (c *Controller) binderDisplayName(executorID string) string {
	return (&controllerBinder{c: c}).DisplayName(executorID)
}

func (c *Controller) displayNames(ids []string) []string {
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		out = append(out, c.binderDisplayName(id))
	}
	return out
}

// setOwnerOf is the owner whose executors a stored set can name. A native
// subagent row carries no owner of its own, so it takes its parent child's; a
// native row whose parent is gone has no attributable owner.
func (c *Controller) setOwnerOf(snap childstore.Snapshot) (string, bool) {
	if !snap.Native {
		return snap.OwnerUserID, true
	}
	parentID, ok := childstore.ParentLabel(snap.Labels)
	if !ok {
		return "", false
	}
	parent, ok := c.st.Get(parentID)
	if !ok {
		return "", false
	}
	return parent.OwnerUserID, true
}

// setHoldersOf returns every non-closed child whose stored set names
// ownerUserID's executors, exited and native subagent rows included: a
// resumable child comes back with the set on its row, so a removed id must not
// stay in it. A closed child is deleted from the store and never listed.
func (c *Controller) setHoldersOf(ownerUserID string) []childstore.Snapshot {
	if c.st == nil {
		return nil
	}
	var out []childstore.Snapshot
	for _, snap := range c.st.List() {
		if owner, ok := c.setOwnerOf(snap); ok && owner == ownerUserID {
			out = append(out, snap)
		}
	}
	return out
}

// noticeRecipient reports whether a settings notice should reach snap: only a
// live child with a process of its own. A native subagent shares its parent's
// process, and the parent child receives the notice.
func noticeRecipient(snap childstore.Snapshot) bool {
	return snap.Status != protocol.StatusExited && !snap.Native
}

// legacyMaterializer resolves legacy selector children to the executor ids
// their selector reaches, listing the owner's executors at most once and under
// a bounded deadline.
type legacyMaterializer struct {
	c      *Controller
	loaded bool
	rows   []executors.Executor
	err    error
}

// ids is the owner's non-sandbox executors snap's stored selector matches. ok is
// false when they cannot be determined (no store, an unparsable selector, a
// failed or timed-out listing); the caller then leaves the child untouched,
// because narrowing a legacy child on a guess destroys reach it had.
func (m *legacyMaterializer) ids(snap childstore.Snapshot) (ids []string, ok bool) {
	if m.c.execStore == nil {
		return nil, false
	}
	sel, err := executors.ParseSelector(snap.ExecutorSelector)
	if err != nil {
		slog.Warn("executor set: a child's stored selector does not parse; its set is left as it was",
			"child", snap.ChildID, "selector", snap.ExecutorSelector, "error", err)
		return nil, false
	}
	if !m.loaded {
		ctx, cancel := context.WithTimeout(context.Background(), m.c.executorSetLookupDeadline())
		m.rows, m.err = m.c.execStore.List(ctx)
		cancel()
		m.loaded = true
	}
	if m.err != nil {
		slog.Warn("executor set: could not list executors to materialize a selector; the child's set is left as it was",
			"child", snap.ChildID, "error", m.err)
		return nil, false
	}
	owner, ok := m.c.setOwnerOf(snap)
	if !ok {
		return nil, false
	}
	ids = []string{}
	for _, e := range m.rows {
		if e.OwnerUserID != owner || isSandboxRow(e) {
			continue
		}
		if sel.Matches(e.Labels) {
			ids = append(ids, e.ID)
		}
	}
	return ids, true
}

// persistExecutorSets writes the named children's stored sets in the
// background, one goroutine per call. The in-memory set is already updated, so a
// slow or failed write costs a stale stored set (healed by the next set write),
// never a hung or failed install, uninstall or on-connect hook.
//
// Only the executor_set column is written, never the row: a snapshot taken
// here and written after a Close or an exit would otherwise clear closed_at or
// overwrite a newer status. The set is read from memory under the child's own
// write lock, so of two racing updates the last write always carries the newest
// set.
func (c *Controller) persistExecutorSets(childIDs []string) {
	if len(childIDs) == 0 || c.setWriter == nil {
		return
	}
	c.execSets.persists.Add(1)
	go func() {
		defer c.execSets.persists.Done()
		for _, id := range childIDs {
			if err := c.persistExecutorSet(id); err != nil {
				slog.Warn("executor set: could not persist a child's set", "child", id, "error", err)
			}
		}
	}()
}

func (c *Controller) persistExecutorSet(childID string) error {
	ctx, cancel := context.WithTimeout(context.Background(), executorSetPersistTimeout)
	defer cancel()
	unlock, ok := c.execSets.persistLocks.lock(ctx, childID)
	if !ok {
		return ctx.Err()
	}
	defer unlock()
	snap, ok := c.st.Get(childID)
	if !ok {
		return nil
	}
	return c.setWriter.SetExecutorSet(ctx, childID, snap.ExecutorSet)
}

// addToExecutorSet puts executorID into childID's set. A child whose set is all
// already reaches it. A legacy selector child whose reach cannot be materialized
// is left untouched.
func (c *Controller) addToExecutorSet(childID, executorID string) {
	if c.st == nil {
		return
	}
	snap, ok := c.st.Get(childID)
	if !ok || snap.Status == protocol.StatusExited {
		return
	}
	all, ids, selector := childstore.ResolveSetSpec(snap.ExecutorSet, snap.ExecutorSelector)
	if all {
		return
	}
	var legacy []string
	if selector != "" {
		m := &legacyMaterializer{c: c}
		legacy, ok = m.ids(snap)
		if !ok {
			return
		}
		ids = legacy
	}
	added := !slices.Contains(ids, executorID)

	err := c.st.Update(childID, func(s *childstore.Session) {
		// The stored set is re-read under the row's own lock, so two overlapping
		// installs by one child both land.
		switch {
		case s.ExecutorSet == nil:
			s.ExecutorSet = withMember(legacy, executorID)
		case len(s.ExecutorSet) == 1 && s.ExecutorSet[0] == childstore.ExecutorSetAll:
			added = false
		case slices.Contains(s.ExecutorSet, executorID):
			added = false
		default:
			s.ExecutorSet = append(slices.Clone(s.ExecutorSet), executorID)
		}
	})
	if err != nil {
		slog.Warn("executor set: could not update a child's set", "child", childID, "error", err)
		return
	}
	if selector != "" || added {
		c.persistExecutorSets([]string{childID})
	}
}

func withMember(ids []string, id string) []string {
	out := slices.Clone(ids)
	if out == nil {
		out = []string{}
	}
	if !slices.Contains(out, id) {
		out = append(out, id)
	}
	return out
}

// dropMember removes executorID from childID's stored set under the row's lock.
// A nil (legacy) set becomes materialized, which the caller computed. It reports
// whether the id was in the set.
func (c *Controller) dropMember(childID, executorID string, materialized []string) (held bool) {
	err := c.st.Update(childID, func(s *childstore.Session) {
		cur := s.ExecutorSet
		if cur == nil {
			cur = materialized
			held = true
		} else {
			held = slices.Contains(cur, executorID)
		}
		if !held {
			return
		}
		rest := make([]string, 0, len(cur))
		for _, id := range cur {
			if id != executorID {
				rest = append(rest, id)
			}
		}
		s.ExecutorSet = rest
	})
	return err == nil && held
}

// removeFromExecutorSets takes a removed executor out of the stored set of every
// non-closed child of its owner (exited and native subagent rows included, since
// a resumed child reads the stored set). The row is already gone, so the caller
// passes its labels: a legacy selector child is recognised by the labels the row
// carried.
//
// A sandbox row is reached by ownership, never by selection, so only a child that
// holds it by id changes.
func (c *Controller) removeFromExecutorSets(executorID, ownerUserID string, labels map[string]string) {
	if c.st == nil {
		return
	}
	isSandbox := isSandboxRow(executors.Executor{Labels: labels})

	var persist []string
	m := &legacyMaterializer{c: c}
	for _, snap := range c.setHoldersOf(ownerUserID) {
		all, ids, selector := childstore.ResolveSetSpec(snap.ExecutorSet, snap.ExecutorSelector)
		switch {
		case all:
		case selector != "":
			sel, err := executors.ParseSelector(selector)
			if isSandbox || err != nil || !sel.Matches(labels) {
				continue
			}
			rest, ok := m.ids(snap)
			if !ok {
				continue
			}
			c.dropMember(snap.ChildID, executorID, rest)
			persist = append(persist, snap.ChildID)
		case slices.Contains(ids, executorID):
			// Every holder of a set has a row to write it to, native subagents
			// included: a native child is a persisted child (migration 0077 and
			// EnsureThreadChild) and its own requests resolve against its set.
			if c.dropMember(snap.ChildID, executorID, nil) {
				persist = append(persist, snap.ChildID)
			}
		}
	}
	c.persistExecutorSets(persist)
}

// executorConnectSetter is the pool's on-connect registration seam.
type executorConnectSetter interface {
	SetOnConnect(fn func(executorID string))
}

// wireExecutorConnect registers the on-connect hook.
func (c *Controller) wireExecutorConnect(ctx context.Context, pool executorConnectSetter) {
	pool.SetOnConnect(func(id string) { c.onExecutorConnect(ctx, id) })
}

// onExecutorConnect is everything that happens when an executor's connection is
// installed. It runs on its own goroutine, outside Pool.mu, once per
// connection, which is also what resumes the recovered children waiting for THIS
// executor (pending_resume.go): the sweep runs on every connect and leaves
// still-unsatisfied children pended.
func (c *Controller) onExecutorConnect(ctx context.Context, id string) {
	// A new connection can be a new process on a new image, so any listing
	// remembered for the old one is stale.
	c.dropClaudeToolListings(id)
	c.sweepPendingResumes()
	// A launch waits on the connection ARRIVING, never on a poll: the
	// installer's one-shot waiters for this executor fire here.
	c.installConnected(id)
	if c.skillPusher != nil {
		if err := c.skillPusher.pushIfEligible(ctx, id); err != nil {
			slog.Warn("skill sync on connect failed", "executor", id, "error", err)
		}
	}
	if c.pymodulePusher != nil {
		if _, err := c.pymodulePusher.pushIfEligible(ctx, id); err != nil {
			slog.Warn("pymodule sync on connect failed", "executor", id, "error", err)
		}
	}
}

// removeSandboxFromExecutorSets is a removed sandbox's effect on sets: the
// child that holds it by id loses it.
func (c *Controller) removeSandboxFromExecutorSets(row sandbox.Row) {
	if row.ExecutorID == "" {
		return
	}
	c.removeFromExecutorSets(row.ExecutorID, row.OwnerUserID,
		map[string]string{sandbox.RowLabelSandbox: "1"})
}

// rollbackExecutorRow deletes the executor row of an install that did not reach
// a connection and takes it out of any set it entered meanwhile. ctx bounds the
// row read.
func (c *Controller) rollbackExecutorRow(ctx context.Context, executorID string) {
	row, haveRow := c.executorRowByID(ctx, executorID)
	c.deleteExecutorRow(executorID)
	if haveRow {
		c.removeFromExecutorSets(row.ID, row.OwnerUserID, row.Labels)
	}
}
