package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/routing"
	"go.graveland.dev/rafiki/pkg/users"

	"github.com/multigres/testkit/assert"
)

// testSocketDir returns a temp directory with a short path (macOS UDS paths
// are capped at 104 bytes; t.TempDir() names exceed this for long test names).
func testSocketDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "rafiki")
	assert.NewAborting(t).NoError(err, "mkdirtemp")
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

// fakePiBin returns the path to fake-pi.sh for use in shutdown tests.
func fakePiBin(t *testing.T) string {
	t.Helper()
	_, here, _, _ := runtime.Caller(0)
	repoRoot := filepath.Join(filepath.Dir(here), "..", "..")
	p := filepath.Join(repoRoot, "test", "integration", "fake-pi.sh")
	_, err := os.Stat(p)
	assert.NewAborting(t).NoError(err, "fake-pi.sh not found at %s", p)
	return p
}

// newTestController creates a Controller wired with temp directories. It does
// not start the periodic sweeps — callers that need them must call
// startPeriodicSweeps manually.
func newTestController(t *testing.T) *Controller {
	t.Helper()
	dir := testSocketDir(t)
	stateDir := filepath.Join(dir, "state")
	logsDir := filepath.Join(dir, "logs")
	for _, d := range []string{stateDir, logsDir} {
		assert.NewAborting(t).NoError(os.MkdirAll(d, 0o700), "mkdirall %s", d)
	}
	st := childstore.New()
	ctrl := NewController(st, stateDir, logsDir, filepath.Join(dir, "c.sock"), nil, nil, nil, false, t.Context(), nil, nil, nil, nil)
	// No database in a unit fixture, so the children it spawns exist only in its
	// store: the lineage source answers from there (see liveLineage). A daemon
	// with neither is a wiring fault, which is why the Controller has no
	// live-set fallback to lean on.
	ctrl.lineage = liveLineage(ctrl)
	// Real fundi engines warm the catalog even when no prompt is sent. Keep
	// that path offline without changing the production nil-catalog fallback
	// or the fixture's other services; callers may still replace the catalog.
	ctrl.catalog = routing.NewModelCatalog(&http.Client{Transport: modelsTestTransport(testCatalogResponse)}, time.Hour, slog.New(slog.DiscardHandler))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := ctrl.ShutdownAllChildren(ctx, time.Second, time.Second); err != nil {
			t.Logf("newTestController cleanup: ShutdownAllChildren: %v", err)
		}
	})
	return ctrl
}

func testCatalogResponse(req *http.Request) (*http.Response, error) {
	if req.Method != http.MethodGet || req.URL.String() != "https://openrouter.ai/api/v1/models" {
		return nil, fmt.Errorf("unexpected test catalog request: %s %s", req.Method, req.URL)
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(strings.NewReader(`{"data":[]}`)),
	}, nil
}

func TestNewTestControllerWarmsCatalogOffline(t *testing.T) {
	// Do not rely on a best-effort Warm call returning: a failed request
	// returns too. A saved snapshot proves the in-memory fetch succeeded.
	synctest.Test(t, func(t *testing.T) {
		ck := assert.NewAborting(t)
		c := newTestController(t)
		ro, err := c.spawnAgentRuntimeOptions(protocol.SpawnRequest{
			Kind: protocol.KindFundi, Cwd: t.TempDir(), Model: "anthropic/claude-sonnet-4-5",
		}, "c_offline_catalog", false, "", "")
		ck.NoError(err)
		ck.True(ro.Catalog != nil, "fundi must not construct its default HTTP catalog")
		snapshot := &byteSnapshotStore{}
		ro.Catalog.WithCache(snapshot).Warm()
		ck.True(len(snapshot.data) > 0, "warm must successfully fetch the in-memory model list")
		ck.Empty(ro.Catalog.Rows(), "default catalog must not introduce model facts")
	})
}

// spawnTestChild spawns a claude child (fake-pi.sh as the binary — the fake is
// ReadyOnSpawn so it reaches idle on process-up regardless of protocol) through
// the controller and waits for it to reach idle. env entries are forwarded to
// the child process.
func spawnTestChild(t *testing.T, ctrl *Controller, env map[string]string) string {
	t.Helper()

	req := protocol.SpawnRequest{
		Kind:      protocol.KindClaude,
		Cwd:       t.TempDir(),
		PiBinary:  fakePiBin(t),
		NoSession: true,
		Env:       env,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	res, err := ctrl.Spawn(ctx, req, users.Identity{})
	assert.NewAborting(t).NoError(err, "spawn")
	return res.ChildID
}

// TestController_ShutdownAllChildren_Basic spawns two fake children and verifies
// that ShutdownAllChildren drives them both to StatusExited cleanly.
func TestController_ShutdownAllChildren_Basic(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)

	ctrl := newTestController(t)

	id1 := spawnTestChild(t, ctrl, nil)
	id2 := spawnTestChild(t, ctrl, nil)

	// Both should be in the child manager as live children.
	for _, id := range []string{id1, id2} {
		_, ok := ctrl.cm.Get(id)
		c.True(ok, "child %s not live before shutdown", id)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	c.NoError(ctrl.ShutdownAllChildren(shutdownCtx, 5*time.Second, 2*time.Second), "ShutdownAllChildren")

	// monitorChild (running in a goroutine) calls handleChildExit asynchronously
	// after the process exits. Poll for StatusExited in the store.
	for _, id := range []string{id1, id2} {
		waitForExited(t, ctrl.st, id, 5*time.Second)
	}
}

// TestController_ShutdownAllChildren_Empty verifies no error and no panic when
// there are no live children.
func TestController_ShutdownAllChildren_Empty(t *testing.T) {
	t.Parallel()

	ctrl := newTestController(t)

	ctx := context.Background()
	assert.NewAborting(t).NoError(ctrl.ShutdownAllChildren(ctx, time.Second, time.Second), "unexpected error with no children")
}

// TestController_ShutdownAllChildren_CtxExpires verifies that ShutdownAllChildren
// returns ctx.Err() when the context deadline is exceeded before all children exit.
//
// We use FAKE_PI_SHUTDOWN_DELAY=60 so the fake-pi lingers for 60 seconds after
// stdin closes. The per-child Shutdown timeouts (50ms + 200ms) are larger than
// the context (10ms), so the goroutines haven't sent a result when ctx fires.
func TestController_ShutdownAllChildren_CtxExpires(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)

	ctrl := newTestController(t)

	// Spawn a child that takes a long time to exit after stdin close.
	_ = spawnTestChild(t, ctrl, map[string]string{
		"FAKE_PI_SHUTDOWN_DELAY": "60",
	})

	// Very short context — expires before the child can finish shutting down.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()

	err := ctrl.ShutdownAllChildren(shutdownCtx, 50*time.Millisecond, 200*time.Millisecond)
	c.Error(err, "expected ctx error, got nil")
	c.False(err != context.DeadlineExceeded, "expected DeadlineExceeded, got: %v", err)

	// The background goroutine will SIGTERM the child shortly after (within the
	// perChildShutdown window). Allow it to finish to avoid leaving orphaned
	// processes from the test suite.
	cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cleanupCancel()
	_ = ctrl.ShutdownAllChildren(cleanupCtx, 200*time.Millisecond, 500*time.Millisecond)
}

// waitForExited polls st until the child has StatusExited or the deadline passes.
func waitForExited(t *testing.T, st *childstore.Store, childID string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if snap, ok := st.Get(childID); ok && snap.Status == protocol.StatusExited {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	snap, _ := st.Get(childID)
	t.Errorf("child %s: status=%v after %v, want exited", childID, snap.Status, timeout)
}

// recordingChildStore captures every Upsert and AdoptOwnership so tests can
// assert on what the controller actually wrote, in order. The interface's
// remaining methods are bookkeeping this fake does not need to answer.
type recordingChildStore struct {
	mu        sync.Mutex
	upserts   []childstore.ChildRecord
	adoptions [][2]string // {childID, newDaemonID} per AdoptOwnership call
}

func (r *recordingChildStore) Upsert(_ context.Context, rec childstore.ChildRecord) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.upserts = append(r.upserts, rec)
	return nil
}

func (r *recordingChildStore) Delete(_ context.Context, _ string) error { return nil }

// IsClosed answers "not closed": no test in this package seeds a tombstoned row
// into this fake, and the real refusal is pinned against childstoredb.
func (r *recordingChildStore) IsClosed(_ context.Context, _ string) (bool, error) { return false, nil }

func (r *recordingChildStore) AdoptOwnership(_ context.Context, childID, daemonID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.adoptions = append(r.adoptions, [2]string{childID, daemonID})
	return nil
}

func (r *recordingChildStore) List(_ context.Context) ([]childstore.ChildRecord, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]childstore.ChildRecord(nil), r.upserts...), nil
}

// NameHolder reports no holder: this fake never enforces the name rule, so a
// caller that asks is told the name is free.
func (r *recordingChildStore) NameHolder(_ context.Context, _, _, _ string) (string, string, bool, error) {
	return "", "", false, nil
}

// lastUpsertFor returns the most recent record written for childID.
func (r *recordingChildStore) lastUpsertFor(childID string) (childstore.ChildRecord, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var found *childstore.ChildRecord
	for i := range r.upserts {
		if r.upserts[i].ChildID == childID {
			found = &r.upserts[i]
		}
	}
	if found == nil {
		return childstore.ChildRecord{}, false
	}
	return *found, true
}

// upsertsFor returns every record written for childID, in write order.
func (r *recordingChildStore) upsertsFor(childID string) []childstore.ChildRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []childstore.ChildRecord
	for i := range r.upserts {
		if r.upserts[i].ChildID == childID {
			out = append(out, r.upserts[i])
		}
	}
	return out
}

// hasUpsertWithStatus reports whether any record for childID was written with
// the given status.
func (r *recordingChildStore) hasUpsertWithStatus(childID, status string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, rec := range r.upserts {
		if rec.ChildID == childID && rec.Status == status {
			return true
		}
	}
	return false
}

// waitForRemoval polls until the child is gone from the manager — the final
// step of handleChildExit, and the only signal that its whole exit sequence
// (including the row persist) has completed.
func waitForRemoval(t *testing.T, cm *ChildManager, childID string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if _, alive := cm.Get(childID); !alive {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("child %s still in the manager after %v", childID, timeout)
}

// TestKillPersistsExitedRow pins the exit path's write discipline: a child
// that ends while the daemon is healthy must persist status=exited — the one
// durable fact recovery reads, "this child ended while a daemon was alive to
// record it" — with last_status carrying the pre-exit state as observability.
// Writing the row BEFORE MarkExited (the old order) recorded the pre-exit
// status in BOTH columns, so the row never said exited and every restart
// resumed every agent that had ever finished.
func TestKillPersistsExitedRow(t *testing.T) {
	t.Parallel()
	c := assert.NewCollecting(t)

	ctrl := newTestController(t)
	rec := &recordingChildStore{}
	ctrl.children = rec

	id := spawnTestChild(t, ctrl, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := ctrl.Kill(ctx, id, 5*time.Second, 2*time.Second)
	c.Require().NoError(err, "Kill")
	// Kill already waits on cm.Remove; this is belt and braces for the reader.
	waitForRemoval(t, ctrl.cm, id, 5*time.Second)

	last, ok := rec.lastUpsertFor(id)
	c.Require().True(ok, "no row was ever persisted for %s", id)
	c.Eq(string(protocol.StatusExited), last.Status, "persisted status = %q, want %q — a daemon restart must see this child as terminal", last.Status, protocol.StatusExited)
	c.Eq(string(protocol.StatusIdle), last.LastStatus, "persisted last_status = %q, want %q (the pre-exit state)", last.LastStatus, protocol.StatusIdle)
}

// TestDaemonShutdownDoesNotPersistExitRows pins the other half of the write
// discipline: the daemon's own shutdown writes NOTHING to child rows. The
// process is dying and its children die with it, so the rows must keep saying
// idle/streaming — that is what lets the next daemon's recovery resume them.
// Persisting exits here is what turned every redeploy into mass terminal exit.
func TestDaemonShutdownDoesNotPersistExitRows(t *testing.T) {
	t.Parallel()
	c := assert.NewCollecting(t)

	ctrl := newTestController(t)
	rec := &recordingChildStore{}
	ctrl.children = rec

	id1 := spawnTestChild(t, ctrl, nil)
	id2 := spawnTestChild(t, ctrl, nil)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	c.Require().NoError(ctrl.ShutdownAllChildren(shutdownCtx, 5*time.Second, 2*time.Second), "ShutdownAllChildren")

	// The children DID end — in memory. The rows must not say so.
	for _, id := range []string{id1, id2} {
		waitForExited(t, ctrl.st, id, 5*time.Second)
		waitForRemoval(t, ctrl.cm, id, 5*time.Second)
		c.False(rec.hasUpsertWithStatus(id, string(protocol.StatusExited)), "child %s: an exited row was persisted during daemon shutdown; recovery would never resume it", id)
	}
}
