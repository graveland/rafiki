// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/executors"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

// startupScratchDSN gives a test its own database. The wait is decided by every
// executor row in the database, so on the shared one other tests' executors
// would decide the outcome.
func startupScratchDSN(t *testing.T) string {
	t.Helper()
	dsn := requireExecutorDB(t)
	admin := openPool(t, dsn)
	t.Cleanup(admin.Close)
	_, scratch := scratchDatabase(t, admin, dsn, "rafiki_startup", "")
	// The daemon fixtures sweep their rows through RAFIKI_TEST_DSN.
	t.Setenv("RAFIKI_TEST_DSN", scratch)
	return scratch
}

func healthzStatus(t *testing.T, base string) int {
	t.Helper()
	resp, err := (&http.Client{Timeout: 2 * time.Second}).Get(base + "/healthz")
	assert.NewAborting(t).NoError(err, "GET /healthz")
	defer resp.Body.Close()
	return resp.StatusCode
}

// TestStartupWaitsForARemoteExecutor restarts a daemon whose executor dials in
// over the TLS listener. The first control call after the restart must see the
// executor connected, which also proves the TLS listener admits it while
// control calls are held.
func TestStartupWaitsForARemoteExecutor(t *testing.T) {
	g := bootGrantDaemon(t, startupScratchDSN(t))
	c := assert.NewAborting(t)
	id := g.enrollExecutor(t, map[string]string{"machine": "remote"})
	g.waitForLiveExecutors(t, 1)
	g.stopDaemonNoRemove()

	const limit = 60 * time.Second
	d := restartDaemon(t, g.daemon, "startup-"+uniqueSuffix(), "RAFIKI_EXECUTOR_STARTUP_WAIT="+limit.String())
	started := time.Now()
	c.Eq(http.StatusServiceUnavailable, healthzStatus(t, d.proxyURL), "/healthz while the executor is away")

	ctx, cancel := context.WithTimeout(t.Context(), limit+10*time.Second)
	defer cancel()
	resp, err := d.control(t).ListExecutors(ctx, connect.NewRequest(&rafikiv1.ListExecutorsRequest{}))
	c.NoError(err, "ListExecutors\nstderr:\n%s", d.stderr.tail(4000))
	c.Less(limit, time.Since(started), "the call waited for the limit, not the executor")
	connected := false
	for _, e := range resp.Msg.GetRows() {
		connected = connected || (e.GetId() == id && e.GetConnected())
	}
	c.True(connected, "the first answer after a restart shows the executor missing: %v", resp.Msg)
	c.Eq(http.StatusOK, healthzStatus(t, d.proxyURL), "/healthz once ready")
}

// TestStartupRebuildsFundiAgentsAfterTheirExecutor restarts a daemon that has a
// fundi agent on a remote executor. The agent reads its project instructions
// from that machine when it is rebuilt, so the rebuild must come after the
// reconnect, and the first answer must already show the agent running.
func TestStartupRebuildsFundiAgentsAfterTheirExecutor(t *testing.T) {
	g := bootGrantDaemon(t, startupScratchDSN(t))
	c := assert.NewAborting(t)
	machine := "home-" + uniqueSuffix()
	g.enrollExecutor(t, map[string]string{"machine": machine})
	g.waitForLiveExecutors(t, 1)
	id, err := g.grantSpawn(t, "", "machine="+machine, "anthropic/claude-x")
	c.NoError(err, "spawn")
	daemonID := testProcessEnvValues(g.proc.Environ())["RAFIKI_DAEMON_ID"]
	g.stopDaemonNoRemove()

	d := restartDaemon(t, g.daemon, daemonID, "RAFIKI_EXECUTOR_STARTUP_WAIT=60s")
	ctx, cancel := context.WithTimeout(t.Context(), 70*time.Second)
	defer cancel()
	resp, err := d.control(t).GetChild(ctx, connect.NewRequest(&rafikiv1.GetChildRequest{ChildId: id}))
	c.NoError(err, "GetChild\nstderr:\n%s", d.stderr.tail(4000))
	c.Eq("idle", resp.Msg.GetChild().GetStatus(), "the first answer after the restart\nstderr:\n%s", d.stderr.tail(4000))

	log := d.stderr.String()
	joined, resumed := strings.Index(log, "execpool: executor joined"), strings.Index(log, "auto-resuming child")
	c.True(joined >= 0 && resumed > joined, "the agent was rebuilt before its executor joined (joined at %d, resumed at %d):\n%s", joined, resumed, log)
	c.NotStrContains(log, "project instructions were not loaded", "the agent was rebuilt without its project")
}

// TestStartupStopsWaitingForABrokenExecutor restarts a daemon whose executor
// never comes back.
func TestStartupStopsWaitingForABrokenExecutor(t *testing.T) {
	g := bootGrantDaemon(t, startupScratchDSN(t))
	c := assert.NewAborting(t)
	row, _, err := g.store.Create(t.Context(), executors.NewToken{
		Labels: map[string]string{"machine": "broken"}, Isolation: "none", WorkspaceMode: "pinned",
	})
	c.NoError(err, "create executor row")
	c.NoError(g.store.TouchSeen(t.Context(), row.ID), "mark it seen")
	g.stopDaemonNoRemove()

	const limit = 3 * time.Second
	d := restartDaemon(t, g.daemon, "startup-"+uniqueSuffix(), "RAFIKI_EXECUTOR_STARTUP_WAIT="+limit.String())
	started := time.Now()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	_, err = d.control(t).ListChildren(ctx, connect.NewRequest(&rafikiv1.ListChildrenRequest{}))
	c.NoError(err, "ListChildren\nstderr:\n%s", d.stderr.tail(4000))
	// The clock starts after the daemon's own, so allow for the gap.
	c.Greater(limit/2, time.Since(started), "the call was not held")
	// The line is written before the call is released, but reaches this process
	// through a pipe of its own.
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if strings.Contains(d.stderr.String(), "executors did not reconnect in time") {
			break
		}
	}
	c.StrContains(d.stderr.String(), `did not reconnect in time; answering control calls without them" missing="[broken (`, "the log names the missing executor")
}

// TestStartupAnswersNothingWhileChildrenLoad blocks the daemon's read of the
// child table, so it stays in recovery for as long as the test wants.
func TestStartupAnswersNothingWhileChildrenLoad(t *testing.T) {
	c := assert.NewAborting(t)
	dsn := startupScratchDSN(t)
	old := bootDaemonDB(t, "startup-"+uniqueSuffix())
	old.stopDaemonNoRemove()

	pool := openPool(t, dsn)
	t.Cleanup(pool.Close)
	tx, err := pool.Begin(t.Context())
	c.NoError(err, "begin")
	defer tx.Rollback(context.Background()) //nolint:errcheck // released below on the success path
	_, err = tx.Exec(t.Context(), `LOCK TABLE conversations.child IN ACCESS EXCLUSIVE MODE`)
	c.NoError(err, "lock the child table")

	cmd := exec.Command(daemonBinary())
	cmd.Env = old.proc.Environ()
	stderr := &stderrBuf{}
	cmd.Stderr = stderr
	c.NoError(cmd.Start(), "restart daemon")
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		os.RemoveAll(old.homeDir)
	})
	base := waitProxyListen(t, stderr)

	// The port is bound, so the connection succeeds and the request waits.
	answered := make(chan error, 1)
	go func() {
		resp, err := http.Get(base + "/healthz")
		if err == nil {
			resp.Body.Close()
		}
		answered <- err
	}()
	select {
	case err := <-answered:
		t.Fatalf("the proxy face answered before the children were loaded (err %v)\nstderr:\n%s", err, stderr.tail(4000))
	case <-time.After(2 * time.Second):
	}
	_, err = net.Dial("unix", old.socketPath)
	c.Error(err, "the control socket accepted before the children were loaded")

	c.NoError(tx.Rollback(t.Context()), "release the child table")
	select {
	case err := <-answered:
		c.NoError(err, "the early request is answered once the children are loaded")
	case <-time.After(15 * time.Second):
		t.Fatalf("the early request was never answered\nstderr:\n%s", stderr.tail(4000))
	}
}
