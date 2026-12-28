package integration_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/store"
)

func TestRecoveryPlaceholderRetainsJobExit(t *testing.T) {
	seed := requireExecutorDB(t)
	admin := openPool(t, seed)
	t.Cleanup(admin.Close)
	_, dsn := scratchDatabase(t, admin, seed, "recovery_exit", "")
	t.Setenv("RAFIKI_TEST_DSN", dsn)
	db := openPool(t, dsn)
	t.Cleanup(db.Close)
	ctx := t.Context()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(store.Migrate(ctx, db))
	g := bootAutoBgDaemon(t, dsn)
	t.Cleanup(func() { os.RemoveAll(g.homeDir) })
	old := g.daemon
	t.Cleanup(func() {
		if old.proc.ProcessState == nil {
			_ = old.proc.Process.Kill()
			_ = old.proc.Wait()
		}
	})
	g.enrollExecutorExtra(t, map[string]string{"env": "home"}, "--bash-promote-after", "1s")
	g.waitForLiveExecutors(t, 1)
	dir := t.TempDir()
	release, done := filepath.Join(dir, "release"), filepath.Join(dir, "done")
	marker := "recovery-exit-" + uniqueSuffix()
	child := spawnAutoBgChild(t, g.grantDaemon, writeAutoBgTurns(t, fmt.Sprintf("while [ ! -e '%s' ]; do sleep 0.05; done; echo %s; touch '%s'", release, marker, done)))
	waitForStatus(t, g.daemon, child, "idle", 15*time.Second)
	es := openChildEventsAll(t, g.grantDaemon, child)
	promptAutoBgChild(t, g.grantDaemon, child)
	es.waitEvent(t, userTextContains(child, "moved to the background as job"), 20*time.Second)
	g.stop(t, syscall.SIGKILL)
	var state, owner string
	must(db.QueryRow(ctx, `SELECT status, daemon_id FROM conversations.child WHERE child_id=$1 AND closed_at IS NULL`, child).Scan(&state, &owner))
	if state == "exited" || owner != g.daemonID {
		t.Fatalf("not a recoverable row: status=%q owner=%q", state, owner)
	}
	t.Logf("after SIGKILL: real fundi row status=%q, same daemon identity=%v", state, owner == g.daemonID)
	must(os.WriteFile(release, nil, 0600))
	waitForMarker(t, done, 10*time.Second)

	// Block only the resume's SELECT, not the recovery walk or WatchJobs.
	tx, err := db.Begin(ctx)
	must(err)
	defer func() { _ = tx.Rollback(context.Background()) }()
	_, err = tx.Exec(ctx, `LOCK TABLE conversations.child_memory_block IN ACCESS EXCLUSIVE MODE`)
	must(err)
	g.bootSuccessor(t)
	defer func() {
		if t.Failed() {
			t.Logf("successor stderr:\n%s", g.stderr.tail(10000))
		}
	}()
	pem, err := os.ReadFile(g.certPath)
	must(err)
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		t.Fatal("invalid fixture certificate")
	}
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, ServerName: "localhost"}}, Timeout: time.Second}
	defer client.CloseIdleConnections()
	metrics := func() string {
		res, err := client.Get("https://" + g.listenAddr + "/metrics")
		if err != nil {
			return err.Error()
		}
		defer res.Body.Close()
		data, err := io.ReadAll(res.Body)
		must(err)
		return "\n" + string(data)
	}
	const exited = `rafiki_executor_job_events_total{kind="exited"} 1`
	const running = `rafiki_executor_job_events_total{kind="running"} 0`
	const replay = `rafiki_executor_job_events_total{kind="replay_complete"} 1`
	const ack = `rafiki_executor_job_acks_total 1`
	const ackErr = `rafiki_executor_job_ack_errors_total 0`
	hasMetric := func(metrics, line string) bool {
		return strings.Contains(metrics, "\n"+line+"\n")
	}
	deadline := time.Now().Add(22 * time.Second)
	var m string
	for time.Now().Before(deadline) {
		m = metrics()
		if hasMetric(m, replay) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !hasMetric(m, replay) || !hasMetric(m, exited) || !hasMetric(m, running) {
		t.Fatalf("did not witness exit and first replay completion: %s", m)
	}
	waitForStatus(t, g.daemon, child, "exited", 2*time.Second)
	var blocked bool
	must(db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_locks WHERE relation='conversations.child_memory_block'::regclass AND mode='AccessShareLock' AND NOT granted)`).Scan(&blocked))
	if !blocked {
		t.Fatal("resume not blocked in artifact lookup")
	}
	count := func() int {
		var n int
		must(db.QueryRow(ctx, `SELECT count(*) FROM conversations.agent_inbox WHERE child_id=$1 AND body LIKE '%' || $2 || '%' AND body LIKE '%finished with exit code 0%'`, child, marker).Scan(&n))
		return n
	}
	n := count()
	t.Logf("while resume blocked and child store status=exited: exit events=1 running events=0 replay_complete=1 ack=%v ack_errors_zero=%v matching inbox rows=%d", hasMetric(m, ack), hasMetric(m, ackErr), n)
	must(tx.Rollback(ctx))
	waitForStatus(t, g.daemon, child, "idle", 15*time.Second)
	t.Logf("same child successfully resumed to idle; matching inbox rows=%d", count())
	if !hasMetric(m, ack) || !hasMetric(m, ackErr) {
		t.Fatalf("expected one successful ack; metrics:\n%s", m)
	}
	if n != 1 {
		t.Fatalf("want one durable exit before resume, got %d", n)
	}
	es2 := openChildEventsAll(t, g.grantDaemon, child)
	es2.waitEvent(t, userTextContainsAll(child, "finished with exit code 0", marker), 15*time.Second)
}
