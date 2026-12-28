// SPDX-License-Identifier: Apache-2.0

package integration_test

// The demonstration server: an ordinary daemon whose model provider is the script of
// pkg/demo. Check plays every scene, so a tool whose arguments change fails here.

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/types/known/durationpb"

	"go.graveland.dev/rafiki/pkg/demo"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

func TestDemoServer(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	machine := "demo-" + uniqueSuffix()
	model := httptest.NewServer(&demo.Provider{Executor: machine})
	t.Cleanup(model.Close)
	providers := filepath.Join(t.TempDir(), "providers.toml")
	c.NoError(os.WriteFile(providers, []byte(`default_provider = "demo"

[providers.demo]
kind = "anthropic"
base_url = "`+model.URL+`"

[providers.demo.models.scripted]
id = "scripted"
context_window = 100000
`), 0o600))
	dir := t.TempDir()
	c.NoError(demo.WriteSample(dir))
	d := bootMCPDaemon(t, "RAFIKI_PROVIDERS="+providers, "RAFIKI_EXECUTORS_ENABLED=1", "RAFIKI_EXECUTOR_STARTUP_WAIT=0")
	token := d.createMCPUser(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	// The executor of the real server, with the flags of its unit.
	enroll, err := d.connectClient().EnrollExecutor(ctx, questionCall(connect.NewRequest(&rafikiv1.EnrollExecutorRequest{
		Name: machine, Isolation: "none", WorkspaceMode: "pinned", Ttl: durationpb.New(time.Hour),
	}), token))
	c.NoError(err)
	executor := newTestExecutorCommand(t.TempDir(), nil,
		"--connect-socket", filepath.Join(d.homeDir, "rafiki", "executor.sock"), "--enroll-token", enroll.Msg.GetToken(),
		"--credential-file", filepath.Join(t.TempDir(), "cred"), "--root", dir, "--mcp-declared-only", "--no-lsp")
	c.NoError(executor.Start())
	t.Cleanup(func() {
		_ = executor.Process.Kill()
		_ = executor.Wait()
	})
	for {
		rows, err := d.connectClient().ListExecutors(ctx, questionCall(connect.NewRequest(&rafikiv1.ListExecutorsRequest{}), token))
		c.NoError(err)
		if slices.ContainsFunc(rows.Msg.GetRows(), (*rafikiv1.ExecutorRow).GetConnected) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	s := demo.Connect(d.proxyURL, token, dir)
	if err := s.Check(ctx); err != nil {
		t.Fatalf("%v\nstderr:\n%s", err, d.stderr.tail(4000))
	}
	c.EqDeep([]string(nil), openResults(ctx, t, d, token), "results after the check")
	left, err := os.ReadDir(dir)
	c.NoError(err)
	c.Eq(3, len(left), "files in the project; the executor adds none")
	for range 2 {
		c.NoError(s.Reset(ctx))
		c.NoError(s.Seed(ctx))
	}
	agents, err := d.connectClient().ListChildren(ctx, questionCall(connect.NewRequest(&rafikiv1.ListChildrenRequest{}), token))
	c.NoError(err)
	states := map[string]string{}
	for _, a := range agents.Msg.GetChildren() {
		states[a.GetName()] = a.GetDisplayState() + a.GetWaitingOn()
	}
	c.EqDeep(map[string]string{
		"start-here": "idle", "menu-page": "idle", "price-check": "idle", "house-rules": "idle", "publish": "waitingquestion",
	}, states)
	pending, err := d.connectClient().ListPendingMemories(ctx, questionCall(connect.NewRequest(&rafikiv1.ListPendingMemoriesRequest{}), token))
	c.NoError(err)
	c.Eq(1, len(pending.Msg.GetPending()))
	c.EqDeep([]string{"price-check"}, openResults(ctx, t, d, token), "results after two resets")
}

// openResults returns the names of the agents with an open notice of any kind.
func openResults(ctx context.Context, t *testing.T, d *daemon, token string) []string {
	t.Helper()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := d.connectClient().WatchNotices(ctx, questionCall(connect.NewRequest(&rafikiv1.WatchNoticesRequest{
		AfterId: "n_", Kinds: []string{"notice", "trouble", "result"},
	}), token))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.Close() }()
	var names []string
	for stream.Receive() && !stream.Msg().GetHeartbeat() {
		if n := stream.Msg().GetNotice(); n != nil {
			names = append(names, n.GetAgentName())
		}
	}
	return names
}
