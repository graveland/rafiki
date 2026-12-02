package main

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/executor"
	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/executorpb/executorpbconnect"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
)

// homeView simulates the home executor's separate filesystem on the same host
// as the test. All workspace creation and calls still run a real server.
type homeView struct {
	*executor.Server
	path  string
	reads atomic.Int32
}

func (h *homeView) Provision(ctx context.Context, req *connect.Request[executorpb.ProvisionRequest]) (*connect.Response[executorpb.ProvisionResponse], error) {
	return h.Server.Provision(ctx, connect.NewRequest(&executorpb.ProvisionRequest{Workdir: h.path, AllowMissingWorkdir: req.Msg.GetAllowMissingWorkdir()}))
}

func (h *homeView) ProjectContext(ctx context.Context, req *connect.Request[executorpb.ProjectContextRequest]) (*connect.Response[executorpb.ProjectContextResponse], error) {
	h.reads.Add(1)
	return h.Server.ProjectContext(ctx, req)
}

func TestWorkdirFallbackHomeUsesOtherProjectAndReprovisionsPending(t *testing.T) {
	ck := assert.NewAborting(t)
	parent, err := os.MkdirTemp("/tmp", "wd-")
	ck.Require().NoError(err)
	t.Cleanup(func() { _ = os.RemoveAll(parent) })
	sock := filepath.Join(parent, "s")
	ln, err := net.Listen("unix", sock)
	ck.Require().NoError(err)
	t.Cleanup(func() { _ = ln.Close() })
	root, err := filepath.EvalSymlinks(t.TempDir())
	ck.Require().NoError(err)
	missing := filepath.Join(root, "arriving-project")
	sourcePath := t.TempDir()
	ck.NoError(os.WriteFile(filepath.Join(sourcePath, "CLAUDE.md"), []byte("UNIQUE_OTHER_PROJECT"), 0o600))
	home := &homeView{Server: executor.NewServer(executor.Options{Root: root}), path: missing}
	source := &homeView{Server: executor.NewServer(executor.Options{Root: t.TempDir()}), path: sourcePath}
	rows := map[string]executors.Executor{"home": row("home", "home"), "source": row("source", "source")}
	pool := execpool.New(pushEnrollingStore{byToken: rows})
	go func() { _ = pool.Serve(ln) }()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for id, srv := range map[string]*homeView{"home": home, "source": source} {
		_, h := executorpbconnect.NewExecutorServiceHandler(srv)
		go func() {
			_ = execpool.Connect(ctx, execpool.ConnectOptions{SocketPath: sock, EnrollToken: id, Handler: h})
		}()
	}
	for len(pool.Live()) != 2 {
		select {
		case <-ctx.Done():
			t.Fatal("both executors must join")
		case <-time.After(5 * time.Millisecond):
		}
	}
	c := newTestController(t)
	c.execPool = pool
	req := baseRequest()
	req.HomeExecutor = "home"
	req.Executors = []string{"home", "source"}
	req.Cwd = sourcePath
	ro, err := c.agentRuntimeOptionsFor(req, "c_workdir", false, "", "", "", "")
	ck.Require().NoError(err, "non-home hit admits the spawn")
	ck.StrContains(*ro.ProjectContext, "UNIQUE_OTHER_PROJECT")
	ck.Eq(int32(1), source.reads.Load())
	ck.Eq(int32(0), home.reads.Load())
	be := c.boundExecutorFor("c_workdir")
	execID, ws, ok := be.Current()
	ck.True(ok, "home remains bound during fallback")
	ck.Eq("home", execID)
	call := func() (string, string) {
		t.Helper()
		target := &tools.ExecutorTarget{Requested: "home"}
		res, err := be.Execute(tools.WithExecutorTarget(ctx, target), "bash", []byte(`{"command":"pwd"}`))
		ck.Require().NoError(err)
		return target.Note, strings.TrimSpace(res.Text)
	}
	fallback := "[home: " + missing + " not found, running in " + root + "]"
	note, pwd := call()
	ck.Eq(fallback, note)
	ck.Eq(root, pwd)
	// Lose the remote workspace while the connection stays healthy. The next
	// call must re-provision from the requested path, not pin the fallback root.
	ck.NoError(pool.Release(ctx, "home", ws))
	note, pwd = call()
	ck.Eq(fallback, note)
	ck.Eq(root, pwd)
	_, replacement, _ := be.Current()
	ck.NotEq(ws, replacement)
	ck.NoError(os.Mkdir(missing, 0o700))
	note, pwd = call()
	ck.Eq("[home: now running in "+missing+"]", note)
	ck.Eq(missing, pwd)
	note, pwd = call()
	ck.Eq("", note)
	ck.Eq(missing, pwd)
	ck.Eq(int32(1), source.reads.Load(), "source is read only once")
	ck.Eq(int32(0), home.reads.Load(), "later switch must not load context again")
}
