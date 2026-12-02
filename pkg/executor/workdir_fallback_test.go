package executor_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/executor"
	"go.graveland.dev/rafiki/pkg/executorclient"
	"go.graveland.dev/rafiki/pkg/executorpb"
)

func TestProvisionWorkdirFallbackSwitchesExactlyOnceUnderConcurrentCalls(t *testing.T) {
	ck := assert.NewAborting(t)
	root := t.TempDir()
	wanted := filepath.Join(root, "project")
	cl := newTestClient(t, executor.NewServer(executor.Options{Root: root}))
	ctx := t.Context()
	_, err := cl.Provision(ctx, connect.NewRequest(&executorpb.ProvisionRequest{Workdir: wanted}))
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "strict provision must refuse")
	resp, err := cl.Provision(ctx, connect.NewRequest(&executorpb.ProvisionRequest{Workdir: wanted, AllowMissingWorkdir: true}))
	ck.Require().NoError(err)
	ck.Eq(wanted, resp.Msg.GetPendingWorkdir())
	ck.Eq(root, resp.Msg.GetWorkdir())
	ws := resp.Msg.GetWorkspaceId()
	_, err = cl.ProjectContext(ctx, connect.NewRequest(&executorpb.ProjectContextRequest{WorkspaceId: ws}))
	ck.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "the fallback root is not the project")
	type outcome struct {
		notices       []*executorpb.WorkdirNotice
		text, failure string
		err           error
	}
	run := func(ctx context.Context) (out outcome) {
		stream, err := cl.Execute(ctx, connect.NewRequest(&executorpb.ExecuteRequest{Tool: "bash", InputJson: []byte(`{"command":"pwd"}`), WorkspaceId: ws}))
		if err != nil {
			out.err = err
			return out
		}
		defer stream.Close()
		for stream.Receive() {
			ev := stream.Msg()
			if n := ev.GetWorkdir(); n != nil {
				out.notices = append(out.notices, n)
			}
			if result := ev.GetResult(); result != nil {
				out.text = executorclient.DecodeResult(result.Content).Text
			}
			if f := ev.GetFailed(); f != nil {
				out.failure = f.Message
			}
		}
		out.err = stream.Err()
		return out
	}
	first := run(ctx)
	ck.Require().NoError(first.err)
	ck.Require().Len(first.notices, 1)
	ck.Eq(executorpb.WorkdirNotice_FALLBACK, first.notices[0].State)
	ck.Eq(root, strings.TrimSpace(first.text))
	ck.NoError(os.Mkdir(wanted, 0o700))
	const calls = 12
	results := make([]outcome, calls)
	var wg sync.WaitGroup
	for i := range results {
		wg.Go(func() { results[i] = run(ctx) })
	}
	wg.Wait()
	switched := 0
	for _, out := range results {
		ck.Require().NoError(out.err)
		ck.Eq(wanted, strings.TrimSpace(out.text))
		for _, n := range out.notices {
			ck.Eq(executorpb.WorkdirNotice_SWITCHED, n.State)
			ck.Eq(wanted, n.Using)
			switched++
		}
	}
	ck.Eq(1, switched)
	ck.Len(run(ctx).notices, 0)
	ck.NoError(os.Remove(wanted))
	gone := run(ctx)
	ck.Len(gone.notices, 0)
	ck.False(strings.TrimSpace(gone.text) == root, "the workspace must not revert to root")
	ck.True(gone.failure != "" || strings.Contains(gone.text, "no such file"), "expected a visible failure, received %+v", gone)
}
