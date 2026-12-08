// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"errors"
	"io"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/executorpb"
)

type mcpStartFailStream struct {
	request  *executorpb.MCPStdioRequest
	response *executorpb.MCPStdioResponse
	err      error
}

func (s *mcpStartFailStream) Receive() (*executorpb.MCPStdioRequest, error) {
	if s.request == nil {
		return nil, io.EOF
	}
	request := s.request
	s.request = nil
	return request, nil
}

func (s *mcpStartFailStream) Send(response *executorpb.MCPStdioResponse) error {
	s.response = response
	return s.err
}

func TestMCPStdioCleansUpOnStartedSendError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := assert.NewAborting(t)
		srv := NewServer(Options{
			Root:        t.TempDir(),
			MCPCommands: map[string][]string{"fixture": {"/bin/cat"}},
		})
		stream := &mcpStartFailStream{
			request: &executorpb.MCPStdioRequest{
				Msg: &executorpb.MCPStdioRequest_Start{Start: &executorpb.MCPStdioStart{Name: "fixture"}},
			},
			err: errors.New("started send failed"),
		}
		// Retain the handles so Stat observes closure by the handler, not GC.
		var pipes []struct{ r, w *os.File }
		openPipe := func() (*os.File, *os.File, error) {
			r, w, err := os.Pipe()
			if err == nil {
				pipes = append(pipes, struct{ r, w *os.File }{r, w})
				t.Cleanup(func() {
					_ = r.Close()
					_ = w.Close()
				})
			}
			return r, w, err
		}

		// Gate the real Wait so a missing join cannot pass just because the
		// child was reaped before the test got to observe the handler return.
		allowWait := make(chan struct{})
		waitProcess := func(cmd *exec.Cmd) error {
			<-allowWait
			return cmd.Wait()
		}
		done := make(chan error, 1)
		go func() { done <- srv.mcpStdio(t.Context(), stream, openPipe, waitProcess) }()
		synctest.Wait()
		// Let process-group termination finish on the bubble clock before
		// releasing the real Wait.
		time.Sleep(child.TermGrace)
		synctest.Wait()
		returnedBeforeWait := len(done) != 0
		close(allowWait)
		err := <-done

		c.True(err == stream.err, "handler returned %v, want original send error", err)
		c.False(returnedBeforeWait, "handler returned before the child could be reaped")
		pid := int(stream.response.GetStarted().GetPid())
		c.True(pid > 0, "failed send did not carry Started for a spawned child")
		err = syscall.Kill(pid, 0)
		c.True(errors.Is(err, syscall.ESRCH), "child %d was not reaped: signal 0 error = %v", pid, err)
		c.Eq(len(pipes), 3, "allocated pipe count")
		for _, end := range []struct {
			name string
			file *os.File
		}{
			{"stdin write", pipes[0].w},
			{"stdout read", pipes[1].r},
			{"stderr read", pipes[2].r},
		} {
			_, err := end.file.Stat()
			c.True(errors.Is(err, os.ErrClosed), "%s end remains open after Started send failure: Stat error = %v", end.name, err)
		}
	})
}
