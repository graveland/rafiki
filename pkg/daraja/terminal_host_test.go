// SPDX-License-Identifier: Apache-2.0

package daraja

import (
	"connectrpc.com/connect"
	"errors"
	"go.graveland.dev/rafiki/internal/launchevidence"
	"go.graveland.dev/rafiki/pkg/darajapb"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/child"
)

func TestHostShutdownIsTerminal(t *testing.T) {
	h, _ := startRestartFreshHost(t)
	c := assert.NewAborting(t)
	generation := h.exitCh
	_, _, err := h.Shutdown(time.Second)
	c.NoError(err, "Shutdown acknowledgement")
	select {
	case <-h.Done():
	default:
		t.Fatal("shutdown returned before Done")
	}
	// Port of the saved 3/3 overlay: enter the real post-backoff restart
	// body after ACK, as if the watcher was descheduled just after its select.
	pid, err := h.restart(ChildSpec{}, 0, generation)
	c.Eq(errHostTerminal, err, "post-backoff restart admitted pid %d", pid)
	_, err = h.Restart(ChildSpec{}, 0)
	c.Eq(errHostTerminal, err, "explicit Restart after ACK")
	c.Eq(errHostTerminal, h.Start(), "Start after ACK")
	c.False(h.Running())
}

func TestHostStaleWatcherCannotReplaceExplicitRestart(t *testing.T) {
	// The old generation is reaped and its watcher is held at the
	// post-backoff seam. Even a replacement that exits before it is released
	// must not make that earlier generation current again.
	for _, replacementExits := range []bool{false, true} {
		h := NewHost(HostOptions{
			Binary: testChildBinary(t, `read -r line; exit 7`),
			Spec:   ChildSpec{Kind: KindClaude}, RespawnBackoff: time.Hour,
		})
		t.Cleanup(func() { _, _, _ = h.Shutdown(0) })
		c := assert.NewAborting(t)
		c.NoError(h.Start())
		old := h.exitCh
		exit := func() {
			t.Helper()
			c.NoError(h.WriteStdin([]byte("exit\n")))
			select {
			case ev := <-h.Events():
				c.Require().NotNil(ev.Exited)
				c.Eq(7, ev.Exited.ExitCode)
			case <-time.After(5 * time.Second):
				t.Fatal("no Exited")
			}
		}
		exit()
		pid, err := h.Restart(ChildSpec{}, 0)
		c.NoError(err)
		<-h.Events() // Restarted: Restart returned after publishing it
		if replacementExits {
			exit()
		}
		got, err := h.restart(ChildSpec{}, 0, old)
		c.NoError(err, "a superseded watcher should be a no-op")
		c.Eq(0, got, "obsolete watcher started pid %d", got)
		if replacementExits {
			c.False(h.Running())
		} else {
			c.Eq(pid, h.PID(), "obsolete watcher stopped explicit replacement")
		}
	}
}

// A gated Wait lets the test distinguish signal delivery from actual reap,
// and exercise the real Host timers with synctest's clock (no sleeps to
// arrange a race or production test hooks in the stop path).
type gatedTerminalRunner struct {
	result chan ExitInfo
	rungs  chan string
}

func (*gatedTerminalRunner) Start() (io.WriteCloser, io.ReadCloser, io.ReadCloser, error) {
	panic("test installs the runner directly")
}
func (*gatedTerminalRunner) PID() int { return 1 }
func (r *gatedTerminalRunner) Wait() (int, string) {
	i := <-r.result
	return i.ExitCode, i.Signal
}
func (r *gatedTerminalRunner) Terminate() error { r.rungs <- "term"; return nil }
func (r *gatedTerminalRunner) Interrupt() error { r.rungs <- "int"; return nil }
func (r *gatedTerminalRunner) Kill() error      { r.rungs <- "kill"; return nil }

type terminalStdin struct{ rungs chan string }

func (s terminalStdin) Close() error              { s.rungs <- "eof"; return nil }
func (terminalStdin) Write(p []byte) (int, error) { return len(p), nil }

func gatedTerminalHost() (*Host, *gatedTerminalRunner) {
	h := NewHost(HostOptions{Spec: ChildSpec{Kind: KindClaude}, Binary: "/usr/bin/true"})
	r := &gatedTerminalRunner{result: make(chan ExitInfo, 1), rungs: make(chan string, 8)}
	h.runner, h.stdin, h.exitCh = r, terminalStdin{r.rungs}, make(chan ExitInfo, 1)
	drained := make(chan struct{})
	close(drained)
	go h.watch(r, h.exitCh, drained, drained)
	return h, r
}

func TestHostShutdownWaitsForReapAndSharesResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := assert.NewAborting(t)
		h, runner := gatedTerminalHost()
		defer close(runner.result)
		type outcome struct {
			ExitInfo
			err error
		}
		stopped := make(chan outcome, 2)
		stop := func() {
			code, sig, err := h.Shutdown(0)
			stopped <- outcome{ExitInfo{code, sig}, err}
		}
		go stop()
		c.Eq("eof", <-runner.rungs)
		c.Eq("term", <-runner.rungs)
		c.Eq("kill", <-runner.rungs)
		synctest.Wait()
		select {
		case got := <-stopped:
			t.Fatalf("stop completed before Wait: %+v", got)
		default:
		}
		joining := make(chan struct{})
		go func() {
			close(joining)
			stop()
		}()
		<-joining
		want := ExitInfo{Signal: "killed"}
		runner.result <- want
		for range 2 {
			got := <-stopped
			c.NoError(got.err)
			c.Eq(want, got.ExitInfo)
		}
	})
}

func TestHostStopFailureCannotOverlapRunner(t *testing.T) {
	for _, method := range []string{"restart", "shutdown", "indeterminate-wait"} {
		t.Run(method, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := assert.NewAborting(t)
				h, runner := gatedTerminalHost()
				defer close(runner.result)
				var err error
				switch method {
				case "restart":
					_, err = h.Restart(ChildSpec{}, 0)
				case "shutdown":
					_, _, err = h.Shutdown(0)
				case "indeterminate-wait":
					runner.result <- ExitInfo{ExitCode: -1}
					_, _, err = h.Shutdown(0)
					c.Eq(errReapUnknown, err)
					_, _, err = h.Shutdown(0)
					c.Eq(errReapUnknown, err, "repeat must not fabricate success")
					c.Eq(errHostTerminal, h.Start())
					return
				}
				if !errors.Is(err, errReapTimeout) {
					t.Fatalf("%s: want post-kill timeout, got %v", method, err)
				}
				c.Eq(1, h.PID(), "old runner must remain tracked")
				if method == "shutdown" {
					_, err := h.Restart(ChildSpec{}, 0)
					c.Eq(errHostTerminal, err, "Restart must not touch a terminal host's still-stopping runner")
				}

				c.Error(h.Start(), "cannot start another process before reap")
				select {
				case <-h.Done():
					t.Fatal("timeout announced a completed stop")
				default:
				}
				runner.result <- ExitInfo{ExitCode: 7}
				code, _, err := h.Shutdown(0)
				c.NoError(err, "retry collects same runner's real outcome")
				c.Eq(7, code)
			})
		})
	}
}

// holdReapRunner delays the only Wait without fabricating a result or changing
// the process runner's signal methods.
type holdReapRunner struct {
	child.Runner
	release <-chan struct{}
}

func (r holdReapRunner) Wait() (int, string) {
	<-r.release
	return r.Runner.Wait()
}

func TestHostTerminalStopWitnessAfterShutdownTimeout(t *testing.T) {
	c := assert.NewAborting(t)
	runner, err := child.NewProcessRunner(child.SpawnSpec{
		PiBinary: "/bin/cat", InheritProcessGroup: true,
	})
	c.NoError(err)
	stdin, stdout, stderr, err := runner.Start()
	c.NoError(err)
	defer stdin.Close()
	defer stdout.Close()
	defer stderr.Close()

	h := NewHost(HostOptions{LaunchKey: launchevidence.Key{ChildID: "c_failed", LaunchID: "1245bdab-64ae-4440-a7de-2bbbd2f9416e"}})
	synctest.Test(t, func(t *testing.T) {
		c := assert.NewAborting(t)
		release := make(chan struct{})
		watched := make(chan struct{})
		defer func() {
			close(release)
			<-watched // keep the bubble clock running during the real Wait's polling
		}()
		held := holdReapRunner{Runner: runner, release: release}
		exitCh := make(chan ExitInfo, 1)
		h.runner, h.stdin, h.exitCh = held, stdin, exitCh
		// No output is sent to cat. The deliberate-stop watcher doesn't
		// wait for pumps.
		go func() {
			defer close(watched)
			h.watch(held, exitCh, nil, nil)
		}()

		resp, stopErr := NewServer(h).Shutdown(t.Context(), connect.NewRequest(&darajapb.ShutdownRequest{}))
		c.Eq(connect.CodeInternal, connect.CodeOf(stopErr))
		c.True(errors.Is(stopErr, errReapTimeout))
		c.True(resp == nil, "failed RPC carries no receipt")
		c.Eq("", h.TerminalLaunchID())
		c.Eq(runner.PID(), h.PID(), "track the same process until Wait")
		c.False(h.TerminalStopProven(), "timeout must not certify an unreaped child")
	})

	// The real Wait has now completed and the production watcher consumed
	// it. A later Shutdown can succeed, but must not erase the failed stop.
	c.False(h.Running(), "watcher should have collected the real Wait result")
	code, _, err := h.Shutdown(0)
	c.NoError(err, "retry after genuine reap")
	c.Eq(0, code, "cat exited on EOF or was signalled")
	c.False(h.TerminalStopProven(), "past failed Shutdown certified a later reap")
	reply, err := NewServer(h).Shutdown(t.Context(), connect.NewRequest(&darajapb.ShutdownRequest{}))
	c.NoError(err)
	c.False(reply.Msg.GetReaped())
	c.Eq("", reply.Msg.GetLaunchId())
}
