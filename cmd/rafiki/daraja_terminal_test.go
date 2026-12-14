// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/daraja"
	"go.graveland.dev/rafiki/pkg/darajapb"
	"go.graveland.dev/rafiki/pkg/darajapb/darajapbconnect"
	"go.graveland.dev/rafiki/pkg/darajapool"
	"golang.org/x/sys/unix"
)

// Delay the ACK after the Host has returned success, but before the server
// can serialize the body. No time-based assumption about goroutine order.
type shutdownReplyGate struct {
	http.ResponseWriter
	atWrite chan struct{}
	release <-chan struct{}
}

func (g *shutdownReplyGate) Write(p []byte) (int, error) {
	select {
	case <-g.atWrite:
	default:
		close(g.atWrite)
	}
	<-g.release
	return g.ResponseWriter.Write(p)
}

func (g *shutdownReplyGate) Unwrap() http.ResponseWriter { return g.ResponseWriter }

// Observe writes and flushes without changing the quiet Relay's behavior.
type relayResponseProbe struct {
	http.ResponseWriter
	wrote *atomic.Bool
}

func (p *relayResponseProbe) Write(b []byte) (int, error) {
	p.wrote.Store(true)
	return p.ResponseWriter.Write(b)
}

func (p *relayResponseProbe) WriteHeader(status int) {
	p.wrote.Store(true)
	p.ResponseWriter.WriteHeader(status)
}

func (p *relayResponseProbe) Flush() {
	p.wrote.Store(true)
	_ = http.NewResponseController(p.ResponseWriter).Flush()
}

func (p *relayResponseProbe) Unwrap() http.ResponseWriter { return p.ResponseWriter }

func terminalLink(t *testing.T, host *daraja.Host, srv *daraja.Server, handler http.Handler, life <-chan struct{}, after func(time.Duration) <-chan time.Time) (*darajapool.Pool, chan<- struct{}, <-chan struct{}, <-chan error) {
	t.Helper()
	c := assert.NewAborting(t)
	pool := darajapool.New(darajapool.NewRegistry())
	ticket, err := pool.Reg().MintTicket("c_test")
	c.NoError(err)
	listener := httptest.NewTLSServer(pool.UpgradeHandler())
	t.Cleanup(listener.Close)
	t.Cleanup(func() { pool.Evict("c_test") })
	live := make(chan struct{}, 1)
	t.Cleanup(pool.OnConnect(func(string) {
		select {
		case live <- struct{}{}:
		default:
		}
	}))

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	sig := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- serveDarajaConnection(ctx, cancel, sig, life, host, srv, daraja.ConnectOptions{
			Addr:    strings.TrimPrefix(listener.URL, "https://"),
			PinCert: fmt.Sprintf("%x", sha256.Sum256(listener.Certificate().Raw)),
			ChildID: "c_test", Ticket: ticket, Handler: handler,
		}, after, (&darajaHostStop{host: host}).stop)
	}()
	select {
	case <-live:
	case err := <-done:
		t.Fatalf("host ended before Upgrade: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("no authenticated inverted connection")
	}
	return pool, sig, ctx.Done(), done
}

func terminalChild(t *testing.T, body string) *daraja.Host {
	t.Helper()
	c := assert.NewAborting(t)
	binary := filepath.Join(t.TempDir(), "fake-claude")
	c.NoError(os.WriteFile(binary, []byte("#!/bin/sh\n"+body+"\n"), 0700))
	host := daraja.NewHost(daraja.HostOptions{Binary: binary, Spec: daraja.ChildSpec{Kind: daraja.KindClaude}, RespawnBackoff: time.Hour})
	c.NoError(host.Start())
	t.Cleanup(func() { _, _, _ = host.Shutdown(0) })
	select {
	case ev := <-host.Events():
		c.Eq("ready\n", string(ev.Stdout))
	case <-time.After(5 * time.Second):
		t.Fatal("child did not report readiness")
	}
	return host
}

func TestDarajaInvertedShutdownACK(t *testing.T) {
	for i := range 14 {
		name := fmt.Sprint(i)
		switch i {
		case 11:
			name = "signal"
		case 12:
			name = "nonclosing"
		case 13:
			name = "lifeline"
		}
		t.Run(name, func(t *testing.T) {
			c := assert.NewAborting(t)
			body := `echo ready; while read -r line; do :; done; exit 7`
			wantCode, wantSignal := 7, ""
			var exitGate *os.File
			switch name {
			case "0":
				// Replaces the shell in place, without a child that could
				// escape cleanup. SIG_IGN survives exec, requiring SIGKILL.
				body = `trap '' TERM; echo ready; while read -r line; do :; done; exec /bin/sleep 30`
				wantCode, wantSignal = 0, "killed"
			case "signal", "lifeline":
				fifo := filepath.Join(t.TempDir(), "exit-gate")
				c.NoError(unix.Mkfifo(fifo, 0600))
				fd, err := unix.Open(fifo, unix.O_RDWR|unix.O_NONBLOCK|unix.O_CLOEXEC, 0600)
				c.NoError(err)
				exitGate = os.NewFile(uintptr(fd), fifo)
				defer exitGate.Close()
				t.Setenv("DARAJA_TEST_EXIT_GATE", fifo)
				body = `echo ready; while read -r line; do :; done; echo closing; read -r line < "$DARAJA_TEST_EXIT_GATE"; exit 7`
			}
			host := terminalChild(t, body)
			srv := daraja.NewServer(host)
			_, routes := srv.Routes()
			atWrite, release := make(chan struct{}), make(chan struct{})
			defer func() {
				select {
				case <-release:
				default:
					close(release) // release the handler on failure
				}
			}()
			relayEntered, relayEnded := make(chan struct{}), make(chan struct{})
			var relayWrote atomic.Bool
			handler := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch req.URL.Path {
				case darajapbconnect.DarajaServiceRelayProcedure:
					w = &relayResponseProbe{ResponseWriter: w, wrote: &relayWrote}
					close(relayEntered)
					defer close(relayEnded)
				case darajapbconnect.DarajaServiceShutdownProcedure:
					w = &shutdownReplyGate{ResponseWriter: w, atWrite: atWrite, release: release}
				}
				routes.ServeHTTP(w, req)
			})
			// Only the test can fire the tail timer. A managed row cannot
			// pass by waiting five seconds and falling out of the loop.
			tail := make(chan time.Time, 1)
			tailArmed := make(chan time.Duration, 1)
			var life <-chan struct{}
			stopLife := func() {}
			if name == "lifeline" {
				r, w, err := os.Pipe()
				c.NoError(err)
				control := &darajaControl{lifeFD: int(r.Fd()), proofFD: -1}
				var join func()
				life, join = control.watch(&darajaHostStop{host: host})
				defer r.Close()
				defer join()
				defer w.Close()
				stopLife = func() { c.NoError(w.Close()); <-life }
			}
			pool, sigCh, reconnectStopped, loop := terminalLink(t, host, srv, handler, life, func(d time.Duration) <-chan time.Time {
				tailArmed <- d
				return tail
			})
			t.Cleanup(func() {
				select {
				case tail <- time.Now():
				default:
				}
			})
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			select {
			case <-relayEntered:
			case <-ctx.Done():
				t.Fatal("inverted Relay did not reach the host")
			}
			runner, err := darajapool.NewRunner(pool, "c_test")
			c.NoError(err, "bind managed Runner to the authenticated launch")
			var afterStart func()
			if exitGate != nil {
				events, unsub, err := pool.WatchLive("c_test")
				c.NoError(err)
				defer unsub()
				afterStart = func() {
					// EOF proves Server.Shutdown already admitted the RPC.
					// The child cannot reap normally until the FIFO is released,
					// so neither Done nor ShutdownRequested can win the select.
					var stdout strings.Builder
					for !strings.Contains(stdout.String(), "closing\n") {
						select {
						case ev, ok := <-events:
							c.True(ok, "Relay ended before child saw stdin EOF")
							c.NoError(ev.Err())
							stdout.Write(ev.Response().GetStdout())
						case <-ctx.Done():
							t.Fatal("child did not observe stdin EOF from the admitted Shutdown")
						}
					}
					if name == "lifeline" {
						stopLife()
					} else {
						select {
						case sigCh <- struct{}{}: // unbuffered: the loop took the signal branch
						case <-ctx.Done():
							t.Fatal("serve loop did not take the signal while Shutdown was pending")
						}
					}
					_, err := exitGate.WriteString("exit\n")
					c.NoError(err)
				}
			}
			acked := make(chan error, 1)
			go func() {
				if name == "nonclosing" {
					// Deliberately leave the actual socket open after the ACK.
					code, sig, err := pool.Shutdown(ctx, "c_test", 0)
					if err == nil && (int(code) != wantCode || sig != wantSignal) {
						err = fmt.Errorf("wrong exit outcome (%d, %q)", code, sig)
					}
					acked <- err
					return
				}
				err := runner.Kill()
				if err == nil {
					// Kill currently masks an RPC failure. Wait exposes the
					// actual ACK outcome rather than the -1 fallback.
					code, sig := runner.Wait()
					if code != wantCode || sig != wantSignal {
						err = fmt.Errorf("wrong exit outcome (%d, %q)", code, sig)
					}
				}
				acked <- err
			}()
			if afterStart != nil {
				afterStart()
			}
			select {
			case <-atWrite:
			case err := <-acked:
				t.Fatalf("Shutdown ended before reply could be written: %v", err)
			case <-ctx.Done():
				t.Fatal("Shutdown never reached reply within daemon deadline")
			}
			select {
			case <-reconnectStopped:
			case err := <-loop:
				t.Fatalf("host loop exited before the ACK could be written: %v", err)
			case <-ctx.Done():
				t.Fatal("reconnect was not cancelled before waiting for peer close")
			}
			cli, err := pool.ClientFor("c_test")
			c.NoError(err, "relay EOF must not disconnect a pending Shutdown reply")
			resp, err := cli.Health(ctx, connect.NewRequest(&darajapb.HealthRequest{}))
			c.NoError(err, "peer still serves the exact connection with Shutdown reply pending")
			c.False(resp.Msg.GetRunning(), "only actual reap can construct the ACK")
			// The signal and lifeline rows deliberately drive Relay to
			// observe stdout EOF from the admitted Shutdown.
			if exitGate == nil {
				c.False(relayWrote.Load(), "quiet Relay must not have sent response headers")
			}
			select {
			case d := <-tailArmed:
				c.Eq(5*time.Second, d, "host gives a nonclosing peer a bounded tail")
			case <-ctx.Done():
				t.Fatal("host did not arm its shutdown tail")
			}
			// Only the managed caller can disconnect here; Evict is teardown
			// only. Check the removal before the host loop's tail can hide it.
			close(release)
			select {
			case err := <-acked:
				c.NoError(err, "managed Runner received the inverted Shutdown ACK")
			case <-ctx.Done():
				t.Fatal("managed Runner did not collect the Shutdown ACK within its deadline")
			}
			ackedAt := time.Now()
			if name == "nonclosing" {
				_, err := cli.Health(ctx, connect.NewRequest(&darajapb.HealthRequest{}))
				c.NoError(err, "nonclosing peer still has the inverted socket after ACK")
				select {
				case err := <-loop:
					t.Fatalf("host returned with the peer still open before its tail timer: %v", err)
				default:
				}
				tail <- time.Now()
			} else {
				_, err = pool.ClientFor("c_test")
				c.Error(err, "managed shutdown must disconnect the exact connection after the ACK")
			}
			select {
			case err := <-loop:
				c.NoError(err)
			case <-ctx.Done():
				t.Fatal("host loop did not return after managed disconnect with tail timer disabled")
			}
			if name != "nonclosing" {
				t.Logf("observed ACK to host loop return: %v", time.Since(ackedAt))
				select {
				case <-relayEnded:
				case <-ctx.Done():
					t.Fatal("Relay handler did not drain after connection teardown")
				}
			}
		})
	}
}

func TestDarajaSignalStopsCrashBackoff(t *testing.T) {
	c := assert.NewAborting(t)
	host := terminalChild(t, `echo ready; read -r line; exit 7`)
	srv := daraja.NewServer(host)
	// Wait for the actual crash watcher to report the exit, which is before
	// its backoff; the ordinary signal branch must cancel and seal the Host.
	c.NoError(host.WriteStdin([]byte("crash\n")))
	select {
	case ev := <-host.Events():
		c.Require().NotNil(ev.Exited)
		c.Eq(7, ev.Exited.ExitCode)
	case <-time.After(5 * time.Second):
		t.Fatal("no crash event before signal")
	}
	// No daemon is reachable; the process signal must still stop the host.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sig := make(chan struct{}, 1)
	loop := make(chan error, 1)
	socket := filepath.Join(t.TempDir(), "absent.sock")
	go func() {
		loop <- serveDarajaConnection(ctx, cancel, sig, nil, host, srv, daraja.ConnectOptions{
			SocketPath: socket, Ticket: "test-ticket",
		}, time.After, (&darajaHostStop{host: host}).stop)
	}()
	sig <- struct{}{}
	select {
	case err := <-loop:
		c.NoError(err)
	case <-time.After(5 * time.Second):
		t.Fatal("signal did not stop host with a crash in backoff")
	}
	_, err := host.Restart(daraja.ChildSpec{}, 0)
	c.Error(err, "signal-driven Shutdown must be terminal")
	code, _, err := host.Shutdown(0)
	c.NoError(err)
	c.Eq(7, code, "signal must retain the reaped generation's actual outcome")
}
