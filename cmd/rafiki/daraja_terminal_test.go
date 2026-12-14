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
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/daraja"
	"go.graveland.dev/rafiki/pkg/darajapb"
	"go.graveland.dev/rafiki/pkg/darajapb/darajapbconnect"
	"go.graveland.dev/rafiki/pkg/darajapool"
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

func terminalLink(t *testing.T, host *daraja.Host, srv *daraja.Server, handler http.Handler) (*darajapool.Pool, chan<- os.Signal, <-chan struct{}, <-chan error) {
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
	sig := make(chan os.Signal, 1)
	done := make(chan error, 1)
	go func() {
		done <- serveDarajaConnection(ctx, cancel, sig, host, srv, daraja.ConnectOptions{
			Addr:    strings.TrimPrefix(listener.URL, "https://"),
			PinCert: fmt.Sprintf("%x", sha256.Sum256(listener.Certificate().Raw)),
			ChildID: "c_test", Ticket: ticket, Handler: handler,
		})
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
	for i := range 11 {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			c := assert.NewAborting(t)
			var body, wantSignal string
			var wantCode int32 = 7
			if i == 0 {
				// Replaces the shell in place, without a child that could
				// escape cleanup. SIG_IGN survives exec, requiring SIGKILL.
				body = `trap '' TERM; echo ready; while read -r line; do :; done; exec /bin/sleep 30`
				wantCode, wantSignal = 0, "killed"
			} else {
				body = `echo ready; while read -r line; do :; done; exit 7`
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
			handler := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.URL.Path == darajapbconnect.DarajaServiceShutdownProcedure {
					w = &shutdownReplyGate{ResponseWriter: w, atWrite: atWrite, release: release}
				}
				routes.ServeHTTP(w, req)
			})
			pool, _, reconnectStopped, loop := terminalLink(t, host, srv, handler)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			acked := make(chan error, 1)
			go func() {
				code, sig, err := pool.Shutdown(ctx, "c_test", 0)
				if err == nil && (code != wantCode || sig != wantSignal) {
					err = fmt.Errorf("wrong exit outcome (%d, %q)", code, sig)
				}
				acked <- err
			}()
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
			// Allow Write, then close the exact socket as the managed caller
			// does, only after it receives the successful response.
			close(release)
			c.NoError(<-acked, "inverted Shutdown ACK")
			pool.Evict("c_test")
			select {
			case err := <-loop:
				c.NoError(err)
			case <-ctx.Done():
				t.Fatal("host loop did not return after peer close")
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
	sig := make(chan os.Signal, 1)
	loop := make(chan error, 1)
	socket := filepath.Join(t.TempDir(), "absent.sock")
	go func() {
		loop <- serveDarajaConnection(ctx, cancel, sig, host, srv, daraja.ConnectOptions{
			SocketPath: socket, Ticket: "test-ticket",
		})
	}()
	sig <- syscall.SIGTERM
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
