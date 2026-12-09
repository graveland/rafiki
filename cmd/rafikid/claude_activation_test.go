// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"time"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/childstoredb"
	"go.graveland.dev/rafiki/pkg/daraja"
	"go.graveland.dev/rafiki/pkg/darajapool"
	"go.graveland.dev/rafiki/pkg/protocol"
)

func TestClaudeActivationEarlyInit(t *testing.T) {
	pool := scratchPool(t)
	for _, transport := range []string{"local", "daraja"} {
		for _, resume := range []bool{false, true} {
			name := "fresh"
			if resume {
				name = "resume"
			}
			t.Run(transport+"/"+name, func(t *testing.T) {
				ck := assert.NewAborting(t)
				c := newTestController(t)
				c.daemonID = newChildID()
				writes := &activationWrites{Store: childstoredb.New(pool)}
				c.children = writes
				id := newChildID()
				dir := t.TempDir()
				script := filepath.Join(dir, "early-claude")
				ck.NoError(os.WriteFile(script, []byte(`#!/bin/sh
printf '%s\n' '{"type":"system","subtype":"init","session_id":"early","model":"claude-test"}'
cat >/dev/null
`), 0o700))
				spec := child.SpawnSpec{ChildID: id, Cwd: dir, PiBinary: script, Provider: child.ClaudeProvider{}}
				if transport == "daraja" {
					spec.Runner = earlyInitDaraja(t, c, id, script, dir)
				}
				gen := c.installChildHooks(&spec, protocol.KindClaude)
				gate := gateClaudeMeta(&spec, gen)
				defer gate.finish(false)
				entered := make(chan struct{})
				gated := spec.OnMeta
				spec.OnMeta = func(md child.SnifferMetadata) { close(entered); gated(md) }
				ch, err := child.Spawn(t.Context(), spec)
				ck.Require().NoError(err)
				defer func() { gate.finish(false); _, _ = ch.Shutdown(time.Second, time.Second) }()
				c.claudeDeliveries.attach(ch, gen)
				var base *childstore.Snapshot
				want := "early"
				if resume {
					c.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindClaude, Cwd: dir, Status: protocol.StatusExited, SessionID: "saved", StartedAt: time.Now()})
					snap := mustSnapshot(t, c, id)
					base, want = &snap, "saved"
					ck.Require().NoError(c.writeRecord(id))
				}
				select {
				case <-entered:
				case <-time.After(5 * time.Second):
					t.Fatal("no early init callback")
				}
				ck.Eq("early", ch.Metadata().SessionID, "raw snapshot is already early")
				if !resume {
					c.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindClaude, Cwd: dir, Status: protocol.StatusSpawning, StartedAt: time.Now()})
					c.cm.Add(id, ch)
				}
				res, err := c.activateLiveChild(id, ch, script, protocol.SpawnRequest{Kind: protocol.KindClaude}, base, true, "", "", gate)
				ck.Require().NoError(err)
				if resume {
					ck.Eq(want, res.SessionID, "activation response must not expose rejected token")
					awaitWithin(t, 5*time.Second, "unwitnessed init ends only this child", func() bool { return mustSnapshot(t, c, id).Status == protocol.StatusExited })
					ck.NotEq("", mustSnapshot(t, c, id).Labels["rafiki/session-error"])
				} else {
					awaitWithin(t, 5*time.Second, "first accepted init survives activation", func() bool { return mustSnapshot(t, c, id).SessionID == want })
					awaitWithin(t, 5*time.Second, "fresh token durable before exit", func() bool {
						var session string
						err := pool.QueryRow(t.Context(), `SELECT session_id FROM conversations.child WHERE child_id=$1`, id).Scan(&session)
						return err == nil && session == want
					})
					_, err := c.Kill(t.Context(), id, time.Second, time.Second)
					ck.Require().NoError(err)
				}
				if resume {
					writes.mu.Lock()
					tokens := append([]string(nil), writes.tokens...)
					writes.mu.Unlock()
					for _, token := range tokens {
						ck.Eq(want, token, "no transient durable write of unaccepted launch token")
					}
				}
				ck.Eq(want, mustSnapshot(t, c, id).SessionID, "post-activation and exit in-memory token")
				awaitWithin(t, 5*time.Second, "durable exit keeps accepted token", func() bool {
					var session, status string
					err := pool.QueryRow(t.Context(), `SELECT session_id, status FROM conversations.child WHERE child_id=$1`, id).Scan(&session, &status)
					return err == nil && session == want && status == "exited"
				})
			})
		}
	}
}

// Real Daraja Host, authenticated upgrade, relay, and daemon Runner. This
// barrier observes the metadata in the stdout callback of the wrapped Child,
// not just the fake executable having written to its own pipe.
func earlyInitDaraja(t *testing.T, c *Controller, id, binary, dir string) child.Runner {
	t.Helper()
	return initDaraja(t, c, id, binary, dir, nil)
}

func initDaraja(t *testing.T, c *Controller, id, binary, dir string, wrap func(http.Handler) http.Handler) child.Runner {
	t.Helper()
	ck := assert.NewAborting(t)
	host := daraja.NewHost(daraja.HostOptions{Binary: binary, Cwd: dir, Spec: daraja.ChildSpec{Kind: daraja.KindClaude}})
	ck.Require().NoError(host.Start())
	t.Cleanup(func() { _, _, _ = host.Shutdown(100 * time.Millisecond) })
	reg := darajapool.NewRegistry()
	c.darajaPool = darajapool.New(reg)
	ticket, err := reg.MintTicket(id)
	ck.Require().NoError(err)
	socket := filepath.Join(testSocketDir(t), "da.sock")
	lis, err := net.Listen("unix", socket)
	ck.Require().NoError(err)
	web := &http.Server{Handler: c.darajaPool.UpgradeHandler()}
	go func() { _ = web.Serve(lis) }()
	t.Cleanup(func() { _ = web.Close() })
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	_, routes := daraja.NewServer(host).Routes()
	if wrap != nil {
		routes = wrap(routes)
	}
	live := make(chan struct{}, 1)
	stop := c.darajaPool.OnConnect(func(string) {
		select {
		case live <- struct{}{}:
		default:
		}
	})
	defer stop()
	go func() {
		_ = daraja.Connect(ctx, daraja.ConnectOptions{SocketPath: socket, ChildID: id, Ticket: ticket, Handler: routes})
	}()
	select {
	case <-live:
	case <-time.After(5 * time.Second):
		t.Fatal("Daraja did not connect")
	}
	runner, err := darajapool.NewRunner(c.darajaPool, id)
	ck.Require().NoError(err)
	return &darajaClaudeRunner{Runner: runner}
}

// Log every attempted durable token write, not only the final row. A bad
// activation must not briefly put the rejected token on disk.
type activationWrites struct {
	*childstoredb.Store
	mu     sync.Mutex
	tokens []string
}

func (s *activationWrites) Upsert(ctx context.Context, rec childstore.ChildRecord) error {
	s.mu.Lock()
	s.tokens = append(s.tokens, rec.SessionID)
	s.mu.Unlock()
	return s.Store.Upsert(ctx, rec)
}

// Freeze an old snapshot inside its Upsert. Confirm the writer actually
// excludes the concurrent adoption's upsert until the stale write completes.
func TestClaudeRecordWriteOrdersClearAdoption(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := &Controller{st: childstore.New()}
	const id = "c_write"
	c.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindClaude, SessionID: "A"})
	dst := &orderedTokenWrites{started: make(chan struct{}), release: make(chan struct{})}
	c.children = dst
	spec := child.SpawnSpec{ChildID: id}
	c.installChildHooks(&spec, protocol.KindClaude)
	oldDone := make(chan error, 1)
	go func() { oldDone <- c.writeRecord(id) }()
	<-dst.started
	locked := 0
	for i := range c.claudeRecordLocks {
		if c.claudeRecordLocks[i].TryLock() {
			c.claudeRecordLocks[i].Unlock()
		} else {
			locked++
		}
	}
	ck.Eq(1, locked, "stale upsert must hold the record writer lock")
	metaDone := make(chan struct{})
	go func() { spec.OnMeta(child.SnifferMetadata{SessionID: "B", ClearFrom: "A"}); close(metaDone) }()
	awaitWithin(t, time.Second, "hook adopted B even while old write is blocked", func() bool { return mustSnapshot(t, c, id).SessionID == "B" })
	if locked == 0 {
		<-metaDone
	} // mutant: force the stale commit to complete LAST
	close(dst.release)
	ck.NoError(<-oldDone)
	<-metaDone
	ck.Eq("B", dst.token, "stale status upsert cannot restore A on disk")
}

type orderedTokenWrites struct {
	childstore.ChildStore
	started, release chan struct{}
	mu               sync.Mutex
	token            string
}

func (s *orderedTokenWrites) Upsert(_ context.Context, rec childstore.ChildRecord) error {
	if rec.SessionID == "A" {
		close(s.started)
		<-s.release
	}
	s.mu.Lock()
	s.token = rec.SessionID
	s.mu.Unlock()
	return nil
}

func TestClaudeLateGenerationMetadataIsNotAuthority(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	const id = "c_replaced"
	c.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindClaude, SessionID: "A"})
	old, next := child.SpawnSpec{ChildID: id}, child.SpawnSpec{ChildID: id}
	c.installChildHooks(&old, protocol.KindClaude)
	c.installChildHooks(&next, protocol.KindClaude)
	old.OnMeta(child.SnifferMetadata{SessionID: "retired", ClearFrom: "A"})
	ck.Eq("A", mustSnapshot(t, c, id).SessionID, "late old callback cannot adopt into successor")
	next.OnMeta(child.SnifferMetadata{SessionID: "B", ClearFrom: "A"})
	ck.Eq("B", mustSnapshot(t, c, id).SessionID, "current callback is admitted")
}

func TestClaudeEndingRefusesResetAndAdoption(t *testing.T) {
	ck := assert.NewAborting(t)
	h := newClaudeDeliveryHarness(t, "c_ending")
	c := h.c
	id := "c_ending"
	ck.NoError(c.st.Update(id, func(s *childstore.Session) { s.SessionID = "A" }))
	spec := child.SpawnSpec{ChildID: id}
	c.installChildHooks(&spec, protocol.KindClaude)
	_, ok := c.claudeDeliveries.register(id, "u", "row", "/clear", nil, true)
	ck.True(ok)
	c.sessionIDEnded.Store(id, struct{}{})
	ck.False(spec.OnClaudeReset("u", "A"), "ending must not claim reset")
	ck.Empty(h.drain(), "ending must not publish receipt")
	spec.OnMeta(child.SnifferMetadata{SessionID: "B", ClearFrom: "A"})
	ck.Eq("A", mustSnapshot(t, c, id).SessionID, "previously granted witness cannot adopt after ending")
}
