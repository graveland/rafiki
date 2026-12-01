// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/darajapool"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/promptfile"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/users"
)

func memoryClaudeProxy(t *testing.T, c *Controller) {
	t.Helper()
	t.Setenv("RAFIKI_URL", "")
	t.Setenv("RAFIKI_PROXY_KINDS", "claude")
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	c.proxyURL = "http://127.0.0.1:1"
}

func assertMemoryArtifactCount(t *testing.T, f *forkFixture, want int) {
	t.Helper()
	var count int
	ck := assert.NewAborting(t)
	ck.NoError(f.pool.QueryRow(t.Context(), `SELECT count(*) FROM conversations.child_memory_block WHERE owner_user_id = $1`, f.owner).Scan(&count))
	ck.Eq(want, count)
}

func TestMemoryBlockClaudeFailedNewSpawns(t *testing.T) {
	for _, branch := range []string{"launch plan", "local fork refusal", "child spawn", "write record", "canceled record write", "name race", "daraja launch"} {
		t.Run(branch, func(t *testing.T) {
			f := memoryBlockFixture(t)
			c := f.ctrl
			ck := assert.NewAborting(t)
			memoryClaudeProxy(t, c)
			req := protocol.SpawnRequest{Kind: protocol.KindClaude, Cwd: t.TempDir(), PiBinary: fakePiBin(t), NoSession: true, Name: "worker"}
			owner := users.Identity{UserID: f.owner}
			wantCode, wantText, wantArtifacts, wantTokens := protocol.ErrSpawnFailed, "", 1, 0
			var keepID string
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			switch branch {
			case "launch plan":
				ck.NoError(os.MkdirAll(filepath.Dir(promptfile.Dir()), 0700))
				ck.NoError(os.WriteFile(promptfile.Dir(), nil, 0600))
				wantText = "spawn plan: claude launch files:"
			case "local fork refusal":
				wantArtifacts = 0 // refused before artifact persistence
				c.execPool = &fakePool{live: []execpool.LiveExecutor{{Executor: executors.Executor{ID: "x", Enabled: true, OwnerUserID: f.owner}}}}
				req.Executors = []string{"x"}
				wantText = "agent runner: " + localForkConfinedErr(protocol.KindClaude, "an executor set").Error()
			case "child spawn":
				unusable := filepath.Join(t.TempDir(), "not-executable-format")
				ck.NoError(os.WriteFile(unusable, []byte("not a program"), 0700))
				req.PiBinary = unusable
				wantText = "exec format error"
			case "write record":
				c.children = &failingChildStore{}
				wantText = "spawn c_"
			case "canceled record write":
				c.children = cancelThenFailChildStore{ChildStore: c.children, cancel: cancel}
				wantText = "spawn c_"
			case "name race":
				first, err := c.Spawn(t.Context(), req, owner)
				ck.NoError(err)
				keepID = first.ChildID
				// Hide the first child only from admission. The second write must lose
				// against the real Postgres index, not an injected error.
				c.st.Delete(first.ChildID)
				c.children = &racyNameStore{ChildStore: c.children}
				wantCode, wantText, wantArtifacts, wantTokens = protocol.ErrAlreadyExists, `name "worker" was taken concurrently; retry`, 2, 1
			case "daraja launch":
				c.execPool = &fakePool{live: []execpool.LiveExecutor{{Executor: executors.Executor{ID: "x", Enabled: true, OwnerUserID: f.owner}, Describe: &executorpb.DescribeResponse{LaunchKinds: []string{"claude"}}}}}
				c.execPoolConn = execpool.New(nil)
				c.darajaReg = darajapool.NewRegistry()
				c.darajaPool = darajapool.New(c.darajaReg)
				c.darajaDialAddr = "127.0.0.1:1"
				wantText = "launch daraja on executor x: no admin client for executor x"
			}
			_, err := c.Spawn(ctx, req, owner)
			ck.Error(err)
			if branch != "write record" && branch != "canceled record write" {
				ce := controllerError(t, err)
				ck.Eq(wantCode, ce.Code)
				if branch == "local fork refusal" || branch == "name race" {
					ck.Eq(wantText, ce.Message)
				}
			}
			ck.StrContains(err.Error(), wantText)
			assertMemoryArtifactCount(t, f, wantArtifacts)
			c.mcpTokensMu.RLock()
			tokenCount := len(c.mcpTokens)
			tokenMapInitialized := c.mcpTokens != nil
			_, keptToken := c.mcpTokensByChild[keepID]
			c.mcpTokensMu.RUnlock()
			ck.True(tokenMapInitialized, "must have really minted a credential")
			ck.Eq(wantTokens, tokenCount)
			if keepID != "" {
				ck.True(keptToken)
				ck.True(readSpawnMemoryBlock(t, f, keepID).Eligible)
			}
		})
	}
}

type cancelThenFailChildStore struct {
	childstore.ChildStore
	cancel context.CancelFunc
}

func (s cancelThenFailChildStore) Upsert(context.Context, childstore.ChildRecord) error {
	s.cancel()
	return context.Canceled
}

type commitThenFailChildStore struct{ childstore.ChildStore }

func (s commitThenFailChildStore) Upsert(ctx context.Context, r childstore.ChildRecord) error {
	if err := s.ChildStore.Upsert(ctx, r); err != nil {
		return err
	}
	return errors.New("lost child record acknowledgement")
}

func TestMemoryBlockCleanupRetainsPersistedChild(t *testing.T) {
	f := memoryBlockFixture(t)
	memoryClaudeProxy(t, f.ctrl)
	f.ctrl.children = commitThenFailChildStore{f.store}
	ck := assert.NewAborting(t)
	_, err := f.ctrl.Spawn(t.Context(), protocol.SpawnRequest{Kind: protocol.KindClaude, Cwd: t.TempDir(), PiBinary: fakePiBin(t), NoSession: true}, users.Identity{UserID: f.owner})
	ck.StrContains(err.Error(), "lost child record acknowledgement")
	assertMemoryArtifactCount(t, f, 1)
}

func TestMemoryBlockLocalClaudeFactsWithPoolButNoDaraja(t *testing.T) {
	f := memoryBlockFixture(t)
	memoryClaudeProxy(t, f.ctrl)
	f.ctrl.execPool = &fakePool{}
	f.ctrl.execPoolConn = execpool.New(nil)
	putSpawnMemory(t, f, "projects.demo", "local facts hook")
	ck := assert.NewAborting(t)
	res, err := f.ctrl.Spawn(t.Context(), protocol.SpawnRequest{Kind: protocol.KindClaude, Cwd: memoryBlockRepo(t), PiBinary: fakePiBin(t), NoSession: true}, users.Identity{UserID: f.owner})
	ck.NoError(err)
	b := readSpawnMemoryBlock(t, f, res.ChildID)
	ck.Eq("demo", b.Project)
	ck.True(strings.Contains(b.Body, "local facts hook"))
}
