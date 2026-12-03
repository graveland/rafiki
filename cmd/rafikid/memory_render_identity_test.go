// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/proto"

	"go.graveland.dev/rafiki/pkg/connectapi"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/projectctx"
	"go.graveland.dev/rafiki/pkg/protocol"

	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/users"
)

func TestMemoryRenderMountedMappingOnlyIdentity(t *testing.T) {
	for _, guardedStore := range []bool{false, true} {
		name := "migration-shape"
		if guardedStore {
			name = "real-guarded-store"
		}
		t.Run(name, func(t *testing.T) {
			f := memoryBlockFixture(t)
			ck := assert.NewAborting(t)
			ctx := t.Context()
			human := recall.WithActor(ctx, recall.Actor{Kind: recall.ActorHuman, OwnerUserID: f.owner})
			// The production writer must be wired in the guarded-store subtest.
			store, hasGuard := any(f.ctrl.recall.render).(interface {
				PutProjectIdentity(context.Context, recall.ProjectIdentity) (recall.Memory, error)
			})
			if guardedStore && !hasGuard {
				t.Fatal("guarded PutProjectIdentity unavailable")
			}
			seed := func(id recall.ProjectIdentity) {
				t.Helper()
				if guardedStore {
					m, err := store.PutProjectIdentity(human, id)
					ck.NoError(err)
					ck.Eq("", m.Body)
				} else {
					meta, err := json.Marshal(map[string][]string{"dirs": id.Dirs, "remotes": id.Remotes})
					ck.NoError(err)
					_, err = f.pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,name,body,meta)
     VALUES ($1,$2,'identity','',$3)`, f.owner, "projects."+id.Slug, meta)
					ck.NoError(err)
				}
				var unpublished bool
				ck.NoError(f.pool.QueryRow(ctx, `SELECT body='' AND NOT published FROM conversations.memory
    WHERE owner_user_id=$1 AND path=$2::text::ltree AND name='identity' AND deleted_at IS NULL`, f.owner, "projects."+id.Slug).Scan(&unpublished))
				ck.True(unpublished, "mapping-only fixture must really exercise unpublished anchors")
			}
			seed(recall.ProjectIdentity{Slug: "machine-policy", Dirs: []string{"fixture-machine:/native/work"}})
			seed(recall.ProjectIdentity{Slug: "remote-policy", Remotes: []string{"org/nested/linked"}})
			seed(recall.ProjectIdentity{Slug: "wildcard-policy", Dirs: []string{"*:/native/work"}})
			for _, slug := range []string{"machine-policy", "remote-policy", "wildcard-policy"} {
				_, err := f.ctrl.recall.st.PutMemory(human, f.owner, recall.Memory{Path: "projects." + slug + ".auto-load", Name: "rule", Body: "instruction for " + slug}, recall.PutOpts{})
				ck.NoError(err)
			}
			foreign := insertOwnerUser(t, f.pool, uniqueForkName("mapping-foreign"), false)
			_, err := f.pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,name,body,meta,valid_until,deleted_at) VALUES
   ($1,'projects.aa-expired','identity','','{"dirs":["fixture-machine:/native/work/sub"]}',now()-interval '1 minute',NULL),
   ($1,'projects.aa-deleted','identity','','{"dirs":["fixture-machine:/native/work/sub"]}',NULL,now()),
   ($2,'projects.aa-foreign','identity','','{"dirs":["fixture-machine:/native/work/sub"]}',NULL,NULL)`, f.owner, foreign)
			ck.NoError(err)

			// Real Connect encoding and the daemon's route composer/auth middleware:
			// accepting this section with machine_name must not silently fall back to *.
			srv := connectapi.NewServer(nil)
			srv.SetRecallManager(connectRecall{c: f.ctrl})
			h := &server.Handler{}
			h.ControlPath, h.Control = connectControlRoute(srv, newStreamRegistry(), nil)
			auth := server.NewUserTokenAuth(fakeUserStore{token: proxyUserToken, id: users.Identity{UserID: f.owner}}, proxyBootToken, server.DefaultAuthCacheTTL)
			mux := http.NewServeMux()
			h.Mount(mux, auth.Middleware)
			ts := httptest.NewServer(mux)
			defer ts.Close()
			client := rafikiv1connect.NewControlClient(epochClient(ts.Client()), ts.URL)
			for _, tc := range []struct {
				facts *pb.MemoryProjectFacts
				want  string
				rule  recall.ProjectRule
			}{
				{&pb.MemoryProjectFacts{Cwd: "/native/work/sub", MachineName: "fixture-machine"}, "machine-policy", recall.RuleDirMapping},
				{&pb.MemoryProjectFacts{Cwd: "/native/work/sub"}, "wildcard-policy", recall.RuleDirMapping},
				{&pb.MemoryProjectFacts{Cwd: "/another/checkout", Remotes: []*pb.MemoryProjectRemote{{Url: "https://user:secret@example.com/Org/Nested/Linked.git"}}}, "remote-policy", recall.RuleLinkedRemote},
			} {
				req := connect.NewRequest(&pb.RenderMemoryRequest{Section: "auto-load", Facts: tc.facts})
				req.Header().Set("Authorization", "Bearer "+proxyUserToken)
				reply, err := client.RenderMemory(ctx, req)
				ck.NoError(err)
				ck.Eq(tc.want, reply.Msg.GetProject(), "wrong mapping on auto-load route")
				ck.Eq(string(tc.rule), reply.Msg.GetRule())
				ck.StrContains(reply.Msg.GetText(), "instruction for "+tc.want)
				ck.NotStrContains(reply.Msg.GetText(), "Memory is shared", "section must isolate instructions")
				for _, other := range []string{"machine-policy", "remote-policy", "wildcard-policy"} {
					if other != tc.want {
						ck.NotStrContains(reply.Msg.GetText(), "instruction for "+other)
					}
				}
			}
		})
	}
}

func TestMemoryRenderSkipsMalformedAndOversizedIdentity(t *testing.T) {
	f := memoryBlockFixture(t)
	ck := assert.NewAborting(t)
	ctx := t.Context()
	_, err := f.pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,name,body,meta) VALUES
 ($1,'projects.bad-shape','identity','','{"dirs":"do not leak malformed text"}'),
 ($1,'projects.oversized','identity','',jsonb_build_object('dirs',jsonb_build_array(repeat('peer secret',100000)))),
 ($1,'projects.good','identity','','{"dirs":["*:/working"]}')`, f.owner)
	ck.NoError(err)
	out, match, err := f.ctrl.renderMemoryBlock(ctx, f.owner, projectctx.Facts{Cwd: "/working"}, nil, nil, memoryRenderProfile{TopLevel: true})
	ck.NoError(err)
	ck.Eq("good", match.Slug)
	ck.StrContains(out.Text, "invalid identity mapping for \"bad-shape\"")
	ck.StrContains(out.Text, "invalid identity mapping for \"oversized\"")
	ck.NotStrContains(out.Text, "peer secret")
	ck.NotStrContains(out.Text, "do not leak")
}

func TestMemoryRenderMalformedRemote(t *testing.T) {
	const problem = "ignored malformed Git remote configuration"
	const bad = "https://private-user:private-password@bad-host.invalid:bad-port/private-repo?key=private-token"
	const badPath = "https://other-bad-host.invalid/org/../private-repo"
	const good = "https://valid-host.invalid/Org/Nested/Linked.git"
	const file = "file://file-host.invalid/path@file-secret"
	const local = "relative/path:with-colon"
	ck := assert.NewAborting(t)
	f := memoryBlockFixture(t)
	ctx := t.Context()
	actor := recall.Actor{Kind: recall.ActorHuman, OwnerUserID: f.owner}
	_, err := f.pool.Exec(ctx, `INSERT INTO conversations.memory(owner_user_id,path,name,body,meta)
	VALUES ($1,'projects.remote-policy','identity','','{"remotes":["org/nested/linked"]}')`, f.owner)
	ck.NoError(err)
	_, err = f.ctrl.recall.st.PutMemory(recall.WithActor(ctx, actor), f.owner, recall.Memory{
		Path: "projects.remote-policy.auto-load", Name: "rule", Body: "linked remote instructions",
	}, recall.PutOpts{})
	ck.NoError(err)

	var logs bytes.Buffer
	prior := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(prior) })
	assertSafe := func(text string) {
		t.Helper()
		for _, marker := range []string{bad, badPath, good, file, local, "private-user", "private-password", "bad-host.invalid", "private-repo", "private-token", "file-secret"} {
			ck.NotStrContains(text, marker)
		}
	}
	srv := connectapi.NewServer(nil)
	srv.SetRecallManager(connectRecall{c: f.ctrl})
	h := &server.Handler{}
	h.ControlPath, h.Control = connectControlRoute(srv, newStreamRegistry(), nil)
	auth := server.NewUserTokenAuth(fakeUserStore{token: proxyUserToken, id: users.Identity{UserID: f.owner}}, proxyBootToken, server.DefaultAuthCacheTTL)
	mux := http.NewServeMux()
	h.Mount(mux, auth.Middleware)
	ts := httptest.NewServer(mux)
	defer ts.Close()
	client := rafikiv1connect.NewControlClient(epochClient(ts.Client()), ts.URL)
	preview := func(facts *pb.MemoryProjectFacts, wantProblem bool) {
		t.Helper()
		logs.Reset()
		req := connect.NewRequest(&pb.RenderMemoryRequest{Facts: facts})
		req.Header().Set("Authorization", "Bearer "+proxyUserToken)
		reply, err := client.RenderMemory(ctx, req)
		ck.NoError(err)
		ck.Eq("remote-policy", reply.Msg.GetProject())
		ck.Eq(string(recall.RuleLinkedRemote), reply.Msg.GetRule())
		ck.StrContains(reply.Msg.GetText(), "linked remote instructions")
		if wantProblem {
			ck.EqDeep([]string{problem}, reply.Msg.GetProblems())
			ck.StrContains(reply.Msg.GetText(), "## Memory problems\n- "+problem+"\nReport these to the user.")
			ck.Eq(1, strings.Count(logs.String(), problem))
		} else {
			ck.Eq(0, len(reply.Msg.GetProblems()))
			ck.NotStrContains(reply.Msg.GetText(), "## Memory problems")
			ck.NotStrContains(logs.String(), problem)
		}
		wire, err := proto.Marshal(reply.Msg)
		ck.NoError(err)
		assertSafe(string(wire))
		assertSafe(logs.String())
	}
	valid := &pb.MemoryProjectRemote{Url: good}
	localFacts := []*pb.MemoryProjectRemote{{Url: file}, {Url: local}, valid}
	preview(&pb.MemoryProjectFacts{Cwd: "/checkout", Remotes: localFacts}, false)
	for _, invalid := range []string{bad, badPath} {
		remotes := append([]*pb.MemoryProjectRemote{{Name: "private-user", Url: invalid}}, localFacts...)
		preview(&pb.MemoryProjectFacts{Cwd: "/checkout", Remotes: remotes}, true)
	}

	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	cwd := t.TempDir()
	git := func(args ...string) {
		t.Helper()
		cmd := exec.CommandContext(ctx, "git", args...)
		cmd.Dir = cwd
		ck.NoError(cmd.Run(), "prepare Git facts fixture")
	}
	git("init", "-q")
	for name, remote := range map[string]string{"bad": bad, "bad-path": badPath, "alternate": good, "file": file, "local": local} {
		git("remote", "add", name, remote)
	}
	load := func(ctx context.Context) (projectctx.Facts, error) { return projectctx.LoadFacts(ctx, cwd) }
	facts, err := load(ctx)
	ck.NoError(err)
	var wireRemotes []*pb.MemoryProjectRemote
	for _, r := range facts.Remotes {
		wireRemotes = append(wireRemotes, &pb.MemoryProjectRemote{Name: r.Name, Url: r.URL})
	}
	preview(&pb.MemoryProjectFacts{Cwd: cwd, Remotes: wireRemotes}, true)
	logs.Reset()
	prompt, err := f.ctrl.spawnMemoryBlock(ctx, protocol.SpawnRequest{Cwd: cwd}, uniqueForkName("remote-prompt"), f.owner, true, true, false, load)
	ck.NoError(err)
	ck.StrContains(prompt, "linked remote instructions")
	// The design exposes the problem in the top-level prompt only. Child
	// prompts still use the valid match without asking every child to report it.
	ck.NotStrContains(prompt, "## Memory problems")
	ck.Eq(1, strings.Count(logs.String(), problem))
	assertSafe(prompt)
	assertSafe(logs.String())
}
