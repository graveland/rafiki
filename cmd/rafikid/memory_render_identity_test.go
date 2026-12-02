// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/connectapi"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/projectctx"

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
			// The writer belongs to another lane; require it in the combined run.
			store, hasGuard := any(f.ctrl.recall.render).(interface {
				PutProjectIdentity(context.Context, recall.ProjectIdentity) (recall.Memory, error)
			})
			if guardedStore && !hasGuard {
				if os.Getenv("RAFIKI_REQUIRE_PROTECTED_MEMORY") == "1" {
					t.Fatal("guarded PutProjectIdentity unavailable")
				}
				t.Skip("guarded writer is not on the standalone renderer branch")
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
