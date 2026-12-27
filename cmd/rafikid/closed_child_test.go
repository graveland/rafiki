// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/server"
	"go.graveland.dev/rafiki/pkg/users"
	"go.graveland.dev/rafiki/pkg/usersdb"
)

func TestGetClosedChildReturnsTheRecordToItsOwner(t *testing.T) {
	c := assert.NewCollecting(t)
	f := newForkFixture(t)
	ctx := context.Background()
	other, _, err := usersdb.NewPostgresStore(f.pool).Create(ctx, users.NewUser{Username: uniqueForkName("other")})
	c.Require().NoError(err)
	mine, unowned := uniqueForkName("mine"), uniqueForkName("unowned")
	for id, owner := range map[string]string{mine: f.owner, unowned: ""} {
		c.Require().NoError(f.store.Upsert(ctx, childstore.ChildRecord{
			ChildID: id, OwnerUserID: owner, Kind: protocol.KindFundi, Name: id, Cwd: "/work",
			Provider: "anthropic", Model: "sonnet", ExecutorSet: []string{"e1"}, MaxCost: 5,
			Status: string(protocol.StatusIdle), SpawnedAt: time.Now(),
			Labels: map[string]string{"team": "blue"},
		}))
	}
	as := func(id server.Identity) context.Context { return server.WithIdentity(ctx, &id) }
	owner := as(server.Identity{UserID: f.owner, Via: server.ProvenanceUser})
	_, ok, err := f.ctrl.GetClosedChild(owner, mine)
	c.NoError(err)
	c.False(ok, "a live child is not a closed one")
	for _, id := range []string{mine, unowned} {
		c.Require().NoError(f.store.Delete(ctx, id))
	}

	got, ok, err := f.ctrl.GetClosedChild(owner, mine)
	c.Require().NoError(err)
	c.Require().True(ok, "the owner reads its closed child")
	c.Eq("/work", got.Cwd)
	c.Eq("anthropic/sonnet", got.Model)
	c.EqDeep([]string{"e1"}, *got.ExecutorSet)
	c.Eq(5.0, *got.MaxCost)
	c.Eq("blue", got.Labels["team"])
	c.Eq(string(protocol.StatusExited), got.Status, "a row closed while its status still said idle")
	c.Eq(protocol.DisplayExited, got.DisplayState)
	c.Require().NotNil(got.ClosedAt)
	c.True(time.Since(*got.ClosedAt) < time.Minute, "closed_at")

	for name, tc := range map[string]struct {
		ctx  context.Context
		id   string
		want bool
	}{
		"a child of the owner":            {as(server.Identity{UserID: f.owner, ChildID: "c_x", Via: server.ProvenanceChildToken}), mine, true},
		"an admin":                        {as(server.Identity{UserID: other.ID, IsAdmin: true, Via: server.ProvenanceUser}), mine, true},
		"the socket":                      {ctx, unowned, true},
		"another user":                    {as(server.Identity{UserID: other.ID, Via: server.ProvenanceUser}), mine, false},
		"a child of another user":         {as(server.Identity{UserID: other.ID, ChildID: "c_y", Via: server.ProvenanceChildToken}), mine, false},
		"a user, a child nobody owns":     {owner, unowned, false},
		"no user id, a child nobody owns": {as(server.Identity{Via: server.ProvenanceChildAttributed}), unowned, false},
		"an unknown child":                {owner, uniqueForkName("unknown"), false},
	} {
		_, ok, err := f.ctrl.GetClosedChild(tc.ctx, tc.id)
		c.NoError(err, "%s", name)
		c.Eq(tc.want, ok, "%s", name)
	}
}
