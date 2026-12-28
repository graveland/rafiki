// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"testing"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/server"
)

func TestSetPushManagerNilIsRefused(t *testing.T) {
	c := assert.NewCollecting(t)
	s := NewServer(nil)
	s.SetPushManager(nil)
	_, err := s.GetPushSetup(t.Context(), connect.NewRequest(&rafikiv1.GetPushSetupRequest{}))
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err))
}

// A phone belongs to a login, so an identity without one cannot add it, whatever
// the policy gate let through.
func TestPushNeedsALogin(t *testing.T) {
	c := assert.NewCollecting(t)
	s := NewServer(nil)
	s.SetPushManager(struct{ PushManager }{})
	for name, id := range map[string]*server.Identity{
		"none":     nil,
		"child":    {UserID: "u", TokenID: "t", Via: server.ProvenanceChildToken},
		"no login": {UserID: "u", Via: server.ProvenanceUser},
	} {
		_, err := s.GetPushSetup(server.WithIdentity(t.Context(), id), connect.NewRequest(&rafikiv1.GetPushSetupRequest{}))
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s", name)
	}
}
