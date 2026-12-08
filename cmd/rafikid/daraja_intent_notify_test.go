// SPDX-License-Identifier: Apache-2.0

package main

import (
	"crypto/sha256"
	"fmt"
	"testing"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// A fresh remote launch intent stores the spawn's notify policy in a column
// whose CHECK admits only ” and 'result', so the spelled-out default "all"
// must be stored as ”.
func TestDarajaIntentStoresNotifyPolicy(t *testing.T) {
	for _, tc := range []struct{ notify, stored string }{
		{"", ""},
		{protocol.NotifyAll, ""},
		{protocol.NotifyResult, protocol.NotifyResult},
	} {
		t.Run(fmt.Sprintf("notify=%q", tc.notify), func(t *testing.T) {
			f := newForkFixture(t)
			c := f.ctrl
			c.daemonID = "mine"
			ck := assert.NewAborting(t)
			id := uniqueForkName("notify-intent")
			req := protocol.SpawnRequest{Kind: protocol.KindClaude, Notify: tc.notify}
			ck.NoError(c.beforeDarajaLaunch(req, id, "", "executor", nil)(t.Context(), [sha256.Size]byte{}),
				"intent commit with notify %q", tc.notify)
			var got string
			ck.NoError(f.pool.QueryRow(t.Context(),
				`SELECT notify_policy FROM conversations.child WHERE child_id=$1`, id).Scan(&got))
			ck.Eq(tc.stored, got, "stored notify_policy")
		})
	}
}

func TestDarajaIntentRefusesAnUnknownNotify(t *testing.T) {
	f := newForkFixture(t)
	f.ctrl.daemonID = "mine"
	ck := assert.NewAborting(t)
	id := uniqueForkName("notify-bad")
	req := protocol.SpawnRequest{Kind: protocol.KindClaude, Notify: "sometimes"}
	ck.True(f.ctrl.beforeDarajaLaunch(req, id, "", "executor", nil)(t.Context(), [sha256.Size]byte{}) != nil,
		"an unknown notify value must be refused before the commit")
	var n int
	ck.NoError(f.pool.QueryRow(t.Context(),
		`SELECT count(*) FROM conversations.child WHERE child_id=$1`, id).Scan(&n))
	ck.Eq(0, n, "no row written")
}
