package childstore

import (
	"encoding/json"
	"testing"

	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

// TestHomeToolsRecordRoundTrip pins the served set through Session, Snapshot,
// the record's JSON and back, with an empty set distinct from an unknown one
// and no slice shared between a snapshot and its session.
func TestHomeToolsRecordRoundTrip(t *testing.T) {
	for name, want := range map[string]*HomeExecutorTools{
		"unknown":        nil,
		"serves nothing": {Executor: "x_1", Tools: []string{}},
		"serves some":    {Executor: "x_1", Tools: []string{"bash", "read"}},
	} {
		t.Run(name, func(t *testing.T) {
			c := assert.NewAborting(t)
			sess := &Session{ChildID: "c_1", Kind: protocol.KindFundi, HomeTools: want.Copy()}
			rec := RecordFromSnapshot(sess.Snapshot())
			raw, err := json.Marshal(rec.Config)
			c.NoError(err, "marshal config")
			rec.Config = ChildConfig{}
			c.NoError(json.Unmarshal(raw, &rec.Config), "unmarshal config")
			got := SessionFromRecord(rec).Snapshot().HomeTools
			c.EqDeep(want, got, "home tools after a round trip")

			if snap := sess.Snapshot(); want != nil && len(want.Tools) > 0 {
				snap.HomeTools.Tools[0] = "changed"
				c.EqDeep(want, sess.Snapshot().HomeTools, "the session changed through a snapshot")
			}
		})
	}
}
