// SPDX-License-Identifier: Apache-2.0

package recall_test

import (
	"encoding/json"
	"testing"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/recall"
)

func TestMemoryProposalDisposition(t *testing.T) {
	// Like the ingress lane, name only the frozen enum in the optional
	// interface. Neither a new Store method nor a named interface is needed.
	type receipt interface {
		ProposalDisposition() recall.ReviewDisposition
	}
	c := assert.NewAborting(t)
	live := recall.Memory{Body: "live body", Version: 3}
	proposal := live
	proposal.ReviewDisposition = recall.ReviewPending
	var absent *recall.Memory
	for _, tc := range []struct {
		memory *recall.Memory
		want   recall.ReviewDisposition
	}{
		{&live, recall.ReviewNone},
		{&proposal, recall.ReviewPending},
		{absent, recall.ReviewNone},
	} {
		got, ok := any(tc.memory).(receipt)
		c.True(ok, "*recall.Memory must implement the optional receipt interface")
		c.Eq(tc.want, got.ProposalDisposition())
	}
	liveJSON, err := json.Marshal(&live)
	c.NoError(err)
	proposalJSON, err := json.Marshal(&proposal)
	c.NoError(err)
	c.EqDeep(liveJSON, proposalJSON, "a proposal receipt must not change the default serialized memory")
}
