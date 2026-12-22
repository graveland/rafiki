// SPDX-License-Identifier: Apache-2.0

package protocol

import (
	"encoding/json"
	"testing"

	"github.com/multigres/testkit/assert"
)

// TestProviderKeysEncodingKeepsEmptyMapDistinctFromNil pins the JSON contract
// of the protocol types that carry a provider key selection: nil is absent,
// {} stays present as {}, and a populated map round-trips.
func TestProviderKeysEncodingKeepsEmptyMapDistinctFromNil(t *testing.T) {
	cases := []struct {
		name string
		keys map[string]string
	}{
		{"nil", nil},
		{"empty", map[string]string{}},
		{"populated", map[string]string{"openrouter": "acme"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)

			// SpawnRequest
			req := SpawnRequest{ProviderKeys: tc.keys}
			raw, err := json.Marshal(req)
			ck.Require().NoError(err, "marshal SpawnRequest")
			var fields map[string]json.RawMessage
			ck.Require().NoError(json.Unmarshal(raw, &fields), "unmarshal SpawnRequest fields")
			_, present := fields["providerKeys"]
			ck.Eq(tc.keys != nil, present, "SpawnRequest providerKeys presence = %v, want %v", present, tc.keys != nil)
			var back SpawnRequest
			ck.Require().NoError(json.Unmarshal(raw, &back), "unmarshal SpawnRequest")
			if tc.keys == nil {
				ck.Nil(back.ProviderKeys, "nil SpawnRequest providerKeys must round-trip as nil")
			} else {
				ck.Require().NotNil(back.ProviderKeys, "non-nil SpawnRequest providerKeys must round-trip non-nil")
				ck.EqDeep(tc.keys, back.ProviderKeys, "SpawnRequest providerKeys")
			}

			// ChildSummary
			sum := ChildSummary{ChildID: "c_1", ProviderKeys: tc.keys}
			raw, err = json.Marshal(sum)
			ck.Require().NoError(err, "marshal ChildSummary")
			fields = nil
			ck.Require().NoError(json.Unmarshal(raw, &fields), "unmarshal ChildSummary fields")
			_, present = fields["providerKeys"]
			ck.Eq(tc.keys != nil, present, "ChildSummary providerKeys presence = %v, want %v", present, tc.keys != nil)
			var sumBack ChildSummary
			ck.Require().NoError(json.Unmarshal(raw, &sumBack), "unmarshal ChildSummary")
			if tc.keys == nil {
				ck.Nil(sumBack.ProviderKeys, "nil ChildSummary providerKeys must round-trip as nil")
			} else {
				ck.Require().NotNil(sumBack.ProviderKeys, "non-nil ChildSummary providerKeys must round-trip non-nil")
				ck.EqDeep(tc.keys, sumBack.ProviderKeys, "ChildSummary providerKeys")
			}
		})
	}
}
