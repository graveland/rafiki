// SPDX-License-Identifier: Apache-2.0

package makegate_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"testing"

	"go.graveland.dev/rafiki/pkg/protocol"
)

// TestProtocolReferenceCurrentEpoch pins the version numbers the wire
// reference documents against pkg/protocol: the client epoch and its header,
// the executor/daraja link epoch and its header, and the client API level with
// its header and minimum/base values. Historical prose and the headerless
// epoch-1 rule are not matched.
func TestProtocolReferenceCurrentEpoch(t *testing.T) {
	epochHeader := regexp.QuoteMeta(protocol.EpochHeader) + `: *([0-9]+)`
	apiLevelHeader := regexp.QuoteMeta(protocol.APILevelHeader) + `: *([0-9]+)`
	value := func(name string) string {
		return "`protocol\\." + name + "`\\s+is\\s+\\*\\*([0-9]+)\\*\\*"
	}
	type check struct {
		pattern string
		want    string
	}
	for _, doc := range []struct {
		name   string
		checks []check
	}{
		{"control-protocol.md", []check{
			{epochHeader, strconv.Itoa(protocol.Epoch)},
			{value("Epoch"), strconv.Itoa(protocol.Epoch)},
			{"speaks rafiki protocol ([0-9]+);", strconv.Itoa(protocol.Epoch)},
			{"this (?:client|side) speaks ([0-9]+),", strconv.Itoa(protocol.Epoch)},
			{apiLevelHeader, strconv.Itoa(protocol.APILevel)},
			{value("APILevel"), strconv.Itoa(protocol.APILevel)},
			{value("MinClientLevel"), strconv.Itoa(protocol.MinClientLevel)},
			{value("MinDaemonLevel"), strconv.Itoa(protocol.MinDaemonLevel)},
			{value("BaseAPILevel"), strconv.Itoa(protocol.BaseAPILevel)},
			{value("LinkEpoch"), strconv.Itoa(protocol.LinkEpoch)},
		}},
		{"executor-protocol.md", []check{
			{epochHeader, strconv.Itoa(protocol.LinkEpoch)},
			{value("LinkEpoch"), strconv.Itoa(protocol.LinkEpoch)},
		}},
	} {
		t.Run(doc.name, func(t *testing.T) {
			body, err := os.ReadFile(filepath.Join("..", "..", "docs", "reference", doc.name))
			if err != nil {
				t.Fatal(err)
			}
			for _, c := range doc.checks {
				matches := regexp.MustCompile(c.pattern).FindAllStringSubmatch(string(body), -1)
				if len(matches) == 0 {
					t.Errorf("no current version example matching %q", c.pattern)
				}
				for _, match := range matches {
					if match[1] != c.want {
						t.Errorf("%q: want current version %s", match[0], c.want)
					}
				}
			}
		})
	}
}
