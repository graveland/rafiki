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

func TestProtocolReferenceCurrentEpoch(t *testing.T) {
	// Match the wire examples and current-value statement. Historical
	// "Epoch N" prose and the headerless epoch-1 rule are not matched.
	header := regexp.QuoteMeta(protocol.EpochHeader) + `: *([0-9]+)`
	for _, doc := range []struct {
		name     string
		patterns []string
	}{
		{"control-protocol.md", []string{
			header,
			"`protocol\\.Epoch` is \\*\\*([0-9]+)\\*\\*",
			`speaks rafiki protocol ([0-9]+);`,
			`this (?:client|side) speaks ([0-9]+),`,
		}},
		{"executor-protocol.md", []string{header}},
	} {
		t.Run(doc.name, func(t *testing.T) {
			body, err := os.ReadFile(filepath.Join("..", "..", "docs", "reference", doc.name))
			if err != nil {
				t.Fatal(err)
			}
			want := strconv.Itoa(protocol.Epoch)
			for _, pattern := range doc.patterns {
				matches := regexp.MustCompile(pattern).FindAllStringSubmatch(string(body), -1)
				if len(matches) == 0 {
					t.Errorf("no current epoch example matching %q", pattern)
				}
				for _, match := range matches {
					if match[1] != want {
						t.Errorf("%q: want current epoch %s", match[0], want)
					}
				}
			}
		})
	}
}
