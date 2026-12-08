// SPDX-License-Identifier: Apache-2.0

package rafikidconfig_test

import (
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"

	"go.graveland.dev/rafiki/pkg/rafikidconfig"
)

func readRootFile(t *testing.T, name string) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot find module root")
	}
	b, err := os.ReadFile(filepath.Join(filepath.Dir(file), "..", "..", name))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestDocsListEveryRegisteredSetting(t *testing.T) {
	doc := readRootFile(t, "docs/reference/rafikid-config.md")
	for _, s := range rafikidconfig.Registry {
		row := "| `" + s.Key + "` | `" + s.Env + "` | " + s.Default + " | " + s.Doc + " |"
		if !strings.Contains(doc, row) {
			t.Errorf("missing or stale docs row for %s (%s)", s.Key, s.Env)
		}
	}
}

func TestEnvExampleListsEveryRegisteredEnv(t *testing.T) {
	doc := readRootFile(t, ".env.example")
	for _, s := range rafikidconfig.Registry {
		if !regexp.MustCompile(`\b` + s.Env + `\b`).MatchString(doc) {
			t.Errorf("missing env example for %s", s.Env)
		}
	}
}
