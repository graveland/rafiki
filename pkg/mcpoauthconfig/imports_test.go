// SPDX-License-Identifier: Apache-2.0

package mcpoauthconfig

import (
	"go/build"
	"testing"
)

func TestMCPOAuthConfigImportsStdlibOnly(t *testing.T) {
	pkg, err := build.Default.ImportDir(".", 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(pkg.Imports) == 0 {
		t.Fatal("no imports scanned")
	}
	for _, path := range pkg.Imports {
		dep, err := build.Default.Import(path, pkg.Dir, build.FindOnly)
		if err != nil || !dep.Goroot {
			t.Errorf("import %q is not in the standard library", path)
		}
	}
}
