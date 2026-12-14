// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"go/scanner"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"
)

// The pi child kind was removed; its Go identifier must not return.
func TestNoPiReferencesRemain(t *testing.T) {
	c := assert.NewAborting(t)
	offenders, err := findRetiredPiIdentifiers("../..")
	c.NoError(err)
	c.Empty(offenders, "KindPi still referenced in: %s", strings.Join(offenders, ", "))
}

func findRetiredPiIdentifiers(repo string) ([]string, error) {
	roots := []string{"cmd", "pkg", "internal", "test"}
	var offenders []string
	for _, root := range roots {
		err := filepath.Walk(filepath.Join(repo, root), func(path string, info os.FileInfo, err error) error {
			if err != nil || info.IsDir() || !strings.HasSuffix(path, ".go") {
				return err
			}
			b, readErr := os.ReadFile(path)
			if readErr != nil {
				return readErr
			}
			if hasRetiredPiIdentifier(b) {
				offenders = append(offenders, path)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return offenders, nil
}

func hasRetiredPiIdentifier(src []byte) bool {
	const retired = "KindPi"
	if !bytes.Contains(src, []byte(retired)) {
		return false
	}
	var s scanner.Scanner
	s.Init(token.NewFileSet().AddFile("", -1, len(src)), src, nil, 0)
	for {
		_, tok, lit := s.Scan()
		if tok == token.EOF {
			return false
		}
		if tok == token.IDENT && lit == retired {
			return true
		}
	}
}

func TestRetiredPiIdentifierMatching(t *testing.T) {
	for _, tc := range []struct {
		name string
		src  string
		want bool
	}{
		{"declaration", `package p; const KindPi = "pi"`, true},
		{"selector", `package p; var _ = protocol.KindPi`, true},
		{"pins", `package p; var _ = inject.KindPins`, false},
		{"unicode and underscore", `package p; var _, _, _ = KindPiπ, πKindPi, KindPi_`, false},
		{"quoted and commented", `package p; var _ = "KindPi" // KindPi`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.NewAborting(t).Eq(tc.want, hasRetiredPiIdentifier([]byte(tc.src)))
		})
	}
}

func TestRetiredPiGuardScansAllGoRoots(t *testing.T) {
	c := assert.NewAborting(t)
	repo := t.TempDir()
	var want []string
	for _, root := range []string{"cmd", "pkg", "internal", "test"} {
		dir := filepath.Join(repo, root, "nested")
		c.NoError(os.MkdirAll(dir, 0o700))
		retired := filepath.Join(dir, "retired.go")
		c.NoError(os.WriteFile(retired, []byte("package nested\nconst KindPi = 1\n"), 0o600))
		c.NoError(os.WriteFile(filepath.Join(dir, "pins.go"), []byte("package nested\nconst KindPins = 1\n"), 0o600))
		want = append(want, retired)
	}
	offenders, err := findRetiredPiIdentifiers(repo)
	c.NoError(err)
	c.EqDeep(want, offenders)
}
