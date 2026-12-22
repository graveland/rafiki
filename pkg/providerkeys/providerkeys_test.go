// SPDX-License-Identifier: Apache-2.0

package providerkeys_test

import (
	"context"
	"errors"
	"os/exec"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/providerkeys"
)

func TestMissingErrorTexts(t *testing.T) {
	c := assert.NewAborting(t)

	named := &providerkeys.MissingError{Provider: "openrouter", Name: "acme"}
	c.Eq(`provider key "acme" for openrouter does not exist; add it or change this agent's key`,
		named.Error(), "a named missing key")

	unnamed := &providerkeys.MissingError{Provider: "openrouter"}
	c.Eq(`no API key for openrouter; add one with: rafiki key add openrouter/<name>`,
		unnamed.Error(), "no key selected and no central key")
}

func TestValidName(t *testing.T) {
	c := assert.NewAborting(t)

	for _, name := range []string{"acme", "a", "my-key_1.0", strings.Repeat("a", 64)} {
		c.NoError(providerkeys.ValidName(name), "valid name %q", name)
	}
	for _, name := range []string{"", "central", "ACME", "all", "none", "-acme", "acme key", strings.Repeat("a", 65)} {
		err := providerkeys.ValidName(name)
		c.Error(err, "invalid name %q", name)
		c.True(errors.Is(err, providerkeys.ErrProviderKeyInvalid), "invalid name %q must wrap ErrProviderKeyInvalid", name)
	}
	c.StrContains(providerkeys.ValidName("central").Error(), "reserved", "central is refused as reserved")
}

func TestParseRef(t *testing.T) {
	c := assert.NewAborting(t)

	provider, name, err := providerkeys.ParseRef("openrouter/acme")
	c.NoError(err, "a valid reference")
	c.Eq("openrouter", provider, "the provider")
	c.Eq("acme", name, "the name")

	provider, name, err = providerkeys.ParseRef("openrouter/central")
	c.NoError(err, "central is a valid selection")
	c.Eq("openrouter", provider, "the provider")
	c.Eq(providerkeys.Central, name, "the name")

	for _, ref := range []string{"", "openrouter", "/acme", "openrouter/", "openrouter/ACME", "openrouter/a/b"} {
		_, _, err := providerkeys.ParseRef(ref)
		c.Error(err, "invalid reference %q", ref)
		c.True(errors.Is(err, providerkeys.ErrProviderKeyInvalid), "invalid reference %q must wrap ErrProviderKeyInvalid", ref)
	}
}

func TestHint(t *testing.T) {
	c := assert.NewAborting(t)

	c.Eq("", providerkeys.Hint(""), "empty")
	c.Eq("", providerkeys.Hint(strings.Repeat("a", 15)), "15 characters is below the floor")
	c.Eq("mnop", providerkeys.Hint("abcdefghijklmnop"), "16 characters keeps the last four")
	c.Eq("7890", providerkeys.Hint("sk-or-v1-1234567890"), "a long key keeps the last four")
	c.Eq("cdéf", providerkeys.Hint("abcdefghijklcdéf"), "the last four characters, not bytes")
}

func TestResolve(t *testing.T) {
	c := assert.NewAborting(t)
	takesKey := []string{"a", "b", "c"}
	hasCentral := func(provider string) bool { return provider == "a" || provider == "b" }

	cases := []struct {
		name     string
		parent   providerkeys.Selection
		explicit providerkeys.Selection
		preset   providerkeys.Selection
		defaults map[string]string
		isChild  bool
		central  func(string) bool
		takes    []string
		want     providerkeys.Selection
	}{
		{
			name:     "explicit beats preset and default",
			explicit: map[string]string{"a": "acme", "c": "mine"},
			preset:   map[string]string{"a": "preset"},
			defaults: map[string]string{"a": "def", "b": "defb"},
			central:  hasCentral,
			takes:    takesKey,
			want:     providerkeys.Selection{"a": "acme", "b": "defb", "c": "mine"},
		},
		{
			name:     "preset beats default and central",
			preset:   map[string]string{"a": "preset"},
			defaults: map[string]string{"a": "def"},
			central:  hasCentral,
			takes:    takesKey,
			want:     providerkeys.Selection{"a": "preset", "b": "central"},
		},
		{
			name:     "default beats central",
			defaults: map[string]string{"a": "def", "b": "defb"},
			central:  hasCentral,
			takes:    takesKey,
			want:     providerkeys.Selection{"a": "def", "b": "defb"},
		},
		{
			name:    "central when nothing is selected",
			central: hasCentral,
			takes:   takesKey,
			want:    providerkeys.Selection{"a": "central", "b": "central"},
		},
		{
			name:     "a provider with no central key and no selection is left out",
			explicit: map[string]string{"c": ""},
			central:  hasCentral,
			takes:    takesKey,
			want:     providerkeys.Selection{"a": "central", "b": "central"},
		},
		{
			name:     "a nil hasCentral adds nothing",
			explicit: map[string]string{"c": "mine"},
			takes:    takesKey,
			want:     providerkeys.Selection{"c": "mine"},
		},
		{
			name:     "only takes-key providers are kept",
			explicit: map[string]string{"z": "other", "a": "acme"},
			central:  hasCentral,
			takes:    takesKey,
			want:     providerkeys.Selection{"a": "acme", "b": "central"},
		},
		{
			name:    "empty takesKey gives an empty selection",
			central: hasCentral,
			takes:   nil,
			want:    providerkeys.Selection{},
		},
		{
			name:     "duplicates in takesKey are harmless",
			explicit: map[string]string{"a": "acme"},
			central:  hasCentral,
			takes:    []string{"a", "a", "b"},
			want:     providerkeys.Selection{"a": "acme", "b": "central"},
		},
		{
			name:     "explicit may name central",
			explicit: map[string]string{"a": "central"},
			defaults: map[string]string{"a": "def"},
			central:  hasCentral,
			takes:    takesKey,
			want:     providerkeys.Selection{"a": "central", "b": "central"},
		},
		{
			name:     "a child copies its parent and ignores explicit, preset and defaults",
			parent:   map[string]string{"a": "acme", "c": "mine", "z": "other"},
			explicit: map[string]string{"a": "expl"},
			preset:   map[string]string{"a": "preset"},
			defaults: map[string]string{"a": "def", "b": "defb"},
			isChild:  true,
			central:  hasCentral,
			takes:    takesKey,
			want:     providerkeys.Selection{"a": "acme", "c": "mine"},
		},
		{
			name:     "a child with a nil parent gets central where one exists",
			explicit: map[string]string{"a": "expl"},
			preset:   map[string]string{"a": "preset"},
			defaults: map[string]string{"a": "def", "b": "defb"},
			isChild:  true,
			central:  hasCentral,
			takes:    takesKey,
			want:     providerkeys.Selection{"a": "central", "b": "central"},
		},
		{
			name:    "a child with an empty parent keeps an empty selection",
			parent:  providerkeys.Selection{},
			isChild: true,
			central: hasCentral,
			takes:   takesKey,
			want:    providerkeys.Selection{},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := providerkeys.Resolve(tc.takes, tc.parent, tc.explicit, tc.preset, tc.isChild, tc.defaults, tc.central)
			c.NotNil(got, "Resolve always returns a non-nil map")
			c.EqDeep(tc.want, got, "%s", tc.name)
		})
	}
}

func TestResolveNeverMutatesParent(t *testing.T) {
	c := assert.NewAborting(t)
	parent := providerkeys.Selection{"a": "acme"}
	got := providerkeys.Resolve([]string{"a", "b"}, parent, nil, nil, true, nil, func(string) bool { return true })
	got["a"] = "changed"
	c.Eq("acme", parent["a"], "the parent's own selection is not aliased")
	c.NotHasKey(got, "b", "an absent parent entry is not filled with central")
}

func TestSelectionContext(t *testing.T) {
	c := assert.NewAborting(t)

	owner, sel, ok := providerkeys.SelectionFrom(context.Background())
	c.False(ok, "a bare context carries no selection")
	c.Empty(owner, "no owner")
	c.Nil(sel, "no selection")

	sel = providerkeys.Selection{"openrouter": "acme"}
	ctx := providerkeys.WithSelection(context.Background(), "user-1", sel)
	owner, got, ok := providerkeys.SelectionFrom(ctx)
	c.True(ok, "the context carries a selection")
	c.Eq("user-1", owner, "the owner")
	c.EqDeep(sel, got, "the selection")

	ctx = providerkeys.WithSelection(context.Background(), "user-2", nil)
	owner, got, ok = providerkeys.SelectionFrom(ctx)
	c.True(ok, "a nil selection is still a selection")
	c.Eq("user-2", owner, "the owner")
	c.Nil(got, "nil means central for every provider")
}

// pkg/providerkeys rides into the pgx-free client, so the package must link no
// database driver. This is a linker-level assertion: it shells out to `go
// list` rather than importing anything, because a test that imported the
// offending package would itself be the violation. It FAILS, never skips, when
// the Go toolchain is missing.
func TestProviderKeysDoesNotLinkPostgres(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", "go.graveland.dev/rafiki/pkg/providerkeys").Output()
	if err != nil {
		t.Fatalf("go list -deps go.graveland.dev/rafiki/pkg/providerkeys could not run; "+
			"the pgx-link guard cannot be evaluated without the Go toolchain on PATH: %v", err)
	}
	for _, dep := range strings.Split(string(out), "\n") {
		if strings.Contains(dep, "jackc/pgx") || strings.Contains(dep, "lib/pq") {
			t.Errorf("pkg/providerkeys links %s. It is the provider-key domain package and must "+
				"never open a database; the store lives in pkg/providerkeysdb. Find the path with: "+
				"go list -deps go.graveland.dev/rafiki/pkg/providerkeys | grep -B5 pgx", dep)
		}
	}
}

func TestProviderKeysImportsOnlyStdlibAndSecrets(t *testing.T) {
	c := assert.NewAborting(t)
	out, err := exec.Command("go", "list", "-deps", "-f", "{{.ImportPath}}", "go.graveland.dev/rafiki/pkg/providerkeys").Output()
	c.NoError(err, "go list -deps")

	for _, dep := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		if dep == "go.graveland.dev/rafiki/pkg/providerkeys" || dep == "go.graveland.dev/rafiki/pkg/secrets" {
			continue
		}
		if strings.HasPrefix(dep, "go.graveland.dev/rafiki/") {
			t.Errorf("pkg/providerkeys imports %s; it may import only the standard library and pkg/secrets so the pgx-free client can link it", dep)
		}
	}
}
