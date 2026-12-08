// SPDX-License-Identifier: Apache-2.0

package rafikidconfig_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/rafikidconfig"
)

func TestSetKey(t *testing.T) {
	for _, tc := range []struct {
		name, before, after string
		missing             bool
	}{
		{"missing", "", "[proxy]\nlisten = \":8001\"\n", true},
		{"empty", "", "[proxy]\nlisten = \":8001\"\n", false},
		{"existing section", "[proxy] # bind\ndefault_model = 'x'\n[log]\nlevel = 'info'", "[proxy] # bind\ndefault_model = 'x'\nlisten = \":8001\"\n[log]\nlevel = 'info'", false},
		{"new section", "[log]\nlevel = 'info'", "[log]\nlevel = 'info'\n\n[proxy]\nlisten = \":8001\"\n", false},
		{"retain comments and line endings", "# config\r\n[proxy]\r\n\tlisten='a#b'  # bind\r\n# end", "# config\r\n[proxy]\r\n\tlisten = \":8001\"  # bind\r\n# end", false},
		{"multiline sibling", "[proxy]\ndefault_model = '''x\n[proxy]\nlisten = 'not an assignment'\n'''\n", "[proxy]\ndefault_model = '''x\n[proxy]\nlisten = 'not an assignment'\n'''\nlisten = \":8001\"\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			p := filepath.Join(t.TempDir(), "rafikid.toml")
			mode := os.FileMode(0o600)
			if !tc.missing {
				mode = 0o640
				c.NoError(os.WriteFile(p, []byte(tc.before), mode))
			}
			changed, err := rafikidconfig.SetKey(p, "proxy", "listen", `":8001"`)
			c.NoError(err)
			c.True(changed)
			b, err := os.ReadFile(p)
			c.NoError(err)
			c.Eq(tc.after, string(b))
			fi, err := os.Stat(p)
			c.NoError(err)
			c.Eq(mode, fi.Mode().Perm())
			literal, ok, err := rafikidconfig.GetKey(p, "proxy", "listen")
			c.NoError(err)
			c.True(ok)
			c.Eq(`":8001"`, literal)
			changed, err = rafikidconfig.SetKey(p, "proxy", "listen", `":8001"`)
			c.NoError(err)
			c.True(!changed)
		})
	}
}

func TestSetKeyRefusesUnsupportedOrInvalidEdit(t *testing.T) {
	for _, tc := range []struct{ name, before, section, key, literal string }{
		{"inline table section", "proxy = { listen = 'a' }\n", "proxy", "listen", "'b'"},
		{"inline table value", "[proxy]\nlisten = { addr = 'a' }\n", "proxy", "listen", "'b'"},
		{"dotted key", "proxy.listen = 'a'\n", "proxy", "listen", "'b'"},
		{"quoted key", "[proxy]\n\"listen\" = 'a'\n", "proxy", "listen", "'b'"},
		{"case alias", "[proxy]\nLISTEN = 'a'\n", "proxy", "listen", "'b'"},
		{"multiline array", "[proxy]\nkinds = [ # comment\n'claude',\n]\n", "proxy", "kinds", "['fundi']"},
		{"multiline string", "[proxy]\nlisten = \"\"\"\na\n\"\"\"\n", "proxy", "listen", "'b'"},
		{"unknown key", "[proxy]\nlisten = 'a'\n", "proxy", "lsiten", "'b'"},
		{"incomplete database pair", "", "database", "mode", "'external'"},
		{"line injection", "", "proxy", "listen", "'b'\nrecord_requests = true"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			p := write(t, tc.before)
			changed, err := rafikidconfig.SetKey(p, tc.section, tc.key, tc.literal)
			c.True(err != nil && !changed)
			b, err := os.ReadFile(p)
			c.NoError(err)
			c.Eq(tc.before, string(b))
		})
	}
}

func TestGetKeyMissing(t *testing.T) {
	for _, p := range []string{filepath.Join(t.TempDir(), "absent"), write(t, "[proxy]\nlisten = 'a'\n")} {
		v, ok, err := rafikidconfig.GetKey(p, "proxy", "default_model")
		c := assert.NewCollecting(t)
		c.NoError(err)
		c.True(!ok)
		c.Eq("", v)
	}
}

func TestRenderTOML(t *testing.T) {
	for _, tc := range []struct {
		v    any
		want string
	}{
		{"a\"b\\c\n\t\x01", `"a\"b\\c\n\t\u0001"`},
		{false, "false"},
		{int64(-42), "-42"},
		{1.0, "1.0"},
		{[]string{"fundi", "claude"}, `["fundi", "claude"]`},
		{[]string{}, `[]`},
	} {
		c := assert.NewAborting(t)
		got, err := rafikidconfig.RenderTOML(tc.v)
		c.NoError(err)
		c.Eq(tc.want, got)
		var decoded map[string]any
		_, err = toml.Decode("v = "+got, &decoded)
		c.NoError(err)
	}
	_, err := rafikidconfig.RenderTOML(struct{}{})
	assert.NewCollecting(t).True(err != nil)
}
