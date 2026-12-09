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
		{"trailing comments", "[proxy]\ndefault_model = 'x' # model\n\n# log section\n[log]\nlevel = 'info'", "[proxy]\ndefault_model = 'x' # model\nlisten = \":8001\"\n\n# log section\n[log]\nlevel = 'info'", false},
		{"empty section", "[proxy] # bind\r\n\r\n# log section\r\n[log]\r\nlevel = 'info'", "[proxy] # bind\r\nlisten = \":8001\"\r\n\r\n# log section\r\n[log]\r\nlevel = 'info'", false},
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

func TestSetKeyPreservesStatementBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name, section, key, literal      string
		prefix, old, replacement, suffix string
		refuse                           bool
	}{
		{
			name:    "same bare key in the next table",
			section: "proxy", key: "listen", literal: "':8001'",
			prefix: "[proxy] # keep header comment ] }\n" +
				"default_model = 'unfinished [ { # literal' # unmatched ] in comment\n",
			old: "listen = 'before # [ ]'", replacement: "listen = ':8001'",
			suffix: "  # right-hand comment\n[control]\nlisten = 'leave this alone'\n",
		},
		{
			name:    "escaped quote before opening bracket",
			section: "proxy", key: "listen", literal: "':8001'",
			// The opening bracket is string data, not array nesting.
			prefix: "[proxy]\n" + `default_model = "a\"["` + " # keep exact bytes\n",
			old:    "listen = 'before'", replacement: "listen = ':8001'",
			suffix: " # keep\n[control]\nlisten = 'unchanged'\n",
		},
		{
			name:    "escaped basic strings and array comments",
			section: "proxy", key: "listen", literal: "':8001'",
			prefix: "[control]\nlisten = 'leave this alone'\n[proxy]\n" + `default_model = "\"# not a comment ] } { ["` + "\n" +
				"kinds = [ # comment closes nothing: ]}\n 'literal # ] } [',\n" +
				` "basic "# [ { } ]",` + "\n] # array end\n",
			old: `listen="before#[]"`, replacement: "listen = ':8001'",
			suffix: " # keep\n[log]\nlevel = 'info'\n",
		},
		{
			name:    "fake section and assignment in multiline basic string",
			section: "proxy", key: "listen", literal: "':8001'",
			prefix: "[log]\nlevel = \"\"\"\n[proxy] # not a header\nlisten = 'not an assignment # [ ]'\n\"\"\"\n" +
				"[proxy]\ndefault_model = 'x [#]'\n",
			old: "listen = 'before'", replacement: "listen = ':8001'",
			suffix: "\n[control]\nlisten = 'leave this alone'\n",
		},
		{
			name:    "inline tables in an array in the same section",
			section: "telemetry", key: "content", literal: "'rules'",
			prefix: "[telemetry]\ncontent_rule = [ # } ]\n" +
				` { user = 'literal } # [', model = "basic } # [" },` + "\n]\n",
			old: "content = 'off'", replacement: "content = 'rules'",
			suffix: " # keep\n[log]\nlevel = 'info'\n",
		},
		{
			name:    "insert after array of inline tables before nearby section",
			section: "telemetry", key: "content", literal: "'rules'",
			prefix: "[telemetry]\ncontent_rule = [\n" +
				` { model = 'closing ] } # in literal' },` + "\n] # keep\n",
			replacement: "content = 'rules'\n",
			suffix:      "\n[proxy]\nlisten = '# [ ]'\n",
		},
		{
			name:    "edit between neighboring sections after array of inline tables",
			section: "proxy", key: "listen", literal: "':8001'",
			prefix: "[telemetry]\ncontent_rule = [{ user = 'x # [ ]' }]\n[proxy]\n",
			old:    "listen = 'before'", replacement: "listen = ':8001'",
			suffix: "\n[control]\nlisten = '# ]'\n",
		},
		{
			name:    "nearby array-of-tables after target",
			section: "telemetry", key: "content", literal: "'rules'",
			prefix: "[telemetry]\n",
			old:    "content = 'off'", replacement: "content = 'rules'",
			suffix: "\n[[telemetry.content_rule]]\nmodel = '# [ ]'\n[proxy]\nlisten = 'unchanged'\n",
		},
		{
			name:    "multiline nested array at target cannot be replaced",
			section: "proxy", key: "kinds", literal: "['fundi']",
			old:    "[proxy]\nkinds = [\n  ['nested # ]', \"basic [#]\"],\n] # keep\nlisten = 'unchanged'\n",
			suffix: "[control]\nlisten = 'also unchanged'\n", refuse: true,
		},
		{
			name:    "nested arrays and inline tables in neighboring section fail typed validation",
			section: "proxy", key: "listen", literal: "':8001'",
			prefix: "[telemetry]\ncontent_rule = [\n" +
				` [{ user = 'inside [ # }' }],` + "\n]\n[proxy]\n",
			old: "listen = 'unchanged'\n", suffix: "[control]\nlisten = 'also unchanged'\n", refuse: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			before := tc.prefix + tc.old + tc.suffix
			// Refusal fixtures are valid TOML, even when the editor cannot
			// safely replace the value or the daemon schema rejects it.
			var parsed map[string]any
			_, err := toml.Decode(before, &parsed)
			c.NoError(err, "fixture must exercise valid TOML syntax")
			p := write(t, before)
			changed, editErr := rafikidconfig.SetKey(p, tc.section, tc.key, tc.literal)
			got, err := os.ReadFile(p)
			c.NoError(err)
			if tc.refuse {
				c.Error(editErr)
				c.False(changed)
				c.Eq(before, string(got))
				return
			}
			c.NoError(editErr)
			c.True(changed)
			c.Eq(tc.prefix+tc.replacement+tc.suffix, string(got))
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

func TestSetKeysExternalDatabase(t *testing.T) {
	const original = "[log]\nlevel = 'info'\n"
	p := write(t, original)
	c := assert.NewAborting(t)
	kvs := []rafikidconfig.KV{{Key: "mode", Value: "'external'"}, {Key: "dsn", Value: "'postgres://user@db/mydb'"}}
	for _, kv := range kvs {
		changed, err := rafikidconfig.SetKey(p, "database", kv.Key, kv.Value)
		c.True(err != nil && !changed)
		body, err := os.ReadFile(p)
		c.NoError(err)
		c.Eq(original, string(body))
	}
	changed, err := rafikidconfig.SetKeys(p, "database", kvs)
	c.NoError(err)
	c.True(changed)
	f, err := rafikidconfig.Load(p)
	c.NoError(err)
	c.True(f.Database.Mode != nil && f.Database.DSN != nil)
	c.Eq("external", *f.Database.Mode)
	c.Eq("postgres://user@db/mydb", *f.Database.DSN)
	changed, err = rafikidconfig.SetKeys(p, "database", kvs)
	c.NoError(err)
	c.True(!changed)
}

func TestSetKeysDoesNotPublishInvalidBatch(t *testing.T) {
	const original = "[proxy]\nlisten = 'before'\n"
	p := write(t, original)
	c := assert.NewAborting(t)
	changed, err := rafikidconfig.SetKeys(p, "proxy", []rafikidconfig.KV{
		{Key: "listen", Value: "'after'"},
		{Key: "unknown", Value: "true"},
	})
	c.True(err != nil && !changed)
	body, err := os.ReadFile(p)
	c.NoError(err)
	c.Eq(original, string(body))
}

func TestSetKeyPreservesSymlink(t *testing.T) {
	for _, existing := range []string{"existing target", "missing target"} {
		t.Run(existing, func(t *testing.T) {
			c := assert.NewAborting(t)
			dir := t.TempDir()
			target := filepath.Join(dir, "configs", "daemon.toml")
			link := filepath.Join(dir, "rafikid.toml")
			mode := os.FileMode(0o600)
			if existing == "existing target" {
				mode = 0o640
				c.NoError(os.Mkdir(filepath.Dir(target), 0o700))
				c.NoError(os.WriteFile(target, []byte("[proxy]\nlisten = 'before'\n"), mode))
				c.NoError(os.Chmod(target, mode))
			}
			rel, err := filepath.Rel(dir, target)
			c.NoError(err)
			c.NoError(os.Symlink(rel, link))
			changed, err := rafikidconfig.SetKey(link, "proxy", "listen", "'after'")
			c.NoError(err)
			c.True(changed)
			gotLink, err := os.Readlink(link)
			c.NoError(err)
			c.Eq(rel, gotLink)
			b, err := os.ReadFile(target)
			c.NoError(err)
			c.Eq("[proxy]\nlisten = 'after'\n", string(b))
			fi, err := os.Stat(target)
			c.NoError(err)
			c.Eq(mode, fi.Mode().Perm())
		})
	}
}
