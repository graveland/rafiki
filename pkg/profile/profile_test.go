// SPDX-License-Identifier: Apache-2.0

package profile

import (
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"
)

func TestParseReadsBothEndpointKinds(t *testing.T) {
	c := assert.NewCollecting(t)
	s, err := Parse([]byte(`
[profile.work]
socket = "/tmp/ctl.sock"
proxy  = "http://localhost:8035"
kind   = "claude"
model  = "claude-opus-5"
labels = { env = "work" }

[profile.personal]
url    = "https://rafiki.example.net"
kind   = "fundi"
preset = "cheap"
`))
	c.Require().NoError(err, "Parse")
	if got := s.Names(); len(got) != 2 || got[0] != "personal" || got[1] != "work" {
		t.Fatalf("Names() = %v, want [personal work]", got)
	}

	w, ok := s.Get("work")
	c.Require().True(ok, "Get(work): not found")
	c.Eq("work", w.Name, "Name")
	c.False(w.Socket != "/tmp/ctl.sock" || w.URL != "", "endpoint = socket:%q url:%q", w.Socket, w.URL)
	c.False(w.Proxy != "http://localhost:8035" || w.Kind != "claude" || w.Model != "claude-opus-5", "defaults = %+v", w)
	c.Eq("work", w.Labels["env"], "Labels = %v, want env=work", w.Labels)

	p, _ := s.Get("personal")
	c.False(p.URL != "https://rafiki.example.net" || p.Socket != "", "personal endpoint = socket:%q url:%q", p.Socket, p.URL)
	c.Eq("cheap", p.Preset, "Preset")
}

func TestParseRejectsBadProfiles(t *testing.T) {
	cases := []struct {
		name string
		toml string
		want string
	}{
		{
			name: "both endpoints",
			toml: "[profile.x]\nsocket = \"/a\"\nurl = \"https://b\"\n",
			want: "exactly one of",
		},
		{
			name: "neither endpoint",
			toml: "[profile.x]\nproxy = \"http://localhost:8035\"\n",
			want: "exactly one of",
		},
		{
			name: "unknown key",
			toml: "[profile.x]\nsocket = \"/a\"\nsoket = \"/b\"\n",
			want: "unknown key",
		},
		{
			name: "unknown kind",
			toml: "[profile.x]\nsocket = \"/a\"\nkind = \"wombat\"\n",
			want: "kind",
		},
		{
			name: "url is not https",
			toml: "[profile.x]\nurl = \"http://insecure\"\n",
			want: "https",
		},
		{
			name: "empty name",
			toml: "[profile.\"\"]\nsocket = \"/a\"\n",
			want: "empty",
		},
		{
			name: "traversal name",
			toml: "[profile.\"..\"]\nsocket = \"/a\"\n",
			want: "reserved",
		},
		{
			name: "bad secrets pattern",
			toml: "[profile.x]\nsocket = \"/a\"\nsecrets = \"a**b\"\n",
			want: "secrets",
		},
		{
			name: "empty provider in keys",
			toml: "[profile.x]\nsocket = \"/a\"\n[profile.x.keys]\n\"\" = \"acme\"\n",
			want: "keys",
		},
		{
			name: "empty name in keys",
			toml: "[profile.x]\nsocket = \"/a\"\n[profile.x.keys]\nopenrouter = \"\"\n",
			want: "keys",
		},
		{
			name: "slash in key provider",
			toml: "[profile.x]\nsocket = \"/a\"\n[profile.x.keys]\n\"open/router\" = \"acme\"\n",
			want: "keys",
		},
		{
			name: "slash in key name",
			toml: "[profile.x]\nsocket = \"/a\"\n[profile.x.keys]\nopenrouter = \"ac/me\"\n",
			want: "keys",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			_, err := Parse([]byte(tc.toml))
			c.Error(err, "Parse(%q) = nil error, want one containing %q", tc.toml, tc.want)
			c.StrContains(err.Error(), tc.want, "Parse error = %q, want it to contain", err)
		})
	}
}

func TestParseAcceptsAnEmptyFile(t *testing.T) {
	c := assert.NewAborting(t)
	s, err := Parse(nil)
	c.NoError(err, "Parse(nil)")
	c.Empty(s.Names(), "Names()")
	_, ok := s.Get("anything")
	c.False(ok, "Get on an empty Set returned ok")
}

// TestValidNameRejectsTraversal pins the guard that stops `rafiki profile
// remove ..` from deleting the whole config directory: filepath.Join(dir, "..")
// cleans to dir itself, so a profile literally named ".." must never reach
// profile.Dir at all.
func TestValidNameRejectsTraversal(t *testing.T) {
	cases := []struct {
		name    string
		wantErr bool
	}{
		{"", true},
		{".", true},
		{"..", true},
		{"a/b", true},
		{"../etc", true},
		{"/etc", true},
		{"work", false},
		{"my-profile", false},
		{"personal_2", false},
	}
	for _, tc := range cases {
		t.Run("name="+tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			err := ValidName(tc.name)
			c.False(tc.wantErr && err == nil, "ValidName(%q) = nil error, want one", tc.name)
			c.False(!tc.wantErr && err != nil, "ValidName(%q) = %v, want nil", tc.name, err)
			c.False(tc.wantErr && !strings.Contains(err.Error(), tc.name) && tc.name != "", "ValidName error %q does not name the rejected name %q", err, tc.name)
		})
	}
}

// TestProfileSecretsKey pins the `secrets` profile key: it parses, it validates
// its patterns at load time (a typo must not wait for a spawn), and an unset key
// stays empty.
func TestProfileSecretsKey(t *testing.T) {
	c := assert.NewCollecting(t)
	s, err := Parse([]byte(`
[profile.work]
socket  = "/tmp/ctl.sock"
secrets = "all,aws-*"

[profile.bare]
socket = "/tmp/bare.sock"
`))
	c.Require().NoError(err, "Parse")
	w, _ := s.Get("work")
	c.Eq("all,aws-*", w.Secrets, "Secrets")

	got, err := ParseSecretSet(w.Secrets)
	c.Require().NoError(err, "ParseSecretSet")
	c.EqDeep([]string{"all", "aws-*"}, got, "parsed set")

	bare, _ := s.Get("bare")
	c.Eq("", bare.Secrets, "an unset key must stay empty")
}

// TestSecretSetParsing pins the client-side vocabulary shared by the profile key
// and --secrets: a comma list, the two literals, and nil for unset.
func TestSecretSetParsing(t *testing.T) {
	c := assert.NewCollecting(t)

	for _, tc := range []struct {
		value string
		want  []string
	}{
		{"", nil},
		{"   ", nil},
		{"all", []string{"all"}},
		{"github", []string{"github"}},
		{"github,aws-*", []string{"github", "aws-*"}},
		{"prod.*,prod.?b", []string{"prod.*", "prod.?b"}},
		{"none", []string{}},
	} {
		got, err := ParseSecretSet(tc.value)
		c.Require().NoError(err, "ParseSecretSet(%q)", tc.value)
		c.EqDeep(tc.want, got, "ParseSecretSet(%q)", tc.value)
	}

	// An explicit none is non-nil, which is what makes it different from unset.
	none, err := ParseSecretSet("none")
	c.Require().NoError(err, "ParseSecretSet(none)")
	c.Require().NotNil(none, "none must parse to a non-nil empty set")
	c.Empty(none, "none is the empty set")

	for _, bad := range []string{"a**b", "none,all", "github,,npm", "GitHub", "a b"} {
		_, err := ParseSecretSet(bad)
		c.Error(err, "ParseSecretSet(%q) = nil error", bad)
	}
}

// TestProfileKeysTable pins the `keys` profile table: [profile.<name>.keys]
// maps a provider to the key name a spawn should select, and a malformed entry
// fails at load time rather than at spawn.
func TestProfileKeysTable(t *testing.T) {
	c := assert.NewCollecting(t)
	s, err := Parse([]byte(`
[profile.acme]
socket = "/tmp/ctl.sock"

[profile.acme.keys]
openrouter = "acme"
anthropic  = "work"

[profile.bare]
socket = "/tmp/bare.sock"
`))
	c.Require().NoError(err, "Parse")
	acme, _ := s.Get("acme")
	c.EqDeep(map[string]string{"openrouter": "acme", "anthropic": "work"}, acme.Keys, "Keys")
	bare, _ := s.Get("bare")
	c.Nil(bare.Keys, "a profile with no keys table must leave Keys nil")
}

// TestProfileMCPServersKey pins the `mcp_servers` profile key: it parses, it
// validates its patterns at load time, and an unset key stays empty. A
// central entry name may hold upper case, so GitHub is a valid pattern.
func TestProfileMCPServersKey(t *testing.T) {
	c := assert.NewCollecting(t)
	s, err := Parse([]byte(`
[profile.work]
socket      = "/tmp/ctl.sock"
mcp_servers = "linear-*,github"

[profile.upper]
socket      = "/tmp/upper.sock"
mcp_servers = "GitHub"

[profile.bare]
socket = "/tmp/bare.sock"
`))
	c.Require().NoError(err, "Parse")
	w, _ := s.Get("work")
	c.Eq("linear-*,github", w.MCPServers, "MCPServers")

	got, err := ParseMCPServers(w.MCPServers)
	c.Require().NoError(err, "ParseMCPServers")
	c.Require().NotNil(got, "parsed set")
	c.EqDeep([]string{"linear-*", "github"}, *got, "parsed set")

	upper, _ := s.Get("upper")
	c.Eq("GitHub", upper.MCPServers, "an upper-case central entry name")
	gotUpper, err := ParseMCPServers(upper.MCPServers)
	c.Require().NoError(err, "ParseMCPServers(GitHub)")
	c.Require().NotNil(gotUpper, "parsed GitHub set")
	c.EqDeep([]string{"GitHub"}, *gotUpper, "parsed GitHub set")

	bare, _ := s.Get("bare")
	c.Eq("", bare.MCPServers, "an unset key must stay empty")

	for _, bad := range []string{"a**b", "none,all", "github,,npm", "a\\u0001b"} {
		_, err := Parse([]byte("[profile.x]\nsocket = \"/tmp/x.sock\"\nmcp_servers = \"" + bad + "\"\n"))
		c.Error(err, "Parse(mcp_servers=%q) = nil error", bad)
	}
}

// TestMCPServersParsing pins the tri-state vocabulary: "" and "all" leave the
// field absent (nil pointer), "none" is the explicit empty set (non-nil
// pointer to an empty slice), and a list is those patterns.
func TestMCPServersParsing(t *testing.T) {
	c := assert.NewCollecting(t)

	for _, tc := range []struct {
		value   string
		wantNil bool
		want    []string
	}{
		{"", true, nil},
		{"   ", true, nil},
		{"all", true, nil},
		{"none", false, []string{}},
		{"github", false, []string{"github"}},
		{"GitHub", false, []string{"GitHub"}},
		{"linear-*,github", false, []string{"linear-*", "github"}},
		{" all , github ", false, []string{"all", "github"}},
	} {
		got, err := ParseMCPServers(tc.value)
		c.Require().NoError(err, "ParseMCPServers(%q)", tc.value)
		if tc.wantNil {
			c.Nil(got, "ParseMCPServers(%q) = %v, want nil", tc.value, got)
			continue
		}
		c.Require().NotNil(got, "ParseMCPServers(%q) = nil, want a set", tc.value)
		c.EqDeep(tc.want, *got, "ParseMCPServers(%q)", tc.value)
	}

	none, err := ParseMCPServers("none")
	c.Require().NoError(err, "ParseMCPServers(none)")
	c.Require().NotNil(none, "none must parse to a non-nil pointer")
	c.Require().NotNil(*none, "none must parse to a non-nil empty slice")
	c.Empty(*none, "none is the empty set")

	for _, bad := range []string{"a**b", "none,all", "github,,npm", "a\x01b"} {
		_, err := ParseMCPServers(bad)
		c.Error(err, "ParseMCPServers(%q) = nil error", bad)
	}
}

// TestMCPServersErrorMessages pins the wording: an error names the MCP server
// pattern, never the profile key and never the secret grammar.
func TestMCPServersErrorMessages(t *testing.T) {
	c := assert.NewCollecting(t)
	for _, bad := range []string{"a**b", "none,all", "github,,npm", "a\x01b"} {
		_, err := ParseMCPServers(bad)
		c.Require().Error(err, "ParseMCPServers(%q) = nil error", bad)
		c.StrContains(err.Error(), "MCP server pattern", "ParseMCPServers(%q) message", bad)
		c.NotStrContains(err.Error(), "mcp_servers", "ParseMCPServers(%q) message repeats the profile key", bad)
		c.NotStrContains(err.Error(), "secret pattern", "ParseMCPServers(%q) message calls it a secret pattern", bad)
	}
}
