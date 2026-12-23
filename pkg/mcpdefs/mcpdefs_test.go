// SPDX-License-Identifier: Apache-2.0

package mcpdefs

import (
	"errors"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
)

func validHTTP(name string) Definition {
	return Definition{
		Name:   name,
		Method: MethodHTTP,
		URL:    "https://mcp.example.com/mcp",
		Headers: map[string]string{
			"Authorization": "Bearer {secret:linear.token}",
		},
	}
}

func validStdio(name string) Definition {
	return Definition{
		Name:       name,
		Method:     MethodStdio,
		Argv:       []string{"hesabu", "mcp", "--stdio"},
		ExecutorID: "greyshift",
		Env:        map[string]string{"LINEAR_TOKEN": "{secret:linear.token}"},
	}
}

func TestValidateAcceptsValidDefinitions(t *testing.T) {
	c := assert.NewCollecting(t)
	c.NoError(validHTTP("linear-acme").Validate(), "a valid http definition")
	c.NoError(validStdio("hesabu").Validate(), "a valid stdio definition")

	withExecutor := validHTTP("linear-acme")
	withExecutor.ExecutorID = "greyshift"
	c.NoError(withExecutor.Validate(), "an http definition through an executor")

	// With no executor the scheme rule is left to the destination policy.
	ftp := validHTTP("ftp-server")
	ftp.URL = "ftp://ftp.example.com/mcp"
	c.NoError(ftp.Validate(), "scheme is not checked when there is no executor")

	// A brace that is not a secret reference is literal.
	literal := validHTTP("literal")
	literal.Headers = map[string]string{"X-Note": "value {with} braces"}
	c.NoError(literal.Validate(), "other braces are literal")
}

func TestValidateName(t *testing.T) {
	c := assert.NewCollecting(t)

	bad := validHTTP("Linear")
	c.Error(bad.Validate(), "an invalid name is refused")
	c.ErrorContains(bad.Validate(), "Linear", "the invalid name is named")
	c.StrContains(bad.Validate().Error(), "mcp definition", "the refusal names the mcp definition")
	c.NotStrContains(bad.Validate().Error(), "secret name", "the refusal does not say secret name")

	c.ErrorContains(validHTTP("all").Validate(), "settings literal",
		"a settings literal from secrets.ValidName is refused")
	c.ErrorContains(validHTTP("rafiki").Validate(), "reserved",
		"the normalized name rafiki is reserved")
	c.Error(validHTTP("").Validate(), "an empty name is refused")
}

func TestValidateMethod(t *testing.T) {
	c := assert.NewCollecting(t)
	d := validHTTP("linear-acme")
	d.Method = "grpc"
	err := d.Validate()
	c.Error(err, "an unknown method is refused")
	c.StrContains(err.Error(), "linear-acme", "the refusal names the definition")
}

func TestValidateStdioRules(t *testing.T) {
	c := assert.NewCollecting(t)

	noExecutor := validStdio("s1")
	noExecutor.ExecutorID = ""
	err := noExecutor.Validate()
	c.Error(err, "stdio without an executor is refused")
	c.StrContains(err.Error(), "a stdio server needs an executor: without one it would run on the daemon host",
		"the exact executor refusal is used")

	noCommand := validStdio("s2")
	noCommand.Argv = nil
	c.ErrorContains(noCommand.Validate(), "needs a command", "zero argv entries")

	tooMany := validStdio("s3")
	tooMany.Argv = make([]string, 65)
	for i := range tooMany.Argv {
		tooMany.Argv[i] = "a"
	}
	c.ErrorContains(tooMany.Validate(), "limit is 64", "65 argv entries")

	exactArgv := validStdio("s4")
	exactArgv.Argv = make([]string, 64)
	for i := range exactArgv.Argv {
		exactArgv.Argv[i] = "a"
	}
	c.NoError(exactArgv.Validate(), "64 argv entries are allowed")

	tooLong := validStdio("s5")
	tooLong.Argv = []string{strings.Repeat("a", 8192), "b"}
	c.ErrorContains(tooLong.Validate(), "limit is 8192", "argv over 8 KiB in total")

	exactLength := validStdio("s6")
	exactLength.Argv = []string{strings.Repeat("a", 8192)}
	c.NoError(exactLength.Validate(), "exactly 8 KiB of argv is allowed")

	emptyCommand := validStdio("s7")
	emptyCommand.Argv = []string{"", "arg"}
	c.ErrorContains(emptyCommand.Validate(), "must not be empty", "an empty argv[0]")

	nul := validStdio("s8")
	nul.Argv = []string{"cmd", "a\x00b"}
	c.ErrorContains(nul.Validate(), "NUL", "a NUL in argv")

	withURL := validStdio("s9")
	withURL.URL = "https://example.com/mcp"
	c.ErrorContains(withURL.Validate(), "takes no url", "a stdio definition with a url")

	withHeaders := validStdio("s10")
	withHeaders.Headers = map[string]string{"X-Api": "value"}
	c.ErrorContains(withHeaders.Validate(), "takes no headers", "a stdio definition with headers")

	withEnv := validStdio("s11")
	c.NoError(withEnv.Validate(), "a stdio definition may carry an environment")
}

func TestValidateHTTPRules(t *testing.T) {
	c := assert.NewCollecting(t)

	noURL := validHTTP("h1")
	noURL.URL = ""
	c.ErrorContains(noURL.Validate(), "needs a url", "an http definition with no url")

	relative := validHTTP("h2")
	relative.URL = "/mcp"
	c.ErrorContains(relative.Validate(), "must be absolute", "a relative url")

	noHost := validHTTP("h3")
	noHost.URL = "https:///mcp"
	c.ErrorContains(noHost.Validate(), "must have a host", "a url without a host")

	userinfo := validHTTP("h4")
	userinfo.URL = "https://user:password@example.com/mcp"
	err := userinfo.Validate()
	c.ErrorContains(err, "user information", "a url with userinfo")
	c.NotStrContains(err.Error(), "password", "the refusal does not quote the userinfo")

	fragment := validHTTP("h5")
	fragment.URL = "https://example.com/mcp#section"
	c.ErrorContains(fragment.Validate(), "fragment", "a url with a fragment")

	tooLong := validHTTP("h6")
	tooLong.URL = "https://h/" + strings.Repeat("a", 2048-10+1)
	c.ErrorContains(tooLong.Validate(), "limit is 2048", "a url over 2 KiB")

	exactURL := validHTTP("h7")
	exactURL.URL = "https://h/" + strings.Repeat("a", 2048-10)
	c.NoError(exactURL.Validate(), "a url of exactly 2 KiB is allowed")

	badScheme := validHTTP("h8")
	badScheme.URL = "ftp://example.com/mcp"
	badScheme.ExecutorID = "greyshift"
	c.ErrorContains(badScheme.Validate(), "scheme must be http or https",
		"a non-http scheme is refused when an executor is named")

	withCommand := validHTTP("h9")
	withCommand.Argv = []string{"cmd"}
	c.ErrorContains(withCommand.Validate(), "takes no command", "an http definition with argv")

	withEnv := validHTTP("h10")
	withEnv.Env = map[string]string{"TOKEN": "value"}
	c.ErrorContains(withEnv.Validate(), "takes no environment variables", "an http definition with env")

	localhost := validHTTP("h11")
	localhost.URL = "http://localhost:9000/mcp"
	localhost.ExecutorID = "greyshift"
	c.NoError(localhost.Validate(), "http on localhost through an executor is allowed")

	portNoHostname := validHTTP("h12")
	portNoHostname.URL = "https://:443/mcp"
	portNoHostname.ExecutorID = "greyshift"
	c.ErrorContains(portNoHostname.Validate(), "must have a host", "a port with no hostname is refused")

	colonHost := validHTTP("h13")
	colonHost.URL = "http://:/x"
	colonHost.ExecutorID = "greyshift"
	c.ErrorContains(colonHost.Validate(), "must have a host", "a colon host with no hostname is refused")
}

func TestValidateHeaderRules(t *testing.T) {
	c := assert.NewCollecting(t)

	ok := validHTTP("hdr-ok")
	ok.Headers = map[string]string{}
	for i := 0; i < 32; i++ {
		ok.Headers[headerName(i)] = "value"
	}
	c.NoError(ok.Validate(), "32 headers are allowed")

	tooMany := validHTTP("hdr-many")
	tooMany.Headers = map[string]string{}
	for i := 0; i < 33; i++ {
		tooMany.Headers[headerName(i)] = "value"
	}
	c.ErrorContains(tooMany.Validate(), "limit is 32", "33 headers are refused")

	for _, name := range []string{"Host", "Connection", "Content-Length", "Content-Type",
		"Transfer-Encoding", "Upgrade", "Accept", "Mcp-Session", "mcp-anything"} {
		d := validHTTP("hdr-reserved")
		d.Headers = map[string]string{name: "value"}
		err := d.Validate()
		c.ErrorContains(err, "reserved", "reserved header %s is refused", name)
	}

	for _, name := range []string{"Bad Header", "Bad:Name", "", "Bad\nName"} {
		d := validHTTP("hdr-token")
		d.Headers = map[string]string{name: "value"}
		c.ErrorContains(d.Validate(), "not a valid HTTP token", "header name %q is refused", name)
	}

	pasted := validHTTP("hdr-pasted")
	pasted.Headers = map[string]string{"Authorization: Bearer sk-SECRET": "value"}
	err := pasted.Validate()
	c.ErrorContains(err, "not a valid HTTP token", "a pasted header line is refused")
	c.NotStrContains(err.Error(), "sk-SECRET", "the refusal does not echo the pasted token")

	duplicate := validHTTP("hdr-dup")
	duplicate.Headers = map[string]string{"X-Api": "value", "x-api": "value"}
	c.ErrorContains(duplicate.Validate(), "differ only in case", "headers differing only in case")

	tooLong := validHTTP("hdr-long")
	tooLong.Headers = map[string]string{"X-Big": strings.Repeat("v", 8192+1)}
	c.ErrorContains(tooLong.Validate(), "limit is 8192", "a header value over 8 KiB")

	exactLong := validHTTP("hdr-exact")
	exactLong.Headers = map[string]string{"X-Big": strings.Repeat("v", 8192)}
	c.NoError(exactLong.Validate(), "a header value of exactly 8 KiB is allowed")

	for _, value := range []string{"secret-value-here\r\nX-Injected: 1", "secret-value-here\n", "secret-value-here\x00"} {
		d := validHTTP("hdr-control")
		d.Headers = map[string]string{"X-Api": value}
		err := d.Validate()
		c.ErrorContains(err, "CR, LF or NUL", "a header value with a control character is refused")
		c.NotStrContains(err.Error(), "secret-value-here", "the refusal does not quote the header value")
	}

	literalAuth := validHTTP("hdr-auth")
	literalAuth.Headers = map[string]string{"Authorization": "Bearer abc123token"}
	err = literalAuth.Validate()
	c.ErrorContains(err, "put the token in a secret and write: Authorization=Bearer {secret:<name>.<field>}",
		"a literal Authorization header is refused with the advice")
	c.NotStrContains(err.Error(), "abc123token", "the refusal does not quote the header value")

	lowerAuth := validHTTP("hdr-auth-lower")
	lowerAuth.Headers = map[string]string{"authorization": "Bearer abc123token"}
	c.ErrorContains(lowerAuth.Validate(), "put the token in a secret and write",
		"the Authorization rule is case-insensitive")

	refAuth := validHTTP("hdr-auth-ref")
	refAuth.Headers = map[string]string{"authorization": "Bearer {secret:linear.token}"}
	c.NoError(refAuth.Validate(), "an Authorization header carrying a reference is allowed")

	malformed := validHTTP("hdr-malformed")
	malformed.Headers = map[string]string{"X-Api": "Bearer {secret:nodot}"}
	err = malformed.Validate()
	c.ErrorContains(err, "invalid secret reference", "a malformed reference is refused")
	c.NotStrContains(err.Error(), "nodot", "the refusal does not quote the value")

	unclosed := validHTTP("hdr-unclosed")
	unclosed.Headers = map[string]string{"X-Api": "Bearer {secret:linear.token"}
	c.ErrorContains(unclosed.Validate(), "unterminated secret reference", "an unterminated reference is refused")
}

func headerName(i int) string {
	return "X-H-" + string(rune('a'+i/26)) + string(rune('a'+i%26))
}

func TestValidateEnvRules(t *testing.T) {
	c := assert.NewCollecting(t)

	ok := validStdio("env-ok")
	ok.Env = map[string]string{}
	for i := 0; i < 64; i++ {
		ok.Env[envName(i)] = "value"
	}
	c.NoError(ok.Validate(), "64 env entries are allowed")

	tooMany := validStdio("env-many")
	tooMany.Env = map[string]string{}
	for i := 0; i < 65; i++ {
		tooMany.Env[envName(i)] = "value"
	}
	c.ErrorContains(tooMany.Validate(), "limit is 64", "65 env entries are refused")

	for _, name := range []string{"lower", "1ABC", "A-B", ""} {
		d := validStdio("env-name")
		d.Env = map[string]string{name: "value"}
		c.ErrorContains(d.Validate(), "invalid env name", "env name %q is refused", name)
	}

	pastedEnv := validStdio("env-pasted")
	pastedEnv.Env = map[string]string{"sk-SECRET": "value"}
	err := pastedEnv.Validate()
	c.ErrorContains(err, "invalid env name", "a token-shaped env name is refused")
	c.NotStrContains(err.Error(), "sk-SECRET", "the refusal does not echo the pasted token")
	for _, name := range []string{"PATH", "RAFIKI_X", "LD_PRELOAD", "ANTHROPIC_KEY"} {
		d := validStdio("env-reserved")
		d.Env = map[string]string{name: "value"}
		c.ErrorContains(d.Validate(), "reserved", "reserved env name %s is refused", name)
	}

	tooLong := validStdio("env-long")
	tooLong.Env = map[string]string{"TOKEN": strings.Repeat("v", 8192+1)}
	c.ErrorContains(tooLong.Validate(), "limit is 8192", "an env value over 8 KiB")

	exactLong := validStdio("env-exact")
	exactLong.Env = map[string]string{"TOKEN": strings.Repeat("v", 8192)}
	c.NoError(exactLong.Validate(), "an env value of exactly 8 KiB is allowed")

	for _, value := range []string{"secret-value-here\r\nEVIL=1", "secret-value-here\n", "secret-value-here\x00"} {
		d := validStdio("env-control")
		d.Env = map[string]string{"TOKEN": value}
		err := d.Validate()
		c.ErrorContains(err, "CR, LF or NUL", "an env value with a control character is refused")
		c.NotStrContains(err.Error(), "secret-value-here", "the refusal does not quote the env value")
	}

	malformed := validStdio("env-malformed")
	malformed.Env = map[string]string{"TOKEN": "{secret:a.}"}
	c.ErrorContains(malformed.Validate(), "invalid secret reference", "a malformed env reference is refused")
}

func envName(i int) string {
	return "E_" + string(rune('A'+i/26)) + string(rune('A'+i%26))
}

func TestValidateSecretsRefusedInCommandAndURL(t *testing.T) {
	c := assert.NewCollecting(t)

	argv := validStdio("argv-secret")
	argv.Argv = []string{"cmd", "--token={secret:linear.token}"}
	err := argv.Validate()
	c.ErrorContains(err, "secrets are not allowed in the command or URL, which other processes and logs can see; use a header or an environment variable",
		"a reference in argv is refused")

	url := validHTTP("url-secret")
	url.URL = "https://example.com/mcp?token={secret:linear.token}"
	c.ErrorContains(url.Validate(), "secrets are not allowed in the command or URL",
		"a reference in the url is refused")

	other := validHTTP("argv-literal")
	other.Headers = map[string]string{"X-Note": "{not-secret:a.b}"}
	c.NoError(other.Validate(), "a brace that is not {secret: is literal")
}

func TestSecretRefs(t *testing.T) {
	c := assert.NewCollecting(t)

	d := Definition{
		Name:   "linear-acme",
		Method: MethodHTTP,
		URL:    "https://example.com/mcp",
		Headers: map[string]string{
			"Authorization": "Bearer {secret:linear.token}",
			"X-Two":         "{secret:a.b.c} and {secret:linear.token}",
		},
		Env: map[string]string{
			"TOKEN":  "{secret:zeta.one} {secret:alpha.two}",
			"SECOND": "{secret:a.b.c}",
		},
	}
	refs, err := d.SecretRefs()
	c.Require().NoError(err, "SecretRefs")
	want := []SecretRef{
		{Name: "a.b", Field: "c"},
		{Name: "alpha", Field: "two"},
		{Name: "linear", Field: "token"},
		{Name: "zeta", Field: "one"},
	}
	c.EqDeep(want, refs, "references are split at the last dot, sorted and unique")

	tie := Definition{
		Name:   "tie-order",
		Method: MethodHTTP,
		URL:    "https://example.com/mcp",
		Headers: map[string]string{
			"X-One": "{secret:linear.zeta}",
			"X-Two": "{secret:linear.alpha}",
		},
	}
	tieRefs, err := tie.SecretRefs()
	c.Require().NoError(err, "SecretRefs tiebreak")
	c.EqDeep([]SecretRef{
		{Name: "linear", Field: "alpha"},
		{Name: "linear", Field: "zeta"},
	}, tieRefs, "two fields under one secret name are sorted by field")

	plain := validHTTP("none")
	plain.Headers = nil
	empty, err := plain.SecretRefs()
	c.Require().NoError(err, "SecretRefs with no references")
	c.Len(empty, 0, "no references")

	bad := validHTTP("bad-ref")
	bad.Headers = map[string]string{"X-Api": "prefix {secret:nodot}"}
	_, err = bad.SecretRefs()
	c.ErrorContains(err, "invalid secret reference", "a malformed reference errors")
	c.NotStrContains(err.Error(), "prefix", "the error does not quote the value")

	unclosed := validHTTP("unclosed-ref")
	unclosed.Headers = map[string]string{"X-Api": "prefix {secret:linear.token"}
	_, err = unclosed.SecretRefs()
	c.ErrorContains(err, "unterminated secret reference", "an unterminated reference errors")
}

func TestRender(t *testing.T) {
	c := assert.NewCollecting(t)

	lookup := func(ref SecretRef) (string, error) {
		switch ref {
		case SecretRef{Name: "linear", Field: "token"}:
			return "tok-1", nil
		case SecretRef{Name: "linear", Field: "second"}:
			return "tok-2", nil
		case SecretRef{Name: "other", Field: "field"}:
			return "{secret:never.asked}", nil
		}
		return "", errors.New("missing secret")
	}

	out, err := Render("Bearer {secret:linear.token} and {secret:linear.second}", lookup)
	c.Require().NoError(err, "Render two references")
	c.Eq("Bearer tok-1 and tok-2", out, "every reference is replaced")

	// A secret value holding a reference stays literal: one pass only.
	calls := 0
	onePass := func(ref SecretRef) (string, error) {
		calls++
		if ref != (SecretRef{Name: "linear", Field: "token"}) {
			return "", errors.New("rendered output must not be rescanned")
		}
		return "{secret:other.field}", nil
	}
	out, err = Render("value={secret:linear.token}", onePass)
	c.Require().NoError(err, "Render one pass")
	c.Eq("value={secret:other.field}", out, "a secret value holding a reference is not expanded")
	c.Eq(1, calls, "lookup is called once")

	out, err = Render("plain {braces} here", lookup)
	c.Require().NoError(err, "Render literal braces")
	c.Eq("plain {braces} here", out, "other braces are literal")

	out, err = Render("dots={secret:a.b.c}", func(ref SecretRef) (string, error) {
		c.Eq(SecretRef{Name: "a.b", Field: "c"}, ref, "split at the last dot")
		return "ok", nil
	})
	c.Require().NoError(err, "Render dotted name")
	c.Eq("dots=ok", out, "a dotted secret name resolves")

	_, err = Render("{secret:unclosed", lookup)
	c.ErrorContains(err, "unterminated secret reference", "an unterminated reference")

	_, err = Render("{secret:nodot}", lookup)
	c.ErrorContains(err, "invalid secret reference", "a reference without a field separator")

	lookupErr := errors.New("unavailable")
	_, err = Render("{secret:linear.token}", func(SecretRef) (string, error) { return "", lookupErr })
	c.ErrorIs(err, lookupErr, "a lookup error propagates")

	_, err = Render("{secret:linear.token}", nil)
	c.ErrorContains(err, "lookup", "a reference with no lookup function")

	out, err = Render("no references", nil)
	c.Require().NoError(err, "no lookup needed without references")
	c.Eq("no references", out, "value unchanged")

	// A rendered value with CR, LF or NUL is refused without quoting it.
	for _, value := range []string{"line1\nline2", "line1\rline2", "line1\x00line2"} {
		_, err = Render("{secret:linear.token}", func(SecretRef) (string, error) { return value, nil })
		c.ErrorContains(err, "CR, LF or NUL", "a control character from a secret is refused")
		c.NotStrContains(err.Error(), "line1", "the refusal does not quote the rendered value")
	}

	_, err = Render("bad\nvalue", nil)
	c.ErrorContains(err, "CR, LF or NUL", "a control character in the template is refused")
	c.NotStrContains(err.Error(), "bad", "the refusal does not quote the template")
}

func TestDigest(t *testing.T) {
	c := assert.NewCollecting(t)

	base := validHTTP("linear-acme")
	base.Argv = []string{}
	base.Env = map[string]string{}
	base.ID = "id-1"
	base.Owner = "owner-1"
	base.Version = 1
	base.UpdatedAt = time.Unix(100, 0)

	digest := base.Digest()
	c.Len(digest, 64, "the digest is a hex SHA-256")
	c.Eq(digest, base.Digest(), "the digest is deterministic")

	// Nil and empty collections encode alike.
	sparse := Definition{Name: "x", Method: MethodHTTP, URL: base.URL, Headers: base.Headers}
	baseWithEmpties := Definition{Name: "y", Method: MethodHTTP, URL: base.URL, Headers: base.Headers,
		Argv: []string{}, Env: map[string]string{}}
	c.Eq(baseWithEmpties.Digest(), sparse.Digest(), "nil and empty collections digest alike")

	// Identity, name, version and time are left out.
	renamed := base
	renamed.ID = "id-2"
	renamed.Owner = "owner-2"
	renamed.Name = "renamed"
	renamed.Version = 9
	renamed.UpdatedAt = time.Unix(999, 0)
	c.Eq(digest, renamed.Digest(), "name, id, owner, version and times are not digested")

	// Header map ordering does not change the digest.
	reordered := base
	reordered.Headers = map[string]string{
		"X-Zeta":        "last",
		"Authorization": "Bearer {secret:linear.token}",
	}
	ordered := base
	ordered.Headers = map[string]string{
		"Authorization": "Bearer {secret:linear.token}",
		"X-Zeta":        "last",
	}
	c.Eq(ordered.Digest(), reordered.Digest(), "header map order does not change the digest")
	c.NotEq(digest, ordered.Digest(), "adding a header changes the digest")

	changes := map[string]func(*Definition){
		"method":   func(d *Definition) { d.Method = MethodStdio },
		"url":      func(d *Definition) { d.URL += "?v=2" },
		"argv":     func(d *Definition) { d.Argv = []string{"cmd"} },
		"executor": func(d *Definition) { d.ExecutorID = "greyshift" },
		"header value": func(d *Definition) {
			d.Headers = map[string]string{"Authorization": "Bearer {secret:linear.other}"}
		},
		"env": func(d *Definition) { d.Env = map[string]string{"TOKEN": "{secret:a.b}"} },
	}
	for label, change := range changes {
		changed := base
		change(&changed)
		c.NotEq(digest, changed.Digest(), "changing the %s changes the digest", label)
	}
}

func TestValidPattern(t *testing.T) {
	c := assert.NewCollecting(t)

	for _, p := range []string{"linear-acme", "Linear-Acme", "all", "*", "?", "lin*", "a?c", "with space", "UPPER_only"} {
		c.NoError(ValidPattern(p), "pattern %q is accepted", p)
	}
	for _, p := range []string{"", "a,b", "a\nb", "a\x00b", "a\x7fb", "**", "a**b"} {
		c.Error(ValidPattern(p), "pattern %q is refused", p)
	}
}

func TestNormalizeName(t *testing.T) {
	c := assert.NewCollecting(t)
	cases := map[string]string{
		"linear-acme":     "linear_acme",
		"a.b/c d":         "a_b_c_d",
		"Already_Upper-1": "Already_Upper_1",
		"a--b":            "a__b",
		"café":            "caf_",
	}
	for in, want := range cases {
		c.Eq(want, NormalizeName(in), "NormalizeName(%q)", in)
	}
}

// TestValidateErrorsNameTheDefinition pins that every rule's refusal names the
// definition, so a user with several servers can tell which one is wrong.
func TestValidateErrorsNameTheDefinition(t *testing.T) {
	c := assert.NewCollecting(t)

	const defName = "def-name"

	tooManyHeaders := validHTTP(defName)
	tooManyHeaders.Headers = map[string]string{}
	for i := 0; i < 33; i++ {
		tooManyHeaders.Headers[headerName(i)] = "value"
	}
	tooManyArgv := validStdio(defName)
	tooManyArgv.Argv = make([]string, 65)
	for i := range tooManyArgv.Argv {
		tooManyArgv.Argv[i] = "a"
	}
	tooManyEnv := validStdio(defName)
	tooManyEnv.Env = map[string]string{}
	for i := 0; i < 65; i++ {
		tooManyEnv.Env[envName(i)] = "value"
	}

	cases := []struct {
		label  string
		mutate func(*Definition)
		base   func() Definition
	}{
		{"bad method", func(d *Definition) { d.Method = "grpc" }, func() Definition { return validHTTP(defName) }},
		{"argv secret", func(d *Definition) {
			d.Argv = []string{"x={secret:a.b}"}
			d.Method = MethodStdio
			d.ExecutorID = "e"
			d.URL = ""
			d.Headers = nil
		}, func() Definition { return validStdio(defName) }},
		{"url secret", func(d *Definition) { d.URL = "https://example.com/{secret:a.b}" }, func() Definition { return validHTTP(defName) }},
		{"http argv", func(d *Definition) { d.Argv = []string{"cmd"} }, func() Definition { return validHTTP(defName) }},
		{"http env", func(d *Definition) { d.Env = map[string]string{"TOKEN": "v"} }, func() Definition { return validHTTP(defName) }},
		{"headers over limit", func(d *Definition) { d.Headers = tooManyHeaders.Headers }, func() Definition { return validHTTP(defName) }},
		{"header bad token", func(d *Definition) { d.Headers = map[string]string{"Bad Header": "v"} }, func() Definition { return validHTTP(defName) }},
		{"header duplicate", func(d *Definition) { d.Headers = map[string]string{"X-Api": "v", "x-api": "v"} }, func() Definition { return validHTTP(defName) }},
		{"header reserved", func(d *Definition) { d.Headers = map[string]string{"Host": "v"} }, func() Definition { return validHTTP(defName) }},
		{"header value control", func(d *Definition) { d.Headers = map[string]string{"X-Api": "v\n"} }, func() Definition { return validHTTP(defName) }},
		{"header value too long", func(d *Definition) { d.Headers = map[string]string{"X-Api": strings.Repeat("v", 8193)} }, func() Definition { return validHTTP(defName) }},
		{"header value bad ref", func(d *Definition) { d.Headers = map[string]string{"X-Api": "{secret:nodot}"} }, func() Definition { return validHTTP(defName) }},
		{"header authorization literal", func(d *Definition) { d.Headers = map[string]string{"Authorization": "Bearer abc"} }, func() Definition { return validHTTP(defName) }},
		{"url empty", func(d *Definition) { d.URL = "" }, func() Definition { return validHTTP(defName) }},
		{"url not utf8", func(d *Definition) { d.URL = "https://example.com/\xff" }, func() Definition { return validHTTP(defName) }},
		{"url control", func(d *Definition) { d.URL = "https://example.com/a\rb" }, func() Definition { return validHTTP(defName) }},
		{"url too long", func(d *Definition) { d.URL = "https://h/" + strings.Repeat("a", 2048) }, func() Definition { return validHTTP(defName) }},
		{"url bad parse", func(d *Definition) { d.URL = "https://example.com/%zz" }, func() Definition { return validHTTP(defName) }},
		{"url relative", func(d *Definition) { d.URL = "/mcp" }, func() Definition { return validHTTP(defName) }},
		{"url no host", func(d *Definition) { d.URL = "https:///mcp" }, func() Definition { return validHTTP(defName) }},
		{"url userinfo", func(d *Definition) { d.URL = "https://u:p@example.com/mcp" }, func() Definition { return validHTTP(defName) }},
		{"url fragment", func(d *Definition) { d.URL = "https://example.com/mcp#x" }, func() Definition { return validHTTP(defName) }},
		{"url scheme with executor", func(d *Definition) { d.URL = "ftp://example.com/mcp"; d.ExecutorID = "e" }, func() Definition { return validHTTP(defName) }},
		{"stdio url", func(d *Definition) { d.URL = "https://example.com/mcp" }, func() Definition { return validStdio(defName) }},
		{"stdio headers", func(d *Definition) { d.Headers = map[string]string{"X-Api": "v"} }, func() Definition { return validStdio(defName) }},
		{"stdio no executor", func(d *Definition) { d.ExecutorID = "" }, func() Definition { return validStdio(defName) }},
		{"stdio no command", func(d *Definition) { d.Argv = nil }, func() Definition { return validStdio(defName) }},
		{"stdio argv over limit", func(d *Definition) { d.Argv = tooManyArgv.Argv }, func() Definition { return validStdio(defName) }},
		{"stdio empty command name", func(d *Definition) { d.Argv = []string{"", "x"} }, func() Definition { return validStdio(defName) }},
		{"stdio nul", func(d *Definition) { d.Argv = []string{"cmd", "a\x00b"} }, func() Definition { return validStdio(defName) }},
		{"stdio argv utf8", func(d *Definition) { d.Argv = []string{"cmd", "a\xffb"} }, func() Definition { return validStdio(defName) }},
		{"stdio argv too long", func(d *Definition) { d.Argv = []string{strings.Repeat("a", 8193)} }, func() Definition { return validStdio(defName) }},
		{"env over limit", func(d *Definition) { d.Env = tooManyEnv.Env }, func() Definition { return validStdio(defName) }},
		{"env bad name", func(d *Definition) { d.Env = map[string]string{"lower": "v"} }, func() Definition { return validStdio(defName) }},
		{"env reserved", func(d *Definition) { d.Env = map[string]string{"PATH": "v"} }, func() Definition { return validStdio(defName) }},
		{"env value control", func(d *Definition) { d.Env = map[string]string{"TOKEN": "a\nb"} }, func() Definition { return validStdio(defName) }},
		{"env value utf8", func(d *Definition) { d.Env = map[string]string{"TOKEN": "a\xffb"} }, func() Definition { return validStdio(defName) }},
		{"env value too long", func(d *Definition) { d.Env = map[string]string{"TOKEN": strings.Repeat("v", 8193)} }, func() Definition { return validStdio(defName) }},
		{"env value bad ref", func(d *Definition) { d.Env = map[string]string{"TOKEN": "{secret:nodot}"} }, func() Definition { return validStdio(defName) }},
	}
	for _, tc := range cases {
		d := tc.base()
		tc.mutate(&d)
		err := d.Validate()
		c.Error(err, "%s is refused", tc.label)
		if err != nil {
			c.StrContains(err.Error(), defName, "%s names the definition", tc.label)
		}
	}
}

func TestValidateRefusesInvalidUTF8(t *testing.T) {
	c := assert.NewCollecting(t)

	badName := validHTTP("a\xffb")
	c.ErrorContains(badName.Validate(), "not valid UTF-8", "an invalid UTF-8 name is refused")

	badURL := validHTTP("utf8-url")
	badURL.URL = "https://example.com/\xff"
	c.ErrorContains(badURL.Validate(), "not valid UTF-8", "an invalid UTF-8 url is refused")

	badArgv := validStdio("utf8-argv")
	badArgv.Argv = []string{"cmd", "a\xffb"}
	c.ErrorContains(badArgv.Validate(), "not valid UTF-8", "an invalid UTF-8 argv entry is refused")

	badHeaderValue := validHTTP("utf8-header")
	badHeaderValue.Headers = map[string]string{"X-Api": "a\xffb"}
	c.ErrorContains(badHeaderValue.Validate(), "not valid UTF-8", "an invalid UTF-8 header value is refused")

	badHeaderName := validHTTP("utf8-header-name")
	badHeaderName.Headers = map[string]string{"X-\xff": "value"}
	c.ErrorContains(badHeaderName.Validate(), "not a valid HTTP token", "an invalid UTF-8 header name is refused")

	badEnvValue := validStdio("utf8-env")
	badEnvValue.Env = map[string]string{"TOKEN": "a\xffb"}
	c.ErrorContains(badEnvValue.Validate(), "not valid UTF-8", "an invalid UTF-8 env value is refused")

	badEnvName := validStdio("utf8-env-name")
	badEnvName.Env = map[string]string{"TOKEN\xff": "value"}
	c.ErrorContains(badEnvName.Validate(), "invalid env name", "an invalid UTF-8 env name is refused")
}

func TestValidateSecretReferenceName(t *testing.T) {
	c := assert.NewCollecting(t)

	for _, value := range []string{
		"Bearer {secret:Bad/Name!.tok}",
		"Bearer {secret:all.token}",
		"Bearer {secret:UPPER.token}",
	} {
		d := validHTTP("ref-name")
		d.Headers = map[string]string{"X-Api": value}
		err := d.Validate()
		c.ErrorContains(err, "invalid secret reference", "secret name in %q is refused", value)
		if err != nil {
			c.NotStrContains(err.Error(), "Bad/Name!", "the refusal does not quote the reference name")
			c.NotStrContains(err.Error(), "UPPER", "the refusal does not quote the reference name")
		}
	}

	// The field part keeps the looser rule: any non-empty part without
	// whitespace or a control character.
	ok := validHTTP("ref-field")
	ok.Headers = map[string]string{"X-Api": "{secret:linear.field-1}"}
	c.NoError(ok.Validate(), "a field with punctuation is accepted")

	emptyField := validHTTP("ref-field-empty")
	emptyField.Headers = map[string]string{"X-Api": "{secret:linear.}"}
	c.ErrorContains(emptyField.Validate(), "invalid secret reference", "an empty field is refused")

	spaceField := validHTTP("ref-field-space")
	spaceField.Headers = map[string]string{"X-Api": "{secret:linear.two words}"}
	c.ErrorContains(spaceField.Validate(), "invalid secret reference", "a field with whitespace is refused")
}

// TestMcpdefsDoesNotLinkPostgresOrFundi pins the package's import boundary:
// pkg/mcpdefs is pgx-free and imports nothing from pkg/fundi. It shells out to
// `go list` because a test that imported the offending package would itself be
// the violation, and it FAILS rather than skips when the toolchain is absent.
func TestMcpdefsDoesNotLinkPostgresOrFundi(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", "go.graveland.dev/rafiki/pkg/mcpdefs").Output()
	if err != nil {
		t.Fatalf("go list -deps go.graveland.dev/rafiki/pkg/mcpdefs could not run; "+
			"the import-boundary guard cannot be evaluated without the Go toolchain on PATH: %v", err)
	}
	for _, dep := range strings.Split(string(out), "\n") {
		if strings.Contains(dep, "jackc/pgx") || strings.Contains(dep, "lib/pq") {
			t.Errorf("pkg/mcpdefs links %s. The package is pgx-free and must never open a database; "+
				"the store lives in pkg/mcpdefsdb", dep)
		}
		trimmed := strings.TrimSpace(dep)
		if trimmed == "go.graveland.dev/rafiki/pkg/fundi" ||
			strings.HasPrefix(trimmed, "go.graveland.dev/rafiki/pkg/fundi/") {
			t.Errorf("pkg/mcpdefs links %s. It must import nothing from pkg/fundi", trimmed)
		}
	}
}
