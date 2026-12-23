// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"net/http"
	"testing"

	"github.com/multigres/testkit/assert"
)

// A request for "/" is a request for the operator's base URL itself, path and
// all — which is how an MCP endpoint declared as
// `--proxy codescan=http://host:8080/mcp` is reached at /mcp. Every other path
// still joins onto the base, and the escape guard still runs first.
func TestJoinProxyPathRootRequestKeepsTheBasePath(t *testing.T) {
	cases := []struct{ base, path, want string }{
		{"http://host:8080/mcp", "/", "http://host:8080/mcp"},
		{"http://host:8080/mcp/", "/", "http://host:8080/mcp/"},
		{"http://host:8080", "/", "http://host:8080/"},
		{"http://docker", "/", "http://docker/"},
		{"http://host:8080/mcp", "/tools", "http://host:8080/mcp/tools"},
		{"http://host:8080/api/v1", "/v1/messages", "http://host:8080/api/v1/v1/messages"},
		{"http://host:8080/mcp", "/?x=1", "http://host:8080/mcp?x=1"},
	}
	for _, tc := range cases {
		got, err := joinProxyPath(tc.base, tc.path)
		assert.NewAborting(t).Eq(got, tc.want, "joinProxyPath(%q, %q) (err %v)", tc.base, tc.path, err)
	}
}

// The escape guard is checked BEFORE the "/" short-circuit, so a climbing path
// can never be laundered through the base path.
func TestJoinProxyPathStillRefusesEscapes(t *testing.T) {
	c := assert.NewCollecting(t)
	for _, p := range []string{"/..", "../x", "/a/../../b", "relative"} {
		_, err := joinProxyPath("http://host:8080/mcp", p)
		c.Require().Error(err, "joinProxyPath accepted %q", p)
	}
}

// The definition client must not consult the environment proxy at all, and must
// keep the default transport's timeouts. A loopback fixture cannot catch this:
// Go's ProxyFromEnvironment never proxies loopback hosts.
func TestDefinitionProxyClientDisablesTheEnvironmentProxy(t *testing.T) {
	c := assert.NewAborting(t)
	srv := NewServer(Options{Root: t.TempDir()})
	client := srv.definitionProxyClient()
	transport, ok := client.Transport.(*http.Transport)
	c.Require().True(ok, "definition client transport is %T, want *http.Transport", client.Transport)
	c.True(transport.Proxy == nil, "definition client must not consult the environment proxy")
	c.True(transport.DialContext != nil, "definition client must keep the default dialer")
	c.True(transport.IdleConnTimeout > 0, "definition client must keep the default idle timeout")
	c.True(transport.TLSHandshakeTimeout > 0, "definition client must keep the default TLS handshake timeout")
}
