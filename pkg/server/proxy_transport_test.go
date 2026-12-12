// SPDX-License-Identifier: Apache-2.0

package server

import (
	"net/http"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
)

// TestMessagesProxyUpstreamTransportPingsIdleHTTP2 pins the upstream
// keepalive: without HTTP/2 ping settings a silently dead upstream connection
// leaves a streamed turn hanging with no error.
func TestMessagesProxyUpstreamTransportPingsIdleHTTP2(t *testing.T) {
	ck := assert.NewAborting(t)
	p := NewMessagesProxy(nil, nil, "", "http://upstream.invalid", "", nil, nil)
	tr, ok := p.httpClient.Transport.(*http.Transport)
	ck.True(ok, "the upstream client's transport is %T, want *http.Transport", p.httpClient.Transport)
	ck.True(tr.ForceAttemptHTTP2, "HTTP/2 must stay negotiated for the keepalive to apply")
	ck.True(tr.HTTP2 != nil, "the upstream transport carries no HTTP/2 settings")
	ck.Eq(30*time.Second, tr.HTTP2.SendPingTimeout, "idle connections are probed after 30s")
	ck.Eq(10*time.Second, tr.HTTP2.PingTimeout, "an unanswered probe fails the connection after 10s")
}
