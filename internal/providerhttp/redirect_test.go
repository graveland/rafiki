// SPDX-License-Identifier: Apache-2.0

package providerhttp

import (
	"net/http"
	"net/url"
	"testing"

	"github.com/multigres/testkit/assert"
)

func TestProviderRedirectOriginIncludesSchemeHostAndPort(t *testing.T) {
	from, _ := url.Parse("https://gateway.example/base")
	for _, tc := range []struct {
		to    string
		allow bool
	}{
		{"https://GATEWAY.example:443/canonical", true},
		{"https://gateway.example:444/canonical", false},
		{"http://gateway.example:443/canonical", false},
		{"https://sub.gateway.example/canonical", false},
		{"https://other.example/canonical", false},
		{"https://user:password@gateway.example/canonical", false},
	} {
		t.Run(tc.to, func(t *testing.T) {
			target, err := url.Parse(tc.to)
			c := assert.NewAborting(t)
			c.NoError(err)
			err = CheckRedirect(&http.Request{URL: target}, []*http.Request{{URL: from}})
			if tc.allow {
				c.NoError(err)
			} else {
				c.ErrorContains(err, ErrUnsafeRedirect.Error())
			}
		})
	}
}
