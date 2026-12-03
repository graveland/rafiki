// SPDX-License-Identifier: Apache-2.0

// Package providerhttp confines provider redirects to the original origin.
package providerhttp

import (
	"errors"
	"net/http"
	"net/url"
	"strings"
)

// ErrUnsafeRedirect is terminal: a redirect cannot change origin or add URL credentials.
var ErrUnsafeRedirect = errors.New("provider redirect would leave the configured origin or change URL credentials")

// CheckRedirect allows ordinary HTTP redirect semantics only at the original
// origin. Checking Authorization alone is insufficient: x-api-key and a
// replayable request body can both cross origins under net/http's defaults.
func CheckRedirect(req *http.Request, via []*http.Request) error {
	if len(via) == 0 || !sameOrigin(req.URL, via[0].URL) || req.URL.User != nil {
		return ErrUnsafeRedirect
	}
	if len(via) >= 10 {
		return errors.New("stopped after 10 redirects")
	}
	return nil
}

func sameOrigin(a, b *url.URL) bool {
	return (a.Scheme == "http" || a.Scheme == "https") && a.Scheme == b.Scheme &&
		a.Hostname() != "" && strings.EqualFold(a.Hostname(), b.Hostname()) && effectivePort(a) == effectivePort(b)
}

func effectivePort(u *url.URL) string {
	if p := u.Port(); p != "" {
		return p
	}
	if u.Scheme == "https" {
		return "443"
	}
	return "80"
}

// Do strips the URL net/http attaches to a blocked redirect error. The target
// is untrusted and may include secrets in its query, userinfo or path.
func Do(client *http.Client, req *http.Request) (*http.Response, error) {
	resp, err := client.Do(req)
	if errors.Is(err, ErrUnsafeRedirect) {
		// net/http has closed the returned redirect response's body already.
		return nil, ErrUnsafeRedirect
	}
	return resp, err
}
