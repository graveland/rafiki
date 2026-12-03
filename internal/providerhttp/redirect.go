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

// ErrRelayUpgradeRequired means a same-epoch executor lacks provider redirect protection.
var ErrRelayUpgradeRequired = errors.New("must be upgraded for provider relay redirect protection")

// IsTerminal reports policy refusals that cannot retry or fall back.
func IsTerminal(err error) bool {
	return errors.Is(err, ErrUnsafeRedirect) || errors.Is(err, ErrRelayUpgradeRequired)
}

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

// RelayHeader selects provider policy on the executor RPC, not on the upstream request.
const RelayHeader = "Rafiki-Provider-Relay"

// Guarded copies base without modifying the caller's transport, timeout, jar
// or redirect callback. The origin decision always runs before that callback.
func Guarded(base *http.Client) *http.Client {
	client := *base
	previous := client.CheckRedirect
	client.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if err := CheckRedirect(req, via); err != nil {
			return err
		}
		if previous != nil {
			return previous(req, via)
		}
		return nil
	}
	return &client
}

// CheckLocation checks a 3xx that net/http could not follow, for example a
// 307 on a non-replayable relay stream. Never return an unchecked Location to
// a client that might replay that stream itself.
func CheckLocation(original, current *url.URL, location string) error {
	target, err := current.Parse(location)
	if err != nil || target.User != nil || !sameOrigin(target, original) {
		return ErrUnsafeRedirect
	}
	return nil
}

// RedactError removes net/http's URL wrapper from an unsafe redirect error.
func RedactError(err error) error {
	if errors.Is(err, ErrUnsafeRedirect) {
		return ErrUnsafeRedirect
	}
	return err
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
