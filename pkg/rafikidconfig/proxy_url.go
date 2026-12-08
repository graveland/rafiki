// SPDX-License-Identifier: Apache-2.0

package rafikidconfig

import (
	"errors"
	"net/url"
	"strings"
)

func renderProxyURL(v any) (string, error) {
	s, err := renderString(v)
	if err != nil || s == "" {
		return s, err
	}
	u, err := url.Parse(s)
	if err != nil || u.Hostname() == "" || (!strings.EqualFold(u.Scheme, "http") && !strings.EqualFold(u.Scheme, "https")) {
		return "", errors.New("expected an absolute HTTP(S) proxy URL")
	}
	if u.User != nil {
		return "", errors.New("remove userinfo from the proxy URL; use RAFIKI_TOKEN for authentication")
	}
	return s, nil
}
