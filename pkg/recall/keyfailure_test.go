// SPDX-License-Identifier: Apache-2.0

package recall

import (
	"errors"
	"testing"

	"go.graveland.dev/rafiki/pkg/msg"

	"github.com/multigres/testkit/assert"
)

type stubHTTPStatusError struct {
	status int
}

func (e stubHTTPStatusError) Error() string             { return "upstream" }
func (e stubHTTPStatusError) HTTPStatus() (int, []byte) { return e.status, nil }

func TestRecallIsKeyFailureClassifiesKeysAndUpstreamRefusals(t *testing.T) {
	c := assert.NewAborting(t)

	c.False(IsKeyFailure(nil), "nil is not a key failure")
	c.False(IsKeyFailure(errors.New("transport down")), "a plain error is not a key failure")
	c.True(IsKeyFailure(&KeyUnavailableError{Provider: "openrouter", Name: "acme"}), "KeyUnavailableError blocks")

	for _, status := range []int{401, 402, 403} {
		c.True(IsKeyFailure(&msg.APIError{Status: status}), "upstream %d is a key failure", status)
		c.True(IsKeyFailure(stubHTTPStatusError{status: status}), "any typed upstream %d is a key failure", status)
	}
	for _, status := range []int{400, 404, 429, 500} {
		c.False(IsKeyFailure(&msg.APIError{Status: status}), "upstream %d is not a key failure", status)
		c.False(IsKeyFailure(stubHTTPStatusError{status: status}), "typed upstream %d is not a key failure", status)
	}
}
