// SPDX-License-Identifier: Apache-2.0

package conv

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/multigres/testkit/assert"
)

func TestFetchRowErrorsAreDeterministicAndUnwrapEveryCause(t *testing.T) {
	c := assert.NewAborting(t)
	first := &json.UnmarshalTypeError{Value: "number", Type: reflect.TypeFor[string]()}
	last := &json.UnmarshalTypeError{Value: "boolean", Type: reflect.TypeFor[string]()}
	sentinel := errors.New("bad stored value")
	failures := FetchRowErrors{
		"node-c": fmt.Errorf("last decode: %w", last),
		"node-b": fmt.Errorf("middle decode: %w", sentinel),
		"node-a": fmt.Errorf("first decode: %w", first),
	}
	want := fmt.Sprintf("conv: could not decode 3 fetched node(s); node node-a: %v; node node-b: %v; node node-c: %v", failures["node-a"], failures["node-b"], failures["node-c"])
	for range 32 {
		c.Eq(want, failures.Error())
		wrapped := fmt.Errorf("history: %w", failures)
		c.True(errors.Is(wrapped, sentinel))
		c.True(errors.Is(wrapped, last))
		var got *json.UnmarshalTypeError
		c.True(errors.As(wrapped, &got))
		c.Eq(first, got, "the first matching type is from the lowest node ID")
	}
}

func TestFetchRowErrorsUnwrapOmitsNilCauses(t *testing.T) {
	c := assert.NewAborting(t)
	cause := errors.New("intact cause")
	failures := FetchRowErrors{"node-a": nil, "node-b": cause}
	causes := failures.Unwrap()
	c.Len(causes, 1)
	c.Eq(cause, causes[0])
	c.Len(FetchRowErrors(nil).Unwrap(), 0)
}
