// SPDX-License-Identifier: Apache-2.0

package compactops

import "testing"

func TestParseInvocationNormalizesOptionalFields(t *testing.T) {
	for _, raw := range []string{`{"handover":"h","file":""}`, `{"handover":"h","file":null}`, `{"handover":"h","future":{"value":true}}`} {
		got, ok := ParseInvocation([]byte(raw))
		if !ok || got != Invocation("h", "", "") {
			t.Errorf("capture rejected %s, which compact decodes as a handover of h", raw)
		}
	}
}
