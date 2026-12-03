// SPDX-License-Identifier: Apache-2.0

package child

import "testing"

func TestWorkerProgressObservesOnlyWorkerOutput(t *testing.T) {
	for _, tc := range []struct {
		frame string
		want  bool
	}{
		{`{"type":"assistant","message":{"content":"a complete Claude reply"}}`, true},
		{`{"type":"assistant","message":{"content":[{"type":"thinking","thinking":"model thought"}]}}`, true},
		{`{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"u1"}]}}`, true},
		{`{"type":"assistant","parent_tool_use_id":"task","message":{"content":"native thread"}}`, false},
		{`{"type":"user","isReplay":true,"message":{"content":[{"type":"tool_result","tool_use_id":"u1"}]}}`, false},
		{`{"type":"system","subtype":"status","status":"compacting"}`, false},
		{`{"type":"message_update","message":{"role":"user","content":"user input"}}`, false},
		{`{"type":"message_update","message":{"role":"assistant","content":[{"type":"text","text":"fundi output"}]}}`, true},
	} {
		if got := isWorkerProgress([]byte(tc.frame)); got != tc.want {
			t.Errorf("worker progress %s = %v; want %v", tc.frame, got, tc.want)
		}
	}
}
