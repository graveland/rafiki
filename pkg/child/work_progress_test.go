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

func TestWorkerProgressGateSkipsClassifier(t *testing.T) {
	calls := 0
	c := &Child{onWorkerProgress: func(*Child) { calls++ }, shouldObserveWorkerProgress: func(*Child) bool { return false }}
	frame := []byte(`{"type":"assistant","message":{"content":"eligible content"}}`)
	if allocs := testing.AllocsPerRun(100, func() { c.observeWorkerProgress(frame) }); allocs != 0 {
		t.Fatalf("disabled observer allocated %.1f times per frame (JSON was decoded)", allocs)
	}
	if calls != 0 {
		t.Fatal("disabled observation classified progress")
	}
	c.shouldObserveWorkerProgress = func(*Child) bool { return true }
	c.observeWorkerProgress(frame)
	if calls != 1 {
		t.Fatal("enabled observation did not report progress")
	}
}
