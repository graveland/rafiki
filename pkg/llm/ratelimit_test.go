// SPDX-License-Identifier: Apache-2.0

package llm

import (
	"context"
	"net/http"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/msg"

	"github.com/multigres/testkit/assert"
)

func TestModelGateBackoff(t *testing.T) {
	g := NewModelGate(10*time.Second, 300*time.Second)

	g.record429("kimi-k3", 0)
	checkBlocked(t, g, "kimi-k3", 10*time.Second)

	g.record429("kimi-k3", 0)
	checkBlocked(t, g, "kimi-k3", 20*time.Second)

	g.record429("kimi-k3", 0)
	checkBlocked(t, g, "kimi-k3", 40*time.Second)

	g.recordSuccess("kimi-k3")
	g.record429("kimi-k3", 0)
	checkBlocked(t, g, "kimi-k3", 10*time.Second)
}

func TestModelGateRetryAfterOverrides(t *testing.T) {
	g := NewModelGate(10*time.Second, 300*time.Second)
	g.record429("kimi-k3", 5*time.Second)
	checkBlocked(t, g, "kimi-k3", 5*time.Second)
}

func TestModelGateRetryAfterClamped(t *testing.T) {
	g := NewModelGate(10*time.Second, 60*time.Second)
	g.record429("kimi-k3", 300*time.Second)
	checkBlocked(t, g, "kimi-k3", 60*time.Second)
}

func TestModelGateMaxDelayCapsExponential(t *testing.T) {
	g := NewModelGate(10*time.Second, 30*time.Second)
	for i := 0; i < 5; i++ {
		g.record429("kimi-k3", 0)
	}
	checkBlocked(t, g, "kimi-k3", 30*time.Second)
}

func TestModelGateBeforeSendBlocks(t *testing.T) {
	c := assert.NewCollecting(t)
	g := NewModelGate(10*time.Second, 300*time.Second)
	g.record429("kimi-k3", 0)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	start := time.Now()
	err := g.beforeSend(ctx, "kimi-k3")
	elapsed := time.Since(start)

	c.Require().Error(err, "beforeSend should have blocked until context deadline")
	c.GreaterOrEqual(40*time.Millisecond, elapsed, "beforeSend returned too quickly")
}

func TestModelGateBeforeSendUnblocked(t *testing.T) {
	g := NewModelGate(10*time.Second, 300*time.Second)
	ctx := context.Background()
	err := g.beforeSend(ctx, "kimi-k3")
	assert.NewAborting(t).NoError(err, "unblocked model should pass immediately")
}

func TestModelGateSeparateModels(t *testing.T) {
	g := NewModelGate(10*time.Second, 300*time.Second)
	g.record429("kimi-k3", 0)
	g.record429("deepseek-v4", 0)

	checkBlocked(t, g, "kimi-k3", 10*time.Second)
	checkBlocked(t, g, "deepseek-v4", 10*time.Second)

	g.recordSuccess("kimi-k3")
	checkBlocked(t, g, "deepseek-v4", 10*time.Second)
}

func checkBlocked(t *testing.T, g *ModelGate, model string, want time.Duration) {
	t.Helper()
	g.mu.Lock()
	until := g.blockedUntil[model]
	g.mu.Unlock()
	got := time.Until(until)
	tolerance := 50 * time.Millisecond
	assert.NewCollecting(t).False(got < want-tolerance || got > want+tolerance, "%s blocked for %v, want ~%v", model, got, want)
}

func TestIsRateLimit(t *testing.T) {
	tests := []struct {
		name   string
		err    error
		wantRL bool
		wantRA time.Duration
	}{
		{
			name:   "nil",
			err:    nil,
			wantRL: false,
		},
		{
			name:   "not an API error",
			err:    context.DeadlineExceeded,
			wantRL: false,
		},
		{
			name:   "429 with Retry-After seconds",
			err:    rateLimitAPIErrWithRetryAfter(30),
			wantRL: true,
			wantRA: 30 * time.Second,
		},
		{
			name:   "429 without Retry-After",
			err:    &msg.APIError{Status: http.StatusTooManyRequests, Kind: msg.ErrRateLimit},
			wantRL: true,
			wantRA: 0,
		},
		{
			name:   "529 not rate limit",
			err:    &msg.APIError{Status: 529, Kind: msg.ErrOverloaded},
			wantRL: false,
		},
		{
			name:   "400 not rate limit",
			err:    &msg.APIError{Status: http.StatusBadRequest, Kind: msg.ErrOther},
			wantRL: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := assert.NewCollecting(t)
			gotRL, gotRA := isRateLimit(tt.err)
			c.Eq(tt.wantRL, gotRL, "isRateLimit()")
			c.Eq(tt.wantRA, gotRA, "retryAfter")
		})
	}
}

func TestRateLimitPolicyEffective(t *testing.T) {
	c := assert.NewCollecting(t)
	p := RateLimitPolicy{}.effective()
	c.Eq(10, p.MaxRetries, "MaxRetries")
	c.Eq(10*time.Second, p.BaseDelay, "BaseDelay")
	c.Eq(300*time.Second, p.MaxDelay, "MaxDelay")

	custom := RateLimitPolicy{MaxRetries: 3, BaseDelay: time.Second, MaxDelay: 10 * time.Second}.effective()
	c.False(custom.MaxRetries != 3 || custom.BaseDelay != time.Second || custom.MaxDelay != 10*time.Second, "custom values were overwritten")
}

func TestIsRateLimitWithRetryAfterHelper(t *testing.T) {
	c := assert.NewCollecting(t)
	rl, ra := isRateLimit(rateLimitAPIErrWithRetryAfter(45))
	c.True(rl, "expected 429 with Retry-After to be a rate limit")
	c.Eq(45*time.Second, ra, "retryAfter")
}

// TestRateGateKeysPinnedRequestsByProvider pins the gate's key: a 429 from one
// pinned provider is that provider's own capacity, so it must gate that
// provider's key alone — never another provider serving the same model, and
// never an unpinned request for it.
func TestRateGateKeysPinnedRequestsByProvider(t *testing.T) {
	ck := assert.NewCollecting(t)
	const model = "z-ai/glm-5.3-flash"

	ck.Eq(model+"|central", gateKey(model, "", "central"), "an unpinned request keys by the model and credential")
	ck.Eq(model+"|a|central", gateKey(model, "a", "central"), "a pinned request keys by provider and credential")

	g := NewModelGate(10*time.Second, 300*time.Second)
	g.record429(gateKey(model, "a", "central"), 0)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	ck.Error(g.beforeSend(ctx, gateKey(model, "a", "central")), "the pinned provider's own key must be gated")
	ck.NoError(g.beforeSend(context.Background(), gateKey(model, "b", "central")),
		"another provider serving the same model must not be gated")
	ck.NoError(g.beforeSend(context.Background(), gateKey(model, "", "central")),
		"an unpinned request must not be gated by one provider's 429")
}

// TestRateGateKeysByCredential pins the gate's per-credential isolation: a
// 429 against one credential never blocks another credential for the same
// model, unpinned or pinned.
func TestRateGateKeysByCredential(t *testing.T) {
	ck := assert.NewCollecting(t)
	const model = "z-ai/glm-5.3-flash"

	ck.NotEq(gateKey(model, "", "owner/a"), gateKey(model, "", "owner/b"), "unpinned keys differ by credential")
	ck.NotEq(gateKey(model, "p", "owner/a"), gateKey(model, "p", "owner/b"), "pinned keys differ by credential")

	g := NewModelGate(10*time.Second, 300*time.Second)
	g.record429(gateKey(model, "", "owner/a"), 0)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	ck.Error(g.beforeSend(ctx, gateKey(model, "", "owner/a")), "the failing credential is gated")
	ck.NoError(g.beforeSend(context.Background(), gateKey(model, "", "owner/b")),
		"another user's credential must not wait for owner/a's 429")
}
