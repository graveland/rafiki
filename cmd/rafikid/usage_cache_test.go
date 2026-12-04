// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"log/slog"
	"path/filepath"
	"testing"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/capture"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/insights"
	"go.graveland.dev/rafiki/pkg/routing"
)

// Every usage writer the daemon wires must invalidate the cache the coster
// reads. Each writer below is built the way runDaemonRuntime builds it, and a
// writer left without the hook shows up as a stale total: the warm cache would
// keep serving the pre-write sum for the whole TTL.
//
// SetCatalog runs after enableUsageCache, as at startup, so the test also pins
// that rebuilding the coster keeps the writers' cache.
func TestUsageCacheWiring(t *testing.T) {
	t.Setenv("RAFIKI_PROXY_LISTEN", "127.0.0.1:0")
	t.Setenv("ANTHROPIC_API_KEY", "test-key")
	unsetConvCacheBytes(t)
	ck := assert.NewAborting(t)
	ctx := context.Background()
	pool := openTestPool(t)
	convs, err := newConvStore(pool)
	ck.NoError(err, "newConvStore")

	dir := t.TempDir()
	ctrl := NewController(childstore.New(), filepath.Join(dir, "state"), filepath.Join(dir, "logs"),
		filepath.Join(dir, "c.sock"), nil, pool, nil, false, t.Context(), nil, nil, nil, nil)
	t.Cleanup(ctrl.Stop)
	ctrl.setConvStore(convs)
	ctrl.enableUsageCache()
	ctrl.SetCatalog(seedPricedCatalog(t, "test/model"))

	faceCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	face, err := startProxyFace(faceCtx, faceOptions{
		Pool:       pool,
		Logger:     slog.New(slog.DiscardHandler),
		ConvStore:  convs,
		UsageWrite: ctrl.usageWriteHook(),
		Guard:      routing.NewProviderGuard(routing.DefaultEjectTTL, slog.New(slog.DiscardHandler)),
	})
	ck.NoError(err, "startProxyFace")
	defer face.Close(faceCtx)

	ctrl.execPool = &fakePool{}
	ro, err := ctrl.agentRuntimeOptionsFor(baseRequest(), "c1", false, "brent", "", "", "")
	ck.NoError(err, "agentRuntimeOptionsFor")
	ck.NotNil(ro.UsageWrite, "a fundi child's llm.Client must receive the usage hook")

	id := insertConvForCost(t, pool, "")
	cleanupConvs(t, pool, id)
	sel := insights.SubtreeSelector{ConversationIDs: []string{id}}
	total := func() int64 {
		t.Helper()
		rows, err := ctrl.coster.UsageByConversation(ctx, sel)
		ck.NoError(err, "usage read")
		var n int64
		for _, r := range rows {
			n += r.In
		}
		return n
	}
	ck.Eq(int64(0), total(), "empty conversation, now cached")

	complete := func(s *capture.CaptureStore, ordinal int, in int64) {
		t.Helper()
		turnID, at, err := s.InsertTurnIntent(ctx, capture.TurnIntent{ConversationID: id, Ordinal: ordinal, Model: "test/model", Source: "test"})
		ck.NoError(err, "insert turn intent")
		ck.NoError(s.CompleteTurn(ctx, capture.TurnResult{TurnID: turnID, CreatedAt: at, ConversationID: id, InputTokens: in}), "complete turn")
	}
	complete(ctrl.captureStore, 0, 10)
	ck.Eq(int64(10), total(), "the Controller's capture store invalidates the coster's cache")
	complete(face.captureStore, 1, 5)
	ck.Eq(int64(15), total(), "the proxy face's capture store invalidates the coster's cache")

	end := ro.UsageWrite(id)
	insertTurnForCost(t, pool, id, "test/model", 7, 0)
	end()
	ck.Eq(int64(22), total(), "the fundi child's hook invalidates the coster's cache")
}
