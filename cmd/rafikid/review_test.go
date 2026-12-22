// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/insights"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/providerkeys"
	"go.graveland.dev/rafiki/pkg/providerkeysdb"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/routing"
	"go.graveland.dev/rafiki/pkg/secretbox"

	"github.com/multigres/testkit/assert"
)

// fakeReviewReads stands in for *insights.Insights on the review verbs'
// accept path: FilterByScope answers with a fixed admitted set, so
// ConversationReview's scope, clamp and model-validation behavior is
// testable without a database. canonical is the parallel canonical list the
// real FilterByScope returns; when unset, the inputs are their own canonical
// (the uuid inputs the older tests use).
type fakeReviewReads struct {
	ids       []string
	canonical []string
	findings  []insights.Finding
	analyses  []insights.AnalysisRow
}

func (f fakeReviewReads) FilterByScope(_ context.Context, _ insights.Scope, _ []string) ([]string, []string, error) {
	if f.canonical == nil {
		return f.ids, f.ids, nil
	}
	return f.canonical, f.ids, nil
}

func (f fakeReviewReads) RecentAnalyses(_ context.Context, _ insights.Scope, _ []string, _ int) ([]insights.AnalysisRow, error) {
	return f.analyses, nil
}

func (f fakeReviewReads) Findings(_ context.Context, _ insights.Scope, _ insights.FindingsFilter) ([]insights.Finding, error) {
	return f.findings, nil
}

var _ reviewReads = fakeReviewReads{}

// reviewTestController builds a Controller for the review verbs with the
// given read surface and a queue over a nil pool (tests never start the
// worker; a job reaching the channel is the assertion). Every
// RAFIKI_REVIEW_* variable is blanked first: this package's TestMain
// isolates XDG_CONFIG_HOME but not these, and a developer's exported
// RAFIKI_REVIEW_MODEL must not decide what a defaulting test observes.
func reviewTestController(t *testing.T, reads reviewReads) *Controller {
	t.Helper()
	t.Setenv("RAFIKI_REVIEW_MODEL", "")
	t.Setenv("RAFIKI_REVIEW_BUDGET_USD", "")
	t.Setenv("RAFIKI_REVIEW_MIN_TURNS", "")
	t.Setenv("RAFIKI_REVIEW_PROFILE", "")
	t.Setenv("RAFIKI_REVIEW_MAX_BUDGET_USD", "")
	c := &Controller{}
	c.reviewQ = newReviewQueue(nil, providers.Default(), nil, nil)
	c.reviewInsights = reads
	return c
}

func TestReviewQueueTryAcceptEnqueuesOncePerConversation(t *testing.T) {
	c := assert.NewCollecting(t)
	q := newReviewQueue(nil, nil, nil, nil)
	for i := 0; i < 8; i++ {
		id := string(rune('a' + i))
		st := q.tryAccept(reviewJob{conversationID: id, stage: "detect"})
		c.Require().Eq("enqueued", st, "tryAccept(%q) = %q, want enqueued", id, st)
	}
	c.Require().Len(q.jobs, 8, "queue holds %d jobs, want 8", len(q.jobs))
	// Once per conversation: each id appears exactly once in the channel.
	seen := map[string]int{}
	for i := 0; i < 8; i++ {
		job := <-q.jobs
		seen[job.conversationID]++
	}
	for id, n := range seen {
		c.Eq(1, n, "conversation %q enqueued %d times, want 1", id, n)
	}
}

// Two near-simultaneous requests for the same conversation: the second is a
// visible "already happening", never a second job. The first job must still
// be the only one in the channel — the guard rejects without enqueueing.
func TestReviewQueueSecondRequestForSameConversationGetsAlreadyRunning(t *testing.T) {
	c := assert.NewAborting(t)
	q := newReviewQueue(nil, nil, nil, nil)
	c.Eq("enqueued", q.tryAccept(reviewJob{conversationID: "conv-1", stage: "detect"}), "first tryAccept")
	st := q.tryAccept(reviewJob{conversationID: "conv-1", stage: "detect"})
	c.Eq("already_running", st, "second tryAccept")
	c.Len(q.jobs, 1, "queue holds %d jobs after a rejected duplicate, want 1", len(q.jobs))
}

// A full queue must refuse without blocking: no worker is draining it, so a
// blocking send would hang the review verb (design §2: the verb never blocks
// regardless of outcome). The timeout is the assertion — no sleep-based
// "probably returned in time" check.
func TestReviewQueueFullReturnsQueueFullWithoutBlocking(t *testing.T) {
	c := assert.NewAborting(t)
	q := newReviewQueue(nil, nil, nil, nil)
	for i := 0; i < reviewQueueCapacity; i++ {
		id := string(rune('a' + i))
		st := q.tryAccept(reviewJob{conversationID: id, stage: "detect"})
		c.Eq("enqueued", st, "tryAccept(%q) = %q, want enqueued", id, st)
	}
	done := make(chan string, 1)
	go func() { done <- q.tryAccept(reviewJob{conversationID: "ninth", stage: "detect"}) }()
	select {
	case st := <-done:
		c.Eq("queue_full", st, "9th tryAccept")
	case <-time.After(2 * time.Second):
		t.Fatal("tryAccept blocked on a full queue")
	}
}

// The regression test for tryAccept's exact ordering: a queue_full response
// must never mark the id in-flight, or every later request for that id gets
// a false already_running forever (nothing running to clear it). Drain one
// slot to make room and prove the id is still admissible.
func TestReviewQueueFullDoesNotLeaveTheIDMarkedInFlight(t *testing.T) {
	c := assert.NewAborting(t)
	q := newReviewQueue(nil, nil, nil, nil)
	for i := 0; i < reviewQueueCapacity; i++ {
		id := string(rune('a' + i))
		q.tryAccept(reviewJob{conversationID: id, stage: "detect"})
	}
	c.Eq("queue_full", q.tryAccept(reviewJob{conversationID: "X", stage: "detect"}), "tryAccept(X)")
	<-q.jobs // make room
	c.Eq("enqueued", q.tryAccept(reviewJob{conversationID: "X", stage: "detect"}), "tryAccept(X) after a drain")
}

// The single-flight entry leaves when the job completes — success or
// failure — so a subsequent request for the same conversation is admissible
// again. The job here FAILS fast (no analyzer dir), which is the
// failure-shaped half of that promise; runJob is invoked directly, the same
// body the worker loop calls, so no goroutine timing is involved.
func TestReviewQueueInFlightClearsOnJobCompletion(t *testing.T) {
	// An absent analyzer dir fails the job at profile resolution, before
	// anything else runs. Setting it (rather than leaving the env alone)
	// also keeps resolveProfile's auto-seed path from writing into the
	// developer's real profile directory.
	t.Setenv("RAFIKI_ANALYZER_DIR", filepath.Join(t.TempDir(), "absent"))
	c := assert.NewAborting(t)
	q := newReviewQueue(nil, nil, nil, nil)
	job := reviewJob{conversationID: "conv-9", stage: "detect"}
	c.Eq("enqueued", q.tryAccept(job), "tryAccept")
	q.runJob(context.Background(), job)
	q.mu.Lock()
	stillIn := q.inFlight["conv-9"]
	q.mu.Unlock()
	c.False(stillIn, "inFlight still holds the id after the job completed (failed)")
	c.Eq("enqueued", q.tryAccept(job), "tryAccept after completion")
}

// TestReviewQueuePricerPricesResponsesModelByCatalogID pins the pricer runJob
// hands local.New. A review run on an openai-responses provider records its
// analysis turns under the provider's own model id, so a pricer that only knows
// catalog-shaped ids records the whole review at 0 — indistinguishable from a
// free one — and nothing downstream can tell. The queue holds the catalog and
// the provider registry for exactly this; the seam (localOptions) is the value
// local.New is called with, asserted here because running a job end to end
// needs a daemon, a database and a live model.
func TestReviewQueuePricerPricesResponsesModelByCatalogID(t *testing.T) {
	c := assert.NewCollecting(t)
	cat := seedResponsesCatalog()
	q := newReviewQueue(nil, mustParseProviders(t, responsesProvidersTOML), cat, nil)
	client, err := q.clientFor(q.prov)
	c.Require().NoError(err, "the review queue built no client")
	c.Require().True(client.Catalog() == cat, "the queue's client does not share the queue's catalog")

	// The real worker builds its options from this queue; the only substitution
	// is the client, which clientFor just built the way runJob builds it.
	pricer := q.localOptions(client).Pricer
	c.Require().True(pricer != nil, "the review backend was built unpriced")

	// 1M input on gpt-6.1-sol = $3.00, the openai/gpt-6.1-sol catalog entry.
	price, ok := pricer("gpt-6.1-sol")
	c.Require().True(ok, "the review pricer missed a Responses-kind model id")
	c.Eq(3.0, price.CostOf(1_000_000, 0, 0, 0).Total, "bare Responses id is priced")

	// The qualified spelling the messages proxy records once a spawn named its
	// provider resolves to the same entry, not to nothing.
	price, ok = pricer("oa/gpt-6.1-sol")
	c.Require().True(ok, "the review pricer missed a provider-qualified Responses-kind model id")
	c.Eq(3.0, price.CostOf(1_000_000, 0, 0, 0).Total, "qualified Responses id is priced")

	// No catalog: unpriced, exactly as before this pricer was wired in.
	c.Nil(newReviewQueue(nil, nil, nil, nil).localOptions(nil).Pricer,
		"a queue with no catalog must hand local.New a nil pricer")
}

func TestConversationReviewClampsBudgetToMaxEnv(t *testing.T) {
	conv := "00000000-0000-0000-0000-0000000000aa"
	t.Run("request above max clamps down", func(t *testing.T) {
		ck := assert.NewAborting(t)
		c := reviewTestController(t, fakeReviewReads{ids: []string{conv}})
		// After the helper: it blanks every RAFIKI_REVIEW_* var first, so a
		// value set before it would be erased.
		t.Setenv("RAFIKI_REVIEW_MAX_BUDGET_USD", "1.5")
		acc, err := c.ConversationReview(context.Background(), insights.ScopeAll(), connectapi.ReviewRequest{
			ConversationIDs: []string{conv}, Stage: "detect",
			BudgetUSD: 5, HasBudgetUSD: true,
		})
		ck.NoError(err, "ConversationReview")
		ck.False(len(acc) != 1 || acc[0].Status != "enqueued", "accepts = %+v, want one enqueued", acc)
		job := <-c.reviewQ.jobs
		ck.Eq(1.5, job.budgetUSD, "job.budgetUSD")
	})
	t.Run("unset budget takes the max", func(t *testing.T) {
		ck := assert.NewAborting(t)
		c := reviewTestController(t, fakeReviewReads{ids: []string{conv}})
		t.Setenv("RAFIKI_REVIEW_MAX_BUDGET_USD", "0.25")
		_, err := c.ConversationReview(context.Background(), insights.ScopeAll(), connectapi.ReviewRequest{
			ConversationIDs: []string{conv}, Stage: "detect",
		})
		ck.NoError(err, "ConversationReview")
		job := <-c.reviewQ.jobs
		ck.Eq(0.25, job.budgetUSD, "job.budgetUSD")
	})
	t.Run("request below max is untouched", func(t *testing.T) {
		ck := assert.NewAborting(t)
		// Downward only: the clamp must never raise a request's own ceiling.
		c := reviewTestController(t, fakeReviewReads{ids: []string{conv}})
		t.Setenv("RAFIKI_REVIEW_MAX_BUDGET_USD", "1.5")
		_, err := c.ConversationReview(context.Background(), insights.ScopeAll(), connectapi.ReviewRequest{
			ConversationIDs: []string{conv}, Stage: "detect",
			BudgetUSD: 0.1, HasBudgetUSD: true,
		})
		ck.NoError(err, "ConversationReview")
		job := <-c.reviewQ.jobs
		ck.Eq(0.1, job.budgetUSD, "job.budgetUSD")
	})
}

// The single-flight key and the queued job use the CANONICAL conversation
// uuid FilterByScope returns, while the response echoes the CALLER's
// spelling: the worker's turn count and analysis write run against the
// conversation row (a child id would query nothing), and the caller sees its
// own spelling back.
func TestConversationReviewQueuesCanonicalEchoesCallerSpelling(t *testing.T) {
	ck := assert.NewAborting(t)
	conv := "00000000-0000-0000-0000-0000000000dd"
	child := "c_reviewchild"
	c := reviewTestController(t, fakeReviewReads{ids: []string{child}, canonical: []string{conv}})
	acc, err := c.ConversationReview(context.Background(), insights.ScopeAll(), connectapi.ReviewRequest{
		ConversationIDs: []string{child}, Stage: "detect",
	})
	ck.NoError(err, "ConversationReview")
	ck.False(len(acc) != 1 || acc[0].Status != "enqueued", "accepts = %+v, want one enqueued", acc)
	ck.Eq(child, acc[0].ConversationID, "accept echoes")
	job := <-c.reviewQ.jobs
	ck.Eq(conv, job.conversationID, "job.conversationID")
}

// Two spellings of one conversation -- its child id and its uuid --
// canonicalize to the same value, so the second spelling collides in the
// single-flight map: already_running, never a second job.
func TestConversationReviewTwoSpellingsCollideInFlight(t *testing.T) {
	ck := assert.NewAborting(t)
	conv := "00000000-0000-0000-0000-0000000000ee"
	child := "c_reviewchild2"
	c := reviewTestController(t, fakeReviewReads{
		ids:       []string{child, conv},
		canonical: []string{conv, conv},
	})
	acc, err := c.ConversationReview(context.Background(), insights.ScopeAll(), connectapi.ReviewRequest{
		ConversationIDs: []string{child, conv}, Stage: "detect",
	})
	ck.NoError(err, "ConversationReview")
	ck.Len(acc, 2, "accepts")
	if acc[0].ConversationID != child || acc[0].Status != "enqueued" {
		t.Fatalf("accept[0] = %+v, want %q enqueued", acc[0], child)
	}
	if acc[1].ConversationID != conv || acc[1].Status != "already_running" {
		t.Fatalf("accept[1] = %+v, want %q already_running", acc[1], conv)
	}
	ck.Len(c.reviewQ.jobs, 1, "queue holds %d jobs, want 1 (the canonical key collided)", len(c.reviewQ.jobs))
}

// A negative budget_usd is malformed, not "spend nothing": 0 is the
// no-ceiling value, so the negative must fold to 0 at the clamp point
// instead of landing on the job. The max-env logic then applies to the
// folded value as for any unrequested ceiling.
func TestConversationReviewNegativeBudgetIsNoCeiling(t *testing.T) {
	conv := "00000000-0000-0000-0000-0000000000ff"
	t.Run("without max env stays 0", func(t *testing.T) {
		ck := assert.NewAborting(t)
		c := reviewTestController(t, fakeReviewReads{ids: []string{conv}})
		acc, err := c.ConversationReview(context.Background(), insights.ScopeAll(), connectapi.ReviewRequest{
			ConversationIDs: []string{conv}, Stage: "detect",
			BudgetUSD: -0.5, HasBudgetUSD: true,
		})
		ck.NoError(err, "ConversationReview")
		ck.False(len(acc) != 1 || acc[0].Status != "enqueued", "accepts = %+v, want one enqueued", acc)
		if job := <-c.reviewQ.jobs; job.budgetUSD != 0 {
			t.Fatalf("job.budgetUSD = %v, want 0 (negative folded to no ceiling)", job.budgetUSD)
		}
	})
	t.Run("with max env takes the max", func(t *testing.T) {
		c := reviewTestController(t, fakeReviewReads{ids: []string{conv}})
		t.Setenv("RAFIKI_REVIEW_MAX_BUDGET_USD", "0.25")
		_, err := c.ConversationReview(context.Background(), insights.ScopeAll(), connectapi.ReviewRequest{
			ConversationIDs: []string{conv}, Stage: "detect",
			BudgetUSD: -0.5, HasBudgetUSD: true,
		})
		assert.NewAborting(t).NoError(err, "ConversationReview")
		if job := <-c.reviewQ.jobs; job.budgetUSD != 0.25 {
			t.Fatalf("job.budgetUSD = %v, want 0.25 (folded to 0, then the max)", job.budgetUSD)
		}
	})
}

// A mixed batch folds the out-of-scope id out of the response entirely —
// never a distinct status naming it (constraints: a scope miss reads exactly
// like not-found, and a status would leak that the id exists).
func TestConversationReviewDropsOutOfScopeIDSilently(t *testing.T) {
	ck := assert.NewAborting(t)
	inScope := "00000000-0000-0000-0000-000000000001"
	outScope := "00000000-0000-0000-0000-000000000002"
	c := reviewTestController(t, fakeReviewReads{ids: []string{inScope}})
	acc, err := c.ConversationReview(context.Background(), insights.ScopeAll(), connectapi.ReviewRequest{
		ConversationIDs: []string{outScope, inScope},
		Stage:           "detect",
	})
	ck.NoError(err, "ConversationReview")
	ck.Len(acc, 1, "accepts")
	if acc[0].ConversationID != inScope || acc[0].Status != "enqueued" {
		t.Fatalf("accept[0] = %+v, want %q enqueued", acc[0], inScope)
	}
}

// A model id that resolves nowhere fails the WHOLE request before anything
// is enqueued (design §6) — not a per-id status, and not a mid-run
// per-conversation error. The controller here has providers set (the queue's
// default registry) and an empty catalog: "openrouter/…" splits fine but
// resolves to no catalog entry.
func TestConversationReviewUnknownModelFailsWholeRequest(t *testing.T) {
	ck := assert.NewAborting(t)
	conv := "00000000-0000-0000-0000-0000000000bb"
	c := reviewTestController(t, fakeReviewReads{ids: []string{conv}})
	c.SetCatalog(seedTestCatalog(t, nil))
	acc, err := c.ConversationReview(context.Background(), insights.ScopeAll(), connectapi.ReviewRequest{
		ConversationIDs: []string{conv}, Stage: "detect",
		Model: "openrouter/definitely/not-a-model",
	})
	ck.Error(err, "ConversationReview accepted an unresolvable model; accepts = %+v", acc)
	ck.Empty(c.reviewQ.jobs, "a whole-request failure must enqueue nothing; queue holds %d", len(c.reviewQ.jobs))
}

// The positive control for reviewModelResolves. Real catalog keys are bare
// OpenRouter ids — "z-ai/glm-5.3-flash", "anthropic/claude-sonnet-5" — so
// the seeds use that shape, never a qualified "openrouter/<id>" key (a shape
// real catalogs never carry; seeding it once masked the resolver bug where
// the qualified request string was resolved against the catalog and always
// missed). Both spellings a caller can actually send are pinned: the
// qualified spelling (what ListModelRows/agent_models/the picker offer) and
// the bare Anthropic spelling (resolves against DefaultProvider inside
// Split, then OpenRouterModel maps it onto its "anthropic/" entry).
func TestConversationReviewKnownModelPassesValidation(t *testing.T) {
	conv := "00000000-0000-0000-0000-0000000000cc"
	catalog := func(t *testing.T) *routing.ModelCatalog {
		return seedTestCatalog(t, map[string]int{
			"z-ai/glm-5.3-flash":        200000,
			"anthropic/claude-sonnet-5": 200000,
		})
	}
	t.Run("catalogued id, qualified spelling", func(t *testing.T) {
		ck := assert.NewAborting(t)
		c := reviewTestController(t, fakeReviewReads{ids: []string{conv}})
		c.SetCatalog(catalog(t))
		acc, err := c.ConversationReview(context.Background(), insights.ScopeAll(), connectapi.ReviewRequest{
			ConversationIDs: []string{conv}, Stage: "detect",
			Model: "openrouter/z-ai/glm-5.3-flash",
		})
		ck.NoError(err, "ConversationReview")
		ck.False(len(acc) != 1 || acc[0].Status != "enqueued", "accepts = %+v, want one enqueued", acc)
	})
	t.Run("bare anthropic id", func(t *testing.T) {
		ck := assert.NewAborting(t)
		c := reviewTestController(t, fakeReviewReads{ids: []string{conv}})
		c.SetCatalog(catalog(t))
		acc, err := c.ConversationReview(context.Background(), insights.ScopeAll(), connectapi.ReviewRequest{
			ConversationIDs: []string{conv}, Stage: "detect",
			Model: "claude-sonnet-5",
		})
		ck.NoError(err, "ConversationReview")
		ck.False(len(acc) != 1 || acc[0].Status != "enqueued", "accepts = %+v, want one enqueued", acc)
	})
	t.Run("bare openrouter id is refused", func(t *testing.T) {
		// The addressing rule: a first segment that names no configured
		// provider is an error, never a fallthrough to DefaultProvider —
		// so the catalog key's own spelling cannot ride in unqualified.
		c := reviewTestController(t, fakeReviewReads{ids: []string{conv}})
		c.SetCatalog(catalog(t))
		_, err := c.ConversationReview(context.Background(), insights.ScopeAll(), connectapi.ReviewRequest{
			ConversationIDs: []string{conv}, Stage: "detect",
			Model: "z-ai/glm-5.3-flash",
		})
		assert.NewAborting(t).Error(err, "an unqualified openrouter id must fail the whole request")
	})
	t.Run("registry alias without a catalog", func(t *testing.T) {
		ck := assert.NewAborting(t)
		c := reviewTestController(t, fakeReviewReads{ids: []string{conv}})
		c.providers = mustParseProviders(t, `
default_provider = "anthropic"

[providers.anthropic]
kind = "anthropic"

[providers.vmlx]
kind = "anthropic"
base_url = "http://localhost:8005"

[providers.vmlx.models.qwen]
id = "models/Qwen3.8-27B"
context_window = 16384
`)
		acc, err := c.ConversationReview(context.Background(), insights.ScopeAll(), connectapi.ReviewRequest{
			ConversationIDs: []string{conv}, Stage: "detect",
			Model: "vmlx/qwen",
		})
		ck.NoError(err, "ConversationReview")
		ck.False(len(acc) != 1 || acc[0].Status != "enqueued", "accepts = %+v, want one enqueued", acc)
	})
}

// reviewLatestProviders is the registry reviewModelResolves' latest-name cases
// share: a provider per vendor kind, plus a second Anthropic-kind provider
// whose NAME is not "anthropic" (the picker spells a latest row after the
// operator's provider, not the vendor).
const reviewLatestProviders = `
default_provider = "anthropic"

[providers.anthropic]
kind = "anthropic"

[providers.gpt]
kind = "openai-responses"

[providers.work]
kind = "anthropic"
`

// reviewLatestCatalog seeds the models a latest name can pin to: one concrete
// OpenAI id, two concrete Anthropic ids ("opus", a family the old hardcoded
// alias table knew, and "vela", one only the catalog knows), the alias rows
// that ADVERTISE a tier, and a "nova" alias with no model behind it.
func reviewLatestCatalog(t *testing.T) *routing.ModelCatalog {
	t.Helper()
	return seedTestCatalog(t, map[string]int{
		"openai/gpt-6.1-terra":          400000,
		"~openai/gpt-terra-latest":      0, // advertises the terra tier
		"~openai/gpt-nova-latest":       0, // advertises nova with nothing behind it
		"anthropic/claude-opus-4.8":     200000,
		"anthropic/claude-vela-2":       200000,
		"~anthropic/claude-vela-latest": 0, // advertises the vela tier
	})
}

// A "<name>-latest" row is exactly what the listing offers, so the review
// admission check must resolve it the way the conversation client does: pin the
// request to the concrete model it means, then ask the catalog about THAT.
// Asking for the latest spelling always missed — no catalog carries
// "<provider>/gpt-terra-latest", a Responses-kind provider's model lives at
// "openai/<local>" while the request names the operator's provider, and a tier
// the catalog newly advertises is not in the old hardcoded family table — which
// refused the latest rows the picker offered.
func TestReviewModelResolvesProviderLatest(t *testing.T) {
	for _, tt := range []struct {
		name, model string
		want        bool
	}{
		// The Responses-kind mapping: the pinned id is the operator's own
		// "gpt/gpt-6.1-terra", and only CatalogModelID turns that into the
		// catalog's "openai/gpt-6.1-terra".
		{"a Responses-kind provider's gpt tier pins and resolves", "gpt/gpt-terra-latest", true},
		// A tier beyond the old hardcoded family table, reached through a
		// provider whose name is not "anthropic" — the catalog decides.
		{"an Anthropic-kind provider's catalog-only tier pins and resolves", "work/vela-latest", true},
		// The long-standing families, through a non-"anthropic" provider name
		// and through the native one (which resolves on the first try, since
		// the pinned id is already "anthropic/<native-id>").
		{"an Anthropic-kind provider's opus tier pins and resolves", "work/opus-latest", true},
		{"the native anthropic provider's opus tier pins and resolves", "anthropic/opus-latest", true},
		// An advertised tier is not a model: nothing resolves, so the request is
		// refused here exactly as a spawn would refuse it.
		{"an advertised tier with no model stays refused", "gpt/gpt-nova-latest", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			c := reviewTestController(t, fakeReviewReads{})
			c.providers = mustParseProviders(t, reviewLatestProviders)
			c.SetCatalog(reviewLatestCatalog(t))
			ck.Eq(tt.want, c.reviewModelResolves(tt.model),
				"reviewModelResolves(%q) =", tt.model)
		})
	}
}

// TestReviewAcceptancePathsMatchTheVerifyPattern exists because the plan's
// verify command selects with -run TestReview, an unanchored substring
// match, and the four acceptance-path tests above carry pinned
// TestConversationReview* names the pattern does not match. It runs the same
// bodies so the pinned verify exercises them anyway; under a full -run .
// suite each body then runs twice (here and under its pinned name), which is
// inert — the bodies build fresh controllers and t.Setenv scopes env to the
// caller. Without this shim the clamp, scope-fold and model fast-fail paths
// ship with a verify command that never runs their tests.
func TestReviewAcceptancePathsMatchTheVerifyPattern(t *testing.T) {
	t.Run("clamps budget to max env", TestConversationReviewClampsBudgetToMaxEnv)
	t.Run("drops out-of-scope ids silently", TestConversationReviewDropsOutOfScopeIDSilently)
	t.Run("unknown model fails whole request", TestConversationReviewUnknownModelFailsWholeRequest)
	t.Run("known model passes validation", TestConversationReviewKnownModelPassesValidation)
}

// blockingKeyStore adds the provider-key store's Block operation to the fake
// used by the provider-key tests.
type blockingKeyStore struct {
	*fakeProviderKeyStore
	blocks []providerkeys.Ref
	until  []time.Time
}

func (b *blockingKeyStore) Block(_ context.Context, ref providerkeys.Ref, _ string, until time.Time) error {
	b.blocks = append(b.blocks, ref)
	b.until = append(b.until, until)
	return nil
}

func TestReviewBlockKeyFailureRecordsTheEffectiveKey(t *testing.T) {
	c := assert.NewAborting(t)
	base := newFakeProviderKeyStore()
	store := &blockingKeyStore{fakeProviderKeyStore: base}
	keys := newProviderKeys(store, func() *providers.Set { return providers.Default() })
	q := newReviewQueue(nil, providers.Default(), nil, nil)
	q.keys = keys
	sel := providerkeys.Selection{"openrouter": "acme"}

	cause := &llm.KeyUnavailableError{Provider: "openrouter", Err: &providerkeys.MissingError{Provider: "openrouter", Name: "acme"}}
	q.blockKeyFailure(context.Background(), "owner-1", sel, cause, "")
	c.Require().Len(store.blocks, 1, "one block recorded")
	c.Eq("owner-1", store.blocks[0].Owner, "blocked owner")
	c.Eq("openrouter", store.blocks[0].Provider, "blocked provider")
	c.Eq("acme", store.blocks[0].Name, "blocked key name")

	// An upstream 401 names no provider; with one resolved provider in the
	// selection it blocks that provider's effective key.
	q.blockKeyFailure(context.Background(), "owner-1", sel, &msg.APIError{Status: 401}, "openrouter")
	c.Require().Len(store.blocks, 2, "upstream 401 blocks too")
	c.Eq("openrouter", store.blocks[1].Provider, "401 provider")
	c.Eq("acme", store.blocks[1].Name, "401 key name")

	// A non-key failure records nothing.
	q.blockKeyFailure(context.Background(), "owner-1", sel, errors.New("transport down"), "")
	c.Len(store.blocks, 2, "a non-key failure records no block")

	// A transient store error wrapped in KeyUnavailableError is not definitive.
	q.blockKeyFailure(context.Background(), "owner-1", sel,
		&llm.KeyUnavailableError{Provider: "openrouter", Err: errors.New("database blip")}, "")
	c.Len(store.blocks, 2, "a transient KeyUnavailableError records no block")
}

func TestReviewBackgroundAnalyzeContextResolvesSelection(t *testing.T) {
	c := assert.NewAborting(t)
	pool := scratchPool(t)
	ctx := context.Background()
	var owner string
	c.Require().NoError(pool.QueryRow(ctx,
		`INSERT INTO conversations.users (username, token_sha256) VALUES ('review-owner', 'tok') RETURNING id::text`).Scan(&owner), "insert user")
	insertConv := func(keysJSON string) string {
		t.Helper()
		var id string
		var err error
		if keysJSON == "" {
			err = pool.QueryRow(ctx,
				`INSERT INTO conversations.conversation (owner_user_id, origin_entrypoint, driven_by)
				 VALUES ($1::uuid, 'test', 'server') RETURNING id::text`, owner).Scan(&id)
		} else {
			err = pool.QueryRow(ctx,
				`INSERT INTO conversations.conversation (owner_user_id, origin_entrypoint, driven_by, provider_keys)
				 VALUES ($1::uuid, 'test', 'server', $2::jsonb) RETURNING id::text`, owner, keysJSON).Scan(&id)
		}
		c.Require().NoError(err, "insert conversation")
		return id
	}

	store := newFakeProviderKeyStore()
	store.add(owner, "anthropic", "acme", "sk-or-v1-1234567890", true)
	store.add(owner, "anthropic", "personal", "sk-or-v1-0987654321", false)
	keys := newProviderKeys(store, func() *providers.Set { return providerKeyTestSet("http://127.0.0.1:0") })
	q := newReviewQueue(pool, providerKeyTestSet("http://127.0.0.1:0"), nil, nil)
	q.keys = keys

	named := insertConv(`{"anthropic":"personal"}`)
	runCtx, gotOwner, sel, skip, err := q.backgroundAnalyzeContext(ctx, named, "anthropic")
	c.Require().NoError(err, "backgroundAnalyzeContext")
	c.False(skip, "named conversation runs")
	c.Eq(owner, gotOwner, "owner")
	c.Eq("personal", sel["anthropic"], "named key resolved")
	ctxOwner, ctxSel, ok := providerkeys.SelectionFrom(runCtx)
	c.True(ok, "context carries a selection")
	c.Eq(owner, ctxOwner, "context owner")
	c.Eq("personal", ctxSel["anthropic"], "context key name")

	empty := insertConv(`{}`)
	_, _, sel, skip, err = q.backgroundAnalyzeContext(ctx, empty, "anthropic")
	c.Require().NoError(err, "backgroundAnalyzeContext empty map")
	c.False(skip, "empty map runs")
	c.Eq("acme", sel["anthropic"], "an empty map resolves the owner's default key")

	legacy := insertConv("")
	_, _, sel, skip, err = q.backgroundAnalyzeContext(ctx, legacy, "anthropic")
	c.Require().NoError(err, "backgroundAnalyzeContext legacy NULL")
	c.False(skip, "legacy null runs")
	c.Eq("central", sel["anthropic"], "a legacy SQL NULL conversation with no child is central only")

	ownerless := insertConv("")
	if _, err := pool.Exec(ctx, `UPDATE conversations.conversation SET owner_user_id = NULL WHERE id = $1::uuid`, ownerless); err != nil {
		t.Fatalf("clear owner: %v", err)
	}
	_, gotOwner, sel, skip, err = q.backgroundAnalyzeContext(ctx, ownerless, "anthropic")
	c.Require().NoError(err, "backgroundAnalyzeContext ownerless")
	c.False(skip, "ownerless runs")
	c.Eq("", gotOwner, "ownerless")
	c.Eq("central", sel["anthropic"], "ownerless work uses central")
}

func writeReviewAnalyzerDir(t *testing.T, model string) {
	t.Helper()
	dir := t.TempDir()
	content := "default:\n  detector_model: " + model + "\n"
	assert.NewAborting(t).NoError(os.WriteFile(filepath.Join(dir, "profiles.yaml"), []byte(content), 0o644), "write profiles.yaml")
	t.Setenv("RAFIKI_ANALYZER_DIR", dir)
}

func reviewBlockRowCount(t *testing.T, pool *pgxpool.Pool, owner, provider, name string) int {
	t.Helper()
	var n int
	assert.NewAborting(t).NoError(pool.QueryRow(context.Background(),
		`SELECT count(*) FROM conversations.provider_key_block
		  WHERE owner_user_id = $1::uuid AND provider = $2 AND name = $3 AND blocked_until > now()`,
		owner, provider, name).Scan(&n), "read block row")
	return n
}

// TestReviewJobUsesConversationKeyAndBlocksOnRefusal is the review key-wiring
// test: a review job against a fake upstream must carry the conversation's key
// and record a block row when the upstream refuses it. It also wires q.keys
// through startRecall so dropping that wiring fails the test.
func TestReviewJobUsesConversationKeyAndBlocksOnRefusal(t *testing.T) {
	c := assert.NewAborting(t)
	pool := scratchPool(t)
	ctx := context.Background()
	owner := insertRecallUser(t, pool, "review-wiring-owner")
	box, err := secretbox.New(bytes.Repeat([]byte{6}, 32))
	c.NoError(err, "secretbox.New")
	keyStore := providerkeysdb.New(pool, box)
	_, err = keyStore.Put(ctx, owner, "anthropic", "acme", "sk-user-acme-123456", true)
	c.Require().NoError(err, "Put acme")
	t.Setenv("PK_TEST_ANTHROPIC", "sk-central-123456")

	conv := insertRecallConversation(t, pool, owner, "", `{"anthropic":"acme"}`, false)
	insertRecallMessage(t, pool, conv, "hello there")
	var auths []string
	hits := 0
	srv := backgroundAnthropicServer(t, http.StatusUnauthorized, &auths, &hits)
	set := providerKeyTestSet(srv.URL)
	keys := newProviderKeys(keyStore, func() *providers.Set { return set })
	writeReviewAnalyzerDir(t, "anthropic/m-test")
	q := newReviewQueue(pool, set, nil, nil)
	ctrl := &Controller{keys: keys, reviewQ: q}
	startCtx, cancel := context.WithCancel(ctx)
	startRecall(startCtx, ctrl, pool, set, nil, discardLogger())
	c.True(q.currentKeys() == keys, "startRecall wires the provider-key resolver into the review queue")
	cancel()
	ctrl.recallWg.Wait()

	q.runJob(ctx, reviewJob{conversationID: conv, stage: "detect", minTurns: 0, force: true})
	c.Require().True(hits > 0, "the analyze run contacted the fake upstream")
	c.Require().NotEmpty(auths, "the upstream saw a credential")
	c.Eq("sk-user-acme-123456", auths[0], "the review request carries the conversation's key")
	c.Eq(1, reviewBlockRowCount(t, pool, owner, "anthropic", "acme"), "a refusal records the block row")
	var reason string
	c.Require().NoError(pool.QueryRow(ctx, `SELECT reason FROM conversations.provider_key_block
		WHERE owner_user_id = $1::uuid AND provider = 'anthropic' AND name = 'acme'`, owner).Scan(&reason), "read reason")
	c.Eq("upstream refused with HTTP 401", reason, "the block reason carries only the status, never the upstream body")
}

func TestReviewSkipsBackgroundOffAndBlockedKey(t *testing.T) {
	for _, tc := range []struct {
		name  string
		off   bool
		keys  string
		block bool
	}{
		{"background off", true, `{"anthropic":"acme"}`, false},
		{"blocked named key", false, `{"anthropic":"acme"}`, true},
		{"blocked owner default", false, `{}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			pool := scratchPool(t)
			ctx := context.Background()
			owner := insertRecallUser(t, pool, "review-skip-owner-"+strings.ReplaceAll(tc.name, " ", "-"))
			if tc.off {
				_, err := pool.Exec(ctx, `UPDATE conversations.users SET background_llm = false WHERE id = $1::uuid`, owner)
				c.NoError(err, "background off")
			}
			box, err := secretbox.New(bytes.Repeat([]byte{7}, 32))
			c.NoError(err, "secretbox.New")
			keyStore := providerkeysdb.New(pool, box)
			_, err = keyStore.Put(ctx, owner, "anthropic", "acme", "sk-user-acme-123456", true)
			c.Require().NoError(err, "Put acme")
			_, err = keyStore.Put(ctx, owner, "anthropic", "personal", "sk-user-personal-123456", true)
			c.Require().NoError(err, "Put personal default")
			blockName := "acme"
			if tc.keys == `{}` {
				blockName = "personal"
			}
			if tc.block {
				if _, err := pool.Exec(ctx, `INSERT INTO conversations.provider_key_block
					(owner_user_id, provider, name, reason, blocked_until)
					VALUES ($1::uuid, 'anthropic', $2, 'test', now() + interval '1 hour')`, owner, blockName); err != nil {
					t.Fatalf("insert block: %v", err)
				}
			}
			conv := insertRecallConversation(t, pool, owner, "", tc.keys, false)
			insertRecallMessage(t, pool, conv, "hello")
			var auths []string
			hits := 0
			srv := backgroundAnthropicServer(t, http.StatusOK, &auths, &hits)
			set := providerKeyTestSet(srv.URL)
			keys := newProviderKeys(keyStore, func() *providers.Set { return set })
			writeReviewAnalyzerDir(t, "anthropic/m-test")
			q := newReviewQueue(pool, set, nil, nil)
			q.keys = keys
			q.runJob(ctx, reviewJob{conversationID: conv, stage: "detect", minTurns: 0, force: true})
			c.Eq(0, hits, "a skipped job sends no request")
			var analyses int
			c.Require().NoError(pool.QueryRow(ctx, `SELECT count(*) FROM conversations.conversation_analysis
				WHERE conversation_id = $1::uuid`, conv).Scan(&analyses), "count analyses")
			c.Eq(0, analyses, "a skipped job writes no analysis row")
		})
	}
}

func TestReviewBlocksFallbackProviderThatRefused(t *testing.T) {
	c := assert.NewAborting(t)
	pool := scratchPool(t)
	ctx := context.Background()
	owner := insertRecallUser(t, pool, "review-fallback-owner")
	var aAuths, bAuths []string
	aHits, bHits := 0, 0
	srvA := backgroundAnthropicServer(t, http.StatusInternalServerError, &aAuths, &aHits)
	srvB := backgroundAnthropicServer(t, http.StatusUnauthorized, &bAuths, &bHits)
	set := summaryFallbackProvider(srvA.URL, srvB.URL)
	t.Setenv("PK_A_CENTRAL", "sk-a-central")
	t.Setenv("PK_B_CENTRAL", "sk-b-central")
	box, err := secretbox.New(bytes.Repeat([]byte{8}, 32))
	c.NoError(err, "secretbox.New")
	keyStore := providerkeysdb.New(pool, box)
	keys := newProviderKeys(keyStore, func() *providers.Set { return set })
	conv := insertRecallConversation(t, pool, owner, "", `{"a":"central","b":"central"}`, false)
	insertRecallMessage(t, pool, conv, "hello")
	writeReviewAnalyzerDir(t, "a/m-test")
	q := newReviewQueue(pool, set, nil, nil)
	q.keys = keys
	q.runJob(ctx, reviewJob{conversationID: conv, stage: "detect", minTurns: 0, force: true})
	c.Require().True(aHits > 0, "primary contacted")
	c.Require().True(bHits > 0, "central-to-central failover contacted the fallback")
	c.Eq(1, reviewBlockRowCount(t, pool, owner, "b", "central"), "the fallback provider's central key is blocked, not the primary's")
	c.Eq(0, reviewBlockRowCount(t, pool, owner, "a", "central"), "the healthy primary is not blocked")
}

func TestReviewKeyRefUsesRecordedProviderNotDetector(t *testing.T) {
	c := assert.NewAborting(t)
	base := newFakeProviderKeyStore()
	store := &blockingKeyStore{fakeProviderKeyStore: base}
	keys := newProviderKeys(store, func() *providers.Set { return providers.Default() })
	q := newReviewQueue(nil, providers.Default(), nil, nil)
	q.keys = keys
	sel := providerkeys.Selection{"detector": "central", "rank": "central"}
	q.blockKeyFailure(context.Background(), "owner-1", sel, &msg.APIError{Status: 401}, "rank")
	c.Require().Len(store.blocks, 1, "one block")
	c.Eq("rank", store.blocks[0].Provider, "the provider that actually refused")
	c.Eq("central", store.blocks[0].Name, "its effective key")
}

func reviewBlocksForOwner(t *testing.T, pool *pgxpool.Pool, owner string) ([]string, []string, []time.Time) {
	t.Helper()
	rows, err := pool.Query(context.Background(), `SELECT provider, name, blocked_until
		FROM conversations.provider_key_block WHERE owner_user_id = $1::uuid AND blocked_until > now()
		ORDER BY provider, name`, owner)
	assert.NewAborting(t).NoError(err, "read blocks")
	defer rows.Close()
	var providersOut, names []string
	var untils []time.Time
	for rows.Next() {
		var p, n string
		var u time.Time
		assert.NewAborting(t).NoError(rows.Scan(&p, &n, &u), "scan block")
		providersOut = append(providersOut, p)
		names = append(names, n)
		untils = append(untils, u)
	}
	assert.NewAborting(t).NoError(rows.Err(), "blocks rows")
	return providersOut, names, untils
}

func TestReviewRecorderSkippedFallbackDoesNotOverwritePrimary(t *testing.T) {
	c := assert.NewAborting(t)
	rec := &reviewJobRecorder{}
	rec.record("a", &msg.APIError{Status: 402})
	rec.record("b", &llm.KeyUnavailableError{Provider: "b", Err: &providerkeys.MissingError{Provider: "b"}})
	p, err := rec.last()
	c.Eq("a", p, "a skipped fallback key error keeps the primary provider")
	var apiErr *msg.APIError
	c.True(errors.As(err, &apiErr) && apiErr.Status == 402, "keeps the primary's 402 error, got %v", err)

	rec2 := &reviewJobRecorder{}
	rec2.record("a", &msg.APIError{Status: 500})
	rec2.record("b", &llm.KeyUnavailableError{Provider: "b", Err: &providerkeys.MissingError{Provider: "b"}})
	p, err = rec2.last()
	c.Eq("a", p, "a skipped fallback keeps the primary 500")
	c.True(errors.As(err, &apiErr) && apiErr.Status == 500, "primary 500 kept, got %v", err)

	// A real fallback refusal does replace the primary's earlier error.
	rec3 := &reviewJobRecorder{}
	rec3.record("a", &msg.APIError{Status: 500})
	rec3.record("b", &msg.APIError{Status: 401})
	p, err = rec3.last()
	c.Eq("b", p, "an actual fallback refusal is the failing provider")
	c.True(errors.As(err, &apiErr) && apiErr.Status == 401, "fallback 401 kept, got %v", err)
}

func TestReviewNamedPrimaryNeverFailsOverAndBlocksThePrimary(t *testing.T) {
	maps := []struct {
		name string
		keys string
	}{
		{"both named", `{"a":"acme","b":"bkey"}`},
		{"named primary central fallback", `{"a":"acme","b":"central"}`},
		{"named primary only", `{"a":"acme"}`},
	}
	for _, m := range maps {
		for _, failure := range []string{"402", "500"} {
			t.Run(m.name+"/"+failure, func(t *testing.T) {
				c := assert.NewAborting(t)
				pool := scratchPool(t)
				ctx := context.Background()
				owner := insertRecallUser(t, pool, "review-named-owner-"+strings.ReplaceAll(m.name, " ", "-")+"-"+failure)
				box, err := secretbox.New(bytes.Repeat([]byte{2}, 32))
				c.NoError(err, "secretbox.New")
				keyStore := providerkeysdb.New(pool, box)
				_, err = keyStore.Put(ctx, owner, "a", "acme", "sk-a-acme", true)
				c.Require().NoError(err, "Put a/acme")
				_, err = keyStore.Put(ctx, owner, "b", "bkey", "sk-b-key", true)
				c.Require().NoError(err, "Put b/bkey")
				t.Setenv("PK_A_CENTRAL", "sk-a-central")
				t.Setenv("PK_B_CENTRAL", "sk-b-central")
				aStatus := http.StatusPaymentRequired
				if failure == "500" {
					aStatus = http.StatusInternalServerError
				}
				var aAuths, bAuths []string
				aHits, bHits := 0, 0
				srvA := backgroundAnthropicServer(t, aStatus, &aAuths, &aHits)
				srvB := backgroundAnthropicServer(t, http.StatusUnauthorized, &bAuths, &bHits)
				set := summaryFallbackProvider(srvA.URL, srvB.URL)
				keys := newProviderKeys(keyStore, func() *providers.Set { return set })
				writeReviewAnalyzerDir(t, "a/m-test")
				conv := insertRecallConversation(t, pool, owner, "", m.keys, false)
				insertRecallMessage(t, pool, conv, "hello")
				q := newReviewQueue(pool, set, nil, nil)
				q.keys = keys
				q.runJob(ctx, reviewJob{conversationID: conv, stage: "detect", minTurns: 0, force: true})
				c.Eq(1, aHits, "primary contacted once")
				c.Eq(0, bHits, "a named primary has no fallback")
				bp, bn, _ := reviewBlocksForOwner(t, pool, owner)
				if failure == "402" {
					c.EqDeep([]string{"a"}, bp, "only the primary provider is blocked")
					c.EqDeep([]string{"acme"}, bn, "the primary's named key is blocked")
				} else {
					c.Len(bp, 0, "a 500 counts as a failure, not a key block on either provider")
				}
			})
		}
	}
}

func TestReviewNamedPrimaryOpenBreakerBlocksFiveMinutes(t *testing.T) {
	c := assert.NewAborting(t)
	pool := scratchPool(t)
	ctx := context.Background()
	owner := insertRecallUser(t, pool, "review-breaker-owner")
	box, err := secretbox.New(bytes.Repeat([]byte{3}, 32))
	c.NoError(err, "secretbox.New")
	keyStore := providerkeysdb.New(pool, box)
	_, err = keyStore.Put(ctx, owner, "a", "acme", "sk-a-acme", true)
	c.Require().NoError(err, "Put a/acme")
	t.Setenv("PK_A_CENTRAL", "sk-a-central")
	t.Setenv("PK_B_CENTRAL", "sk-b-central")
	var aAuths, bAuths []string
	aHits, bHits := 0, 0
	srvA := backgroundAnthropicServer(t, http.StatusOK, &aAuths, &aHits)
	srvB := backgroundAnthropicServer(t, http.StatusOK, &bAuths, &bHits)
	set := summaryFallbackProvider(srvA.URL, srvB.URL)
	keys := newProviderKeys(keyStore, func() *providers.Set { return set })
	writeReviewAnalyzerDir(t, "a/m-test")
	conv := insertRecallConversation(t, pool, owner, "", `{"a":"acme"}`, false)
	insertRecallMessage(t, pool, conv, "hello")
	q := newReviewQueue(pool, set, nil, nil)
	q.keys = keys
	q.breakerSet().For("a", backgroundKeyID(owner, "a", "acme")).RecordResult(time.Now(), true)
	before := time.Now()
	q.runJob(ctx, reviewJob{conversationID: conv, stage: "detect", minTurns: 0, force: true})
	c.Eq(0, aHits, "an open breaker sends nothing to the primary")
	c.Eq(0, bHits, "a named primary sends nothing to a fallback")
	bp, bn, untils := reviewBlocksForOwner(t, pool, owner)
	c.EqDeep([]string{"a"}, bp, "the primary provider is blocked")
	c.EqDeep([]string{"acme"}, bn, "its named key is blocked")
	c.Require().Len(untils, 1, "one block")
	c.True(untils[0].After(before.Add(4*time.Minute)) && untils[0].Before(before.Add(6*time.Minute)),
		"open breaker blocks for five minutes, until %v", untils[0])
}

func TestReviewCentralPrimaryFallbackNamedNeverFailsOver(t *testing.T) {
	c := assert.NewAborting(t)
	pool := scratchPool(t)
	ctx := context.Background()
	owner := insertRecallUser(t, pool, "review-central-named-fallback")
	box, err := secretbox.New(bytes.Repeat([]byte{4}, 32))
	c.NoError(err, "secretbox.New")
	keyStore := providerkeysdb.New(pool, box)
	_, err = keyStore.Put(ctx, owner, "b", "bkey", "sk-b-key", true)
	c.Require().NoError(err, "Put b/bkey")
	t.Setenv("PK_A_CENTRAL", "sk-a-central")
	t.Setenv("PK_B_CENTRAL", "sk-b-central")
	var aAuths, bAuths []string
	aHits, bHits := 0, 0
	srvA := backgroundAnthropicServer(t, http.StatusInternalServerError, &aAuths, &aHits)
	srvB := backgroundAnthropicServer(t, http.StatusOK, &bAuths, &bHits)
	set := summaryFallbackProvider(srvA.URL, srvB.URL)
	keys := newProviderKeys(keyStore, func() *providers.Set { return set })
	writeReviewAnalyzerDir(t, "a/m-test")
	conv := insertRecallConversation(t, pool, owner, "", `{"a":"central","b":"bkey"}`, false)
	insertRecallMessage(t, pool, conv, "hello")
	q := newReviewQueue(pool, set, nil, nil)
	q.keys = keys
	q.runJob(ctx, reviewJob{conversationID: conv, stage: "detect", minTurns: 0, force: true})
	c.Eq(1, aHits, "primary contacted")
	c.Eq(0, bHits, "a named fallback never runs from a central primary")
	bp, _, _ := reviewBlocksForOwner(t, pool, owner)
	c.Len(bp, 0, "no provider is blocked for a 500")
}

func TestReviewNamedPrimaryStripsKeylessFallback(t *testing.T) {
	c := assert.NewAborting(t)
	pool := scratchPool(t)
	ctx := context.Background()
	owner := insertRecallUser(t, pool, "review-keyless-fallback")
	box, err := secretbox.New(bytes.Repeat([]byte{5}, 32))
	c.NoError(err, "secretbox.New")
	keyStore := providerkeysdb.New(pool, box)
	_, err = keyStore.Put(ctx, owner, "a", "acme", "sk-a-acme", true)
	c.Require().NoError(err, "Put a/acme")
	t.Setenv("PK_A_CENTRAL", "sk-a-central")
	var aAuths, lAuths []string
	aHits, lHits := 0, 0
	srvA := backgroundAnthropicServer(t, http.StatusPaymentRequired, &aAuths, &aHits)
	srvLocal := backgroundAnthropicServer(t, http.StatusOK, &lAuths, &lHits)
	set := &providers.Set{
		DefaultProvider: "a",
		Providers: map[string]providers.Provider{
			"a":     {Name: "a", Kind: providers.KindAnthropic, BaseURL: srvA.URL, APIKeyEnv: "PK_A_CENTRAL", Fallback: []string{"local"}},
			"local": {Name: "local", Kind: providers.KindAnthropic, BaseURL: srvLocal.URL},
		},
	}
	keys := newProviderKeys(keyStore, func() *providers.Set { return set })
	plan, err := qPlan(t, pool, set, keys, owner, `{"a":"acme"}`, "a", nil)
	c.Require().NoError(err, "backgroundPlan")
	if p, ok := plan.prov.Get("a"); ok {
		c.Len(p.Fallback, 0, "a named primary keeps no fallback chain, including keyless fallbacks")
	}
	writeReviewAnalyzerDir(t, "a/m-test")
	conv := insertRecallConversation(t, pool, owner, "", `{"a":"acme"}`, false)
	insertRecallMessage(t, pool, conv, "hello")
	q := newReviewQueue(pool, set, nil, nil)
	q.keys = keys
	q.runJob(ctx, reviewJob{conversationID: conv, stage: "detect", minTurns: 0, force: true})
	c.Eq(1, aHits, "primary contacted")
	c.Eq(0, lHits, "the keyless fallback never receives a central credential from a named primary")
	bp, bn, _ := reviewBlocksForOwner(t, pool, owner)
	c.EqDeep([]string{"a"}, bp, "the named provider is blocked")
	c.EqDeep([]string{"acme"}, bn, "its named key is blocked")
}

// qPlan is a small helper to build a background plan over an inserted
// conversation for selection assertions.
func qPlan(t *testing.T, pool *pgxpool.Pool, set *providers.Set, keys *providerKeys, owner, keysJSON, primary string, extra []string) (reviewBackgroundPlan, error) {
	t.Helper()
	conv := insertRecallConversation(t, pool, owner, "", keysJSON, false)
	q := newReviewQueue(pool, set, nil, nil)
	q.keys = keys
	return q.backgroundPlan(context.Background(), conv, primary, extra)
}

func TestReviewBackgroundPlanKeepsEveryModelProviderKey(t *testing.T) {
	cases := []struct {
		name          string
		keys          string
		wantA         string
		wantB         string
		wantAFallback int
	}{
		{"detector named rank named", `{"a":"acme","b":"bkey"}`, "acme", "bkey", 0},
		{"detector named rank central", `{"a":"acme","b":"central"}`, "acme", "central", 0},
		{"detector central rank named", `{"a":"central","b":"bkey"}`, "central", "bkey", 0},
		{"detector central rank central", `{"a":"central","b":"central"}`, "central", "central", 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			pool := scratchPool(t)
			owner := insertRecallUser(t, pool, "review-plan-owner-"+strings.ReplaceAll(tc.name, " ", "-"))
			box, err := secretbox.New(bytes.Repeat([]byte{6}, 32))
			c.NoError(err, "secretbox.New")
			keyStore := providerkeysdb.New(pool, box)
			_, err = keyStore.Put(context.Background(), owner, "a", "acme", "sk-a-acme", true)
			c.Require().NoError(err, "Put a/acme")
			_, err = keyStore.Put(context.Background(), owner, "b", "bkey", "sk-b-key", true)
			c.Require().NoError(err, "Put b/bkey")
			t.Setenv("PK_A_CENTRAL", "sk-a-central")
			t.Setenv("PK_B_CENTRAL", "sk-b-central")
			set := summaryFallbackProvider("http://127.0.0.1:1", "http://127.0.0.1:1")
			keys := newProviderKeys(keyStore, func() *providers.Set { return set })
			plan, err := qPlan(t, pool, set, keys, owner, tc.keys, "a", []string{"b"})
			c.Require().NoError(err, "backgroundPlan")
			c.Eq(tc.wantA, plan.sel["a"], "detector provider selection")
			c.Eq(tc.wantB, plan.sel["b"], "rank provider selection")
			if p, ok := plan.prov.Get("a"); ok {
				c.Len(p.Fallback, tc.wantAFallback, "detector fallback chain")
			}
			q := newReviewQueue(pool, set, nil, nil)
			q.keys = keys
			q.blockKeyFailure(context.Background(), owner, plan.sel, &msg.APIError{Status: 401}, "b")
			bp, bn, _ := reviewBlocksForOwner(t, pool, owner)
			c.EqDeep([]string{"b"}, bp, "a rank-stage refusal blocks the rank provider, not detector")
			c.EqDeep([]string{tc.wantB}, bn, "the rank provider's own selected key")
		})
	}
}
