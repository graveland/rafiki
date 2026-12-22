// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/insights"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/providerkeys"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/routing"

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
	client, err := q.client()
	c.Require().NoError(err, "the review queue built no client")
	c.Require().True(client.Catalog() == cat, "the queue's client does not share the queue's catalog")

	// The real worker builds its options from this queue; the only substitution
	// is the client, which q.client() just built the way runJob builds it.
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
	store.add(owner, "openrouter", "acme", "sk-or-v1-1234567890", true)
	store.add(owner, "openrouter", "personal", "sk-or-v1-0987654321", false)
	keys := newProviderKeys(store, func() *providers.Set { return providers.Default() })
	q := newReviewQueue(pool, providers.Default(), nil, nil)
	q.keys = keys

	named := insertConv(`{"openrouter":"personal"}`)
	runCtx, gotOwner, sel, err := q.backgroundAnalyzeContext(ctx, named)
	c.Require().NoError(err, "backgroundAnalyzeContext")
	c.Eq(owner, gotOwner, "owner")
	c.Eq("personal", sel["openrouter"], "named key resolved")
	ctxOwner, ctxSel, ok := providerkeys.SelectionFrom(runCtx)
	c.True(ok, "context carries a selection")
	c.Eq(owner, ctxOwner, "context owner")
	c.Eq("personal", ctxSel["openrouter"], "context key name")

	unnamed := insertConv("")
	_, _, sel, err = q.backgroundAnalyzeContext(ctx, unnamed)
	c.Require().NoError(err, "backgroundAnalyzeContext default")
	c.Eq("acme", sel["openrouter"], "owner's default key when the conversation names none")

	ownerless := insertConv("")
	if _, err := pool.Exec(ctx, `UPDATE conversations.conversation SET owner_user_id = NULL WHERE id = $1::uuid`, ownerless); err != nil {
		t.Fatalf("clear owner: %v", err)
	}
	_, gotOwner, sel, err = q.backgroundAnalyzeContext(ctx, ownerless)
	c.Require().NoError(err, "backgroundAnalyzeContext ownerless")
	c.Eq("", gotOwner, "ownerless")
	c.Eq("central", sel["openrouter"], "ownerless work uses central")
}
