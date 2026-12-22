// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/agentcli"
	"go.graveland.dev/rafiki/pkg/agentcli/local"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/providerkeys"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/recalldb"
	"go.graveland.dev/rafiki/pkg/routing"
)

// reviewQueue is the daemon's bounded, per-conversation review-job queue.
// One item per conversation_id, never per request (design §4: a batch is N
// independent calls). capacity 8, drop-with-QUEUE_FULL beyond that.
//
// Everything on it is constructed once at startup and read-only after: pool,
// prov, catalog and convs are set by newReviewQueue and never mutated. Only
// jobs, inFlight and the lazy LLM client below carry mutable state.
type reviewQueue struct {
	pool    *pgxpool.Pool
	prov    *providers.Set
	catalog *routing.ModelCatalog
	convs   *conv.Store
	// llmErrors counts the review worker's failed upstream calls; nil counts
	// nothing. Set before the worker's first call builds the client.
	llmErrors llm.ErrorObserver
	// keys resolves the background selection's provider keys for this worker's
	// LLM client; nil (a queue built apart from the daemon) falls back to the
	// provider's environment key.
	keys *providerKeys

	jobs     chan reviewJob
	mu       sync.Mutex
	inFlight map[string]bool // conversation_id -> true while queued or running

	// llmOnce/llmClient build the worker's LLM client on the first job that
	// needs one, not at startup: a daemon whose providers.toml carries no
	// usable credentials still serves every read verb, and an analyze run is
	// the only thing that would notice. Cached for the daemon's lifetime —
	// one client shares the catalog the proxy face warms.
	llmOnce   sync.Once
	llmClient *llm.Client
	llmErr    error

	// breakers is shared by every review LLM client built for a job, so the
	// breaker state for one (provider, key id) survives per-job provider-set
	// filtering. Guarded by mu.
	breakers *routing.BreakerSet
}

// reviewQueueCapacity bounds the queue. 8 is generous for the design's cost
// profile (§8: cents per conversation) — a full queue means the operator's
// operator ceiling (RAFIKI_REVIEW_MAX_BUDGET_USD) or single-flight is doing
// its job, and callers learn QUEUE_FULL rather than piling up unbounded work
// the worker can never get to.
const reviewQueueCapacity = 8

// reviewJob is one conversation's review. stage is always "detect" or
// "rank" — never "" (which would run the pipeline through draft; design §7).
// budgetUSD records the per-conversation spend ceiling the job was admitted
// under, already clamped against RAFIKI_REVIEW_MAX_BUDGET_USD: the analyze
// pipeline has no mid-run spend hook, so this bounds nothing at runtime —
// it is the admission decision, kept for the log line and for tests to pin
// the clamp's exact value. minTurns gates at DEQUEUE (design §6), not at
// accept: the count is read from the row when the job starts, so even an
// explicit request cheaply skips 1-turn probe children.
type reviewJob struct {
	conversationID string
	stage          string // "detect" | "rank"
	model          string
	profileName    string
	budgetUSD      float64
	minTurns       int32
	force          bool
}

// setKeys attaches the daemon's provider-key resolver. It takes q.mu because
// the worker may already be running while an early job looks one up.
func (q *reviewQueue) setKeys(keys *providerKeys) {
	q.mu.Lock()
	q.keys = keys
	q.mu.Unlock()
}

// currentKeys reads the attached resolver safely.
func (q *reviewQueue) currentKeys() *providerKeys {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.keys
}

func newReviewQueue(pool *pgxpool.Pool, prov *providers.Set, catalog *routing.ModelCatalog, convs *conv.Store) *reviewQueue {
	return &reviewQueue{
		pool:     pool,
		prov:     prov,
		catalog:  catalog,
		convs:    convs,
		jobs:     make(chan reviewJob, reviewQueueCapacity),
		inFlight: make(map[string]bool),
	}
}

// start launches the single worker goroutine. Call once, from Controller
// construction, threaded off the same baseCtx every other daemon-lifetime
// goroutine uses. Shutdown is a select between ctx.Done and the next job, so
// a queued job CAN still be picked up after ctx is cancelled (Go selects
// randomly among ready cases); its run then fails fast against the dead
// context, and runJob's defer still clears the single-flight entry. The
// daemon is going down either way — nothing here is worth a second
// synchronization point on top of baseCtx.
func (q *reviewQueue) start(ctx context.Context) {
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case job := <-q.jobs:
				q.runJob(ctx, job)
			}
		}
	}()
}

// tryAccept attempts to admit one conversation_id. Exact order matters — see
// the steps. Never blocks: the send is select/default, so holding the lock
// across it cannot deadlock the worker (which takes the lock only in
// runJob's defer, after its receive).
func (q *reviewQueue) tryAccept(job reviewJob) string {
	q.mu.Lock()
	defer q.mu.Unlock()
	// 1. Already queued or running for this conversation: visible conflict,
	// not a silent second job. The channel is untouched.
	if q.inFlight[job.conversationID] {
		return "already_running"
	}
	// 2. Attempt the send.
	select {
	case q.jobs <- job:
	default:
		// 3. Queue full. Do NOT set inFlight — a rejected job must never
		// leave the id looking in-flight, or every subsequent request for
		// that conversation gets a false "already_running" forever, with
		// nothing to ever clear it (there is no job running to eventually
		// remove it).
		return "queue_full"
	}
	// 4. Accepted: the single-flight entry is taken here, at accept time,
	// and leaves in runJob's defer. TestReviewQueueFullDoesNotLeaveTheID-
	// MarkedInFlight pins this ordering.
	q.inFlight[job.conversationID] = true
	return "enqueued"
}

// runJob is the worker's per-job body: the min-turns gate, profile
// resolution, the analyze run, and the single-flight cleanup that must
// happen on every path out. Tests call it directly (no worker started) to
// drive a job to completion deterministically.
// reviewJobRecorder collects the raw error and provider of failed sender calls
// for one review job, carried on its request context.
type reviewJobRecorder struct {
	mu       sync.Mutex
	provider string
	err      error
}

func (r *reviewJobRecorder) record(provider string, err error) {
	if r == nil || err == nil {
		return
	}
	var keyErr *llm.KeyUnavailableError
	skipped := errors.As(err, &keyErr)
	r.mu.Lock()
	defer r.mu.Unlock()
	// A skipped key-unavailable fallback sends nothing and must never overwrite
	// the error of a primary (or an earlier fallback) that actually failed.
	if skipped && r.err != nil {
		return
	}
	r.err = err
	if provider != "" {
		r.provider = provider
	}
}

func (r *reviewJobRecorder) last() (provider string, err error) {
	if r == nil {
		return "", nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.provider, r.err
}

type reviewRecorderKey struct{}

func withReviewRecorder(ctx context.Context, r *reviewJobRecorder) context.Context {
	return context.WithValue(ctx, reviewRecorderKey{}, r)
}

func reviewRecorderFrom(ctx context.Context) *reviewJobRecorder {
	r, _ := ctx.Value(reviewRecorderKey{}).(*reviewJobRecorder)
	return r
}

func (q *reviewQueue) runJob(ctx context.Context, job reviewJob) {
	// Step 6 first in source order only — defers run last, which is the
	// point: the id leaves the single-flight set when the job COMPLETES
	// (success or failure), never while it is merely draining.
	defer func() {
		q.mu.Lock()
		delete(q.inFlight, job.conversationID)
		q.mu.Unlock()
	}()

	// Step 1: min-turns gate from the row's own turn count. A nil pool is
	// test-only (main.go constructs the queue only under pool != nil); the
	// gate simply cannot be evaluated there, so it is skipped rather than
	// failed — no fake evidence, same fail-safe direction ProviderGuard
	// follows.
	if q.pool != nil {
		turns, err := q.turnCount(ctx, job.conversationID)
		if err != nil {
			slog.Warn("conversation review: turn count failed; skipping job",
				"conversation", job.conversationID, "error", err)
			return
		}
		if turns < int64(job.minTurns) {
			slog.Info("conversation review: conversation below min_turns; skipping",
				"conversation", job.conversationID, "turns", turns, "minTurns", job.minTurns)
			// No analysis row is written for a skip — nothing ran.
			return
		}
	}

	// Step 2: resolve the analyzer profile. The request/env tiers were
	// resolved at accept time; the profile tier (detector model, population
	// filters, compact policy) resolves here, lazily, per job.
	profile, err := resolveProfile(os.Getenv("RAFIKI_ANALYZER_DIR"), job.profileName, job.model, true)
	if err != nil {
		slog.Warn("conversation review: analyzer profile failed to resolve; skipping job",
			"conversation", job.conversationID, "profile", job.profileName, "error", err)
		return
	}

	// Step 3: the stage is re-normalized here even though ConversationReview
	// already did: this is the one point that feeds StopAfter, and the
	// constraint (design §7) is StopAfter is never "" — draft must never run
	// from this verb, however the job was constructed.
	stage := job.stage
	if stage != "rank" {
		stage = "detect"
	}
	modelProvider := q.modelProvider(profile.DetectorModel)
	modelProviders := []string{modelProvider}
	for _, model := range []string{profile.RankModel, profile.DraftModel} {
		if pn := q.modelProvider(model); pn != "" {
			modelProviders = append(modelProviders, pn)
		}
	}
	plan, err := q.backgroundPlan(ctx, job.conversationID, modelProvider, modelProviders)
	if err != nil {
		slog.Warn("conversation review: background selection failed; skipping job",
			"conversation", job.conversationID, "error", err)
		return
	}
	if plan.skip {
		slog.Info("conversation review: background work off or key blocked; skipping",
			"conversation", job.conversationID)
		return
	}
	// A named primary with an open breaker fails without sending: block its
	// key for five minutes instead of contacting a fallback or the primary.
	if plan.primaryProvider != "" && plan.primaryName != providerkeys.Central && plan.owner != "" {
		keyID := backgroundKeyID(plan.owner, plan.primaryProvider, plan.primaryName)
		if b := q.breakerSet().For(plan.primaryProvider, keyID); b != nil && b.Open() {
			q.recordKeyBlock(plan.ctx, plan.owner, plan.primaryProvider, plan.primaryName,
				"provider breaker is open", time.Now().Add(5*time.Minute))
			slog.Info("conversation review: primary breaker open; skipping",
				"conversation", job.conversationID)
			return
		}
	}

	// Step 4: the LLM client, built per job over the job's filtered provider
	// set: named primaries have no fallback chain, and central primaries keep
	// only central-key fallbacks. Mirrors fundi's Config.clientOptions minus
	// the child-specific escape hatches this worker has no use for.
	client, err := q.clientFor(plan.prov)
	if err != nil {
		slog.Warn("conversation review: LLM client failed to build; skipping job",
			"conversation", job.conversationID, "error", err)
		return
	}
	rec := &reviewJobRecorder{}
	runCtx := withReviewRecorder(plan.ctx, rec)
	backend := local.New(q.localOptions(client))
	events, err := backend.Analyze(runCtx, agentcli.AnalyzeRequest{
		ConversationIDs: []string{job.conversationID},
		Profile:         profile,
		StopAfter:       stage,
		Force:           job.force,
		SkillFiles:      nil,
	})
	if err != nil {
		slog.Warn("conversation review: analyze refused the job",
			"conversation", job.conversationID, "error", err)
		return
	}

	// Step 5: drain to completion. An EventError is logged, never propagated:
	// the analysis row backing it is already marked status='failed' by
	// Backend.Analyze's own write path, and a review job can never fail the
	// close that asked for it (design §4). A detect failure inside
	// analyzeOne arrives as a failed progress event; the raw sender error is
	// captured on the job's recorder so its key can still be blocked.
	failed := false
	for ev := range events {
		switch ev.Kind {
		case agentcli.EventError:
			if ev.Err != nil {
				failed = true
				hint := modelProvider
				if p, _ := rec.last(); p != "" {
					hint = p
				}
				q.blockKeyFailure(runCtx, plan.owner, plan.sel, ev.Err, hint)
				slog.Warn("conversation review: analyze run failed (analysis row marked failed)",
					"conversation", job.conversationID, "error", ev.Err)
			}
		case agentcli.EventProgress:
			if ev.Progress != nil && ev.Progress.State == agentcli.StateFailed {
				failed = true
			}
		}
	}
	if failed {
		if p, rerr := rec.last(); rerr != nil {
			hint := modelProvider
			if p != "" {
				hint = p
			}
			q.blockKeyFailure(runCtx, plan.owner, plan.sel, rerr, hint)
		}
	}
}

// modelProvider returns the configured provider name for a model.
func (q *reviewQueue) modelProvider(model string) string {
	if q.prov == nil || model == "" {
		return ""
	}
	if p, _, err := q.prov.Split(model); err == nil {
		return p.Name
	}
	return ""
}

// reviewBackgroundPlan is one review job's resolved background selection:
// the filtered provider set with background failover rules applied, the
// selection context every LLM call runs under, and whether the job is skipped.
type reviewBackgroundPlan struct {
	ctx             context.Context
	owner           string
	sel             providerkeys.Selection
	skip            bool
	prov            *providers.Set
	primaryProvider string
	primaryName     string
}

// backgroundPlan resolves the conversation's background key selection.
//
// Background failover runs only from a central key to a central key: a model
// provider whose key for this conversation is named keeps no fallback chain;
// a central model provider keeps only fallbacks whose own key for this
// conversation is central. Every model provider a review stage can call is in
// the selection (resolved from the conversation map, then the owner's default,
// then central), so a rank model on another provider keeps its own key. A
// nested provider set carries the filtered chains. The job is skipped when the
// owner turned background work off or the primary's effective key is blocked.
func (q *reviewQueue) backgroundPlan(ctx context.Context, conversationID, primaryProvider string, modelProviders []string) (reviewBackgroundPlan, error) {
	plan := reviewBackgroundPlan{ctx: ctx, prov: q.prov, primaryProvider: primaryProvider}
	if q.pool == nil {
		return plan, nil
	}
	owner, named, centralOnly, err := recalldb.ConversationKeySelection(ctx, q.pool, conversationID)
	if errors.Is(err, pgx.ErrNoRows) {
		return plan, nil
	}
	if err != nil {
		return plan, err
	}
	plan.owner = owner
	if owner != "" {
		var on bool
		err := q.pool.QueryRow(ctx, `SELECT background_llm FROM conversations.users WHERE id = $1::uuid`, owner).Scan(&on)
		if err == nil && !on {
			plan.skip = true
			return plan, nil
		}
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return plan, err
		}
	}
	resolve := func(provider string) (string, error) {
		if provider == "" || owner == "" || centralOnly {
			return providerkeys.Central, nil
		}
		if q.prov != nil {
			if p, ok := q.prov.Get(provider); ok && !providerTakesKey(p) {
				return providerkeys.Central, nil
			}
		}
		return backgroundEffectiveName(ctx, q.currentKeys(), owner, provider, named, true, centralOnly, nil, provider)
	}
	var clone *providers.Set
	if q.prov != nil {
		clone = &providers.Set{
			DefaultProvider: q.prov.DefaultProvider,
			Providers:       make(map[string]providers.Provider, len(q.prov.Providers)),
			Embeddings:      q.prov.Embeddings,
			Summaries:       q.prov.Summaries,
		}
		for name, p := range q.prov.Providers {
			clone.Providers[name] = p
		}
	}
	seen := map[string]bool{}
	addModel := func(p string) {
		if p != "" && !seen[p] {
			seen[p] = true
			modelProviders = append(modelProviders, p)
		}
	}
	modelProviders = append([]string(nil), modelProviders...)
	addModel(primaryProvider)
	sel := providerkeys.Selection{}
	for _, mp := range modelProviders {
		eff, err := resolve(mp)
		if err != nil {
			return plan, err
		}
		sel[mp] = eff
		if clone == nil {
			continue
		}
		p, ok := clone.Providers[mp]
		if !ok {
			continue
		}
		if eff != providerkeys.Central {
			p.Fallback = nil
			clone.Providers[mp] = p
			continue
		}
		var allowed []string
		for _, fb := range p.Fallback {
			fbEff, err := resolve(fb)
			if err != nil {
				return plan, err
			}
			if fbEff == providerkeys.Central {
				allowed = append(allowed, fb)
				sel[fb] = providerkeys.Central
			}
		}
		p.Fallback = allowed
		clone.Providers[mp] = p
	}
	if primaryProvider != "" {
		eff, err := resolve(primaryProvider)
		if err != nil {
			return plan, err
		}
		plan.primaryName = eff
		sel[primaryProvider] = eff
		if owner != "" {
			var blocked bool
			if err := q.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM conversations.provider_key_block
				WHERE owner_user_id = $1::uuid AND provider = $2 AND name = $3 AND blocked_until > now())`,
				owner, primaryProvider, eff).Scan(&blocked); err != nil {
				return plan, err
			}
			if blocked {
				plan.sel = sel
				plan.skip = true
				return plan, nil
			}
		}
	} else {
		plan.primaryName = providerkeys.Central
	}
	if clone != nil {
		plan.prov = clone
	}
	plan.sel = sel
	sctx := providerkeys.WithSelection(ctx, owner, sel)
	plan.ctx = recall.WithConversationKeys(sctx, named, centralOnly)
	return plan, nil
}

// backgroundAnalyzeContext keeps the selection-only shape for tests and
// callers that do not need a per-job provider set.
func (q *reviewQueue) backgroundAnalyzeContext(ctx context.Context, conversationID, primaryProvider string, extraProviders ...string) (context.Context, string, providerkeys.Selection, bool, error) {
	plan, err := q.backgroundPlan(ctx, conversationID, primaryProvider, extraProviders)
	if err != nil {
		return ctx, "", nil, false, err
	}
	return plan.ctx, plan.owner, plan.sel, plan.skip, nil
}

// recordKeyBlock writes one background key block row. A nil resolver or an
// ownerless row is a no-op (ownerless rows have no block row).
func (q *reviewQueue) recordKeyBlock(ctx context.Context, owner, provider, name, reason string, until time.Time) {
	keys := q.currentKeys()
	if keys == nil || owner == "" || provider == "" || name == "" {
		return
	}
	if err := keys.blockBackgroundKey(ctx, owner, provider, name, reason, until); err != nil {
		slog.Warn("conversation review: recording key block failed",
			"provider", provider, "key", name, "error", err)
	}
}

// blockKeyFailure records a blocked key when a review call failed because its
// key was missing or refused. It never changes the job's outcome.
func (q *reviewQueue) blockKeyFailure(ctx context.Context, owner string, sel providerkeys.Selection, cause error, hintProvider string) {
	keys := q.currentKeys()
	if keys == nil || owner == "" || !reviewIsKeyFailure(cause) {
		return
	}
	provider, name, ok := reviewKeyRef(cause, sel, hintProvider)
	if !ok || provider == "" {
		return
	}
	if name == "" {
		name = sel[provider]
	}
	if name == "" {
		name = providerkeys.Central
	}
	until := time.Now().Add(time.Hour)
	var keyErr *recall.KeyUnavailableError
	if errors.As(cause, &keyErr) && keyErr.BlockFor > 0 {
		until = time.Now().Add(keyErr.BlockFor)
	}
	q.recordKeyBlock(ctx, owner, provider, name, keyRefusalReason(cause), until)
}

// reviewIsKeyFailure reports a key failure that should block: a definitive key
// failure (missing or undecryptable) or an upstream 401, 402 or 403. A
// transient store or context error is not one.
func reviewIsKeyFailure(err error) bool { return isKeyBlockFailure(err) }

// reviewKeyRef names the provider and key a review key failure points at:
// the fallback provider that actually refused when the error carries one, then
// the error's own provider, then the provider recorded for the job, then the
// resolved selection.
func reviewKeyRef(err error, sel providerkeys.Selection, hintProvider string) (provider, name string, ok bool) {
	if !reviewIsKeyFailure(err) {
		return "", "", false
	}
	provider = llm.FallbackProvider(err)
	var keyErr *llm.KeyUnavailableError
	if errors.As(err, &keyErr) && provider == "" {
		provider = keyErr.Provider
	}
	var missing *providerkeys.MissingError
	if errors.As(err, &missing) {
		if provider == "" {
			provider = missing.Provider
		}
		if missing.Name != "" {
			name = missing.Name
		}
	}
	if provider == "" && hintProvider != "" {
		provider = hintProvider
	}
	if provider == "" && len(sel) == 1 {
		for p, n := range sel {
			provider, name = p, n
		}
	}
	if name == "" && provider != "" {
		name = sel[provider]
	}
	return provider, name, true
}

// turnCount reads one conversation's turn count — the single-row query the
// min-turns gate dequeues against. pkg/insights has no reusable
// per-conversation count (its turn counts are lateral aggregates inside
// search/stats SQL), so this is the small dedicated query design §6 asks
// for. An unparseable id surfaces as a query error and skips the job.
func (q *reviewQueue) turnCount(ctx context.Context, conversationID string) (int64, error) {
	var n int64
	err := q.pool.QueryRow(ctx,
		`SELECT count(*) FROM conversations.conversation_turn WHERE conversation_id = $1::uuid`,
		conversationID).Scan(&n)
	return n, err
}

// breakerSet returns the review worker's shared breaker set.
func (q *reviewQueue) breakerSet() *routing.BreakerSet {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.breakers == nil {
		q.breakers = routing.NewBreakerSet(15 * time.Minute)
	}
	return q.breakers
}

// clientOptions is the option list shared by the worker's cached client and
// each job's filtered-provider client.
func (q *reviewQueue) clientOptions(prov *providers.Set) []llm.ClientOption {
	opts := []llm.ClientOption{llm.WithProviders(prov), llm.WithBreakerSet(q.breakerSet())}
	if q.catalog != nil {
		opts = append(opts, llm.WithCatalog(q.catalog))
	}
	// The daemon's one conversation store: an analyze run reads the very
	// conversation the proxy face just captured, so it must read it through
	// the same node cache rather than a private one of its own.
	if q.convs != nil {
		opts = append(opts, llm.WithConvStore(q.convs))
	}
	if q.llmErrors != nil {
		opts = append(opts, llm.WithErrorObserver(q.llmErrors))
	}
	// The closure reads the resolver at request time, so a worker started
	// before the resolver was attached still uses it on its first call.
	opts = append(opts, llm.WithKeySource(func(ctx context.Context, provider string) (llm.Credential, error) {
		keys := q.currentKeys()
		if keys == nil {
			if prov != nil {
				if p, ok := prov.Get(provider); ok {
					return llm.Credential{Value: p.APIKey(), ID: "central"}, nil
				}
			}
			return llm.Credential{ID: "central"}, nil
		}
		cred, err := keys.SourceFromContext()(ctx, provider)
		if err != nil {
			reviewRecorderFrom(ctx).record(provider, err)
		}
		return cred, err
	}))
	opts = append(opts, llm.WithRawErrorObserver(func(ctx context.Context, provider string, err error) {
		reviewRecorderFrom(ctx).record(provider, err)
	}))
	return opts
}

// client builds the worker's shared LLM client on first use. WithProviders
// is the whole option list except one: the daemon's own catalog is passed
// through WithCatalog, because a client without one builds a SECOND
// OpenRouter fetcher with its own cache and TTL — the exact regression
// CLAUDE.md documents for daemon paths (the provider registry itself resolves
// where each provider's credentials come from).
func (q *reviewQueue) client() (*llm.Client, error) {
	q.llmOnce.Do(func() {
		q.llmClient, q.llmErr = llm.NewClient(q.clientOptions(q.prov)...)
	})
	return q.llmClient, q.llmErr
}

// clientFor builds one job's LLM client over the job's filtered provider set,
// sharing the breaker set and the rest of the worker's options.
func (q *reviewQueue) clientFor(prov *providers.Set) (*llm.Client, error) {
	if prov == nil {
		prov = q.prov
	}
	return llm.NewClient(q.clientOptions(prov)...)
}

// localOptions is the option set every review job's analyze Backend is built
// with. The pricer goes through catalogPricer, the same resolver the analyze
// verb gets (analyzePricer) and SetCatalog injects into the insight backends,
// because the raw catalog lookup only knows catalog-SHAPED ids: a review run
// on an openai-responses provider records its turns under the provider's own id
// ("gpt-6.1-sol", or the qualified "oa/gpt-6.1-sol" when the spawn named its
// provider), and pricing those raw records the analysis at 0, which reads as a
// review that cost nothing. A nil catalog leaves the pricer nil (unpriced), as
// before.
//
// A method rather than an inline literal so a test can assert on exactly what
// runJob hands local.New without a daemon or an LLM.
func (q *reviewQueue) localOptions(client *llm.Client) local.Options {
	return local.Options{Pool: q.pool, LLM: client, Pricer: catalogPricer(q.catalog, q.prov)}
}

// envFloat reads one float-valued env var. ("", false) means unset — the
// caller's "fall through to the next tier" (design §3). An unparseable or
// negative value reads as unset too: a typoed number must not silently
// become a clamp of 0 (which would zero every review's ceiling) and an
// unparseable minimum must not gate everything.
func envFloat(name string) (float64, bool) {
	s := os.Getenv(name)
	if s == "" {
		return 0, false
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || v < 0 {
		return 0, false
	}
	return v, true
}

// envInt32 reads one int32-valued env var, same unset semantics as envFloat.
func envInt32(name string) (int32, bool) {
	s := os.Getenv(name)
	if s == "" {
		return 0, false
	}
	v, err := strconv.ParseInt(s, 10, 32)
	if err != nil || v < 0 {
		return 0, false
	}
	return int32(v), true
}
