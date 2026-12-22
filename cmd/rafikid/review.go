// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/providerkeys"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/recall"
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

	// Step 3: the LLM client, built once lazily. Mirrors fundi's
	// Config.clientOptions minus the child-specific escape hatches
	// (FakeTurns/APIKeyOverride/ProviderSenders) this worker has no use for.
	client, err := q.client()
	if err != nil {
		slog.Warn("conversation review: LLM client failed to build; skipping job",
			"conversation", job.conversationID, "error", err)
		return
	}

	// Step 4: run the pipeline, stopping after the job's stage. AnalyzedSet/
	// force skip logic lives inside Backend.Analyze — not re-derived here.
	// The stage is re-normalized here even though ConversationReview already
	// did: this is the one point that feeds StopAfter, and the constraint
	// (design §7) is StopAfter is never "" — draft must never run from this
	// verb, however the job was constructed. SkillFiles stays nil
	// deliberately: it is consumed only by the draft stage's skill-matching.
	stage := job.stage
	if stage != "rank" {
		stage = "detect"
	}
	runCtx, owner, sel, err := q.backgroundAnalyzeContext(ctx, job.conversationID)
	if err != nil {
		slog.Warn("conversation review: background selection failed; skipping job",
			"conversation", job.conversationID, "error", err)
		return
	}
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
	// close that asked for it (design §4).
	modelProvider := ""
	if q.prov != nil && profile.DetectorModel != "" {
		if p, _, serr := q.prov.Split(profile.DetectorModel); serr == nil {
			modelProvider = p.Name
		}
	}
	for ev := range events {
		if ev.Kind == agentcli.EventError && ev.Err != nil {
			q.blockKeyFailure(runCtx, owner, sel, ev.Err, modelProvider)
			slog.Warn("conversation review: analyze run failed (analysis row marked failed)",
				"conversation", job.conversationID, "error", ev.Err)
		}
	}
}

// backgroundAnalyzeContext reads the conversation's owner and provider-key
// selection and attaches the resolved background selection to ctx: every
// provider that takes a key gets the conversation's named key for it, else the
// owner's default, else central. A nil pool (no database to read) leaves ctx
// unchanged.
func (q *reviewQueue) backgroundAnalyzeContext(ctx context.Context, conversationID string) (context.Context, string, providerkeys.Selection, error) {
	if q.pool == nil {
		return ctx, "", nil, nil
	}
	var (
		owner string
		raw   []byte
	)
	err := q.pool.QueryRow(ctx,
		`SELECT coalesce(owner_user_id::text, ''), provider_keys
		   FROM conversations.conversation WHERE id = $1::uuid`, conversationID).Scan(&owner, &raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return ctx, "", nil, nil
	}
	if err != nil {
		return ctx, "", nil, err
	}
	var named map[string]string
	if raw != nil {
		if err := json.Unmarshal(raw, &named); err != nil {
			return ctx, "", nil, err
		}
	}
	sel, err := backgroundSelectionFor(ctx, q.currentKeys(), q.prov, owner, named)
	if err != nil {
		return ctx, "", nil, err
	}
	return providerkeys.WithSelection(ctx, owner, sel), owner, sel, nil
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
	if err := keys.blockBackgroundKey(ctx, owner, provider, name, reviewKeyFailureReason(cause), time.Now().Add(time.Hour)); err != nil {
		slog.Warn("conversation review: recording key block failed",
			"provider", provider, "key", name, "error", err)
	}
}

// reviewKeyFailureReason renders a value-free reason for a review key block.
func reviewKeyFailureReason(err error) string {
	if err == nil {
		return "key unavailable"
	}
	var keyErr *llm.KeyUnavailableError
	if errors.As(err, &keyErr) {
		return keyErr.Error()
	}
	var apiErr *msg.APIError
	if errors.As(err, &apiErr) {
		return fmt.Sprintf("upstream refused with HTTP %d", apiErr.Status)
	}
	return "key unavailable"
}

// reviewIsKeyFailure reports a key failure as the review worker sees it: the
// llm client's *llm.KeyUnavailableError or the shared recall classification
// (upstream 401, 402, 403).
func reviewIsKeyFailure(err error) bool {
	if recall.IsKeyFailure(err) {
		return true
	}
	var keyErr *llm.KeyUnavailableError
	return errors.As(err, &keyErr)
}

// reviewKeyRef names the provider and key a review key failure points at,
// using the resolved selection when the error itself does not name the key.
func reviewKeyRef(err error, sel providerkeys.Selection, hintProvider string) (provider, name string, ok bool) {
	if !reviewIsKeyFailure(err) {
		return "", "", false
	}
	var keyErr *llm.KeyUnavailableError
	if errors.As(err, &keyErr) {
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
	if provider == "" && len(sel) == 1 {
		for p, n := range sel {
			provider, name = p, n
		}
	}
	if provider == "" && hintProvider != "" {
		provider = hintProvider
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

// client builds the worker's shared LLM client on first use. WithProviders
// is the whole option list except one: the daemon's own catalog is passed
// through WithCatalog, because a client without one builds a SECOND
// OpenRouter fetcher with its own cache and TTL — the exact regression
// CLAUDE.md documents for daemon paths (the provider registry itself resolves
// where each provider's credentials come from).
func (q *reviewQueue) client() (*llm.Client, error) {
	q.llmOnce.Do(func() {
		opts := []llm.ClientOption{llm.WithProviders(q.prov)}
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
				if q.prov != nil {
					if p, ok := q.prov.Get(provider); ok {
						return llm.Credential{Value: p.APIKey(), ID: "central"}, nil
					}
				}
				return llm.Credential{ID: "central"}, nil
			}
			return keys.SourceFromContext()(ctx, provider)
		}))
		q.llmClient, q.llmErr = llm.NewClient(opts...)
	})
	return q.llmClient, q.llmErr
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
