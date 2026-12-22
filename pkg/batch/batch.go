// SPDX-License-Identifier: Apache-2.0

// Package batch is the daemon-wide parked-call batcher: the durable row state
// machine (Store), the OpenRouter Batch API client (OpenRouter), and the
// Batcher that coalesces parked calls per model, provider and key over a short
// window, submits one batch per group, polls batches to their terminal status,
// and delivers each outcome to the parked caller.
//
// The package is pgx-free and must not import pkg/llm. pkg/llm holds the
// Batcher through a single-method interface,
//
//	Park(ctx context.Context, customID, model string, body json.RawMessage, provider json.RawMessage) (json.RawMessage, error)
//
// and the durable Store implementation lives in pkg/batchdb.
package batch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"regexp"
	"sort"
	"sync"
	"time"

	"go.graveland.dev/rafiki/internal/providerhttp"
)

// Error is the only error type the Batcher delivers for a failed parked call.
// It must stay PLAIN — never wrap a retryable *msg.APIError,
// context.DeadlineExceeded or a net error in it — because pkg/agentloop retries
// errors that look like those, and a retried parked send would resubmit an
// already-created batch. A batch outcome is terminal, so its failure is a plain
// *Error even when the item's own error said something retryable.
// Every message is a string assembled from the batch outcome.
type Error struct {
	Msg string
}

// Error renders "batch: " + Msg.
func (e *Error) Error() string { return "batch: " + e.Msg }

// Default scheduling knobs for Options.
const (
	DefaultWindow = 30 * time.Second
	DefaultPoll   = 60 * time.Second
)

// The recovery sweep's candidate window: a submitting row's POST must have
// landed as a batch created_at in [UpdatedAt-60s, UpdatedAt+300s] to count,
// and a row with zero candidates requeues only once Now() has passed the
// grace window, because a listing can lag a just-created batch.
const (
	submitMatchBefore = 60 * time.Second
	submitGraceWindow = 300 * time.Second
	// maxListPages bounds how many listing pages one recovery sweep walks.
	maxListPages = 50
)

// customIDPattern is the binding charset/length rule for a custom_id
// (`<conversation id>-<ordinal>`): [A-Za-z0-9_-]{1,64}. The provider refuses
// anything else with a 422 that fails the WHOLE batch — every call coalesced
// into that model's window, including unrelated conversations — so the
// Batcher refuses an invalid id at Park entry, before any row or group
// exists and the failure can still be contained to the single offending call.
const customIDPattern = `^[A-Za-z0-9_-]{1,64}$`

var customIDRe = regexp.MustCompile(customIDPattern)

// validCustomID reports whether customID satisfies customIDPattern.
func validCustomID(customID string) bool {
	return customIDRe.MatchString(customID)
}

// Options tunes the Batcher; zero fields take defaults.
type Options struct {
	// Window is how long queued calls coalesce before one batch per model is
	// submitted. Default DefaultWindow.
	Window time.Duration
	// Poll is how often submitted batches are polled and submitting rows
	// recovered. Default DefaultPoll.
	Poll time.Duration
	// Now reads the wall clock for recovery window math. Default time.Now.
	// The Store stamps row times with its own clock; tests that exercise
	// recovery inject the same fake clock into both.
	Now func() time.Time
	// Logger receives redacted operator diagnostics. Default slog.Default().
	Logger *slog.Logger
}

// Batcher parks Messages-API calls in the provider Batch API and delivers
// each outcome to the parked caller. One Batcher owns its Store and runs all
// provider traffic from the single goroutine Start spawns; Park only decides,
// inserts and waits.
type Batcher struct {
	store Store
	api   *OpenRouter
	opts  Options
	now   func() time.Time

	// mu guards waiters and serializes every Park decision (Live/adopt/
	// Insert/registration) against the delivery that ends a wait, so a
	// result either lands before the Live check (which then sees the final
	// row) or after the registration (and then finds the waiter).
	mu      sync.Mutex
	waiters map[string][]chan parkOutcome

	// Start owns these timestamps, one per operation, to bound log volume.
	lastSubmitRedirectWarn time.Time
	lastListRedirectWarn   time.Time
	// Key warnings are rate-limited per operation and per key, so two broken
	// keys each log once.
	pollKeyWarns     map[KeyRef]time.Time
	recoveryKeyWarns map[KeyRef]time.Time
}

// parkOutcome is what a waiter receives: the raw response body, or the plain
// *Error the row failed with. err is typed error, not *Error, so a nil stays
// an untyped nil — a typed (*Error)(nil) would surface as a non-nil error at
// Park's return and fail every successful park.
type parkOutcome struct {
	body json.RawMessage
	err  error
}

// New returns a Batcher over store, submitting through api (nil disables all
// provider traffic; adoption and waiting still work) and applying defaults to
// opts's zero fields.
func New(store Store, api *OpenRouter, opts Options) *Batcher {
	if opts.Window <= 0 {
		opts.Window = DefaultWindow
	}
	if opts.Poll <= 0 {
		opts.Poll = DefaultPoll
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	return &Batcher{
		store:            store,
		api:              api,
		opts:             opts,
		now:              now,
		waiters:          make(map[string][]chan parkOutcome),
		pollKeyWarns:     make(map[KeyRef]time.Time),
		recoveryKeyWarns: make(map[KeyRef]time.Time),
	}
}

// Start runs the batcher until ctx ends: one recovery sweep up front (a
// restart must resolve rows left submitting by the previous process before
// anything else), a submit window every Options.Window, and a result poll
// plus a recovery sweep every Options.Poll. It BLOCKS; run it as
// `go b.Start(ctx)`.
func (b *Batcher) Start(ctx context.Context) {
	b.recoverSubmitting(ctx)
	windowC := time.NewTicker(b.opts.Window)
	defer windowC.Stop()
	pollC := time.NewTicker(b.opts.Poll)
	defer pollC.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-windowC.C:
			b.flushQueued(ctx)
		case <-pollC.C:
			b.pollSubmitted(ctx)
			b.recoverSubmitting(ctx)
		}
	}
}

// Park parks one Messages-API call billed to the daemon's central key. It
// delegates to ParkFor with CentralKey.
func (b *Batcher) Park(ctx context.Context, customID, model string, body json.RawMessage, provider json.RawMessage) (json.RawMessage, error) {
	return b.ParkFor(ctx, CentralKey, customID, model, body, provider)
}

// ParkFor parks one Messages-API call billed to key. It returns when the
// call's batch result is delivered, or ctx is cancelled.
//
// The key is part of the submit-time GROUP KEY: calls billed to different keys
// never share a batch. An invalid KeyRef is refused before any store call.
//
// provider is the raw JSON of the NARROWED provider object placed at the
// batch envelope's TOP level — {"only": [...]}, the only key OpenRouter's
// Batch wire accepts (sort, data_collection, zdr and ignore are each a
// submit-time 400 "Unrecognized key") — or nil for no pin. It is passed
// through to Submit and never stored inside the per-call body.
//
// A custom_id failing ^[A-Za-z0-9_-]{1,64}$ is refused at entry with a plain
// *Error, before any store call or POST: the provider answers such an id
// with a 422 that fails the WHOLE batch, taking every call coalesced into
// the window down with it.
//
// A parked call is adopted, not duplicated: if a live row for customID
// already exists, ParkFor registers on it. A queued row parked on another key
// is re-keyed to this call's key; a submitting or submitted row parked on
// another key fails this call naming the provider and the old key's name. A
// completed row returns the stored response with no POST, failed rows are
// tombstoned and replaced by a fresh queued row. On ctx cancellation the row
// stays and completes later (a resumed child adopts it by custom_id);
// ctx.Err() is returned raw, never wrapped in *Error.
func (b *Batcher) ParkFor(ctx context.Context, key KeyRef, customID, model string, body json.RawMessage, provider json.RawMessage) (json.RawMessage, error) {
	if !key.Valid() {
		return nil, &Error{Msg: fmt.Sprintf("invalid key ref: owner %q name %q", key.Owner, key.Name)}
	}
	if !validCustomID(customID) {
		return nil, &Error{Msg: fmt.Sprintf("invalid custom_id %q: must match %s", customID, customIDPattern)}
	}
	call, err := requestJSON(body)
	if err != nil {
		return nil, err
	}
	// The adopt-or-insert decision can rarely need a second pass: the only
	// writer that could race it is another Batcher process sharing the
	// store (in-process Parks are serialized by b.mu), and its row may turn
	// out to be a failed one to tombstone first. Eight passes is already
	// far beyond anything reachable.
	for attempt := 0; attempt < 8; attempt++ {
		waitCh, done, err := b.adoptOrInsert(ctx, key, customID, model, call, provider)
		switch {
		case err != nil:
			return nil, err
		case done != nil:
			return done.body, done.err
		case waitCh != nil:
			return b.wait(ctx, waitCh)
		}
	}
	return nil, &Error{Msg: fmt.Sprintf("custom_id %q could not be adopted or inserted", customID)}
}

// adoptOrInsert performs ParkFor's decision under b.mu: return a resolved
// outcome (done), a channel to wait on (waitCh), or neither (retry the
// decision, for example when the existing row was failed and needs
// tombstoning first).
func (b *Batcher) adoptOrInsert(ctx context.Context, key KeyRef, customID, model string, body, provider json.RawMessage) (<-chan parkOutcome, *parkOutcome, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	row, ok, err := b.store.Live(ctx, customID)
	if err != nil {
		return nil, nil, err
	}
	if ok {
		if row.State == StateFailed {
			// A failed row is tombstoned and replaced by a fresh queued
			// row: a parked call must not return a stale failure that a
			// new submit could still succeed on.
			if err := b.store.Tombstone(ctx, row.ID); err != nil {
				return nil, nil, err
			}
		} else {
			return b.adoptLiveLocked(ctx, row, key, customID)
		}
	}
	row, err = b.store.Insert(ctx, Row{
		CustomID:  customID,
		Model:     model,
		Key:       key,
		State:     StateQueued,
		Request:   body,
		Provider:  provider,
		CreatedAt: b.now(),
		UpdatedAt: b.now(),
	})
	if err != nil {
		// Another writer (a second Batcher process sharing this store)
		// inserted the same custom_id first: adopt whatever it wrote.
		live, ok, lerr := b.store.Live(ctx, customID)
		if lerr != nil || !ok {
			return nil, nil, err
		}
		return b.adoptLiveLocked(ctx, live, key, customID)
	}
	return b.registerLocked(customID), nil, nil
}

// adoptLiveLocked decides what to do with a live row for customID. A queued
// row parked on another key is conditionally re-keyed in the Store, so a
// concurrent flush can never submit it under the old key; a submitting or
// submitted row parked on another key fails this caller rather than re-keying
// or re-submitting work already in flight. It returns neither a waiter nor an
// outcome when the row changed under it and the decision should be retried.
func (b *Batcher) adoptLiveLocked(ctx context.Context, row Row, key KeyRef, customID string) (<-chan parkOutcome, *parkOutcome, error) {
	switch row.State {
	case StateCompleted:
		return nil, &parkOutcome{body: row.Response}, nil
	case StateFailed:
		return nil, nil, nil // retry: tombstone it on the next pass
	}
	if row.Key != key {
		if row.State == StateQueued {
			rekeyed, err := b.store.Rekey(ctx, row.ID, key)
			if err != nil {
				return nil, nil, err
			}
			if !rekeyed {
				return nil, nil, nil // raced with a claim; re-read the row
			}
			return b.registerLocked(customID), nil, nil
		}
		return nil, nil, &Error{Msg: keyMismatchMessage(customID, row.Key, key)}
	}
	return b.registerLocked(customID), nil, nil
}

// keyMismatchMessage names the provider and the old key's name, never a key
// value, when a caller selects a different key than an in-flight row uses.
func keyMismatchMessage(customID string, parked, requested KeyRef) string {
	return fmt.Sprintf("custom_id %q is parked on openrouter key %q; refusing to switch to key %q", customID, parked.Name, requested.Name)
}

// wait blocks on the waiter channel and ctx. Exactly one of the two fires:
// delivery removes the waiter before sending, so no outcome is ever lost to
// a cancelled ctx — that waiter simply leaves a buffered value behind.
func (b *Batcher) wait(ctx context.Context, ch <-chan parkOutcome) (json.RawMessage, error) {
	select {
	case out := <-ch:
		if out.err != nil {
			return nil, out.err
		}
		return out.body, nil
	case <-ctx.Done():
		// The row stays and completes later; a resumed child adopts it.
		return nil, ctx.Err()
	}
}

// registerLocked adds a waiter channel for customID. Callers hold b.mu. The
// channel is buffered and receives at most one outcome under b.mu.
func (b *Batcher) registerLocked(customID string) <-chan parkOutcome {
	ch := make(chan parkOutcome, 1)
	b.waiters[customID] = append(b.waiters[customID], ch)
	return ch
}

// deliver hands one outcome to every waiter registered for customID and
// removes them. The send never blocks: a waiter that left via ctx leaves its
// buffered value behind.
func (b *Batcher) deliver(customID string, out parkOutcome) {
	b.mu.Lock()
	defer b.mu.Unlock()
	chans := b.waiters[customID]
	delete(b.waiters, customID)
	for _, ch := range chans {
		select {
		case ch <- out:
		default:
		}
	}
}

// flushQueued coalesces every queued row into one batch per (model, provider
// JSON, key): each group is marked submitting BEFORE its POST, so a crash
// between POST and MarkSubmitted lands in the recovery sweep instead of a
// blind resubmission. The provider object and the key are part of the GROUP
// KEY, not something one row stands for: the only-list is a function of the
// parking CLIENT's spec (and its declaration pin), and two children parking
// the same model with different only-lists inside one window must submit as
// distinct batches, since coalescing them would impose one caller's pin on another's
// calls (or 404 the whole batch at submit). Calls billed to different keys
// never share a batch either. A nil provider groups with nil and submits no
// provider key. A group whose key cannot be resolved fails its queued rows
// with the resolver's error text and does not stop the other groups.
func (b *Batcher) flushQueued(ctx context.Context) {
	if b.api == nil {
		return
	}
	rows, err := b.store.InState(ctx, StateQueued)
	if err != nil || len(rows) == 0 {
		return
	}
	type groupMeta struct {
		model       string
		providerRaw string
		key         KeyRef
	}
	groups := make(map[string][]Row)
	keys := make(map[string]groupMeta)
	for _, r := range rows {
		// (model, provider JSON, key) is the group key: distinct pins or keys
		// must not share a batch (see the doc comment above).
		key := r.Model + "\x00" + string(r.Provider) + "\x00" + r.Key.Owner + "\x00" + r.Key.Name
		if _, ok := groups[key]; !ok {
			keys[key] = groupMeta{model: r.Model, providerRaw: string(r.Provider), key: r.Key}
		}
		groups[key] = append(groups[key], r)
	}
	groupKeys := make([]string, 0, len(groups))
	for k := range groups {
		groupKeys = append(groupKeys, k)
	}
	sort.Strings(groupKeys)
	for _, groupKey := range groupKeys {
		meta := keys[groupKey]
		// Resolve the group's key BEFORE marking any row submitting: a key
		// that cannot be resolved fails the queued rows with that error's
		// text and leaves none of them submitting.
		if _, err := b.api.resolveKey(ctx, meta.key); err != nil {
			for _, row := range groups[groupKey] {
				b.failQueuedRow(ctx, row, meta.key, err.Error())
			}
			continue
		}
		var provider json.RawMessage
		if meta.providerRaw != "" {
			provider = json.RawMessage(meta.providerRaw)
		}
		group := groups[groupKey]
		ids := make([]int64, len(group))
		for i, r := range group {
			ids[i] = r.ID
		}
		// BEFORE the POST: from here on the outcome is unknown until the
		// POST proves it, and only the recovery sweep may resolve a row
		// left in this state. Claiming is conditional on the row still being
		// queued on this group's key, so a row re-keyed or claimed by another
		// writer since the snapshot is never submitted under a stale key.
		claimedIDs, err := b.store.ClaimSubmitting(ctx, ids, meta.key)
		if err != nil {
			return // store outage; the next window retries
		}
		if len(claimedIDs) == 0 {
			continue
		}
		claimedSet := make(map[int64]bool, len(claimedIDs))
		for _, id := range claimedIDs {
			claimedSet[id] = true
		}
		claimed := make([]Row, 0, len(claimedIDs))
		for _, r := range group {
			if claimedSet[r.ID] {
				claimed = append(claimed, r)
			}
		}
		requests := make([]BatchRequest, len(claimed))
		for i, r := range claimed {
			requests[i] = BatchRequest{CustomID: r.CustomID, Body: r.Request}
		}
		batch, err := b.api.Submit(ctx, meta.key, meta.model, provider, requests)
		if err != nil {
			b.submitFailed(ctx, claimed, err)
			if ctx.Err() != nil {
				return
			}
			continue
		}
		if err := b.store.MarkSubmitted(ctx, claimedIDs, batch.ID); err != nil {
			return // store outage; the recovery sweep matches the batch
		}
	}
}

// submitFailed classifies a failed POST by what it PROVES about the batch.
func (b *Batcher) submitFailed(ctx context.Context, group []Row, err error) {
	var ke *keyError
	if errors.As(err, &ke) {
		// The key could not be resolved before any request left: the call
		// is terminal and its error text is the resolver's own.
		for _, row := range group {
			b.failRow(ctx, row, ke.Error())
		}
		return
	}
	if errors.Is(err, providerhttp.ErrUnsafeRedirect) {
		// The original endpoint already received the POST. A refusal to
		// follow its redirect does not prove it rejected the batch.
		b.warnBlockedRedirect(ctx, &b.lastSubmitRedirectWarn, "batch submit redirect blocked; outcome unknown, awaiting reconciliation; correct the configured endpoint (do not resubmit)")
		return
	}
	var he *httpStatusError
	if !errors.As(err, &he) {
		// Transport error with no response: the POST may have created the
		// batch. Leave the rows submitting for the recovery sweep —
		// requeueing here could double-bill.
		return
	}
	switch {
	case he.Status == http.StatusTooManyRequests:
		// 429 proves nothing was created: requeue for the next window.
		_ = b.store.Requeue(ctx, idsOf(group))
	case he.Status == http.StatusUnauthorized || he.Status == http.StatusPaymentRequired || he.Status == http.StatusForbidden:
		// A user key the provider refused (revoked, out of credit, forbidden)
		// fails naming the provider and the key's name, never its value.
		msg := he.Body
		if len(group) > 0 && group[0].Key != CentralKey {
			msg = fmt.Sprintf("openrouter key %q: %s", group[0].Key.Name, he.Body)
		}
		for _, row := range group {
			b.failRow(ctx, row, msg)
		}
	case he.Status >= 400 && he.Status < 500:
		// A validation error (e.g. the 422 for a bad custom_id) fails
		// identically on every retry, so requeueing would loop forever.
		for _, row := range group {
			b.failRow(ctx, row, he.Body)
		}
	default:
		// 5xx and anything else: the POST may have created the batch.
		// Leave the rows submitting for the recovery sweep.
	}
}

// pollSubmitted GETs each distinct (key, provider batch id) among submitted
// rows and applies terminal outcomes. A failed GET proves nothing about the
// batch, so its rows simply stay submitted and the next poll retries; one
// key's failure does not stop the other keys' rows.
func (b *Batcher) pollSubmitted(ctx context.Context) {
	if b.api == nil {
		return
	}
	rows, err := b.store.InState(ctx, StateSubmitted)
	if err != nil || len(rows) == 0 {
		return
	}
	type pollTarget struct {
		key KeyRef
		id  string
	}
	seen := make(map[string]bool)
	targets := make(map[string]pollTarget)
	order := make([]string, 0, len(rows))
	for _, r := range rows {
		if r.ProviderBatchID == "" {
			continue
		}
		targetKey := r.Key.Owner + "\x00" + r.Key.Name + "\x00" + r.ProviderBatchID
		if seen[targetKey] {
			continue
		}
		seen[targetKey] = true
		targets[targetKey] = pollTarget{key: r.Key, id: r.ProviderBatchID}
		order = append(order, targetKey)
	}
	sort.Strings(order)
	for _, targetKey := range order {
		target := targets[targetKey]
		batch, err := b.api.Batch(ctx, target.key, target.id)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			var ke *keyError
			if errors.As(err, &ke) {
				b.warnKeyIssue(ctx, b.pollKeyWarns, "batch poll skipped submitted rows whose key cannot be resolved", target.key)
			}
			var he *httpStatusError
			if errors.As(err, &he) && (he.Status == http.StatusUnauthorized || he.Status == http.StatusForbidden) {
				b.warnKeyIssue(ctx, b.pollKeyWarns, "batch poll skipped submitted rows after openrouter refused the key", target.key)
			}
			continue
		}
		if !batch.Terminal() {
			continue
		}
		b.applyTerminal(ctx, target.key, batch)
		if ctx.Err() != nil {
			return
		}
	}
}

// applyTerminal applies one terminal batch to its submitted rows: results
// per call when completed, a batch-level failure fan-out otherwise. Only
// rows billed to the batch's key are candidates.
func (b *Batcher) applyTerminal(ctx context.Context, key KeyRef, batch Batch) {
	if batch.Status == "completed" {
		b.applyResults(ctx, key, batch)
		return
	}
	b.failRowsOfBatch(ctx, key, batch.ID, batchFailureMessage(batch))
}

// batchFailureMessage builds the failure text for a whole failed batch.
func batchFailureMessage(batch Batch) string {
	msg := ""
	if batch.Error != nil {
		msg = batch.Error.Message
	}
	if msg == "" {
		return "batch " + batch.Status
	}
	return "batch " + batch.Status + ": " + msg
}

// applyResults matches results to submitted rows of key by custom_id (NEVER
// by index; results arrive out of order), completing or failing each row and
// delivering each outcome. A result item with a non-null error fails that
// call even when it also carries a 200 response with a body: the two fields
// are contradictory, and the error is the provider's last word.
func (b *Batcher) applyResults(ctx context.Context, key KeyRef, batch Batch) {
	rows, err := b.store.InState(ctx, StateSubmitted)
	if err != nil {
		return
	}
	byCustom := make(map[string]Row)
	for _, r := range rows {
		if r.ProviderBatchID == batch.ID && r.Key == key {
			byCustom[r.CustomID] = r
		}
	}
	for _, res := range batch.Results {
		row, ok := byCustom[res.CustomID]
		if !ok {
			continue // already resolved, tombstoned, or not ours
		}
		if res.Error == nil && res.Response != nil && res.Response.StatusCode == http.StatusOK && len(res.Response.Body) > 0 {
			if !json.Valid(res.Response.Body) {
				// A body that is not JSON cannot be stored or read back, so it
				// is the row's failure: completing it would poison every
				// future adoption. The dialect's own decoding happens above
				// this package now, so this is the only shape check left here.
				b.failRow(ctx, row, "decode response: body is not JSON")
				continue
			}
			if err := b.store.Complete(ctx, row.ID, res.Response.Body); err != nil {
				return // store outage; the next poll re-applies
			}
			b.deliver(row.CustomID, parkOutcome{body: res.Response.Body})
			continue
		}
		b.failRow(ctx, row, resultErrorMessage(res))
	}
}

// resultErrorMessage builds the failure text for one result item that did not
// succeed: the item's error message when present, else its status code.
func resultErrorMessage(res BatchResult) string {
	if res.Error != nil && res.Error.Message != "" {
		return res.Error.Message
	}
	if res.Response != nil && res.Response.StatusCode != http.StatusOK && res.Response.StatusCode != 0 {
		return fmt.Sprintf("status_code %d", res.Response.StatusCode)
	}
	return "no response in batch result"
}

// failQueuedRow fails a queued row only if it is still queued on key, then
// delivers the outcome to its waiters. A row re-keyed or claimed concurrently
// is left alone.
func (b *Batcher) failQueuedRow(ctx context.Context, row Row, key KeyRef, msg string) {
	failed, err := b.store.FailQueued(ctx, row.ID, key, msg)
	if err != nil || !failed {
		return
	}
	b.deliver(row.CustomID, parkOutcome{err: &Error{Msg: msg}})
}

// failRow stores the failure on one row and delivers it to that row's
// waiters. A store error leaves the row in its current state so the next
// poll re-applies the outcome; nothing is delivered that is not durable.
func (b *Batcher) failRow(ctx context.Context, row Row, msg string) {
	if err := b.store.Fail(ctx, row.ID, msg); err != nil {
		return
	}
	b.deliver(row.CustomID, parkOutcome{err: &Error{Msg: msg}})
}

// failRowsOfBatch fails every submitted row of one batch billed to key with
// the batch-level message and delivers each outcome.
func (b *Batcher) failRowsOfBatch(ctx context.Context, key KeyRef, batchID, msg string) {
	rows, err := b.store.InState(ctx, StateSubmitted)
	if err != nil {
		return
	}
	for _, r := range rows {
		if r.ProviderBatchID != batchID || r.Key != key {
			continue
		}
		b.failRow(ctx, r, msg)
	}
}

// recoverSubmitting resolves submitting rows: rows whose POST outcome is
// unknown, e.g. after a crash between the POST and MarkSubmitted, without
// ever resubmitting them blind. It runs one listing per distinct key among
// the submitting rows, newest-first per listing (paging stops once created_at
// passes the oldest row of that key's candidate window), and matches only
// that key's rows:
//
//   - a terminal candidate whose results contain the row's custom_id: the
//     POST landed; adopt that batch id and apply its results;
//   - any non-terminal candidate: the batch may still be running; leave the
//     row for the next poll (accept the wait);
//   - all candidates terminal and none contains the custom_id (zero
//     candidates count once Now() passes the grace window): the POST never
//     landed; requeue.
//
// A key that cannot be resolved (or whose listing fails) decides nothing for
// its rows this sweep: they stay submitting and retry on the next sweep, and
// the other keys' rows are still processed.
func (b *Batcher) recoverSubmitting(ctx context.Context) {
	if b.api == nil {
		return
	}
	rows, err := b.store.InState(ctx, StateSubmitting)
	if err != nil || len(rows) == 0 {
		return
	}
	byKey := make(map[KeyRef][]Row)
	keyOrder := make(map[string]KeyRef)
	var order []string
	for _, r := range rows {
		k := r.Key.Owner + "\x00" + r.Key.Name
		if _, ok := byKey[r.Key]; !ok {
			order = append(order, k)
			keyOrder[k] = r.Key
		}
		byKey[r.Key] = append(byKey[r.Key], r)
	}
	sort.Strings(order)
	now := b.now()
	for _, k := range order {
		key := keyOrder[k]
		keyRows := byKey[key]
		cutoff := now
		for _, r := range keyRows {
			if r.UpdatedAt.Before(cutoff) {
				cutoff = r.UpdatedAt
			}
		}
		cutoff = cutoff.Add(-submitMatchBefore)
		recent, err := b.listRecent(ctx, key, cutoff)
		if err != nil {
			var ke *keyError
			if errors.As(err, &ke) {
				b.warnKeyIssue(ctx, b.recoveryKeyWarns, "batch recovery skipped submitting rows whose key cannot be resolved", key)
			}
			var he *httpStatusError
			if errors.As(err, &he) && (he.Status == http.StatusUnauthorized || he.Status == http.StatusForbidden) {
				b.warnKeyIssue(ctx, b.recoveryKeyWarns, "batch recovery skipped submitting rows after openrouter refused the key", key)
			}
			continue // this key's listing failed; decide nothing for it this sweep
		}
		for _, row := range keyRows {
			lo := row.UpdatedAt.Add(-submitMatchBefore)
			hi := row.UpdatedAt.Add(submitGraceWindow)
			var matched *Batch
			nonTerminal, anyCandidate := false, false
			for i := range recent {
				bt := &recent[i]
				created := time.Unix(bt.CreatedAt, 0)
				if created.Before(lo) || created.After(hi) {
					continue
				}
				anyCandidate = true
				if !bt.Terminal() {
					nonTerminal = true
					continue
				}
				if matched == nil && containsCustomID(bt, row.CustomID) {
					matched = bt
				}
			}
			switch {
			case matched != nil:
				// Positive proof the POST landed: adopt the batch id and
				// apply its results (which may also resolve sibling rows).
				if err := b.store.MarkSubmitted(ctx, []int64{row.ID}, matched.ID); err != nil {
					return
				}
				b.applyTerminal(ctx, key, *matched)
			case nonTerminal:
				// Accept the wait; a later poll sees the terminal status.
			case anyCandidate:
				// Every candidate is terminal and none carries the
				// custom_id: the POST never landed.
				_ = b.store.Requeue(ctx, []int64{row.ID})
			case now.After(row.UpdatedAt.Add(submitGraceWindow)):
				// Zero candidates and the grace window has passed: nothing
				// in the listing could be ours.
				_ = b.store.Requeue(ctx, []int64{row.ID})
			}
			if ctx.Err() != nil {
				return
			}
		}
	}
}

// listRecent walks one key's batch listing newest-first until a page's oldest
// created_at passes cutoff, the listing says has_more=false, or maxListPages
// pages have been read.
func (b *Batcher) listRecent(ctx context.Context, key KeyRef, cutoff time.Time) ([]Batch, error) {
	var recent []Batch
	after := ""
	for page := 0; page < maxListPages; page++ {
		list, err := b.api.List(ctx, key, after, batchListLimit)
		if err != nil {
			if errors.Is(err, providerhttp.ErrUnsafeRedirect) {
				b.warnBlockedRedirect(ctx, &b.lastListRedirectWarn, "batch reconciliation listing redirect blocked; submissions remain pending; correct the configured endpoint (do not resubmit)")
			}
			return nil, err
		}
		recent = append(recent, list.Data...)
		if len(list.Data) > 0 {
			oldest := time.Unix(list.Data[len(list.Data)-1].CreatedAt, 0)
			if oldest.Before(cutoff) {
				break
			}
			after = list.Data[len(list.Data)-1].ID
		}
		if !list.HasMore {
			break
		}
	}
	return recent, nil
}

// Log only a fixed message; never include the redirect, request or batch data.
func (b *Batcher) warnBlockedRedirect(ctx context.Context, last *time.Time, message string) {
	now := b.now()
	if !last.IsZero() && now.Sub(*last) < time.Minute {
		return
	}
	*last = now
	b.opts.Logger.WarnContext(ctx, message)
}

// warnKeyIssue logs at most one warning per key per minute for one operation.
// It names the provider, the key owner and the key name, never a key value,
// a resolver error or an upstream body.
func (b *Batcher) warnKeyIssue(ctx context.Context, last map[KeyRef]time.Time, message string, key KeyRef) {
	now := b.now()
	if t, ok := last[key]; ok && now.Sub(t) < time.Minute {
		return
	}
	last[key] = now
	b.opts.Logger.WarnContext(ctx, message, "provider", "openrouter", "owner", key.Owner, "key", key.Name)
}

// containsCustomID reports whether a batch's results carry the custom_id.
func containsCustomID(batch *Batch, customID string) bool {
	for _, res := range batch.Results {
		if res.CustomID == customID {
			return true
		}
	}
	return false
}

// idsOf collects a group's row ids.
func idsOf(rows []Row) []int64 {
	ids := make([]int64, len(rows))
	for i, r := range rows {
		ids[i] = r.ID
	}
	return ids
}

// requestJSON strips the keys the batch envelope carries elsewhere from an
// already-encoded per-call body: model (the batch-level model names it),
// stream (batches are non-streaming) and provider. The provider object is NOT
// a per-call field: OpenRouter's Batch API accepts it only at the ENVELOPE's
// top level, next to endpoint/model, and only narrowed to its only key —
// {"only": [...]} (Task 0.1's probe: sort, data_collection, zdr and ignore are
// each a submit-time 400 "Unrecognized key"). The submitter injects that
// envelope-level object from Park's provider argument.
func requestJSON(body []byte) (json.RawMessage, error) {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(body, &m); err != nil {
		return nil, fmt.Errorf("batch: request body is not an object: %w", err)
	}
	delete(m, "model")
	delete(m, "stream")
	delete(m, "provider")
	out, err := json.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("batch: re-marshal request body: %w", err)
	}
	return out, nil
}
