package recall

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"go.graveland.dev/rafiki/pkg/providerkeys"
)

// SummaryPass is the summarizer stage the indexer drives after extraction and
// embedding. It is defined here, not as the Summarizer type itself, so the
// indexer depends only on this one method.
type SummaryPass interface {
	Pass(ctx context.Context) error
}

const (
	extractCursorLimit  = 50
	embedBatchesPerTick = 10
	// maxDirty bounds the marked-conversation set. Past it the ids are
	// dropped and the next pass is a full one, which finds the same work.
	maxDirty = 10000
)

// Indexer keeps the recall index current in the background: it windows new
// conversation messages, embeds pending rows, and runs the summary pass.
//
// Work is event-driven. A message commit calls Mark, and once commits have
// paused for the debounce the indexer extracts exactly the marked
// conversations. A slow sweep runs the full pass for everything no event
// announces, and Nudge forces a full pass now. Passes take the store's index
// lock.
type Indexer struct {
	store       Store
	embedder    Embedder // nil disables the embed pass
	summaries   SummaryPass
	logger      *slog.Logger
	sweep       time.Duration
	debounce    time.Duration
	maxDebounce time.Duration
	nudge       chan struct{}
	marked      chan struct{}

	dirtyMu       sync.Mutex
	dirty         map[string]struct{}
	dirtyOverflow bool

	// ownerlessUntil, guarded by ownerlessMu, is when the in-memory
	// central-key-unusable window for ownerless embeddings expires. Ownerless
	// rows cannot have block rows, so the pending query excludes them until
	// then instead of letting them fill the LIMIT forever.
	ownerlessMu    sync.Mutex
	ownerlessUntil time.Time

	// embedRows is how many rows the next embeddings request carries. Only the
	// embed pass uses it, and passes do not overlap.
	embedRows int

	stats indexerCounters
}

// ownerlessUnusableUntil returns the current ownerless exclusion deadline.
func (ix *Indexer) ownerlessUnusableUntil() time.Time {
	ix.ownerlessMu.Lock()
	defer ix.ownerlessMu.Unlock()
	return ix.ownerlessUntil
}

// markOwnerlessUnusable records that ownerless embedding work cannot use its
// central key until t.
func (ix *Indexer) markOwnerlessUnusable(t time.Time) {
	ix.ownerlessMu.Lock()
	ix.ownerlessUntil = t
	ix.ownerlessMu.Unlock()
}

// IndexerOptions configures an Indexer.
type IndexerOptions struct {
	Store     Store
	Embedder  Embedder     // nil = no embed pass
	Summaries SummaryPass  // nil = no summary pass
	Logger    *slog.Logger // nil = slog.Default
	// Sweep is the full-pass interval; 0 = IndexerSweep.
	Sweep time.Duration
	// Debounce is the commit pause before a marked pass; 0 = IndexerDebounce.
	Debounce time.Duration
	// MaxDebounce caps that wait under continuous commits; 0 = IndexerMaxDebounce.
	MaxDebounce time.Duration
}

// NewIndexer builds an indexer.
func NewIndexer(o IndexerOptions) *Indexer {
	logger := o.Logger
	if logger == nil {
		logger = slog.Default()
	}
	sweep, debounce, maxDebounce := o.Sweep, o.Debounce, o.MaxDebounce
	if sweep <= 0 {
		sweep = IndexerSweep
	}
	if debounce <= 0 {
		debounce = IndexerDebounce
	}
	if maxDebounce <= 0 {
		maxDebounce = IndexerMaxDebounce
	}
	return &Indexer{
		store:       o.Store,
		embedder:    o.Embedder,
		summaries:   o.Summaries,
		logger:      logger,
		sweep:       sweep,
		debounce:    debounce,
		maxDebounce: maxDebounce,
		nudge:       make(chan struct{}, 1),
		marked:      make(chan struct{}, 1),
		dirty:       make(map[string]struct{}),
		embedRows:   EmbedBatchSize,
	}
}

// Mark records that conversationID has new messages and schedules a pass over
// it after the debounce. It is safe from any goroutine and never blocks, so a
// message commit can call it directly.
func (ix *Indexer) Mark(conversationID string) {
	ix.stats.marks.Add(1)
	ix.dirtyMu.Lock()
	if len(ix.dirty) < maxDirty {
		ix.dirty[conversationID] = struct{}{}
	} else {
		ix.dirtyOverflow = true
		ix.stats.markOverflows.Add(1)
	}
	ix.dirtyMu.Unlock()
	select {
	case ix.marked <- struct{}{}:
	default:
	}
}

// takeDirty returns the marked ids and clears the set; full reports that ids
// overflowed and a full pass is needed instead.
func (ix *Indexer) takeDirty() (ids []string, full bool) {
	ix.dirtyMu.Lock()
	defer ix.dirtyMu.Unlock()
	ids = make([]string, 0, len(ix.dirty))
	for id := range ix.dirty {
		ids = append(ids, id)
	}
	clear(ix.dirty)
	full = ix.dirtyOverflow
	ix.dirtyOverflow = false
	return ids, full
}

// Nudge requests one extra pass soon. It is safe from any goroutine, never
// blocks, and coalesces nudges that arrive while a pass is still running.
func (ix *Indexer) Nudge() {
	select {
	case ix.nudge <- struct{}{}:
	default:
	}
}

// Run drives the indexer until ctx is done. A full pass runs on every sweep
// and nudge; marked conversations get a targeted pass once commits have paused
// for the debounce (or the max wait has passed). A pass is skipped when
// another holder has the index lock. Errors are logged and never stop the loop.
func (ix *Indexer) Run(ctx context.Context) {
	sweep := time.NewTicker(ix.sweep)
	defer sweep.Stop()
	var quiet, ceiling *time.Timer
	var quietC, ceilingC <-chan time.Time
	disarm := func() {
		if quiet != nil {
			quiet.Stop()
		}
		if ceiling != nil {
			ceiling.Stop()
		}
		quiet, ceiling, quietC, ceilingC = nil, nil, nil, nil
	}
	defer disarm()
	for {
		full := false
		select {
		case <-ctx.Done():
			return
		case <-sweep.C:
			full = true
		case <-ix.nudge:
			full = true
		case <-ix.marked:
			// Each commit pushes the quiet deadline out; the ceiling is set
			// once, by the first commit of a burst.
			if quiet != nil {
				quiet.Stop()
			}
			quiet = time.NewTimer(ix.debounce)
			quietC = quiet.C
			if ceiling == nil {
				ceiling = time.NewTimer(ix.maxDebounce)
				ceilingC = ceiling.C
			}
			continue
		case <-quietC:
		case <-ceilingC:
		}
		disarm()
		if ctx.Err() != nil {
			return
		}
		ids, overflow := ix.takeDirty()
		if full || overflow {
			ix.tickOnce(ctx)
		} else {
			ix.tickMarked(ctx, ids)
		}
	}
}

// tickMarked runs one pass over the marked conversations alone: extract them,
// then embed and summarize. It does nothing when none of them has work, which
// is the case for the indexer's own machine conversations (their commits mark
// them too), so a pass cannot trigger itself.
func (ix *Indexer) tickMarked(ctx context.Context, ids []string) {
	if len(ids) == 0 {
		return
	}
	release, ok := ix.takeLock(ctx)
	if !ok {
		return
	}
	defer release()
	ix.stats.markedPasses.Add(1)
	cursors, err := ix.store.ExtractCursorsFor(ctx, ExcludedEntrypoints, ids)
	if err != nil {
		_ = ix.stats.extract.observe(time.Now(), func() error { return err })
		if ctx.Err() == nil {
			ix.logger.Warn("recall indexer", "error", err)
		}
		return
	}
	if len(cursors) == 0 {
		return
	}
	if err := ix.runPasses(ctx, cursors, nil); err != nil && ctx.Err() == nil {
		ix.logger.Warn("recall indexer", "error", err)
	}
}

// tickOnce runs one tick under the index lock, skipping it when the lock is
// held elsewhere or cannot be probed.
func (ix *Indexer) tickOnce(ctx context.Context) {
	release, ok := ix.takeLock(ctx)
	if !ok {
		return
	}
	defer release()
	ix.stats.fullPasses.Add(1)
	if err := ix.Tick(ctx); err != nil && ctx.Err() == nil {
		ix.logger.Warn("recall indexer", "error", err)
	}
}

// Tick runs one full indexing pass: extract, then embed, then summarize. A
// per-conversation extract error is logged and the pass continues; an embed
// or summary error ends that pass for this tick without touching the others.
// The returned error joins the pass-level failures, for callers that log it.
//
// Tick does not take the advisory lock itself — Run holds it for each pass
// (tickOnce) — so Tick is not safe to call concurrently with Run. The
// daemon's caller is that Run loop, started once at startup and held for the
// daemon's life; the tests call Tick directly, single-threaded.
func (ix *Indexer) Tick(ctx context.Context) error {
	cursors, err := ix.store.ExtractCursors(ctx, ExcludedEntrypoints, extractCursorLimit)
	if err == nil {
		ix.stats.lastFullBacklog.Store(int64(len(cursors)))
	}
	return ix.runPasses(ctx, cursors, err)
}

// runPasses extracts cursors, then embeds and summarizes. cursorErr is the
// failure to list them, joined into the result: the later passes still run.
func (ix *Indexer) runPasses(ctx context.Context, cursors []ExtractCursor, cursorErr error) error {
	err := cursorErr
	// The stage fails when the cursor listing failed, when any conversation's
	// extraction failed, or when the pass was cancelled part-way: its
	// last-success time must not advance through a database outage. Its
	// failures are not part of the pass's returned error, which has only ever
	// carried the listing, embed and summary failures.
	_ = ix.stats.extract.observe(time.Now(), func() error {
		return errors.Join(cursorErr, ix.extractCursors(ctx, cursors))
	})
	if ix.embedder != nil {
		if e := ix.stats.embed.observe(time.Now(), func() error { return ix.embedPass(ctx) }); e != nil {
			err = errors.Join(err, e)
		}
	}
	if ix.summaries != nil {
		if e := ix.stats.summarize.observe(time.Now(), func() error { return ix.summaries.Pass(ctx) }); e != nil {
			err = errors.Join(err, e)
		}
	}
	return err
}

// extractCursors windows each conversation, skipping one whose extract or
// write fails.
func (ix *Indexer) extractCursors(ctx context.Context, cursors []ExtractCursor) error {
	var failed error
	for _, c := range cursors {
		if ctx.Err() != nil {
			return errors.Join(failed, ctx.Err())
		}
		if err := ix.extractConversation(ctx, c); err != nil {
			if ctx.Err() != nil {
				return errors.Join(failed, ctx.Err())
			}
			ix.stats.extractErrors.Add(1)
			ix.logger.Warn("recall indexer", "error", err)
			failed = errors.Join(failed, err)
			continue
		}
		ix.stats.conversationsExtracted.Add(1)
	}
	return failed
}

// extractConversation windows one conversation from its cursor position: a
// nil tail starts at ordinal 0, an unsealed tail is re-read from its first
// message, a sealed tail is re-read from its last message (the overlap) and
// new windows continue at Seq+1. When the build yields no windows the
// existing tail stands and no window rows are written, but the conversation is
// still handed to WriteWindows so it is marked (see WriteWindows).
func (ix *Indexer) extractConversation(ctx context.Context, c ExtractCursor) error {
	from := 0
	switch {
	case c.Tail == nil:
	case c.Tail.Sealed:
		from = c.Tail.OrdinalTo
	default:
		from = c.Tail.OrdinalFrom
	}
	msgs, err := ix.store.MessagesFrom(ctx, c.Conversation.ID, from)
	if err != nil {
		return err
	}
	ws := BuildWindows(c.Conversation.ID, c.Conversation.OwnerUserID, c.Tail, ExtractAll(msgs))
	// through is the highest ordinal actually read: the conversation is
	// pending again only when something lands past it, even if every message
	// read here extracted to no text and built no window.
	through := -1
	if len(msgs) > 0 {
		through = msgs[len(msgs)-1].Ordinal
	}
	// Route the empty case through WriteWindows too: it writes no rows but
	// still stamps derived_skip, so a flagged conversation whose messages
	// build no windows is never summarised.
	return ix.store.WriteWindows(ctx, c.Conversation.ID, ws, through)
}

// providerNamer is implemented by an Embedder that resolves user keys for a
// configured provider. A provider of "" means the endpoint uses only its own
// api_key_env and no user key is sent.
type providerNamer interface {
	Provider() string
}

// embedProvider returns the embedder's configured provider name, if any.
func embedProvider(emb Embedder) string {
	if p, ok := emb.(providerNamer); ok {
		return p.Provider()
	}
	return ""
}

// embedGroup is one (owner, key name) batch inside a fetched set of rows. One
// EMBEDDINGS request is sent per group so every request carries exactly one
// selection.
type embedGroup struct {
	owner   string
	keyName string
	items   []EmbedItem
	texts   []string
}

// groupEmbedItems splits items by (owner, key name), preserving first-seen
// order so a deterministic pending query gives a deterministic pass.
func groupEmbedItems(items []EmbedItem) []embedGroup {
	index := make(map[string]int, len(items))
	var groups []embedGroup
	for _, it := range items {
		key := it.OwnerUserID + "\x00" + it.KeyName
		gi, ok := index[key]
		if !ok {
			gi = len(groups)
			index[key] = gi
			groups = append(groups, embedGroup{owner: it.OwnerUserID, keyName: it.KeyName})
		}
		groups[gi].items = append(groups[gi].items, it)
		groups[gi].texts = append(groups[gi].texts, it.Text)
	}
	return groups
}

// embedSelectionContext attaches the group's owner and key selection to ctx.
// The provider's entry names the group's conversation-selected key; an empty
// name means the owner's default key, then central.
func embedSelectionContext(ctx context.Context, provider, owner, keyName string) context.Context {
	sel := providerkeys.Selection{}
	if provider != "" {
		sel[provider] = keyName
	}
	return providerkeys.WithSelection(ctx, owner, sel)
}

// embedPass embeds pending rows in batches of EmbedBatchSize, at most
// embedBatchesPerTick batches per pass so extraction and summaries are not
// starved. A fetched batch is grouped by (owner, key name) and each group is
// sent in requests carrying its selection, usually one (see embedGroup). With a provider configured, a group
// whose request fails is deferred out of the pending query (not dropped or
// marked done) and the pass CONTINUES with the other groups, so one owner's
// failing key can never starve another owner's work: a key failure
// (401/402/403 or key unavailable) blocks that key for one hour, any other
// group error defers it for embedGroupDefer. Without a provider every group
// spends the same endpoint credential, so a failure stops the pass for this
// tick.
func (ix *Indexer) embedPass(ctx context.Context) error {
	model := ix.embedder.Model()
	provider := embedProvider(ix.embedder)
	for i := 0; i < embedBatchesPerTick; i++ {
		if ctx.Err() != nil {
			return nil
		}
		var items []EmbedItem
		var err error
		if st, ok := ix.store.(OwnerlessUnusableUntilStore); ok {
			items, err = st.PendingEmbedsUntil(ctx, model, EmbedBatchSize, provider, ix.ownerlessUnusableUntil())
		} else {
			items, err = ix.store.PendingEmbeds(ctx, model, EmbedBatchSize, provider)
		}
		if err != nil {
			return err
		}
		if len(items) == 0 {
			return nil
		}
		for _, g := range groupEmbedItems(items) {
			if ctx.Err() != nil {
				return nil
			}
			gctx := embedSelectionContext(ctx, provider, g.owner, g.keyName)
			err, storeErr := ix.embedGroup(gctx, model, g)
			if storeErr != nil {
				return storeErr
			}
			if err != nil {
				if ctx.Err() != nil {
					return err
				}
				ix.stats.countEmbedError(err)
				if provider != "" {
					keyFailure := IsKeyFailure(err)
					ttl := embedGroupDefer
					if keyFailure {
						ttl = time.Hour
					}
					if g.owner == "" {
						// Ownerless rows use central and cannot have a block row.
						// Keep an in-memory deadline so the pending query stops
						// returning them and other users' rows are served.
						ix.markOwnerlessUnusable(time.Now().Add(ttl))
						ix.logger.Debug("recall embeddings: ownerless central key request failed; skipping ownerless work",
							"provider", provider, "key", keyFailureName(err, g.keyName), "key_failure", keyFailure)
						continue
					}
					if berr := ix.blockEmbedKey(ctx, provider, g, err, time.Now().Add(ttl)); berr != nil {
						ix.logger.Warn("recall embeddings: recording key block failed", "provider", provider, "error", berr)
					}
					ix.logger.Debug("recall embeddings: group request failed; deferred the group",
						"provider", provider, "key", keyFailureName(err, g.keyName), "key_failure", keyFailure)
					continue
				}
				return err
			}
		}
	}
	return nil
}

// embedGroup embeds g in requests of ix.embedRows rows and stores each answer
// before it sends the next, so what a failure leaves pending is only the rest.
func (ix *Indexer) embedGroup(ctx context.Context, model string, g embedGroup) (embedErr, storeErr error) {
	for from := 0; from < len(g.items); {
		to := min(from+ix.embedRows, len(g.items))
		began := time.Now()
		vecs, err := ix.embedder.Embed(ctx, g.texts[from:to])
		if err != nil {
			return err, nil
		}
		ix.embedRows = nextEmbedRows(ix.embedRows, to-from, time.Since(began))
		if err := ix.store.SetEmbeddings(ctx, model, g.items[from:to], vecs); err != nil {
			return nil, err
		}
		ix.stats.rowsEmbedded.Add(uint64(to - from))
		from = to
	}
	return nil, nil
}

// nextEmbedRows returns how many rows the next request carries after one of sent
// rows took took. It grows only after a full request that was well below the
// target: a short one says little about a longer one.
func nextEmbedRows(rows, sent int, took time.Duration) int {
	switch {
	case took > EmbedRequestTarget:
		return max(1, int(float64(sent)*float64(EmbedRequestTarget)/float64(took)))
	case sent >= rows && took <= EmbedRequestTarget/2:
		return min(EmbedBatchSize, rows*2)
	}
	return rows
}

// embedGroupDefer is how long a group whose embedding request failed with a
// non-key error (429, 5xx, transport) is left out of the pending query before
// it is retried. A key failure uses one hour instead.
const embedGroupDefer = 5 * time.Minute

// blockEmbedKey records the failed effective key until until: one hour for a
// key failure, embedGroupDefer for any other group error. Ownerless rows have
// no block row (they resolve to central). The name must be the EFFECTIVE name
// the pending queries filter blocks by: an error that names no key and a group
// with no explicit selection both spend the owner's default key (or central
// when none is set), so the store is asked for that name.
func (ix *Indexer) blockEmbedKey(ctx context.Context, provider string, g embedGroup, cause error, until time.Time) error {
	if g.owner == "" {
		return nil
	}
	return ix.store.BlockProviderKey(ctx, g.owner, provider, ix.embedGroupKeyName(ctx, provider, g, cause),
		embedFailureReason(cause), until)
}

// embedGroupKeyName names the key a failed embedding group spent: the name
// the error carries, else the group's explicit selection, else the store's
// effective name for the owner and provider (the owner's default, then
// central).
func (ix *Indexer) embedGroupKeyName(ctx context.Context, provider string, g embedGroup, cause error) string {
	var keyErr *KeyUnavailableError
	if errors.As(cause, &keyErr) && keyErr.Name != "" {
		return keyErr.Name
	}
	if g.keyName != "" {
		return g.keyName
	}
	if es, ok := ix.store.(EffectiveKeyNameStore); ok {
		if name, err := es.EffectiveProviderKeyName(ctx, g.owner, provider, g.keyName); err == nil && name != "" {
			return name
		} else if err != nil {
			ix.logger.Warn("recall embeddings: resolving the effective key name failed; blocking central",
				"provider", provider, "error", err)
		}
	}
	return providerkeys.Central
}

// embedFailureReason is the value-free reason stored on a block row for an
// embedding group failure: a key failure uses keyFailureReason; anything else
// names only the HTTP status when it has one.
func embedFailureReason(err error) string {
	if IsKeyFailure(err) {
		return keyFailureReason(err)
	}
	var statusErr httpStatusError
	if errors.As(err, &statusErr) {
		if status, _ := statusErr.HTTPStatus(); status != 0 {
			return fmt.Sprintf("upstream refused with HTTP %d", status)
		}
	}
	return "upstream error; deferred"
}

// keyFailureName is the effective key name a failure is attributed to: the
// error's own name when it carries one, else the group's requested name, else
// central.
func keyFailureName(err error, fallback string) string {
	var keyErr *KeyUnavailableError
	if errors.As(err, &keyErr) && keyErr.Name != "" {
		return keyErr.Name
	}
	if fallback != "" {
		return fallback
	}
	return providerkeys.Central
}

// keyFailureReason renders a short, value-free diagnostic for a key block
// row: the key's name for a KeyUnavailableError, the status for an upstream
// refusal, never an arbitrary error body.
func keyFailureReason(err error) string {
	if err == nil {
		return "key unavailable"
	}
	var statusErr httpStatusError
	if errors.As(err, &statusErr) {
		status, _ := statusErr.HTTPStatus()
		if status != 0 {
			return fmt.Sprintf("upstream refused with HTTP %d", status)
		}
	}
	return "key unavailable"
}

// keyFailureRef extracts the provider and effective key name a key failure
// names. ok is true for any key failure; provider or name may be empty when
// the error did not carry them.
func keyFailureRef(err error) (provider, name string, ok bool) {
	if !IsKeyFailure(err) {
		return "", "", false
	}
	var keyErr *KeyUnavailableError
	if errors.As(err, &keyErr) {
		return keyErr.Provider, keyErr.Name, true
	}
	return "", "", true
}

// summaryKeyRef names the provider and key a summary key failure blocked or
// would block, using the model's provider and the conversation's selected key
// as fallbacks when the error does not carry them.
func summaryKeyRef(err error, modelProvider string) (provider, name string, ok bool) {
	provider, name, ok = keyFailureRef(err)
	if !ok {
		return "", "", false
	}
	if provider == "" {
		provider = modelProvider
	}
	return provider, name, true
}

// keyBlockUntil is when a background key block expires.
func keyBlockUntil(now time.Time) time.Time { return now.Add(time.Hour) }
