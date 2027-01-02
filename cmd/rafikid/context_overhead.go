// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/ctxbreakdown"
	"go.graveland.dev/rafiki/pkg/ctxoverheaddb"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/protocol"
)

const (
	// defaultContextOverheadWarning is the fraction of the model window above
	// which a request's overhead raises the Large warning.
	defaultContextOverheadWarning = 0.15
	// overheadObserveTimeout bounds one background measurement.
	overheadObserveTimeout = 10 * time.Second
	// overheadGrowMinBytes is the smallest absolute growth that can raise the
	// Grew warning, in addition to the relative floor.
	overheadGrowMinBytes = 20000
	// overheadLoadingKeyMarker keeps a prefix's first loading measurement in
	// its own row, so a later settled measurement of the same prefix is stored
	// and compared as its own measurement.
	overheadLoadingKeyMarker = ":loading"
)

// resolveContextOverheadWarning reads the overhead warning level. A fraction
// from 0 to 1 is used as given, 0 turns both overhead warnings off, and any
// other value falls back to the default.
func resolveContextOverheadWarning() float64 {
	v, err := strconv.ParseFloat(os.Getenv(paths.ContextOverheadWarning), 64)
	if err != nil || math.IsNaN(v) || v < 0 || v > 1 {
		return defaultContextOverheadWarning
	}
	return v
}

// overheadChild is one child's measurement state and coalescing flags.
type overheadChild struct {
	running bool
	again   bool

	// The last measurement this daemon remembers for the child. hasState stays
	// false until a measurement succeeds or a stored row seeds it, so an
	// unmeasured child's summary keeps context_overhead_tokens absent.
	key      string
	tokens   int64
	warning  string
	loading  bool
	hasState bool
}

// overheadObserver measures each agent's request overhead after a turn ends
// and remembers the latest result per child. Measurements run in one goroutine
// per child; calls arriving during a measurement coalesce into one more run.
type overheadObserver struct {
	c *Controller

	mu       sync.Mutex
	children map[string]*overheadChild

	// measureFn replaces measureOverhead in tests that need to hold or fail a
	// measurement.
	measureFn func(ctx context.Context, childID string) error

	// wg lets a test wait for the child's goroutine to finish. Production never
	// waits on it.
	wg sync.WaitGroup
}

func newOverheadObserver(c *Controller) *overheadObserver {
	return &overheadObserver{c: c, children: make(map[string]*overheadChild)}
}

// observe requests a measurement for childID and returns immediately. It
// starts at most one goroutine per child; a call while one is running marks
// that goroutine to run again once it finishes.
func (o *overheadObserver) observe(childID string) {
	if o == nil || o.c == nil || o.c.pool == nil || o.c.convs == nil || o.c.st == nil {
		return
	}
	snap, ok := o.c.st.Get(childID)
	if !ok || snap.Native || snap.Kind == protocol.KindScript {
		return
	}

	o.mu.Lock()
	// Re-check under the lock: drop runs after st.Delete, so a Close that
	// landed between the first check and here must not leave an entry behind.
	if snap, ok := o.c.st.Get(childID); !ok || snap.Native || snap.Kind == protocol.KindScript {
		o.mu.Unlock()
		return
	}
	if o.children == nil {
		o.children = make(map[string]*overheadChild)
	}
	ch := o.children[childID]
	if ch == nil {
		ch = &overheadChild{}
		o.children[childID] = ch
	}
	if ch.running {
		ch.again = true
		o.mu.Unlock()
		return
	}
	ch.running = true
	o.mu.Unlock()

	o.wg.Add(1)
	go o.run(childID)
}

// run performs measurements until no call arrived during the last one.
func (o *overheadObserver) run(childID string) {
	defer o.wg.Done()
	for {
		o.measureSafely(childID)
		o.mu.Lock()
		ch := o.children[childID]
		if ch == nil {
			o.mu.Unlock()
			return
		}
		if !ch.again {
			ch.running = false
			o.mu.Unlock()
			return
		}
		ch.again = false
		o.mu.Unlock()
	}
}

// measureSafely runs one bounded measurement. A panic or an error is logged
// and dropped: measuring never reaches a request or a turn.
func (o *overheadObserver) measureSafely(childID string) {
	defer func() {
		if r := recover(); r != nil {
			warnDBFailure("context overhead observation panicked", fmt.Errorf("panic: %T", r),
				"childId", childID, "panicType", fmt.Sprintf("%T", r))
		}
	}()
	ctx, cancel := context.WithTimeout(o.c.controlContext(), overheadObserveTimeout)
	defer cancel()
	fn := o.measureFn
	if fn == nil {
		fn = o.c.measureOverhead
	}
	if err := fn(ctx, childID); err != nil {
		errType := fmt.Sprintf("%T", err)
		var staged *overheadStageError
		if errors.As(err, &staged) {
			errType = fmt.Sprintf("%T", staged.err)
		}
		attrs := []any{"childId", childID, "errorType", errType}
		if staged != nil {
			attrs = append(attrs, "stage", staged.stage)
		}
		warnDBFailure("context overhead observation", err, attrs...)
	}
}

// overheadStageError names the step a measurement failed in, without putting
// any error text or content into the log line.
type overheadStageError struct {
	stage string
	err   error
}

func (e *overheadStageError) Error() string { return e.stage + ": " + e.err.Error() }
func (e *overheadStageError) Unwrap() error { return e.err }

func overheadStage(stage string, err error) error {
	if err == nil {
		return nil
	}
	return &overheadStageError{stage: stage, err: err}
}

// lastKey returns the measure key of the last remembered measurement, or ""
// when the child has none.
func (o *overheadObserver) lastKey(childID string) string {
	if o == nil {
		return ""
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	ch := o.children[childID]
	if ch == nil || !ch.hasState {
		return ""
	}
	return ch.key
}

// lastLoading reports whether the remembered measurement was taken while the
// conversation was still loading (fewer than three assistant messages).
func (o *overheadObserver) lastLoading(childID string) bool {
	if o == nil {
		return false
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	ch := o.children[childID]
	return ch != nil && ch.hasState && ch.loading
}

// matches reports whether the child's remembered measurement is exactly the
// given measure key and loading state.
func (o *overheadObserver) matches(childID, key string, loading bool) bool {
	if o == nil {
		return false
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	ch := o.children[childID]
	return ch != nil && ch.hasState && ch.key == key && ch.loading == loading
}

// state returns the child's remembered overhead total and warning. ok is false
// until the child has been measured or seeded from a stored row.
func (o *overheadObserver) state(childID string) (tokens int64, warning string, ok bool) {
	if o == nil {
		return 0, "", false
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	ch := o.children[childID]
	if ch == nil || !ch.hasState {
		return 0, "", false
	}
	return ch.tokens, ch.warning, true
}

// setState records the result of a measurement. A child forgotten while it ran
// stays forgotten: the entry is created only while the child is still live.
func (o *overheadObserver) setState(childID, key string, tokens int64, warning string, loading bool) {
	if o == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	ch := o.children[childID]
	if ch == nil {
		if o.c == nil || o.c.st == nil {
			return
		}
		if _, ok := o.c.st.Get(childID); !ok {
			return
		}
		if o.children == nil {
			o.children = make(map[string]*overheadChild)
		}
		ch = &overheadChild{}
		o.children[childID] = ch
	}
	ch.key = key
	ch.tokens = tokens
	ch.warning = warning
	ch.loading = loading
	ch.hasState = true
}

// drop forgets a child's measurement state and coalescing flags.
func (o *overheadObserver) drop(childID string) {
	if o == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	delete(o.children, childID)
}

// seed fills the state once from stored rows, skipping children that already
// have state so a measurement racing the boot walk is not overwritten.
func (o *overheadObserver) seed(rows map[string]ctxoverheaddb.Row) {
	if o == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.children == nil {
		o.children = make(map[string]*overheadChild)
	}
	for childID, row := range rows {
		ch := o.children[childID]
		if ch == nil {
			ch = &overheadChild{}
			o.children[childID] = ch
		}
		if ch.hasState {
			continue
		}
		ch.key = row.MeasureKey
		ch.tokens = row.OverheadTokens
		ch.warning = row.Warning
		ch.loading = row.Loading
		ch.hasState = true
	}
}

// seedContextOverhead fills the observer from each live child's newest stored
// row after the boot walk loads the children.
func (c *Controller) seedContextOverhead(ctx context.Context) {
	if c.pool == nil || c.overhead == nil || c.st == nil {
		return
	}
	snaps := c.st.List()
	ids := make([]string, 0, len(snaps))
	for _, s := range snaps {
		if s.Native || s.Kind == protocol.KindScript {
			continue
		}
		ids = append(ids, s.ChildID)
	}
	if len(ids) == 0 {
		return
	}
	qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	rows, err := ctxoverheaddb.New(c.pool).LatestByChild(qctx, ids)
	if err != nil {
		warnDBFailure("context overhead seed", err)
		return
	}
	c.overhead.seed(rows)
}

// measureOverhead records one measurement for a child's newest completed turn.
// It stops when the turn names no request envelope or the child already holds
// the same settled measurement for this prefix and root.
func (c *Controller) measureOverhead(ctx context.Context, childID string) error {
	snap, ok := c.st.Get(childID)
	if !ok || snap.Native || snap.Kind == protocol.KindScript {
		return nil
	}
	convID, err := c.lookupChildConversation(ctx, snap)
	if err != nil {
		return overheadStage("conversation lookup", err)
	}
	if convID == "" {
		return nil
	}
	store := ctxoverheaddb.New(c.pool)
	turn, ok, err := store.LastTurn(ctx, convID)
	if err != nil {
		return overheadStage("last turn", err)
	}
	if !ok || turn.PrefixKey == "" {
		return nil
	}
	path, err := c.convs.Open(convID).RequestAt(ctx, turn.HeadID, turn.TrimFrom, turn.TrimTo)
	if err != nil {
		return overheadStage("request path", err)
	}
	rootID := ""
	if len(path) > 0 {
		rootID = path[0].ID
	}
	baseKey := turn.PrefixKey + ":" + rootID
	// Skip before measuring only when a settled measurement already holds this
	// prefix and root. A loading measurement re-measures until it settles, so
	// the first real growth in a session is still compared.
	if c.overhead.matches(childID, baseKey, false) {
		return nil
	}
	envelope, ok, err := store.Envelope(ctx, convID, turn)
	if err != nil {
		return overheadStage("envelope", err)
	}
	if !ok {
		return nil
	}
	report, err := ctxbreakdown.Measure(envelope, path, turn.PromptTokens)
	if err != nil {
		return overheadStage("measure", err)
	}
	measureKey := baseKey
	if report.Loading {
		measureKey += overheadLoadingKeyMarker
	}
	if c.overhead.matches(childID, measureKey, report.Loading) {
		return nil
	}

	window, _, known := c.childContextWindow(snap)
	if !known {
		window = 0
	}
	// The signature covers the selection the running claude process was
	// LAUNCHED with, not the stored one: between an operator's edit and its
	// relaunch the requests still carry the old tools.
	launched, _ := c.launchedClaudeSelection(childID)
	signature := overheadSignature(snap, launched)
	var own []ctxoverheaddb.Row
	if !report.Loading {
		rows, err := store.InConversation(ctx, convID)
		if err != nil {
			return overheadStage("own rows", err)
		}
		// Only measurements of the SAME launch settings may be grown from: an
		// edited selection starts a new signature, so the first measurement
		// under it has no earlier row to grow from and later growth is still
		// reported. A fundi child's signature is empty in every row, so its
		// comparison is unchanged.
		own = overheadRowsWithSignature(rows, signature)
	}
	var prev []ctxoverheaddb.Row
	if signature != "" {
		prev, err = store.PreviousLaunch(ctx, signature, convID)
		if err != nil {
			return overheadStage("previous launch", err)
		}
	}
	warning := overheadWarning(report, window, c.contextOverheadWarning, own, prev)

	groups := make([]ctxbreakdown.Group, 0, len(report.Groups))
	for _, g := range report.Groups {
		if g.Section == "overhead" {
			groups = append(groups, g)
		}
	}
	raw, err := json.Marshal(groups)
	if err != nil {
		return overheadStage("store groups", err)
	}
	if _, err := store.Insert(ctx, ctxoverheaddb.Row{
		ConversationID: convID,
		ChildID:        childID,
		MeasureKey:     measureKey,
		Signature:      signature,
		Loading:        report.Loading,
		OverheadTokens: report.OverheadTokens,
		Groups:         raw,
		Warning:        warning,
	}); err != nil {
		return overheadStage("insert", err)
	}
	c.overhead.setState(childID, measureKey, report.OverheadTokens, warning, report.Loading)
	return nil
}

// overheadSignature identifies the tool and machine settings a claude launch
// was started with, so a later launch can be compared with it. The claude
// selection is the one the running process was LAUNCHED with (the lists nil
// absent distinct from empty none), never the stored one: between an edit and
// its relaunch the requests still carry the old tools. The payload carries
// seven settings elements for a launch with no edited gateway server list, and
// the launched gateway list is an eighth present only when that list is an
// edit (nil absent, a non-nil empty list none), so editing the gateway list is
// a new signature and a launch without one is the seven-element signature. A
// fundi child's tools come from its preset, which the row does not store, so
// its signature is empty.
func overheadSignature(snap childstore.Snapshot, launched claudeLaunchSelection) string {
	if snap.Kind != protocol.KindClaude {
		return ""
	}
	_, parented := childstore.ParentLabel(snap.Labels)
	servers := make([]string, len(snap.MCPServers))
	copy(servers, snap.MCPServers)
	sort.Strings(servers)
	payloadItems := []any{
		snap.OwnerUserID,
		bindingOf(snap).executor,
		snap.WorkspaceTools,
		!parented,
		servers,
		overheadSelectionList(launched.servers),
		overheadSelectionList(launched.tools),
	}
	// An unedited launch's payload has seven elements; the gateway list is an
	// eighth, present only when the launched list is an edit.
	if launched.gateway != nil {
		payloadItems = append(payloadItems, overheadSelectionList(launched.gateway))
	}
	payload, err := json.Marshal(payloadItems)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

// overheadSelectionList keeps absent and empty distinct in the signature
// payload: a nil list marshals as null and an empty one as [].
func overheadSelectionList(xs []string) []string {
	if xs == nil {
		return nil
	}
	out := make([]string, len(xs))
	copy(out, xs)
	return out
}

// overheadRowsWithSignature keeps the rows recorded under signature. An empty
// signature (a fundi child) matches the rows it always did.
func overheadRowsWithSignature(rows []ctxoverheaddb.Row, signature string) []ctxoverheaddb.Row {
	kept := make([]ctxoverheaddb.Row, 0, len(rows))
	for _, row := range rows {
		if row.Signature == signature {
			kept = append(kept, row)
		}
	}
	return kept
}

// baselineGroup is one baseline's view of a group: its largest recorded size
// and that record's tokens and count.
type baselineGroup struct {
	bytes  int64
	tokens int64
	count  int
}

// baselineOverheadGroup returns the largest recorded copy of the group with
// this kind and name across rows. A group missing from the baseline reads as
// zero.
func baselineOverheadGroup(rows []ctxoverheaddb.Row, kind, name string) baselineGroup {
	var best baselineGroup
	found := false
	for _, row := range rows {
		var groups []ctxbreakdown.Group
		if len(row.Groups) == 0 || json.Unmarshal(row.Groups, &groups) != nil {
			continue
		}
		for _, g := range groups {
			if g.Section != "overhead" || g.Kind != kind || g.Name != name {
				continue
			}
			if !found || g.Bytes > best.bytes {
				best = baselineGroup{bytes: g.Bytes, tokens: g.Tokens, count: g.Count}
				found = true
			}
		}
	}
	return best
}

// overheadWarning is the pure comparison behind the two overhead warnings. A
// level of 0 turns both off. Large needs a known window; Grew compares each
// overhead group with the largest recorded size in the conversation's earlier
// non-loading rows and in the previous launch, and reports the largest growth.
func overheadWarning(cur *ctxbreakdown.Report, window int, level float64, own, prev []ctxoverheaddb.Row) string {
	if cur == nil || level <= 0 {
		return ""
	}
	var parts []string
	if window > 0 && float64(cur.OverheadTokens) > level*float64(window) {
		pct := int(math.Round(100 * float64(cur.OverheadTokens) / float64(window)))
		parts = append(parts, fmt.Sprintf("overhead is %d%% of the context window (%s tokens)",
			pct, formatOverheadTokens(cur.OverheadTokens)))
	}

	var baselines [][]ctxoverheaddb.Row
	if !cur.Loading {
		settled := make([]ctxoverheaddb.Row, 0, len(own))
		for _, row := range own {
			if !row.Loading {
				settled = append(settled, row)
			}
		}
		if len(settled) > 0 {
			baselines = append(baselines, settled)
		}
	}
	if len(prev) > 0 {
		baselines = append(baselines, prev)
	}

	var (
		bestDelta int64
		bestGroup *ctxbreakdown.Group
		bestBase  baselineGroup
	)
	if len(baselines) > 0 {
		for i := range cur.Groups {
			g := &cur.Groups[i]
			if g.Section != "overhead" {
				continue
			}
			for _, rows := range baselines {
				base := baselineOverheadGroup(rows, g.Kind, g.Name)
				delta := g.Bytes - base.bytes
				if delta < overheadGrowMinBytes || delta*4 < base.bytes {
					continue
				}
				if bestGroup == nil || delta > bestDelta {
					bestDelta = delta
					bestGroup = g
					bestBase = base
				}
			}
		}
	}
	if bestGroup != nil {
		subject := bestGroup.Name
		if subject == "" {
			subject = bestGroup.Kind
		}
		bracket := ""
		if bestGroup.Count > bestBase.count {
			bracket = fmt.Sprintf(" (+%d %s)", bestGroup.Count-bestBase.count, bestGroup.Kind)
		}
		parts = append(parts, fmt.Sprintf("%s grew from %s to %s tokens%s",
			subject, formatOverheadTokens(bestBase.tokens), formatOverheadTokens(bestGroup.Tokens), bracket))
	}
	return strings.Join(parts, "; ")
}

// formatOverheadTokens renders a token count the way the cockpit's context
// readout does: thousands as a whole k suffix, else the raw number.
func formatOverheadTokens(n int64) string {
	if n >= 1000 {
		return strconv.FormatInt(n/1000, 10) + "k"
	}
	return strconv.FormatInt(n, 10)
}

// applyContextOverhead fills the two summary fields from the child's in-memory
// measurement state. An unmeasured child keeps the tokens field absent.
func (c *Controller) applyContextOverhead(sum *protocol.ChildSummary, childID string) {
	if c == nil || c.overhead == nil || sum == nil {
		return
	}
	tokens, warning, ok := c.overhead.state(childID)
	if !ok {
		return
	}
	sum.ContextOverheadTokens = &tokens
	sum.ContextOverheadWarning = warning
}

var _ connectapi.ContextBreakdowner = (*Controller)(nil)

// ContextBreakdown satisfies connectapi.ContextBreakdowner. It measures the
// child's last completed request from stored data and stores nothing.
func (c *Controller) ContextBreakdown(ctx context.Context, childID string) (*rafikiv1.GetContextBreakdownResponse, error) {
	if c.st == nil {
		return nil, nil
	}
	snap, ok := c.st.Get(childID)
	if !ok {
		return nil, &connectapi.ControllerError{
			Code:    protocol.ErrChildNotFound,
			Message: "child not found: " + childID,
		}
	}
	if c.pool == nil || c.convs == nil {
		return nil, nil
	}
	convID, err := c.lookupChildConversation(ctx, snap)
	if err != nil {
		return nil, err
	}
	if convID == "" {
		return nil, nil
	}
	store := ctxoverheaddb.New(c.pool)
	turn, ok, err := store.LastTurn(ctx, convID)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}
	envelope, ok, err := store.Envelope(ctx, convID, turn)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}
	path, err := c.convs.Open(convID).RequestAt(ctx, turn.HeadID, turn.TrimFrom, turn.TrimTo)
	if err != nil {
		return nil, err
	}
	report, err := ctxbreakdown.Measure(envelope, path, turn.PromptTokens)
	if err != nil {
		return nil, err
	}
	window, _, known := c.childContextWindow(snap)
	if !known {
		window = 0
	}
	_, warning, _ := c.overhead.state(childID)
	// The warning threshold is independent of the measured request: resolve the
	// compaction floor even when the last prompt was below the base level.
	warningTokens := int64(0)
	if level, _, ok := c.contextWarningLevel(ctx, snap, childID, -1); ok && level > 0 {
		// The level is a float because the sample fires on
		// float64(prompt) >= threshold, so a fractional threshold fires on
		// its ceiling. Reporting the truncated floor would name a prompt at
		// which nothing fires.
		warningTokens = int64(math.Ceil(level))
	}
	out := &rafikiv1.GetContextBreakdownResponse{
		PromptTokens:         report.PromptTokens,
		OverheadTokens:       report.OverheadTokens,
		ContextWindow:        int32(window),
		ContextWarningTokens: warningTokens,
		Warning:              warning,
	}
	for _, g := range report.Groups {
		cg := &rafikiv1.ContextGroup{
			Section: g.Section,
			Kind:    g.Kind,
			Name:    g.Name,
			Count:   int32(g.Count),
			Bytes:   g.Bytes,
			Tokens:  g.Tokens,
		}
		for _, it := range g.Items {
			cg.Items = append(cg.Items, &rafikiv1.ContextItem{
				Name:   it.Name,
				Count:  int32(it.Count),
				Bytes:  it.Bytes,
				Tokens: it.Tokens,
			})
		}
		out.Groups = append(out.Groups, cg)
	}
	for _, l := range report.Largest {
		out.Largest = append(out.Largest, &rafikiv1.ContextLargest{
			Ordinal: int32(l.Ordinal),
			Label:   l.Label,
			Bytes:   l.Bytes,
			Tokens:  l.Tokens,
		})
	}
	return out, nil
}
