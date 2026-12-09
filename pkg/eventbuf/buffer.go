// Package eventbuf coalesces externally-injected agent events — subagent
// transitions, budget warnings, executor loss — into debounced, batched frames
// so N events cost one model turn instead of N.
package eventbuf

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"go.graveland.dev/rafiki/pkg/clock"
	"go.graveland.dev/rafiki/pkg/inbox"
)

// ErrFragmentTooLarge reports a fragment longer than Config.MaxBytesPerFrag
// reaching PushDurable. It is a refusal, not a truncation: a caller that must
// answer its own sender (a webhook gateway) is answered with something the
// sender can fix, and a truncated frame would reach the agent broken — a
// notification cut before its closing tag is not a notification at all.
// Push, PushNow and PushSteer still truncate: their fragments are the daemon's
// own events, shaped where they are built, and never carry a frame that a cut
// would invalidate.
var ErrFragmentTooLarge = errors.New("eventbuf: fragment exceeds MaxBytesPerFrag")

// Config controls event buffer behaviour. Zero values are replaced with
// sensible defaults by New.
//
// The batch-shaping knobs (fragment count, total bytes) live in
// inbox.BatchConfig now: coalescing happens at delivery, over the rows, so the
// buffer has no batch to shape. What is left here is per-fragment truncation,
// which happens on the way IN — an oversized fragment must never reach the
// store in the first place.
type Config struct {
	Debounce        time.Duration // quiet window after last push before flush (default 5s)
	MaxWait         time.Duration // ceiling measured from first push (default 60s)
	MaxBytesPerFrag int           // max bytes per fragment before truncation (default 8192)
}

// FlushFn asks the owner to deliver whatever is queued for (childID, source).
//
// It carries no fragments: the rows ARE the batch, and the owner reads them
// from the inbox. orphans is the degraded path only — messages whose durable
// accept failed, which the owner injects directly so a database blip costs
// durability rather than the notification itself.
//
// An orphan is the whole inbox.Inbound that could not be stored, not just its
// text, so everything that shapes delivery travels with it — Mode above all.
// Reducing it to a string silently downgrades a PushSteer to a prompt exactly
// when the news is urgent enough to have been a steer. The owner is expected to
// run orphans through inbox.Coalesce like any other rows, so the degraded path
// gets the same grouping, caps and any-steer-makes-it-a-steer rule as the
// durable one rather than a second implementation that drifts.
type FlushFn func(childID, source string, orphans []inbox.Inbound)

// SteerFn reports whether a batch for (childID, source) that comes due while
// childID is mid-turn should be delivered into that turn rather than held for
// its end.
type SteerFn func(childID, source string) bool

// BusyFn reports whether childID is mid-turn. A flush is deferred while true.
type BusyFn func(childID string) bool

type bufKey struct {
	childID string
	source  string
}

type perKey struct {
	firstPushAt time.Time
	timer       clock.Timer
	dirty       bool            // something was accepted since the last flush
	deferred    bool            // a flush was withheld because the child was busy
	orphans     []inbox.Inbound // messages the store refused; delivered without durability
}

// Buffer schedules the delivery of externally-injected agent events. It keeps
// exactly what only it knows: when the quiet window elapsed, when the max-wait
// ceiling hit, and whether the child is mid-turn.
//
// It does NOT hold the events. Producers push pre-rendered fragments, which
// are persisted to the inbox on the way through; when the buffer decides it is
// time, FlushFn asks the owner to deliver the rows. That split is the point: a
// daemon that dies inside the quiet window used to lose the batch outright,
// and coalescing recomputed from the rows re-coalesces correctly on restart.
//
// A zero-value Config is not usable; construct via New.
type Buffer struct {
	mu       sync.Mutex
	cfg      Config
	clk      clock.Clock
	state    map[bufKey]*perKey
	flush    FlushFn
	busy     BusyFn
	steerOn  SteerFn
	steer    FlushFn
	onChange func(childID string)
	acc      inbox.Accepter
}

// New returns a Buffer using the given clock. Config fields that are zero are
// set to documented defaults. The returned buffer has no delivery function;
// call SetFlush, SetBusy and SetAccepter before use.
func New(cfg Config, clk clock.Clock) *Buffer {
	if cfg.Debounce <= 0 {
		cfg.Debounce = 5 * time.Second
	}
	if cfg.MaxWait <= 0 {
		cfg.MaxWait = 60 * time.Second
	}
	if cfg.MaxBytesPerFrag <= 0 {
		cfg.MaxBytesPerFrag = 8192
	}
	return &Buffer{
		cfg:   cfg,
		clk:   clk,
		state: make(map[bufKey]*perKey),
	}
}

// SetFlush registers the delivery callback. Must be called before any Push.
func (b *Buffer) SetFlush(fn FlushFn) {
	b.flush = fn
}

// SetBusy registers the busy check. Must be called before any Push whose
// target may be mid-turn.
func (b *Buffer) SetBusy(fn BusyFn) {
	b.busy = fn
}

// SetSteerWhenBusy lets a batch that comes due while its child is mid-turn be
// delivered as a steer through flush instead of being deferred to DrainIdle.
// eligible picks the (child, source) pairs this applies to; flush is the
// steer-mode counterpart of SetFlush.
//
// This is the decision point the debounce leaves open: coalescing still runs
// in full, and only when the batch is ready does the buffer choose between
// waiting for the turn to end and speaking into it. A coordinator that never
// ends its turn (it chains tool calls while it waits) would otherwise never
// hear that its children settled.
func (b *Buffer) SetSteerWhenBusy(eligible SteerFn, flush FlushFn) {
	b.steerOn = eligible
	b.steer = flush
}

// SetOnChange registers fn, called with childID whenever Pending(childID) may
// have changed: after a fragment is accepted (Push, PushNow, PushSteer) and
// after a flush clears a batch (fire, DrainIdle, Forget). fn must not block;
// the owner passes an enqueue. Must be called before any Push.
func (b *Buffer) SetOnChange(fn func(childID string)) {
	b.onChange = fn
}

// Pending reports whether childID has queued news not yet delivered: any
// perKey for the child that is dirty, whether it is waiting out its debounce
// or deferred because the child was busy. It is also true while an orphan is
// queued, since an orphan is news that never reached the store.
func (b *Buffer) Pending(childID string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	for bk, pk := range b.state {
		if bk.childID == childID && (pk.dirty || len(pk.orphans) > 0) {
			return true
		}
	}
	return false
}

// SetAccepter attaches the durable inbox. Until it is set, every Push is an
// orphan: still delivered, never persisted. That is the pre-durable-inbox
// behaviour and is what a unit test with no store gets.
func (b *Buffer) SetAccepter(a inbox.Accepter) { b.acc = a }

// MaxBytesPerFrag reports the per-fragment cap New resolved from Config. A
// producer whose own input caps are looser than this one (Notify: 16 KiB of
// encoded JSON against a default 8 KiB fragment) needs the number to explain
// ErrFragmentTooLarge to its sender in terms the sender can act on.
func (b *Buffer) MaxBytesPerFrag() int { return b.cfg.MaxBytesPerFrag }

// Push records a fragment for (childID, source) and arms the debounce.
//
// The fragment is persisted to the inbox BEFORE the timer is armed. That
// ordering is the whole feature: a daemon that dies inside the quiet window
// used to lose the batch outright, which is how a coordinator ended up waiting
// forever for a settle that had already happened.
//
// key is last-write-wins WITHIN (childID, source); key == "" accumulates.
// Coalescing itself happens at delivery, over the rows.
//
// Source names must not contain "::". A source that does is rejected with a
// warning log and the fragment is silently dropped.
func (b *Buffer) Push(childID, source, key, fragment string) {
	if !validSource(childID, source, "Push") {
		return
	}
	b.accept(childID, source, key, fragment, inbox.ModePrompt)
	b.mu.Lock()
	b.armLocked(childID, source)
	b.mu.Unlock()
	b.notify(childID)
}

// PushOrphan queues a prompt fragment for normal buffered delivery without
// touching the store. The caller owns any retry of durable acceptance.
func (b *Buffer) PushOrphan(childID, source, key, fragment string) {
	if !validSource(childID, source, "PushOrphan") {
		return
	}
	b.mu.Lock()
	b.addOrphanLocked(inbox.Inbound{
		ChildID: childID,
		Mode:    inbox.ModePrompt,
		Source:  source,
		Key:     key,
		Text:    truncate(fragment, b.cfg.MaxBytesPerFrag),
	})
	b.armLocked(childID, source)
	b.mu.Unlock()
	b.notify(childID)
}

// PushDurable is Push for a caller that must know the fragment is stored
// before it answers its own sender. It persists through the accepter and,
// on failure, returns the error WITHOUT falling back to an in-memory orphan
// and without arming the debounce — the caller reports the failure and its
// sender retries. On success it behaves exactly like Push.
// A source containing "::" is rejected with an error (Push only logs).
// With no accepter set it returns an error: there is nothing durable.
//
// An over-cap fragment is REFUSED (ErrFragmentTooLarge), never truncated — see
// the sentinel, and nothing is touched: no accept, no dirty, no timer.
func (b *Buffer) PushDurable(ctx context.Context, childID, source, key, fragment string) error {
	if err := sourceRejection(source); err != nil {
		return err
	}
	// Refused before the store is touched, and before any buffer state exists
	// to clean up. The boundary is inclusive: exactly MaxBytesPerFrag fits.
	if max := b.cfg.MaxBytesPerFrag; len(fragment) > max {
		return fmt.Errorf("%w: %d bytes exceeds the %d-byte limit for %s/%s", ErrFragmentTooLarge, len(fragment), max, childID, source)
	}
	// Read outside the lock for the same reason accept does: SetAccepter is
	// documented to run before any push.
	acc := b.acc
	if acc == nil {
		return errors.New("eventbuf: PushDurable requires an accepter; there is nothing durable to write to")
	}

	// The same row accept would have built, minus the orphan fallback.
	in := inbox.Inbound{
		ChildID: childID,
		Mode:    inbox.ModePrompt,
		Source:  source,
		Key:     key,
		Text:    fragment, // already bounded by the check above
	}
	if _, err := acc.Accept(ctx, in); err != nil {
		// No orphan, no dirty, no timer. The caller's sender owns the retry,
		// so a fragment queued here would be delivered twice on success.
		return fmt.Errorf("eventbuf: durable accept for %s/%s: %w", childID, source, err)
	}

	b.mu.Lock()
	b.keyLocked(bufKey{childID, source}).dirty = true
	b.armLocked(childID, source)
	b.mu.Unlock()
	b.notify(childID)
	return nil
}

// PushNow bypasses the DEBOUNCE but not the busy gate: a child mid-turn keeps
// the batch until DrainIdle.
//
// Use it for news that cannot wait for the next quiet window but does not
// invalidate the turn in progress — a budget warning, a subagent failure the
// coordinator will act on next turn.
func (b *Buffer) PushNow(childID, source, fragment string) {
	if !validSource(childID, source, "PushNow") {
		return
	}
	b.accept(childID, source, "", fragment, inbox.ModePrompt)
	b.fire(bufKey{childID, source}, false)
	b.notify(childID)
}

// PushSteer bypasses BOTH the debounce and the busy gate, and is accepted as a
// steer so the batch delivers into the turn already running. Any pending
// fragment for the same source rides along, because Coalesce reads every
// pending row for the group — and a group holding any steer delivers as a
// steer, which is how stickiness survives as data rather than buffer state.
//
// Reserve it for events that invalidate that turn: executor lost, budget
// exhausted mid-tool-call.
func (b *Buffer) PushSteer(childID, source, fragment string) {
	if !validSource(childID, source, "PushSteer") {
		return
	}
	b.accept(childID, source, "", fragment, inbox.ModeSteer)
	b.fire(bufKey{childID, source}, true)
	b.notify(childID)
}

// DrainIdle flushes every batch DEFERRED because childID was busy. Call it on
// the child's transition to idle.
//
// It deliberately leaves batches still inside their debounce window alone: a
// fragment pushed 200ms before turn-end would otherwise be delivered on its
// own, costing exactly the extra turn this package exists to avoid.
func (b *Buffer) DrainIdle(childID string) {
	var keys []bufKey
	b.mu.Lock()
	for bk, pk := range b.state {
		if bk.childID == childID && pk.deferred && pk.dirty {
			keys = append(keys, bk)
		}
	}
	b.mu.Unlock()
	for _, bk := range keys {
		b.fire(bk, true)
	}
}

// Forget discards childID's SCHEDULING state and stops its timers.
//
// The daemon calls this on child exit. Without it a child that dies mid-turn
// leaves its deferred state in the buffer forever: DrainIdle is the only thing
// that clears it and it only fires on an idle transition, which a dead child
// never makes.
//
// It does NOT discard messages: rows that made it into the store outlive the
// buffer, and what happens to THEM on exit is the controller's decision
// (Reset on exit, Drop when the child is forgotten for good) — not this
// package's. Orphans are different: they never reached the store (the durable
// accept failed), so THIS is the only copy, and deleting the perKey without
// handing them anywhere would silently discard exactly the fragments the
// orphan path exists to save — a child dying right after a database blip
// would lose them with no error and no trace. So any orphans queued for
// childID are flushed to the owner exactly as a live fire would, before their
// scheduling state is dropped.
func (b *Buffer) Forget(childID string) {
	type forgotten struct {
		source  string
		orphans []inbox.Inbound
	}
	b.mu.Lock()
	var toFlush []forgotten
	for bk, pk := range b.state {
		if bk.childID != childID {
			continue
		}
		if pk.timer != nil {
			pk.timer.Stop()
		}
		if len(pk.orphans) > 0 {
			toFlush = append(toFlush, forgotten{source: bk.source, orphans: pk.orphans})
		}
		delete(b.state, bk)
	}
	flush := b.flush
	b.mu.Unlock()

	// flush MUST run with b.mu released — same reason as fire's: it reaches
	// Controller.Send, a blocking write, and a producer pushing from inside
	// that path would deadlock on a re-entrant acquire.
	if flush != nil {
		for _, f := range toFlush {
			flush(childID, f.source, f.orphans)
		}
	}
	b.notify(childID)
}

// --- internal ---

// acceptTimeout bounds the durable write on the push path. A producer here is
// often the daemon's own status goroutine, so this must not become a place a
// slow database stalls child bookkeeping.
const acceptTimeout = 5 * time.Second

// sourceRejection returns why source cannot be used as an event-buffer source,
// or nil. It is the single source rule: Push logs and drops, PushDurable
// returns the error to a caller whose sender can retry.
func sourceRejection(source string) error {
	if !strings.Contains(source, "::") {
		return nil
	}
	return fmt.Errorf("eventbuf: source %q contains \"::\"", source)
}

func validSource(childID, source, op string) bool {
	if err := sourceRejection(source); err != nil {
		slog.Warn("eventbuf: push rejected — source name contains \"::\"",
			"op", op, "childId", childID, "source", source)
		return false
	}
	return true
}

// notify invokes the registered change callback with b.mu released. fn may
// re-enter the buffer (Pending, even Push) without deadlocking; that is why it
// runs outside the lock. onChange is written only by SetOnChange, which is
// documented to run before any Push, so reading it here needs no lock.
func (b *Buffer) notify(childID string) {
	if fn := b.onChange; fn != nil {
		fn(childID)
	}
}

// accept persists one fragment. A store failure is logged and the whole
// message is retained in memory as an orphan: losing durability is bad, losing
// the notification is worse — and an orphan that lost its Mode on the way out
// is a steer that no longer interrupts anything.
func (b *Buffer) accept(childID, source, key, fragment string, mode inbox.Mode) {
	// ID and AcceptedAt stay empty: the store assigns those, and this row
	// never reached it.
	in := inbox.Inbound{
		ChildID: childID,
		Mode:    mode,
		Source:  source,
		Key:     key,
		Text:    truncate(fragment, b.cfg.MaxBytesPerFrag),
	}

	if b.acc != nil {
		ctx, cancel := context.WithTimeout(context.Background(), acceptTimeout)
		_, err := b.acc.Accept(ctx, in)
		cancel()
		if err == nil {
			b.mu.Lock()
			b.keyLocked(bufKey{childID, source}).dirty = true
			b.mu.Unlock()
			return
		}
		slog.Warn("eventbuf: durable accept failed; delivering without durability",
			"childId", childID, "source", source, "mode", mode, "error", err)
	}

	b.mu.Lock()
	b.addOrphanLocked(in)
	b.mu.Unlock()
}

func (b *Buffer) addOrphanLocked(in inbox.Inbound) {
	pk := b.keyLocked(bufKey{in.ChildID, in.Source})
	pk.orphans = append(pk.orphans, in)
	pk.dirty = true
}

// keyLocked returns (creating if needed) the scheduling state for bk. Caller
// holds b.mu.
func (b *Buffer) keyLocked(bk bufKey) *perKey {
	pk := b.state[bk]
	if pk == nil {
		pk = &perKey{}
		b.state[bk] = pk
	}
	return pk
}

// armLocked (re)arms the debounce timer for (childID, source). Caller holds
// b.mu.
func (b *Buffer) armLocked(childID, source string) {
	now := b.clk.Now()
	bk := bufKey{childID, source}
	pk := b.keyLocked(bk)
	if pk.firstPushAt.IsZero() {
		pk.firstPushAt = now
	}
	if pk.timer != nil {
		pk.timer.Stop()
	}
	// Effective deadline: min(now+Debounce, firstPushAt+MaxWait).
	deadline := pk.firstPushAt.Add(b.cfg.MaxWait)
	if d := now.Add(b.cfg.Debounce); d.Before(deadline) {
		deadline = d
	}
	delay := deadline.Sub(now)
	if delay < 0 {
		delay = 0
	}
	bkCopy := bk // capture for closure
	pk.timer = b.clk.AfterFunc(delay, func() { b.fire(bkCopy, false) })
}

// fire attempts a flush for bk. forced skips the busy gate (DrainIdle has
// already established the child is idle; PushSteer deliberately interrupts).
//
// The busy check and the deferral happen under ONE lock hold: checking outside
// the lock and re-acquiring to mark deferred leaves a window where a concurrent
// DrainIdle finds nothing deferred, and the batch then sits with no armed timer
// until the child's next busy->idle cycle.
func (b *Buffer) fire(bk bufKey, forced bool) {
	b.mu.Lock()
	pk := b.state[bk]
	if pk == nil || !pk.dirty {
		b.mu.Unlock()
		return
	}
	steer := false
	if !forced && b.busy != nil && b.busy(bk.childID) {
		if b.steerOn == nil || b.steer == nil || !b.steerOn(bk.childID, bk.source) {
			pk.deferred = true
			b.mu.Unlock()
			return
		}
		steer = true
	}
	orphans := pk.orphans
	pk.orphans = nil
	pk.dirty = false
	pk.deferred = false
	pk.firstPushAt = time.Time{}
	if pk.timer != nil {
		pk.timer.Stop()
		pk.timer = nil
	}
	flush := b.flush
	if steer {
		flush = b.steer
	}
	b.mu.Unlock()

	// flush MUST run with b.mu released: it reaches Controller.Send, a
	// blocking write to a child, and a producer pushing an event from inside
	// that path would deadlock on a re-entrant acquire.
	if flush != nil {
		flush(bk.childID, bk.source, orphans)
	}
	// A batch was cleared, so Pending may have changed — notify after the
	// lock is released, same rule as flush.
	b.notify(bk.childID)
}

// truncate cuts s to maxBytes with a visible "…(truncated)" suffix.
func truncate(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	suffix := "…(truncated)"
	cut := maxBytes - len(suffix)
	if cut < 0 {
		cut = 0
	}
	return s[:cut] + suffix
}
