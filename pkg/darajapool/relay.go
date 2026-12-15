// SPDX-License-Identifier: Apache-2.0

package darajapool

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/durationpb"

	"go.graveland.dev/rafiki/pkg/darajapb"
	"go.graveland.dev/rafiki/pkg/darajapb/darajapbconnect"
)

// ErrNoRelayStream means the pool cannot serve the child yet — no daraja
// connection exists for childID.
var ErrNoRelayStream = errors.New("darajapool: no active daraja connection")

// subscriberBuffer is a live subscriber's channel capacity. Beyond it the
// fan drops events for that subscriber (select-default below) rather than
// stall the receive loop — the pre-existing slow-subscriber contract, which
// the replay belt does not change: replay fills a subscriber's channel up
// front and everything after is live, subject to the same bound.
const subscriberBuffer = 64

// relayReplayMax bounds the pool's pre-subscribe replay belt, in events per
// child. One event is at most daraja's stdout chunk (32 KiB, stdoutChunk in
// pkg/daraja), so the worst case is ~8 MiB transiently per child — and the
// belt only holds events broadcast while nobody was subscribed, which in a
// healthy lifecycle is the microseconds between a holder opening and
// Runner.pump's Watch (or, for a script that outran the pump, the whole
// script: a handful of frames). Overflow drops the OLDEST events, never the
// newest: the belt's whole job is to carry the terminal Exited event a
// script's settle needs, and a terminal event is by definition the last one.
const relayReplayMax = 256

// ─── relay holder ──────────────────────────────────────────────────────────────

// relayHolder owns the ONE Relay stream for a child. It runs a receive loop
// and fans outgoing events to any number of subscribers (Watch RPCs).
//
// Send serialises writes through the holder; the receive loop drives fan-out.
// Each reconnect opens a new stream and publishes its holder together with
// the new client in Pool.installLive.
type relayHolder struct {
	childID string
	client  darajapbconnect.DarajaServiceClient
	stream  *connect.BidiStreamForClient[darajapb.RelayRequest, darajapb.RelayResponse] // nil until startIn succeeds
	ctx     context.Context
	cancel  context.CancelFunc

	// onDone fires exactly once when the recvLoop exits (either from stream
	// error or context cancellation). Used by the pool to signal that the
	// underlying connection lifecycle has ended.
	onDone func()

	mu     sync.Mutex // protects closing and fanOut
	closed bool       // true after shutdown; no new ops
	fanOut map[chan *fanEvent]struct{}

	// pool back-reference for the replay belt. Nil on standalone test
	// holders, which then have no belt: a subscriber-less broadcast is
	// dropped, the pre-belt behaviour.
	pool *Pool
	// Reject late events from a revoked or displaced upgraded connection.
	reconnectCredential string
}

type fanEvent struct {
	resp *darajapb.RelayResponse
	err  error
}

// Response returns the relay response payload, or nil if this event carries an error.
func (e *fanEvent) Response() *darajapb.RelayResponse { return e.resp }

// Err returns the stream error, or nil on success.
func (e *fanEvent) Err() error { return e.err }

func newRelayHolder(childID string, cli darajapbconnect.DarajaServiceClient, pool *Pool) *relayHolder {
	ctx, cancel := context.WithCancel(context.Background())
	return &relayHolder{
		childID: childID,
		client:  cli,
		ctx:     ctx,
		cancel:  cancel,
		fanOut:  make(map[chan *fanEvent]struct{}),
		pool:    pool,
		closed:  false,
	}
}

// newRelayHolderWithCtx creates a holder whose ctx/cancel are supplied by the
// caller. Used by pool.handleConn so teardown cancels the holder's context.
// onDone can be nil.
func newRelayHolderWithCtx(
	childID string,
	cli darajapbconnect.DarajaServiceClient,
	ctx context.Context,
	cancel context.CancelFunc,
	onDone func(),
	pool *Pool,
) *relayHolder {
	return &relayHolder{
		childID: childID,
		client:  cli,
		ctx:     ctx,
		cancel:  cancel,
		fanOut:  make(map[chan *fanEvent]struct{}),
		onDone:  onDone,
		pool:    pool,
		closed:  false,
	}
}

// subscribe attaches a belt-consuming subscriber: events broadcast before
// this subscribe are replayed from the pool's belt into the channel first,
// and the belt is drained by taking it (one-shot). This is the runner's
// pump's path — belt consumption is pump-ONLY; see Pool.WatchLive for the
// admin surface's live-only variant. Must be called on a holder RelayFor
// returned (the holder validates client identity at every call site).
//
// The replay is one-shot — see the Pool belt's doc comment for why that is
// safe for claude. The channel is sized to hold the whole replay plus the
// live subscriberBuffer,
// so the replay sends cannot block; they run under h.mu because a broadcast
// racing between the unlock and the replay sends would otherwise land a live
// event in the channel AHEAD of the buffered ones and invert the order the
// runner (and TakeResetPending's ordering argument) depends on.
//
// A CLOSED holder returns a closed channel (not nil): the caller's drain
// treats it as holder teardown and re-Watches, which is what lets the pump
// recover onto the belt's stashed events or the next connection instead of
// parking forever on an unreadable channel.
func (h *relayHolder) subscribe() (<-chan *fanEvent, func()) {
	return h.subscribeBelt(true)
}

// subscribeLive is subscribe WITHOUT the belt: the subscriber gets live
// events from here on and never anything that was buffered before it
// attached. This is the admin surface's path (Pool.WatchLive → the
// DarajaWatch RPC): an admin watch must never drain the belt, because the
// belt exists to carry a script's terminal Exited to the runner's settle —
// consumed by an admin, the pump re-strands the child exactly as before the
// belt existed.
func (h *relayHolder) subscribeLive() (<-chan *fanEvent, func()) {
	return h.subscribeBelt(false)
}

func (h *relayHolder) subscribeBelt(takeBelt bool) (<-chan *fanEvent, func()) {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		closedCh := make(chan *fanEvent)
		close(closedCh)
		return closedCh, func() {}
	}
	var replay []fanEvent
	if takeBelt && h.pool != nil {
		replay = h.pool.takeReplayFor(h.childID, h.reconnectCredential)
	}
	ch := make(chan *fanEvent, subscriberBuffer+len(replay))
	h.fanOut[ch] = struct{}{}
	for i := range replay {
		ch <- &replay[i]
	}
	h.mu.Unlock()
	return ch, func() {
		h.mu.Lock()
		delete(h.fanOut, ch)
		h.mu.Unlock()
	}
}

// startIn launches the receive loop and bounds how long the initial open may
// take. The stream itself runs on h.ctx, not this one — this
// one gets cancelled by the caller as soon as startIn returns, and a bidi
// stream's context is its whole lifetime, not just its opening.
//
// connect-go's CallBidiStream does not send request headers until the first
// Send; Send(nil) is the same idiom its own CallServerStream and
// CallBidiStreamSimple use to open a stream with no initial payload.
func (h *relayHolder) startIn(ctx context.Context) error {
	stream := h.client.Relay(h.ctx)
	sendErr := make(chan error, 1)
	go func() { sendErr <- stream.Send(nil) }()
	select {
	case err := <-sendErr:
		if err != nil {
			return fmt.Errorf("open relay stream: %w", err)
		}
	case <-ctx.Done():
		return fmt.Errorf("open relay stream: %w", ctx.Err())
	}
	h.mu.Lock()
	h.stream = stream
	h.mu.Unlock()
	go h.recvLoop(stream)
	return nil
}

// recvLoop reads from the daemon→daraja RelayResponse side and fans out.
// Runs on a dedicated goroutine started by startIn.
func (h *relayHolder) recvLoop(stream *connect.BidiStreamForClient[darajapb.RelayRequest, darajapb.RelayResponse]) {
	defer func() {
		h.shutdown()
		if h.onDone != nil {
			h.onDone()
		}
	}()

	for {
		resp, err := stream.Receive()
		if err != nil {
			h.broadcast(fanEvent{err: err})
			return
		}
		h.broadcast(fanEvent{resp: resp})
	}
}

// broadcast delivers ev to every subscriber. If a channel blocks (subscriber
// not reading), the fan skips that subscriber rather than stalling the loop.
// With no subscriber attached, the event goes to the pool's replay belt
// instead of being dropped — see the belt's doc comment on Pool.
func (h *relayHolder) broadcast(ev fanEvent) {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	if len(h.fanOut) == 0 {
		if h.pool != nil {
			h.pool.stashReplayFor(h.childID, h.reconnectCredential, ev)
		}
		h.mu.Unlock()
		return
	}
	for ch := range h.fanOut {
		select {
		case ch <- &ev:
		default:
			// Subscriber is slow — drop this event for them. The holder still
			// runs, so stdin keeps flowing and daraja's stash preserves order.
		}
	}
	h.mu.Unlock()
}

// shutdown closes the holder's ctx, marks it closed, cancels the stream, and
// closes all subscriber channels. Idempotent.
func (h *relayHolder) shutdown() {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	h.closed = true
	for ch := range h.fanOut {
		close(ch)
		delete(h.fanOut, ch)
	}
	stream := h.stream // capture under lock
	h.mu.Unlock()

	// Cancel before closing either half. CloseResponse can wait for the
	// first response headers; a quiet host holding Relay open to protect
	// its Shutdown ACK may never send them. The canceled request unblocks
	// cleanup so serve can close this holder's socket.
	h.cancel()
	if stream != nil {
		_ = stream.CloseRequest()
		_ = stream.CloseResponse()
	}
}

// writeStdin sends data to daraja's stdin on the shared stream. Serialised
// against other writes and against shutdown. Callers must hold a valid holder
// (RelayFor validated client identity).
func (h *relayHolder) writeStdin(data []byte) error {
	if h.stream == nil {
		return fmt.Errorf("relay stream not opened")
	}
	req := &darajapb.RelayRequest{Stdin: data}
	if err := h.stream.Send(req); err != nil {
		return fmt.Errorf("relay send: %w", err)
	}
	return nil
}

// stop tears down the holder entirely (used on client mismatch / reconnect).
func (h *relayHolder) stop() {
	h.shutdown()
}

// ─── Pool extensions ──────────────────────────────────────────────────────────

// The replay belt. The pool's replay map holds, per child, the events
// broadcast while NO subscriber was attached — the drop window the fan used
// to have: a broadcast to a zero-subscriber set vanished, so a script whose
// driver set its result and exited before the daemon-side pump's first Watch
// could lose its Exited event and strand the child row as `streaming`
// forever. The belt lives on the POOL, not the holder, because the dangerous
// window is exactly the one where the holder DIES before any subscribe:
// daraja exits with a fast script (one Exited, done closes, process exit),
// the connection goes down, the holder is torn down — and a holder-owned
// buffer would be dropped with it. The first subscribe after a gap replays
// the belt in order and clears it. The belt is also DROPPED whole wherever
// the child is torn down deliberately — retire (terminal exit or launch
// timeout) and the controller's Kill/Close, next to the registry's Forget
// (`DropReplay`) — so a killed or forgotten child's events cannot leak across
// children or be revived by a later Watch.
//
// The replay is one-shot, NOT kind-aware, and NOT drain-on-consume, and that
// is what makes it safe for claude:
//
//   - Events enter the belt only from a holder with zero subscribers, and the
//     runner's pump (the production subscriber) subscribes exactly once per
//     holder — drain only returns on holder teardown or stream error, and a
//     re-Watch then lands on a FRESH holder or the belt itself. An event is
//     therefore either delivered live to a subscriber or buffered for the
//     next one, never both: no frame can reach the claude translator twice.
//     A reconnect's replay carries only post-disconnect events for the same
//     reason. The safety argument is ORDER + ONE-SHOT, never a claim about
//     which frames the belt can hold: across a disconnect gap the belt CAN
//     hold post-prompt frames (claude may have been mid-turn when the relay
//     dropped), but they are delivered in their original broadcast order
//     ahead of the live events that followed them, on the same single
//     ordered stream pkg/child reads — the translator sees the exact
//     sequence an unbroken subscription would have shown, so
//     TakeResetPending's ordering argument is unchanged.
//   - Belt consumption is PUMP-ONLY. The pump's Watch (below) is the only
//     path that drains the belt — the belt exists to carry a script's
//     terminal Exited to the runner's settle, and anything else that took it
//     would re-strand the child. The DarajaWatch admin RPC goes through
//     WatchLive, which never serves the belt: an admin watch landing in the
//     pump's re-Watch backoff (holder dead, belt non-empty) sees no buffered
//     events, gets live events only, and leaves the belt for the pump. What
//     the admin misses while unsubscribed is dropped FOR it, never taken
//     from the pump.
//   - Overflow (relayReplayMax) drops the OLDEST events, keeping the
//     terminal one; a belt handed to a Watch that has no live connection
//     delivers its events exactly once (the channel closes after) — there
//     is no replay target left afterward, matching the pre-belt semantics of
//     a torn-down holder.

// stashReplayFor appends to the child's belt only for the current generation,
// bounded by relayReplayMax with drop-oldest overflow. The caller holds
// holder.mu; the lock order is holder.mu → p.mu → reg.mu.
func (p *Pool) stashReplayFor(childID, credential string, ev fanEvent) {
	p.mu.Lock()
	if credential != "" && !p.reg.CheckCredential(credential, childID) {
		p.mu.Unlock()
		return
	}
	p.replay[childID] = append(p.replay[childID], ev)
	if over := len(p.replay[childID]) - relayReplayMax; over > 0 {
		// Drop-oldest: copy the surviving tail over the head in place
		// (overlapping copy is safe). Keeps the newest relayReplayMax
		// events, the terminal one included.
		copy(p.replay[childID], p.replay[childID][over:])
		p.replay[childID] = p.replay[childID][:relayReplayMax]
	}
	p.mu.Unlock()
}

// takeReplay drains and returns the child's belt for replay into a fresh
// subscriber's channel. The caller must hold the holder's mutex, and must
// replay everything returned into a channel sized subscriberBuffer+len —
// both guarantee no belt event can be skipped past or re-buffered.
func (p *Pool) takeReplayFor(childID, credential string) []fanEvent {
	p.mu.Lock()
	defer p.mu.Unlock()
	if credential != "" && !p.reg.CheckCredential(credential, childID) {
		return nil
	}
	evts := p.replay[childID]
	delete(p.replay, childID)
	return evts
}

// takeReplayChan hands the child's belt over when there is no live
// connection to subscribe to: a channel pre-loaded with the belt (in order)
// and then closed — the Watch consumer reads the events, and the close is
// the usual "holder torn down" signal that makes Runner.pump re-Watch. Only
// events that were never delivered to anyone are here, so this is the last
// copy that will ever exist for them.
func (p *Pool) takeReplayChan(childID string, digest *[sha256.Size]byte) (<-chan *fanEvent, bool) {
	p.mu.Lock()
	if digest != nil && !p.reg.isLaunch(childID, *digest) {
		p.mu.Unlock()
		return nil, false
	}
	evts := p.replay[childID]
	delete(p.replay, childID)
	p.mu.Unlock()
	if len(evts) == 0 {
		return nil, false
	}
	ch := make(chan *fanEvent, len(evts))
	for i := range evts {
		ch <- &evts[i]
	}
	close(ch)
	return ch, true
}

// DropReplay discards the child's belt — called wherever the child is torn
// down deliberately and nobody will ever come for the events: the
// controller's Kill and Close, where the daraja registry's
// Forget revokes the reconnect credential. A killed or forgotten child can
// never be settled from its belt (the kill ladder settles from the Shutdown
// RPC; a forgotten row is gone), so leaving the belt would only leak it —
// ≤relayReplayMax events per child, unbounded ACROSS children until daemon
// restart. Dropping here also means a later Watch cannot revive a killed
// child's frames: with no live connection and an empty belt, Watch
// propagates the error instead of serving anything.
//
// Safe to call from the controller: it takes p.mu alone and never a holder
// lock (the belt's nesting order is holder.mu → p.mu; nothing here nests),
// and it is idempotent — Kill and Close may both run for one child.
func (p *Pool) DropReplay(childID string) {
	p.mu.Lock()
	delete(p.replay, childID)
	p.mu.Unlock()
}

// RelayFor returns the relay published with the live connection. installLive
// publishes both under p.mu; there is no legitimate lazy-open path. Reading
// both in one snapshot avoids mistaking a concurrent reconnect for a missing
// holder and starting a second Relay on an old client's transport.
func (p *Pool) RelayFor(childID string) (*relayHolder, error) {
	return p.relayForLaunch(childID, nil)
}

func (p *Pool) relayForLaunch(childID string, digest *[sha256.Size]byte) (*relayHolder, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	lc, holder := p.conns[childID], p.relayHolders[childID]
	if lc == nil || holder == nil || holder.client != lc.daraja || (digest != nil && lc.digest != *digest) {
		return nil, fmt.Errorf("daraja %s: %w", childID, ErrDarajaLost)
	}
	return holder, nil
}

// Send writes data into the child's stdin via the holder. The stream stays
// open for further sends — Restart and repeated turns depend on this being
// callable many times across the child's life; closing the request side here
// was a leftover from an earlier one-shot design and made a second Send fail.
func (p *Pool) Send(childID string, data []byte) error {
	return p.sendForLaunch(childID, nil, data)
}

func (p *Pool) sendForLaunch(childID string, digest *[sha256.Size]byte, data []byte) error {
	holder, err := p.relayForLaunch(childID, digest)
	if err != nil {
		return err
	}
	return holder.writeStdin(data)
}

// Watch returns a fan-out channel for the child's relay events. Multiple
// concurrent watchers are allowed; if nobody is watching, responses go to the
// pool's replay belt (see the belt's doc comment) instead of being dropped.
// This is the PUMP's path — and the only belt-consuming one.
//
// With no live connection the belt is served FIRST: if it holds undelivered
// events — typically a fast script's whole life, its Exited included, whose
// daraja has already exited — they are handed over once and the channel then
// closes, so the pump learns the outcome instead of retrying into a
// permanently-gone connection. Otherwise the error propagates and the
// pump's retry loop keeps trying (the reconnect contract).
func (p *Pool) Watch(childID string) (<-chan *fanEvent, func(), error) {
	return p.watchLaunch(childID, nil)
}

func (p *Pool) watchLaunch(childID string, digest *[sha256.Size]byte) (<-chan *fanEvent, func(), error) {
	holder, err := p.relayForLaunch(childID, digest)
	if err == nil {
		subCh, unsub := holder.subscribe()
		return subCh, unsub, nil
	}
	if ch, ok := p.takeReplayChan(childID, digest); ok {
		return ch, func() {}, nil
	}
	return nil, nil, err
}

// WatchLive is the admin surface's Watch (the DarajaWatch RPC): subscribe to
// the child's live relay events and NEVER serve the replay belt. Belt
// consumption is pump-only — the belt's whole job is carrying a script's
// terminal Exited to the runner's settle, and an admin watch landing in the
// pump's re-Watch backoff (holder dead, belt non-empty) that drained it would
// re-strand the child exactly as before the belt existed. With no live
// connection the error propagates to the caller (an admin surface reports it,
// the pump retries); the belt stays where it is.
func (p *Pool) WatchLive(childID string) (<-chan *fanEvent, func(), error) {
	holder, err := p.RelayFor(childID)
	if err != nil {
		return nil, nil, err
	}
	subCh, unsub := holder.subscribeLive()
	return subCh, unsub, nil
}

// Restart asks the connected daraja to replace its child process: signal,
// wait, relaunch. spec nil means daraja reuses the spec it already holds.
func (p *Pool) Restart(ctx context.Context, childID string, spec *darajapb.ChildSpec, grace time.Duration) (pid int32, err error) {
	cli, err := p.ClientFor(childID)
	if err != nil {
		return 0, err
	}
	resp, err := cli.Restart(ctx, connect.NewRequest(&darajapb.RestartRequest{
		Spec:  spec,
		Grace: durationpb.New(grace),
	}))
	if err != nil {
		return 0, err
	}
	return resp.Msg.GetPid(), nil
}

// Shutdown ends the child gracefully (or at the server default when grace is
// zero) and takes daraja down with it. The exit info in the response is
// authoritative — the relay stream may simply be torn down afterward rather
// than emitting a separate ProcessExited event, so callers should not wait on
// the Watch channel for this outcome.
func (p *Pool) Shutdown(ctx context.Context, childID string, grace time.Duration) (exitCode int32, signal string, err error) {
	cli, err := p.ClientFor(childID)
	if err != nil {
		return 0, "", err
	}
	resp, err := shutdownHost(ctx, cli, grace)
	return resp.GetExitCode(), resp.GetSignal(), err
}

// shutdownRunner never targets a successor. Retirement blocks new installs
// but deliberately leaves the current relay available for this final RPC.
func (p *Pool) shutdownRunner(ctx context.Context, childID string, digest [sha256.Size]byte, grace time.Duration) (*darajapb.ShutdownResponse, error) {
	lc := p.connectionForLaunch(childID, digest)
	if lc == nil || lc.daraja == nil {
		return nil, ErrDarajaLost
	}
	resp, err := shutdownHost(ctx, lc.daraja, grace)
	// A completed Shutdown must not block a subsequent launch while the
	// old socket is still open. On failure, closing also forces a redial:
	// the retired host receives 401 and stops its local subprocess.
	p.disconnect(childID, lc)
	return resp, err
}

func shutdownHost(ctx context.Context, cli darajapbconnect.DarajaServiceClient, grace time.Duration) (*darajapb.ShutdownResponse, error) {
	resp, err := cli.Shutdown(ctx, connect.NewRequest(&darajapb.ShutdownRequest{Grace: durationpb.New(grace)}))
	if err != nil {
		return nil, err
	}
	return resp.Msg, nil
}
