// SPDX-License-Identifier: Apache-2.0

package darajapool

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"go.graveland.dev/rafiki/pkg/darajapb/darajapbconnect"
	"go.graveland.dev/rafiki/pkg/upgradeconn"
)

// ErrDarajaLost is returned by ClientFor when no daraja is connected for childID.
var ErrDarajaLost = errors.New("darajapool: daraja connection not found")

// ─── live connection ────────────────────────────────────────────────────────

// relayIdentity is the launch digest and rotating credential authenticated for one upgrade.
type relayIdentity struct {
	childID    string
	digest     [sha256.Size]byte
	credential string
}

// liveConn is a single active daraja reverse-dialled connection.
type liveConn struct {
	digest  [sha256.Size]byte
	childID string
	httpCli *http.Client                        // inverted h2 client for speaking to daraja
	daraja  darajapbconnect.DarajaServiceClient // built ONCE from httpCli; see ClientFor

	done   chan struct{} // closed when the connection ends
	closed sync.Once     // ensures done closes only once
}

// shutdown closes done if it isn't already, making teardown idempotent.
func (lc *liveConn) shutdown() {
	lc.closed.Do(func() { close(lc.done) })
}

// ─── Pool ───────────────────────────────────────────────────────────────────

// Pool accepts /daraja/connect upgrades, authenticates them on the upgrade
// request itself against the Registry, and holds childID → live daraja
// connections.
//
// Deliberately NOT execpool.Pool. No rows, no health polling, no park windows,
// no workspace provisioning. A daraja is one-to-one with a child the daemon
// already knows and is replaced rather than repaired.
//
// Per-child relay holders (relayHolders map) own ONE Relay stream per child:
// the send direction is serialized through the holder's stdin mutex, and the
// receive loop fans events to Watch subscribers. See relay.go for details.
type Pool struct {
	mu    sync.RWMutex
	reg   *Registry
	conns map[string]*liveConn // childID → live connection

	relayHolders map[string]*relayHolder // childID → relay holder (owned here)

	// replay is the belt of events broadcast while no subscriber was attached
	// (see relay.go's belt doc comment). Guarded by Pool.mu. Lock order is
	// holder.mu → Pool.mu → Registry.mu. RelayFor only reads the installed
	// pair; teardown stops holders outside Pool.mu.
	replay map[string][]fanEvent

	onConnectMu        sync.Mutex
	onConnect          map[uint64]func(childID string)
	nextOnConnect      uint64
	onDisconnectMu     sync.Mutex
	onDisconnect       []func(childID string)
	onLaunchDisconnect []func(string, [sha256.Size]byte)
	onLostMu           sync.Mutex
	onLost             []func(childID string)
}

// New creates a Pool backed by the given Registry.
func New(reg *Registry) *Pool {
	return &Pool{
		reg:          reg,
		conns:        make(map[string]*liveConn),
		relayHolders: make(map[string]*relayHolder),
		replay:       make(map[string][]fanEvent),
		onConnect:    make(map[uint64]func(childID string)),
		onDisconnect: make([]func(childID string), 0),
	}
}

// Reg returns the pool's backing Registry for callers that need to revoke
// credentials (e.g. the controller's Close/Kill paths). The pointer is safe:
// the registry lives exactly as long as the pool and is never replaced.
func (p *Pool) Reg() *Registry { return p.reg }

// UpgradeHandler is the daraja endpoint as an http.Handler, for mounting on a
// mux alongside anything else. The daraja DIALS rafikid and then SERVES HTTP/2;
// rafikid ACCEPTS and is the HTTP client.
func (p *Pool) UpgradeHandler() http.Handler {
	return upgradeconn.Handler(upgradeconn.Daraja, p.authorize,
		p.serve)
}

// authorize authenticates an upgrade request BEFORE the hijack, so a refusal
// is an ordinary HTTP response and never touches the connection. A one-shot
// launch ticket (Ticket) admits the first daraja for a child; a reconnect
// credential presented with its child id (Bearer) admits every later one.
// Either way a fresh credential is minted and returned on the 101, so the
// newest connection is the only one that can come back.
func (p *Pool) authorize(r *http.Request) (relayIdentity, http.Header, error) {
	scheme, secret, ref := upgradeconn.AuthorizationFrom(r)
	if ref != nil {
		return relayIdentity{}, nil, ref
	}
	if scheme != upgradeconn.SchemeTicket && scheme != upgradeconn.SchemeBearer {
		return relayIdentity{}, nil, &upgradeconn.Refusal{Status: http.StatusUnauthorized, Reason: "daraja does not enroll; send a Ticket or Bearer credential"}
	}
	// Reset replay atomically when a new launch, not a reconnect, is admitted.
	p.mu.Lock()
	defer p.mu.Unlock()
	identity, cred, err := p.reg.rotate(scheme, secret, r.Header.Get(upgradeconn.HeaderChildID))
	if err != nil {
		return relayIdentity{}, nil, err
	}
	if scheme == upgradeconn.SchemeTicket {
		delete(p.replay, identity.childID)
	}
	return identity, http.Header{upgradeconn.HeaderCredential: {cred}}, nil
}

// ClientFor returns a daraja Connect client for childID, or an error if the
// daraja is not currently connected.
//
// Must return the SAME client value for the life of one connection: RelayFor
// compares client identity with ==, and NewDarajaServiceClient allocates a
// new pointer per call, so minting one here per call would never compare
// equal to the one the holder was built with. lc.daraja is built once, in
// serve.
func (p *Pool) ClientFor(childID string) (darajapbconnect.DarajaServiceClient, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	lc, ok := p.conns[childID]
	if !ok {
		return nil, fmt.Errorf("daraja %s: %w", childID, ErrDarajaLost)
	}
	if lc.httpCli == nil {
		return nil, fmt.Errorf("daraja %s: unready connection", childID)
	}
	return lc.daraja, nil
}

// Live returns all currently connected child IDs.
func (p *Pool) Live() []string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	var out []string
	for childID := range p.conns {
		out = append(out, childID)
	}
	return out
}

// Evict force-closes a daraja's live connection. Idempotent: teardown arrives
// from two directions and closing a channel twice must not panic.
func (p *Pool) Evict(childID string) {
	p.mu.Lock()
	lc, ok := p.conns[childID]
	if ok {
		delete(p.conns, childID)
	}
	holder := p.relayHolders[childID]
	if holder != nil {
		delete(p.relayHolders, childID)
	}
	p.mu.Unlock()

	if ok && lc != nil {
		lc.shutdown()
	}
	if holder != nil {
		holder.stop()
	}
	p.DropReplay(childID)
}

// retire fences this launch's Bearer and replay, leaving its relay available
// for the wrapper's final Shutdown RPC.
func (p *Pool) retire(childID string, digest [sha256.Size]byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.reg.revokeLaunch(childID, "", digest) {
		delete(p.replay, childID)
	}
}

// connectionForLaunch finds even a retired launch's installed connection,
// but never targets a replacement.
func (p *Pool) connectionForLaunch(childID string, digest [sha256.Size]byte) *liveConn {
	p.mu.RLock()
	defer p.mu.RUnlock()
	lc := p.conns[childID]
	if lc != nil && lc.digest == digest {
		return lc
	}
	return nil
}

// disconnect removes the exact connection before tearing down the transport.
func (p *Pool) disconnect(childID string, lc *liveConn) {
	gone := p.removeLive(childID, lc)
	lc.shutdown()
	if gone {
		p.fireDisconnect(childID, lc.digest)
	}
}

// abortLaunch revokes only this ticket and its reconnect credential. A
// handshake that was authorized before this runs cannot publish after it.
func (p *Pool) abortLaunch(childID, ticket string, digest [sha256.Size]byte) {
	p.mu.Lock()
	if p.reg.revokeLaunch(childID, ticket, digest) {
		delete(p.replay, childID)
	}
	lc := p.conns[childID]
	var holder *relayHolder
	if lc != nil && lc.digest == digest {
		delete(p.conns, childID)
		holder = p.relayHolders[childID]
		delete(p.relayHolders, childID)
	} else {
		lc = nil
	}
	p.mu.Unlock()
	if lc != nil {
		lc.shutdown()
	}
	if holder != nil {
		holder.stop()
	}
}

func (p *Pool) hasLaunch(childID string, digest [sha256.Size]byte) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	lc := p.conns[childID]
	return lc != nil && lc.digest == digest
}

// OnConnect registers a callback invoked when a daraja connects, and returns
// an unsubscribe function that removes it.
//
// WireDaraja's two callbacks are permanent (the daemon's whole lifetime) and
// may ignore the return value. Launch's registration is the reason this
// exists: it needs the callback for exactly one childID, for exactly as long
// as one Launch call is in flight, and every claude spawn registers one — a
// permanent, unremovable list would grow by one per spawn forever and cost
// FireConnect/installLive one dead call per PRIOR spawn on every subsequent
// connect. Launch defers the returned unsubscribe immediately, regardless of
// which of its three outcomes (connected, timeout, ctx done) it hits.
func (p *Pool) OnConnect(fn func(childID string)) (unsubscribe func()) {
	p.onConnectMu.Lock()
	defer p.onConnectMu.Unlock()
	id := p.nextOnConnect
	p.nextOnConnect++
	p.onConnect[id] = fn
	return func() {
		p.onConnectMu.Lock()
		defer p.onConnectMu.Unlock()
		delete(p.onConnect, id)
	}
}

// OnDisconnect registers a callback invoked when a daraja disconnects.
// It fires exactly once per connection lifecycle — NOT when a newer connection
// displaces this one. See TestDisplacedConnectionDoesNotReportDisconnect.
func (p *Pool) OnDisconnect(fn func(childID string)) {
	p.onDisconnectMu.Lock()
	defer p.onDisconnectMu.Unlock()
	p.onDisconnect = append(p.onDisconnect, fn)
}

// OnLost registers a callback invoked when a Runner gives up on a daraja that
// never reconnected within its grace window, just before the Runner reports
// the child exited. It is the one signal that separates "the child's host
// vanished" from an operator kill or a process exit, both of which reach the
// child's exit handler without it.
func (p *Pool) OnLost(fn func(childID string)) {
	p.onLostMu.Lock()
	defer p.onLostMu.Unlock()
	p.onLost = append(p.onLost, fn)
}

// FireLost fires the OnLost callbacks for childID. Exported for tests that
// stand in for a Runner whose grace window ran out.
func (p *Pool) FireLost(childID string) { p.fireLost(childID) }

func (p *Pool) fireLost(childID string) {
	p.onLostMu.Lock()
	fns := slices.Clone(p.onLost)
	p.onLostMu.Unlock()
	for _, fn := range fns {
		fn(childID)
	}
}

// FireConnect fires all registered OnConnect callbacks for childID.
// Only exported for testing — callers outside the package should exercise
// the real connection path (HandleConn / UpgradeHandler) instead.
func (p *Pool) FireConnect(childID string) {
	p.onConnectMu.Lock()
	fns := make([]func(string), 0, len(p.onConnect))
	for _, fn := range p.onConnect {
		fns = append(fns, fn)
	}
	p.onConnectMu.Unlock()
	for _, fn := range fns {
		fn(childID)
	}
}

// FireDisconnect fires all registered OnDisconnect callbacks for childID.
// Only exported for testing — callers outside the package should exercise
// the real connection path (HandleConn / UpgradeHandler) instead.
func (p *Pool) FireDisconnect(childID string) { p.fireDisconnect(childID, [sha256.Size]byte{}) }

// OnLaunchDisconnect attributes the observation to the exact disconnected
// relay even if a new launch replaces it before the callback is invoked.
func (p *Pool) OnLaunchDisconnect(fn func(string, [sha256.Size]byte)) {
	p.onDisconnectMu.Lock()
	defer p.onDisconnectMu.Unlock()
	p.onLaunchDisconnect = append(p.onLaunchDisconnect, fn)
}

func (p *Pool) fireDisconnect(childID string, digest [sha256.Size]byte) {
	p.onDisconnectMu.Lock()
	fns := p.onDisconnect
	launchFns := p.onLaunchDisconnect
	p.onDisconnectMu.Unlock()
	for _, fn := range fns {
		fn(childID)
	}
	for _, fn := range launchFns {
		fn(childID, digest)
	}
}

// installLive publishes lc as THE connection for childID, tearing down whatever
// it displaces.
//
// A reconnect installs a new connection under the same id long before the old
// one notices its socket is dead. Both are therefore live at once, and the map
// can only hold one. Displacing the old one is the right call rather than
// refusing the new: a laptop waking up recovers immediately, and making it
// wait out the previous connection's timeout would undo that.
func (p *Pool) installLive(identity relayIdentity, lc *liveConn, holder *relayHolder) bool {
	childID := identity.childID
	p.mu.Lock()
	if !p.reg.CheckCredential(identity.credential, childID) {
		p.mu.Unlock()
		return false
	}
	displaced := p.conns[childID]
	p.relayHolders[childID] = holder
	p.conns[childID] = lc
	p.mu.Unlock()
	if displaced != nil && displaced != lc {
		displaced.shutdown()
	}
	p.FireConnect(childID)
	return true
}

// removeLive deletes childID's entry only if lc is still the connection mapped
// there, and reports whether it did.
//
// Keying the delete on the childID alone let a stale connection evict its own
// replacement: the old serve exits after a reconnect installed its
// replacement and a remove keyed by ID would wipe out the working one.
func (p *Pool) removeLive(childID string, lc *liveConn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if cur, ok := p.conns[childID]; ok && cur == lc {
		delete(p.conns, childID)
		delete(p.relayHolders, childID)
		return true
	}
	return false
}

// serve runs after authorize upgraded the request, with childID already
// resolved and the fresh credential already riding the 101.
func (p *Pool) serve(conn *upgradeconn.Conn, identity relayIdentity) {
	p.serveWithPrefaceLimit(conn, identity, prefaceWriteLimit)
}

const prefaceWriteLimit = 5 * time.Second

func (p *Pool) serveWithPrefaceLimit(conn net.Conn, identity relayIdentity, prefaceLimit time.Duration) {
	defer conn.Close()
	childID := identity.childID

	// Wrap the upgraded connection into an HTTP/2 client so we can talk to daraja.
	httpClient, err := clientForConn(conn, prefaceLimit)
	if err != nil {
		slog.Warn("darajapool: http client for conn failed", "childId", childID, "error", err)
		return
	}

	lc := &liveConn{
		digest:  identity.digest,
		childID: childID,
		httpCli: httpClient,
		daraja:  darajapbconnect.NewDarajaServiceClient(httpClient, "http://daraja"),
		done:    make(chan struct{}),
	}

	// Connection death is learned from the relay stream failing (onDone
	// below), backstopped by health pings on the bound HTTP/2 ClientConn
	// (SendPingTimeout/PingTimeout), never by reading conn in a second goroutine.
	// net/http's connReader stays in "hijacked" state for as long as this
	// handler runs (i.e. the connection's whole life), and a second reader
	// racing the bound ClientConn's reader on it panics with
	// "invalid Body.Read call. After hijacked, the original Request must not
	// be used".
	relayCtx, relayCancel := context.WithCancel(context.Background())
	holder := newRelayHolderWithCtx(childID, lc.daraja, relayCtx, relayCancel, func() {
		lc.shutdown()
	}, p)
	holder.reconnectCredential = identity.credential

	// Open the relay stream BEFORE publishing the connection as live.
	// OnConnect (fired by installLive, below) is the signal callers —
	// darajapool.Launch chief among them — use to mean "safe to Send/Watch
	// now". RelayFor only reads the published pair; it never opens a stream.
	startCtx, startCancel := context.WithTimeout(relayCtx, 5*time.Second)
	err = holder.startIn(startCtx)
	startCancel()
	if err != nil {
		slog.Warn("darajapool: relay start failed", "childId", childID, "error", err)
		relayCancel()
		return
	}

	if !p.installLive(identity, lc, holder) {
		holder.stop()
		return
	}

	<-lc.done
	gone := p.removeLive(childID, lc)
	slog.Info("darajapool: daraja left", "childId", childID)
	holder.stop()

	// Only fire OnDisconnect if WE were the ones who removed it — i.e., this
	// was truly the last (and only) connection for this child. Displacement
	// is handled inside installLive where the old connection's shutdown fires
	// but OnDisconnect is NOT called for the displaced peer. The removal must
	// be the one above: a second removeLive here would always find the entry
	// already gone and the callback would never fire.
	if gone {
		p.fireDisconnect(childID, lc.digest)
	}
}

// ─── inverted HTTP/2 client ─────────────────────────────────────────────────

// The reverse peer already dialed and authenticated this socket. Even if a
// future transport tries again, never start a second HTTP/2 preface on it.
func upgradedSocketDialer(conn net.Conn) func(context.Context, string, string) (net.Conn, error) {
	var handedOff atomic.Bool
	return func(context.Context, string, string) (net.Conn, error) {
		if !handedOff.CompareAndSwap(false, true) {
			return nil, errors.New("darajapool: upgraded socket was already handed off")
		}
		return conn, nil
	}
}

// clientForConn binds HTTP/2 to the one already-upgraded connection. A
// pooled Transport may request a second dial while its first dial is still
// being published to the pool, even though the first connection is healthy.
// The peer owns every dial: fail on genuine link loss, not on a pool miss.
func clientForConn(conn net.Conn, prefaceLimit time.Duration) (*http.Client, error) {
	// Use net/http directly, not x/net/http2.ClientConn. The compatibility
	// wrapper calls Reserve under its own mutex, but Reserve can invoke the
	// wrapper's synchronous state hook, which takes that same mutex.
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	tr := &http.Transport{
		Protocols:   protocols,
		HTTP2:       &http.HTTP2Config{SendPingTimeout: 15 * time.Second, PingTimeout: 10 * time.Second},
		DialContext: upgradedSocketDialer(conn),
	}
	// NewClientConn writes the preface eagerly. Keep a non-reading upgraded
	// peer from stalling before serve reaches the relay-start deadline.
	if err := conn.SetWriteDeadline(time.Now().Add(prefaceLimit)); err != nil {
		return nil, err
	}
	cc, err := tr.NewClientConn(context.Background(), "http", "daraja:80")
	if err != nil {
		return nil, err
	}
	if err := conn.SetWriteDeadline(time.Time{}); err != nil {
		_ = cc.Close()
		return nil, err
	}
	return &http.Client{Transport: cc}, nil
}
