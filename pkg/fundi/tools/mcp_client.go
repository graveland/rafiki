package tools

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os/exec"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/auth"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	// mcpConnectAttemptTimeout bounds one connection attempt on its own context.
	mcpConnectAttemptTimeout = 60 * time.Second
	// mcpCallConnectWait is how long a tool call waits for a connection.
	mcpCallConnectWait = 30 * time.Second
	// mcpConnectLimit bounds how many MCP server connection attempts this
	// process runs at once. Each attempt holds a transport and its streaming
	// buffers, so many parallel definitions cannot all connect at the same
	// time; attempts past the limit wait for a free slot on their own attempt
	// context while their callers keep waiting only up to their own deadline.
	mcpConnectLimit = 8
	// mcpConnectOwnerLimit bounds how many of the global slots one owner may
	// hold at once, so one owner's hanging servers cannot occupy the whole pool
	// and starve another owner's healthy servers.
	mcpConnectOwnerLimit = 4
	// mcpToolListLimit is the largest tool list a server may contribute.
	mcpToolListLimit = 1000
	// mcpCacheOpTimeout bounds Load and Save.
	mcpCacheOpTimeout = 5 * time.Second
)

// mcpConnectSlots is the process-wide connection-attempt pool: a slot is held
// for the whole of one attempt (dial, connect and the first listing) and
// returned when it finishes. An owner may hold at most mcpConnectOwnerLimit of
// the global mcpConnectLimit slots; an attempt with no owner is bounded by the
// global limit only.
var mcpConnectSlots = newMCPConnectPool(mcpConnectLimit, mcpConnectOwnerLimit)

type mcpConnectPool struct {
	limit      int
	ownerLimit int

	mu      sync.Mutex
	active  int
	byOwner map[string]int
	changed chan struct{}
}

func newMCPConnectPool(limit, ownerLimit int) *mcpConnectPool {
	return &mcpConnectPool{
		limit:      limit,
		ownerLimit: ownerLimit,
		byOwner:    make(map[string]int),
		changed:    make(chan struct{}),
	}
}

// acquire waits for a slot for owner or for ctx's end. An owner at its share
// waits while another owner with fewer slots held can take a global slot.
func (p *mcpConnectPool) acquire(ctx context.Context, owner string) (*mcpConnectSlot, error) {
	for {
		p.mu.Lock()
		if p.active < p.limit && (owner == "" || p.byOwner[owner] < p.ownerLimit) {
			p.active++
			if owner != "" {
				p.byOwner[owner]++
			}
			p.mu.Unlock()
			return &mcpConnectSlot{pool: p, owner: owner}, nil
		}
		wait := p.changed
		p.mu.Unlock()
		select {
		case <-wait:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (p *mcpConnectPool) release(owner string) {
	p.mu.Lock()
	p.active--
	if owner != "" {
		p.byOwner[owner]--
		if p.byOwner[owner] <= 0 {
			delete(p.byOwner, owner)
		}
	}
	close(p.changed)
	p.changed = make(chan struct{})
	p.mu.Unlock()
}

// mcpConnectSlot is one held slot. release is idempotent, so an attempt whose
// context ends while its dial ignores that context still returns the slot.
type mcpConnectSlot struct {
	pool  *mcpConnectPool
	owner string
	once  sync.Once
}

func (s *mcpConnectSlot) release() {
	s.once.Do(func() { s.pool.release(s.owner) })
}

// mcpRedialCooldown throttles reconnection attempts after a FAILED or timed-out
// dial: a dead server would otherwise be re-dialed on every tool call the model
// makes. Successful dials do not set it.
const mcpRedialCooldown = 2 * time.Second

// MCPTool is one tool an MCP server exposes, in the shape saved with the
// server's tool cache.
type MCPTool struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	InputSchema json.RawMessage `json:"input_schema"`
}

// MCPServer is one resolved server. Dial is called for the first connection and for
// every reconnection.
type MCPServer struct {
	Name   string
	Digest string // identifies the configuration; a different digest is a different server
	// Owner is the key of the per-owner connect share; empty means the server is
	// bounded by the global connection limit only.
	Owner string
	Dial  func(ctx context.Context) (mcp.Transport, error)
	Load  func(ctx context.Context) ([]MCPTool, bool) // saved list; nil = none
	Save  func(ctx context.Context, tools []MCPTool)  // nil = do not save
	// OnConnect is called once with the session after it is installed, while
	// the client's mutex is held; OnClose is called once when that session is
	// dropped (dead, closed or a new client closed). Both are optional. A
	// callback must not call back into this client.
	OnConnect func(*mcp.ClientSession)
	OnClose   func(*mcp.ClientSession)
	// Allow keeps only the tools it answers true for, given the server's own
	// spelling of the tool name. Nil keeps every tool. It is not part of Digest,
	// because a changed choice must reuse the live connection.
	Allow func(tool string) bool
}

// NewMCPServer resolves one config-file entry into an MCPServer. Dial builds a
// fresh transport for the entry on every call, through the executor dialer for
// a via_executor entry, a stdio command for a command entry, or the HTTP
// transport for a URL entry.
func NewMCPServer(name string, sc MCPServerConfig, env []string, dial MCPDialer, hf MCPHTTPFactory) MCPServer {
	return MCPServer{
		Name:   name,
		Digest: mcpConfigDigest(sc),
		Dial: func(ctx context.Context) (mcp.Transport, error) {
			return dialMCPTransport(ctx, name, sc, env, dial, hf)
		},
	}
}

// mcpConfigDigest identifies one server configuration. Maps marshal with
// sorted keys, so equal configurations always produce the same digest.
func mcpConfigDigest(sc MCPServerConfig) string {
	b, err := json.Marshal(sc)
	if err != nil {
		b = []byte(fmt.Sprintf("%+v", sc))
	}
	sum := sha256.Sum256(b)
	return fmt.Sprintf("%x", sum[:])
}

// dialMCPTransport builds the transport one MCPServer.Dial returns, choosing
// the executor, stdio or HTTP transport from the entry's shape.
func dialMCPTransport(ctx context.Context, name string, sc MCPServerConfig, env []string, dial MCPDialer, httpFactory MCPHTTPFactory) (mcp.Transport, error) {
	switch {
	case sc.ViaExecutor != nil:
		if dial == nil {
			return nil, fmt.Errorf("mcp: server %q: via_executor requires the executor plane (set RAFIKI_EXECUTORS_ENABLED=1 and RAFIKI_DB)", name)
		}
		tr, err := dial(ctx, name, sc)
		if err != nil {
			return nil, fmt.Errorf("mcp: server %q: %w", name, err)
		}
		return tr, nil
	case sc.Command != "":
		cmd := exec.Command(sc.Command, sc.Args...)
		cmd.Env = mcpServerEnv(env, sc.Env)
		return &mcp.CommandTransport{Command: cmd}, nil
	case sc.URL != "":
		handler, httpClient, err := mcpHTTPClient(ctx, name, sc, httpFactory)
		if err != nil {
			return nil, fmt.Errorf("mcp: server %q: %w", name, err)
		}
		tr, err := NewMCPHTTPTransport(sc.URL, sc.Headers, handler, httpClient)
		if err != nil {
			return nil, fmt.Errorf("mcp: server %q: %w", name, err)
		}
		return tr, nil
	default:
		return nil, fmt.Errorf("mcp: server %q has neither command nor url configured", name)
	}
}

// NormalizeMCPName folds every character outside [a-zA-Z0-9_] to an
// underscore (see nonTokenChars).
func NormalizeMCPName(s string) string {
	return nonTokenChars.ReplaceAllString(s, "_")
}

// NewMCPHTTPTransport attaches headers to exactly endpoint, through client. A nil client
// is an error, never http.DefaultClient: the caller's client enforces where it may connect.
// The response body is bounded per JSON message/SSE event by NewMCPResponseLimitTransport,
// and the SDK's own SSE event limit is set to the same 16 MiB so an oversized event
// fails the session with an error naming the limit.
func NewMCPHTTPTransport(endpoint string, headers map[string]string, h auth.OAuthHandler, client *http.Client) (mcp.Transport, error) {
	if client == nil {
		return nil, fmt.Errorf("mcp: http transport requires a client")
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		return nil, fmt.Errorf("mcp: invalid endpoint %q: %w", endpoint, err)
	}
	wrapped := *client
	base := wrapped.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	if h != nil || len(headers) > 0 {
		base = headerRoundTripper{endpoint: u, headers: headers, base: base}
	}
	wrapped.Transport = NewMCPResponseLimitTransport(base)
	return &mcp.StreamableClientTransport{
		Endpoint:     endpoint,
		OAuthHandler: h,
		HTTPClient:   &wrapped,
		MaxEventSize: MaxMCPMessageBytes,
	}, nil
}

// unavailableError reports that a server could not be reached. The adapter
// presents it as the tool error verbatim, scrubbed.
type unavailableError struct {
	name string
	err  error
}

func (e *unavailableError) Error() string {
	if e.err == nil {
		return fmt.Sprintf("%s is unavailable", e.name)
	}
	return fmt.Sprintf("%s is unavailable: %v", e.name, e.err)
}

func (e *unavailableError) Unwrap() error { return e.err }

// mcpConnectAttempt is one connection attempt on its own 60 s context.
// completed and timedOut are guarded by the owning MCPClient's mutex; the
// result fields are written before done is closed.
type mcpConnectAttempt struct {
	done   chan struct{}
	ctx    context.Context
	cancel context.CancelFunc
	timer  *time.Timer

	completed bool
	timedOut  bool

	sess   *mcp.ClientSession
	health MCPServerHealth
	tools  []MCPTool
	err    error
}

// MCPClient owns one server's connection, reconnection and tool list. It
// tolerates a server that is down at spawn: a call to an unreachable server
// answers with an ordinary tool error, and a connection attempt that finishes
// late is kept for the next prompt rebuild.
type MCPClient struct {
	mu     sync.Mutex
	server MCPServer
	scrub  func(string) string

	closed bool
	sess   *mcp.ClientSession
	health MCPServerHealth
	// sessCancel keeps the successful attempt's context alive. The context is
	// NOT cancelled on success: a transport may tie the session's lifetime to it.
	sessCancel  context.CancelFunc
	tools       []MCPTool
	lastRedial  time.Time
	lastDialErr error
	attempt     *mcpConnectAttempt

	// saveWG tracks background Saves started by rememberLiveTools so Close
	// waits for them. Adds happen under mu while !closed.
	saveWG sync.WaitGroup
	// saveMu serializes Saves to the cache store, so a slow save cannot
	// overwrite a newer list; saveGen is guarded by mu and bumped whenever a
	// new list is recorded, and a save whose generation is behind it is
	// skipped.
	saveMu  sync.Mutex
	saveGen uint64

	// afterConnect is a test seam invoked once a session has connected,
	// before the client checks whether it was closed while connecting.
	afterConnect func()
	// attemptTimeout is how long one connection attempt may run; zero means
	// mcpConnectAttemptTimeout. Tests shorten it.
	attemptTimeout time.Duration
}

// connectTimeout is the timeout one connection attempt runs under.
func (c *MCPClient) connectTimeout() time.Duration {
	if c.attemptTimeout > 0 {
		return c.attemptTimeout
	}
	return mcpConnectAttemptTimeout
}

// NewMCPClient builds a client for one server. scrub hides the owner's secret
// values in descriptions before they are saved or registered; nil is identity.
func NewMCPClient(s MCPServer, scrub func(string) string) *MCPClient {
	return &MCPClient{server: s, scrub: scrub}
}

func (c *MCPClient) serverSnapshot() MCPServer {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.server
}

func (c *MCPClient) serverName() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.server.Name
}

// updateServer replaces the server callbacks for a reused client whose
// normalized name and digest are unchanged.
func (c *MCPClient) updateServer(s MCPServer) {
	c.mu.Lock()
	if !c.closed {
		c.server = s
	}
	c.mu.Unlock()
}

// Tools returns the server's tool list. It is live=true when the list came
// from a connection and live=false when it came from Load. A live session is
// re-listed on the caller's context so a rebuild can refresh the list and the
// cache; the registered list changes only when the caller re-registers it.
// The connection attempt and Load start together; the call waits for the
// connection until ctx's deadline and then answers with the loaded list while
// the attempt continues in the background. A live session's re-list also runs
// together with Load, and a re-list that fails without the session dying falls
// back to the loaded list and then to the list already held for that session.
func (c *MCPClient) Tools(ctx context.Context) ([]MCPTool, bool, error) {
	c.mu.Lock()
	if c.closed {
		name := c.server.Name
		c.mu.Unlock()
		return nil, false, &unavailableError{name: name, err: errors.New("client is closed")}
	}
	sess := c.sess
	c.mu.Unlock()
	if sess != nil {
		return c.relistTools(ctx, sess, nil)
	}

	loadCh, cancelLoad := c.startLoad(ctx)
	defer cancelLoad()

	sess, _, a, err := c.connectOrSession()
	if err != nil {
		return c.loadedOrFailure(ctx, loadCh, err)
	}
	if sess != nil {
		return c.relistTools(ctx, sess, loadCh)
	}

	select {
	case <-a.done:
		return c.toolsFromAttempt(ctx, loadCh, a)
	case <-ctx.Done():
		select {
		case <-a.done:
			return c.toolsFromAttempt(ctx, loadCh, a)
		default:
		}
		if tools, ok := c.cachedLiveTools(); ok {
			return tools, true, nil
		}
		return c.loadedOrFailure(ctx, loadCh, ctx.Err())
	}
}

// relistTools re-lists a live session while loadCh (started by the caller, or
// started here when nil) runs together with the listing. When the re-list
// fails without the session dying, the loaded list answers, and with neither
// the list already held for this session answers.
func (c *MCPClient) relistTools(ctx context.Context, sess *mcp.ClientSession, loadCh <-chan mcpLoadResult) ([]MCPTool, bool, error) {
	if loadCh == nil {
		var cancelLoad func()
		loadCh, cancelLoad = c.startLoad(ctx)
		defer cancelLoad()
	}
	tools, err := c.fetchTools(ctx, sess)
	if err == nil {
		c.rememberLiveTools(sess, tools)
		return cloneMCPTools(tools), true, nil
	}
	dead := deadSession(err)
	if dead {
		c.noteDead(sess)
	}
	cause := c.scrubError(&unavailableError{name: c.serverName(), err: fmt.Errorf("listing tools: %w", err)})
	tools, live, gerr := c.loadedOrFailure(ctx, loadCh, cause)
	if gerr == nil || dead {
		return tools, live, gerr
	}
	if held, ok := c.cachedLiveTools(); ok {
		return held, true, nil
	}
	return nil, false, gerr
}

// rememberLiveTools stores a live listing and saves it in the background when
// it changed from the list last kept for this session, so a slow store never
// extends a caller's tool-list budget. Close waits for the save, and saves are
// serialized so the newest list wins. It leaves a closed client alone.
func (c *MCPClient) rememberLiveTools(sess *mcp.ClientSession, tools []MCPTool) {
	c.mu.Lock()
	if c.closed || c.sess != sess {
		c.mu.Unlock()
		return
	}
	changed := !mcpToolsEqual(c.tools, tools)
	var gen uint64
	if changed {
		c.tools = cloneMCPTools(tools)
		c.saveGen++
		gen = c.saveGen
	}
	srv := c.server
	save := changed && srv.Save != nil
	if save {
		c.saveWG.Add(1)
	}
	c.mu.Unlock()
	if save {
		snapshot := cloneMCPTools(tools)
		go func() {
			defer c.saveWG.Done()
			c.saveTools(srv, snapshot, gen)
		}()
	}
}

// saveTools writes snapshot to the server's cache store unless a newer list
// has been recorded since gen was taken. Saves are serialized by saveMu so the
// store ends with the newest list.
func (c *MCPClient) saveTools(srv MCPServer, snapshot []MCPTool, gen uint64) {
	c.saveMu.Lock()
	defer c.saveMu.Unlock()
	c.mu.Lock()
	stale := gen != c.saveGen
	c.mu.Unlock()
	if stale {
		return
	}
	sctx, cancel := context.WithTimeout(context.Background(), mcpCacheOpTimeout)
	defer cancel()
	srv.Save(sctx, snapshot)
}

func mcpToolsEqual(a, b []MCPTool) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name || a[i].Description != b[i].Description || !bytes.Equal(a[i].InputSchema, b[i].InputSchema) {
			return false
		}
	}
	return true
}

func (c *MCPClient) cachedLiveTools() ([]MCPTool, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sess == nil || c.tools == nil {
		return nil, false
	}
	return cloneMCPTools(c.tools), true
}

func (c *MCPClient) toolsFromAttempt(ctx context.Context, loadCh <-chan mcpLoadResult, a *mcpConnectAttempt) ([]MCPTool, bool, error) {
	if a.err == nil && a.sess != nil && a.tools != nil {
		return cloneMCPTools(a.tools), true, nil
	}
	cause := a.err
	if cause == nil {
		cause = &unavailableError{name: c.serverName(), err: errors.New("connection attempt produced no tool list")}
	}
	return c.loadedOrFailure(ctx, loadCh, cause)
}

type mcpLoadResult struct {
	tools []MCPTool
	ok    bool
}

func (c *MCPClient) startLoad(ctx context.Context) (<-chan mcpLoadResult, func()) {
	srv := c.serverSnapshot()
	if srv.Load == nil {
		return nil, func() {}
	}
	ch := make(chan mcpLoadResult, 1)
	lctx, cancel := context.WithTimeout(ctx, mcpCacheOpTimeout)
	go func() {
		defer cancel()
		tools, ok := srv.Load(lctx)
		if ok {
			tools = canonicalizeLoadedTools(tools, c.scrub, srv.Name)
		}
		ch <- mcpLoadResult{tools: tools, ok: ok}
	}()
	return ch, cancel
}

func (c *MCPClient) loadedOrFailure(ctx context.Context, loadCh <-chan mcpLoadResult, cause error) ([]MCPTool, bool, error) {
	if loadCh != nil {
		select {
		case res := <-loadCh:
			if res.ok && res.tools != nil {
				return cloneMCPTools(res.tools), false, nil
			}
		default:
			select {
			case res := <-loadCh:
				if res.ok && res.tools != nil {
					return cloneMCPTools(res.tools), false, nil
				}
			case <-ctx.Done():
				select {
				case res := <-loadCh:
					if res.ok && res.tools != nil {
						return cloneMCPTools(res.tools), false, nil
					}
				default:
				}
			}
		}
	}
	if cause == nil {
		return nil, false, nil
	}
	return nil, false, cause
}

// canonicalizeLoadedTools scrubs every loaded tool and rewrites every
// InputSchema through unmarshal-then-marshal, the shape json.Marshal gives a
// map. A saved list read back from jsonb carries a different key order and
// spacing, so without this an offline list and a live list would produce
// different Definitions bytes. A saved list is derived data and may predate
// scrubbing, so it is scrubbed on load too; a tool whose name carries a secret
// or whose scrubbed schema is unusable is dropped.
func canonicalizeLoadedTools(list []MCPTool, scrub func(string) string, serverName string) []MCPTool {
	out := make([]MCPTool, 0, len(list))
	for _, t := range list {
		kept, ok := scrubMCPTool(t, scrub)
		if !ok {
			warnMCPToolSkipped(serverName)
			continue
		}
		out = append(out, kept)
	}
	return out
}

// canonicalSchemaJSON rewrites raw through unmarshal-then-marshal, the shape
// json.Marshal gives a map. json.Number is handled when present, so a
// json.RawMessage loaded from the cache or built by a caller keeps exact
// digits past 2^53. A live tool schema comes from the SDK, which decodes
// Tool.InputSchema into any as float64 before this runs: a number past 2^53
// is already rounded by then and does not match a numeric secret exactly;
// in-range numbers and every string and key form are scrubbed.
func canonicalSchemaJSON(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return raw
	}
	var v any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&v); err != nil {
		return raw
	}
	b, err := json.Marshal(v)
	if err != nil {
		return raw
	}
	return json.RawMessage(b)
}

// Call performs one CallTool against the live session, recovering once from a
// dead session by redialing and retrying. It waits at most 30 s for a
// connection. Every other error passes through untouched.
func (c *MCPClient) Call(ctx context.Context, params *mcp.CallToolParams) (*mcp.CallToolResult, error) {
	name := c.serverName()
	sess, health, err := c.sessionForCall(ctx)
	if err != nil {
		return nil, c.scrubError(err)
	}
	_, _, exitedBefore := exitOf(health)
	res, err := sess.CallTool(ctx, params)
	if err == nil || !deadSession(err) {
		return res, err
	}
	if status, tail, ok := exitOf(health); ok && !exitedBefore {
		c.noteDead(sess)
		if tail == "" {
			return nil, fmt.Errorf("mcp: calling tool %q: server %q exited (%s); not retried", params.Name, name, status)
		}
		return nil, fmt.Errorf("mcp: calling tool %q: server %q exited (%s): %s; not retried", params.Name, name, status, tail)
	}
	c.noteDead(sess)
	slog.Warn("agent/tools: mcp: session to server died; redialing", "server", name)
	fresh, _, rerr := c.sessionForCall(ctx)
	if rerr != nil {
		return nil, c.scrubError(&unavailableError{name: name, err: fmt.Errorf("calling tool %q: %w (session to server %q was dead and redial failed: %v)", params.Name, err, name, rerr)})
	}
	return fresh.CallTool(ctx, params)
}

func (c *MCPClient) sessionForCall(ctx context.Context) (*mcp.ClientSession, MCPServerHealth, error) {
	waitCtx := ctx
	if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > mcpCallConnectWait {
		var cancel context.CancelFunc
		waitCtx, cancel = context.WithTimeout(ctx, mcpCallConnectWait)
		defer cancel()
	}
	sess, health, a, err := c.connectOrSession()
	if err != nil {
		return nil, nil, err
	}
	if sess != nil {
		return sess, health, nil
	}
	select {
	case <-a.done:
		return c.sessionFromAttempt(a)
	default:
	}
	select {
	case <-a.done:
		return c.sessionFromAttempt(a)
	case <-waitCtx.Done():
		if sess, health := c.currentSessionHealth(); sess != nil {
			return sess, health, nil
		}
		return nil, nil, &unavailableError{name: c.serverName(), err: fmt.Errorf("waiting for connection: %w", waitCtx.Err())}
	}
}

func (c *MCPClient) currentSessionHealth() (*mcp.ClientSession, MCPServerHealth) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sess, c.health
}

func (c *MCPClient) sessionFromAttempt(a *mcpConnectAttempt) (*mcp.ClientSession, MCPServerHealth, error) {
	if a.err != nil {
		if _, ok := a.err.(*unavailableError); ok {
			return nil, nil, a.err
		}
		return nil, nil, &unavailableError{name: c.serverName(), err: a.err}
	}
	if a.sess == nil {
		return nil, nil, &unavailableError{name: c.serverName(), err: errors.New("connection attempt ended without a session")}
	}
	return a.sess, a.health, nil
}

// connectOrSession returns the live session, or the attempt other callers must
// wait on. At most one attempt is in flight and Dial is never called while the
// client's mutex is held.
func (c *MCPClient) connectOrSession() (*mcp.ClientSession, MCPServerHealth, *mcpConnectAttempt, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, nil, nil, &unavailableError{name: c.server.Name, err: errors.New("client is closed")}
	}
	if c.sess != nil {
		return c.sess, c.health, nil, nil
	}
	if c.attempt != nil {
		return nil, nil, c.attempt, nil
	}
	if !c.lastRedial.IsZero() && time.Since(c.lastRedial) < mcpRedialCooldown {
		cause := c.lastDialErr
		if cause == nil {
			cause = errors.New("server is unreachable")
		}
		return nil, nil, nil, &unavailableError{
			name: c.server.Name,
			err:  fmt.Errorf("server is unreachable: %v (redial attempted %v ago)", cause, time.Since(c.lastRedial).Round(time.Millisecond)),
		}
	}
	a := &mcpConnectAttempt{done: make(chan struct{})}
	a.ctx, a.cancel = context.WithCancel(context.Background())
	a.timer = time.AfterFunc(c.connectTimeout(), func() { c.attemptTimedOut(a) })
	c.attempt = a
	go c.runAttempt(a)
	return nil, nil, a, nil
}

func (c *MCPClient) attemptTimedOut(a *mcpConnectAttempt) {
	c.mu.Lock()
	if a.completed || c.attempt != a {
		c.mu.Unlock()
		return
	}
	a.timedOut = true
	c.mu.Unlock()
	a.cancel()
}

func (c *MCPClient) runAttempt(a *mcpConnectAttempt) {
	srv := c.serverSnapshot()
	if srv.Dial == nil {
		c.finishAttemptFailure(a, fmt.Errorf("mcp: server %q has no dial function", srv.Name))
		return
	}
	slot, err := mcpConnectSlots.acquire(a.ctx, srv.Owner)
	if err != nil {
		c.finishAttemptFailure(a, err)
		return
	}
	// A dial that ignores its context would otherwise hold the slot past the
	// attempt's life; the attempt's context cancelling releases it, and the
	// deferred release is then a no-op.
	stop := context.AfterFunc(a.ctx, slot.release)
	defer func() {
		stop()
		slot.release()
	}()
	transport, err := srv.Dial(a.ctx)
	if err != nil {
		c.finishAttemptFailure(a, err)
		return
	}
	client := mcp.NewClient(&mcp.Implementation{Name: mcpClientName}, mcpClientOptions())
	sess, err := client.Connect(a.ctx, transport, nil)
	if err != nil {
		c.finishAttemptFailure(a, fmt.Errorf("connecting to server %q: %w", srv.Name, err))
		return
	}
	if hook := c.afterConnect; hook != nil {
		hook()
	}
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		_ = sess.Close()
		a.cancel()
		c.finishAttemptFailure(a, errors.New("client is closed"))
		return
	}
	health, _ := transport.(MCPServerHealth)
	tools, err := c.fetchTools(a.ctx, sess)
	if err != nil {
		_ = sess.Close()
		c.finishAttemptFailure(a, fmt.Errorf("listing tools for server %q: %w", srv.Name, err))
		return
	}

	c.mu.Lock()
	blocked := c.closed || a.timedOut
	var saveGen uint64
	if !blocked {
		a.completed = true
		if c.attempt == a {
			c.attempt = nil
		}
		c.sess = sess
		c.health = health
		c.sessCancel = a.cancel
		c.tools = tools
		c.saveGen++
		saveGen = c.saveGen
		c.lastDialErr = nil
		a.sess = sess
		a.health = health
		a.tools = tools
		a.err = nil
		if srv.OnConnect != nil {
			srv.OnConnect(sess)
		}
	}
	timedOut := a.timedOut
	c.mu.Unlock()
	if blocked {
		_ = sess.Close()
		a.cancel()
		if timedOut {
			c.finishAttemptFailure(a, fmt.Errorf("connect attempt timed out after %v", c.connectTimeout()))
		} else {
			c.finishAttemptFailure(a, errors.New("client is closed"))
		}
		return
	}
	if a.timer != nil {
		a.timer.Stop()
	}
	if srv.Save != nil {
		c.saveTools(srv, cloneMCPTools(tools), saveGen)
	}
	close(a.done)
}

func (c *MCPClient) fetchTools(ctx context.Context, sess *mcp.ClientSession) ([]MCPTool, error) {
	out := make([]MCPTool, 0)
	cursor := ""
	serverName := c.serverName()
	totalBytes := 2 // the enclosing "[" and "]"
	for page := 1; ; page++ {
		res, err := sess.ListTools(ctx, &mcp.ListToolsParams{Cursor: cursor})
		if err != nil {
			return nil, c.scrubError(err)
		}
		if res == nil {
			return out, nil
		}
		for _, t := range res.Tools {
			if len(out) >= mcpToolListLimit {
				break
			}
			if t == nil {
				continue
			}
			candidate := MCPTool{
				Name:        t.Name,
				Description: t.Description,
				InputSchema: rawSchemaJSON(t.InputSchema),
			}
			kept, ok := scrubMCPTool(candidate, c.scrub)
			if !ok {
				warnMCPToolSkipped(serverName)
				continue
			}
			b, err := json.Marshal(kept)
			if err == nil {
				add := len(b)
				if len(out) > 0 {
					add++ // separator comma
				}
				if totalBytes+add > maxMCPToolListBytes {
					return nil, fmt.Errorf("mcp: server %q tool list exceeds 1 MiB (%d bytes)", serverName, totalBytes+add)
				}
				totalBytes += add
			}
			out = append(out, kept)
		}
		if len(out) >= mcpToolListLimit || res.NextCursor == "" {
			break
		}
		if page >= maxMCPToolListPages {
			return nil, fmt.Errorf("mcp: server %q tool list exceeded %d pages", serverName, maxMCPToolListPages)
		}
		cursor = res.NextCursor
	}
	return out, nil
}

func (c *MCPClient) finishAttemptFailure(a *mcpConnectAttempt, cause error) {
	c.mu.Lock()
	a.completed = true
	if c.attempt == a {
		c.attempt = nil
	}
	// A failed or cancelled attempt retains no connection buffers.
	a.sess = nil
	a.health = nil
	a.tools = nil
	closed := c.closed
	timedOut := a.timedOut
	name := c.server.Name
	cause = c.scrubError(cause)
	err := cause
	switch {
	case closed:
		err = &unavailableError{name: name, err: errors.New("client is closed")}
	case timedOut:
		err = fmt.Errorf("connect attempt for %q timed out after %v", name, c.connectTimeout())
	}
	// A timed-out attempt enters the cooldown too, so the next caller does not
	// dial the hanging server again at once.
	if !closed {
		c.lastRedial = time.Now()
		c.lastDialErr = err
	}
	a.err = err
	shouldLog := !closed
	c.mu.Unlock()
	if a.timer != nil {
		a.timer.Stop()
	}
	a.cancel()
	if shouldLog {
		slog.Error("agent/tools: mcp: failed to connect to server, skipping", "server", name, "error", err)
	}
	close(a.done)
}

// noteDead drops the stored session if it is still the one that failed.
func (c *MCPClient) noteDead(sess *mcp.ClientSession) {
	var (
		cancel  context.CancelFunc
		onClose func(*mcp.ClientSession)
	)
	c.mu.Lock()
	if c.sess == sess {
		cancel = c.sessCancel
		c.sess = nil
		c.health = nil
		c.sessCancel = nil
		c.tools = nil
		onClose = c.server.OnClose
	}
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if onClose != nil {
		onClose(sess)
	}
}

func (c *MCPClient) currentSession() *mcp.ClientSession {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sess
}

// Close cancels an attempt in flight, and a session that arrives after Close
// is closed at once. It waits for a listing's background Save to finish. Safe
// to call repeatedly.
func (c *MCPClient) Close() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	a := c.attempt
	sess := c.sess
	cancelSess := c.sessCancel
	name := c.server.Name
	onClose := c.server.OnClose
	c.sess = nil
	c.health = nil
	c.sessCancel = nil
	c.tools = nil
	c.mu.Unlock()
	if a != nil {
		if a.timer != nil {
			a.timer.Stop()
		}
		a.cancel()
		select {
		case <-a.done:
		case <-time.After(100 * time.Millisecond):
		}
	}
	if sess != nil {
		if err := sess.Close(); err != nil {
			slog.Warn("agent/tools: mcp: error closing session", "server", name, "error", err)
		}
		if onClose != nil {
			onClose(sess)
		}
	}
	if cancelSess != nil {
		cancelSess()
	}
	c.saveWG.Wait()
}

// exitOf reports whether health's server process was seen to end, and how.
// A nil health (a local subprocess, an HTTP endpoint) never reports an exit.
func exitOf(health MCPServerHealth) (status, tail string, ok bool) {
	if health == nil {
		return "", "", false
	}
	return health.Exited()
}

// deadSession reports whether err means "this session is finished and no
// amount of retrying it will help", the signal to redial. A live session
// never legitimately ends a call with any of these; caller-side context
// cancellation is excluded because the CALL gave up, not the session.
func deadSession(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	return errors.Is(err, mcp.ErrSessionMissing) ||
		errors.Is(err, mcp.ErrConnectionClosed) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, io.ErrClosedPipe) ||
		errors.Is(err, net.ErrClosed)
}

func (c *MCPClient) scrubError(err error) error {
	if err == nil || c.scrub == nil {
		return err
	}
	text := err.Error()
	if scrubbed := c.scrub(text); scrubbed != text {
		return &scrubbedError{msg: scrubbed, err: err}
	}
	return err
}

func cloneMCPTools(tools []MCPTool) []MCPTool {
	if tools == nil {
		return nil
	}
	out := make([]MCPTool, len(tools))
	for i, t := range tools {
		out[i] = t
		if t.InputSchema != nil {
			out[i].InputSchema = append(json.RawMessage(nil), t.InputSchema...)
		}
	}
	return out
}
