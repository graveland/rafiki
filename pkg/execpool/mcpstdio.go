// SPDX-License-Identifier: Apache-2.0

package execpool

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"connectrpc.com/connect"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/executorpb/executorpbconnect"
)

// mcpStdioStartTimeout bounds how long a dial waits for the executor to report
// that the process is running. A wedged executor must fail the dial rather than
// hang the child's first tool call.
const mcpStdioStartTimeout = 10 * time.Second

// MCPProcess is one process an executor starts from a user's own definition:
// the argv to execute directly, the env added to the process environment, and
// the budget key its crash-loop and stream budget is counted under. Label is
// only for messages; argv and env are never logged.
type MCPProcess struct {
	Label     string
	Argv      []string
	Env       map[string]string
	BudgetKey string
}

// MCPStdioTransport is an mcp.Transport that hosts one MCP server process on
// an executor and relays its stdio. The process is either a command the
// executor's operator declared by name, or an MCPProcess from a user's own
// definition.
//
// It is the SDK's stdio seam and nothing more: the executor relays bytes, the
// daemon frames newline-delimited JSON-RPC, and neither side parses the other's
// protocol. One process exists for the life of one connection; closing the
// connection ends the stream, which is what makes the executor kill the
// process group.
type MCPStdioTransport struct {
	pool       *Pool
	executorID string
	name       string
	process    *MCPProcess

	mu     sync.Mutex
	exited bool
	status string
	tail   string
}

// NewMCPStdioTransport builds the transport for one declared command on one
// executor. The executor ID is resolved ONCE, at spawn: a child's MCP server
// cannot hop machines mid-life.
func NewMCPStdioTransport(p *Pool, executorID, name string) *MCPStdioTransport {
	return &MCPStdioTransport{pool: p, executorID: executorID, name: name}
}

// NewMCPProcessTransport builds the transport for one process from a user's
// own definition on one executor. It checks the executor's mcp_definitions
// capability at CONNECT time, before opening the stream, so an executor that
// does not accept definitions receives nothing.
func NewMCPProcessTransport(p *Pool, executorID string, proc MCPProcess) *MCPStdioTransport {
	copied := proc
	copied.Argv = append([]string(nil), proc.Argv...)
	if proc.Env != nil {
		copied.Env = make(map[string]string, len(proc.Env))
		for k, v := range proc.Env {
			copied.Env[k] = v
		}
	}
	return &MCPStdioTransport{pool: p, executorID: executorID, process: &copied}
}

// display is the name this transport's messages and logs use. It is never the
// argv: a definition is known by its label, or by its budget key when the
// caller supplied no label.
func (t *MCPStdioTransport) display() string {
	if t.process == nil {
		return t.name
	}
	if t.process.Label != "" {
		return t.process.Label
	}
	if t.process.BudgetKey != "" {
		return t.process.BudgetKey
	}
	return "mcp definition"
}

// Exited reports whether the executor OBSERVED the server process end, and how.
// It is a flag rather than an error identity on purpose: the SDK wraps and
// unwraps errors on the way up, so an error value would be a rule that
// silently stops holding after an SDK bump.
func (t *MCPStdioTransport) Exited() (status, tail string, ok bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.status, t.tail, t.exited
}

func (t *MCPStdioTransport) noteExited(status, tail string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.exited, t.status, t.tail = true, status, tail
}

// Connect opens the MCPStdio stream, starts the declared process, and returns a
// Connection over its stdio. A spawn failure surfaces here, synchronously, as
// the dial error — the caller learns why before it begins its handshake.
func (t *MCPStdioTransport) Connect(ctx context.Context) (mcp.Connection, error) {
	return t.connect(ctx, nil)
}

// beforeHandoff is a test seam for the race between Started and cancellation.
func (t *MCPStdioTransport) connect(ctx context.Context, beforeHandoff func(context.Context)) (mcp.Connection, error) {
	if t.pool == nil {
		return nil, fmt.Errorf("execpool: mcp server %q: no executor pool", t.display())
	}
	var (
		client executorpbconnect.ExecutorServiceClient
		err    error
	)
	if t.process != nil {
		client, err = t.pool.connectClientForMCPDefinitions(t.executorID)
		if err != nil {
			var unsupported *mcpDefinitionsUnsupportedError
			if errors.As(err, &unsupported) {
				return nil, err
			}
			return nil, fmt.Errorf("execpool: mcp server %q: %w", t.display(), err)
		}
	} else {
		client, err = t.pool.connectClientFor(t.executorID)
		if err != nil {
			return nil, fmt.Errorf("execpool: mcp server %q: %w", t.display(), err)
		}
	}
	// NOT the caller's context: the session outlives the CONNECT (and a redial
	// happens on a tool call's context, which is cancelled the moment that call
	// returns). The stream ends when the connection is closed, or when the
	// process exits — never because a handshake's ctx expired.
	sctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stream := client.MCPStdio(sctx)
	abort := func() {
		cancel()
		// After response headers, HTTP/2 can be blocked reading the request
		// pipe and won't observe cancellation until that read unblocks.
		// Close the request only after Send has returned (same stream side).
		_ = stream.CloseRequest()
	}

	// The caller can cancel startup, including a blocked Send, but a
	// successfully started stream must outlive the caller's dial context.
	stop := context.AfterFunc(ctx, cancel)
	first, err := t.start(ctx, stream, mcpStdioStartTimeout)
	if err == nil && first.GetStarted() != nil && beforeHandoff != nil {
		beforeHandoff(sctx)
	}
	if !stop() && !errors.Is(err, ctx.Err()) {
		err = errors.Join(err, ctx.Err())
	}
	if err != nil {
		abort()
		return nil, t.dialError(err)
	}
	if first.GetStarted() == nil {
		abort()
		return nil, fmt.Errorf("execpool: mcp server %q: first response message was not started", t.display())
	}
	if t.process == nil {
		slog.Debug("execpool: mcp server started", "server", t.display(), "executor", t.executorID,
			"pid", first.GetStarted().GetPid(), "program", first.GetStarted().GetProgram())
	} else {
		slog.Debug("execpool: mcp server started", "server", t.display(), "executor", t.executorID,
			"pid", first.GetStarted().GetPid())
	}

	pr, pw := io.Pipe()
	conn := &mcpStdioConn{
		stream: stream,
		pr:     pr,
		done:   make(chan struct{}),
		cancel: cancel,
	}
	go t.pump(conn, pw)

	// IOTransport is the SDK's newline-delimited-JSON seam; the same conn is
	// both halves so Close reaches the stream through either.
	inner, err := (&mcp.IOTransport{Reader: conn, Writer: conn}).Connect(ctx)
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("execpool: mcp server %q: %w", t.display(), err)
	}
	return inner, nil
}

// dialError names a dial failure. An Unimplemented answer is a VERSION GAP, not
// a server failure: only a binary that implements MCPStdio can advertise a name
// for it, so this should be unreachable in practice — and when it is not, the
// operator needs to know the machine is running an older executor rather than
// chase a broken MCP server.
func (t *MCPStdioTransport) dialError(err error) error {
	if connect.CodeOf(err) == connect.CodeUnimplemented {
		return fmt.Errorf("execpool: mcp server %q: executor %s does not implement MCPStdio — it is older than this daemon, so update the executor: %w",
			t.display(), t.executorID, err)
	}
	return fmt.Errorf("execpool: mcp server %q: %w", t.display(), err)
}

// pump relay frames until the stream ends: stdout into the pipe the SDK reads,
// stderr into the health record, exit into the pipe's error.
func (t *MCPStdioTransport) pump(conn *mcpStdioConn, pw *io.PipeWriter) {
	var tail []byte
	for {
		msg, err := conn.stream.Receive()
		if err != nil {
			// No exit frame: the stream died without the executor OBSERVING the
			// process end — a disconnect, a rolling pod, a closed session. That
			// is an ambiguous death, which the caller may retry (unlike an
			// observed exit, which noteExited records).
			pw.CloseWithError(fmt.Errorf("mcp server %q: stream ended: %w", t.display(), err))
			return
		}
		switch {
		case msg.GetStdout() != nil:
			// Written as it arrives: the executor does not know where lines
			// are and neither do we; IOTransport reassembles frames.
			if _, werr := pw.Write(msg.GetStdout().GetData()); werr != nil {
				return
			}
		case msg.GetStderr() != nil:
			chunk := msg.GetStderr().GetData()
			slog.Debug("execpool: mcp server stderr", "server", t.display(), "executor", t.executorID,
				"data", string(chunk))
			tail = append(tail, chunk...)
			if len(tail) > mcpStdioStderrMax {
				tail = tail[len(tail)-mcpStdioStderrMax:]
			}
		case msg.GetExit() != nil:
			exit := msg.GetExit()
			status := mcpExitStatus(int(exit.GetCode()), exit.GetSignal())
			text := exit.GetStderrTail()
			if text == "" {
				text = string(tail)
			}
			t.noteExited(status, text)
			pw.CloseWithError(fmt.Errorf("mcp server %q exited (%s): %s", t.display(), status, text))
			return
		}
	}
}

// mcpStdioStderrMax matches the executor's ring buffer: enough to carry the
// reason a server died, bounded because stderr is attacker-controlled text.
const mcpStdioStderrMax = 4 * 1024

// mcpExitStatus renders a process's fate the same way the executor does.
func mcpExitStatus(code int, signal string) string {
	if signal != "" {
		return "signal " + signal
	}
	return fmt.Sprintf("exit code %d", code)
}

type mcpStdioStarter interface {
	Send(*executorpb.MCPStdioRequest) error
	Receive() (*executorpb.MCPStdioResponse, error)
}

func (t *MCPStdioTransport) start(ctx context.Context, stream mcpStdioStarter, timeout time.Duration) (*executorpb.MCPStdioResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	start := &executorpb.MCPStdioStart{Name: t.name}
	if t.process != nil {
		env := make(map[string]string, len(t.process.Env))
		for k, v := range t.process.Env {
			env[k] = v
		}
		start = &executorpb.MCPStdioStart{
			Argv:      append([]string(nil), t.process.Argv...),
			Env:       env,
			BudgetKey: t.process.BudgetKey,
		}
	}
	sendErr := stream.Send(&executorpb.MCPStdioRequest{
		Msg: &executorpb.MCPStdioRequest_Start{Start: start},
	})
	if sendErr != nil && !errors.Is(sendErr, io.EOF) {
		return nil, sendErr
	}

	// Connect can report wrapped EOF from Send when the peer has already
	// rejected the RPC. Read the status before cancelling the stream; EOF
	// alone is not a version gap. A failed Send never becomes a successful
	// start, nor do we resend Start (which may already have reached the peer).
	first, recvErr := receiveMCPStdioStart(ctx, stream, timeout)
	if sendErr == nil {
		return first, recvErr
	}
	if connect.IsWireError(recvErr) || connect.CodeOf(recvErr) != connect.CodeUnknown {
		return nil, recvErr
	}
	if recvErr != nil {
		return nil, fmt.Errorf("%w (receiving startup status: %w)", sendErr, recvErr)
	}
	return nil, sendErr
}

// The caller cancels the stream on failure, unblocking a pending Receive. The
// buffered result lets that goroutine exit even if the dial already returned.
func receiveMCPStdioStart(ctx context.Context, stream mcpStdioStarter, timeout time.Duration) (*executorpb.MCPStdioResponse, error) {
	type result struct {
		msg *executorpb.MCPStdioResponse
		err error
	}
	ch := make(chan result, 1)
	go func() {
		msg, err := stream.Receive()
		ch <- result{msg: msg, err: err}
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case r := <-ch:
		return r.msg, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
		return nil, fmt.Errorf("no start from the executor within %v: %w", timeout, context.DeadlineExceeded)
	}
}

// mcpStdioConn is the Connection's stdio: reads come from the pipe the pump
// fills, writes become stdin frames, and Close ends the stream.
type mcpStdioConn struct {
	stream *connect.BidiStreamForClient[executorpb.MCPStdioRequest, executorpb.MCPStdioResponse]
	pr     *io.PipeReader

	cancelOnce sync.Once
	cancel     context.CancelFunc
	done       chan struct{} // closed when the caller closes the connection
	writeMu    sync.Mutex
}

func (c *mcpStdioConn) Read(p []byte) (int, error) { return c.pr.Read(p) }

// Write sends one stdin chunk. Half-closing the request stream is what tells
// the executor the process's stdin is done, so the EOF case is a CloseRequest.
func (c *mcpStdioConn) Write(p []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	select {
	case <-c.done:
		return 0, io.ErrClosedPipe
	default:
	}
	if err := c.stream.Send(&executorpb.MCPStdioRequest{
		Msg: &executorpb.MCPStdioRequest_Stdin{Stdin: append([]byte(nil), p...)},
	}); err != nil {
		return 0, err
	}
	return len(p), nil
}

// Close ends the session: the request stream is half-closed, the pipe reader is
// released, and the stream is cancelled — which is what makes the executor kill
// the process group. Idempotent.
func (c *mcpStdioConn) Close() error {
	c.cancelOnce.Do(func() {
		close(c.done)
		_ = c.stream.CloseRequest()
		c.cancel()
		c.pr.Close()
	})
	return nil
}
