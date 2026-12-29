// SPDX-License-Identifier: Apache-2.0

package daraja

import (
	"context"
	"errors"
	"net/http"
	"sync"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/darajapb"
	"go.graveland.dev/rafiki/pkg/darajapb/darajapbconnect"
)

// Server exposes one Host over Connect.
type Server struct {
	host *Host

	mu       sync.Mutex
	pending  *darajapb.RelayResponse
	attached bool

	// A relay EOF makes the daemon close the whole socket. Serialize its
	// terminal decision (and a signal-driven exit) with Shutdown RPC entry.
	shutdownRPCStarted bool
	endingTransport    bool

	shutdownOnce sync.Once
	shutdownCh   chan struct{}
}

func NewServer(h *Host) *Server {
	return &Server{host: h, shutdownCh: make(chan struct{})}
}

// ShutdownRequested closes when a peer has called Shutdown. daraja dies with
// its child, so the process must exit rather than serve an empty host.
func (s *Server) ShutdownRequested() <-chan struct{} { return s.shutdownCh }

func (s *Server) Routes() (string, http.Handler) {
	return darajapbconnect.NewDarajaServiceHandler(s)
}

func (s *Server) Health(
	ctx context.Context, req *connect.Request[darajapb.HealthRequest],
) (*connect.Response[darajapb.HealthResponse], error) {
	return connect.NewResponse(&darajapb.HealthResponse{
		Pid:     int32(s.host.PID()),
		Running: s.host.Running(),
	}), nil
}

func (s *Server) Restart(
	ctx context.Context, req *connect.Request[darajapb.RestartRequest],
) (*connect.Response[darajapb.RestartResponse], error) {
	// A script child is never restarted — a script's exit IS its result, and
	// respawn is off for the kind (Host.respawn gives up). The refusal is
	// explicit rather than incidental: an explicit script spec maps to a kind
	// -only ChildSpec (the executor owns the resolved argv) and would fail
	// startLocked's empty-argv refusal anyway, but a nil-spec Restart would
	// happily RE-RUN the held resolved spec — restarting work whose outcome
	// the consumer is settling. Nothing calls this today (Restart's only
	// caller is claude's abort path), so the refusal is structure, not
	// behaviour: the RPC itself carries the invariant.
	if s.host.hostedKind() == KindScript {
		return nil, connect.NewError(connect.CodeFailedPrecondition,
			errors.New("daraja: a script child is never restarted — its exit is its result"))
	}
	if g := req.Msg.GetGrace(); g != nil {
		if err := g.CheckValid(); err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, err)
		}
	}
	pid, err := s.host.Restart(
		SpecFromProto(req.Msg.GetSpec()),
		req.Msg.GetGrace().AsDuration(),
	)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(&darajapb.RestartResponse{Pid: int32(pid)}), nil
}

// SpecFromProto maps the wire spec onto the host's. A nil message yields the
// zero ChildSpec, which Restart reads as "reuse what you hold".
//
// Exported because it is half of the daraja path's argv pipeline —
// ClaudeParamsForRequest's wire params ride a ChildSpec across the Restart RPC
// and come out here — and test/integration's TestClaudeArgvIdenticalAcrossPaths
// drives that whole chain against the local-subprocess builder, so the wire→
// host mapping cannot drift from what production sends.
//
// A SCRIPT spec maps to a kind-only ChildSpec, deliberately without argv: the
// script's argv is resolved by the executor from its synced cache BEFORE
// daraja starts (repo/script names are not paths), and nothing that can call
// Restart ever calls it for a script — a script's exit is its result. A spec
// this function maps carries no run, and restarting into one fails at
// startLocked's empty-argv refusal rather than re-running the script blind.
func SpecFromProto(p *darajapb.ChildSpec) ChildSpec {
	if p == nil {
		return ChildSpec{}
	}
	switch p.GetKind() {
	case darajapb.Kind_KIND_CLAUDE:
		c := p.GetClaude()
		return ChildSpec{
			Kind:               KindClaude,
			Model:              c.GetModel(),
			ResumeSession:      c.GetResumeSession(),
			PermissionMode:     c.GetPermissionMode(),
			AppendSystemPrompt: c.GetAppendSystemPrompt(),
			ExtraArgs:          c.GetExtraArgs(),
			// WorkspaceTools is argv (the disallow list and the coordination
			// paragraph), so a Restart must re-read it — unlike the launch-only
			// proxy block, which daraja never touches here.
			WorkspaceTools: c.GetWorkspaceTools(),
			// ToolSelection is argv too, and re-read by every Restart, so a
			// restart that carried none cannot regain every server and built-in.
			ToolSelection: ToolSelectionFromProto(c.GetToolSelection()),
		}
	case darajapb.Kind_KIND_SCRIPT:
		return ChildSpec{Kind: KindScript}
	}
	return ChildSpec{}
}

func (s *Server) Shutdown(
	ctx context.Context, req *connect.Request[darajapb.ShutdownRequest],
) (*connect.Response[darajapb.ShutdownResponse], error) {
	if g := req.Msg.GetGrace(); g != nil {
		if err := g.CheckValid(); err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, err)
		}
	}
	s.mu.Lock()
	if s.endingTransport {
		s.mu.Unlock()
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("daraja: transport is ending"))
	}
	s.shutdownRPCStarted = true
	s.mu.Unlock()
	code, sig, err := s.host.Shutdown(req.Msg.GetGrace().AsDuration())
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	s.shutdownOnce.Do(func() { close(s.shutdownCh) })
	response := &darajapb.ShutdownResponse{ExitCode: int32(code), Signal: sig}
	if id := s.host.TerminalLaunchID(); id != "" {
		response.LaunchId, response.Reaped = id, true
	}
	return connect.NewResponse(response), nil
}

// KeepShutdownTail reports whether a Shutdown RPC may have a reply to
// deliver. If not, commit to ending the transport; later arrivals must not
// start an RPC whose reply could be cut off by that decision.
func (s *Server) KeepShutdownTail() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.shutdownRPCStarted {
		return true
	}
	s.endingTransport = true
	return false
}

// attach claims the single Relay slot. Two streams consuming one event channel
// would split the child's output between them at random.
func (s *Server) attach() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.attached {
		return false
	}
	s.attached = true
	return true
}

func (s *Server) detach() {
	s.mu.Lock()
	s.attached = false
	s.mu.Unlock()
}

// stash keeps an event that was taken off the host's channel and not
// delivered, so the next stream sends it first.
//
// This is what keeps the backpressure guarantee honest across a reconnect. The
// host blocks rather than dropping output (see Host.emit), but that protects
// only events still IN the channel; one already dequeued is the server's
// responsibility and was previously discarded on a failed send.
func (s *Server) stash(resp *darajapb.RelayResponse) {
	s.mu.Lock()
	s.pending = resp
	s.mu.Unlock()
}

func (s *Server) takePending() *darajapb.RelayResponse {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.pending
	s.pending = nil
	return p
}

// Relay pumps stdin in one goroutine and events out on this one.
//
// The receive side runs concurrently because a bidi stream's Receive blocks;
// doing both on one goroutine would mean the child's output only moved when the
// caller happened to send something.
func (s *Server) Relay(
	ctx context.Context,
	stream *connect.BidiStream[darajapb.RelayRequest, darajapb.RelayResponse],
) error {
	if !s.attach() {
		return connect.NewError(connect.CodeAlreadyExists,
			errors.New("daraja: a relay stream is already attached"))
	}
	defer s.detach()

	go func() {
		for {
			req, err := stream.Receive()
			if err != nil {
				return
			}
			if b := req.GetStdin(); len(b) > 0 {
				if werr := s.host.WriteStdin(b); werr != nil {
					return
				}
			}
		}
	}()

	if p := s.takePending(); p != nil {
		if err := stream.Send(p); err != nil {
			s.stash(p)
			return err
		}
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.host.Done():
			// The host is finished — but an event already taken off the channel
			// may still be queued in front of this select, and select picks
			// randomly between two ready cases. A final Exited stranded that way
			// would never reach the consumer, whose Wait would then hang for a
			// child that ended long ago (a script's exit is its result — exactly
			// the case where the last event is the one that matters). Drain the
			// remaining events before ending the stream.
			for {
				select {
				case ev := <-s.host.Events():
					resp, err := relayResponse(ev)
					if err != nil {
						return err
					}
					if err := stream.Send(resp); err != nil {
						s.stash(resp)
						return err
					}
				default:
					if s.KeepShutdownTail() {
						// Relay EOF would close the inverted socket before the
						// peer could receive the Shutdown response.
						<-ctx.Done()
						return ctx.Err()
					}
					return nil
				}
			}
		case ev := <-s.host.Events():
			resp, err := relayResponse(ev)
			if err != nil {
				return err
			}
			if err := stream.Send(resp); err != nil {
				// Taken off the channel and not delivered: hold it for the
				// next stream rather than dropping it on the floor.
				s.stash(resp)
				return err
			}
		}
	}
}

func relayResponse(ev Event) (*darajapb.RelayResponse, error) {
	switch {
	case len(ev.Stdout) > 0:
		return &darajapb.RelayResponse{
			Event: &darajapb.RelayResponse_Stdout{Stdout: ev.Stdout},
		}, nil
	case len(ev.Stderr) > 0:
		return &darajapb.RelayResponse{
			Event: &darajapb.RelayResponse_Stderr{Stderr: ev.Stderr},
		}, nil
	case ev.Restarted != nil:
		return &darajapb.RelayResponse{
			Event: &darajapb.RelayResponse_Restarted{
				Restarted: &darajapb.ProcessRestarted{Pid: int32(*ev.Restarted)},
			},
		}, nil
	case ev.Exited != nil:
		return &darajapb.RelayResponse{
			Event: &darajapb.RelayResponse_Exited{
				Exited: &darajapb.ProcessExited{
					ExitCode: int32(ev.Exited.ExitCode),
					Signal:   ev.Exited.Signal,
				},
			},
		}, nil
	}
	return nil, errors.New("daraja: empty event")
}
