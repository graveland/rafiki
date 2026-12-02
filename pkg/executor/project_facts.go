package executor

import (
	"context"
	"errors"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/projectctx"
)

const (
	projectFactsConcurrency  = 4
	projectFactsWaitCapacity = 64
)

// ProjectFacts reads matching inputs in the executor's filesystem without
// requiring the caller to provision a workspace just for this lookup.
func (s *Server) ProjectFacts(
	ctx context.Context,
	req *connect.Request[executorpb.ProjectFactsRequest],
) (*connect.Response[executorpb.ProjectFactsResponse], error) {
	id, requested := req.Msg.GetWorkspaceId(), req.Msg.GetWorkdir()
	if (id == "") == (requested == "") {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("set exactly one of workspace_id or workdir"))
	}

	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if ctx.Err() != nil {
		return nil, projectFactsContextError(ctx)
	}
	var ws *workspace
	if id != "" {
		var ok bool
		ws, ok = s.wsReg.get(id)
		if !ok {
			return nil, connect.NewError(connect.CodeNotFound, errors.New("unknown workspace"))
		}
	}
	if err := s.acquireProjectFactsSlot(ctx); err != nil {
		return nil, err
	}
	if ctx.Err() != nil {
		// The slot may have become free at the same time the wait ended.
		<-s.projectFactsSlots
		return nil, projectFactsContextError(ctx)
	}
	type result struct {
		response *connect.Response[executorpb.ProjectFactsResponse]
		err      error
	}
	done := make(chan result, 1)
	go func() {
		resp, err := s.readProjectFacts(ctx, requested, ws)
		// Only the worker releases its slot, even when the RPC already returned.
		<-s.projectFactsSlots
		done <- result{resp, err}
	}()
	select {
	case <-ctx.Done():
		return nil, projectFactsContextError(ctx)
	case r := <-done:
		if ctx.Err() != nil {
			return nil, projectFactsContextError(ctx)
		}
		return r.response, r.err
	}
}

// Admit a small burst without creating a worker per waiter. Once that waiting
// room is full, refuse overload rather than parking any more handlers.
func (s *Server) acquireProjectFactsSlot(ctx context.Context) error {
	select {
	case s.projectFactsSlots <- struct{}{}:
		return nil
	default:
	}
	select {
	case s.projectFactsWaiters <- struct{}{}:
		defer func() { <-s.projectFactsWaiters }()
	default:
		if ctx.Err() != nil {
			return projectFactsContextError(ctx)
		}
		return connect.NewError(connect.CodeResourceExhausted, errors.New("executor project facts capacity exhausted"))
	}
	select {
	case s.projectFactsSlots <- struct{}{}:
		return nil
	case <-ctx.Done():
		return projectFactsContextError(ctx)
	}
}

func projectFactsContextError(ctx context.Context) error {
	if ctx.Err() == context.DeadlineExceeded {
		return connect.NewError(connect.CodeDeadlineExceeded, context.DeadlineExceeded)
	}
	return connect.NewError(connect.CodeCanceled, context.Canceled)
}

func (s *Server) readProjectFacts(ctx context.Context, requested string, ws *workspace) (*connect.Response[executorpb.ProjectFactsResponse], error) {
	if ctx.Err() != nil {
		return nil, projectFactsContextError(ctx)
	}
	var dir string
	if ws != nil {
		// A directory switch can hold this lock while resolving the pending
		// workdir. Take it inside the bounded worker, not on the RPC goroutine.
		dir = ws.projectDir()
		if dir == "" {
			return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("workspace has no project working directory"))
		}
		if ctx.Err() != nil {
			return nil, projectFactsContextError(ctx)
		}
	} else {
		var err error
		dir, err = s.projectFactsResolve(requested, s.opts.Root)
		if err != nil {
			// Validation errors may carry the requested path. The interceptor logs RPC errors.
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("workdir must be an absolute, existing directory on the executor"))
		}
		if ctx.Err() != nil {
			return nil, projectFactsContextError(ctx)
		}
	}
	facts, err := s.projectFactsLoad(ctx, dir)
	if err != nil {
		// The RPC interceptor logs errors, so do not attach workspace details.
		return nil, connect.NewError(connect.CodeInternal, errors.New("could not gather workspace project facts"))
	}
	// Native Git and filesystem strings can contain bytes that protobuf
	// cannot encode. Validation errors contain no workspace values.
	if err := projectctx.ValidateRenderFacts(facts); err != nil {
		if errors.Is(err, projectctx.ErrRenderFactsUTF8) {
			return nil, connect.NewError(connect.CodeInternal, errors.New("executor project facts contain invalid UTF-8"))
		}
		return nil, connect.NewError(connect.CodeInternal, errors.New("executor project facts exceed render limits"))
	}
	resp := &executorpb.ProjectFactsResponse{
		Cwd:              facts.Cwd,
		InGit:            facts.InGit,
		GitToplevel:      facts.GitToplevel,
		MainCheckout:     facts.MainCheckout,
		GitConfigProject: facts.GitConfigProject,
	}
	for _, remote := range facts.Remotes {
		resp.Remotes = append(resp.Remotes, &executorpb.ProjectRemote{Name: remote.Name, Url: remote.URL})
	}
	for _, marker := range facts.Markers {
		resp.Markers = append(resp.Markers, &executorpb.ProjectMarker{Dir: marker.Dir, File: marker.File, Slug: marker.Slug})
	}
	return connect.NewResponse(resp), nil
}
