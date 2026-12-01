package executor

import (
	"context"
	"errors"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/executorpb"
)

const projectFactsConcurrency = 4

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
	var dir string
	if id != "" {
		ws, ok := s.wsReg.get(id)
		if !ok {
			return nil, connect.NewError(connect.CodeNotFound, errors.New("unknown workspace"))
		}
		dir = ws.workdir
	}
	// Refuse overload rather than queueing handlers or starting more workers.
	// A canceled request does not make a stuck syscall's slot available.
	select {
	case s.projectFactsSlots <- struct{}{}:
	default:
		if ctx.Err() != nil {
			return nil, projectFactsContextError(ctx)
		}
		return nil, connect.NewError(connect.CodeResourceExhausted, errors.New("executor project facts capacity exhausted"))
	}
	type result struct {
		response *connect.Response[executorpb.ProjectFactsResponse]
		err      error
	}
	done := make(chan result, 1)
	go func() {
		resp, err := s.readProjectFacts(ctx, requested, dir)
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

func projectFactsContextError(ctx context.Context) error {
	if ctx.Err() == context.DeadlineExceeded {
		return connect.NewError(connect.CodeDeadlineExceeded, context.DeadlineExceeded)
	}
	return connect.NewError(connect.CodeCanceled, context.Canceled)
}

func (s *Server) readProjectFacts(ctx context.Context, requested, dir string) (*connect.Response[executorpb.ProjectFactsResponse], error) {
	if ctx.Err() != nil {
		return nil, projectFactsContextError(ctx)
	}
	if requested != "" {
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
