package executor

import (
	"context"
	"errors"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/projectctx"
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
	var dir string
	if requested != "" {
		var err error
		dir, err = resolveWorkdir(requested, s.opts.Root)
		if err != nil {
			// Validation errors may carry the requested path. The interceptor logs RPC errors.
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("workdir must be an absolute, existing directory on the executor"))
		}
	} else {
		ws, ok := s.wsReg.get(id)
		if !ok {
			return nil, connect.NewError(connect.CodeNotFound, errors.New("unknown workspace"))
		}
		dir = ws.workdir
	}
	facts, err := projectctx.LoadFacts(ctx, dir)
	if err != nil {
		switch ctx.Err() {
		case context.Canceled:
			return nil, connect.NewError(connect.CodeCanceled, context.Canceled)
		case context.DeadlineExceeded:
			return nil, connect.NewError(connect.CodeDeadlineExceeded, context.DeadlineExceeded)
		default:
			// The RPC interceptor logs errors, so do not attach workspace details.
			return nil, connect.NewError(connect.CodeInternal, errors.New("could not gather workspace project facts"))
		}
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
