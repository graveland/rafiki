package executor

import (
	"context"
	"errors"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/projectctx"
)

// ProjectFacts reads matching inputs where the workspace lives. Only a
// provisioned handle may select the directory so callers cannot pass a path.
func (s *Server) ProjectFacts(
	ctx context.Context,
	req *connect.Request[executorpb.ProjectFactsRequest],
) (*connect.Response[executorpb.ProjectFactsResponse], error) {
	ws, ok := s.wsReg.get(req.Msg.GetWorkspaceId())
	if !ok {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("unknown workspace"))
	}

	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	facts, err := projectctx.LoadFacts(ctx, ws.workdir)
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
