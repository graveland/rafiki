// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"errors"

	"connectrpc.com/connect"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

// SetBuiltinTools attaches the list ListBuiltinTools answers: every built-in
// tool of the fundi runtime, sorted by name. The list is fixed for the life of
// the process.
func (s *Server) SetBuiltinTools(tools []*rafikiv1.BuiltinTool) {
	if tools == nil {
		return
	}
	s.builtinTools.Store(&tools)
}

// ListBuiltinTools serves the ListBuiltinTools RPC.
func (s *Server) ListBuiltinTools(
	context.Context, *connect.Request[rafikiv1.ListBuiltinToolsRequest],
) (*connect.Response[rafikiv1.ListBuiltinToolsResponse], error) {
	p := s.builtinTools.Load()
	if p == nil {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("built-in tools not yet wired"))
	}
	return connect.NewResponse(&rafikiv1.ListBuiltinToolsResponse{Tools: *p}), nil
}
