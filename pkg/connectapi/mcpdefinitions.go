// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"errors"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/mcpdefs"
	"go.graveland.dev/rafiki/pkg/server"
)

// The per-user MCP definition verbs manage one user's own MCP servers. A
// definition carries no secret: header and env values hold
// {secret:<name>.<field>} references the daemon resolves when it connects, and
// no handler here ever resolves or returns one.
//
// The owner is never a request field. Every handler takes the caller's own
// durable user id from the connection identity, so an admin gets no
// cross-owner read or write and a request cannot name another owner. The
// policy gate (cmd/rafikid/connect_policy.go) classifies all four namedUser,
// which refuses the unix socket's local trust and every child credential;
// mcpDefinitionOwner below repeats the identity requirement as defence in
// depth, because a child credential carries its owner's UserID and a
// UserID-shaped check alone cannot tell the two apart.

// ErrMcpDefinitionNotFound is what an McpDefinitionManager returns for a
// definition that does not exist. It is a package-local sentinel so cmd/rafiki
// can link this package without dragging in pkg/mcpdefsdb.
var ErrMcpDefinitionNotFound = errors.New("MCP definition not found")

// ErrMcpDefinitionInvalid marks an McpDefinitionManager failure that is the
// caller's fault: a name another definition of the same owner already holds
// after normalization, the live-definition cap, a secret reference the daemon
// cannot resolve. mcpDefinitionError maps it to InvalidArgument.
var ErrMcpDefinitionInvalid = errors.New("invalid MCP definition")

// McpDefinitionRow is one stored definition plus the facts only the daemon
// knows: the resolved executor machine name and the cached connection state.
// Executor is the machine name when reading, even when the definition was
// written with an executor id. ToolCount is nil until a connection has
// succeeded with the current configuration, and ExecutorConnected is set only
// for a definition with an executor.
type McpDefinitionRow struct {
	Definition        mcpdefs.Definition
	Executor          string
	ToolCount         *int
	ToolsAt           time.Time
	ExecutorConnected *bool
}

// McpCentralEntry is one entry of the daemon host's mcp.json, as the caller's
// listing sees it: the name, the method and whether the caller's own
// definition of that normalised name replaces it.
type McpCentralEntry struct {
	Name     string
	Method   string
	Replaced bool
}

// McpTestResult is the outcome of one connection attempt. A failed connection
// is an answer, not an error: OK is false and Error says why, without quoting
// a header or env value.
type McpTestResult struct {
	OK    bool
	Error string
	Tools []string
	Took  time.Duration
}

// McpDefinitionManager is the narrow slice of the daemon needed to manage the
// caller's own MCP definitions. Every method takes owner explicitly because the
// handler already holds it from the connection identity and must pass the SAME
// owner to every call: there is no second resolution that could disagree.
//
// d.ExecutorID holds the machine name or id as typed. Put validates and
// upserts by name, returning the stored definition with its resolved executor
// and cached state. List returns the owner's definitions plus the central
// entries visible to them. Delete tombstones one definition by name. Test
// connects once and reports the outcome. A manager returns
// ErrMcpDefinitionNotFound and ErrMcpDefinitionInvalid as those sentinels
// (wrapped is fine); anything else is reported as internal.
type McpDefinitionManager interface {
	Put(ctx context.Context, owner string, d mcpdefs.Definition) (McpDefinitionRow, error)
	List(ctx context.Context, owner string) ([]McpDefinitionRow, []McpCentralEntry, error)
	Delete(ctx context.Context, owner, name string) error
	Test(ctx context.Context, owner, name string) (McpTestResult, error)
}

// SetMcpDefinitionManager attaches the MCP definition backend. A nil manager is
// refused rather than stored, the same rule as SetSecretManager: storing &m
// for a nil interface would defeat mcpDefinitionManager's Unavailable path and
// nil-panic the first handler call instead.
func (s *Server) SetMcpDefinitionManager(m McpDefinitionManager) {
	if m == nil {
		return
	}
	s.mcpDefs.Store(&m)
}

func (s *Server) mcpDefinitionManager() (McpDefinitionManager, error) {
	p := s.mcpDefs.Load()
	if p == nil {
		return nil, connect.NewError(connect.CodeUnavailable,
			errors.New("MCP definitions backend not yet wired"))
	}
	return *p, nil
}

// mcpDefinitionOwner is the caller's own durable user id, the only owner a
// definition is ever stored against or read from. The provenance clause is
// what separates a real user from a child credential carrying its owner's
// UserID.
func mcpDefinitionOwner(ctx context.Context) (string, error) {
	id := server.IdentityFromContext(ctx)
	if id == nil || id.UserID == "" {
		return "", connect.NewError(connect.CodePermissionDenied,
			errors.New("MCP definitions need a user credential; log in with `rafiki login` or use a profile with a user token"))
	}
	if !id.IsUserCredential() {
		return "", connect.NewError(connect.CodePermissionDenied,
			errors.New("MCP definitions are a user-credential surface; a child credential cannot read or write its owner's"))
	}
	return id.UserID, nil
}

// mcpDefinitionError maps a manager failure onto a Connect code. A missing
// definition is NotFound, caller input the manager refused is InvalidArgument,
// and anything else is internal with the text redacted. An already-coded
// *connect.Error passes through untouched.
func mcpDefinitionError(err error) error {
	var ce *connect.Error
	if errors.As(err, &ce) {
		return err
	}
	if errors.Is(err, ErrMcpDefinitionNotFound) {
		return connect.NewError(connect.CodeNotFound, err)
	}
	if errors.Is(err, ErrMcpDefinitionInvalid) {
		return connect.NewError(connect.CodeInvalidArgument, err)
	}
	return unmappedErr(err, "mapper", "mcpDefinitionError")
}

// mcpDefinitionFromProto maps the wire definition onto the domain type. Owner,
// ID, Version and UpdatedAt are never taken from the request: the owner is the
// connection's, and the store owns the rest.
func mcpDefinitionFromProto(m *rafikiv1.McpDefinition) mcpdefs.Definition {
	d := mcpdefs.Definition{
		Name:       m.GetName(),
		Method:     mcpdefs.Method(m.GetMethod()),
		URL:        m.GetUrl(),
		ExecutorID: m.GetExecutor(),
	}
	if argv := m.GetArgv(); len(argv) > 0 {
		d.Argv = append([]string{}, argv...)
	}
	if headers := m.GetHeaders(); len(headers) > 0 {
		d.Headers = make(map[string]string, len(headers))
		for k, v := range headers {
			d.Headers[k] = v
		}
	}
	if env := m.GetEnv(); len(env) > 0 {
		d.Env = make(map[string]string, len(env))
		for k, v := range env {
			d.Env[k] = v
		}
	}
	return d
}

// mcpDefinitionToProto renders one definition. executor overrides the
// definition's stored executor id with the resolved machine name when the
// daemon supplied one.
func mcpDefinitionToProto(d mcpdefs.Definition, executor string) *rafikiv1.McpDefinition {
	if executor == "" {
		executor = d.ExecutorID
	}
	out := &rafikiv1.McpDefinition{
		Name:     d.Name,
		Method:   string(d.Method),
		Url:      d.URL,
		Argv:     append([]string{}, d.Argv...),
		Executor: executor,
	}
	if len(d.Headers) > 0 {
		out.Headers = make(map[string]string, len(d.Headers))
		for k, v := range d.Headers {
			out.Headers[k] = v
		}
	}
	if len(d.Env) > 0 {
		out.Env = make(map[string]string, len(d.Env))
		for k, v := range d.Env {
			out.Env[k] = v
		}
	}
	return out
}

func mcpDefinitionRowToProto(row McpDefinitionRow) *rafikiv1.McpDefinitionRow {
	out := &rafikiv1.McpDefinitionRow{
		Definition: mcpDefinitionToProto(row.Definition, row.Executor),
		Version:    row.Definition.Version,
	}
	if !row.Definition.UpdatedAt.IsZero() {
		out.UpdatedAt = timestamppb.New(row.Definition.UpdatedAt)
	}
	if row.ToolCount != nil {
		v := int32(*row.ToolCount)
		out.ToolCount = &v
	}
	if !row.ToolsAt.IsZero() {
		out.ToolsAt = timestamppb.New(row.ToolsAt)
	}
	if row.ExecutorConnected != nil {
		v := *row.ExecutorConnected
		out.ExecutorConnected = &v
	}
	return out
}

func (s *Server) PutMcpDefinition(
	ctx context.Context, req *connect.Request[rafikiv1.PutMcpDefinitionRequest],
) (*connect.Response[rafikiv1.PutMcpDefinitionResponse], error) {
	m, err := s.mcpDefinitionManager()
	if err != nil {
		return nil, err
	}
	owner, err := mcpDefinitionOwner(ctx)
	if err != nil {
		return nil, err
	}
	if req.Msg.GetDefinition() == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("definition is required"))
	}
	d := mcpDefinitionFromProto(req.Msg.GetDefinition())
	if err := d.Validate(); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	row, err := m.Put(ctx, owner, d)
	if err != nil {
		return nil, mcpDefinitionError(err)
	}
	return connect.NewResponse(&rafikiv1.PutMcpDefinitionResponse{
		Row: mcpDefinitionRowToProto(row),
	}), nil
}

func (s *Server) ListMcpDefinitions(
	ctx context.Context, _ *connect.Request[rafikiv1.ListMcpDefinitionsRequest],
) (*connect.Response[rafikiv1.ListMcpDefinitionsResponse], error) {
	m, err := s.mcpDefinitionManager()
	if err != nil {
		return nil, err
	}
	owner, err := mcpDefinitionOwner(ctx)
	if err != nil {
		return nil, err
	}
	rows, central, err := m.List(ctx, owner)
	if err != nil {
		return nil, mcpDefinitionError(err)
	}
	out := &rafikiv1.ListMcpDefinitionsResponse{
		Rows: make([]*rafikiv1.McpDefinitionRow, 0, len(rows)),
	}
	for _, row := range rows {
		out.Rows = append(out.Rows, mcpDefinitionRowToProto(row))
	}
	for _, c := range central {
		out.Central = append(out.Central, &rafikiv1.McpCentralEntry{
			Name:     c.Name,
			Method:   c.Method,
			Replaced: c.Replaced,
		})
	}
	return connect.NewResponse(out), nil
}

func (s *Server) DeleteMcpDefinition(
	ctx context.Context, req *connect.Request[rafikiv1.DeleteMcpDefinitionRequest],
) (*connect.Response[rafikiv1.DeleteMcpDefinitionResponse], error) {
	m, err := s.mcpDefinitionManager()
	if err != nil {
		return nil, err
	}
	owner, err := mcpDefinitionOwner(ctx)
	if err != nil {
		return nil, err
	}
	if req.Msg.GetName() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("name is required"))
	}
	if err := m.Delete(ctx, owner, req.Msg.GetName()); err != nil {
		return nil, mcpDefinitionError(err)
	}
	return connect.NewResponse(&rafikiv1.DeleteMcpDefinitionResponse{}), nil
}

// TestMcpDefinition connects once to one stored definition. A failed
// connection is an answer (OK false, Error set), not an RPC error; only a
// manager failure that is not a test outcome becomes one.
func (s *Server) TestMcpDefinition(
	ctx context.Context, req *connect.Request[rafikiv1.TestMcpDefinitionRequest],
) (*connect.Response[rafikiv1.TestMcpDefinitionResponse], error) {
	m, err := s.mcpDefinitionManager()
	if err != nil {
		return nil, err
	}
	owner, err := mcpDefinitionOwner(ctx)
	if err != nil {
		return nil, err
	}
	if req.Msg.GetName() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("name is required"))
	}
	res, err := m.Test(ctx, owner, req.Msg.GetName())
	if err != nil {
		return nil, mcpDefinitionError(err)
	}
	return connect.NewResponse(&rafikiv1.TestMcpDefinitionResponse{
		Ok:    res.OK,
		Error: res.Error,
		Tools: append([]string{}, res.Tools...),
		Took:  durationpb.New(res.Took),
	}), nil
}
