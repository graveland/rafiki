// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"errors"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/providerkeys"
	"go.graveland.dev/rafiki/pkg/server"
)

// The provider-key verbs are WRITE-ONLY: a key can be stored, listed, made
// default, deleted, and background spending turned on or off, but no handler
// on this plane ever returns a value. A row carries only Hint, its last four
// characters. A selected key is attached by the daemon to upstream provider
// requests, or sent over a via_executor relay as a request header; it is never
// reachable the way an exec-time secret environment is.
//
// The owner is never a request field. Every handler takes the caller's own
// durable user id from the connection identity, so an admin gets no
// cross-owner read or write and a request cannot name another owner. The
// policy gate (cmd/rafikid/connect_policy.go) classifies all five namedUser,
// which refuses the unix socket's local trust and every child credential;
// providerKeyOwner below repeats the identity requirement as defence in depth.

// ErrProviderKeyInvalid aliases providerkeys.ErrProviderKeyInvalid so a manager
// returning the domain sentinel needs no translation. It marks the caller's
// fault: an invalid name or provider, a value too short or containing
// whitespace. providerKeyError maps it to CodeInvalidArgument. The error must
// name at most the key's provider and name, never the value.
var ErrProviderKeyInvalid = providerkeys.ErrProviderKeyInvalid

// ErrProviderKeyNoKey aliases providerkeys.ErrProviderKeyNoKey: the daemon
// holds no RAFIKI_SECRETS_KEY, so no key can be sealed or opened.
// providerKeyError maps it to CodeUnavailable.
var ErrProviderKeyNoKey = providerkeys.ErrProviderKeyNoKey

// ProviderKeyRow is one stored key's metadata. It never carries the value:
// Hint is the last four characters, and only for a value long enough to make
// that safe.
type ProviderKeyRow struct {
	Provider  string
	Name      string
	Hint      string
	Default   bool
	Version   int64
	CreatedAt time.Time
	UpdatedAt time.Time
}

// ProviderKeyManager is the narrow slice of the daemon needed to manage the
// caller's own provider keys. Every method takes owner explicitly because the
// handler already holds it from the connection identity and must pass the SAME
// owner to every call: there is no second resolution that could disagree.
//
// Put upserts by provider and name and returns the stored row. List answers
// the caller's rows, whether background spending is enabled, and the providers
// the daemon holds its own central key for. SetDefault and Delete answer
// *providerkeys.MissingError for a key the caller does not have. Delete without
// force refuses a key a live agent is using and reports those agents in
// inUseBy. A manager returns ErrProviderKeyInvalid for caller input and
// ErrProviderKeyNoKey when the daemon has no RAFIKI_SECRETS_KEY; anything else
// is reported as internal, with the text redacted.
type ProviderKeyManager interface {
	Put(ctx context.Context, owner, provider, name, value string, makeDefault bool) (ProviderKeyRow, error)
	List(ctx context.Context, owner string) (rows []ProviderKeyRow, background bool, central []string, err error)
	SetDefault(ctx context.Context, owner, provider, name string) error
	Delete(ctx context.Context, owner, provider, name string, force bool) (deleted bool, inUseBy []string, err error)
	SetBackground(ctx context.Context, owner string, on bool) error
}

// SetProviderKeyManager attaches the provider-key backend. A nil manager is
// refused rather than stored, the same rule as SetSecretManager: storing &m
// for a nil interface would defeat providerKeyManager's Unavailable path and
// nil-panic the first handler call instead.
func (s *Server) SetProviderKeyManager(m ProviderKeyManager) {
	if m == nil {
		return
	}
	s.providerKeys.Store(&m)
}

func (s *Server) providerKeyManager() (ProviderKeyManager, error) {
	p := s.providerKeys.Load()
	if p == nil {
		return nil, connect.NewError(connect.CodeUnavailable,
			errors.New("provider keys backend not yet wired"))
	}
	return *p, nil
}

// providerKeyOwner resolves the caller's own durable user id from the
// connection identity. The provenance clause separates a real user from a
// child credential carrying its owner's UserID.
func providerKeyOwner(ctx context.Context) (string, error) {
	id := server.IdentityFromContext(ctx)
	if id == nil || id.UserID == "" {
		return "", connect.NewError(connect.CodePermissionDenied,
			errors.New("provider keys need a user credential; log in with `rafiki login` or use a profile with a user token"))
	}
	if !id.IsUserCredential() {
		return "", connect.NewError(connect.CodePermissionDenied,
			errors.New("provider keys are a user-credential surface; a child credential cannot read or write its owner's"))
	}
	return id.UserID, nil
}

// providerKeyError maps a manager failure onto a Connect code: a missing key
// is NotFound, a value the store refused is InvalidArgument, a daemon with no
// secrets key is Unavailable, and anything else is internal with the text
// redacted. An already-coded *connect.Error passes through untouched.
func providerKeyError(err error) error {
	var ce *connect.Error
	if errors.As(err, &ce) {
		return err
	}
	var missing *providerkeys.MissingError
	if errors.As(err, &missing) {
		return connect.NewError(connect.CodeNotFound, err)
	}
	if errors.Is(err, ErrProviderKeyNoKey) {
		return connect.NewError(connect.CodeUnavailable, err)
	}
	if errors.Is(err, ErrProviderKeyInvalid) {
		return connect.NewError(connect.CodeInvalidArgument, err)
	}
	return unmappedErr(err, "mapper", "providerKeyError")
}

func toProtoProviderKeyRow(row ProviderKeyRow) *rafikiv1.ProviderKeyRow {
	out := &rafikiv1.ProviderKeyRow{
		Provider:  row.Provider,
		Name:      row.Name,
		Hint:      row.Hint,
		IsDefault: row.Default,
		Version:   row.Version,
	}
	if !row.CreatedAt.IsZero() {
		out.CreatedAt = timestamppb.New(row.CreatedAt)
	}
	if !row.UpdatedAt.IsZero() {
		out.UpdatedAt = timestamppb.New(row.UpdatedAt)
	}
	return out
}

// providerKeysFromProto maps a wire ProviderKeys message onto the tri-state
// map: an absent message is nil, a present one is a non-nil map even when
// empty, so "no choice" stays distinct from an explicit empty selection.
func providerKeysFromProto(m *rafikiv1.ProviderKeys) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m.GetKeys()))
	for k, v := range m.GetKeys() {
		out[k] = v
	}
	return out
}

// providerKeysToProto is providerKeysFromProto's inverse: nil stays absent, a
// non-nil map (empty included) becomes a present message.
func providerKeysToProto(keys map[string]string) *rafikiv1.ProviderKeys {
	if keys == nil {
		return nil
	}
	out := make(map[string]string, len(keys))
	for k, v := range keys {
		out[k] = v
	}
	return &rafikiv1.ProviderKeys{Keys: out}
}

// childCredential reports whether the connection's identity is a child
// credential: ProvenanceChildToken, or any non-user shape scopeFor treats as
// child. The unix socket's nil identity and a user credential are not.
func childCredential(ctx context.Context) bool {
	id := server.IdentityFromContext(ctx)
	return id != nil && !id.IsUserCredential()
}

func (s *Server) PutProviderKey(
	ctx context.Context, req *connect.Request[rafikiv1.PutProviderKeyRequest],
) (*connect.Response[rafikiv1.PutProviderKeyResponse], error) {
	m, err := s.providerKeyManager()
	if err != nil {
		return nil, err
	}
	owner, err := providerKeyOwner(ctx)
	if err != nil {
		return nil, err
	}
	provider := req.Msg.GetProvider()
	name := req.Msg.GetName()
	if provider == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("provider is required"))
	}
	if name == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("name is required"))
	}
	if err := providerkeys.ValidName(name); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	if req.Msg.GetValue() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("value is required"))
	}
	row, err := m.Put(ctx, owner, provider, name, req.Msg.GetValue(), req.Msg.GetMakeDefault())
	if err != nil {
		return nil, providerKeyError(err)
	}
	return connect.NewResponse(&rafikiv1.PutProviderKeyResponse{Row: toProtoProviderKeyRow(row)}), nil
}

func (s *Server) ListProviderKeys(
	ctx context.Context, _ *connect.Request[rafikiv1.ListProviderKeysRequest],
) (*connect.Response[rafikiv1.ListProviderKeysResponse], error) {
	m, err := s.providerKeyManager()
	if err != nil {
		return nil, err
	}
	owner, err := providerKeyOwner(ctx)
	if err != nil {
		return nil, err
	}
	rows, background, central, err := m.List(ctx, owner)
	if err != nil {
		return nil, providerKeyError(err)
	}
	out := make([]*rafikiv1.ProviderKeyRow, 0, len(rows))
	for _, row := range rows {
		out = append(out, toProtoProviderKeyRow(row))
	}
	return connect.NewResponse(&rafikiv1.ListProviderKeysResponse{
		Rows:             out,
		BackgroundSpend:  background,
		CentralProviders: append([]string{}, central...),
	}), nil
}

func (s *Server) SetDefaultProviderKey(
	ctx context.Context, req *connect.Request[rafikiv1.SetDefaultProviderKeyRequest],
) (*connect.Response[rafikiv1.SetDefaultProviderKeyResponse], error) {
	m, err := s.providerKeyManager()
	if err != nil {
		return nil, err
	}
	owner, err := providerKeyOwner(ctx)
	if err != nil {
		return nil, err
	}
	if req.Msg.GetProvider() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("provider is required"))
	}
	if req.Msg.GetName() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("name is required"))
	}
	if err := m.SetDefault(ctx, owner, req.Msg.GetProvider(), req.Msg.GetName()); err != nil {
		return nil, providerKeyError(err)
	}
	return connect.NewResponse(&rafikiv1.SetDefaultProviderKeyResponse{}), nil
}

func (s *Server) DeleteProviderKey(
	ctx context.Context, req *connect.Request[rafikiv1.DeleteProviderKeyRequest],
) (*connect.Response[rafikiv1.DeleteProviderKeyResponse], error) {
	m, err := s.providerKeyManager()
	if err != nil {
		return nil, err
	}
	owner, err := providerKeyOwner(ctx)
	if err != nil {
		return nil, err
	}
	if req.Msg.GetProvider() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("provider is required"))
	}
	if req.Msg.GetName() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("name is required"))
	}
	deleted, inUseBy, err := m.Delete(ctx, owner, req.Msg.GetProvider(), req.Msg.GetName(), req.Msg.GetForce())
	if err != nil {
		return nil, providerKeyError(err)
	}
	return connect.NewResponse(&rafikiv1.DeleteProviderKeyResponse{
		Deleted: deleted,
		InUseBy: append([]string{}, inUseBy...),
	}), nil
}

func (s *Server) SetBackgroundSpend(
	ctx context.Context, req *connect.Request[rafikiv1.SetBackgroundSpendRequest],
) (*connect.Response[rafikiv1.SetBackgroundSpendResponse], error) {
	m, err := s.providerKeyManager()
	if err != nil {
		return nil, err
	}
	owner, err := providerKeyOwner(ctx)
	if err != nil {
		return nil, err
	}
	if err := m.SetBackground(ctx, owner, req.Msg.GetEnabled()); err != nil {
		return nil, providerKeyError(err)
	}
	return connect.NewResponse(&rafikiv1.SetBackgroundSpendResponse{}), nil
}
