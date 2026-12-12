// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"errors"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/server"
)

// The secret-definition verbs are WRITE-ONLY: a definition can be written,
// deleted and listed, and a sealed value can be put, but no handler on this
// plane ever returns a value to anyone. Values leave the daemon only toward an
// executor at exec time, never over Connect.
//
// The owner is never a request field. Every handler takes the caller's own
// durable user id from the connection identity, so an admin gets no
// cross-owner read or write and a request cannot name another owner. The
// policy gate (cmd/rafikid/connect_policy.go) classifies all four namedUser,
// which refuses the unix socket's local trust and every child credential;
// secretOwner below repeats the identity requirement as defence in depth,
// because a child credential carries its owner's UserID and a UserID-shaped
// check alone cannot tell the two apart.

// ErrSecretNotFound is what a SecretManager returns for a definition that does
// not exist. It is a package-local sentinel for the same reason
// ErrSkillNotFound is one: cmd/rafiki links this package and must not be
// dragged into pgx's dependency graph through pkg/secretsdb's errors.
var ErrSecretNotFound = errors.New("secret definition not found")

// ErrSecretNoKey is what a SecretManager returns when the daemon holds no
// RAFIKI_SECRETS_KEY, so nothing can be sealed or opened. Definition CRUD
// still works without a key; a value write does not.
var ErrSecretNoKey = errors.New("sealing requires RAFIKI_SECRETS_KEY")

// ErrSecretInvalid marks a SecretManager failure that is the caller's fault: a
// value below the minimum length, a value for a vault definition, a field the
// definition does not declare. The handler cannot make these checks itself,
// because the field's scrub flag lives on the stored definition, so the
// manager wraps them and secretError maps them to InvalidArgument.
var ErrSecretInvalid = errors.New("invalid secret value")

// SecretDefinitionRow is one stored definition plus the two facts only the
// store knows: which field keys carry a sealed value, and when the row last
// changed. HasValue names KEYS, never values.
type SecretDefinitionRow struct {
	Definition secrets.Definition
	HasValue   []string
	UpdatedAt  time.Time
}

// SecretManager is the narrow slice of the daemon needed to manage the
// caller's own secret definitions. Every method takes owner explicitly (unlike
// PresetManager, which resolves it inside the implementation) because the
// handler already holds it from the connection identity and must pass the SAME
// owner to every call: there is no second resolution that could disagree.
//
// Put upserts by name and returns the stored definition, whose ID is stable
// across edits and whose Version is assigned by the store. PutValue seals one
// field and returns the definition's version after the write. A manager must
// return ErrSecretNotFound, ErrSecretNoKey and ErrSecretInvalid as those
// sentinels (wrapped is fine); anything else is reported as internal.
type SecretManager interface {
	Put(ctx context.Context, owner string, d secrets.Definition) (SecretDefinitionRow, error)
	Delete(ctx context.Context, owner, name string) error
	List(ctx context.Context, owner string) ([]SecretDefinitionRow, error)
	PutValue(ctx context.Context, owner, name, field string, value []byte) (int64, error)
}

// SetSecretManager attaches the secret-definition backend. A nil manager is
// refused rather than stored, the same rule as SetSkillManager: storing &m for
// a nil interface would defeat secretManager's Unavailable path and nil-panic
// the first handler call instead.
func (s *Server) SetSecretManager(m SecretManager) {
	if m == nil {
		return
	}
	s.secretDefs.Store(&m)
}

func (s *Server) secretManager() (SecretManager, error) {
	p := s.secretDefs.Load()
	if p == nil {
		return nil, connect.NewError(connect.CodeUnavailable,
			errors.New("secrets backend not yet wired"))
	}
	return *p, nil
}

// ErrSecretImportPath is what a SecretImporter returns for a prefix that is not
// a Vault KV v2 path. The message is the operator's next instruction, so the
// handler forwards it as InvalidArgument.
var ErrSecretImportPath = errors.New("import needs a KV v2 path of the form <mount>/data/<path>")

// SkippedSecret is one key an import did not turn into a definition, with the
// reason in the wording the operator needs to fix it.
type SkippedSecret struct {
	Key    string
	Reason string
}

// SecretImportResult is what one import produced: the names it created, the
// names it rewrote from their entry's metadata (an update import only), the
// names whose owner already had a definition that was left as it was, the keys
// it skipped, and the definitions or roots it could not read. Without update a
// name is never overwritten, so an existing one is an answer, not a failure; a
// missing definition is never deleted.
type SecretImportResult struct {
	Created  []string
	Updated  []string
	Existing []string
	Skipped  []SkippedSecret
	Missing  []SkippedSecret
}

// SecretImporter creates one vault definition per key under a Vault path. It
// takes owner explicitly for the same reason SecretManager does: the handler
// already holds the caller's own user id and must not let a second resolution
// disagree with it. A non-empty prefix that is not a KV v2 path must be refused
// with ErrSecretImportPath; an empty prefix means the importer's own roots.
// update lets the import rewrite a definition that already exists.
type SecretImporter interface {
	Import(ctx context.Context, owner, prefix string, update bool) (SecretImportResult, error)
}

// SetSecretImporter attaches the Vault import backend. A nil importer is
// refused rather than stored, the same rule as SetSecretManager: storing &m for
// a nil interface would defeat secretImporter's Unavailable path and nil-panic
// the first handler call instead.
func (s *Server) SetSecretImporter(m SecretImporter) {
	if m == nil {
		return
	}
	s.secretImports.Store(&m)
}

// secretImporter is the wired importer. Unwired means this daemon has no
// usable [vault] section, and the answer says so in the operator's terms
// rather than as an internal failure.
func (s *Server) secretImporter() (SecretImporter, error) {
	p := s.secretImports.Load()
	if p == nil {
		return nil, connect.NewError(connect.CodeUnavailable,
			errors.New("no Vault is configured on this daemon"))
	}
	return *p, nil
}

// secretOwner is the caller's own durable user id, the only owner a secret
// definition is ever stored against or read from.
//
// Both refusals are PermissionDenied: unlike an MCP grant, a secret definition
// has no interactive login to bind, so an identity with no user id is not a
// precondition failure but simply a caller with no owner to act as. The
// provenance clause is what separates a real user from a child credential
// carrying its owner's UserID.
func secretOwner(ctx context.Context) (string, error) {
	id := server.IdentityFromContext(ctx)
	if id == nil || id.UserID == "" {
		return "", connect.NewError(connect.CodePermissionDenied,
			errors.New("secret definitions need a user credential; log in with `rafiki login` or use a profile with a user token"))
	}
	if !id.IsUserCredential() {
		return "", connect.NewError(connect.CodePermissionDenied,
			errors.New("secret definitions are a user-credential surface; a child credential cannot read or write its owner's"))
	}
	return id.UserID, nil
}

// secretError maps a manager failure onto a Connect code. A missing definition
// is NotFound (a missing definition is an ANSWER, not a failure), a daemon
// without RAFIKI_SECRETS_KEY is Unavailable naming the variable, and a value
// the store refused is InvalidArgument. An already-coded *connect.Error passes
// through untouched, the same discipline skillError follows.
func secretError(err error) error {
	var ce *connect.Error
	if errors.As(err, &ce) {
		return err
	}
	if errors.Is(err, ErrSecretNotFound) {
		return connect.NewError(connect.CodeNotFound, err)
	}
	if errors.Is(err, ErrSecretNoKey) {
		return connect.NewError(connect.CodeUnavailable,
			errors.New("RAFIKI_SECRETS_KEY is not set on the daemon, so sealed values cannot be written"))
	}
	if errors.Is(err, ErrSecretInvalid) {
		return connect.NewError(connect.CodeInvalidArgument, err)
	}
	if errors.Is(err, ErrSecretImportPath) {
		return connect.NewError(connect.CodeInvalidArgument, err)
	}
	return unmappedErr(err, "mapper", "secretError")
}

// toProtoSecretDefinition renders one row. It copies the definition's fields
// and the KEYS that carry a sealed value; no value is ever part of the answer.
func toProtoSecretDefinition(row SecretDefinitionRow) *rafikiv1.SecretDefinition {
	d := row.Definition
	out := &rafikiv1.SecretDefinition{
		Name:        d.Name,
		Description: d.Description,
		Source:      string(d.Source),
		Path:        d.Path,
		KvVersion:   d.KVVersion,
		AllFields:   d.AllFields,
		Version:     d.Version,
		HasValue:    append([]string(nil), row.HasValue...),
	}
	for _, f := range d.Fields {
		out.Fields = append(out.Fields, &rafikiv1.SecretField{
			Key:     f.Key,
			Env:     f.Env,
			NoScrub: !f.Scrub,
		})
	}
	if !row.UpdatedAt.IsZero() {
		out.UpdatedAt = timestamppb.New(row.UpdatedAt)
	}
	return out
}

// secretDefinitionFromProto maps the wire definition onto the domain type.
// Owner, ID and Version are never taken from the request: the owner is the
// connection's, the ID is the store's stable key for the name, and the version
// is what the store assigns on each edit.
func secretDefinitionFromProto(m *rafikiv1.SecretDefinition) secrets.Definition {
	d := secrets.Definition{
		Name:        m.GetName(),
		Description: m.GetDescription(),
		Source:      secrets.SourceKind(m.GetSource()),
		Path:        m.GetPath(),
		KVVersion:   m.GetKvVersion(),
		AllFields:   m.GetAllFields(),
	}
	for _, f := range m.GetFields() {
		d.Fields = append(d.Fields, secrets.Field{
			Key:   f.GetKey(),
			Env:   f.GetEnv(),
			Scrub: !f.GetNoScrub(),
		})
	}
	return d
}

func (s *Server) PutSecretDefinition(
	ctx context.Context, req *connect.Request[rafikiv1.PutSecretDefinitionRequest],
) (*connect.Response[rafikiv1.PutSecretDefinitionResponse], error) {
	m, err := s.secretManager()
	if err != nil {
		return nil, err
	}
	owner, err := secretOwner(ctx)
	if err != nil {
		return nil, err
	}
	if req.Msg.GetDefinition() == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("definition is required"))
	}
	d := secretDefinitionFromProto(req.Msg.GetDefinition())
	// Descriptions reach the model through secret_list, so they are stripped
	// of control characters and capped at write rather than refused: the
	// caller asked for a description, and the daemon stores the same cleaned
	// text it would show.
	cleaned, err := secrets.CleanDescription(d.Description)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	d.Description = cleaned
	if err := d.Validate(); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	row, err := m.Put(ctx, owner, d)
	if err != nil {
		return nil, secretError(err)
	}
	return connect.NewResponse(&rafikiv1.PutSecretDefinitionResponse{
		Definition: toProtoSecretDefinition(row),
	}), nil
}

func (s *Server) DeleteSecretDefinition(
	ctx context.Context, req *connect.Request[rafikiv1.DeleteSecretDefinitionRequest],
) (*connect.Response[rafikiv1.DeleteSecretDefinitionResponse], error) {
	m, err := s.secretManager()
	if err != nil {
		return nil, err
	}
	owner, err := secretOwner(ctx)
	if err != nil {
		return nil, err
	}
	if req.Msg.GetName() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("name is required"))
	}
	if err := m.Delete(ctx, owner, req.Msg.GetName()); err != nil {
		return nil, secretError(err)
	}
	return connect.NewResponse(&rafikiv1.DeleteSecretDefinitionResponse{}), nil
}

func (s *Server) ListSecretDefinitions(
	ctx context.Context, _ *connect.Request[rafikiv1.ListSecretDefinitionsRequest],
) (*connect.Response[rafikiv1.ListSecretDefinitionsResponse], error) {
	m, err := s.secretManager()
	if err != nil {
		return nil, err
	}
	owner, err := secretOwner(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := m.List(ctx, owner)
	if err != nil {
		return nil, secretError(err)
	}
	out := make([]*rafikiv1.SecretDefinition, 0, len(rows))
	for _, row := range rows {
		out = append(out, toProtoSecretDefinition(row))
	}
	return connect.NewResponse(&rafikiv1.ListSecretDefinitionsResponse{Rows: out}), nil
}

// PutSecretValue seals one field value. Nothing about the value is echoed: the
// request's bytes never reach an error message, a log line or the response,
// and the response carries only the definition's new version.
func (s *Server) PutSecretValue(
	ctx context.Context, req *connect.Request[rafikiv1.PutSecretValueRequest],
) (*connect.Response[rafikiv1.PutSecretValueResponse], error) {
	m, err := s.secretManager()
	if err != nil {
		return nil, err
	}
	owner, err := secretOwner(ctx)
	if err != nil {
		return nil, err
	}
	if req.Msg.GetName() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("name is required"))
	}
	if req.Msg.GetField() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("field is required"))
	}
	version, err := m.PutValue(ctx, owner, req.Msg.GetName(), req.Msg.GetField(), req.Msg.GetValue())
	if err != nil {
		return nil, secretError(err)
	}
	return connect.NewResponse(&rafikiv1.PutSecretValueResponse{Version: version}), nil
}

// ImportSecretDefinitions creates a vault definition for every key one level
// under a Vault KV v2 path. The owner is the caller's own user id, exactly as
// for the other definition verbs. Without update the import never overwrites a
// definition that already exists: a name the owner already has is reported as
// existing so an operator can import a tree without losing an edit. With update
// it rewrites a definition from its entry's metadata, which is the operator
// saying the metadata is the source of truth.
func (s *Server) ImportSecretDefinitions(
	ctx context.Context, req *connect.Request[rafikiv1.ImportSecretDefinitionsRequest],
) (*connect.Response[rafikiv1.ImportSecretDefinitionsResponse], error) {
	imp, err := s.secretImporter()
	if err != nil {
		return nil, err
	}
	owner, err := secretOwner(ctx)
	if err != nil {
		return nil, err
	}
	res, err := imp.Import(ctx, owner, req.Msg.GetPrefix(), req.Msg.GetUpdate())
	if err != nil {
		return nil, secretError(err)
	}
	out := &rafikiv1.ImportSecretDefinitionsResponse{
		Created:  append([]string{}, res.Created...),
		Updated:  append([]string{}, res.Updated...),
		Existing: append([]string{}, res.Existing...),
	}
	for _, sk := range res.Skipped {
		out.Skipped = append(out.Skipped, &rafikiv1.ImportSkipped{Key: sk.Key, Reason: sk.Reason})
	}
	for _, m := range res.Missing {
		out.Missing = append(out.Missing, &rafikiv1.ImportSkipped{Key: m.Key, Reason: m.Reason})
	}
	return connect.NewResponse(out), nil
}
