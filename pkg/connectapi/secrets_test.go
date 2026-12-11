// SPDX-License-Identifier: Apache-2.0

package connectapi_test

// The secret-definition verbs at the handler layer: the owner comes from the
// connection, the wire has no owner field, the tri-state survives, and no
// response or error ever carries a value. The daemon-side store behaviour
// (sealing, source rules) is pinned in pkg/secretsdb and cmd/rafikid.

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"go.graveland.dev/rafiki/pkg/connectapi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/server"

	"github.com/multigres/testkit/assert"
)

// leakValue is a value that must never appear in a response or an error. It is
// long enough to satisfy the sealed minimum, so a fake that forwarded it would
// not be refused for length.
const leakValue = "hunter2-hunter2-not-in-any-answer"

// fakeSecrets is a connectapi.SecretManager that records what it was handed and
// answers canned rows and errors.
type fakeSecrets struct {
	putErr    error
	deleteErr error
	listErr   error
	putValErr error

	rows    []connectapi.SecretDefinitionRow
	version int64

	owner    string
	put      secrets.Definition
	deleted  string
	putName  string
	putField string
	putValue []byte
	calls    int
}

func (f *fakeSecrets) Put(_ context.Context, owner string, d secrets.Definition) (connectapi.SecretDefinitionRow, error) {
	f.owner, f.put, f.calls = owner, d, f.calls+1
	if f.putErr != nil {
		return connectapi.SecretDefinitionRow{}, f.putErr
	}
	return connectapi.SecretDefinitionRow{Definition: d, HasValue: []string{"token"}, UpdatedAt: time.Unix(1700000000, 0).UTC()}, nil
}

func (f *fakeSecrets) Delete(_ context.Context, owner, name string) error {
	f.owner, f.deleted, f.calls = owner, name, f.calls+1
	return f.deleteErr
}

func (f *fakeSecrets) List(_ context.Context, owner string) ([]connectapi.SecretDefinitionRow, error) {
	f.owner, f.calls = owner, f.calls+1
	if f.listErr != nil {
		return nil, f.listErr
	}
	return f.rows, nil
}

func (f *fakeSecrets) PutValue(_ context.Context, owner, name, field string, value []byte) (int64, error) {
	f.owner, f.putName, f.putField, f.putValue, f.calls = owner, name, field, value, f.calls+1
	if f.putValErr != nil {
		return 0, f.putValErr
	}
	return f.version, nil
}

// secretUserCtx is the only caller shape these verbs admit.
func secretUserCtx() context.Context {
	return server.WithIdentity(context.Background(),
		&server.Identity{UserID: "u1", Username: "brent", Via: server.ProvenanceUser})
}

func secretServer(f connectapi.SecretManager) *connectapi.Server {
	s := connectapi.NewServer(nil)
	s.SetSecretManager(f)
	return s
}

// TestSetSecretManagerNilIsRefused pins the shared setter rule: a nil manager
// leaves the seam unwired rather than storing &m for a nil interface, which
// would defeat the Unavailable path and nil-panic the first handler call.
func TestSetSecretManagerNilIsRefused(t *testing.T) {
	c := assert.NewAborting(t)
	s := connectapi.NewServer(nil)
	s.SetSecretManager(nil)

	_, err := s.ListSecretDefinitions(secretUserCtx(), connect.NewRequest(&rafikiv1.ListSecretDefinitionsRequest{}))
	c.Require().Error(err, "ListSecretDefinitions after SetSecretManager(nil)")
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "after SetSecretManager(nil): want Unavailable")
}

// TestSecretVerbsUnwiredAreUnavailable: every verb answers Unavailable until
// main.go wires the store, rather than panicking or reporting an empty success.
func TestSecretVerbsUnwiredAreUnavailable(t *testing.T) {
	c := assert.NewCollecting(t)
	s := connectapi.NewServer(nil)
	ctx := secretUserCtx()

	_, err := s.PutSecretDefinition(ctx, connect.NewRequest(&rafikiv1.PutSecretDefinitionRequest{
		Definition: &rafikiv1.SecretDefinition{Name: "github", Source: "rafiki",
			Fields: []*rafikiv1.SecretField{{Key: "token", Env: "GH_TOKEN"}}},
	}))
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "PutSecretDefinition unwired")

	_, err = s.DeleteSecretDefinition(ctx, connect.NewRequest(&rafikiv1.DeleteSecretDefinitionRequest{Name: "github"}))
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "DeleteSecretDefinition unwired")

	_, err = s.ListSecretDefinitions(ctx, connect.NewRequest(&rafikiv1.ListSecretDefinitionsRequest{}))
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "ListSecretDefinitions unwired")

	_, err = s.PutSecretValue(ctx, connect.NewRequest(&rafikiv1.PutSecretValueRequest{
		Name: "github", Field: "token", Value: []byte(leakValue),
	}))
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "PutSecretValue unwired")
}

// TestSecretVerbsNeedANamedUser is the handler-layer half of the boundary. A
// nil identity (the unix socket's local trust) has no owner to act as, and
// every child credential below CARRIES a real UserID, so a UserID-shaped check
// cannot tell it from a user: each is refused PermissionDenied and the manager
// is never called.
func TestSecretVerbsNeedANamedUser(t *testing.T) {
	c := assert.NewCollecting(t)

	for _, tc := range []struct {
		name string
		ctx  context.Context
	}{
		{"nil identity", context.Background()},
		{"no user id", server.WithIdentity(context.Background(), &server.Identity{})},
		{"per-child secret", server.WithIdentity(context.Background(),
			&server.Identity{UserID: "u1", ChildID: "c_child", Via: server.ProvenanceChildToken})},
		{"per-boot + session", server.WithIdentity(context.Background(),
			&server.Identity{UserID: "u1", Via: server.ProvenanceChildAttributed})},
		{"notify-scoped token", server.WithIdentity(context.Background(),
			&server.Identity{UserID: "u1", TokenID: "tok-1", Via: server.ProvenanceNotify})},
		{"unknown provenance with a user id", server.WithIdentity(context.Background(),
			&server.Identity{UserID: "u1"})},
	} {
		f := &fakeSecrets{}
		s := secretServer(f)

		_, err := s.PutSecretDefinition(tc.ctx, connect.NewRequest(&rafikiv1.PutSecretDefinitionRequest{
			Definition: &rafikiv1.SecretDefinition{Name: "github", Source: "rafiki",
				Fields: []*rafikiv1.SecretField{{Key: "token", Env: "GH_TOKEN"}}},
		}))
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s: PutSecretDefinition code", tc.name)

		_, err = s.DeleteSecretDefinition(tc.ctx, connect.NewRequest(&rafikiv1.DeleteSecretDefinitionRequest{Name: "github"}))
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s: DeleteSecretDefinition code", tc.name)

		_, err = s.ListSecretDefinitions(tc.ctx, connect.NewRequest(&rafikiv1.ListSecretDefinitionsRequest{}))
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s: ListSecretDefinitions code", tc.name)

		_, err = s.PutSecretValue(tc.ctx, connect.NewRequest(&rafikiv1.PutSecretValueRequest{
			Name: "github", Field: "token", Value: []byte(leakValue),
		}))
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s: PutSecretValue code", tc.name)

		c.Eq(0, f.calls, "%s: a caller without a named user must never reach the manager", tc.name)
	}
}

// TestSecretOwnerIsTheCallersUserID pins that every verb hands the manager the
// CONNECTION's user id, and that the request has no way to name another owner.
func TestSecretOwnerIsTheCallersUserID(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := secretUserCtx()

	f := &fakeSecrets{version: 7}
	s := secretServer(f)

	_, err := s.PutSecretDefinition(ctx, connect.NewRequest(&rafikiv1.PutSecretDefinitionRequest{
		Definition: &rafikiv1.SecretDefinition{Name: "github", Source: "rafiki",
			Fields: []*rafikiv1.SecretField{{Key: "token", Env: "GH_TOKEN"}}},
	}))
	c.Require().NoError(err, "PutSecretDefinition")
	c.Eq("u1", f.owner, "Put owner")

	_, err = s.DeleteSecretDefinition(ctx, connect.NewRequest(&rafikiv1.DeleteSecretDefinitionRequest{Name: "github"}))
	c.Require().NoError(err, "DeleteSecretDefinition")
	c.Eq("u1", f.owner, "Delete owner")

	_, err = s.ListSecretDefinitions(ctx, connect.NewRequest(&rafikiv1.ListSecretDefinitionsRequest{}))
	c.Require().NoError(err, "ListSecretDefinitions")
	c.Eq("u1", f.owner, "List owner")

	resp, err := s.PutSecretValue(ctx, connect.NewRequest(&rafikiv1.PutSecretValueRequest{
		Name: "github", Field: "token", Value: []byte(leakValue),
	}))
	c.Require().NoError(err, "PutSecretValue")
	c.Eq("u1", f.owner, "PutValue owner")
	c.Eq(int64(7), resp.Msg.GetVersion(), "PutSecretValue version")
}

// TestSecretWireHasNoOwnerField pins the schema-level half of "a request cannot
// name another owner": neither a definition nor any of the four requests
// declares an owner field. A field added later would have to be deliberately
// wired, and this fails first.
func TestSecretWireHasNoOwnerField(t *testing.T) {
	c := assert.NewCollecting(t)
	for _, m := range []protoreflect.Message{
		(&rafikiv1.SecretDefinition{}).ProtoReflect(),
		(&rafikiv1.SecretField{}).ProtoReflect(),
		(&rafikiv1.PutSecretDefinitionRequest{}).ProtoReflect(),
		(&rafikiv1.DeleteSecretDefinitionRequest{}).ProtoReflect(),
		(&rafikiv1.ListSecretDefinitionsRequest{}).ProtoReflect(),
		(&rafikiv1.PutSecretValueRequest{}).ProtoReflect(),
	} {
		fields := m.Descriptor().Fields()
		for i := 0; i < fields.Len(); i++ {
			name := string(fields.Get(i).Name())
			c.NotEq("owner", name, "%s must not carry an owner field", m.Descriptor().FullName())
			c.NotEq("owner_user_id", name, "%s must not carry an owner field", m.Descriptor().FullName())
		}
	}
}

// TestPutSecretDefinitionCleansAndValidates pins the write-side rules: control
// characters are STRIPPED from a description (it reaches the model, so the
// stored text is the cleaned one), an over-long description and an invalid
// definition are InvalidArgument before the manager is reached, and the wire
// no_scrub flag maps onto the domain Scrub flag in both directions.
func TestPutSecretDefinitionCleansAndValidates(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := secretUserCtx()

	f := &fakeSecrets{}
	s := secretServer(f)
	resp, err := s.PutSecretDefinition(ctx, connect.NewRequest(&rafikiv1.PutSecretDefinitionRequest{
		Definition: &rafikiv1.SecretDefinition{
			Name:        "staging-db",
			Description: "read\nonly\trole",
			Source:      "rafiki",
			Fields: []*rafikiv1.SecretField{
				{Key: "username", Env: "PGUSER", NoScrub: true},
				{Key: "password", Env: "PGPASSWORD"},
			},
		},
	}))
	c.Require().NoError(err, "PutSecretDefinition")
	c.Eq("readonlyrole", f.put.Description, "stored description")
	c.Eq(false, f.put.Fields[0].Scrub, "no_scrub=true must mean Scrub=false")
	c.Eq(true, f.put.Fields[1].Scrub, "no_scrub=false must mean Scrub=true")
	c.Eq("staging-db", resp.Msg.GetDefinition().GetName(), "response name")
	c.EqDeep([]string{"token"}, resp.Msg.GetDefinition().GetHasValue(), "response has_value")
	c.Require().NotNil(resp.Msg.GetDefinition().GetUpdatedAt(), "response updated_at")
	c.Eq(true, resp.Msg.GetDefinition().GetFields()[0].GetNoScrub(), "response no_scrub")
	c.Eq(false, resp.Msg.GetDefinition().GetFields()[1].GetNoScrub(), "response no_scrub")

	for _, tc := range []struct {
		name string
		def  *rafikiv1.SecretDefinition
	}{
		{"over-long description", &rafikiv1.SecretDefinition{
			Name: "github", Source: "rafiki", Description: strings.Repeat("x", 201),
			Fields: []*rafikiv1.SecretField{{Key: "token", Env: "GH_TOKEN"}}}},
		{"invalid name", &rafikiv1.SecretDefinition{
			Name: "GitHub", Source: "rafiki",
			Fields: []*rafikiv1.SecretField{{Key: "token", Env: "GH_TOKEN"}}}},
		{"rafiki source without fields", &rafikiv1.SecretDefinition{Name: "github", Source: "rafiki"}},
		{"unknown source", &rafikiv1.SecretDefinition{
			Name: "github", Source: "env",
			Fields: []*rafikiv1.SecretField{{Key: "token", Env: "GH_TOKEN"}}}},
		{"reserved env name", &rafikiv1.SecretDefinition{
			Name: "github", Source: "rafiki",
			Fields: []*rafikiv1.SecretField{{Key: "token", Env: "PATH"}}}},
	} {
		before := f.calls
		_, err := s.PutSecretDefinition(ctx, connect.NewRequest(&rafikiv1.PutSecretDefinitionRequest{Definition: tc.def}))
		c.Require().Error(err, "%s: PutSecretDefinition accepted", tc.name)
		c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "%s: code", tc.name)
		c.Eq(before, f.calls, "%s: an invalid definition must never reach the manager", tc.name)
	}

	_, err = s.PutSecretDefinition(ctx, connect.NewRequest(&rafikiv1.PutSecretDefinitionRequest{}))
	c.Require().Error(err, "PutSecretDefinition without a definition")
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "missing definition code")
}

// TestSecretErrorMapping pins the three contract reasons and the pass-through
// of an already-coded refusal.
func TestSecretErrorMapping(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := secretUserCtx()

	cases := []struct {
		name   string
		err    error
		want   connect.Code
		text   string
		noText string
	}{
		{"not found", connectapi.ErrSecretNotFound, connect.CodeNotFound, "", ""},
		{"no key", connectapi.ErrSecretNoKey, connect.CodeUnavailable, "RAFIKI_SECRETS_KEY is not set", ""},
		{"invalid value", connectapi.ErrSecretInvalid, connect.CodeInvalidArgument, "", ""},
		{"coded refusal passes through", connect.NewError(connect.CodeFailedPrecondition, errors.New("definition is served by vault")), connect.CodeFailedPrecondition, "", ""},
		{"anything else is internal", errors.New("connection reset"), connect.CodeInternal, "", "connection reset"},
	}
	for _, tc := range cases {
		f := &fakeSecrets{putErr: tc.err, deleteErr: tc.err, listErr: tc.err, putValErr: tc.err}
		s := secretServer(f)

		_, err := s.PutSecretDefinition(ctx, connect.NewRequest(&rafikiv1.PutSecretDefinitionRequest{
			Definition: &rafikiv1.SecretDefinition{Name: "github", Source: "rafiki",
				Fields: []*rafikiv1.SecretField{{Key: "token", Env: "GH_TOKEN"}}},
		}))
		c.Eq(tc.want, connect.CodeOf(err), "%s: PutSecretDefinition code (%v)", tc.name, err)

		_, err = s.DeleteSecretDefinition(ctx, connect.NewRequest(&rafikiv1.DeleteSecretDefinitionRequest{Name: "github"}))
		c.Eq(tc.want, connect.CodeOf(err), "%s: DeleteSecretDefinition code (%v)", tc.name, err)

		_, err = s.ListSecretDefinitions(ctx, connect.NewRequest(&rafikiv1.ListSecretDefinitionsRequest{}))
		c.Eq(tc.want, connect.CodeOf(err), "%s: ListSecretDefinitions code (%v)", tc.name, err)

		_, err = s.PutSecretValue(ctx, connect.NewRequest(&rafikiv1.PutSecretValueRequest{
			Name: "github", Field: "token", Value: []byte(leakValue),
		}))
		c.Eq(tc.want, connect.CodeOf(err), "%s: PutSecretValue code (%v)", tc.name, err)

		if tc.text != "" {
			c.StrContains(err.Error(), tc.text, "%s: error text %q", tc.name, err)
		}
		if tc.noText != "" {
			c.NotStrContains(err.Error(), tc.noText, "%s: an uncoded error must be redacted, got %q", tc.name, err)
		}
	}
}

// TestPutSecretValueRequiresNameAndField pins the request shape: an empty name
// or field never reaches the manager.
func TestPutSecretValueRequiresNameAndField(t *testing.T) {
	c := assert.NewCollecting(t)
	f := &fakeSecrets{}
	s := secretServer(f)
	ctx := secretUserCtx()

	_, err := s.PutSecretValue(ctx, connect.NewRequest(&rafikiv1.PutSecretValueRequest{Field: "token", Value: []byte(leakValue)}))
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "missing name")

	_, err = s.PutSecretValue(ctx, connect.NewRequest(&rafikiv1.PutSecretValueRequest{Name: "github", Value: []byte(leakValue)}))
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "missing field")

	_, err = s.DeleteSecretDefinition(ctx, connect.NewRequest(&rafikiv1.DeleteSecretDefinitionRequest{}))
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "DeleteSecretDefinition missing name")

	c.Eq(0, f.calls, "an incomplete request must never reach the manager")
}

// TestSecretAnswersNeverCarryAValue pins the one rule the whole surface exists
// for: no response and no error text carries a field value. has_value names the
// field KEYS that have one and nothing else.
func TestSecretAnswersNeverCarryAValue(t *testing.T) {
	c := assert.NewCollecting(t)
	ctx := secretUserCtx()

	row := connectapi.SecretDefinitionRow{
		Definition: secrets.Definition{
			ID: "def-1", Owner: "u1", Name: "github", Version: 3,
			Source: secrets.SourceRafiki,
			Fields: []secrets.Field{{Key: "token", Env: "GH_TOKEN", Scrub: true}},
		},
		HasValue:  []string{"token"},
		UpdatedAt: time.Unix(1700000000, 0).UTC(),
	}
	f := &fakeSecrets{rows: []connectapi.SecretDefinitionRow{row}, version: 4}
	s := secretServer(f)

	list, err := s.ListSecretDefinitions(ctx, connect.NewRequest(&rafikiv1.ListSecretDefinitionsRequest{}))
	c.Require().NoError(err, "ListSecretDefinitions")
	listBytes, err := proto.Marshal(list.Msg)
	c.Require().NoError(err, "marshal list")
	c.NotStrContains(string(listBytes), leakValue, "ListSecretDefinitions carried a value")

	put, err := s.PutSecretDefinition(ctx, connect.NewRequest(&rafikiv1.PutSecretDefinitionRequest{
		Definition: &rafikiv1.SecretDefinition{Name: "github", Source: "rafiki",
			Fields: []*rafikiv1.SecretField{{Key: "token", Env: "GH_TOKEN"}}},
	}))
	c.Require().NoError(err, "PutSecretDefinition")
	putBytes, err := proto.Marshal(put.Msg)
	c.Require().NoError(err, "marshal put")
	c.NotStrContains(string(putBytes), leakValue, "PutSecretDefinition carried a value")

	// The value does reach the manager on a value write (that is the point),
	// and no answer echoes it back: neither the response nor a refusal.
	val, err := s.PutSecretValue(ctx, connect.NewRequest(&rafikiv1.PutSecretValueRequest{
		Name: "github", Field: "token", Value: []byte(leakValue),
	}))
	c.Require().NoError(err, "PutSecretValue")
	c.Eq(string(leakValue), string(f.putValue), "the manager must receive the value")
	valBytes, err := proto.Marshal(val.Msg)
	c.Require().NoError(err, "marshal put value")
	c.NotStrContains(string(valBytes), leakValue, "PutSecretValue response carried the value")

	refusing := &fakeSecrets{putValErr: connectapi.ErrSecretInvalid}
	s = secretServer(refusing)
	_, err = s.PutSecretValue(ctx, connect.NewRequest(&rafikiv1.PutSecretValueRequest{
		Name: "github", Field: "token", Value: []byte(leakValue),
	}))
	c.Require().Error(err, "PutSecretValue refused")
	c.NotStrContains(err.Error(), leakValue, "a refusal echoed the value")
}

// TestSecretSpawnTriStateCrossesTheWire pins the proto->SpawnParams half of
// the tri-state, through a real marshal/unmarshal so an ABSENT StringList is
// proved absent on the wire rather than merely nil in Go: absent stays nil (the
// daemon inherits), an empty one stays a non-nil empty set ("none"), and items
// arrive in order. Field 38 is child-allowed, so a child caller may set it.
func TestSecretSpawnTriStateCrossesTheWire(t *testing.T) {
	c := assert.NewCollecting(t)

	cases := []struct {
		name    string
		wire    *rafikiv1.StringList
		wantNil bool
		want    []string
	}{
		{"absent", nil, true, nil},
		{"empty", &rafikiv1.StringList{Items: []string{}}, false, []string{}},
		{"items", &rafikiv1.StringList{Items: []string{"all", "aws-*", "github"}}, false, []string{"all", "aws-*", "github"}},
	}
	for _, tc := range cases {
		raw, err := proto.Marshal(&rafikiv1.SpawnRequest{Cwd: "/tmp", Secrets: tc.wire})
		c.Require().NoError(err, "%s: marshal", tc.name)
		var req rafikiv1.SpawnRequest
		c.Require().NoError(proto.Unmarshal(raw, &req), "%s: unmarshal", tc.name)

		f := &fakeLifecycle{}
		s := childScopedServer(f)
		_, err = s.Spawn(context.Background(), connect.NewRequest(&req))
		c.Require().NoError(err, "%s: child Spawn with only secrets refused", tc.name)

		if tc.wantNil {
			c.Nil(f.got.Secrets, "%s: SpawnParams.Secrets must stay nil", tc.name)
			continue
		}
		c.Require().NotNil(f.got.Secrets, "%s: SpawnParams.Secrets must be non-nil", tc.name)
		c.Eq(len(tc.want), len(*f.got.Secrets), "%s: len(SpawnParams.Secrets)", tc.name)
		for i := range tc.want {
			c.Eq(tc.want[i], (*f.got.Secrets)[i], "%s: SpawnParams.Secrets[%d]", tc.name, i)
		}
	}
}

// TestSecretSpawnRefusesABadPattern pins the wire-level validation: a pattern
// that is not `all`, a literal name or a single-star glob is refused
// InvalidArgument before the lifecycle is reached, so a typo or a `**` never
// reaches the child row to fail at use. The daemon validates again; this is
// the Connect plane's answer.
func TestSecretSpawnRefusesABadPattern(t *testing.T) {
	c := assert.NewCollecting(t)
	for _, pattern := range []string{"a**b", "", "with space", "UPPER"} {
		f := &fakeLifecycle{}
		s := childScopedServer(f)
		_, err := s.Spawn(context.Background(), connect.NewRequest(&rafikiv1.SpawnRequest{
			Cwd:     "/tmp",
			Secrets: &rafikiv1.StringList{Items: []string{pattern}},
		}))
		c.Require().Error(err, "Spawn with secrets=%q succeeded", pattern)
		c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "Spawn with secrets=%q: code", pattern)
		c.Eq("", f.got.Cwd, "Spawn with secrets=%q reached the lifecycle: %+v", pattern, f.got)
	}

	// The valid vocabulary is admitted: `all`, a literal name, and a glob.
	for _, pattern := range []string{"all", "github", "aws-*", "db-?"} {
		f := &fakeLifecycle{}
		s := childScopedServer(f)
		_, err := s.Spawn(context.Background(), connect.NewRequest(&rafikiv1.SpawnRequest{
			Cwd:     "/tmp",
			Secrets: &rafikiv1.StringList{Items: []string{pattern}},
		}))
		c.Require().NoError(err, "Spawn with secrets=%q refused", pattern)
		c.Require().NotNil(f.got.Secrets, "Spawn with secrets=%q did not reach the lifecycle", pattern)
		c.Eq(pattern, (*f.got.Secrets)[0], "Spawn with secrets=%q: carried value", pattern)
	}
}
