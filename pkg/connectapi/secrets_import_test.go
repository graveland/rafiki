// SPDX-License-Identifier: Apache-2.0

package connectapi_test

// The import verb at the handler layer: the owner comes from the connection,
// the wire has no owner field, an unwired daemon answers Unavailable, and a
// prefix the importer refuses is InvalidArgument. The Vault-facing behaviour
// (listing, skipping, login revocation) is pinned in cmd/rafikid.

import (
	"context"
	"errors"
	"strings"
	"testing"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/connectapi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/server"

	"github.com/multigres/testkit/assert"
)

// fakeSecretImporter records what it was handed and answers canned results.
type fakeSecretImporter struct {
	res    connectapi.SecretImportResult
	err    error
	owner  string
	path   string
	update bool
	calls  int
}

func (f *fakeSecretImporter) Import(_ context.Context, owner, prefix string, update bool) (connectapi.SecretImportResult, error) {
	f.owner, f.path, f.update, f.calls = owner, prefix, update, f.calls+1
	return f.res, f.err
}

func TestSecretImportHandlerOwnerFromIdentity(t *testing.T) {
	c := assert.NewAborting(t)
	imp := &fakeSecretImporter{res: connectapi.SecretImportResult{
		Created:  []string{"db", "github"},
		Existing: []string{"old"},
		Skipped:  []connectapi.SkippedSecret{{Key: "team/", Reason: "folder (import is one level deep)"}},
	}}
	s := connectapi.NewServer(nil)
	s.SetSecretImporter(imp)

	resp, err := s.ImportSecretDefinitions(secretUserCtx(),
		connect.NewRequest(&rafikiv1.ImportSecretDefinitionsRequest{Prefix: "secret/data/team"}))
	c.NoError(err, "ImportSecretDefinitions")
	c.Eq("u1", imp.owner, "importer owner must be the connection's user id")
	c.Eq("secret/data/team", imp.path, "importer prefix")
	c.Eq(2, len(resp.Msg.GetCreated()), "created")
	c.Eq("db", resp.Msg.GetCreated()[0], "created[0]")
	c.Eq("github", resp.Msg.GetCreated()[1], "created[1]")
	c.Eq(1, len(resp.Msg.GetExisting()), "existing")
	c.Eq("old", resp.Msg.GetExisting()[0], "existing[0]")
	c.Eq(1, len(resp.Msg.GetSkipped()), "skipped")
	c.Eq("team/", resp.Msg.GetSkipped()[0].GetKey(), "skipped key")
	c.Eq("folder (import is one level deep)", resp.Msg.GetSkipped()[0].GetReason(), "skipped reason")
}

// TestSecretImportNilIdentityRefused pins the one caller shape this surface has:
// a unix-socket call carries no identity, so there is no owner to import for.
func TestSecretImportNilIdentityRefused(t *testing.T) {
	c := assert.NewAborting(t)
	imp := &fakeSecretImporter{}
	s := connectapi.NewServer(nil)
	s.SetSecretImporter(imp)

	_, err := s.ImportSecretDefinitions(context.Background(),
		connect.NewRequest(&rafikiv1.ImportSecretDefinitionsRequest{Prefix: "secret/data/team"}))
	c.Require().Error(err, "ImportSecretDefinitions with no identity")
	c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "no identity: want PermissionDenied")
	c.Eq(0, imp.calls, "the importer must not be called without an owner")
}

// TestSecretImportChildCredentialRefused: a child credential carries its
// owner's UserID, and the provenance clause is what refuses it. An import on a
// child's behalf would let a child plant definitions its siblings then use.
func TestSecretImportChildCredentialRefused(t *testing.T) {
	c := assert.NewAborting(t)
	imp := &fakeSecretImporter{}
	s := connectapi.NewServer(nil)
	s.SetSecretImporter(imp)

	childCtx := server.WithIdentity(context.Background(), &server.Identity{
		UserID: "u1", ChildID: "c_1", Via: server.ProvenanceChildToken,
	})
	_, err := s.ImportSecretDefinitions(childCtx,
		connect.NewRequest(&rafikiv1.ImportSecretDefinitionsRequest{Prefix: "secret/data/team"}))
	c.Require().Error(err, "ImportSecretDefinitions with a child credential")
	c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "child credential: want PermissionDenied")
	c.Eq(0, imp.calls, "the importer must not be called for a child credential")
}

// TestSecretImportUnwiredUnavailable: a daemon with no [vault] section says so
// in the operator's words rather than reporting an internal failure.
func TestSecretImportUnwiredUnavailable(t *testing.T) {
	c := assert.NewAborting(t)
	s := connectapi.NewServer(nil)

	_, err := s.ImportSecretDefinitions(secretUserCtx(),
		connect.NewRequest(&rafikiv1.ImportSecretDefinitionsRequest{Prefix: "secret/data/team"}))
	c.Require().Error(err, "ImportSecretDefinitions unwired")
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "unwired: want Unavailable")
	c.StrContains(err.Error(), "no Vault is configured on this daemon", "unwired message")
}

// TestSetSecretImporterNilIsRefused pins the shared setter rule: a nil importer
// leaves the seam unwired rather than storing &m for a nil interface, which
// would defeat the Unavailable path and nil-panic the first handler call.
func TestSetSecretImporterNilIsRefused(t *testing.T) {
	c := assert.NewAborting(t)
	s := connectapi.NewServer(nil)
	s.SetSecretImporter(nil)

	_, err := s.ImportSecretDefinitions(secretUserCtx(),
		connect.NewRequest(&rafikiv1.ImportSecretDefinitionsRequest{Prefix: "secret/data/team"}))
	c.Require().Error(err, "ImportSecretDefinitions after SetSecretImporter(nil)")
	c.Eq(connect.CodeUnavailable, connect.CodeOf(err), "after SetSecretImporter(nil): want Unavailable")
}

// TestSecretImportInvalidPathIsInvalidArgument: the importer's bad-prefix error
// is the caller's to fix, and its text is forwarded verbatim.
func TestSecretImportInvalidPathIsInvalidArgument(t *testing.T) {
	c := assert.NewAborting(t)
	imp := &fakeSecretImporter{err: connectapi.ErrSecretImportPath}
	s := connectapi.NewServer(nil)
	s.SetSecretImporter(imp)

	_, err := s.ImportSecretDefinitions(secretUserCtx(),
		connect.NewRequest(&rafikiv1.ImportSecretDefinitionsRequest{Prefix: "secret/team"}))
	c.Require().Error(err, "ImportSecretDefinitions with a bad prefix")
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "bad prefix: want InvalidArgument")
	if !strings.Contains(err.Error(), "import needs a KV v2 path of the form <mount>/data/<path>") {
		t.Fatalf("error = %q, want the operator's next instruction", err.Error())
	}
	var ce *connect.Error
	c.True(errors.As(err, &ce), "want a *connect.Error")
}

// TestSecretImportHandlerCarriesUpdateAndMissing: update and an empty prefix
// reach the importer, and updated and missing come back on the response.
func TestSecretImportHandlerCarriesUpdateAndMissing(t *testing.T) {
	c := assert.NewAborting(t)
	imp := &fakeSecretImporter{res: connectapi.SecretImportResult{
		Updated: []string{"omada"},
		Missing: []connectapi.SkippedSecret{{Key: "gone", Reason: "no such entry in Vault"}},
	}}
	s := connectapi.NewServer(nil)
	s.SetSecretImporter(imp)

	resp, err := s.ImportSecretDefinitions(secretUserCtx(),
		connect.NewRequest(&rafikiv1.ImportSecretDefinitionsRequest{Update: true}))
	c.NoError(err, "ImportSecretDefinitions")
	c.True(imp.update, "update reaches the importer")
	c.Eq("", imp.path, "an empty prefix reaches the importer as empty")
	c.EqDeep([]string{"omada"}, resp.Msg.GetUpdated(), "updated")
	c.Require().Eq(1, len(resp.Msg.GetMissing()), "missing")
	c.Eq("gone", resp.Msg.GetMissing()[0].GetKey(), "missing key")
	c.Eq("no such entry in Vault", resp.Msg.GetMissing()[0].GetReason(), "missing reason")
}
