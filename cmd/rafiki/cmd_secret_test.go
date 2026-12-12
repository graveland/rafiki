// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"connectrpc.com/connect"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/secrets"

	"github.com/multigres/testkit/assert"
)

// fakeSecretDefs is the secret surface with no daemon behind it. The verbs are
// written against secretDefsClient precisely so these paths (the merge, the
// note's ordering, the stdin read) can be driven here.
type fakeSecretDefs struct {
	rows     []*rafikiv1.SecretDefinition
	put      *rafikiv1.PutSecretDefinitionRequest
	putHook  func(*rafikiv1.PutSecretDefinitionRequest) error
	putErr   error
	value    *rafikiv1.PutSecretValueRequest
	version  int64
	deleted  string
	listErr  error
	valueErr error
}

func (f *fakeSecretDefs) ListSecretDefinitions(
	context.Context, *connect.Request[rafikiv1.ListSecretDefinitionsRequest],
) (*connect.Response[rafikiv1.ListSecretDefinitionsResponse], error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	return connect.NewResponse(&rafikiv1.ListSecretDefinitionsResponse{Rows: f.rows}), nil
}

func (f *fakeSecretDefs) PutSecretDefinition(
	_ context.Context, req *connect.Request[rafikiv1.PutSecretDefinitionRequest],
) (*connect.Response[rafikiv1.PutSecretDefinitionResponse], error) {
	f.put = req.Msg
	if f.putHook != nil {
		if err := f.putHook(req.Msg); err != nil {
			return nil, err
		}
	}
	if f.putErr != nil {
		return nil, f.putErr
	}
	def := req.Msg.GetDefinition()
	return connect.NewResponse(&rafikiv1.PutSecretDefinitionResponse{
		Definition: &rafikiv1.SecretDefinition{Name: def.GetName(), Version: 7},
	}), nil
}

func (f *fakeSecretDefs) DeleteSecretDefinition(
	_ context.Context, req *connect.Request[rafikiv1.DeleteSecretDefinitionRequest],
) (*connect.Response[rafikiv1.DeleteSecretDefinitionResponse], error) {
	f.deleted = req.Msg.GetName()
	return connect.NewResponse(&rafikiv1.DeleteSecretDefinitionResponse{}), nil
}

func (f *fakeSecretDefs) PutSecretValue(
	_ context.Context, req *connect.Request[rafikiv1.PutSecretValueRequest],
) (*connect.Response[rafikiv1.PutSecretValueResponse], error) {
	f.value = req.Msg
	if f.valueErr != nil {
		return nil, f.valueErr
	}
	return connect.NewResponse(&rafikiv1.PutSecretValueResponse{Version: f.version}), nil
}

// TestSecretListShowsNoValue pins the shape of `secret ls`: the five columns,
// the field mapping with its !scrub marker, and the keys that hold a value.
// There is no value column and no value on the wire message, so the rendered
// table and the JSON can only ever name keys.
func TestSecretListShowsNoValue(t *testing.T) {
	c := assert.NewCollecting(t)
	rows := []*rafikiv1.SecretDefinition{{
		Name:        "staging-db",
		Source:      "vault",
		Path:        "database/creds/staging-readonly",
		Description: "read-only role on staging postgres",
		HasValue:    []string{"password", "username"},
		Fields: []*rafikiv1.SecretField{
			{Key: "username", Env: "PGUSER", NoScrub: true},
			{Key: "password", Env: "PGPASSWORD"},
		},
	}, {
		Name:      "vault-all",
		Source:    "vault",
		Path:      "secret/data/all",
		AllFields: true,
	}}

	var table bytes.Buffer
	c.Require().NoError(emitSecretList(&table, rows, outputAuto, false), "emitSecretList")
	out := table.String()
	for _, want := range []string{"NAME", "SOURCE", "FIELDS", "VALUES SET", "DESCRIPTION", "staging-db", "vault",
		"username=PGUSER(!scrub)", "password=PGPASSWORD", "read-only role on staging postgres"} {
		c.StrContains(out, want, "table output missing %q:\n%s", want, out)
	}
	// VALUES SET names keys, and only keys.
	c.StrContains(out, "password, username", "VALUES SET should list the sealed field keys:\n%s", out)
	c.NotStrContains(out, "secret value", "the table claims to show a value:\n%s", out)
	// A vault definition with no mapping says so, rather than looking empty.
	c.StrContains(out, "(all fields)", "a vault definition exposing every field must say so:\n%s", out)

	var js bytes.Buffer
	c.Require().NoError(emitSecretList(&js, rows, outputJSON, false), "emitSecretList json")
	var decoded map[string]any
	c.Require().NoError(json.Unmarshal(js.Bytes(), &decoded), "json output does not parse:\n%s", js.String())
	noKeyNamedValue(t, decoded)
}

// noKeyNamedValue walks a decoded JSON document and fails on any object key
// that is exactly "value": no secret output may carry one.
func noKeyNamedValue(t *testing.T, doc any) {
	t.Helper()
	switch v := doc.(type) {
	case map[string]any:
		for k, child := range v {
			if k == "value" {
				t.Errorf("secret output carries a %q key: %v", k, doc)
			}
			noKeyNamedValue(t, child)
		}
	case []any:
		for _, child := range v {
			noKeyNamedValue(t, child)
		}
	}
}

// TestSecretPutMergesOverStoredDefinition pins the merge: a put carries the
// WHOLE definition, so a flag-only edit must not clear everything the caller
// did not retype.
func TestSecretPutMergesOverStoredDefinition(t *testing.T) {
	c := assert.NewCollecting(t)
	stored := &rafikiv1.SecretDefinition{
		Name:        "staging-db",
		Description: "old description",
		Source:      "vault",
		Path:        "database/creds/staging-readonly",
		KvVersion:   3,
		Fields: []*rafikiv1.SecretField{
			{Key: "username", Env: "PGUSER", NoScrub: true},
			{Key: "password", Env: "PGPASSWORD"},
		},
	}

	got, err := secretPutDefinition(stored, secretPutOptions{
		name: "staging-db", description: "new description", descriptionSet: true,
	})
	c.Require().NoError(err, "description-only put")
	c.Eq("new description", got.GetDescription(), "description")
	c.Eq("vault", got.GetSource(), "a description edit must keep the source")
	c.Eq("database/creds/staging-readonly", got.GetPath(), "a description edit must keep the path")
	c.Eq(int64(3), got.GetKvVersion(), "a description edit must keep kv_version")
	c.Eq(2, len(got.GetFields()), "a description edit must keep the field mapping")
	c.True(got.GetFields()[0].GetNoScrub(), "the no-scrub mark must survive an unrelated edit")

	got, err = secretPutDefinition(stored, secretPutOptions{
		name:      "staging-db",
		fields:    []secrets.Field{{Key: "token", Env: "DB_TOKEN", Scrub: true}},
		fieldsSet: true,
	})
	c.Require().NoError(err, "field-only put")
	c.Eq("old description", got.GetDescription(), "a field edit must keep the description")
	c.Eq("database/creds/staging-readonly", got.GetPath(), "a field edit must keep the path")
	c.Require().Eq(1, len(got.GetFields()), "a --field list replaces the mapping")
	c.Eq("token", got.GetFields()[0].GetKey(), "field key")
	c.Eq("DB_TOKEN", got.GetFields()[0].GetEnv(), "field env")
}

// TestSecretPutSourceChangeClearsVaultFields pins that switching to the rafiki
// source drops the vault-only settings rather than refusing the write for a
// path the caller never mentioned.
func TestSecretPutSourceChangeClearsVaultFields(t *testing.T) {
	c := assert.NewCollecting(t)
	stored := &rafikiv1.SecretDefinition{
		Name:      "github",
		Source:    "vault",
		Path:      "secret/data/github",
		KvVersion: 2,
		AllFields: true,
		Fields:    []*rafikiv1.SecretField{{Key: "token", Env: "GH_TOKEN"}},
	}
	got, err := secretPutDefinition(stored, secretPutOptions{
		name: "github", source: "rafiki", sourceSet: true,
	})
	c.Require().NoError(err, "vault -> rafiki put")
	c.Eq("rafiki", got.GetSource(), "source")
	c.Eq("", got.GetPath(), "the vault path must not survive a switch to rafiki")
	c.Eq(int64(0), got.GetKvVersion(), "kv_version must not survive a switch to rafiki")
	c.False(got.GetAllFields(), "all_fields must not survive a switch to rafiki")
}

// TestSecretPutRefusesInvalidDefinitions pins that the CLI applies the daemon's
// own rules before the dial, so a typo is a local error naming the rule.
func TestSecretPutRefusesInvalidDefinitions(t *testing.T) {
	c := assert.NewCollecting(t)

	_, err := secretPutDefinition(nil, secretPutOptions{name: "github"})
	c.Require().Error(err, "a rafiki definition with no fields = nil error")
	c.StrContains(err.Error(), "at least one field", "error = %v, want the missing-fields rule", err)

	_, err = secretPutDefinition(nil, secretPutOptions{
		name:      "github",
		fields:    []secrets.Field{{Key: "token", Env: "PATH", Scrub: true}},
		fieldsSet: true,
	})
	c.Require().Error(err, "a reserved env name = nil error")
	c.StrContains(err.Error(), "reserved", "error = %v, want the reserved-name rule", err)

	_, err = secretPutDefinition(nil, secretPutOptions{
		name:      "github",
		fields:    []secrets.Field{{Key: "token", Env: "GH_TOKEN", Scrub: true}},
		fieldsSet: true,
		noScrub:   []string{"tokn"},
	})
	c.Require().Error(err, "--no-scrub naming an unknown field = nil error")
	c.StrContains(err.Error(), "no field", "error = %v, want it to name the unknown field", err)
}

// TestSecretPutNotePrecedesTheRequest pins the warning's ORDER, not just its
// text: a caller learns that a description is visible to agents before it is
// sent, not after.
func TestSecretPutNotePrecedesTheRequest(t *testing.T) {
	c := assert.NewCollecting(t)
	var out bytes.Buffer
	cmd := newSecretPutCmd()
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	c.Require().NoError(cmd.Flags().Set("description", "PAT for brentg/* repos"))

	opts, err := secretPutOptionsFromFlags(cmd, "github")
	c.Require().NoError(err, "secretPutOptionsFromFlags")
	opts.fields = []secrets.Field{{Key: "token", Env: "GH_TOKEN", Scrub: true}}
	opts.fieldsSet = true

	fake := &fakeSecretDefs{}
	fake.putHook = func(*rafikiv1.PutSecretDefinitionRequest) error {
		if !strings.Contains(out.String(), "not secret") {
			return errors.New("the description was sent before the caller was told it is not secret")
		}
		return nil
	}
	c.Require().NoError(secretPut(cmd, fake, opts), "secretPut")
	c.StrContains(out.String(), "not secret", "output = %q, want the warning", out.String())
	c.StrContains(out.String(), "saved secret \"github\"", "output = %q, want the confirmation", out.String())
	c.Require().NotNil(fake.put, "PutSecretDefinition was never called")
	c.Eq("GH_TOKEN", fake.put.GetDefinition().GetFields()[0].GetEnv(), "the mapping reached the wire")
}

// TestSecretSetTakesTheValueFromStdinOnly is the guard that keeps a value out
// of shell history and `ps`: the command carries no flag for it, takes exactly
// a name and a field, and the value arrives through the reader.
func TestSecretSetTakesTheValueFromStdinOnly(t *testing.T) {
	c := assert.NewCollecting(t)

	cmd := newSecretSetCmd()
	c.Eq(0, cmd.Flags().NFlag(), "`secret set` must define no flags at all, so no value can be passed as one")
	c.Require().NoError(cmd.Args(cmd, []string{"github", "token"}), "set takes a name and a field")
	c.Error(cmd.Args(cmd, []string{"github"}), "set with one argument = nil error")
	c.Error(cmd.Args(cmd, []string{"github", "token", "s3cret"}), "set with a value argument = nil error, so the value cannot ride argv")

	cmd.SetIn(strings.NewReader("s3cret-value\n"))
	cmd.SetOut(&bytes.Buffer{})
	fake := &fakeSecretDefs{version: 4}
	version, err := secretSet(cmd, fake, "github", "token")
	c.Require().NoError(err, "secretSet")
	c.Eq(int64(4), version, "version")
	c.Require().NotNil(fake.value, "PutSecretValue was never called")
	c.Eq("github", fake.value.GetName(), "name")
	c.Eq("token", fake.value.GetField(), "field")
	c.Eq("s3cret-value", string(fake.value.GetValue()), "the value must be exactly what stdin carried, without the newline")
}

func TestReadSecretValueStripsOneLineEnding(t *testing.T) {
	c := assert.NewCollecting(t)

	for _, tc := range []struct {
		in   string
		want string
	}{
		{"tok", "tok"},
		{"tok\n", "tok"},
		{"tok\r\n", "tok"},
		// Internal newlines are part of the value: a key piped from a file must
		// not be truncated at its first line.
		{"line1\nline2\n", "line1\nline2"},
		// Only ONE trailing newline is stripped; the rest are the value's.
		{"tok\n\n", "tok\n"},
	} {
		got, err := readSecretValue(strings.NewReader(tc.in), false, &bytes.Buffer{})
		c.Require().NoError(err, "readSecretValue(%q)", tc.in)
		c.Eq(tc.want, string(got), "readSecretValue(%q)", tc.in)
	}

	_, err := readSecretValue(strings.NewReader(""), false, &bytes.Buffer{})
	c.Require().Error(err, "an empty value on stdin = nil error")
	c.StrContains(err.Error(), "no value on stdin", "error = %v", err)
}

func TestParseSecretFields(t *testing.T) {
	c := assert.NewCollecting(t)

	got, err := parseSecretFields([]string{"token=GH_TOKEN,user=GH_USER", "org=GH_ORG"})
	c.Require().NoError(err, "parseSecretFields")
	c.Require().Eq(3, len(got), "fields")
	c.Eq("token", got[0].Key, "key")
	c.Eq("GH_TOKEN", got[0].Env, "env")
	c.True(got[0].Scrub, "a field is scrubbed unless --no-scrub says otherwise")

	_, err = parseSecretFields([]string{"token"})
	c.Require().Error(err, "a spec with no env = nil error")
	c.StrContains(err.Error(), "key=ENV", "error = %v", err)

	_, err = parseSecretFields([]string{"token=GH_TOKEN", "token=OTHER"})
	c.Require().Error(err, "a duplicate key = nil error")
	c.StrContains(err.Error(), "listed twice", "error = %v", err)

	_, err = parseSecretFields([]string{"token=gh_token"})
	c.Require().Error(err, "a lowercase env name = nil error")
	c.StrContains(err.Error(), "invalid env name", "error = %v", err)
}

// fakeSecretImport is the import RPC with no daemon behind it.
type fakeSecretImport struct {
	res *rafikiv1.ImportSecretDefinitionsResponse
	err error
	req *rafikiv1.ImportSecretDefinitionsRequest
}

func (f *fakeSecretImport) ImportSecretDefinitions(
	_ context.Context, req *connect.Request[rafikiv1.ImportSecretDefinitionsRequest],
) (*connect.Response[rafikiv1.ImportSecretDefinitionsResponse], error) {
	f.req = req.Msg
	if f.err != nil {
		return nil, f.err
	}
	return connect.NewResponse(f.res), nil
}

// TestSecretImportVaultPrintsEveryPartOfTheOutcome: created, existing and
// skipped each reach the table, in that order, with a skipped key's reason.
func TestSecretImportVaultPrintsEveryPartOfTheOutcome(t *testing.T) {
	c := assert.NewAborting(t)
	fake := &fakeSecretImport{res: &rafikiv1.ImportSecretDefinitionsResponse{
		Created:  []string{"db"},
		Existing: []string{"old"},
		Skipped:  []*rafikiv1.ImportSkipped{{Key: "github/", Reason: "folder (import is one level deep)"}},
	}}

	res, err := importSecretDefinitions(context.Background(), fake, "secret/data/team/creds", false)
	c.NoError(err, "importSecretDefinitions")
	c.Eq("secret/data/team/creds", fake.req.GetPrefix(), "the prefix reaches the request")

	var out bytes.Buffer
	c.NoError(emitSecretImport(&out, res, outputAuto, false), "emitSecretImport")

	text := out.String()
	created := strings.Index(text, "created")
	existing := strings.Index(text, "existing")
	skipped := strings.Index(text, "skipped")
	c.Require().True(created >= 0 && existing >= 0 && skipped >= 0, "every status is in the table:\n%s", text)
	c.True(created < existing && existing < skipped,
		"created, then existing, then skipped:\n%s", text)
	c.StrContains(text, "db", "the created name:\n")
	c.StrContains(text, "old", "the existing name:\n")
	c.StrContains(text, "github/", "the skipped key:\n")
	c.StrContains(text, "folder (import is one level deep)", "the skipped reason:\n")
}

// TestSecretImportVaultJSONIsTheResponse: -j/-J is the canonical protojson of
// the whole answer, not a flattened rows envelope.
func TestSecretImportVaultJSONIsTheResponse(t *testing.T) {
	c := assert.NewAborting(t)
	res := &rafikiv1.ImportSecretDefinitionsResponse{
		Created:  []string{"db"},
		Existing: []string{"old"},
		Skipped:  []*rafikiv1.ImportSkipped{{Key: "github/", Reason: "folder (import is one level deep)"}},
	}

	var out bytes.Buffer
	c.NoError(emitSecretImport(&out, res, outputJSON, false), "emitSecretImport json")

	var decoded struct {
		Created  []string `json:"created"`
		Existing []string `json:"existing"`
		Skipped  []struct {
			Key    string `json:"key"`
			Reason string `json:"reason"`
		} `json:"skipped"`
	}
	c.NoError(json.Unmarshal(out.Bytes(), &decoded), "the output is JSON")
	c.EqDeep([]string{"db"}, decoded.Created, "created")
	c.EqDeep([]string{"old"}, decoded.Existing, "existing")
	c.Require().Eq(1, len(decoded.Skipped), "skipped")
	c.Eq("github/", decoded.Skipped[0].Key, "skipped key")
	c.Eq("folder (import is one level deep)", decoded.Skipped[0].Reason, "skipped reason")
}

// TestSecretImportVaultUpdateAndMissingReachTheTable: the update flag reaches the
// request, and updated and missing rows are in the table in the documented
// order (created, updated, existing, skipped, missing).
func TestSecretImportVaultUpdateAndMissingReachTheTable(t *testing.T) {
	c := assert.NewAborting(t)
	fake := &fakeSecretImport{res: &rafikiv1.ImportSecretDefinitionsResponse{
		Created:  []string{"new"},
		Updated:  []string{"omada"},
		Existing: []string{"same"},
		Skipped:  []*rafikiv1.ImportSkipped{{Key: "dyn", Reason: "not a KV v2 read path, so there is no entry metadata to sync"}},
		Missing:  []*rafikiv1.ImportSkipped{{Key: "gone", Reason: "no such entry in Vault"}},
	}}

	res, err := importSecretDefinitions(context.Background(), fake, "", true)
	c.NoError(err, "importSecretDefinitions")
	c.True(fake.req.GetUpdate(), "update reaches the request")
	c.Eq("", fake.req.GetPrefix(), "an empty prefix is sent as empty")

	var out bytes.Buffer
	c.NoError(emitSecretImport(&out, res, outputAuto, false), "emitSecretImport")
	text := out.String()
	idx := func(s string) int { return strings.Index(text, s) }
	c.Require().True(idx("created") >= 0 && idx("updated") >= 0 && idx("existing") >= 0 &&
		idx("skipped") >= 0 && idx("missing") >= 0, "every status is in the table:\n%s", text)
	c.True(idx("created") < idx("updated") && idx("updated") < idx("existing") &&
		idx("existing") < idx("skipped") && idx("skipped") < idx("missing"), "status order:\n%s", text)
	c.StrContains(text, "no such entry in Vault", "the missing reason:\n")
}

// TestSecretImportVaultTakesAnOptionalPrefix: the prefix is optional now that a
// bare import searches the daemon's roots, but two prefixes are still an error.
func TestSecretImportVaultTakesAnOptionalPrefix(t *testing.T) {
	c := assert.NewAborting(t)
	cmd := newSecretImportVaultCmd()
	c.NoError(cmd.Args(cmd, nil), "no prefix")
	c.NoError(cmd.Args(cmd, []string{"secret/data/team"}), "one prefix")
	c.Require().Error(cmd.Args(cmd, []string{"a", "b"}), "two prefixes")
	c.NotNil(cmd.Flags().Lookup("update"), "--update flag")
}
