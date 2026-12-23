// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"
	"google.golang.org/protobuf/types/known/timestamppb"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	rafikiv1connect "go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/profile"

	"github.com/multigres/testkit/assert"
)

// keyFakeClient is the narrow providerKeysClient the key verbs use, faked so
// the flag parsing, stdin path, list rendering and delete prompt run with no
// daemon.
type keyFakeClient struct {
	putReq         *rafikiv1.PutProviderKeyRequest
	putRes         *rafikiv1.PutProviderKeyResponse
	putErr         error
	listRes        *rafikiv1.ListProviderKeysResponse
	listErr        error
	defaultReq     *rafikiv1.SetDefaultProviderKeyRequest
	deleteRequests []*rafikiv1.DeleteProviderKeyRequest
	deleteFn       func(force bool) (*rafikiv1.DeleteProviderKeyResponse, error)
	backgroundReq  *rafikiv1.SetBackgroundSpendRequest
}

func (f *keyFakeClient) PutProviderKey(_ context.Context, req *connect.Request[rafikiv1.PutProviderKeyRequest]) (*connect.Response[rafikiv1.PutProviderKeyResponse], error) {
	f.putReq = req.Msg
	if f.putErr != nil {
		return nil, f.putErr
	}
	if f.putRes != nil {
		return connect.NewResponse(f.putRes), nil
	}
	return connect.NewResponse(&rafikiv1.PutProviderKeyResponse{Row: &rafikiv1.ProviderKeyRow{
		Provider: req.Msg.GetProvider(), Name: req.Msg.GetName(), IsDefault: req.Msg.GetMakeDefault(),
	}}), nil
}

func (f *keyFakeClient) ListProviderKeys(_ context.Context, _ *connect.Request[rafikiv1.ListProviderKeysRequest]) (*connect.Response[rafikiv1.ListProviderKeysResponse], error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	if f.listRes != nil {
		return connect.NewResponse(f.listRes), nil
	}
	return connect.NewResponse(&rafikiv1.ListProviderKeysResponse{}), nil
}

func (f *keyFakeClient) SetDefaultProviderKey(_ context.Context, req *connect.Request[rafikiv1.SetDefaultProviderKeyRequest]) (*connect.Response[rafikiv1.SetDefaultProviderKeyResponse], error) {
	f.defaultReq = req.Msg
	return connect.NewResponse(&rafikiv1.SetDefaultProviderKeyResponse{}), nil
}

func (f *keyFakeClient) DeleteProviderKey(_ context.Context, req *connect.Request[rafikiv1.DeleteProviderKeyRequest]) (*connect.Response[rafikiv1.DeleteProviderKeyResponse], error) {
	f.deleteRequests = append(f.deleteRequests, req.Msg)
	if f.deleteFn != nil {
		res, err := f.deleteFn(req.Msg.GetForce())
		if err != nil {
			return nil, err
		}
		return connect.NewResponse(res), nil
	}
	return connect.NewResponse(&rafikiv1.DeleteProviderKeyResponse{Deleted: true}), nil
}

func (f *keyFakeClient) SetBackgroundSpend(_ context.Context, req *connect.Request[rafikiv1.SetBackgroundSpendRequest]) (*connect.Response[rafikiv1.SetBackgroundSpendResponse], error) {
	f.backgroundReq = req.Msg
	return connect.NewResponse(&rafikiv1.SetBackgroundSpendResponse{}), nil
}

// keyStubControl is the Connect handler for the full key verbs' harness: it
// records every request and answers from fields a test sets.
type keyStubControl struct {
	rafikiv1connect.UnimplementedControlHandler
	putReq         *rafikiv1.PutProviderKeyRequest
	listRes        *rafikiv1.ListProviderKeysResponse
	defaultReq     *rafikiv1.SetDefaultProviderKeyRequest
	deleteRequests []*rafikiv1.DeleteProviderKeyRequest
	backgroundReq  *rafikiv1.SetBackgroundSpendRequest
}

func (s *keyStubControl) PutProviderKey(_ context.Context, req *connect.Request[rafikiv1.PutProviderKeyRequest]) (*connect.Response[rafikiv1.PutProviderKeyResponse], error) {
	s.putReq = req.Msg
	return connect.NewResponse(&rafikiv1.PutProviderKeyResponse{Row: &rafikiv1.ProviderKeyRow{
		Provider: req.Msg.GetProvider(), Name: req.Msg.GetName(), IsDefault: req.Msg.GetMakeDefault(),
	}}), nil
}

func (s *keyStubControl) ListProviderKeys(_ context.Context, _ *connect.Request[rafikiv1.ListProviderKeysRequest]) (*connect.Response[rafikiv1.ListProviderKeysResponse], error) {
	if s.listRes != nil {
		return connect.NewResponse(s.listRes), nil
	}
	return connect.NewResponse(&rafikiv1.ListProviderKeysResponse{}), nil
}

func (s *keyStubControl) SetDefaultProviderKey(_ context.Context, req *connect.Request[rafikiv1.SetDefaultProviderKeyRequest]) (*connect.Response[rafikiv1.SetDefaultProviderKeyResponse], error) {
	s.defaultReq = req.Msg
	return connect.NewResponse(&rafikiv1.SetDefaultProviderKeyResponse{}), nil
}

func (s *keyStubControl) DeleteProviderKey(_ context.Context, req *connect.Request[rafikiv1.DeleteProviderKeyRequest]) (*connect.Response[rafikiv1.DeleteProviderKeyResponse], error) {
	s.deleteRequests = append(s.deleteRequests, req.Msg)
	return connect.NewResponse(&rafikiv1.DeleteProviderKeyResponse{Deleted: true}), nil
}

func (s *keyStubControl) SetBackgroundSpend(_ context.Context, req *connect.Request[rafikiv1.SetBackgroundSpendRequest]) (*connect.Response[rafikiv1.SetBackgroundSpendResponse], error) {
	s.backgroundReq = req.Msg
	return connect.NewResponse(&rafikiv1.SetBackgroundSpendResponse{}), nil
}

// newKeyHarness serves the key verbs' Connect stub on an isolated profile's
// socket, the one path the verbs dial.
func newKeyHarness(t *testing.T) *keyStubControl {
	t.Helper()
	c := assert.NewAborting(t)
	isolateProfiles(t)
	resetProfileCache()

	dir, err := os.MkdirTemp("", "key")
	c.NoError(err, "MkdirTemp")
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "controller.sock")

	stub := &keyStubControl{}
	routePath, handler := rafikiv1connect.NewControlHandler(stub)
	serveConnectOnUnixSocket(t, sock, routePath, handler)

	c.NoError(profile.Save(profile.Set{Profiles: map[string]profile.Profile{
		"scratch": {Name: "scratch", Socket: sock},
	}}), "Save")
	c.NoError(profile.SavePointer("scratch"), "SavePointer")
	return stub
}

func runKeyCmd(t *testing.T, stdin string, args ...string) (string, error) {
	t.Helper()
	cmd := newKeyCmd()
	var buf bytes.Buffer
	cmd.SetOut(&buf)
	cmd.SetErr(&buf)
	cmd.SetIn(strings.NewReader(stdin))
	cmd.SetArgs(args)
	err := cmd.Execute()
	return buf.String(), err
}

// The value is read from stdin and never from a flag; one trailing newline is
// stripped, and --default adds the suffix to the printed line.
func TestKeyAddReadsStdinAndPrintsTheSavedRef(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newKeyHarness(t)

	out, err := runKeyCmd(t, "sk-or-v1-abcdefghijklmnop\n", "add", "openrouter/acme", "--default")
	c.Require().NoError(err, "key add")
	c.Eq("saved openrouter/acme (default)\n", out, "printed line")
	c.Require().NotNil(stub.putReq, "PutProviderKey request")
	c.Eq("openrouter", stub.putReq.GetProvider(), "provider")
	c.Eq("acme", stub.putReq.GetName(), "name")
	c.Eq("sk-or-v1-abcdefghijklmnop", stub.putReq.GetValue(), "value from stdin, newline stripped")
	c.True(stub.putReq.GetMakeDefault(), "make_default")

	out, err = runKeyCmd(t, "shortkey", "add", "openrouter/personal")
	c.Require().NoError(err, "key add without default")
	c.Eq("saved openrouter/personal\n", out, "printed line")
	c.False(stub.putReq.GetMakeDefault(), "make_default absent")
}

func TestKeyAddRefusesEmptyStdinAndCentral(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newKeyHarness(t)

	_, err := runKeyCmd(t, "", "add", "openrouter/acme")
	c.Error(err, "empty stdin")
	c.StrContains(err.Error(), "no key value on stdin", "empty stdin error names the pipe")
	c.Nil(stub.putReq, "nothing reached the daemon")

	_, err = runKeyCmd(t, "value", "add", "openrouter/central")
	c.Error(err, "central is reserved")
	c.StrContains(err.Error(), "reserved", "error mentions reserved")
	c.Nil(stub.putReq, "nothing reached the daemon")
}

// readProviderKeyValue keeps a value with no trailing newline and refuses empty.
func TestReadProviderKeyValue(t *testing.T) {
	c := assert.NewAborting(t)
	var prompt bytes.Buffer
	got, err := readProviderKeyValue(strings.NewReader("val\r\n"), false, &prompt)
	c.NoError(err, "read")
	c.Eq("val", got, "trailing CRLF stripped")
	c.Eq("", prompt.String(), "no prompt off a terminal")

	_, err = readProviderKeyValue(strings.NewReader(""), false, &prompt)
	c.Error(err, "empty")
}

// parseProviderKeyFlags accepts <provider>/central, normalizes a repeated
// provider into an error, and refuses a malformed ref.
func TestParseProviderKeyFlags(t *testing.T) {
	c := assert.NewAborting(t)
	keys, err := parseProviderKeyFlags(nil)
	c.NoError(err, "no flags")
	c.Nil(keys, "nil selection")

	keys, err = parseProviderKeyFlags([]string{"openrouter/acme", "anthropic/central"})
	c.NoError(err, "valid flags")
	c.EqDeep(map[string]string{"openrouter": "acme", "anthropic": "central"}, keys, "selection")

	_, err = parseProviderKeyFlags([]string{"openrouter/acme", "openrouter/personal"})
	c.Error(err, "duplicate provider")
	c.StrContains(err.Error(), `provider "openrouter" is listed twice`, "duplicate error")

	_, err = parseProviderKeyFlags([]string{"openrouter"})
	c.Error(err, "malformed ref")
	c.StrContains(err.Error(), "expected <provider>/<name>", "malformed error")
}

// ls shows PROVIDER/NAME/KEY/DEFAULT/UPDATED, the hint or "set", and one line
// naming central providers and background spend. No value is ever shown.
func TestKeyListRendersTableAndSummaryLine(t *testing.T) {
	c := assert.NewCollecting(t)
	updated := timestamppb.New(timestamppb.Now().AsTime())
	stub := newKeyHarness(t)
	stub.listRes = &rafikiv1.ListProviderKeysResponse{
		Rows: []*rafikiv1.ProviderKeyRow{
			{Provider: "openrouter", Name: "acme", Hint: "ab12", IsDefault: true, UpdatedAt: updated},
			{Provider: "openrouter", Name: "short"},
		},
		BackgroundSpend:  true,
		CentralProviders: []string{"anthropic", "openrouter"},
	}

	out, err := runKeyCmd(t, "", "ls")
	c.Require().NoError(err, "key ls")
	for _, want := range []string{"PROVIDER", "NAME", "KEY", "DEFAULT", "UPDATED", "openrouter", "acme", "…ab12", "set", "yes",
		"central keys: anthropic, openrouter; background spend: on"} {
		c.StrContains(out, want, "table output")
	}
	c.NotStrContains(out, "sk-", "a value must never be printed")
}

// -j prints the canonical protojson of ListProviderKeysResponse, including
// centralProviders and backgroundSpend.
func TestKeyListJSONIsProtojson(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newKeyHarness(t)
	stub.listRes = &rafikiv1.ListProviderKeysResponse{
		Rows:             []*rafikiv1.ProviderKeyRow{{Provider: "openrouter", Name: "acme", Hint: "ab12"}},
		BackgroundSpend:  true,
		CentralProviders: []string{"anthropic"},
	}
	cmd := newKeyCmd()
	var buf bytes.Buffer
	cmd.SetOut(&buf)
	cmd.SetErr(&buf)
	cmd.PersistentFlags().String("output", "auto", "")
	cmd.PersistentFlags().BoolP("json", "j", false, "")
	cmd.PersistentFlags().BoolP("jsonl", "J", false, "")
	cmd.PersistentFlags().StringP("color", "c", "auto", "")
	cmd.SetArgs([]string{"ls", "-j"})
	c.Require().NoError(cmd.Execute(), "key ls -j")
	out := buf.String()
	c.StrContains(out, `"backgroundSpend": true`, "backgroundSpend")
	c.StrContains(out, `"centralProviders"`, "centralProviders")
	c.StrContains(out, `"hint": "ab12"`, "row hint")
}

func TestKeyDefaultAndBackgroundVerbs(t *testing.T) {
	c := assert.NewCollecting(t)
	stub := newKeyHarness(t)

	out, err := runKeyCmd(t, "", "default", "openrouter/acme")
	c.Require().NoError(err, "key default")
	c.Eq("default openrouter/acme\n", out, "printed line")
	c.Require().NotNil(stub.defaultReq, "SetDefaultProviderKey")
	c.Eq("openrouter", stub.defaultReq.GetProvider(), "provider")
	c.Eq("acme", stub.defaultReq.GetName(), "name")

	out, err = runKeyCmd(t, "", "background", "off")
	c.Require().NoError(err, "key background off")
	c.Eq("background spend off\n", out, "printed line")
	c.Require().NotNil(stub.backgroundReq, "SetBackgroundSpend")
	c.False(stub.backgroundReq.GetEnabled(), "enabled false")

	out, err = runKeyCmd(t, "", "background", "on")
	c.Require().NoError(err, "key background on")
	c.Eq("background spend on\n", out, "printed line")
	c.True(stub.backgroundReq.GetEnabled(), "enabled true")

	_, err = runKeyCmd(t, "", "background", "maybe")
	c.Error(err, "bad background value")
}

// Deleting a key in use lists the agents and asks on a terminal; off a
// terminal it refuses unless --force; a yes answer forces the delete.
func TestKeyRmInUseFlow(t *testing.T) {
	c := assert.NewCollecting(t)
	inUse := func(force bool) (*rafikiv1.DeleteProviderKeyResponse, error) {
		if force {
			return &rafikiv1.DeleteProviderKeyResponse{Deleted: true}, nil
		}
		return &rafikiv1.DeleteProviderKeyResponse{Deleted: false, InUseBy: []string{"c_2", "c_1"}}, nil
	}
	cmd := &cobra.Command{}
	cmd.SetContext(context.Background())

	// Off a terminal without --force: refuses and names the agents.
	var out bytes.Buffer
	f := &keyFakeClient{deleteFn: inUse}
	err := keyRm(cmd, f, "openrouter", "acme", false, false, strings.NewReader(""), &out)
	c.Error(err, "non-tty in-use delete")
	c.StrContains(err.Error(), "in use by c_1, c_2", "refusal names the agents")
	c.StrContains(out.String(), "in use by: c_1, c_2", "output lists the agents")
	c.Len(f.deleteRequests, 1, "no forced delete after refusal")

	// --force deletes directly.
	out.Reset()
	f = &keyFakeClient{deleteFn: inUse}
	c.Require().NoError(keyRm(cmd, f, "openrouter", "acme", true, false, strings.NewReader(""), &out), "forced delete")
	c.StrContains(out.String(), "deleted openrouter/acme", "deleted line")
	c.Len(f.deleteRequests, 1, "one forced delete")
	c.True(f.deleteRequests[0].GetForce(), "force set")

	// On a terminal a yes answer forces the delete.
	out.Reset()
	f = &keyFakeClient{deleteFn: inUse}
	c.Require().NoError(keyRm(cmd, f, "openrouter", "acme", false, true, strings.NewReader("y\n"), &out), "confirmed delete")
	c.StrContains(out.String(), "delete anyway? [y/N]:", "prompt")
	c.StrContains(out.String(), "deleted openrouter/acme", "deleted line")
	c.Len(f.deleteRequests, 2, "first non-force then forced")
	c.False(f.deleteRequests[0].GetForce(), "probe without force")
	c.True(f.deleteRequests[1].GetForce(), "confirmed delete forces")

	// Declining leaves the key in place.
	out.Reset()
	f = &keyFakeClient{deleteFn: inUse}
	c.Require().NoError(keyRm(cmd, f, "openrouter", "acme", false, true, strings.NewReader("n\n"), &out), "declined delete")
	c.StrContains(out.String(), "not deleted openrouter/acme", "declined line")
	c.Len(f.deleteRequests, 1, "no forced delete when declined")
}

func TestKeyRmPropagatesRPCError(t *testing.T) {
	c := assert.NewAborting(t)
	cmd := &cobra.Command{}
	cmd.SetContext(context.Background())
	f := &keyFakeClient{deleteFn: func(bool) (*rafikiv1.DeleteProviderKeyResponse, error) {
		return nil, errors.New("boom")
	}}
	var out bytes.Buffer
	err := keyRm(cmd, f, "openrouter", "acme", true, false, strings.NewReader(""), &out)
	c.Error(err, "delete error")
	c.StrContains(err.Error(), "boom", "error surfaces")
}

// keyAdd prints the server's default flag in its line and sends the value.
func TestKeyAddDirect(t *testing.T) {
	c := assert.NewAborting(t)
	cmd := &cobra.Command{}
	cmd.SetContext(context.Background())
	cmd.SetIn(strings.NewReader("sk-or-v1-1234567890abcdef\n"))
	var prompt bytes.Buffer
	cmd.SetErr(&prompt)
	f := &keyFakeClient{}
	line, err := keyAdd(cmd, f, "openrouter", "acme", true)
	c.NoError(err, "keyAdd")
	c.Eq("saved openrouter/acme (default)", line, "printed line")
	c.Eq("sk-or-v1-1234567890abcdef", f.putReq.GetValue(), "value")
}
