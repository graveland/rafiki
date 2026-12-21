// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	"github.com/charmbracelet/x/ansi"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	rafikiv1connect "go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"

	"github.com/multigres/testkit/assert"
)

// ── the secret-definitions pane ─────────────────────────────────────────────
//
// The pane is the client half of a write-only API: it can create, edit, set one
// field's value and delete, and the daemon never hands a value back. These
// tests drive the real Update path against a Connect server, so the masked
// input's handling is exercised where it actually runs.

// fakeSecrets is the control server the pane talks to.
type fakeSecrets struct {
	rafikiv1connect.UnimplementedControlHandler

	mu       sync.Mutex
	rows     []*rafikiv1.SecretDefinition
	puts     []*rafikiv1.SecretDefinition
	values   []*rafikiv1.PutSecretValueRequest
	deletes  []string
	listErr  error
	writeErr error
}

func (f *fakeSecrets) ListSecretDefinitions(context.Context, *connect.Request[rafikiv1.ListSecretDefinitionsRequest]) (*connect.Response[rafikiv1.ListSecretDefinitionsResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.listErr != nil {
		return nil, f.listErr
	}
	return connect.NewResponse(&rafikiv1.ListSecretDefinitionsResponse{Rows: f.rows}), nil
}

func (f *fakeSecrets) PutSecretDefinition(_ context.Context, req *connect.Request[rafikiv1.PutSecretDefinitionRequest]) (*connect.Response[rafikiv1.PutSecretDefinitionResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.writeErr != nil {
		return nil, f.writeErr
	}
	f.puts = append(f.puts, req.Msg.GetDefinition())
	return connect.NewResponse(&rafikiv1.PutSecretDefinitionResponse{Definition: req.Msg.GetDefinition()}), nil
}

func (f *fakeSecrets) PutSecretValue(_ context.Context, req *connect.Request[rafikiv1.PutSecretValueRequest]) (*connect.Response[rafikiv1.PutSecretValueResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.writeErr != nil {
		return nil, f.writeErr
	}
	f.values = append(f.values, req.Msg)
	return connect.NewResponse(&rafikiv1.PutSecretValueResponse{Version: 2}), nil
}

func (f *fakeSecrets) DeleteSecretDefinition(_ context.Context, req *connect.Request[rafikiv1.DeleteSecretDefinitionRequest]) (*connect.Response[rafikiv1.DeleteSecretDefinitionResponse], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.writeErr != nil {
		return nil, f.writeErr
	}
	f.deletes = append(f.deletes, req.Msg.GetName())
	return connect.NewResponse(&rafikiv1.DeleteSecretDefinitionResponse{}), nil
}

// delivered runs a command and folds whatever it produced back into the
// cockpit, batch parts included.
func delivered(t *testing.T, c *Cockpit, cmd tea.Cmd) {
	t.Helper()
	if cmd == nil {
		return
	}
	switch m := cmd().(type) {
	case tea.BatchMsg:
		for _, sub := range m {
			delivered(t, c, sub)
		}
	case nil:
	default:
		_, next := c.Update(m)
		delivered(t, c, next)
	}
}

func secretsCockpit(t *testing.T, f *fakeSecrets) *Cockpit {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle(rafikiv1connect.NewControlHandler(f))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	c := NewCockpit(Options{BaseURL: srv.URL, ChildID: "c_1"})
	t.Cleanup(c.shutdown)
	c.Update(tea.WindowSizeMsg{Width: 170, Height: 40})
	c.rail.Seed([]*rafikiv1.ChildSummary{summaryFor("c_1", "one", 0)})
	return c
}

// openSecrets opens the pane the way the key does and lets the listing land.
func openSecrets(t *testing.T, c *Cockpit) {
	t.Helper()
	delivered(t, c, c.openSecretsPane())
	assert.NewAborting(t).NotNil(c.secrets, "the pane did not open")
}

func paneScreen(c *Cockpit) string {
	return ansi.Strip(c.View().Content)
}

func ctrlKey(r rune) tea.KeyPressMsg { return tea.KeyPressMsg{Code: r, Mod: tea.ModCtrl} }

func typeText(c *Cockpit, text string) {
	for _, r := range text {
		c.Update(tea.KeyPressMsg{Code: r, Text: string(r)})
	}
}

// The list carries every column the client is allowed to have: name, source,
// the field-to-env map, which field KEYS hold a value, and the description.
// Never a value: has_value is all the daemon sends.
func TestSecretsPaneListsNameSourceFieldsValuesAndDescription(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakeSecrets{rows: []*rafikiv1.SecretDefinition{{
		Name:        "staging-db",
		Description: "read-only role on staging postgres",
		Source:      "vault",
		Path:        "database/creds/staging-readonly",
		Fields: []*rafikiv1.SecretField{
			{Key: "username", Env: "PGUSER", NoScrub: true},
			{Key: "password", Env: "PGPASSWORD"},
		},
		HasValue: []string{"password"},
	}}}
	c := secretsCockpit(t, f)
	openSecrets(t, c)

	out := paneScreen(c)
	for _, want := range []string{"Secret definitions", "staging-db", "vault", "username=PGUSER!",
		"password=PGPASSWORD", "read-only role on staging postgres"} {
		ck.StrContains(out, want, "the list is missing")
	}
	ck.StrContains(out, "VALUES SET", "the values column is named")
	ck.StrContains(out, "Values are never shown", "the pane says a value cannot be read back")
}

// Setting a value is the one place a plaintext value exists on screen, and it
// must be nowhere else: masked in the view, and out of the model the moment the
// write is issued -- an input that still holds it can be redrawn, dumped or
// recovered from a session.
func TestSecretsPaneValueIsMaskedAndNeverKept(t *testing.T) {
	ck := assert.NewCollecting(t)
	const value = "s3cr3t-do-not-print"
	f := &fakeSecrets{rows: []*rafikiv1.SecretDefinition{{
		Name:   "npm",
		Source: "rafiki",
		Fields: []*rafikiv1.SecretField{{Key: "token", Env: "NPM_TOKEN"}},
	}}}
	c := secretsCockpit(t, f)
	openSecrets(t, c)

	c.handleSecretsKey(tea.KeyPressMsg{Code: 'v', Text: "v"})
	ck.Require().NotNil(c.secrets.value, "the value prompt did not open")

	typeText(c, value)
	out := paneScreen(c)
	ck.NotStrContains(out, value, "the value was echoed on screen")
	ck.StrContains(out, "****", "the input is masked")

	_, cmd := c.Update(tea.KeyPressMsg{Code: tea.KeyEnter})
	ck.Eq("", c.secrets.value.input.Value(), "the value stayed in the model after submit")
	delivered(t, c, cmd)

	ck.Require().Len(f.values, 1, "the write request")
	ck.Eq("npm", f.values[0].GetName(), "definition")
	ck.Eq("token", f.values[0].GetField(), "field")
	ck.EqDeep([]byte(value), f.values[0].GetValue(), "the value reaches the daemon")
	ck.Nil(c.secrets.value, "a successful write closes the prompt")
	ck.NotStrContains(paneScreen(c), value, "the value survived the write on screen")
	ck.StrContains(paneScreen(c), "set npm.token", "the write is reported")
}

// A value shorter than the minimum is refused WITHOUT a round trip, and the
// input is wiped anyway: a refusal is not a reason to keep a secret around.
func TestSecretsPaneRefusesAShortValueForAScrubbedField(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakeSecrets{rows: []*rafikiv1.SecretDefinition{{
		Name:   "npm",
		Source: "rafiki",
		Fields: []*rafikiv1.SecretField{{Key: "token", Env: "NPM_TOKEN"}},
	}}}
	c := secretsCockpit(t, f)
	openSecrets(t, c)

	c.handleSecretsKey(tea.KeyPressMsg{Code: 'v', Text: "v"})
	typeText(c, "short")
	_, cmd := c.Update(tea.KeyPressMsg{Code: tea.KeyEnter})
	delivered(t, c, cmd)

	ck.Len(f.values, 0, "a short value must never reach the daemon")
	ck.StrContains(c.secrets.value.err, "at least 8 bytes", "the refusal names the rule")
	ck.Eq("", c.secrets.value.input.Value(), "the input was left holding the refused value")
}

// A field declared not scrubbed is a username, not a password: the minimum
// length does not apply to it.
func TestSecretsPaneAcceptsAShortValueWhenNotScrubbed(t *testing.T) {
	f := &fakeSecrets{rows: []*rafikiv1.SecretDefinition{{
		Name:   "staging-db",
		Source: "vault",
		Path:   "database/creds/staging",
		Fields: []*rafikiv1.SecretField{{Key: "username", Env: "PGUSER", NoScrub: true}},
	}}}
	c := secretsCockpit(t, f)
	openSecrets(t, c)

	c.handleSecretsKey(tea.KeyPressMsg{Code: 'v', Text: "v"})
	typeText(c, "ro")
	_, cmd := c.Update(tea.KeyPressMsg{Code: tea.KeyEnter})
	delivered(t, c, cmd)

	assert.NewCollecting(t).EqDeep([]byte("ro"), f.values[0].GetValue(), "the value")
}

// d only RAISES the question; a delete is not undoable, so an explicit y is
// what acts and every other key cancels.
func TestSecretsPaneDeleteAsksBeforeItActs(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakeSecrets{rows: []*rafikiv1.SecretDefinition{{
		Name: "npm", Source: "rafiki",
		Fields: []*rafikiv1.SecretField{{Key: "token", Env: "NPM_TOKEN"}},
	}}}
	c := secretsCockpit(t, f)
	openSecrets(t, c)

	c.handleSecretsKey(tea.KeyPressMsg{Code: 'd', Text: "d"})
	ck.Eq("npm", c.secrets.confirm, "the question names the definition")
	ck.Len(f.deletes, 0, "a delete fired without a yes")
	ck.StrContains(paneScreen(c), "delete npm? y/n", "the question is drawn")

	delivered(t, c, c.handleSecretsKey(tea.KeyPressMsg{Code: 'n', Text: "n"}))
	ck.Eq("", c.secrets.confirm, "another key cancels")
	ck.Len(f.deletes, 0, "a cancelled delete sent nothing")

	c.handleSecretsKey(tea.KeyPressMsg{Code: 'd', Text: "d"})
	delivered(t, c, c.handleSecretsKey(tea.KeyPressMsg{Code: 'y', Text: "y"}))
	ck.EqDeep([]string{"npm"}, f.deletes, "y issues the delete")
}

// The add form sends a VALID definition: the name rule, the description cap
// and the env-name rules are pkg/secrets's, and the trailing ! marks a value
// that is not scrubbed.
func TestSecretsPaneAddsADefinition(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakeSecrets{}
	c := secretsCockpit(t, f)
	openSecrets(t, c)

	c.handleSecretsKey(tea.KeyPressMsg{Code: 'a', Text: "a"})
	form := c.secrets.form
	ck.Require().NotNil(form, "the add form did not open")

	form.inputs[secretFieldName].SetValue("staging-db")
	form.inputs[secretFieldDescription].SetValue("read-only role on staging")
	form.sourceIx = 1 // vault
	form.inputs[secretFieldPath].SetValue("database/creds/staging-readonly")
	form.inputs[secretFieldFields].SetValue("username=PGUSER!, password=PGPASSWORD")

	_, cmd := c.Update(ctrlKey('s'))
	delivered(t, c, cmd)

	ck.Require().Len(f.puts, 1, "one definition write")
	def := f.puts[0]
	ck.Eq("staging-db", def.GetName(), "name")
	ck.Eq("read-only role on staging", def.GetDescription(), "description")
	ck.Eq("vault", def.GetSource(), "source")
	ck.Eq("database/creds/staging-readonly", def.GetPath(), "path")
	ck.Require().Len(def.GetFields(), 2, "fields")
	ck.Eq("username", def.GetFields()[0].GetKey(), "field key")
	ck.Eq("PGUSER", def.GetFields()[0].GetEnv(), "field env")
	ck.True(def.GetFields()[0].GetNoScrub(), "a trailing ! means not scrubbed")
	ck.False(def.GetFields()[1].GetNoScrub(), "an unmarked field is scrubbed")
	ck.Nil(c.secrets.form, "a successful save closes the form")
}

// The local validation is the daemon's own rule set, so an invalid name or a
// reserved env name is answered before a round trip.
func TestSecretsPaneRefusesAnInvalidDefinitionLocally(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakeSecrets{}
	c := secretsCockpit(t, f)
	openSecrets(t, c)

	c.handleSecretsKey(tea.KeyPressMsg{Code: 'a', Text: "a"})
	form := c.secrets.form
	form.inputs[secretFieldName].SetValue("Not A Name")
	form.inputs[secretFieldFields].SetValue("token=GH_TOKEN")

	delivered(t, c, c.handleSecretFormKey(ctrlKey('s')))
	ck.Require().NotNil(c.secrets.form, "an invalid form must stay open")
	ck.StrContains(form.err, "invalid secret name", "the refusal names the rule")
	ck.Len(f.puts, 0, "an invalid definition never reached the daemon")

	form.inputs[secretFieldName].SetValue("github")
	form.inputs[secretFieldFields].SetValue("token=PATH")
	delivered(t, c, c.handleSecretFormKey(ctrlKey('s')))
	ck.StrContains(form.err, "reserved", "a reserved env name is refused")
	ck.Len(f.puts, 0, "still nothing sent")
}

// Editing keeps the NAME fixed: it is the definition's key, so a rename would
// create a second definition rather than change this one.
func TestSecretsPaneEditsWithoutRenaming(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakeSecrets{rows: []*rafikiv1.SecretDefinition{{
		Name:        "github",
		Description: "old",
		Source:      "rafiki",
		Fields:      []*rafikiv1.SecretField{{Key: "token", Env: "GH_TOKEN"}},
	}}}
	c := secretsCockpit(t, f)
	openSecrets(t, c)

	c.handleSecretsKey(tea.KeyPressMsg{Code: 'e', Text: "e"})
	form := c.secrets.form
	ck.Require().NotNil(form, "the edit form did not open")
	ck.Eq("github", form.inputs[secretFieldName].Value(), "the name is prefilled")
	ck.Eq("token=GH_TOKEN", form.inputs[secretFieldFields].Value(), "the fields are prefilled")
	ck.True(form.skipped(secretFieldName), "the name row is not in the tab ring while editing")
	ck.StrContains(paneScreen(c), "the name is fixed", "the form says the name cannot change")

	form.inputs[secretFieldDescription].SetValue("new")
	_, cmd := c.Update(ctrlKey('s'))
	delivered(t, c, cmd)

	ck.Require().Len(f.puts, 1, "one save")
	ck.Eq("github", f.puts[0].GetName(), "the name is unchanged")
	ck.Eq("new", f.puts[0].GetDescription(), "the description")
}

// A vault definition with no listed fields exposes every key the response
// returns, which is the wire's all_fields; the rafiki source always lists its
// fields and can never set it.
func TestSecretsPaneVaultAllFieldsWhenNothingIsListed(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakeSecrets{}
	c := secretsCockpit(t, f)
	openSecrets(t, c)

	c.handleSecretsKey(tea.KeyPressMsg{Code: 'a', Text: "a"})
	form := c.secrets.form
	form.inputs[secretFieldName].SetValue("dynamic")
	form.sourceIx = 1
	form.inputs[secretFieldPath].SetValue("database/creds/readonly")

	_, cmd := c.Update(ctrlKey('s'))
	delivered(t, c, cmd)

	ck.Require().Len(f.puts, 1, "one definition write")
	ck.True(f.puts[0].GetAllFields(), "an unlisted vault field set exposes every key")
}

// The rail's s opens the pane, and the help page names it: a binding nobody can
// find is a binding nobody uses.
func TestSecretsPaneOpensFromTheRailAndIsOnTheHelpPage(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakeSecrets{rows: []*rafikiv1.SecretDefinition{{Name: "npm", Source: "rafiki"}}}
	c := secretsCockpit(t, f)
	c.focus = focusRail
	c.selected = "c_1"

	delivered(t, c, press(c, "s"))
	ck.Require().NotNil(c.secrets, "s did not open the pane")
	ck.StrContains(paneScreen(c), "npm", "the listing landed")

	ck.StrContains(strings.Join(c.helpLines(140), "\n"), "secret definitions",
		"the help page must name the pane")
}

// A listing failure is the pane's error, not a crash: a credential that is not
// a user is refused by design, and the pane still opens so the message is read.
func TestSecretsPaneShowsAListingFailure(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakeSecrets{listErr: connect.NewError(connect.CodePermissionDenied, errString("secret definitions need a user credential"))}
	c := secretsCockpit(t, f)
	openSecrets(t, c)

	out := paneScreen(c)
	ck.StrContains(out, "user credential", "the refusal is shown")
	ck.StrContains(out, "No secret definitions", "an empty list says what to do next")
}

// errString is a tiny error type so the refusal text is not wrapped by fmt.
type errString string

func (e errString) Error() string { return string(e) }

// Enter on the form walks to the next row and only the last row saves, so a
// stray Enter on the name row cannot submit a form the operator just opened.
func TestSecretsPaneFormEnterAdvancesAndSavesOnTheLastRow(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakeSecrets{}
	c := secretsCockpit(t, f)
	openSecrets(t, c)

	c.handleSecretsKey(tea.KeyPressMsg{Code: 'a', Text: "a"})
	form := c.secrets.form
	form.inputs[secretFieldName].SetValue("github")
	form.inputs[secretFieldFields].SetValue("token=GH_TOKEN")

	delivered(t, c, c.handleSecretFormKey(tea.KeyPressMsg{Code: tea.KeyEnter}))
	ck.Len(f.puts, 0, "enter on the first row must not save")
	ck.Eq(secretFieldDescription, form.focus, "enter moves to the next row")

	form.focus = secretFieldFields
	form.syncFocus()
	delivered(t, c, c.handleSecretFormKey(tea.KeyPressMsg{Code: tea.KeyEnter}))
	ck.Len(f.puts, 1, "enter on the last row saves")
}

// The fields row shows each pair's scrub state in words, live.
func TestSecretsPaneFormShowsScrubStatePerField(t *testing.T) {
	c := secretsCockpit(t, &fakeSecrets{})
	openSecrets(t, c)
	c.handleSecretsKey(tea.KeyPressMsg{Code: 'a', Text: "a"})
	c.secrets.form.inputs[secretFieldFields].SetValue("username=PGUSER!, password=PGPASSWORD")

	out := paneScreen(c)
	ck := assert.NewCollecting(t)
	ck.StrContains(out, "username → PGUSER: NOT scrubbed", "the ! pair")
	ck.StrContains(out, "password → PGPASSWORD: scrubbed", "the plain pair")
}

// ctrl+t in the value prompt flips the selected field's scrub flag through a
// definition write and leaves the prompt open; the value input sits on the
// selected field's row.
func TestSecretsPaneValuePromptTogglesScrubInline(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakeSecrets{rows: []*rafikiv1.SecretDefinition{{
		Name: "db", Source: "rafiki",
		Fields: []*rafikiv1.SecretField{
			{Key: "username", Env: "PGUSER"},
			{Key: "password", Env: "PGPASSWORD"},
		},
	}}}
	c := secretsCockpit(t, f)
	openSecrets(t, c)
	c.handleSecretsKey(tea.KeyPressMsg{Code: 'v', Text: "v"})
	ck.StrContains(paneScreen(c), "scrubbed", "the state is named")

	typeText(c, "x")
	_, cmd := c.Update(ctrlKey('t'))
	delivered(t, c, cmd)

	ck.Require().Len(f.puts, 1, "one definition write")
	ck.True(f.puts[0].GetFields()[0].GetNoScrub(), "the selected field flipped to not scrubbed")
	ck.False(f.puts[0].GetFields()[1].GetNoScrub(), "the other field is untouched")
	ck.NotNil(c.secrets.value, "the prompt stays open after a toggle")
	ck.Eq("", c.secrets.value.input.Value(), "a half-typed value does not survive a toggle")

	for _, line := range strings.Split(paneScreen(c), "\n") {
		if strings.Contains(line, "username") && strings.Contains(line, "▌") {
			return
		}
	}
	ck.Fail("the selected field's row carries the focus marker")
}

// A field declared not scrubbed is a username: the typed text is visible. A
// scrubbed field stays masked, and flipping the flag changes which.
func TestSecretsPaneValueIsVisibleOnlyWhenNotScrubbed(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := &fakeSecrets{rows: []*rafikiv1.SecretDefinition{{
		Name: "db", Source: "rafiki",
		Fields: []*rafikiv1.SecretField{
			{Key: "username", Env: "PGUSER", NoScrub: true},
			{Key: "password", Env: "PGPASSWORD"},
		},
	}}}
	c := secretsCockpit(t, f)
	openSecrets(t, c)
	c.handleSecretsKey(tea.KeyPressMsg{Code: 'v', Text: "v"})

	typeText(c, "readonly")
	ck.StrContains(paneScreen(c), "readonly", "a not-scrubbed value is shown while typed")

	c.Update(tea.KeyPressMsg{Code: tea.KeyDown})
	ck.StrContains(paneScreen(c), "********", "a scrubbed field is masked")
	ck.NotStrContains(paneScreen(c), "readonly", "moving to a scrubbed field hides the text")
}
