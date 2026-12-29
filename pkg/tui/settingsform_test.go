// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"context"
	"errors"
	"sync"
	"testing"

	tea "charm.land/bubbletea/v2"
	"connectrpc.com/connect"
	"github.com/charmbracelet/x/ansi"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	rafikiv1connect "go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/tui/rail"

	"github.com/multigres/testkit/assert"
)

// settingsClient is the ControlClient the settings modal reaches: ListExecutors
// for the name map, SetSettings for rows 1-3 and SetRouting for row 4. Every
// call is recorded so the tests can pin which RPC ran and in what order.
type settingsClient struct {
	rafikiv1connect.ControlClient

	mu           sync.Mutex
	calls        []string
	listKinds    []string
	listRows     []*rafikiv1.ExecutorRow
	listErr      error
	settingsReq  []*rafikiv1.SetSettingsRequest
	settingsRes  *rafikiv1.SetSettingsResponse
	settingsErr  error
	routing      []string
	routingErr   error
	providerKeys map[string]string
	lastResponse *rafikiv1.SetSettingsResponse
}

// GetChild answers the provider-key selection the settings form opens with.
// It is not recorded in calls, so the existing RPC-order assertions still name
// only the executor listing and the write.
func (f *settingsClient) GetChild(_ context.Context, req *connect.Request[rafikiv1.GetChildRequest]) (*connect.Response[rafikiv1.GetChildResponse], error) {
	f.mu.Lock()
	keys := f.providerKeys
	f.mu.Unlock()
	sum := &rafikiv1.ChildSummary{ChildId: req.Msg.GetChildId(), Labels: map[string]string{}}
	if keys != nil {
		out := make(map[string]string, len(keys))
		for provider, name := range keys {
			out[provider] = name
		}
		sum.ProviderKeys = &rafikiv1.ProviderKeys{Keys: out}
	}
	return connect.NewResponse(&rafikiv1.GetChildResponse{Child: sum}), nil
}

func (f *settingsClient) record(ev string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, ev)
}

func (f *settingsClient) ListExecutors(_ context.Context, req *connect.Request[rafikiv1.ListExecutorsRequest]) (*connect.Response[rafikiv1.ListExecutorsResponse], error) {
	f.mu.Lock()
	f.listKinds = append(f.listKinds, req.Msg.GetKind())
	err := f.listErr
	rows := f.listRows
	f.mu.Unlock()
	f.record("list")
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&rafikiv1.ListExecutorsResponse{Rows: rows}), nil
}

func (f *settingsClient) SetSettings(_ context.Context, req *connect.Request[rafikiv1.SetSettingsRequest]) (*connect.Response[rafikiv1.SetSettingsResponse], error) {
	f.mu.Lock()
	f.settingsReq = append(f.settingsReq, req.Msg)
	err := f.settingsErr
	res := f.settingsRes
	f.mu.Unlock()
	f.record("settings")
	if err != nil {
		return nil, err
	}
	if res != nil {
		f.mu.Lock()
		f.lastResponse = res
		f.mu.Unlock()
		return connect.NewResponse(res), nil
	}
	out := &rafikiv1.SetSettingsResponse{ChildId: req.Msg.GetChildId()}
	if req.Msg.Executors != nil {
		out.Executors = &rafikiv1.StringList{Items: append([]string{}, req.Msg.Executors.GetItems()...)}
	}
	if req.Msg.Secrets != nil {
		out.Secrets = &rafikiv1.StringList{Items: append([]string{}, req.Msg.Secrets.GetItems()...)}
	}
	if req.Msg.Notify != nil {
		n := req.Msg.GetNotify()
		out.Notify = &n
	}
	if req.Msg.ContextWarning != nil {
		cw := req.Msg.GetContextWarning()
		out.ContextWarning = &cw
	}
	if req.Msg.ProviderKeys != nil {
		keys := make(map[string]string, len(req.Msg.ProviderKeys.GetKeys()))
		for provider, name := range req.Msg.ProviderKeys.GetKeys() {
			keys[provider] = name
		}
		out.ProviderKeys = &rafikiv1.ProviderKeys{Keys: keys}
	}
	if req.Msg.ClaudeMcpServers != nil {
		out.ClaudeMcpServers = &rafikiv1.StringList{Items: append([]string{}, req.Msg.ClaudeMcpServers.GetItems()...)}
	}
	if req.Msg.ClaudeTools != nil {
		out.ClaudeTools = &rafikiv1.StringList{Items: append([]string{}, req.Msg.ClaudeTools.GetItems()...)}
	}
	f.mu.Lock()
	f.lastResponse = out
	f.mu.Unlock()
	return connect.NewResponse(out), nil
}

func (f *settingsClient) SetRouting(_ context.Context, req *connect.Request[rafikiv1.SetRoutingRequest]) (*connect.Response[rafikiv1.SetRoutingResponse], error) {
	f.mu.Lock()
	f.routing = append(f.routing, req.Msg.GetDelta())
	err := f.routingErr
	f.mu.Unlock()
	f.record("routing")
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&rafikiv1.SetRoutingResponse{ChildId: req.Msg.GetChildId(), Routing: req.Msg.GetDelta()}), nil
}

func (f *settingsClient) callList() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string{}, f.calls...)
}

func (f *settingsClient) settingsRequests() []*rafikiv1.SetSettingsRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*rafikiv1.SetSettingsRequest{}, f.settingsReq...)
}

func (f *settingsClient) routingDeltas() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string{}, f.routing...)
}

func (f *settingsClient) setRoutingErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.routingErr = err
}

// settingsCockpit seeds one rail row with the given summary and focuses the
// rail on it, with the fake client installed.
func settingsCockpit(t *testing.T, client *settingsClient, s *rafikiv1.ChildSummary) *Cockpit {
	t.Helper()
	c := newTestCockpit("")
	if s == nil {
		s = &rafikiv1.ChildSummary{ChildId: "c_1", Name: "alpha", Status: "idle", Labels: map[string]string{}}
	}
	if s.ChildId == "" {
		s.ChildId = "c_1"
	}
	if s.Name == "" {
		s.Name = "alpha"
	}
	if s.Status == "" {
		s.Status = "idle"
	}
	if s.Labels == nil {
		s.Labels = map[string]string{}
	}
	c.rail.Seed([]*rafikiv1.ChildSummary{s})
	c.focus = focusRail
	c.selected = s.ChildId
	c.client = client
	if client != nil && client.providerKeys == nil && s.ProviderKeys != nil {
		keys := make(map[string]string, len(s.ProviderKeys.GetKeys()))
		for provider, name := range s.ProviderKeys.GetKeys() {
			keys[provider] = name
		}
		client.providerKeys = keys
	}
	return c
}

func settingsSummary(executors []string, known bool, secrets []string, notify, routing string) *rafikiv1.ChildSummary {
	s := &rafikiv1.ChildSummary{
		ChildId:   "c_1",
		Name:      "alpha",
		Status:    "idle",
		Labels:    map[string]string{},
		SecretSet: secrets,
		Notify:    notify,
		Routing:   routing,
	}
	if known {
		s.ExecutorSet = &rafikiv1.StringList{Items: append([]string{}, executors...)}
	}
	return s
}

func settingsFormFor(node rail.Node, names map[string]string) *settingsForm {
	return newSettingsForm("c_1", "alpha", node, names, nil)
}

func settingsFormForWithKeys(node rail.Node, names map[string]string, keys map[string]string) *settingsForm {
	return newSettingsForm("c_1", "alpha", node, names, keys)
}

// A real `e` key press on the rail yields the open form once the
// settingsOpenMsg comes back.
func TestSettingsKeyOpensFormThroughHandleKey(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &settingsClient{listRows: []*rafikiv1.ExecutorRow{
		{Id: "ex_1", Machine: "box-a"},
	}}
	c := settingsCockpit(t, client, settingsSummary([]string{"ex_1"}, true, nil, "", ""))

	_, cmd := c.handleKey(keyMsg("e"))
	ck.Require().NotNil(cmd, "e on the rail returned no command")
	c.Update(cmd())
	ck.Require().NotNil(c.settingsForm, "e did not open the settings form")
	ck.Eq("c_1", c.settingsForm.childID, "childID")
	ck.Eq("alpha", c.settingsForm.childName, "childName")
	ck.EqDeep([]string{""}, client.listKinds, "ListExecutors kind")
}

// The form opens prefilled from the stored settings.
func TestSettingsFormOpensPrefilled(t *testing.T) {
	ck := assert.NewCollecting(t)
	node := rail.Node{
		ChildID: "c_1", Name: "alpha",
		ExecutorSet: []string{"ex_1", "ex_2"}, ExecutorSetKnown: true,
		SecretSet: []string{"github", "aws-*"},
		Notify:    "result",
		Routing:   "sort=price",
	}
	f := settingsFormFor(node, map[string]string{"ex_1": "box-a", "ex_2": "box-b"})
	ck.Eq("box-a, box-b", f.executors.Value(), "executors prefill")
	ck.Eq("github, aws-*", f.secrets.Value(), "secrets prefill")
	ck.Eq("result", f.notify.Value(), "notify prefill")
	ck.Eq("default", f.contextWarning.Value(), "context warning prefill")
	ck.Eq("", f.routing.Value(), "routing prefill")
	ck.Eq("sort=price", f.currentRouting, "current routing hint")
	view := ansi.Strip(f.view(80, 24))
	ck.StrContains(view, "Settings for alpha", "title")
	ck.StrContains(view, "sort=price", "routing hint")
	ck.StrContains(view, "blank = unchanged, none = clear", "secrets hint")
	ck.StrContains(view, "context warning: default = adaptive", "context warning hint")

	empty := rail.Node{ExecutorSetKnown: true}
	f2 := settingsFormFor(empty, nil)
	ck.Eq("none", f2.secrets.Value(), "empty secret set renders none")
	ck.Eq("all", f2.notify.Value(), "empty notify renders all")
	ck.Eq("default", f2.contextWarning.Value(), "empty context warning renders default")
	ck.StrContains(ansi.Strip(f2.view(80, 24)), "(none)", "empty routing hint")
}

// Executor ids map through the listed names for display and back to ids for
// parsing; unknown entries pass through verbatim and a missing name falls back
// to the id.
func TestSettingsFormExecutorNamesResolveFromIDs(t *testing.T) {
	ck := assert.NewCollecting(t)
	node := rail.Node{
		ExecutorSet: []string{"ex_1", "ex_2"}, ExecutorSetKnown: true,
	}
	names := map[string]string{"ex_1": "box-a", "ex_2": "box-b"}
	f := settingsFormFor(node, names)
	ck.Eq("box-a, box-b", f.executors.Value(), "ids resolve to machine names")

	f.executors.SetValue("box-b, box-a")
	change, problem := f.params()
	ck.Eq("", problem, "problem")
	ck.Require().NotNil(change.executors, "executors change is nil")
	ck.EqDeep([]string{"ex_2", "ex_1"}, *change.executors, "names map back to ids in order")

	f.executors.SetValue("box-a, ex_9")
	change, problem = f.params()
	ck.Eq("", problem, "problem")
	ck.Require().NotNil(change.executors, "executors change is nil")
	ck.EqDeep([]string{"ex_1", "ex_9"}, *change.executors, "unknown entries pass through verbatim")

	partial := settingsFormFor(rail.Node{ExecutorSet: []string{"ex_1", "ex_3"}, ExecutorSetKnown: true}, names)
	ck.Eq("box-a, ex_3", partial.executors.Value(), "missing name falls back to the id")
}

// A legacy selector row has no stored id list: the row opens empty with the
// placeholder, and typing a list replaces it.
func TestSettingsFormLegacySelectorRowOpensEmptyWithPlaceholder(t *testing.T) {
	ck := assert.NewCollecting(t)
	node := rail.Node{ChildID: "c_1", ExecutorSetKnown: false}
	f := settingsFormFor(node, map[string]string{"ex_1": "box-a"})
	ck.Eq("", f.executors.Value(), "legacy row opens empty")
	ck.StrContains(f.executors.Placeholder, "legacy selector set: type a list to replace it", "placeholder")
	ck.StrContains(ansi.Strip(f.view(80, 24)), "(legacy selector set: type a list to replace it)", "rendered placeholder")
	ck.StrContains(ansi.Strip(f.view(80, 24)), "(adds or overrides: e.g. prefer=fireworks)", "routing placeholder")

	f.executors.SetValue("box-a")
	change, problem := f.params()
	ck.Eq("", problem, "problem")
	ck.Require().NotNil(change.executors, "typing a list on a legacy row must send executors")
	ck.EqDeep([]string{"ex_1"}, *change.executors, "typed name resolves to an id")
}

// Each row is compared against what the form opened with, so an untouched row
// is omitted from the change.
func TestSettingsFormSendsOnlyChangedRows(t *testing.T) {
	ck := assert.NewCollecting(t)
	node := rail.Node{
		ExecutorSet: []string{"ex_1"}, ExecutorSetKnown: true,
		SecretSet: []string{"github"}, Notify: "all",
	}
	names := map[string]string{"ex_1": "box-a", "ex_2": "box-b"}

	unchanged, problem := settingsFormFor(node, names).params()
	ck.Eq("", problem, "problem")
	ck.Nil(unchanged.executors, "unchanged executors")
	ck.Nil(unchanged.secrets, "unchanged secrets")
	ck.Nil(unchanged.notify, "unchanged notify")
	ck.Eq("", unchanged.routing, "unchanged routing")

	onlySecrets := settingsFormFor(node, names)
	onlySecrets.secrets.SetValue("github, aws-*")
	change, problem := onlySecrets.params()
	ck.Eq("", problem, "problem")
	ck.Nil(change.executors, "executors must be omitted")
	ck.Require().NotNil(change.secrets, "secrets change is nil")
	ck.EqDeep([]string{"github", "aws-*"}, *change.secrets, "secrets")
	ck.Nil(change.notify, "notify must be omitted")

	onlyExecutors := settingsFormFor(node, names)
	onlyExecutors.executors.SetValue("box-b")
	change, problem = onlyExecutors.params()
	ck.Eq("", problem, "problem")
	ck.Require().NotNil(change.executors, "executors change is nil")
	ck.EqDeep([]string{"ex_2"}, *change.executors, "executors")
	ck.Nil(change.secrets, "secrets must be omitted")
	ck.Nil(change.notify, "notify must be omitted")

	onlyNotify := settingsFormFor(node, names)
	onlyNotify.notify.SetValue("result")
	change, problem = onlyNotify.params()
	ck.Eq("", problem, "problem")
	ck.Nil(change.executors, "executors must be omitted")
	ck.Nil(change.secrets, "secrets must be omitted")
	ck.Require().NotNil(change.notify, "notify change is nil")
	ck.Eq("result", *change.notify, "notify")
}

// An unchanged context warning row sends nothing, whether the child opened on
// the adaptive default or on a stored fraction.
func TestSettingsFormContextWarningUnchangedCarriesNothing(t *testing.T) {
	ck := assert.NewCollecting(t)
	adaptive := settingsFormFor(rail.Node{ExecutorSetKnown: true, Notify: "all"}, nil)
	ck.Eq("default", adaptive.contextWarning.Value(), "empty stored level opens as default")
	change, problem := adaptive.params()
	ck.Eq("", problem, "problem")
	ck.Nil(change.contextWarning, "unchanged default must be omitted")

	stored := settingsFormFor(rail.Node{ExecutorSetKnown: true, Notify: "all", ContextWarning: "0.6"}, nil)
	ck.Eq("0.6", stored.contextWarning.Value(), "stored fraction prefills the row")
	change, problem = stored.params()
	ck.Eq("", problem, "problem")
	ck.Nil(change.contextWarning, "unchanged fraction must be omitted")
}

// A changed context warning row is normalized and carried; "default" clears
// a stored fraction.
func TestSettingsFormContextWarningChangeIsCarried(t *testing.T) {
	ck := assert.NewCollecting(t)
	f := settingsFormFor(rail.Node{ExecutorSetKnown: true, Notify: "all"}, nil)
	f.contextWarning.SetValue("0.6")
	change, problem := f.params()
	ck.Eq("", problem, "problem")
	ck.Require().NotNil(change.contextWarning, "context warning change is nil")
	ck.Eq("0.6", *change.contextWarning, "context warning")
	ck.Nil(change.executors, "executors must be omitted")
	ck.Nil(change.notify, "notify must be omitted")

	clearing := settingsFormFor(rail.Node{ExecutorSetKnown: true, Notify: "all", ContextWarning: "0.6"}, nil)
	clearing.contextWarning.SetValue("default")
	change, problem = clearing.params()
	ck.Eq("", problem, "problem")
	ck.Require().NotNil(change.contextWarning, "clearing context warning is nil")
	ck.Eq("default", *change.contextWarning, "clearing sends default")
}

// An invalid context warning is refused locally, with no RPC and the form kept
// open with the error.
func TestSettingsFormContextWarningInvalidIsRefused(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &settingsClient{}
	c := settingsCockpit(t, client, settingsSummary([]string{"ex_1"}, true, nil, "all", ""))
	f := settingsFormFor(rail.Node{ExecutorSet: []string{"ex_1"}, ExecutorSetKnown: true, Notify: "all"}, nil)
	c.settingsForm = f
	for _, raw := range []string{"0", "0.2", "0.95", "abc", ""} {
		f.err = ""
		f.contextWarning.SetValue(raw)
		_, cmd := c.handleKey(keyMsg("enter"))
		ck.Nil(cmd, "enter on invalid context warning %q issued an RPC", raw)
		ck.Require().NotNil(c.settingsForm, "form closed on invalid %q", raw)
		ck.Eq(`context warning must be "default" or a number from 0.3 to 0.9`, f.err, "form error for %q", raw)
	}
	ck.Len(client.callList(), 0, "no RPC must be called")
}

// A blank secrets row is unchanged even when the child has stored patterns.
func TestSettingsFormBlankSecretsMeansUnchanged(t *testing.T) {
	ck := assert.NewCollecting(t)
	node := rail.Node{
		ExecutorSet: []string{"ex_1"}, ExecutorSetKnown: true,
		SecretSet: []string{"github", "aws-*"},
		Notify:    "all",
	}
	f := settingsFormFor(node, map[string]string{"ex_1": "box-a"})
	ck.Eq("github, aws-*", f.secrets.Value(), "prefill")
	f.secrets.SetValue("")
	change, problem := f.params()
	ck.Eq("", problem, "problem")
	ck.Nil(change.secrets, "blank secrets row must mean unchanged")
}

// "none" is the present empty set, distinct from the blank row that means
// unchanged.
func TestSettingsFormNoneClearsSecretsAsPresentEmpty(t *testing.T) {
	ck := assert.NewCollecting(t)
	node := rail.Node{
		ExecutorSet: []string{"ex_1"}, ExecutorSetKnown: true,
		SecretSet: []string{"github"},
		Notify:    "all",
	}
	f := settingsFormFor(node, map[string]string{"ex_1": "box-a"})
	f.secrets.SetValue("none")
	change, problem := f.params()
	ck.Eq("", problem, "problem")
	ck.Require().NotNil(change.secrets, "none must produce a present set")
	ck.Len(*change.secrets, 0, "none is the empty set")

	empty := settingsFormFor(rail.Node{ExecutorSetKnown: true}, nil)
	empty.secrets.SetValue("none")
	change, problem = empty.params()
	ck.Eq("", problem, "problem")
	ck.Nil(change.secrets, "none on an already-empty set is unchanged")
}

// "all" is valid only as the whole executor list.
func TestSettingsFormAllMustBeAlone(t *testing.T) {
	ck := assert.NewCollecting(t)
	node := rail.Node{
		ExecutorSet: []string{"ex_1"}, ExecutorSetKnown: true,
		Notify: "all",
	}
	f := settingsFormFor(node, map[string]string{"ex_1": "box-a"})
	f.executors.SetValue("all, box-a")
	change, problem := f.params()
	ck.Eq(`"all" cannot be combined with other names`, problem, "problem")
	ck.Nil(change.executors, "nothing may be sent on a local error")

	f.executors.SetValue("all")
	change, problem = f.params()
	ck.Eq("", problem, "problem")
	ck.Require().NotNil(change.executors, "all alone is a valid set")
	ck.EqDeep([]string{"all"}, *change.executors, "executors")
}

// An invalid notify value is refused locally, with no RPC and the form kept
// open with the error.
func TestSettingsFormRejectsBadNotifyLocally(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &settingsClient{}
	c := settingsCockpit(t, client, settingsSummary([]string{"ex_1"}, true, nil, "all", ""))
	f := settingsFormFor(rail.Node{ExecutorSet: []string{"ex_1"}, ExecutorSetKnown: true, Notify: "all"}, nil)
	c.settingsForm = f
	f.notify.SetValue("bogus")
	_, cmd := c.handleKey(keyMsg("enter"))
	ck.Nil(cmd, "enter on a bad notify issued an RPC")
	ck.Require().NotNil(c.settingsForm, "form closed on a local validation error")
	ck.Eq(`notify "bogus" is not one of "all", "result"`, f.err, "form error")
	ck.Len(client.callList(), 0, "no RPC must be called")
}

// A non-empty routing delta is validated locally and sent through SetRouting,
// not SetSettings.
func TestSettingsFormRoutingDeltaGoesThroughSetRouting(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &settingsClient{}
	c := settingsCockpit(t, client, settingsSummary([]string{"ex_1"}, true, nil, "all", "sort=price"))
	f := settingsFormFor(rail.Node{
		ExecutorSet: []string{"ex_1"}, ExecutorSetKnown: true,
		Notify: "all", Routing: "sort=price",
	}, nil)
	c.settingsForm = f

	f.routing.SetValue("sort=bogus")
	_, cmd := c.handleKey(keyMsg("enter"))
	ck.Nil(cmd, "an invalid routing delta issued an RPC")
	ck.NotEq("", f.err, "routing parse error")
	ck.StrContains(f.err, "routing", "routing parse error names the field")
	ck.Len(client.callList(), 0, "no RPC on an invalid routing delta")

	f.err = ""
	f.routing.SetValue("prefer=fireworks")
	_, cmd = c.handleKey(keyMsg("enter"))
	ck.Require().NotNil(cmd, "enter on a routing-only change returned no command")
	c.Update(cmd())
	ck.EqDeep([]string{"prefer=fireworks"}, client.routingDeltas(), "routing deltas")
	ck.Len(client.settingsRequests(), 0, "SetSettings must not run for a routing-only change")
	ck.Nil(c.settingsForm, "form stayed open after a successful routing update")
	ck.StrContains(c.notice, "settings updated for alpha", "notice")
}

// A bracketed paste reaches the focused row and not the prompt behind it.
func TestSettingsFormPasteReachesTheFocusedRow(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &settingsClient{}
	c := settingsCockpit(t, client, settingsSummary([]string{"ex_1"}, true, []string{"github"}, "all", ""))
	f := settingsFormFor(rail.Node{
		ExecutorSet: []string{"ex_1"}, ExecutorSetKnown: true,
		SecretSet: []string{"github"}, Notify: "all",
	}, nil)
	c.settingsForm = f
	f.secrets.SetValue("")

	c.handleKey(keyMsg("down"))
	ck.Require().Eq(settingsFieldSecrets, f.focus, "focus after one down")
	c.Update(tea.PasteMsg{Content: "aws-*"})

	ck.Eq("aws-*", f.secrets.Value(), "secrets row after paste")
	ck.Eq("ex_1", f.executors.Value(), "executors row must be untouched")
	ck.Eq("", c.ta.Value(), "paste leaked into the prompt box behind the modal")
}

// When settings land and routing fails, the rail takes the stored values, the
// form stays open with both outcomes named, and a retry sends only routing.
func TestSettingsPartialFailureKeepsFormAndReportsBoth(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &settingsClient{
		routingErr: errors.New("rpc error: code = InvalidArgument desc = bad routing"),
		settingsRes: &rafikiv1.SetSettingsResponse{
			ChildId:   "c_1",
			Executors: &rafikiv1.StringList{Items: []string{"ex_2"}},
		},
	}
	c := settingsCockpit(t, client, settingsSummary([]string{"ex_1"}, true, nil, "all", "sort=price"))
	names := map[string]string{"ex_1": "box-a", "ex_2": "box-b"}
	f := settingsFormFor(rail.Node{
		ExecutorSet: []string{"ex_1"}, ExecutorSetKnown: true,
		Notify: "all", Routing: "sort=price",
	}, names)
	c.settingsForm = f
	f.executors.SetValue("box-b")
	f.routing.SetValue("prefer=fireworks")

	_, cmd := c.handleKey(keyMsg("enter"))
	ck.Require().NotNil(cmd, "submit returned no command")
	c.Update(cmd())

	ck.Eq(f, c.settingsForm, "form must stay open after a partial failure")
	ck.False(f.busy, "busy must clear so the operator can retry")
	ck.StrContains(f.err, "bad routing", "form error")
	node, ok := c.rail.Get("c_1")
	ck.Require().True(ok, "c_1 missing from rail")
	ck.True(node.ExecutorSetKnown, "ExecutorSetKnown after a landed settings write")
	ck.EqDeep([]string{"ex_2"}, node.ExecutorSet, "rail must take the response's stored executors")
	ck.True(c.noticeAlert, "a partial failure is an alert")
	ck.StrContains(c.notice, "settings for alpha", "alert names the agent")
	ck.StrContains(c.notice, "executors/secrets/notify/context warning/provider keys applied", "alert names what landed")
	ck.StrContains(c.notice, "routing failed", "alert names what failed")
	ck.StrContains(c.notice, "bad routing", "alert carries the failure text")
	ck.EqDeep([]string{"settings", "routing"}, client.callList(), "first submit calls")

	// Retry: the landed executors are now the form's original, so only the
	// failed routing delta is resent.
	client.setRoutingErr(nil)
	_, cmd = c.handleKey(keyMsg("enter"))
	ck.Require().NotNil(cmd, "retry returned no command")
	c.Update(cmd())

	ck.Len(client.settingsRequests(), 1, "retry must not resend SetSettings")
	ck.EqDeep([]string{"prefer=fireworks", "prefer=fireworks"}, client.routingDeltas(), "routing deltas")
	ck.Nil(c.settingsForm, "form must close after the retry lands")
	ck.StrContains(c.notice, "settings updated for alpha", "notice")
}

// A failed SetSettings skips SetRouting and says so.
func TestSettingsFailureSkipsRouting(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &settingsClient{
		settingsErr: errors.New("rpc error: code = InvalidArgument desc = bad executors"),
	}
	c := settingsCockpit(t, client, settingsSummary([]string{"ex_1"}, true, nil, "all", ""))
	f := settingsFormFor(rail.Node{
		ExecutorSet: []string{"ex_1"}, ExecutorSetKnown: true, Notify: "all",
	}, map[string]string{"ex_1": "box-a", "ex_2": "box-b"})
	c.settingsForm = f
	f.executors.SetValue("box-b")
	f.routing.SetValue("prefer=fireworks")

	_, cmd := c.handleKey(keyMsg("enter"))
	ck.Require().NotNil(cmd, "submit returned no command")
	c.Update(cmd())

	ck.EqDeep([]string{"settings"}, client.callList(), "routing must not run after SetSettings failed")
	ck.Len(client.routingDeltas(), 0, "no routing delta may be sent")
	ck.Eq(f, c.settingsForm, "form must stay open")
	ck.False(f.busy, "busy must clear")
	ck.StrContains(f.err, "bad executors", "form error")
	ck.StrContains(c.notice, "executors/secrets/notify/context warning/provider keys failed", "alert names the failing RPC")
	ck.StrContains(c.notice, "routing skipped", "alert says routing was skipped")
	node, _ := c.rail.Get("c_1")
	ck.EqDeep([]string{"ex_1"}, node.ExecutorSet, "rail must not be patched after a failed write")
}

// Full success patches the rail from the RESPONSE's stored values and closes
// the form with a notice.
func TestSettingsFullSuccessClosesFormAndPatchesRail(t *testing.T) {
	ck := assert.NewCollecting(t)
	notify := "result"
	contextWarning := "0.7"
	client := &settingsClient{
		listRows: []*rafikiv1.ExecutorRow{
			{Id: "ex_1", Machine: "box-a"},
			{Id: "ex_2", Machine: "box-b"},
		},
		settingsRes: &rafikiv1.SetSettingsResponse{
			ChildId:        "c_1",
			Executors:      &rafikiv1.StringList{Items: []string{"ex_landed"}},
			Secrets:        &rafikiv1.StringList{Items: []string{"aws-*"}},
			Notify:         &notify,
			ContextWarning: &contextWarning,
		},
	}
	c := settingsCockpit(t, client, settingsSummary([]string{"ex_1"}, true, []string{"github"}, "all", "sort=price"))

	_, cmd := c.handleKey(keyMsg("e"))
	ck.Require().NotNil(cmd, "e returned no command")
	c.Update(cmd())
	ck.Require().NotNil(c.settingsForm, "settings form did not open")
	f := c.settingsForm
	f.executors.SetValue("box-b")
	f.secrets.SetValue("none")
	f.notify.SetValue("result")
	f.contextWarning.SetValue("0.6")
	f.routing.SetValue("prefer=fireworks")

	_, cmd = c.handleKey(keyMsg("enter"))
	ck.Require().NotNil(cmd, "enter returned no command")
	c.Update(cmd())

	ck.EqDeep([]string{"list", "settings", "routing"}, client.callList(), "RPC order")
	ck.Len(client.settingsRequests(), 1, "SetSettings calls")
	req := client.settingsRequests()[0]
	ck.EqDeep([]string{"ex_2"}, req.GetExecutors().GetItems(), "request executors are ids")
	ck.Len(req.GetSecrets().GetItems(), 0, "request secrets is the present empty set")
	ck.Eq("result", req.GetNotify(), "request notify")
	ck.Require().NotNil(req.ContextWarning, "request context_warning")
	ck.Eq("0.6", req.GetContextWarning(), "request context_warning")
	ck.EqDeep([]string{"prefer=fireworks"}, client.routingDeltas(), "routing deltas")

	node, ok := c.rail.Get("c_1")
	ck.Require().True(ok, "c_1 missing from rail")
	ck.True(node.ExecutorSetKnown, "ExecutorSetKnown")
	ck.EqDeep([]string{"ex_landed"}, node.ExecutorSet, "rail must take the response's stored executors, not the request's")
	ck.EqDeep([]string{"aws-*"}, node.SecretSet, "rail must take the response's stored secrets")
	ck.Eq("result", node.Notify, "rail must take the response's stored notify")
	ck.Eq("0.7", node.ContextWarning, "rail must take the response's stored context warning, not the request's")
	ck.Nil(c.settingsForm, "form must close on full success")
	ck.StrContains(c.notice, "settings updated for alpha", "notice")
}

// Esc and ^C cancel without sending anything.
func TestSettingsEscClosesWithoutSending(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &settingsClient{}
	c := settingsCockpit(t, client, settingsSummary([]string{"ex_1"}, true, nil, "all", ""))

	c.settingsForm = settingsFormFor(rail.Node{ExecutorSet: []string{"ex_1"}, ExecutorSetKnown: true, Notify: "all"}, nil)
	c.settingsForm.executors.SetValue("ex_2")
	_, cmd := c.handleKey(keyMsg("esc"))
	ck.Nil(cmd, "esc returned a command")
	ck.Nil(c.settingsForm, "esc must close the settings form")

	c.settingsForm = settingsFormFor(rail.Node{ExecutorSet: []string{"ex_1"}, ExecutorSetKnown: true, Notify: "all"}, nil)
	c.settingsForm.executors.SetValue("ex_2")
	_, cmd = c.handleKey(tea.KeyPressMsg{Code: 'c', Mod: tea.ModCtrl})
	ck.Nil(cmd, "ctrl+c returned a command")
	ck.Nil(c.settingsForm, "ctrl+c must close the settings form")
	ck.Len(client.callList(), 0, "cancelling must send nothing")
}

// A native subagent row has no settings of its own: `e` only notices.
func TestSettingsOnNativeRowOnlyNotices(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &settingsClient{}
	s := settingsSummary(nil, false, nil, "", "")
	s.Labels[rail.NativeSubagentLabel] = "1"
	c := settingsCockpit(t, client, s)

	_, cmd := c.handleKey(keyMsg("e"))
	ck.Nil(cmd, "a native row must not start a settings fetch")
	ck.Nil(c.settingsForm, "a native row must not open a settings form")
	ck.Eq("settings belong to the parent agent", c.notice, "notice")
	ck.Len(client.callList(), 0, "no RPC on a native row")
}

// Unchanged rows close with a notice and no RPC.
func TestSettingsFormUnchangedClosesWithoutRPC(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &settingsClient{}
	c := settingsCockpit(t, client, settingsSummary([]string{"ex_1"}, true, nil, "all", ""))
	c.settingsForm = settingsFormFor(rail.Node{
		ExecutorSet: []string{"ex_1"}, ExecutorSetKnown: true, Notify: "all",
	}, nil)

	_, cmd := c.handleKey(keyMsg("enter"))
	ck.Nil(cmd, "an unchanged form issued an RPC")
	ck.Nil(c.settingsForm, "an unchanged form must close")
	ck.Eq("no settings change for alpha", c.notice, "notice")
	ck.Len(client.callList(), 0, "no RPC on an unchanged form")
}

// Tab completes the segment under the cursor: executor names on row 1 and the
// owner's secret definitions on row 2, driven through the real key path.
func TestSettingsFormTabCompletesExecutorAndSecretRows(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &settingsClient{}
	c := settingsCockpit(t, client, settingsSummary([]string{"ex_1"}, true, nil, "all", ""))
	c.secretDefs = []*rafikiv1.SecretDefinition{{Name: "github"}, {Name: "aws"}}
	f := settingsFormFor(rail.Node{
		ExecutorSet: []string{"ex_1"}, ExecutorSetKnown: true, Notify: "all",
	}, map[string]string{"ex_1": "box-a", "ex_2": "box-b"})
	c.settingsForm = f

	f.executors.SetValue("bo")
	_, cmd := c.handleKey(keyMsg("tab"))
	ck.Nil(cmd, "tab returned a command")
	ck.Eq("box-a", f.executors.Value(), "executor completion")

	c.handleKey(keyMsg("down"))
	ck.Require().Eq(settingsFieldSecrets, f.focus, "focus after down")
	f.secrets.SetValue("gi")
	c.handleKey(keyMsg("tab"))
	ck.Eq("github", f.secrets.Value(), "secret completion")
	ck.Len(client.callList(), 0, "tab completion must not issue an RPC")
}

// A ListExecutors failure still opens the form, with raw ids and the notice.
func TestSettingsListExecutorsErrorStillOpensFormWithIDs(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &settingsClient{listErr: errors.New("rpc error: code = Unavailable desc = nope")}
	c := settingsCockpit(t, client, settingsSummary([]string{"ex_1"}, true, nil, "all", ""))

	_, cmd := c.handleKey(keyMsg("e"))
	ck.Require().NotNil(cmd, "e returned no command")
	c.Update(cmd())

	ck.Require().NotNil(c.settingsForm, "form must still open when ListExecutors fails")
	ck.Eq("ex_1", c.settingsForm.executors.Value(), "unresolved ids are shown raw")
	ck.Eq("could not list executors; showing ids", c.notice, "notice")
}

// The new rail key has a line on the ^G help page.
func TestSettingsHelpEntryNamesTheSettingsKey(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestCockpit("c_1")
	c.Update(tea.WindowSizeMsg{Width: 120, Height: 200})
	c.Update(tea.KeyPressMsg{Code: 'g', Mod: tea.ModCtrl})
	help := ansi.Strip(c.View().Content)
	ck.StrContains(help, "Edit the agent's executors, secrets, notify", "help entry")
	ck.StrContains(help, "policy and routing.", "help entry continuation")
}

// The modal leaves ctrl+a and ctrl+e to the textinput.
func TestSettingsFormLeavesCtrlAAndCtrlEToTheInput(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &settingsClient{}
	c := settingsCockpit(t, client, settingsSummary([]string{"ex_1"}, true, nil, "all", ""))
	f := settingsFormFor(rail.Node{ExecutorSet: []string{"ex_1"}, ExecutorSetKnown: true, Notify: "all"}, nil)
	c.settingsForm = f
	f.executors.SetValue("abc")
	f.executors.CursorEnd()

	c.handleKey(tea.KeyPressMsg{Code: 'a', Mod: tea.ModCtrl})
	c.handleKey(keyMsg("X"))
	ck.Eq("Xabc", f.executors.Value(), "ctrl+a must reach line-start")

	c.handleKey(tea.KeyPressMsg{Code: 'e', Mod: tea.ModCtrl})
	c.handleKey(keyMsg("!"))
	ck.Eq("Xabc!", f.executors.Value(), "ctrl+e must reach line-end")
}

// The provider keys row preopens with the stored selection, sends only the
// providers whose value changed, and keeps a blank row unchanged.
func TestSettingsFormProviderKeysRow(t *testing.T) {
	ck := assert.NewCollecting(t)
	node := rail.Node{ExecutorSetKnown: true, Notify: "all"}
	f := settingsFormForWithKeys(node, nil, map[string]string{"openrouter": "acme", "anthropic": "work"})
	ck.Eq("anthropic/work, openrouter/acme", f.providerKeys.Value(), "provider keys prefill")
	ck.StrContains(ansi.Strip(f.view(100, 30)), "provider keys", "row label")

	// Unchanged row: no provider keys change.
	change, problem := f.params()
	ck.Eq("", problem, "problem")
	ck.Nil(change.providerKeys, "an unchanged row must not send provider keys")

	// Changing one provider sends only that provider: SetSettings merges.
	f.providerKeys.SetValue("anthropic/work, openrouter/personal")
	change, problem = f.params()
	ck.Eq("", problem, "problem")
	ck.Require().NotNil(change.providerKeys, "changed provider keys")
	ck.EqDiff(map[string]string{"openrouter": "personal"}, *change.providerKeys, "changed providers")

	// Adding a provider sends the new entry.
	f.providerKeys.SetValue("openrouter/acme, anthropic/work, openai/central")
	change, problem = f.params()
	ck.Eq("", problem, "problem")
	ck.Require().NotNil(change.providerKeys, "added provider key")
	ck.EqDiff(map[string]string{"openai": "central"}, *change.providerKeys, "added provider")

	// Bad refs and duplicates are refused in the form.
	f.providerKeys.SetValue("openrouter")
	_, problem = f.params()
	ck.StrContains(problem, "expected <provider>/<name>", "bare ref refused")
	f.providerKeys.SetValue("openrouter/acme, openrouter/work")
	_, problem = f.params()
	ck.StrContains(problem, "listed twice", "duplicate provider refused")
}

// A provider keys change rides SetSettings and its response updates the
// form's original selection so a retry does not resend it.
func TestSettingsProviderKeysReachTheRequestAndResult(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &settingsClient{
		listRows:     []*rafikiv1.ExecutorRow{{Id: "ex_1", Machine: "box-a"}},
		providerKeys: map[string]string{"openrouter": "acme"},
	}
	c := settingsCockpit(t, client, settingsSummary([]string{"ex_1"}, true, nil, "all", ""))
	_, cmd := c.handleKey(keyMsg("e"))
	ck.Require().NotNil(cmd, "e command")
	c.Update(cmd())
	ck.Require().NotNil(c.settingsForm, "form")
	ck.Eq("openrouter/acme", c.settingsForm.providerKeys.Value(), "prefilled from the child summary")
	c.settingsForm.providerKeys.SetValue("openrouter/personal")

	_, cmd = c.handleKey(keyMsg("enter"))
	ck.Require().NotNil(cmd, "enter command")
	c.Update(cmd())

	reqs := client.settingsRequests()
	ck.Require().Len(reqs, 1, "SetSettings request")
	ck.Require().NotNil(reqs[0].ProviderKeys, "provider keys on the request")
	ck.EqDiff(map[string]string{"openrouter": "personal"}, reqs[0].ProviderKeys.GetKeys(), "provider keys")
	ck.Nil(c.settingsForm, "form closed")
	ck.Require().NotNil(client.lastResponse, "response")
	ck.EqDiff(map[string]string{"openrouter": "personal"}, client.lastResponse.GetProviderKeys().GetKeys(), "response echoed provider keys")
}

// The provider keys row is drawn and is a real focus stop: typing reaches its
// input rather than the executors row.
func TestSettingsFormProviderKeysRowIsRenderedAndFocused(t *testing.T) {
	ck := assert.NewCollecting(t)
	client := &settingsClient{}
	c := settingsCockpit(t, client, settingsSummary([]string{"ex_1"}, true, nil, "all", ""))
	f := settingsFormForWithKeys(rail.Node{
		ExecutorSet: []string{"ex_1"}, ExecutorSetKnown: true, Notify: "all",
	}, map[string]string{"ex_1": "box-a"}, nil)
	c.settingsForm = f

	out := ansi.Strip(f.view(100, 30))
	ck.StrContains(out, "provider keys", "the provider keys row is drawn")

	for f.focus != settingsFieldProviderKeys {
		f.moveFocus(+1)
	}
	ck.Eq(settingsFieldProviderKeys, f.focus, "the focus ring reaches provider keys")
	before := f.executors.Value()
	c.handleKey(keyMsg("a"))
	ck.Eq("a", f.providerKeys.Value(), "typing lands in the provider keys row")
	ck.Eq(before, f.executors.Value(), "the executors row is untouched")

	f.providerKeys.SetValue("")
	ck.StrContains(ansi.Strip(f.view(100, 30)), "(your default)", "the row draws its placeholder")
}
