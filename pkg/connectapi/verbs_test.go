// SPDX-License-Identifier: Apache-2.0

package connectapi_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

	"go.graveland.dev/rafiki/pkg/connectapi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/rpcreason"

	"github.com/multigres/testkit/assert"
)

// namedChildScope is a ChildScope whose ChildID is fixed and non-empty -- the
// shape Spawn's operator-only-field guard must refuse against, distinct from
// emptyChildScope (childscope_test.go), which pins the separate empty-id
// refusal that runs AFTER this one in the handler.
type namedChildScope struct{}

func (namedChildScope) ChildID() string                                { return "c_caller" }
func (namedChildScope) Authorize(string) error                         { return nil }
func (namedChildScope) AuthorizeRead(string) error                     { return nil }
func (namedChildScope) Subtree([]string) []protocol.ChildSummary       { return nil }
func (namedChildScope) OwnedChildren([]string) []protocol.ChildSummary { return nil }
func (namedChildScope) ConversationInScope(string) bool                { return false }

func childScopedServer(f connectapi.ChildLifecycle) *connectapi.Server {
	s := connectapi.NewServer(nil)
	s.SetChildScopeSource(func(context.Context) connectapi.ChildScope { return namedChildScope{} })
	s.SetChildLifecycle(f)
	return s
}

// setOperatorOnlyField sets req's field number n to a representative non-zero
// value of its declared kind, so the caller doesn't need a type switch per
// field name.
func setOperatorOnlyField(t *testing.T, req *rafikiv1.SpawnRequest, fd protoreflect.FieldDescriptor) {
	t.Helper()
	m := req.ProtoReflect()
	switch {
	case fd.IsMap():
		mp := m.Mutable(fd).Map()
		mp.Set(protoreflect.ValueOfString("k").MapKey(), protoreflect.ValueOfString("v"))
	case fd.IsList():
		m.Mutable(fd).List().Append(protoreflect.ValueOfString("v"))
	case fd.Kind() == protoreflect.BoolKind:
		m.Set(fd, protoreflect.ValueOfBool(true))
	case fd.Kind() == protoreflect.StringKind:
		m.Set(fd, protoreflect.ValueOfString("x"))
	case fd.Kind() == protoreflect.MessageKind:
		m.Set(fd, m.NewField(fd))
	default:
		t.Fatalf("field %s: unsupported kind %v for this test", fd.Name(), fd.Kind())
	}
}

// operatorOnlyFieldMin and operatorOnlyFieldMax record today's OPERATOR-ONLY
// SpawnRequest range (control.proto fields 15-29: config_dir through
// passthrough_auth). Production (verbs.go's firstOperatorOnlySet) no longer
// consults a range -- it fails closed on anything outside
// childAllowedSpawnFields -- so these constants live here, not in verbs.go,
// purely to give TestSpawnRequestFieldsAreClassified something explicit to
// check every field number against.
const (
	operatorOnlyFieldMin protoreflect.FieldNumber = 15
	operatorOnlyFieldMax protoreflect.FieldNumber = 29
)

// Fields outside the original operator-only range are classified explicitly.
func isOperatorOnlyField(n protoreflect.FieldNumber) bool {
	return (n >= operatorOnlyFieldMin && n <= operatorOnlyFieldMax) || n == 41 || n == 42 || n == 43 // carry_schedules_from, adopt_children_from, provider_keys
}

// childAllowedFieldNumbers mirrors verbs.go's childAllowedSpawnFields (fields
// 1-14, 30-40 and 44: cwd through script, the three budget fields,
// skip_derived_index, sandbox, the two fork fields, notify, home_executor,
// workspace_tools, executors, secrets, preset_kind_override, pins and
// mcp_servers). It is kept as its own copy, not an import of the
// unexported production set, because this file is package connectapi_test --
// and duplicating it here is the point: TestSpawnRequestFieldsAreClassified
// fails the moment a field number exists that this list and
// operatorOnlyFieldMin/Max don't between them cover, forcing a conscious
// classification decision on both sides.
var childAllowedFieldNumbers = map[protoreflect.FieldNumber]bool{
	1: true, 2: true, 3: true, 4: true, 5: true, 6: true, 7: true,
	8: true, 9: true, 10: true, 11: true, 12: true, 13: true, 14: true,
	30: true,
	31: true,
	32: true,
	33: true,
	34: true,
	35: true,
	36: true,
	37: true,
	38: true,
	39: true,
	40: true,
	44: true,
}

// TestSpawnRefusesEveryOperatorOnlyFieldToAChildCaller walks SpawnRequest's
// operator-only classification by descriptor number, so a new classified
// field is exercised automatically -- the same
// property the production guard (firstOperatorOnlySet in verbs.go) claims for
// itself. Each subtest sets exactly ONE field on an otherwise-empty request
// and drives it through a childScoped Spawn call: the security boundary must
// refuse every one of them with PermissionDenied, naming the field, and the
// lifecycle must never be reached. exercised is counted and must be nonzero,
// so a renumbered or moved range can't make this test pass having tested
// nothing (W2a).
func TestSpawnRefusesEveryOperatorOnlyFieldToAChildCaller(t *testing.T) {
	fields := (&rafikiv1.SpawnRequest{}).ProtoReflect().Descriptor().Fields()
	exercised := 0
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		if !isOperatorOnlyField(fd.Number()) {
			continue
		}
		exercised++
		t.Run(string(fd.Name()), func(t *testing.T) {
			c := assert.NewCollecting(t)
			f := &fakeLifecycle{}
			s := childScopedServer(f)
			req := &rafikiv1.SpawnRequest{Cwd: "/tmp"}
			setOperatorOnlyField(t, req, fd)

			_, err := s.Spawn(context.Background(), connect.NewRequest(req))
			c.Require().Eq(connect.CodePermissionDenied, connect.CodeOf(err), "Spawn with %s set (child caller) err = %v, want PermissionDenied", fd.Name(), err)
			if !strings.Contains(err.Error(), string(fd.Name())) || !strings.Contains(err.Error(), "operator-only") {
				t.Errorf("error %q does not name %s as operator-only", err.Error(), fd.Name())
			}
			c.Eq("", f.got.Cwd, "Spawn reached the lifecycle despite the refusal: %+v", f.got)
		})
	}
	assert.NewAborting(t).NotEq(0, exercised, "exercised zero operator-only fields -- the range or the descriptor moved, and this test now proves nothing")
}

// TestSpawnRequestFieldsAreClassified walks every field number SpawnRequest's
// descriptor actually declares and fails unless each one is classified --
// either in childAllowedFieldNumbers or isOperatorOnlyField. A field
// landing outside both is still refused to a child caller by firstOperatorOnlySet's
// fail-closed default, but that's an accident of the guard's design, not a
// decision anyone made -- this test turns a new field into a build failure
// until someone puts it in one of the two buckets on purpose, on both sides
// (this file's classification and verbs.go's childAllowedSpawnFields).
func TestSpawnRequestFieldsAreClassified(t *testing.T) {
	c := assert.NewAborting(t)
	fields := (&rafikiv1.SpawnRequest{}).ProtoReflect().Descriptor().Fields()
	c.NotEq(0, fields.Len(), "SpawnRequest descriptor reports zero fields -- nothing was classified")
	classified := 0
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		n := fd.Number()
		switch {
		case childAllowedFieldNumbers[n]:
			classified++
		case isOperatorOnlyField(n):
			classified++
		default:
			t.Errorf("SpawnRequest field %d (%s) is not classified as child-allowed or operator-only: "+
				"add it to childAllowedFieldNumbers or isOperatorOnlyField in this file, and to "+
				"childAllowedSpawnFields in verbs.go if it should be child-reachable", n, fd.Name())
		}
	}
	c.Eq(fields.Len(), classified, "classified")

	t.Run("pins admitted from child", func(t *testing.T) {
		c := assert.NewAborting(t)
		s := childScopedServer(&fakeLifecycle{})
		req := &rafikiv1.SpawnRequest{Cwd: "/tmp", Pins: []*rafikiv1.PinSpec{{Text: "Run the focused tests.", Why: "Regression coverage"}}}
		_, err := s.Spawn(context.Background(), connect.NewRequest(req))
		c.NoError(err, "child Spawn with pins refused")
	})
}

// TestSpawnAdmitsSkipDerivedIndexFromAChild pins field 30 as child-allowed: a
// child caller may set ONLY skip_derived_index, and the value must reach the
// lifecycle's SpawnParams. It dies if 30 is dropped from childAllowedSpawnFields
// (the refusal fires) or from the proto->SpawnParams mapping (the param stays
// false).
func TestSpawnAdmitsSkipDerivedIndexFromAChild(t *testing.T) {
	c := assert.NewAborting(t)
	f := &fakeLifecycle{}
	s := childScopedServer(f)

	req := &rafikiv1.SpawnRequest{Cwd: "/tmp", SkipDerivedIndex: true}
	_, err := s.Spawn(context.Background(), connect.NewRequest(req))
	c.Require().NoError(err, "child Spawn with only skip_derived_index refused")
	c.Eq(true, f.got.SkipDerivedIndex, "skip_derived_index did not reach SpawnParams: %+v", f.got)
}

// TestSpawnPassesHomeExecutor pins field 35 through the proto->SpawnParams
// mapping: home_executor reaches the lifecycle's SpawnParams unchanged. It dies
// if the field is dropped from connectapiSpawnParams, which would leave the
// daemon unable to resolve the executor whose cwd and project context apply.
func TestSpawnPassesHomeExecutor(t *testing.T) {
	c := assert.NewAborting(t)
	f := &fakeLifecycle{}

	_, err := childScopedServer(f).Spawn(context.Background(),
		connect.NewRequest(&rafikiv1.SpawnRequest{Cwd: "/tmp", HomeExecutor: "greyshift"}))
	c.Require().NoError(err, "child Spawn with home_executor refused")
	c.Eq("greyshift", f.got.HomeExecutor, "home_executor did not reach SpawnParams: %+v", f.got)
}

// TestSpawnReturnsWarnings pins the response half of the spawn wire: the
// lifecycle's non-fatal diagnostics reach SpawnResponse.warnings verbatim, so a
// client can show them instead of the daemon having nowhere to say "your
// selector matches no live executor yet". It dies if the handler stops copying
// SpawnResult.Warnings onto the response.
func TestSpawnReturnsWarnings(t *testing.T) {
	c := assert.NewAborting(t)
	f := &fakeLifecycle{spawnWarnings: []string{"w1"}}

	resp, err := childScopedServer(f).Spawn(context.Background(),
		connect.NewRequest(&rafikiv1.SpawnRequest{Cwd: "/tmp"}))
	c.Require().NoError(err, "Spawn")
	c.EqDeep([]string{"w1"}, resp.Msg.GetWarnings(), "warnings")
	c.Eq("c_new", resp.Msg.GetChildId(), "ChildId")
}

// TestSpawnCarriesForkFieldsToSpawnParams pins fields 32 and 33 through the
// proto->SpawnParams mapping: a fork-less spawn carries a nil ForkFrom, and a
// set one reaches the lifecycle with its child_id and cursor intact. It dies
// if either field is dropped from connectapiSpawnParams, which would leave the
// daemon unable to resolve a fork at all.
func TestSpawnCarriesForkFieldsToSpawnParams(t *testing.T) {
	c := assert.NewAborting(t)

	f := &fakeLifecycle{}
	_, err := childScopedServer(f).Spawn(context.Background(),
		connect.NewRequest(&rafikiv1.SpawnRequest{Cwd: "/tmp"}))
	c.Require().NoError(err, "child Spawn with no fork refused")
	c.Nil(f.got.ForkFrom, "an absent fork_from must stay nil: %+v", f.got.ForkFrom)
	c.Eq("", f.got.FromTag, "from_tag")

	f = &fakeLifecycle{}
	_, err = childScopedServer(f).Spawn(context.Background(), connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd:      "/tmp",
		ForkFrom: &rafikiv1.SpawnRequest_ForkFrom{ChildId: "c_src", Cursor: "m:3"},
	}))
	c.Require().NoError(err, "child Spawn with a fork refused")
	c.Require().NotNil(f.got.ForkFrom, "fork_from did not reach SpawnParams: %+v", f.got)
	c.Eq("c_src", f.got.ForkFrom.ChildID, "fork_from.child_id")
	c.Eq("m:3", f.got.ForkFrom.Cursor, "fork_from.cursor")

	f = &fakeLifecycle{}
	_, err = childScopedServer(f).Spawn(context.Background(), connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd: "/tmp", FromTag: "fix-bug",
	}))
	c.Require().NoError(err, "child Spawn with from_tag refused")
	c.Eq("fix-bug", f.got.FromTag, "from_tag did not reach SpawnParams")
}

// TestSpawnForkFromForeignChildIsRefusedLikeUnknown pins the fork source as a
// second owner-guarded target on Spawn: a non-admin user may fork only from a
// child it owns, and a foreign id gets the guard's one identical
// PermissionDenied — the answer an unknown id gets — before the spawn is
// attempted. An owned source is admitted.
func TestSpawnForkFromForeignChildIsRefusedLikeUnknown(t *testing.T) {
	c := assert.NewAborting(t)
	guarded := func(f *fakeLifecycle) *connectapi.Server {
		s := connectapi.NewServer(nil)
		s.SetChildLifecycle(f)
		s.SetOwnerGuardSource(func(context.Context) connectapi.OwnerGuard {
			return &fakeOwnerGuard{owned: map[string]bool{"c_mine": true}}
		})
		return s
	}

	for _, src := range []string{"c_foreign", "c_unknown"} {
		f := &fakeLifecycle{}
		_, err := guarded(f).Spawn(context.Background(), connect.NewRequest(&rafikiv1.SpawnRequest{
			Cwd: "/tmp", Name: "w", ForkFrom: &rafikiv1.SpawnRequest_ForkFrom{ChildId: src},
		}))
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "Spawn forking from %q = %v, want PermissionDenied", src, err)
		c.Eq("", f.got.Cwd, "Spawn reached the lifecycle despite forking from %q: %+v", src, f.got)
	}

	f := &fakeLifecycle{}
	_, err := guarded(f).Spawn(context.Background(), connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd: "/tmp", Name: "w", ForkFrom: &rafikiv1.SpawnRequest_ForkFrom{ChildId: "c_mine"},
	}))
	c.NoError(err, "Spawn forking from an owned child")
	c.Eq("/tmp", f.got.Cwd, "Spawn forking from an owned child never reached the lifecycle")
}

func TestSpawnContinuitySourcesOwnerGuard(t *testing.T) {
	for _, field := range []string{"schedules", "adoption"} {
		t.Run(field, func(t *testing.T) {
			c := assert.NewAborting(t)
			f := &fakeLifecycle{}
			s := connectapi.NewServer(nil)
			s.SetChildLifecycle(f)
			owned := map[string]bool{"c_source": true}
			s.SetOwnerGuardSource(func(context.Context) connectapi.OwnerGuard {
				return &fakeOwnerGuard{owned: owned}
			})
			spawn := func() error {
				req := &rafikiv1.SpawnRequest{Cwd: "/tmp"}
				if field == "schedules" {
					req.CarrySchedulesFrom = "c_source"
				} else {
					req.AdoptChildrenFrom = "c_source"
				}
				_, err := s.Spawn(t.Context(), connect.NewRequest(req))
				return err
			}
			c.NoError(spawn())
			if field == "schedules" {
				c.Eq("c_source", f.got.CarrySchedulesFrom)
			} else {
				c.Eq("c_source", f.got.AdoptChildrenFrom)
			}
			f.got = connectapi.SpawnParams{}
			owned["c_source"] = false
			foreign := spawn()
			c.Eq(connect.CodePermissionDenied, connect.CodeOf(foreign))
			delete(owned, "c_source")
			unknown := spawn()
			c.Eq(connect.CodePermissionDenied, connect.CodeOf(unknown))
			c.Eq(foreign.Error(), unknown.Error(), "the refusal does not reveal existence")
			c.Eq("", f.got.Cwd, "neither refusal reaches the lifecycle")
		})
	}
}

// TestSpawnAdmitsAUserCallerWithEveryOperatorOnlyFieldSet is the positive
// mirror: the operator path (no child scope wired, matching every other
// Spawn test in this package that means to exercise it) may set every
// OPERATOR-ONLY field at once, and every one of them must reach SpawnParams.
func TestSpawnAdmitsAUserCallerWithEveryOperatorOnlyFieldSet(t *testing.T) {
	f := &fakeLifecycle{}
	s := connectapi.NewServer(nil)
	s.SetChildLifecycle(f)

	req := &rafikiv1.SpawnRequest{
		Cwd:                "/tmp",
		ConfigDir:          "/cfg",
		AppendSystemPrompt: "be nice",
		Thinking:           "high",
		NoSession:          true,
		ResumeSession:      "sess-1",
		ForkSession:        "sess-0",
		Extensions:         []string{"ext"},
		NoExtensions:       true,
		Verbose:            true,
		ExtraArgs:          []string{"--flag"},
		SkillsDirs:         []string{"/skills"},
		McpConfig:          "/mcp.json",
		Env:                map[string]string{"K": "V"},
		RecordRequests:     true,
		PassthroughAuth:    "on",
	}
	_, err := s.Spawn(context.Background(), connect.NewRequest(req))
	assert.NewAborting(t).NoError(err, "Spawn (operator, every operator-only field set) err")
	if f.got.ConfigDir != "/cfg" || f.got.AppendSystemPrompt != "be nice" || f.got.Thinking != "high" ||
		!f.got.NoSession || f.got.ResumeSession != "sess-1" || f.got.ForkSession != "sess-0" ||
		len(f.got.Extensions) != 1 || f.got.Extensions[0] != "ext" || !f.got.NoExtensions || !f.got.Verbose ||
		len(f.got.ExtraArgs) != 1 || f.got.ExtraArgs[0] != "--flag" ||
		len(f.got.SkillsDirs) != 1 || f.got.SkillsDirs[0] != "/skills" ||
		f.got.MCPConfig != "/mcp.json" || f.got.Env["K"] != "V" || !f.got.RecordRequests ||
		f.got.PassthroughAuth != "on" {
		t.Errorf("operator-only fields were not carried through: %+v", f.got)
	}
}

// subtreeChildScope is a ChildScope whose Subtree answers a fixed set,
// ignoring statuses (status filtering is pinned elsewhere). It exists to
// exercise ListChildren's other filter fields on the childScoped path, where
// there is no framed protocol.ListFilter application to reuse (see verbs.go's
// matchesChildFilter doc comment).
type subtreeChildScope struct{ all []protocol.ChildSummary }

func (subtreeChildScope) ChildID() string                                  { return "c_caller" }
func (subtreeChildScope) Authorize(string) error                           { return nil }
func (subtreeChildScope) AuthorizeRead(string) error                       { return nil }
func (s subtreeChildScope) Subtree([]string) []protocol.ChildSummary       { return s.all }
func (s subtreeChildScope) OwnedChildren([]string) []protocol.ChildSummary { return s.all }
func (subtreeChildScope) ConversationInScope(string) bool                  { return false }

func childIDsOf(cs []*rafikiv1.ChildSummary) map[string]bool {
	out := make(map[string]bool, len(cs))
	for _, c := range cs {
		out[c.GetChildId()] = true
	}
	return out
}

// TestListChildrenFiltersMatchListFilterSemantics pins name / name_contains /
// cwd_contains / since / labels / has_label on BOTH ListChildren branches --
// the operator path (ChildLister) and the childScoped path (ChildScope.
// Subtree) -- with the exact protocol.ListFilter semantics the framed plane's
// the child-list filter applies. Filters only ever narrow a child caller's subtree, never
// widen it.
func TestListChildrenFiltersMatchListFilterSemantics(t *testing.T) {
	all := []protocol.ChildSummary{
		{ChildID: "c_1", Name: "scout-1", Cwd: "/work/a", StartedAt: time.UnixMilli(100), Labels: map[string]string{"team": "a", "env": "prod"}},
		{ChildID: "c_2", Name: "scout-2", Cwd: "/work/b", StartedAt: time.UnixMilli(200), Labels: map[string]string{"team": "b"}},
	}
	cases := []struct {
		name string
		req  *rafikiv1.ListChildrenRequest
		want []string
	}{
		{"name exact", &rafikiv1.ListChildrenRequest{Name: "scout-1"}, []string{"c_1"}},
		{"name_contains", &rafikiv1.ListChildrenRequest{NameContains: "scout"}, []string{"c_1", "c_2"}},
		{"cwd_contains", &rafikiv1.ListChildrenRequest{CwdContains: "/work/b"}, []string{"c_2"}},
		{"since", &rafikiv1.ListChildrenRequest{Since: timestamppb.New(time.UnixMilli(150))}, []string{"c_2"}},
		{"labels AND-match", &rafikiv1.ListChildrenRequest{Labels: map[string]string{"team": "a"}}, []string{"c_1"}},
		{"has_label", &rafikiv1.ListChildrenRequest{HasLabel: []string{"env"}}, []string{"c_1"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewCollecting(t)
			want := make(map[string]bool, len(tc.want))
			for _, id := range tc.want {
				want[id] = true
			}

			opServer := connectapi.NewServer(nil)
			opServer.SetChildLister(&fakeLister{all: all})
			opResp, err := opServer.ListChildren(context.Background(), connect.NewRequest(tc.req))
			c.Require().NoError(err, "ListChildren (operator)")
			if got := childIDsOf(opResp.Msg.GetChildren()); !mapsEqualBool(got, want) {
				t.Errorf("operator path child ids = %v, want %v", got, want)
			}

			scopedServer := connectapi.NewServer(nil)
			// ListChildren's Unavailable guard checks the lister before the
			// scope branch, so the childScoped path still needs one wired even
			// though it never reads from it.
			scopedServer.SetChildLister(&fakeLister{})
			scopedServer.SetChildScopeSource(func(context.Context) connectapi.ChildScope {
				return subtreeChildScope{all: all}
			})
			scopedResp, err := scopedServer.ListChildren(context.Background(), connect.NewRequest(tc.req))
			c.Require().NoError(err, "ListChildren (childScoped)")
			got := childIDsOf(scopedResp.Msg.GetChildren())
			c.True(mapsEqualBool(got, want), "childScoped path child ids = %v, want %v", got, want)
		})
	}
}

func mapsEqualBool(a, b map[string]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if !b[k] {
			return false
		}
	}
	return true
}

// captureSlog swaps the default logger for a text handler over a buffer, runs
// run, and returns what was logged. Every captureSlog call replaces the
// default for the duration of one run — the tests using it never go parallel.
func captureSlog(t *testing.T, run func() error) (string, error) {
	t.Helper()
	prev := slog.Default()
	var buf bytes.Buffer
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	err := run()
	return buf.String(), err
}

// TestKillChildExitedKeepsCodeAndReason pins Kill's child-exited
// connectapi.ControllerError: it reaches the client as FailedPrecondition — the code
// errCodeTable maps ErrChildExited to — with the precise reason riding the
// google.rpc.ErrorInfo detail and the daemon's authored message forwarded.
// The raw-Internal wrap this replaces told every client the daemon was broken
// and carried no branchable reason.
func TestKillChildExitedKeepsCodeAndReason(t *testing.T) {
	c := assert.NewCollecting(t)
	f := &fakeLifecycle{killErr: &connectapi.ControllerError{
		Code:    protocol.ErrChildExited,
		Message: "child has already exited",
	}}
	s := connectapi.NewServer(nil)
	s.SetChildLifecycle(f)

	_, err := s.Kill(context.Background(),
		connect.NewRequest(&rafikiv1.KillRequest{ChildId: "c_1"}))
	c.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "code")
	c.Eq(protocol.ErrChildExited, rpcreason.Reason(err), "Reason")
	c.False(err == nil || !strings.Contains(err.Error(), "child has already exited"), "err = %v, want the daemon's authored message", err)
}

// TestSendChildExitedMapsToFailedPrecondition pins the same classification on
// Send: the controller's send validation (validateSendTarget) answers an
// exited or shutting-down child with an authored connectapi.ControllerError, which the
// raw-Internal wrap flattened into a code-less Internal.
func TestSendChildExitedMapsToFailedPrecondition(t *testing.T) {
	c := assert.NewCollecting(t)
	acc := &fakeAccepter{err: &connectapi.ControllerError{
		Code:    protocol.ErrChildExited,
		Message: "child has exited",
	}}
	s := connectapi.NewServer(nil)
	s.SetInbox(acc)

	_, err := s.Send(context.Background(), connect.NewRequest(&rafikiv1.SendRequest{
		ChildId: "c_1", Mode: rafikiv1.SendMode_SEND_MODE_PROMPT, Blocks: textBlocks("x"),
	}))
	c.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "code")
	c.Eq(protocol.ErrChildExited, rpcreason.Reason(err), "Reason")
}

// TestSpawnControllerErrorKeepsItsCode pins the Spawn side: a budget refusal
// arrives as InvalidArgument with its reason, not Internal.
func TestSpawnControllerErrorKeepsItsCode(t *testing.T) {
	c := assert.NewCollecting(t)
	s := connectapi.NewServer(nil)
	s.SetChildLifecycle(&fakeLifecycle{spawnErr: &connectapi.ControllerError{
		Code:    protocol.ErrInvalidArgs,
		Message: "max_depth below the floor",
	}})

	_, err := s.Spawn(context.Background(),
		connect.NewRequest(&rafikiv1.SpawnRequest{Cwd: "/work"}))
	c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "code")
	c.Eq(protocol.ErrInvalidArgs, rpcreason.Reason(err), "Reason")
}

// TestSendSpawnKillUncodedErrorsAreRedactedAndLogged walks Send, Spawn and Kill's
// uncoded path: an error that is not a connectapi.ControllerError is infrastructure text
// this codebase did not author, so the caller sees only the fixed internal
// text with no reason and no raw fragment, while the cause is logged with the
// verb's context so it is not lost.
func TestSendSpawnKillUncodedErrorsAreRedactedAndLogged(t *testing.T) {
	raw := "pgx: failed to connect to host=db.internal user=rafiki database=rafiki: connection refused"
	cases := []struct {
		name      string
		wantInLog []string
		call      func(t *testing.T) error
	}{
		{
			name:      "send",
			wantInLog: []string{"connect: send failed", "c_1", raw},
			call: func(t *testing.T) error {
				s := connectapi.NewServer(nil)
				s.SetInbox(&fakeAccepter{err: errors.New(raw)})
				_, err := s.Send(context.Background(), connect.NewRequest(&rafikiv1.SendRequest{
					ChildId: "c_1", Mode: rafikiv1.SendMode_SEND_MODE_PROMPT, Blocks: textBlocks("x"),
				}))
				return err
			},
		},
		{
			name:      "spawn",
			wantInLog: []string{"connect: spawn failed", "/work", raw},
			call: func(t *testing.T) error {
				s := connectapi.NewServer(nil)
				s.SetChildLifecycle(&fakeLifecycle{spawnErr: errors.New(raw)})
				_, err := s.Spawn(context.Background(),
					connect.NewRequest(&rafikiv1.SpawnRequest{Cwd: "/work"}))
				return err
			},
		},
		{
			name:      "kill",
			wantInLog: []string{"connect: kill failed", "c_1", raw},
			call: func(t *testing.T) error {
				s := connectapi.NewServer(nil)
				s.SetChildLifecycle(&fakeLifecycle{killErr: errors.New(raw)})
				_, err := s.Kill(context.Background(),
					connect.NewRequest(&rafikiv1.KillRequest{ChildId: "c_1"}))
				return err
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewCollecting(t)
			logs, err := captureSlog(t, func() error { return tc.call(t) })
			c.Eq(connect.CodeInternal, connect.CodeOf(err), "code")
			c.False(err == nil || !strings.Contains(err.Error(), "internal error"), "err = %v, want the fixed internal text", err)
			c.NotStrContains(err.Error(), "db.internal", "err = %v, want the raw cause redacted", err)
			c.Eq("", rpcreason.Reason(err), "Reason")
			for _, want := range tc.wantInLog {
				c.StrContains(logs, want, "log")
			}
		})
	}
}

// TestSpawnPassesExecutors pins field 37 through the proto->SpawnParams mapping.
func TestSpawnPassesExecutors(t *testing.T) {
	c := assert.NewAborting(t)
	f := &fakeLifecycle{}

	_, err := childScopedServer(f).Spawn(context.Background(),
		connect.NewRequest(&rafikiv1.SpawnRequest{Cwd: "/tmp", Executors: []string{"greyshift", "x_1"}}))
	c.Require().NoError(err, "child Spawn with executors refused")
	c.EqDeep([]string{"greyshift", "x_1"}, f.got.Executors, "executors did not reach SpawnParams: %+v", f.got)
}

func (s namedChildScope) AuthorizeSend(target string, _ inbox.Mode, _ []protocol.SendStep) (bool, error) {
	return false, s.Authorize(target)
}

func (namedChildScope) AgentMessage(text string) (string, error) { return text, nil }

func (s subtreeChildScope) AuthorizeSend(target string, _ inbox.Mode, _ []protocol.SendStep) (bool, error) {
	return false, s.Authorize(target)
}

func (subtreeChildScope) AgentMessage(text string) (string, error) { return text, nil }

func TestSpawnPinsValidation(t *testing.T) {
	for _, tc := range []struct {
		name  string
		pin   *rafikiv1.PinSpec
		index int
	}{
		{"both", &rafikiv1.PinSpec{Text: "text", MemoryPath: "user.rules", Why: "reason"}, 1},
		{"neither", &rafikiv1.PinSpec{Why: "reason"}, 1},
		{"nil", nil, 1},
		{"missing why", &rafikiv1.PinSpec{Text: "text"}, 1},
		{"blank why", &rafikiv1.PinSpec{Text: "text", Why: "  "}, 1},
		{"too many", &rafikiv1.PinSpec{Text: "text", Why: "reason"}, 32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			f := &fakeLifecycle{}
			pins := make([]*rafikiv1.PinSpec, tc.index+1)
			for i := range tc.index {
				pins[i] = &rafikiv1.PinSpec{Text: "text", Why: "reason"}
			}
			pins[tc.index] = tc.pin
			_, err := childScopedServer(f).Spawn(t.Context(), connect.NewRequest(&rafikiv1.SpawnRequest{Cwd: "/tmp", Pins: pins}))
			c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err))
			c.StrContains(err.Error(), fmt.Sprintf("pins[%d]", tc.index))
			c.Eq("", f.got.Cwd, "invalid pins reached lifecycle")
		})
	}
}

func TestSpawnPinsRoundTripFromChild(t *testing.T) {
	c := assert.NewAborting(t)
	f := &fakeLifecycle{}
	_, err := childScopedServer(f).Spawn(t.Context(), connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd: "/tmp", Pins: []*rafikiv1.PinSpec{
			{MemoryPath: "user.rules", Why: "first"}, {Text: "keep exact\n", Why: "second"}, {MemoryPath: "user.rules", Why: "third"},
		},
	}))
	c.NoError(err)
	c.EqDeep([]protocol.PinSpec{{MemoryPath: "user.rules", Why: "first"}, {Text: "keep exact\n", Why: "second"}, {MemoryPath: "user.rules", Why: "third"}}, f.got.Pins)
}
