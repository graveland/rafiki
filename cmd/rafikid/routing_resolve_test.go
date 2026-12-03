// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/presets"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/routepolicy"
	"go.graveland.dev/rafiki/pkg/users"

	"github.com/multigres/testkit/assert"
)

// routingPolicy builds a Policy preloaded with rows, the shape main.go serves
// after a startup Load.
func routingPolicy(t *testing.T, rows ...routepolicy.Row) *routepolicy.Policy {
	t.Helper()
	p := routepolicy.NewPolicy()
	assert.NewAborting(t).NoError(p.Load(rows), "policy Load")
	return p
}

// effectiveVia resolves the spec a child spawned by req would carry on its
// next request: its DECLARED spec merged over the live policy rows. It is the
// same closure the fundi engine reads (liveRoutingSource), over a session row
// carrying exactly what resolveVia returned.
func effectiveVia(t *testing.T, c *Controller, req protocol.SpawnRequest) string {
	t.Helper()
	c.st.Insert(&childstore.Session{
		ChildID: "c_effective", Kind: protocol.KindFundi, Status: protocol.StatusIdle,
		Model: req.Model, Routing: req.Routing,
	})
	return c.liveRoutingSource("c_effective", req.Model, req.Routing)().String()
}

// routingPreset is a fundi preset whose model carries (or not) a bracketed
// routing spec.
func routingPreset(name, model string) presets.Record {
	rec := presetFixture(name)
	rec.Model = model
	return rec
}

// resolveVia runs a request through the exact two-step resolution
// Controller.Spawn performs — capture the pre-preset model, applyPreset,
// resolveRouting — without forking a child. Every stored-spec assertion below
// is against the request this returns, which is what Spawn writes to the
// session verbatim (the DECLARED spec; the policy is resolved per request, see
// effectiveVia).
func resolveVia(t *testing.T, c *Controller, owner string, req protocol.SpawnRequest) (protocol.SpawnRequest, error) {
	t.Helper()
	spawnModel := req.Model
	req, rec, err := c.applyPreset(context.Background(), req, owner)
	if err != nil {
		return req, err
	}
	return c.resolveRouting(spawnModel, rec, req)
}

// TestRoutingSpawnSpecBeatsPreset pins the chain's first rule: the spawn's
// bracketed spec wins per key over the preset's, the preset's remaining keys
// still apply, and the policy row fills only what both leave unset. Model is
// rewritten to the APPLIED model's base id.
func TestRoutingSpawnSpecBeatsPreset(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	c.SetRoutePolicy(routingPolicy(t, routepolicy.Row{ModelLine: "z-ai/glm-5.3", Spec: "quant=fp8+"}))
	c.presetStore = newFakePresetStore("owner-1", routingPreset("g", "openrouter/z-ai/glm-5.3[sort=price]"))

	req, err := resolveVia(t, c, "owner-1", protocol.SpawnRequest{
		Kind:   protocol.KindFundi,
		Cwd:    "/tmp/w",
		Preset: "g",
		Model:  "openrouter/z-ai/glm-5.3[sort=throughput]",
	})
	ck.Require().NoError(err, "resolveRouting")
	ck.Eq("sort=throughput", req.Routing, "the STORED spec is the spawn+preset declaration only — policy is live")
	ck.Eq("sort=throughput,quant=fp8+", effectiveVia(t, c, req), "the policy fills the quant on every request")
	ck.Eq("openrouter/z-ai/glm-5.3", req.Model, "Model must be the applied model's base id")
}

// TestRoutingPresetSpecApplies pins the preset leg alone: a preset model
// carrying a spec, with the spawn naming NO model, resolves to the preset's
// spec — and the applied model is the preset's base.
func TestRoutingPresetSpecApplies(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	c.presetStore = newFakePresetStore("owner-1", routingPreset("g", "openrouter/x[nodata]"))

	req, err := resolveVia(t, c, "owner-1", protocol.SpawnRequest{
		Kind:   protocol.KindFundi,
		Cwd:    "/tmp/w",
		Preset: "g",
	})
	ck.Require().NoError(err, "resolveRouting")
	ck.Eq("nodata", req.Routing, "the preset's spec must resolve when the spawn names no model")
	ck.Eq("openrouter/x", req.Model, "Model must be the preset model's base id")
}

// TestRoutingPolicyFillsGaps pins the policy leg: with no spawn/preset spec the
// stored DECLARED spec is empty and the policy row supplies the whole effective
// spec; with a spawn spec the policy contributes only the keys the spawn left
// unset. The policy is resolved per request, never stored.
func TestRoutingPolicyFillsGaps(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	c.SetRoutePolicy(routingPolicy(t, routepolicy.Row{ModelLine: "z-ai/glm-5.3-flash", Spec: "quant=fp8+"}))

	req, err := resolveVia(t, c, "owner-1", protocol.SpawnRequest{
		Kind:  protocol.KindFundi,
		Cwd:   "/tmp/w",
		Model: "openrouter/z-ai/glm-5.3-flash",
	})
	ck.Require().NoError(err, "resolveRouting (plain model)")
	ck.Eq("", req.Routing, "a policy-only spec is not stored on the session")
	ck.Eq("quant=fp8+", effectiveVia(t, c, req), "policy-only effective spec")

	req, err = resolveVia(t, c, "owner-1", protocol.SpawnRequest{
		Kind:  protocol.KindFundi,
		Cwd:   "/tmp/w",
		Model: "openrouter/z-ai/glm-5.3-flash[only=together]",
	})
	ck.Require().NoError(err, "resolveRouting (spec on model)")
	ck.Eq("only=together", req.Routing, "the stored spec is the spawn's own declaration")
	ck.Eq("quant=fp8+,only=together", effectiveVia(t, c, req), "policy fills the keys the spawn spec leaves unset")
}

// TestRoutingPolicyLineGovernsTildeAlias pins the whole spawn-side chain over
// the catalog's "~" auto-latest alias: a spawn naming
// openrouter/~openai/gpt-latest reduces to the line ~openai/gpt-latest, and a
// policy row written "openai/*" must still fill its gaps (the "~" is an alias
// marker, not part of the model family). The global "*" row keeps its own
// keys, and the model stays the alias base id as spawned.
func TestRoutingPolicyLineGovernsTildeAlias(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	c.SetRoutePolicy(routingPolicy(t,
		routepolicy.Row{ModelLine: "*", Spec: "sort=price"},
		routepolicy.Row{ModelLine: "openai/*", Spec: "quant=fp8+"},
	))

	req, err := resolveVia(t, c, "owner-1", protocol.SpawnRequest{
		Kind:  protocol.KindFundi,
		Cwd:   "/tmp/w",
		Model: "openrouter/~openai/gpt-latest",
	})
	ck.Require().NoError(err, "resolveRouting")
	ck.Eq("", req.Routing, "the tilde-alias line's spec is live, not stored")
	ck.Eq("sort=price,quant=fp8+", effectiveVia(t, c, req), "the openai/* row must govern the ~openai alias")
	ck.Eq("openrouter/~openai/gpt-latest", req.Model, "Model must stay the alias base id as spawned")
}

// TestRoutingDataFlagsSurviveSpawnSpec pins the monotone leg: nodata/zdr are
// confidentiality, not preference — set at ANY level they hold. A policy "*"
// row carrying zdr must survive a spawn spec that says nothing about data
// policy, and vice versa the merged spec keeps both.
func TestRoutingDataFlagsSurviveSpawnSpec(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	c.SetRoutePolicy(routingPolicy(t, routepolicy.Row{ModelLine: "*", Spec: "zdr"}))

	req, err := resolveVia(t, c, "owner-1", protocol.SpawnRequest{
		Kind:  protocol.KindFundi,
		Cwd:   "/tmp/w",
		Model: "m[only=a]",
	})
	ck.Require().NoError(err, "resolveRouting")
	ck.Eq("only=a", req.Routing, "the policy's zdr is live, not stored")
	ck.Eq("only=a,zdr", effectiveVia(t, c, req), "policy zdr must survive the spawn's only")

	// The spawn-level leg of the monotone rule: a spec's own zdr holds with
	// NO policy row behind it at all (wave-3 review finding 3).
	c0 := newTestController(t)
	req0, err := resolveVia(t, c0, "owner-1", protocol.SpawnRequest{
		Kind:  protocol.KindFundi,
		Cwd:   "/tmp/w",
		Model: "m[zdr]",
	})
	ck.Require().NoError(err, "resolveRouting (spawn zdr, empty policy)")
	ck.Eq("zdr", req0.Routing, "the spawn's zdr stands alone")
	ck.Eq("zdr", effectiveVia(t, c0, req0), "and is the whole effective spec")
}

// TestRoutingModelIsBaseId proves the stored session carries the BASE id: the
// bracketed spec is parsed out of Model and recorded on Routing, never left
// in Model where providers.Split would choke on it. Drives the REAL spawn
// path (fake claude child) so the session insert is the one Spawn writes.
func TestRoutingModelIsBaseId(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)

	id := spawnRoutingChild(t, c, "openrouter/z-ai/glm-5.3-flash[sort=price]")
	snap, ok := c.st.Get(id)
	ck.Require().True(ok, "child has no store row")
	ck.False(strings.Contains(snap.Model, "["), "Session.Model = %q must be the base id, not the bracketed model", snap.Model)
	ck.Eq("sort=price", snap.Routing, "Session.Routing")

	// And the same value reaches the wire summary.
	sum, ok := c.GetChild(id)
	ck.Require().True(ok, "GetChild")
	ck.Eq("sort=price", sum.Routing, "ChildSummary.Routing")
}

// TestRoutingBadSpecRejected pins the parse contract: a malformed spec is
// ErrInvalidArgs naming the model string — never silently ignored, because a
// misread spec silently changes where requests are served. Both legs can
// carry the brackets: the request's model and the preset's.
func TestRoutingBadSpecRejected(t *testing.T) {
	t.Run("spawn model", func(t *testing.T) {
		ck := assert.NewAborting(t)
		c := newTestController(t)
		_, err := resolveVia(t, c, "owner-1", protocol.SpawnRequest{
			Kind:  protocol.KindFundi,
			Cwd:   "/tmp/w",
			Model: "openrouter/z-ai/glm-5.3-flash[sort=bogus]",
		})
		msg := wantInvalidArgs(t, err)
		ck.StrContains(msg, "sort=bogus", "the error must name the model string")
	})

	t.Run("preset model", func(t *testing.T) {
		ck := assert.NewAborting(t)
		c := newTestController(t)
		c.presetStore = newFakePresetStore("owner-1", routingPreset("g", "x[nodata,quant=none]"))
		_, err := resolveVia(t, c, "owner-1", protocol.SpawnRequest{
			Kind:   protocol.KindFundi,
			Cwd:    "/tmp/w",
			Preset: "g",
		})
		msg := wantInvalidArgs(t, err)
		ck.StrContains(msg, "quant=none", "the error must name the offending item")
	})
}

// TestRoutingResumeKeepsStoredRouting pins the resolve-ONCE rule end to end:
// a spawn records the spec; the policy then CHANGES; the resumed child still
// runs the stored spec. Resume never re-resolves — the value comes from the
// stored session, both into the rebuilt request and back onto the resumed row.
func TestRoutingResumeKeepsStoredRouting(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	c.SetRoutePolicy(routingPolicy(t)) // empty at spawn: the spec is the spawn's own

	id := spawnRoutingChild(t, c, "openrouter/z-ai/glm-5.3-flash[sort=price]")
	before, ok := c.st.Get(id)
	ck.Require().True(ok, "child has no store row")
	ck.Require().Eq("sort=price", before.Routing, "spawn must store the spec")

	// Kill and wait for the exited row the resume reads.
	kctx, kcancel := context.WithTimeout(context.Background(), 20*time.Second)
	_, err := c.Kill(kctx, id, 1*time.Second, 1*time.Second)
	kcancel()
	ck.Require().NoError(err, "Kill")
	waitForExited(t, c.st, id, 10*time.Second)

	// The policy changes AFTER the spawn — a line row that would resolve to a
	// different sort entirely.
	c.SetRoutePolicy(routingPolicy(t, routepolicy.Row{ModelLine: "z-ai/glm-5.3", Spec: "sort=latency"}))

	rctx, rcancel := context.WithTimeout(context.Background(), 20*time.Second)
	_, err = c.Resume(rctx, id, "")
	rcancel()
	ck.Require().NoError(err, "Resume")

	after, ok := c.st.Get(id)
	ck.Require().True(ok, "resumed child has no store row")
	ck.Eq("sort=price", after.Routing, "the resumed child must keep the STORED spec, not the changed policy")
	ck.Eq("sort=price", after.Labels["rafiki/routing"], "the resumed row's label mirrors the stored spec")
}

// TestRoutingLabel pins the label leg: the daemon writes rafiki/routing
// mirroring the session's stored spec, and writes NOTHING when the resolved
// spec is empty (no noise on a spec-less spawn).
func TestRoutingLabel(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)

	id := spawnRoutingChild(t, c, "openrouter/z-ai/glm-5.3-flash[sort=price]")
	snap, ok := c.st.Get(id)
	ck.Require().True(ok, "child has no store row")
	ck.Eq("sort=price", snap.Labels["rafiki/routing"], "rafiki/routing label")

	id2 := spawnRoutingChild(t, c, "openrouter/z-ai/glm-5.3-flash")
	snap2, ok := c.st.Get(id2)
	ck.Require().True(ok, "second child has no store row")
	_, has := snap2.Labels["rafiki/routing"]
	ck.False(has, "a spec-less spawn must not carry a rafiki/routing label")
}

// TestRoutingDeclOnlyNotInSpec pins what resolveRouting deliberately does NOT
// fold in: a providers.toml model declaration's `only` pin. The declaration
// pin is applied at request time as the pin (used only when the spec has no
// only) and does not bypass bans; folding it into the stored spec would
// silently make every declaration pin a ban-bypassing decision.
func TestRoutingDeclOnlyNotInSpec(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	c.providers = &providers.Set{
		DefaultProvider: "openrouter",
		Providers: map[string]providers.Provider{
			"openrouter": {
				Name: "openrouter", Kind: providers.KindAnthropicOpenRouter,
				Models: map[string]providers.ModelDecl{
					"z-ai/glm-5.3-flash": {ID: "z-ai/glm-5.3-flash", Only: []string{"together"}},
				},
			},
		},
	}
	c.SetRoutePolicy(routingPolicy(t, routepolicy.Row{ModelLine: "z-ai/glm-5.3-flash", Spec: "quant=fp8+"}))

	req, err := resolveVia(t, c, "owner-1", protocol.SpawnRequest{
		Kind:  protocol.KindFundi,
		Cwd:   "/tmp/w",
		Model: "openrouter/z-ai/glm-5.3-flash",
	})
	ck.Require().NoError(err, "resolveRouting")
	ck.Eq("", req.Routing, "the declaration's only must not leak into the stored spec")
	ck.Eq("quant=fp8+", effectiveVia(t, c, req), "the policy row supplies the effective spec, the pin does not")
	ck.False(strings.Contains(effectiveVia(t, c, req), "only="), "effective spec must not contain only=")
}

// spawnRoutingChild spawns a claude child (fake-pi.sh, as spawnTestChild does)
// with an explicit model, driving the REAL Spawn path: applyPreset,
// resolveRouting, session insert and label write.
func spawnRoutingChild(t *testing.T, ctrl *Controller, model string) string {
	t.Helper()
	req := protocol.SpawnRequest{
		Kind:      protocol.KindClaude,
		Cwd:       t.TempDir(),
		PiBinary:  fakePiBin(t),
		NoSession: true,
		Model:     model,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	res, err := ctrl.Spawn(ctx, req, users.Identity{})
	assert.NewAborting(t).NoError(err, "spawn")
	return res.ChildID
}

// TestAgentRuntimeOptionsCarriesRouting pins the child-side plumbing: the
// daemon's resolved spec rides buildAgentArgv as --routing, survives the
// parse back, and lands on RuntimeOptions.Routing verbatim — the value
// clientOptions hands to llm.WithRouting. A spec-less request leaves it empty.
func TestAgentRuntimeOptionsCarriesRouting(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)

	ro, err := c.spawnAgentRuntimeOptions(protocol.SpawnRequest{
		Kind:    protocol.KindFundi,
		Cwd:     t.TempDir(),
		Model:   "openrouter/z-ai/glm-5.3-flash",
		Routing: "sort=price,nodata",
	}, "c_routing", false, "", "")
	ck.Require().NoError(err, "spawnAgentRuntimeOptions")
	ck.Eq("sort=price,nodata", ro.Routing, "RuntimeOptions.Routing must carry the resolved spec verbatim")

	ro, err = c.spawnAgentRuntimeOptions(protocol.SpawnRequest{
		Kind:  protocol.KindFundi,
		Cwd:   t.TempDir(),
		Model: "openrouter/z-ai/glm-5.3-flash",
	}, "c_no_routing", false, "", "")
	ck.Require().NoError(err, "spawnAgentRuntimeOptions (spec-less)")
	ck.Eq("", ro.Routing, "a spec-less request must leave RuntimeOptions.Routing empty")
}

// TestRoutingAlreadyResolvedRequestIsKept pins the belt-and-braces marker:
// req.Routing != "" on a request whose Model is already bracket-free means
// "resolved upstream" (a rebuilt resume/respawn request), and resolveRouting
// keeps it verbatim instead of re-resolving against a policy that may have
// changed since. A request with Routing set but a BRACKETED model is NOT
// exempt — that shape is a fresh spawn, parsed normally.
func TestRoutingAlreadyResolvedRequestIsKept(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	c.SetRoutePolicy(routingPolicy(t, routepolicy.Row{ModelLine: "z-ai/glm-5.3", Spec: "sort=latency"}))

	// A rebuilt resume request: stored routing, bracket-free model.
	got, err := c.resolveRouting("openrouter/z-ai/glm-5.3", nil, protocol.SpawnRequest{
		Kind:    protocol.KindFundi,
		Cwd:     "/tmp/w",
		Model:   "openrouter/z-ai/glm-5.3",
		Routing: "sort=price",
	})
	ck.Require().NoError(err, "resolveRouting")
	ck.Eq("sort=price", got.Routing, "the stored spec must be kept, not re-resolved")
	ck.Eq("openrouter/z-ai/glm-5.3", got.Model, "Model untouched")

	// A bracketed model with Routing set is still parsed fresh (the marker
	// alone is not trusted) — and the policy row for the line fills the gaps
	// on the request, exactly as any fresh spawn resolves.
	got, err = c.resolveRouting("openrouter/z-ai/glm-5.3[only=a]", nil, protocol.SpawnRequest{
		Kind:    protocol.KindFundi,
		Cwd:     "/tmp/w",
		Model:   "openrouter/z-ai/glm-5.3[only=a]",
		Routing: "stale",
	})
	ck.Require().NoError(err, "resolveRouting")
	ck.Eq("only=a", got.Routing, "a bracketed model is a fresh spawn: the declaration is re-resolved, policy not stored")
	ck.Eq("sort=latency,only=a", effectiveVia(t, c, got), "policy still fills the effective spec")
}

// TestRoutingForPrefersStoredSession pins the proxy-face resolver: a child
// whose session recorded a spec answers with THAT spec even after the policy
// changed; an unknown/empty session id falls through to policy-only
// resolution; a session with no stored spec does the same.
func TestRoutingForPrefersStoredSession(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	c.SetRoutePolicy(routingPolicy(t, routepolicy.Row{ModelLine: "z-ai/glm-5.3", Spec: "sort=latency"}))
	c.st.Insert(&childstore.Session{
		ChildID: "c_rt_stored",
		Kind:    protocol.KindFundi,
		Cwd:     "/tmp/w",
		Status:  protocol.StatusIdle,
		Model:   "openrouter/z-ai/glm-5.3",
		Routing: "sort=price",
	})
	c.st.Insert(&childstore.Session{
		ChildID: "c_rt_bare",
		Kind:    protocol.KindFundi,
		Cwd:     "/tmp/w",
		Status:  protocol.StatusIdle,
		Model:   "openrouter/z-ai/glm-5.3",
	})

	ck.Eq("sort=price", c.RoutingFor("c_rt_stored", "openrouter/z-ai/glm-5.3").String(), "stored session spec wins")
	ck.Eq("sort=latency", c.RoutingFor("c_rt_bare", "openrouter/z-ai/glm-5.3").String(), "no stored spec: policy resolves")
	ck.Eq("sort=latency", c.RoutingFor("c_unknown", "openrouter/z-ai/glm-5.3").String(), "unknown session: policy resolves")
	ck.Eq("sort=latency", c.RoutingFor("", "openrouter/z-ai/glm-5.3").String(), "empty session id: policy resolves")

	// A controller with no policy at all degrades to a zero spec, never a
	// panic (the database-less daemon shape).
	bare := newTestController(t)
	ck.True(bare.RoutingFor("", "m").IsZero(), "no policy: zero spec")
}

// TestRoutingBatchSpecRefused pins the :batch refusal (Task 0.1's probe): the
// Batch wire accepts ONLY provider.only — sort/data_collection/zdr/ignore are
// each a submit-time 400 — so a merged spec carrying any non-only key on a
// :batch model is refused at spawn (never a silent fallback to unrouted),
// while an only-only spec passes and a policy row filling a non-only key on a
// :batch model refuses too.
func TestRoutingBatchSpecRefused(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)

	// A spec with sort on a :batch model is refused, naming the model.
	_, err := resolveVia(t, c, "owner-1", protocol.SpawnRequest{
		Kind:  protocol.KindFundi,
		Cwd:   "/tmp/w",
		Model: "openrouter/z-ai/glm-5.3-flash:batch[sort=price]",
	})
	ck.Require().Error(err, "sort on a :batch model must be refused")
	var ce *connectapi.ControllerError
	ck.True(errors.As(err, &ce), "want a ControllerError, got %v", err)
	ck.Eq(protocol.ErrInvalidArgs, ce.Code)
	ck.StrContains(ce.Message, "z-ai/glm-5.3-flash:batch", "the refusal must name the model: %s", ce.Message)
	ck.StrContains(ce.Message, "provider.only", "the refusal must name the wire's limit: %s", ce.Message)

	// Each remaining non-only key refuses too (quant, prefer, exclude, nodata,
	// zdr) — prefer becomes provider.order and exclude provider.ignore, and the
	// batch envelope would silently drop both.
	for _, spec := range []string{"quant=fp8+", "prefer=fireworks", "exclude=openinference", "nodata", "zdr"} {
		_, err := resolveVia(t, c, "owner-1", protocol.SpawnRequest{
			Kind:  protocol.KindFundi,
			Cwd:   "/tmp/w",
			Model: "openrouter/z-ai/glm-5.3-flash:batch[" + spec + "]",
		})
		ck.Error(err, "%s on a :batch model must be refused", spec)
	}

	// An only-only spec passes and is the stored spec.
	req, err := resolveVia(t, c, "owner-1", protocol.SpawnRequest{
		Kind:  protocol.KindFundi,
		Cwd:   "/tmp/w",
		Model: "openrouter/z-ai/glm-5.3-flash:batch[only=deepinfra]",
	})
	ck.Require().NoError(err, "only-only on a :batch model must pass")
	ck.Eq("only=deepinfra", req.Routing, "the parked call pins its only")
	ck.Eq("openrouter/z-ai/glm-5.3-flash:batch", req.Model, "the base id keeps the suffix")

	// A policy row filling a non-only key on a :batch spawn refuses too: the
	// merged spec, not the spawn's own brackets, is what rides (or cannot).
	c.SetRoutePolicy(routingPolicy(t, routepolicy.Row{ModelLine: "*", Spec: "nodata"}))
	_, err = resolveVia(t, c, "owner-1", protocol.SpawnRequest{
		Kind:  protocol.KindFundi,
		Cwd:   "/tmp/w",
		Model: "openrouter/z-ai/glm-5.3-flash:batch",
	})
	ck.Require().Error(err, "a policy nodata on a :batch spawn must be refused")
	ck.True(errors.As(err, &ce), "want a ControllerError, got %v", err)
	ck.StrContains(ce.Message, "z-ai/glm-5.3-flash:batch", "the refusal names the model: %s", ce.Message)
}

// TestRoutingPolicyResolvesThroughNamedProviderDecl pins the translated-id policy lookup:
// a policy line is keyed by the REAL OpenRouter id, but the applied model may
// name a declaration on a custom-named provider — the row must reach it (a
// nodata row that silently missed them was a data-policy gap). The
// declaration's own `only` pin still never folds into the stored spec, and
// req.Model stays the applied base id.
func TestRoutingPolicyResolvesThroughNamedProviderDecl(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	c.providers = &providers.Set{
		DefaultProvider: "or-west",
		Providers: map[string]providers.Provider{
			"or-west": {
				Name: "or-west", Kind: providers.KindAnthropicOpenRouter,
				Models: map[string]providers.ModelDecl{
					"glm-flash@together": {ID: "z-ai/glm-5.3-flash", Only: []string{"together"}},
				},
			},
		},
	}
	c.SetRoutePolicy(routingPolicy(t, routepolicy.Row{ModelLine: "z-ai/glm-5.3-flash", Spec: "nodata"}))

	req, err := resolveVia(t, c, "owner-1", protocol.SpawnRequest{
		Kind:  protocol.KindFundi,
		Cwd:   "/tmp/w",
		Model: "or-west/glm-flash@together",
	})
	ck.Require().NoError(err, "resolveRouting")
	ck.Eq("", req.Routing, "the line row is live, not stored")
	ck.Eq("nodata", effectiveVia(t, c, req), "the line row must apply to the declaration-spawned child")
	ck.Eq("or-west/glm-flash@together", req.Model, "req.Model stays the applied base id")
}

// TestRoutingBatchPolicyRowAppliesThroughSuffix pins modelLineOf's :batch
// strip: the exact-line row z-ai/glm-5.3-flash governs a spawn of
// z-ai/glm-5.3-flash:batch — the refusal gate (and the merged policy) must
// see the same line the live path sees, else a nodata row would be silently
// dropped on parked calls.
func TestRoutingBatchPolicyRowAppliesThroughSuffix(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	c.SetRoutePolicy(routingPolicy(t, routepolicy.Row{ModelLine: "z-ai/glm-5.3-flash", Spec: "nodata"}))

	// The row's nodata rides the :batch spawn -> the refusal fires (the batch
	// wire cannot carry it), naming the model.
	_, err := resolveVia(t, c, "owner-1", protocol.SpawnRequest{
		Kind:  protocol.KindFundi,
		Cwd:   "/tmp/w",
		Model: "openrouter/z-ai/glm-5.3-flash:batch",
	})
	ck.Require().Error(err, "the exact-line row must reach a :batch spawn")
	var ce *connectapi.ControllerError
	ck.True(errors.As(err, &ce), "want a ControllerError, got %v", err)
	ck.StrContains(ce.Message, "z-ai/glm-5.3-flash", "the refusal names the model: %s", ce.Message)
}

// TestRoutingBatchRefusalThroughDecl pins the refusal's translated id: a
// declared model whose id ends in :batch is a supported shape, and spawning it
// with a non-only spec is refused exactly like the literal :batch request —
// never accepted to then park without its data policy.
func TestRoutingBatchRefusalThroughDecl(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	c.providers = &providers.Set{
		DefaultProvider: "openrouter",
		Providers: map[string]providers.Provider{
			"openrouter": {
				Name: "openrouter", Kind: providers.KindAnthropicOpenRouter,
				Models: map[string]providers.ModelDecl{
					"glmb": {ID: "z-ai/glm-5.3-flash:batch"},
				},
			},
		},
	}

	_, err := resolveVia(t, c, "owner-1", protocol.SpawnRequest{
		Kind:  protocol.KindFundi,
		Cwd:   "/tmp/w",
		Model: "openrouter/glmb[nodata]",
	})
	ck.Require().Error(err, "a non-only spec on a declaration-to-:batch must be refused")
	var ce *connectapi.ControllerError
	ck.True(errors.As(err, &ce), "want a ControllerError, got %v", err)
	ck.Eq(protocol.ErrInvalidArgs, ce.Code)
	ck.StrContains(ce.Message, "glmb", "the refusal names the model: %s", ce.Message)

	// An only-only spec passes through the same declaration.
	req, err := resolveVia(t, c, "owner-1", protocol.SpawnRequest{
		Kind:  protocol.KindFundi,
		Cwd:   "/tmp/w",
		Model: "openrouter/glmb[only=deepinfra]",
	})
	ck.Require().NoError(err, "an only-only spec on a declaration-to-:batch passes")
	ck.Eq("only=deepinfra", req.Routing, "the parked call pins its only")
}

// TestRoutingForOrsPolicyDataFlags pins RoutingFor's monotone flow: the
// stored spec wins per key and is never REWRITTEN by a policy edit, but a
// policy row's data flags OR on top — a `*` nodata added AFTER the spawn
// governs that child's later requests (canonical order: sort, quant, prefer,
// only, exclude, nodata, zdr).
func TestRoutingForOrsPolicyDataFlags(t *testing.T) {
	ck := assert.NewAborting(t)
	c := newTestController(t)
	c.st.Insert(&childstore.Session{
		ChildID: "c_rt_mono",
		Kind:    protocol.KindFundi,
		Cwd:     "/tmp/w",
		Status:  protocol.StatusIdle,
		Model:   "openrouter/z-ai/glm-5.3",
		Routing: "sort=price",
	})

	// Before the row exists: the stored spec alone.
	ck.Eq("sort=price", c.RoutingFor("c_rt_mono", "openrouter/z-ai/glm-5.3").String())

	c.SetRoutePolicy(routingPolicy(t, routepolicy.Row{ModelLine: "*", Spec: "nodata"}))
	ck.Eq("sort=price,nodata", c.RoutingFor("c_rt_mono", "openrouter/z-ai/glm-5.3").String(),
		"the policy's nodata rides beside the stored sort")

	// The stored value on the session is untouched — a policy edit never
	// rewrites it.
	if snap, ok := c.st.Get("c_rt_mono"); ok {
		ck.Eq("sort=price", snap.Routing, "the stored spec must not be rewritten")
	} else {
		t.Fatal("session c_rt_mono vanished")
	}
}
