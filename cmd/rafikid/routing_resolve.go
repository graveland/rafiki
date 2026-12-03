// SPDX-License-Identifier: Apache-2.0

package main

// Routing-spec resolution has TWO parts, resolved at different times.
//
// The DECLARED spec — the spawn's bracket, the preset's bracket and every
// later steer — is resolved exactly ONCE, in Controller.Spawn, and stored on
// the childstore session. Resume never re-resolves it: it reads the stored
// value back into the request it rebuilds, the same rule applyPreset's
// resolved fields follow.
//
// The routing POLICY (routepolicy.Policy, per model line) is resolved on
// EVERY request, on both faces: the proxy face's RoutingFor and the fundi
// child's live source (liveRoutingSource) merge the current rows under the
// stored declared spec. That is what lets `rafiki providers route set` fix a
// broken provider or setting on a child that is already running — a policy
// edit must never be frozen into the stored spec, because then a later edit
// could never change it.
//
// Resolution chain, most specific first (routing.Spec.Merge):
//
//	spawn spec (the brackets on the request's Model)
//	  > preset spec (the brackets on the preset's Model)
//	    > routing-policy row (routepolicy.Policy, by model line)
//
// Data flags (nodata/zdr) and exclude are monotone: set at any level they
// hold.
//
// One spec is refused on the :batch leg: any key the OpenRouter Batch wire
// cannot accept (sort/quant/nodata/zdr — the envelope carries only
// provider.only). See the guard at the end of resolveRouting.
//
// What is deliberately NOT folded into the spec: a providers.toml model
// declaration's `only` pin. pkg/llm applies it at request time as the pin —
// used only when the spec carries no `only` — and a pin does not bypass bans,
// while a spec `only` does. Folding it in here would silently make every
// declaration pin a ban-bypassing decision.

import (
	"fmt"
	"log/slog"
	"strings"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/presets"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/routing"
)

// resolveRouting parses spawnModel (the request's model BEFORE applyPreset
// filled it) and the applied preset's model with routing.ParseModel, merges
// the two specs into the DECLARED spec, and rewrites req: Model becomes the
// APPLIED model's base id (brackets stripped) and Routing the declared spec's
// canonical form. It runs UNCONDITIONALLY after applyPreset — also when both
// parsed specs are zero, since the base id still needs stripping. When the
// declared spec is zero, req.Routing is "" and nothing is recorded: the
// correct outcome, not a skipped step.
//
// The routing policy's row is deliberately NOT merged into req.Routing. It is
// resolved on EVERY request instead (RoutingFor on the proxy face, the fundi
// child's liveRoutingSource), because a policy is an operator's live fix for a
// broken provider or setting: baking it into the stored spec at spawn would
// make the next policy edit unable to change it (`rafiki providers route set`
// would appear to do nothing on a running child). The policy is still consulted
// HERE for one thing only: the :batch refusal below, which must see the spec
// the child's first parked call will carry.
//
// spawnModel and the preset's model may each carry a spec; when the preset
// replaced the model, the two can name different ids entirely — both are
// parsed, spawn wins per key, and req.Model is set from whichever model
// applyPreset actually applied (the request's own when it named one, else the
// preset's). A preset whose model names a spec applies that spec EVEN when
// the caller overrides the model string: the preset's spec is part of its
// declared routing intent for the seat — its data flags and preferences
// travel with the preset, not with one model id (wave-3 review finding 1).
// A parse error is ErrInvalidArgs naming the offending model
// string: unknown syntax is never silently dropped, because a misread spec
// silently changes where requests are served.
//
// req.Routing != "" marks an already-resolved request. Nothing on the daemon
// calls resolveRouting on such a request (resume rebuilds the request from
// the stored session and never comes back here), but if it is ever reached
// with req.Routing set AND a bracket-free req.Model, the stored spec is kept
// verbatim: the declared spec resolved once, upstream, and never re-resolved.
func (c *Controller) resolveRouting(spawnModel string, preset *presets.Record, req protocol.SpawnRequest) (protocol.SpawnRequest, error) {
	if req.Routing != "" && !strings.Contains(req.Model, "[") {
		// Already resolved (a rebuilt resume/respawn request): keep it.
		return req, nil
	}

	spawnBase, spawnSpec, err := parseRoutingModel(spawnModel)
	if err != nil {
		return req, &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: err.Error(),
		}
	}
	var presetBase string
	var presetSpec routing.Spec
	if preset != nil && preset.Model != "" {
		presetBase, presetSpec, err = parseRoutingModel(preset.Model)
		if err != nil {
			return req, &connectapi.ControllerError{
				Code:    protocol.ErrInvalidArgs,
				Message: fmt.Sprintf("preset %q model: %v", preset.Name, err),
			}
		}
	}

	// The model applyPreset chose: the request's when it named one, else the
	// preset's (applyPreset fills Model only when the request left it empty).
	appliedBase := spawnBase
	if spawnModel == "" && presetBase != "" {
		appliedBase = presetBase
	}
	req.Model = appliedBase

	// The DECLARED spec: what this spawn and its preset asked for. The policy
	// row is NOT merged in — it is resolved live on every request, on both
	// faces (see the file comment).
	declared := spawnSpec.Merge(presetSpec)
	req.Routing = declared.String()

	// translatedBase is the applied base id resolved through the provider set:
	// appliedBase may name a providers.toml declared model
	// ("openrouter/glm-flash@together"), and the policy's lines are keyed by
	// the real OpenRouter id. The same helper keys the live policy read, so the
	// spawn and every later request cannot resolve different lines.
	// Only the LOOKUP translates; the declaration's `only` pin still never
	// folds into the stored spec, and req.Model stays the applied base id as
	// spawned.
	translatedBase := c.routingPolicyLine(appliedBase)

	// The :batch refusal sees the EFFECTIVE spec (declared + current policy),
	// because that is what the parked call would carry. Nothing re-checks this
	// after a spawn: the envelope itself carries provider.only alone, so a
	// policy key added later can neither ride the parked call nor break it — it
	// applies to the live calls after the parked first one, which is the
	// intended live-fix behaviour.
	effective := declared.Merge(c.routingPolicySpec(appliedBase))

	// OpenRouter's Batch API accepts only provider.only on the batch envelope
	// (Task 0.1's probe: sort, data_collection, zdr and ignore are each a
	// submit-time 400 "Unrecognized key"), so a :batch model whose merged spec
	// carries any key the batch wire cannot serve is refused at spawn — never
	// a silent fallback to unrouted. That includes prefer= (provider.order) and
	// exclude= (provider.ignore), which the envelope would silently drop. A spec
	// with ONLY only= (or a zero spec) passes: only rides the wire as
	// {"only": [...]} (parkSend's batchOnly).
	// The refusal tests the TRANSLATED id: a declared id ending in :batch is a
	// supported shape (see the :batch/API-key guard in controller.go), and
	// the refusal must fire on it as on a literal :batch request.
	if llm.IsBatchModel(translatedBase) {
		if effective.Sort != "" || effective.Quant != nil || effective.Prefer != nil ||
			len(effective.Exclude) > 0 || effective.NoData || effective.ZDR {
			return req, &connectapi.ControllerError{
				Code: protocol.ErrInvalidArgs,
				Message: fmt.Sprintf("a routing spec cannot apply to %s: OpenRouter's Batch API accepts only provider.only; drop the spec or the :batch suffix",
					appliedBase),
			}
		}
	}
	return req, nil
}

// parseRoutingModel parses a spawn/preset model string that may be empty: ""
// is no model at all (empty base, zero spec), not a parse error — ParseModel
// refuses an empty string, and an empty model here is merely "nothing to
// resolve", a spawn that later steps either default or refuse.
func parseRoutingModel(s string) (string, routing.Spec, error) {
	if s == "" {
		return "", routing.Spec{}, nil
	}
	base, spec, err := routing.ParseModel(s)
	if err != nil {
		return "", routing.Spec{}, fmt.Errorf("routing spec in model %q: %v", s, err)
	}
	return base, spec, nil
}

// routingPolicyLine translates an applied, provider-qualified model id into
// the id the routing policy's lines are keyed by: a providers.toml model
// declaration's real id when the id names one (the spawn carries the
// declaration's key, the policy's lines are written against the real
// OpenRouter id), otherwise the id itself — routepolicy then reduces a
// three-segment id to its line. Empty for an empty model: no line to resolve,
// and pinning the global row's spec to a child whose model is unknown would
// freeze a spec the actual model may not deserve.
//
// resolveRouting (at spawn, for the :batch refusal) and the fundi child's live
// routing source both go through this ONE translation, so the spawn and every
// later request cannot consult different policy lines.
//
// A model id is `<provider>/<model>` when its first segment names a configured
// provider, and Split succeeds exactly then: the remainder is the id the
// sender actually puts on the wire, so it IS the policy line for that child —
// with or without a providers.toml declaration. Translating only on a
// declaration match would key the policy on an id the request never carries.
// One boundary this leaves: a proxy request for a claude child is addressed
// with the OpenRouter id (`anthropic/claude-x`), so RoutingFor keeps keying
// THAT line for the proxy face (it uses the request's own id), while a fundi
// child's sender uses `claude-x` and the live source keys that. Each face keys
// the line its own wire uses; to cover both, write both rows.
func (c *Controller) routingPolicyLine(model string) string {
	if model == "" {
		return ""
	}
	if _, modelID, err := providersOrDefault(c.providers).Split(model); err == nil {
		return modelID
	}
	return model
}

// routingPolicySpec resolves the CURRENT policy row for an applied model id.
// Zero when the daemon has no policy, the model is empty, or no row matches.
// Called on every request (the proxy face's RoutingFor, the fundi child's live
// source): a policy row is a live operator fix, never a spawn-time constant.
func (c *Controller) routingPolicySpec(model string) routing.Spec {
	if c.routePolicy == nil {
		return routing.Spec{}
	}
	line := c.routingPolicyLine(model)
	if line == "" {
		return routing.Spec{}
	}
	return c.routePolicy.Resolve(line)
}

// RoutingFor resolves the routing spec a proxied OpenRouter request must
// carry. Satisfies pkg/server's RoutingResolver; wired by main.go via
// proxyFace.SetController. sessionID is the request's X-Rafiki-Session (or,
// for a child-credential caller, that credential's bound child id) — for a
// daemon-spawned child that child's id; an interactive or hand-configured
// client sends an id that resolves to no child, and an empty value is normal.
//
// A child whose session recorded a DECLARED routing spec at spawn answers with
// that spec merged over the policy's CURRENT row — resolved per request, so a
// `rafiki providers route set` edit reaches a running child's next request
// (a changed sort, a new exclude) while the child's own declared keys still
// win per key (the same rule the preset follows for its declared fields).
// Unknown session, empty id, or no stored spec falls through to the policy's
// per-request resolution — a client-driven session gets exactly what the
// routing policy says for the model it named. A stored spec that no longer
// parses (only reachable through corruption) logs and falls back the same way,
// rather than failing the request.
func (c *Controller) RoutingFor(sessionID, modelID string) routing.Spec {
	var stored routing.Spec
	hasStored := false
	if sessionID != "" {
		if snap, ok := c.st.Get(sessionID); ok && snap.Routing != "" {
			spec, err := routing.ParseSpec(snap.Routing)
			if err != nil {
				slog.Warn("routing: stored session spec no longer parses; falling back to policy",
					"childId", sessionID, "routing", snap.Routing, "error", err)
			} else {
				stored, hasStored = spec, true
			}
		}
	}
	if c.routePolicy == nil {
		if hasStored {
			return stored
		}
		return routing.Spec{}
	}
	// stored wins per key; the policy fills gaps and its data flags OR in
	// (monotone). With no stored spec this is the plain per-request resolve.
	return stored.Merge(c.routePolicy.Resolve(modelID))
}
