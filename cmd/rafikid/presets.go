package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/presets"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// errPresetInvalid marks a putPreset validation failure, so a surface can
// tell it from a store failure.
var errPresetInvalid = errors.New("invalid preset")

// applyPreset resolves req.Preset against the owner's presets and returns
// the request with the preset applied. It runs once, at spawn: resume
// rebuilds from childstore.Session (which holds the RESOLVED fields) and
// never comes back here. A request without a preset is returned unchanged
// with a nil record.
func (c *Controller) applyPreset(ctx context.Context, req protocol.SpawnRequest, ownerUserID string) (protocol.SpawnRequest, *presets.Record, error) {
	if req.Preset == "" {
		return req, nil, nil
	}
	if c.presetStore == nil {
		return req, nil, &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: "presets unavailable: this daemon has no database",
		}
	}
	rec, err := c.presetStore.Get(ctx, ownerUserID, req.Preset)
	if err != nil {
		if !errors.Is(err, presets.ErrNotFound) {
			return req, nil, &connectapi.ControllerError{
				Code:    protocol.ErrInvalidArgs,
				Message: fmt.Sprintf("preset %q: %s", req.Preset, err),
			}
		}
		// Suggest the presets of the SAME group only — there is no fallback
		// to another group, so listing any other group would suggest a
		// resolution that cannot run.
		group := presets.Group(req.Preset)
		others, listErr := c.presetStore.List(ctx, ownerUserID, group)
		if listErr != nil {
			return req, nil, &connectapi.ControllerError{
				Code:    protocol.ErrInvalidArgs,
				Message: fmt.Sprintf("preset %q: %s", req.Preset, listErr),
			}
		}
		names := make([]string, 0, len(others))
		for _, o := range others {
			names = append(names, o.Name)
		}
		shown := strings.Join(names, ", ")
		if len(names) == 0 {
			shown = "(none)"
		}
		var where string
		if group == "" {
			where = "presets: "
		} else {
			where = fmt.Sprintf("presets in %q: ", group)
		}
		return req, nil, &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: fmt.Sprintf("no preset %q; %s%s", req.Preset, where, shown),
		}
	}
	// A stored row may still carry a tool name from before the Glob/Grep
	// rename; resolve it through the blueprint registry so the spawn (and the
	// record returned for labels) uses the registered spelling.
	rec.Tools = tools.CanonicalNames(rec.Tools)

	// Kind: the preset supplies it, the request may confirm it, and it may
	// not contradict it — later steps branch on the resolved kind. The one
	// exception is an explicit PresetKindOverride, where the request's kind is
	// authoritative and the preset contributes only what that kind can honour
	// (a model switch carrying a claude preset onto a fundi fork). A script is
	// never overridable in either direction: it has no LLM for the preset's
	// fields to point at, and a script preset's fields mean nothing to an LLM.
	override := req.PresetKindOverride && req.Kind != "" && req.Kind != rec.Kind
	if override && (rec.Kind == presets.KindScript || req.Kind == protocol.KindScript) {
		return req, nil, &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: fmt.Sprintf("preset_kind_override does not apply to a %s preset or spawn", presets.KindScript),
		}
	}
	// target is the kind the child will be; fundiTarget gates the fields only a
	// fundi child honours, which an override never pushes onto another kind.
	target := rec.Kind
	if override {
		target = req.Kind
	}
	fundiTarget := target == presets.KindFundi
	switch {
	case req.Kind == "":
		req.Kind = rec.Kind
	case req.Kind != rec.Kind && !override:
		return req, nil, &connectapi.ControllerError{
			Code: protocol.ErrInvalidArgs,
			Message: fmt.Sprintf("kind %q conflicts with preset %q (kind %q)",
				req.Kind, req.Preset, rec.Kind),
		}
	}

	// A claude preset fixes nothing but model/provider/executor/labels/
	// prompts/budgets: every field that only a fundi child can honour is
	// refused, in this order, so a request that sets several reports the
	// first. mcp_servers applies to claude children too; it is refused for
	// script children with the same wording.
	if target == presets.KindClaude || target == presets.KindScript {
		type fieldCheck struct {
			field string
			set   bool
		}
		checks := []fieldCheck{
			{"thinking", req.Thinking != ""},
			{"tools", req.Tools != ""},
			{"tools", req.NoBuiltinTools},
			{"skills", len(req.Skills) > 0},
			{"skills", req.NoSkills},
		}
		if target == presets.KindScript {
			checks = append(checks,
				fieldCheck{"mcp_servers", len(req.MCPServers) > 0},
				fieldCheck{"mcp_servers", req.NoMCP})
		}
		checks = append(checks,
			fieldCheck{"context_files", req.NoContextFiles},
			fieldCheck{"system_prompt", req.SystemPrompt != ""})
		for _, bad := range checks {
			if bad.set {
				return req, nil, &connectapi.ControllerError{
					Code:    protocol.ErrInvalidArgs,
					Message: fmt.Sprintf("field %q does not apply to a %s preset", bad.field, rec.Kind),
				}
			}
		}
	}
	// A script preset additionally fixes no model/provider: a script child has
	// no LLM to point them at. The request fields are refused by
	// validateScriptSpawn after this runs; a preset could still try to fill
	// them, so refuse here too, where the offending row is named.
	if rec.Kind == presets.KindScript && (rec.Model != "" || rec.Provider != "") {
		return req, nil, &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: fmt.Sprintf("model/provider does not apply to a %s preset", presets.KindScript),
		}
	}

	// Model/provider/thinking: the request wins when non-empty, else the
	// preset's.
	// An override skips model and provider: they name this preset kind's
	// endpoints, which the other kind cannot resolve, and the request supplies
	// its own.
	if !override {
		if req.Provider == "" {
			req.Provider = rec.Provider
		}
		if req.Model == "" {
			req.Model = rec.Model
		}
	}
	if req.Thinking == "" && (!override || fundiTarget) {
		req.Thinking = rec.Thinking
	}

	// Workspace tools: the preset fills only a request that named nothing, the
	// same request-wins rule as model and provider. The value is stored verbatim
	// ("native" included); Spawn's resolveWorkspaceTools is the one place an
	// absent choice, a preset's pin and the daemon's default are decided. Resolved
	// once here, like every other preset field: resume rebuilds from the child's
	// own row and never comes back through this function.
	if req.WorkspaceTools == "" && rec.WorkspaceTools != nil && (!override || target == presets.KindClaude) {
		req.WorkspaceTools = *rec.WorkspaceTools
	}

	// Executor: fill only a request that names nothing at all. A request
	// selector or ref survives; confinement narrowing runs later, unchanged.
	if req.ExecutorSelector == "" && req.ExecutorRef == "" {
		req.ExecutorSelector = rec.Executor
	}

	// Labels: preset labels first, request keys win. A fresh map — neither
	// rec.Labels nor the caller's map may be mutated.
	req.Labels = mergePresetLabels(rec.Labels, req.Labels)

	// System prompt: fixed by the preset. The request may append, not replace.
	if req.SystemPrompt != "" {
		return req, nil, &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: fmt.Sprintf("system_prompt is fixed by preset %q", req.Preset),
		}
	}
	if !override || fundiTarget {
		req.SystemPrompt = rec.SystemPrompt
	}
	req.AppendSystemPrompt = joinNonEmpty(rec.AppendSystemPrompt, req.AppendSystemPrompt)

	// Budgets: a nil request pointer takes a COPY of the preset's — never the
	// record's pointer, which a later mutation of the request would follow
	// back into the record. A non-nil request value is kept as-is; the grant
	// rules later bound it.
	if req.MaxCost == nil && rec.MaxCost != nil {
		v := *rec.MaxCost
		req.MaxCost = &v
	}
	if req.MaxDepth == nil && rec.MaxDepth != nil {
		v := *rec.MaxDepth
		req.MaxDepth = &v
	}
	if req.MaxChildren == nil && rec.MaxChildren != nil {
		v := *rec.MaxChildren
		req.MaxChildren = &v
	}

	// Allowlists. Each is tri-state on the preset (nil = all, non-nil empty =
	// none, else exactly those) and may only be NARROWED by the request.
	// An override applies these only to a fundi target: a claude child honours
	// none of them, and its own spawn refuses them.
	if !override || fundiTarget {
		// Built-in tool names are matched case-insensitively: a request written
		// in another case still matches the preset's canonical list.
		reqTools := tools.CanonicalNames(splitComma(req.Tools))
		toolList, toolOff, err := narrowAllowlist("tools", req.Preset, rec.Tools, reqTools, req.NoBuiltinTools)
		if err != nil {
			return req, nil, &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: err.Error()}
		}
		if rec.Tools == nil && len(toolList) > 0 {
			// An open preset leaves the kind's full tool surface available; a
			// request may pick from it, but only by names that exist.
			for _, name := range toolList {
				if _, ok := tools.DefaultBlueprint.CanonicalName(name); !ok {
					return req, nil, &connectapi.ControllerError{
						Code:    protocol.ErrInvalidArgs,
						Message: fmt.Sprintf("unknown tool %q", name),
					}
				}
			}
		}
		req.Tools = strings.Join(toolList, ",")
		req.NoBuiltinTools = toolOff

		skillList, skillOff, err := narrowAllowlist("skills", req.Preset, rec.Skills, req.Skills, req.NoSkills)
		if err != nil {
			return req, nil, &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: err.Error()}
		}
		req.Skills = skillList
		req.NoSkills = skillOff

		// mcp_servers is not narrowed into one list here: Controller.Spawn builds
		// the child's chain from the preset's set and the request's set as
		// separate links, so a request inside a preset intersects with it.
	}

	// Secrets: the preset fills only a request that named nothing, the same
	// fill-only-when-absent rule the allowlists follow. A nil preset value
	// leaves the field absent so the spawn inherits its spawner's set; a
	// non-nil empty one is "none" and is copied as such. The copy keeps the
	// record's slice out of the request, which later code may mutate.
	if req.Secrets == nil && rec.Secrets != nil {
		set := append([]string{}, rec.Secrets...)
		req.Secrets = &set
	}

	// claude_mcp_servers and claude_tools: the same fill-only-when-absent
	// rule, by pointer so a request's own list (empty included) wins. A kind
	// override applies them only to a claude target, like workspace_tools.
	if (!override || target == presets.KindClaude) && rec.ClaudeMCPServers != nil && req.ClaudeMCPServers == nil {
		set := append([]string{}, rec.ClaudeMCPServers...)
		req.ClaudeMCPServers = &set
	}
	if (!override || target == presets.KindClaude) && rec.ClaudeTools != nil && req.ClaudeTools == nil {
		set := append([]string{}, rec.ClaudeTools...)
		req.ClaudeTools = &set
	}

	// Context files: a preset that disables them cannot be re-enabled by a
	// request; a request that disabled them stays disabled.
	if !override || fundiTarget {
		req.NoContextFiles = req.NoContextFiles || (rec.ContextFiles != nil && !*rec.ContextFiles)
	}

	// Leave req.Pins untouched: those specs are all caller-supplied. The
	// trusted, owner-scoped rec.Pins stays separate until ordered admission,
	// where a missing preset memory and a missing caller memory differ.
	// req.Preset stays set: harmless, nothing downstream reads it.
	if override {
		// The returned record feeds routing resolution and the spawn's labels.
		// Its model and provider belong to the other kind, so they must not
		// reach routing as a base the request's own model merges over.
		rec.Model, rec.Provider = "", ""
	}
	return req, &rec, nil
}

// mergePresetLabels returns a fresh map with preset's entries overlaid by
// req's (request keys win). Neither input is mutated.
func mergePresetLabels(preset, req map[string]string) map[string]string {
	out := make(map[string]string, len(preset)+len(req))
	for k, v := range preset {
		out[k] = v
	}
	for k, v := range req {
		out[k] = v
	}
	return out
}

// joinNonEmpty joins a and b with a blank line, preset text first; empty
// parts are skipped so neither side alone yields a leading or trailing
// separator.
func joinNonEmpty(a, b string) string {
	switch {
	case a == "":
		return b
	case b == "":
		return a
	default:
		return a + "\n\n" + b
	}
}

// narrowAllowlist combines a preset's TRI-STATE allowlist (nil = all,
// non-nil empty = none, else exactly those) with a spawn's request
// (reqOff = none; non-empty reqList = exactly those; neither = no request).
// A request may only NARROW: every requested name must be in a non-nil
// preset list. Returns (list, off): off = none; nil list and !off = all.
func narrowAllowlist(field, preset string, presetList, reqList []string, reqOff bool) ([]string, bool, error) {
	if reqOff {
		return nil, true, nil
	}
	if len(reqList) > 0 {
		if presetList == nil {
			// The preset leaves the kind's default open; the request picks.
			return reqList, false, nil
		}
		for _, name := range reqList {
			if !slices.Contains(presetList, name) {
				allows := "none"
				if len(presetList) > 0 {
					allows = strings.Join(presetList, ", ")
				}
				return nil, false, fmt.Errorf("%s %q is not allowed by preset %q (allows: %s)", field, name, preset, allows)
			}
		}
		return reqList, false, nil
	}
	// No request: the preset's list stands.
	if presetList == nil {
		return nil, false, nil
	}
	if len(presetList) == 0 {
		return nil, true, nil
	}
	return presetList, false, nil
}

// stampPresetLabels records which preset (and which row of it) a child
// was born from. A nil rec stamps nothing.
func stampPresetLabels(labels map[string]string, rec *presets.Record) {
	if rec == nil {
		return
	}
	labels["rafiki/preset"] = rec.Name
	labels["rafiki/preset-id"] = strconv.FormatInt(rec.ID, 10)
}

// putPreset validates and stores spec for ownerUserID, stamping childID as
// written_by_child ("" for the operator). Validation failures wrap
// errPresetInvalid so a surface can tell them from store failures.
//
// A built-in tool name is accepted in any case and stored in its registered
// spelling, so "glob" becomes "Glob" and a later spawn matches the real tool.
//
// A child caller may not set provider_keys: the field is refused when present.
// When omitted, the new version carries the value forward from the latest
// version of that name, deleted versions included, so a delete and recreate
// cannot clear an operator's key choice. A user caller who omits it clears the
// field as with any other preset field.
func (c *Controller) putPreset(ctx context.Context, ownerUserID, childID string, spec presets.Spec) (presets.Record, error) {
	if c.presetStore == nil {
		return presets.Record{}, errors.New("presets unavailable: this daemon has no database")
	}
	if childID != "" && spec.ProviderKeys != nil {
		return presets.Record{}, fmt.Errorf("%w: provider_keys is operator-set and cannot be written by an agent", errPresetInvalid)
	}
	rec := spec.Record()
	if err := presets.Validate(rec); err != nil {
		return presets.Record{}, fmt.Errorf("%w: %w", errPresetInvalid, err)
	}
	if childID != "" && rec.ProviderKeys == nil {
		hist, err := c.presetStore.History(ctx, ownerUserID, rec.Name)
		switch {
		case err == nil && len(hist) > 0:
			rec.ProviderKeys = copyProviderKeysMap(hist[0].ProviderKeys)
		case err != nil && !errors.Is(err, presets.ErrNotFound):
			return presets.Record{}, fmt.Errorf("carry forward provider_keys: %w", err)
		}
	}
	if rec.Tools != nil {
		for _, name := range rec.Tools {
			if _, ok := tools.DefaultBlueprint.CanonicalName(name); !ok {
				return presets.Record{}, fmt.Errorf("%w: unknown tool %q", errPresetInvalid, name)
			}
		}
		rec.Tools = tools.CanonicalNames(rec.Tools)
	}
	for i, pin := range rec.Pins {
		for _, text := range []string{pin.Text, pin.MemoryPath, pin.Why} {
			if err := c.refuseSecretInput(ownerUserID, text); err != nil {
				return presets.Record{}, fmt.Errorf("%w: pins[%d]: %w", errPresetInvalid, i, err)
			}
		}
	}
	rec.WrittenByChild = childID
	return c.presetStore.Put(ctx, ownerUserID, rec)
}

// presetBinding is tools.PresetStore bound to one owner (and, for an
// agent caller, its child id as write attribution). Wave 3 hands it to
// fundi children and to the MCP face.
type presetBinding struct {
	c       *Controller
	owner   string
	childID string
}

func newPresetBinding(c *Controller, ownerUserID, childID string) presetBinding {
	return presetBinding{c: c, owner: ownerUserID, childID: childID}
}

func (b presetBinding) List(ctx context.Context, prefix string) ([]presets.Record, error) {
	if b.c.presetStore == nil {
		return nil, errors.New("presets unavailable: this daemon has no database")
	}
	records, err := b.c.presetStore.List(ctx, b.owner, prefix)
	return b.checkedPresetPins(records), err
}

func (b presetBinding) Get(ctx context.Context, name string) (presets.Record, error) {
	if b.c.presetStore == nil {
		return presets.Record{}, errors.New("presets unavailable: this daemon has no database")
	}
	rec, err := b.c.presetStore.Get(ctx, b.owner, name)
	return b.checkedPresetPins([]presets.Record{rec})[0], err
}

func (b presetBinding) History(ctx context.Context, name string) ([]presets.Record, error) {
	if b.c.presetStore == nil {
		return nil, errors.New("presets unavailable: this daemon has no database")
	}
	records, err := b.c.presetStore.History(ctx, b.owner, name)
	return b.checkedPresetPins(records), err
}

func (b presetBinding) Put(ctx context.Context, spec presets.Spec) (presets.Record, error) {
	return b.c.putPreset(ctx, b.owner, b.childID, spec)
}

func (b presetBinding) Delete(ctx context.Context, name string) error {
	if b.c.presetStore == nil {
		return errors.New("presets unavailable: this daemon has no database")
	}
	return b.c.presetStore.Delete(ctx, b.owner, name)
}

// childPresetBinding is what a PARENTED child gets instead of the owner's
// binding: the read verbs pass through — preset names and metadata are the
// same read-only, non-scoped facts Connect's anyCaller grants a child
// credential on ListPresets/GetPreset — but AUTHORING refuses. Presets are the
// operator's: the CLI, or a top-level child the operator launched and drives
// (topLevelChild). A child spawned by another agent must never shadow,
// latest-live-wins, whatever preset the operator's next spawn resolves.
//
// The refusal is an ERROR, not a declined tool: the tool stays listed so the
// model reads the rule it violated, and every surface wrapping this binding
// sees one sentence naming who may author presets.
type childPresetBinding struct {
	presetBinding
}

var _ tools.PresetStore = childPresetBinding{}

// errPresetChildAuthoring is the child-caller refusal for preset
// put/delete. It names the rule, never the caller's credential value.
var errPresetChildAuthoring = errors.New("presets are operator-authored: a child spawned by another agent may read presets but never put or delete them; only the CLI or a top-level session may")

func (b childPresetBinding) Put(ctx context.Context, spec presets.Spec) (presets.Record, error) {
	return presets.Record{}, errPresetChildAuthoring
}

func (b childPresetBinding) Delete(ctx context.Context, name string) error {
	return errPresetChildAuthoring
}

// topLevelChild reports whether childID names a known child with no parent:
// one the operator launched directly, which acts for its owner rather than
// for another agent. An unknown id is not top-level — the question fails
// closed onto the narrower binding.
func topLevelChild(st *childstore.Store, childID string) bool {
	if childID == "" {
		return false
	}
	if _, ok := st.Get(childID); !ok {
		return false
	}
	_, parented := st.ParentOf(childID)
	return !parented
}

// presetStoreForChild is the preset binding a child caller gets: a top-level
// child authors under its owner, stamped as the writer; a parented one gets
// the read-only childPresetBinding.
func (c *Controller) presetStoreForChild(ownerUserID, childID string) tools.PresetStore {
	b := newPresetBinding(c, ownerUserID, childID)
	if topLevelChild(c.st, childID) {
		return b
	}
	return childPresetBinding{b}
}

// checkedPresetPins returns a fresh copy of records with two read-time
// normalizations: a stored pin that has become secret is withheld, and stored
// tool names are rendered in the blueprint registry's canonical spelling so a
// client (which derives its tool checklist from preset rows) never seeds the
// checklist with a retired lowercase name. The store is never rewritten.
func (b presetBinding) checkedPresetPins(records []presets.Record) []presets.Record {
	records = slices.Clone(records)
	for i := range records {
		records[i].Tools = tools.CanonicalNames(records[i].Tools)
		for _, pin := range records[i].Pins {
			if b.c.refuseSecretInput(b.owner, pin.Text) != nil || b.c.refuseSecretInput(b.owner, pin.MemoryPath) != nil || b.c.refuseSecretInput(b.owner, pin.Why) != nil {
				records[i].Pins = nil
				break
			}
		}
	}
	return records
}
