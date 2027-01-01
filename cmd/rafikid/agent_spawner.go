package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/modelquery"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/tags"
	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/users"
)

// controllerSpawner implements tools.AgentSpawner for one child.
//
// selfID is closed over at construction and never arrives as an argument.
// That is the whole design: §1.2's rule is not "the check runs in the daemon"
// — fundi children run in-process, so tool and daemon share an address space —
// it is "the check reads stored state, never a tool argument". A self id in a
// method signature is a tool argument one refactor away from being one.
type controllerSpawner struct {
	c      *Controller
	selfID string
	// runner overrides the send-step runner; nil means the Controller's own.
	runner connectapi.SendStepRunner
}

func (s *controllerSpawner) steps() connectapi.SendStepRunner {
	if s.runner != nil {
		return s.runner
	}
	return newSendStepRunner(s.c)
}

func newControllerSpawner(c *Controller, selfID string) *controllerSpawner {
	return &controllerSpawner{c: c, selfID: selfID}
}

// killWaitTimeout bounds the wait for cm.Remove after a Kill. A kill is not
// complete when Shutdown returns — the status only reads "exited" once
// handleChildExit has run on monitorChild's goroutine, and cm.Remove is its
// last step. Reporting a kill as done before that is what made the lifecycle
// integration tests look like flakes for months.
const killWaitTimeout = 10 * time.Second

// errNotDescendant is returned by every verb that names another child.
func (s *controllerSpawner) errNotDescendant(target string) error {
	return fmt.Errorf(
		"agent %s is not a descendant of yours; you may only view, steer or kill agents you spawned (or that they spawned). Use agent_list to see your subtree",
		target)
}

// authorize is the single gate. It reads the stored parent chain via
// childstore.IsDescendant, which walks real labels rather than trusting the
// rafiki/root cache, and refuses the caller's own id (a child is not a
// descendant of itself) and any unknown id.
func (s *controllerSpawner) authorize(target string) error {
	if target == "" {
		return errors.New("agent id is required")
	}
	if !s.c.st.IsDescendant(s.selfID, target) {
		return s.errNotDescendant(target)
	}
	return nil
}

// authorizeRead is the READ gate: any agent the caller's owner owns, not only
// its own subtree. It reads stored state through canReadChild, which admits a
// descendant, or a target resolving to the caller's own non-empty owner, and
// refuses everything else — a foreign owner, an unknown id and a lineage with
// no owner — with the one identical sentence.
//
// It is deliberately NOT authorize: reads widen to the owner, acts do not, so
// View and agent messages share the read boundary. Kill, SetBudget and
// SetRouting keep authorize.
func (s *controllerSpawner) authorizeRead(target string) error {
	if target == "" {
		return errors.New("agent id is required")
	}
	if !s.c.canReadChild(s.selfID, target) {
		return fmt.Errorf(notReadableText, target)
	}
	return nil
}

// subtreeList is the pre-existing listing: the caller's descendants, nearest
// first. InSubtree stays nil — this is the default scope, where "in your
// subtree" is true of every row and so says nothing.
func (s *controllerSpawner) subtreeList() []tools.AgentInfo {
	snaps := s.c.st.Descendants(s.selfID)
	out := make([]tools.AgentInfo, 0, len(snaps))
	for _, snap := range snaps {
		out = append(out, s.infoFor(snap))
	}
	// Nearest first, then newest first within a depth, so a coordinator's own
	// workers head the list and their reviewers follow.
	sortAgents(out)
	return out
}

// List answers agent_list for a child caller. The subtree scope is the
// pre-existing body; the owner scope adds the caller's owner's other agents
// AFTER the subtree, marked InSubtree false and at depth 0, because they are
// not nodes beneath the caller and indenting them as if they were would be a
// fabricated position in the tree.
func (s *controllerSpawner) List(_ context.Context, opts tools.ListOpts) ([]tools.AgentInfo, error) {
	if opts.Scope != tools.ListScopeOwner {
		return s.subtreeList(), nil
	}
	subtree, others, ok := s.c.ownedSnapshots(s.selfID)
	if !ok {
		// An ownerless caller (no owner anywhere in its lineage) has no owner
		// scope at all, so it falls back to the subtree alone — still marked,
		// because the rows ARE in its subtree and the caller asked for a scope
		// it cannot widen.
		out := s.subtreeList()
		for i := range out {
			out[i].InSubtree = boolPtr(true)
		}
		return out, nil
	}
	out := make([]tools.AgentInfo, 0, len(subtree)+len(others))
	for _, snap := range subtree {
		info := s.infoFor(snap)
		info.InSubtree = boolPtr(true)
		out = append(out, info)
	}
	sortAgents(out)
	// ownedSnapshots' own order is kept: newest first, ties by child id.
	for _, snap := range others {
		info := snapshotInfo(snap, 0)
		info.InSubtree = boolPtr(false)
		out = append(out, info)
	}
	return out, nil
}

func boolPtr(v bool) *bool { return &v }

func (s *controllerSpawner) infoFor(snap childstore.Snapshot) tools.AgentInfo {
	snap.Status = s.c.publishedChildStatus(snap.ChildID, snap.Status)
	return snapshotInfo(snap, s.hopsTo(snap.ChildID))
}

// snapshotInfo renders one childstore row as the tool-facing AgentInfo, with
// depth supplied by the caller: controllerSpawner passes hops from its own
// binding, userSpawner passes the child's absolute depth in the daemon's
// forest.
func snapshotInfo(snap childstore.Snapshot, depth int) tools.AgentInfo {
	// An indeterminate depth (AbsoluteDepth's refuse sentinel for a parent
	// chain that cannot be walked to a root) is a display-only problem here:
	// RenderAgents indents by Depth and panics on a negative count, and
	// sortAgents would file the child above top-level agents. Clamp it to the
	// root level rather than crash or render a fabricated number; admission
	// paths refuse instead (see checkDepth).
	if depth < 0 {
		depth = 0
	}
	return tools.AgentInfo{
		ChildID: snap.ChildID,
		Name:    snap.Name,
		Model:   joinModel(snap.Provider, snap.Model),
		Status:  string(snap.Status),
		Kind:    snap.Kind,
		Cwd:     snap.Cwd,
		Depth:   depth,
		Task:    snap.Labels[labelTaskHandle],
	}
}

// hopsTo counts parent links from childID up to selfID. Returns 0 when the
// chain does not reach selfID, which authorize has already excluded on every
// caller path.
func (s *controllerSpawner) hopsTo(childID string) int {
	cur := childID
	for hops := 1; hops <= 64; hops++ {
		parent, ok := s.c.st.ParentOf(cur)
		if !ok {
			return 0
		}
		if parent == s.selfID {
			return hops
		}
		cur = parent
	}
	return 0
}

func sortAgents(a []tools.AgentInfo) {
	sort.SliceStable(a, func(i, j int) bool {
		if a[i].Depth != a[j].Depth {
			return a[i].Depth < a[j].Depth
		}
		return a[i].ChildID > a[j].ChildID // ULID prefix: newest first
	})
}

// Models answers agent_models. The alias rows come from the caller's owner,
// read off the spawning child itself: a child has no Connect identity on this
// path, so its OWN lineage is what names whose aliases it may see.
func (s *controllerSpawner) Models(ctx context.Context, q tools.ModelQuery) ([]tools.ModelInfo, error) {
	return spawnerModels(ctx, s.c, s.selfOwner(), q)
}

// selfOwner resolves the owner this spawner's child acts as, and "" is a real
// answer rather than a failure. OwnerUserIDForChild answers ("", false) when the
// child's WHOLE ancestry has no owner — a daemon with zero users, where the unix
// socket is local trust — and that "" is exactly the NULL-owner (SQL NULL) case
// the tag store is keyed on, which the tag authority reads as the daemon's own
// local trust. Refusing it would break tag creation on an unowned daemon. A
// genuinely missing child is not distinguishable here and does not matter: the
// caller IS the child, so a child with no row has no tools to call.
func (s *controllerSpawner) selfOwner() string {
	owner, _ := s.c.OwnerUserIDForChild(s.selfID)
	return owner
}

// spawnerModels backs the Models verb for every AgentSpawner implementation.
//
// It reads ListModelRows, not ListModels: the row path is served from the
// daemon's already-warm routing catalog, carries price/context/score, and
// applies filterRowsForKind -- so a claude child is never offered an
// OpenRouter id it cannot resolve. ListModels would instead run a SECOND
// OpenRouter fetch with its own cache and TTL in the same process, and hand
// back bare ids.
//
// Filtering and ordering go through pkg/modelquery, shared with the cockpit's
// picker, so both surfaces agree on the three absence rules: a bound admits a
// row the catalog cannot answer for, an absent value sorts last in BOTH
// directions, and unknown capability is kept rather than read as "no".
func spawnerModels(ctx context.Context, c *Controller, ownerUserID string, q tools.ModelQuery) ([]tools.ModelInfo, error) {
	rows, err := c.ListModelRows(ctx, ownerUserID, "", q.Kind)
	if err != nil {
		return nil, err
	}

	pb := make([]*rafikiv1.ModelRow, 0, len(rows))
	for _, r := range rows {
		pb = append(pb, connectapi.ToProtoModel(r))
	}

	bounds := modelBounds(q)
	keep := pb[:0]
	for _, r := range pb {
		if !modelquery.AdmitsAll(bounds, r) {
			continue
		}
		if !admitsNeeds(r, q.Needs) {
			continue
		}
		keep = append(keep, r)
	}
	pb = keep

	if q.Sort != "" {
		f, ok := modelquery.ParseField(q.Sort)
		if !ok {
			return nil, fmt.Errorf("unknown sort %q", q.Sort)
		}
		modelquery.Sort(pb, []modelquery.SortKey{{Field: f, Desc: modelquery.BiggerIsBetter(f)}})
	}

	out := make([]tools.ModelInfo, 0, len(pb))
	for _, r := range pb {
		out = append(out, toolModelInfo(r))
	}
	return out, nil
}

// modelBounds turns the tool's plain numeric limits into shared constraints.
// Prices arrive per MILLION tokens, which is the unit modelquery works in.
func modelBounds(q tools.ModelQuery) map[modelquery.Field]modelquery.Bound {
	bounds := map[modelquery.Field]modelquery.Bound{}
	if q.MaxInUSD != nil {
		v := *q.MaxInUSD
		bounds[modelquery.FieldPromptUSD] = modelquery.Bound{Max: &v}
	}
	if q.MaxOutUSD != nil {
		v := *q.MaxOutUSD
		bounds[modelquery.FieldCompletionUSD] = modelquery.Bound{Max: &v}
	}
	if q.MinContext != nil {
		v := float64(*q.MinContext)
		bounds[modelquery.FieldContext] = modelquery.Bound{Min: &v}
	}
	return bounds
}

// admitsNeeds applies the capability requirements. A model the catalog cannot
// answer for is KEPT: unknown is not "no", and treating it as no hides every
// locally-served model, none of which has a catalog entry.
func admitsNeeds(r *rafikiv1.ModelRow, needs []string) bool {
	for _, n := range needs {
		var got modelquery.Support
		switch strings.ToLower(n) {
		case "tools":
			got = modelquery.Tools(r)
		case "vision":
			got = modelquery.Vision(r)
		case "reasoning":
			got = modelquery.Reasoning(r)
		default:
			return false // validated in the tool; refuse rather than ignore
		}
		if got == modelquery.SupportNo {
			return false
		}
	}
	return true
}

// toolModelInfo copies a row onto the tool-facing type. Pointers are copied
// through as-is: presence is decided by the catalog, never re-derived, and a
// > 0 guard here would turn a reported zero into absent.
func toolModelInfo(r *rafikiv1.ModelRow) tools.ModelInfo {
	m := tools.ModelInfo{
		ID:       r.GetId(),
		Provider: r.GetProvider(),
		Name:     r.GetName(),
		Tools:    modelquery.Tools(r).String(),
		Vision:   modelquery.Vision(r).String(),
	}
	if r.ContextWindow != nil {
		v := int(*r.ContextWindow)
		m.ContextWindow = &v
	}
	if r.MaxCompletionTokens != nil {
		v := int(*r.MaxCompletionTokens)
		m.MaxCompletionTokens = &v
	}
	m.PromptUSD = r.PromptUsd
	m.CompletionUSD = r.CompletionUsd
	m.CacheReadUSD = r.CacheReadUsd
	m.IntelligenceIndex = r.IntelligenceIndex
	m.CodingIndex = r.CodingIndex
	m.AgenticIndex = r.AgenticIndex
	return m
}

// View renders a readable agent's transcript: the newest page by default, or
// the page, entry or search spec names. authorizeRead runs FIRST, before any
// load, render or cursor parse — the gate must not depend on arguments — and
// admits any agent the caller's owner owns, not only its descendants.
func (s *controllerSpawner) View(ctx context.Context, spec tools.ViewSpec) (string, error) {
	if err := s.authorizeRead(spec.ChildID); err != nil {
		return "", err
	}
	return s.c.viewTranscript(spec, true)
}

func (s *controllerSpawner) Send(ctx context.Context, spec tools.SendSpec) (tools.SendResult, error) {
	var wrap func(string) (string, error)
	sender, found := s.c.sendSenderSnapshot(s.selfID)
	asAgent, err := classifySendSender(sender, found)
	if err != nil {
		return tools.SendResult{}, err
	}
	if !asAgent {
		if err := s.authorize(spec.ChildID); err != nil {
			return tools.SendResult{}, err
		}
		spec.Steps = defaultSendSites(spec.Steps, protocol.StepSiteChild)
	} else {
		spec.Steps = defaultSendSites(spec.Steps, protocol.StepSiteSender)
		if err := s.c.authorizeAgentSend(s.selfID, spec.ChildID, inbox.ModeSteer, spec.Steps); err != nil {
			return tools.SendResult{}, err
		}
		// The agent-message wrapper is the same one the Connect send path uses,
		// so both routes refuse a pasted secret value in exactly one place
		// (agentMessageText). A fundi child's own agent_send tool and a child
		// credential's mounted MCP face both arrive here.
		wrap = func(text string) (string, error) { return s.c.agentMessageText(s.selfID, text) }
	}
	if err := s.c.refuseNativeSend(spec.ChildID); err != nil {
		return tools.SendResult{}, err
	}
	if spec.Message == "" && (wrap == nil || len(spec.Steps) == 0) {
		return tools.SendResult{}, errors.New("message is required")
	}
	frame, result, err := buildSendFrame(ctx, s.steps(), s.selfID, spec, wrap)
	if err != nil {
		return tools.SendResult{}, err
	}
	// The message is caused by the sender's open turn. The link is armed only
	// once the target's inbox accepts the message, so a refused send leaves
	// nothing to attach to a later turn. A sender with no open turn yields an
	// invalid span context and no link.
	cause := sendCause{sc: s.c.trace.TurnSpanContext(s.selfID), reason: "send"}
	if wrap != nil && s.c.inbox != nil {
		// A message to a target this agent is not an ancestor of is a peer
		// row: debounced, wake-limited, and named back to the sender by its
		// row id because it is queued, not delivered.
		if in, ok := inboundFromFrame(spec.ChildID, frame); ok {
			if s.c.routeAgentMessage(s.selfID, &in); in.Source == inbox.PeerSource {
				id, err := s.c.acceptAndDeliver(withSendCause(ctx, cause), in)
				if err != nil {
					return tools.SendResult{}, err
				}
				result.MessageID = id
				return result, nil
			}
		}
	}
	// sendCaused accepts and delivers under its own detached deadline, so a
	// caller that gives up after the row commits does not skip delivery.
	if err := s.c.sendCaused(spec.ChildID, frame, cause); err != nil {
		return tools.SendResult{}, err
	}
	return result, nil
}

func (s *controllerSpawner) Kill(ctx context.Context, childID string) error {
	if err := s.authorize(childID); err != nil {
		return err
	}
	// Marked before Kill is called, not after: handleChildExit can run on
	// monitorChild's goroutine at any point during Kill's blocking wait for
	// cm.Remove, so the marker must already be visible before that race
	// window opens. The audience is the child's PARENT — this spawner speaks
	// for a coordinator killing its own subagent, and the parent's settlement
	// fragment is what the agent_kill result already answered. See
	// self_kill.go for what reads it.
	s.c.selfKilled.set(childID, killMark{parent: true})
	if _, err := s.c.Kill(ctx, childID, 0, 0); err != nil {
		// No shutdown completed (child not found/already exited, or Shutdown
		// itself failed) — no exit is coming from this attempt, so the
		// marker must not linger to suppress some later, unrelated one.
		s.c.selfKilled.take(childID)
		return err
	}
	// Kill already waits for cm.Remove internally, but a caller that reads
	// on-disk or store state immediately afterwards needs the guarantee
	// restated here rather than inferred.
	if !waitForChildRemoval(s.c.cm, childID, killWaitTimeout) {
		return fmt.Errorf("agent %s did not finish shutting down within %s", childID, killWaitTimeout)
	}
	return nil
}

// SetBudget applies a partial budget change to childID. Unlike authorize
// (used by View/Send/Kill, which permits ANY descendant), this requires
// DIRECT parentage, enforced entirely inside Controller.SetChildBudget,
// which takes both the caller's and the target's id and is the single
// authority point for this whole feature. This method is deliberately thin:
// it does not duplicate that ownership check, only the empty-id guard every
// other steering verb's authorize() also applies, for the same error-message
// quality (see errNotDescendant's sibling messages).
func (s *controllerSpawner) SetBudget(ctx context.Context, childID string, change protocol.BudgetChange) error {
	if childID == "" {
		return errors.New("agent id is required")
	}
	return s.c.SetChildBudget(ctx, s.selfID, childID, change)
}

// SetRouting steers childID's routing with CHILD authority: the caller is the
// spawner's own selfID, and Controller.SetChildRouting — the single authority
// point for steering a child's routing — enforces subtree membership and the
// child-provenance only= refusal itself. This method deliberately duplicates
// neither check, and never reaches SetChildRoutingAsOperator: that is a
// control-plane verb for an operator identity, not this agent-facing tool. It
// applies the same empty-id guard every other steering verb does, for the same
// error-message quality (see errNotDescendant's sibling messages).
func (s *controllerSpawner) SetRouting(ctx context.Context, childID, spec string) (string, error) {
	if childID == "" {
		return "", errors.New("agent id is required")
	}
	return s.c.SetChildRouting(ctx, s.selfID, childID, spec)
}

// Tag creates or moves a tag with CHILD authority: the caller is this
// spawner's own child, so a tag's creator and its lineage root are read from
// stored state and can never be asserted by the tool argument. A create that
// names no source child marks THIS child — "default: you" — while a move
// leaves ChildID empty so the tag keeps the conversation it already points
// into.
func (s *controllerSpawner) Tag(ctx context.Context, spec tools.TagSpec) (tools.TagInfo, error) {
	in, err := tagInputFromSpec(spec)
	if err != nil {
		return tools.TagInfo{}, err
	}
	if in.TagID == "" && in.ChildID == "" {
		in.ChildID = s.selfID
	}
	return tagWith(ctx, s.c, connectapi.TagCaller{Owner: users.Identity{UserID: s.selfOwner()}, ChildID: s.selfID}, in)
}

// Untag tombstones a tag. Authority is the tag manager's: only the creator, an
// ancestor of the creator, or a user credential may.
func (s *controllerSpawner) Untag(ctx context.Context, tagID string) error {
	return untagWith(ctx, s.c, connectapi.TagCaller{Owner: users.Identity{UserID: s.selfOwner()}, ChildID: s.selfID}, tagID)
}

// Tags lists the tags this child may fork from, nearest scope first, or one
// tag's history when q.TagID is set.
func (s *controllerSpawner) Tags(ctx context.Context, q tools.TagQuery) ([]tools.TagInfo, error) {
	return tagsWith(ctx, s.c, connectapi.TagCaller{Owner: users.Identity{UserID: s.selfOwner()}, ChildID: s.selfID}, q)
}

// tagManagerFor is the daemon's tag manager over the same store the Connect
// Tag RPCs serve, so a tool and an RPC see one tag table. A daemon with no
// database has none, and answers the same unavailable error the RPC does
// rather than nil-panicking.
func tagManagerFor(c *Controller) (connectapi.TagManager, error) {
	if c.tagStore == nil {
		return nil, tagUnavailableErr()
	}
	return newTagManager(c, c.tagStore), nil
}

// tagInputFromSpec maps the tool's argument shape onto the manager's. Scope is
// parsed here and an unknown spelling is REFUSED: the manager reads the zero
// scope as "unspecified", which means lineage on a create, so passing a typo
// through would silently widen or narrow who can fork from the tag.
func tagInputFromSpec(spec tools.TagSpec) (connectapi.TagInput, error) {
	in := connectapi.TagInput{
		Name:         spec.Name,
		ChildID:      spec.ChildID,
		Cursor:       spec.Cursor,
		Note:         spec.Note,
		TagID:        spec.TagID,
		ExpectNodeID: spec.ExpectNodeID,
		Replace:      spec.Replace,
	}
	if spec.Scope == "" {
		return in, nil
	}
	scope, err := tags.ParseScope(spec.Scope)
	if err != nil {
		return connectapi.TagInput{}, fmt.Errorf("scope must be lineage, tree or owner: %w", err)
	}
	in.Scope = scope
	return in, nil
}

// tagWith, untagWith and tagsWith are the three verbs every AgentSpawner
// implementation shares: resolve the manager, call it with the binding's own
// caller, and render the stored rows onto the tool-facing type.
func tagWith(ctx context.Context, c *Controller, caller connectapi.TagCaller, in connectapi.TagInput) (tools.TagInfo, error) {
	m, err := tagManagerFor(c)
	if err != nil {
		return tools.TagInfo{}, err
	}
	t, err := m.Tag(ctx, caller, in)
	if err != nil {
		return tools.TagInfo{}, err
	}
	return tagInfo(t), nil
}

func untagWith(ctx context.Context, c *Controller, caller connectapi.TagCaller, tagID string) error {
	if tagID == "" {
		return errors.New("tag id is required")
	}
	m, err := tagManagerFor(c)
	if err != nil {
		return err
	}
	return m.Untag(ctx, caller, tagID)
}

func tagsWith(ctx context.Context, c *Controller, caller connectapi.TagCaller, q tools.TagQuery) ([]tools.TagInfo, error) {
	m, err := tagManagerFor(c)
	if err != nil {
		return nil, err
	}
	// The same bound the Connect handler applies: a model that omits `limit` gets
	// the default 50, not the store's 2000-row ceiling.
	limit, err := connectapi.ResolveTagListLimit(q.Limit)
	if err != nil {
		return nil, err
	}
	rows, err := m.ListTags(ctx, caller, q.NamePrefix, limit, q.TagID)
	if err != nil {
		return nil, err
	}
	out := make([]tools.TagInfo, 0, len(rows))
	for _, t := range rows {
		out = append(out, tagInfo(t))
	}
	return out, nil
}

// tagInfo renders one stored tag version onto the tool-facing type. Current is
// decided from the row's own tombstones: a history listing carries the
// superseded versions too, and only one of them is live.
func tagInfo(t tags.Tag) tools.TagInfo {
	return tools.TagInfo{
		TagID:     t.TagID,
		Name:      t.Name,
		Scope:     t.Scope.String(),
		ScopeRoot: t.ScopeRoot,
		ChildID:   t.SourceChildID,
		NodeID:    t.NodeID,
		Ordinal:   t.Ordinal,
		Creator:   t.CreatorChildID,
		Note:      t.Note,
		CreatedAt: t.CreatedAt,
		Current:   t.SupersededAt == nil && t.DeletedAt == nil,
	}
}

// forkFromRequest copies the tool's fork block onto the wire shape. A nil spec
// stays nil: "no fork", never "a fork from nobody".
func forkFromRequest(spec *tools.ForkFromSpec) *protocol.ForkFrom {
	if spec == nil {
		return nil
	}
	return &protocol.ForkFrom{ChildID: spec.ChildID, Cursor: spec.Cursor}
}

// spawnKind resolves a spec's child kind: the caller's choice, else the fundi
// default. The default applies ONLY when no preset is named — with a preset
// an empty kind stays empty so the controller's applyPreset takes the kind
// from the preset (and still refuses a request kind that contradicts it);
// defaulting it here first would turn every preset spawn into a fundi spawn.
func spawnKind(spec tools.SpawnSpec) string {
	if spec.Preset != "" {
		return spec.Kind
	}
	if spec.Kind == "" {
		return protocol.KindFundi
	}
	return spec.Kind
}

// applySpawnSpecShaping copies the notify policy, the preset name, the tri-state shaping
// requests, and the two spawn-generic identity fields pymodule_start adds
// (the script spec and user labels) from spec onto req. nil means "no
// request"; a non-nil empty list means "none". Script and Labels carry
// through verbatim: the controller validates both (a script kind requires a
// spec; the rafiki/ prefix and the owner key are reserved on labels).
func applySpawnSpecShaping(req *protocol.SpawnRequest, spec tools.SpawnSpec) {
	req.Pins = spec.Pins
	req.Preset = spec.Preset
	req.Thinking = spec.Thinking
	req.AppendSystemPrompt = spec.AppendSystemPrompt
	req.Script = spec.Script
	req.Labels = spec.Labels
	req.Notify = spec.Notify
	if spec.Tools != nil {
		if len(*spec.Tools) == 0 {
			req.NoBuiltinTools = true
		} else {
			req.Tools = strings.Join(*spec.Tools, ",")
		}
	}
	if spec.Skills != nil {
		if len(*spec.Skills) == 0 {
			req.NoSkills = true
		} else {
			req.Skills = *spec.Skills
		}
	}
	if spec.MCPServers != nil {
		if len(*spec.MCPServers) == 0 {
			req.NoMCP = true
		} else {
			req.MCPServers = *spec.MCPServers
		}
	}
	// claude_mcp_servers and claude_tools ride as pointers: nil is "no
	// request" (the spawn default applies) and a non-nil empty one is "none".
	// The controller refuses either field on a kind other than claude.
	if spec.ClaudeMCPServers != nil {
		set := append([]string{}, (*spec.ClaudeMCPServers)...)
		req.ClaudeMCPServers = &set
	}
	if spec.ClaudeTools != nil {
		set := append([]string{}, (*spec.ClaudeTools)...)
		req.ClaudeTools = &set
	}
	if spec.ContextFiles != nil && !*spec.ContextFiles {
		req.NoContextFiles = true
	}
	req.Prefill = spec.Prefill
	// The spawn-block sandbox rides through verbatim: it is the new child's
	// container description, and the daemon validates it (host paths bounded by
	// the launcher's roots, resources clamped for a child) in Controller.Spawn.
	req.Sandbox = spec.Sandbox
}

// Spawn creates a descendant. ParentChildID is the caller's own id, taken
// from the binding — never from spec — so an agent cannot spawn into another
// subtree.
//
// The owner identity rides from the caller's own stored row, not from an
// empty identity: a user credential's spawn stamps owner_user_id directly,
// while an agent's spawn would otherwise leave every descendant's row
// unattributed — which is what made an agent-spawned child's own MCP secret
// unresolvable (ChildForMCPToken refuses an unowned row) and its fundi
// conversation unattributed. The subtree belongs to one user; each spawner
// hands its row's id down, so the stamp recurses. An anonymous lineage (no
// owner anywhere) stays empty, and attestOwner's display-only owner LABEL
// still comes from the parent chain for parented spawns regardless.
//
// The task assignment rides along INSIDE SpawnRequest rather than being a
// follow-up Assign call. Two reasons: a separate call leaves a window where a
// row is assigned to a child that has not started, and a spawn refused by a
// limit (phase 05) would need a compensating write to undo it. Controller.Spawn
// assigns only after the child is registered, so a refusal writes nothing.
func (s *controllerSpawner) Spawn(ctx context.Context, spec tools.SpawnSpec) (tools.AgentInfo, error) {
	kind := spawnKind(spec)
	self, ok := s.c.st.Get(s.selfID)
	if !ok {
		return tools.AgentInfo{}, fmt.Errorf("spawning agent %s is not registered", s.selfID)
	}
	cwd := spec.Cwd
	if cwd == "" {
		cwd = self.Cwd
	}
	req := agentSpawnRequest(kind, cwd, s.selfID, spec)
	// The owner id is the caller's own row's, read from the same fetch that
	// supplied Cwd: stored state, never a tool argument. An empty id is the
	// anonymous-chain shape and stamps nothing, exactly as an empty identity
	// used to.
	res, spawnLink, err := s.c.spawnLinked(ctx, req, users.Identity{UserID: self.OwnerUserID})
	if err != nil {
		return tools.AgentInfo{}, err
	}
	if spec.Prompt != "" {
		frame, mErr := json.Marshal(map[string]string{"type": "prompt", "message": spec.Prompt})
		if mErr != nil {
			return tools.AgentInfo{}, mErr
		}
		if sErr := s.c.Send(res.ChildID, frame); sErr != nil {
			spawnLink.Withdraw()
			return tools.AgentInfo{}, fmt.Errorf("agent %s started but its prompt could not be delivered: %w", res.ChildID, sErr)
		}
	}
	snap, _ := s.c.st.Get(res.ChildID)
	return s.infoFor(snap), nil
}

// labelTaskHandle records the ledger handle a child was spawned to work on.
// Daemon-stamped at spawn under the reserved rafiki/ prefix, so a child cannot
// rewrite its own assignment.
const labelTaskHandle = "rafiki/task"

// unused import guard for the tasks package until Task 3 lands.
var _ tasks.Status

// agentSpawnRequest maps a SpawnSpec onto the framed request. Extracted so the
// field mapping is testable without a Controller behind it.
func agentSpawnRequest(kind, cwd, selfID string, spec tools.SpawnSpec) protocol.SpawnRequest {
	req := protocol.SpawnRequest{
		Kind:             kind,
		Name:             spec.Name,
		Model:            spec.Model,
		Cwd:              cwd,
		ParentChildID:    selfID,
		Task:             spec.Task,
		MaxDepth:         spec.MaxDepth,
		MaxCost:          spec.MaxCost,
		MaxChildren:      spec.MaxChildren,
		ExecutorSelector: spec.ExecutorSelector,
		Executors:        spec.Executors,
		WorkspaceMode:    spec.WorkspaceMode,
		ForkFrom:         forkFromRequest(spec.ForkFrom),
		FromTag:          spec.FromTag,
		// A model that asks for a name one of its live workers already has
		// gets name-2 rather than a refusal it can do nothing useful with. Set
		// HERE only: every operator surface refuses a taken name.
		SuffixNameOnConflict: true,
		SpawnedByAgent:       true,
	}
	applySpawnSpecShaping(&req, spec)
	return req
}
