package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/users"
)

// userSpawner implements tools.AgentSpawner for one authenticated USER.
//
// owner is closed over at construction and never arrives as an argument, for
// the same reason controllerSpawner's selfID is: an id in a method signature
// is one refactor away from being a tool argument, and a tool argument is
// produced by an LLM that can be prompt-injected.
//
// List, View, Send, Kill, SetBudget and SetRouting apply the Control owner
// guard (connect_ownerguard.go) for a non-admin user, so this surface and
// Connect refuse the same targets with the same error. An admin user keeps
// unrestricted authority.
type userSpawner struct {
	c     *Controller
	owner users.Identity
	// runner overrides the send-step runner; nil means the Controller's own.
	runner connectapi.SendStepRunner
}

func (s *userSpawner) steps() connectapi.SendStepRunner {
	if s.runner != nil {
		return s.runner
	}
	return newSendStepRunner(s.c)
}

var _ tools.AgentSpawner = (*userSpawner)(nil)

func newUserSpawner(c *Controller, owner users.Identity) *userSpawner {
	return &userSpawner{c: c, owner: owner}
}

// ownerGuard binds the caller exactly as Control binds a user credential
// (Controller.ownerGuardFor): nil for an admin, otherwise a guard on the
// user's id. A non-admin identity with an empty user id gets a guard that
// owns nothing, never the admin's unrestricted authority.
func (s *userSpawner) ownerGuard() connectapi.OwnerGuard {
	if s.owner.IsAdmin {
		return nil
	}
	return ownerGuard{c: s.c, userID: s.owner.UserID}
}

// authorizeTarget runs before any target-dependent validation or effect, so a
// non-admin caller learns nothing about an id it does not own: a foreign, an
// unknown and an unowned id all get the owner guard's one refusal.
func (s *userSpawner) authorizeTarget(childID string) error {
	if childID == "" {
		return errors.New("agent id is required")
	}
	if g := s.ownerGuard(); g != nil {
		return g.Authorize(childID)
	}
	return nil
}

// List reports the children the caller may see (every child for an admin,
// owned children for anyone else) at absolute depth rather than hops from a
// binding: an MCP caller is not a node in the tree, so "hops from me" is
// undefined, while "depth in the daemon's forest" renders the same nesting
// `rafiki list` shows.
//
// opts.Scope is ignored: owner scope adds nothing to a user's list, and
// InSubtree stays nil because "in your subtree" is meaningless for a caller
// with no position in the tree.
func (s *userSpawner) List(context.Context, tools.ListOpts) ([]tools.AgentInfo, error) {
	snaps := s.c.st.List()
	out := make([]tools.AgentInfo, 0, len(snaps))
	g := s.ownerGuard()
	for _, snap := range snaps {
		if g != nil && !g.Owns(snap.ChildID) {
			continue
		}
		out = append(out, snapshotInfo(snap, s.c.st.AbsoluteDepth(snap.ChildID)))
	}
	sortAgents(out)
	return out, nil
}

func (s *userSpawner) Models(ctx context.Context, q tools.ModelQuery) ([]tools.ModelInfo, error) {
	// An MCP caller is not a node in the tree, so the bound user is the only
	// owner there is.
	return spawnerModels(ctx, s.c, s.owner.UserID, q)
}

// Spawn starts a TOP-LEVEL child owned by the bound user. ParentChildID,
// Task is unset because a user spawner has no parent child ledger.
func (s *userSpawner) Spawn(ctx context.Context, spec tools.SpawnSpec) (tools.AgentInfo, error) {
	kind := spawnKind(spec)
	if spec.Cwd == "" || !filepath.IsAbs(spec.Cwd) {
		return tools.AgentInfo{}, errors.New("cwd is required and must be an absolute path")
	}
	// Refused before anything is built or admitted, so a refusal starts no
	// process.
	if spec.Task != "" {
		return tools.AgentInfo{}, errors.New("task assignment at spawn is not available on this surface; spawn the agent, then assign the task with task_update")
	}
	// pkg/control's dispatch validates cwd absoluteness for the framed path
	// and MCP does not go through it, while Controller.Spawn only stats cwd
	// for kinds it forks locally — so this surface carries the check itself.
	req := userSpawnRequest(kind, spec)
	// The same cause Controller.Spawn arms, captured now so a refused
	// initial prompt can withdraw it.
	spawnCause := s.c.spawnCause(ctx, req.ParentChildID)
	res, err := s.c.Spawn(ctx, req, s.owner)
	if err != nil {
		return tools.AgentInfo{}, err
	}
	if spec.Prompt != "" {
		frame, mErr := json.Marshal(map[string]string{"type": "prompt", "message": spec.Prompt})
		if mErr != nil {
			return tools.AgentInfo{}, mErr
		}
		if sErr := s.c.Send(res.ChildID, frame); sErr != nil {
			s.c.withdrawSpawnLink(res.ChildID, spawnCause)
			return tools.AgentInfo{}, fmt.Errorf("agent %s started but its prompt could not be delivered: %w", res.ChildID, sErr)
		}
	}
	snap, _ := s.c.st.Get(res.ChildID)
	return snapshotInfo(snap, s.c.st.AbsoluteDepth(res.ChildID)), nil
}

// View renders one agent's transcript for a user credential: the same paging
// surface the agent face has (a caller passing before= and having it ignored
// would be the silent dead end the modes exist to remove). The target guard
// and the registered check run FIRST, before any load, render or cursor parse.
func (s *userSpawner) View(_ context.Context, spec tools.ViewSpec) (string, error) {
	if err := s.authorizeTarget(spec.ChildID); err != nil {
		return "", err
	}
	if _, ok := s.c.st.Get(spec.ChildID); !ok {
		return "", fmt.Errorf("agent %s is not registered", spec.ChildID)
	}
	return s.c.viewTranscript(spec, false)
}

func (s *userSpawner) Send(ctx context.Context, spec tools.SendSpec) (tools.SendResult, error) {
	if err := s.authorizeTarget(spec.ChildID); err != nil {
		return tools.SendResult{}, err
	}
	if spec.Message == "" {
		return tools.SendResult{}, errors.New("message is required")
	}
	if _, ok := s.c.st.Get(spec.ChildID); !ok {
		return tools.SendResult{}, fmt.Errorf("agent %s is not registered", spec.ChildID)
	}
	if err := s.c.refuseNativeSend(spec.ChildID); err != nil {
		return tools.SendResult{}, err
	}
	spec.Steps = defaultSendSites(spec.Steps, protocol.StepSiteChild)
	frame, result, err := buildSendFrame(ctx, s.steps(), "", spec, nil)
	if err != nil {
		return tools.SendResult{}, err
	}
	if err := s.c.Send(spec.ChildID, frame); err != nil {
		return tools.SendResult{}, err
	}
	return result, nil
}

// Kill shuts a child down and waits for the exit to be recorded.
//
// The kill is marked with THIS caller's user as the excluded audience, so the
// settlement fan-out does not push "agent X exited" back into the sessions of
// the very caller whose agent_kill result just said the agent stopped — the
// self-kill guard's MCP half (self_kill.go). It deliberately does NOT set the
// parent-facing marker controllerSpawner.Kill sets: an MCP caller can kill
// somebody else's worker — a coordinator that did not act — and that worker's
// parent must still be told. The exclusion also applies only when the victim
// is owned by the killer's own user (notifyMCPSettled compares), so a caller
// killing another user's agent silences nothing.
func (s *userSpawner) Kill(ctx context.Context, childID string) error {
	if err := s.authorizeTarget(childID); err != nil {
		return err
	}
	if _, ok := s.c.st.Get(childID); !ok {
		return fmt.Errorf("agent %s is not registered", childID)
	}
	// Marked before Kill, for the same race controllerSpawner.Kill documents:
	// handleChildExit can consume the mark during Kill's blocking wait.
	if s.owner.UserID != "" {
		s.c.selfKilled.set(childID, killMark{mcpUser: s.owner.UserID})
	}
	if _, err := s.c.Kill(ctx, childID, 0, 0); err != nil {
		// No shutdown completed — no exit is coming from this attempt, so the
		// mark must not linger to exclude some later, unrelated fan-out.
		s.c.selfKilled.take(childID)
		return err
	}
	if !waitForChildRemoval(s.c.cm, childID, killWaitTimeout) {
		return fmt.Errorf("agent %s did not finish shutting down within %s", childID, killWaitTimeout)
	}
	return nil
}

// SetBudget applies a partial budget change to a TOP-LEVEL child. Unlike
// controllerSpawner's direct-child rule, the refusal here is any parented
// child at all: a parented child's budget belongs to the agent that spawned
// it, and the caller is told to go through that agent (or the top-level root
// of the subtree) instead.
func (s *userSpawner) SetBudget(ctx context.Context, childID string, change protocol.BudgetChange) error {
	if err := s.authorizeTarget(childID); err != nil {
		return err
	}
	if parent, ok := s.c.st.ParentOf(childID); ok && parent != "" {
		return fmt.Errorf(
			"agent %s was spawned by agent %s; change its budget through that agent, or set the budget of the top-level agent that owns the subtree",
			childID, parent)
	}
	return s.c.SetChildBudgetAsOperator(ctx, childID, change)
}

// SetRouting steers a child's routing with OPERATOR authority, within the
// same owner scope Connect's SetRouting applies to a non-admin user. Unlike
// SetBudget there is no top-level restriction: a steering spec is a global
// serving property, not the spawning agent's, so an owned child at any depth
// is eligible.
func (s *userSpawner) SetRouting(ctx context.Context, childID, spec string) (string, error) {
	if err := s.authorizeTarget(childID); err != nil {
		return "", err
	}
	return s.c.SetChildRoutingAsOperator(ctx, childID, spec)
}

// Tag creates or moves a tag with USER authority: the caller has no position
// in the agent tree, so everything it reaches is its owner's. A create must
// name the child whose history is marked — there is no "you" for a user — and
// `replace`, which only a user credential may use, is available here.
func (s *userSpawner) Tag(ctx context.Context, spec tools.TagSpec) (tools.TagInfo, error) {
	in, err := tagInputFromSpec(spec)
	if err != nil {
		return tools.TagInfo{}, err
	}
	return tagWith(ctx, s.c, connectapi.TagCaller{Owner: s.owner}, in)
}

// Untag tombstones any of the owner's tags: a user credential may modify every
// tag it owns, whoever created it.
func (s *userSpawner) Untag(ctx context.Context, tagID string) error {
	return untagWith(ctx, s.c, connectapi.TagCaller{Owner: s.owner}, tagID)
}

// Tags lists every tag the bound owner holds.
func (s *userSpawner) Tags(ctx context.Context, q tools.TagQuery) ([]tools.TagInfo, error) {
	return tagsWith(ctx, s.c, connectapi.TagCaller{Owner: s.owner}, q)
}

// userSpawnRequest maps a SpawnSpec onto the framed request. Extracted so the
// field mapping is testable without a Controller behind it.
func userSpawnRequest(kind string, spec tools.SpawnSpec) protocol.SpawnRequest {
	req := protocol.SpawnRequest{
		Kind:             kind,
		Name:             spec.Name,
		Model:            spec.Model,
		Cwd:              spec.Cwd,
		MaxDepth:         spec.MaxDepth,
		MaxCost:          spec.MaxCost,
		MaxChildren:      spec.MaxChildren,
		ExecutorSelector: spec.ExecutorSelector,
		Executors:        spec.Executors,
		WorkspaceMode:    spec.WorkspaceMode,
		ForkFrom:         forkFromRequest(spec.ForkFrom),
		FromTag:          spec.FromTag,
		// This is an MCP tool call, not an operator: a taken sibling name
		// becomes name-2 instead of a refusal, exactly as agent_spawn does.
		SuffixNameOnConflict: true,
	}
	applySpawnSpecShaping(&req, spec)
	return req
}
