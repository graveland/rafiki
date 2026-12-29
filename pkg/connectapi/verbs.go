// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/durationpb"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/imagefit"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/mcpdefs"
	"go.graveland.dev/rafiki/pkg/presets"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/secrets"
)

// AgentMessageRouter is implemented by a ChildScope that assigns inbox
// metadata to an agent message after AuthorizeSend classified it as one: a
// message to a target the sender is not an ancestor of becomes a peer row.
type AgentMessageRouter interface {
	RouteAgentMessage(*inbox.Inbound)
}

// Send submits one message to a child. It routes through the Inbox seam rather
// than calling the controller directly, so the durable queue described in the
// Phase B design §5 can replace the in-memory implementation without touching
// this handler.
//
// Accept's errors go through ConnectErr (the same discipline as Close): the
// controller's send validation answers authored ControllerErrors — child not
// found reads as NotFound, an exited or shutting-down child as
// FailedPrecondition, each with its reason attached — while an uncoded error
// (a store failure) is logged here first, then redacted by ConnectErr, so a
// pgx failure cannot name the database to the caller.
func (s *Server) Send(
	ctx context.Context,
	req *connect.Request[rafikiv1.SendRequest],
) (*connect.Response[rafikiv1.SendResponse], error) {
	childID := req.Msg.GetChildId()
	if childID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			errors.New("child_id is required"))
	}
	var mode inbox.Mode
	effectiveMode := req.Msg.GetMode()
	switch effectiveMode {
	case rafikiv1.SendMode_SEND_MODE_PROMPT:
		mode = inbox.ModePrompt
	case rafikiv1.SendMode_SEND_MODE_STEER:
		mode = inbox.ModeSteer
	case rafikiv1.SendMode_SEND_MODE_ABORT:
		mode = inbox.ModeAbort
	default:
		return nil, connect.NewError(connect.CodeInvalidArgument,
			errors.New("mode must be PROMPT, STEER or ABORT"))
	}

	// Structural wire errors do not depend on the target. Parse them
	// before authorization, without looking up the target at all.
	steps, err := sendStepsFromWire(req.Msg.GetSteps())
	if err != nil {
		return nil, err
	}
	sc := s.childScope(ctx)
	var asAgent bool
	if sc != nil {
		asAgent, err = sc.AuthorizeSend(childID, mode, steps)
		if err != nil {
			return nil, err
		}
		if asAgent {
			mode = inbox.ModeSteer
			effectiveMode = rafikiv1.SendMode_SEND_MODE_STEER
		}
	}
	// ownerGuard: a non-admin user credential acts only on children it owns;
	// foreign, unknown and unowned ids refuse identically, before any side
	// effect.
	if g := s.ownerGuard(ctx); g != nil {
		if err := g.Authorize(childID); err != nil {
			return nil, err
		}
	}
	inboxP := s.inbox.Load()
	if inboxP == nil {
		return nil, connect.NewError(connect.CodeUnavailable,
			errors.New("inbox not yet wired"))
	}

	var text string
	var attachments []inbox.Attachment
	if mode != inbox.ModeAbort {
		var err error
		text, attachments, err = contentFromBlocks(req.Msg.GetBlocks())
		if err != nil {
			return nil, err
		}
	}

	// Check after child authorization so absent content cannot mask the shared
	// unreadable-target refusal. Attachments and steps can stand on their own.
	if asAgent && text == "" && len(attachments) == 0 && len(steps) == 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("message is required"))
	}

	// Send steps run BEFORE the message is queued, and their rendered output
	// becomes part of the text the child reads. ABORT carries no content by
	// design, so steps with it are a caller error rather than something to
	// ignore. The runner's errors are already *connect.Error and pass through
	// unchanged; an unwired runner fails closed (Unavailable) rather than
	// delivering the message without the output the sender asked for.
	var summaries []protocol.StepSummary
	if len(steps) > 0 {
		if mode == inbox.ModeAbort {
			return nil, connect.NewError(connect.CodeInvalidArgument,
				errors.New("steps cannot be sent with ABORT"))
		}
		runner := s.sendStepRunner()
		if runner == nil {
			return nil, errSendStepsUnwired
		}
		callerID := ""
		if sc != nil {
			callerID = sc.ChildID()
		}
		rendered, stepSummaries, err := runner.RunSendSteps(ctx, callerID, childID, steps)
		if err != nil {
			return nil, err
		}
		summaries = stepSummaries
		if text == "" {
			text = rendered
		} else {
			text = text + "\n\n" + rendered
		}
	}

	if asAgent {
		text, err = sc.AgentMessage(text)
		if err != nil {
			return nil, ConnectErr(err)
		}
	}

	in := inbox.Inbound{ChildID: childID, Mode: mode, Text: text, Attachments: attachments}
	if asAgent {
		// The scope is bound to the authenticated child; no request field
		// names the sender or the inbox source.
		if r, ok := sc.(AgentMessageRouter); ok {
			r.RouteAgentMessage(&in)
		}
	}
	id, err := (*inboxP).Accept(ctx, in)
	if err != nil {
		var ce *ControllerError
		if !errors.As(err, &ce) {
			// ConnectErr redacts this below; log the cause here or lose it.
			slog.Error("connect: send failed", "child_id", childID, "error", err)
		}
		return nil, ConnectErr(err)
	}
	return connect.NewResponse(&rafikiv1.SendResponse{
		MessageId: id, Steps: stepSummariesToWire(summaries), EffectiveMode: effectiveMode,
	}), nil
}

// ingestImageBox is Anthropic's useful image ceiling: larger images are
// downscaled by the API anyway, while billed at roughly (w×h)/750 tokens.
// Every pasted image is resized to it before it is stored, echoed, sent
// or drawn, so the conversation holds exactly what the model saw.
var ingestImageBox = imagefit.Box{MaxWidth: 1568, MaxHeight: 1568, MaxPixels: 1_150_000}

// contentFromBlocks splits content blocks into the text and the attachments the
// inbox carries separately. Images are resized into ingestImageBox here, before
// the inbox, and one that does not decode is refused rather than left for the
// provider to reject.
//
// A block type with nowhere to go is still REFUSED rather than skipped, which
// is what the text-only version of this did for every non-text block: silently
// dropping a payload looks to the sender exactly like delivering it.
func contentFromBlocks(blocks []*rafikiv1.ContentBlock) (string, []inbox.Attachment, error) {
	var sb strings.Builder
	var atts []inbox.Attachment
	for _, b := range blocks {
		switch v := b.Block.(type) {
		case *rafikiv1.ContentBlock_Text:
			sb.WriteString(v.Text.GetText())
		case *rafikiv1.ContentBlock_Image:
			if len(v.Image.GetData()) == 0 {
				return "", nil, connect.NewError(connect.CodeInvalidArgument,
					errors.New("image block carries no data"))
			}
			data, media, err := imagefit.Fit(v.Image.GetData(), v.Image.GetMediaType(), ingestImageBox)
			if err != nil {
				return "", nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("image block: %w", err))
			}
			atts = append(atts, inbox.Attachment{
				MediaType: media,
				Data:      data,
			})
		default:
			return "", nil, connect.NewError(connect.CodeUnimplemented,
				fmt.Errorf("Send does not carry %T blocks", b.Block))
		}
	}
	return sb.String(), atts, nil
}

// listFilterFromWire maps the wire request's non-status filter fields onto
// protocol.ListFilter, the same shape Controller.List applies
// through Controller.List. Status is left zero: the wire's Statuses is a
// plural OR-match, and stays a separate parameter
// (see ChildLister.ListChildren and ChildScope.Subtree) rather than folding
// into ListFilter's singular Status field.
func listFilterFromWire(req *rafikiv1.ListChildrenRequest) protocol.ListFilter {
	return protocol.ListFilter{
		Name:         req.GetName(),
		NameContains: req.GetNameContains(),
		CwdContains:  req.GetCwdContains(),
		Since:        timestampTime(req.GetSince()),
		Labels:       req.GetLabels(),
		HasLabel:     req.GetHasLabel(),
	}
}

// matchesChildFilter reports whether c satisfies filter's non-status fields —
// name/name_contains/cwd_contains/since/labels/has_label — with the same
// semantics protocol.ListFilter carries. Applied to both
// ListChildren branches as a post-filter over the already-mapped summaries:
// ChildLister.ListChildren and ChildScope.Subtree take only a status list
// (unchanged interfaces both cmd/rafikid and pkg/connectapi's tests already
// implement), so there is no lower-level function to route these fields
// through instead.
func matchesChildFilter(c protocol.ChildSummary, f protocol.ListFilter) bool {
	if f.Name != "" && c.Name != f.Name {
		return false
	}
	if f.NameContains != "" && !strings.Contains(c.Name, f.NameContains) {
		return false
	}
	if f.CwdContains != "" && !strings.Contains(c.Cwd, f.CwdContains) {
		return false
	}
	if !f.Since.IsZero() && c.StartedAt.Before(f.Since) {
		return false
	}
	for k, v := range f.Labels {
		if c.Labels[k] != v {
			return false
		}
	}
	for _, k := range f.HasLabel {
		if _, ok := c.Labels[k]; !ok {
			return false
		}
	}
	return true
}

// ListChildren returns the daemon's children, filtered by status and, for the
// operator path, by name/name_contains/cwd_contains/since/labels/has_label —
// the child-list filter set (protocol.ListFilter).
//
// childScoped: a per-child credential gets ONLY its own subtree by default,
// resolved by the wired ChildScope (the same descendants controllerSpawner.List
// answers), never the operator's fleet view. scope=OWNER widens the LIST to
// everything its owner owns — the subtree first, each row marked in_subtree,
// then the owner's other agents — because reading another agent widens to the
// owner while acting stays on the tree. Either list is narrowed further by the
// same filter fields; it is never widened by them.
//
// scope is meaningful only on the childScoped path. A caller with no position
// in the tree (an admin, a user credential, the unix socket) has its whole
// visible set as its root, so SUBTREE and OWNER are both no-ops there: all
// three values answer the same set and in_subtree stays unset.
func (s *Server) ListChildren(
	ctx context.Context,
	req *connect.Request[rafikiv1.ListChildrenRequest],
) (*connect.Response[rafikiv1.ListChildrenResponse], error) {
	switch req.Msg.GetScope() {
	case rafikiv1.ListScope_LIST_SCOPE_UNSPECIFIED,
		rafikiv1.ListScope_LIST_SCOPE_SUBTREE,
		rafikiv1.ListScope_LIST_SCOPE_OWNER:
	default:
		// Refused before anything else: an unrecognised value names no scope at
		// all, and answering the default would silently serve a list the caller
		// did not ask for.
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("unknown scope"))
	}
	if ts := req.Msg.GetSince(); ts != nil {
		if err := ts.CheckValid(); err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, err)
		}
	}
	p := s.children.Load()
	if p == nil {
		return nil, connect.NewError(connect.CodeUnavailable,
			errors.New("child lister not yet wired"))
	}
	elog := s.eventLog()
	filter := listFilterFromWire(req.Msg)
	if sc := s.childScope(ctx); sc != nil {
		summaries := sc.Subtree(req.Msg.GetStatuses())
		if req.Msg.GetScope() == rafikiv1.ListScope_LIST_SCOPE_OWNER {
			summaries = sc.OwnedChildren(req.Msg.GetStatuses())
		}
		out := make([]*rafikiv1.ChildSummary, 0, len(summaries))
		for _, c := range summaries {
			if !matchesChildFilter(c, filter) {
				continue
			}
			out = append(out, toProtoChild(c, elog, ctx))
		}
		return connect.NewResponse(&rafikiv1.ListChildrenResponse{Children: out}), nil
	}
	summaries := (*p).ListChildren(req.Msg.GetStatuses())
	out := make([]*rafikiv1.ChildSummary, 0, len(summaries))
	g := s.ownerGuard(ctx)
	for _, c := range summaries {
		if g != nil && !g.Owns(c.ChildID) {
			continue
		}
		if !matchesChildFilter(c, filter) {
			continue
		}
		out = append(out, toProtoChild(c, elog, ctx))
	}
	return connect.NewResponse(&rafikiv1.ListChildrenResponse{Children: out}), nil
}

// GetChild returns one child by id, a closed one only when asked to.
func (s *Server) GetChild(
	ctx context.Context,
	req *connect.Request[rafikiv1.GetChildRequest],
) (*connect.Response[rafikiv1.GetChildResponse], error) {
	childID := req.Msg.GetChildId()
	if childID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			errors.New("child_id is required"))
	}
	// The live rules below refuse a closed child like an unknown one, so it is
	// looked up first. One the caller may not read is not found here, and gets
	// their refusal.
	if req.Msg.GetIncludeClosed() {
		if p := s.children.Load(); p != nil {
			summary, ok, err := (*p).GetClosedChild(ctx, childID)
			if err != nil {
				return nil, ConnectErr(err)
			}
			if ok {
				return connect.NewResponse(&rafikiv1.GetChildResponse{Child: toProtoChild(summary, s.eventLog(), ctx)}), nil
			}
		}
	}
	// childScoped: the READ boundary runs before the lookup, so a caller
	// cannot even confirm an agent it may not read exists. AuthorizeRead — not
	// Authorize — because reading another agent widens to the caller's owner
	// while acting on it stays on the spawn tree.
	if sc := s.childScope(ctx); sc != nil {
		if err := sc.AuthorizeRead(childID); err != nil {
			return nil, err
		}
	}
	// ownerGuard: a non-admin user credential acts only on children it owns;
	// foreign, unknown and unowned ids refuse identically, before any side
	// effect.
	if g := s.ownerGuard(ctx); g != nil {
		if err := g.Authorize(childID); err != nil {
			return nil, err
		}
	}
	p := s.children.Load()
	if p == nil {
		return nil, connect.NewError(connect.CodeUnavailable,
			errors.New("child lister not yet wired"))
	}
	summary, ok := (*p).GetChild(childID)
	if !ok {
		return nil, connect.NewError(connect.CodeNotFound,
			fmt.Errorf("no such child %q", childID))
	}
	elog := s.eventLog()
	return connect.NewResponse(&rafikiv1.GetChildResponse{Child: toProtoChild(summary, elog, ctx)}), nil
}

// childAllowedSpawnFields is the set of SpawnRequest field numbers a caller
// with child provenance may set: fields 1-14, 30-40 and 44-46. Any other set
// field — including one added in the future — is refused
// to a child credential by default: firstOperatorOnlySet fails CLOSED on
// everything not in this set, rather than open on a literal operator-only list
// that a new field could silently miss. See control.proto's comment on
// SpawnRequest and TestSpawnRequestFieldsAreClassified, which fails the build
// the day a new SpawnRequest field lands unclassified.
var childAllowedSpawnFields = map[protoreflect.FieldNumber]bool{
	1: true, 2: true, 3: true, 4: true, 5: true, 6: true, 7: true,
	8: true, 9: true, 10: true, 11: true, 12: true, 13: true, 14: true,
	30: true,
	// 31 (sandbox) is child-allowed on purpose: SandboxSpec cannot express
	// privilege (see control.proto's comment on SpawnRequest.sandbox).
	31: true,
	// 32 (fork_from) and 33 (from_tag) are child-allowed on the WIRE only:
	// a child may fork just the children it could already read, and that
	// authority check lives in Controller.Spawn (mayRead), not here — the
	// handler has no parent chain to walk.
	32: true,
	33: true,
	// 34 (notify) is child-allowed: it only reduces what wakes the spawner and
	// grants no authority.
	34: true,
	// 35 (home_executor) is child-allowed: it can only name an executor already
	// in the caller's reachable set; the daemon refuses anything else.
	35: true,
	// 36 (workspace_tools) is child-allowed: it only narrows the child's own
	// tool set.
	36: true,
	// 37 (executors) is child-allowed: Controller.Spawn refuses any entry outside the spawner's own set.
	37: true,
	// 38 (secrets) is child-allowed: a child may pass a set, and the daemon's
	// USE-TIME ancestor check, not this classification, bounds it. A name is
	// usable only if it matches the child's own set AND every ancestor's, so a
	// child can narrow what it was given but never widen it, and the sets are
	// immutable after spawn.
	38: true,
	// 39 (preset_kind_override) is child-allowed: it applies only a preset the
	// caller could already name, and skips the kind-specific fields.
	39: true,
	// 40 pins: same authority as the spawn prompt a coordinator can already
	// write for its worker. The wire classification does not grant memory
	// access: spawn must validate memory pins against the worker's own access.
	40: true,
	// 44 (mcp_servers) is child-allowed: a child can only narrow what it
	// inherited. The daemon's use-time ancestor chain bounds it.
	44: true,
	// 45 (claude_mcp_servers) and 46 (claude_tools) are child-allowed: they
	// grant nothing the launch account does not already have.
	45: true,
	46: true,
}

// firstOperatorOnlySet returns the wire name of the lowest-numbered field req
// has set that is NOT in childAllowedSpawnFields, or "" if every set field is
// child-allowed. Has() supplies the "non-zero" test directly: proto3 fields
// without the "optional" keyword report true only for a non-default scalar
// value and for a repeated/map field only when non-empty — exactly the
// non-empty-string/slice/map, true-bool rule Spawn's child refusal applies.
// The scan walks every field the descriptor knows about (not a numeric
// range), so it also catches a field number the current build doesn't
// recognize as operator-only but that the caller still managed to set.
func firstOperatorOnlySet(req *rafikiv1.SpawnRequest) string {
	m := req.ProtoReflect()
	fields := m.Descriptor().Fields()
	var lowest protoreflect.FieldDescriptor
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		if childAllowedSpawnFields[fd.Number()] {
			continue
		}
		if !m.Has(fd) {
			continue
		}
		if lowest == nil || fd.Number() < lowest.Number() {
			lowest = fd
		}
	}
	if lowest == nil {
		return ""
	}
	return string(lowest.Name())
}

// Spawn creates a child. The budget pointers are copied as pointers, never
// dereferenced into values, so "unset" survives the trip to the daemon.
//
// Security boundary, checked before anything else runs: a caller with child
// provenance may not set any field outside childAllowedSpawnFields (today
// that's fields 15-29 — see firstOperatorOnlySet). This is a
// privilege-escalation guard, not a convenience default, so it runs ahead of
// the cwd check, the lifecycle-wired check, and every other validation — a
// child credential must never learn anything about the daemon's state from a
// request the security boundary alone should have refused.
//
// childScoped: a per-child credential spawns into its OWN position —
// ParentChildID is forced to the caller's child id, overwriting whatever the
// wire carried, which is the existing child-spawn admission (depth, budget
// and children checks read the PARENT's grant through that field, the same
// admission fundi's agent_spawn gets). The owner stamp then comes from the
// same source fundi's spawner uses — the caller's own stored row — resolved
// in cmd/rafikid's lifecycle adapter from the credential.
//
// Spawn's errors go through ConnectErr (the same discipline as Close): the
// controller answers authored ControllerErrors — a bad cwd or a spent budget
// reads as InvalidArgument, a failed process start as Internal with reason
// spawn_failed — while an uncoded error is logged here first, then redacted
// by ConnectErr. There is no child id to log yet (the failure IS the
// creation), so the log carries the cwd and the parent instead.
func (s *Server) Spawn(
	ctx context.Context,
	req *connect.Request[rafikiv1.SpawnRequest],
) (*connect.Response[rafikiv1.SpawnResponse], error) {
	sc := s.childScope(ctx)
	if sc != nil {
		if field := firstOperatorOnlySet(req.Msg); field != "" {
			return nil, connect.NewError(connect.CodePermissionDenied,
				fmt.Errorf("%s is operator-only: a child credential may not set it", field))
		}
	}
	if req.Msg.GetCwd() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			errors.New("cwd is required"))
	}
	if _, ok := protocol.NormalizeNotify(req.Msg.GetNotify()); !ok {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			fmt.Errorf("notify must be %q or %q", protocol.NotifyAll, protocol.NotifyResult))
	}
	if _, ok := protocol.NormalizeWorkspaceTools(req.Msg.GetWorkspaceTools()); !ok {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			fmt.Errorf("workspace_tools must be %q or %q", protocol.WorkspaceToolsNative, protocol.WorkspaceToolsRafiki))
	}
	// Every secrets pattern is validated on the wire, so a typo or a `**` is
	// refused here rather than stored on the child and failing at use. The
	// daemon validates again (it is the authority); this keeps the Connect
	// plane's answer an InvalidArgument naming the pattern.
	for _, pattern := range req.Msg.GetSecrets().GetItems() {
		if err := secrets.ValidPattern(pattern); err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, err)
		}
	}
	for _, pattern := range req.Msg.GetMcpServers().GetItems() {
		if err := mcpdefs.ValidPattern(pattern); err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, err)
		}
	}
	sp := connectapiSpawnParams(req.Msg)
	if err := presets.ValidatePinSpecs(sp.Pins); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	p := s.lifecycle.Load()
	if p == nil {
		return nil, connect.NewError(connect.CodeUnavailable,
			errors.New("child lifecycle not yet wired"))
	}
	if sc != nil {
		if sc.ChildID() == "" {
			// A per-child credential that names no child must not spawn — and
			// MUST NOT fall through to the forced-empty-parent path below:
			// ParentChildID "" is the top-level spawn shape, so an empty forced
			// parent would grant an operator power to the one caller least
			// entitled to it.
			return nil, refuseChildScope(errors.New(
				"spawn requires a child id your credential does not name"))
		}
		sp.ParentChildID = sc.ChildID()
	}
	// ownerGuard: a non-admin user may parent a spawn only under a child it
	// owns — otherwise the new child (stamped with the caller's owner) would
	// sit in another user's tree, breaking owner inheritance for cascades.
	if g := s.ownerGuard(ctx); g != nil {
		if parent := sp.ParentChildID; parent != "" {
			if err := g.Authorize(parent); err != nil {
				return nil, err
			}
		}
		// Schedule and adoption sources must also belong to the caller.
		// Foreign and unknown ids get the guard's one identical refusal,
		// before the spawn is attempted.
		//
		// A fork source is not checked here: a closed agent can be forked, and
		// the guard knows live agents only. The lifecycle checks its owner on
		// the stored row, with one refusal for foreign and unknown ids.
		for _, source := range []string{sp.CarrySchedulesFrom, sp.AdoptChildrenFrom} {
			if source == "" {
				continue
			}
			if err := g.Authorize(source); err != nil {
				return nil, err
			}
		}
	}
	res, err := (*p).Spawn(ctx, sp)
	if err != nil {
		var ce *ControllerError
		// A ControllerError is an AUTHORED refusal (a bad model, a bad cwd, a
		// budget, a name taken) and its message already reaches the caller, so
		// it is not logged — except when the code says the daemon could not
		// build or launch the child at all. That is an infrastructure failure
		// whose cause lives only in this process: the caller sees the message,
		// but a spawn that failed because an executor's daraja died, or a
		// claude binary was rejected, must leave a trace here or the operator
		// has nothing to grep. kind/model ride along because "which child"
		// is the first thing to ask.
		if !errors.As(err, &ce) || ce.Code == protocol.ErrSpawnFailed || ce.Code == protocol.ErrUnavailable {
			// ConnectErr redacts a non-ControllerError below; log the cause
			// here or lose it.
			slog.Error("connect: spawn failed", "cwd", sp.Cwd, "kind", sp.Kind,
				"model", sp.Model, "parent_child_id", sp.ParentChildID, "error", err)
		}
		return nil, ConnectErr(err)
	}
	return connect.NewResponse(&rafikiv1.SpawnResponse{ChildId: res.ChildID, Warnings: res.Warnings}), nil
}

// connectapiSpawnParams maps the wire request onto SpawnParams, preserving
// pointer-ness on the three budgets.
func connectapiSpawnParams(m *rafikiv1.SpawnRequest) SpawnParams {
	p := SpawnParams{
		Cwd:                m.GetCwd(),
		Name:               m.GetName(),
		Model:              m.GetModel(),
		Kind:               m.GetKind(),
		Preset:             m.GetPreset(),
		PresetKindOverride: m.GetPresetKindOverride(),
		Prefill:            prefillFromProto(m.GetPrefill()),
		Script:             scriptFromProto(m.GetScript()),
		Sandbox:            sandboxSpecFromProto(m.GetSandbox()),
		ForkFrom:           forkFromFromProto(m.GetForkFrom()),
		CarrySchedulesFrom: m.GetCarrySchedulesFrom(),
		AdoptChildrenFrom:  m.GetAdoptChildrenFrom(),
		FromTag:            m.GetFromTag(),
		ParentChildID:      m.GetParentChildId(),
		ExecutorSelector:   m.GetExecutorSelector(),
		Executors:          m.GetExecutors(),
		ProviderKeys:       providerKeysFromProto(m.GetProviderKeys()),
		Secrets:            stringListPtr(m.GetSecrets()),
		MCPServers:         stringListPtr(m.GetMcpServers()),
		ClaudeMCPServers:   stringListPtr(m.GetClaudeMcpServers()),
		ClaudeTools:        stringListPtr(m.GetClaudeTools()),
		Pins:               presets.PinsFromProto(m.GetPins()),
		SkipDerivedIndex:   m.GetSkipDerivedIndex(),
		Notify:             m.GetNotify(),
		ExecutorRef:        m.GetExecutorRef(),
		HomeExecutor:       m.GetHomeExecutor(),
		WorkspaceTools:     m.GetWorkspaceTools(),
		Labels:             m.GetLabels(),

		ConfigDir:          m.GetConfigDir(),
		AppendSystemPrompt: m.GetAppendSystemPrompt(),
		Thinking:           m.GetThinking(),
		NoSession:          m.GetNoSession(),
		ResumeSession:      m.GetResumeSession(),
		ForkSession:        m.GetForkSession(),
		Extensions:         m.GetExtensions(),
		NoExtensions:       m.GetNoExtensions(),
		Verbose:            m.GetVerbose(),
		ExtraArgs:          m.GetExtraArgs(),
		SkillsDirs:         m.GetSkillsDirs(),
		MCPConfig:          m.GetMcpConfig(),
		Env:                m.GetEnv(),
		RecordRequests:     m.GetRecordRequests(),
		PassthroughAuth:    m.GetPassthroughAuth(),
	}
	if m.MaxDepth != nil {
		v := int(*m.MaxDepth)
		p.MaxDepth = &v
	}
	if m.MaxCost != nil {
		v := *m.MaxCost
		p.MaxCost = &v
	}
	if m.MaxChildren != nil {
		v := int(*m.MaxChildren)
		p.MaxChildren = &v
	}
	return p
}

// forkFromFromProto maps the wire ForkFrom onto the domain type, nil when the
// request carries none — the shape Controller.Spawn reads as "no fork".
func forkFromFromProto(m *rafikiv1.SpawnRequest_ForkFrom) *protocol.ForkFrom {
	if m == nil {
		return nil
	}
	return &protocol.ForkFrom{ChildID: m.GetChildId(), Cursor: m.GetCursor()}
}

// prefillFromProto maps the wire pre-fill onto protocol.PrefillRead entries,
// nil when the request carries none. Validation happens in the controller;
// this layer only carries the list, so it duplicates no prefill.Validate rule.
func prefillFromProto(rows []*rafikiv1.PrefillRead) []protocol.PrefillRead {
	if len(rows) == 0 {
		return nil
	}
	out := make([]protocol.PrefillRead, 0, len(rows))
	for _, r := range rows {
		out = append(out, protocol.PrefillRead{
			Path:  r.GetPath(),
			Start: int(r.GetStart()),
			End:   int(r.GetEnd()),
		})
	}
	return out
}

// stringListPtr unwraps a wire StringList into a TRI-STATE *[]string: nil
// stays nil (the field was ABSENT, so the daemon inherits the spawner's set)
// and a non-nil StringList becomes a non-nil pointer to a copy, so an empty
// one keeps meaning "none". Collapsing the two would turn "inherit" into
// "none", the same distinction the preset allowlists' StringList preserves.
func stringListPtr(l *rafikiv1.StringList) *[]string {
	if l == nil {
		return nil
	}
	out := make([]string, 0, len(l.GetItems()))
	out = append(out, l.GetItems()...)
	return &out
}

// scriptFromProto maps the wire ScriptSpec onto the domain type, nil when the
// request carries none. Validation happens in the controller; this layer only
// carries the spec.
func scriptFromProto(m *rafikiv1.SpawnRequest_ScriptSpec) *protocol.ScriptSpec {
	if m == nil {
		return nil
	}
	return &protocol.ScriptSpec{
		Repo:    m.GetRepo(),
		Script:  m.GetScript(),
		Modules: m.GetModules(),
		Args:    m.GetArgs(),
	}
}

// Kill ends a child and reports the status it settled on.
//
// Kill's errors go through ConnectErr (the same discipline as Close): the
// controller answers authored ControllerErrors — an already-exited child reads
// as FailedPrecondition with reason child_exited, an unknown child as
// NotFound — while an uncoded error is logged here first, then redacted by
// ConnectErr, so a store failure cannot name the database to the caller.
func (s *Server) Kill(
	ctx context.Context,
	req *connect.Request[rafikiv1.KillRequest],
) (*connect.Response[rafikiv1.KillResponse], error) {
	childID := req.Msg.GetChildId()
	if childID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			errors.New("child_id is required"))
	}
	// childScoped: the subtree boundary runs before the kill is attempted.
	if sc := s.childScope(ctx); sc != nil {
		if err := sc.Authorize(childID); err != nil {
			return nil, err
		}
	}
	// ownerGuard: a non-admin user credential acts only on children it owns;
	// foreign, unknown and unowned ids refuse identically, before any side
	// effect.
	if g := s.ownerGuard(ctx); g != nil {
		if err := g.Authorize(childID); err != nil {
			return nil, err
		}
	}
	p := s.lifecycle.Load()
	if p == nil {
		return nil, connect.NewError(connect.CodeUnavailable,
			errors.New("child lifecycle not yet wired"))
	}
	if o := req.Msg.GetShutdownTimeout(); o != nil {
		if err := o.CheckValid(); err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, err)
		}
	}
	if o := req.Msg.GetKillTimeout(); o != nil {
		if err := o.CheckValid(); err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, err)
		}
	}
	ss, err := resolveScope(req.Msg.GetIncludeDescendants(), req.Msg.GetScope())
	if err != nil {
		return nil, err
	}
	if ss.exitedOnly {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			errors.New("EXITED_DESCENDANTS_ONLY applies to Close, not Kill"))
	}
	var descendants, unconfirmed []string
	if ss.descendants {
		descendants, unconfirmed, err = cascadeKill(ctx, *p, childID,
			req.Msg.GetShutdownTimeout().AsDuration(), req.Msg.GetKillTimeout().AsDuration())
		if err != nil {
			return nil, cascadeErr(err)
		}
	}
	if !ss.target {
		return connect.NewResponse(&rafikiv1.KillResponse{ChildId: childID, DescendantIds: descendants, StopUnconfirmedIds: unconfirmed}), nil
	}
	out, err := (*p).Kill(ctx, childID,
		req.Msg.GetShutdownTimeout().AsDuration(), req.Msg.GetKillTimeout().AsDuration())
	if ss.descendants && exitedStopUnconfirmed(err) {
		unconfirmed = append(unconfirmed, childID)
		return connect.NewResponse(&rafikiv1.KillResponse{ChildId: childID, DescendantIds: descendants, StopUnconfirmedIds: unconfirmed}), nil
	}
	if err != nil {
		var ce *ControllerError
		if !errors.As(err, &ce) {
			// ConnectErr redacts this below; log the cause here or lose it.
			slog.Error("connect: kill failed", "child_id", childID, "error", err)
		}
		return nil, ConnectErr(err)
	}
	resp := &rafikiv1.KillResponse{
		ChildId:   childID,
		Signal:    out.Signal,
		Escalated: out.Escalated,

		DescendantIds: descendants, StopUnconfirmedIds: unconfirmed,
	}
	if out.Duration != 0 {
		resp.Duration = durationpb.New(out.Duration)
	}
	if out.ExitCode != nil {
		code := int32(*out.ExitCode)
		resp.ExitCode = &code
	}
	return connect.NewResponse(resp), nil
}
