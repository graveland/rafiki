// SPDX-License-Identifier: Apache-2.0

// Package connectapi serves rafikid's Connect control plane. Handlers mount on
// the same http.ServeMux as the proxy faces, so there is one listener, one TLS
// config and one route to operate.
package connectapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/eventconv"
	"go.graveland.dev/rafiki/pkg/eventlog"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/inbox"
)

// HistoryLoader is the narrow slice of conv.Store this package needs.
// Depending on the interface rather than the concrete type keeps the handler
// testable without a database.
type HistoryLoader interface {
	Page(ctx context.Context, conversationID string, q conv.PageQuery) ([]*conv.Node, error)
}

// ConversationResolver maps a daemon-assigned child id (a ULID, "c_...") to
// the persisted conversation's UUID — the id the conversation tree is keyed
// by. These are different identifiers: the child id is runtime-only,
// minted per spawn, while the conversation id is what conversation_message
// rows are keyed by. false means the child is unknown, has exited and been
// forgotten, or is not a fundi child (only fundi children have a conversation
// UUID as their session id — see childstore.Snapshot.SessionID).
type ConversationResolver interface {
	ConversationID(childID string) (string, bool)
}

// Server implements the Control service.
//
// Every dependency below is attached AFTER construction, because the daemon's
// Controller — the only thing that can answer any of them — is built after the
// proxy face that owns this Server. They are atomic.Pointer rather than plain
// fields because the HTTP listener is already serving by the time main.go
// wires them: a plain field write there is a data race by the Go memory model,
// even though the lost-race outcome is a benign fail-closed.
type Server struct {
	history HistoryLoader

	events          atomic.Pointer[EventSource]
	lineageLn       atomic.Pointer[eventlog.Lineage]
	evlog           atomic.Pointer[eventlog.Store]
	resolver        atomic.Pointer[ConversationResolver]
	inbox           atomic.Pointer[inbox.Accepter]
	children        atomic.Pointer[ChildLister]
	lifecycle       atomic.Pointer[ChildLifecycle]
	taskLister      atomic.Pointer[TaskLister]
	modelLister     atomic.Pointer[ModelLister]
	execLister      atomic.Pointer[ExecutorLister]
	skills          atomic.Pointer[SkillManager]
	notifier        atomic.Pointer[Notifier]
	sendSteps       atomic.Pointer[SendStepRunner]
	pymodules       atomic.Pointer[PymoduleManager]
	breakdown       atomic.Pointer[ContextBreakdowner]
	claudeTools     atomic.Pointer[ClaudeToolLister]
	agentTools      atomic.Pointer[AgentToolLister]
	presets         atomic.Pointer[PresetManager]
	modelAliases    atomic.Pointer[ModelAliasManager]
	recall          atomic.Pointer[RecallManager]
	memoryReview    atomic.Pointer[MemoryReviewHandler]
	memoryLifecycle atomic.Pointer[MemoryLifecycleHandler]
	treeWatcher     atomic.Pointer[TreeWatcher]
	repos           atomic.Pointer[RepoManager]
	quota           atomic.Pointer[QuotaReader]
	providerBans    atomic.Pointer[ProviderBanManager]
	routes          atomic.Pointer[RouteManager]
	routeExplainer  atomic.Pointer[RouteExplainer]
	conversations   atomic.Pointer[ConversationInsights]
	reviewer        atomic.Pointer[ConversationReviewer]
	findingsReader  atomic.Pointer[ConversationFindingsReader]
	daraja          atomic.Pointer[*darajaHandlers]
	scopes          atomic.Pointer[ChildScopeSource]
	guards          atomic.Pointer[OwnerGuardSource]
	scripts         atomic.Pointer[ScriptHub]
	childOps        atomic.Pointer[ChildOps]
	builtinTools    atomic.Pointer[[]*rafikiv1.BuiltinTool]
	execAdmin       atomic.Pointer[ExecutorAdmin]
	userAdmin       atomic.Pointer[UserAdmin]
	login           atomic.Pointer[LoginBackend]
	providerLogin   atomic.Pointer[ProviderLoginBackend]
	mcpLogin        atomic.Pointer[McpLoginBackend]
	rawIO           atomic.Pointer[RawChildIO]
	execSessions    atomic.Pointer[ExecutorSessions]
	sandboxes       atomic.Pointer[SandboxManager]
	syncers         atomic.Pointer[PathSyncer]
	tags            atomic.Pointer[TagManager]
	execInstaller   atomic.Pointer[ExecutorInstaller]
	secretDefs      atomic.Pointer[SecretManager]
	secretImports   atomic.Pointer[SecretImporter]
	providerKeys    atomic.Pointer[ProviderKeyManager]
	mcpDefs         atomic.Pointer[McpDefinitionManager]
	questions       atomic.Pointer[QuestionManager]
	push            atomic.Pointer[PushManager]

	taskLedgers atomic.Pointer[TaskLedgerSource]

	// stopOnce guards closing stopped, the shutdown signal long-lived
	// handlers select on. NewServer creates the channel; the zero value's
	// nil channel simply blocks forever in a select, which is the same as
	// having never been stopped.
	stopOnce sync.Once
	stopped  chan struct{}
}

func NewServer(h HistoryLoader) *Server {
	return &Server{history: h, stopped: make(chan struct{})}
}

// Stop unblocks long-lived handlers (ExecutorSession streams) so daemon
// shutdown is not held by them: the loopback face is shut down with
// http.Server.Shutdown, which waits for active requests without cancelling
// their contexts, so a parked ExecutorSession stream would otherwise hold
// shutdown for the stream's remaining lifetime. Safe to call multiple times —
// every call after the first is a no-op. Handlers that return because of Stop
// still release their executors: net/http cancels a request's context once
// its handler returns, which is the eviction trigger.
//
// Only a Server from NewServer has a channel to close: Stop on a zero-value
// Server is a misuse and panics on the nil channel.
func (s *Server) Stop() {
	s.stopOnce.Do(func() { close(s.stopped) })
}

// SetEventSource attaches the live-event source. Without one, StreamEvents
// serves the durable replay and then ends the stream.
func (s *Server) SetEventSource(src EventSource) { s.events.Store(&src) }

func (s *Server) eventSource() EventSource {
	if p := s.events.Load(); p != nil {
		return *p
	}
	return nil
}

// SetLineage attaches the lineage provider.
func (s *Server) SetLineage(ln eventlog.Lineage) { s.lineageLn.Store(&ln) }

func (s *Server) lineage() eventlog.Lineage {
	if p := s.lineageLn.Load(); p != nil {
		return *p
	}
	return nil
}

// SetEventLog attaches the durable event log store.
func (s *Server) SetEventLog(l eventlog.Store) { s.evlog.Store(&l) }

func (s *Server) eventLog() eventlog.Store {
	if p := s.evlog.Load(); p != nil {
		return *p
	}
	return nil
}

// SetChildResolver attaches the child-id-to-conversation-id resolver. It is a
// post-construction setter, not a constructor argument, because the daemon's
// Controller (the only thing that knows this mapping) is constructed AFTER
// the proxy face that owns this Server — see cmd/rafikid/main.go, which wires
// it the same way it wires ctrl.SetProxy(face.URL, face.Token). Until it is
// set, every call that needs it fails closed (CodeUnavailable) rather than
// passing the child id through as if it were already a conversation id — the
// exact bug this resolver exists to close.
func (s *Server) SetChildResolver(r ConversationResolver) { s.resolver.Store(&r) }

// SetInbox attaches the inbound-message sink. Until it is set, Send fails
// closed rather than reporting success for a message that reached nothing.
//
// The parameter is inbox.Accepter, not the whole queue: this face may submit
// and must not be able to deliver, mark or reset. That narrowing is the only
// thing stopping a Connect handler from reaching a child directly.
func (s *Server) SetInbox(in inbox.Accepter) { s.inbox.Store(&in) }

// resolveConversation turns a request's child_id into the conversation id the
// conversation tree is keyed by. Centralized here because GetHistory and
// StreamEvents both need it with identical semantics.
func (s *Server) resolveConversation(childID string) (string, error) {
	p := s.resolver.Load()
	if p == nil {
		return "", connect.NewError(connect.CodeUnavailable,
			errors.New("child resolver not yet wired"))
	}
	conversationID, ok := (*p).ConversationID(childID)
	if !ok {
		return "", connect.NewError(connect.CodeNotFound,
			fmt.Errorf("no conversation for child %q", childID))
	}
	return conversationID, nil
}

// Routes returns the mux path prefix and handler for the Control service,
// with the given interceptors applied. An empty-token interceptor admits
// everything — see NewAuthInterceptor.
func (s *Server) Routes(interceptors ...connect.Interceptor) (string, http.Handler) {
	return rafikiv1connect.NewControlHandler(s, connect.WithInterceptors(interceptors...))
}

// historyError maps a transcript read failure onto a Connect code: a
// conversation the store does not hold is CodeNotFound — the answer every other
// verb gives for a missing object, and one a caller can act on, where an empty
// page would hide a wrong id and Internal would claim the daemon is broken —
// and everything else stays Internal rather than reading as the caller's fault.
func historyError(err error, conversationID string) error {
	if errors.Is(err, conv.ErrNotFound) {
		return connect.NewError(connect.CodeNotFound, err)
	}
	return unmappedErr(err, "rpc", "GetHistory", "conversationId", conversationID)
}

// GetHistory serves the durable tier: the conversation's transcript converted
// to native events, each carrying its node's created_at as ts, bounded by the
// request's three optional fields — after_ordinal (strictly greater; the exact
// resumption cursor a follower replays from), before (ts strictly earlier;
// how a caller pages backwards) and limit (the newest N left, never splitting
// events that share a ts, so a page may hold more than N). The bounds are
// applied by conv.Store.Page, which owns their semantics, so a page costs the
// nodes it returns. History is the transcript along the conversation head's
// history: a row the head no longer reaches — a retracted prompt, a superseded
// sibling reply — is not part of it.
//
// A request may name the conversation DIRECTLY by conversation_id instead of
// by a child: exactly one of the two must be set. The conversation-keyed read
// skips every child relationship check (there is no child to authorize) and
// answers through the same server-derived scope every conversation verb uses,
// so a conversation outside it is indistinguishable from an unknown one and
// carries no child identity on its events.
func (s *Server) GetHistory(
	ctx context.Context,
	req *connect.Request[rafikiv1.GetHistoryRequest],
) (*connect.Response[rafikiv1.GetHistoryResponse], error) {
	childID := req.Msg.GetChildId()
	conversationID := req.Msg.GetConversationId()
	if (childID == "") == (conversationID == "") {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			errors.New("exactly one of child_id and conversation_id is required"))
	}
	// Checked before the conversation resolves: a malformed limit is refused
	// regardless of the child named, and never costs a storage read.
	if req.Msg.Limit != nil && req.Msg.GetLimit() <= 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			errors.New("limit must be positive"))
	}

	if conversationID != "" {
		p := s.conversations.Load()
		if p == nil {
			return nil, connect.NewError(connect.CodeUnavailable,
				errors.New("conversation insights not yet wired"))
		}
		visible, err := (*p).Visible(ctx, conversationID)
		if err != nil {
			// queryError, the conversation reads' shared mapper: an error the
			// source already coded keeps its code, anything else is logged and
			// redacted, so a store failure here is never a raw driver string
			// and never an uncoded answer.
			return nil, queryError(err)
		}
		if !visible {
			// One refusal for a foreign scope and an unknown id alike: a
			// scope miss must not be distinguishable from absence.
			return nil, connect.NewError(connect.CodeNotFound,
				errors.New("conversation not found"))
		}
		return s.historyPage(ctx, "", conversationID, req.Msg)
	}
	// childScoped: the READ boundary runs BEFORE the conversation resolves, so
	// a caller learns nothing about an agent it may not read — not even whether
	// one exists (AuthorizeRead refuses unknown ids with the same
	// not-readable answer). It is AuthorizeRead, not Authorize: reading another
	// agent widens to the caller's owner, while acting on it stays on the spawn
	// tree.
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

	resolved, err := s.resolveConversation(childID)
	if err != nil {
		return nil, err
	}
	return s.historyPage(ctx, childID, resolved, req.Msg)
}

// historyPage is GetHistory's shared tail: page the conversation tree and
// convert the nodes to durable events. childID names the events' child on the
// child-keyed path and is empty on the conversation-keyed one, where the
// caller addressed the conversation itself and no child relationship exists.
func (s *Server) historyPage(
	ctx context.Context,
	childID, conversationID string,
	msg *rafikiv1.GetHistoryRequest,
) (*connect.Response[rafikiv1.GetHistoryResponse], error) {
	var page conv.PageQuery
	if msg.AfterOrdinal != nil {
		after := int(msg.GetAfterOrdinal())
		page.AfterOrdinal = &after
	}
	if before := msg.GetBefore(); before != nil {
		cutoff := before.AsTime()
		page.Before = &cutoff
	}
	if msg.Limit != nil {
		limit := int(msg.GetLimit())
		page.Limit = &limit
	}
	nodes, err := s.history.Page(ctx, conversationID, page)
	if err != nil {
		return nil, historyError(err, conversationID)
	}
	return connect.NewResponse(&rafikiv1.GetHistoryResponse{
		Events: eventconv.EventsFromNodes(childID, nodes),
	}), nil
}

// Compile-time proof that the production type satisfies the test seam.
var _ HistoryLoader = (*conv.Store)(nil)
