// SPDX-License-Identifier: Apache-2.0

package capture

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/anthropicreq"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/convtree"
	"go.graveland.dev/rafiki/pkg/harness/claudecode"
	"go.graveland.dev/rafiki/pkg/msg"
	"go.graveland.dev/rafiki/pkg/prefixpart"
	"go.graveland.dev/rafiki/pkg/store"
)

type CaptureStore struct {
	pool       *pgxpool.Pool
	lease      store.Lease
	convs      *conv.Store
	memo       *captureMemo
	usageWrite UsageWriteHook
	// toolTimes answers the recorded execution times of a conversation's tool
	// calls; nil stores none.
	toolTimes ToolTimeLookup
	// resolveThreadFn is a test seam; nil means resolveThread.
	resolveThreadFn func(ctx context.Context, session, convID, turnID, prevMessageID string, isSubagent bool) (string, error)
}

func NewCaptureStore(pool *pgxpool.Pool) *CaptureStore {
	return &CaptureStore{pool: pool, convs: conv.NewStore(store.NewConvBackend(pool), conv.Options{}), memo: newCaptureMemo()}
}

// ToolTimeLookup answers the recorded start and end of tool calls for the
// child a conversation belongs to, keyed by tool_use id. The first argument is
// the conversation's session (its external_ref, the X-Rafiki-Session the row
// was created with): a claude child's root thread is the child id the tool
// time registry is keyed by, and a native subagent thread's branch is its own
// "<childID>:<threadID>" child, which the lookup answers from the parent
// child's MCP endpoint measurements (an MCP call arrives on the parent's
// credential). An id the lookup does not know is absent from the map; a
// missing time is never an error.
type ToolTimeLookup func(session string, toolUseIDs []string) map[string]conv.ToolTime

// WithToolTimes returns a copy of s that records tool-call times from lookup
// on the rows holding tool_result blocks. A nil lookup records none.
func (s *CaptureStore) WithToolTimes(lookup ToolTimeLookup) *CaptureStore {
	cp := *s
	cp.toolTimes = lookup
	return &cp
}

// UsageWriteHook starts an invalidation window for a conversation's usage.
// An empty conversation ID means the writer does not know which entry to dirty.
// The returned function ends the window, even if the write did not succeed.
type UsageWriteHook func(conversationID string) func()

// WithUsageWriteHook returns a copy of s that brackets usage writes with hook.
// Lease- and conversation-store-specific copies retain the same hook.
func (s *CaptureStore) WithUsageWriteHook(hook UsageWriteHook) *CaptureStore {
	cp := *s
	cp.usageWrite = hook
	return &cp
}

// WithLease returns a copy of s whose message writes are guarded by l. A zero
// Lease means unfenced — the client-driven proxy path, which no daemon resumes.
func (s *CaptureStore) WithLease(l store.Lease) *CaptureStore {
	cp := *s
	cp.lease = l
	return &cp
}

// WithConv returns a copy of s that attaches and appends through cs. It refuses
// nil: storing the address of a nil store would nil-panic the first attach
// instead of naming the mistake.
func (s *CaptureStore) WithConv(cs *conv.Store) *CaptureStore {
	if cs == nil {
		panic("capture: WithConv(nil)")
	}
	cp := *s
	cp.convs = cs
	return &cp
}

// ConvStore returns the conversation store this capture store attaches and
// appends through. It exists so a caller that shares ONE store across a process
// can prove every capture path got that instance; nothing branches on it.
func (s *CaptureStore) ConvStore() *conv.Store { return s.convs }

// handle opens convID on the conversation store as a READER: capture writes are
// fenced by the lease but it never declares ownership of the conversation, which
// is claude's to claim.
func (s *CaptureStore) handle(convID string) *conv.Handle {
	return s.convs.Open(convID, conv.WithLease(s.lease))
}

type ConversationRef struct {
	ID               string // empty → insert a new conversation and return its id
	OriginEntrypoint string
	DrivenBy         string // "server" | "client"
	OwnerUserID      string // conversations.users.id; empty → unattributed (SQL NULL)
	Persona          string
	Model            string
	Name             string
	ExternalRef      string
	Cwd              string
	RepoRoot         string
	// ForkFromNodeID, when set, makes the new conversation a fork of that
	// message row: its history is the source's up to the node, by reference.
	// It is written once, at creation, and never updated.
	ForkFromNodeID string
	// ParentConversationID is the root conversation of the agent that
	// started this one; empty is top level. Written once, at creation, and
	// never updated: an existing row keeps whatever parent it has.
	ParentConversationID string
}

// EnsureConversation creates the conversation row if it doesn't already exist
// and returns its id. When ref.ID is set, the caller supplies the id (e.g. one
// minted per run) and the insert is create-if-absent via ON CONFLICT DO
// NOTHING — a repeat call with the same id is a no-op. When ref.ID is empty, a
// new conversation is inserted and its DB-generated id (uuidv7() default) is
// returned. EnsureConversation does not correlate by external_ref; use
// EnsureConversationByExternalRef for the client-driven correlation path.
//
// With ref.ForkFromNodeID the insert selects the fork edge and the next
// ordinal from the node itself, so a node that does not exist inserts nothing
// and is refused. An existing row is never updated: a fork's edge is immutable.
func (s *CaptureStore) EnsureConversation(ctx context.Context, ref ConversationRef) (string, error) {
	if ref.ID != "" {
		if ref.ForkFromNodeID != "" {
			var id string
			err := s.pool.QueryRow(ctx,
				`INSERT INTO conversations.conversation (id, owner_user_id, persona, model, origin_entrypoint, driven_by, name, external_ref, cwd, repo_root, fork_from, next_ordinal)
				 SELECT $1::uuid,$2::uuid,$3,$4,$5,$6,$7,$8,$9,$10, m.id, m.ordinal + 1
				   FROM conversations.conversation_message m WHERE m.id = $11::uuid
				 ON CONFLICT (id) DO NOTHING RETURNING id::text`,
				ref.ID, nullUUID(ref.OwnerUserID), nullify(ref.Persona), nullify(ref.Model), ref.OriginEntrypoint, ref.DrivenBy, nullify(ref.Name), nullify(ref.ExternalRef),
				nullify(ref.Cwd), nullify(ref.RepoRoot), ref.ForkFromNodeID,
			).Scan(&id)
			if err == nil {
				return id, nil
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return "", err
			}
			// Nothing inserted: the conversation already exists (a resume) or
			// the node does not.
			if err := s.checkForkNode(ctx, ref.ForkFromNodeID); err != nil {
				return "", err
			}
			return ref.ID, nil
		}
		_, err := s.pool.Exec(ctx,
			`INSERT INTO conversations.conversation (id, owner_user_id, persona, model, origin_entrypoint, driven_by, name, external_ref, cwd, repo_root)
			 VALUES ($1::uuid,$2::uuid,$3,$4,$5,$6,$7,$8,$9,$10) ON CONFLICT (id) DO NOTHING`,
			ref.ID, nullUUID(ref.OwnerUserID), nullify(ref.Persona), nullify(ref.Model), ref.OriginEntrypoint, ref.DrivenBy, nullify(ref.Name), nullify(ref.ExternalRef),
			nullify(ref.Cwd), nullify(ref.RepoRoot),
		)
		if err != nil {
			return "", err
		}
		return ref.ID, nil
	}
	var id string
	var err error
	if ref.ForkFromNodeID != "" {
		err = s.pool.QueryRow(ctx,
			`INSERT INTO conversations.conversation (owner_user_id, persona, model, origin_entrypoint, driven_by, name, external_ref, cwd, repo_root, fork_from, next_ordinal)
			 SELECT $1::uuid,$2,$3,$4,$5,$6,$7,$8,$9, m.id, m.ordinal + 1
			   FROM conversations.conversation_message m WHERE m.id = $10::uuid
			 RETURNING id::text`,
			nullUUID(ref.OwnerUserID), nullify(ref.Persona), nullify(ref.Model), ref.OriginEntrypoint, ref.DrivenBy, nullify(ref.Name), nullify(ref.ExternalRef),
			nullify(ref.Cwd), nullify(ref.RepoRoot), ref.ForkFromNodeID,
		).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return "", errNoForkNode(ref.ForkFromNodeID)
		}
		return id, err
	}
	err = s.pool.QueryRow(ctx,
		`INSERT INTO conversations.conversation (owner_user_id, persona, model, origin_entrypoint, driven_by, name, external_ref, cwd, repo_root)
		 VALUES ($1::uuid,$2,$3,$4,$5,$6,$7,$8,$9) RETURNING id::text`,
		nullUUID(ref.OwnerUserID), nullify(ref.Persona), nullify(ref.Model), ref.OriginEntrypoint, ref.DrivenBy, nullify(ref.Name), nullify(ref.ExternalRef),
		nullify(ref.Cwd), nullify(ref.RepoRoot),
	).Scan(&id)
	return id, err
}

// errNoForkNode is the refusal for a fork whose source node is not stored.
func errNoForkNode(id string) error {
	return fmt.Errorf("capture: fork-from node %s does not exist", id)
}

// checkForkNode reports whether a fork's source node exists, so an insert that
// produced no row can be told apart from a node that does not.
func (s *CaptureStore) checkForkNode(ctx context.Context, id string) error {
	var ok bool
	if err := s.pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM conversations.conversation_message WHERE id = $1::uuid)`, id).Scan(&ok); err != nil {
		return err
	}
	if !ok {
		return errNoForkNode(id)
	}
	return nil
}

// ResolveThreadConversation returns the conversation row a thread's turns
// belong to. threadID is the conversation_turn.id that begins the thread, or
// "" for the session's root thread.
//
// The root thread keeps the bare session external_ref, so every existing
// conversation, every cost rollup keyed on external_ref
// (pkg/insights/subtree.go) and every `rafiki logs <child>` is unchanged. A
// non-root thread gets "<session>:<threadID>", which is a distinct row and
// therefore a distinct ordinal space. That separation is the whole fix: the
// dropped replies, the phantom compaction boundaries and the ordinal
// collisions are one bug, concurrent writers sharing an ordinal space.
//
// A thread row created here also records its session's root conversation as
// parent_conversation_id, written once at insert; a row that already exists
// keeps whatever parent it has.
func (s *CaptureStore) ResolveThreadConversation(ctx context.Context, ref ConversationRef, threadID string) (string, error) {
	if threadID != "" && ref.ExternalRef != "" {
		session := ref.ExternalRef
		root, err := s.threadRoot(ctx, session, ref.DrivenBy)
		if err != nil {
			return "", err
		}
		ref.ParentConversationID = root
		ref.ExternalRef = session + ":" + threadID
	}
	return s.EnsureConversationByExternalRef(ctx, ref)
}

// threadRoot returns the id of the session's root conversation, the row whose
// external_ref is the bare session and whose driven_by matches, or "" when no
// such row exists yet. It exists so a thread conversation points at the root
// the moment it is created; the root may legitimately still be missing (a
// thread captured before its session's founding turn resolves), and that is an
// empty parent, never an error.
func (s *CaptureStore) threadRoot(ctx context.Context, session, drivenBy string) (string, error) {
	var root string
	err := s.pool.QueryRow(ctx,
		`SELECT id::text FROM conversations.conversation
		  WHERE external_ref = $1 AND driven_by = $2
		  ORDER BY created_at LIMIT 1`,
		session, drivenBy).Scan(&root)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("capture: thread root for %s: %w", session, err)
	}
	return root, nil
}

// ThreadOfPredecessorInSession is ThreadOfPredecessor across every conversation
// belonging to one session: the root ("<session>") and each branch
// ("<session>:<threadID>"). A thread's first turn chains to a message on the
// root conversation; its second chains to one on its own branch, so a lookup
// scoped to the root alone finds nothing and would restart the thread on every
// turn.
//
// The predecessor's thread_id is returned verbatim: "" means the predecessor
// IS the session's main thread, whose turns carry thread_id NULL by
// convention (RecordThread), so the caller keeps the conversation on the bare
// session external_ref. Only a non-NULL thread_id routes to a branch. A miss
// (no predecessor row) also answers "", for a thread root.
//
// Reads only columns migration 0030 fills. A miss must never fall back to "the
// most recent turn": guessing is what put concurrent subagents on one thread
// to begin with.
func (s *CaptureStore) ThreadOfPredecessorInSession(ctx context.Context, session, prevMessageID string) (string, error) {
	if prevMessageID == "" || session == "" {
		return "", nil
	}
	// The thread arm is a byte-order range (';' follows ':'), so a client-supplied
	// session id is matched verbatim: it has no wildcards to escape.
	var threadID string
	err := s.pool.QueryRow(ctx,
		`SELECT coalesce(t.thread_id::text, '')
		   FROM conversations.conversation_turn t
		   JOIN conversations.conversation c ON c.id = t.conversation_id
		  WHERE c.driven_by = 'client'
		    AND (c.external_ref = $1
		         OR (c.external_ref COLLATE "C" >= $1 || ':' AND c.external_ref COLLATE "C" < $1 || ';'))
		    AND t.response_message_id = $2
		  ORDER BY t.created_at DESC LIMIT 1`,
		session, prevMessageID).Scan(&threadID)
	if errors.Is(err, pgx.ErrNoRows) {
		s.memo.putThread(session, prevMessageID, "", false)
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("thread of predecessor in session: %w", err)
	}
	s.memo.putThread(session, prevMessageID, threadID, true)
	return threadID, nil
}

// SessionFamilyExists reports whether any conversation of the session's
// family exists yet: the bare "<session>" root row (branches are only ever
// created after it). One indexed lookup on the (external_ref, driven_by)
// unique index, run pre-upstream in the proxy's beginCapture; it is the
// discriminator between the session's MAIN founding turn (family absent:
// bare ref, thread_id NULL) and an INDEPENDENT thread's founding turn
// (family present, no resolvable predecessor, AND the request carries
// cc_is_subagent: a Task subagent; the titler and the quota probe do not
// carry the flag in measured traffic). A probe error is the
// caller's to classify, never a root decision made here.
func (s *CaptureStore) SessionFamilyExists(ctx context.Context, session string) (bool, error) {
	if session == "" {
		return false, nil
	}
	var exists bool
	err := s.pool.QueryRow(ctx,
		`SELECT EXISTS (
		   SELECT 1 FROM conversations.conversation
		    WHERE external_ref = $1 AND driven_by = 'client')`, session).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("session family exists: %w", err)
	}
	return exists, nil
}

// EnsureConversationByExternalRef correlates a client session (external_ref,
// e.g. X-Rafiki-Session) to one conversation: it reuses an existing row with
// the same external_ref + driven_by, else creates a fresh conversation. Used by
// the HTTP proxy (client-driven) path; the in-process path supplies its own
// per-run id via EnsureConversation instead. Sequential-safe; the concurrent
// case is bounded by X-Rafiki-Session being per-session.
func (s *CaptureStore) EnsureConversationByExternalRef(ctx context.Context, ref ConversationRef) (string, error) {
	if ref.ExternalRef != "" {
		if ref.ForkFromNodeID != "" {
			var id string
			err := s.pool.QueryRow(ctx,
				`INSERT INTO conversations.conversation (owner_user_id, persona, model, origin_entrypoint, driven_by, name, external_ref, cwd, repo_root, fork_from, next_ordinal, parent_conversation_id)
				 SELECT $1::uuid,$2,$3,$4,$5,$6,$7,$8,$9, m.id, m.ordinal + 1, $10::uuid
				   FROM conversations.conversation_message m WHERE m.id = $11::uuid
				 ON CONFLICT (external_ref, driven_by) WHERE external_ref IS NOT NULL DO NOTHING
				 RETURNING id::text`,
				nullUUID(ref.OwnerUserID), nullify(ref.Persona), nullify(ref.Model), ref.OriginEntrypoint, ref.DrivenBy, nullify(ref.Name), ref.ExternalRef,
				nullify(ref.Cwd), nullify(ref.RepoRoot), nullUUID(ref.ParentConversationID), ref.ForkFromNodeID,
			).Scan(&id)
			if err == nil {
				return id, nil
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return "", err
			}
			// Nothing inserted: the session's conversation already exists (a
			// resume, whose fork edge never changes) or the node does not.
			if err := s.checkForkNode(ctx, ref.ForkFromNodeID); err != nil {
				return "", err
			}
			err = s.pool.QueryRow(ctx,
				`SELECT id::text FROM conversations.conversation
				  WHERE external_ref=$1 AND driven_by=$2 ORDER BY created_at LIMIT 1`,
				ref.ExternalRef, ref.DrivenBy).Scan(&id)
			return id, err
		}
		// An existing session is the steady state, so look it up first: one
		// statement per turn instead of a conflicting INSERT and then the same
		// SELECT. Only a miss creates the row.
		var id string
		err := s.pool.QueryRow(ctx,
			`SELECT id::text FROM conversations.conversation
			  WHERE external_ref=$1 AND driven_by=$2 ORDER BY created_at LIMIT 1`,
			ref.ExternalRef, ref.DrivenBy).Scan(&id)
		if err == nil {
			return id, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return "", err
		}
		// Race-safe: the partial unique index on (external_ref, driven_by) makes
		// concurrent sessions collide on INSERT; the winner gets its id back, the
		// loser gets no row and falls through to SELECT the existing one.
		err = s.pool.QueryRow(ctx,
			`INSERT INTO conversations.conversation (owner_user_id, persona, model, origin_entrypoint, driven_by, name, external_ref, cwd, repo_root, parent_conversation_id)
			 VALUES ($1::uuid,$2,$3,$4,$5,$6,$7,$8,$9,$10::uuid) ON CONFLICT (external_ref, driven_by) WHERE external_ref IS NOT NULL DO NOTHING
			 RETURNING id::text`,
			nullUUID(ref.OwnerUserID), nullify(ref.Persona), nullify(ref.Model), ref.OriginEntrypoint, ref.DrivenBy, nullify(ref.Name), ref.ExternalRef,
			nullify(ref.Cwd), nullify(ref.RepoRoot), nullUUID(ref.ParentConversationID),
		).Scan(&id)
		if err == nil {
			return id, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return "", err
		}
		err = s.pool.QueryRow(ctx,
			`SELECT id::text FROM conversations.conversation
			  WHERE external_ref=$1 AND driven_by=$2 ORDER BY created_at LIMIT 1`,
			ref.ExternalRef, ref.DrivenBy).Scan(&id)
		return id, err
	}
	return s.EnsureConversation(ctx, ConversationRef{
		OriginEntrypoint: ref.OriginEntrypoint, DrivenBy: ref.DrivenBy,
		OwnerUserID: ref.OwnerUserID, Persona: ref.Persona, Model: ref.Model, Name: ref.Name, ExternalRef: ref.ExternalRef,
		Cwd: ref.Cwd, RepoRoot: ref.RepoRoot, ForkFromNodeID: ref.ForkFromNodeID,
	})
}

// MarkClearPending flags the conversation whose external_ref is externalRef
// (a claude child's main-thread conversation is linked by external_ref =
// child id) so the next predecessor-less request opens a clear root and
// consumes the flag. No such conversation is not an error: a child that has
// captured nothing has nothing to clear.
func (s *CaptureStore) MarkClearPending(ctx context.Context, externalRef string) error {
	if _, err := s.pool.Exec(ctx,
		`UPDATE conversations.conversation SET clear_pending=true WHERE external_ref=$1`,
		externalRef); err != nil {
		return fmt.Errorf("mark clear pending: %w", err)
	}
	return nil
}

// ClearPendingForConversation disarms a cut's marker after capture is closed
// and drained. It never moves the head or removes a committed clear root.
func (s *CaptureStore) ClearPendingForConversation(ctx context.Context, convID string) error {
	tag, err := s.pool.Exec(ctx, `UPDATE conversations.conversation SET clear_pending=false WHERE id=$1::uuid`, convID)
	if err != nil {
		return fmt.Errorf("disarm clear pending: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return errors.New("disarm clear pending: conversation not found")
	}
	return nil
}

type TurnIntent struct {
	ID             string // optional pre-minted turn id (UUID); empty keeps the DB default (uuidv7())
	ConversationID string
	Ordinal        int
	Model          string
	Source         string // inbound entrypoint: 'claude' | 'tui' | 'slack' | 'diagnose' | ...
	AuthorUserID   string // conversations.users.id; empty → unattributed (SQL NULL)
	AuthorKind     string // 'human' | 'agent' | 'system' (may be empty)
	PrefixHash     string // sha256 of the static cache-prefix (request minus messages); see PrefixHash
	PrefixKey      string // pkg/prefixpart.Key of the envelope; reuses stored content from earlier turns with the same key
	Protocol       string // 'anthropic' (default when empty) | 'openai'; how to read the JSONB
	RequestHeadID  string // conversation_message.id of the last path row the request covered; empty → NULL
	TrimFrom       *int   // first path position a trim dropped; nil with TrimTo nil → nothing trimmed
	TrimTo         *int   // one past the last dropped position
	PinnedProvider string // OpenRouter slug the request was pinned to (provider.only); empty → NULL
}

// InsertTurnIntent write-aheads the turn's request row and returns its
// surrogate id plus created_at, which together are the update key for the later
// CompleteTurn/FailTurn call (the pair narrows the update to exactly one row).
// t.ID, when set, reserves that UUID as the row's id instead of the uuidv7()
// default: the proxy pre-mints a founding turn's id so it can route the
// founding request to the branch named after it before the row exists.
// Ordinal is retained only as an ordering hint, not an update key — intra-turn
// retries and cross-run correlation must never collide on it.
func (s *CaptureStore) InsertTurnIntent(ctx context.Context, t TurnIntent) (turnID string, createdAt time.Time, err error) {
	if (t.TrimFrom == nil) != (t.TrimTo == nil) {
		return "", time.Time{}, fmt.Errorf("insert turn intent: trim range must set both or neither (from=%v to=%v)", t.TrimFrom != nil, t.TrimTo != nil)
	}
	if t.TrimFrom != nil && *t.TrimFrom > *t.TrimTo {
		return "", time.Time{}, fmt.Errorf("insert turn intent: trim range inverted")
	}
	protocol := t.Protocol
	if protocol == "" {
		protocol = string(store.ProtocolAnthropic)
	}
	if s.usageWrite != nil {
		defer s.usageWrite(t.ConversationID)()
	}
	err = s.pool.QueryRow(ctx,
		`INSERT INTO conversations.conversation_turn (id, conversation_id, ordinal, status, model, source, author_user_id, author_kind, prefix_hash, protocol, request_head_id, request_trim_from, request_trim_to, pinned_provider, prefix_key)
		 VALUES (COALESCE($9::uuid, uuidv7()),$1,$2,'pending',$3,$4,$5::uuid,$6,$7,$8,$10::uuid,$11,$12,$13,$14) RETURNING id::text, created_at`,
		t.ConversationID, t.Ordinal, nullify(t.Model),
		nullify(t.Source), nullUUID(t.AuthorUserID), nullify(t.AuthorKind), nullify(t.PrefixHash), protocol,
		nullUUID(t.ID), nullUUID(t.RequestHeadID), intPtrOrNil(t.TrimFrom), intPtrOrNil(t.TrimTo),
		nullify(t.PinnedProvider), nullify(t.PrefixKey)).Scan(&turnID, &createdAt)
	if err != nil {
		return "", time.Time{}, err
	}
	// Backfill conversation.model once known: client-driven conversations are
	// created from the session header with no model; the first turn's resolved
	// model fills it. First-seen wins (WHERE model IS NULL) — mid-conversation
	// model changes stay visible per-turn, never rewrite the conversation.
	// Best-effort: a failed backfill must not fail the turn, and the next
	// turn retries it (the column is still NULL). It is logged, not swallowed.
	//
	// Skipped once the model is known to be set: every later turn of the
	// session would otherwise send an UPDATE that cannot match a row.
	if t.Model != "" && !s.memo.modelKnown(t.ConversationID) {
		if _, merr := s.pool.Exec(ctx, `UPDATE conversations.conversation
			SET model = $2, updated_at = now()
			WHERE id = $1::uuid AND model IS NULL`, t.ConversationID, t.Model); merr != nil {
			slog.Warn("capture: conversation model backfill failed", "conversation", t.ConversationID, "error", merr)
		} else {
			s.memo.markModel(t.ConversationID)
		}
	}
	return turnID, createdAt, nil
}

type TurnResult struct {
	TurnID    string
	CreatedAt time.Time
	// ConversationID scopes the write and its cache invalidation. Empty
	// keys the write by turn alone and invalidates all cached usage.
	ConversationID        string
	Model                 string // served model from the response; empty keeps the intent model
	Response              []byte
	StopReason            string
	Upstream              string
	ServedProvider        string // OpenRouter provider that served the response; empty = not reported (stored NULL)
	InputTokens           int64
	OutputTokens          int64
	CacheReadTokens       int64
	CacheCreationTokens   int64
	CacheCreation1hTokens int64
	LatencyMS             int
}

// Cap the provider-reported subset per turn, before it reaches any rollup.
// Otherwise an invalid count could reclassify another turn's writes.
func (r TurnResult) oneHourCacheWrites() int64 {
	return min(max(0, r.CacheCreation1hTokens), max(0, r.CacheCreationTokens))
}

func (s *CaptureStore) CompleteTurn(ctx context.Context, r TurnResult) error {
	if s.usageWrite != nil {
		defer s.usageWrite(r.ConversationID)()
	}
	return retryDB(ctx, "completeTurn", func(ctx context.Context) error {
		tag, err := s.pool.Exec(ctx,
			`UPDATE conversations.conversation_turn
			    SET status='complete', response=$3, stop_reason=$4, upstream=$5,
			        input_tokens=$6, output_tokens=$7, cache_read_tokens=$8, cache_creation_tokens=$9, latency_ms=$10,
			        model=COALESCE(NULLIF($11,''), model), served_provider=$12, cache_creation_1h_tokens=$14
			  WHERE id=$1::uuid AND created_at=$2
			    AND ($13::uuid IS NULL OR conversation_id=$13::uuid)`,
			r.TurnID, r.CreatedAt, nullifyBytes(conv.StorableJSON(r.Response)), nullify(r.StopReason), nullify(r.Upstream),
			r.InputTokens, r.OutputTokens, r.CacheReadTokens, r.CacheCreationTokens, r.LatencyMS, r.Model,
			nullify(r.ServedProvider), nullUUID(r.ConversationID), r.oneHourCacheWrites())
		if err != nil {
			return err
		}
		// The (id, created_at) pair must match exactly one row; zero rows means a
		// skewed/stale key silently no-op'd the capture write.
		if n := tag.RowsAffected(); n != 1 {
			return fmt.Errorf("complete-turn: expected 1 row, updated %d (stale/skewed key)", n)
		}
		// Backfill conversation.model from the response model: InsertTurnIntent
		// writes the request body's model first-seen, but for client-driven sessions
		// the first outbound request body may carry a client-side default (e.g.
		// "claude-haiku-4-5-20251001") that differs from the actual served model
		// the user intended (e.g. "claude-opus-5", set later via /model or
		// --model). Using the response model is authoritative. Best-effort: a
		// failed backfill must not fail the turn.
		if r.Model != "" && !s.memo.modelKnown(r.ConversationID) {
			if _, merr := s.pool.Exec(ctx, `UPDATE conversations.conversation
				SET model = $3, updated_at = now()
				WHERE id = (
					SELECT conversation_id FROM conversations.conversation_turn
					WHERE id = $1::uuid AND created_at = $2
				) AND model IS NULL`,
				r.TurnID, r.CreatedAt, r.Model); merr != nil {
				slog.Warn("capture: conversation model backfill failed", "turn", r.TurnID, "error", merr)
			} else {
				s.memo.markModel(r.ConversationID)
			}
		}
		return nil
	})
}

// FailTurn changes only status and error, which are not part of the usage
// rollup. FailCompletedTurn is the failure path that changes usage.
func (s *CaptureStore) FailTurn(ctx context.Context, turnID string, createdAt time.Time, errMsg string) error {
	return retryDB(ctx, "failTurn", func(ctx context.Context) error {
		tag, err := s.pool.Exec(ctx,
			`UPDATE conversations.conversation_turn SET status='error', error=$3
			  WHERE id=$1::uuid AND created_at=$2 AND status <> 'complete'`,
			turnID, createdAt, errMsg)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 1 {
			return nil
		}
		// A completed turn is not failed: the commit landed and only the answer was
		// lost, so marking it errored would make the row disagree with the tree.
		done, derr := s.turnCompleted(ctx, turnID, createdAt)
		if derr != nil {
			return derr
		}
		if done {
			return nil
		}
		return fmt.Errorf("fail-turn: expected 1 row, updated 0 (stale/skewed key)")
	})
}

// DecomposeRequest attaches reqBody's messages[] to the conversation's tree and
// records the request's head node on the turn. The returned id is the parent the
// response is appended under.
//
// The attach point comes from the request itself, first match wins:
//
//  1. No diagnostics.previous_message_id: a clear root when a /clear is pending
//     (the flag is consumed in the same transaction as the root), else the rest
//     of the request under an existing root whose content equals message 0 — a
//     retried first request, including the first request after a /clear whose
//     flag the original already consumed, lands on the root it created — else a
//     new plain root.
//  2. The named id resolves to a node of THIS conversation and messages[depth]
//     is the assistant message that node holds: the rest of the request hangs
//     off that node. A message already stored hashes to the node it occupies and
//     is not duplicated; one that differs (the synthetic "No response
//     requested." where a tool_use was stored) becomes a sibling.
//  3. The named id resolves, message 0 reads as a compaction summary and the
//     verification failed: a compaction root derived from that node, carrying
//     the prior turn's input_tokens as the size of the context it replaced.
//  4. Otherwise the request's whole chain is matched by path hash against this
//     conversation's stored nodes and attached at the deepest match, counted as
//     a fallback.
//  5. Nothing matched: a new plain root, derived from the named node when there
//     is one, counted as a fallback.
//
// A parent is always in the same conversation: a hit in another is unknown, so
// a thread's founding request (which names nothing) cannot attach to a sibling
// thread's tree.
//
// Known limit: the hash-chain fallback only finds chains under a plain root with
// no derived-from, because those are the only nodes hashed from
// RootSeed(RootKindRoot, nil). A request whose history starts at a compaction or
// clear root and names no usable id therefore attaches as a new root.
//
// Content is stored verbatim (conv.StorableJSON'd; empty content becomes JSON null).
// Records cache breakpoints and stores prefix_content unless an earlier turn
// already holds content for the same non-empty key. The request is already
// decoded (pkg/anthropicreq), so this path never re-parses
// the body. Returns the error for the caller to escalate (the proxy fails the
// turn) and never alters req. It never panics on a request it cannot decode —
// every accessor answers a zero result — but a NIL req is a caller bug and
// dereferences it, so callers pass what Parse returned.
func (s *CaptureStore) DecomposeRequest(ctx context.Context, convID, turnID string, createdAt time.Time, prefixKey string, req *anthropicreq.Request, prevMessageID string) (string, error) {
	msgs, err := requestMessages(req)
	if err != nil {
		return "", err
	}
	// Its place is the failed-turn path: a turn that completed stored its request
	// nodes in the same transaction as its reply, so attaching them again would
	// move the head back onto nodes a later turn has moved past. The head it
	// recorded is the answer the caller would have got.
	if done, derr := s.turnCompleted(ctx, turnID, createdAt); derr != nil {
		return "", derr
	} else if done {
		var head string
		err := s.pool.QueryRow(ctx,
			`SELECT coalesce(request_head_id::text, '') FROM conversations.conversation_turn WHERE id=$1::uuid AND created_at=$2`,
			turnID, createdAt).Scan(&head)
		if err != nil {
			return "", fmt.Errorf("decompose: read the recorded request head: %w", err)
		}
		return head, nil
	}
	var head string
	err = retryDB(ctx, "decomposeRequest", func(ctx context.Context) error {
		h, aerr := s.attachRequest(ctx, convID, turnID, createdAt, msgs, prevMessageID)
		if aerr != nil {
			return fmt.Errorf("decompose: %w", aerr)
		}
		head = h
		return s.StoreTurnPrefix(ctx, convID, turnID, createdAt, prefixKey, req)
	})
	if err != nil {
		return "", err
	}
	return head, nil
}

// requestMessages parses a request's messages[] into tree messages.
// Content is stored verbatim (conv.StorableJSON'd; empty content becomes JSON
// null).
func requestMessages(req *anthropicreq.Request) ([]convtree.Msg, error) {
	msgs, err := req.Messages()
	if err != nil {
		return nil, err
	}
	out := make([]convtree.Msg, len(msgs))
	for i, m := range msgs {
		content := m.Content
		if len(content) == 0 {
			content = json.RawMessage(`null`)
		}
		out[i] = convtree.Msg{Role: m.Role, Content: conv.StorableJSON(content)}
	}
	return out, nil
}

// attachRequest performs the attach decision, appends the chain and records the
// request's head node on the turn. Both writes are idempotent (a chain is
// addressed by its hashes), which is what makes the caller's retry safe.
func (s *CaptureStore) attachRequest(ctx context.Context, convID, turnID string, createdAt time.Time, msgs []convtree.Msg, prevMessageID string) (string, error) {
	h := s.handle(convID)
	req, err := s.planRequest(ctx, h, convID, createdAt, msgs, prevMessageID)
	if err != nil {
		return "", err
	}
	if len(msgs) == 0 {
		// A request carrying no history appends nothing: the response hangs off
		// whatever the conversation's head already is.
		return req.ParentID, s.setRequestHead(ctx, turnID, createdAt, req.ParentID)
	}
	res, err := h.Append(ctx, req)
	if err != nil {
		return "", fmt.Errorf("attach: append chain: %w", err)
	}
	head := req.ParentID
	if n := len(res.Nodes); n > 0 {
		head = res.Nodes[n-1].ID
	}
	if head == "" {
		return "", fmt.Errorf("attach: append produced no head node")
	}
	return head, s.setRequestHead(ctx, turnID, createdAt, head)
}

// planRequest decides where the request hangs and what to append there. A
// request carrying no history appends nothing: the plan names the
// conversation's existing head as the parent, so a response appended under it
// lands on the head the request already reached.
func (s *CaptureStore) planRequest(ctx context.Context, h *conv.Handle, convID string, createdAt time.Time, msgs []convtree.Msg, prevMessageID string) (conv.Append, error) {
	if len(msgs) == 0 {
		head, err := requestHead(ctx, h, convID)
		if err != nil {
			return conv.Append{}, err
		}
		return conv.Append{ParentID: head}, nil
	}
	plan, err := s.planAttach(ctx, h, convID, createdAt, msgs, prevMessageID)
	if err != nil {
		return conv.Append{}, err
	}
	s.attachToolTimes(ctx, convID, plan.Nodes)
	return plan, nil
}

// attachToolTimes sets the recorded execution times on the plan's nodes that
// hold tool_result blocks, keyed by tool_use id. It is best-effort: a nil
// lookup, a conversation with no session, a lookup miss or a read failure
// stores nothing and never fails or delays the turn. An entry is never
// consumed, so a retried commit finds it again.
func (s *CaptureStore) attachToolTimes(ctx context.Context, convID string, nodes []conv.NewNode) {
	if s.toolTimes == nil || len(nodes) == 0 {
		return
	}
	byNode := make([][]string, len(nodes))
	var all []string
	for i := range nodes {
		ids := toolResultIDs(nodes[i].Content)
		if len(ids) == 0 {
			continue
		}
		byNode[i] = ids
		all = append(all, ids...)
	}
	if len(all) == 0 {
		return
	}
	session := s.conversationSession(ctx, convID)
	if session == "" {
		return
	}
	times := s.toolTimes(session, all)
	if len(times) == 0 {
		return
	}
	for i, ids := range byNode {
		for _, id := range ids {
			t, ok := times[id]
			if !ok || t.Empty() {
				continue
			}
			if nodes[i].ToolTimes == nil {
				nodes[i].ToolTimes = make(map[string]conv.ToolTime, len(ids))
			}
			nodes[i].ToolTimes[id] = t
		}
	}
}

// conversationSession returns the session a conversation is correlated to: its
// external_ref, the X-Rafiki-Session the proxy created the row with. For a
// claude child that is the child id the tool-time registry is keyed by; for a
// native subagent thread's branch it is "<childID>:<threadID>", the thread's
// own child id, and the registry's lookup decides what a thread may borrow
// from its parent (only MCP endpoint-measured entries). "" when the
// conversation carries none or the read fails.
func (s *CaptureStore) conversationSession(ctx context.Context, convID string) string {
	var ref string
	if err := s.pool.QueryRow(ctx,
		`SELECT coalesce(external_ref, '') FROM conversations.conversation WHERE id = $1::uuid`,
		convID).Scan(&ref); err != nil {
		slog.Debug("capture: read conversation session for tool times", "conversation", convID, "error", err)
		return ""
	}
	return ref
}

// toolResultIDs returns the tool_use ids of a stored message content's
// tool_result blocks, in order. Content of another shape (a plain string, a
// non-Anthropic block list) has none. It never fails: tool times are optional.
func toolResultIDs(content []byte) []string {
	var blocks []struct {
		Type      string `json:"type"`
		ToolUseID string `json:"tool_use_id"`
	}
	if err := json.Unmarshal(content, &blocks); err != nil {
		return nil
	}
	var ids []string
	for _, b := range blocks {
		if b.Type == "tool_result" && b.ToolUseID != "" {
			ids = append(ids, b.ToolUseID)
		}
	}
	return ids
}

// requestHead is the node a request carrying no messages hangs its reply under:
// the conversation's current head. A caller that retries the append reads this
// ONCE and reuses it, because an attempt's commit moves the head.
func requestHead(ctx context.Context, h *conv.Handle, convID string) (string, error) {
	st, err := h.State(ctx)
	if err != nil {
		return "", fmt.Errorf("attach: read head: %w", err)
	}
	if st.HeadID == "" {
		return "", fmt.Errorf("attach: conversation %s has no messages and no head", convID)
	}
	return st.HeadID, nil
}

// planAttach decides where the request hangs and what to append there.
func (s *CaptureStore) planAttach(ctx context.Context, h *conv.Handle, convID string, createdAt time.Time, msgs []convtree.Msg, prevMessageID string) (conv.Append, error) {
	nodes, err := chainNodes(msgs)
	if err != nil {
		return conv.Append{}, err
	}
	if prevMessageID == "" {
		return s.planWithoutPredecessor(ctx, h, nodes, msgs)
	}

	node, found, err := s.nodeByProviderMessageID(ctx, h, prevMessageID)
	if err != nil {
		return conv.Append{}, err
	}
	reason := "no previous_message_id match"
	if found {
		if d := node.depth; d < len(msgs) && msgs[d].Role == "assistant" && store.SameMessage(node.msg, msgs[d]) {
			return conv.Append{ParentID: node.id, Nodes: nodes[d+1:]}, nil
		}
		// The synthetic marker shifts stored depths by one, not wire depth.
		if d := node.depth - 1; d >= 0 && d < len(msgs) && msgs[d].Role == "assistant" && store.SameMessage(node.msg, msgs[d]) {
			path, err := h.RequestAt(ctx, node.id, nil, nil)
			if err != nil {
				return conv.Append{}, err
			}
			if len(path) > 1 && conv.IsClearBoundary(path[0]) &&
				convtree.Equal(msgs[0], convtree.Msg{Role: path[1].Msg.Role.String(), Content: path[1].Content}) {
				return conv.Append{ParentID: node.id, Nodes: nodes[d+1:]}, nil
			}
		}
		if looksLikeCompactionSummary(msgs[0].Content) {
			inTok, ierr := s.priorTurnInputTokens(ctx, convID, createdAt)
			if ierr != nil {
				return conv.Append{}, ierr
			}
			nodes[0].InputTokens = inTok
			return conv.Append{
				Root:          convtree.RootKindCompaction,
				DerivedFromID: node.id,
				Nodes:         nodes,
			}, nil
		}
		reason = "attach message differs"
	}

	parent, depth, ok, err := s.deepestChainMatch(ctx, h, msgs)
	if err != nil {
		return conv.Append{}, err
	}
	if ok {
		slog.Warn("capture: attached by hash-chain fallback",
			"conversation", convID, "reason", reason, "depth", depth)
		return conv.Append{ParentID: parent, Nodes: nodes[depth+1:], Fallback: true}, nil
	}

	slog.Warn("capture: attached as a new root", "conversation", convID, "reason", reason)
	var derivedFrom string
	if found {
		derivedFrom = node.id
	}
	return conv.Append{
		Root:          convtree.RootKindRoot,
		DerivedFromID: derivedFrom,
		Nodes:         nodes,
		Fallback:      true,
	}, nil
}

// planWithoutPredecessor handles a request that names no predecessor: the
// request itself decides where it starts.
func (s *CaptureStore) planWithoutPredecessor(ctx context.Context, h *conv.Handle, nodes []conv.NewNode, msgs []convtree.Msg) (conv.Append, error) {
	st, err := h.State(ctx)
	if err != nil {
		return conv.Append{}, fmt.Errorf("attach: read clear_pending: %w", err)
	}
	if st.ClearPending {
		msgs, err = replacementClearMessages(ctx, msgs)
		if err != nil {
			return conv.Append{}, err
		}
		if len(msgs) != len(nodes) {
			nodes, err = chainNodes(msgs)
			if err != nil {
				return conv.Append{}, err
			}
		}
		return conv.Append{
			Root:                convtree.RootKindClear,
			DerivedFromHead:     true,
			ConsumeClearPending: true,
			Nodes:               nodes,
		}, nil
	}
	root, ok, err := s.rootMatching(ctx, h, msgs[0])
	if err != nil {
		return conv.Append{}, err
	}
	if ok {
		return conv.Append{ParentID: root, Nodes: nodes[1:]}, nil
	}
	return conv.Append{Root: convtree.RootKindRoot, Nodes: nodes}, nil
}

// rootMatching returns the id of a root of this conversation that holds the same
// message as m.
func (s *CaptureStore) rootMatching(ctx context.Context, h *conv.Handle, m convtree.Msg) (string, bool, error) {
	roots, err := h.Roots(ctx)
	if err != nil {
		return "", false, fmt.Errorf("attach: read roots: %w", err)
	}
	// A predecessor-less retransmission never carries the synthetic marker.
	for _, n := range roots {
		if !conv.IsClearBoundary(n) {
			continue
		}
		hash, err := convtree.NodeHash(n.PathHash, m)
		if err != nil {
			return "", false, err
		}
		hits, err := h.NodesByHash(ctx, []convtree.Hash{hash})
		if err != nil {
			return "", false, err
		}
		if ref, ok := hits[hash]; ok {
			return ref.ID, true, nil
		}
	}

	for _, n := range roots {
		if convtree.Equal(convtree.Msg{Role: n.Msg.Role.String(), Content: n.Content}, m) {
			return n.ID, true, nil
		}
	}
	return "", false, nil
}

// providerNode is a stored node a request named by its provider message id.
type providerNode struct {
	id    string
	depth int
	msg   convtree.Msg
}

// nodeByProviderMessageID resolves diagnostics.previous_message_id to a node of
// this conversation, and only this conversation.
//
// A node without a tree position — a legacy row the backfill has not placed — is
// not an attach point: reporting it unknown lets the hash chain degrade the
// attach instead of failing the turn on a parent Append cannot chain from.
func (s *CaptureStore) nodeByProviderMessageID(ctx context.Context, h *conv.Handle, providerMessageID string) (providerNode, bool, error) {
	n, ok, err := h.NodeByProviderMessageID(ctx, providerMessageID)
	if err != nil {
		return providerNode{}, false, fmt.Errorf("attach: resolve previous_message_id: %w", err)
	}
	if !ok {
		return providerNode{}, false, nil
	}
	return providerNode{
		id:    n.ID,
		depth: n.Depth,
		msg:   convtree.Msg{Role: n.Msg.Role.String(), Content: n.Content},
	}, true, nil
}

// deepestChainMatch hashes the request's whole chain from a plain root and finds
// the deepest node of this conversation whose stored path hash it matches,
// returning that node's id and its index in msgs.
func (s *CaptureStore) deepestChainMatch(ctx context.Context, h *conv.Handle, msgs []convtree.Msg) (string, int, bool, error) {
	hashes, err := convtree.Chain(convtree.RootSeed(convtree.RootKindRoot, nil), msgs)
	if err != nil {
		return "", 0, false, fmt.Errorf("attach: hash chain: %w", err)
	}
	byHash, err := h.NodesByHash(ctx, hashes)
	if err != nil {
		return "", 0, false, fmt.Errorf("attach: match chain: %w", err)
	}
	for i := len(hashes) - 1; i >= 0; i-- {
		if ref, hit := byHash[hashes[i]]; hit {
			return ref.ID, i, true, nil
		}
	}
	return "", 0, false, nil
}

// priorTurnInputTokens is the approximate size of the context a compaction
// summary replaced: the PREVIOUS turn's input_tokens. This turn's own
// CompleteTurn already ran earlier in streamAndCapture, so excluding it by
// created_at is what selects the prior turn rather than this one. A /clear
// carries no size, so it never asks.
func (s *CaptureStore) priorTurnInputTokens(ctx context.Context, convID string, createdAt time.Time) (*int64, error) {
	var prevIn int64
	err := s.pool.QueryRow(ctx,
		`SELECT coalesce(input_tokens,0) FROM conversations.conversation_turn
		  WHERE conversation_id=$1 AND created_at < $2
		  ORDER BY created_at DESC, id DESC LIMIT 1`,
		convID, createdAt).Scan(&prevIn)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("attach: prior turn input_tokens: %w", err)
	}
	if prevIn <= 0 {
		return nil, nil
	}
	return &prevIn, nil
}

// chainNodes renders parsed messages as append nodes. Content stays verbatim:
// the core applies StorableJSON to it exactly as conv.StorableJSON does.
func chainNodes(msgs []convtree.Msg) ([]conv.NewNode, error) {
	nodes := make([]conv.NewNode, len(msgs))
	for i, m := range msgs {
		role, err := msg.ParseRole(m.Role)
		if err != nil {
			return nil, fmt.Errorf("attach: message %d: %w", i, err)
		}
		nodes[i] = conv.NewNode{Msg: msg.Message{Role: role}, Content: m.Content, Origin: conv.OriginClaudeCode}
	}
	return nodes, nil
}

// setRequestHead records the request's head node on the turn.
func (s *CaptureStore) setRequestHead(ctx context.Context, turnID string, createdAt time.Time, head string) error {
	tag, err := s.pool.Exec(ctx,
		`UPDATE conversations.conversation_turn SET request_head_id = $3::uuid WHERE id = $1::uuid AND created_at = $2`,
		turnID, createdAt, head)
	if err != nil {
		return fmt.Errorf("set request head: %w", err)
	}
	if n := tag.RowsAffected(); n != 1 {
		return fmt.Errorf("set request head: expected 1 row, updated %d (stale/skewed key)", n)
	}
	return nil
}

// looksLikeCompactionSummary reports whether a message's content reads as a
// compaction summary rather than a session preamble. Structural divergence
// alone is not enough to tag a boundary: a thread's first message is its own
// session preamble and always diverges. The leading text must open the way
// Claude Code's summary opens (claudecode.IsCompactionSummary), which is also
// what the display uses to mark the summary.
//
// Conservative in the safe direction: a missed boundary leaves the horizon
// where it was, the divergent head goes uncaptured, and no false resume point
// is recorded, while a false boundary moves the resume point onto an unrelated
// message and loses the history before it. Matching the opening rather than a
// phrase anywhere keeps a preamble whose first prompt merely mentions running
// out of context from being taken for a summary.
func looksLikeCompactionSummary(content []byte) bool {
	return claudecode.IsCompactionSummary(headText(content))
}

// CompactionSummaryKey recognizes the same opening as tree attachment, and
// identifies the summary across requests without retaining its text. Ignore
// leading reminders and content-block encoding differences.
func CompactionSummaryKey(content []byte) [sha256.Size]byte {
	text := headText(content)
	if !claudecode.IsCompactionSummary(text) {
		return [sha256.Size]byte{}
	}
	return sha256.Sum256([]byte(strings.TrimSpace(text)))
}

// headText returns the leading text of a message's content, accepting BOTH
// shapes the Anthropic API allows for `content`: a bare JSON string, and an
// array of content blocks. Claude Code sends its compaction summary in either
// form, so an array-only decode would read a real boundary as "not a summary".
//
// In the array form the leading text is the first text block that is not a
// Claude Code reminder: Claude Code puts its context reminders ahead of the
// summary in the same message, and reading the first block alone would see a
// reminder and miss the boundary. A message with no other text block has no
// leading text.
func headText(content []byte) string {
	trimmed := bytes.TrimSpace(content)
	if len(trimmed) > 0 && trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return ""
		}
		return s
	}
	var blocks []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if err := json.Unmarshal(trimmed, &blocks); err != nil {
		return ""
	}
	for _, b := range blocks {
		if b.Type != "text" || claudecode.IsReminder(b.Text) {
			continue
		}
		return b.Text
	}
	return ""
}

// StoreTurnPrefix records a turn's cache_breakpoints (always) and its
// prefix_content (unless an earlier turn holds it for the same non-empty key).
// It does not touch message rows.
func (s *CaptureStore) StoreTurnPrefix(ctx context.Context, convID, turnID string, createdAt time.Time, prefixKey string, req *anthropicreq.Request) error {
	envelope, breakpoints, err := splitEnvelopeAndBreakpoints(req)
	if err != nil {
		return fmt.Errorf("store turn prefix: %w", err)
	}
	var idx []int
	if err := json.Unmarshal(breakpoints, &idx); err != nil {
		return fmt.Errorf("store turn prefix: read breakpoints: %w", err)
	}
	return s.storeTurnPrefix(ctx, convID, turnID, createdAt, envelope, idx, prefixKey)
}

// StoreTurnPrefixBreakpoints is StoreTurnPrefix with the cache breakpoints
// supplied by the caller. The codec that will place the markers already knows
// where they land, so a caller assembling a native request does not have to
// encode markers into a body only to read them back out.
//
// body is request-shaped (an object whose "messages" array may be empty): the
// shared splitter derives the stored envelope from it exactly as it does for a
// real request, so prefix_content keeps one shape on both paths. breakpoints are
// the message indices carrying markers: an empty slice records [] (markers are
// placed, none on any message), and nil records NULL (the provider does not
// speak the Messages API, so no markers were ever sent). Those are different
// claims and the column keeps them apart.
func (s *CaptureStore) StoreTurnPrefixBreakpoints(ctx context.Context, convID, turnID string, createdAt time.Time, prefixKey string, body []byte, breakpoints []int) error {
	// An undecodable body reports through the splitter, exactly as it did when
	// the splitter owned the decode.
	req, _ := anthropicreq.Parse(body)
	envelope, _, err := splitEnvelopeAndBreakpoints(req)
	if err != nil {
		return fmt.Errorf("store turn prefix: %w", err)
	}
	return s.storeTurnPrefix(ctx, convID, turnID, createdAt, envelope, breakpoints, prefixKey)
}

// storeTurnPrefix writes a turn's envelope and explicit
// breakpoints: the shared write path behind both public entry points. A nil
// breakpoints slice records NULL, an empty one records [].
func (s *CaptureStore) storeTurnPrefix(ctx context.Context, convID, turnID string, createdAt time.Time, envelope []byte, breakpoints []int, prefixKey string) error {
	storePrefix, err := s.needsTurnPrefix(ctx, convID, turnID, createdAt, prefixKey)
	if err != nil {
		return err
	}
	var bps []byte
	if breakpoints != nil {
		bps, err = json.Marshal(breakpoints)
		if err != nil {
			return fmt.Errorf("store turn prefix: marshal breakpoints: %w", err)
		}
	}
	// cache_breakpoints is a per-request property (always recorded); prefix_content
	// is stored unless an earlier turn has reusable content.
	if storePrefix {
		stored, parts, err := prepareTurnPrefix(envelope, prefixKey)
		if err != nil {
			return err
		}
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return fmt.Errorf("store turn prefix: begin: %w", err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if err := prefixpart.StoreParts(ctx, tx, parts); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx,
			`UPDATE conversations.conversation_turn SET prefix_content=$3, cache_breakpoints=$4
              WHERE id=$1::uuid AND created_at=$2 AND prefix_key IS NOT DISTINCT FROM $5::text`,
			turnID, createdAt, stored, bps, nullify(prefixKey))
		if err != nil {
			return fmt.Errorf("store turn prefix: prefix_content: %w", err)
		}
		if tag.RowsAffected() != 1 {
			return fmt.Errorf("store turn prefix: no matching turn with the supplied prefix key")
		}
		return tx.Commit(ctx)
	}
	tag, err := s.pool.Exec(ctx,
		`UPDATE conversations.conversation_turn SET cache_breakpoints=$3
		  WHERE id=$1::uuid AND created_at=$2 AND prefix_key IS NOT DISTINCT FROM $4::text`,
		turnID, createdAt, bps, nullify(prefixKey))
	if err != nil {
		return fmt.Errorf("store turn prefix: breakpoints: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("store turn prefix: no matching turn with the supplied prefix key")
	}
	return nil
}

// prepareTurnPrefix keeps unkeyed envelopes raw, including JSON null. The
// intent's key presence is the marker readers use to decode the stored value.
func prepareTurnPrefix(envelope []byte, prefixKey string) ([]byte, []prefixpart.Part, error) {
	envelope = conv.StorableJSON(envelope)
	if prefixKey == "" {
		return envelope, nil, nil
	}
	stored, parts, err := prefixpart.Split(envelope)
	if err != nil {
		return nil, nil, fmt.Errorf("store turn prefix: split envelope: %w", err)
	}
	return stored, parts, nil
}

// needsTurnPrefix tests for a durable earlier envelope, not just a matching
// intent. A concurrent completion can only make this call store an extra copy.
// Order by intent timestamp and UUID, the same order readers use.
func (s *CaptureStore) needsTurnPrefix(ctx context.Context, convID, turnID string, createdAt time.Time, prefixKey string) (bool, error) {
	if prefixKey == "" {
		return true, nil
	}
	var exists bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS (
		SELECT 1 FROM conversations.conversation_turn
		 WHERE conversation_id=$1 AND prefix_key=$2 AND prefix_content IS NOT NULL
		   AND (created_at, id) < ($3, $4::uuid)
	)`, convID, prefixKey, createdAt, turnID).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("store turn prefix: check for earlier content: %w", err)
	}
	return !exists, nil
}

// splitEnvelopeAndBreakpoints returns (request-minus-messages JSONB, cache_control breakpoint
// ordinals JSONB). Breakpoints are the indices of messages carrying a cache_control marker,
// as a JSON array; envelope is the request with "messages" removed.
func splitEnvelopeAndBreakpoints(req *anthropicreq.Request) (envelope []byte, breakpoints []byte, err error) {
	return req.EnvelopeAndBreakpoints()
}

// AppendResponseMessage appends the canonical assistant message as a child of
// `parentID` — the request head DecomposeRequest returned — with content stored
// verbatim from canonical.content, plus token usage, stop_reason and the
// response's provider message id. canonical is the recorded response body
// routing.ParseCapturedResponse built: the Anthropic message envelope around the
// codec's content blocks, which is what capture stores and what this package
// reads, so nothing here decodes an SDK type. Also sets the turn's
// response_ordinal to the node's ordinal; a turn row that cannot be found to
// point at the reply fails the turn rather than leaving the reply unaccounted
// for.
//
// The tree makes the old ordinal collision impossible to lose a reply to: the
// same reply appended twice is the same node (no new row, head still moves to
// it), and a different reply to the same history is a sibling, not an error. A
// missing parent is a real error and fails the turn: a reply with no request
// head above it would be an orphan.
func (s *CaptureStore) AppendResponseMessage(ctx context.Context, convID, turnID string, createdAt time.Time, parentID string, canonical []byte, in, out int64, stopReason string) error {
	if parentID == "" {
		return fmt.Errorf("append response: no request head to append under (conversation %s)", convID)
	}
	var reply struct {
		Content json.RawMessage `json:"content"`
	}
	if err := json.Unmarshal(canonical, &reply); err != nil {
		return fmt.Errorf("append response: unmarshal canonical: %w", err)
	}
	content := reply.Content
	if len(content) == 0 {
		content = json.RawMessage(`null`)
	}
	return retryDB(ctx, "appendResponse", func(ctx context.Context) error {
		res, err := s.handle(convID).Append(ctx, conv.Append{
			ParentID: parentID,
			Nodes: []conv.NewNode{{
				Msg:               msg.Message{Role: msg.Assistant},
				Content:           conv.StorableJSON(content),
				InputTokens:       &in,
				OutputTokens:      &out,
				StopReason:        stopReason,
				ProviderMessageID: MessageIDFromCanonical(canonical),
				Origin:            conv.OriginClaudeCode,
			}},
		})
		if err != nil {
			return fmt.Errorf("append response: %w", err)
		}
		if len(res.Nodes) != 1 {
			return fmt.Errorf("append response: expected 1 node, got %d", len(res.Nodes))
		}
		tag, err := s.pool.Exec(ctx,
			`UPDATE conversations.conversation_turn SET response_ordinal=$3 WHERE id=$1::uuid AND created_at=$2`,
			turnID, createdAt, res.Nodes[0].Ordinal)
		if err != nil {
			return fmt.Errorf("append response: set response_ordinal: %w", err)
		}
		// Zero rows means the turn row is gone or its key moved (id + created_at is
		// the turn's primary key), so the reply is stored with no pointer back
		// to it from the turn. Fail the turn rather than complete it half-recorded;
		// setRequestHead checks the same thing for the request side.
		if n := tag.RowsAffected(); n != 1 {
			return fmt.Errorf("append response: set response_ordinal: expected 1 row, updated %d (turn row missing or its key moved)", n)
		}
		return nil
	})
}

// RecordThread classifies this turn into its thread and stamps the row:
// response_message_id (the chain key later turns resolve) and thread_id. The
// classification is resolveThread's; the stamp is this method's.
//
// isSubagent is the cc_is_subagent flag parsed from the request's billing
// header (claudethread.BillingFromRequest), decided by the caller so this
// store method never learns to parse Claude Code request bodies.
func (s *CaptureStore) RecordThread(ctx context.Context, session, convID, turnID string, createdAt time.Time, prevMessageID, ownMessageID string, isSubagent bool) error {
	resolve := s.threadResolver()
	return retryDB(ctx, "recordThread", func(ctx context.Context) error {
		// A turn that already completed carries the thread its completion wrote in
		// the same transaction as its nodes; re-stamping it here would only be a
		// second, weaker opinion.
		if done, derr := s.turnCompleted(ctx, turnID, createdAt); derr != nil {
			return derr
		} else if done {
			return nil
		}
		// Classification looks the predecessor up, so it shares the retry: a
		// transient read failure here is the same blip as one in the update.
		threadID, err := resolve(ctx, session, convID, turnID, prevMessageID, isSubagent)
		if err != nil {
			return err
		}
		tag, err := s.pool.Exec(ctx,
			`UPDATE conversations.conversation_turn
			    SET response_message_id = NULLIF($3,''), thread_id = $4::uuid
			  WHERE id=$1::uuid AND created_at=$2`,
			turnID, createdAt, ownMessageID, nullUUID(threadID))
		if err != nil {
			return fmt.Errorf("record thread: update: %w", err)
		}
		if n := tag.RowsAffected(); n != 1 {
			return fmt.Errorf("record thread: expected 1 row, updated %d (stale/skewed key)", n)
		}
		return nil
	})
}

// resolveThread classifies one turn into its thread, from the two signals the
// request carries:
//
//   - A resolvable predecessor (diagnostics.previous_message_id resolves to a
//     turn anywhere in the session's family, root row or branch) continues
//     that turn's thread, and its thread_id is copied verbatim: NULL means the
//     main thread, so this turn keeps NULL and stays on the bare session row;
//     a set id means a subagent thread and is inherited.
//   - No resolvable predecessor makes the turn a thread root: thread_id NULL
//     (main thread) when the billing header does not mark it a subagent, its
//     own id (a new thread) when it does. The proxy pre-mints that founding
//     turn's id and routes the founding REQUEST to the branch named after it
//     (beginCapture), so a new thread never shares the root row's ordinal
//     space at all; the returned id still names the turn so later turns
//     resolve, and so a founding request whose response was lost (its append
//     failed) keeps its thread identity.
//
// The predecessor lookup is family-scoped (the session's root conversation and
// every "<session>:<threadID>" branch, same shape as
// ThreadOfPredecessorInSession), not scoped to the turn's own conversation: a
// thread's later turns live on a branch while their predecessor's turn lives
// on the root, and a per-conversation lookup would break every chain at that
// boundary and fork a fresh thread per request.
//
// Unresolvable must never fall back to "the most recent turn": that is exactly
// the guess that put concurrent subagents on one thread to begin with.
func (s *CaptureStore) resolveThread(ctx context.Context, session, convID, turnID, prevMessageID string, isSubagent bool) (string, error) {
	// Main thread by default: thread_id NULL is the convention that keeps the
	// session's root conversation on the bare external_ref.
	threadID := ""
	if isSubagent && prevMessageID == "" {
		// A concurrent subagent's first turn: a new thread root.
		threadID = turnID
	}
	if prevMessageID != "" {
		prevThread, err := s.predecessorThreadID(ctx, session, convID, prevMessageID)
		switch {
		case err == nil:
			// Continue the predecessor's thread, NULL and all.
			threadID = prevThread
		case errors.Is(err, pgx.ErrNoRows):
			// Root: a first turn, a pre-0030 predecessor, or a chain broken by a
			// failed turn that never recorded its id. A subagent here is still a
			// new thread root; the main thread stays NULL.
			if isSubagent {
				threadID = turnID
			}
		default:
			return "", fmt.Errorf("record thread: resolve predecessor: %w", err)
		}
	}
	return threadID, nil
}

// threadResolver returns the function that classifies a turn into its thread:
// the test seam when one is set, resolveThread otherwise.
func (s *CaptureStore) threadResolver() func(ctx context.Context, session, convID, turnID, prevMessageID string, isSubagent bool) (string, error) {
	if s.resolveThreadFn != nil {
		return s.resolveThreadFn
	}
	return s.resolveThread
}

// predecessorThreadID resolves prevMessageID one hop back to the turn that
// produced it and answers that turn's thread_id, "" when the predecessor is
// the main thread. ErrNoRows means the predecessor does not resolve; anything
// else is a database error the caller must not swallow into a root decision.
func (s *CaptureStore) predecessorThreadID(ctx context.Context, session, convID, prevMessageID string) (string, error) {
	if session == "" {
		// No session header: the conversation has no external_ref, so there is
		// no family and the turn's own conversation is the whole scope.
		var prevThread string
		err := s.pool.QueryRow(ctx,
			`SELECT coalesce(thread_id::text, '') FROM conversations.conversation_turn
			  WHERE conversation_id=$1::uuid AND response_message_id=$2
			  ORDER BY created_at DESC LIMIT 1`,
			convID, prevMessageID).Scan(&prevThread)
		return prevThread, err
	}
	// ThreadOfPredecessorInSession answered the identical question at the start
	// of this turn, and the predecessor turn has not changed since: reuse it.
	// Consumed once, so a retry of this call asks the database again.
	if m, ok := s.memo.takeThread(session, prevMessageID); ok {
		if !m.found {
			return "", pgx.ErrNoRows
		}
		return m.threadID, nil
	}
	var prevThread string
	err := s.pool.QueryRow(ctx,
		`SELECT coalesce(t.thread_id::text, '')
		   FROM conversations.conversation_turn t
		   JOIN conversations.conversation c ON c.id = t.conversation_id
		  WHERE c.driven_by = 'client'
		    AND (c.external_ref = $1
		         OR (c.external_ref COLLATE "C" >= $1 || ':' AND c.external_ref COLLATE "C" < $1 || ';'))
		    AND t.response_message_id = $2
		  ORDER BY t.created_at DESC LIMIT 1`,
		session, prevMessageID).Scan(&prevThread)
	return prevThread, err
}

// MessageIDFromCanonical reads the assistant message id out of a canonical
// response. Both branches of routing.ParseCapturedResponse carry it: the SSE
// branch reassembles the stream with msg.Accumulator and renders the envelope
// from the codec's blocks (capturedResponse, pkg/routing/sse.go), the JSON
// branch is the upstream body verbatim.
func MessageIDFromCanonical(canonical []byte) string {
	var m struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(canonical, &m); err != nil {
		return ""
	}
	return m.ID
}

// nullUUID renders an empty id as SQL NULL. Kept separate from nullify to
// mark the columns it feeds as UUID foreign keys, where an empty string is
// not merely "unattributed" — it is a cast error at insert time.
func nullUUID(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// nullify maps "" to nil so empty strings persist as SQL NULL.
func nullify(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// intPtrOrNil maps a nil *int to nil so pgx writes SQL NULL rather than a zero
// for an unset integer column.
func intPtrOrNil(p *int) any {
	if p == nil {
		return nil
	}
	return *p
}

// nullifyBytes maps a nil/empty []byte to nil so pgx writes SQL NULL instead
// of an empty JSONB value for a not-yet-set (or intentionally omitted) column.
func nullifyBytes(b []byte) any {
	if len(b) == 0 {
		return nil
	}
	return b
}

// ---- retry helpers --------------------------------------------------------

// dbRetryDelays defines the backoff sequence for DB retries (3 retries after
// the initial attempt). A package var (not a local literal) so tests can
// shrink it instead of sleeping through a real 1s/3s/5s sequence.
var dbRetryDelays = []time.Duration{1 * time.Second, 3 * time.Second, 5 * time.Second}

// retryDB wraps a database operation with retries on transient errors.
// Each attempt gets its own sub-context (20s timeout, bounded by ctx's own
// deadline when tighter). retryDB does NOT log the final outcome — callers
// log that at their level; it only WARNs on each retry it takes.
func retryDB(ctx context.Context, op string, fn func(context.Context) error) error {
	for attempt := 0; ; attempt++ {
		subCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		err := fn(subCtx)
		cancel()
		if err == nil || !isRetryableDB(err, ctx) {
			return err
		}
		if attempt >= len(dbRetryDelays) {
			return err
		}
		slog.Warn("capture: retrying db op", "op", op, "attempt", attempt+1, "error", err)
		select {
		case <-time.After(dbRetryDelays[attempt]):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// isRetryableDB reports whether a database error is transient and worth
// retrying. ctx must be checked first: if ctx.Err() != nil the parent is
// shutting down and no retry should be attempted regardless of the error
// shape — mirrors agentloop.isRetryable, and (unlike relying on retryDB's
// own select against ctx.Done()) makes cancellation deterministic rather
// than racing time.After when both fire on an already-canceled context.
// A lost lease is likewise deliberately not retryable: it is an answer, not a
// blip.
func isRetryableDB(err error, ctx context.Context) bool {
	if ctx.Err() != nil {
		return false
	}
	if err == nil {
		return false
	}
	// context.DeadlineExceeded from our sub-context is transient (the op
	// timed out, but the DB itself is reachable and may succeed next time).
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	// Network errors.
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return true
	}
	// pgx connection/pool exhaustion errors.
	if isPgTransient(err) {
		return true
	}
	return false
}

// isPgTransient detects pgx-level transient errors: deadlocks (40P01) and
// serialization failures (40001). Connection failures already surface as
// net.OpError (caught above), so only explicit SQLSTATEs are classified here.
func isPgTransient(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	switch pgErr.SQLState() {
	case "40P01", "40001": // deadlock_detected, serialization_failure
		return true
	default:
		return false
	}
}

// ModelTokens is one model's token totals within a conversation.
type ModelTokens struct {
	Model                 string
	InputTokens           int64
	OutputTokens          int64
	CacheReadTokens       int64
	CacheCreationTokens   int64
	CacheCreation1hTokens int64
}

// ConversationTokens returns per-model token totals across a conversation's
// completed turns, for pricing a running cost.
//
// Grouped by model rather than summed flat because a conversation can change
// model mid-flight — a failover to OpenRouter, a caller switching lines — and
// the models price differently. Summing every turn's tokens together and
// pricing them once would silently bill the whole conversation at whichever
// model happened to be asked about.
//
// Errored and in-flight turns are excluded: a failed turn's usage is partial or
// zero, and charging for it would make the total drift from the invoice.
func (s *CaptureStore) ConversationTokens(ctx context.Context, convID string) ([]ModelTokens, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT COALESCE(model,''),
		        COALESCE(SUM(input_tokens),0), COALESCE(SUM(output_tokens),0),
		        COALESCE(SUM(cache_read_tokens),0), COALESCE(SUM(cache_creation_tokens),0), COALESCE(SUM(cache_creation_1h_tokens),0)
		   FROM conversations.conversation_turn
		  WHERE conversation_id = $1::uuid AND status = 'complete'
		  GROUP BY model`, convID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ModelTokens
	for rows.Next() {
		var m ModelTokens
		if err := rows.Scan(&m.Model, &m.InputTokens, &m.OutputTokens, &m.CacheReadTokens, &m.CacheCreationTokens, &m.CacheCreation1hTokens); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}
