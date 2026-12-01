// SPDX-License-Identifier: Apache-2.0

package integration_test

// agent_note end to end: one agent's note reaches another agent it may read,
// and every boundary the daemon decides about it holds on a REAL daemon over
// the MOUNTED Connect route with credentials the daemon itself issued.
//
// What only this file can prove. Controller.Note, connectapi.Server.Note and
// the two policy tables are each unit-tested; what none of those see is the
// composition the wire actually serves: the per-child secret a spawn really
// minted, the connectPolicyInterceptor connectControlRoute really composes on
// both mounts, the durable inbox really holding a row, and the recipient's
// conversation really carrying the note as injected text under kind "note"
// rather than as user speech. A handler-level test with an identity injected
// into the context cannot see the interceptor at all, so it passes whatever
// connectPolicyTable says about Note; only the route can pin the classification
// (the TestConnectInstallExecutorRouteAdmission pattern).
//
// Who holds a credential, and why: a per-child secret is minted only for the
// kinds the daemon launches with one, so the SENDER here is a claude child
// (proxyChildEnv delivers RAFIKI_MCP_TOKEN in its environment) and the test
// presents it over Connect directly. The RECIPIENTS are fundi children: they run
// in-process with no environment and can never hold a credential, and the
// hidden --fake-turns sender is the one kind that produces a real persisted
// transcript without a provider.
//
// Pendingness comes from the recipient being MID-TURN, not from a clock: while
// childIsBusy is true the event buffer defers the flush, so the durable row
// stays in state 'pending' until the child's idle transition drains it
// (pkg/eventbuf's busy gate -> DrainIdle). The blocking fake /v1/messages
// (blockingFakeLLM) is what holds a fundi child there for as long as the test
// needs, so no assertion below depends on how fast the daemon is.
//
// Same rules as mcp_test.go and owner_scoped_reads_test.go: -count=1 always,
// because go test caching cannot see through to a daemon subprocess, and the
// shared test database is NOT reset between runs, so every note carries a
// per-run unique marker and nothing asserts on a global row count.

import (
	"context"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/connectapi"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/rpcreason"

	"github.com/multigres/testkit/assert"
)

// ─── harness ─────────────────────────────────────────────────────────────────

// agentNoteDaemon boots the daemon every note test drives: the fake-claude
// fixture for the sending child, executors off so a claude spawn takes the
// local-subprocess path that fixture observes, and a short event-buffer
// debounce so a note to an IDLE recipient is delivered in a fraction of a
// second instead of the 5s default (pkg/eventbuf's debounce is a batching
// window, not a delivery guarantee, so shortening it changes no behaviour
// under test). extraEnv appends last, which is how the pending tests swap in a
// providers file pointing at the blocking fake upstream.
func agentNoteDaemon(t *testing.T, extra ...string) (*daemon, string) {
	t.Helper()
	dumps := t.TempDir()
	env := append([]string{
		"RAFIKI_EXECUTORS_ENABLED=0",
		"CLAUDE_BINARY=" + fakeClaudeBin(t),
		"FAKE_CLAUDE_DIR=" + dumps,
		"RAFIKI_EVENTBUF_DEBOUNCE_MS=200",
	}, extra...)
	d := bootDaemonDB(t, nextDaemonID(), append(noRealProviderEnv(), env...)...)
	t.Cleanup(func() {
		d.stopDaemonNoRemove()
		os.RemoveAll(d.homeDir)
	})
	return d, dumps
}

// agentNoteBusyDaemon is agentNoteDaemon whose fundi children reach a blocking
// fake /v1/messages, so a turn they are sent stays in flight until the test
// releases it. Nothing about the note path itself differs.
func agentNoteBusyDaemon(t *testing.T) (*daemon, string, *blockingFakeLLM) {
	t.Helper()
	fake := newBlockingFakeLLM(t)
	d, dumps := agentNoteDaemon(t, "RAFIKI_PROVIDERS="+writeFakeSSEProviders(t, fake.srv.URL))
	return d, dumps, fake
}

// agentNoteFundi spawns one fundi child AS token (a user credential, so the
// daemon stamps the child's owner and the sender can read it) with an explicit
// model and no fake-turns sender: the child's only way to answer is the
// upstream its model resolves to.
func agentNoteFundi(t *testing.T, ctx context.Context, client rafikiv1connect.ControlClient, token, name, model string) string {
	t.Helper()
	ck := assert.NewAborting(t)
	resp, err := client.Spawn(ctx, authorize(token, connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd:       t.TempDir(),
		Name:      name,
		NoSession: true,
		Kind:      protocol.KindFundi,
		Model:     model,
	})))
	ck.NoError(err, "Spawn(fundi %s, model %s)", name, model)
	ck.NotEq("", resp.Msg.GetChildId(), "spawn returned empty childId")
	return resp.Msg.GetChildId()
}

// agentNote sends one note as token over the mounted Connect route and returns
// the daemon's answer. "" is the local socket's operator trust, which every
// refusal test uses as the CONTROL: an operator may note nothing, but it may
// read anything, so a daemon that refused everything would fail there first.
func agentNote(ctx context.Context, client rafikiv1connect.ControlClient, token, target, text string) error {
	_, err := client.Note(ctx, authorize(token, connect.NewRequest(&rafikiv1.NoteRequest{
		ChildId: target,
		Text:    text,
	})))
	return err
}

// noteInjected is one injected block of a user message, as a reader of a
// transcript sees it: what kind the daemon marked it, and the text it carries
// with the envelope already unwrapped.
type noteInjected struct {
	kind string
	text string
}

// agentNoteInjected collects the injected blocks of a history. They live in
// UserMessage.injected, never in .content: that split is what stops an injected
// note being read as something the user typed.
func agentNoteInjected(events []*rafikiv1.Event) []noteInjected {
	var out []noteInjected
	for _, ev := range events {
		um := ev.GetUserMessage()
		if um == nil {
			continue
		}
		for _, b := range um.GetInjected() {
			if tb := b.GetText(); tb != nil {
				out = append(out, noteInjected{kind: b.GetInjectedKind(), text: tb.GetText()})
			}
		}
	}
	return out
}

// agentNoteContentTexts collects the NON-injected user text of a history: the
// control that proves a note did not land as ordinary user speech.
func agentNoteContentTexts(events []*rafikiv1.Event) []string {
	var out []string
	for _, ev := range events {
		for _, b := range ev.GetUserMessage().GetContent() {
			if tb := b.GetText(); tb != nil {
				out = append(out, tb.GetText())
			}
		}
	}
	return out
}

// agentNoteSatisfied reports whether every wanted substring set is carried by
// ONE injected block of kind "note". Several senders' notes to one recipient
// coalesce into a single frame at delivery, so a set must be satisfied together
// rather than across blocks; separate deliveres each get their own block.
func agentNoteSatisfied(blocks []noteInjected, want [][]string) bool {
	for _, needs := range want {
		found := false
		for _, b := range blocks {
			if b.kind != injectedNoteKind {
				continue
			}
			matched := true
			for _, w := range needs {
				if !strings.Contains(b.text, w) {
					matched = false
					break
				}
			}
			if matched {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// injectedNoteKind is the kind a delivered note must carry: the injection
// envelope's source, which is also the inbox source the note is queued under.
// It IS inject.KindNote, named through the constant so a rename cannot leave
// these assertions green against a source the daemon stopped using.
const injectedNoteKind = string(inject.KindNote)

// waitAgentNote polls the recipient's history over the operator socket until
// every wanted substring set appears in one "note" block. It waits on the
// daemon's own answer rather than on a clock: a fundi child's conversation id
// is only recorded once its first turn has run, so GetHistory answers NotFound
// until then.
func waitAgentNote(t *testing.T, ctx context.Context, client rafikiv1connect.ControlClient, childID string, want [][]string) []noteInjected {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	var lastErr error
	var last []noteInjected
	for time.Now().Before(deadline) {
		events, err := ownerScopedHistory(ctx, client, "", childID)
		lastErr = err
		if err == nil {
			last = agentNoteInjected(events)
			if agentNoteSatisfied(last, want) {
				return last
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("child %s never carried an injected %q block containing %v within 60s (last error: %v; last injected: %+v)",
		childID, injectedNoteKind, want, lastErr, last)
	return nil
}

// noteInboxRow is one inbox row addressed to a child of this test.
type noteInboxRow struct {
	childID string
	source  string
	key     string
	state   string
}

// agentNoteInboxRows reads the inbox rows addressed to childIDs. Scoped to the
// test's OWN children: the shared database is never reset, so a global count
// would be meaningless.
func agentNoteInboxRows(t *testing.T, pool *pgxpool.Pool, childIDs ...string) []noteInboxRow {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	rows, err := pool.Query(ctx, `SELECT child_id, source, coalesce_key, state
		FROM conversations.agent_inbox
		WHERE child_id = ANY($1)
		ORDER BY accepted_at ASC, id ASC`, childIDs)
	assert.NewAborting(t).NoError(err, "read agent_inbox rows for %v", childIDs)
	defer rows.Close()
	var out []noteInboxRow
	for rows.Next() {
		var r noteInboxRow
		assert.NewAborting(t).NoError(rows.Scan(&r.childID, &r.source, &r.key, &r.state), "scan agent_inbox row")
		out = append(out, r)
	}
	assert.NewAborting(t).NoError(rows.Err(), "iterate agent_inbox rows")
	return out
}

// agentNoteInboxNotes filters those rows to the ones a note wrote.
func agentNoteInboxNotes(rows []noteInboxRow) []noteInboxRow {
	var out []noteInboxRow
	for _, r := range rows {
		if r.source == injectedNoteKind {
			out = append(out, r)
		}
	}
	return out
}

// releaseBlockedOnce returns a func that closes the blocking fake's release
// channel at most once. A test that fails before its own release would
// otherwise leave the daemon's in-flight request waiting out the fake's 90s
// fallback, and the fixture's httptest server would then spend t.Cleanup's
// Close waiting on that same request: a fast failure would read as a hang.
func releaseBlockedOnce(fake *blockingFakeLLM) func() {
	var once sync.Once
	return func() { once.Do(func() { close(fake.release) }) }
}

// agentNoteOwner reads the owner recorded on a child's row, returning "" for a
// NULL-owner row. childOwnerUserID fails on the empty case (an owner-scope test
// needs an owned lineage); this file needs the ownerless one as well, so it
// reads the column itself.
func agentNoteOwner(t *testing.T, pool *pgxpool.Pool, childID string) string {
	t.Helper()
	var owner *string
	assert.NewAborting(t).NoError(pool.QueryRow(context.Background(),
		`SELECT owner_user_id FROM conversations.child WHERE child_id = $1`, childID).Scan(&owner),
		"read owner_user_id of child %s", childID)
	if owner == nil {
		return ""
	}
	return *owner
}

// ─── the tests ───────────────────────────────────────────────────────────────

// TestAgentNoteSiblingDelivers is the headline: a child credential's note
// reaches a SIBLING (another top-level agent of the same owner, outside the
// sender's spawn subtree), the recipient runs a turn, and the note arrives in
// its transcript as INJECTED text of kind "note" naming the sender.
//
// Fails if AuthorizeRead falls back to Authorize (the sibling would refuse), if
// canReadChild's owner arm is dropped, if the note is queued under a source
// other than inject.KindNote (the recipient would read it as user speech, with
// no injected kind), or if the fragment stops naming its sender.
func TestAgentNoteSiblingDelivers(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	d, dumps := agentNoteDaemon(t)
	client := d.connectClient()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	userToken := d.createMCPUser(t)
	childA, credentialA := ownerScopedCredentialChild(t, d, dumps, userToken, "owner-note-a")
	childB := ownerScopedSpawnFundi(t, ctx, client, userToken, "owner-note-b")
	ck.NotEq(childB, childA, "the sender and the recipient must be different agents")

	marker := uniqueMarker("zqnotesib")
	note := marker + " rebased main under you, pull before you commit"
	ck.NoError(agentNote(ctx, client, credentialA, childB, note), "child A's note to its sibling B")

	// The note arrives as one injected block naming its sender, by name and id,
	// and carrying the exact text the sender wrote.
	waitAgentNote(t, ctx, client, childB, [][]string{{"from owner-note-a", childA, note}})

	// And it WOKE the recipient: the note turn is in the transcript with the
	// reply the scripted sender gave it.
	events := waitChildHistory(t, ctx, client, childB, 2)
	ck.True(ownerScopedContainsText(ownerScopedEventTexts(events), "telemetry fixture reply"),
		"the recipient never ran a turn for the note; texts = %v", ownerScopedEventTexts(events))

	// It is injected, never user speech: the display split is what stops a
	// reader (or a replay) treating a peer's note as the user's instruction.
	ck.False(ownerScopedContainsText(agentNoteContentTexts(events), marker),
		"the note landed in the recipient's ordinary user content; it must be injected text")
}

// TestAgentNoteRefusalsAreIdentical is the no-oracle rule on the wire: a child
// of a DIFFERENT owner, an unknown id and an agent in an OWNERLESS lineage all
// answer with one PermissionDenied carrying one sentence, and none of them
// receives an inbox row.
//
// The ownerless arm is a child spawned over the local socket (no credential, so
// no owner is stamped): it is the shape an owner-scoped read must refuse rather
// than treat as "everyone's", and the harness can build one, so it is a real arm
// rather than a skip.
//
// Fails if the read check moves AFTER the target load (an unknown id would then
// answer not-found), if either refusal gets its own wording, or if the refusal
// persists a row.
func TestAgentNoteRefusalsAreIdentical(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		t.Skip("RAFIKI_TEST_DSN not set")
	}
	d, dumps := agentNoteDaemon(t)
	pool := openPool(t, dsn)
	client := d.connectClient()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	userToken := d.createMCPUser(t)
	_, credentialA := ownerScopedCredentialChild(t, d, dumps, userToken, "owner-note-refuse-a")

	// Another user's agent, on this same daemon.
	_, otherToken := createRecallUser(t, pool, "note-refuse-other-"+nextDaemonID(), false)
	foreign := ownerScopedSpawnFundi(t, ctx, client, otherToken, "note-refuse-foreign")

	// An agent in an OWNERLESS lineage.
	ownerless := ownerScopedSpawnFundi(t, ctx, client, "", "note-refuse-ownerless")
	ck.Eq("", agentNoteOwner(t, pool, ownerless), "the ownerless arm must have no owner, or it is not the case under test")
	ck.NotEq("", agentNoteOwner(t, pool, foreign), "the foreign arm must have an owner, or it is the ownerless case twice")

	unknown := "c_no_such_child_" + strings.ReplaceAll(nextDaemonID(), "-", "")
	foreignErr := agentNote(ctx, client, credentialA, foreign, "hello")
	unknownErr := agentNote(ctx, client, credentialA, unknown, "hello")
	ownerlessErr := agentNote(ctx, client, credentialA, ownerless, "hello")

	ck.Require().NotNil(foreignErr, "a note to another owner's agent did not fail")
	ck.Require().NotNil(unknownErr, "a note to an unknown id did not fail")
	ck.Require().NotNil(ownerlessErr, "a note to an ownerless lineage did not fail")
	for _, tc := range []struct {
		name string
		err  error
		id   string
	}{
		{"another owner's agent", foreignErr, foreign},
		{"an unknown id", unknownErr, unknown},
		{"an ownerless lineage", ownerlessErr, ownerless},
	} {
		ck.Eq(connect.CodePermissionDenied, connect.CodeOf(tc.err),
			"a note to %s = %v, want %v", tc.name, tc.err, connect.CodePermissionDenied)
		// One sentence: the only part that may differ is the id the sender
		// already knew it asked for.
		ck.Eq(strings.ReplaceAll(foreignErr.Error(), foreign, tc.id), tc.err.Error(),
			"a note to %s must answer identically to another owner's agent, or ids can be probed", tc.name)
	}

	ck.Empty(agentNoteInboxNotes(agentNoteInboxRows(t, pool, foreign, ownerless)),
		"a refused note persisted an inbox row")
}

// TestAgentNoteSelfIsRefused: a note addressed to the caller's own id is
// refused before any lookup, and nothing is delivered.
//
// Fails if the self address stops being its own refusal: AuthorizeRead ADMITS
// the caller's own id, so a self note that fell through to the read boundary
// would be accepted and would wake the sender with its own message.
func TestAgentNoteSelfIsRefused(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		t.Skip("RAFIKI_TEST_DSN not set")
	}
	d, dumps := agentNoteDaemon(t)
	pool := openPool(t, dsn)
	client := d.connectClient()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	userToken := d.createMCPUser(t)
	childA, credentialA := ownerScopedCredentialChild(t, d, dumps, userToken, "owner-note-self-a")

	err := agentNote(ctx, client, credentialA, childA, uniqueMarker("zqnoteself")+" talking to myself")
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err),
		"a note to the caller's own id = %v, want %v", err, connect.CodePermissionDenied)
	ck.True(err != nil && strings.Contains(err.Error(), "another agent"),
		"the self refusal must say a note names another agent; got %q", err)

	ck.Empty(agentNoteInboxNotes(agentNoteInboxRows(t, pool, childA)),
		"a self note persisted an inbox row")
}

// TestAgentNoteUserCredentialRefused pins the connectPolicyTable row for Note
// through the MOUNTED route, with credentials the daemon really issued.
//
// The credential matrix is the finding (the TestConnectInstallExecutorRouteAdm
// pattern): a `childScoped` row admits the per-child secret and refuses the
// bare per-boot secret, while a `userOnly` row admits neither child credential
// and an `anyCaller` row admits the per-boot secret too.
//
//	credential          ListModels (anyCaller)  Note (childScoped)
//	per-child secret    admitted                admitted
//	per-boot secret     admitted                REFUSED
//	user token          admitted                REFUSED (by the handler)
//
// A user credential is admitted by the GATE on every childScoped row (it passes
// every row) and refused by the handler, which resolves the caller's own
// position in the tree and can find none: a note has no operator flavour, and an
// operator already has Send. That refusal is the observable, and reclassifying
// the row cannot make a user note succeed.
//
// The two child credentials are refused with the SAME code either way, so the
// bare-token arm cannot rest on the code alone: under a childScoped row the
// refusal is the GATE's (naming the procedure and the credential), while under
// an anyCaller row the call is admitted and the HANDLER's own child-position
// check refuses it instead. That is the one seam a reclassification to
// anyCaller moves, so the arm pins whose sentence came back.
//
// Fails if the row becomes userOnly (the per-child secret is refused), if it
// becomes anyCaller (the per-boot secret is admitted), or if the mount stops
// composing connectControlRoute.
func TestAgentNoteUserCredentialRefused(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	d, dumps := agentNoteDaemon(t)
	client := d.connectClient()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	userToken := d.createMCPUser(t)
	childA, credentialA := ownerScopedCredentialChild(t, d, dumps, userToken, "owner-note-cred-a")
	childB := ownerScopedSpawnFundi(t, ctx, client, userToken, "owner-note-cred-b")

	// The per-boot proxy bearer the same child also holds: a real credential
	// that names no child.
	dump := waitClaudeDump(t, d, dumps, childA)
	bootToken := dump.envValue("ANTHROPIC_AUTH_TOKEN")
	ck.Require().NotEq("", bootToken, "the spawned claude child's environment carries no ANTHROPIC_AUTH_TOKEN")
	ck.Require().NotEq(credentialA, bootToken, "the per-child secret and the per-boot secret must differ")

	marker := uniqueMarker("zqnotecred")

	// The per-child secret is ADMITTED: childScoped is the row under test.
	ck.NoError(agentNote(ctx, client, credentialA, childB, marker+" from the child credential"),
		"a per-child secret was refused on a childScoped row")

	// The per-boot secret resolves (ListModels is anyCaller) and is still
	// refused here: that is what separates childScoped from anyCaller.
	_, listErr := client.ListModels(ctx, authorize(bootToken, connect.NewRequest(&rafikiv1.ListModelsRequest{})))
	ck.NoError(listErr, "ListModels (anyCaller) as the per-boot secret; the credential did not resolve, so the refusal below would prove nothing")
	bootErr := agentNote(ctx, client, bootToken, childB, marker+" from the per-boot secret")
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(bootErr),
		"the bare per-boot proxy secret was admitted to Note; an anyCaller row would, a childScoped one must not")
	ck.Require().Error(bootErr, "the bare per-boot secret's note did not fail")
	ck.StrContains(bootErr.Error(), "requires a user credential",
		"the refusal must be the policy gate's (the row is childScoped); got %q", bootErr.Error())
	ck.StrContains(bootErr.Error(), "per-boot secret with no session attribution",
		"the gate must name the credential it refused; got %q", bootErr.Error())
	ck.NotStrContains(bootErr.Error(), "requires a script child credential",
		"the call was ADMITTED and refused by the handler instead, which is an anyCaller row; got %q", bootErr.Error())

	// A user credential is refused by the handler.
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(agentNote(ctx, client, userToken, childB, marker+" from a user")),
		"a user credential was admitted to Note; only a child credential has a position to note from")
}

// TestAgentNoteExitedTargetIsRefused: a note to an EXITED agent is refused with
// the child_exited reason rather than queued into an inbox no resume is coming
// for, and nothing is persisted.
//
// Fails if the exited check is dropped (the row is queued and silently never
// delivered) or if the target is resumed instead (a note must not be a hidden
// agent_resume).
func TestAgentNoteExitedTargetIsRefused(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		t.Skip("RAFIKI_TEST_DSN not set")
	}
	d, dumps := agentNoteDaemon(t)
	pool := openPool(t, dsn)
	client := d.connectClient()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	userToken := d.createMCPUser(t)
	_, credentialA := ownerScopedCredentialChild(t, d, dumps, userToken, "owner-note-gone-a")
	childB := ownerScopedSpawnFundi(t, ctx, client, userToken, "owner-note-gone-b")

	_, err := client.Kill(ctx, authorize(userToken, connect.NewRequest(&rafikiv1.KillRequest{ChildId: childB})))
	ck.NoError(err, "Kill(child B)")
	waitForStatus(t, d, childB, string(protocol.StatusExited), 30*time.Second)

	err = agentNote(ctx, client, credentialA, childB, uniqueMarker("zqnotegone")+" are you still there")
	ck.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err),
		"a note to an exited agent = %v, want %v", err, connect.CodeFailedPrecondition)
	ck.Eq(protocol.ErrChildExited, rpcreason.Reason(err),
		"the refusal must carry the child_exited reason, not a generic failed_precondition; got %v", err)

	ck.Empty(agentNoteInboxNotes(agentNoteInboxRows(t, pool, childB)),
		"a note to an exited agent persisted an inbox row")
	ck.Eq(string(protocol.StatusExited), getChild(t, client, childB).GetStatus(),
		"the refused note resumed the target")
}

// TestAgentNotePendingGuard: while the recipient cannot take a delivery, one
// note per (sender, target) is all the sender gets, and the pair clears once the
// row is delivered.
//
// The recipient is kept MID-TURN on the blocking fake /v1/messages
// (blockingFakeLLM): the event buffer's busy gate defers the flush, so the
// durable row stays 'pending' and the guard reads it there. No clock is
// involved: the row cannot leave 'pending' until the child's idle transition
// drains it.
//
// Fails if the pending check in Controller.Note is dropped (note 2 is accepted
// and the recipient gets two turns for one thought), or if it is made permanent
// (note 3 after delivery must be accepted).
func TestAgentNotePendingGuard(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	d, dumps, fake := agentNoteBusyDaemon(t)
	client := d.connectClient()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	userToken := d.createMCPUser(t)
	_, credentialA := ownerScopedCredentialChild(t, d, dumps, userToken, "owner-note-pending-a")
	childB := agentNoteFundi(t, ctx, client, userToken, "owner-note-pending-b", "fakellm/mini")
	release := releaseBlockedOnce(fake)
	t.Cleanup(release)

	// Put B mid-turn and wait for the request itself, not for its status: the
	// status turns before the request leaves, and the busy gate is about the
	// child being inside a turn.
	sendPrompt(t, client, childB, uniqueMarker("zqnotepending")+" work on the long task")
	select {
	case <-fake.arrived:
	case <-time.After(30 * time.Second):
		t.Fatalf("the blocking upstream never received child B's request\nstderr:\n%s", d.stderr.tail(4000))
	}

	marker := uniqueMarker("zqnotepending")
	ck.NoError(agentNote(ctx, client, credentialA, childB, marker+" note one, queued behind the turn"),
		"the first note to a busy recipient")

	err := agentNote(ctx, client, credentialA, childB, marker+" note two, while one is still undelivered")
	ck.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err),
		"a second undelivered note = %v, want %v", err, connect.CodeFailedPrecondition)
	ck.Eq(protocol.ErrNotePending, rpcreason.Reason(err),
		"the second note must carry the note_pending reason; got %v", err)

	// Release the turn: B finishes it, goes idle, and the idle drain delivers.
	release()
	waitAgentNote(t, ctx, client, childB, [][]string{{"from owner-note-pending-a", marker + " note one"}})

	// The row is consumed now, so the pair is clear again.
	ck.NoError(agentNote(ctx, client, credentialA, childB, marker+" note three, after delivery"),
		"a note after the previous one was delivered")
}

// TestAgentNoteDifferentSendersBothAccepted: the flood guard is per (sender,
// target) pair, not per target. Two different senders' notes to one busy
// recipient are both accepted, and the recipient eventually sees both bodies,
// each naming its own sender.
//
// Fails if the pending check drops its sender clause (the second sender is
// refused, or the senders' notes overwrite each other through the inbox's
// coalesce key), or if the fragment stops naming its sender (the two bodies
// would be indistinguishable in the coalesced frame).
func TestAgentNoteDifferentSendersBothAccepted(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	d, dumps, fake := agentNoteBusyDaemon(t)
	client := d.connectClient()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	userToken := d.createMCPUser(t)
	_, credentialA := ownerScopedCredentialChild(t, d, dumps, userToken, "owner-note-pair-a")
	_, credentialC := ownerScopedCredentialChild(t, d, dumps, userToken, "owner-note-pair-c")
	childB := agentNoteFundi(t, ctx, client, userToken, "owner-note-pair-b", "fakellm/mini")
	release := releaseBlockedOnce(fake)
	t.Cleanup(release)

	sendPrompt(t, client, childB, uniqueMarker("zqnotepair")+" work on the long task")
	select {
	case <-fake.arrived:
	case <-time.After(30 * time.Second):
		t.Fatalf("the blocking upstream never received child B's request\nstderr:\n%s", d.stderr.tail(4000))
	}

	marker := uniqueMarker("zqnotepair")
	ck.NoError(agentNote(ctx, client, credentialA, childB, marker+" from sender A"), "sender A's note")
	ck.NoError(agentNote(ctx, client, credentialC, childB, marker+" from sender C"),
		"a different sender's note to the same busy recipient; the guard is per pair, not per target")

	release()
	waitAgentNote(t, ctx, client, childB, [][]string{
		{"from owner-note-pair-a", marker + " from sender A"},
		{"from owner-note-pair-c", marker + " from sender C"},
	})
}

// TestAgentNoteOversize: a note past the cap is refused before anything is
// persisted, so the recipient's transcript never gains a truncated fragment.
//
// Fails if the cap is checked on the untrimmed text (a note padded with
// whitespace would be refused) or dropped entirely (an oversized row lands, or
// is truncated on the way to the recipient).
func TestAgentNoteOversize(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		t.Skip("RAFIKI_TEST_DSN not set")
	}
	d, dumps := agentNoteDaemon(t)
	pool := openPool(t, dsn)
	client := d.connectClient()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	userToken := d.createMCPUser(t)
	_, credentialA := ownerScopedCredentialChild(t, d, dumps, userToken, "owner-note-big-a")
	childB := ownerScopedSpawnFundi(t, ctx, client, userToken, "owner-note-big-b")

	// Give B a transcript first, so "unchanged" is a claim about a real history
	// rather than about a child that has none.
	first := uniqueMarker("zqnotebig")
	sendPrompt(t, client, childB, first+" first prompt")
	waitChildHistory(t, ctx, client, childB, 2)

	// Exactly one byte past the cap, and carrying a per-run marker so a leak
	// into the transcript is findable.
	marker := uniqueMarker("zqnoteoversize")
	tooBig := marker + strings.Repeat("x", connectapi.MaxNoteBytes+1-len(marker))
	ck.Eq(connectapi.MaxNoteBytes+1, len(tooBig), "the oversized note must be exactly one byte past the cap")

	err := agentNote(ctx, client, credentialA, childB, tooBig)
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err),
		"a note of %d bytes = %v, want %v", len(tooBig), err, connect.CodeInvalidArgument)

	events, err := ownerScopedHistory(ctx, client, "", childB)
	ck.NoError(err, "watch child B's history after the refused note")
	ck.NotEmpty(ownerScopedEventTexts(events), "child B has no transcript, so 'unchanged' would prove nothing")
	ck.False(ownerScopedContainsText(append(ownerScopedEventTexts(events), agentNoteInjectedTexts(events)...), marker),
		"the oversized note reached the recipient's transcript")
	ck.Empty(agentNoteInboxNotes(agentNoteInboxRows(t, pool, childB)),
		"the oversized note persisted an inbox row")
}

// agentNoteInjectedTexts is the injected half of a transcript, as plain text:
// the other place a refused note must never appear.
func agentNoteInjectedTexts(events []*rafikiv1.Event) []string {
	var out []string
	for _, b := range agentNoteInjected(events) {
		out = append(out, b.text)
	}
	return out
}
