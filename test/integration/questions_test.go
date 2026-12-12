// SPDX-License-Identifier: Apache-2.0

package integration_test

// The question verbs through the MOUNTED Connect route, with credentials a
// caller really holds.
//
// cmd/rafikid/connect_policy.go classifies nine procedures, and a
// classification is only pinned where the interceptor actually runs: a
// handler-level test with an identity injected into the context never sees
// connectPolicyInterceptor. This drives every one of the nine over the daemon's
// control socket, so the table, the two mounts and the daemon's question service
// are all in the path.
//
// The credentials come from a real claude child (the TestConnectInstallExecutorRouteAdmission
// pattern): its dump carries the per-child secret (RAFIKI_MCP_TOKEN) beside the
// per-boot one (ANTHROPIC_AUTH_TOKEN), which is what separates the two child
// credentials, and two user tokens from CreateUser are what separate a named
// user from both.
//
//	credential            the six mixed verbs      Answer/AnswerGroup/Watch
//	per-child secret      admitted                 REFUSED
//	per-boot secret       REFUSED                  REFUSED
//	anonymous UDS         REFUSED                  REFUSED
//	user token            admitted                 admitted
//	another user          NotFound (owner scoped)  NotFound
//
// The child here is a top-level claude child owned by the first user, which is
// exactly the asking-capable shape; a parented, native, script or ownerless
// child is refused by the service's own check (pinned in cmd/rafikid).

import (
	"context"
	"os"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgxpool"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"

	"github.com/multigres/testkit/assert"
)

// questionCall attaches a bearer credential to a request, or leaves it off for
// the anonymous unix-socket path.
func questionCall[T any](req *connect.Request[T], token string) *connect.Request[T] {
	if token != "" {
		req.Header().Set("Authorization", "Bearer "+token)
	}
	return req
}

func TestQuestionVerbsThroughTheMountedRoute(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	d, dumps := bootMCPChildDaemon(t)
	userToken := d.createMCPUser(t)
	otherToken := d.createMCPUser(t)

	// The asker: a top-level claude child owned by the first user.
	child := mcpSpawnClaudeChild(t, mcpConnect(t, d.proxyURL, userToken), "questions-asker")
	dump := waitClaudeDump(t, d, dumps, child)
	mcpToken := dump.envValue("RAFIKI_MCP_TOKEN")
	ck.NotEq("", mcpToken, "the child's environment carries no RAFIKI_MCP_TOKEN")
	bootToken := dump.envValue("ANTHROPIC_AUTH_TOKEN")
	ck.NotEq("", bootToken, "the child's environment carries no ANTHROPIC_AUTH_TOKEN")
	ck.NotEq(mcpToken, bootToken, "the per-child and per-boot secrets must differ")

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	client := d.connectClient()

	// ─── the child's own verbs ───────────────────────────────────────────────
	opts := []*rafikiv1.QuestionOption{
		{Key: "yes", Label: "drop the template condition", Detail: "the ask set loses one clause"},
		{Key: "no", Label: "keep it"},
	}
	created, err := func() (*rafikiv1.Question, error) {
		resp, err := client.CreateQuestion(ctx, questionCall(connect.NewRequest(&rafikiv1.CreateQuestionRequest{
			Ledger: "proj", Title: "template removed mid-create", Body: "which way?",
			Options: opts, Recommended: "yes", Reason: "smaller ask set",
		}), mcpToken))
		if err != nil {
			return nil, err
		}
		return resp.Msg.GetQuestion(), nil
	}()
	ck.NoError(err, "CreateQuestion as the asking child")
	ck.NotEq("", created.GetId(), "CreateQuestion returned no id")
	ck.Eq(child, created.GetAskedBy(), "asked_by must be the calling child")
	ck.Eq("open", created.GetState())
	ck.Eq(int64(1), created.GetRev(), "a new question starts at rev 1")
	ck.Eq(int64(1), created.GetSeq())
	ck.Eq("operator", created.GetTurn(), "a new question waits on the operator")
	ck.False(created.GetAskerClosed(), "the asking child is live")
	ck.Eq(1, len(created.GetEvents()), "a new question carries its create event")
	qID := created.GetId()

	got, err := client.GetQuestion(ctx, questionCall(connect.NewRequest(&rafikiv1.GetQuestionRequest{Id: qID}), mcpToken))
	ck.NoError(err, "GetQuestion as the asking child")
	ck.Eq("which way?", got.Msg.GetQuestion().GetBody())
	ck.Eq(1, len(got.Msg.GetQuestion().GetEvents()))

	upd, err := client.UpdateQuestion(ctx, questionCall(connect.NewRequest(&rafikiv1.UpdateQuestionRequest{
		Id: qID, ExpectRev: 1, Title: "template removed mid-create, revised", Body: "which way, again?",
		Options: opts, Recommended: "no", Reason: "reconsidered",
	}), mcpToken))
	ck.NoError(err, "UpdateQuestion as the asking child")
	ck.Eq(int64(2), upd.Msg.GetQuestion().GetRev(), "an edit bumps the revision")

	// A revision the caller has moved past is refused, and nothing is written.
	_, err = client.UpdateQuestion(ctx, questionCall(connect.NewRequest(&rafikiv1.UpdateQuestionRequest{
		Id: qID, ExpectRev: 1, Title: "stale", Body: "stale",
	}), mcpToken))
	ck.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "a stale expect_rev must be refused")

	rep, err := client.ReplyQuestion(ctx, questionCall(connect.NewRequest(&rafikiv1.ReplyQuestionRequest{
		Id: qID, Rev: 2, Text: "one more detail: the template is empty",
	}), mcpToken))
	ck.NoError(err, "ReplyQuestion as the asking child")
	ck.Eq(int64(3), rep.Msg.GetQuestion().GetRev(), "an asker reply bumps the revision")
	ck.Eq("operator", rep.Msg.GetQuestion().GetTurn(), "an asker reply leaves the operator to move")

	wd, err := client.WithdrawQuestion(ctx, questionCall(connect.NewRequest(&rafikiv1.WithdrawQuestionRequest{
		Id: qID, ExpectRev: 3,
	}), mcpToken))
	ck.NoError(err, "WithdrawQuestion as the asking child")
	ck.Eq("withdrawn", wd.Msg.GetQuestion().GetState())

	// ─── a child credential can never answer or watch ────────────────────────
	_, err = client.AnswerQuestion(ctx, questionCall(connect.NewRequest(&rafikiv1.AnswerQuestionRequest{
		Id: qID, Rev: 3, Key: "yes",
	}), mcpToken))
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "a child credential must not answer")
	_, err = client.AnswerGroup(ctx, questionCall(connect.NewRequest(&rafikiv1.AnswerGroupRequest{
		GroupId: "g_1", Items: []*rafikiv1.QuestionRev{{Id: qID, Rev: 3}},
	}), mcpToken))
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "a child credential must not answer a group")
	watchAs := func(token string) error {
		stream, err := client.WatchQuestions(ctx, questionCall(connect.NewRequest(&rafikiv1.WatchQuestionsRequest{}), token))
		if err != nil {
			return err
		}
		defer func() { _ = stream.Close() }()
		for stream.Receive() {
		}
		return stream.Err()
	}
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(watchAs(mcpToken)), "a child credential must not watch")

	// ─── the per-boot secret and the anonymous socket are refused everywhere ─
	// A refused call must be PermissionDenied and nothing else; the same
	// credential is proved to RESOLVE first, so a refusal here is the policy
	// and not an unknown token.
	if _, err := client.ListModels(ctx, questionCall(connect.NewRequest(&rafikiv1.ListModelsRequest{}), bootToken)); err != nil {
		t.Fatalf("ListModels (anyCaller) as the per-boot secret = %v, want it admitted: "+
			"the credential did not resolve, so the refusals below would prove nothing", err)
	}
	if _, err := client.ListModels(ctx, connect.NewRequest(&rafikiv1.ListModelsRequest{})); err != nil {
		t.Fatalf("ListModels (anyCaller) over the anonymous socket = %v, want it admitted", err)
	}
	for _, cred := range []struct {
		name  string
		token string
	}{{"per-boot secret", bootToken}, {"anonymous socket", ""}} {
		refusals := map[string]error{}
		_, refusals["ListQuestions"] = client.ListQuestions(ctx, questionCall(connect.NewRequest(&rafikiv1.ListQuestionsRequest{}), cred.token))
		_, refusals["GetQuestion"] = client.GetQuestion(ctx, questionCall(connect.NewRequest(&rafikiv1.GetQuestionRequest{Id: qID}), cred.token))
		_, refusals["CreateQuestion"] = client.CreateQuestion(ctx, questionCall(connect.NewRequest(&rafikiv1.CreateQuestionRequest{
			Title: "t", Body: "b",
		}), cred.token))
		_, refusals["UpdateQuestion"] = client.UpdateQuestion(ctx, questionCall(connect.NewRequest(&rafikiv1.UpdateQuestionRequest{
			Id: qID, ExpectRev: 3, Title: "t", Body: "b",
		}), cred.token))
		_, refusals["WithdrawQuestion"] = client.WithdrawQuestion(ctx, questionCall(connect.NewRequest(&rafikiv1.WithdrawQuestionRequest{
			Id: qID, ExpectRev: 3,
		}), cred.token))
		_, refusals["ReplyQuestion"] = client.ReplyQuestion(ctx, questionCall(connect.NewRequest(&rafikiv1.ReplyQuestionRequest{
			Id: qID, Rev: 3, Text: "hello",
		}), cred.token))
		_, refusals["AnswerQuestion"] = client.AnswerQuestion(ctx, questionCall(connect.NewRequest(&rafikiv1.AnswerQuestionRequest{
			Id: qID, Rev: 3, Key: "yes",
		}), cred.token))
		_, refusals["AnswerGroup"] = client.AnswerGroup(ctx, questionCall(connect.NewRequest(&rafikiv1.AnswerGroupRequest{
			GroupId: "g_1", Items: []*rafikiv1.QuestionRev{{Id: qID, Rev: 3}},
		}), cred.token))
		refusals["WatchQuestions"] = watchAs(cred.token)
		for verb, err := range refusals {
			ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s must be refused to the %s", verb, cred.name)
		}
	}

	// ─── the named user reads, replies, answers ─────────────────────────────
	listed, err := client.ListQuestions(ctx, questionCall(connect.NewRequest(&rafikiv1.ListQuestionsRequest{
		Ledger: "proj",
	}), userToken))
	ck.NoError(err, "ListQuestions as the named user")
	ck.Eq(1, len(listed.Msg.GetQuestions()), "the user's own question must be listed")
	ck.Eq(qID, listed.Msg.GetQuestions()[0].GetId())

	// A reply on a final question is allowed and changes no revision.
	finalReply, err := client.ReplyQuestion(ctx, questionCall(connect.NewRequest(&rafikiv1.ReplyQuestionRequest{
		Id: qID, Rev: 3, Text: "noted, closing this one",
	}), userToken))
	ck.NoError(err, "a reply on a final question is allowed")
	ck.Eq(int64(3), finalReply.Msg.GetQuestion().GetRev(), "an operator reply never bumps the revision")
	ck.Eq("withdrawn", finalReply.Msg.GetQuestion().GetState(), "a reply never changes the decision")

	// ─── a second user sees nothing of the first user's ─────────────────────
	_, err = client.GetQuestion(ctx, questionCall(connect.NewRequest(&rafikiv1.GetQuestionRequest{Id: qID}), otherToken))
	ck.Eq(connect.CodeNotFound, connect.CodeOf(err), "another user's question must read as missing, not as forbidden")
	otherList, err := client.ListQuestions(ctx, questionCall(connect.NewRequest(&rafikiv1.ListQuestionsRequest{
		Ledger: "proj",
	}), otherToken))
	ck.NoError(err, "ListQuestions as another user")
	ck.Eq(0, len(otherList.Msg.GetQuestions()), "another user must see none of the first user's questions")

	// ─── a group answers exactly the listed questions ───────────────────────
	groupQ1, err := client.CreateQuestion(ctx, questionCall(connect.NewRequest(&rafikiv1.CreateQuestionRequest{
		Ledger: "grp", Title: "round one", Body: "first", Options: opts,
		Recommended: "yes", Reason: "cheaper", NewGroup: true,
	}), mcpToken))
	ck.NoError(err, "CreateQuestion with new_group")
	groupID := groupQ1.Msg.GetQuestion().GetGroupId()
	ck.NotEq("", groupID, "new_group must mint a group id")
	groupQ2, err := client.CreateQuestion(ctx, questionCall(connect.NewRequest(&rafikiv1.CreateQuestionRequest{
		Ledger: "grp", Title: "round two", Body: "second", Options: opts,
		Recommended: "no", GroupId: groupID,
	}), mcpToken))
	ck.NoError(err, "CreateQuestion joining the group")
	ck.Eq(groupID, groupQ2.Msg.GetQuestion().GetGroupId())

	answered, err := client.AnswerGroup(ctx, questionCall(connect.NewRequest(&rafikiv1.AnswerGroupRequest{
		GroupId: groupID,
		Items: []*rafikiv1.QuestionRev{
			{Id: groupQ1.Msg.GetQuestion().GetId(), Rev: 1},
			{Id: groupQ2.Msg.GetQuestion().GetId(), Rev: 1},
		},
	}), userToken))
	ck.NoError(err, "AnswerGroup as the named user")
	ck.Eq(2, len(answered.Msg.GetQuestions()), "a group answer answers every listed question")
	// Each question is answered with ITS OWN recommendation, not with one key
	// chosen for the group.
	want := map[string]string{
		groupQ1.Msg.GetQuestion().GetId(): "yes",
		groupQ2.Msg.GetQuestion().GetId(): "no",
	}
	for _, q := range answered.Msg.GetQuestions() {
		ck.Eq("answered", q.GetState(), "%s must be answered", q.GetId())
		ck.Eq(want[q.GetId()], q.GetAnswerKey(), "%s must accept its own recommendation", q.GetId())
	}

	// ─── an answer reaches the asker ────────────────────────────────────────
	answerQ, err := client.CreateQuestion(ctx, questionCall(connect.NewRequest(&rafikiv1.CreateQuestionRequest{
		Ledger: "ans", Title: "answer me", Body: "third", Options: opts, Recommended: "yes",
	}), mcpToken))
	ck.NoError(err, "CreateQuestion for the answer flow")
	answerID := answerQ.Msg.GetQuestion().GetId()
	answerRev := answerQ.Msg.GetQuestion().GetRev()

	answeredOne, err := client.AnswerQuestion(ctx, questionCall(connect.NewRequest(&rafikiv1.AnswerQuestionRequest{
		Id: answerID, Rev: answerRev, Key: "yes", Text: "and send a found volume to its cluster's metadata",
	}), userToken))
	ck.NoError(err, "AnswerQuestion as the named user")
	ck.Eq("answered", answeredOne.Msg.GetQuestion().GetState())
	ck.Eq("yes", answeredOne.Msg.GetQuestion().GetAnswerKey())
	ck.True(answeredOne.Msg.GetQuestion().AnsweredRev != nil, "an answer records the revision it bound to")
	ck.Eq(answerRev, answeredOne.Msg.GetQuestion().GetAnsweredRev())

	pool, err := pgxpool.New(ctx, os.Getenv("RAFIKI_TEST_DSN"))
	ck.NoError(err, "pool")
	defer pool.Close()

	// The answer inserted exactly ONE question-source inbox row for the asker,
	// in the same transaction as the record: that is the delivery contract.
	var rows int
	var source, mode, key string
	err = pool.QueryRow(ctx, `SELECT count(*), coalesce(max(source), ''), coalesce(max(mode), ''),
	       coalesce(max(coalesce_key), '')
	  FROM conversations.agent_inbox
	 WHERE child_id = $1 AND coalesce_key = $2`, child, answerID).Scan(&rows, &source, &mode, &key)
	ck.NoError(err, "read the asker's inbox rows")
	ck.Eq(1, rows, "an answer must insert exactly one inbox row for the asker")
	ck.Eq("question", source, "the row's source is the question frame")
	ck.Eq("steer", mode, "a question is delivered as a steer")
	ck.Eq(answerID, key, "the row coalesces on the question id")

	// The post-commit kick delivered it: a row left pending would mean the RPC
	// committed the record and nothing ever told the asker.
	var state string
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if err := pool.QueryRow(ctx, `SELECT state FROM conversations.agent_inbox
			WHERE child_id = $1 AND coalesce_key = $2`, child, answerID).Scan(&state); err != nil {
			t.Fatalf("read the asker's inbox row state: %v", err)
		}
		if state != "pending" {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	ck.NotEq("pending", state, "the answer's inbox row is still pending: the post-commit delivery kick did not run")

	// And delivered_seq advanced with it, so a catch-up does not send it twice.
	var deliveredSeq, seq int64
	err = pool.QueryRow(ctx, `SELECT delivered_seq, seq FROM conversations.question WHERE id = $1`,
		answerID).Scan(&deliveredSeq, &seq)
	ck.NoError(err, "read the question's delivery cursor")
	ck.Eq(seq, deliveredSeq, "an inserted row advances delivered_seq to the event it carried")

	// ─── the watch: snapshot, then the live change ──────────────────────────
	// The ledger is empty of open questions here, so the snapshot is the marker
	// alone; a question created afterwards must arrive as an upsert.
	watchCtx, watchCancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer watchCancel()
	stream, err := client.WatchQuestions(watchCtx, questionCall(connect.NewRequest(&rafikiv1.WatchQuestionsRequest{
		Ledger: "watch",
	}), userToken))
	ck.NoError(err, "WatchQuestions as the named user")
	defer func() { _ = stream.Close() }()
	ck.True(stream.Receive(), "want the snapshot-end marker, got %v", stream.Err())
	ck.True(stream.Msg().GetSnapshotEnd(), "an empty ledger still sends the marker")

	watched, err := client.CreateQuestion(ctx, questionCall(connect.NewRequest(&rafikiv1.CreateQuestionRequest{
		Ledger: "watch", Title: "watch me", Body: "fourth",
	}), mcpToken))
	ck.NoError(err, "CreateQuestion on a watched ledger")
	watchID := watched.Msg.GetQuestion().GetId()

	if !stream.Receive() {
		t.Fatalf("the watch stream ended before the change arrived: %v", stream.Err())
	}
	seen := stream.Msg()
	ck.Eq(watchID, seen.GetUpsert().GetId(), "the committed question must be pushed to the watcher")
	ck.Eq(watched.Msg.GetQuestion().GetSeq(), seen.GetSeq(), "a change carries the question's seq")
}
