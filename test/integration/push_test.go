// SPDX-License-Identifier: Apache-2.0

package integration_test

// Push notifications on a real daemon: the phone of a user is added over the
// mounted route, an agent asks, and a relay gets a notification that only the
// phone can open.

import (
	"context"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/push"
)

func TestPushReachesThePhoneOfTheUser(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	type request struct {
		signature []byte
		body      []byte
	}
	requests := make(chan request, 16)
	relay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		signature, _ := base64.StdEncoding.DecodeString(r.Header.Get("Rafiki-Relay-Signature"))
		requests <- request{signature, body}
		_, _ = io.WriteString(w, "{}")
	}))
	t.Cleanup(relay.Close)
	// The database is shared, and its one server key is sealed with this secret.
	secret := base64.StdEncoding.EncodeToString(make([]byte, 32))
	d, dumps := bootMCPChildDaemon(t, "RAFIKI_SECRETS_KEY="+secret, push.EnvRelays+"="+relay.URL)
	user, stranger := d.createMCPUser(t), d.createMCPUser(t)
	child := mcpSpawnClaudeChild(t, mcpConnect(t, d.proxyURL, user), "push-asker")
	agent := waitClaudeDump(t, d, dumps, child).envValue("RAFIKI_MCP_TOKEN")

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	client := d.connectClient()
	for _, token := range []string{"", agent} {
		_, err := client.GetPushSetup(ctx, questionCall(connect.NewRequest(&rafikiv1.GetPushSetupRequest{}), token))
		c.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "only a user has phones")
	}
	setup, err := client.GetPushSetup(ctx, questionCall(connect.NewRequest(&rafikiv1.GetPushSetupRequest{}), user))
	c.NoError(err)
	c.Eq("", setup.Msg.GetOff())
	c.EqDeep([]string{relay.URL}, setup.Msg.GetRelays())
	key, err := ecdh.X25519().GenerateKey(rand.Reader)
	c.NoError(err)
	put, err := client.PutPushDevice(ctx, questionCall(connect.NewRequest(&rafikiv1.PutPushDeviceRequest{
		InstallId: "one", Name: "Phone", Relay: relay.URL, Permit: "permit-" + child, MessageKey: key.PublicKey().Bytes(),
		Kinds: setup.Msg.GetKinds(), Badge: true,
	}), user))
	c.NoError(err)
	c.Eq(rafikiv1.PushDeviceState_PUSH_DEVICE_STATE_ACTIVE, put.Msg.GetDevice().GetState())
	_, err = client.DeletePushDevice(ctx, questionCall(connect.NewRequest(&rafikiv1.DeletePushDeviceRequest{Id: put.Msg.GetDevice().GetId()}), stranger))
	c.Eq(connect.CodeNotFound, connect.CodeOf(err), "a phone of someone else")

	asked, err := client.CreateQuestion(ctx, questionCall(connect.NewRequest(&rafikiv1.CreateQuestionRequest{
		Title: "Merge?", Body: "It is ready.",
	}), agent))
	c.NoError(err)
	server := ed25519.PublicKey(setup.Msg.GetServerKey())
	var sent struct {
		Kind   string `json:"kind"`
		Permit string `json:"permit"`
		Sealed []byte `json:"sealed"`
		Count  int    `json:"count"`
	}
	var got request
	// Adding the phone queues a push for the number on the icon. The daemon
	// composes that push after the question exists when the count it reads
	// already includes the question, so it arrives first, says how many wait,
	// and carries no sealed message.
	for {
		select {
		case got = <-requests:
		case <-ctx.Done():
			t.Fatalf("the relay got nothing; stderr: %s", d.stderr.String())
		}
		sent.Kind, sent.Permit, sent.Sealed, sent.Count = "", "", nil, 0
		c.NoError(json.Unmarshal(got.body, &sent))
		c.True(ed25519.Verify(server, append([]byte("rafiki-relay push v1\n"), got.body...), got.signature), "signed by the server")
		if sent.Kind == "count" {
			c.Eq(1, sent.Count)
			c.Len(sent.Sealed, 0)
			continue
		}
		break
	}
	c.Eq("alert", sent.Kind)
	c.Eq(1, sent.Count)
	m, err := push.Open(server, key, sent.Permit, sent.Sealed)
	c.NoError(err)
	c.True(m.ID == asked.Msg.GetQuestion().GetId() && m.Title == "Merge?" && m.AgentID == child && m.Agent == "push-asker", "%+v", m)

	// The agent proposes a change of an instruction.
	session := mcpConnect(t, d.proxyURL, agent)
	mcpOK(t, session, "memory_put", map[string]any{"path": "user.auto-load.style", "body": "Be terse."})
	for m.Kind != push.KindMemory {
		select {
		case got = <-requests:
		case <-ctx.Done():
			t.Fatalf("the relay got no proposal; stderr: %s", d.stderr.String())
		}
		sent.Kind, sent.Permit, sent.Sealed, sent.Count = "", "", nil, 0
		c.NoError(json.Unmarshal(got.body, &sent))
		if sent.Kind == "count" {
			c.Len(sent.Sealed, 0)
			continue // a number
		}
		c.Eq("alert", sent.Kind)
		m, err = push.Open(server, key, sent.Permit, sent.Sealed)
		c.NoError(err)
	}
	c.True(m.Title == "user.auto-load.style" && m.Body == "Be terse." && m.AgentID == child && m.Agent == "push-asker", "%+v", m)

	_, err = client.ReportActivity(ctx, questionCall(connect.NewRequest(&rafikiv1.ReportActivityRequest{Active: true}), user))
	c.NoError(err)
	_, err = client.TestPush(ctx, questionCall(connect.NewRequest(&rafikiv1.TestPushRequest{Id: put.Msg.GetDevice().GetId()}), user))
	c.NoError(err)
	list, err := client.ListPushDevices(ctx, questionCall(connect.NewRequest(&rafikiv1.ListPushDevicesRequest{}), user))
	c.NoError(err)
	c.True(len(list.Msg.GetDevices()) == 1 && list.Msg.GetDevices()[0].GetLastError() == "", "%v", list.Msg)

	// An agent tells something: the open app gets it, and what it missed after a
	// reconnect.
	watch, err := client.WatchNotices(ctx, questionCall(connect.NewRequest(&rafikiv1.WatchNoticesRequest{}), user))
	c.NoError(err)
	c.True(watch.Receive() && watch.Msg().GetHeartbeat(), "%v", watch.Err())
	start := watch.Msg().GetStartId()
	mcpOK(t, session, "notify_operator", map[string]any{"title": "Deployed", "body": "It runs."})
	c.True(watch.Receive(), "%v", watch.Err())
	first := watch.Msg().GetNotice()
	c.True(first.GetTitle() == "Deployed" && first.GetAgentId() == child && first.GetAgentName() == "push-asker", "%v", first)
	c.NoError(watch.Close())
	mcpOK(t, session, "notify_operator", map[string]any{"title": "While away"})
	watch, err = client.WatchNotices(ctx, questionCall(connect.NewRequest(&rafikiv1.WatchNoticesRequest{AfterId: first.GetId()}), user))
	c.NoError(err)
	c.True(watch.Receive() && watch.Msg().GetNotice().GetTitle() == "While away", "%v", watch.Err())
	early, err := client.WatchNotices(ctx, questionCall(connect.NewRequest(&rafikiv1.WatchNoticesRequest{AfterId: start}), user))
	c.NoError(err)
	c.True(early.Receive() && early.Msg().GetNotice().GetId() == first.GetId(), "a stream that ended before its first notice")
	c.NoError(early.Close())
	mcpOK(t, session, "agent_result", map[string]any{"result": "DONE\nAll of it."})
	results, err := client.WatchNotices(ctx, questionCall(connect.NewRequest(&rafikiv1.WatchNoticesRequest{AfterId: "n_", Kinds: []string{"result"}}), user))
	c.NoError(err)
	c.True(results.Receive() && results.Msg().GetNotice().GetTitle() == "DONE" && results.Msg().GetNotice().GetKind() == "result", "%v", results.Err())
	result := results.Msg().GetNotice().GetId()
	c.True(results.Receive() && results.Msg().GetHeartbeat(), "%v", results.Err())
	mcpOK(t, session, "agent_result", map[string]any{"result": "DONE again"})
	c.True(results.Receive() && results.Msg().GetClosed() == result, "%v", results.Msg())
	c.True(results.Receive() && results.Msg().GetNotice().GetTitle() == "DONE again", "%v", results.Msg())
	c.NoError(results.Close())
	_, err = client.SeeNotice(ctx, questionCall(connect.NewRequest(&rafikiv1.SeeNoticeRequest{Id: watch.Msg().GetNotice().GetId()}), user))
	c.NoError(err)
	c.NoError(watch.Close())
}
