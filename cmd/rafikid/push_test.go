// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"
	"github.com/oklog/ulid/v2"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/push"
	"go.graveland.dev/rafiki/pkg/questions"
	"go.graveland.dev/rafiki/pkg/questionsdb"
	"go.graveland.dev/rafiki/pkg/secretbox"
)

// pushFixture is a push service with one phone at a relay of its own. The outbox
// is worked off by step, not by the loop, so that a test does not wait.
type pushFixture struct {
	t         *testing.T
	c         *assert.C
	pool      *pgxpool.Pool
	service   *pushService
	questions *questionsdb.Store
	caller    connectapi.PushCaller
	device    push.Device
	key       *ecdh.PrivateKey

	mu     sync.Mutex
	status int
	answer string
	got    []pushSeen
}

// pushSeen is what the relay was asked to send.
type pushSeen struct {
	Permit    string  `json:"permit"`
	Kind      string  `json:"kind"`
	Sealed    []byte  `json:"sealed"`
	Count     *int    `json:"count"`
	Collapse  string  `json:"collapse"`
	ExpiresIn float64 `json:"expires_in"`
}

func newPushFixture(t *testing.T) *pushFixture {
	t.Helper()
	f := &pushFixture{t: t, c: assert.NewAborting(t), pool: scratchPool(t), status: http.StatusOK, answer: "{}"}
	relay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		var seen pushSeen
		if err := json.NewDecoder(r.Body).Decode(&seen); err != nil {
			t.Errorf("relay: %v", err)
		}
		f.got = append(f.got, seen)
		w.WriteHeader(f.status)
		_, _ = io.WriteString(w, f.answer)
	}))
	t.Cleanup(relay.Close)
	t.Setenv(push.EnvRelays, relay.URL)
	box, err := secretbox.New(make([]byte, 32))
	f.c.NoError(err)
	f.service, err = newPushService(f.pool, box, "")
	f.c.NoError(err)
	f.questions = questionsdb.New(f.pool, nil, "d")
	f.questions.SetChangeQueue(f.service.store)

	name := ulid.Make().String()
	f.c.NoError(f.pool.QueryRow(t.Context(), `INSERT INTO conversations.users (username) VALUES ($1) RETURNING id::text`,
		"push-"+name).Scan(&f.caller.Owner))
	f.c.NoError(f.pool.QueryRow(t.Context(), `INSERT INTO conversations.user_token (user_id, token_sha256, name, origin)
		VALUES ($1::uuid, $2, 't', 'service') RETURNING id::text`, f.caller.Owner, name).Scan(&f.caller.TokenID))
	t.Cleanup(func() {
		for _, sql := range []string{
			`DELETE FROM conversations.push_device WHERE owner = $1`,
			`DELETE FROM conversations.question_event WHERE question_id IN (SELECT id FROM conversations.question WHERE owner = $1)`,
			`DELETE FROM conversations.question WHERE owner = $1`,
			`DELETE FROM conversations.user_token WHERE user_id::text = $1`,
			`DELETE FROM conversations.users WHERE id::text = $1`,
		} {
			_, _ = f.pool.Exec(context.Background(), sql, f.caller.Owner)
		}
	})
	f.key, err = ecdh.X25519().GenerateKey(rand.Reader)
	f.c.NoError(err)
	f.device, err = f.service.Put(t.Context(), f.caller, f.phone())
	f.c.NoError(err)
	return f
}

func (f *pushFixture) phone() push.Device {
	return push.Device{
		InstallID: "phone", Name: "Phone", Relay: f.service.relays[0], Permit: "permit-" + f.caller.Owner,
		MessageKey: f.key.PublicKey().Bytes(), Kinds: []push.Kind{push.KindQuestion}, Badge: true,
	}
}

// step makes everything due, sends it, and returns what reached the relay.
func (f *pushFixture) step() []pushSeen {
	f.t.Helper()
	_, err := f.pool.Exec(f.t.Context(), `UPDATE conversations.push_outbox SET due_at = CASE WHEN kind IN ('question', 'memory') THEN now() - interval '1 minute' ELSE now() END
		WHERE device_id = $1::uuid`, f.device.ID)
	f.c.NoError(err)
	for {
		job, ok, err := f.service.store.Claim(f.t.Context(), f.service.relays)
		f.c.NoError(err)
		if !ok {
			break
		}
		f.service.send(f.t.Context(), job)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	got := f.got
	f.got = nil
	return got
}

func (f *pushFixture) relayAnswers(status int, answer string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.status, f.answer = status, answer
}

func (f *pushFixture) open(seen pushSeen) push.Message {
	f.t.Helper()
	setup, err := f.service.Setup(f.t.Context())
	f.c.NoError(err)
	m, err := push.Open(ed25519.PublicKey(setup.ServerKey), f.key, seen.Permit, seen.Sealed)
	f.c.NoError(err)
	return m
}

func (f *pushFixture) ask(title string) questions.Question {
	f.t.Helper()
	q, err := f.questions.Create(f.t.Context(), f.caller.Owner, "agent", "worker", questions.CreateInput{Title: title, Body: "body of " + title})
	f.c.NoError(err)
	return q
}

func (f *pushFixture) answerQuestion(q questions.Question) {
	f.t.Helper()
	_, _, err := f.questions.Answer(f.t.Context(), f.caller.Owner, f.caller.Owner, q.ID, q.Rev, "", "yes")
	f.c.NoError(err)
}

func (f *pushFixture) stored() push.Device {
	f.t.Helper()
	list, err := f.service.List(f.t.Context(), f.caller.Owner)
	f.c.NoError(err)
	f.c.Eq(1, len(list))
	return list[0]
}

func TestPushTellsOfQuestionsAndTheirEnd(t *testing.T) {
	f := newPushFixture(t)
	f.c.Eq(0, len(f.step()), "a number that did not change is not sent")
	one, two := f.ask("one"), f.ask("two")
	got := f.step()
	f.c.Eq(1, len(got), "one notification, which has the number too")
	f.c.True(got[0].Kind == "alert" && *got[0].Count == 2 && got[0].ExpiresIn == 86400 && len(got[0].Collapse) == 32, "%+v", got[0])
	m := f.open(got[0])
	f.c.True(m.Title == "one" && m.Body == "body of one" && m.ID == one.ID && m.Agent == "worker" && m.AgentID == "agent" && m.Open == 2, "%+v", m)
	f.c.EqDeep([]string{two.ID}, m.Also)
	f.c.True(f.stored().LastSuccessAt != nil, "the success is noted")

	f.answerQuestion(one)
	got = f.step()
	f.c.Eq(2, len(got))
	for _, seen := range got {
		f.c.Eq(float64(0), seen.ExpiresIn, "never replaces a notification that waits at Apple")
		if seen.Kind == "count" {
			f.c.Eq(1, *seen.Count)
		} else {
			f.c.Eq("background", seen.Kind)
			f.c.EqDeep([]string{one.ID}, f.open(seen).Closed)
		}
	}
	f.c.Eq(0, len(f.step()), "nothing is said twice")
}

func TestPushSaysNothingOfAnAnsweredQuestion(t *testing.T) {
	f := newPushFixture(t)
	f.answerQuestion(f.ask("one"))
	f.c.Eq(0, len(f.step()))
}

func TestPushWithoutABadgeClearsTheNumber(t *testing.T) {
	f := newPushFixture(t)
	f.ask("one")
	f.step()
	d := f.phone()
	d.Badge = false
	_, err := f.service.Put(t.Context(), f.caller, d)
	f.c.NoError(err)
	got := f.step()
	f.c.True(len(got) == 1 && got[0].Kind == "count" && *got[0].Count == 0, "%+v", got)
	f.ask("two")
	got = f.step()
	f.c.True(len(got) == 1 && got[0].Kind == "alert" && got[0].Count == nil, "%+v", got)
}

func TestPushFailures(t *testing.T) {
	f := newPushFixture(t)
	f.ask("one")
	f.relayAnswers(503, `{"error":"apple","message":"Apple does not answer."}`)
	f.c.True(len(f.step()) > 0, "tried")
	f.c.Eq("the push relay answered apple: Apple does not answer.", f.stored().LastError)
	f.relayAnswers(200, "{}")
	f.c.True(f.step()[0].Kind == "alert", "tried again")
	f.c.Eq("", f.stored().LastError)

	f.ask("two")
	f.relayAnswers(403, `{"error":"blocked","message":"This server is blocked."}`)
	f.step()
	f.c.Eq("the push relay answered blocked: This server is blocked.", f.stored().LastError)
	f.c.Eq(0, len(f.step()), "a refusal is not repeated")

	f.ask("three")
	f.relayAnswers(410, `{"error":"permit_gone"}`)
	f.step()
	f.c.Eq(push.DeviceGone, f.stored().State)
	f.ask("four")
	f.c.Eq(0, len(f.step()))
	f.c.Eq(connect.CodeFailedPrecondition, connect.CodeOf(f.service.Test(t.Context(), f.caller.Owner, f.device.ID)))
}

func TestPushTestButton(t *testing.T) {
	f := newPushFixture(t)
	f.c.NoError(f.service.Test(t.Context(), f.caller.Owner, f.device.ID))
	f.c.Eq(push.KindTest, f.open(f.got[0]).Kind)
	f.c.Eq(connect.CodeNotFound, connect.CodeOf(f.service.Test(t.Context(), "someone", f.device.ID)))
	f.relayAnswers(429, `{"error":"too_many"}`)
	f.c.Eq(connect.CodeUnavailable, connect.CodeOf(f.service.Test(t.Context(), f.caller.Owner, f.device.ID)))
}

func TestPushRefusesABadDevice(t *testing.T) {
	f := newPushFixture(t)
	for name, change := range map[string]func(*push.Device){
		"install":  func(d *push.Device) { d.InstallID = "a/b" },
		"name":     func(d *push.Device) { d.Name = " " },
		"two rows": func(d *push.Device) { d.Name = "a\nb" },
		"relay":    func(d *push.Device) { d.Relay = "http://169.254.169.254" },
		"permit":   func(d *push.Device) { d.Permit = "" },
		"key":      func(d *push.Device) { d.MessageKey = make([]byte, 32) },
		"kind":     func(d *push.Device) { d.Kinds = []push.Kind{"test"} },
	} {
		d := f.phone()
		change(&d)
		_, err := f.service.Put(t.Context(), f.caller, d)
		f.c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "%s", name)
	}
}

func TestPushLoopSendsAfterAKickAndEnds(t *testing.T) {
	f := newPushFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); f.service.run(ctx) }()
	f.ask("one")
	_, err := f.pool.Exec(t.Context(), `UPDATE conversations.push_outbox SET due_at = now() WHERE device_id = $1::uuid`, f.device.ID)
	f.c.NoError(err)
	f.service.kick()
	deadline := time.Now().Add(10 * time.Second)
	for f.stored().LastSuccessAt == nil {
		f.c.True(time.Now().Before(deadline), "sent within ten seconds")
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	<-done
}

func TestPushOff(t *testing.T) {
	c := assert.NewAborting(t)
	pool := scratchPool(t)
	t.Setenv(push.EnvRelays, "")
	s, err := newPushService(pool, nil, "no key")
	c.NoError(err)
	setup, err := s.Setup(t.Context())
	c.NoError(err)
	c.Eq("push notifications are turned off on this server", setup.Off)
	t.Setenv(push.EnvRelays, "https://r.example")
	s, err = newPushService(pool, nil, "no key")
	c.NoError(err)
	_, err = s.Put(t.Context(), connectapi.PushCaller{}, push.Device{})
	c.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err))
	s.run(t.Context()) // returns at once
	t.Setenv(push.EnvRelays, "http://r.example")
	_, err = newPushService(pool, nil, "")
	c.True(err != nil, "an address that cannot be used is a startup error")
	var none *pushService
	none.kick()
	none.run(t.Context())
}
