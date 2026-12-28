// SPDX-License-Identifier: Apache-2.0

package pushdb_test

import (
	"context"
	"crypto/ecdh"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"
	"github.com/oklog/ulid/v2"

	"go.graveland.dev/rafiki/pkg/push"
	"go.graveland.dev/rafiki/pkg/pushdb"
	"go.graveland.dev/rafiki/pkg/questions"
	"go.graveland.dev/rafiki/pkg/questionsdb"
	"go.graveland.dev/rafiki/pkg/secretbox"
	"go.graveland.dev/rafiki/pkg/store"
)

// world is one test's user with a login, in a database it shares with other
// tests. Jobs of other users can be due as well, so the tests claim until they
// find their own.
type world struct {
	t         *testing.T
	c         *assert.C
	pool      *pgxpool.Pool
	push      *pushdb.Store
	questions *questionsdb.Store
	owner     string
	token     string
	box       *secretbox.Box
}

func newWorld(t *testing.T) *world {
	t.Helper()
	c := assert.NewAborting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		t.Skip("RAFIKI_TEST_DSN not set")
	}
	pool, err := pgxpool.New(t.Context(), dsn)
	c.NoError(err)
	t.Cleanup(pool.Close)
	c.NoError(store.Migrate(t.Context(), pool))
	box, err := secretbox.New(make([]byte, 32))
	c.NoError(err)
	w := &world{t: t, c: c, pool: pool, push: pushdb.New(pool, box), questions: questionsdb.New(pool, nil, "d"), box: box}
	w.questions.SetChangeQueue(w.push)
	w.owner, w.token = w.user()
	return w
}

func (w *world) user() (owner, token string) {
	w.t.Helper()
	name := ulid.Make().String()
	w.c.NoError(w.pool.QueryRow(w.t.Context(), `INSERT INTO conversations.users (username) VALUES ($1) RETURNING id::text`, "push-"+name).Scan(&owner))
	w.c.NoError(w.pool.QueryRow(w.t.Context(), `INSERT INTO conversations.user_token (user_id, token_sha256, name, origin)
		VALUES ($1::uuid, $2, 't', 'service') RETURNING id::text`, owner, name).Scan(&token))
	w.t.Cleanup(func() {
		ctx := context.Background()
		for _, sql := range []string{
			`DELETE FROM conversations.push_device WHERE owner = $1`,
			`DELETE FROM conversations.push_activity WHERE owner = $1`,
			`DELETE FROM conversations.question_event WHERE question_id IN (SELECT id FROM conversations.question WHERE owner = $1)`,
			`DELETE FROM conversations.question WHERE owner = $1`,
			`DELETE FROM conversations.user_token WHERE user_id::text = $1`,
			`DELETE FROM conversations.users WHERE id::text = $1`,
		} {
			_, _ = w.pool.Exec(ctx, sql, owner)
		}
	})
	return owner, token
}

func (w *world) phone(change func(*push.Device)) push.Device {
	w.t.Helper()
	key, err := ecdh.X25519().GenerateKey(rand.Reader)
	w.c.NoError(err)
	d := push.Device{
		Owner: w.owner, InstallID: "i-" + ulid.Make().String(), Name: "Phone", Relay: "https://r.example",
		Permit: ulid.Make().String(), MessageKey: key.PublicKey().Bytes(), Kinds: []push.Kind{push.KindQuestion}, Badge: true,
	}
	if change != nil {
		change(&d)
	}
	out, err := w.push.PutDevice(w.t.Context(), d, w.token)
	w.c.NoError(err)
	// The number that is due after a phone was added is not what the tests are about.
	w.exec(`DELETE FROM conversations.push_outbox WHERE device_id = $1::uuid`, out.ID)
	return out
}

func (w *world) exec(sql string, args ...any) {
	w.t.Helper()
	_, err := w.pool.Exec(w.t.Context(), sql, args...)
	w.c.NoError(err)
}

func (w *world) ask(agent, title string) questions.Question {
	w.t.Helper()
	q, err := w.questions.Create(w.t.Context(), w.owner, agent, "worker", questions.CreateInput{Title: title, Body: "b"})
	w.c.NoError(err)
	return q
}

func (w *world) answer(q questions.Question) {
	w.t.Helper()
	_, _, err := w.questions.Answer(w.t.Context(), w.owner, w.owner, q.ID, q.Rev, "", "yes")
	w.c.NoError(err)
}

// queued is what waits for d: kind, record and the seconds until it is due.
type queued struct {
	Kind, Record string
	In           float64
}

func (w *world) queue(d push.Device) []queued {
	w.t.Helper()
	rows, err := w.pool.Query(w.t.Context(), `SELECT kind, record_id, extract(epoch FROM due_at - now())::float8
		FROM conversations.push_outbox WHERE device_id = $1::uuid ORDER BY kind, record_id`, d.ID)
	w.c.NoError(err)
	defer rows.Close()
	var out []queued
	for rows.Next() {
		var q queued
		w.c.NoError(rows.Scan(&q.Kind, &q.Record, &q.In))
		out = append(out, q)
	}
	return out
}

func (w *world) dueNow(d push.Device, kind string) {
	w.exec(`UPDATE conversations.push_outbox SET due_at = now() - interval '1 hour' WHERE device_id = $1::uuid AND kind = $2`, d.ID, kind)
}

// claim returns the next job for d, or false.
func (w *world) claim(d push.Device) (pushdb.Job, bool) {
	w.t.Helper()
	for {
		job, ok, err := w.push.Claim(w.t.Context(), []string{d.Relay})
		w.c.NoError(err)
		if !ok || job.Device.ID == d.ID {
			return job, ok
		}
	}
}

func near(got, want float64) bool { return got > want-3 && got < want+3 }

func TestServerKeyIsMadeOnceAndBoundToTheSecret(t *testing.T) {
	w := newWorld(t)
	w.exec(`DELETE FROM conversations.push_server_key`)
	first, err := w.push.ServerKey(t.Context())
	w.c.NoError(err)
	again, err := pushdb.New(w.pool, w.box).ServerKey(t.Context())
	w.c.NoError(err)
	w.c.True(first.Equal(again), "one key for each database")
	var public []byte
	w.c.NoError(w.pool.QueryRow(t.Context(), `SELECT public_key FROM conversations.push_server_key`).Scan(&public))
	w.c.True(first.Public().(ed25519.PublicKey).Equal(ed25519.PublicKey(public)), "public half")

	other := make([]byte, 32)
	other[0] = 1
	box, err := secretbox.New(other)
	w.c.NoError(err)
	_, err = pushdb.New(w.pool, box).ServerKey(t.Context())
	w.c.True(errors.Is(err, secretbox.ErrUnknownKey), "another secret does not replace it: %v", err)
	_, err = pushdb.New(w.pool, nil).ServerKey(t.Context())
	w.c.True(errors.Is(err, secretbox.ErrNoKey), "no secret: %v", err)
	w.exec(`DELETE FROM conversations.push_server_key`)
}

func TestPutDeviceReplacesTheSamePhone(t *testing.T) {
	w := newWorld(t)
	d := w.phone(nil)
	w.c.Eq(push.DeviceActive, d.State)
	w.c.NoError(w.push.Gone(t.Context(), d))
	got, err := w.push.Device(t.Context(), w.owner, d.ID)
	w.c.NoError(err)
	w.c.Eq(push.DeviceGone, got.State)

	again := w.phone(func(n *push.Device) { n.InstallID, n.Name = d.InstallID, "New" })
	w.c.Eq(d.ID, again.ID)
	w.c.Eq(push.DeviceActive, again.State)
	reinstalled := w.phone(func(n *push.Device) { n.Permit = again.Permit })
	list, err := w.push.ListDevices(t.Context(), w.owner)
	w.c.NoError(err)
	w.c.True(len(list) == 1 && list[0].ID == reinstalled.ID, "one row for one permit: %v", list)

	stranger, _ := w.user()
	w.c.True(errors.Is(w.push.DeleteDevice(t.Context(), stranger, reinstalled.ID), pushdb.ErrNotFound), "another user")
	w.c.True(errors.Is(w.push.DeleteDevice(t.Context(), w.owner, "x"), pushdb.ErrNotFound), "not an ID")
	w.c.NoError(w.push.DeleteDevice(t.Context(), w.owner, reinstalled.ID))
}

func TestAQuestionIsQueuedForThePhonesOfItsOwner(t *testing.T) {
	w := newWorld(t)
	d := w.phone(nil)
	quiet := w.phone(func(d *push.Device) { d.Kinds, d.Badge = []push.Kind{}, false })
	q := w.ask("a", "one")
	got := w.queue(d)
	w.c.Eq(2, len(got))
	w.c.True(got[0].Kind == "count" && near(got[0].In, 6), "count: %v", got[0])
	w.c.True(got[1].Kind == "question" && got[1].Record == q.ID && near(got[1].In, 5), "question: %v", got[1])
	w.c.Eq(0, len(w.queue(quiet)))

	w.c.NoError(w.push.ReportActivity(t.Context(), w.owner, true))
	w.ask("a", "two")
	w.c.True(slices.ContainsFunc(w.queue(d), func(x queued) bool { return x.Kind == "question" && near(x.In, 45) }), "later while at a computer")
	w.c.NoError(w.push.ReportActivity(t.Context(), w.owner, false))
	three := w.ask("a", "three")
	w.c.True(slices.ContainsFunc(w.queue(d), func(x queued) bool { return x.Record == three.ID && near(x.In, 5) }), "soon after leaving it")
}

func TestAFailingQueueDoesNotCostTheQuestion(t *testing.T) {
	w := newWorld(t)
	w.questions.SetChangeQueue(brokenQueue{})
	q := w.ask("a", "one")
	w.c.Eq("one", q.Title)
	w.answer(q)
}

type brokenQueue struct{ questionsdb.ChangeQueue }

func (brokenQueue) QuestionChangedTx(ctx context.Context, tx pgx.Tx, _ questions.Question) error {
	_, err := tx.Exec(ctx, `SELECT 1/0`)
	return err
}

func TestQuestionsOfOneAgentAreOneJob(t *testing.T) {
	w := newWorld(t)
	d := w.phone(nil)
	one, two, other := w.ask("a", "one"), w.ask("a", "two"), w.ask("b", "three")
	w.exec(`UPDATE conversations.push_outbox SET due_at = now() - interval '1 hour' WHERE record_id = $1`, one.ID)
	job, ok := w.claim(d)
	w.c.True(ok && job.Kind == pushdb.JobAlert, "a job")
	slices.Sort(job.Records)
	want := []string{one.ID, two.ID}
	slices.Sort(want)
	w.c.EqDeep(want, job.Records)
	_, ok = w.claim(d)
	w.c.True(!ok, "nothing else is due yet")

	// One of them is answered before it is sent.
	w.answer(one)
	waiting, err := w.push.Questions(t.Context(), w.owner, append(job.Records, other.ID))
	w.c.NoError(err)
	w.c.True(len(waiting) == 2 && waiting[0].ID == two.ID && waiting[0].Agent == "worker", "%v", waiting)
	n, err := w.push.Count(t.Context(), d)
	w.c.NoError(err)
	w.c.Eq(2, n)
}

func TestAChangeDuringASendIsSentToo(t *testing.T) {
	w := newWorld(t)
	d := w.phone(nil)
	q := w.ask("a", "one")
	w.dueNow(d, "question")
	job, ok := w.claim(d)
	w.c.True(ok, "claimed")
	_, err := w.questions.Update(t.Context(), w.owner, "a", q.ID, q.Rev, questions.UpdateInput{Title: "new", Body: "b"})
	w.c.NoError(err)
	w.c.NoError(w.push.Sent(t.Context(), job, pushdb.Result{Shown: []string{q.ID}}))
	w.dueNow(d, "question")
	job, ok = w.claim(d)
	w.c.True(ok && job.Records[0] == q.ID, "the edit is a job of its own")
	w.c.NoError(w.push.Sent(t.Context(), job, pushdb.Result{Shown: []string{q.ID}}))
	w.dueNow(d, "question")
	_, ok = w.claim(d)
	w.c.True(!ok, "and then it is done")
}

func TestAClaimOfADeadSenderRunsOut(t *testing.T) {
	w := newWorld(t)
	d := w.phone(nil)
	w.ask("a", "one")
	w.dueNow(d, "question")
	_, ok := w.claim(d)
	w.c.True(ok, "claimed")
	_, ok = w.claim(d)
	w.c.True(!ok, "claimed once")
	w.exec(`UPDATE conversations.push_outbox SET claimed_until = now() - interval '1 second' WHERE device_id = $1::uuid`, d.ID)
	_, ok = w.claim(d)
	w.c.True(ok, "claimed again")
}

func TestRetryWaitsAndOldNewsIsStale(t *testing.T) {
	w := newWorld(t)
	d := w.phone(nil)
	q := w.ask("a", "one")
	w.dueNow(d, "question")
	job, _ := w.claim(d)
	w.c.True(!job.Stale && job.Attempts == 0, "fresh")
	w.c.NoError(w.push.Retry(t.Context(), job, 10*time.Minute, "relay is down"))
	_, _, err := w.questions.Reply(t.Context(), w.owner, questions.Actor{Kind: questions.AuthorAsker, ID: "a"}, q.ID, q.Rev, "more")
	w.c.NoError(err)
	got := w.queue(d)
	w.c.True(near(got[1].In, 600), "a change does not shorten the wait: %v", got)
	listed, err := w.push.Device(t.Context(), w.owner, d.ID)
	w.c.NoError(err)
	w.c.Eq("relay is down", listed.LastError)
	w.exec(`UPDATE conversations.push_outbox SET created_at = now() - interval '2 hours', due_at = now() - interval '1 hour' WHERE device_id = $1::uuid`, d.ID)
	job, _ = w.claim(d)
	w.c.True(job.Stale && job.Attempts == 1, "stale: %+v", job)
}

func TestAReplyIsToldInPlaceOfTheQuestion(t *testing.T) {
	w := newWorld(t)
	q := w.ask("a", "one")
	asker, operator := questions.Actor{Kind: questions.AuthorAsker, ID: "a"}, questions.Actor{Kind: questions.AuthorOperator, ID: w.owner}
	reply := func(by questions.Actor, text string) {
		t.Helper()
		next, _, err := w.questions.Reply(t.Context(), w.owner, by, q.ID, q.Rev, text)
		w.c.NoError(err)
		q = next
	}
	body := func() string {
		t.Helper()
		got, err := w.push.Questions(t.Context(), w.owner, []string{q.ID})
		w.c.NoError(err)
		w.c.Require().Eq(1, len(got))
		w.c.Eq("one", got[0].Title)
		return got[0].Body
	}
	reply(asker, "an addition")
	w.c.Eq("b", body(), "the operator may not have seen the question yet")
	reply(operator, "how long?")
	reply(asker, "4 minutes")
	reply(asker, "with a lock")
	w.c.Eq("4 minutes\nwith a lock", body())
	reply(operator, "and without?")
	next, err := w.questions.Update(t.Context(), w.owner, "a", q.ID, q.Rev, questions.UpdateInput{Title: "one", Body: "changed"})
	w.c.NoError(err)
	q = next
	w.c.Eq("changed", body(), "answered with a change, not with a reply")
	reply(operator, "sure?")
	reply(asker, "yes")
	w.c.Eq("yes", body())
}

func TestClosedRecordsAreToldOnceAndNotTooOften(t *testing.T) {
	w := newWorld(t)
	d := w.phone(nil)
	one, two := w.ask("a", "one"), w.ask("a", "two")
	w.dueNow(d, "question")
	job, _ := w.claim(d)

	// Answered while its notification is on the way.
	w.answer(one)
	w.c.True(!slices.ContainsFunc(w.queue(d), func(x queued) bool { return x.Kind == "closed" }), "the phone knows of nothing yet")
	w.c.NoError(w.push.Sent(t.Context(), job, pushdb.Result{Shown: []string{one.ID, two.ID}}))
	w.c.True(slices.ContainsFunc(w.queue(d), func(x queued) bool { return x.Kind == "closed" && near(x.In, 5) }), "now it does")
	closed, err := w.push.Closed(t.Context(), d)
	w.c.NoError(err)
	w.c.EqDeep([]string{one.ID}, closed)

	w.dueNow(d, "closed")
	job, ok := w.claim(d)
	w.c.True(ok && job.Kind == pushdb.JobClosed, "a job")
	w.c.NoError(w.push.Sent(t.Context(), job, pushdb.Result{Closed: closed}))
	closed, err = w.push.Closed(t.Context(), d)
	w.c.NoError(err)
	w.c.Eq(0, len(closed))
	w.answer(two)
	w.c.True(slices.ContainsFunc(w.queue(d), func(x queued) bool { return x.Kind == "closed" && near(x.In, 1200) }), "the next one waits: %v", w.queue(d))
}

// The number and the closed records are due at the same time, and two senders
// tell them at once.
func TestTwoJobsOfOnePhoneEndAtTheSameTime(t *testing.T) {
	w := newWorld(t)
	d := w.phone(nil)
	for range 40 {
		// Two notifications are closed and the push has told of one, so that both
		// ends queue the other.
		w.exec(`DELETE FROM conversations.push_outbox WHERE device_id = $1::uuid`, d.ID)
		w.exec(`INSERT INTO conversations.push_shown (device_id, record_id) VALUES ($1::uuid, 'a'), ($1::uuid, 'b') ON CONFLICT DO NOTHING`, d.ID)
		w.exec(`INSERT INTO conversations.push_outbox (device_id, kind, due_at) VALUES ($1::uuid, 'count', now()), ($1::uuid, 'closed', now())`, d.ID)
		one, ok := w.claim(d)
		w.c.True(ok)
		two, ok := w.claim(d)
		w.c.True(ok)
		errs := make(chan error, 2)
		for _, job := range []pushdb.Job{one, two} {
			go func() {
				var r pushdb.Result
				if job.Kind == pushdb.JobClosed {
					r.Closed = []string{"a"}
				}
				errs <- w.push.Sent(t.Context(), job, r)
			}()
		}
		w.c.NoError(errors.Join(<-errs, <-errs))
	}
}

func TestAnEndedLoginGetsNothing(t *testing.T) {
	for name, sql := range map[string]string{
		"revoked": `UPDATE conversations.user_token SET revoked_at = now() WHERE user_id::text = $1`,
		"removed": `UPDATE conversations.users SET deleted_at = now() WHERE id::text = $1`,
		"expired": `UPDATE conversations.user_token SET expires_at = now() WHERE user_id::text = $1`,
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			d := w.phone(nil)
			w.ask("a", "before")
			w.exec(sql, w.owner)
			w.dueNow(d, "question")
			job, ok := w.claim(d)
			w.c.True(ok && job.Device.State == push.DeviceSignedOut, "what was queued is not for this phone any more")
			w.c.NoError(w.push.Drop(t.Context(), job, ""))
			w.exec(`DELETE FROM conversations.push_outbox WHERE device_id = $1::uuid`, d.ID)
			w.ask("a", "after")
			w.c.Eq(0, len(w.queue(d)))
			n, err := w.push.Count(t.Context(), d)
			w.c.NoError(err)
			w.c.Eq(0, n)
			_, err = w.push.Sweep(t.Context())
			w.c.NoError(err)
			list, err := w.push.ListDevices(t.Context(), w.owner)
			w.c.NoError(err)
			w.c.Eq(name == "expired", len(list) == 1, "an expired login stays listed")
		})
	}
}

func TestGoneClearsTheQueueUnlessThePermitIsNew(t *testing.T) {
	w := newWorld(t)
	d := w.phone(nil)
	w.ask("a", "one")
	renewed := w.phone(func(n *push.Device) { n.InstallID = d.InstallID })
	w.c.NoError(w.push.Gone(t.Context(), d))
	got, err := w.push.Device(t.Context(), w.owner, d.ID)
	w.c.NoError(err)
	w.c.Eq(push.DeviceActive, got.State)
	w.ask("a", "two")
	w.c.NoError(w.push.Gone(t.Context(), renewed))
	w.c.Eq(0, len(w.queue(d)))
}

func TestADaemonLeavesOtherRelaysAlone(t *testing.T) {
	w := newWorld(t)
	d := w.phone(func(d *push.Device) { d.Relay = "https://" + ulid.Make().String() + ".example" })
	w.ask("a", "one")
	w.dueNow(d, "question")
	_, ok, err := w.push.Claim(t.Context(), []string{"https://other.example"})
	w.c.NoError(err)
	w.c.True(!ok, "not its relay")
	_, queued, err := w.push.NextDue(t.Context(), []string{"https://other.example"})
	w.c.NoError(err)
	w.c.True(!queued, "nor its concern")
	due, queued, err := w.push.NextDue(t.Context(), []string{d.Relay})
	w.c.NoError(err)
	w.c.True(queued && due == 0, "due now: %v", due)
}

func TestCountAddsTheUsersOfOnePhone(t *testing.T) {
	w := newWorld(t)
	d := w.phone(nil)
	w.ask("a", "mine")
	first, firstToken := w.owner, w.token
	w.owner, w.token = w.user()
	w.phone(func(n *push.Device) { n.Permit = d.Permit })
	w.ask("b", "theirs")
	n, err := w.push.Count(t.Context(), d)
	w.c.NoError(err)
	w.c.Eq(2, n)
	w.owner, w.token = first, firstToken
}
