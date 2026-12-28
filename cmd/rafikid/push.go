// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/push"
	"go.graveland.dev/rafiki/pkg/pushdb"
	"go.graveland.dev/rafiki/pkg/questionsdb"
	"go.graveland.dev/rafiki/pkg/secretbox"
	"go.graveland.dev/rafiki/pkg/version"
)

const (
	// pushSenders is how many pushes are on the way at the same time, so that one
	// slow relay does not hold up the others.
	pushSenders = 8
	// pushPoll is how often the outbox is read without a reason. It finds what
	// another daemon on this database queued and did not send.
	pushPoll       = 30 * time.Second
	pushSweepEvery = time.Hour
	// pushAlertLife is how long Apple keeps a notification for a phone that is off.
	pushAlertLife = 24 * time.Hour
	pushRetryMin  = 10 * time.Second
	pushRetryMax  = 10 * time.Minute
	// pushStoreTimeout bounds writing down what became of a push. The push has
	// happened, so this does not end with the daemon's context.
	pushStoreTimeout = 15 * time.Second
	pushMaxCount     = 9999 // the relay's limit
	pushMaxName      = 80   // characters
	noSuchPhone      = "no such phone"
)

// pushService sends the outbox of pkg/pushdb and answers the push verbs.
type pushService struct {
	store  *pushdb.Store
	relays []string
	off    string // why this daemon does not push; empty when it does
	wake   chan struct{}
	hub    noticeHub

	mu    sync.Mutex
	key   ed25519.PrivateKey
	relay *push.Relay
}

var _ connectapi.PushManager = (*pushService)(nil)

// newPushService reads push.relays and builds the service, or returns nil
// without a database. boxWhy says why box is nil.
func newPushService(pool *pgxpool.Pool, box *secretbox.Box, boxWhy string) (*pushService, error) {
	addresses, ok := os.LookupEnv(push.EnvRelays)
	if !ok {
		addresses = push.DefaultRelay
	}
	relays, err := push.ParseRelays(addresses)
	if err != nil {
		return nil, fmt.Errorf("push.relays: %w", err)
	}
	if pool == nil {
		return nil, nil
	}
	s := &pushService{store: pushdb.New(pool, box), relays: relays, wake: make(chan struct{}, 1)}
	switch {
	case len(relays) == 0:
		s.off = "push notifications are turned off on this server"
	case box == nil:
		s.off = "push notifications are not available: " + boxWhy
	}
	return s, nil
}

// setPush attaches the push service and queues the changes of questions for it.
// Call it before the first question can change.
func (c *Controller) setPush(s *pushService) {
	c.push = s
	if records, ok := c.questionStore.(*questionsdb.Store); ok && s != nil {
		records.SetChangeQueue(s.store)
	}
}

// kick makes the sender look at the outbox now. It never blocks, and a nil
// service ignores it.
func (s *pushService) kick() {
	if s == nil {
		return
	}
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// client returns the relay client and the key of this server, which is made in
// the database when it is needed for the first time.
func (s *pushService) client(ctx context.Context) (*push.Relay, ed25519.PrivateKey, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.relay == nil {
		key, err := s.store.ServerKey(ctx)
		if err != nil {
			return nil, nil, err
		}
		s.key, s.relay = key, push.NewRelay(key, version.String())
	}
	return s.relay, s.key, nil
}

// run sends what is due until ctx ends.
func (s *pushService) run(ctx context.Context) {
	if s == nil || s.off != "" {
		return
	}
	slots := make(chan struct{}, pushSenders)
	var senders sync.WaitGroup
	defer senders.Wait()
	var swept time.Time
	for ctx.Err() == nil {
		if time.Since(swept) > pushSweepEvery {
			swept = time.Now()
			if n, err := s.store.Sweep(ctx); err != nil {
				slog.Warn("push: sweep", "error", err)
			} else if n > 0 {
				slog.Info("push: removed phones that no longer have a login", "count", n)
			}
		}
		wait := pushPoll
		due, queued, err := s.store.NextDue(ctx, s.relays)
		if err == nil && queued {
			wait = min(pushPoll, due)
		}
		if err == nil && queued && due == 0 {
			// The key comes before the claim: a daemon that cannot open it must
			// leave the work to one that can.
			if _, _, err = s.client(ctx); err == nil {
				select {
				case slots <- struct{}{}:
				case <-ctx.Done():
					return
				}
				var job pushdb.Job
				var ok bool
				if job, ok, err = s.store.Claim(ctx, s.relays); ok {
					senders.Go(func() {
						defer func() { <-slots }()
						s.send(ctx, job)
					})
					continue
				}
				<-slots
				// Another daemon was faster.
				wait = time.Second
			}
			if err != nil {
				wait = pushPoll
			}
		}
		if err != nil && ctx.Err() == nil {
			slog.Warn("push: read the outbox", "error", err)
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
		case <-s.wake:
		case <-timer.C:
		}
		timer.Stop()
	}
}

// send carries out one job and writes down what became of it.
func (s *pushService) send(ctx context.Context, job pushdb.Job) {
	request, result, err := s.compose(ctx, job)
	if err == nil && request != nil {
		var relay *push.Relay
		if relay, _, err = s.client(ctx); err == nil {
			err = relay.Push(ctx, job.Device.Relay, *request)
			if err != nil && !errors.Is(err, push.ErrGone) && !errors.As(err, new(*push.RetryError)) {
				err = &pushRefusal{err}
			}
		}
	}
	if err != nil && ctx.Err() != nil {
		// The daemon is stopping. The claim runs out, and the job is done then.
		return
	}
	store, cancel := context.WithTimeout(context.WithoutCancel(ctx), pushStoreTimeout)
	defer cancel()
	var retry *push.RetryError
	var final *pushRefusal
	switch {
	case err == nil && request == nil:
		err = s.store.Drop(store, job, "")
	case err == nil:
		err = s.store.Sent(store, job, result)
	case errors.Is(err, push.ErrGone):
		slog.Info("push: a phone no longer accepts notifications", "device", job.Device.ID)
		err = s.store.Gone(store, job.Device)
	case errors.As(err, &retry):
		slog.Warn("push: not sent, trying again later", "device", job.Device.ID, "error", err)
		wait := min(pushRetryMin<<min(job.Attempts, 10), pushRetryMax)
		err = s.store.Retry(store, job, max(wait, retry.After), err.Error())
	case errors.As(err, &final):
		slog.Warn("push: refused", "device", job.Device.ID, "error", err)
		err = s.store.Drop(store, job, err.Error())
	default:
		// The database or the key, not the phone: the text stays out of what users see.
		slog.Error("push: not sent", "device", job.Device.ID, "error", err)
		err = s.store.Retry(store, job, pushRetryMax, "the server could not prepare the notification")
	}
	if err != nil {
		slog.Error("push: write down the outcome", "device", job.Device.ID, "error", err)
	}
}

// compose turns a job into a push as things are now. The request is nil when
// there is nothing to tell any more.
func (s *pushService) compose(ctx context.Context, job pushdb.Job) (*push.Request, pushdb.Result, error) {
	d := job.Device
	var none pushdb.Result
	// Old news is not announced. The number and closed records are never old,
	// so for them age only ends the attempts.
	news := job.Kind == pushdb.JobAlert || job.Kind == pushdb.JobNotice || job.Kind == pushdb.JobProposal
	if d.State != push.DeviceActive || job.Stale && (news || job.Attempts > 0) {
		return nil, none, nil
	}
	n, err := s.store.Count(ctx, d)
	if err != nil {
		return nil, none, err
	}
	count := min(n, pushMaxCount)
	if job.Kind == pushdb.JobCount {
		if count == job.LastCount {
			return nil, none, nil
		}
		return &push.Request{Permit: d.Permit, Kind: push.RequestCount, Count: &count}, pushdb.Result{Count: &count}, nil
	}
	closed, err := s.store.Closed(ctx, d)
	if err != nil {
		return nil, none, err
	}
	if job.Kind == pushdb.JobClosed {
		if len(closed) == 0 {
			return nil, none, nil
		}
		// It does not wait for a phone that is off: Apple keeps one push for it,
		// and that has to be the last notification.
		r, err := s.sealed(ctx, d, push.RequestBackground, push.Message{Kind: push.KindClosed, Open: count, Closed: closed})
		return r, pushdb.Result{Closed: closed}, err
	}
	m := push.Message{Open: count, Closed: closed}
	result := pushdb.Result{Closed: closed}
	if job.Kind == pushdb.JobNotice {
		n, ok, err := s.store.OpenNotice(ctx, d.Owner, job.Records[0])
		if err != nil || !ok {
			return nil, none, err
		}
		m.Kind, m.ID, m.Title, m.Body, m.Agent, m.AgentID = n.Kind, n.ID, n.Title, n.Body, n.Agent, n.AgentID
		result.Shown = []string{n.ID}
		return s.alert(ctx, d, m, result)
	}
	m.Kind = push.KindQuestion
	read := s.store.Questions
	if job.Kind == pushdb.JobProposal {
		m.Kind, read = push.KindMemory, s.store.Proposals
	}
	waiting, err := read(ctx, d.Owner, job.Records)
	if err != nil || len(waiting) == 0 {
		return nil, none, err
	}
	first := waiting[0]
	m.ID, m.Title, m.Body, m.Agent, m.AgentID = first.ID, first.Title, first.Body, first.Agent, first.AgentID
	result.Shown = []string{first.ID}
	for _, w := range waiting[1:min(len(waiting), push.MaxIDs+1)] {
		m.Also, result.Shown = append(m.Also, w.ID), append(result.Shown, w.ID)
	}
	return s.alert(ctx, d, m, result)
}

// alert makes the push that shows m, with the number m.Open on the icon.
func (s *pushService) alert(ctx context.Context, d push.Device, m push.Message, result pushdb.Result) (*push.Request, pushdb.Result, error) {
	r, err := s.sealed(ctx, d, push.RequestAlert, m)
	if err != nil {
		return nil, pushdb.Result{}, err
	}
	r.Collapse, r.ExpiresIn = s.collapse(m.ID), pushAlertLife
	if d.Badge {
		r.Count, result.Count = &m.Open, &m.Open
	}
	return r, result, nil
}

// pushRefusal is a failure that repeating the push would not change and that the
// user can read.
type pushRefusal struct{ error }

func (e *pushRefusal) Unwrap() error { return e.error }

func (s *pushService) sealed(ctx context.Context, d push.Device, kind push.RequestKind, m push.Message) (*push.Request, error) {
	_, key, err := s.client(ctx)
	if err != nil {
		return nil, err
	}
	m.Time = time.Now().Unix()
	sealed, err := push.Seal(key, d.MessageKey, d.Permit, m)
	if err != nil {
		return nil, err
	}
	return &push.Request{Permit: d.Permit, Kind: kind, Sealed: sealed}, nil
}

// collapse is a name for a record that says nothing to the relay and to Apple.
// It is called after the key was loaded.
func (s *pushService) collapse(id string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	mac := hmac.New(sha256.New, s.key.Seed())
	mac.Write([]byte("collapse\n" + id))
	return hex.EncodeToString(mac.Sum(nil)[:16])
}

// Setup says what an app needs to ask the relay for a permit.
func (s *pushService) Setup(ctx context.Context) (push.Setup, error) {
	if s.off != "" {
		return push.Setup{Off: s.off}, nil
	}
	_, key, err := s.client(ctx)
	if errors.Is(err, secretbox.ErrUnknownKey) || errors.Is(err, secretbox.ErrOpen) {
		slog.Error("push: the server key was made with another RAFIKI_SECRETS_KEY; delete the row of conversations.push_server_key to make a new one, which every phone then has to accept", "error", err)
		return push.Setup{Off: "push notifications are not available: the server's key was made with another RAFIKI_SECRETS_KEY"}, nil
	}
	if err != nil {
		return push.Setup{}, err
	}
	return push.Setup{ServerKey: key.Public().(ed25519.PublicKey), Relays: s.relays, Kinds: push.Kinds}, nil
}

var pushInstallID = regexp.MustCompile(`^[A-Za-z0-9-]{1,64}$`)

func pushInvalid(text string) error {
	return connect.NewError(connect.CodeInvalidArgument, errors.New(text))
}

// Put adds or replaces a phone of the caller.
func (s *pushService) Put(ctx context.Context, caller connectapi.PushCaller, d push.Device) (push.Device, error) {
	if s.off != "" {
		return push.Device{}, connect.NewError(connect.CodeFailedPrecondition, errors.New(s.off))
	}
	d.Name = strings.TrimSpace(d.Name)
	d.Relay = strings.TrimRight(d.Relay, "/")
	switch {
	case !pushInstallID.MatchString(d.InstallID):
		return push.Device{}, pushInvalid("install_id must be 1 to 64 letters, digits and dashes")
	case d.Name == "" || !utf8.ValidString(d.Name) || utf8.RuneCountInString(d.Name) > pushMaxName || strings.ContainsFunc(d.Name, unicode.IsControl):
		return push.Device{}, pushInvalid(fmt.Sprintf("name must be one line of 1 to %d characters", pushMaxName))
	case !slices.Contains(s.relays, d.Relay):
		return push.Device{}, pushInvalid("this server does not use that relay")
	case d.Permit == "" || len(d.Permit) > 64 || strings.ContainsFunc(d.Permit, func(r rune) bool { return r <= ' ' || r > '~' }):
		return push.Device{}, pushInvalid("permit is not valid")
	case push.ValidMessageKey(d.MessageKey) != nil:
		return push.Device{}, pushInvalid("message_key must be an X25519 public key")
	}
	kinds := make([]push.Kind, 0, len(d.Kinds))
	for _, k := range d.Kinds {
		if !push.ValidKind(k) {
			return push.Device{}, pushInvalid(fmt.Sprintf("kind %.40q is not known", k))
		}
		if !slices.Contains(kinds, k) {
			kinds = append(kinds, k)
		}
	}
	d.Owner, d.Kinds = caller.Owner, kinds
	out, err := s.store.PutDevice(ctx, d, caller.TokenID)
	if errors.Is(err, pushdb.ErrTooMany) {
		return push.Device{}, connect.NewError(connect.CodeResourceExhausted, errors.New("too many phones; remove one first"))
	}
	if err == nil {
		s.kick()
	}
	return out, err
}

func (s *pushService) List(ctx context.Context, owner string) ([]push.Device, error) {
	return s.store.ListDevices(ctx, owner)
}

func (s *pushService) Delete(ctx context.Context, owner, id string) error {
	return pushNotFound(s.store.DeleteDevice(ctx, owner, id), noSuchPhone)
}

func pushNotFound(err error, text string) error {
	if errors.Is(err, pushdb.ErrNotFound) {
		return connect.NewError(connect.CodeNotFound, errors.New(text))
	}
	return err
}

// Test sends a notification to one phone while the caller waits.
func (s *pushService) Test(ctx context.Context, owner, id string) error {
	d, err := s.store.Device(ctx, owner, id)
	if err != nil {
		return pushNotFound(err, noSuchPhone)
	}
	refuse := func(text string) error { return connect.NewError(connect.CodeFailedPrecondition, errors.New(text)) }
	switch {
	case s.off != "":
		return refuse(s.off)
	case d.State != push.DeviceActive:
		return refuse("open Rafiki on this phone first")
	case !slices.Contains(s.relays, d.Relay):
		return refuse("this server no longer uses the relay " + d.Relay)
	}
	request, err := s.sealed(ctx, d, push.RequestAlert, push.Message{
		Kind: push.KindTest, Title: "Test", Body: "Notifications from this server arrive.",
	})
	if err != nil {
		return err
	}
	relay, _, err := s.client(ctx)
	if err != nil {
		return err
	}
	err = relay.Push(ctx, d.Relay, *request)
	var retry *push.RetryError
	switch {
	case err == nil:
		return nil
	case errors.Is(err, push.ErrGone):
		if err := s.store.Gone(ctx, d); err != nil {
			return err
		}
		return refuse("open Rafiki on this phone first")
	case errors.As(err, &retry):
		return connect.NewError(connect.CodeUnavailable, err)
	}
	return refuse(err.Error())
}

func (s *pushService) ReportActivity(ctx context.Context, owner string, active bool) error {
	return s.store.ReportActivity(ctx, owner, active)
}
