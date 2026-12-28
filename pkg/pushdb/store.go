// SPDX-License-Identifier: Apache-2.0

// Package pushdb keeps the phones that get push notifications and what is due to
// be sent to them.
//
// The outbox is filled in the transaction that changes a record (QuestionChangedTx,
// ProposalChangedTx), so a change and its notification commit together. A row holds
// no text: whoever sends it reads the record again, and a question answered in the
// meantime is not announced.
package pushdb

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/push"
	"go.graveland.dev/rafiki/pkg/questions"
	"go.graveland.dev/rafiki/pkg/questionsdb"
	"go.graveland.dev/rafiki/pkg/recalldb"
	"go.graveland.dev/rafiki/pkg/secretbox"
)

const (
	// settle is how long a change waits for more of them, so that a round of
	// questions is one notification.
	settle = 5 * time.Second
	// activeDelay is how long a change waits while the operator is at a computer,
	// where they see it and may answer before the phone hears of it.
	activeDelay = 45 * time.Second
	// activeFor is how long one report of activity counts. Apps report every minute.
	activeFor = 90 * time.Second
	// backgroundEvery is the least time between two background pushes to a phone.
	// iOS allows two or three an hour.
	backgroundEvery = 20 * time.Minute
	// claimFor is how long a claimed row belongs to one sender. It is longer than
	// a send can take, so it runs out only when the daemon died.
	claimFor = 2 * time.Minute
	// maxAge is when something that could not be sent is no longer news.
	maxAge = time.Hour
	// goneFor is how long a phone that no longer gets notifications stays listed.
	goneFor = 90 * 24 * time.Hour
	// maxDevices is how many phones one user can have.
	maxDevices = 50
	// claimLock is the advisory lock that makes claims of several senders take turns.
	claimLock = 0x70757368 // "push"
)

// The kinds of outbox rows. Each kind a phone can choose leads to a notification; the
// others say that a number or a closed record is to be told.
const (
	rowQuestion = string(push.KindQuestion)
	rowNotice   = string(push.KindNotice)
	rowMemory   = string(push.KindMemory)
	rowTrouble  = string(push.KindTrouble)
	rowResult   = string(push.KindResult)
	rowClosed   = string(push.KindClosed)
	rowCount    = "count"
)

// rowKinds are the kinds this version sends.
var rowKinds = []string{rowQuestion, rowNotice, rowMemory, rowTrouble, rowResult, rowClosed, rowCount}

// ErrNotFound means that the user has no such phone.
var ErrNotFound = errors.New("pushdb: no such device")

// ErrTooMany means that the user has as many phones as are kept.
var ErrTooMany = errors.New("pushdb: too many devices")

// serverKeyAAD binds the sealed server key to its place.
var serverKeyAAD = []byte("push|server-key")

// Store is the Postgres-backed push state.
type Store struct {
	pool *pgxpool.Pool
	box  *secretbox.Box
}

// New creates a Store. A nil box is allowed for a store that only fills the
// outbox; ServerKey then fails.
func New(pool *pgxpool.Pool, box *secretbox.Box) *Store {
	if pool == nil {
		panic("pushdb: nil pool")
	}
	return &Store{pool: pool, box: box}
}

// ServerKey returns the key of this database and makes it on the first call.
//
// A key sealed under another RAFIKI_SECRETS_KEY is an error and is not replaced:
// daemons with different secrets would otherwise take turns replacing it, and
// every replacement cuts off all phones.
func (s *Store) ServerKey(ctx context.Context) (ed25519.PrivateKey, error) {
	if s.box == nil {
		return nil, secretbox.ErrNoKey
	}
	var keyID string
	var sealed []byte
	read := func() error {
		return s.pool.QueryRow(ctx, `SELECT key_id, sealed FROM conversations.push_server_key`).Scan(&keyID, &sealed)
	}
	err := read()
	if errors.Is(err, pgx.ErrNoRows) {
		pub, priv, genErr := ed25519.GenerateKey(rand.Reader)
		if genErr != nil {
			return nil, fmt.Errorf("pushdb: make server key: %w", genErr)
		}
		if _, err := s.pool.Exec(ctx, `INSERT INTO conversations.push_server_key (key_id, sealed, public_key)
			VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`, s.box.KeyID(), s.box.Seal(priv.Seed(), serverKeyAAD), []byte(pub)); err != nil {
			return nil, fmt.Errorf("pushdb: store server key: %w", err)
		}
		// Another daemon can have made it first; its key is the one that counts.
		err = read()
	}
	if err != nil {
		return nil, fmt.Errorf("pushdb: read server key: %w", err)
	}
	seed, err := s.box.Open(keyID, sealed, serverKeyAAD)
	if err != nil {
		return nil, fmt.Errorf("pushdb: open server key: %w", err)
	}
	if len(seed) != ed25519.SeedSize {
		return nil, errors.New("pushdb: server key has a wrong size")
	}
	return ed25519.NewKeyFromSeed(seed), nil
}

// deviceColumns reads a device from d, with its state from the login it belongs to.
const deviceColumns = `d.id::text, d.owner, d.install_id, d.name, d.relay, d.permit, d.message_key, d.kinds, d.badge,
	CASE WHEN d.gone_at IS NOT NULL THEN 'gone'
	     WHEN EXISTS (SELECT 1 FROM conversations.push_device_live l WHERE l.id = d.id) THEN 'active'
	     ELSE 'signed_out' END,
	d.created_at, d.updated_at, d.last_success_at, d.last_error, d.last_error_at`

func scanDevice(row pgx.Row) (push.Device, error) {
	var d push.Device
	err := row.Scan(&d.ID, &d.Owner, &d.InstallID, &d.Name, &d.Relay, &d.Permit, &d.MessageKey, &d.Kinds, &d.Badge,
		&d.State, &d.CreatedAt, &d.UpdatedAt, &d.LastSuccessAt, &d.LastError, &d.LastErrorAt)
	return d, err
}

// PutDevice adds a phone, or replaces what is known of it when the user has one
// with the same InstallID. tokenID is the login the phone uses.
func (s *Store) PutDevice(ctx context.Context, d push.Device, tokenID string) (push.Device, error) {
	var out push.Device
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		// One phone has one permit for this server, so another row with it is an
		// earlier installation on the same phone.
		if _, err := tx.Exec(ctx, `DELETE FROM conversations.push_device
			WHERE owner = $1 AND relay = $2 AND permit = $3 AND install_id <> $4`, d.Owner, d.Relay, d.Permit, d.InstallID); err != nil {
			return fmt.Errorf("pushdb: put device: %w", err)
		}
		var others int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM conversations.push_device WHERE owner = $1 AND install_id <> $2`,
			d.Owner, d.InstallID).Scan(&others); err != nil {
			return fmt.Errorf("pushdb: put device: %w", err)
		}
		if others >= maxDevices {
			return ErrTooMany
		}
		var id string
		if err := tx.QueryRow(ctx, `INSERT INTO conversations.push_device AS d
			(owner, install_id, token_id, name, relay, permit, message_key, kinds, badge)
			VALUES ($1, $2, $3::uuid, $4, $5, $6, $7, $8, $9)
			ON CONFLICT (owner, install_id) DO UPDATE SET
			  token_id = excluded.token_id, name = excluded.name, relay = excluded.relay, permit = excluded.permit,
			  message_key = excluded.message_key, kinds = excluded.kinds, badge = excluded.badge,
			  updated_at = now(), gone_at = NULL,
			  last_error = CASE WHEN d.permit = excluded.permit AND d.gone_at IS NULL THEN d.last_error ELSE '' END,
			  last_error_at = CASE WHEN d.permit = excluded.permit AND d.gone_at IS NULL THEN d.last_error_at END,
			  last_count = CASE WHEN d.permit = excluded.permit THEN d.last_count ELSE 0 END
			RETURNING id::text`,
			d.Owner, d.InstallID, tokenID, d.Name, d.Relay, d.Permit, d.MessageKey, d.Kinds, d.Badge).Scan(&id); err != nil {
			return fmt.Errorf("pushdb: put device: %w", err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO conversations.push_outbox (device_id, kind, due_at) VALUES ($1::uuid, $2, now())
			ON CONFLICT (device_id, kind, record_id) DO UPDATE
			   SET version = push_outbox.version + 1, created_at = now(), due_at = now(), attempts = 0`, id, rowCount); err != nil {
			return fmt.Errorf("pushdb: put device: %w", err)
		}
		var err error
		out, err = scanDevice(tx.QueryRow(ctx, `SELECT `+deviceColumns+` FROM conversations.push_device d WHERE d.id = $1::uuid`, id))
		return err
	})
	return out, err
}

// ListDevices returns the phones of owner, oldest first.
func (s *Store) ListDevices(ctx context.Context, owner string) ([]push.Device, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+deviceColumns+` FROM conversations.push_device d
		WHERE d.owner = $1 ORDER BY d.created_at, d.id`, owner)
	if err != nil {
		return nil, fmt.Errorf("pushdb: list devices: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (push.Device, error) { return scanDevice(r) })
	if err != nil {
		return nil, fmt.Errorf("pushdb: list devices: %w", err)
	}
	return out, nil
}

// Device returns one phone of owner.
func (s *Store) Device(ctx context.Context, owner, id string) (push.Device, error) {
	if uuid.Validate(id) != nil {
		return push.Device{}, ErrNotFound
	}
	d, err := scanDevice(s.pool.QueryRow(ctx, `SELECT `+deviceColumns+` FROM conversations.push_device d
		WHERE d.owner = $1 AND d.id = $2::uuid`, owner, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return push.Device{}, ErrNotFound
	}
	if err != nil {
		return push.Device{}, fmt.Errorf("pushdb: read device: %w", err)
	}
	return d, nil
}

// DeleteDevice removes one phone of owner.
func (s *Store) DeleteDevice(ctx context.Context, owner, id string) error {
	if uuid.Validate(id) != nil {
		return ErrNotFound
	}
	tag, err := s.pool.Exec(ctx, `DELETE FROM conversations.push_device WHERE owner = $1 AND id = $2::uuid`, owner, id)
	if err != nil {
		return fmt.Errorf("pushdb: delete device: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// ReportActivity notes that owner is at a computer with the app open, or has
// just stopped.
func (s *Store) ReportActivity(ctx context.Context, owner string, active bool) error {
	d := activeFor
	if !active {
		d = 0
	}
	if _, err := s.pool.Exec(ctx, `INSERT INTO conversations.push_activity (owner, active_until) VALUES ($1, now() + $2::interval)
		ON CONFLICT (owner) DO UPDATE SET active_until = excluded.active_until`, owner, d); err != nil {
		return fmt.Errorf("pushdb: report activity: %w", err)
	}
	return nil
}

// QuestionChangedTx queues what the phones of q's owner are to be told after q
// changed. It runs in the transaction of the change.
//
// A question can only come to wait for the operator by something its agent did,
// so a waiting question is news and every other state means that it is closed for
// the phone.
func (s *Store) QuestionChangedTx(ctx context.Context, tx pgx.Tx, q questions.Question) error {
	if q.AwaitingOperator() {
		return waitsTx(ctx, tx, rowQuestion, q.Owner, q.ID, q.AskedBy)
	}
	return closedTx(ctx, tx, rowQuestion, true, q.Owner, q.ID)
}

// ProposalChangedTx does the same for a proposed change of an instruction.
func (s *Store) ProposalChangedTx(ctx context.Context, tx pgx.Tx, p recalldb.Proposal) error {
	if p.Waits {
		return waitsTx(ctx, tx, rowMemory, p.Owner, p.MemoryID, p.AgentID)
	}
	return closedTx(ctx, tx, rowMemory, true, p.Owner, p.MemoryID)
}

// waitsTx queues a record that began to wait for owner, or changed while it does.
func waitsTx(ctx context.Context, tx pgx.Tx, kind, owner, id, agentID string) error {
	// The number is due after the notification, which carries it as well. It has a row
	// of its own for phones that are not told of questions. The other kinds count only
	// for phones that are told of them.
	_, err := tx.Exec(ctx, `WITH due AS (
		SELECT now() + CASE WHEN EXISTS (SELECT 1 FROM conversations.push_activity a
		                                  WHERE a.owner = $1 AND a.active_until > now())
		                    THEN $5::interval ELSE $6::interval END AS at
		)
		INSERT INTO conversations.push_outbox (device_id, kind, record_id, agent_id, due_at)
		SELECT d.id, $4, $2, $3, due.at FROM conversations.push_device_live d, due
		 WHERE d.owner = $1 AND $4 = ANY (d.kinds)
		UNION ALL
		SELECT d.id, $7, '', '', due.at + interval '1 second' FROM conversations.push_device_live d, due
		 WHERE d.owner = $1 AND d.badge AND $8
		ON CONFLICT (device_id, kind, record_id) DO UPDATE
		   SET version = push_outbox.version + 1, created_at = now(),
		       due_at = CASE WHEN push_outbox.attempts > 0 THEN greatest(push_outbox.due_at, excluded.due_at)
		                     ELSE excluded.due_at END`,
		owner, id, agentID, kind, activeDelay, settle, rowCount, kind == rowQuestion)
	if err != nil {
		return fmt.Errorf("pushdb: queue %s: %w", kind, err)
	}
	return nil
}

// closedTx queues that a record no longer waits. counts says whether that changes the
// number on the icon.
func closedTx(ctx context.Context, tx pgx.Tx, kind string, counts bool, owner, id string) error {
	_, err := tx.Exec(ctx, `INSERT INTO conversations.push_outbox (device_id, kind, due_at)
		SELECT d.id, $3, now() + $5::interval FROM conversations.push_device_live d 
		 WHERE d.owner = $1 AND d.badge AND $7 AND ($8 = ANY (d.kinds) OR $8 = $9)
		UNION ALL
		SELECT d.id, $4, greatest(now() + $5::interval, d.last_background_at + $6::interval)
		  FROM conversations.push_device_live d
		  JOIN conversations.push_shown s ON s.device_id = d.id AND s.record_id = $2
		 WHERE d.owner = $1
		ON CONFLICT (device_id, kind, record_id) DO UPDATE
		   SET version = push_outbox.version + 1, created_at = now(),
		       due_at = greatest(push_outbox.due_at, excluded.due_at)`,
		owner, id, rowCount, rowClosed, settle, backgroundEvery, counts, kind, rowQuestion)
	if err != nil {
		return fmt.Errorf("pushdb: queue closed %s: %w", kind, err)
	}
	return nil
}

// waitingSQL says whether question q waits for the operator.
const waitingSQL = `(q.state = 'open' AND (` + questionsdb.TurnSQL + `) = 'operator')`

// proposedSQL says whether memory m has a proposal that waits for the operator.
const proposedSQL = `(m.pending_body IS NOT NULL AND m.deleted_at IS NULL)`

// shownWaitsSQL says whether the record of push_shown row s still waits. The ID of
// a memory is a UUID, and that of a question is not.
const shownWaitsSQL = `(EXISTS (SELECT 1 FROM conversations.question q WHERE q.id = s.record_id AND ` + waitingSQL + `)
	OR EXISTS (SELECT 1 FROM conversations.memory m
	            WHERE m.id = CASE WHEN length(s.record_id) = 36 THEN s.record_id::uuid END AND ` + proposedSQL + `)
	OR EXISTS (SELECT 1 FROM conversations.operator_notice n WHERE n.id = s.record_id AND ` + openNoticeSQL + `))`

func (s *Store) inTx(ctx context.Context, fn func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, s.pool, fn)
}
