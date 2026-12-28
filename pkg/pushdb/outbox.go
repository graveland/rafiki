// SPDX-License-Identifier: Apache-2.0

package pushdb

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"go.graveland.dev/rafiki/pkg/push"
)

// JobKind is what a Job is for.
type JobKind int

const (
	// JobAlert announces the questions of the job.
	JobAlert JobKind = iota
	// JobNotice announces the one notice of the job, of any kind.
	JobNotice
	// JobProposal announces the proposals of the job.
	JobProposal
	// JobCount brings the number on the icon up to date.
	JobCount
	// JobClosed tells which records no longer wait.
	JobClosed
)

// Job is one push that is due: outbox rows of one phone that one sender has
// claimed. Exactly one of Sent, Drop, Retry and Gone ends it.
type Job struct {
	Kind   JobKind
	Device push.Device
	// Records are the changed records of a JobAlert or a JobProposal, all of one agent,
	// or the notice of a JobNotice.
	Records []string
	// Attempts is how often this was tried before.
	Attempts int
	// Stale means that the news is too old to be announced.
	Stale bool
	// LastCount is the number that the relay has for this phone.
	LastCount int

	ids      []int64
	versions []int64
}

// ownRows are the outbox rows for a daemon that uses the relays $1 and knows the
// kinds $2. Daemons on one database can be configured differently or be of
// different versions, and each leaves the rest to the others.
const ownRows = `conversations.push_outbox o JOIN conversations.push_device d ON d.id = o.device_id
	WHERE d.relay = ANY ($1) AND o.kind = ANY ($2)`

// Claim takes the next job that is due for a phone at one of relays. ok is false
// when there is none.
func (s *Store) Claim(ctx context.Context, relays []string) (job Job, ok bool, err error) {
	err = s.inTx(ctx, func(tx pgx.Tx) error {
		// A job can be several rows. Without taking turns, two senders could each
		// get a part of it, or wait for each other.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, claimLock); err != nil {
			return err
		}
		var deviceID, kind, agentID, recordID string
		err := tx.QueryRow(ctx, `SELECT o.device_id::text, o.kind, o.agent_id, o.record_id FROM `+ownRows+`
			  AND o.due_at <= now() AND (o.claimed_until IS NULL OR o.claimed_until < now())
			ORDER BY o.due_at, o.id LIMIT 1`, relays, rowKinds).Scan(&deviceID, &kind, &agentID, &recordID)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		// What the same agent asked or proposed meanwhile goes along, unless a relay said when
		// to try it again. Each notice goes alone, because its text is all there is to
		// see of it on the phone.
		rows, err := tx.Query(ctx, `UPDATE conversations.push_outbox SET claimed_until = now() + $4::interval
			WHERE device_id = $1::uuid AND kind = $2 AND agent_id = $3
			  AND ($2 <> ALL ($6) OR record_id = $7)
			  AND (due_at <= now() OR attempts = 0) AND (claimed_until IS NULL OR claimed_until < now())
			RETURNING id, version, record_id, attempts, created_at < now() - $5::interval`,
			deviceID, kind, agentID, claimFor, maxAge, push.NoticeKinds, recordID)
		if err != nil {
			return err
		}
		job.Stale = true
		var id, version int64
		var record string
		var attempts int
		var stale bool
		if _, err := pgx.ForEachRow(rows, []any{&id, &version, &record, &attempts, &stale}, func() error {
			job.ids, job.versions = append(job.ids, id), append(job.versions, version)
			job.Records = append(job.Records, record)
			job.Attempts = max(job.Attempts, attempts)
			job.Stale = job.Stale && stale
			return nil
		}); err != nil {
			return err
		}
		switch kind {
		case rowQuestion:
			job.Kind = JobAlert
		case rowNotice, rowTrouble, rowResult:
			job.Kind = JobNotice
		case rowMemory:
			job.Kind = JobProposal
		case rowClosed:
			job.Kind = JobClosed
		case rowCount:
			job.Kind = JobCount
		}
		ok = true
		if err := tx.QueryRow(ctx, `SELECT last_count FROM conversations.push_device WHERE id = $1::uuid`, deviceID).
			Scan(&job.LastCount); err != nil {
			return err
		}
		job.Device, err = scanDevice(tx.QueryRow(ctx, `SELECT `+deviceColumns+` FROM conversations.push_device d
			WHERE d.id = $1::uuid`, deviceID))
		return err
	})
	if err != nil {
		return Job{}, false, fmt.Errorf("pushdb: claim: %w", err)
	}
	return job, ok, nil
}

// NextDue returns how long it is until something is due for a phone at one of
// relays, and false when nothing is queued.
func (s *Store) NextDue(ctx context.Context, relays []string) (time.Duration, bool, error) {
	var seconds *float64
	if err := s.pool.QueryRow(ctx, `SELECT extract(epoch FROM min(greatest(o.due_at, coalesce(o.claimed_until, o.due_at))) - now())::float8
		FROM `+ownRows, relays, rowKinds).Scan(&seconds); err != nil {
		return 0, false, fmt.Errorf("pushdb: next due: %w", err)
	}
	if seconds == nil {
		return 0, false, nil
	}
	return max(0, time.Duration(*seconds*float64(time.Second))), true, nil
}

// Waiting is a question or a proposal that waits for the operator.
type Waiting struct {
	ID, Title, Body, Agent, AgentID string
}

// replySQL is what the agent of question q wrote since the operator last replied in
// its thread, and NULL when there is no such reply. The operator knows the question
// by then, so this is the news.
const replySQL = `(SELECT string_agg(e.text, E'\n' ORDER BY e.seq) FROM conversations.question_event e
	WHERE e.question_id = q.id AND e.author_kind = 'asker' AND e.kind = 'reply'
	  AND e.seq > (SELECT max(o.seq) FROM conversations.question_event o
	                WHERE o.question_id = q.id AND o.author_kind = 'operator' AND o.kind = 'reply'))`

// Questions returns those of ids that still wait for owner, oldest first. The body
// is that of the question, or the agent's answer to what the operator replied.
func (s *Store) Questions(ctx context.Context, owner string, ids []string) ([]Waiting, error) {
	rows, err := s.pool.Query(ctx, `SELECT q.id, q.title, coalesce(`+replySQL+`, q.body), q.asked_by_name, q.asked_by FROM conversations.question q
		WHERE q.owner = $1 AND q.id = ANY ($2) AND `+waitingSQL+` ORDER BY q.created_at, q.id`, owner, ids)
	if err != nil {
		return nil, fmt.Errorf("pushdb: read questions: %w", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Waiting])
	if err != nil {
		return nil, fmt.Errorf("pushdb: read questions: %w", err)
	}
	return out, nil
}

// Proposals returns those of the memories ids that have a proposal waiting for
// owner, oldest first. The title is the name of the memory, and the body the
// proposed text, which is empty when the agent wants to delete the memory.
func (s *Store) Proposals(ctx context.Context, owner string, ids []string) ([]Waiting, error) {
	rows, err := s.pool.Query(ctx, `SELECT m.id::text, m.path::text, m.pending_body, coalesce(c.name, ''), coalesce(m.pending_by_child, '')
		  FROM conversations.memory m LEFT JOIN conversations.child c ON c.child_id = m.pending_by_child
		 WHERE m.owner_user_id = $1::uuid AND m.id = ANY ($2::text[]::uuid[]) AND `+proposedSQL+` ORDER BY m.pending_at, m.id`, owner, ids)
	if err != nil {
		return nil, fmt.Errorf("pushdb: read proposals: %w", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Waiting])
	if err != nil {
		return nil, fmt.Errorf("pushdb: read proposals: %w", err)
	}
	return out, nil
}

// Count returns how many things wait behind the permit of d: questions, and the
// proposals and results of phones that are told of them. Two users of this server
// can share a phone, and the relay keeps one number for each permit. Users who
// turned the number off are left out.
func (s *Store) Count(ctx context.Context, d push.Device) (int, error) {
	var n int
	if err := s.pool.QueryRow(ctx, `SELECT coalesce(sum(
		       (SELECT count(*) FROM conversations.question q WHERE q.owner = d.owner AND `+waitingSQL+`)
		     + CASE WHEN $3 = ANY (d.kinds) THEN (SELECT count(*) FROM conversations.memory m
		          WHERE m.owner_user_id = d.owner::uuid AND `+proposedSQL+`) ELSE 0 END
		     + CASE WHEN $4 = ANY (d.kinds) THEN (SELECT count(*) FROM conversations.operator_notice n
		          WHERE n.owner = d.owner AND n.kind = $4 AND `+openNoticeSQL+`) ELSE 0 END), 0)::int
		  FROM conversations.push_device_live d WHERE d.relay = $1 AND d.permit = $2 AND d.badge`,
		d.Relay, d.Permit, rowMemory, rowResult).Scan(&n); err != nil {
		return 0, fmt.Errorf("pushdb: count: %w", err)
	}
	return n, nil
}

// Closed returns up to push.MaxIDs records that d shows and that no longer wait,
// the latest first.
func (s *Store) Closed(ctx context.Context, d push.Device) ([]string, error) {
	rows, err := s.pool.Query(ctx, `SELECT s.record_id FROM conversations.push_shown s
		WHERE s.device_id = $1::uuid AND NOT `+shownWaitsSQL+`
		ORDER BY s.shown_at DESC, s.record_id LIMIT $2`, d.ID, push.MaxIDs)
	if err != nil {
		return nil, fmt.Errorf("pushdb: closed records: %w", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("pushdb: closed records: %w", err)
	}
	return out, nil
}

// Result is what the phone was told by a push that arrived at Apple.
type Result struct {
	Shown  []string // records that now have a notification
	Closed []string // records it was told are closed
	Count  *int     // the number that was sent, if one was
}

// Sent ends a job whose push was accepted.
func (s *Store) Sent(ctx context.Context, job Job, r Result) error {
	return s.end(ctx, job, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO conversations.push_shown (device_id, record_id)
			SELECT $1::uuid, unnest($2::text[]) ON CONFLICT (device_id, record_id) DO UPDATE SET shown_at = now()`,
			job.Device.ID, r.Shown); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `DELETE FROM conversations.push_shown WHERE device_id = $1::uuid AND record_id = ANY ($2)`,
			job.Device.ID, r.Closed); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE conversations.push_device SET last_success_at = now(), last_error = '', last_error_at = NULL,
			last_count = coalesce($2, last_count), last_background_at = CASE WHEN $3 THEN now() ELSE last_background_at END
			WHERE id = $1::uuid`, job.Device.ID, r.Count, job.Kind == JobClosed); err != nil {
			return err
		}
		// A record can be closed while its notification was on the way, and one
		// push may not have had room for every closed record.
		_, err := tx.Exec(ctx, `INSERT INTO conversations.push_outbox (device_id, kind, due_at)
			SELECT d.id, $2, greatest(now() + $3::interval, d.last_background_at + $4::interval)
			  FROM conversations.push_device d
			 WHERE d.id = $1::uuid AND EXISTS (
			       SELECT 1 FROM conversations.push_shown s WHERE s.device_id = d.id AND NOT `+shownWaitsSQL+`)
			ON CONFLICT (device_id, kind, record_id) DO NOTHING`, job.Device.ID, rowClosed, settle, backgroundEvery)
		return err
	})
}

// Drop ends a job without a push. why is empty when there was nothing to tell,
// and otherwise the reason that is shown with the phone.
func (s *Store) Drop(ctx context.Context, job Job, why string) error {
	return s.end(ctx, job, func(tx pgx.Tx) error { return noteError(ctx, tx, job.Device.ID, why) })
}

// Retry puts a job back for later.
func (s *Store) Retry(ctx context.Context, job Job, after time.Duration, why string) error {
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		if err := lockDevice(ctx, tx, job.Device.ID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE conversations.push_outbox
			SET claimed_until = NULL, attempts = attempts + 1, due_at = now() + $2::interval WHERE id = ANY ($1)`,
			job.ids, after); err != nil {
			return err
		}
		return noteError(ctx, tx, job.Device.ID, why)
	})
	if err != nil {
		return fmt.Errorf("pushdb: retry: %w", err)
	}
	return nil
}

// Gone notes that the relay no longer has the permit of d. The phone stays
// listed, so that other apps of the user can say that it needs to be opened.
func (s *Store) Gone(ctx context.Context, d push.Device) error {
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		// The phone may have brought a new permit since d was read.
		tag, err := tx.Exec(ctx, `UPDATE conversations.push_device SET gone_at = now(), last_count = 0
			WHERE id = $1::uuid AND permit = $2 AND relay = $3`, d.ID, d.Permit, d.Relay)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			_, err := tx.Exec(ctx, `UPDATE conversations.push_outbox SET claimed_until = NULL WHERE device_id = $1::uuid`, d.ID)
			return err
		}
		if _, err := tx.Exec(ctx, `DELETE FROM conversations.push_outbox WHERE device_id = $1::uuid`, d.ID); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `DELETE FROM conversations.push_shown WHERE device_id = $1::uuid`, d.ID)
		return err
	})
	if err != nil {
		return fmt.Errorf("pushdb: gone: %w", err)
	}
	return nil
}

// Sweep deletes phones whose login was revoked or whose user was removed, and
// phones that have been gone for long. The first two get nothing already before
// that, because push_device_live leaves them out. It also deletes what no daemon
// has taken for a day, as when a relay is no longer used.
func (s *Store) Sweep(ctx context.Context) (int64, error) {
	tag, err := s.pool.Exec(ctx, `DELETE FROM conversations.push_device d
		WHERE d.gone_at < now() - $1::interval OR EXISTS (
		      SELECT 1 FROM conversations.user_token t JOIN conversations.users u ON u.id = t.user_id
		       WHERE t.id = d.token_id AND (t.revoked_at IS NOT NULL OR u.deleted_at IS NOT NULL))`, goneFor)
	if err != nil {
		return 0, fmt.Errorf("pushdb: sweep: %w", err)
	}
	if _, err := s.pool.Exec(ctx, `DELETE FROM conversations.push_outbox WHERE due_at < now() - interval '1 day'`); err != nil {
		return 0, fmt.Errorf("pushdb: sweep outbox: %w", err)
	}
	return tag.RowsAffected(), nil
}

// end removes the rows of job and frees those that changed since it was claimed.
func (s *Store) end(ctx context.Context, job Job, more func(pgx.Tx) error) error {
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		if err := lockDevice(ctx, tx, job.Device.ID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `DELETE FROM conversations.push_outbox o
			USING unnest($1::bigint[], $2::bigint[]) AS j(id, version)
			WHERE o.id = j.id AND o.version = j.version`, job.ids, job.versions); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE conversations.push_outbox SET claimed_until = NULL, attempts = 0 WHERE id = ANY ($1)`,
			job.ids); err != nil {
			return err
		}
		return more(tx)
	})
	if err != nil {
		return fmt.Errorf("pushdb: end job: %w", err)
	}
	return nil
}

// lockDevice makes the ends of the jobs of one phone take turns. Each of them
// changes its own outbox rows, the row of the phone and the row for closed
// records, and two at the same time could wait for each other. The rows of a job
// whose end fails stay claimed for claimFor, so what they tell comes that late.
func lockDevice(ctx context.Context, tx pgx.Tx, deviceID string) error {
	_, err := tx.Exec(ctx, `SELECT 1 FROM conversations.push_device WHERE id = $1::uuid FOR NO KEY UPDATE`, deviceID)
	return err
}

func noteError(ctx context.Context, tx pgx.Tx, deviceID, why string) error {
	if why == "" {
		return nil
	}
	_, err := tx.Exec(ctx, `UPDATE conversations.push_device SET last_error = $2, last_error_at = now() WHERE id = $1::uuid`, deviceID, why)
	return err
}
