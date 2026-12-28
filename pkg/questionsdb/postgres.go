// SPDX-License-Identifier: Apache-2.0

// Package questionsdb is the Postgres implementation of questions.Store.
//
// It is a separate package for the same reason inboxdb and tasksdb are: Go
// imports whole packages, so while this lived in pkg/questions every binary
// touching a question type would link pgx, including cmd/rafiki. The types and
// the Store contract stay in pkg/questions.
//
// Every write is one transaction. A question row is locked FOR UPDATE before it
// is read for a decision, and a group is locked in id order, so two operators
// answering the same question serialize instead of interleaving. Delivery goes
// through inboxdb.AcceptQuestionTx on the same transaction, which is what makes
// "the record and the asker's notification commit together" true rather than
// hoped for.
package questionsdb

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oklog/ulid/v2"

	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/inboxdb"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/questions"
	"go.graveland.dev/rafiki/pkg/tasks"
)

const (
	// defaultPageSize is List's page size when the caller names none.
	defaultPageSize = 50
	// maxPageSize bounds a caller's page size. A question carries its whole
	// thread, so a page is bounded by more than a row count.
	maxPageSize = 200
)

// questionColumns reads one question row, with the turn derived in SQL.
const questionColumns = `q.id, q.owner, q.ledger, coalesce(q.group_id, ''), q.asked_by, q.asked_by_name,
       q.title, q.body, q.options, q.recommended, q.reason, q.rev, q.seq, q.delivered_seq, q.state,
       q.answer_key, q.answer_text, q.answered_rev, q.answered_at, coalesce(q.answered_by, ''),
       q.created_at, q.updated_at, ` + TurnSQL

// TurnSQL derives the turn in SQL, from the same rule pkg/questions.DeriveTurn
// applies in Go: the highest-seq reply or edit decides, and a final question
// has no turn. Deriving it here rather than filtering a page in Go is what lets
// the turn filter and the page limit mean the same thing.
// It reads the question as q, and pkg/pushdb uses it for the same reason.
const TurnSQL = `CASE
       WHEN q.state <> 'open' THEN 'operator'
       WHEN coalesce((SELECT e.author_kind FROM conversations.question_event e
                       WHERE e.question_id = q.id AND e.kind IN ('reply', 'edit')
                       ORDER BY e.seq DESC LIMIT 1), '') = 'operator' THEN 'asker'
       ELSE 'operator' END`

const eventsSQL = `
SELECT question_id, seq, author_kind, author, kind, rev, text, created_at
  FROM conversations.question_event
 WHERE question_id = ANY($1)
 ORDER BY question_id, seq`

// questionInbox is the transaction-aware inbox insert this store delivers
// through. It is an interface so the store states exactly what it needs: the
// insert must join the caller's transaction, or a delivery could commit while
// its record rolled back.
type questionInbox interface {
	AcceptQuestionTx(ctx context.Context, tx pgx.Tx, in inbox.Inbound, daemonID string) (inbox.Inbound, bool, error)
}

// Store is the PostgreSQL questions.Store.
type Store struct {
	pool     *pgxpool.Pool
	inbox    questionInbox
	daemonID string
	changes  ChangeQueue
}

// ChangeQueue takes a changed question in the transaction that changed it, so
// that what it queues commits with the change.
type ChangeQueue interface {
	QuestionChangedTx(ctx context.Context, tx pgx.Tx, q questions.Question) error
}

// SetChangeQueue installs the queue every later change goes to. Call it before
// the store is used.
func (s *Store) SetChangeQueue(c ChangeQueue) { s.changes = c }

// queueChange hands a changed question to the queue. It works in a savepoint: a
// notification that cannot be queued must not cost the question.
func (s *Store) queueChange(ctx context.Context, tx pgx.Tx, q questions.Question) {
	if s.changes == nil {
		return
	}
	if err := pgx.BeginFunc(ctx, tx, func(tx pgx.Tx) error { return s.changes.QuestionChangedTx(ctx, tx, q) }); err != nil {
		slog.Warn("questions: queue notifications", "question", q.ID, "error", err)
	}
}

var _ questions.Store = (*Store)(nil)

// New returns a question store backed by pool. inbox is where deliveries are
// inserted; nil means the store keeps records only and never delivers (the
// daemon always wires one). daemonID is the fence an inbox insert checks: a
// child owned by another daemon gets no row, and its question commits alone.
func New(pool *pgxpool.Pool, inboxStore *inboxdb.Store, daemonID string) *Store {
	s := &Store{pool: pool, daemonID: daemonID}
	if inboxStore != nil {
		s.inbox = inboxStore
	}
	return s
}

// querier is the read surface a pool and a transaction share.
type querier interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

func (s *Store) inTx(ctx context.Context, fn func(pgx.Tx) error) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("questions: begin: %w", err)
	}
	defer func() {
		rb, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = tx.Rollback(rb)
	}()
	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("questions: commit: %w", err)
	}
	return nil
}

func scanQuestion(row pgx.Row) (questions.Question, error) {
	var q questions.Question
	var options []byte
	var state, turn string
	err := row.Scan(&q.ID, &q.Owner, &q.Ledger, &q.GroupID, &q.AskedBy, &q.AskedByName,
		&q.Title, &q.Body, &options, &q.Recommended, &q.Reason, &q.Rev, &q.Seq, &q.DeliveredSeq,
		&state, &q.AnswerKey, &q.AnswerText, &q.AnsweredRev, &q.AnsweredAt, &q.AnsweredBy,
		&q.CreatedAt, &q.UpdatedAt, &turn)
	if err != nil {
		return questions.Question{}, err
	}
	q.State = questions.State(state)
	q.Turn = questions.Turn(turn)
	if len(options) > 0 {
		if err := json.Unmarshal(options, &q.Options); err != nil {
			return questions.Question{}, fmt.Errorf("questions: decode options of %s: %w", q.ID, err)
		}
	}
	return q, nil
}

func collectQuestions(rows pgx.Rows) ([]questions.Question, error) {
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (questions.Question, error) {
		return scanQuestion(r)
	})
}

// loadEvents fills in each question's thread with one query for the whole set.
func loadEvents(ctx context.Context, q querier, qs []*questions.Question) error {
	if len(qs) == 0 {
		return nil
	}
	ids := make([]string, 0, len(qs))
	byID := make(map[string]*questions.Question, len(qs))
	for _, item := range qs {
		ids = append(ids, item.ID)
		byID[item.ID] = item
	}
	rows, err := q.Query(ctx, eventsSQL, ids)
	if err != nil {
		return fmt.Errorf("questions: read events: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var questionID string
		var e questions.Event
		var authorKind, kind string
		if err := rows.Scan(&questionID, &e.Seq, &authorKind, &e.Author, &kind, &e.Rev, &e.Text,
			&e.CreatedAt); err != nil {
			return fmt.Errorf("questions: scan event: %w", err)
		}
		e.AuthorKind = questions.AuthorKind(authorKind)
		e.Kind = questions.EventKind(kind)
		if item, ok := byID[questionID]; ok {
			item.Events = append(item.Events, e)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("questions: read events: %w", err)
	}
	return nil
}

// get reads one question and its thread on q, which may be the pool or a
// transaction.
func (s *Store) get(ctx context.Context, q querier, owner, id string) (questions.Question, error) {
	out, err := scanQuestion(q.QueryRow(ctx,
		`SELECT `+questionColumns+` FROM conversations.question q WHERE q.owner = $1 AND q.id = $2`,
		owner, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return questions.Question{}, notFound(id)
	}
	if err != nil {
		return questions.Question{}, fmt.Errorf("questions: read %s: %w", id, err)
	}
	if err := loadEvents(ctx, q, []*questions.Question{&out}); err != nil {
		return questions.Question{}, err
	}
	return out, nil
}

func (s *Store) Get(ctx context.Context, owner, id string) (questions.Question, error) {
	return s.get(ctx, s.pool, owner, id)
}

func (s *Store) List(ctx context.Context, owner string, f questions.ListFilter) ([]questions.Question, string, error) {
	if owner == "" {
		return nil, "", &questions.ValidationError{Field: "owner", Msg: "is required"}
	}
	if f.State != "" && !f.State.Valid() {
		return nil, "", &questions.ValidationError{Field: "state", Msg: "must be open, answered or withdrawn"}
	}
	if f.Turn != "" && !f.Turn.Valid() {
		return nil, "", &questions.ValidationError{Field: "turn", Msg: "must be operator or asker"}
	}
	limit := f.Limit
	if limit <= 0 {
		limit = defaultPageSize
	}
	if limit > maxPageSize {
		limit = maxPageSize
	}

	where := []string{"q.owner = $1"}
	args := []any{owner}
	add := func(clause string, v any) {
		args = append(args, v)
		where = append(where, fmt.Sprintf(clause, len(args)))
	}
	if f.State != "" {
		add("q.state = $%d", string(f.State))
	}
	if f.Turn != "" {
		add("("+TurnSQL+") = $%d", string(f.Turn))
	}
	if f.Ledger != "" {
		add("q.ledger = $%d", f.Ledger)
	}
	if f.GroupID != "" {
		add("q.group_id = $%d", f.GroupID)
	}
	if f.AskedBy != "" {
		add("q.asked_by = $%d", f.AskedBy)
	}
	if !f.Since.IsZero() {
		add("q.created_at >= $%d", f.Since)
	}
	if f.PageToken != "" {
		at, id, err := decodePageToken(f.PageToken)
		if err != nil {
			return nil, "", err
		}
		args = append(args, at, id)
		where = append(where, fmt.Sprintf("(q.created_at, q.id) > ($%d, $%d)", len(args)-1, len(args)))
	}
	args = append(args, limit+1)
	sql := `SELECT ` + questionColumns + ` FROM conversations.question q WHERE ` +
		strings.Join(where, " AND ") + ` ORDER BY q.created_at, q.id LIMIT $` + strconv.Itoa(len(args))

	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, "", fmt.Errorf("questions: list: %w", err)
	}
	out, err := collectQuestions(rows)
	if err != nil {
		return nil, "", fmt.Errorf("questions: list: %w", err)
	}
	var next string
	if len(out) > limit {
		out = out[:limit]
		last := out[len(out)-1]
		next = encodePageToken(last.CreatedAt, last.ID)
	}
	ptrs := make([]*questions.Question, len(out))
	for i := range out {
		ptrs[i] = &out[i]
	}
	if err := loadEvents(ctx, s.pool, ptrs); err != nil {
		return nil, "", err
	}
	return out, next, nil
}

func (s *Store) ReseqOpenForAsker(ctx context.Context, askedBy string) ([]questions.Question, error) {
	if askedBy == "" {
		return nil, &questions.ValidationError{Field: "asked_by", Msg: "is required"}
	}
	rows, err := s.pool.Query(ctx, `WITH q AS (
		UPDATE conversations.question SET seq = seq + 1
		 WHERE asked_by = $1 AND state = 'open'
		RETURNING *)
	SELECT `+questionColumns+` FROM q ORDER BY q.created_at, q.id`, askedBy)
	if err != nil {
		return nil, fmt.Errorf("questions: reseq for asker: %w", err)
	}
	out, err := collectQuestions(rows)
	if err != nil {
		return nil, fmt.Errorf("questions: reseq for asker: %w", err)
	}
	ptrs := make([]*questions.Question, len(out))
	for i := range out {
		ptrs[i] = &out[i]
	}
	if err := loadEvents(ctx, s.pool, ptrs); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) HasOpenOperatorTurn(ctx context.Context, askedBy string) (bool, string, error) {
	if askedBy == "" {
		return false, "", &questions.ValidationError{Field: "asked_by", Msg: "is required"}
	}
	var title string
	err := s.pool.QueryRow(ctx, `SELECT q.title
	  FROM conversations.question q
	 WHERE q.asked_by = $1 AND q.state = 'open' AND (`+TurnSQL+`) = 'operator'
	 ORDER BY q.created_at DESC, q.id DESC
	 LIMIT 1`, askedBy).Scan(&title)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, "", nil
	}
	if err != nil {
		return false, "", fmt.Errorf("questions: open operator turn: %w", err)
	}
	return true, title, nil
}

// ClosedAskers reports which of askedBy have a child row whose closed_at is
// set. A row that does not exist, or exists and is not closed, is absent from
// the result, so a caller reads it as not closed: an asker owned by another
// daemon is reachable even though this daemon holds no live state for it, and
// its question must keep its reply box.
func (s *Store) ClosedAskers(ctx context.Context, askedBy []string) (map[string]bool, error) {
	out := make(map[string]bool, len(askedBy))
	if len(askedBy) == 0 {
		return out, nil
	}
	rows, err := s.pool.Query(ctx, `SELECT c.child_id
	  FROM conversations.child c
	 WHERE c.child_id = ANY($1) AND c.closed_at IS NOT NULL`, askedBy)
	if err != nil {
		return nil, fmt.Errorf("questions: closed askers: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("questions: closed askers: %w", err)
		}
		out[id] = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("questions: closed askers: %w", err)
	}
	return out, nil
}

// deliver inserts the asker's inbox row for what the record now says, on the
// caller's transaction, and advances delivered_seq only when a row was really
// inserted. through is the highest operator event seq the frame covers, so a
// catch-up that covers several missed events advances past all of them.
//
// The frame is always the whole operator side (see questions.RenderFrame), not
// the events after DeliveredSeq: every pending row for a question coalesces on
// the question id, inbox.Coalesce keeps only the newest text per key, and a
// delta frame would therefore drop an earlier operator reply whenever a second
// action landed while the first row was still pending.
func (s *Store) deliver(ctx context.Context, tx pgx.Tx, q questions.Question, through int64) (bool, error) {
	if s.inbox == nil || q.AskedBy == "" {
		return false, nil
	}
	in := inbox.Inbound{
		ChildID: q.AskedBy,
		Mode:    inbox.ModeSteer,
		Source:  string(inject.KindQuestion),
		Key:     q.ID,
		Text:    questions.RenderFrame(q, q.Events),
	}
	_, ok, err := s.inbox.AcceptQuestionTx(ctx, tx, in, s.daemonID)
	if err != nil {
		return false, err
	}
	if !ok {
		return false, nil
	}
	if _, err := tx.Exec(ctx, `UPDATE conversations.question SET delivered_seq = $3
	 WHERE id = $1 AND owner = $2`, q.ID, q.Owner, through); err != nil {
		return false, fmt.Errorf("questions: advance delivery cursor: %w", err)
	}
	return true, nil
}

func notFound(id string) error { return fmt.Errorf("%w: %s", questions.ErrNotFound, id) }

func notOpen(id string) error { return fmt.Errorf("%w: %s", questions.ErrNotOpen, id) }

func stale(id string, rev int64) error {
	return fmt.Errorf("%w: %s is at rev %d", questions.ErrStale, id, rev)
}

func encodePageToken(createdAt time.Time, id string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(createdAt.UTC().Format(time.RFC3339Nano) + "|" + id))
}

func decodePageToken(tok string) (time.Time, string, error) {
	bad := &questions.ValidationError{Field: "page_token", Msg: "is not a page token this store issued"}
	raw, err := base64.RawURLEncoding.DecodeString(tok)
	if err != nil {
		return time.Time{}, "", bad
	}
	at, id, ok := strings.Cut(string(raw), "|")
	if !ok || id == "" {
		return time.Time{}, "", bad
	}
	ts, err := time.Parse(time.RFC3339Nano, at)
	if err != nil {
		return time.Time{}, "", bad
	}
	return ts, id, nil
}

// newID mints a question id. A ULID keeps the ids sortable, which makes a
// hand-written query and a log line readable.
func newID() string { return "q_" + ulid.Make().String() }

// newGroupID mints a group id for a new round of related questions.
func newGroupID() string { return "g_" + ulid.Make().String() }

// optionsJSON renders options for the JSONB column. No options is stored as
// "[]", never SQL NULL: the column's default is an empty array and an empty
// array is what a free-text question means.
func optionsJSON(opts []questions.Option) []byte {
	if len(opts) == 0 {
		return []byte("[]")
	}
	b, err := json.Marshal(opts)
	if err != nil {
		// Option is three strings; encoding them cannot fail.
		return []byte("[]")
	}
	return b
}

// resolveGroup applies the group rule at creation: new_group mints one, an
// existing group_id must already hold a question with the same owner, ledger
// and asker, and neither is a group.
func resolveGroup(ctx context.Context, tx pgx.Tx, owner, asker string, in questions.CreateInput) (string, error) {
	switch {
	case in.NewGroup:
		return newGroupID(), nil
	case in.GroupID != "":
		var ok bool
		err := tx.QueryRow(ctx, `SELECT EXISTS (
			SELECT 1 FROM conversations.question
			 WHERE owner = $1 AND group_id = $2 AND ledger = $3 AND asked_by = $4)`,
			owner, in.GroupID, in.Ledger, asker).Scan(&ok)
		if err != nil {
			return "", fmt.Errorf("questions: resolve group: %w", err)
		}
		if !ok {
			return "", fmt.Errorf("%w: group %s is not this asker's in ledger %s",
				questions.ErrGroup, in.GroupID, in.Ledger)
		}
		return in.GroupID, nil
	}
	return "", nil
}

// insertEvent appends one thread entry. seq must be the question's next seq;
// the event table's primary key refuses a duplicate.
func insertEvent(ctx context.Context, tx pgx.Tx, questionID string, seq int64, authorKind questions.AuthorKind,
	author string, kind questions.EventKind, rev int64, text string) error {
	_, err := tx.Exec(ctx, `INSERT INTO conversations.question_event
		(question_id, seq, author_kind, author, kind, rev, text)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		questionID, seq, string(authorKind), author, string(kind), rev, text)
	if err != nil {
		return fmt.Errorf("questions: write event: %w", err)
	}
	return nil
}

// defaultLedger is the ledger a question lands in when its asker named none:
// the asker's own child ledger, exactly as task_add defaults.
func defaultLedger(owner, asker string) string {
	return tasks.ChildLedger(owner, asker).Scope
}
