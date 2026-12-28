// SPDX-License-Identifier: Apache-2.0

// Package ctxoverheaddb stores the measured size of each request's overhead.
// It keeps names and sizes only, never schema or prompt text.
package ctxoverheaddb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/prefixpart"
)

// Store reads and writes context overhead measurements.
type Store struct {
	pool *pgxpool.Pool
}

// New returns a Store over pool.
func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// Turn is the request a conversation last completed.
type Turn struct {
	PrefixKey    string // "" for a turn stored without one
	HeadID       string
	TrimFrom     *int
	TrimTo       *int
	PromptTokens int64
}

// LastTurn returns the newest complete turn that names its request, and false
// when the conversation has none.
func (s *Store) LastTurn(ctx context.Context, conversationID string) (Turn, bool, error) {
	var t Turn
	err := s.pool.QueryRow(ctx, `
		SELECT coalesce(prefix_key, ''), request_head_id::text, request_trim_from, request_trim_to,
		       CASE WHEN input_tokens IS NULL THEN 0
		            ELSE input_tokens + coalesce(cache_read_tokens, 0) + coalesce(cache_creation_tokens, 0)
		       END
		  FROM conversations.conversation_turn
		 WHERE conversation_id = $1::uuid
		   AND status = 'complete'
		   AND request_head_id IS NOT NULL
		 ORDER BY created_at DESC, id DESC
		 LIMIT 1`, conversationID).Scan(&t.PrefixKey, &t.HeadID, &t.TrimFrom, &t.TrimTo, &t.PromptTokens)
	if errors.Is(err, pgx.ErrNoRows) {
		return Turn{}, false, nil
	}
	if err != nil {
		return Turn{}, false, fmt.Errorf("ctxoverheaddb: last turn: %w", err)
	}
	return t, true, nil
}

// Envelope returns the request envelope that turn t was sent with, and false
// when none is stored. An equal prefix key means equal content, so the newest
// row carrying content for that key answers.
//
// The keyed and NULL-key cases are separate statements, as in
// pkg/insights/export.go: a keyed row must satisfy the partial index predicate
// of conversation_turn_prefix_content_idx, and a NULL key matches no keyed row.
func (s *Store) Envelope(ctx context.Context, conversationID string, t Turn) ([]byte, bool, error) {
	var content []byte
	var split bool
	var err error
	if t.PrefixKey == "" {
		err = s.pool.QueryRow(ctx, `
			SELECT prefix_content
			  FROM conversations.conversation_turn
			 WHERE conversation_id = $1::uuid
			   AND prefix_content IS NOT NULL
			   AND prefix_key IS NULL
			 ORDER BY created_at DESC, id DESC
			 LIMIT 1`, conversationID).Scan(&content)
	} else {
		err = s.pool.QueryRow(ctx, `
			SELECT prefix_content
			  FROM conversations.conversation_turn
			 WHERE conversation_id = $1::uuid
			   AND prefix_content IS NOT NULL
			   AND prefix_key = $2
			 ORDER BY created_at DESC, id DESC
			 LIMIT 1`, conversationID, t.PrefixKey).Scan(&content)
		split = true
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("ctxoverheaddb: envelope: %w", err)
	}
	expanded, err := prefixpart.ExpandPrefix(ctx, s.pool, content, split)
	if err != nil {
		return nil, false, fmt.Errorf("ctxoverheaddb: expand envelope: %w", err)
	}
	return expanded, true, nil
}

// Row is one stored overhead measurement.
type Row struct {
	ConversationID, ChildID, MeasureKey, Signature string
	Loading                                        bool
	OverheadTokens                                 int64
	Groups                                         json.RawMessage
	Warning                                        string
}

const rowColumns = `conversation_id::text, child_id, measure_key, signature, loading, overhead_tokens, groups, warning`

// Insert stores r and reports false when that measurement already exists.
func (s *Store) Insert(ctx context.Context, r Row) (bool, error) {
	tag, err := s.pool.Exec(ctx, `
		INSERT INTO conversations.context_overhead
		  (conversation_id, child_id, measure_key, signature, loading, overhead_tokens, groups, warning)
		VALUES ($1::uuid, $2, $3, $4, $5, $6, $7::jsonb, $8)
		ON CONFLICT (conversation_id, measure_key) DO NOTHING`,
		r.ConversationID, r.ChildID, r.MeasureKey, r.Signature, r.Loading,
		r.OverheadTokens, []byte(r.Groups), r.Warning)
	if err != nil {
		return false, fmt.Errorf("ctxoverheaddb: insert: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

// InConversation returns the conversation's rows, oldest first.
func (s *Store) InConversation(ctx context.Context, conversationID string) ([]Row, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+rowColumns+`
		  FROM conversations.context_overhead
		 WHERE conversation_id = $1::uuid
		 ORDER BY id`, conversationID)
	if err != nil {
		return nil, fmt.Errorf("ctxoverheaddb: list conversation rows: %w", err)
	}
	return collectRows(rows)
}

// PreviousLaunch returns the rows, oldest first, of the most recent other
// conversation with this signature. An empty signature matches nothing.
func (s *Store) PreviousLaunch(ctx context.Context, signature, conversationID string) ([]Row, error) {
	if signature == "" {
		return []Row{}, nil
	}
	rows, err := s.pool.Query(ctx, `
		WITH latest AS (
			SELECT conversation_id
			  FROM conversations.context_overhead
			 WHERE signature = $1
			   AND conversation_id <> $2::uuid
			 ORDER BY id DESC
			 LIMIT 1
		)
		SELECT `+rowColumns+`
		  FROM conversations.context_overhead
		 WHERE signature = $1
		   AND conversation_id = (SELECT conversation_id FROM latest)
		 ORDER BY id`, signature, conversationID)
	if err != nil {
		return nil, fmt.Errorf("ctxoverheaddb: previous launch: %w", err)
	}
	return collectRows(rows)
}

// LatestByChild returns each named child's newest row.
func (s *Store) LatestByChild(ctx context.Context, childIDs []string) (map[string]Row, error) {
	out := make(map[string]Row)
	if len(childIDs) == 0 {
		return out, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT DISTINCT ON (child_id) `+rowColumns+`
		  FROM conversations.context_overhead
		 WHERE child_id = ANY($1)
		 ORDER BY child_id, id DESC`, childIDs)
	if err != nil {
		return nil, fmt.Errorf("ctxoverheaddb: latest by child: %w", err)
	}
	got, err := collectRows(rows)
	if err != nil {
		return nil, err
	}
	for _, r := range got {
		out[r.ChildID] = r
	}
	return out, nil
}

func collectRows(rows pgx.Rows) ([]Row, error) {
	defer rows.Close()
	out := []Row{}
	for rows.Next() {
		var (
			r      Row
			groups []byte
		)
		if err := rows.Scan(&r.ConversationID, &r.ChildID, &r.MeasureKey, &r.Signature,
			&r.Loading, &r.OverheadTokens, &groups, &r.Warning); err != nil {
			return nil, fmt.Errorf("ctxoverheaddb: read row: %w", err)
		}
		r.Groups = json.RawMessage(append([]byte(nil), groups...))
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("ctxoverheaddb: read rows: %w", err)
	}
	return out, nil
}
