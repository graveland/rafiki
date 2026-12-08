// SPDX-License-Identifier: Apache-2.0

package convlist

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/insights"
)

// Lister reads a scoped conversation tree one page at a time.
type Lister interface {
	List(ctx context.Context, scope insights.Scope, f Filter) ([]Row, string, error)
	Visible(ctx context.Context, scope insights.Scope, conversationID string) (bool, error)
}

// Usage prices conversations' turns. *insights.Insights satisfies it.
type Usage interface {
	UsageByConversation(ctx context.Context, sel insights.SubtreeSelector) ([]insights.ConversationUsage, error)
	PriceUsage(rows []insights.ConversationUsage) (total float64, unpriced []string)
}

// Store lists conversations from Postgres.
type Store struct {
	pool  *pgxpool.Pool
	usage func() Usage
}

var _ Lister = (*Store)(nil)

// New returns the Postgres-backed lister. It resolves usage once per page;
// a nil callback or result lists every row at cost zero.
func New(pool *pgxpool.Pool, usage func() Usage) *Store {
	return &Store{pool: pool, usage: usage}
}

// Sort selects the row order of List.
type Sort int

const (
	SortRecent    Sort = iota // updated_at DESC, id DESC (zero value = default)
	SortCreated               // created_at DESC, id DESC
	SortRelevance             // best BM25 score first; requires Query
)

// State is the lifecycle state of the agent linked to a conversation.
type State string

const (
	StateOpen    State = "open"     // linked child has exited_at and closed_at unset
	StateExited  State = "exited"   // linked child has exited_at set, closed_at unset
	StateClosed  State = "closed"   // linked child has closed_at set
	StateNoAgent State = "no_agent" // no child links to the conversation
)

// Filter narrows a conversation listing. Zero-value fields are ignored, so
// an empty filter lists the top level of the scope, most recent first.
type Filter struct {
	Limit                int               // <= 0 → 50; clamped to 500
	Cursor               string            // opaque next value from the previous page
	Sort                 Sort              // SortRecent when zero
	ParentConversationID string            // "" = top level (parent IS NULL)
	Query                string            // BM25 match over conversation_window text
	States               []State           // empty = all
	Kinds                []string          // empty = all; a non-empty list excludes no-agent rows
	NameContains         string            // ILIKE on conversation name OR child name
	CwdContains          string            // ILIKE on conversation cwd OR child cwd
	Labels               map[string]string // child labels @> jsonb
	Since, Until         *time.Time        // bounds on updated_at

}

// Row is one row of List: the conversation, its
// linked child (when one exists) and the aggregates the page needs.
type Row struct {
	ID    string
	Name  string
	Model string
	Owner string // username, resolved through the users FK

	CreatedAt    time.Time
	LastActivity time.Time // conversation.updated_at
	ClosedAt     *time.Time

	Turns   int
	CostUSD float64

	ParentConversationID string // "" when the row is top level
	ChildCount           int    // members of the visible set whose parent is this row

	ChildID   string // "" when no child links to the conversation
	ChildName string
	Kind      string
	State     State
}

// ErrBadCursor is returned when f.Cursor cannot serve this request: it does not
// decode, or its sort or parent differs from the request's.
var ErrBadCursor = errors.New("convlist: cursor does not match this request")

// ErrRelevanceNeedsQuery is returned when SortRelevance is requested
// without a Query: there is nothing to score against.
var ErrRelevanceNeedsQuery = errors.New("convlist: relevance sort requires a query")

// ErrContentSearchUnavailable is returned when a Query is requested on a
// database whose conversation_window_bm25 index is missing (recall search is
// off there).
var ErrContentSearchUnavailable = errors.New("convlist: content search is unavailable on this database")

const (
	defaultListLimit = 50
	maxListLimit     = 500

	// bm25WindowIndex is the index name handed to to_bm25query. It must be a
	// literal: the function resolves the index at plan time.
	bm25WindowIndex = "conversations.conversation_window_bm25"
)

// normalizeListSort maps any Sort other than the named constants to
// SortRecent, so a stray value behaves like the zero value.
func normalizeListSort(s Sort) Sort {
	switch s {
	case SortCreated, SortRelevance:
		return s
	default:
		return SortRecent
	}
}

// strictUUID accepts the canonical hyphenated form in any case: the input is
// lowercased before comparing against the parsed rendering, so an
// upper-case-spelled uuid a human pastes is accepted, not silently treated as
// malformed. uuid.Parse also takes urn-prefixed, braced and hyphenless
// spellings that Postgres' ::uuid cast refuses, so a value admitted by the
// parser alone would reach SQL and fail with SQLSTATE 22P02 instead of the
// malformed answer; the comparison refuses those.
func strictUUID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id.String() == strings.ToLower(s)
}

// ilikePattern renders v as an ILIKE pattern matching v literally: the three
// pattern metacharacters are escaped, and every condition using the pattern
// writes ESCAPE '\' so the match does not depend on the server's escape
// default.
func ilikePattern(v string) string {
	var b strings.Builder
	b.WriteByte('%')
	for _, r := range v {
		switch r {
		case '\\', '%', '_':
			b.WriteByte('\\')
		}
		b.WriteRune(r)
	}
	b.WriteByte('%')
	return b.String()
}

// List lists one level of the conversation tree under scope.
// The visible set is the matched set (every eligible conversation satisfying
// f) plus every ancestor of a matched conversation, so a filter that hits a
// grandchild still lists the grandfather path down to it. Rows returned are
// the visible members whose parent is f.ParentConversationID ("", top level);
// f.Cursor continues after the previous page's last row. The returned next
// value is "" when the page is the last one.
//
// Turns and CostUSD are computed for the returned page only. ChildCount is the
// number of visible members whose parent is the row, the same set that an
// expansion with the same filter reads.
func (i *Store) List(ctx context.Context, scope insights.Scope, f Filter) ([]Row, string, error) {
	limit := f.Limit
	if limit <= 0 {
		limit = defaultListLimit
	} else if limit > maxListLimit {
		limit = maxListLimit
	}
	sort := normalizeListSort(f.Sort)
	if sort == SortRelevance && f.Query == "" {
		return nil, "", ErrRelevanceNeedsQuery
	}

	// A malformed parent matches nothing, the same answer an unknown
	// well-formed parent gives, so callers cannot distinguish the two the
	// same way Visible cannot. The check is strict: spellings uuid.Parse
	// tolerates but Postgres' ::uuid cast refuses must land here too, not in
	// a SQL error. A canonical uuid spelled in either case names one parent,
	// so the id is lower-cased once, here: the cursor carries that spelling
	// and the page clause binds it, and a continuation that passes the id
	// this listing reports (Postgres renders uuids in lower case) must be
	// accepted.
	parent := ""
	if f.ParentConversationID != "" {
		if !strictUUID(f.ParentConversationID) {
			return nil, "", nil
		}
		parent = strings.ToLower(f.ParentConversationID)
	}

	var cursor listCursorState
	if f.Cursor != "" {
		var err error
		cursor, err = decodeListCursor(f.Cursor, sort, parent)
		if err != nil {
			return nil, "", err
		}
	}

	haveQuery := f.Query != ""
	if haveQuery {
		ok, err := i.bm25WindowAvailable(ctx)
		if err != nil {
			return nil, "", err
		}
		if !ok {
			return nil, "", ErrContentSearchUnavailable
		}
	}

	unfiltered := f.unfiltered()
	var query string
	var args []any
	if unfiltered {
		query, args = unfilteredPageSQL(scope, sort, parent, cursor, limit)
	} else {
		var err error
		query, args, err = filteredPageSQL(scope, f, sort, parent, cursor, limit)
		if err != nil {
			return nil, "", err
		}
	}

	rows, err := i.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, "", fmt.Errorf("list conversations: %w", err)
	}
	defer rows.Close()

	out := make([]Row, 0, limit)
	// scores rides alongside out: the relevance cursor
	// needs the last returned row's score, which the listing does not carry.
	scores := make([]float64, 0, limit)
	for rows.Next() {
		var l Row
		var state string
		dest := []any{
			&l.ID, &l.Name, &l.Model, &l.Owner,
			&l.CreatedAt, &l.LastActivity, &l.ClosedAt,
			&l.ParentConversationID,
			&l.ChildID, &l.ChildName, &l.Kind,
			&state,
		}
		if !unfiltered {
			dest = append(dest, &l.ChildCount)
		}
		var score float64
		if sort == SortRelevance {
			dest = append(dest, &score)
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, "", fmt.Errorf("scan conversation listing: %w", err)
		}
		l.State = State(state)
		out = append(out, l)
		scores = append(scores, score)
	}
	if err := rows.Err(); err != nil {
		return nil, "", fmt.Errorf("list conversations: %w", err)
	}

	next := ""
	if len(out) > limit {
		out = out[:limit]
		scores = scores[:limit]
		last := out[len(out)-1]
		var at *time.Time
		var sc *float64
		switch sort {
		case SortCreated:
			// The keyset compares the sort column: created_at here,
			// updated_at for the recent sort.
			at = &last.CreatedAt
		case SortRelevance:
			sc = &scores[len(out)-1]
		default:
			at = &last.LastActivity
		}
		next = encodeListCursor(sort, parent, last.ID, at, sc)
	}
	if err := i.fillAggregates(ctx, scope, out, unfiltered); err != nil {
		return nil, "", err
	}
	return out, next, nil
}

// bm25WindowAvailable reports whether the BM25 index over conversation windows
// exists on this database. Recall search installs it with the pg_textsearch
// extension; an install without it cannot answer a Query.
func (i *Store) bm25WindowAvailable(ctx context.Context) (bool, error) {
	var ok bool
	err := i.pool.QueryRow(ctx,
		"SELECT to_regclass('"+bm25WindowIndex+"') IS NOT NULL").Scan(&ok)
	if err != nil {
		return false, fmt.Errorf("probe %s: %w", bm25WindowIndex, err)
	}
	return ok, nil
}

// Visible reports whether conversationID is inside scope. Unknown and
// malformed ids answer identically: (false, nil).
func (i *Store) Visible(ctx context.Context, scope insights.Scope, conversationID string) (bool, error) {
	if !strictUUID(conversationID) {
		return false, nil
	}
	var a argList
	query := `SELECT EXISTS (
	    SELECT 1 FROM conversations.conversation c
	    WHERE c.id = ` + a.next(conversationID) + `::uuid
	      AND ` + scope.Where(&a.args, "c.owner_user_id", "c.id", "c.external_ref") + `)`
	var ok bool
	if err := i.pool.QueryRow(ctx, query, a.args...).Scan(&ok); err != nil {
		return false, fmt.Errorf("visible conversation: %w", err)
	}
	return ok, nil
}

func (f Filter) unfiltered() bool {
	return f.Query == "" && len(f.States) == 0 && len(f.Kinds) == 0 &&
		f.NameContains == "" && f.CwdContains == "" && len(f.Labels) == 0 &&
		f.Since == nil && f.Until == nil
}

func (i *Store) fillAggregates(ctx context.Context, scope insights.Scope, page []Row, unfiltered bool) error {
	var usage Usage
	if i.usage != nil {
		usage = i.usage()
	}
	if len(page) == 0 {
		return nil
	}
	ids := make([]string, 0, len(page))
	for _, row := range page {
		ids = append(ids, row.ID)
	}
	if unfiltered {
		query, args := childCountsSQL(scope, ids)
		counts, err := i.counts(ctx, query, args...)
		if err != nil {
			return fmt.Errorf("list conversations: child counts: %w", err)
		}
		for n := range page {
			page[n].ChildCount = counts[page[n].ID]
		}
	}
	turns, err := i.counts(ctx, turnCountsSQL, ids)
	if err != nil {
		return fmt.Errorf("list conversations: turn counts: %w", err)
	}
	for n := range page {
		page[n].Turns = turns[page[n].ID]
	}
	if usage == nil {
		return nil
	}
	rows, err := usage.UsageByConversation(ctx, insights.SubtreeSelector{ConversationIDs: ids})
	if err != nil {
		return fmt.Errorf("list conversations: usage: %w", err)
	}
	byID := make(map[string][]insights.ConversationUsage, len(page))
	for _, row := range rows {
		byID[row.ConversationID] = append(byID[row.ConversationID], row)
	}
	for n := range page {
		page[n].CostUSD, _ = usage.PriceUsage(byID[page[n].ID])
	}
	return nil
}

func (i *Store) counts(ctx context.Context, query string, args ...any) (map[string]int, error) {
	rows, err := i.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	counts := make(map[string]int)
	for rows.Next() {
		var id string
		var n int
		if err := rows.Scan(&id, &n); err != nil {
			return nil, err
		}
		counts[id] = n
	}
	return counts, rows.Err()
}
