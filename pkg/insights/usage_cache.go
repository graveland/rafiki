// SPDX-License-Identifier: Apache-2.0

package insights

import (
	"context"
	"errors"
	"maps"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// usageCacheTTL bounds how long a cached total is trusted after the snapshot
// it was read from. Bracketing cannot see two kinds of write: a statement the
// server commits after its client gave up (a cancelled or timed-out Exec
// returns, the bracket closes, and the commit lands later), and a writer
// outside this daemon. Without an expiry either one would leave a total, and
// the budget it feeds, wrong for the life of the daemon.
const usageCacheTTL = 5 * time.Minute

const usageMembersByIDSQL = `SELECT c.id::text, coalesce(c.external_ref,'') FROM conversations.conversation c WHERE c.id = ANY($1::uuid[])`

// usageMembersByRefSQL makes one index probe per arm and per prefix range: an
// OR across them scans the table. UNION removes the rows more than one arm
// matches.
const usageMembersByRefSQL = usageMembersByIDSQL + `
 UNION SELECT c.id::text, c.external_ref FROM conversations.conversation c WHERE c.external_ref = ANY($2::text[])
 UNION SELECT c.id::text, c.external_ref FROM unnest($3::text[], $4::text[]) AS p(lo, hi)
   CROSS JOIN LATERAL (SELECT id, external_ref FROM conversations.conversation
                        WHERE external_ref COLLATE "C" >= p.lo AND external_ref COLLATE "C" < p.hi) c`

// UsageCache stores unpriced per-conversation totals. It belongs to one daemon;
// writes bracketed through BeginWrite invalidate at once, and anything else is
// visible after at most usageCacheTTL. Membership (including new branches) and
// external refs are always read live.
type UsageCache struct {
	mu     sync.Mutex
	rows   map[string]usageEntry
	active map[string]int
	reads  map[*usageRead]struct{}
	ttl    time.Duration
	now    func() time.Time
}

// usageEntry is one conversation's rows and the time the read that produced
// them started. Stamping at read start, not at publish, means the expiry
// measures from no later than the snapshot.
type usageEntry struct {
	rows []ConversationUsage
	at   time.Time
}

func NewUsageCache() *UsageCache {
	return &UsageCache{
		rows:   make(map[string]usageEntry),
		active: make(map[string]int),
		reads:  make(map[*usageRead]struct{}),
		ttl:    usageCacheTTL,
		now:    time.Now,
	}
}
func (i *Insights) WithUsageCache(c *UsageCache) *Insights { i.usage = c; return i }

// BeginWrite fences a mutation from before its first SQL through its commit or
// rollback. A missing/unusable conversation ID conservatively fences all rows.
func (c *UsageCache) BeginWrite(id string) func() {
	if u, err := uuid.Parse(id); err == nil {
		id = u.String()
	} else {
		id = ""
	}
	c.mu.Lock()
	if id == "" {
		clear(c.rows)
	} else {
		delete(c.rows, id)
	}
	c.active[id]++
	for r := range c.reads {
		r.dirty[id] = 1
	}
	c.mu.Unlock()
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.active[id]--
		if c.active[id] == 0 {
			delete(c.active, id)
		}
	}
}

// A read overlapping a writer can still use its database snapshot, but must
// neither trust nor publish cached totals for that key. An unrelated write
// doesn't invalidate a large batch. No lock spans SQL or a network call.
type usageRead struct {
	dirty map[string]int
	at    time.Time
}

func (c *UsageCache) beginRead() *usageRead {
	c.mu.Lock()
	defer c.mu.Unlock()
	r := &usageRead{dirty: maps.Clone(c.active), at: c.now()}
	c.reads[r] = struct{}{}
	return r
}
func (c *UsageCache) endRead(r *usageRead) { c.mu.Lock(); defer c.mu.Unlock(); delete(c.reads, r) }

type usageMember struct{ id, ref string }

func (c *UsageCache) split(r *usageRead, members []usageMember) (out []ConversationUsage, misses []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, m := range members {
		e, ok := c.rows[m.id]
		if !ok || r.at.Sub(e.at) >= c.ttl || r.dirty[""] != 0 || r.dirty[m.id] != 0 {
			misses = append(misses, m.id)
			continue
		}
		for _, row := range e.rows {
			row.ExternalRef = m.ref
			out = append(out, row)
		}
	}
	return
}
func (c *UsageCache) publish(r *usageRead, misses []string, fresh map[string][]ConversationUsage) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if r.dirty[""] != 0 {
		return
	}
	for _, id := range misses {
		if r.dirty[id] != 0 {
			continue
		}
		if _, ok := c.rows[id]; !ok && len(c.rows) >= 16384 {
			for k := range c.rows {
				delete(c.rows, k)
				break
			}
		}
		c.rows[id] = usageEntry{rows: fresh[id], at: r.at}
	}
}

func (i *Insights) cachedUsage(ctx context.Context, sel SubtreeSelector) (_ []ConversationUsage, err error) {
	c := i.usage
	r := c.beginRead()
	defer c.endRead(r)
	// Both queries must see the same snapshot. Otherwise a conversation could
	// change owners/refs between selection and aggregation. Start tracking writes
	// before acquiring that snapshot, including writers already in flight.
	tx, err := i.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	// Rollback after a successful Commit is ErrTxClosed. Any other rollback
	// failure is reported unless an earlier error already explains the read.
	defer func() {
		if rbErr := tx.Rollback(ctx); rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) && err == nil {
			err = rbErr
		}
	}()
	query := usageMembersByIDSQL
	args := []any{uuidsOnly(sel.ConversationIDs)}
	if len(sel.ExternalRefs) > 0 || len(sel.ExternalRefPrefixes) > 0 {
		lo, hi := prefixRanges(sel.ExternalRefPrefixes)
		query = usageMembersByRefSQL
		args = append(args, sel.ExternalRefs, lo, hi)
	}
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	var members []usageMember
	refs := make(map[string]string)
	for rows.Next() {
		var m usageMember
		if err := rows.Scan(&m.id, &m.ref); err != nil {
			rows.Close()
			return nil, err
		}
		members = append(members, m)
		refs[m.id] = m.ref
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out, miss := c.split(r, members)
	fresh := make(map[string][]ConversationUsage)
	if len(miss) > 0 {
		rows, err = tx.Query(ctx, `SELECT id_value.id::text,u.* FROM unnest($1::uuid[]) AS id_value(id) CROSS JOIN LATERAL (
 SELECT coalesce(model,''), `+tokenSums+` FROM conversations.conversation_turn WHERE conversation_id=id_value.id GROUP BY model
 ) u`, miss)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var v ConversationUsage
			if err := rows.Scan(&v.ConversationID, &v.Model, &v.In, &v.Out, &v.CacheRead, &v.CacheWrite, &v.CacheWrite1h); err != nil {
				rows.Close()
				return nil, err
			}
			v.ExternalRef = refs[v.ConversationID]
			out = append(out, v)
			fresh[v.ConversationID] = append(fresh[v.ConversationID], v)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	c.publish(r, miss, fresh)
	return out, nil
}

// prefixRanges turns each prefix into the half-open byte-order range [lo, hi)
// of the strings that start with it. UTF-8 byte order is codepoint order, so hi
// is the prefix with its last codepoint incremented. A prefix with no codepoint
// left to increment (the empty one) is bounded by the two highest codepoints.
func prefixRanges(prefixes []string) (lo, hi []string) {
	for _, p := range prefixes {
		r := []rune(p)
		for len(r) > 0 && r[len(r)-1] == utf8.MaxRune {
			r = r[:len(r)-1]
		}
		upper := string([]rune{utf8.MaxRune, utf8.MaxRune})
		if len(r) > 0 {
			r[len(r)-1]++
			if r[len(r)-1] == 0xD800 { // surrogates are not encodable
				r[len(r)-1] = 0xE000
			}
			upper = string(r)
		}
		lo = append(lo, p)
		hi = append(hi, upper)
	}
	return lo, hi
}
