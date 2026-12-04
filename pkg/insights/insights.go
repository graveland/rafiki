// SPDX-License-Identifier: Apache-2.0

// Package insights reads the captured conversations schema (conversation,
// conversation_turn, conversation_message) for analysis surfaces: search,
// transcript export, and aggregate stats.
// It is read-only — nothing here writes to the store.
package insights

import (
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/routing"
)

// ErrNotFound is returned when a requested conversation does not exist. Callers
// (e.g. the gRPC handler) match it with errors.Is to map to a NotFound status.
var ErrNotFound = errors.New("insights: conversation not found")

// isChildID reports whether id has the shape of a child id rather than a
// conversation uuid.
func isChildID(id string) bool { return strings.HasPrefix(id, "c_") }

// checkConversationID refuses an id that cannot name a conversation before it
// reaches a ::uuid cast, which would otherwise fail as a Postgres syntax error
// and surface as an internal error. A child id (c_…) is the usual mistake,
// since the two sit side by side in every listing, so the error names it;
// Export is the one verb that resolves it instead.
func checkConversationID(conversationID string) error {
	if _, err := uuid.Parse(conversationID); err == nil {
		return nil
	}
	if isChildID(conversationID) {
		return fmt.Errorf("conversation %q: that is a child id, not a conversation id: %w", conversationID, ErrNotFound)
	}
	return fmt.Errorf("conversation %q: not a conversation id (conversation ids are UUIDs): %w", conversationID, ErrNotFound)
}

// Pricer resolves a model id to its per-token list price. It is injected (the
// server passes ModelCatalog.Pricing) so insights carries no catalog/network
// concern. ok=false leaves the model unpriced.
type Pricer func(model string) (routing.ModelPricing, bool)

// Insights answers analysis queries over the conversations schema.
type Insights struct {
	pool   *pgxpool.Pool
	pricer Pricer
	usage  *UsageCache
}

// New returns an Insights backed by pool. It is unpriced until WithPricer is set.
func New(pool *pgxpool.Pool) *Insights { return &Insights{pool: pool} }

// WithPricer sets the price resolver used to fill CostRow.CostUSD and returns
// the receiver for chaining. Safe to call with nil (leaves cost unpriced).
func (i *Insights) WithPricer(p Pricer) *Insights {
	i.pricer = p
	return i
}

// Path selects a capture path in filters. It maps to the immutable driven_by
// column: the proxy (client-driven) path vs. the in-process (server-driven) one.
type Path string

const (
	PathAny    Path = ""       // no path filter
	PathProxy  Path = "proxy"  // driven_by = 'client'
	PathDirect Path = "direct" // driven_by = 'server'
)

// validate rejects a non-empty Path that is neither proxy nor direct, so a
// typo'd filter errors loudly instead of silently returning unfiltered results.
func (p Path) validate() error {
	switch p {
	case PathAny, PathProxy, PathDirect:
		return nil
	default:
		return fmt.Errorf("invalid path %q: use %q or %q", string(p), PathProxy, PathDirect)
	}
}

// drivenBy maps a Path filter to the driven_by column value, or "" for no filter.
func (p Path) drivenBy() string {
	switch p {
	case PathProxy:
		return "client"
	case PathDirect:
		return "server"
	default:
		return ""
	}
}

// argList accumulates positional query arguments and hands back the $N
// placeholder for each, so a dynamic WHERE stays parameterized.
type argList struct{ args []any }

func (a *argList) next(v any) string {
	a.args = append(a.args, v)
	return fmt.Sprintf("$%d", len(a.args))
}
