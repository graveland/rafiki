// Package memwatch defines persistent child subscriptions to memory changes.
package memwatch

import (
	"context"
	"time"
)

type Watch struct {
	ID, OwnerUserID, ChildID, Prefix string
	CreatedAt                        time.Time
}

type Store interface {
	Add(ctx context.Context, ownerUserID, childID, prefix string) (Watch, error)
	Remove(ctx context.Context, childID, prefix string) error
	List(ctx context.Context, childID string) ([]Watch, error)
	Match(ctx context.Context, ownerUserID, path string) ([]string, error)
	CloseForChild(ctx context.Context, childID string) error
}
