// SPDX-License-Identifier: Apache-2.0

// Package pins defines durable launch pins and their prompt rendering.
package pins

import (
	"context"
	"errors"
	"time"
)

type Source string

const (
	SourceOperator Source = "operator"
	SourceAgent    Source = "agent"
)

type Kind string

const (
	KindText   Kind = "text"
	KindMemory Kind = "memory"
)

const (
	MaxPins          = 32
	MaxRenderedBytes = 32 * 1024
)

var ErrNotFound = errors.New("pins: no such pin")

type Pin struct {
	ID, ChildID, OwnerUserID string
	Source                   Source
	Kind                     Kind
	Body, Path, Why          string
	CreatedAt                time.Time
}

// Store persists pending pins. Callers authorize access and enforce admission
// limits and secret checks before storage; memory bodies are never persisted here.
type Store interface {
	Add(ctx context.Context, p Pin) (Pin, error)
	Delete(ctx context.Context, childID, id string) error
	List(ctx context.Context, childID string) ([]Pin, error)
	CopyTo(ctx context.Context, fromChildID, toChildID, owner string) (int, error)
}
