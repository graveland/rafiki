// SPDX-License-Identifier: Apache-2.0

package recall

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"path"
	"strings"
	"time"
)

// ActorKind describes verified ingress, not the legacy Writer attribution.
type ActorKind string

const (
	ActorInvalid       ActorKind = ""
	ActorHuman         ActorKind = "human"
	ActorTopLevelAgent ActorKind = "top_level_agent"
	ActorChildAgent    ActorKind = "child_agent"
	ActorSystem        ActorKind = "system"
)

// Actor is minted by trusted server code only. An owner is a durable user ID,
// not a username or an admin scope. Optional attribution must be verified.
type Actor struct {
	Kind           ActorKind
	OwnerUserID    string
	ChildID        string
	ConversationID string
}

func (a Actor) NamedHuman() bool { return a.Kind == ActorHuman && a.OwnerUserID != "" }

type actorContextKey struct{}

// WithActor binds an already verified server actor. Never use request fields.
func WithActor(ctx context.Context, actor Actor) context.Context {
	return context.WithValue(ctx, actorContextKey{}, actor)
}

// ActorFromContext returns the invalid zero value when no server binding exists.
func ActorFromContext(ctx context.Context) Actor {
	actor, _ := ctx.Value(actorContextKey{}).(Actor)
	return actor
}

type KeyClass uint8

const (
	KeyOrdinary KeyClass = iota
	KeyInstruction
	KeyAnchor
	KeyReserved
)

// ClassifyKey classifies a syntactically valid path. Instruction keys are strict
// descendants of user.auto-load or projects.<slug>.auto-load.
func ClassifyKey(path string) KeyClass {
	labels := strings.Split(path, ".")
	switch {
	case labels[0] == "shared":
		return KeyReserved
	case isMemoryNamespace(labels):
		return KeyReserved
	case len(labels) >= 3 && labels[0] == "user" && labels[1] == "auto-load":
		return KeyInstruction
	case len(labels) >= 4 && labels[0] == "projects" && labels[2] == "auto-load":
		return KeyInstruction
	case len(labels) == 3 && labels[0] == "projects" && labels[2] == "identity":
		return KeyAnchor
	default:
		return KeyOrdinary
	}
}

var (
	ErrPendingLocked          = errors.New("Not saved: an earlier change to this entry is still waiting for the user's approval.") //nolint:staticcheck // The user-facing refusal is a verbatim protocol contract.
	ErrStaleReview            = errors.New("memory review is stale; refresh before deciding again")
	ErrDeleteCountOutOfRange  = errors.New("memory delete count is outside the supported range")
	ErrLifecycleConflict      = errors.New("memory lifecycle conflict")
	ErrInvalidReviewProof     = errors.New("review needs an ID, positive generation and two lowercase SHA-256 digests")
	ErrInvalidProjectIdentity = errors.New("invalid project identity mapping")
)

// ReviewDisposition is separate from the live Memory returned in a receipt.
// Zero is no review; neither value can carry proposed text.
type ReviewDisposition uint8

const (
	ReviewNone ReviewDisposition = iota
	ReviewPending
)

const PendingReviewReminder = "Saved. This entry takes effect only after the user approves it; tell the user."

// ReviewProof binds a decision to both displayed bodies and the current proposal.
type ReviewProof struct {
	ID                     string
	ExpectReviewGeneration int64
	ExpectPendingSHA256    string
	ExpectLiveSHA256       string
}

func (p ReviewProof) Validate() error {
	if p.ID == "" || p.ExpectReviewGeneration <= 0 || !validMemoryDigest(p.ExpectPendingSHA256) || !validMemoryDigest(p.ExpectLiveSHA256) {
		return ErrInvalidReviewProof
	}
	return nil
}

func validMemoryDigest(s string) bool {
	return len(s) == sha256.Size*2 && strings.IndexFunc(s, func(r rune) bool {
		return (r < '0' || r > '9') && (r < 'a' || r > 'f')
	}) == -1
}

// MemorySHA256 hashes exact bytes, without normalization.
func MemorySHA256(body string) string {
	sum := sha256.Sum256([]byte(body))
	return hex.EncodeToString(sum[:])
}

const MaxMemoryLifecyclePage = 50

type LifecyclePage struct {
	Limit     int
	PageToken string
}

type PendingMemory struct {
	ID string
	MemoryKey
	LiveBody, PendingBody string
	ReviewGeneration      int64
	Proposer              Actor
	PendingAt             time.Time
}

type PendingMemoryPage struct {
	Pending       []PendingMemory
	NextPageToken string
}

type ReviewResult struct {
	Path    string  // of the memory that was decided on
	Memory  *Memory // nil when tombstoned
	BatchID string
}

type ProjectIdentity struct {
	Slug          string
	Dirs, Remotes []string
}

// NormalizeProjectIdentity validates and normalizes replacement mapping fields;
// both slices are non-nil even when empty. Uniqueness against other anchors
// belongs to the store's owner-locked transaction. Dots in a bare canonical
// key are literal repository path characters, not inferable host boundaries.
// Use a URL or SCP-style remote when including a host.
func NormalizeProjectIdentity(identity ProjectIdentity) (ProjectIdentity, error) {
	if ValidSlug(identity.Slug) != nil || len(identity.Dirs) > 128 || len(identity.Remotes) > 128 {
		return ProjectIdentity{}, ErrInvalidProjectIdentity
	}
	out := ProjectIdentity{Slug: identity.Slug, Dirs: []string{}, Remotes: []string{}}
	seen := make(map[string]bool)
	for _, dir := range identity.Dirs {
		machine, absolute, ok := strings.Cut(dir, ":")
		if !ok || machine == "" || strings.ContainsAny(machine, "/*\\ \t\r\n") && machine != "*" ||
			!path.IsAbs(absolute) || strings.ContainsAny(absolute, "\x00\r\n") || len(dir) > 4096 {
			return ProjectIdentity{}, ErrInvalidProjectIdentity
		}
		key := machine + ":" + path.Clean(absolute)
		if !seen[key] {
			out.Dirs = append(out.Dirs, key)
			seen[key] = true
		}
	}
	clear(seen)
	for _, raw := range identity.Remotes {
		if len(raw) > 4096 || strings.ContainsAny(raw, "\\\x00 \t\r\n") {
			return ProjectIdentity{}, ErrInvalidProjectIdentity
		}
		remote := raw
		if strings.ContainsRune(raw, ':') {
			// Local drive paths and file: URLs can look like SCP syntax.
			// Refuse these ambiguous spellings instead of keeping a false key.
			if strings.IndexByte(raw, ':') == 1 || strings.HasPrefix(strings.ToLower(raw), "file:") {
				return ProjectIdentity{}, ErrInvalidProjectIdentity
			}
			parts, ok := CanonicalRemoteKey(raw)
			if !ok {
				return ProjectIdentity{}, ErrInvalidProjectIdentity
			}
			remote = strings.Join(parts, "/")
		}
		if remote != strings.ToLower(remote) || strings.ContainsAny(remote, ":@?#") || strings.HasSuffix(remote, ".git") {
			return ProjectIdentity{}, ErrInvalidProjectIdentity
		}
		for part := range strings.SplitSeq(remote, "/") {
			if part == "" || part == "." || part == ".." {
				return ProjectIdentity{}, ErrInvalidProjectIdentity
			}
		}
		if !seen[remote] {
			out.Remotes = append(out.Remotes, remote)
			seen[remote] = true
		}
	}
	return out, nil
}

type MemoryTrashQuery struct {
	LifecyclePage
	BatchID string
}

type MemoryTrashEntry struct {
	ID string
	MemoryKey
	BatchID       string
	DeletedAt     time.Time
	DeletedBy     Actor
	MoveTombstone bool
}

type MemoryTrashPage struct {
	Entries       []MemoryTrashEntry
	NextPageToken string
}

type RestoreMemorySpec struct {
	ID, BatchID string
	SelectedIDs []string
	RestoreAs   *MemoryKey // Full memory key; single selected item only.
}

type MoveMemoryTreeSpec struct {
	Source, Destination, InverseBatchID string
	ExpectCount                         *int64
	LiftCaps                            bool
}

type MemoryConflictKind uint8

const (
	ConflictUnspecified MemoryConflictKind = iota
	ConflictOccupied
	ConflictPending
	ConflictDiverged
	ConflictIneligible
	ConflictCap
)

type MemoryConflict struct {
	Kind MemoryConflictKind
	ID   string
	MemoryKey
}

// LifecycleResult represents an atomic outcome: conflicts or an ActualCount
// mismatch carry no writes. Counts describe committed changes only.
type LifecycleResult struct {
	BatchID         string
	Memories, Tasks int64
	ActualCount     *int64
	Conflicts       []MemoryConflict
	Warnings        []string // Post-commit advisory; never a hard refusal.
	EffectiveSource string   `json:"-"` // Committed move source, including for inverse; not on the wire.
}
