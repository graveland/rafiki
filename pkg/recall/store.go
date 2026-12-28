package recall

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// DeleteTreeResult reports either the deletion or the live count on mismatch.
type DeleteTreeResult struct {
	Deleted     int32
	ActualCount *int64 // Non-nil on mismatch, including zero.
}

// MemoryTreeDeleteObserver is the optional internal capability for observing
// actual deleted members. Keys describe only committed tombstones; they are not
// part of the public mutation receipt.
type MemoryTreeDeleteObserver interface {
	DeleteMemoryTreeWithKeys(ctx context.Context, owner, path string, expectCount *int32) (DeleteTreeResult, []MemoryKey, error)
}

// ErrMemoryWriteTimeout is a known-aborted guarded write that hit a database
// wait limit. It is safe to report without database details; do not auto-retry.
var ErrMemoryWriteTimeout = errors.New("guarded memory write timed out; retry explicitly")

var ErrExpectedCount = errors.New("expect_count is required and must be nonnegative")

// Message is one captured conversation message, as stored for recall.
type Message struct {
	ConversationID string
	Ordinal        int
	Role           string          // "user" | "assistant"
	Kind           string          // "" | "compaction_summary" | "compaction_tail" | "clear"
	Content        json.RawMessage // Anthropic content blocks array (or a JSON string)
	CreatedAt      time.Time
}

// ConversationMeta describes a captured conversation for search hits, the
// embed header and the indexer.
type ConversationMeta struct {
	ID          string
	OwnerUserID string
	Name        string
	Repo        string // basename(repo_root), "" if none
	Kind        string // driven_by-derived label: "fundi" when origin_entrypoint="agent", "claude" otherwise
	// KeyName is the conversation's named provider key for the provider the
	// caller asked about: a stored name, "central" for a central-only row, or
	// "" meaning the owner's default key, then central.
	KeyName string
	// ProviderKeys is the conversation's authoritative provider-key map (its
	// own, else its linked child row's). CentralOnly records that the row
	// resolves to central for every provider regardless of the owner's
	// defaults.
	ProviderKeys map[string]string
	CentralOnly  bool
	CreatedAt    time.Time
	LastAt       time.Time
	MaxOrdinal   int
	Stopped      bool
}

// Window is one indexed slice of a conversation: at most WindowTargetChars of
// extracted message text, sealed once later windows exist.
type Window struct {
	ID               string
	ConversationID   string
	OwnerUserID      string
	Seq              int
	OrdinalFrom      int
	OrdinalTo        int
	Text             string
	Sealed           bool
	ExtractorVersion int
}

// Summary is one LLM-written summary of a conversation segment or whole.
type Summary struct {
	ID             string
	ConversationID string
	OwnerUserID    string
	Level          string // "segment" | "conversation"
	Seq            int
	OrdinalFrom    int
	OrdinalTo      int
	Title          string
	Summary        string
	PromptVersion  int
	Model          string
	InputTokens    int64
	OutputTokens   int64
	CostUSD        float64 // this call's cost; UpsertSummary adds it to total_cost_usd
	TotalCostUSD   float64 // read-only, as stored
	CreatedAt      time.Time
}

// MemoryBodyMaxBytes is the hard cap on one memory's body.
const MemoryBodyMaxBytes = 16384

var (
	ErrBodyTooLarge     = errors.New("recall: memory body too large")
	ErrSourceMismatch   = errors.New("recall: memory source changed")
	ErrSourceID         = errors.New("recall: expect_source_id must be a UUID")
	ErrTreePage         = errors.New("recall: invalid memory tree page")
	ErrPathsPageTimeout = errors.New("memory path page timed out")
	ErrMemoryID         = errors.New("recall: expect_memory_id must be a UUID")
	ErrMemoryIDMismatch = errors.New("recall: memory incarnation changed")
	ErrVersionMismatch  = errors.New("recall: memory version mismatch")
	ErrExists           = errors.New("recall: memory already exists")
	ErrEditEmptyMatch   = errors.New("recall: old_string must not be empty")
	ErrEditNoMatch      = errors.New("recall: old_string not found in memory body")
	ErrEditAmbiguous    = errors.New("recall: old_string matches more than once")
	ErrEditNoop         = errors.New("recall: old_string and new_string are identical")
)

// Writer identifies who changed a memory. Both fields are empty for a user
// writing over the CLI or Control plane.
type Writer struct {
	ChildID        string
	ConversationID string
}

// PutOpts controls a whole-body write.
type PutOpts struct {
	// ExpectVersion nil: no version check. Pointer to 0: the memory must
	// not exist (ErrExists otherwise). Pointer to n > 0: the live row must be
	// at version n (ErrVersionMismatch otherwise, also when no live row).
	ExpectVersion *int64
	// ExpectMemoryID requires the locked live row to have this UUID.
	ExpectMemoryID *string
	Writer         Writer
}

// TreeOpts controls a subtree listing. OmitBody replaces Body with its first
// line (at most 120 runes); Size is always the full body's byte length.
type TreeOpts struct {
	LegacyUnpaged   bool // Preserve full responses for Control requests without paging or filters.
	Depth           int
	OmitBody        bool
	Limit           int
	PageToken       string
	ExpiredOnly     bool
	UnverifiedSince *time.Time
	UnreadSince     *time.Time
	MetaJSON        string `json:",omitempty"` // JSON object containment; empty means no filter.
}

// HasFilters reports whether the read applies a metadata or time predicate.
func (o TreeOpts) HasFilters() bool {
	return o.ExpiredOnly || o.UnverifiedSince != nil || o.UnreadSince != nil || o.MetaJSON != ""
}

const TreePageLimit = 200

type TreePage struct {
	Rows          []Memory
	NextPageToken string
}

// MemoryPathsLimitError reports that the complete node listing does not fit
// within the row and byte limits of a single page.
type MemoryPathsLimitError struct {
	MaxNodes int
	MaxBytes int
}

func (e *MemoryPathsLimitError) Error() string {
	return fmt.Sprintf("memory paths exceed the unpaged limit of %d nodes and %d bytes; narrow the prefix, lower depth, or use the paged listing", e.MaxNodes, e.MaxBytes)
}

func (e *MemoryPathsLimitError) Unwrap() error { return ErrTreePage }

// PathsOpts controls a path index listing. The zero value requests an unpaged listing.
type PathsOpts struct {
	Depth     int
	Children  bool
	Limit     int
	PageToken string
}

func (o PathsOpts) Paged() bool {
	return o.Children || o.Limit != 0 || o.PageToken != ""
}

type PathsPage struct {
	Paths         []PathCount
	NextPageToken string
}

// PathCount describes one path node. Counts and UpdatedAt cover the node and its descendants.
type PathCount struct {
	Path      string
	Memory    bool // A live memory's key is exactly this node.
	Memories  int
	Tasks     int
	UpdatedAt time.Time
}

// MemoryKey identifies a memory within one owner's tree.
type MemoryKey struct{ Path string }

// Memory is one curated memory document.
type Memory struct {
	ReviewDisposition       ReviewDisposition `json:"-"` // Proposal receipt only, never persisted or returned by reads.
	Truncated               bool              // A paged tree row reduced to fit the page budget.
	ID                      string
	OwnerUserID             string
	Path                    string
	Body                    string
	Meta                    json.RawMessage // "{}" when absent
	CreatedAt               time.Time
	UpdatedAt               time.Time
	Version                 int64
	VerifiedAt              *time.Time
	ValidUntil              *time.Time
	ReadAt                  *time.Time
	UpdatedByChildID        string
	UpdatedByConversationID string
	Size                    int
	Unchanged               bool // Write result: only verification changed.
}

// EmbedItem is one row awaiting an embedding vector. OwnerUserID is the row's
// owner ("" for unattributed rows) and KeyName is the conversation's named key
// ("" means the owner's default key, then central; memories have no
// conversation, so their KeyName is always "").
type EmbedItem struct {
	Source      Source
	ID          string
	Text        string // header + text, ready to embed
	OwnerUserID string
	KeyName     string
}

// ExtractCursor is one indexer candidate: the conversation plus its current
// windowing tail (nil before the first window exists).
type ExtractCursor struct {
	Conversation ConversationMeta
	Tail         *Window // nil when the conversation has no windows yet
}

// EligibleOpts selects summary candidates. Provider is the summary model's
// provider name; empty means no provider is involved and the pending query
// applies no key or background-spend filter.
type EligibleOpts struct {
	PromptVersion int
	Model         string
	Provider      string
	Limit         int
}

// Status reports recall index state for tooling.
type Status struct {
	Conversations     int64
	Windows           int64
	WindowsUnembedded int64
	Summaries         int64
	SummariesPending  int64
	Memories          int64
	SummaryCostUSD    float64
	BackfillSince     *time.Time
	BackfillBudgetUSD float64
	BackfillSpentUSD  float64
	EmbeddingModel    string
}

// Store is the recall persistence boundary: memories, per-source search lists,
// context expansion, the background indexer's working set, summaries, and
// shared state. Implementations enforce Scope/owner checks before any SQL.
type Store interface {
	// memories (owner-scoped; tombstones never returned)
	PutMemory(ctx context.Context, ownerUserID string, m Memory, o PutOpts) (Memory, error)
	GetMemory(ctx context.Context, ownerUserID, path string) (Memory, error)
	InspectMemory(ctx context.Context, ownerUserID, path string) (Memory, error)
	MemoryTree(ctx context.Context, ownerUserID, path string, o TreeOpts) (TreePage, error)
	MemoryTreeOutline(ctx context.Context, ownerUserID, path string, depth int) ([]Memory, int, error)
	DeleteMemory(ctx context.Context, ownerUserID, path string) error
	EditMemory(ctx context.Context, ownerUserID, path, oldString, newString string, w Writer) (Memory, error)
	AppendMemory(ctx context.Context, ownerUserID, path, text string, w Writer) (Memory, error)
	VerifyMemory(ctx context.Context, ownerUserID, path string) (Memory, error)
	MemoryPaths(ctx context.Context, ownerUserID, prefix string, depth int) ([]PathCount, error)
	MemoryPathsPage(ctx context.Context, ownerUserID, prefix string, opts PathsOpts) (PathsPage, error)
	MoveMemory(ctx context.Context, ownerUserID, fromPath, toPath string, w Writer, expectSourceID *string) (Memory, error)
	CopyMemory(ctx context.Context, ownerUserID, fromPath, toPath string, w Writer) (Memory, error)
	DeleteMemoryTree(ctx context.Context, ownerUserID, path string, expectCount *int32) (DeleteTreeResult, error)
	DeleteMemoriesByID(ctx context.Context, ownerUserID string, ids []string) ([]MemoryKey, error)

	// search: one ranked list per source; fusion happens in recall.Search
	SearchBM25(ctx context.Context, q SearchQuery, src Source) ([]Hit, error)
	SearchVector(ctx context.Context, q SearchQuery, src Source, model string, vec []float32) ([]Hit, error)
	// SearchPaths returns the memories whose path contains every word of q.Text.
	SearchPaths(ctx context.Context, q SearchQuery) ([]Hit, error)

	// context expansion
	Conversation(ctx context.Context, scope Scope, conversationID string) (ConversationMeta, error)
	Messages(ctx context.Context, scope Scope, conversationID string, fromOrdinal, toOrdinal int) ([]Message, error)
	Window(ctx context.Context, scope Scope, id string) (Window, error)
	Summary(ctx context.Context, scope Scope, id string) (Summary, error)
	MemoryByID(ctx context.Context, ownerUserID, id string) (Memory, error)
	InspectMemoryByID(ctx context.Context, ownerUserID, id string) (Memory, error)

	// indexer (daemon trust level; no Scope)
	ExtractCursors(ctx context.Context, excluded []string, limit int) ([]ExtractCursor, error)
	// ExtractCursorsFor is ExtractCursors for the named conversations only.
	ExtractCursorsFor(ctx context.Context, excluded []string, ids []string) ([]ExtractCursor, error)
	MessagesFrom(ctx context.Context, conversationID string, fromOrdinal int) ([]Message, error)
	// WriteWindows stores ws and records that messages through the ordinal
	// `through` have been read (negative: none).
	WriteWindows(ctx context.Context, conversationID string, ws []Window, through int) error
	MarkDerivedSkip(ctx context.Context, conversationID string) (bool, error)
	// PendingEmbeds takes the provider whose user keys apply through its
	// optional last argument ("" or absent when the embedding endpoint uses
	// only its own key), and excludes owners who turned background work off
	// and keys blocked for that owner and provider.
	PendingEmbeds(ctx context.Context, model string, limit int, provider ...string) ([]EmbedItem, error)
	SetEmbeddings(ctx context.Context, model string, items []EmbedItem, vecs [][]float32) error
	EnsureVectorIndexes(ctx context.Context, model string, dims int) error
	// BlockProviderKey marks owner's key unusable for background work until
	// until. Ownerless rows use central and have no block row.
	BlockProviderKey(ctx context.Context, owner, provider, name, reason string, until time.Time) error

	// summaries
	EligibleForSummary(ctx context.Context, excluded []string, o EligibleOpts) ([]ConversationMeta, error)
	Summaries(ctx context.Context, conversationID string) ([]Summary, error)
	UpsertSummary(ctx context.Context, s Summary) error
	DeleteSegmentsFrom(ctx context.Context, conversationID string, fromSeq int) error
	RecordSummaryFailure(ctx context.Context, conversationID string, promptVersion int, model, errText string) error

	// state + coordination
	GetState(ctx context.Context, key string) (string, bool, error)
	SetState(ctx context.Context, key, value string) error
	AddState(ctx context.Context, key string, delta float64) error
	TryLock(ctx context.Context) (release func(), ok bool, err error)
	Status(ctx context.Context) (Status, error)
}

// Embedder produces embedding vectors for recall's vector search.
type Embedder interface {
	Model() string
	Dimensions() int
	Embed(ctx context.Context, inputs []string) ([][]float32, error)
}

// Completion is one summarizer LLM call's result and cost.
type Completion struct {
	Text         string
	Model        string
	InputTokens  int64
	OutputTokens int64
	CostUSD      float64
}

// Completer issues summarizer completions on behalf of an owner.
type Completer interface {
	Model() string
	// ContextWindow returns the model's context length in tokens; ok=false if unknown.
	ContextWindow() (tokens int, ok bool)
	Complete(ctx context.Context, ownerUserID, system, user string, maxTokens int) (Completion, error)
}

// OwnerlessUnusableUntilStore is the optional capability a Store implements
// to exclude ownerless rows from pending embedding work until a time. The
// indexer keeps the central-key-unusable deadline in memory and passes it
// here; a Store without it is queried through PendingEmbeds.
type OwnerlessUnusableUntilStore interface {
	PendingEmbedsUntil(ctx context.Context, model string, limit int, provider string, ownerlessUnusableUntil time.Time) ([]EmbedItem, error)
}

// EffectiveKeyNameStore is the optional capability a Store implements to name
// the key a group's request actually spends: the group's named key when it has
// one, else the owner's default key for that provider, else "central". The
// pending queries filter blocks by that effective name, so a block recorded
// under any other name would never hide the group's rows. A Store without it
// falls back to the group's named key, then "central".
type EffectiveKeyNameStore interface {
	EffectiveProviderKeyName(ctx context.Context, owner, provider, keyName string) (string, error)
}

// KeyUnavailableError reports that background work could not use the provider
// key it needed, so nothing was sent. Provider and Name name the key (Name is
// the effective key name, a stored name or "central"); no error carries a key
// value. BlockFor is how long background work should skip the key; zero means
// the default one hour.
type KeyUnavailableError struct {
	Provider string
	Name     string
	Err      error
	BlockFor time.Duration
}

func (e *KeyUnavailableError) Error() string {
	switch {
	case e.Provider != "" && e.Name != "":
		return fmt.Sprintf("recall: provider key %q for %s is unavailable: %v", e.Name, e.Provider, e.Err)
	case e.Provider != "":
		return fmt.Sprintf("recall: provider key for %s is unavailable: %v", e.Provider, e.Err)
	case e.Name != "":
		return fmt.Sprintf("recall: provider key %q is unavailable: %v", e.Name, e.Err)
	default:
		return fmt.Sprintf("recall: provider key is unavailable: %v", e.Err)
	}
}

func (e *KeyUnavailableError) Unwrap() error { return e.Err }

// httpStatusError is implemented by an upstream refusal carrying its HTTP
// status (pkg/msg.APIError, pkg/embed.HTTPError).
type httpStatusError interface {
	HTTPStatus() (int, []byte)
}

// IsKeyFailure reports whether err means a provider key is missing or refused:
// a *KeyUnavailableError, or an upstream 401, 402 or 403 response.
func IsKeyFailure(err error) bool {
	if err == nil {
		return false
	}
	var keyErr *KeyUnavailableError
	if errors.As(err, &keyErr) {
		return true
	}
	var statusErr httpStatusError
	if errors.As(err, &statusErr) {
		status, _ := statusErr.HTTPStatus()
		switch status {
		case 401, 402, 403:
			return true
		}
	}
	return false
}

var (
	ErrInvalidScope = errors.New("recall: invalid scope")
	ErrNoOwner      = errors.New("recall: no owner")
	ErrNotFound     = errors.New("recall: not found")
	ErrInvalidPath  = errors.New("recall: invalid memory path")
	ErrReservedPath = errors.New("recall: the shared prefix is reserved")
)

// conversationKeyCtx carries a conversation's full provider-key map and the
// central-only flag on a background work context, alongside the providerkeys
// selection the completer reads.
type conversationKeyCtxKey struct{}

type conversationKeyCtx struct {
	keys        map[string]string
	centralOnly bool
}

// WithConversationKeys attaches a conversation's authoritative provider-key map
// and central-only marker to ctx for background completers.
func WithConversationKeys(ctx context.Context, keys map[string]string, centralOnly bool) context.Context {
	copied := make(map[string]string, len(keys))
	for k, v := range keys {
		if v != "" {
			copied[k] = v
		}
	}
	return context.WithValue(ctx, conversationKeyCtxKey{}, conversationKeyCtx{keys: copied, centralOnly: centralOnly})
}

// ConversationKeysFrom reads the conversation-key map attached by
// WithConversationKeys. ok is false when the context carries none.
func ConversationKeysFrom(ctx context.Context) (keys map[string]string, centralOnly, ok bool) {
	v, ok := ctx.Value(conversationKeyCtxKey{}).(conversationKeyCtx)
	if !ok {
		return nil, false, false
	}
	return v.keys, v.centralOnly, true
}
