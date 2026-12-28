package recall

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/providerkeys"

	"github.com/multigres/testkit/assert"
)

func utcDate(y int, m time.Month, d int) time.Time {
	return time.Date(y, m, d, 12, 0, 0, 0, time.UTC)
}

// searchFakeStore satisfies Store for the search tests: only the Search*
// methods are wired, the rest embed the interface and are never called.
type searchFakeStore struct {
	Store
	bm25         map[Source][]Hit
	bm25Err      error
	vec          map[Source][]Hit
	paths        []Hit
	vecErr       error
	bm25Called   []Source
	vecCalled    []Source
	lastQuery    SearchQuery
	lastVecModel string
	lastVec      []float32
}

func (f *searchFakeStore) SearchBM25(_ context.Context, q SearchQuery, src Source) ([]Hit, error) {
	f.bm25Called = append(f.bm25Called, src)
	f.lastQuery = q
	if f.bm25Err != nil {
		return nil, f.bm25Err
	}
	return f.bm25[src], nil
}

func (f *searchFakeStore) SearchPaths(context.Context, SearchQuery) ([]Hit, error) {
	return f.paths, nil
}

func (f *searchFakeStore) SearchVector(_ context.Context, q SearchQuery, src Source, model string, vec []float32) ([]Hit, error) {
	f.vecCalled = append(f.vecCalled, src)
	f.lastQuery = q
	f.lastVecModel = model
	f.lastVec = vec
	if f.vecErr != nil {
		return nil, f.vecErr
	}
	return f.vec[src], nil
}

// searchFakeEmbedder records Embed inputs; err fails every call.
type searchFakeEmbedder struct {
	model    string
	provider string
	err      error
	vecs     [][]float32
	inputs   [][]string
	owners   []string
	sels     []map[string]string
	selOK    []bool
}

func (f *searchFakeEmbedder) Model() string    { return f.model }
func (f *searchFakeEmbedder) Provider() string { return f.provider }
func (f *searchFakeEmbedder) Dimensions() int  { return 8 }
func (f *searchFakeEmbedder) Embed(ctx context.Context, inputs []string) ([][]float32, error) {
	owner, sel, ok := providerkeys.SelectionFrom(ctx)
	f.owners = append(f.owners, owner)
	f.sels = append(f.sels, map[string]string(sel))
	f.selOK = append(f.selOK, ok)
	f.inputs = append(f.inputs, inputs)
	if f.err != nil {
		return nil, f.err
	}
	return f.vecs, nil
}

func TestScopeZeroValueAdmitsNothing(t *testing.T) {
	c := assert.NewAborting(t)
	c.False((Scope{}).Valid(), "Scope{} must admit nothing")
	c.True((Scope{All: true}).Valid(), "Scope{All:true} must be valid")
	c.True((Scope{OwnerUserID: "u"}).Valid(), `Scope{OwnerUserID:"u"} must be valid`)
}

func TestParseHitIDRoundTripAndRejects(t *testing.T) {
	c := assert.NewAborting(t)
	for src, uuid := range map[Source]string{
		SourceMemory: "mem-1", SourceSummary: "sum-2", SourceWindow: "win-3",
	} {
		id := HitID(src, uuid)
		gotSrc, gotUUID, err := ParseHitID(id)
		c.False(err != nil || gotSrc != src || gotUUID != uuid, "ParseHitID(%q) = %v, %q, %v", id, gotSrc, gotUUID, err)
	}
	for _, bad := range []string{"x:1", "m:", "nocolon", ""} {
		_, _, err := ParseHitID(bad)
		c.Error(err, "ParseHitID(%q) accepted", bad)
		c.StrContains(err.Error(), "recall: bad hit id", "ParseHitID(%q) error = %v", bad, err)
	}
}

func TestFuseRRF(t *testing.T) {
	c := assert.NewCollecting(t)
	d1, d2 := utcDate(2026, 1, 2), utcDate(2026, 1, 3)
	lists := [][]Hit{
		{{ID: "m:a", Source: SourceMemory, When: d1}, {ID: "w:b", Source: SourceWindow, When: d2}, {ID: "s:c", Source: SourceSummary, When: d1}},
		{{ID: "w:b", Source: SourceWindow, When: d2}, {ID: "w:d", Source: SourceWindow, When: d1}, {ID: "w:e", Source: SourceWindow, When: d1}},
	}
	fused := Fuse(lists, 10)
	c.Require().Len(fused, 5, "fused %d hits, want 5", len(fused))
	want := map[string]float64{
		"m:a": 1.0 / 61,
		"w:b": 1.0/62 + 1.0/61,
		"s:c": 1.0 / 63,
		"w:d": 1.0 / 62,
		"w:e": 1.0 / 63,
	}
	for _, h := range fused {
		c.LessOrEqual(1e-12, math.Abs(h.Score-want[h.ID]), "%s score %v, want %v", h.ID, h.Score, want[h.ID])
	}
	gotIDs := ids(fused)
	wantIDs := []string{"w:b", "m:a", "w:d", "s:c", "w:e"}
	for i := range wantIDs {
		c.Require().Eq(wantIDs[i], gotIDs[i], "order %v, want %v", gotIDs, wantIDs)
	}
	c.Require().Eq(1, strings.Count(strings.Join(gotIDs, ","), "w:b"), "w:b appears")
	if got := Fuse(lists, 2); len(got) != 2 || got[0].ID != "w:b" || got[1].ID != "m:a" {
		t.Fatalf("Fuse limit 2 = %v", ids(got))
	}
}

func ids(hits []Hit) []string {
	out := make([]string, len(hits))
	for i, h := range hits {
		out[i] = h.ID
	}
	return out
}

func TestSearchDegradesToBM25OnEmbedError(t *testing.T) {
	c := assert.NewAborting(t)
	st := &searchFakeStore{bm25: map[Source][]Hit{
		SourceWindow: {{ID: "w:1", Source: SourceWindow, Snippet: "hit", Rank: 1}},
	}}
	emb := &searchFakeEmbedder{model: "emb-1", err: errors.New("embed down")}
	q := SearchQuery{Scope: Scope{All: true}, Text: "needle", Sources: []Source{SourceWindow}}
	hits, err := Search(context.Background(), st, emb, q, 10)
	c.NoError(err, "Search")
	c.False(len(hits) != 1 || hits[0].ID != "w:1", "hits = %v", hits)
	if len(emb.inputs) != 1 || len(emb.inputs[0]) != 1 || emb.inputs[0][0] != "needle" {
		t.Fatalf("embed inputs = %v", emb.inputs)
	}
	c.Empty(st.vecCalled, "SearchVector called despite embed error")
}

func TestSearchOfMemoriesPutsPathMatchesFirst(t *testing.T) {
	c := assert.NewAborting(t)
	memory := func(id string) Hit { return Hit{ID: id, Source: SourceMemory, Snippet: id} }
	st := &searchFakeStore{
		bm25:  map[Source][]Hit{SourceMemory: {memory("m:body"), memory("m:both")}, SourceWindow: {{ID: "w:1", Source: SourceWindow}}},
		paths: []Hit{memory("m:path"), {ID: "m:both", Source: SourceMemory, Snippet: "from the path"}},
	}
	q := SearchQuery{Scope: Scope{All: true}, MemoryOwner: "u1", Text: "auto-load", Sources: []Source{SourceMemory}}
	hits, err := Search(t.Context(), st, nil, q, 10)
	c.NoError(err)
	c.EqDeep([]string{"m:path", "m:both", "m:body"}, ids(hits))
	c.Eq("m:both", hits[1].Snippet, "the snippet with the matching text")
	c.True(hits[0].Score > hits[1].Score && hits[1].Score > hits[2].Score, "scores follow the order: %v", hits)
	hits, err = Search(t.Context(), st, nil, q, 1)
	c.NoError(err)
	c.EqDeep([]string{"m:path"}, ids(hits))

	// Among other sources a path match is one voice.
	q.Sources = nil
	hits, err = Search(t.Context(), st, nil, q, 10)
	c.NoError(err)
	c.EqDeep([]string{"m:both", "m:body", "m:path", "w:1"}, ids(hits))
}

func TestSearchSkipsMemoryWithoutOwner(t *testing.T) {
	c := assert.NewAborting(t)
	st := &searchFakeStore{}
	q := SearchQuery{Scope: Scope{All: true}, Text: "needle"}
	if _, err := Search(context.Background(), st, nil, q, 5); err != nil {
		t.Fatalf("Search: %v", err)
	}
	for _, src := range st.bm25Called {
		c.NotEq(SourceMemory, src, "memory searched without MemoryOwner")
	}
	c.Len(st.bm25Called, 2, "bm25 called for")
	c.Eq(20, st.lastQuery.Limit, "store saw Limit")

	st2 := &searchFakeStore{}
	q2 := SearchQuery{Scope: Scope{All: true}, MemoryOwner: "u1", Text: "needle"}
	_, err := Search(context.Background(), st2, nil, q2, 5)
	c.NoError(err, "Search")
	found := false
	for _, src := range st2.bm25Called {
		if src == SourceMemory {
			found = true
		}
	}
	if !found {
		t.Fatalf("memory not searched with MemoryOwner: %v", st2.bm25Called)
	}
}

func TestSearchRefusesSharedUnderWithoutMemoryOwner(t *testing.T) {
	c := assert.NewAborting(t)
	st := &searchFakeStore{}
	q := SearchQuery{Text: "needle", Under: "shared.x", Sources: []Source{SourceMemory}}
	_, err := Search(t.Context(), st, nil, q, 5)
	c.ErrorIs(err, ErrReservedPath)
	c.Empty(st.bm25Called, "invalid prefix must not reach the store")
}

func TestSearchFusesVectorWithBM25(t *testing.T) {
	c := assert.NewAborting(t)
	st := &searchFakeStore{
		bm25: map[Source][]Hit{
			SourceWindow: {{ID: "w:1", Source: SourceWindow, When: utcDate(2026, 1, 2)}},
		},
		vec: map[Source][]Hit{
			SourceWindow: {{ID: "w:2", Source: SourceWindow, When: utcDate(2026, 1, 3)}, {ID: "w:1", Source: SourceWindow, When: utcDate(2026, 1, 2)}},
		},
	}
	emb := &searchFakeEmbedder{model: "emb-1", vecs: [][]float32{{0.1, 0.2}}}
	q := SearchQuery{Scope: Scope{All: true}, Text: "needle", Sources: []Source{SourceWindow}}
	hits, err := Search(context.Background(), st, emb, q, 10)
	c.NoError(err, "Search")
	c.Len(hits, 2, "hits = %v", ids(hits))
	// w:1 ranks 1 in BM25 and 2 in vector (summed); w:2 ranks 1 in vector only.
	if hits[0].ID != "w:1" || hits[1].ID != "w:2" {
		t.Fatalf("order %v, want w:1 then w:2", ids(hits))
	}
	c.Len(emb.inputs, 1, "embed called %d times, want 1", len(emb.inputs))
	if st.lastVecModel != "emb-1" || len(st.lastVec) != 2 {
		t.Fatalf("vector call model %q vec %v", st.lastVecModel, st.lastVec)
	}
}

func TestFormatHitsTruncates(t *testing.T) {
	c := assert.NewAborting(t)
	hits := make([]Hit, 100)
	for i := range hits {
		hits[i] = Hit{
			ID:             HitID(SourceWindow, fmt.Sprintf("%03d", i)),
			Source:         SourceWindow,
			Snippet:        strings.Repeat("x", SnippetChars),
			When:           utcDate(2026, 1, 2),
			ConversationID: "conv1234567890",
			OrdinalFrom:    1,
			OrdinalTo:      2,
		}
	}
	out := FormatHits(hits)
	c.LessOrEqual(RecallMaxOutputChars+60, len(out), "output")
	if !strings.HasSuffix(out, "more hits truncated)") {
		t.Fatalf("missing truncation line in %q", out[len(out)-60:])
	}
	c.GreaterOrEqual(2, strings.Count(out, "\n"), "expected multiple hit lines, got %q", out)
	c.Eq("no matches", FormatHits(nil), "FormatHits(nil) =")
}

func TestFormatHitLines(t *testing.T) {
	c := assert.NewAborting(t)
	when := utcDate(2026, 1, 2)
	memory := formatHit(Hit{ID: "m:1", Source: SourceMemory, Path: "project.api", Snippet: "the api", When: when})
	c.Eq("m:1  memory   project.api  2026-01-02  \"the api\" · updated unknown", memory, "memory line")
	summary := formatHit(Hit{ID: "s:2", Source: SourceSummary, Repo: "rafiki", Title: "fix", Snippet: "did it", When: when})
	c.Eq("s:2  summary  rafiki · 2026-01-02 · \"fix\"  \"did it\"", summary, "summary line")
	window := formatHit(Hit{ID: "w:3", Source: SourceWindow, ConversationID: "conv12345678", OrdinalFrom: 5, OrdinalTo: 9, Snippet: "the text", When: when})
	c.Eq("w:3  window   - · 2026-01-02 · conv conv1234…#5-9  \"the text\"", window, "window line")
}

// Keep the formatting assertion in the same targeted run as memory search.
func TestSearchMemoryFormatting(t *testing.T) {
	t.Run("staleness", TestFormatHitsMemoryStaleness)
}

func TestFormatHitsMemoryStaleness(t *testing.T) {
	c := assert.NewAborting(t)
	now := time.Now()
	updated, verified, expiry := now.Add(-49*time.Hour), now.Add(-3*time.Hour-10*time.Minute), now.Add(-time.Minute)
	hit := Hit{Source: SourceMemory, When: updated, UpdatedAt: updated, VerifiedAt: &verified, ValidUntil: &expiry}
	c.True(strings.HasSuffix(FormatHits([]Hit{hit}), " · updated 2d ago · verified 3h ago · expired"), "staleness: %s", FormatHits([]Hit{hit}))
	hit.VerifiedAt = nil
	future := now.Add(time.Hour)
	hit.ValidUntil = &future
	c.True(strings.HasSuffix(FormatHits([]Hit{hit}), " · updated 2d ago"), "only updated age: %s", FormatHits([]Hit{hit}))
	hit.Source = SourceSummary
	c.False(strings.Contains(FormatHits([]Hit{hit}), " · updated "), "no staleness for summary")
}

func TestSearchEmbedsQueryWithSearchingUsersDefaultKey(t *testing.T) {
	c := assert.NewAborting(t)
	st := &searchFakeStore{}
	emb := &searchFakeEmbedder{model: "em", provider: "openrouter", vecs: [][]float32{{1, 2}}}
	q := SearchQuery{Scope: Scope{OwnerUserID: "user-1"}, Text: "needle", Sources: []Source{SourceWindow}}
	_, err := Search(context.Background(), st, emb, q, 5)
	c.Require().NoError(err, "Search")
	c.Require().Len(emb.owners, 1, "Embed calls")
	c.True(emb.selOK[0], "Embed context carries a selection")
	c.Eq("user-1", emb.owners[0], "searching user's owner")
	c.Eq("", emb.sels[0]["openrouter"], "empty key name requests the owner's default")

	// An admin-wide scope has no conversation owner; the searching user's own
	// memory owner is the user whose key pays.
	st2 := &searchFakeStore{}
	q2 := SearchQuery{Scope: Scope{All: true}, MemoryOwner: "admin-1", Text: "needle", Sources: []Source{SourceWindow}}
	_, err = Search(context.Background(), st2, emb, q2, 5)
	c.Require().NoError(err, "Search admin")
	c.Eq("admin-1", emb.owners[1], "admin search bills the admin's own default key")
}

func TestSearchKeyFailureFallsBackToKeywordSearch(t *testing.T) {
	c := assert.NewAborting(t)
	st := &searchFakeStore{bm25: map[Source][]Hit{
		SourceWindow: {{ID: "w:1", Source: SourceWindow, Rank: 1}},
	}}
	emb := &searchFakeEmbedder{
		model: "em", provider: "openrouter",
		err: &KeyUnavailableError{Provider: "openrouter", Name: "acme", Err: errors.New("revoked")},
	}
	q := SearchQuery{Scope: Scope{OwnerUserID: "user-1"}, Text: "needle", Sources: []Source{SourceWindow}}
	hits, err := Search(context.Background(), st, emb, q, 5)
	c.Require().NoError(err, "a key failure falls back to keyword search")
	c.Require().Len(hits, 1, "keyword hits returned")
	c.Eq("w:1", hits[0].ID, "hit id")
	c.Empty(st.vecCalled, "no vector search without a query embedding")

	// When keyword search fails too, the key error is not what surfaces.
	st2 := &searchFakeStore{bm25Err: errors.New("bm25 down")}
	_, err = Search(context.Background(), st2, emb, q, 5)
	c.Require().Error(err, "Search error")
	c.StrContains(err.Error(), "bm25 down", "keyword failure surfaces")
	c.NotStrContains(err.Error(), "key", "the embedding key failure does not replace the keyword failure")
}
