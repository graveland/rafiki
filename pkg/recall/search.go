package recall

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode"

	"go.graveland.dev/rafiki/pkg/providerkeys"
)

// ErrSearchUnavailable is returned INSTEAD of searching when the database has
// no bm25 access method; an install without the pg_textsearch extension (an
// embedded one has neither pg_textsearch nor vector). Every search source is
// BM25-backed, so there is nothing to degrade to: the caller gets this
// sentinel rather than the SQL error an index-less search would raise. Memory
// tools do not go through search and keep working.
var ErrSearchUnavailable = errors.New("recall search needs the pg_textsearch extension, which this database does not have")

// Fuse merges per-source ranked lists with reciprocal rank fusion: each hit
// scores 1/(RRFK+rank) per list that contains it. Duplicate ids keep the
// first-seen hit's fields; the result is sorted by score, then recency, then
// id, and truncated to limit.
func Fuse(lists [][]Hit, limit int) []Hit {
	type scored struct {
		hit   Hit
		score float64
	}
	byID := make(map[string]*scored)
	for _, list := range lists {
		for rank, h := range list {
			s, ok := byID[h.ID]
			if !ok {
				s = &scored{hit: h}
				byID[h.ID] = s
			}
			s.score += 1.0 / float64(RRFK+rank+1)
		}
	}
	out := make([]Hit, 0, len(byID))
	for _, s := range byID {
		s.hit.Score = s.score
		out = append(out, s.hit)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		if !out[i].When.Equal(out[j].When) {
			return out[i].When.After(out[j].When)
		}
		return out[i].ID < out[j].ID
	})
	if limit >= 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}

// Search runs one BM25 list per requested source, adds vector lists when an
// embedder is available and the memories whose path matches, and fuses the lists. A
// search of memories alone puts the path matches first: whoever types a part of a
// path looks for those. Among conversations they are one list of several, because a
// common word is in many paths. Embedding failures degrade to
// BM25-only, as does an endpoint that takes longer than SearchEmbedWait; they
// surface in the returned error only when BM25 fails too.
func Search(ctx context.Context, st Store, emb Embedder, q SearchQuery, limit int) ([]Hit, error) {
	// Validate before embedding or skipping sources for a caller without a memory owner.
	if q.Under != "" {
		if err := ValidPath(q.Under); err != nil {
			return nil, err
		}
	}
	limit = clampLimit(limit)
	q.Limit = limit * 4

	sources := q.Sources
	if len(sources) == 0 {
		sources = []Source{SourceMemory, SourceSummary, SourceWindow}
	}

	var vec []float32
	var embErr error
	if emb != nil {
		ec := providerkeys.WithSelection(ctx, searchOwner(q), searchEmbedSelection(embedProvider(emb)))
		ec, cancel := context.WithTimeout(ec, SearchEmbedWait)
		vecs, err := emb.Embed(ec, []string{q.Text})
		cancel()
		if err != nil {
			// A query embedding that cannot use the searching user's key falls
			// back to keyword search and never blocks the key.
			if !IsKeyFailure(err) {
				embErr = err
			}
		} else if len(vecs) > 0 {
			vec = vecs[0]
		}
	}

	var (
		lists   [][]Hit
		first   []Hit
		bm25Err error
		vecErr  error
	)
	for _, src := range sources {
		if src == SourceMemory && q.MemoryOwner == "" {
			continue
		}
		hits, err := st.SearchBM25(ctx, q, src)
		if err != nil {
			if bm25Err == nil {
				bm25Err = err
			}
			continue
		}
		lists = append(lists, hits)
		if src == SourceMemory {
			paths, err := st.SearchPaths(ctx, q)
			if err != nil {
				return nil, err
			}
			if len(sources) == 1 {
				first = paths
			} else {
				lists = append(lists, paths)
			}
		}
		if emb == nil || vec == nil {
			continue
		}
		vhits, err := st.SearchVector(ctx, q, src, emb.Model(), vec)
		if err != nil {
			if vecErr == nil {
				vecErr = err
			}
			continue
		}
		lists = append(lists, vhits)
	}
	if bm25Err != nil {
		return nil, errors.Join(bm25Err, embErr, vecErr)
	}
	if len(first) == 0 {
		return Fuse(lists, limit), nil
	}
	return leading(first, Fuse(lists, -1), limit), nil
}

// leading returns first and then what rest has besides, at most limit hits. Scores
// stay in descending order, and a hit that is in both keeps the fields of rest.
func leading(first, rest []Hit, limit int) []Hit {
	byID := make(map[string]Hit, len(rest))
	for _, h := range rest {
		byID[h.ID] = h
	}
	top := 0.0
	if len(rest) > 0 {
		top = rest[0].Score
	}
	out := make([]Hit, 0, len(first)+len(rest))
	for i, h := range first {
		if both, ok := byID[h.ID]; ok {
			h = both
			delete(byID, h.ID)
		}
		h.Score = top + 1.0/float64(RRFK+i+1)
		out = append(out, h)
	}
	for _, h := range rest {
		if _, left := byID[h.ID]; left {
			out = append(out, h)
		}
	}
	return out[:min(len(out), limit)]
}

// searchOwner is the user whose key pays for the query embedding: the scoped
// conversation owner, else the memory owner (an admin's own id), else "".
func searchOwner(q SearchQuery) string {
	if q.Scope.OwnerUserID != "" {
		return q.Scope.OwnerUserID
	}
	return q.MemoryOwner
}

// searchEmbedSelection is the query-embedding selection: the provider's entry
// names no key, which means the owner's default key, then central.
func searchEmbedSelection(provider string) providerkeys.Selection {
	sel := providerkeys.Selection{}
	if provider != "" {
		sel[provider] = ""
	}
	return sel
}

// clampLimit forces limit into [1, RecallMaxLimit], mapping 0 to the default.
func clampLimit(limit int) int {
	switch {
	case limit == 0:
		return RecallDefaultLimit
	case limit < 0:
		return 1
	case limit > RecallMaxLimit:
		return RecallMaxLimit
	}
	return limit
}

// Snippet renders up to SnippetChars runes of text centred on the first
// case-insensitive occurrence of any query term of three or more characters,
// with cut ends marked and newlines collapsed. Without a match it renders the
// head of the text.
func Snippet(text, query string) string {
	runes := []rune(text)
	lower := make([]rune, len(runes))
	for i, r := range runes {
		lower[i] = unicode.ToLower(r)
	}
	centre := -1
	for _, term := range strings.Fields(query) {
		t := []rune(term)
		for i, r := range t {
			t[i] = unicode.ToLower(r)
		}
		if len(t) < 3 {
			continue
		}
		if p := indexRunes(lower, t); p >= 0 && (centre < 0 || p < centre) {
			centre = p
		}
	}
	from := 0
	if centre >= 0 {
		from = centre - SnippetChars/2
	}
	if from < 0 {
		from = 0
	}
	to := from + SnippetChars
	if to > len(runes) {
		to = len(runes)
		if from = to - SnippetChars; from < 0 {
			from = 0
		}
	}
	out := make([]rune, 0, to-from)
	for _, r := range runes[from:to] {
		if r == '\n' || r == '\r' {
			r = ' '
		}
		out = append(out, r)
	}
	s := string(out)
	if from > 0 {
		s = "…" + s
	}
	if to < len(runes) {
		s += "…"
	}
	return s
}

// indexRunes finds the first occurrence of needle in haystack, both rune
// slices, or -1.
func indexRunes(haystack, needle []rune) int {
	if len(needle) == 0 || len(needle) > len(haystack) {
		return -1
	}
	for i := 0; i+len(needle) <= len(haystack); i++ {
		match := true
		for j := range needle {
			if haystack[i+j] != needle[j] {
				match = false
				break
			}
		}
		if match {
			return i
		}
	}
	return -1
}

// FormatHits renders fused hits as one line each, stopping once the output
// would exceed RecallMaxOutputChars; truncated hits are counted in a trailing
// line.
func FormatHits(hits []Hit) string {
	if len(hits) == 0 {
		return "no matches"
	}
	var b strings.Builder
	shown := 0
	for _, h := range hits {
		line := formatHit(h)
		need := len(line)
		if b.Len() > 0 {
			need++
		}
		if b.Len()+need > RecallMaxOutputChars {
			break
		}
		if b.Len() > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(line)
		shown++
	}
	if shown < len(hits) {
		fmt.Fprintf(&b, "\n… (%d more hits truncated)", len(hits)-shown)
	}
	return b.String()
}

func formatHit(h Hit) string {
	date := h.When.UTC().Format("2006-01-02")
	switch h.Source {
	case SourceMemory:
		line := fmt.Sprintf("%s  %-7s  %s  %s  %q", h.ID, h.Source, h.Path, date, h.Snippet)
		now := time.Now()
		line += " · updated " + memoryAge(now, h.UpdatedAt)
		if h.VerifiedAt != nil {
			line += " · verified " + memoryAge(now, *h.VerifiedAt)
		}
		if h.ValidUntil != nil && !h.ValidUntil.After(now) {
			line += " · expired"
		}
		return line
	case SourceSummary:
		return fmt.Sprintf("%s  %-7s  %s · %s · %q  %q", h.ID, h.Source, repoOr(h.Repo), date, h.Title, h.Snippet)
	case SourceWindow:
		return fmt.Sprintf("%s  %-7s  %s · %s · conv %s…#%d-%d  %q",
			h.ID, h.Source, repoOr(h.Repo), date, convPrefix(h.ConversationID), h.OrdinalFrom, h.OrdinalTo, h.Snippet)
	}
	return fmt.Sprintf("%s  %-7s  %q", h.ID, h.Source, h.Snippet)
}

func memoryAge(now, at time.Time) string {
	if at.IsZero() {
		return "unknown"
	}
	age := now.Sub(at)
	switch {
	case age < time.Minute:
		return "just now"
	case age < time.Hour:
		return fmt.Sprintf("%dm ago", age/time.Minute)
	case age < 24*time.Hour:
		return fmt.Sprintf("%dh ago", age/time.Hour)
	default:
		return fmt.Sprintf("%dd ago", age/(24*time.Hour))
	}
}

// convPrefix shortens a conversation id to its first 8 characters.
func convPrefix(id string) string {
	if len(id) > 8 {
		return id[:8]
	}
	return id
}
