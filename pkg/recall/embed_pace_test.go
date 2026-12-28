package recall

import (
	"context"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/multigres/testkit/assert"
)

// pacedEmbedder takes a fixed time for a request and for each of its rows.
type pacedEmbedder struct {
	overhead, perRow time.Duration
	sizes            []int
	took             []time.Duration
}

func (p *pacedEmbedder) Model() string   { return "paced" }
func (p *pacedEmbedder) Dimensions() int { return 1 }
func (p *pacedEmbedder) Embed(ctx context.Context, inputs []string) ([][]float32, error) {
	d := p.overhead + p.perRow*time.Duration(len(inputs))
	select {
	case <-time.After(d):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	p.sizes, p.took = append(p.sizes, len(inputs)), append(p.took, d)
	return make([][]float32, len(inputs)), nil
}

func TestEmbedRequestsAreShortAtASlowEndpoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := assert.NewCollecting(t)
		store := &indexerFakeStore{pending: make([]EmbedItem, 200)}
		for i := range store.pending {
			store.pending[i] = EmbedItem{Source: SourceWindow, ID: strconv.Itoa(i), Text: "text"}
		}
		emb := &pacedEmbedder{perRow: 400 * time.Millisecond}
		ix := NewIndexer(IndexerOptions{Store: store, Embedder: emb, Logger: indexerTestLogger()})
		c.Require().NoError(ix.Tick(t.Context()))
		c.Eq(0, len(store.pending), "every row is embedded")
		sum := 0
		for i, d := range emb.took {
			sum += emb.sizes[i]
			c.True(i == 0 || d <= EmbedRequestTarget, "request %d of %d rows took %s", i, emb.sizes[i], d)
		}
		c.Eq(200, sum, "and only once")

		// The endpoint got faster.
		emb.perRow, emb.sizes = time.Millisecond, nil
		store.pending = make([]EmbedItem, 400)
		c.Require().NoError(ix.Tick(t.Context()))
		c.True(emb.sizes[len(emb.sizes)-2] >= 32, "requests grow again: %v", emb.sizes)
	})
}

func TestEmbedRequestsStayLargeAtADistantEndpoint(t *testing.T) {
	c := assert.NewCollecting(t)
	rows := EmbedBatchSize
	for _, sent := range []int{64, 1, 3, 64} {
		rows = nextEmbedRows(rows, sent, 700*time.Millisecond)
	}
	c.Eq(EmbedBatchSize, rows, "a short request says nothing about the rows")
	c.Eq(1, nextEmbedRows(1, 1, time.Minute))
	c.Eq(1, nextEmbedRows(1, 1, 600*time.Millisecond))
	c.Eq(2, nextEmbedRows(1, 1, 400*time.Millisecond))
}

func TestSearchDoesNotWaitForABusyEndpoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := assert.NewCollecting(t)
		st := &searchFakeStore{bm25: map[Source][]Hit{SourceMemory: {{ID: "m:1", Source: SourceMemory}}}}
		q := SearchQuery{Scope: Scope{All: true}, MemoryOwner: "u1", Text: "needle", Sources: []Source{SourceMemory}}
		began := time.Now()
		hits, err := Search(t.Context(), st, &pacedEmbedder{overhead: time.Minute}, q, 10)
		c.NoError(err)
		c.EqDeep([]string{"m:1"}, ids(hits))
		c.Eq(SearchEmbedWait, time.Since(began))
		c.Empty(st.vecCalled)
	})
}
