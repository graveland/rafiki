package recalldb

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/tasks"
	"go.graveland.dev/rafiki/pkg/tasksdb"
)

func memoryFixture(t *testing.T) (*Store, string) {
	t.Helper()
	st, pool := testStore(t)
	return st, insertUser(t, pool, "memory-tree-owner")
}

func writeTestMemory(t *testing.T, st *Store, owner string, m recall.Memory, opts recall.PutOpts) recall.Memory {
	t.Helper()
	out, err := st.PutMemory(humanMemoryContext(t.Context(), owner), owner, m, opts)
	assert.NewAborting(t).NoError(err, "put %s", m.Path)
	return out
}

func readTestMemory(t *testing.T, st *Store, owner, path string, leaf ...string) recall.Memory {
	t.Helper()
	if len(leaf) == 1 {
		path += "." + leaf[0]
	}
	out, err := st.GetMemory(humanMemoryContext(t.Context(), owner), owner, path)
	assert.NewAborting(t).NoError(err, "get %s", path)
	return out
}

func TestMemoryBodyCapRefusesEveryWritePath(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	ctx := t.Context()
	body := strings.Repeat("é", recall.MemoryBodyMaxBytes/2-1) + " !"
	mem := writeTestMemory(t, st, owner, recall.Memory{Path: "p.n", Body: body}, recall.PutOpts{})
	c.Eq(recall.MemoryBodyMaxBytes, mem.Size, "exact cap accepted")
	for _, tc := range []struct {
		name  string
		write func() error
	}{
		{"put", func() error {
			_, err := st.PutMemory(humanMemoryContext(ctx, owner), owner, recall.Memory{Path: "p.n", Body: body + "x"}, recall.PutOpts{})
			return err
		}},
		{"edit", func() error {
			_, err := st.EditMemory(humanMemoryContext(ctx, owner), owner, "p.n", "!", "é", recall.Writer{})
			return err
		}},
		{"append", func() error {
			_, err := st.AppendMemory(humanMemoryContext(ctx, owner), owner, "p.n", "x", recall.Writer{})
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			err := tc.write()
			c.True(errors.Is(err, recall.ErrBodyTooLarge), "size error: %v", err)
			c.True(strings.Contains(err.Error(), "meta.ref"), "pointer guidance: %v", err)
			out := readTestMemory(t, st, owner, "p", "n")
			c.Eq(mem.Body, out.Body, "body unchanged")
			c.Eq(mem.Version, out.Version, "version unchanged")
			c.True(mem.UpdatedAt.Equal(out.UpdatedAt), "update time unchanged")
		})
	}
	_, err := st.AppendMemory(humanMemoryContext(ctx, owner), owner, "p.missing", body+"x", recall.Writer{})
	c.ErrorIs(err, recall.ErrBodyTooLarge, "oversized first append refused before SQL")
	c.True(strings.Contains(err.Error(), "meta.ref"), "pointer guidance: %v", err)
	_, err = st.GetMemory(humanMemoryContext(ctx, owner), owner, "p.missing")
	c.ErrorIs(err, recall.ErrNotFound, "oversized first append created no row")
}

func TestMemoryPutIdenticalBodyVerifiesWithoutNewVersion(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	m := recall.Memory{Path: "p.n", Body: "body", Meta: json.RawMessage(`{"a": 1, "b": 2}`)}
	first := writeTestMemory(t, st, owner, m, recall.PutOpts{Writer: recall.Writer{ChildID: "c_First"}})
	c.NotNil(first.VerifiedAt, "new entry confirmed")
	_, err := st.pool.Exec(t.Context(), `UPDATE conversations.memory SET verified_at = $1 WHERE id = $2::uuid`, ago(time.Hour), first.ID)
	c.NoError(err, "age initial verification")
	m.Meta = json.RawMessage(`{"b":2,"a":1}`)
	out := writeTestMemory(t, st, owner, m, recall.PutOpts{Writer: recall.Writer{ChildID: "c_Other"}})
	c.Eq(first.ID, out.ID, "same row")
	c.Eq(first.Version, out.Version, "same version")
	c.True(first.UpdatedAt.Equal(out.UpdatedAt), "same updated_at")
	c.Eq(first.UpdatedByChildID, out.UpdatedByChildID, "unchanged writer")
	c.True(out.VerifiedAt != nil && out.VerifiedAt.After(*ago(time.Minute)), "identical put refreshes verification")
}

func TestMemoryPutMetaChangeKeepsEmbedding(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	m := recall.Memory{Path: "p.n", Body: "body"}
	first := writeTestMemory(t, st, owner, m, recall.PutOpts{})
	setEmbedding(t, st.pool, "conversations.memory", first.ID, "mx", "[1,2,3]")
	m.Meta = json.RawMessage(`{"ref": "notes.md"}`)
	out := writeTestMemory(t, st, owner, m, recall.PutOpts{})
	c.Eq(first.Version+1, out.Version, "metadata advances version")
	c.True(out.UpdatedAt.After(first.UpdatedAt), "metadata advances updated_at")
	m.ValidUntil = ago(-time.Hour)
	withExpiry := writeTestMemory(t, st, owner, m, recall.PutOpts{})
	c.Eq(out.Version+1, withExpiry.Version, "expiry advances version")
	var embedding, model string
	c.NoError(st.pool.QueryRow(t.Context(), `SELECT embedding::text, embedding_model FROM conversations.memory WHERE id = $1::uuid`, first.ID).Scan(&embedding, &model), "select embedding")
	c.Eq("[1,2,3]", embedding, "embedding retained")
	c.Eq("mx", model, "model retained")
}

func TestMemoryPutCASRefusesStaleVersion(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	m := recall.Memory{Path: "p.n", Body: "one"}
	first := writeTestMemory(t, st, owner, m, recall.PutOpts{})
	m.Body = "two"
	writeTestMemory(t, st, owner, m, recall.PutOpts{ExpectVersion: &first.Version})
	m.Body = "stale"
	_, err := st.PutMemory(humanMemoryContext(t.Context(), owner), owner, m, recall.PutOpts{ExpectVersion: &first.Version})
	c.True(errors.Is(err, recall.ErrVersionMismatch) && strings.Contains(err.Error(), "have 2, want 1"), "stale: %v", err)
	c.Eq("two", readTestMemory(t, st, owner, "p", "n").Body, "CAS failure preserves body")
	m.Path = testSiblingKey(m.Path, "missing")
	_, err = st.PutMemory(humanMemoryContext(t.Context(), owner), owner, m, recall.PutOpts{ExpectVersion: &first.Version})
	c.True(errors.Is(err, recall.ErrVersionMismatch) && strings.Contains(err.Error(), "have 0, want 1"), "missing: %v", err)
}

func TestMemoryPutExpectZeroRefusesExisting(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	m := recall.Memory{Path: "p.n", Body: "first"}
	zero := int64(0)
	out := writeTestMemory(t, st, owner, m, recall.PutOpts{ExpectVersion: &zero})
	c.Eq(int64(1), out.Version, "initial version")
	_, err := st.PutMemory(humanMemoryContext(t.Context(), owner), owner, m, recall.PutOpts{ExpectVersion: &zero})
	c.True(errors.Is(err, recall.ErrExists), "duplicate: %v", err)
}

// concurrentMemoryWrites releases writers together and collects results on the test goroutine.
func concurrentMemoryWrites(writes ...func() error) []error {
	start := make(chan struct{})
	done := make(chan error, len(writes))
	for _, w := range writes {
		go func() { <-start; done <- w() }()
	}
	close(start)
	out := make([]error, len(writes))
	for i := range out {
		out[i] = <-done
	}
	return out
}

// blockedMemoryWrites holds an uncommitted row change until PostgreSQL reports
// every writer waiting on a lock. A waiter can be queued behind another waiter,
// so count all lock waits on the table in this test's private database.
func blockedMemoryWrites(t *testing.T, st *Store, prepare func(context.Context, pgx.Tx) error, writes ...func(context.Context) error) []error {
	t.Helper()
	c := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	tx, err := st.pool.Begin(ctx)
	c.NoError(err, "begin blocker")
	defer func() { _ = tx.Rollback(t.Context()) }()
	c.NoError(prepare(ctx, tx), "prepare blocker")
	done := make(chan error, len(writes))
	for _, write := range writes {
		go func() { done <- write(ctx) }()
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var waiting int
		err := st.pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
 WHERE datname = current_database() AND wait_event_type = 'Lock'
 AND (position('conversations.memory' in query) > 0 OR position('rafiki.memory.namespace:' in query) > 0)`).Scan(&waiting)
		c.NoError(err, "observe PostgreSQL lock waits")
		if waiting == len(writes) {
			break
		}
		select {
		case err := <-done:
			c.True(false, "writer finished before blocking: %v", err)
		case <-ctx.Done():
			c.NoError(ctx.Err(), "wait for %d writers, saw %d", len(writes), waiting)
		case <-ticker.C:
		}
	}
	c.NoError(tx.Commit(ctx), "release blocker")
	out := make([]error, len(writes))
	for i := range out {
		out[i] = <-done
	}
	return out
}

func holdMemoryRow(id string) func(context.Context, pgx.Tx) error {
	return func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `SELECT id FROM conversations.memory WHERE id = $1::uuid FOR UPDATE`, id)
		return err
	}
}

func TestMemoryPutCASConcurrentWritersOneWins(t *testing.T) {
	t.Run("same-version", func(t *testing.T) {
		c := assert.NewAborting(t)
		st, owner := memoryFixture(t)
		first := writeTestMemory(t, st, owner, recall.Memory{Path: "p.n"}, recall.PutOpts{})
		put := func(body string) func(context.Context) error {
			return func(ctx context.Context) error {
				_, err := st.PutMemory(humanMemoryContext(ctx, owner), owner, recall.Memory{Path: "p.n", Body: body}, recall.PutOpts{ExpectVersion: &first.Version})
				return err
			}
		}
		// The first waiter queues on the row; the second can queue on
		// the namespace. Both must evaluate CAS against the winning row.
		wins := 0
		for _, err := range blockedMemoryWrites(t, st, holdMemoryRow(first.ID), put("left"), put("right")) {
			if err == nil {
				wins++
			} else {
				c.ErrorIs(err, recall.ErrVersionMismatch, "loser error")
			}
		}
		c.Eq(1, wins, "one winner")
		out := readTestMemory(t, st, owner, "p", "n")
		c.Eq(first.Version+1, out.Version, "one version advance")
		c.True(out.Body == "left" || out.Body == "right", "winner body: %q", out.Body)
	})
	t.Run("first-insert", func(t *testing.T) {
		c := assert.NewAborting(t)
		st, owner := memoryFixture(t)
		// The blocked writer cannot see the uncommitted winner during its
		// SELECT. Its INSERT has to wait for the unique-index conflict.
		errs := blockedMemoryWrites(t, st, func(ctx context.Context, tx pgx.Tx) error {
			_, err := tx.Exec(ctx, `INSERT INTO conversations.memory (owner_user_id, path, body) VALUES ($1::uuid, 'p.n'::ltree, 'winner')`, owner)
			return err
		}, func(ctx context.Context) error {
			zero := int64(0)
			_, err := st.PutMemory(humanMemoryContext(ctx, owner), owner, recall.Memory{Path: "p.n", Body: "loser"}, recall.PutOpts{ExpectVersion: &zero})
			return err
		})
		c.ErrorIs(errs[0], recall.ErrExists, "map unique-index violation")
		out := readTestMemory(t, st, owner, "p", "n")
		c.Eq(int64(1), out.Version, "first version")
		c.Eq("winner", out.Body, "winner unchanged")
	})
}

func TestMemoryEditReplacesUniqueMatch(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	m := writeTestMemory(t, st, owner, recall.Memory{Path: "p.n", Body: "a Needle z"}, recall.PutOpts{})
	setEmbedding(t, st.pool, "conversations.memory", m.ID, "mx", "[1,2,3]")
	w := recall.Writer{ChildID: "c_Editor", ConversationID: uuid.NewString()}
	out, err := st.EditMemory(humanMemoryContext(t.Context(), owner), owner, "p.n", "Needle", "replacement", w)
	c.NoError(err, "edit")
	c.Eq("a replacement z", out.Body, "exact replacement")
	c.Eq(m.Version+1, out.Version, "version")
	c.Eq(w.ChildID, out.UpdatedByChildID, "writer")
	c.Eq(w.ConversationID, out.UpdatedByConversationID, "writer conversation")
	var cleared bool
	c.NoError(st.pool.QueryRow(t.Context(), `SELECT embedding IS NULL AND embedding_model IS NULL FROM conversations.memory WHERE id = $1::uuid`, out.ID).Scan(&cleared), "embedding state")
	c.True(cleared, "clears both embedding columns")
}

func TestMemoryEditRefusesMissingAndAmbiguous(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	m := writeTestMemory(t, st, owner, recall.Memory{Path: "p.n", Body: "one two two aaa"}, recall.PutOpts{})
	for _, tc := range []struct {
		name, old, new string
		want           error
	}{
		{"missing-row", "one", "new", recall.ErrNotFound}, {"n", "absent", "new", recall.ErrEditNoMatch}, {"n", "two", "new", recall.ErrEditAmbiguous}, {"n", "one", "one", recall.ErrEditNoop}, {"n", "aa", "new", recall.ErrEditAmbiguous},
	} {
		_, err := st.EditMemory(humanMemoryContext(t.Context(), owner), owner, "p."+tc.name, tc.old, tc.new, recall.Writer{})
		c.True(errors.Is(err, tc.want), "edit %s %q: %v", tc.name, tc.old, err)
	}
	out := readTestMemory(t, st, owner, "p", "n")
	c.Eq(m.Body, out.Body, "unchanged body")
	c.Eq(m.Version, out.Version, "unchanged version")
}

func TestMemoryEditRefusesEmptyMatch(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	for _, m := range []recall.Memory{{Path: "p.empty"}, {Path: "p.full", Body: "one"}} {
		first := writeTestMemory(t, st, owner, m, recall.PutOpts{})
		_, err := st.EditMemory(humanMemoryContext(t.Context(), owner), owner, m.Path, "", "new", recall.Writer{})
		c.ErrorIs(err, recall.ErrEditEmptyMatch, "empty old_string on %s body", recall.Leaf(m.Path))
		out := readTestMemory(t, st, owner, m.Path)
		c.Eq(first.Body, out.Body, "body unchanged")
		c.Eq(first.Version, out.Version, "version unchanged")
	}
}

func TestMemoryEditConcurrentDisjointEditsBothLand(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	m := writeTestMemory(t, st, owner, recall.Memory{Path: "p.n", Body: "one two"}, recall.PutOpts{})
	edit := func(old, new string) func(context.Context) error {
		return func(ctx context.Context) error {
			_, err := st.EditMemory(humanMemoryContext(ctx, owner), owner, "p.n", old, new, recall.Writer{})
			return err
		}
	}
	for _, err := range blockedMemoryWrites(t, st, holdMemoryRow(m.ID), edit("one", "first"), edit("two", "second")) {
		c.NoError(err, "both edits succeed")
	}
	out := readTestMemory(t, st, owner, "p", "n")
	c.Eq("first second", out.Body, "both edits landed")
	c.Eq(m.Version+2, out.Version, "both advance version")
}

func TestMemoryAppendCreatesAndAppends(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	w := recall.Writer{ChildID: "c_Appender", ConversationID: uuid.NewString()}
	for i, tc := range []struct{ text, body string }{{"first", "first"}, {"second\n", "first\nsecond\n"}, {"third", "first\nsecond\nthird"}} {
		m, err := st.AppendMemory(humanMemoryContext(t.Context(), owner), owner, "p.n", tc.text, w)
		c.NoError(err, "append %d", i)
		c.Eq(tc.body, m.Body, "body")
		c.Eq(int64(i+1), m.Version, "version")
		c.Eq("{}", string(m.Meta), "metadata")
		c.Eq(w.ChildID, m.UpdatedByChildID, "writer")
		c.Eq(w.ConversationID, m.UpdatedByConversationID, "writer conversation")
	}
	appendText := func(text string) func() error {
		return func() error {
			_, err := st.AppendMemory(humanMemoryContext(t.Context(), owner), owner, "p.concurrent", text, w)
			return err
		}
	}
	for _, err := range concurrentMemoryWrites(appendText("one"), appendText("two")) {
		c.NoError(err, "concurrent append")
	}
	got := readTestMemory(t, st, owner, "p", "concurrent")
	c.True(got.Body == "one\ntwo" || got.Body == "two\none", "both first appends land: %q", got.Body)
	c.Eq(int64(2), got.Version, "create then append")
}

func TestMemoryVerifyTouchesOnlyVerifiedAt(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	first := writeTestMemory(t, st, owner, recall.Memory{Path: "p.n", Body: "body", ValidUntil: ago(-time.Hour)}, recall.PutOpts{Writer: recall.Writer{ChildID: "c_Writer"}})
	setEmbedding(t, st.pool, "conversations.memory", first.ID, "mx", "[1,2,3]")
	_, err := st.pool.Exec(t.Context(), `UPDATE conversations.memory SET verified_at = NULL WHERE id = $1::uuid`, first.ID)
	c.NoError(err, "seed unverified legacy state")
	first = readTestMemory(t, st, owner, "p", "n")
	out, err := st.VerifyMemory(humanMemoryContext(t.Context(), owner), owner, "p.n")
	c.NoError(err, "verify")
	c.NotNil(out.VerifiedAt, "verified_at set")
	out.VerifiedAt = nil
	c.EqDeep(first, out, "all other fields unchanged")
	var model string
	c.NoError(st.pool.QueryRow(t.Context(), `SELECT embedding_model FROM conversations.memory WHERE id = $1::uuid AND embedding IS NOT NULL`, first.ID).Scan(&model), "embedding preserved")
	c.Eq("mx", model, "model preserved")
	_, err = st.VerifyMemory(humanMemoryContext(t.Context(), owner), owner, "p.missing")
	c.True(errors.Is(err, recall.ErrNotFound), "missing row: %v", err)
}

func TestMemoryReadAtThrottled(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	ctx := t.Context()
	first := writeTestMemory(t, st, owner, recall.Memory{Path: "p.n"}, recall.PutOpts{})
	c.Nil(first.ReadAt, "unset on put")
	a := readTestMemory(t, st, owner, "p", "n")
	c.NotNil(a.ReadAt, "first read refreshes timestamp")
	b := readTestMemory(t, st, owner, "p", "n")
	c.True(a.ReadAt.Equal(*b.ReadAt), "immediate read throttled")
	for _, byID := range []bool{false, true} {
		var old time.Time
		c.NoError(st.pool.QueryRow(ctx, `UPDATE conversations.memory SET read_at = now() - interval '2 hours' WHERE id = $1::uuid RETURNING read_at`, first.ID).Scan(&old), "age timestamp")
		rowsPage, err := st.MemoryTree(humanMemoryContext(ctx, owner), owner, "p", recall.TreeOpts{})
		rows := rowsPage.Rows
		c.NoError(err, "tree")
		c.Eq(1, len(rows), "one row")
		c.True(old.Equal(*rows[0].ReadAt), "tree does not refresh")
		if byID {
			b, err = st.MemoryByID(humanMemoryContext(ctx, owner), owner, first.ID)
			c.NoError(err, "by ID")
		} else {
			b = readTestMemory(t, st, owner, "p", "n")
		}
		c.True(b.ReadAt.After(old), "aged read refreshes (byID=%t)", byID)
		c.Eq(first.Version, b.Version, "reads do not advance version")
		c.True(first.UpdatedAt.Equal(b.UpdatedAt), "reads do not change updated_at")
	}
}

func TestMemoryTreeOmitBody(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	line := strings.Repeat("日", 121)
	m := writeTestMemory(t, st, owner, recall.Memory{Path: "p.long", Body: line + "\nsecondary"}, recall.PutOpts{})
	writeTestMemory(t, st, owner, recall.Memory{Path: "p.short", Body: "first\nsecond"}, recall.PutOpts{})
	for _, omit := range []bool{false, true} {
		rowsPage, err := st.MemoryTree(humanMemoryContext(t.Context(), owner), owner, "p", recall.TreeOpts{OmitBody: omit})
		rows := rowsPage.Rows
		c.NoError(err, "tree")
		c.Eq(2, len(rows), "two rows")
		c.Eq(len(m.Body), rows[0].Size, "full size, including bytes past preview")
		if omit {
			c.Eq(strings.Repeat("日", 120), rows[0].Body, "120-rune cap")
			c.Eq("first", rows[1].Body, "stops at newline")
		} else {
			c.Eq(m.Body, rows[0].Body, "full body")
		}
	}
}

func TestMemoryPathsCounts(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	other := insertUser(t, st.pool, "other")
	for _, path := range []string{"p", "p.a", "p.a.b", "q"} {
		writeTestMemory(t, st, owner, recall.Memory{Path: path + "." + "first"}, recall.PutOpts{})
	}
	latest := writeTestMemory(t, st, owner, recall.Memory{Path: "p.a.second"}, recall.PutOpts{})
	writeTestMemory(t, st, other, recall.Memory{Path: "p.a.other"}, recall.PutOpts{})
	writeTestMemory(t, st, owner, recall.Memory{Path: "p.a.gone"}, recall.PutOpts{})
	c.NoError(st.DeleteMemory(humanMemoryContext(t.Context(), owner), owner, "p.a.gone"), "tombstone")
	rows, err := st.MemoryPaths(humanMemoryContext(t.Context(), owner), owner, "p", 1)
	c.NoError(err, "paths")
	c.Eq(2, len(rows), "excludes grandchild and other roots")
	c.Eq("p.a", rows[0].Path, "interior child first")
	c.Eq("p.first", rows[1].Path, "direct memory second")
	c.Eq(3, rows[0].Memories, "counts only own live rows")
	c.Eq(0, rows[1].Tasks, "no shared task ledger")
	c.True(latest.UpdatedAt.Equal(rows[0].UpdatedAt), "max live update time")
	all, err := st.MemoryPaths(humanMemoryContext(t.Context(), owner), owner, "", 0)
	c.NoError(err, "empty prefix")
	c.Eq(9, len(all), "all paths")
}

func TestMemoryMoveRefusesLiveTarget(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	src := writeTestMemory(t, st, owner, recall.Memory{Path: "p.source"}, recall.PutOpts{})
	dst := writeTestMemory(t, st, owner, recall.Memory{Path: "p.target"}, recall.PutOpts{})
	for _, transfer := range []func() (recall.Memory, error){
		func() (recall.Memory, error) {
			return st.MoveMemory(humanMemoryContext(t.Context(), owner), owner, "p.source", "p.target", recall.Writer{}, nil)
		},
		func() (recall.Memory, error) {
			return st.CopyMemory(humanMemoryContext(t.Context(), owner), owner, "p.source", "p.target", recall.Writer{})
		},
		func() (recall.Memory, error) {
			return st.MoveMemory(humanMemoryContext(t.Context(), owner), owner, "p.source", "p.source", recall.Writer{}, nil)
		},
	} {
		_, err := transfer()
		c.True(errors.Is(err, recall.ErrExists), "collision: %v", err)
	}
	c.Eq(src.ID, readTestMemory(t, st, owner, "p", "source").ID, "source stays live")
	c.Eq(dst.ID, readTestMemory(t, st, owner, "p", "target").ID, "target unchanged")
}

func TestMemoryMoveAndCopy(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	ctx := t.Context()
	m := recall.Memory{Path: "p.source", Body: "first", Meta: json.RawMessage(`{"label":"saved"}`), ValidUntil: ago(-time.Hour)}
	writeTestMemory(t, st, owner, m, recall.PutOpts{})
	m.Body = "updated"
	writeTestMemory(t, st, owner, m, recall.PutOpts{})
	_, err := st.pool.Exec(ctx, `UPDATE conversations.memory SET verified_at = $1 WHERE owner_user_id = $2::uuid AND subpath(path, -1)::text= 'source'`, ago(time.Hour), owner)
	c.NoError(err, "age source verification")
	src := readTestMemory(t, st, owner, "p", "source")
	w := recall.Writer{ChildID: "c_Transfer", ConversationID: uuid.NewString()}
	copied, err := st.CopyMemory(humanMemoryContext(ctx, owner), owner, "p.source", "q.copied", w)
	c.NoError(err, "copy")
	c.Eq(src.ID, readTestMemory(t, st, owner, "p", "source").ID, "source still live after copy")
	c.Eq(int64(1), copied.Version, "copy starts at version 1")
	moved, err := st.MoveMemory(humanMemoryContext(ctx, owner), owner, "p.source", "q.moved", w, nil)
	c.NoError(err, "move")
	c.Eq(src.Version+1, moved.Version, "move advances source version")
	_, err = st.MemoryByID(humanMemoryContext(ctx, owner), owner, src.ID)
	c.True(errors.Is(err, recall.ErrNotFound), "source tombstoned: %v", err)
	for _, dst := range []recall.Memory{copied, moved} {
		c.True(src.ID != dst.ID, "new row")
		c.Eq(src.Body, dst.Body, "body")
		c.Eq(string(src.Meta), string(dst.Meta), "metadata")
		c.True(dst.VerifiedAt != nil && dst.VerifiedAt.After(*src.VerifiedAt), "target verification refreshed")
		c.True(src.ValidUntil.Equal(*dst.ValidUntil), "expiry")
		c.Nil(dst.ReadAt, "new row unread")
		c.Eq(w.ChildID, dst.UpdatedByChildID, "writer child")
		c.Eq(w.ConversationID, dst.UpdatedByConversationID, "writer conversation")
	}
}

func TestMemoryDeleteTreeTombstones(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	other := insertUser(t, st.pool, "other")
	root := writeTestMemory(t, st, owner, recall.Memory{Path: "p.root"}, recall.PutOpts{})
	writeTestMemory(t, st, owner, recall.Memory{Path: "p.a.child"}, recall.PutOpts{})
	writeTestMemory(t, st, owner, recall.Memory{Path: "pp.not-descendant"}, recall.PutOpts{})
	writeTestMemory(t, st, other, recall.Memory{Path: "p.root"}, recall.PutOpts{})
	ctx := t.Context()
	zero, one, two, negative := int32(0), int32(1), int32(2), int32(-1)
	for _, expected := range []*int32{nil, &negative} {
		_, err := st.DeleteMemoryTree(humanMemoryContext(ctx, owner), owner, "p", expected)
		c.ErrorIs(err, recall.ErrExpectedCount)
	}
	n, err := st.DeleteMemoryTree(humanMemoryContext(ctx, owner), owner, "p", &zero)
	c.NoError(err)
	c.Eq(int32(0), n.Deleted)
	c.NotNil(n.ActualCount)
	c.Eq(int64(2), *n.ActualCount)
	readTestMemory(t, st, owner, "p", "root")
	readTestMemory(t, st, owner, "p.a", "child")
	n, err = st.DeleteMemoryTree(humanMemoryContext(ctx, owner), owner, "p", &two)
	c.NoError(err, "delete subtree")
	c.Eq(int32(2), n.Deleted, "root and child only")
	c.Nil(n.ActualCount)
	var tombstoned bool
	c.NoError(st.pool.QueryRow(t.Context(), `SELECT deleted_at IS NOT NULL FROM conversations.memory WHERE id = $1::uuid`, root.ID).Scan(&tombstoned), "old row retained")
	c.True(tombstoned, "old row tombstoned")
	n, err = st.DeleteMemoryTree(humanMemoryContext(ctx, owner), owner, "p", &one)
	c.NoError(err)
	c.NotNil(n.ActualCount)
	c.Eq(int64(0), *n.ActualCount)
	n, err = st.DeleteMemoryTree(humanMemoryContext(ctx, owner), owner, "p", &zero)
	c.NoError(err, "repeat delete")
	c.Eq(int32(0), n.Deleted, "no live rows left")
	c.Nil(n.ActualCount)
	readTestMemory(t, st, other, "p", "root")
	readTestMemory(t, st, owner, "pp", "not-descendant")
}

func TestMemoryDeleteByIDOwnerScoped(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	other := insertUser(t, st.pool, "other")
	m := recall.Memory{Path: "p.n"}
	own := writeTestMemory(t, st, owner, m, recall.PutOpts{})
	foreign := writeTestMemory(t, st, other, m, recall.PutOpts{})
	keys, err := st.DeleteMemoriesByID(humanMemoryContext(t.Context(), owner), owner, []string{foreign.ID, "malformed", strings.ReplaceAll(own.ID, "-", ""), own.ID, uuid.NewString()})
	c.NoError(err, "delete by ID")
	c.EqDiff([]recall.MemoryKey{{Path: "p.n"}}, keys, "only own live row")
	c.Eq(foreign.ID, readTestMemory(t, st, other, "p", "n").ID, "other owner still live")
	_, err = st.MemoryByID(humanMemoryContext(t.Context(), owner), owner, own.ID)
	c.True(errors.Is(err, recall.ErrNotFound), "own row gone: %v", err)
}

func TestMemoryWriterRecorded(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	w := recall.Writer{ChildID: "c_Writer", ConversationID: uuid.NewString()}
	m := recall.Memory{Path: "p.n", Body: "first"}
	first := writeTestMemory(t, st, owner, m, recall.PutOpts{Writer: w})
	c.Eq(w.ChildID, first.UpdatedByChildID, "child writer")
	c.Eq(w.ConversationID, first.UpdatedByConversationID, "conversation writer")
	m.Body = "user edit"
	out := writeTestMemory(t, st, owner, m, recall.PutOpts{})
	var absent bool
	c.NoError(st.pool.QueryRow(t.Context(), `SELECT updated_by_child_id IS NULL AND updated_by_conversation_id IS NULL FROM conversations.memory WHERE id = $1::uuid`, out.ID).Scan(&absent), "writer columns")
	c.True(absent, "user write clears writer columns to SQL NULL")
}

func assertMemorySearch(t *testing.T, st *Store, q recall.SearchQuery, want ...recall.Memory) {
	t.Helper()
	for _, mode := range []string{"BM25", "vector"} {
		t.Run(mode, func(t *testing.T) {
			c := assert.NewAborting(t)
			var hits []recall.Hit
			var err error
			if mode == "BM25" {
				hits, err = st.SearchBM25(humanMemoryContext(t.Context(), q.MemoryOwner), q, recall.SourceMemory)
			} else {
				hits, err = st.SearchVector(humanMemoryContext(t.Context(), q.MemoryOwner), q, recall.SourceMemory, "mx", []float32{1, 2, 3})
			}
			c.NoError(err, "search")
			c.Eq(len(want), len(hits), "matching hit count")
			byID := make(map[string]recall.Hit, len(hits))
			for _, h := range hits {
				byID[h.ID] = h
			}
			for _, m := range want {
				hit, ok := byID[recall.HitID(recall.SourceMemory, m.ID)]
				c.True(ok, "expected %s", recall.Leaf(m.Path))
				c.True(m.UpdatedAt.Equal(hit.UpdatedAt) && hit.When.Equal(hit.UpdatedAt), "updated_at on %s", recall.Leaf(m.Path))
				c.EqDeep(m.VerifiedAt, hit.VerifiedAt, "verified_at on %s", recall.Leaf(m.Path))
				c.EqDeep(m.ValidUntil, hit.ValidUntil, "valid_until on %s", recall.Leaf(m.Path))
			}
			rowsPage, err := st.MemoryTree(humanMemoryContext(t.Context(), q.MemoryOwner), q.MemoryOwner, "p", recall.TreeOpts{})
			rows := rowsPage.Rows
			c.NoError(err, "inspect read timestamps")
			for _, row := range rows {
				c.Nil(row.ReadAt, "search must not refresh read_at")
			}
		})
	}
}

func searchTestMemory(t *testing.T, st *Store, owner, name, meta string, expiry *time.Time) recall.Memory {
	t.Helper()
	m := writeTestMemory(t, st, owner, recall.Memory{Path: "p." + name, Body: "quartermaster notes", Meta: json.RawMessage(meta), ValidUntil: expiry}, recall.PutOpts{})
	setEmbedding(t, st.pool, "conversations.memory", m.ID, "mx", "[1,2,3]")
	return m
}

func TestSearchMemoryMetaContainment(t *testing.T) {
	st, owner := memoryFixture(t)
	match := searchTestMemory(t, st, owner, "match", `{"nested":{"team":"red","zone":1}}`, nil)
	searchTestMemory(t, st, owner, "miss", `{"nested":{"team":"blue"}}`, nil)
	assertMemorySearch(t, st, recall.SearchQuery{MemoryOwner: owner, Text: "quartermaster", Meta: json.RawMessage(`{"nested":{"team":"red"}}`)}, match)
}

func TestSearchMemoryExcludeExpired(t *testing.T) {
	st, owner := memoryFixture(t)
	expired := searchTestMemory(t, st, owner, "expired", "{}", ago(time.Hour))
	future := searchTestMemory(t, st, owner, "future", "{}", ago(-time.Hour))
	unset := searchTestMemory(t, st, owner, "unset", "{}", nil)
	q := recall.SearchQuery{MemoryOwner: owner, Text: "quartermaster"}
	assertMemorySearch(t, st, q, expired, future, unset)
	q.ExcludeExpired = true
	assertMemorySearch(t, st, q, future, unset)
}

func TestSearchMemoryVerifiedSince(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	ctx := t.Context()
	confirmed := searchTestMemory(t, st, owner, "confirmed", "{}", nil)
	fallback := searchTestMemory(t, st, owner, "recent-unverified", "{}", nil)
	stale := searchTestMemory(t, st, owner, "stale", "{}", nil)
	staleVerification := searchTestMemory(t, st, owner, "stale-verification", "{}", nil)
	old := ago(2 * time.Hour)
	_, err := st.pool.Exec(ctx, `UPDATE conversations.memory SET verified_at = NULL, updated_at = CASE WHEN id = $1::uuid THEN updated_at ELSE $2 END WHERE id = ANY($3::text[]::uuid[])`, fallback.ID, old, []string{stale.ID, confirmed.ID, fallback.ID})
	c.NoError(err, "seed legacy null verifications and age two updates")
	fallback.VerifiedAt = nil
	_, err = st.pool.Exec(ctx, `UPDATE conversations.memory SET verified_at = $1 WHERE id = $2::uuid`, old, staleVerification.ID)
	c.NoError(err, "age verification while keeping update recent")
	confirmed, err = st.VerifyMemory(humanMemoryContext(ctx, owner), owner, "p."+recall.Leaf(confirmed.Path))
	c.NoError(err, "confirm old memory")
	q := recall.SearchQuery{MemoryOwner: owner, Text: "quartermaster", VerifiedSince: ago(time.Hour)}
	t.Run("before-rewrite", func(t *testing.T) { assertMemorySearch(t, st, q, confirmed, fallback) })
	rewritten := writeTestMemory(t, st, owner, recall.Memory{Path: "p." + recall.Leaf(staleVerification.Path), Body: "quartermaster revised"}, recall.PutOpts{})
	setEmbedding(t, st.pool, "conversations.memory", rewritten.ID, "mx", "[1,2,3]")
	c.True(rewritten.VerifiedAt != nil && rewritten.VerifiedAt.After(*q.VerifiedSince), "rewrite refreshes verification")
	t.Run("after-rewrite", func(t *testing.T) { assertMemorySearch(t, st, q, confirmed, fallback, rewritten) })
}

func TestMemoryLegacyOversizedBody(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	ctx := t.Context()
	body := strings.Repeat("x", recall.MemoryBodyMaxBytes+1)

	// Simulate pre-cap rows in this isolated test database. Install them
	// and re-enable enforcement in the same transaction, before exercising
	// any store operation.
	tx, err := st.pool.Begin(ctx)
	c.NoError(err, "begin legacy fixture")
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, `ALTER TABLE conversations.memory DISABLE TRIGGER memory_body_cap`)
	c.NoError(err, "temporarily bypass cap for legacy fixture")
	_, err = tx.Exec(ctx, `INSERT INTO conversations.memory (owner_user_id, path, body)
  VALUES ($1::uuid, 'legacy.single'::ltree, $2), ($1::uuid, 'legacy.sub.tree'::ltree, $2), ($1::uuid, 'repair.shrink'::ltree, $2)`, owner, body)
	c.NoError(err, "write legacy rows")
	_, err = tx.Exec(ctx, `ALTER TABLE conversations.memory ENABLE TRIGGER memory_body_cap`)
	c.NoError(err, "restore cap enforcement")
	c.NoError(tx.Commit(ctx), "commit legacy fixture")

	_, err = st.pool.Exec(ctx, `INSERT INTO conversations.memory (owner_user_id, path, body)
  VALUES ($1::uuid, 'legacy.oversized-new'::ltree, $2)`, owner, body)
	var pgErr *pgconn.PgError
	c.True(errors.As(err, &pgErr) && pgErr.Code == "23514", "database refuses new oversized body: %v", err)

	var meta string
	c.NoError(st.pool.QueryRow(ctx, `UPDATE conversations.memory SET body = body, meta = '{"raw": true}' WHERE owner_user_id = $1::uuid AND subpath(path, -1)::text= 'single' RETURNING meta::text`, owner).Scan(&meta), "raw UPDATE with unchanged oversized body")
	c.Eq(`{"raw": true}`, meta, "raw metadata update landed")
	_, err = st.pool.Exec(ctx, `UPDATE conversations.memory SET body = body || 'x' WHERE owner_user_id = $1::uuid AND subpath(path, -1)::text= 'single'`, owner)
	c.True(errors.As(err, &pgErr) && pgErr.Code == "23514", "database refuses changed oversized body: %v", err)

	initialPage, err := st.MemoryTree(humanMemoryContext(ctx, owner), owner, "legacy", recall.TreeOpts{})

	initial := initialPage.Rows
	c.NoError(err, "list legacy rows")
	c.Eq(2, len(initial), "both legacy rows present")
	c.Nil(initial[0].ReadAt, "legacy row was unread")
	read := readTestMemory(t, st, owner, "legacy", "single")
	c.Eq(body, read.Body, "legacy body remains readable")
	c.NotNil(read.ReadAt, "direct read refreshed read_at")
	byID, err := st.MemoryByID(humanMemoryContext(ctx, owner), owner, initial[1].ID)
	c.NoError(err, "read second legacy memory by ID")
	c.Eq(body, byID.Body, "legacy body readable by ID")
	c.NotNil(byID.ReadAt, "ID read refreshed read_at")
	verified, err := st.VerifyMemory(humanMemoryContext(ctx, owner), owner, "legacy.single")
	c.NoError(err, "verify legacy empty timestamp")
	c.NotNil(verified.VerifiedAt, "legacy row confirmed")
	c.Eq(read.Version, verified.Version, "verify leaves version alone")

	w := recall.Writer{}
	_, err = st.PutMemory(humanMemoryContext(ctx, owner), owner, verified, recall.PutOpts{})
	c.True(errors.Is(err, recall.ErrBodyTooLarge), "identical oversized put refused: %v", err)
	_, err = st.EditMemory(humanMemoryContext(ctx, owner), owner, "legacy.single", body, "y"+body[1:], w)
	c.True(errors.Is(err, recall.ErrBodyTooLarge), "oversized edit refused: %v", err)
	_, err = st.AppendMemory(humanMemoryContext(ctx, owner), owner, "legacy.single", "extra", w)
	c.True(errors.Is(err, recall.ErrBodyTooLarge), "oversized append refused: %v", err)
	t.Run("move", func(t *testing.T) {
		_, err := st.MoveMemory(humanMemoryContext(ctx, owner), owner, "legacy.single", "destination.moved", w, nil)
		assert.NewAborting(t).ErrorIs(err, recall.ErrBodyTooLarge, "oversized move refused before SQL")
	})
	t.Run("copy", func(t *testing.T) {
		_, err := st.CopyMemory(humanMemoryContext(ctx, owner), owner, "legacy.single", "destination.copied", w)
		assert.NewAborting(t).ErrorIs(err, recall.ErrBodyTooLarge, "oversized copy refused before SQL")
	})
	c.EqDeep(verified, readTestMemory(t, st, owner, "legacy", "single"), "refusals leave source unchanged")
	destPage, err := st.MemoryTree(humanMemoryContext(ctx, owner), owner, "destination", recall.TreeOpts{})
	dest := destPage.Rows
	c.NoError(err, "inspect refused destinations")
	c.Eq(0, len(dest), "no destination ever inserted")

	repaired, err := st.EditMemory(humanMemoryContext(ctx, owner), owner, "repair.shrink", body, body[1:], w)
	c.NoError(err, "edit can shrink a legacy body to the cap")
	c.Eq(body[1:], repaired.Body, "shorter body")
	c.Eq(int64(2), repaired.Version, "repair advances version")

	c.NoError(st.DeleteMemory(humanMemoryContext(ctx, owner), owner, "legacy.single"), "tombstone oversized row")
	count, err := st.DeleteMemoryTree(humanMemoryContext(ctx, owner), owner, "legacy", new(int32(1)))
	c.NoError(err, "tombstone oversized descendant")
	c.Eq(int32(1), count.Deleted, "only the remaining descendant was live")
	for _, m := range initial {
		var tombstoned bool
		c.NoError(st.pool.QueryRow(ctx, `SELECT deleted_at IS NOT NULL FROM conversations.memory WHERE id = $1::uuid`, m.ID).Scan(&tombstoned), "legacy row retained")
		c.True(tombstoned, "legacy row tombstoned")
	}
}

func TestMemoryLegacyChildPaths(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	ctx := t.Context()
	_, err := st.pool.Exec(ctx, `INSERT INTO conversations.memory (owner_user_id, path, body)
 VALUES ($1::uuid, 'child.root.note'::ltree, 'quartermaster'), ($1::uuid, 'child.notes.legacy'::ltree, 'quartermaster')`, owner)
	c.NoError(err, "seed legacy child paths")
	root := readTestMemory(t, st, owner, "child.root.note")
	legacy := readTestMemory(t, st, owner, "child.notes", "legacy")
	for _, m := range []recall.Memory{root, legacy} {
		_, err := st.PutMemory(humanMemoryContext(ctx, owner), owner, m, recall.PutOpts{})
		c.ErrorIs(err, recall.ErrInvalidPath, "put rejects legacy write destination %s", m.Path)
		_, err = st.AppendMemory(humanMemoryContext(ctx, owner), owner, testSiblingKey(m.Path, "missing"), "new", recall.Writer{})
		c.ErrorIs(err, recall.ErrInvalidPath, "append cannot create there")
		_, err = st.CopyMemory(humanMemoryContext(ctx, owner), owner, m.Path, testSiblingKey(m.Path, "copied"), recall.Writer{})
		c.ErrorIs(err, recall.ErrInvalidPath, "copy refuses legacy destination")
		_, err = st.MoveMemory(humanMemoryContext(ctx, owner), owner, m.Path, testSiblingKey(m.Path, "moved"), recall.Writer{}, nil)
		c.ErrorIs(err, recall.ErrInvalidPath, "move refuses legacy destination")
	}
	valid := writeTestMemory(t, st, owner, recall.Memory{Path: "child.c_Valid.new", Body: "quartermaster"}, recall.PutOpts{})
	rowsPage, err := st.MemoryTree(humanMemoryContext(ctx, owner), owner, "child", recall.TreeOpts{})
	rows := rowsPage.Rows
	c.NoError(err, "bare child tree prefix")
	c.Eq(3, len(rows), "lists both legacy entries and the new child")
	paths, err := st.MemoryPaths(humanMemoryContext(ctx, owner), owner, "child", 0)
	c.NoError(err, "bare child path prefix")
	c.Eq(6, len(paths), "all three paths and their parent nodes")
	for _, m := range []recall.Memory{root, legacy, valid} {
		setEmbedding(t, st.pool, "conversations.memory", m.ID, "mx", "[1,2,3]")
	}
	q := recall.SearchQuery{MemoryOwner: owner, Under: "child", Text: "quartermaster"}
	t.Run("search-root", func(t *testing.T) { assertMemorySearch(t, st, q, root, legacy, valid) })
	q.Under = "child.notes"
	t.Run("search-legacy", func(t *testing.T) { assertMemorySearch(t, st, q, legacy) })
	_, err = st.EditMemory(humanMemoryContext(ctx, owner), owner, legacy.Path, "quartermaster", "revised", recall.Writer{})
	c.NoError(err, "edit existing legacy entry")
	appended, err := st.AppendMemory(humanMemoryContext(ctx, owner), owner, legacy.Path, "extra", recall.Writer{})
	c.NoError(err, "append existing legacy entry")
	c.Eq("revised\nextra", appended.Body, "body updated")
	_, err = st.VerifyMemory(humanMemoryContext(ctx, owner), owner, legacy.Path)
	c.NoError(err, "verify legacy entry")
	_, err = st.CopyMemory(humanMemoryContext(ctx, owner), owner, legacy.Path, testSiblingKey(valid.Path, "copied"), recall.Writer{})
	c.NoError(err, "copy legacy source to valid destination")
	_, err = st.MoveMemory(humanMemoryContext(ctx, owner), owner, root.Path, testSiblingKey(valid.Path, "moved"), recall.Writer{}, nil)
	c.NoError(err, "move legacy source to valid destination")
	c.NoError(st.DeleteMemory(humanMemoryContext(ctx, owner), owner, legacy.Path), "delete legacy entry by key")
	n, err := st.DeleteMemoryTree(humanMemoryContext(ctx, owner), owner, "child", new(int32(3)))
	c.NoError(err, "bare child deletion prefix")
	c.Eq(int32(3), n.Deleted, "tombstoned remaining child entries")
}

func TestMemoryExpiryReplacementAndPreservation(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	ctx := t.Context()
	m := recall.Memory{Path: "p.n", Body: "one", ValidUntil: ago(-time.Hour)}
	first := writeTestMemory(t, st, owner, m, recall.PutOpts{})
	ageVerification := func() *time.Time {
		old := ago(time.Hour)
		_, err := st.pool.Exec(ctx, `UPDATE conversations.memory SET verified_at = $1 WHERE id = $2::uuid`, old, first.ID)
		c.NoError(err, "age previous verification")
		return old
	}
	old := ageVerification()
	edited, err := st.EditMemory(humanMemoryContext(ctx, owner), owner, m.Path, "one", "two", recall.Writer{})
	c.NoError(err, "edit")
	c.EqDeep(first.ValidUntil, edited.ValidUntil, "edit preserves expiry")
	c.True(edited.VerifiedAt != nil && edited.VerifiedAt.After(*old), "edit confirms")
	old = ageVerification()
	appended, err := st.AppendMemory(humanMemoryContext(ctx, owner), owner, m.Path, "three", recall.Writer{})
	c.NoError(err, "append")
	c.EqDeep(first.ValidUntil, appended.ValidUntil, "append preserves expiry")
	c.True(appended.VerifiedAt != nil && appended.VerifiedAt.After(*old), "append confirms")
	verified, err := st.VerifyMemory(humanMemoryContext(ctx, owner), owner, m.Path)
	c.NoError(err, "verify")
	c.EqDeep(first.ValidUntil, verified.ValidUntil, "verify preserves expiry")
	old = ageVerification()
	m.Body, m.ValidUntil = appended.Body, nil
	cleared := writeTestMemory(t, st, owner, m, recall.PutOpts{})
	c.Nil(cleared.ValidUntil, "omitting expiry clears it")
	c.Eq(verified.Version+1, cleared.Version, "expiry-only change advances version")
	c.True(cleared.VerifiedAt != nil && cleared.VerifiedAt.After(*old), "expiry-only put confirms")
}

func TestMemoryDeleteTreePreservesConcurrentInsert(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	original := writeTestMemory(t, st, owner, recall.Memory{Path: "p.original"}, recall.PutOpts{})
	writer, err := st.pool.Begin(ctx)
	c.NoError(err)
	defer func() { _ = writer.Rollback(context.Background()) }()
	_, err = writer.Exec(ctx, `SELECT id FROM conversations.memory WHERE id = $1::uuid FOR UPDATE`, original.ID)
	c.NoError(err)
	// The insert must commit after the SELECT snapshot, but before an
	// incorrect second scan of the subtree would run.
	done := waitForMemoryTreeDeleteLock(t, ctx, st, writer, owner, 1)
	_, err = writer.Exec(ctx, `INSERT INTO conversations.memory (owner_user_id, path, body)
   VALUES ($1::uuid, 'p.child.concurrent'::ltree, 'new')`, owner)
	c.NoError(err)
	c.NoError(writer.Commit(ctx))
	got := <-done
	c.NoError(got.err)
	c.Eq(int32(1), got.Deleted)
	c.Nil(got.ActualCount)
	_, err = st.GetMemory(humanMemoryContext(ctx, owner), owner, "p.original")
	c.ErrorIs(err, recall.ErrNotFound)
	readTestMemory(t, st, owner, "p.child", "concurrent")
}

func TestMemoryDeleteTreeRejectsConcurrentRemoval(t *testing.T) {
	for _, tc := range []struct{ name, update string }{
		{"tombstone", `UPDATE conversations.memory SET deleted_at = now() WHERE id = $1::uuid`},
		{"move out", `UPDATE conversations.memory SET path = 'outside.moved'::ltree WHERE id = $1::uuid`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			st, owner := memoryFixture(t)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			removed := writeTestMemory(t, st, owner, recall.Memory{Path: "p.selected"}, recall.PutOpts{})
			sibling := writeTestMemory(t, st, owner, recall.Memory{Path: "p.child.sibling"}, recall.PutOpts{})
			writer, err := st.pool.Begin(ctx)
			c.NoError(err)
			defer func() { _ = writer.Rollback(context.Background()) }()
			_, err = writer.Exec(ctx, `SELECT id FROM conversations.memory WHERE id = $1::uuid FOR UPDATE`, removed.ID)
			c.NoError(err)
			done := waitForMemoryTreeDeleteLock(t, ctx, st, writer, owner, 2)
			_, err = writer.Exec(ctx, tc.update, removed.ID)
			c.NoError(err)
			c.NoError(writer.Commit(ctx))
			got := <-done
			c.NoError(got.err)
			c.NotNil(got.ActualCount, "the sibling alone remains after the locked row stops matching")
			c.Eq(int64(1), *got.ActualCount)
			c.Eq(int32(0), got.Deleted)
			c.Eq(sibling.ID, readTestMemory(t, st, owner, sibling.Path).ID)
		})
	}
}

type memoryTreeDeleteOutcome struct {
	recall.DeleteTreeResult
	err error
}

// waitForMemoryTreeDeleteLock starts deletion and returns once Postgres
// reports it waiting on the writer transaction. The probe checks the blocker,
// not the SQL text, so the tests must discriminate the behavior after release.
func waitForMemoryTreeDeleteLock(t *testing.T, ctx context.Context, st *Store, writer pgx.Tx, owner string, expected int32) <-chan memoryTreeDeleteOutcome {
	t.Helper()
	c := assert.NewAborting(t)
	done := make(chan memoryTreeDeleteOutcome, 1)
	go func() {
		res, err := st.DeleteMemoryTree(humanMemoryContext(ctx, owner), owner, "p", &expected)
		done <- memoryTreeDeleteOutcome{res, err}
	}()
	for {
		var waiting bool
		err := writer.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_locks
      WHERE locktype = 'transactionid' AND NOT granted
        AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))`).Scan(&waiting)
		c.NoError(err)
		if waiting {
			break
		}
		select {
		case got := <-done:
			c.True(false, "delete did not wait for the selected row lock: %+v", got)
		case <-time.After(10 * time.Millisecond):
		case <-ctx.Done():
			c.NoError(ctx.Err(), "waiting for Postgres lock")
		}
	}
	return done
}

func TestMemoryPathsIncludesTaskScopes(t *testing.T) {
	a := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	ctx := t.Context()
	other := insertUser(t, st.pool, "foreign-task-owner")
	store := tasksdb.NewPostgresStore(st.pool)
	add := func(owner, scope string, n int) {
		items := make([]tasks.NewTask, n)
		for i := range items {
			items[i].Content = "work"
		}
		_, err := store.Add(ctx, tasks.Ledger{OwnerUserID: owner, Scope: scope}, "", items)
		a.NoError(err)
	}
	add(owner, "p", 1)
	add(owner, "p.a.deep.ledger", 2)
	add(owner, "p.a.deep.second", 1)
	add(owner, "p.b", 2)
	add(other, "p.a.deep.ledger", 5)
	add(other, "p.secret", 1)
	add("", "p.unowned", 1)
	writeTestMemory(t, st, owner, recall.Memory{Path: "p.preview"}, recall.PutOpts{})
	writeTestMemory(t, st, owner, recall.Memory{Path: "p.b.one"}, recall.PutOpts{})
	writeTestMemory(t, st, owner, recall.Memory{Path: "p.b.two"}, recall.PutOpts{})
	writeTestMemory(t, st, owner, recall.Memory{Path: "p.b.deeper.three"}, recall.PutOpts{})

	type counts struct {
		Path            string
		Memories, Tasks int
	}
	check := func(rows []recall.PathCount, want ...counts) {
		t.Helper()
		got := make([]counts, 0, len(rows))
		for _, p := range rows {
			got = append(got, counts{p.Path, p.Memories, p.Tasks})
			a.False(p.UpdatedAt.IsZero(), p.Path)
		}
		a.EqDiff(want, got)
	}
	legacy, err := st.MemoryPaths(humanMemoryContext(ctx, owner), owner, "p", 0)
	a.NoError(err)
	check(legacy, counts{"p.a", 0, 3}, counts{"p.a.deep", 0, 3}, counts{"p.a.deep.ledger", 0, 2}, counts{"p.a.deep.second", 0, 1}, counts{"p.b", 3, 2}, counts{"p.b.deeper", 1, 0}, counts{"p.b.deeper.three", 1, 0}, counts{"p.b.one", 1, 0}, counts{"p.b.two", 1, 0}, counts{"p.preview", 1, 0})
	legacy, err = st.MemoryPaths(humanMemoryContext(ctx, owner), owner, "p", 1)
	a.NoError(err)
	check(legacy, counts{"p.a", 0, 3}, counts{"p.b", 3, 2}, counts{"p.preview", 1, 0})
	o := recall.PathsOpts{Children: true, Limit: 1}
	first, err := st.MemoryPathsPage(humanMemoryContext(ctx, owner), owner, "p", o)
	a.NoError(err)
	check(first.Paths, counts{"p.a", 0, 3})
	a.NotEq("", first.NextPageToken)
	o.PageToken = first.NextPageToken
	_, err = st.MemoryPathsPage(humanMemoryContext(ctx, other), other, "p", o)
	a.ErrorIs(err, recall.ErrTreePage)
	next, err := st.MemoryPathsPage(humanMemoryContext(ctx, owner), owner, "p", o)
	a.NoError(err)
	check(next.Paths, counts{"p.b", 3, 2})
	o.PageToken = next.NextPageToken
	last, err := st.MemoryPathsPage(humanMemoryContext(ctx, owner), owner, "p", o)
	a.NoError(err)
	check(last.Paths, counts{"p.preview", 1, 0})
	a.True(last.Paths[0].Memory)
	a.Eq("", last.NextPageToken)
	root, err := st.MemoryPathsPage(humanMemoryContext(ctx, owner), owner, "", recall.PathsOpts{Children: true})
	a.NoError(err)
	check(root.Paths, counts{"p", 4, 6})
	first, err = st.MemoryPathsPage(humanMemoryContext(ctx, owner), owner, "p.a", recall.PathsOpts{Limit: 1})
	a.NoError(err)
	check(first.Paths, counts{"p.a.deep", 0, 3})
	a.NotEq("", first.NextPageToken)
	next, err = st.MemoryPathsPage(humanMemoryContext(ctx, owner), owner, "p.a", recall.PathsOpts{Limit: 1, PageToken: first.NextPageToken})
	a.NoError(err)
	check(next.Paths, counts{"p.a.deep.ledger", 0, 2})
	last, err = st.MemoryPathsPage(humanMemoryContext(ctx, owner), owner, "p.a", recall.PathsOpts{Limit: 1, PageToken: next.NextPageToken})
	a.NoError(err)
	check(last.Paths, counts{"p.a.deep.second", 0, 1})
	a.Eq("", last.NextPageToken)
}

func testSiblingKey(path, leaf string) string {
	return path[:strings.LastIndexByte(path, '.')+1] + leaf
}

func TestMemoryLegacyChildBulkDelete(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	h := humanMemoryContext(t.Context(), owner)
	a := recall.WithActor(t.Context(), recall.Actor{Kind: recall.ActorTopLevelAgent, OwnerUserID: owner})
	const byID = "child.old.fact"
	const byTree = "child.old.sub.fact"
	_, err := st.pool.Exec(h, `INSERT INTO conversations.memory (owner_user_id, path, body)
 VALUES ($1::uuid, $2::ltree, 'bulk'), ($1::uuid, $3::ltree, 'tree')`, owner, byID, byTree)
	c.NoError(err)
	m := readTestMemory(t, st, owner, byID)
	keys, err := st.DeleteMemoriesByID(a, owner, []string{m.ID})
	c.NoError(err)
	c.EqDeep([]recall.MemoryKey{{Path: byID}}, keys)
	result, err := st.DeleteMemoryTree(a, owner, "child.old.sub", new(int32(1)))
	c.NoError(err)
	c.Eq(int32(1), result.Deleted)

	for _, key := range []string{"user.auto-load.rule", "projects.one.identity"} {
		protected := writeTestMemory(t, st, owner, recall.Memory{Path: key, Body: "protected"}, recall.PutOpts{})
		_, err := st.DeleteMemoriesByID(a, owner, []string{protected.ID})
		c.ErrorIs(err, recall.ErrProtectedMemory, key)
		_, err = st.DeleteMemoryTree(a, owner, key, new(int32(1)))
		c.ErrorIs(err, recall.ErrProtectedMemory, key)
	}
	_, err = st.DeleteMemoryTree(a, owner, "child.c_valid", new(int32(0)))
	c.ErrorIs(err, recall.ErrProtectedMemory, "namespace endpoint")
}
