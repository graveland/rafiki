package memwatchdb_test

import (
	"context"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/recall"

	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/memwatchdb"
	"go.graveland.dev/rafiki/pkg/store"
)

func watchFixture(t *testing.T) (*memwatchdb.Store, string, string) {
	t.Helper()
	ck := assert.NewAborting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		ck.Eq("", os.Getenv("RAFIKI_REQUIRE_DB"), "RAFIKI_TEST_DSN is required")
		t.Skip("RAFIKI_TEST_DSN not set")
	}
	ctx := t.Context()
	admin, err := pgxpool.New(ctx, dsn)
	ck.NoError(err)
	t.Cleanup(admin.Close)
	name := fmt.Sprintf("rafiki_memwatch_%d", time.Now().UnixNano())
	_, err = admin.Exec(ctx, "CREATE DATABASE "+name)
	ck.NoError(err)
	t.Cleanup(func() {
		_, err := admin.Exec(context.Background(), "DROP DATABASE "+name+" WITH (FORCE)")
		assert.NewCollecting(t).NoError(err)
	})
	cfg, err := pgxpool.ParseConfig(dsn)
	ck.NoError(err)
	cfg.ConnConfig.Database = name
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	ck.NoError(err)
	t.Cleanup(pool.Close)
	ck.NoError(store.Migrate(ctx, pool))
	var owner, other string
	for i, dest := range []*string{&owner, &other} {
		ck.NoError(pool.QueryRow(ctx, `INSERT INTO conversations.users (username, token_sha256) VALUES ($1, $1) RETURNING id::text`, fmt.Sprintf("owner%d", i)).Scan(dest))
	}
	return memwatchdb.New(pool), owner, other
}

func TestWatchMatchOwnerScoped(t *testing.T) {
	ck := assert.NewAborting(t)
	st, owner, other := watchFixture(t)
	ctx := t.Context()
	for _, prefix := range []string{"project", "project.topic"} {
		_, err := st.Add(ctx, owner, "c_one", prefix)
		ck.NoError(err)
	}
	_, err := st.Add(ctx, other, "c_two", "project")
	ck.NoError(err)
	got, err := st.Match(ctx, owner, "project.topic")
	ck.NoError(err)
	ck.EqDiff([]string{"c_one"}, got, "deduplicate and scope by owner")
	got, err = st.Match(ctx, owner, "projectx.topic")
	ck.NoError(err)
	ck.Len(got, 0, "compare whole labels")
}

func TestWatchAddIdempotent(t *testing.T) {
	ck := assert.NewAborting(t)
	st, owner, _ := watchFixture(t)
	ctx := t.Context()
	a, err := st.Add(ctx, owner, "c_one", "a")
	ck.NoError(err)
	b, err := st.Add(ctx, owner, "c_one", "a")
	ck.NoError(err)
	ck.Eq(a, b)
	ck.NoError(st.Remove(ctx, "c_one", "a"))
	ck.NoError(st.Remove(ctx, "c_one", "a"))
	b, err = st.Add(ctx, owner, "c_one", "a")
	ck.NoError(err)
	ck.True(a.ID != b.ID, "a closed watch is not reopened")
}

func TestWatchCloseForChild(t *testing.T) {
	ck := assert.NewAborting(t)
	st, owner, _ := watchFixture(t)
	ctx := t.Context()
	for _, child := range []string{"c_one", "c_two"} {
		_, err := st.Add(ctx, owner, child, "a")
		ck.NoError(err)
	}
	ck.NoError(st.CloseForChild(ctx, "c_one"))
	watches, err := st.List(ctx, "c_one")
	ck.NoError(err)
	ck.Len(watches, 0)
	got, err := st.Match(ctx, owner, "a.b")
	ck.NoError(err)
	ck.EqDiff([]string{"c_two"}, got)
}

type boundWatch struct {
	st    *memwatchdb.Store
	owner string
}

func (b boundWatch) Add(ctx context.Context, prefix string) error {
	_, err := b.st.Add(ctx, b.owner, "c_one", prefix)
	return err
}
func (b boundWatch) Remove(ctx context.Context, prefix string) error {
	return b.st.Remove(ctx, "c_one", prefix)
}
func (b boundWatch) List(ctx context.Context) ([]string, error) {
	watches, err := b.st.List(ctx, "c_one")
	var prefixes []string
	for _, w := range watches {
		prefixes = append(prefixes, w.Prefix)
	}
	return prefixes, err
}

func TestMemoryWatchLegacyPrefixes(t *testing.T) {
	ck := assert.NewAborting(t)
	st, owner, _ := watchFixture(t)
	ctx := t.Context()
	verbs := make(map[string]tools.Tool)
	for _, bp := range tools.MemoryWatchBlueprints() {
		tool, err := bp.(tools.Materializer).Materialize(tools.ToolOpts{Watches: boundWatch{st, owner}})
		ck.NoError(err)
		verbs[bp.Name()] = tool
	}
	for _, prefix := range []string{"child", "child.legacy-name"} {
		input := tools.ToolInput(fmt.Sprintf(`{"prefix":%q}`, prefix))
		_, err := verbs["memory_watch"].Execute(ctx, input)
		ck.NoError(err)
		result, err := verbs["memory_watches"].Execute(ctx, tools.ToolInput(`{}`))
		ck.NoError(err)
		ck.Eq(fmt.Sprintf(`[%q]`, prefix), result.Text)
		got, err := st.Match(ctx, owner, "child.legacy-name.notes")
		ck.NoError(err)
		ck.EqDiff([]string{"c_one"}, got, "watch matches an event at a legacy path")
		_, err = verbs["memory_unwatch"].Execute(ctx, input)
		ck.NoError(err)
		got, err = st.Match(ctx, owner, "child.legacy-name.notes")
		ck.NoError(err)
		ck.Len(got, 0)
	}
}

func TestWatchMatchSubtreeRespectsOwnerAndLabelBoundaries(t *testing.T) {
	ck := assert.NewAborting(t)
	st, owner, other := watchFixture(t)
	ctx := t.Context()
	for _, tc := range []struct{ owner, child, prefix string }{
		{owner, "ancestor", "child"},
		{owner, "equal", "child.legacy-name"},
		{owner, "equal", "child.legacy-name.dedup"},
		{owner, "descendant", "child.legacy-name.notes"},
		{owner, "left-boundary", "child.legacy"},
		{owner, "right-boundary", "child.legacy-namex.notes"},
		{other, "foreign-ancestor", "child"},
		{other, "foreign-descendant", "child.legacy-name.notes"},
	} {
		_, err := st.Add(ctx, tc.owner, tc.child, tc.prefix)
		ck.NoError(err)
	}
	got, err := st.MatchSubtree(ctx, owner, "child.legacy-name")
	ck.NoError(err)
	slices.Sort(got)
	ck.EqDiff([]string{"ancestor", "descendant", "equal"}, got)
	got, err = st.Match(ctx, owner, "child.legacy-name")
	ck.NoError(err)
	slices.Sort(got)
	ck.EqDiff([]string{"ancestor", "equal"}, got, "ordinary writes don't match descendant prefixes")
}

func TestMemoryWatchRefusesSharedPrefixes(t *testing.T) {
	c := assert.NewAborting(t)
	store := memwatchdb.New(nil) // Refusal must precede any database effect.
	for _, prefix := range []string{"shared", "shared.x"} {
		_, err := store.Add(t.Context(), "owner", "c_child", prefix)
		c.ErrorIs(err, recall.ErrReservedPath)
		c.ErrorIs(store.Remove(t.Context(), "c_child", prefix), recall.ErrReservedPath)
	}
}
