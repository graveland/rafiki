// SPDX-License-Identifier: Apache-2.0

package mcpdefsdb

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/mcpdefs"
	"go.graveland.dev/rafiki/pkg/store"
	"go.graveland.dev/rafiki/pkg/users"
	"go.graveland.dev/rafiki/pkg/usersdb"

	"github.com/multigres/testkit/assert"
)

// These tests use the SHARED test database, which is not reset between runs
// and is served by the whole suite. Every test creates its own user and
// deletes what it inserted, so nothing asserts a global row count.

func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	return openTestPool(t, 0)
}

// openTestPool returns the shared test pool, with MaxConns overridden when
// maxConns is positive.
func openTestPool(t *testing.T, maxConns int32) *pgxpool.Pool {
	t.Helper()
	c := assert.NewAborting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		c.Eq("", os.Getenv("RAFIKI_REQUIRE_DB"), "RAFIKI_TEST_DSN not set but RAFIKI_REQUIRE_DB is")
		t.Skip("RAFIKI_TEST_DSN not set")
	}
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(dsn)
	c.NoError(err, "pgxpool.ParseConfig")
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	c.NoError(err, "pgxpool.NewWithConfig")
	t.Cleanup(pool.Close)
	c.NoError(store.Migrate(ctx, pool), "migrate the shared test database")
	return pool
}

// uniqueOwner creates a real conversations.users row (owner_user_id is a UUID
// foreign key) and removes every row the test created for it.
func uniqueOwner(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	c := assert.NewAborting(t)
	u, _, err := usersdb.NewPostgresStore(pool).Create(context.Background(),
		users.NewUser{Username: fmt.Sprintf("mcp_%s", uuid.NewString()[:8])})
	c.Require().NoError(err, "create user")
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = pool.Exec(ctx, `DELETE FROM conversations.mcp_definition WHERE owner_user_id = $1::uuid`, u.ID)
		_, _ = pool.Exec(ctx, `DELETE FROM conversations.mcp_tool_cache WHERE owner_key = $1`, u.ID)
		_, _ = pool.Exec(ctx, `DELETE FROM conversations.users WHERE id = $1::uuid`, u.ID)
	})
	return u.ID
}

// tombstoneOwner makes the users row a tombstone the way user removal does,
// without running any of the cleanup that follows it.
func tombstoneOwner(t *testing.T, pool *pgxpool.Pool, owner string) {
	t.Helper()
	_, err := pool.Exec(context.Background(),
		`UPDATE conversations.users SET deleted_at = now() WHERE id = $1::uuid`, owner)
	assert.NewAborting(t).NoError(err, "tombstone owner")
}

func httpDef(name string) mcpdefs.Definition {
	return mcpdefs.Definition{
		Name:   name,
		Method: mcpdefs.MethodHTTP,
		URL:    "https://mcp.example.com/mcp",
		Headers: map[string]string{
			"Authorization": "Bearer {secret:linear.token}",
		},
	}
}

func stdioDef(name string) mcpdefs.Definition {
	return mcpdefs.Definition{
		Name:       name,
		Method:     mcpdefs.MethodStdio,
		Argv:       []string{"hesabu", "mcp", "--stdio"},
		ExecutorID: "greyshift",
		Env:        map[string]string{"LINEAR_TOKEN": "{secret:linear.token}"},
	}
}

// jsonEq compares two JSON documents semantically; jsonb normalizes
// whitespace, so the stored text is not expected to match the input bytes.
func jsonEq(c *assert.C, want, got []byte, msg string) {
	c.Helper()
	var w, g any
	c.Require().NoError(json.Unmarshal(want, &w), "unmarshal wanted JSON")
	c.Require().NoError(json.Unmarshal(got, &g), "unmarshal stored JSON")
	c.EqDeep(w, g, msg)
}

func TestMcpdefsDBPutGetRoundTrip(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool)
	owner := uniqueOwner(t, pool)

	input := httpDef("linear-acme")
	stored, err := st.Put(ctx, owner, input)
	c.Require().NoError(err, "Put http")
	c.NotEmpty(stored.ID, "a new definition gets an id")
	c.Eq(owner, stored.Owner, "the stored owner")
	c.Eq("linear-acme", stored.Name, "the stored name")
	c.Eq(int64(1), stored.Version, "a new definition starts at version 1")
	c.Eq(mcpdefs.MethodHTTP, stored.Method, "the method round-trips")
	c.Eq(input.Digest(), stored.Digest(), "the digest survives the store round-trip")
	c.False(stored.UpdatedAt.IsZero(), "updated_at is set")
	c.EqDeep(input.Headers, stored.Headers, "header references round-trip")

	got, err := st.Get(ctx, owner, "linear-acme")
	c.Require().NoError(err, "Get")
	c.EqDeep(stored, got, "Get returns the stored definition")

	list, err := st.List(ctx, owner)
	c.Require().NoError(err, "List")
	c.Len(list, 1, "one live definition")
	c.EqDeep(stored, list[0], "List returns the stored definition")

	envInput := stdioDef("hesabu")
	envStored, err := st.Put(ctx, owner, envInput)
	c.Require().NoError(err, "Put stdio")
	c.EqDeep(envInput.Argv, envStored.Argv, "argv round-trips")
	c.EqDeep(envInput.Env, envStored.Env, "env references round-trip")
	c.False(envStored.Headers == nil, "an empty headers map reads back non-nil")
	c.Eq(envInput.Digest(), envStored.Digest(), "the stdio digest survives the store")

	stored2, err := st.Put(ctx, owner, envInput)
	c.Require().NoError(err, "Put stdio again")
	c.Eq(envStored.ID, stored2.ID, "the id is kept for the same exact name")
	c.Eq(int64(2), stored2.Version, "the version is bumped")
}

func TestMcpdefsDBPutValidatesFirst(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool)
	owner := uniqueOwner(t, pool)

	_, err := st.Put(ctx, owner, mcpdefs.Definition{
		Name: "no-executor", Method: mcpdefs.MethodStdio, Argv: []string{"cmd"},
	})
	c.ErrorContains(err, "a stdio server needs an executor", "an invalid definition is refused before the write")

	_, err = st.Put(ctx, "", httpDef("owner-missing"))
	c.Error(err, "an empty owner is refused")

	_, err = st.Get(ctx, owner, "no-executor")
	c.ErrorIs(err, ErrNotFound, "nothing was stored")

	list, err := st.List(ctx, owner)
	c.Require().NoError(err, "List")
	c.Len(list, 0, "the owner has no live definitions")
	c.False(list == nil, "List returns an empty non-nil slice")
}

func TestMcpdefsDBPutKeepsIDAndBumpsVersion(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool)
	owner := uniqueOwner(t, pool)

	first, err := st.Put(ctx, owner, httpDef("linear-acme"))
	c.Require().NoError(err, "first Put")

	edited := httpDef("linear-acme")
	edited.URL = "https://mcp.example.com/v2"
	edited.Headers = map[string]string{"X-Api-Key": "{secret:linear.key}"}
	second, err := st.Put(ctx, owner, edited)
	c.Require().NoError(err, "edit Put")
	c.Eq(first.ID, second.ID, "the id is stable across edits")
	c.Eq(int64(2), second.Version, "an edit bumps the version")
	c.Eq("https://mcp.example.com/v2", second.URL, "the edit is stored")
	c.NotEq(first.Digest(), second.Digest(), "the digest changes with the configuration")

	live, err := st.Get(ctx, owner, "linear-acme")
	c.Require().NoError(err, "Get after edit")
	c.EqDeep(second, live, "the stored row is the edited definition")
}

func TestMcpdefsDBNormalizedNameCollision(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool)
	owner := uniqueOwner(t, pool)

	first, err := st.Put(ctx, owner, httpDef("linear-acme"))
	c.Require().NoError(err, "Put linear-acme")

	_, err = st.Put(ctx, owner, httpDef("linear.acme"))
	c.ErrorIs(err, ErrNameTaken, "a name that normalizes alike is ErrNameTaken")

	_, err = st.Put(ctx, owner, httpDef("linear_acme"))
	c.ErrorIs(err, ErrNameTaken, "an underscore spelling collides too")

	// The original keeps its id, name and version.
	live, err := st.Get(ctx, owner, "linear-acme")
	c.Require().NoError(err, "Get the original")
	c.Eq(first.ID, live.ID, "the original id is unchanged")
	c.Eq("linear-acme", live.Name, "the original name is unchanged")
	c.Eq(int64(1), live.Version, "the refused writes changed nothing")

	count, err := liveCount(ctx, pool, owner)
	c.Require().NoError(err, "count live rows")
	c.Eq(1, count, "only one live row exists")
}

func liveCount(ctx context.Context, pool *pgxpool.Pool, owner string) (int, error) {
	var count int
	err := pool.QueryRow(ctx, `
		SELECT count(*) FROM conversations.mcp_definition
		WHERE owner_user_id = $1::uuid AND deleted_at IS NULL`, owner).Scan(&count)
	return count, err
}

func TestMcpdefsDBConcurrentNormalizedNameRace(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool)
	owner := uniqueOwner(t, pool)

	type result struct {
		d   mcpdefs.Definition
		err error
	}
	results := make(chan result, 20)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		name := "a-b"
		if i%2 == 1 {
			name = "a.b"
		}
		wg.Add(1)
		go func(name string) {
			defer wg.Done()
			<-start
			d, err := st.Put(ctx, owner, httpDef(name))
			results <- result{d: d, err: err}
		}(name)
	}
	close(start)
	wg.Wait()
	close(results)

	successes := 0
	taken := 0
	ids := map[string]bool{}
	names := map[string]bool{}
	for r := range results {
		if r.err != nil {
			c.ErrorIs(r.err, ErrNameTaken, "a losing name is ErrNameTaken")
			taken++
			continue
		}
		successes++
		ids[r.d.ID] = true
		names[r.d.Name] = true
	}
	c.True(successes > 0, "at least one write succeeds")
	c.Eq(20, successes+taken, "every write answered")
	c.Len(ids, 1, "every success names the same row")
	c.Len(names, 1, "every success uses the winning exact name")

	count, err := liveCount(ctx, pool, owner)
	c.Require().NoError(err, "count live rows")
	c.Eq(1, count, "20 concurrent Puts leave one live row")
}

func TestMcpdefsDBMaxLiveDefinitions(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool)
	owner := uniqueOwner(t, pool)

	for i := 0; i < 100; i++ {
		_, err := st.Put(ctx, owner, httpDef(fmt.Sprintf("srv%03d", i)))
		c.Require().NoError(err, "Put srv%03d", i)
	}
	_, err := st.Put(ctx, owner, httpDef("srv100"))
	c.ErrorIs(err, ErrTooMany, "the 101st live definition is refused")
	c.StrContains(err.Error(), "100", "the cap refusal states the limit")

	// Editing an existing definition stays allowed at the cap.
	edit := httpDef("srv000")
	edit.URL = "https://mcp.example.com/edited"
	updated, err := st.Put(ctx, owner, edit)
	c.Require().NoError(err, "edit at the cap")
	c.Eq(int64(2), updated.Version, "the edit bumped the version")

	c.Require().NoError(st.Delete(ctx, owner, "srv050"), "delete one definition")
	_, err = st.Put(ctx, owner, httpDef("srv100"))
	c.Require().NoError(err, "a new definition fits after a delete")

	count, err := liveCount(ctx, pool, owner)
	c.Require().NoError(err, "count live rows")
	c.Eq(100, count, "the owner holds 100 live definitions")
}

func TestMcpdefsDBRefusesTombstonedUser(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool)
	owner := uniqueOwner(t, pool)
	tombstoneOwner(t, pool, owner)

	_, err := st.Put(ctx, owner, httpDef("linear-acme"))
	c.Error(err, "a tombstoned owner is refused")
	c.StrContains(err.Error(), "deleted", "the refusal says the owner is deleted")

	count, err := liveCount(ctx, pool, owner)
	c.Require().NoError(err, "count live rows")
	c.Eq(0, count, "nothing was stored for the tombstoned owner")

	unknown := uuid.NewString()
	_, err = st.Put(ctx, unknown, httpDef("linear-acme"))
	c.Error(err, "an unknown owner is refused")
	c.StrContains(err.Error(), "does not exist", "the refusal says the owner does not exist")
}

func TestMcpdefsDBDeleteAndRecreate(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool)
	owner := uniqueOwner(t, pool)

	first, err := st.Put(ctx, owner, httpDef("linear-acme"))
	c.Require().NoError(err, "Put")

	c.Require().NoError(st.Delete(ctx, owner, "linear-acme"), "Delete")
	c.ErrorIs(st.Delete(ctx, owner, "linear-acme"), ErrNotFound, "a second delete is ErrNotFound")

	_, err = st.Get(ctx, owner, "linear-acme")
	c.ErrorIs(err, ErrNotFound, "a tombstoned name is not live")

	live, err := st.Live(ctx, owner, first.ID)
	c.Require().NoError(err, "Live after delete")
	c.False(live, "a tombstoned definition is not live")

	second, err := st.Put(ctx, owner, httpDef("linear-acme"))
	c.Require().NoError(err, "re-create the name")
	c.NotEq(first.ID, second.ID, "deleting then adding a name gives a new id")
	c.Eq(int64(1), second.Version, "re-creating starts a new version history")

	live, err = st.Live(ctx, owner, second.ID)
	c.Require().NoError(err, "Live after re-create")
	c.True(live, "the new definition is live")
}

func TestMcpdefsDBOwnerIsolation(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool)
	ownerA, ownerB := uniqueOwner(t, pool), uniqueOwner(t, pool)

	created, err := st.Put(ctx, ownerA, httpDef("linear-acme"))
	c.Require().NoError(err, "Put for owner A")

	_, err = st.Get(ctx, ownerB, "linear-acme")
	c.ErrorIs(err, ErrNotFound, "another owner's name is ErrNotFound")

	otherList, err := st.List(ctx, ownerB)
	c.Require().NoError(err, "List for owner B")
	c.Len(otherList, 0, "another owner sees no definitions")

	live, err := st.Live(ctx, ownerB, created.ID)
	c.Require().NoError(err, "Live for owner B")
	c.False(live, "a foreign id is not live")

	c.ErrorIs(st.Delete(ctx, ownerB, "linear-acme"), ErrNotFound, "deleting another owner's name")

	live, err = st.Live(ctx, ownerA, created.ID)
	c.Require().NoError(err, "Live for owner A")
	c.True(live, "the owner sees its own definition")

	live, err = st.Live(ctx, ownerA, "")
	c.Require().NoError(err, "Live with an empty id")
	c.False(live, "an empty id is not live")

	live, err = st.Live(ctx, "", created.ID)
	c.Require().NoError(err, "Live with an empty owner")
	c.False(live, "an empty owner has no live definition")

	live, err = st.Live(ctx, ownerA, uuid.NewString())
	c.Require().NoError(err, "Live with an unknown id")
	c.False(live, "an unknown id is not live")

	live, err = st.Live(ctx, ownerA, "not-a-uuid")
	c.Require().NoError(err, "Live with a malformed id")
	c.False(live, "a malformed id is not live")
}

func TestMcpdefsDBDeleteOwner(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool)
	ownerA, ownerB := uniqueOwner(t, pool), uniqueOwner(t, pool)

	_, err := st.Put(ctx, ownerA, httpDef("one"))
	c.Require().NoError(err, "Put one")
	_, err = st.Put(ctx, ownerA, stdioDef("two"))
	c.Require().NoError(err, "Put two")
	_, err = st.Put(ctx, ownerB, httpDef("keep"))
	c.Require().NoError(err, "Put keeper")

	tools := json.RawMessage(`[{"name":"create_issue"}]`)
	c.Require().NoError(st.SaveTools(ctx, ownerA, "one", "d1", tools), "SaveTools A")
	c.Require().NoError(st.SaveTools(ctx, ownerB, "keep", "d1", tools), "SaveTools B")

	c.Require().NoError(st.DeleteOwner(ctx, ownerA), "DeleteOwner")

	list, err := st.List(ctx, ownerA)
	c.Require().NoError(err, "List A after DeleteOwner")
	c.Len(list, 0, "the owner's live definitions are tombstoned")

	_, err = st.Get(ctx, ownerA, "one")
	c.ErrorIs(err, ErrNotFound, "a tombstoned definition is not live")

	var tombstones int
	c.Require().NoError(pool.QueryRow(ctx, `
		SELECT count(*) FROM conversations.mcp_definition
		WHERE owner_user_id = $1::uuid AND deleted_at IS NOT NULL`, ownerA).Scan(&tombstones),
		"count tombstoned rows")
	c.Eq(2, tombstones, "definitions are tombstoned, not deleted")

	cached, err := st.ListTools(ctx, ownerA)
	c.Require().NoError(err, "ListTools A")
	c.Len(cached, 0, "the owner's cached tool lists are deleted")

	kept, err := st.ListTools(ctx, ownerB)
	c.Require().NoError(err, "ListTools B")
	c.HasKey(kept, "keep", "another owner's cache is untouched")
	keptDef, err := st.Get(ctx, ownerB, "keep")
	c.Require().NoError(err, "Get B")
	c.Eq("keep", keptDef.Name, "another owner's definition is untouched")

	c.Require().NoError(st.DeleteOwner(ctx, ownerA), "DeleteOwner is idempotent")
}

func TestMcpdefsDBToolsCache(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool)
	owner := uniqueOwner(t, pool)

	first := json.RawMessage(`[{"name":"create_issue"}]`)
	c.Require().NoError(st.SaveTools(ctx, owner, "linear", "d1", first), "SaveTools d1")

	raw, ok, err := st.LoadTools(ctx, owner, "linear", "d1")
	c.Require().NoError(err, "LoadTools d1")
	c.True(ok, "the matching digest is found")
	jsonEq(c, first, raw, "the cached tools round-trip")

	raw, ok, err = st.LoadTools(ctx, owner, "linear", "d2")
	c.Require().NoError(err, "LoadTools wrong digest")
	c.False(ok, "a different digest does not answer")
	c.Empty(raw, "no tools are returned for a different digest")

	raw, ok, err = st.LoadTools(ctx, owner, "other", "d1")
	c.Require().NoError(err, "LoadTools wrong server")
	c.False(ok, "a different server does not answer")
	c.Empty(raw, "no tools are returned for a different server")

	// Saving replaces the row for that server.
	second := json.RawMessage(`[{"name":"list_issues"}]`)
	c.Require().NoError(st.SaveTools(ctx, owner, "linear", "d2", second), "SaveTools d2")

	_, ok, err = st.LoadTools(ctx, owner, "linear", "d1")
	c.Require().NoError(err, "LoadTools old digest after replace")
	c.False(ok, "the replaced digest no longer answers")

	raw, ok, err = st.LoadTools(ctx, owner, "linear", "d2")
	c.Require().NoError(err, "LoadTools d2")
	c.True(ok, "the new digest answers")
	jsonEq(c, second, raw, "the replaced tools round-trip")

	listed, err := st.ListTools(ctx, owner)
	c.Require().NoError(err, "ListTools")
	c.Len(listed, 1, "one cached server")
	cached, ok := listed["linear"]
	c.Require().True(ok, "the server is keyed by name")
	c.Eq("d2", cached.Digest, "the latest digest is listed")
	c.False(cached.FetchedAt.IsZero(), "fetched_at is set")
	jsonEq(c, second, cached.Tools, "ListTools returns the cached tools")

	empty, err := st.ListTools(ctx, uniqueOwner(t, pool))
	c.Require().NoError(err, "ListTools for an owner with none")
	c.False(empty == nil, "ListTools returns an empty non-nil map")
	c.Len(empty, 0, "no cached lists for that owner")
}

func TestMcpdefsDBToolsCacheSizeLimit(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool)
	owner := uniqueOwner(t, pool)

	atLimit := json.RawMessage(`"` + strings.Repeat("a", (1<<20)-2) + `"`)
	c.Len([]byte(atLimit), 1<<20, "the fixture is exactly 1 MiB")
	c.Require().NoError(st.SaveTools(ctx, owner, "exact", "d1", atLimit), "1 MiB is allowed")

	overLimit := json.RawMessage(`"` + strings.Repeat("a", (1<<20)-1) + `"`)
	err := st.SaveTools(ctx, owner, "over", "d1", overLimit)
	c.ErrorIs(err, ErrTooMany, "more than 1 MiB is refused")
	c.StrContains(err.Error(), "1 MiB", "the cache refusal states the limit")

	_, ok, err := st.LoadTools(ctx, owner, "over", "d1")
	c.Require().NoError(err, "LoadTools over")
	c.False(ok, "the refused list was not stored")
}

// waitForOwnerLockWaiters blocks until at least n sessions are waiting on a
// lock while running a statement touching the owner row or the definitions.
func waitForOwnerLockWaiters(ctx context.Context, pool *pgxpool.Pool, n int) error {
	deadline := time.Now().Add(10 * time.Second)
	for {
		var waiting int
		err := pool.QueryRow(ctx, `
			SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database()
				AND wait_event_type = 'Lock'
				AND (query LIKE '%conversations.users%' OR query LIKE '%mcp_definition%')`).Scan(&waiting)
		if err != nil {
			return err
		}
		if waiting >= n {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("only %d of %d racers waited on the owner row", waiting, n)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestMcpdefsDBConcurrentCapIsExact pins the owner-row lock: with a gate
// transaction holding the users row, every racer blocks; once released, the
// owner-row lock serializes them at the cap. Without the lock they would all
// pass the count first and insert past 100.
func TestMcpdefsDBConcurrentCapIsExact(t *testing.T) {
	c := assert.NewAborting(t)
	// The gate transaction, the racers and the poll all hold a connection at
	// once, so this test's pool is sized for them whatever the host's CPU count.
	maxConns := int32(10)
	if nc := int32(runtime.NumCPU()); nc > maxConns {
		maxConns = nc
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	pool := openTestPool(t, maxConns)
	st := New(pool)
	owner := uniqueOwner(t, pool)

	for i := 0; i < 99; i++ {
		_, err := st.Put(ctx, owner, httpDef(fmt.Sprintf("srv%03d", i)))
		c.Require().NoError(err, "seed srv%03d", i)
	}

	// FOR UPDATE conflicts with both the Put's FOR NO KEY UPDATE and the
	// INSERT's foreign-key FOR KEY SHARE, so every racer parks here.
	gate, err := pool.Begin(ctx)
	c.Require().NoError(err, "begin the gate transaction")
	defer func() { _ = gate.Rollback(ctx) }()
	var lockedID string
	c.Require().NoError(gate.QueryRow(ctx,
		`SELECT id::text FROM conversations.users WHERE id = $1::uuid FOR UPDATE`, owner).Scan(&lockedID),
		"lock the owner row")

	const racers = 6
	results := make(chan error, racers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < racers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			_, err := st.Put(ctx, owner, httpDef(fmt.Sprintf("race%03d", i)))
			results <- err
		}(i)
	}
	close(start)
	c.Require().NoError(waitForOwnerLockWaiters(ctx, pool, racers), "every racer waits on the owner row")
	c.Require().NoError(gate.Rollback(ctx), "release the gate")
	wg.Wait()
	close(results)

	ok, tooMany := 0, 0
	for err := range results {
		if err == nil {
			ok++
			continue
		}
		c.ErrorIs(err, ErrTooMany, "a racer past the cap is ErrTooMany")
		tooMany++
	}
	c.Eq(1, ok, "exactly one racer takes the last slot")
	c.Eq(racers-1, tooMany, "every other racer is refused")

	count, err := liveCount(ctx, pool, owner)
	c.Require().NoError(err, "count live rows")
	c.Eq(100, count, "the owner holds exactly 100 live definitions")
}

// TestMcpdefsDBPutRacingUncommittedTombstoneIsRefused pins that a Put started
// while an uncommitted tombstone holds the users row waits, then sees the
// tombstone after commit and inserts nothing.
func TestMcpdefsDBPutRacingUncommittedTombstoneIsRefused(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool)
	owner := uniqueOwner(t, pool)

	tx, err := pool.Begin(ctx)
	c.Require().NoError(err, "begin tombstone transaction")
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx,
		`UPDATE conversations.users SET deleted_at = now() WHERE id = $1::uuid`, owner)
	c.Require().NoError(err, "uncommitted tombstone")

	putErr := make(chan error, 1)
	go func() {
		_, err := st.Put(ctx, owner, httpDef("late"))
		putErr <- err
	}()

	c.Require().NoError(waitForOwnerLockWaiters(ctx, pool, 1), "the Put waits on the owner row lock")
	c.Require().NoError(tx.Commit(ctx), "commit the tombstone")

	err = <-putErr
	c.Error(err, "a Put that waited on the tombstone is refused")
	c.StrContains(err.Error(), "deleted", "the refusal says the owner is deleted")

	count, err := liveCount(ctx, pool, owner)
	c.Require().NoError(err, "count live rows")
	c.Eq(0, count, "no row was inserted")
}

// TestMcpdefsDBSaveToolsAfterUserRemoval pins the live-user guard on the cache
// write: a slow fetch finishing after removal must not recreate the row.
func TestMcpdefsDBSaveToolsAfterUserRemoval(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool)
	owner := uniqueOwner(t, pool)

	tools := json.RawMessage(`[{"name":"create_issue"}]`)
	c.Require().NoError(st.SaveTools(ctx, owner, "linear", "d1", tools), "SaveTools before removal")

	tombstoneOwner(t, pool, owner)
	c.Require().NoError(st.DeleteOwner(ctx, owner), "DeleteOwner on removal")

	c.Require().NoError(st.SaveTools(ctx, owner, "linear", "d2", tools), "SaveTools after removal answers nil")

	_, ok, err := st.LoadTools(ctx, owner, "linear", "d2")
	c.Require().NoError(err, "LoadTools after removal")
	c.False(ok, "the removed owner has no cache row")

	listed, err := st.ListTools(ctx, owner)
	c.Require().NoError(err, "ListTools after removal")
	c.Len(listed, 0, "the removed owner has no cache rows")
}

// TestMcpdefsDBSaveToolsRacingUncommittedTombstoneWritesNoRow pins the FOR
// SHARE in the cache write's live-user guard: a write that starts while an
// uncommitted tombstone holds the users row waits, then sees the tombstone
// after commit and inserts nothing.
func TestMcpdefsDBSaveToolsRacingUncommittedTombstoneWritesNoRow(t *testing.T) {
	c := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool := testPool(t)
	st := New(pool)
	owner := uniqueOwner(t, pool)

	tx, err := pool.Begin(ctx)
	c.Require().NoError(err, "begin tombstone transaction")
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx,
		`UPDATE conversations.users SET deleted_at = now() WHERE id = $1::uuid`, owner)
	c.Require().NoError(err, "uncommitted tombstone")

	tools := json.RawMessage(`[{"name":"create_issue"}]`)
	saveErr := make(chan error, 1)
	go func() {
		saveErr <- st.SaveTools(ctx, owner, "linear", "d1", tools)
	}()

	c.Require().NoError(waitForOwnerLockWaiters(ctx, pool, 1), "SaveTools waits on the owner row lock")
	c.Require().NoError(tx.Commit(ctx), "commit the tombstone")

	c.Require().NoError(<-saveErr, "SaveTools answers nil after the tombstone")
	_, ok, err := st.LoadTools(ctx, owner, "linear", "d1")
	c.Require().NoError(err, "LoadTools after the race")
	c.False(ok, "the raced cache write stored no row")
	listed, err := st.ListTools(ctx, owner)
	c.Require().NoError(err, "ListTools after the race")
	c.Len(listed, 0, "the raced cache write left no rows")
}

func TestMcpdefsDBEmptyOwner(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool)

	list, err := st.List(ctx, "")
	c.Require().NoError(err, "List with an empty owner")
	c.Len(list, 0, "an empty owner has no definitions")
	c.False(list == nil, "List returns a non-nil slice for an empty owner")

	_, err = st.Get(ctx, "", "linear-acme")
	c.ErrorIs(err, ErrNotFound, "Get with an empty owner is ErrNotFound")

	c.ErrorIs(st.Delete(ctx, "", "linear-acme"), ErrNotFound, "Delete with an empty owner is ErrNotFound")

	c.Error(st.DeleteOwner(ctx, ""), "DeleteOwner with an empty owner is refused")
}

func TestMcpdefsDBToolsCacheOwnerlessKey(t *testing.T) {
	c := assert.NewAborting(t)
	ctx := context.Background()
	pool := testPool(t)
	st := New(pool)
	server := "ownerless_" + uuid.NewString()[:8]
	tools := json.RawMessage(`[{"name":"ownerless_tool"}]`)

	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(),
			`DELETE FROM conversations.mcp_tool_cache WHERE owner_key = '' AND server = $1`, server)
	})

	c.Require().NoError(st.SaveTools(ctx, "", server, "d1", tools), "SaveTools with an empty ownerKey")

	raw, ok, err := st.LoadTools(ctx, "", server, "d1")
	c.Require().NoError(err, "LoadTools with an empty ownerKey")
	c.True(ok, "the ownerless cache row is found")
	jsonEq(c, tools, raw, "the ownerless tools round-trip")

	listed, err := st.ListTools(ctx, "")
	c.Require().NoError(err, "ListTools with an empty ownerKey")
	cached, ok := listed[server]
	c.Require().True(ok, "ListTools includes the ownerless server")
	c.Eq("d1", cached.Digest, "the ownerless digest is listed")
}
