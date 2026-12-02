// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"
	"encoding/base64"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/recall"
)

func TestMemoryTreePageOrderingAndLiveCursor(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	ctx := t.Context()
	foreign := insertUser(t, st.pool, "foreign-tree-owner")
	for _, key := range []recall.MemoryKey{{Path: "p.b", Name: "a"}, {Path: "p", Name: "z"}, {Path: "p.a", Name: "z"}, {Path: "p.a", Name: "a"}, {Path: "p_a", Name: "no"}} {
		writeTestMemory(t, st, owner, recall.Memory{Path: key.Path, Name: key.Name}, recall.PutOpts{})
		writeTestMemory(t, st, foreign, recall.Memory{Path: key.Path, Name: key.Name, Body: "foreign"}, recall.PutOpts{})
	}
	page, err := st.MemoryTree(humanMemoryContext(ctx, owner), owner, "p", recall.TreeOpts{Limit: 2})
	c.NoError(err)
	c.Len(page.Rows, 2)
	c.Eq("p/z", page.Rows[0].Path+"/"+page.Rows[0].Name)
	c.Eq("p.a/a", page.Rows[1].Path+"/"+page.Rows[1].Name)
	c.NotEq("", page.NextPageToken)
	corrupt, err := base64.RawURLEncoding.DecodeString(page.NextPageToken)
	c.NoError(err)
	corrupt[36] ^= 1 // Corrupt the timestamp without changing framing.
	for _, bad := range []struct {
		owner, path string
		opts        recall.TreeOpts
	}{
		{foreign, "p", recall.TreeOpts{PageToken: page.NextPageToken}},
		{owner, "p.a", recall.TreeOpts{PageToken: page.NextPageToken}},
		{owner, "p", recall.TreeOpts{PageToken: page.NextPageToken, ExpiredOnly: true}},
		{owner, "p", recall.TreeOpts{PageToken: "bad"}},
		{owner, "p", recall.TreeOpts{PageToken: base64.RawURLEncoding.EncodeToString(corrupt)}},
		{owner, "p", recall.TreeOpts{Limit: -1}},
		{owner, "p", recall.TreeOpts{Limit: recall.TreePageLimit + 1}},
	} {
		_, err = st.MemoryTree(humanMemoryContext(ctx, bad.owner), bad.owner, bad.path, bad.opts)
		c.ErrorIs(err, recall.ErrTreePage)
	}
	// The cursor row is tombstoned and recreated before the next page. The
	// replacement at that same key is behind the cursor, not a duplicate.
	c.NoError(st.DeleteMemory(humanMemoryContext(ctx, owner), owner, "p.a", "a"))
	writeTestMemory(t, st, owner, recall.Memory{Path: "p.a", Name: "a"}, recall.PutOpts{})
	page, err = st.MemoryTree(humanMemoryContext(ctx, owner), owner, "p", recall.TreeOpts{PageToken: page.NextPageToken, Limit: 2})
	c.NoError(err)
	c.Len(page.Rows, 2)
	c.Eq("p.a/z", page.Rows[0].Path+"/"+page.Rows[0].Name)
	c.Eq("p.b/a", page.Rows[1].Path+"/"+page.Rows[1].Name)
	c.Eq("", page.NextPageToken, "an exact final page has no continuation")
}

func TestMemoryTreePageDefaultLimitAndByteBudget(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	ctx := t.Context()
	_, err := st.pool.Exec(ctx, `INSERT INTO conversations.memory (owner_user_id, path, name, body)
		SELECT $1::uuid, 'p', to_char(n, 'FM000'), $2 FROM generate_series(1, 401) n`, owner, strings.Repeat("x", recall.MemoryBodyMaxBytes))
	c.NoError(err)
	for _, omit := range []bool{true, false} {
		var names []string
		opts := recall.TreeOpts{OmitBody: omit}
		for {
			page, err := st.MemoryTree(humanMemoryContext(ctx, owner), owner, "", opts)
			c.NoError(err)
			c.True(len(page.Rows) > 0 && len(page.Rows) <= recall.TreePageLimit)
			if opts.PageToken == "" {
				if omit {
					c.Len(page.Rows, recall.TreePageLimit)
				} else {
					c.True(len(page.Rows) < recall.TreePageLimit, "byte budget shortened the page")
				}
			}
			for _, m := range page.Rows {
				names = append(names, m.Name)
			}
			if page.NextPageToken == "" {
				break
			}
			c.NotEq(opts.PageToken, page.NextPageToken)
			opts.PageToken = page.NextPageToken
		}
		c.Len(names, 401)
		for i, name := range names {
			c.Eq(fmt.Sprintf("%03d", i+1), name)
		}
	}
}

func TestMemoryTreePageCombinesFilterBoundaries(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	ctx := t.Context()
	cutoff := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	old := cutoff.Add(-time.Microsecond)
	future := time.Now().Add(24 * time.Hour)
	for _, row := range []struct {
		path, name                       string
		verified, updated, read, expires *time.Time
	}{
		{"p", "a-first", &old, &cutoff, &old, &old},
		{"p", "b-verified-boundary", &cutoff, &old, nil, &old},
		{"p", "c-read-boundary", &old, &old, &cutoff, &old},
		{"p", "d-unexpired", &old, &old, nil, &future},
		{"p", "e-no-expiry", &old, &old, nil, nil},
		{"p.child.deep", "a-legacy", nil, &old, nil, &old},
		{"p.child.deep", "b-legacy-boundary", nil, &cutoff, nil, &old},
		{"p_child", "no", &old, &old, nil, &old},
	} {
		m := writeTestMemory(t, st, owner, recall.Memory{Path: row.path, Name: row.name, ValidUntil: row.expires}, recall.PutOpts{})
		_, err := st.pool.Exec(ctx, `UPDATE conversations.memory SET verified_at=$1, updated_at=$2, read_at=$3 WHERE id=$4::uuid`, row.verified, row.updated, row.read, m.ID)
		c.NoError(err)
	}
	opts := recall.TreeOpts{Limit: 1, ExpiredOnly: true, UnverifiedSince: &cutoff, UnreadSince: &cutoff}
	page, err := st.MemoryTree(humanMemoryContext(ctx, owner), owner, "p", opts)
	c.NoError(err)
	c.Len(page.Rows, 1)
	c.Eq("a-first", page.Rows[0].Name)
	c.NotEq("", page.NextPageToken)
	opts.PageToken = page.NextPageToken
	page, err = st.MemoryTree(humanMemoryContext(ctx, owner), owner, "p", opts)
	c.NoError(err)
	c.Len(page.Rows, 1)
	c.Eq("a-legacy", page.Rows[0].Name)
	c.Nil(page.Rows[0].ReadAt, "listing does not mark read")
	c.Eq("", page.NextPageToken)
	// A cutoff 1ns after the stored boundary includes that microsecond.
	next := cutoff.Add(time.Nanosecond)
	page, err = st.MemoryTree(humanMemoryContext(ctx, owner), owner, "p", recall.TreeOpts{Depth: 1, ExpiredOnly: true, UnverifiedSince: &next, UnreadSince: &next})
	c.NoError(err)
	c.Len(page.Rows, 3, "both exact boundaries now qualify, but deep rows do not")
}

func TestMemoryMoveExpectSourceIDDuringReplacement(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	old := writeTestMemory(t, st, owner, recall.Memory{Path: "p", Name: "source", Body: "armed"}, recall.PutOpts{})
	writer, err := st.pool.Begin(ctx)
	c.NoError(err)
	defer func() { _ = writer.Rollback(context.Background()) }()
	_, err = writer.Exec(ctx, `SELECT id FROM conversations.memory WHERE id=$1::uuid FOR UPDATE`, old.ID)
	c.NoError(err)
	done := make(chan error, 1)
	go func() {
		_, err := st.MoveMemory(humanMemoryContext(ctx, owner), owner, "p", "source", "p", "target", recall.Writer{}, &old.ID)
		done <- err
	}()
	for {
		var waiting bool
		c.NoError(writer.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype='transactionid' AND NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`).Scan(&waiting))
		if waiting {
			break
		}
		select {
		case err := <-done:
			c.True(false, "guarded move did not wait for source lock: %v", err)
		case <-time.After(10 * time.Millisecond):
		case <-ctx.Done():
			c.NoError(ctx.Err())
		}
	}
	_, err = writer.Exec(ctx, `UPDATE conversations.memory SET deleted_at=now() WHERE id=$1::uuid`, old.ID)
	c.NoError(err)
	var replacement string
	c.NoError(writer.QueryRow(ctx, `INSERT INTO conversations.memory (owner_user_id,path,name,body) VALUES ($1::uuid,'p','source','replacement') RETURNING id::text`, owner).Scan(&replacement))
	c.NotEq(old.ID, replacement)
	c.NoError(writer.Commit(ctx))
	c.ErrorIs(<-done, recall.ErrSourceMismatch)
	row, err := st.InspectMemory(humanMemoryContext(ctx, owner), owner, "p", "source")
	c.NoError(err)
	c.Eq(replacement, row.ID)
	_, err = st.InspectMemory(humanMemoryContext(ctx, owner), owner, "p", "target")
	c.ErrorIs(err, recall.ErrNotFound)
}

func TestMemoryTreeOutlineSQLLimitOwnerDepthAndPreview(t *testing.T) {
	c := assert.NewAborting(t)
	st, owner := memoryFixture(t)
	foreign := insertUser(t, st.pool, "outline-foreign")
	ctx := t.Context()
	preview := strings.Repeat("界", 120)
	for _, scope := range []struct {
		owner, path string
		n           int
	}{{owner, "p.child", 2100}, {owner, "p.child.deep", 7}, {foreign, "p.child", 19}} {
		_, err := st.pool.Exec(ctx, `INSERT INTO conversations.memory (owner_user_id,path,name,body) SELECT $1::uuid,$2::ltree,to_char(n,'FM0000'),$3 FROM generate_series(1,$4) n`, scope.owner, scope.path, preview+"more\nhidden", scope.n)
		c.NoError(err)
	}
	writeTestMemory(t, st, owner, recall.Memory{Path: "p", Name: "root"}, recall.PutOpts{})
	rows, total, err := st.MemoryTreeOutline(humanMemoryContext(ctx, owner), owner, "p", 1)
	c.NoError(err)
	c.Len(rows, recall.TreeMaxChars/10+1)
	c.Eq(2101, total)
	c.Eq("p", rows[0].Path)
	c.Eq("root", rows[0].Name)
	c.Eq("p.child", rows[1].Path)
	c.Eq("0001", rows[1].Name)
	c.Eq("2000", rows[len(rows)-1].Name)
	c.Eq(preview, rows[1].Body)
	c.Eq(len(preview+"more\nhidden"), rows[1].Size)
}
