// SPDX-License-Identifier: Apache-2.0

package store

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"
)

func TestMemoryReentryProtectsCompleteSnapshot(t *testing.T) {
	ctx := t.Context()
	a := assert.NewAborting(t)
	db := testPool(t)
	a.NoError(migrateTo(ctx, db, 86))
	exec := func(query string, args ...any) { _, err := db.Exec(ctx, query, args...); a.NoError(err) }
	user := func(name string) string {
		var id string
		a.NoError(db.QueryRow(ctx, `INSERT INTO conversations.users(username,token_sha256) VALUES ($1,$1) RETURNING id::text`, name).Scan(&id))
		return id
	}
	one, two := user("first"), user("second")
	insert := func(owner, path string, deleted bool) string {
		var id string
		a.NoError(db.QueryRow(ctx, `INSERT INTO conversations.memory(owner_user_id,path,body,meta,deleted_at)
   VALUES ($1,$2,'private-body-é','{"private-field":"private-meta"}',CASE WHEN $3::boolean THEN now() END) RETURNING id::text`, owner, path, deleted).Scan(&id))
		return id
	}
	instruction := insert(one, "user.auto-load.instruction", false)
	anchor := insert(two, "projects.a.identity", false)
	tombstone := insert(one, "projects.b.identity", true)
	removed := insert(two, "projects.test.auto-load.more.remove", true)
	ordinary := insert(two, "projects.x.gotchas.identity", false)
	const pendingText = "private-pending"
	var pending string
	a.NoError(db.QueryRow(ctx, `INSERT INTO conversations.memory(owner_user_id,path,body,pending_body,pending_at,pending_by_kind,review_generation)
   VALUES ($1,'projects.pending.auto-load.pending','',$2,now(),'top_level_agent',nextval('conversations.memory_review_generation_seq')) RETURNING id::text`, one, pendingText).Scan(&pending))
	capture := func() MemoryReentrySnapshot {
		s, err := CaptureMemoryReentry(ctx, db)
		a.NoError(err)
		return s
	}
	baseline := capture()
	a.Eq(5, baseline.Count)
	a.Eq(memoryReentryFormat, baseline.Format)
	wantPaths := map[string]string{
		instruction: "user.auto-load.instruction", anchor: "projects.a.identity", tombstone: "projects.b.identity",
		removed: "projects.test.auto-load.more.remove", pending: "projects.pending.auto-load.pending",
	}
	for _, row := range baseline.Rows {
		a.Eq(wantPaths[row.ID], row.Path)
		delete(wantPaths, row.ID)
		if row.ID == instruction {
			a.Eq(reentrySHA([]byte("private-body-é")), row.BodySHA256)
			a.Eq(reentrySHA([]byte(`{"private-field": "private-meta"}`)), row.MetaSHA256)
		}
	}
	a.Empty(wantPaths)
	path := filepath.Join(t.TempDir(), "baseline.json")
	sum, err := WriteMemoryReentryBaseline(path, baseline)
	a.NoError(err)
	info, err := os.Stat(path)
	a.NoError(err)
	a.Eq(os.FileMode(0600), info.Mode().Perm())
	_, err = WriteMemoryReentryBaseline(path, baseline)
	a.Error(err)
	raw, err := os.ReadFile(path)
	a.NoError(err)
	a.NotStrContains(string(raw), `"Name":`)
	for _, secret := range []string{"private-body", "private-meta", "private-field", pendingText} {
		a.False(strings.Contains(string(raw), secret))
	}
	baseline, err = ReadMemoryReentryBaseline(path, sum)
	a.NoError(err)
	// Unchanged, even if a neighboring ordinary row changed.
	exec(`UPDATE conversations.memory SET body='new ordinary' WHERE id=$1`, ordinary)
	changes, err := CompareMemoryReentry(baseline, capture())
	a.NoError(err)
	a.Len(changes, 0)
	// Mutate protected rows without relying on bumps to version or date.
	newAnchor := insert(two, "projects.added.identity", false)
	exec(`UPDATE conversations.memory SET body='replacement' WHERE id=$1`, instruction)
	exec(`UPDATE conversations.memory SET meta='{"dirs":["private-new-meta"]}' WHERE id=$1`, anchor)
	exec(`UPDATE conversations.memory SET deleted_at=deleted_at+interval '1 second' WHERE id=$1`, tombstone)
	exec(`UPDATE conversations.memory SET pending_body='private-replaced-pending' WHERE id=$1`, pending)
	exec(`DELETE FROM conversations.memory WHERE id=$1`, removed)
	fresh := capture()
	changes, err = CompareMemoryReentry(baseline, fresh)
	a.NoError(err)
	a.Len(changes, 6)
	want := map[string]MemoryReentryDifference{
		newAnchor: {"added", two, newAnchor}, instruction: {"changed", one, instruction}, anchor: {"changed", two, anchor},
		tombstone: {"changed", one, tombstone}, pending: {"changed", one, pending}, removed: {"removed", two, removed},
	}
	for _, change := range changes {
		a.Eq(want[change.ID], change)
		delete(want, change.ID)
	}
	a.Len(want, 0)
	fresh.DatabaseOID++
	_, err = CompareMemoryReentry(baseline, fresh)
	a.Error(err)
}

func TestMemoryReentryRefusesMissingDuplicateCorruptOrIncompleteBaseline(t *testing.T) {
	a := assert.NewAborting(t)
	path := filepath.Join(t.TempDir(), "baseline")
	row := protectedRow{Owner: "519f4165-839c-4eba-bf57-993e2d028e9f", ID: "0f09db0b-4d2a-47b8-8fce-15c7fdabc8e0", Path: "user.auto-load.test"}
	row.BodySHA256, row.MetaSHA256, row.RowSHA256 = reentrySHA(nil), reentrySHA(nil), reentrySHA(nil)
	single := MemoryReentrySnapshot{Format: memoryReentryFormat, Cluster: "123", Database: "scratch", DatabaseOID: 42, Count: 1, Rows: []protectedRow{row}}
	raw, err := json.Marshal(single)
	a.NoError(err)
	digest := reentrySHA(raw)
	_, err = ReadMemoryReentryBaseline(path, digest)
	a.ErrorContains(err, "review of every current protected entry")
	dup := single
	dup.Count, dup.Rows = 2, []protectedRow{row, row}
	dupRaw, err := json.Marshal(dup)
	a.NoError(err)
	for _, probe := range []struct{ name, contents, digest string }{
		{"no seal", string(raw), ""},
		{"modified", strings.Replace(string(raw), `"user.auto-load.test"`, `"user.auto-load.other"`, 1), digest},
		{"truncated", string(raw[:len(raw)-1]), reentrySHA(raw[:len(raw)-1])},
		{"duplicate row", string(dupRaw), reentrySHA(dupRaw)},
		{"duplicate field", `{"Count":0,` + string(raw[1:]), reentrySHA([]byte(`{"Count":0,` + string(raw[1:])))},
		{"missing rows", `{"Format":2,"Cluster":"123","Database":"scratch","DatabaseOID":42,"Count":0}`, reentrySHA([]byte(`{"Format":2,"Cluster":"123","Database":"scratch","DatabaseOID":42,"Count":0}`))},
	} {
		t.Run(probe.name, func(t *testing.T) {
			a := assert.NewAborting(t)
			a.NoError(os.WriteFile(path, []byte(probe.contents), 0600))
			_, err := ReadMemoryReentryBaseline(path, probe.digest)
			a.ErrorContains(err, "review of every current protected entry")
		})
	}
	a.NoError(os.WriteFile(path, raw, 0600))
	a.NoError(os.Chmod(path, 0644))
	_, err = ReadMemoryReentryBaseline(path, digest)
	a.Error(err)
}

func TestMemoryReentryRefusesFormatOneBaseline(t *testing.T) {
	a := assert.NewAborting(t)
	path := filepath.Join(t.TempDir(), "baseline")
	// An authentic empty inventory is also incompatible across formats.
	raw := []byte(`{"Format":1,"Cluster":"123","Database":"scratch","DatabaseOID":42,"Count":0,"Rows":[]}`)
	a.NoError(os.WriteFile(path, raw, 0600))
	_, err := ReadMemoryReentryBaseline(path, reentrySHA(raw))
	a.ErrorContains(err, "protected baseline format is unsupported")
	a.ErrorContains(err, "review of every current protected entry")
}
