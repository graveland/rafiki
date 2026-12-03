// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"
)

func TestDBMemoryReentryCommand(t *testing.T) {
	a := assert.NewAborting(t)
	db := scratchPool(t)
	// pgx Config.ConnString retains the original DSN, not the scratch DB.
	dsn, name := os.Getenv("RAFIKI_TEST_DSN"), db.Config().ConnConfig.Database
	if u, err := url.Parse(dsn); err == nil && (u.Scheme == "postgres" || u.Scheme == "postgresql") {
		q := u.Query()
		q.Del("database")
		q.Del("dbname")
		u.RawQuery = q.Encode()
		u.Path, u.RawPath = "/"+name, ""
		dsn = u.String()
	} else {
		dsn += " dbname=" + name
	}
	t.Setenv("RAFIKI_DB", dsn)
	path := filepath.Join(t.TempDir(), "baseline")
	run := func(args ...string) (string, error) {
		cmd := newDbCmd()
		var out bytes.Buffer
		cmd.SetOut(&out)
		cmd.SetErr(&out)
		cmd.SetArgs(append([]string{"memory-reentry"}, args...))
		err := cmd.ExecuteContext(t.Context())
		return out.String(), err
	}
	out, err := run("check", path, "--sha256", strings.Repeat("0", 64))
	a.ErrorContains(err, "review of every current protected entry")
	a.Eq("", out)
	// An empty but authentic and complete baseline is valid, unlike missing input.
	out, err = run("capture", path)
	a.NoError(err)
	sha := strings.TrimSpace(out)
	a.Eq(64, len(sha))
	out, err = run("check", path, "--sha256", sha)
	a.NoError(err)
	a.StrContains(out, "Rendering was not enabled")
	_, err = db.Exec(t.Context(), `WITH owner AS (INSERT INTO conversations.users(username,token_sha256) VALUES ('reentry','test') RETURNING id)
 INSERT INTO conversations.memory(owner_user_id,path,body) SELECT id,'user.auto-load.private-key','private-body' FROM owner`)
	a.NoError(err)
	out, err = run("check", path, "--sha256", sha)
	a.ErrorContains(err, "every difference has explicit owner review")
	a.StrContains(out, "added owner=")
	a.NotStrContains(out, "private-key")
	a.NotStrContains(out, "private-body")
	freshPath := filepath.Join(t.TempDir(), "protected-baseline")
	_, err = run("capture", freshPath)
	a.NoError(err)
	raw, err := os.ReadFile(freshPath)
	a.NoError(err)
	a.StrContains(string(raw), `"Path":"user.auto-load.private-key"`)
	a.NotStrContains(string(raw), `"Name":`)

	t.Setenv("RAFIKI_DB", "embedded")
	_, err = run("capture", filepath.Join(t.TempDir(), "other"))
	a.ErrorContains(err, "already-running PostgreSQL")
}
