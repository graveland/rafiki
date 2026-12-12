// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/vault"
)

// metaFakeVault is a KV v2 metadata surface: directory listings and per-entry
// custom metadata, addressed by "<mount>/<path>". A path with no registered
// listing or entry answers 404, and a status override answers that status.
type metaFakeVault struct {
	mu sync.Mutex

	dirs   map[string][]string          // "rafiki/team" -> keys
	meta   map[string]map[string]string // "rafiki/team/db" -> custom_metadata
	status map[string]int               // "rafiki/team" or "rafiki/team/db" -> forced status

	revokes int
}

func (f *metaFakeVault) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/auth/jwt/login", func(w http.ResponseWriter, r *http.Request) {
		writeImportJSON(w, map[string]any{"auth": map[string]any{
			"client_token": "tok", "accessor": "acc", "lease_duration": 60, "renewable": true,
		}})
	})
	mux.HandleFunc("/v1/auth/token/revoke-self", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.revokes++
		f.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/v1/", func(w http.ResponseWriter, r *http.Request) {
		// /v1/<mount>/metadata/<path...>
		parts := strings.SplitN(strings.TrimPrefix(r.URL.Path, "/v1/"), "/", 3)
		if len(parts) < 2 || parts[1] != "metadata" {
			writeImportVaultError(w, http.StatusNotFound, "unsupported path")
			return
		}
		key := parts[0]
		if len(parts) == 3 {
			key += "/" + strings.Trim(parts[2], "/")
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if st, ok := f.status[key]; ok {
			writeImportVaultError(w, st, "forced")
			return
		}
		if r.URL.Query().Get("list") == "true" {
			keys, ok := f.dirs[key]
			if !ok {
				writeImportVaultError(w, http.StatusNotFound, "no such directory")
				return
			}
			writeImportJSON(w, map[string]any{"data": map[string]any{"keys": keys}})
			return
		}
		m, ok := f.meta[key]
		if !ok {
			writeImportVaultError(w, http.StatusNotFound, "no such entry")
			return
		}
		cm := make(map[string]any, len(m))
		for k, v := range m {
			cm[k] = v
		}
		writeImportJSON(w, map[string]any{"data": map[string]any{"custom_metadata": cm}})
	})
	return mux
}

// newMetaFixture builds an importer whose bare-import mount is "rafiki",
// against metaFakeVault.
func newMetaFixture(t *testing.T, f *metaFakeVault) (*secretImporter, string) {
	t.Helper()
	c := assert.NewAborting(t)
	srv := httptest.NewServer(f.handler())
	t.Cleanup(srv.Close)
	client, err := vault.New(vault.Config{Addr: srv.URL, AuthMount: "jwt", Role: "rafiki", HTTPClient: srv.Client()})
	c.NoError(err, "vault.New")
	seed, err := vault.GenerateSeed()
	c.NoError(err, "GenerateSeed")
	signer, err := vault.SignerFromSeed(seed)
	c.NoError(err, "SignerFromSeed")
	defs, owner, _ := importStore(t)
	return newSecretImporter(client, signer, "rafiki-test", "rafiki-test-aud", "rafiki", defs), owner
}

const omadaMeta = `{"fields":{"username":"OMADA_USER","password":"OMADA_PASSWORD","url":"OMADA_URL"},"no_scrub":["username","url"]}`

func fieldsOf(d secrets.Definition) map[string]secrets.Field {
	out := map[string]secrets.Field{}
	for _, f := range d.Fields {
		out[f.Key] = f
	}
	return out
}

// TestSecretImportMetadataShapesANewDefinition: the "rafiki" metadata becomes
// the definition's field mapping, an entry it names is exposed and an entry it
// does not name is not, and no_scrub turns scrubbing off for exactly its keys.
func TestSecretImportMetadataShapesANewDefinition(t *testing.T) {
	c := assert.NewAborting(t)
	f := &metaFakeVault{
		dirs: map[string][]string{"rafiki/team": {"omada", "plain"}},
		meta: map[string]map[string]string{
			"rafiki/team/omada": {"description": "Omada, read-only", "rafiki": omadaMeta},
			"rafiki/team/plain": {"description": "no mapping"},
		},
	}
	imp, owner := newMetaFixture(t, f)

	res, err := imp.Import(context.Background(), owner, "rafiki/data/team", false)
	c.NoError(err, "Import")
	c.EqDeep([]string{"omada", "plain"}, res.Created, "created")

	omada, err := imp.defs.GetLive(context.Background(), owner, "omada")
	c.NoError(err, "GetLive omada")
	c.False(omada.AllFields, "a field mapping replaces all_fields")
	c.Eq("Omada, read-only", omada.Description, "description")
	got := fieldsOf(omada)
	c.Eq(3, len(got), "field count")
	c.Eq("OMADA_PASSWORD", got["password"].Env, "password env")
	c.True(got["password"].Scrub, "an unlisted key is scrubbed")
	c.Eq("OMADA_USER", got["username"].Env, "username env")
	c.False(got["username"].Scrub, "no_scrub turns scrubbing off")
	c.False(got["url"].Scrub, "no_scrub turns scrubbing off for url")

	plain, err := imp.defs.GetLive(context.Background(), owner, "plain")
	c.NoError(err, "GetLive plain")
	c.True(plain.AllFields, "an entry with no rafiki metadata exposes every field")
	c.Eq(0, len(plain.Fields), "and declares no mapping")
}

// TestSecretImportRejectsBadFieldMetadata: metadata that does not parse or does
// not make a valid definition skips THAT entry with a reason. It must never
// fall back to exposing every field, which would scrub and expose differently
// than the entry's author meant.
func TestSecretImportRejectsBadFieldMetadata(t *testing.T) {
	cases := map[string]string{
		"not-json":      `fields: password`,
		"unknown-field": `{"fields":{"password":"P_ENV_X"},"scrub":["password"]}`,
		"empty-fields":  `{"fields":{}}`,
		"no-fields":     `{"no_scrub":["url"]}`,
		"noscrub-miss":  `{"fields":{"password":"P_ENV_X"},"no_scrub":["url"]}`,
		"bad-env":       `{"fields":{"password":"not an env"}}`,
		"dup-env":       `{"fields":{"a":"SAME_ENV","b":"SAME_ENV"}}`,
		"trailing":      `{"fields":{"password":"P_ENV_X"}} {}`,
		"wrong-type":    `{"fields":["password"]}`,
		"too-large":     `{"fields":{"password":"P_ENV_X"},"pad":"` + strings.Repeat("x", 5000) + `"}`,
	}
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			c := assert.NewAborting(t)
			f := &metaFakeVault{
				dirs: map[string][]string{"rafiki/team": {"db"}},
				meta: map[string]map[string]string{"rafiki/team/db": {"rafiki": raw}},
			}
			imp, owner := newMetaFixture(t, f)

			res, err := imp.Import(context.Background(), owner, "rafiki/data/team", false)
			c.NoError(err, "Import")
			c.Eq(0, len(res.Created), "created")
			c.Require().Eq(1, len(res.Skipped), "skipped")
			c.Eq("db", res.Skipped[0].Key, "skipped key")
			c.StrContains(res.Skipped[0].Reason, "custom_metadata", "reason names the metadata")
			_, err = imp.defs.GetLive(context.Background(), owner, "db")
			c.Require().Error(err, "no definition is stored for rejected metadata")
		})
	}
}

// TestSecretImportUpdateRewritesFromMetadata: with update an existing
// definition takes the metadata's description and mapping and its version
// moves; a second run changes nothing and leaves the version where it was,
// because a version move ends a leased credential.
func TestSecretImportUpdateRewritesFromMetadata(t *testing.T) {
	c := assert.NewAborting(t)
	f := &metaFakeVault{
		dirs: map[string][]string{"rafiki/team": {"omada"}},
		meta: map[string]map[string]string{
			"rafiki/team/omada": {"description": "new words", "rafiki": omadaMeta},
		},
	}
	imp, owner := newMetaFixture(t, f)
	before, err := imp.defs.PutDefinition(context.Background(), owner, secrets.Definition{
		Name: "omada", Description: "old words", Source: secrets.SourceVault,
		Path: "rafiki/data/team/omada", AllFields: true,
	})
	c.NoError(err, "seed")

	// Without update the stored definition is left alone.
	res, err := imp.Import(context.Background(), owner, "rafiki/data/team", false)
	c.NoError(err, "Import without update")
	c.EqDeep([]string{"omada"}, res.Existing, "existing without update")
	same, err := imp.defs.GetLive(context.Background(), owner, "omada")
	c.NoError(err, "GetLive")
	c.Eq("old words", same.Description, "an import without update never rewrites")
	c.Eq(before.Version, same.Version, "version untouched without update")

	res, err = imp.Import(context.Background(), owner, "rafiki/data/team", true)
	c.NoError(err, "Import with update")
	c.EqDeep([]string{"omada"}, res.Updated, "updated")
	c.Eq(0, len(res.Existing), "nothing existing")
	got, err := imp.defs.GetLive(context.Background(), owner, "omada")
	c.NoError(err, "GetLive")
	c.Eq("new words", got.Description, "description from metadata")
	c.False(got.AllFields, "mapping replaces all_fields")
	c.Eq(3, len(got.Fields), "fields from metadata")
	c.Eq(before.ID, got.ID, "the definition keeps its id")
	c.Eq(before.Version+1, got.Version, "one write, one version")

	res, err = imp.Import(context.Background(), owner, "rafiki/data/team", true)
	c.NoError(err, "second Import with update")
	c.EqDeep([]string{"omada"}, res.Existing, "an unchanged definition is existing")
	c.Eq(0, len(res.Updated), "nothing to update")
	again, err := imp.defs.GetLive(context.Background(), owner, "omada")
	c.NoError(err, "GetLive")
	c.Eq(got.Version, again.Version, "an unchanged definition is not rewritten")
}

// TestSecretImportUpdateKeepsWhatMetadataDoesNotState: metadata is the source of
// truth only for what it says. An entry with a description and no "rafiki"
// value keeps a hand-written field mapping, and an entry with neither changes
// nothing.
func TestSecretImportUpdateKeepsWhatMetadataDoesNotState(t *testing.T) {
	c := assert.NewAborting(t)
	f := &metaFakeVault{
		dirs: map[string][]string{"rafiki/team": {"a", "b"}},
		meta: map[string]map[string]string{
			"rafiki/team/a": {"description": "from vault"},
			"rafiki/team/b": {},
		},
	}
	imp, owner := newMetaFixture(t, f)
	hand := []secrets.Field{{Key: "token", Env: "A_TOKEN", Scrub: true}}
	for _, name := range []string{"a", "b"} {
		_, err := imp.defs.PutDefinition(context.Background(), owner, secrets.Definition{
			Name: name, Description: "by hand", Source: secrets.SourceVault,
			Path: "rafiki/data/team/" + name, Fields: hand,
		})
		c.NoError(err, "seed %s", name)
	}

	res, err := imp.Import(context.Background(), owner, "rafiki/data/team", true)
	c.NoError(err, "Import")
	c.EqDeep([]string{"a"}, res.Updated, "updated")
	c.EqDeep([]string{"b"}, res.Existing, "existing")

	a, err := imp.defs.GetLive(context.Background(), owner, "a")
	c.NoError(err, "GetLive a")
	c.Eq("from vault", a.Description, "a description the metadata states is applied")
	c.EqDeep(hand, a.Fields, "a field mapping it does not state is kept")
	c.False(a.AllFields, "all_fields stays off")
	b, err := imp.defs.GetLive(context.Background(), owner, "b")
	c.NoError(err, "GetLive b")
	c.Eq("by hand", b.Description, "empty metadata changes nothing")
}

// TestSecretImportUpdateLeavesAForeignNameAlone: a name the owner holds for a
// sealed source, or for another path, is not this entry's definition, so an
// update import does not rewrite it.
func TestSecretImportUpdateLeavesAForeignNameAlone(t *testing.T) {
	c := assert.NewAborting(t)
	f := &metaFakeVault{
		dirs: map[string][]string{"rafiki/team": {"sealed", "elsewhere"}},
		meta: map[string]map[string]string{
			"rafiki/team/sealed":    {"description": "from vault"},
			"rafiki/team/elsewhere": {"description": "from vault"},
		},
	}
	imp, owner := newMetaFixture(t, f)
	_, err := imp.defs.PutDefinition(context.Background(), owner, secrets.Definition{
		Name: "sealed", Description: "mine", Source: secrets.SourceRafiki,
		Fields: []secrets.Field{{Key: "k", Env: "SEALED_K", Scrub: true}},
	})
	c.NoError(err, "seed sealed")
	_, err = imp.defs.PutDefinition(context.Background(), owner, secrets.Definition{
		Name: "elsewhere", Description: "mine", Source: secrets.SourceVault,
		Path: "rafiki/data/other/elsewhere", AllFields: true,
	})
	c.NoError(err, "seed elsewhere")

	res, err := imp.Import(context.Background(), owner, "rafiki/data/team", true)
	c.NoError(err, "Import")
	c.Eq(0, len(res.Updated), "updated")
	c.EqDeep([]string{"sealed", "elsewhere"}, res.Existing, "existing")
	for _, name := range []string{"sealed", "elsewhere"} {
		d, err := imp.defs.GetLive(context.Background(), owner, name)
		c.NoError(err, "GetLive %s", name)
		c.Eq("mine", d.Description, "%s description untouched", name)
	}
}

// TestSecretImportBareImportSearchesTheDefaultRoots: an empty prefix lists
// <mount>/data/<owner>/ and <mount>/data/shared/. A root that does not exist is
// normal; one the owner's token cannot list is reported as missing and does not
// fail the import.
func TestSecretImportBareImportSearchesTheDefaultRoots(t *testing.T) {
	c := assert.NewAborting(t)
	f := &metaFakeVault{
		dirs: map[string][]string{"rafiki/shared": {"omada"}},
		meta: map[string]map[string]string{"rafiki/shared/omada": {"rafiki": omadaMeta}},
	}
	imp, owner := newMetaFixture(t, f)
	f.dirs["rafiki/"+owner] = []string{"mine"}
	f.meta["rafiki/"+owner+"/mine"] = map[string]string{"description": "personal"}

	res, err := imp.Import(context.Background(), owner, "", false)
	c.NoError(err, "bare Import")
	c.EqDeep([]string{"mine", "omada"}, res.Created, "created from both roots")
	omada, err := imp.defs.GetLive(context.Background(), owner, "omada")
	c.NoError(err, "GetLive omada")
	c.Eq("rafiki/data/shared/omada", omada.Path, "shared path")
	mine, err := imp.defs.GetLive(context.Background(), owner, "mine")
	c.NoError(err, "GetLive mine")
	c.Eq("rafiki/data/"+owner+"/mine", mine.Path, "owner path")

	t.Run("absent owner root is quiet", func(t *testing.T) {
		c := assert.NewAborting(t)
		f := &metaFakeVault{dirs: map[string][]string{"rafiki/shared": {}}}
		imp, owner := newMetaFixture(t, f)
		res, err := imp.Import(context.Background(), owner, "", false)
		c.NoError(err, "bare Import")
		c.Eq(0, len(res.Created)+len(res.Missing)+len(res.Skipped), "an absent root reports nothing")
	})

	t.Run("denied root is reported", func(t *testing.T) {
		c := assert.NewAborting(t)
		f := &metaFakeVault{
			dirs:   map[string][]string{},
			status: map[string]int{"rafiki/shared": http.StatusForbidden},
		}
		imp, owner := newMetaFixture(t, f)
		f.dirs["rafiki/"+owner] = []string{}
		res, err := imp.Import(context.Background(), owner, "", false)
		c.NoError(err, "a denied default root does not fail the import")
		c.Require().Eq(1, len(res.Missing), "missing")
		c.Eq("rafiki/data/shared/", res.Missing[0].Key, "missing key")
		c.Eq("denied by Vault", res.Missing[0].Reason, "missing reason")
	})
}

// TestSecretImportBareUpdateResyncsEveryVaultDefinition: update with no prefix
// also re-reads vault definitions that sit outside the roots, reports an entry
// that is gone or unreadable as missing without deleting its definition, and
// leaves a non-KV path and a sealed definition alone.
func TestSecretImportBareUpdateResyncsEveryVaultDefinition(t *testing.T) {
	c := assert.NewAborting(t)
	f := &metaFakeVault{
		dirs: map[string][]string{},
		meta: map[string]map[string]string{
			"rafiki/other/moved":  {"description": "resynced"},
			"rafiki/other/denied": {},
		},
		status: map[string]int{"rafiki/other/denied": http.StatusForbidden},
	}
	imp, owner := newMetaFixture(t, f)
	f.dirs["rafiki/"+owner] = []string{"inroot"}
	f.meta["rafiki/"+owner+"/inroot"] = map[string]string{"description": "root desc"}

	seed := func(d secrets.Definition) {
		_, err := imp.defs.PutDefinition(context.Background(), owner, d)
		c.NoError(err, "seed %s", d.Name)
	}
	seed(secrets.Definition{Name: "inroot", Description: "old", Source: secrets.SourceVault, Path: "rafiki/data/" + owner + "/inroot", AllFields: true})
	seed(secrets.Definition{Name: "moved", Description: "old", Source: secrets.SourceVault, Path: "rafiki/data/other/moved", AllFields: true})
	seed(secrets.Definition{Name: "gone", Description: "old", Source: secrets.SourceVault, Path: "rafiki/data/other/gone", AllFields: true})
	seed(secrets.Definition{Name: "denied", Description: "old", Source: secrets.SourceVault, Path: "rafiki/data/other/denied", AllFields: true})
	seed(secrets.Definition{Name: "dyn", Description: "old", Source: secrets.SourceVault, Path: "database/creds/readonly", AllFields: true})
	seed(secrets.Definition{Name: "sealed", Description: "old", Source: secrets.SourceRafiki, Fields: []secrets.Field{{Key: "k", Env: "SEALED_K", Scrub: true}}})

	res, err := imp.Import(context.Background(), owner, "", true)
	c.NoError(err, "bare update")
	c.EqDeep([]string{"inroot", "moved"}, res.Updated, "updated: one under a root, one outside")
	c.Eq(0, len(res.Created), "created")

	missing := map[string]string{}
	for _, m := range res.Missing {
		missing[m.Key] = m.Reason
	}
	c.EqDeep(map[string]string{"gone": "no such entry in Vault", "denied": "denied by Vault"}, missing, "missing")
	c.Require().Eq(1, len(res.Skipped), "skipped")
	c.Eq("dyn", res.Skipped[0].Key, "a non-KV path is skipped")

	for _, name := range []string{"gone", "denied", "dyn", "sealed"} {
		d, err := imp.defs.GetLive(context.Background(), owner, name)
		c.NoError(err, "%s is never deleted", name)
		c.Eq("old", d.Description, "%s untouched", name)
	}
	moved, err := imp.defs.GetLive(context.Background(), owner, "moved")
	c.NoError(err, "GetLive moved")
	c.Eq("resynced", moved.Description, "moved description")

	f.mu.Lock()
	defer f.mu.Unlock()
	c.Eq(1, f.revokes, fmt.Sprintf("the login token is revoked once, got %d", f.revokes))
}

// TestSecretImportTellsTheDaemonWhatChanged: an import that created or rewrote
// a definition reports its owner once, so the value can be read into the scrub
// set; an import that changed nothing reports nobody.
func TestSecretImportTellsTheDaemonWhatChanged(t *testing.T) {
	c := assert.NewAborting(t)
	f := &metaFakeVault{
		dirs: map[string][]string{"rafiki/team": {"db"}},
		meta: map[string]map[string]string{"rafiki/team/db": {"description": "d"}},
	}
	imp, owner := newMetaFixture(t, f)
	var told []string
	imp.onChange = func(o string) { told = append(told, o) }

	_, err := imp.Import(context.Background(), owner, "rafiki/data/team", false)
	c.NoError(err, "first import")
	c.EqDeep([]string{owner}, told, "a created definition is reported")

	_, err = imp.Import(context.Background(), owner, "rafiki/data/team", false)
	c.NoError(err, "second import")
	c.EqDeep([]string{owner}, told, "an import that changed nothing is not reported")

	// An update import is what an operator runs after rotating a value at its
	// path, and a rotation changes no definition, so it asks even when nothing
	// changed.
	res, err := imp.Import(context.Background(), owner, "rafiki/data/team", true)
	c.NoError(err, "update import")
	c.Eq(0, len(res.Created)+len(res.Updated), "the update changed no definition")
	c.EqDeep([]string{owner, owner}, told, "an update import is reported even when it changed nothing")
}
