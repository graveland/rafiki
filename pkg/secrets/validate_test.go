// SPDX-License-Identifier: Apache-2.0

package secrets

import (
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"
)

func TestSecretValidName(t *testing.T) {
	ck := assert.NewCollecting(t)
	long := "a" + strings.Repeat("b", 63) // 64 runes: the maximum
	cases := []struct {
		name    string
		wantErr string
	}{
		{"github", ""},
		{"a", ""},
		{"0x", ""},
		{"prod.db", ""},
		{"aws-prod_v2", ""},
		{long, ""},
		{"", "must match"},
		{"Github", "must match"},
		{"-github", "must match"},
		{".github", "must match"},
		{"_github", "must match"},
		{"git hub", "must match"},
		{"git/hub", "must match"},
		{long + "b", "must match"},
		// The settings literals: creatable by the regex, unreachable as names.
		{"all", "settings literal"},
		{"none", "settings literal"},
	}
	for _, tc := range cases {
		err := ValidName(tc.name)
		if tc.wantErr == "" {
			ck.NoError(err, "ValidName(%q)", tc.name)
			continue
		}
		ck.Error(err, "ValidName(%q) must be refused", tc.name)
		if err != nil {
			ck.StrContains(err.Error(), tc.wantErr, "ValidName(%q) message", tc.name)
		}
	}
}

func TestSecretValidEnvName(t *testing.T) {
	ck := assert.NewCollecting(t)
	cases := []struct {
		name    string
		wantErr string
	}{
		{"GH_TOKEN", ""},
		{"A", ""},
		{"_X", ""},
		{"A1_B2", ""},
		{"PGUSER", ""},
		{"", "must match"},
		{"gh_token", "must match"},
		{"1ABC", "must match"},
		{"GH-TOKEN", "must match"},
		{"GH TOKEN", "must match"},
		{"PATH", "reserved"},
		{"IFS", "reserved"},
		{"BASH_ENV", "reserved"},
		{"ENV", "reserved"},
		{"AI_AGENT", "reserved"},
		{"LD_PRELOAD", "reserved"},
		{"LD_", "reserved"},
		{"DYLD_LIBRARY_PATH", "reserved"},
		{"RAFIKI_SECRETS_KEY", "reserved"},
		{"ANTHROPIC_API_KEY", "reserved"},
	}
	for _, tc := range cases {
		err := ValidEnvName(tc.name)
		if tc.wantErr == "" {
			ck.NoError(err, "ValidEnvName(%q)", tc.name)
			continue
		}
		ck.Error(err, "ValidEnvName(%q) must be refused", tc.name)
		if err != nil {
			ck.StrContains(err.Error(), tc.wantErr, "ValidEnvName(%q) message", tc.name)
		}
	}
}

func TestSecretCleanDescription(t *testing.T) {
	ck := assert.NewCollecting(t)
	ok := []struct {
		in   string
		want string
	}{
		{"", ""},
		{"PAT for brentg/* repos", "PAT for brentg/* repos"},
		{"line\nbreak", "linebreak"},
		{"tab\there", "tabhere"},
		{"cr\rhere", "crhere"},
		{"nul\x00here", "nulhere"},
		{"del\x7fhere", "delhere"},
		{"nel\u0085here", "nelhere"},
		{"c1\u009bhere", "c1here"},
		{strings.Repeat("x", 200), strings.Repeat("x", 200)},
	}
	for _, tc := range ok {
		got, err := CleanDescription(tc.in)
		ck.NoError(err, "CleanDescription(%q)", tc.in)
		ck.Eq(tc.want, got, "CleanDescription(%q)", tc.in)
	}

	_, err := CleanDescription(strings.Repeat("x", 201))
	ck.Error(err, "a 201-rune description is refused")
	if err != nil {
		ck.StrContains(err.Error(), "200", "the cap is named")
	}

	// The limit is counted in runes, not bytes: 200 multi-byte runes fit.
	multi := strings.Repeat("é", 200)
	got, err := CleanDescription(multi)
	ck.NoError(err, "200 multi-byte runes fit")
	ck.Eq(multi, got, "multi-byte runes are counted as characters")
}

func TestSecretValidate(t *testing.T) {
	ck := assert.NewCollecting(t)

	validRafiki := Definition{
		Name: "github", Source: SourceRafiki,
		Fields: []Field{{Key: "token", Env: "GH_TOKEN", Scrub: true}},
	}
	validVault := Definition{
		Name: "staging-db", Source: SourceVault, Path: "database/creds/staging-readonly",
		Fields: []Field{{Key: "username", Env: "PGUSER"}, {Key: "password", Env: "PGPASSWORD", Scrub: true}},
	}
	validAllFields := Definition{
		Name: "npm", Source: SourceVault, Path: "secret/data/npm", AllFields: true,
	}

	cases := []struct {
		name    string
		def     Definition
		wantErr string
	}{
		{"rafiki", validRafiki, ""},
		{"vault", validVault, ""},
		{"vault all fields", validAllFields, ""},
		{"bad name", Definition{Name: "GitHub", Source: SourceRafiki,
			Fields: []Field{{Key: "t", Env: "T"}}}, "must match"},
		{"control chars in description", Definition{
			Name: "github", Source: SourceRafiki, Description: "two\nlines",
			Fields: []Field{{Key: "t", Env: "T"}},
		}, "control characters"},
		{"description too long", Definition{
			Name: "github", Source: SourceRafiki, Description: strings.Repeat("x", 201),
			Fields: []Field{{Key: "t", Env: "T"}},
		}, "200"},
		{"rafiki without fields", Definition{Name: "github", Source: SourceRafiki}, "at least one field"},
		{"rafiki with a path", Definition{
			Name: "github", Source: SourceRafiki, Path: "secret/data/x",
			Fields: []Field{{Key: "t", Env: "T"}},
		}, "takes no path"},
		{"rafiki with all fields", Definition{
			Name: "github", Source: SourceRafiki, AllFields: true,
			Fields: []Field{{Key: "t", Env: "T"}},
		}, "cannot expose all fields"},
		{"vault without a path", Definition{Name: "db", Source: SourceVault}, "requires a path"},
		{"unknown source", Definition{
			Name: "github", Source: SourceKind("env"),
			Fields: []Field{{Key: "t", Env: "T"}},
		}, "source must be"},
		{"empty field key", Definition{
			Name: "github", Source: SourceRafiki,
			Fields: []Field{{Key: "", Env: "T"}},
		}, "must not be empty"},
		{"duplicate field key", Definition{
			Name: "github", Source: SourceRafiki,
			Fields: []Field{{Key: "t", Env: "T1"}, {Key: "t", Env: "T2"}},
		}, "duplicate field key"},
		{"invalid env name", Definition{
			Name: "github", Source: SourceRafiki,
			Fields: []Field{{Key: "t", Env: "PATH"}},
		}, "reserved"},
		{"duplicate env name", Definition{
			Name: "github", Source: SourceRafiki,
			Fields: []Field{{Key: "a", Env: "TOKEN"}, {Key: "b", Env: "TOKEN"}},
		}, "both map env TOKEN"},
	}
	for _, tc := range cases {
		err := tc.def.Validate()
		if tc.wantErr == "" {
			ck.NoError(err, "%s", tc.name)
			continue
		}
		ck.Error(err, "%s must be refused", tc.name)
		if err != nil {
			ck.StrContains(err.Error(), tc.wantErr, "%s message", tc.name)
		}
	}
}

func TestSecretGeneratedEnv(t *testing.T) {
	ck := assert.NewCollecting(t)
	cases := []struct {
		name, key, want string
	}{
		{"github", "token", "SECRET_GITHUB_TOKEN"},
		{"npm", "authToken", "SECRET_NPM_AUTHTOKEN"},
		{"prod-db", "pass.word", "SECRET_PROD_DB_PASS_WORD"},
		{"aws.prod", "secret/access", "SECRET_AWS_PROD_SECRET_ACCESS"},
		{"x_y", "a b", "SECRET_X_Y_A_B"},
	}
	for _, tc := range cases {
		ck.Eq(tc.want, GeneratedEnv(tc.name, tc.key), "GeneratedEnv(%q, %q)", tc.name, tc.key)
	}
}

func TestSecretCheckValue(t *testing.T) {
	ck := assert.NewCollecting(t)
	scrub := Field{Key: "token", Env: "TOKEN", Scrub: true}
	plain := Field{Key: "username", Env: "USER", Scrub: false}

	ck.NoError(CheckValue(scrub, []byte("12345678")), "a scrubbed value at the minimum length")
	ck.NoError(CheckValue(scrub, []byte("123456789")), "a scrubbed value above the minimum length")
	ck.Error(CheckValue(scrub, []byte("1234567")), "a scrubbed value one byte short")
	ck.Error(CheckValue(scrub, nil), "a scrubbed nil value")
	ck.NoError(CheckValue(plain, []byte("u")), "a non-secret value is exempt")
	ck.NoError(CheckValue(plain, nil), "a non-secret nil value is exempt")
}

func TestSecretEnvConflicts(t *testing.T) {
	ck := assert.NewCollecting(t)

	ck.NoError(EnvConflicts(nil), "no definitions")
	ck.NoError(EnvConflicts([]Definition{
		{Name: "a", Fields: []Field{{Env: "A"}}},
		{Name: "b", Fields: []Field{{Env: "B"}}},
	}), "distinct env names")

	err := EnvConflicts([]Definition{
		{Name: "github", Fields: []Field{{Key: "token", Env: "TOKEN"}}},
		{Name: "aws", Fields: []Field{{Key: "key", Env: "TOKEN"}}},
	})
	ck.Error(err, "two definitions mapping one env name")
	if err != nil {
		ck.StrContains(err.Error(), "github", "the first definition is named")
		ck.StrContains(err.Error(), "aws", "the second definition is named")
		ck.StrContains(err.Error(), "TOKEN", "the env name is named")
	}

	err = EnvConflicts([]Definition{
		{Name: "github", Fields: []Field{{Env: "TOKEN"}, {Env: "TOKEN"}}},
	})
	ck.Error(err, "one definition mapping an env name twice")
}
