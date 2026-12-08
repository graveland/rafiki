// SPDX-License-Identifier: Apache-2.0

package rafikidconfig_test

import (
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/rafikidconfig"
)

func TestSplitDSNPassword(t *testing.T) {
	for _, tc := range []struct {
		name, in, stripped, pw string
		present                bool
	}{
		{"URL", "postgres://u:p@host:5432/db?sslmode=require", "postgres://u@host:5432/db?sslmode=require", "p", true},
		{"raw at", "postgres://u:p@ss@host/db", "postgres://u@host/db", "p@ss", true},
		{"encoded at", "postgresql://u:p%40ss@host/db", "postgresql://u@host/db", "p@ss", true},
		{"query overrides userinfo", "postgres://u:first@host/db?%70assword=second&sslmode=require&password=third", "postgres://u@host/db?sslmode=require", "second", true},
		{"URL empty", "postgres://u:@host/db", "postgres://u@host/db", "", true},
		{"URL no password", "postgres://u@host/db?application_name=password", "postgres://u@host/db?application_name=password", "", false},
		{"keywords", "host=h password=p dbname=mydb", "host=h dbname=mydb", "p", true},
		{"quoted", `host = 'a b' password = 'p\'a ss\\w' user=u`, `host = 'a b' user=u`, `p'a ss\w`, true},
		{"duplicates", `password=first host=h password='last'`, `host=h`, "last", true},
		{"empty password", `host=h password=`, `host=h`, "", true},
		{"keyword no password", ` host=h application_name='password=not-a-secret' `, ` host=h application_name='password=not-a-secret' `, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			stripped, pw, ok, err := rafikidconfig.SplitDSNPassword(tc.in)
			c.NoError(err)
			c.Eq(tc.present, ok)
			c.Eq(tc.stripped, stripped)
			c.Eq(tc.pw, pw)
		})
	}
}

func TestSplitDSNPasswordRejectsMalformedDSNsWithoutEchoingInput(t *testing.T) {
	for _, s := range []string{
		"nonsense", "=empty-key", "POSTGRES://u:secret@host/db?x=y", "PostgreSQL://u:secret@host/db?x=y", "postgres:/u:secret@host/db?x=y", "host=h PASSWORD=secret", "postgres://host/db?Password=secret", "bad key=x", `host=h password='secret`, `host=h password=secret\`,
		"postgres://u:secret%ZZ@host/db", "postgres://host/db?password=secret%XX", "postgres://u:secret@[invalid/db",
	} {
		stripped, pw, ok, err := rafikidconfig.SplitDSNPassword(s)
		if err == nil || strings.Contains(err.Error(), "secret") || ok || stripped != "" || pw != "" {
			t.Errorf("expected redacted error for malformed DSN, got %v", err)
		}
	}
}
