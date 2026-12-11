// SPDX-License-Identifier: Apache-2.0

package tools

import (
	"context"
	"errors"
	"testing"

	"github.com/multigres/testkit/assert"
)

// TestSecretListRendersOneLinePerSecret pins the output shape the model reads:
// name, description, env names, one secret per line.
func TestSecretListRendersOneLinePerSecret(t *testing.T) {
	c := assert.NewAborting(t)
	resolver := &fakeSecretResolver{infos: []SecretInfo{
		{Name: "github", Description: "GitHub token", Env: []string{"GH_TOKEN"}},
		{Name: "staging-db", Description: "Staging database", Env: []string{"PGUSER", "PGPASSWORD"}},
	}}
	tool, err := SecretListBlueprint{}.Materialize(ToolOpts{Secrets: resolver})
	c.NoError(err)
	c.Require().NotNil(tool, "secret_list must materialize when a resolver is configured")

	res, err := tool.Execute(context.Background(), ToolInput(`{}`))
	c.NoError(err)
	c.Eq("github: GitHub token [GH_TOKEN]\n"+
		"staging-db: Staging database [PGUSER, PGPASSWORD]", res.Text)
}

// TestSecretListMarksVaultDefinitions pins that a definition Plan A cannot
// resolve is listed and marked rather than hidden: the model would otherwise
// believe the name in the operator's config does not exist.
func TestSecretListMarksVaultDefinitions(t *testing.T) {
	c := assert.NewAborting(t)
	tool, err := SecretListBlueprint{}.Materialize(ToolOpts{Secrets: &fakeSecretResolver{infos: []SecretInfo{
		{Name: "staging-vault", Description: "From Vault", Env: []string{"VAULT_USER"}, Vault: true},
	}}})
	c.NoError(err)
	c.Require().NotNil(tool)

	res, err := tool.Execute(context.Background(), ToolInput(`{}`))
	c.NoError(err)
	c.Eq("staging-vault: From Vault [VAULT_USER] vault (not configured)", res.Text)
}

// TestSecretListEmptySetSaysSo pins the empty answer: a child granted nothing
// must be told that, not handed a blank line.
func TestSecretListEmptySetSaysSo(t *testing.T) {
	c := assert.NewAborting(t)
	tool, err := SecretListBlueprint{}.Materialize(ToolOpts{Secrets: &fakeSecretResolver{}})
	c.NoError(err)
	c.Require().NotNil(tool)

	res, err := tool.Execute(context.Background(), ToolInput(`{}`))
	c.NoError(err)
	c.StrContains(res.Text, "no secrets are available", "an empty set is stated")
}

// TestSecretListDeclinesWithoutAResolver pins the nil-means-decline rule: a
// caller with no resolver has no bash that could use a name, so a list would
// advertise an operation that can only fail.
func TestSecretListDeclinesWithoutAResolver(t *testing.T) {
	c := assert.NewAborting(t)
	tool, err := SecretListBlueprint{}.Materialize(ToolOpts{})
	c.NoError(err)
	c.Nil(tool, "secret_list must decline with no resolver")

}

// TestSecretListOmitsAnEmptyDescription pins the line for a definition with no
// description: no double gap, and the env list still there.
func TestSecretListOmitsAnEmptyDescription(t *testing.T) {
	c := assert.NewAborting(t)
	resolver := &fakeSecretResolver{infos: []SecretInfo{{Name: "github", Env: []string{"GH_TOKEN"}}}}
	tool, err := SecretListBlueprint{}.Materialize(ToolOpts{
		Secrets: resolver,
	})
	c.NoError(err)
	c.Require().NotNil(tool)
	res, err := tool.Execute(context.Background(), ToolInput(`{}`))
	c.NoError(err)
	c.Eq("github: [GH_TOKEN]", res.Text, "an empty description leaves no double gap")
}

// TestSecretListReportsAListFailure pins that a store failure is the tool's
// error rather than an empty list the model would read as "granted nothing".
func TestSecretListReportsAListFailure(t *testing.T) {
	c := assert.NewAborting(t)
	tool, err := SecretListBlueprint{}.Materialize(ToolOpts{
		Secrets: &fakeSecretResolver{listErr: errors.New("store down")},
	})
	c.NoError(err)
	c.Require().NotNil(tool)
	_, err = tool.Execute(context.Background(), ToolInput(`{}`))
	c.Error(err)
	c.StrContains(err.Error(), "store down")
}
