// SPDX-License-Identifier: Apache-2.0

package integration_test

// End-to-end coverage of the secret-definition Connect surface on a REAL
// daemon: a user token writes, reads and deletes its own definitions, a sealed
// value is accepted and never echoed, and the write is refused to the two
// credentials that must never reach it.
//
// What only this file can prove, because everything here drives a daemon
// subprocess over the mounted routes:
//   - the store is actually wired: main.go's SetSecretStore/SetSecretManager
//     pair is what makes the verbs reach a database at all (an unwired manager
//     answers Unavailable, which the first Put would fail with);
//   - has_value reports the field KEYS a value was stored for, and no value is
//     in the response bytes;
//   - the policy row is namedUser through the MOUNTED route, with credentials a
//     test can really obtain: the unix socket's local trust and a real child's
//     per-child secret (RAFIKI_MCP_TOKEN, taken from a spawned fake-claude
//     child's recorded environment exactly as TestConnectInstallExecutorRoute
//     Admission does) are both refused.
//
// -count=1 always: go test caching cannot see through to a daemon subprocess.

import (
	"context"
	"os"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"

	"github.com/multigres/testkit/assert"
)

// dropSecretDefinitions hard-deletes the definitions (and their sealed values)
// a run created, so the shared scratch database does not accumulate them: the
// user is tombstoned by createMCPUser's cleanup, but a secret definition has no
// FK to it and would outlive the user. The values go first because that FK has
// no ON DELETE.
func dropSecretDefinitions(t *testing.T, name string) {
	t.Helper()
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		return
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		pool, err := pgxpool.New(ctx, dsn)
		if err != nil {
			t.Logf("cleanup pool: %v", err)
			return
		}
		defer pool.Close()
		if _, err := pool.Exec(ctx, `
			DELETE FROM conversations.secret_value
			 WHERE definition_id IN (SELECT id FROM conversations.secret_definition WHERE name = $1)`, name); err != nil {
			t.Logf("cleanup secret values: %v", err)
		}
		if _, err := pool.Exec(ctx, `DELETE FROM conversations.secret_definition WHERE name = $1`, name); err != nil {
			t.Logf("cleanup secret definitions: %v", err)
		}
	})
}

// TestSecretDefinitions drives the whole write surface with a user credential,
// then proves both refusals through the mounted route.
func TestSecretDefinitions(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	d, dumps := bootMCPChildDaemon(t, "RAFIKI_SECRETS_KEY="+mcpOAuthSecretsKey(t))
	userToken := d.createMCPUser(t)

	name := "gh-" + uniqueSuffix()
	dropSecretDefinitions(t, name)
	// Long enough for a scrub:true field (the store's minimum is 8 bytes), and
	// unique per run so a hit in a response cannot be a coincidence.
	value := "ghp-" + uniqueSuffix()

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	client := peerSendClient(d)

	// A user credential writes its own definition. Owner, id and version are
	// never request fields: the daemon takes the owner from the connection and
	// assigns the rest.
	put, err := client.PutSecretDefinition(ctx, authorize(userToken, connect.NewRequest(&rafikiv1.PutSecretDefinitionRequest{
		Definition: &rafikiv1.SecretDefinition{
			Name:        name,
			Description: "integration token",
			Source:      "rafiki",
			Fields:      []*rafikiv1.SecretField{{Key: "token", Env: "GH_TOKEN"}},
		},
	})))
	ck.NoError(err, "PutSecretDefinition")
	ck.Eq(name, put.Msg.GetDefinition().GetName(), "stored name")
	ck.Empty(put.Msg.GetDefinition().GetHasValue(), "a definition written without values reports none")

	// The value write reaches the store and answers the definition's new
	// version. Nothing about the value is echoed.
	val, err := client.PutSecretValue(ctx, authorize(userToken, connect.NewRequest(&rafikiv1.PutSecretValueRequest{
		Name: name, Field: "token", Value: []byte(value),
	})))
	ck.NoError(err, "PutSecretValue")
	ck.Greater(1, val.Msg.GetVersion(), "PutSecretValue version (must have moved past the definition's first version)")

	// The list shows has_value naming the KEY, and carries no value anywhere.
	list, err := client.ListSecretDefinitions(ctx, authorize(userToken, connect.NewRequest(&rafikiv1.ListSecretDefinitionsRequest{})))
	ck.NoError(err, "ListSecretDefinitions")
	var row *rafikiv1.SecretDefinition
	for _, r := range list.Msg.GetRows() {
		if r.GetName() == name {
			row = r
		}
	}
	ck.Require().NotNil(row, "the written definition must be listed")
	ck.EqDiff([]string{"token"}, row.GetHasValue(), "has_value names the field keys that carry a value")
	listBytes, err := proto.Marshal(list.Msg)
	ck.Require().NoError(err, "marshal list")
	ck.NotStrContains(string(listBytes), value, "ListSecretDefinitions carried the value")
	ck.NotStrContains(row.String(), value, "the listed row carried the value")

	// A value below the minimum for a scrubbed field is the caller's fault.
	_, err = client.PutSecretValue(ctx, authorize(userToken, connect.NewRequest(&rafikiv1.PutSecretValueRequest{
		Name: name, Field: "token", Value: []byte("short"),
	})))
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "a short value must be InvalidArgument: %v", err)
	ck.NotStrContains(err.Error(), "short", "the refusal echoed the value")

	// Delete tombstones it; the list no longer offers it.
	_, err = client.DeleteSecretDefinition(ctx, authorize(userToken, connect.NewRequest(&rafikiv1.DeleteSecretDefinitionRequest{Name: name})))
	ck.NoError(err, "DeleteSecretDefinition")
	list, err = client.ListSecretDefinitions(ctx, authorize(userToken, connect.NewRequest(&rafikiv1.ListSecretDefinitionsRequest{})))
	ck.NoError(err, "ListSecretDefinitions after delete")
	for _, r := range list.Msg.GetRows() {
		ck.NotEq(name, r.GetName(), "a deleted definition must not be listed")
	}

	// ── the two credentials that must never reach this surface ──────────────
	// The unix socket is local trust: no identity at all. The policy row is
	// namedUser, which refuses it.
	_, err = d.control(t).PutSecretValue(ctx, connect.NewRequest(&rafikiv1.PutSecretValueRequest{
		Name: name, Field: "token", Value: []byte(value),
	}))
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err),
		"PutSecretValue over the unix socket with no credential must be PermissionDenied: %v", err)

	// A real child's per-child secret, obtained the way a spawned child holds
	// it: from the environment the daemon actually launched it with.
	child := mcpSpawnClaudeChild(t, mcpConnect(t, d.proxyURL, userToken), "secret-defs-child")
	dump := waitClaudeDump(t, d, dumps, child)
	childToken := dump.envValue("RAFIKI_MCP_TOKEN")
	ck.NotEq("", childToken, "the spawned child's environment carries no RAFIKI_MCP_TOKEN")

	// The credential resolves (ListModels is anyCaller), so the refusal below
	// is the policy row and not an invalid token.
	if _, err := client.ListModels(ctx, authorize(childToken, connect.NewRequest(&rafikiv1.ListModelsRequest{}))); err != nil {
		t.Fatalf("ListModels as the child credential = %v, want it admitted: the refusal below would prove nothing", err)
	}
	_, err = client.PutSecretValue(ctx, authorize(childToken, connect.NewRequest(&rafikiv1.PutSecretValueRequest{
		Name: name, Field: "token", Value: []byte(value),
	})))
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err),
		"PutSecretValue as a child credential must be PermissionDenied: %v", err)
	_, err = client.ListSecretDefinitions(ctx, authorize(childToken, connect.NewRequest(&rafikiv1.ListSecretDefinitionsRequest{})))
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err),
		"ListSecretDefinitions as a child credential must be PermissionDenied: %v", err)
}
