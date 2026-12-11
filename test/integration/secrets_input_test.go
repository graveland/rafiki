// SPDX-License-Identifier: Apache-2.0

package integration_test

// End-to-end coverage of the input refusal on the mounted route: a child
// credential sends an agent message carrying one of its owner's sealed values
// and is refused with the definition named and the value absent; the same
// sentence naming the environment variable is accepted and delivered.
//
// What only this file can prove, because it drives a real daemon subprocess
// over the mounted routes:
//   - the scrub set reaches the refusal: a value written through the Connect
//     manager is found by the very next send, with no restart and no TTL wait
//     (the write invalidates the owner's cached scrubber);
//   - the owner is the SENDER's, resolved from its stored row, not a request
//     field;
//   - a refusal queues nothing: the target's inbox is untouched, so the model
//     can retry with the env var name and nothing is delivered twice.
//
// -count=1 always: go test caching cannot see through to a daemon subprocess.

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"connectrpc.com/connect"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"

	"github.com/multigres/testkit/assert"
)

// TestSecretInputAgentSendRefused drives agent_send through the mounted
// Connect route with a real child credential and a real sealed value.
func TestSecretInputAgentSendRefused(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	d, dumps := agentSendDaemon(t, "RAFIKI_SECRETS_KEY="+mcpOAuthSecretsKey(t))
	token := d.createMCPUser(t)

	name := "gh-input-" + uniqueSuffix()
	dropSecretDefinitions(t, name)
	// Long enough to be a scrub form (the store's minimum for a scrubbed field
	// is 8 bytes), and unique per run so a hit in the refusal cannot be luck.
	value := "ghp-" + uniqueSuffix()

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	client := peerSendClient(d)

	_, err := client.PutSecretDefinition(ctx, authorize(token, connect.NewRequest(&rafikiv1.PutSecretDefinitionRequest{
		Definition: &rafikiv1.SecretDefinition{
			Name:        name,
			Description: "input refusal",
			Source:      "rafiki",
			Fields:      []*rafikiv1.SecretField{{Key: "token", Env: "GH_TOKEN"}},
		},
	})))
	ck.NoError(err, "PutSecretDefinition")
	_, err = client.PutSecretValue(ctx, authorize(token, connect.NewRequest(&rafikiv1.PutSecretValueRequest{
		Name: name, Field: "token", Value: []byte(value),
	})))
	ck.NoError(err, "PutSecretValue")

	// The target is spawned with no prompt, so its inbox starts empty and any
	// row after the send is the send's own.
	target := ownerScopedSpawnFundi(t, ctx, client, token, "secret-input-target")
	// A claude child's per-child credential is the only one a test can obtain;
	// the refusal path is the sender's stored owner, not its kind.
	sender, credential := ownerScopedCredentialChild(t, d, dumps, token, "secret-input-sender")
	pool := openPool(t, os.Getenv("RAFIKI_TEST_DSN"))

	err = peerSend(ctx, client, credential, target, "here is the token: "+value, rafikiv1.SendMode_SEND_MODE_PROMPT)
	ck.Require().NotNil(err, "an agent message carrying the value must be refused")
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "the refusal is InvalidArgument: %v", err)
	ck.StrContains(err.Error(), "the value of secret "+name+".token", "the refusal names the definition and field")
	ck.StrContains(err.Error(), "refer to its environment variable", "the refusal says what to do instead")
	ck.NotStrContains(err.Error(), value, "the refusal repeated the value")
	ck.Empty(agentSendInboxRows(t, pool, target), "a refused message must not queue a row")

	// The same tool through the mounted MCP face: a child credential's
	// agent_send binds to the controllerSpawner, a different route to the same
	// check. Refused here too, and still nothing queued.
	sess := mcpConnect(t, d.proxyURL, credential)
	res, mcpRefusal := mcpCallTool(t, sess, "agent_send", map[string]any{
		"agent": target, "message": "mcp: " + value,
	})
	ck.True(res.IsError, "the MCP face's agent_send must refuse the value")
	ck.StrContains(mcpRefusal, "the value of secret "+name+".token", "the MCP refusal names the definition and field")
	ck.NotStrContains(mcpRefusal, value, "the MCP refusal repeated the value")
	ck.Empty(agentSendInboxRows(t, pool, target), "a refused MCP send must not queue a row")

	// The env var reference is accepted, and the row that lands is attributed
	// to the sender: the check refuses the value, not the tool.
	text := "here is the token: $GH_TOKEN"
	ck.NoError(peerSend(ctx, client, credential, target, text, rafikiv1.SendMode_SEND_MODE_PROMPT),
		"an env var reference must be accepted")
	rows := agentSendInboxRows(t, pool, target)
	ck.Require().Len(rows, 1, "the accepted message must queue exactly one row")
	ck.Eq(sender, rows[0].key, "the row is keyed on the sending child")
	waitPeerMessage(t, ctx, client, token, target,
		fmt.Sprintf(`from %s ("secret-input-sender"): %s`, sender, text), "message")

	mcpText := "mcp: $GH_TOKEN"
	mcpOK(t, sess, "agent_send", map[string]any{"agent": target, "message": mcpText})
	waitPeerMessage(t, ctx, client, token, target,
		fmt.Sprintf(`from %s ("secret-input-sender"): %s`, sender, mcpText), "message")
}
