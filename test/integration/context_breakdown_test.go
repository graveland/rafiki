// SPDX-License-Identifier: Apache-2.0

package integration_test

// End-to-end proof that the daemon measures an agent's last request and serves
// the breakdown over the mounted Connect route with the owner boundary intact.
// Both agent kinds are covered: a fundi child driven by a fake Anthropic
// provider, and a claude child driven through the daemon's proxy face by the
// fakeclaude fixture.

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/multigres/testkit/assert"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/protocol"
)

func contextBreakdownGroupTokens(resp *rafikiv1.GetContextBreakdownResponse) int64 {
	var sum int64
	for _, g := range resp.GetGroups() {
		sum += g.GetTokens()
	}
	return sum
}

func waitForContextBreakdown(
	t *testing.T,
	client rafikiv1connect.ControlClient,
	token, childID string,
	timeout time.Duration,
) *rafikiv1.GetContextBreakdownResponse {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		resp, err := client.GetContextBreakdown(ctx,
			authorize(token, connect.NewRequest(&rafikiv1.GetContextBreakdownRequest{ChildId: childID})))
		cancel()
		if err == nil {
			return resp.Msg
		}
		lastErr = err
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("GetContextBreakdown(%s) never succeeded: %v", childID, lastErr)
	return nil
}

func writeClaudeBreakdownProviders(t *testing.T, baseURL string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "providers.toml")
	body := fmt.Sprintf(`default_provider = "anthropic"

[providers.anthropic]
kind = "anthropic"
base_url = %q
api_key_env = "ANTHROPIC_API_KEY"

[providers.anthropic.models.sonnet]
id = "sonnet"
context_window = 200000

[providers.anthropic.models."claude-haiku-4-5"]
id = "claude-haiku-4-5"
context_window = 200000
`, baseURL)
	assert.NewAborting(t).NoError(os.WriteFile(path, []byte(body), 0o600), "write claude breakdown providers")
	return path
}

func waitForOverheadSummary(
	t *testing.T,
	client rafikiv1connect.ControlClient,
	token, childID string,
	timeout time.Duration,
) *rafikiv1.ChildSummary {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		resp, err := client.GetChild(ctx,
			authorize(token, connect.NewRequest(&rafikiv1.GetChildRequest{ChildId: childID})))
		cancel()
		if err == nil {
			if sum := resp.Msg.GetChild(); sum.ContextOverheadTokens != nil {
				return sum
			}
		} else {
			lastErr = err
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("the child summary never carried measured overhead tokens: %v", lastErr)
	return nil
}

func spawnBreakdownChild(
	t *testing.T,
	client rafikiv1connect.ControlClient,
	token, kind, model string,
) string {
	t.Helper()
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	resp, err := client.Spawn(ctx, authorize(token, connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd:       "/tmp",
		NoSession: true,
		Kind:      kind,
		Model:     model,
	})))
	ck.NoError(err, "spawn %s child", kind)
	ck.NotEq("", resp.Msg.GetChildId(), "spawn returned no child id")
	return resp.Msg.GetChildId()
}

func sendBreakdownPrompt(
	t *testing.T,
	client rafikiv1connect.ControlClient,
	token, childID, text string,
) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err := client.Send(ctx, authorize(token, connect.NewRequest(&rafikiv1.SendRequest{
		ChildId: childID,
		Mode:    rafikiv1.SendMode_SEND_MODE_PROMPT,
		Blocks:  []*rafikiv1.ContentBlock{{Block: &rafikiv1.ContentBlock_Text{Text: &rafikiv1.TextBlock{Text: text}}}},
	})))
	assert.NewAborting(t).NoError(err, "Send(%q)", text)
}

func assertBreakdownBoundaries(
	t *testing.T,
	client rafikiv1connect.ControlClient,
	ownerToken, otherToken, childID, quietChildID string,
) {
	t.Helper()
	ck := assert.NewCollecting(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	_, err := client.GetContextBreakdown(ctx,
		authorize(otherToken, connect.NewRequest(&rafikiv1.GetContextBreakdownRequest{ChildId: childID})))
	ck.Require().Error(err, "another user's GetContextBreakdown must fail")
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "another user's refusal")

	_, err = client.GetContextBreakdown(ctx,
		authorize(ownerToken, connect.NewRequest(&rafikiv1.GetContextBreakdownRequest{ChildId: quietChildID})))
	ck.Require().Error(err, "an agent with no completed request must fail")
	ck.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "no-turn refusal")
	ck.StrContains(err.Error(), "this agent has not completed a request yet", "no-turn refusal text")
}

func TestContextBreakdown(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	fake := newBlockingFakeLLM(t)
	d := bootDaemonDB(t, nextDaemonID(),
		append(noRealProviderEnv(), "RAFIKI_PROVIDERS="+writeFakeSSEProviders(t, fake.srv.URL))...)
	t.Cleanup(func() {
		d.stopDaemonNoRemove()
		os.RemoveAll(d.homeDir)
	})
	release := releaseBlockedOnce(fake)
	t.Cleanup(release)
	release()

	ownerToken := d.createMCPUser(t)
	otherToken := d.createMCPUser(t)
	client := peerSendClient(d)

	childID := spawnBreakdownChild(t, client, ownerToken, protocol.KindFundi, "fakellm/mini")
	quietChildID := spawnBreakdownChild(t, client, ownerToken, protocol.KindFundi, "fakellm/mini")
	t.Cleanup(func() { killChildren(t, d.control(t), childID, quietChildID) })

	sendBreakdownPrompt(t, client, ownerToken, childID, "Describe the request breakdown.")

	resp := waitForContextBreakdown(t, client, ownerToken, childID, 60*time.Second)
	ck.True(resp.GetPromptTokens() > 0, "the fake provider reported prompt tokens: %d", resp.GetPromptTokens())
	ck.Eq(resp.GetPromptTokens(), contextBreakdownGroupTokens(resp),
		"group tokens must sum to prompt_tokens")
	ck.True(len(resp.GetGroups()) > 0, "the breakdown must carry groups")
	ck.Eq(int32(0), resp.GetContextWindow(), "the fake model's window is unknown")
	ck.Eq(int64(0), resp.GetContextWarningTokens(), "an unknown window reports 0 warning tokens")
	sum := waitForOverheadSummary(t, client, ownerToken, childID, 30*time.Second)
	ck.Eq(resp.GetOverheadTokens(), sum.GetContextOverheadTokens(),
		"the child summary must carry the measured overhead tokens")

	assertBreakdownBoundaries(t, client, ownerToken, otherToken, childID, quietChildID)
}

func TestContextBreakdownClaude(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	up := newCaptureUpstream(t)
	d, _ := claudeDeliveryDaemon(t,
		"RAFIKI_PROVIDERS="+writeClaudeBreakdownProviders(t, up.srv.URL),
		"FAKE_CLAUDE_TURNS=1",
		"FAKE_CLAUDE_REQUEST_MODEL=claude-haiku-4-5",
	)

	ownerToken := d.createMCPUser(t)
	otherToken := d.createMCPUser(t)
	client := peerSendClient(d)

	childID := spawnBreakdownChild(t, client, ownerToken, protocol.KindClaude, "anthropic/sonnet")
	quietChildID := spawnBreakdownChild(t, client, ownerToken, protocol.KindClaude, "anthropic/sonnet")
	t.Cleanup(func() { killChildren(t, d.control(t), childID, quietChildID) })

	sendBreakdownPrompt(t, client, ownerToken, childID, "Describe the request breakdown.")

	resp := waitForContextBreakdown(t, client, ownerToken, childID, 90*time.Second)
	ck.True(resp.GetPromptTokens() > 0, "the fake provider reported prompt tokens: %d", resp.GetPromptTokens())
	ck.Eq(resp.GetPromptTokens(), contextBreakdownGroupTokens(resp),
		"group tokens must sum to prompt_tokens")

	var tools *rafikiv1.ContextGroup
	for _, g := range resp.GetGroups() {
		if g.GetSection() == "overhead" && g.GetKind() == "tools" {
			tools = g
			break
		}
	}
	ck.Require().NotNil(tools, "the claude request's tools must appear as an overhead tools group")
	ck.True(tools.GetBytes() > 0, "the tools group must carry the size of the tool definitions")
	ck.True(resp.GetContextWindow() > 0, "the seeded providers declare the child's window: %d", resp.GetContextWindow())
	ck.True(resp.GetContextWarningTokens() > 0,
		"context_warning_tokens must be non-zero when the warning is enabled and the window known: %d",
		resp.GetContextWarningTokens())
	ck.True(resp.GetContextWarningTokens() < int64(resp.GetContextWindow()),
		"the warning threshold lies inside the window")
	sum := waitForOverheadSummary(t, client, ownerToken, childID, 30*time.Second)
	ck.Eq(resp.GetOverheadTokens(), sum.GetContextOverheadTokens(),
		"the child summary must carry the measured overhead tokens")

	assertBreakdownBoundaries(t, client, ownerToken, otherToken, childID, quietChildID)
}
