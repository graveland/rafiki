// SPDX-License-Identifier: Apache-2.0

package integration_test

// End-to-end provider API keys on a real daemon with NO central keys.
//
// Every daemon these tests boot has both ANTHROPIC_API_KEY and
// OPENROUTER_API_KEY explicitly blank: the integration harness otherwise
// supplies a fake central anthropic key so existing fixtures can spawn, and a
// central key would hide exactly the behaviour under test. A fake upstream
// records the credential header of every /v1/messages request, so a key is
// pinned on the wire it actually travelled on rather than on a stored field.
//
// The tests cover:
//   - two users never share a key, for fundi children and proxied claude
//     children (which prove themselves through X-Rafiki-Child-Token);
//   - a spawn with no key anywhere is refused by name;
//   - a Claude subscription passthrough child runs with no keys at all;
//   - a child inherits its parent's selection over a preset's;
//   - a selected key that is deleted never falls back to the central key;
//   - a per-boot token naming another user's child never spends that user's
//     key, with or without the sender's own valid child token;
//   - a selection survives a daemon restart and still spends the stored value;
//   - all five provider-key RPCs and SpawnRequest.provider_keys refuse a real
//     per-child credential through the mounted route.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/executorsdb"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

const providerKeysTestModel = "anthropic/claude-sonnet-4.6"

// ─── recording upstream ──────────────────────────────────────────────────────

// providerKeyRecord is the credential-bearing shape of one upstream request.
type providerKeyRecord struct {
	Path          string
	Model         string
	XAPIKey       string
	Authorization string
}

// providerKeyUpstream answers /v1/messages with a minimal SSE end_turn reply
// (or JSON when the request did not ask to stream), recording the credential
// header of every request.
type providerKeyUpstream struct {
	srv *httptest.Server

	mu   sync.Mutex
	reqs []providerKeyRecord
}

func newProviderKeyUpstream(t *testing.T) *providerKeyUpstream {
	t.Helper()
	u := &providerKeyUpstream{}
	u.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/messages" {
			http.NotFound(w, r)
			return
		}
		raw, _ := io.ReadAll(r.Body)
		var probe struct {
			Stream bool   `json:"stream"`
			Model  string `json:"model"`
		}
		_ = json.Unmarshal(raw, &probe)
		rec := providerKeyRecord{
			Path:          r.URL.Path,
			Model:         probe.Model,
			XAPIKey:       r.Header.Get("x-api-key"),
			Authorization: r.Header.Get("Authorization"),
		}
		u.mu.Lock()
		u.reqs = append(u.reqs, rec)
		u.mu.Unlock()
		if probe.Stream {
			replyFakeSSE(w, "done", 10, 5)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"msg_fake_1","type":"message","role":"assistant",` +
			`"model":"mini","content":[{"type":"text","text":"done"}],` +
			`"stop_reason":"end_turn","stop_sequence":null,` +
			`"usage":{"input_tokens":10,"output_tokens":5}}`))
	}))
	t.Cleanup(u.srv.Close)
	return u
}

func (u *providerKeyUpstream) requests() []providerKeyRecord {
	u.mu.Lock()
	defer u.mu.Unlock()
	out := make([]providerKeyRecord, len(u.reqs))
	copy(out, u.reqs)
	return out
}

// waitRequests waits until at least n requests have been recorded and returns
// them all.
func (u *providerKeyUpstream) waitRequests(t *testing.T, n int, timeout time.Duration) []providerKeyRecord {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if got := u.requests(); len(got) >= n {
			return got
		}
		time.Sleep(50 * time.Millisecond)
	}
	got := u.requests()
	t.Fatalf("upstream saw %d request(s), want at least %d: %+v", len(got), n, got)
	return nil
}

// ─── daemon fixture ──────────────────────────────────────────────────────────

// writeProviderKeysProviders points both key-taking providers at baseURL. The
// shipped anthropic entry is spelled out too because a custom registry
// replaces the built-in set.
func writeProviderKeysProviders(t *testing.T, baseURL string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "providers.toml")
	body := fmt.Sprintf(`default_provider = "anthropic"

[providers.anthropic]
kind = "anthropic"
base_url = %q
api_key_env = "ANTHROPIC_API_KEY"

[providers.openrouter]
kind = "anthropic-openrouter"
base_url = %q
api_key_env = "OPENROUTER_API_KEY"
`, baseURL, baseURL)
	assert.NewAborting(t).NoError(os.WriteFile(path, []byte(body), 0o600), "write providers fixture")
	return path
}

// providerKeyDaemonEnv is the environment every daemon here boots with: the
// custom registry, no central provider keys at all, a persistent secrets key
// for the sealed provider-key store, fast event buffers, and no executor pool.
func providerKeyDaemonEnv(providersPath, secretsKey string, extra ...string) []string {
	env := append(noRealProviderEnv(),
		"RAFIKI_PROVIDERS="+providersPath,
		"RAFIKI_EXECUTORS_ENABLED=0",
		"RAFIKI_SECRETS_KEY="+secretsKey,
		"ANTHROPIC_API_KEY=",
		"OPENROUTER_API_KEY=",
		"RAFIKI_EVENTBUF_DEBOUNCE_MS=250",
		"RAFIKI_EVENTBUF_MAX_WAIT_MS=1500",
	)
	return append(env, extra...)
}

func bootProviderKeysDaemon(t *testing.T, providersPath string, extra ...string) *daemon {
	t.Helper()
	d := bootDaemonDB(t, nextDaemonID(), providerKeyDaemonEnv(providersPath, mcpOAuthSecretsKey(t), extra...)...)
	t.Cleanup(func() {
		d.stopDaemonNoRemove()
		os.RemoveAll(d.homeDir)
	})
	return d
}

// createProviderKeyUser mints a user over the unix socket and returns its
// username and one-time bearer token. The caller registers its own cleanup so
// a restarting test can remove the user through the surviving daemon.
func createProviderKeyUser(t *testing.T, d *daemon) (username, token string) {
	t.Helper()
	c := assert.NewAborting(t)
	username = "pk-it-" + uniqueSuffix()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	resp, err := d.control(t).CreateUser(ctx, connect.NewRequest(&rafikiv1.CreateUserRequest{Username: username}))
	c.NoError(err, "CreateUser(%s)", username)
	c.NotEq("", resp.Msg.GetToken(), "CreateUser returned no token")
	return username, resp.Msg.GetToken()
}

func removeProviderKeyUser(t *testing.T, d *daemon, username string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if _, err := d.control(t).RemoveUser(ctx, connect.NewRequest(&rafikiv1.RemoveUserRequest{Username: username})); err != nil {
		t.Logf("RemoveUser(%s): %v", username, err)
	}
}

// ─── RPC helpers (all through the mounted route, with an explicit token) ─────

func putProviderKeyRow(t *testing.T, client rafikiv1connect.ControlClient, token, provider, name, value string, makeDefault bool) *rafikiv1.ProviderKeyRow {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	resp, err := client.PutProviderKey(ctx, authorize(token, connect.NewRequest(&rafikiv1.PutProviderKeyRequest{
		Provider: provider, Name: name, Value: value, MakeDefault: makeDefault,
	})))
	assert.NewAborting(t).NoError(err, "PutProviderKey(%s/%s)", provider, name)
	assert.NewAborting(t).NotEq("", resp.Msg.GetRow().GetHint(), "stored key carried no hint")
	return resp.Msg.GetRow()
}

func listProviderKeysResponse(t *testing.T, client rafikiv1connect.ControlClient, token string) *rafikiv1.ListProviderKeysResponse {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	resp, err := client.ListProviderKeys(ctx, authorize(token, connect.NewRequest(&rafikiv1.ListProviderKeysRequest{})))
	assert.NewAborting(t).NoError(err, "ListProviderKeys")
	return resp.Msg
}

func deleteProviderKeyRow(t *testing.T, client rafikiv1connect.ControlClient, token, provider, name string, force bool) *rafikiv1.DeleteProviderKeyResponse {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	resp, err := client.DeleteProviderKey(ctx, authorize(token, connect.NewRequest(&rafikiv1.DeleteProviderKeyRequest{
		Provider: provider, Name: name, Force: force,
	})))
	assert.NewAborting(t).NoError(err, "DeleteProviderKey(%s/%s)", provider, name)
	return resp.Msg
}

func spawnUserChild(t *testing.T, client rafikiv1connect.ControlClient, token string, req *rafikiv1.SpawnRequest) string {
	t.Helper()
	c := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	resp, err := client.Spawn(ctx, authorize(token, connect.NewRequest(req)))
	c.NoError(err, "Spawn(%s, model=%s)", req.GetKind(), req.GetModel())
	c.NotEq("", resp.Msg.GetChildId(), "Spawn returned no childId")
	return resp.Msg.GetChildId()
}

// ─── tests ───────────────────────────────────────────────────────────────────

// TestProviderKeysTwoUsersNeverShareAKey drives fundi children and proxied
// claude children for two users against one fake upstream: every request
// carries its own owner's key and never the other user's.
func TestProviderKeysTwoUsersNeverShareAKey(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	up := newProviderKeyUpstream(t)
	providers := writeProviderKeysProviders(t, up.srv.URL)
	events := t.TempDir()
	d := bootProviderKeysDaemon(t, providers,
		"CLAUDE_BINARY="+buildFakeClaude(t),
		"FAKE_CLAUDE_DIR="+events,
		"FAKE_CLAUDE_TURNS=1",
		"FAKE_CLAUDE_REQUEST_MODEL=claude-haiku-4-5",
	)
	client := d.connectClient()

	userA, tokenA := createProviderKeyUser(t, d)
	t.Cleanup(func() { removeProviderKeyUser(t, d, userA) })
	userB, tokenB := createProviderKeyUser(t, d)
	t.Cleanup(func() { removeProviderKeyUser(t, d, userB) })
	const keyA = "sk-ant-user-a-never-shared-0001"
	const keyB = "sk-ant-user-b-never-shared-0002"
	putProviderKeyRow(t, client, tokenA, "anthropic", "acme", keyA, true)
	putProviderKeyRow(t, client, tokenB, "anthropic", "personal", keyB, true)

	// fundi child for A: its turn carries A's key.
	fundiA := spawnUserChild(t, client, tokenA, &rafikiv1.SpawnRequest{
		Cwd: "/tmp", Name: "pk-fundi-a-" + uniqueSuffix(), Kind: protocol.KindFundi, Model: providerKeysTestModel,
	})
	sendPrompt(t, client, fundiA, "hello from fundi A")
	reqs := up.waitRequests(t, 1, 60*time.Second)
	c.Eq(keyA, reqs[0].XAPIKey, "fundi A request key")
	c.Eq("", reqs[0].Authorization, "fundi A must not carry a bearer credential")

	// fundi child for B: its turn carries B's key.
	fundiB := spawnUserChild(t, client, tokenB, &rafikiv1.SpawnRequest{
		Cwd: "/tmp", Name: "pk-fundi-b-" + uniqueSuffix(), Kind: protocol.KindFundi, Model: providerKeysTestModel,
	})
	sendPrompt(t, client, fundiB, "hello from fundi B")
	reqs = up.waitRequests(t, 2, 60*time.Second)
	c.Eq(keyB, reqs[1].XAPIKey, "fundi B request key")

	// Proxied claude child for A. Passthrough is off, so the proxy bills the
	// daemon's provider key: the child proves itself through X-Rafiki-Child-Token
	// and the proxy resolves A's stored key.
	claudeA := spawnUserChild(t, client, tokenA, &rafikiv1.SpawnRequest{
		Cwd: "/tmp", Name: "pk-claude-a-" + uniqueSuffix(), Kind: protocol.KindClaude, Model: providerKeysTestModel,
		PassthroughAuth: "off", NoSession: true,
	})
	sendPrompt(t, client, claudeA, "hello from claude A")
	reqs = up.waitRequests(t, 3, 60*time.Second)
	c.Eq(keyA, reqs[2].XAPIKey, "claude A proxied request key")

	claudeB := spawnUserChild(t, client, tokenB, &rafikiv1.SpawnRequest{
		Cwd: "/tmp", Name: "pk-claude-b-" + uniqueSuffix(), Kind: protocol.KindClaude, Model: providerKeysTestModel,
		PassthroughAuth: "off", NoSession: true,
	})
	sendPrompt(t, client, claudeB, "hello from claude B")
	reqs = up.waitRequests(t, 4, 60*time.Second)
	c.Eq(keyB, reqs[3].XAPIKey, "claude B proxied request key")

	for i, r := range reqs {
		if r.XAPIKey == keyA {
			c.NotContains([]int{1, 3}, i, "user A's key appeared on user B's request %d", i)
		}
		if r.XAPIKey == keyB {
			c.NotContains([]int{0, 2}, i, "user B's key appeared on user A's request %d", i)
		}
	}
}

// TestProviderKeysNoKeyIsRefusedAtSpawn pins the exact refusal a user with no
// key gets when the model's provider needs an API key and the daemon holds no
// central key either.
func TestProviderKeysNoKeyIsRefusedAtSpawn(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	up := newProviderKeyUpstream(t)
	providers := writeProviderKeysProviders(t, up.srv.URL)
	d := bootProviderKeysDaemon(t, providers)
	client := d.connectClient()
	user, token := createProviderKeyUser(t, d)
	t.Cleanup(func() { removeProviderKeyUser(t, d, user) })

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err := client.Spawn(ctx, authorize(token, connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd: "/tmp", Kind: protocol.KindFundi, Model: "openrouter/fake-model",
	})))
	c.Require().Error(err, "spawn with no key anywhere must be refused")
	c.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "spawn refusal code: %v", err)
	var ce *connect.Error
	c.Require().True(errors.As(err, &ce), "spawn error must be a *connect.Error, got %T", err)
	const want = "no API key for openrouter; add one with: rafiki key add openrouter/<name>"
	c.Eq(want, ce.Message(), "spawn refusal text")
	c.Len(up.requests(), 0, "a refused spawn must not reach an upstream")
}

// TestProviderKeysOAuthUserNeedsNoKey pins that a Claude subscription
// passthrough child runs with no keys anywhere: the daemon has no central key,
// the user has stored none, and the proxy forwards the caller's own credential
// with no daemon key attached. The child runs through an executor (daraja), the
// daemon's launch path that carries passthrough auth to a real Claude process.
func TestProviderKeysOAuthUserNeedsNoKey(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	dsn := requireExecutorDB(t)
	up := newProviderKeyUpstream(t)
	providers := writeProviderKeysProviders(t, up.srv.URL)
	id := nextDaemonID()
	d := bootDaemonDB(t, id, providerKeyDaemonEnv(providers, mcpOAuthSecretsKey(t),
		"RAFIKI_EXECUTORS_ENABLED=1",
		"RAFIKI_CONTROL_LISTEN=",
		"RAFIKI_PROXY_KINDS=claude",
	)...)
	t.Cleanup(func() {
		d.stopDaemonNoRemove()
		os.RemoveAll(d.homeDir)
	})
	pool := openPool(t, dsn)
	t.Cleanup(pool.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	ownerID, token := createRecallUser(t, pool, "pk-oauth-"+uniqueSuffix(), false)

	es := executorsdb.NewPostgresStore(pool)
	executor, credential, err := es.Create(ctx, executors.NewToken{
		Labels: map[string]string{"machine": id}, OwnerUserID: ownerID,
		WorkspaceMode: "pinned", Isolation: "none",
	})
	c.Require().NoError(err, "create executor")
	t.Cleanup(func() {
		ectx, ecancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer ecancel()
		_ = es.Delete(ectx, executor.ID)
	})

	bin := t.TempDir()
	c.Require().NoError(os.Symlink(buildFakeClaude(t), filepath.Join(bin, "claude")), "symlink fake claude")
	execRoot := t.TempDir()
	events := t.TempDir()
	execEnv := []string{
		"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"),
		"FAKE_CLAUDE_DIR=" + events,
		"FAKE_CLAUDE_COMPACTION=1",
		"FAKE_CLAUDE_TURNS=1",
		"FAKE_CLAUDE_REQUEST_MODEL=claude-haiku-4-5",
		"RAFIKI_EXECUTOR_CREDENTIAL=" + credential,
	}
	ec := newTestExecutorCommand(t.TempDir(), execEnv,
		"--root", execRoot, "--launch", "claude",
		"--connect-socket", filepath.Join(d.homeDir, "rafiki", "executor.sock"))
	execLogs := &stderrBuf{}
	ec.Stderr = execLogs
	c.Require().NoError(ec.Start(), "start local executor")
	t.Cleanup(func() {
		_ = ec.Process.Signal(syscall.SIGTERM)
		_ = ec.Wait()
	})

	client := d.connectClient()
	deadline := time.Now().Add(40 * time.Second)
	for {
		rows, lerr := client.ListExecutors(ctx, authorize(token, connect.NewRequest(&rafikiv1.ListExecutorsRequest{})))
		connected := false
		if lerr == nil {
			for _, row := range rows.Msg.GetRows() {
				if row.GetId() == executor.ID && row.GetConnected() {
					connected = true
				}
			}
		}
		if connected {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("local executor never connected\nstderr:\n%s", execLogs.tail(4000))
		}
		time.Sleep(50 * time.Millisecond)
	}

	child := spawnUserChild(t, client, token, &rafikiv1.SpawnRequest{
		Cwd: execRoot, Name: "pk-oauth-" + uniqueSuffix(), Kind: protocol.KindClaude, Model: providerKeysTestModel,
		PassthroughAuth: "on", NoSession: true, ExecutorSelector: "machine=" + id,
	})
	c.NotEq("", child, "a passthrough claude child must spawn with no keys at all")

	sendPrompt(t, client, child, "hello from a subscription")
	reqs := up.waitRequests(t, 1, 90*time.Second)
	c.Eq("", reqs[0].XAPIKey, "a passthrough request must carry no daemon API key")
	c.Eq("Bearer fixture-subscription-credential", reqs[0].Authorization,
		"the proxy must forward the caller's own subscription credential")
}

// TestProviderKeysChildInheritsOverPreset: a child copies its parent's
// selection, which beats a preset that names a different key.
func TestProviderKeysChildInheritsOverPreset(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	up := newProviderKeyUpstream(t)
	providers := writeProviderKeysProviders(t, up.srv.URL)
	d := bootProviderKeysDaemon(t, providers)
	client := d.connectClient()
	user, token := createProviderKeyUser(t, d)
	t.Cleanup(func() { removeProviderKeyUser(t, d, user) })
	const keyAcme = "sk-ant-parent-acme-key-0001"
	const keyPersonal = "sk-ant-preset-personal-0002"
	putProviderKeyRow(t, client, token, "anthropic", "acme", keyAcme, true)
	putProviderKeyRow(t, client, token, "anthropic", "personal", keyPersonal, false)

	presetName := "pk-seat-" + uniqueSuffix()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err := client.PutPreset(ctx, authorize(token, connect.NewRequest(&rafikiv1.PutPresetRequest{
		Preset: &rafikiv1.PresetRow{
			Name:         presetName,
			ProviderKeys: &rafikiv1.ProviderKeys{Keys: map[string]string{"anthropic": "personal"}},
		},
	})))
	c.NoError(err, "PutPreset")
	t.Cleanup(func() {
		cctx, ccancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer ccancel()
		_, _ = client.DeletePreset(cctx, authorize(token, connect.NewRequest(&rafikiv1.DeletePresetRequest{Name: presetName})))
	})

	parent := spawnUserChild(t, client, token, &rafikiv1.SpawnRequest{
		Cwd: "/tmp", Name: "pk-parent-" + uniqueSuffix(), Kind: protocol.KindFundi, Model: providerKeysTestModel,
		ProviderKeys: &rafikiv1.ProviderKeys{Keys: map[string]string{"anthropic": "acme"}},
	})
	child := spawnUserChild(t, client, token, &rafikiv1.SpawnRequest{
		Cwd: "/tmp", Name: "pk-child-" + uniqueSuffix(), Kind: protocol.KindFundi, Model: providerKeysTestModel,
		ParentChildId: parent, Preset: presetName,
	})
	c.EqDeep(map[string]string{"anthropic": "acme"}, getChild(t, client, child).GetProviderKeys().GetKeys(),
		"the child's stored selection must copy its parent's, not the preset's")

	sendPrompt(t, client, child, "inherited key")
	reqs := up.waitRequests(t, 1, 60*time.Second)
	c.Eq(keyAcme, reqs[0].XAPIKey, "the child's request must spend the parent's key")
	c.NotEq(keyPersonal, reqs[0].XAPIKey, "the preset's key must not be spent")
}

// TestProviderKeysDeletedKeyNeverUsesCentral: with a central key configured, a
// child whose selected key is deleted fails its turn naming the key, and the
// central key receives zero requests.
func TestProviderKeysDeletedKeyNeverUsesCentral(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	up := newProviderKeyUpstream(t)
	providers := writeProviderKeysProviders(t, up.srv.URL)
	const centralKey = "sk-ant-central-never-spent-0001"
	const userKey = "sk-ant-user-deleted-later-0002"
	d := bootProviderKeysDaemon(t, providers, "ANTHROPIC_API_KEY="+centralKey)
	client := d.connectClient()
	user, token := createProviderKeyUser(t, d)
	t.Cleanup(func() { removeProviderKeyUser(t, d, user) })
	putProviderKeyRow(t, client, token, "anthropic", "acme", userKey, true)

	child := spawnUserChild(t, client, token, &rafikiv1.SpawnRequest{
		Cwd: "/tmp", Name: "pk-deleted-" + uniqueSuffix(), Kind: protocol.KindFundi, Model: providerKeysTestModel,
	})
	stream := d.openEvents(t, childEventsSubject(child), nil, eventWatermark(t, client, child))

	del := deleteProviderKeyRow(t, client, token, "anthropic", "acme", true)
	c.True(del.GetDeleted(), "the forced delete must remove the key")

	sendPrompt(t, client, child, "after the selected key was deleted")
	ev := stream.waitEvent(t, func(ev *rafikiv1.Event) bool {
		e := ev.GetError()
		return e != nil && strings.Contains(e.GetMessage(), "acme")
	}, 60*time.Second)
	c.StrContains(ev.GetError().GetMessage(), "provider key", "the failure must name the selected key")
	c.Len(up.requests(), 0, "a deleted selected key must never fall back to the central key")
	for _, r := range up.requests() {
		c.NotEq(centralKey, r.XAPIKey, "the central key reached the upstream")
	}
}

// TestProviderKeysForgedSessionCannotSpend: a per-boot token naming another
// user's child id never spends that user's key, with or without the sender's
// own valid child token. A valid proof for the sender's own session does spend
// the sender's own key, so the refusals are the proof's doing.
func TestProviderKeysForgedSessionCannotSpend(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	up := newProviderKeyUpstream(t)
	providers := writeProviderKeysProviders(t, up.srv.URL)
	d, dumps := bootMCPChildDaemon(t,
		"RAFIKI_SECRETS_KEY="+mcpOAuthSecretsKey(t),
		"RAFIKI_PROVIDERS="+providers,
		"ANTHROPIC_API_KEY=",
		"OPENROUTER_API_KEY=",
	)
	client := d.connectClient()
	userA, tokenA := createProviderKeyUser(t, d)
	t.Cleanup(func() { removeProviderKeyUser(t, d, userA) })
	userB, tokenB := createProviderKeyUser(t, d)
	t.Cleanup(func() { removeProviderKeyUser(t, d, userB) })
	const keyA = "sk-ant-forged-user-a-key-0001"
	const keyB = "sk-ant-forged-user-b-key-0002"
	putProviderKeyRow(t, client, tokenA, "anthropic", "acme", keyA, true)
	putProviderKeyRow(t, client, tokenB, "anthropic", "acme", keyB, true)

	childA := mcpSpawnClaudeChild(t, mcpConnect(t, d.proxyURL, tokenA), "pk-forged-a")
	dumpA := waitClaudeDump(t, d, dumps, childA)
	bootToken := dumpA.envValue("ANTHROPIC_AUTH_TOKEN")
	childTokenA := dumpA.envValue("RAFIKI_MCP_TOKEN")
	c.NotEq("", bootToken, "the child carries no per-boot token")
	c.NotEq("", childTokenA, "the child carries no per-child token")
	childB := mcpSpawnClaudeChild(t, mcpConnect(t, d.proxyURL, tokenB), "pk-forged-b")
	_ = waitClaudeDump(t, d, dumps, childB)

	rawClient := &http.Client{Transport: &http.Transport{}}
	post := func(headers map[string]string) (int, string) {
		t.Helper()
		body := `{"model":"claude-haiku-4-5","max_tokens":16,"stream":true,` +
			`"messages":[{"role":"user","content":"hi"}]}`
		req, err := http.NewRequest(http.MethodPost, d.proxyURL+"/v1/messages", strings.NewReader(body))
		c.Require().NoError(err, "build raw request")
		req.Header.Set("Content-Type", "application/json")
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := rawClient.Do(req)
		c.Require().NoError(err, "raw proxy request")
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}

	// 1. The per-boot token alone, naming the other user's child: central only,
	// and there is no central key, so the request is refused and never reaches
	// an upstream.
	status, body := post(map[string]string{
		"Authorization":    "Bearer " + bootToken,
		"X-Rafiki-Session": childB,
	})
	c.Eq(http.StatusUnauthorized, status, "per-boot token with another user's session: body %s", body)
	c.StrContains(body, "no API key for anthropic", "the refusal names the missing provider")
	c.Len(up.requests(), 0, "the forged per-boot request must not reach an upstream")

	// 2. The sender's own valid child token proving a different session than the
	// one it names: refused before any key is selected.
	status, body = post(map[string]string{
		"Authorization":        "Bearer " + bootToken,
		"X-Rafiki-Child-Token": childTokenA,
		"X-Rafiki-Session":     childB,
	})
	c.Eq(http.StatusForbidden, status, "child token naming another session: body %s", body)
	c.StrContains(body, "child token does not match", "the mismatch must be named")
	c.Len(up.requests(), 0, "a mismatched child proof must not reach an upstream")

	// 3. Positive control: the same proof naming its own session spends its own
	// owner's key.
	status, body = post(map[string]string{
		"Authorization":        "Bearer " + bootToken,
		"X-Rafiki-Child-Token": childTokenA,
		"X-Rafiki-Session":     childA,
	})
	c.Eq(http.StatusOK, status, "valid child proof: body %s", body)
	reqs := up.waitRequests(t, 1, 60*time.Second)
	c.Eq(keyA, reqs[0].XAPIKey, "the proved child must spend its own owner's key")
	for _, r := range reqs {
		c.NotEq(keyB, r.XAPIKey, "the other user's key was spent by a forged session")
	}
}

// TestProviderKeysSurviveRestart: the selection and the sealed value survive a
// daemon restart and the resumed child still spends the stored key.
func TestProviderKeysSurviveRestart(t *testing.T) {
	t.Parallel()
	c := assert.NewAborting(t)
	up := newProviderKeyUpstream(t)
	providers := writeProviderKeysProviders(t, up.srv.URL)
	id := nextDaemonID()
	d1 := bootDaemonDB(t, id, providerKeyDaemonEnv(providers, mcpOAuthSecretsKey(t))...)
	t.Cleanup(func() {
		d1.stopDaemonNoRemove()
		os.RemoveAll(d1.homeDir)
	})
	live := d1
	userRemoved := false
	user, token := createProviderKeyUser(t, d1)
	t.Cleanup(func() {
		if !userRemoved {
			removeProviderKeyUser(t, live, user)
		}
	})

	client := d1.connectClient()
	const keyValue = "sk-ant-survives-a-restart-0001"
	putProviderKeyRow(t, client, token, "anthropic", "acme", keyValue, true)
	child := spawnUserChild(t, client, token, &rafikiv1.SpawnRequest{
		Cwd: "/tmp", Name: "pk-restart-" + uniqueSuffix(), Kind: protocol.KindFundi, Model: providerKeysTestModel,
	})
	waitForStatus(t, d1, child, "idle", 20*time.Second)
	c.EqDeep(map[string]string{"anthropic": "acme"}, getChild(t, client, child).GetProviderKeys().GetKeys(),
		"selection before restart")

	_ = d1.proc.Process.Signal(syscall.SIGTERM)
	_ = d1.proc.Wait()
	d2 := restartResumeDaemon(t, d1, id, providers)
	live = d2
	// Registered after the successor boots so it runs BEFORE the restart
	// cleanup stops d2 (cleanups are LIFO): the user is removed through the
	// live daemon, not the stopped one.
	t.Cleanup(func() {
		removeProviderKeyUser(t, d2, user)
		userRemoved = true
	})
	waitForStatus(t, d2, child, "idle", 30*time.Second)

	client2 := d2.connectClient()
	c.EqDeep(map[string]string{"anthropic": "acme"}, getChild(t, client2, child).GetProviderKeys().GetKeys(),
		"selection after restart")
	list := listProviderKeysResponse(t, client2, token)
	var found *rafikiv1.ProviderKeyRow
	for _, r := range list.GetRows() {
		if r.GetProvider() == "anthropic" && r.GetName() == "acme" {
			found = r
		}
	}
	c.Require().NotNil(found, "the stored provider key must still be listed after restart")

	sendPrompt(t, client2, child, "after restart")
	reqs := up.waitRequests(t, 1, 60*time.Second)
	c.Eq(keyValue, reqs[0].XAPIKey, "the persisted key must still be spent after restart")
}

// TestProviderKeysRPCAdmission drives all five provider-key RPCs and
// SpawnRequest.provider_keys through the mounted Control route with a REAL
// per-child credential (the RAFIKI_MCP_TOKEN of a spawned fake claude child),
// exactly as TestConnectInstallExecutorRouteAdmission does for the install
// verbs. The credential resolves (ListModels admits it) and is refused on every
// one of them; a user credential is admitted.
func TestProviderKeysRPCAdmission(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	d, dumps := bootMCPChildDaemon(t,
		"RAFIKI_SECRETS_KEY="+mcpOAuthSecretsKey(t),
		"ANTHROPIC_API_KEY=",
		"OPENROUTER_API_KEY=",
	)
	userToken := d.createMCPUser(t)
	child := mcpSpawnClaudeChild(t, mcpConnect(t, d.proxyURL, userToken), "pk-admission-child")
	dump := waitClaudeDump(t, d, dumps, child)
	childToken := dump.envValue("RAFIKI_MCP_TOKEN")
	ck.NotEq("", childToken, "the spawned claude child's environment carries no RAFIKI_MCP_TOKEN")

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	client := d.connectClient()

	// The child credential resolves; the refusals below are the policy gate and
	// not an invalid token.
	if _, err := client.ListModels(ctx, authorize(childToken, connect.NewRequest(&rafikiv1.ListModelsRequest{}))); err != nil {
		t.Fatalf("ListModels as the child credential = %v, want it admitted: the refusals would prove nothing", err)
	}

	const value = "sk-provider-key-admission-value-0001"
	refused := func(where string, err error) {
		t.Helper()
		ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%s as a child credential must be PermissionDenied, got %v", where, err)
		if err != nil {
			ck.NotStrContains(err.Error(), value, "%s refusal echoed the submitted value", where)
		}
	}

	_, err := client.PutProviderKey(ctx, authorize(childToken, connect.NewRequest(&rafikiv1.PutProviderKeyRequest{
		Provider: "openrouter", Name: "acme", Value: value, MakeDefault: true,
	})))
	refused("PutProviderKey", err)

	_, err = client.ListProviderKeys(ctx, authorize(childToken, connect.NewRequest(&rafikiv1.ListProviderKeysRequest{})))
	refused("ListProviderKeys", err)

	_, err = client.SetDefaultProviderKey(ctx, authorize(childToken, connect.NewRequest(&rafikiv1.SetDefaultProviderKeyRequest{
		Provider: "openrouter", Name: "acme",
	})))
	refused("SetDefaultProviderKey", err)

	_, err = client.DeleteProviderKey(ctx, authorize(childToken, connect.NewRequest(&rafikiv1.DeleteProviderKeyRequest{
		Provider: "openrouter", Name: "acme", Force: true,
	})))
	refused("DeleteProviderKey", err)

	_, err = client.SetBackgroundSpend(ctx, authorize(childToken, connect.NewRequest(&rafikiv1.SetBackgroundSpendRequest{Enabled: false})))
	refused("SetBackgroundSpend", err)

	// Spawn is childScoped, so the child credential reaches the handler; the
	// operator-only field guard refuses provider_keys before anything runs.
	_, err = client.Spawn(ctx, authorize(childToken, connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd:          "/tmp",
		Kind:         protocol.KindFundi,
		Model:        providerKeysTestModel,
		ProviderKeys: &rafikiv1.ProviderKeys{Keys: map[string]string{"anthropic": "acme"}},
	})))
	refused("Spawn with provider_keys", err)
	ck.Require().Error(err, "Spawn with provider_keys as a child credential must be refused")
	ck.StrContains(err.Error(), "provider_keys", "the refusal names the operator-only field")
	ck.StrContains(err.Error(), "operator-only", "the refusal says the field is operator-only")

	// A user credential is admitted through the same mounted route and sees its
	// own (empty) list; no value is returned.
	list, err := client.ListProviderKeys(ctx, authorize(userToken, connect.NewRequest(&rafikiv1.ListProviderKeysRequest{})))
	ck.NoError(err, "ListProviderKeys as a user credential")
	ck.Len(list.Msg.GetRows(), 0, "a fresh user has no provider keys")
}
