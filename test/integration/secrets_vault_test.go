// SPDX-License-Identifier: Apache-2.0

package integration_test

// End-to-end coverage of the Vault secret source on a REAL daemon and a REAL
// Vault dev server: the KV import, a child's resolve through the executor, the
// scrub marker standing in for the value everywhere it reached, owner isolation
// enforced by Vault's own 403, and the dynamic-credential lifecycle (renewal
// across a child kill, then revocation once the job that held it is gone).
//
// What only this file can prove, because every step drives a binary:
//   - main.go's Vault wiring is what makes the source exist at all: the seed
//     reaches the signer, the daemon logs in with the child's STORED owner, and
//     the sealed token row is written by the daemon, not by the test;
//   - the JWT the daemon signs is accepted by an auth role configured the way
//     the guide documents (user_claim=owner, claim_mappings, token_period, a
//     policy templated on the alias name), so the documented configuration is
//     the one under test;
//   - the tool result the model sees carries [secret:<name>.<ENV>] and never
//     the value, across every event of the turn;
//   - a dynamic credential survives a kill while a job is running (the token is
//     renewed past three token periods), and the very same credential stops
//     authenticating once the job's loss is reported and the token row is
//     revoked.
//
// -count=1 always: go test caching cannot see through to a daemon subprocess.

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/executorsdb"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/secretbox"
	"go.graveland.dev/rafiki/pkg/store"
	"go.graveland.dev/rafiki/pkg/vault"
	"go.graveland.dev/rafiki/pkg/vault/vaulttest"
	"go.graveland.dev/rafiki/pkg/vaultdb"

	"github.com/multigres/testkit/assert"
)

// vaultTestIssuer and vaultTestAudience are the iss/aud claims rafikid signs
// and the values its auth mount and role are configured with. They match the
// registry defaults, so a profile that sets neither behaves exactly like this.
const (
	vaultTestIssuer   = "rafiki"
	vaultTestAudience = "rafiki"
)

// vaultOwnerPolicyName is the ACL policy the login role carries, templated on
// the JWT alias NAME, which is the owner claim's value.
const vaultOwnerPolicyName = "rafiki-owner"

// ─── Vault dev server ────────────────────────────────────────────────────────

// startVaultServer starts the dev server, installs the owner policy the guide
// documents, points its login role at that policy, and returns the dev handle
// plus the signing seed rafikid needs.
func startVaultServer(t *testing.T, tokenPeriod time.Duration) (*vaulttest.Dev, string) {
	t.Helper()
	c := assert.NewAborting(t)

	seed, err := vault.GenerateSeed()
	c.NoError(err, "generate a Vault JWT signing seed")

	opts := []vaulttest.Option{
		// The public key comes from the real binary, which is what an operator
		// installs in Vault: the published verb and the daemon's own signer
		// must agree.
		vaulttest.WithPublicKeyPEM(vaultPubkeyFromBinary(t, seed)),
		vaulttest.WithIssuer(vaultTestIssuer),
		vaulttest.WithAudience(vaultTestAudience),
	}
	if tokenPeriod > 0 {
		opts = append(opts, vaulttest.WithTokenPeriod(tokenPeriod))
	}
	dev := vaulttest.StartDev(t, opts...)

	dev.PutPolicy(t, vaultOwnerPolicyName, vaultOwnerPolicyHCL(t, dev))
	vaultPutLoginRole(t, dev, tokenPeriod)
	return dev, seed
}

// vaultPubkeyFromBinary prints the PKIX public key with the real `rafikid vault
// pubkey`, the same command an operator runs, so the test proves the CLI's
// seed-to-PEM path rather than re-deriving it.
func vaultPubkeyFromBinary(t *testing.T, seed string) string {
	t.Helper()
	cmd := exec.Command(daemonBinary(), "vault", "pubkey")
	cmd.Env = append(os.Environ(), "RAFIKI_VAULT_JWT_KEY="+seed)
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("rafikid vault pubkey: %v", err)
	}
	pem := string(out)
	if !strings.Contains(pem, "BEGIN PUBLIC KEY") {
		t.Fatalf("rafikid vault pubkey printed no PEM public key: %q", pem)
	}
	return pem
}

// vaultAuthMountAccessor reads the jwt auth mount's accessor, which is the only
// name an ACL template can reference an alias by.
func vaultAuthMountAccessor(t *testing.T, dev *vaulttest.Dev) string {
	t.Helper()
	var out struct {
		Data map[string]struct {
			Type     string `json:"type"`
			Accessor string `json:"accessor"`
		} `json:"data"`
	}
	vaultRootRequest(t, dev, http.MethodGet, "/v1/sys/auth", nil, &out)
	entry, ok := out.Data[dev.Mount+"/"]
	if !ok || entry.Type != "jwt" || entry.Accessor == "" {
		t.Fatalf("Vault has no jwt auth mount at %q (mounts: %v)", dev.Mount, out.Data)
	}
	return entry.Accessor
}

// vaultOwnerPolicyHCL is the policy every rafikid login runs under. The owner
// path is keyed by the JWT alias NAME (the owner claim), which is what makes
// one policy serve every owner; sys/leases/renew and sys/leases/revoke are what
// the daemon's renewer and end-of-use revocation need.
func vaultOwnerPolicyHCL(t *testing.T, dev *vaulttest.Dev) string {
	t.Helper()
	alias := "{{identity.entity.aliases." + vaultAuthMountAccessor(t, dev) + ".name}}"
	return fmt.Sprintf(`
path "secret/data/%[1]s/*" {
  capabilities = ["read"]
}
path "secret/metadata/%[1]s" {
  capabilities = ["list", "read"]
}
path "secret/metadata/%[1]s/*" {
  capabilities = ["list", "read"]
}
path "database/creds/readonly" {
  capabilities = ["read"]
}
path "sys/leases/renew" {
  capabilities = ["update"]
}
path "sys/leases/revoke" {
  capabilities = ["update"]
}
`, alias)
}

// vaultPutLoginRole rewrites the login role StartDev created so it carries the
// owner policy, the claims the daemon asserts, and, when tokenPeriod is set,
// the short token period the lifecycle test needs.
//
// bound_claims is deliberately NOT set on child_id, root_id or preset: those
// change with every child, so binding them would refuse the second child. The
// guide says the same.
func vaultPutLoginRole(t *testing.T, dev *vaulttest.Dev, tokenPeriod time.Duration) {
	t.Helper()
	body := map[string]any{
		"role_type":       "jwt",
		"user_claim":      "owner",
		"bound_audiences": []string{vaultTestAudience},
		"token_policies":  []string{vaultOwnerPolicyName},
		"claim_mappings": map[string]string{
			"child_id": "child_id",
			"root_id":  "root_id",
			"preset":   "preset",
		},
	}
	if tokenPeriod > 0 {
		body["token_period"] = tokenPeriod.String()
	}
	vaultRootRequest(t, dev, http.MethodPost, "/v1/auth/"+dev.Mount+"/role/"+dev.Role, body, nil)
}

// vaultEnableDatabase mounts the database engine and creates the readonly role
// against dsn. rolePrefix makes every role this run creates identifiable, so
// the test can drop whatever a failed revocation left behind.
func vaultEnableDatabase(t *testing.T, dev *vaulttest.Dev, dsn, rolePrefix string) {
	t.Helper()
	vaultRootRequest(t, dev, http.MethodPost, "/v1/sys/mounts/database",
		map[string]any{"type": "database"}, nil)
	vaultRootRequest(t, dev, http.MethodPost, "/v1/database/config/postgres", map[string]any{
		"plugin_name":       "postgresql-database-plugin",
		"connection_url":    dsn,
		"verify_connection": true,
		"allowed_roles":     []string{"readonly"},
	}, nil)
	// The prefix rides the username TEMPLATE, never the creation statement: a
	// creation statement that renames the role leaves the credential naming a
	// role that does not exist, and every login fails. With the template, the
	// generated username IS the role name, so the test can also drop whatever a
	// failed revocation leaves behind.
	vaultRootRequest(t, dev, http.MethodPost, "/v1/database/roles/readonly", map[string]any{
		"db_name": "postgres",
		"creation_statements": []string{
			`CREATE ROLE "{{name}}" WITH LOGIN PASSWORD '{{password}}' VALID UNTIL '{{expiration}}';`,
		},
		"revocation_statements": []string{`DROP ROLE IF EXISTS "{{name}}";`},
		"username_template":     rolePrefix + `-{{.RoleName}}-{{.Random 12}}`,
		"default_ttl":           "5m",
		"max_ttl":               "1h",
	}, nil)
}

// vaultRootRequest performs one root-token request against the dev server. It
// is the test's operator credential; rafikid itself never holds it.
func vaultRootRequest(t *testing.T, dev *vaulttest.Dev, method, path string, body, out any) {
	t.Helper()
	c := assert.NewAborting(t)
	payload := strings.NewReader("")
	if body != nil {
		raw, err := json.Marshal(body)
		c.NoError(err, "encode %s body", path)
		payload = strings.NewReader(string(raw))
	}
	req, err := http.NewRequest(method, dev.Addr+path, payload)
	c.NoError(err, "build %s %s", method, path)
	req.Header.Set("X-Vault-Token", dev.RootToken)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	c.NoError(err, "%s %s", method, path)
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	c.NoError(err, "read %s %s", method, path)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var env struct {
			Errors []string `json:"errors"`
		}
		_ = json.Unmarshal(raw, &env)
		t.Fatalf("%s %s: HTTP %d: %s", method, path, resp.StatusCode, strings.Join(env.Errors, "; "))
	}
	if out != nil && len(raw) > 0 {
		c.NoError(json.Unmarshal(raw, out), "decode %s %s", method, path)
	}
}

// vaultEnv is every environment variable the daemon needs for the Vault source:
// the address, the signing seed, the auth mount and role, the issuer and
// audience, plus the sealing key a stored Vault token needs.
func vaultEnv(dev *vaulttest.Dev, seed, secretsKey string) []string {
	return []string{
		"RAFIKI_VAULT_ADDR=" + dev.Addr,
		"RAFIKI_VAULT_JWT_KEY=" + seed,
		"RAFIKI_VAULT_AUTH_MOUNT=" + dev.Mount,
		"RAFIKI_VAULT_ROLE=" + dev.Role,
		"RAFIKI_VAULT_ISSUER=" + vaultTestIssuer,
		"RAFIKI_VAULT_AUDIENCE=" + vaultTestAudience,
		"RAFIKI_SECRETS_KEY=" + secretsKey,
	}
}

// ─── daemon harness ──────────────────────────────────────────────────────────

// vaultHarness is a daemon with the executor listener wired, as grantDaemon
// has, plus whatever extraEnv the Vault tests supply.
type vaultHarness struct {
	*daemon
	listenAddr  string
	fingerprint string
	store       executors.Store
	pool        *pgxpool.Pool
}

// bootVaultHarness starts rafikid with a real executor listener and TLS cert,
// migrations applied, and the shared database. extraEnv is appended last, so a
// Vault variable there wins over anything the harness set.
func bootVaultHarness(t *testing.T, extraEnv ...string) *vaultHarness {
	t.Helper()
	c := assert.NewAborting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		t.Skip("RAFIKI_TEST_DSN not set")
	}
	pool, err := pgxpool.New(context.Background(), dsn)
	c.NoError(err, "pool")
	if err := store.Migrate(context.Background(), pool); err != nil {
		pool.Close()
		t.Fatalf("migrate: %v", err)
	}
	t.Cleanup(pool.Close)

	base := ""
	if runtime.GOOS == "darwin" {
		base = "/tmp"
	}
	homeDir, err := os.MkdirTemp(base, "rafiki-vault")
	c.NoError(err, "mkdirtemp")
	certPath, keyPath, fp := grantCert(t, homeDir)

	appDir := filepath.Join(homeDir, "rafiki")
	socketPath := filepath.Join(appDir, "controller.sock")
	if len(socketPath) > 100 {
		os.RemoveAll(homeDir)
		t.Fatalf("socket path too long: %s", socketPath)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		os.RemoveAll(homeDir)
		t.Fatalf("listen: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	ln.Close()
	listenAddr := fmt.Sprintf("127.0.0.1:%d", port)

	daemonID := nextDaemonID()
	dropDaemonRows(t, daemonID)

	stderr := &stderrBuf{}
	cmd := exec.Command(daemonBinary())
	cmd.Stderr = stderr
	cmd.Env = subprocessEnv(
		"HOME="+homeDir,
		"XDG_RUNTIME_DIR="+homeDir,
		"XDG_STATE_HOME="+homeDir,
		"XDG_DATA_HOME="+homeDir,
		"RAFIKI_DB="+dsn,
		"RAFIKI_DAEMON_ID="+daemonID,
		"RAFIKI_EXECUTORS_ENABLED=1",
		"RAFIKI_CONTROL_LISTEN="+listenAddr,
		"RAFIKI_CONTROL_TLS_CERT="+certPath,
		"RAFIKI_CONTROL_TLS_KEY="+keyPath,
		"RAFIKI_PROXY_LISTEN=127.0.0.1:0",
		"RAFIKI_PPROF_LISTEN=off",
	)
	cmd.Env = append(cmd.Env, daemonFixtureEnv(t, homeDir)...)
	cmd.Env = append(cmd.Env, extraEnv...)

	c.NoError(cmd.Start(), "start daemon")
	d := &daemon{
		socketPath: socketPath,
		proc:       cmd,
		homeDir:    homeDir,
		logsDir:    filepath.Join(appDir, "logs"),
		stderr:     stderr,
	}
	waitDaemonSocket(t, socketPath)
	t.Cleanup(d.stopDaemon)
	d.proxyURL = waitProxyListen(t, stderr)

	return &vaultHarness{
		daemon:      d,
		listenAddr:  listenAddr,
		fingerprint: fp,
		store:       executorsdb.NewPostgresStore(pool),
		pool:        pool,
	}
}

// ─── executor harness ────────────────────────────────────────────────────────

// vaultExecutor is one enrolled `rafiki executor serve` subprocess owned by a
// test user, started on the credential it wrote at enrollment.
type vaultExecutor struct {
	h      *vaultHarness
	cmd    *testExecutorCommand
	root   string
	home   string
	cred   string
	extra  []string
	marker string
	// id is the executor row's id, set once the daemon has stamped the row
	// seen. Cleanup uses it to remove the row and its enrollment token.
	id string
}

// enrollOwnedExecutor mints an enrollment token owned by ownerID, starts the
// executor with the given labels (plus a per-run marker) and waits until the
// daemon has seen it live.
func (h *vaultHarness) enrollOwnedExecutor(t *testing.T, ownerID string, labels map[string]string, extra ...string) *vaultExecutor {
	t.Helper()
	c := assert.NewAborting(t)
	marker := "t" + uniqueSuffix()
	withMarker := maps.Clone(labels)
	if withMarker == nil {
		withMarker = map[string]string{}
	}
	withMarker["test-run"] = marker

	token, err := h.store.MintToken(context.Background(), executors.NewToken{
		Labels:        withMarker,
		Isolation:     "none",
		WorkspaceMode: "pinned",
		OwnerUserID:   ownerID,
		ExpiresAt:     time.Now().Add(time.Hour),
	})
	c.NoError(err, "mint executor token")

	e := &vaultExecutor{
		h:      h,
		root:   t.TempDir(),
		home:   t.TempDir(),
		cred:   filepath.Join(t.TempDir(), "executor.cred"),
		extra:  extra,
		marker: marker,
	}
	// Registered BEFORE start, so it runs AFTER the process cleanup (t.Cleanup
	// is LIFO): the row goes once nothing is dialling it. The shared database
	// is never reset, so an executor row and its consumed enrollment token
	// would otherwise outlive every later run.
	t.Cleanup(func() {
		if e.id == "" {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if _, err := h.pool.Exec(ctx,
			`DELETE FROM conversations.executor_enrollment_token WHERE executor_id = $1::uuid`, e.id); err != nil {
			t.Logf("drop enrollment token for %s: %v", e.id, err)
		}
		if err := h.store.Delete(ctx, e.id); err != nil {
			t.Logf("drop executor %s: %v", e.id, err)
		}
	})
	e.start(t, token)
	e.waitLive(t)
	return e
}

// argv is the executor's command line, with the one-time enrollment token only
// on the first start.
func (e *vaultExecutor) argv(enrollToken string) []string {
	args := []string{
		"--connect", e.h.listenAddr,
		"--credential-file", e.cred,
		"--pin-cert", e.h.fingerprint,
		"--root", e.root,
	}
	if enrollToken != "" {
		args = append(args, "--enroll-token", enrollToken)
	}
	return append(args, e.extra...)
}

func (e *vaultExecutor) start(t *testing.T, enrollToken string) {
	t.Helper()
	c := assert.NewAborting(t)
	e.cmd = newTestExecutorCommand(e.home, nil, e.argv(enrollToken)...)
	c.NoError(e.cmd.Start(), "start executor")
	cmd := e.cmd
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Signal(syscall.SIGKILL)
			_ = cmd.Wait()
		}
	})
}

// waitLive polls the executor row until the daemon's join handshake has
// stamped it seen. A row that exists with a zero LastSeenAt was minted but
// never joined.
func (e *vaultExecutor) waitLive(t *testing.T) {
	t.Helper()
	c := assert.NewAborting(t)
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		rows, err := e.h.store.List(context.Background())
		c.NoError(err, "list executors")
		for _, row := range rows {
			if row.Labels["test-run"] == e.marker && !row.LastSeenAt.IsZero() {
				e.id = row.ID
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("executor %v never joined", e.marker)
}

// ─── fundi child helpers ─────────────────────────────────────────────────────

// writeVaultBashTurns writes a --fake-turns script whose first assistant turn
// calls the real bash tool with command and secrets, followed by one plain
// end_turn reply so the turn settles.
func writeVaultBashTurns(t *testing.T, command string, secrets []string) string {
	t.Helper()
	c := assert.NewAborting(t)
	input := map[string]any{"command": command}
	if len(secrets) > 0 {
		input["secrets"] = secrets
	}
	raw, err := json.Marshal(input)
	c.NoError(err, "marshal the bash input")
	toolUse := fmt.Sprintf(`{"id":"msg_1","type":"message","role":"assistant","model":"claude-x","stop_reason":"tool_use","content":[{"type":"tool_use","id":"tu_1","name":"bash","input":%s}],"usage":{"input_tokens":10,"output_tokens":5}}`, raw)
	const endTurn = `{"id":"msg_2","type":"message","role":"assistant","model":"claude-x","stop_reason":"end_turn","content":[{"type":"text","text":"ack"}],"usage":{"input_tokens":4,"output_tokens":2}}`
	path := filepath.Join(t.TempDir(), "fake-turns.ndjson")
	c.NoError(os.WriteFile(path, []byte(toolUse+"\n"+endTurn+"\n"), 0o600), "write the fake-turns script")
	return path
}

// spawnVaultChild spawns an executor-bound fundi child AS token, driven by the
// fake-turns script.
func (h *vaultHarness) spawnVaultChild(t *testing.T, ctx context.Context, token, scriptPath string) string {
	t.Helper()
	c := assert.NewAborting(t)
	resp, err := h.control(t).Spawn(ctx, authorize(token, connect.NewRequest(&rafikiv1.SpawnRequest{
		Kind:             protocol.KindFundi,
		Cwd:              t.TempDir(),
		Model:            "anthropic/claude-x",
		ExecutorSelector: "env=home",
		// "all" is the literal pattern a spawn uses for "every definition this
		// owner has"; the child's own set must name something, because a nil
		// set inherits the spawner's (none, for a top-level spawn).
		Secrets:   &rafikiv1.StringList{Items: []string{"all"}},
		ExtraArgs: []string{"--fake-turns", scriptPath},
	})))
	c.NoError(err, "spawn (executor-bound fundi) failed")
	childID := resp.Msg.GetChildId()
	c.NotEq("", childID, "spawn returned an empty child id")
	return childID
}

// promptVaultChild sends one prompt frame and waits for acceptance.
func (h *vaultHarness) promptVaultChild(t *testing.T, ctx context.Context, childID string) {
	t.Helper()
	_, err := h.control(t).SendFrame(ctx, connect.NewRequest(&rafikiv1.SendFrameRequest{
		ChildId:   childID,
		FrameJson: `{"type":"prompt","message":"go"}`,
	}))
	assert.NewAborting(t).NoError(err, "SendFrame (prompt)")
}

// ─── event and history helpers ───────────────────────────────────────────────

// eventAllTexts collects every text block an event carries, including the text
// blocks inside a tool result, so a value hidden in one of them cannot slip
// past an assertion.
func eventAllTexts(ev *rafikiv1.Event) []string {
	var out []string
	collect := func(blocks []*rafikiv1.ContentBlock) {
		for _, b := range blocks {
			if tb := b.GetText(); tb != nil && tb.GetText() != "" {
				out = append(out, tb.GetText())
			}
			if tr := b.GetToolResult(); tr != nil {
				for _, cb := range tr.GetContent() {
					if tb := cb.GetText(); tb != nil && tb.GetText() != "" {
						out = append(out, tb.GetText())
					}
				}
			}
		}
	}
	if um := ev.GetUserMessage(); um != nil {
		collect(um.GetInjected())
		collect(um.GetContent())
	}
	if am := ev.GetAssistantMessage(); am != nil {
		collect(am.GetContent())
	}
	return out
}

// waitHistoryText polls the child's history until one text block contains sub.
func waitHistoryText(t *testing.T, ctx context.Context, client rafikiv1connect.ControlClient, childID, sub string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var dump string
	for time.Now().Before(deadline) {
		resp, err := client.GetHistory(ctx, connect.NewRequest(&rafikiv1.GetHistoryRequest{ChildId: childID}))
		if err == nil {
			var all []string
			for _, ev := range resp.Msg.GetEvents() {
				texts := eventAllTexts(ev)
				all = append(all, texts...)
				for _, text := range texts {
					if strings.Contains(text, sub) {
						return
					}
				}
			}
			dump = strings.Join(all, "\n---\n")
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("child %s never produced a text containing %q; history texts:\n%s", childID, sub, dump)
}

// historyContainsValue reports whether any text in the child's history carries
// value. It is the negative half of the scrub assertion.
func historyContainsValue(t *testing.T, ctx context.Context, client rafikiv1connect.ControlClient, childID, value string) bool {
	t.Helper()
	c := assert.NewAborting(t)
	resp, err := client.GetHistory(ctx, connect.NewRequest(&rafikiv1.GetHistoryRequest{ChildId: childID}))
	c.NoError(err, "GetHistory(%s)", childID)
	for _, ev := range resp.Msg.GetEvents() {
		for _, text := range eventAllTexts(ev) {
			if strings.Contains(text, value) {
				return true
			}
		}
	}
	return false
}

// secretEnvName mirrors pkg/secrets.GeneratedEnv: SECRET_<NAME>_<KEY>, with
// every non-alphanumeric byte replaced by an underscore and upper-cased.
func secretEnvName(name, key string) string {
	part := func(s string) string {
		b := []byte(strings.ToUpper(s))
		for i, ch := range b {
			if (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') {
				continue
			}
			b[i] = '_'
		}
		return string(b)
	}
	return "SECRET_" + part(name) + "_" + part(key)
}

// ─── database-row helpers ────────────────────────────────────────────────────

// vaultTokenExpiry reads the child's token row.
func vaultTokenExpiry(t *testing.T, pool *pgxpool.Pool, childID string) (expires time.Time, revoked bool, found bool) {
	t.Helper()
	var revokedAt *time.Time
	err := pool.QueryRow(context.Background(),
		`SELECT expires_at, revoked_at FROM conversations.vault_token WHERE child_id = $1`, childID).
		Scan(&expires, &revokedAt)
	if err != nil {
		return time.Time{}, false, false
	}
	return expires, revokedAt != nil, true
}

// vaultDefinitionID returns the stored definition's id and version.
func vaultDefinitionID(t *testing.T, pool *pgxpool.Pool, owner, name string) (string, int64) {
	t.Helper()
	c := assert.NewAborting(t)
	var id string
	var version int64
	err := pool.QueryRow(context.Background(), `
		SELECT id::text, version FROM conversations.secret_definition
		 WHERE owner = $1 AND name = $2 AND deleted_at IS NULL`, owner, name).Scan(&id, &version)
	c.NoError(err, "read definition %s", name)
	return id, version
}

// dropVaultRows removes every row a run created: the children's Vault state,
// their inbox rows, and the owner's definitions. The shared database never
// resets, so nothing may be left behind.
func dropVaultRows(t *testing.T, pool *pgxpool.Pool, owner string, childIDs []string) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		for _, id := range childIDs {
			// The harness's dropDaemonRows sweeps by daemon id; this names the
			// children the test itself spawned, so a missed spawn is still
			// removed and the row never outlives its run.
			if _, err := pool.Exec(ctx, `DELETE FROM conversations.child WHERE child_id = $1`, id); err != nil {
				t.Logf("drop child %s: %v", id, err)
			}
			if _, err := pool.Exec(ctx, `DELETE FROM conversations.vault_token WHERE child_id = $1`, id); err != nil {
				t.Logf("drop vault token %s: %v", id, err)
			}
			if _, err := pool.Exec(ctx, `DELETE FROM conversations.vault_resolution WHERE child_id = $1`, id); err != nil {
				t.Logf("drop vault resolution %s: %v", id, err)
			}
			if _, err := pool.Exec(ctx, `DELETE FROM conversations.agent_inbox WHERE child_id = $1`, id); err != nil {
				t.Logf("drop inbox rows %s: %v", id, err)
			}
		}
		if _, err := pool.Exec(ctx, `DELETE FROM conversations.vault_resolution WHERE owner = $1`, owner); err != nil {
			t.Logf("drop owner vault resolutions %s: %v", owner, err)
		}
		// The sealed values first: secret_value's FK has no ON DELETE, and a
		// rafiki-source definition of the same owner (a later run) may hold one.
		if _, err := pool.Exec(ctx, `
			DELETE FROM conversations.secret_value
			 WHERE definition_id IN (SELECT id FROM conversations.secret_definition WHERE owner = $1)`, owner); err != nil {
			t.Logf("drop owner secret values %s: %v", owner, err)
		}
		if _, err := pool.Exec(ctx, `DELETE FROM conversations.secret_definition WHERE owner = $1`, owner); err != nil {
			t.Logf("drop owner secret definitions %s: %v", owner, err)
		}
	})
}

// dropVaultDatabaseRoles drops the login roles this run's Vault lease created,
// in case a failed revocation left one behind. The prefix carries the run's
// unique suffix, so a concurrent run's roles are never touched.
func dropVaultDatabaseRoles(t *testing.T, pool *pgxpool.Pool, prefix string) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		rows, err := pool.Query(ctx, `SELECT rolname FROM pg_roles WHERE rolname LIKE $1`, prefix+"-%")
		if err != nil {
			t.Logf("list roles %s: %v", prefix, err)
			return
		}
		var names []string
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				rows.Close()
				t.Logf("scan role: %v", err)
				return
			}
			names = append(names, name)
		}
		rows.Close()
		for _, name := range names {
			if _, err := pool.Exec(ctx, fmt.Sprintf(`DROP ROLE IF EXISTS %q`, name)); err != nil {
				t.Logf("drop role %s: %v", name, err)
			}
		}
	})
}

// vaultSecretsBox opens the sealing box the daemon was given, so the test can
// read a resolution row back the way the daemon does.
func vaultSecretsBox(t *testing.T, secretsKey string) *secretbox.Box {
	t.Helper()
	raw, err := base64.StdEncoding.DecodeString(secretsKey)
	assert.NewAborting(t).NoError(err, "decode RAFIKI_SECRETS_KEY")
	box, err := secretbox.New(raw)
	assert.NewAborting(t).NoError(err, "build the sealing box")
	return box
}

// vaultDSNParts returns the host, port and database of the test DSN, for a psql
// run against the same scratch database.
func vaultDSNParts(t *testing.T) (host, port, db string) {
	t.Helper()
	c := assert.NewAborting(t)
	u, err := url.Parse(os.Getenv("RAFIKI_TEST_DSN"))
	c.NoError(err, "parse RAFIKI_TEST_DSN")
	host, port, db = u.Hostname(), u.Port(), strings.TrimPrefix(u.Path, "/")
	if host == "" || port == "" || db == "" {
		t.Fatalf("RAFIKI_TEST_DSN %q has no host, port or database", os.Getenv("RAFIKI_TEST_DSN"))
	}
	return host, port, db
}

// runVaultPsql runs `psql -c 'select 1'` with a credential, returning the
// combined output and error. A role the engine dropped fails here.
func runVaultPsql(t *testing.T, user, pass string) (string, error) {
	t.Helper()
	host, port, db := vaultDSNParts(t)
	psql, err := exec.LookPath("psql")
	if err != nil {
		t.Fatalf("the Vault database-credential test needs psql on PATH: %v", err)
	}
	cmd := exec.Command(psql, "-v", "ON_ERROR_STOP=1", "-c", "select 1")
	cmd.Env = append(os.Environ(),
		"PGHOST="+host, "PGPORT="+port, "PGDATABASE="+db,
		"PGSSLMODE=disable", "PGUSER="+user, "PGPASSWORD="+pass,
	)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// waitVaultCondition polls probe until it reports true or the deadline passes.
func waitVaultCondition(t *testing.T, what string, timeout time.Duration, probe func() (bool, error)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last error
	for {
		ok, err := probe()
		if err != nil {
			last = err
		}
		if ok {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("timed out after %v waiting for %s (last error: %v)", timeout, what, last)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// ─── tests ───────────────────────────────────────────────────────────────────

// TestSecretsVaultKVImportAndOwnerIsolation proves the KV half: a definition
// created by `rafiki secret import vault` resolves through a child's bash call,
// the model sees [secret:<name>.<ENV>] and never the value, and another owner's
// definition naming the first owner's path is denied by Vault.
func TestSecretsVaultKVImportAndOwnerIsolation(t *testing.T) {
	ck := assert.NewAborting(t)
	dev, seed := startVaultServer(t, 0)
	secretsKey := mcpOAuthSecretsKey(t)
	h := bootVaultHarness(t, vaultEnv(dev, seed, secretsKey)...)
	pool := h.pool

	ownerA, tokenA := createRecallUser(t, pool, "vault-a-"+uniqueSuffix(), false)
	ownerB, tokenB := createRecallUser(t, pool, "vault-b-"+uniqueSuffix(), false)
	h.enrollOwnedExecutor(t, ownerA, map[string]string{"env": "home"})
	h.enrollOwnedExecutor(t, ownerB, map[string]string{"env": "home"})

	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	client := h.control(t)

	// The KV entry lives under the owner's own path, which is the shape the
	// templated policy grants. The value is long enough to be a scrub form and
	// unique per run, so a hit in the output cannot be a coincidence.
	kvName := "kv-" + uniqueSuffix()
	value := "vault-value-" + uniqueSuffix()
	dev.WriteKV(t, ownerA+"/"+kvName, map[string]string{"token": value})
	dropVaultRows(t, pool, ownerA, nil)
	dropVaultRows(t, pool, ownerB, nil)

	// The import itself, as owner A, over the mounted route with A's token in
	// the profile: the CLI is the documented verb and the daemon resolves the
	// owner from the credential, never from the path.
	configDir := t.TempDir()
	writeCliProfile(t, configDir, h.socketPath)
	writeProfileToken(t, configDir, tokenA)
	importCmd := cliCmdIn(t, h.daemon, configDir, "secret", "import", "vault", "secret/data/"+ownerA+"/")
	out, err := importCmd.CombinedOutput()
	ck.NoError(err, "secret import vault failed: %s", out)
	ck.StrContains(string(out), kvName, "the import did not report creating %q: %s", kvName, out)

	// A child of owner A runs bash with the imported definition. printenv
	// carries every SECRET_* variable into stdout, which is what the scrubber
	// must replace.
	scriptA := writeVaultBashTurns(t, `printenv | grep '^SECRET_' | sort`, []string{kvName})
	childA := h.spawnVaultChild(t, ctx, tokenA, scriptA)
	dropVaultRows(t, pool, ownerA, []string{childA})
	waitForStatus(t, h.daemon, childA, "idle", 30*time.Second)
	h.promptVaultChild(t, ctx, childA)

	marker := "[secret:" + kvName + "." + secretEnvName(kvName, "token") + "]"
	waitHistoryText(t, ctx, client, childA, marker, 45*time.Second)
	ck.False(historyContainsValue(t, ctx, client, childA, value),
		"the resolved Vault value reached the child's history: the scrub marker must stand in for it")

	// Another owner's definition naming A's path logs in as B and is refused by
	// Vault's own policy. The daemon reports the path and the owner, never the
	// Vault token.
	deniedName := "denied-" + uniqueSuffix()
	_, err = client.PutSecretDefinition(ctx, authorize(tokenB, connect.NewRequest(&rafikiv1.PutSecretDefinitionRequest{
		Definition: &rafikiv1.SecretDefinition{
			Name:   deniedName,
			Source: "vault",
			Path:   "secret/data/" + ownerA + "/" + kvName,
			Fields: []*rafikiv1.SecretField{{Key: "token", Env: "TOKEN"}},
		},
	})))
	ck.NoError(err, "PutSecretDefinition as the other owner")

	scriptB := writeVaultBashTurns(t, "true", []string{deniedName})
	childB := h.spawnVaultChild(t, ctx, tokenB, scriptB)
	dropVaultRows(t, pool, ownerB, []string{childB})
	waitForStatus(t, h.daemon, childB, "idle", 30*time.Second)
	h.promptVaultChild(t, ctx, childB)

	waitHistoryText(t, ctx, client, childB,
		fmt.Sprintf("Vault denied secret/data/%s/%s for this owner", ownerA, kvName), 45*time.Second)
	ck.False(historyContainsValue(t, ctx, client, childB, value),
		"the denied resolve must not carry the other owner's value either")
}

// TestSecretsVaultImportMetadataShapesAndUpdatesADefinition proves the metadata
// half end to end through the CLI: a bare import finds the owner's entry, the
// entry's "rafiki" metadata becomes the field mapping (a no_scrub key reaches a
// child's output as itself, a scrubbed one as its marker), and a later
// `import vault --update` rewrites the definition after the metadata changes.
func TestSecretsVaultImportMetadataShapesAndUpdatesADefinition(t *testing.T) {
	ck := assert.NewAborting(t)
	dev, seed := startVaultServer(t, 0)
	secretsKey := mcpOAuthSecretsKey(t)
	h := bootVaultHarness(t, append(vaultEnv(dev, seed, secretsKey), "RAFIKI_VAULT_KV_MOUNT="+dev.KVPath)...)
	pool := h.pool

	owner, token := createRecallUser(t, pool, "vault-meta-"+uniqueSuffix(), false)
	h.enrollOwnedExecutor(t, owner, map[string]string{"env": "home"})
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	client := h.control(t)

	name := "meta-" + uniqueSuffix()
	user := "viewer-" + uniqueSuffix()
	password := "vault-password-" + uniqueSuffix()
	dev.WriteKV(t, owner+"/"+name, map[string]string{"username": user, "password": password, "url": "https://x.test"})
	dev.WriteKVMetadata(t, owner+"/"+name, map[string]string{
		"description": "first words",
		"rafiki":      `{"fields":{"username":"META_USER","password":"META_PASSWORD"},"no_scrub":["username"]}`,
	})
	dropVaultRows(t, pool, owner, nil)

	configDir := t.TempDir()
	writeCliProfile(t, configDir, h.socketPath)
	writeProfileToken(t, configDir, token)
	out, err := cliCmdIn(t, h.daemon, configDir, "secret", "import", "vault").CombinedOutput()
	ck.NoError(err, "bare secret import vault failed: %s", out)
	ck.StrContains(string(out), name, "the bare import did not create %q: %s", name, out)

	script := writeVaultBashTurns(t, `printenv | grep '^META_' | sort`, []string{name})
	child := h.spawnVaultChild(t, ctx, token, script)
	dropVaultRows(t, pool, owner, []string{child})
	waitForStatus(t, h.daemon, child, "idle", 30*time.Second)
	h.promptVaultChild(t, ctx, child)
	waitHistoryText(t, ctx, client, child, "META_USER="+user, 45*time.Second)
	waitHistoryText(t, ctx, client, child, "[secret:"+name+".META_PASSWORD]", 45*time.Second)
	ck.False(historyContainsValue(t, ctx, client, child, password),
		"the scrubbed field's value must not reach the child's history")

	// The metadata moves on: a new description and a different mapping. An import
	// without --update leaves the stored definition alone; --update rewrites it.
	dev.WriteKVMetadata(t, owner+"/"+name, map[string]string{
		"description": "second words",
		"rafiki":      `{"fields":{"password":"META_SECRET"}}`,
	})
	out, err = cliCmdIn(t, h.daemon, configDir, "secret", "import", "vault").CombinedOutput()
	ck.NoError(err, "second import failed: %s", out)
	list := func() *rafikiv1.SecretDefinition {
		resp, err := client.ListSecretDefinitions(ctx, authorize(token, connect.NewRequest(&rafikiv1.ListSecretDefinitionsRequest{})))
		ck.NoError(err, "ListSecretDefinitions")
		for _, d := range resp.Msg.GetRows() {
			if d.GetName() == name {
				return d
			}
		}
		t.Fatalf("definition %q not listed", name)
		return nil
	}
	ck.Eq("first words", list().GetDescription(), "an import without --update must not rewrite")

	out, err = cliCmdIn(t, h.daemon, configDir, "secret", "import", "vault", "--update").CombinedOutput()
	ck.NoError(err, "secret import vault --update failed: %s", out)
	ck.StrContains(string(out), "updated", "the update import did not report an update: %s", out)
	got := list()
	ck.Eq("second words", got.GetDescription(), "the description comes from the new metadata")
	ck.Require().Eq(1, len(got.GetFields()), "the mapping is replaced, not merged")
	ck.Eq("META_SECRET", got.GetFields()[0].GetEnv(), "the new env name")
}

// TestSecretsVaultDefinedValueIsScrubbedBeforeFirstUse proves the daemon learns
// a static Vault value when the definition is written, not when a call first
// attaches it: a file holding the value, read by a call that attaches no secret
// at all, comes back as the scrub marker.
func TestSecretsVaultDefinedValueIsScrubbedBeforeFirstUse(t *testing.T) {
	ck := assert.NewAborting(t)
	dev, seed := startVaultServer(t, 0)
	secretsKey := mcpOAuthSecretsKey(t)
	h := bootVaultHarness(t, vaultEnv(dev, seed, secretsKey)...)
	pool := h.pool

	owner, token := createRecallUser(t, pool, "vault-prime-"+uniqueSuffix(), false)
	h.enrollOwnedExecutor(t, owner, map[string]string{"env": "home"})
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()
	client := h.control(t)

	name := "prime-" + uniqueSuffix()
	value := "vault-value-" + uniqueSuffix()
	dev.WriteKV(t, owner+"/"+name, map[string]string{"token": value})
	dropVaultRows(t, pool, owner, nil)

	_, err := client.PutSecretDefinition(ctx, authorize(token, connect.NewRequest(&rafikiv1.PutSecretDefinitionRequest{
		Definition: &rafikiv1.SecretDefinition{
			Name:   name,
			Source: "vault",
			Path:   "secret/data/" + owner + "/" + name,
			Fields: []*rafikiv1.SecretField{{Key: "token", Env: "PRIME_TOKEN"}},
		},
	})))
	ck.NoError(err, "PutSecretDefinition")

	// The prime runs on the daemon's lifecycle loop, off the verb's path.
	deadline := time.Now().Add(30 * time.Second)
	for {
		var n int
		ck.NoError(pool.QueryRow(ctx, `
			SELECT count(*) FROM conversations.vault_resolution
			WHERE owner = $1 AND child_id IS NULL AND ended_at IS NULL`, owner).Scan(&n), "count static rows")
		if n > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the daemon never read the new definition's value into the scrub set")
		}
		time.Sleep(200 * time.Millisecond)
	}

	file := filepath.Join(t.TempDir(), "app.env")
	ck.NoError(os.WriteFile(file, []byte("PRIME_TOKEN="+value+"\n"), 0o600), "write the env file")
	script := writeVaultBashTurns(t, "cat "+file, nil)
	child := h.spawnVaultChild(t, ctx, token, script)
	dropVaultRows(t, pool, owner, []string{child})
	waitForStatus(t, h.daemon, child, "idle", 30*time.Second)
	h.promptVaultChild(t, ctx, child)

	waitHistoryText(t, ctx, client, child, "PRIME_TOKEN=[secret:"+name+".PRIME_TOKEN]", 45*time.Second)
	ck.False(historyContainsValue(t, ctx, client, child, value),
		"a defined but never-attached value must still be scrubbed from a file the child read")
}

// TestSecretsVaultDatabaseCredentialRenewsAcrossAKill proves the dynamic half.
// A child starts a background job and goes idle waiting on it; the job uses a
// leased database credential 20 s later, more than three token periods in, so
// it authenticates only if the daemon renews the token while the job runs. The
// child is then killed, which releases its workspace and kills the job. The
// executor publishes no exit for a job its own release tore down, so the
// daemon drops the workspace's jobs itself once the release succeeds: the token
// is revoked and the credential refused with the executor still connected, no
// replay or restart needed.
func TestSecretsVaultDatabaseCredentialRenewsAcrossAKill(t *testing.T) {
	ck := assert.NewAborting(t)
	const tokenPeriod = 6 * time.Second
	dev, seed := startVaultServer(t, tokenPeriod)
	secretsKey := mcpOAuthSecretsKey(t)
	h := bootVaultHarness(t, vaultEnv(dev, seed, secretsKey)...)
	pool := h.pool

	suffix := uniqueSuffix()
	rolePrefix := "vt-" + suffix
	vaultEnableDatabase(t, dev, os.Getenv("RAFIKI_TEST_DSN"), rolePrefix)
	dropVaultDatabaseRoles(t, pool, rolePrefix)

	ownerID, token := createRecallUser(t, pool, "vault-db-"+uniqueSuffix(), false)
	dropVaultRows(t, pool, ownerID, nil)
	// A one-second promote threshold: the job becomes a job while the child is
	// still alive, so the kill lands on a child with a running job.
	h.enrollOwnedExecutor(t, ownerID, map[string]string{"env": "home"}, "--bash-promote-after", "1s")

	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()
	client := h.control(t)

	defName := "dbcreds-" + suffix
	_, err := client.PutSecretDefinition(ctx, authorize(token, connect.NewRequest(&rafikiv1.PutSecretDefinitionRequest{
		Definition: &rafikiv1.SecretDefinition{
			Name:   defName,
			Source: "vault",
			Path:   "database/creds/readonly",
			Fields: []*rafikiv1.SecretField{
				{Key: "username", Env: "PGUSER"},
				{Key: "password", Env: "PGPASSWORD"},
			},
		},
	})))
	ck.NoError(err, "PutSecretDefinition for the database credential")
	defID, defVersion := vaultDefinitionID(t, pool, ownerID, defName)

	// The job writes its status and output under the test's temp dir, which the
	// executor can see. psql runs 20 s after the job starts, while the child is
	// still alive and the job still tracked; `sleep 120` keeps the job running
	// afterwards so the kill below has a running job to tear down.
	dir := t.TempDir()
	rcPath := filepath.Join(dir, "psql.rc")
	outPath := filepath.Join(dir, "psql.out")
	host, port, db := vaultDSNParts(t)
	command := fmt.Sprintf(
		`PGHOST=%s PGPORT=%s PGDATABASE=%s PGSSLMODE=disable `+
			`perl -e 'sleep 20; system(@ARGV); open(F, q{>}, q{%s}); print F ($? >> 8); close F' `+
			`psql -v ON_ERROR_STOP=1 -c 'select 1' > %s 2>&1 & sleep 120`,
		host, port, db, rcPath, shellQuote(outPath))

	script := writeVaultBashTurns(t, command, []string{defName})
	childID := h.spawnVaultChild(t, ctx, token, script)
	dropVaultRows(t, pool, ownerID, []string{childID})
	waitForStatus(t, h.daemon, childID, "idle", 30*time.Second)
	es := h.openEvents(t, childEventsSubject(childID), map[string]int32{childID: -1}, 0)
	// The instant the job's clock starts, for the elapsed-time assertions below.
	jobStart := time.Now()
	h.promptVaultChild(t, ctx, childID)
	es.waitEvent(t, userTextContains(childID, "moved to the background as job"), 45*time.Second)

	// The daemon only knows the job once its WatchJobs event has landed: the
	// child is idle with a running job, which its display state reports as
	// waiting on a job. The renewal proof below starts from this edge.
	waitVaultCondition(t, "the daemon to see the child waiting on its job", 30*time.Second, func() (bool, error) {
		return getChild(t, client, childID).GetWaitingOn() == "job", nil
	})
	before, revoked, found := vaultTokenExpiry(t, pool, childID)
	ck.True(found, "the child's Vault token row was never written")
	ck.False(revoked, "the token row was revoked while the child was still live")

	// The daemon holds the credential's values while the lease is live, so the
	// test can prove the SAME username and password keep working and then stop.
	_, values, leaseID, ok, err := vaultdb.New(pool, vaultSecretsBox(t, secretsKey)).
		ActiveDynamic(ctx, childID, defID, defVersion)
	ck.NoError(err, "read the live dynamic resolution")
	ck.True(ok, "the dynamic resolution row is not live")
	ck.NotEq("", leaseID, "a database credential must carry a lease id")
	user, pass := string(values["PGUSER"]), string(values["PGPASSWORD"])
	ck.NotEq("", user, "the resolution carries no username")
	ck.NotEq("", pass, "the resolution carries no password")

	// At 15 s the credential is 2.5 token periods old. Without the renewer the
	// token, and with it the lease, would have expired at 6 s, so this call is
	// the renewal proof taken from the test's own process.
	waitVaultCondition(t, "15s of the job's lifetime", 25*time.Second, func() (bool, error) {
		return time.Since(jobStart) >= 15*time.Second, nil
	})
	if out, err := runVaultPsql(t, user, pass); err != nil {
		t.Fatalf("the credential no longer authenticated 15 s into the job: %v\n%s", err, out)
	}

	// The job's own psql runs 20 s after it started, more than three token
	// periods on, with the credential it was handed at start.
	waitVaultCondition(t, "the background job's psql to finish", 60*time.Second, func() (bool, error) {
		_, err := os.Stat(rcPath)
		return err == nil, nil
	})
	rc, err := os.ReadFile(rcPath)
	ck.NoError(err, "read the job's psql status")
	psqlOut, _ := os.ReadFile(outPath)
	ck.Eq("0", strings.TrimSpace(string(rc)),
		"the job's credential no longer authenticated, so the token was not renewed: %s", psqlOut)

	after, revokedAfter, _ := vaultTokenExpiry(t, pool, childID)
	ck.False(revokedAfter, "the token was revoked while the child's job was still running")
	ck.True(after.After(before), "the token expiry did not move (%v -> %v): the renewer did not renew it", before, after)

	// Kill the child. The kill releases its workspace, the executor kills the
	// job and publishes no exit for it, and the daemon, which asked for the
	// release, drops the job itself: use ends now, with the executor still
	// connected and no replay to wait for.
	_, err = client.Kill(ctx, authorize(token, connect.NewRequest(&rafikiv1.KillRequest{ChildId: childID})))
	ck.NoError(err, "Kill")
	waitVaultCondition(t, "the token row to be revoked after the release", 30*time.Second, func() (bool, error) {
		_, revoked, found := vaultTokenExpiry(t, pool, childID)
		return found && revoked, nil
	})

	// The credential must now be REFUSED, not merely fail: a connection error
	// (the scratch server gone, a wrong port) must not be read as a revocation.
	waitVaultCondition(t, "the revoked credential to be refused", 30*time.Second, func() (bool, error) {
		out, err := runVaultPsql(t, user, pass)
		if err == nil {
			return false, nil
		}
		if strings.Contains(out, `role "`+user+`" does not exist`) ||
			strings.Contains(out, `password authentication failed for user "`+user+`"`) {
			return true, nil
		}
		return false, fmt.Errorf("psql failed for a reason that is not a credential refusal: %s", out)
	})
}
