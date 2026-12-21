// SPDX-License-Identifier: Apache-2.0

package integration_test

// SetSettings on the real daemon: mounted-route admission, end-to-end
// persistence through the CLI, survival across a daemon restart, and refusal
// atomicity.
//
// The admission test drives the MOUNTED Connect route with the same real
// credentials TestConnectInstallExecutorRouteAdmission uses: a fake-claude
// child dumps its per-child secret (RAFIKI_MCP_TOKEN) beside the daemon's
// per-boot secret (ANTHROPIC_AUTH_TOKEN). SetSettings is classified userOnly
// in connectPolicyTable, so a user credential and the unix socket's nil
// identity are admitted while both child credentials are refused
// PermissionDenied by the policy gate; a second user's credential passes the
// gate and is refused by the owner guard with the same text for a foreign id
// and an unknown one.
//
// The CLI, restart and atomicity tests drive a real daemon and the real rafiki
// binary. The executor an edit names is a durable row created directly in
// executorsdb (no subprocess fixture), owned by nobody to match the unix-socket
// CLI child, and the daemon boots with executors enabled so the row is
// resolvable while no process is live behind it.

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/encoding/protojson"

	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/executorsdb"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"

	"github.com/multigres/testkit/assert"
)

// TestConnectSetSettingsRouteAdmission pins SetSettings' classification
// through the mounted route rather than at the handler, where the policy
// interceptor is not in the path at all.
func TestConnectSetSettingsRouteAdmission(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	d, dumps := bootMCPChildDaemon(t)
	userToken := d.createMCPUser(t)
	otherToken := d.createMCPUser(t)

	// The target child: a real claude child owned by userToken's user.
	child := mcpSpawnClaudeChild(t, mcpConnect(t, d.proxyURL, userToken), "settings-route")
	dump := waitClaudeDump(t, d, dumps, child)
	mcpToken := dump.envValue("RAFIKI_MCP_TOKEN")
	ck.NotEq("", mcpToken, "the spawned claude child's environment carries no RAFIKI_MCP_TOKEN")
	bootToken := dump.envValue("ANTHROPIC_AUTH_TOKEN")
	ck.NotEq("", bootToken, "the spawned claude child's environment carries no ANTHROPIC_AUTH_TOKEN")
	ck.NotEq(mcpToken, bootToken, "the per-child secret and the per-boot secret must be different credentials")

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	client := d.connectClient()

	// setSettings runs one SetSettings under token over the mounted route. An
	// empty token sends no Authorization header, which is the unix socket's nil
	// (local-trust) identity.
	setSettings := func(token, childID, notify string) (*rafikiv1.SetSettingsResponse, error) {
		req := connect.NewRequest(&rafikiv1.SetSettingsRequest{ChildId: childID, Notify: &notify})
		if token != "" {
			req.Header().Set("Authorization", "Bearer "+token)
		}
		resp, err := client.SetSettings(ctx, req)
		if err != nil {
			return nil, err
		}
		return resp.Msg, nil
	}

	// The unix socket's nil identity is admitted.
	resp, err := setSettings("", child, "result")
	ck.NoError(err, "SetSettings over the unix socket")
	ck.Eq(child, resp.GetChildId(), "response child id")
	ck.Eq("result", resp.GetNotify(), "response notify")

	// A user credential is admitted on its own child.
	resp, err = setSettings(userToken, child, "result")
	ck.NoError(err, "SetSettings as the child's owner")
	ck.Eq("result", resp.GetNotify(), "response notify as owner")

	// A per-child secret is refused by the userOnly row.
	if _, err := setSettings(mcpToken, child, "all"); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("SetSettings as the per-child secret = %v (code %v), want %v",
			err, connect.CodeOf(err), connect.CodePermissionDenied)
	}

	// The per-boot secret is a working credential (it resolves and passes an
	// anyCaller row) and the userOnly row still refuses it.
	modelReq := connect.NewRequest(&rafikiv1.ListModelsRequest{})
	modelReq.Header().Set("Authorization", "Bearer "+bootToken)
	if _, err := client.ListModels(ctx, modelReq); err != nil {
		t.Fatalf("ListModels as the per-boot secret = %v, want it admitted: the credential did not resolve, so the refusal below proves nothing", err)
	}
	if _, err := setSettings(bootToken, child, "all"); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("SetSettings as the per-boot secret = %v (code %v), want %v",
			err, connect.CodeOf(err), connect.CodePermissionDenied)
	}

	// A second user's credential passes the gate and is refused by the owner
	// guard. A foreign child id and an unknown one get the one identical text,
	// substituting only the id.
	unknown := "c_unknown-" + uniqueSuffix()
	_, errForeign := setSettings(otherToken, child, "all")
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(errForeign), "SetSettings as a foreign user = %v, want PermissionDenied", errForeign)
	ck.StrContains(errForeign.Error(), "is not owned by you", "foreign refusal must carry the owner-guard text, got %q", errForeign.Error())
	_, errUnknown := setSettings(otherToken, unknown, "all")
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(errUnknown), "SetSettings on an unknown id as a foreign user = %v, want PermissionDenied", errUnknown)
	ck.Eq(strings.ReplaceAll(errForeign.Error(), child, unknown), errUnknown.Error(),
		"the owner guard must answer a foreign id and an unknown id identically (only the id differs)")

	// The refusals changed nothing: the admitted write's value is still stored.
	sum := getChild(t, client, child)
	ck.Eq("result", sum.GetNotify(), "refused calls must not change notify")
	ck.Empty(sum.GetSecretSet(), "refused calls must not change the secret set")
}

// TestSetSettingsEndToEndThroughTheCLI drives the operator CLI: settings
// resolves the child by name, writes all three editable fields, and the CLI's
// JSON get reads the stored values back on the summary.
func TestSetSettingsEndToEndThroughTheCLI(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		t.Skip("RAFIKI_TEST_DSN not set")
	}
	d := bootSettingsDaemon(t, "RAFIKI_EXECUTORS_ENABLED=1")
	pool := openPool(t, dsn)
	// t.Cleanup is LIFO: registering the pool close here keeps it after the
	// executor-row delete cleanup that createSettingsOfflineExecutor registers.
	t.Cleanup(pool.Close)

	machine := "settings-machine-" + uniqueSuffix()
	execID := createSettingsOfflineExecutor(t, pool, machine)
	name := "settings-e2e-" + uniqueSuffix()
	childID := spawnNamedAgent(t, d, dsn, "", name)

	out, err := runSettingsCLI(t, d, name,
		"--notify", "result", "--secrets", "none", "--executors", machine)
	ck.NoError(err, "rafiki settings failed (stdout: %s)", out)

	sum := settingsGetFromCLI(t, d, name)
	ck.Eq(childID, sum.GetChildId(), "get resolved the child")
	ck.Require().NotNil(sum.ExecutorSet, "summary executor_set must be present after the edit")
	ck.EqDeep([]string{execID}, sum.GetExecutorSet().GetItems(), "summary executor_set must hold the stored executor id")
	ck.Empty(sum.GetSecretSet(), "summary secret_set must be the empty set written by --secrets none")
	ck.Eq("result", sum.GetNotify(), "summary notify")
}

// TestSetSettingsSurvivesDaemonRestart proves an edit lands on the durable row:
// the daemon is stopped and restarted against the same database and home
// directory, and the three summary fields read back unchanged.
func TestSetSettingsSurvivesDaemonRestart(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	if dsn == "" {
		t.Skip("RAFIKI_TEST_DSN not set")
	}
	daemonID := nextDaemonID()
	d := bootDaemonDB(t, daemonID, append(noRealProviderEnv(), "RAFIKI_EXECUTORS_ENABLED=1")...)
	t.Cleanup(func() {
		d.stopDaemonNoRemove()
		os.RemoveAll(d.homeDir)
	})
	pool := openPool(t, dsn)
	// t.Cleanup is LIFO: registering the pool close here keeps it after the
	// executor-row delete cleanup that createSettingsOfflineExecutor registers.
	t.Cleanup(pool.Close)

	machine := "settings-restart-" + uniqueSuffix()
	execID := createSettingsOfflineExecutor(t, pool, machine)
	name := "settings-restart-" + uniqueSuffix()
	childID := spawnNamedAgent(t, d, dsn, "", name)

	out, err := runSettingsCLI(t, d, name,
		"--notify", "result", "--secrets", "none", "--executors", machine)
	ck.NoError(err, "rafiki settings failed (stdout: %s)", out)

	// The executor-set write is asynchronous, so wait for the row to carry all
	// three values before stopping the daemon. Without this the restart could
	// race the background write and pass or fail on timing rather than on
	// persistence.
	waitSettingsPersisted(t, pool, childID, execID)

	ck.NoError(d.proc.Process.Signal(syscall.SIGTERM), "signal daemon")
	_, _ = d.proc.Process.Wait()

	d2 := restartDaemon(t, d, daemonID)
	sum := waitSettingsSummary(t, d2, childID)
	ck.Require().NotNil(sum.ExecutorSet, "summary executor_set must survive the restart")
	ck.EqDeep([]string{execID}, sum.GetExecutorSet().GetItems(), "summary executor_set after restart")
	ck.Empty(sum.GetSecretSet(), "summary secret_set after restart")
	ck.Eq("result", sum.GetNotify(), "summary notify after restart")
}

// TestSetSettingsInvalidFieldStoresNothing pins request atomicity: a request
// carrying one valid field and one invalid field is refused and neither field
// is written, so the child's previous values stand.
func TestSetSettingsInvalidFieldStoresNothing(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	d := bootSettingsDaemon(t)
	userToken := d.createMCPUser(t)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	client := d.connectClient()
	childID := ownerIsolationSpawn(t, ctx, client, userToken, "")
	t.Cleanup(func() {
		kctx, kcancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer kcancel()
		_, _ = client.Kill(kctx, authorize(userToken, connect.NewRequest(&rafikiv1.KillRequest{ChildId: childID})))
	})

	// Seed non-default values so a partial write would be visible.
	oldNotify := "result"
	oldSecrets := []string{"all"}
	_, err := client.SetSettings(ctx, authorize(userToken, connect.NewRequest(&rafikiv1.SetSettingsRequest{
		ChildId: childID,
		Secrets: &rafikiv1.StringList{Items: oldSecrets},
		Notify:  &oldNotify,
	})))
	ck.NoError(err, "seed settings before the invalid request")

	// A valid notify change paired with an unknown secret literal. The literal
	// check refuses before the store write, so the valid notify must not land.
	newNotify := "all"
	typo := "bogus-" + uniqueSuffix()
	_, err = client.SetSettings(ctx, authorize(userToken, connect.NewRequest(&rafikiv1.SetSettingsRequest{
		ChildId: childID,
		Secrets: &rafikiv1.StringList{Items: []string{typo}},
		Notify:  &newNotify,
	})))
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "invalid request = %v, want InvalidArgument", err)
	ck.StrContains(err.Error(), fmt.Sprintf("unknown secret %q", typo), "refusal must name the unknown literal, got %q", err.Error())

	sum := getChild(t, client, childID)
	ck.Eq("result", sum.GetNotify(), "the valid notify field must stay at its old value")
	ck.EqDeep(oldSecrets, sum.GetSecretSet(), "the secret set must stay at its old value")
}

// TestSetSettingsContextWarningRoundTrip drives the real daemon through the
// unix-socket control client: the level is stored, echoed, read back from
// ListChildren, cleared by "default", and an out-of-range value is refused
// with the stored level unchanged.
func TestSetSettingsContextWarningRoundTrip(t *testing.T) {
	t.Parallel()
	ck := assert.NewAborting(t)
	d := bootSettingsDaemon(t)
	client := d.control(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	childID := d.spawnChild(t)
	t.Cleanup(func() {
		kctx, kcancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer kcancel()
		_, _ = client.Kill(kctx, connect.NewRequest(&rafikiv1.KillRequest{ChildId: childID}))
	})

	stored := func() string {
		for _, c := range listChildren(t, client) {
			if c.GetChildId() == childID {
				return c.GetContextWarning()
			}
		}
		t.Fatalf("child %s missing from ListChildren", childID)
		return ""
	}
	set := func(value string) (*rafikiv1.SetSettingsResponse, error) {
		resp, err := client.SetSettings(ctx, connect.NewRequest(&rafikiv1.SetSettingsRequest{
			ChildId:        childID,
			ContextWarning: &value,
		}))
		if err != nil {
			return nil, err
		}
		return resp.Msg, nil
	}

	resp, err := set("0.6")
	ck.NoError(err, "set context_warning 0.6")
	ck.Require().NotNil(resp.ContextWarning, "response echoes context_warning")
	ck.Eq("0.6", resp.GetContextWarning(), "response context_warning")
	ck.Eq("0.6", stored(), "ListChildren context_warning")

	resp, err = set("default")
	ck.NoError(err, "set context_warning default")
	ck.Require().NotNil(resp.ContextWarning, "response echoes context_warning")
	ck.Eq("default", resp.GetContextWarning(), "response context_warning")
	ck.Eq("", stored(), "default clears the summary value")

	_, err = set("0.6")
	ck.NoError(err, "seed context_warning for the refusal")
	_, err = set("0.95")
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "out-of-range context_warning = %v, want InvalidArgument", err)
	ck.StrContains(err.Error(), `context_warning "0.95" is not "default" or a number from 0.3 to 0.9`,
		"refusal must name the allowed range, got %q", err.Error())
	ck.Eq("0.6", stored(), "a refused value must leave the stored level unchanged")

	bad := "0.95"
	notify := "result"
	_, err = client.SetSettings(ctx, connect.NewRequest(&rafikiv1.SetSettingsRequest{
		ChildId:        childID,
		ContextWarning: &bad,
		Notify:         &notify,
	}))
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "multi-field invalid context_warning = %v, want InvalidArgument", err)
	ck.Eq("0.6", stored(), "a refused multi-field edit must leave the stored context warning unchanged")
	ck.Eq("", getChild(t, client, childID).GetNotify(), "a valid notify field must not be stored when context_warning is invalid")
}

// bootSettingsDaemon boots a test daemon with the given extra environment and
// removes its home directory on cleanup after stopping it.
func bootSettingsDaemon(t *testing.T, extraEnv ...string) *daemon {
	t.Helper()
	d := bootDaemonDB(t, nextDaemonID(), append(noRealProviderEnv(), extraEnv...)...)
	t.Cleanup(func() {
		d.stopDaemonNoRemove()
		os.RemoveAll(d.homeDir)
	})
	return d
}

// createSettingsOfflineExecutor creates one durable executor row owned by
// nobody, matching a unix-socket CLI child, and deletes it on cleanup.
func createSettingsOfflineExecutor(t *testing.T, pool *pgxpool.Pool, machine string) string {
	t.Helper()
	ck := assert.NewAborting(t)
	store := executorsdb.NewPostgresStore(pool)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	e, _, err := store.Create(ctx, executors.NewToken{
		Labels: map[string]string{"machine": machine},
	})
	ck.NoError(err, "create offline executor %s", machine)
	ck.NotEq("", e.ID, "created executor has no id")
	t.Cleanup(func() {
		dctx, dcancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer dcancel()
		if err := store.Delete(dctx, e.ID); err != nil {
			t.Logf("delete offline executor %s: %v", e.ID, err)
		}
	})
	return e.ID
}

// runSettingsCLI invokes `rafiki settings <name> <args...>` through the real
// binary and returns stdout, wrapping a failure with stderr.
func runSettingsCLI(t *testing.T, d *daemon, name string, args ...string) (string, error) {
	t.Helper()
	var stderr bytes.Buffer
	cmd := cliCmd(t, d, append([]string{"settings", name}, args...)...)
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return string(out), fmt.Errorf("rafiki settings %s %v: %w (stderr: %s)", name, args, err, stderr.String())
	}
	return string(out), nil
}

// settingsGetFromCLI runs `rafiki --output json get <name>` and decodes the
// ChildSummary protojson it prints.
func settingsGetFromCLI(t *testing.T, d *daemon, name string) *rafikiv1.ChildSummary {
	t.Helper()
	ck := assert.NewAborting(t)
	var stderr bytes.Buffer
	cmd := cliCmd(t, d, "--output", "json", "get", name)
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	ck.NoError(err, "rafiki get %s: %v (stderr: %s)", name, err, stderr.String())
	var sum rafikiv1.ChildSummary
	ck.NoError(protojson.Unmarshal(out, &sum), "decode rafiki get output %q", out)
	return &sum
}

// waitSettingsPersisted polls the child row until the asynchronous executor-set
// write and the synchronous record write are both durable.
func waitSettingsPersisted(t *testing.T, pool *pgxpool.Pool, childID, execID string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	var lastSet []string
	var lastNotify string
	for time.Now().Before(deadline) {
		var set []string
		var notify string
		err := pool.QueryRow(context.Background(),
			`SELECT executor_set, notify_policy FROM conversations.child WHERE child_id = $1`,
			childID).Scan(&set, &notify)
		if err == nil {
			lastSet, lastNotify = set, notify
			if slices.Equal(set, []string{execID}) && notify == "result" {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("child %s row never persisted settings: executor_set=%v notify_policy=%q, want [%s] and \"result\"",
		childID, lastSet, lastNotify, execID)
}

// waitSettingsSummary polls ListChildren until the restarted daemon has loaded
// childID, returning its summary.
func waitSettingsSummary(t *testing.T, d *daemon, childID string) *rafikiv1.ChildSummary {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		for _, c := range listChildren(t, d.control(t)) {
			if c.GetChildId() == childID {
				return c
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("child %s not listed by the restarted daemon within 30s\nstderr:\n%s", childID, d.stderr.tail(4000))
	return nil
}
