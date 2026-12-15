// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/installstate"
	"go.graveland.dev/rafiki/pkg/providers"
)

func TestMemoryLifecycleSetupRegistryPermitsClaudeOAuth(t *testing.T) {
	// Guard the namespace before executing setup or creating any listener.
	lifecycleScratch(t)
	witness := newLifecycleEgressWitness(t, false)
	var registry string
	var data []byte
	var url, token string
	var calls *atomic.Int32
	runSetupOAuthSteps(t.Context(), func(ctx context.Context) {
		registry, data = setupOAuthRegistry(ctx, t, witness.env())
	}, func() {
		url, token, calls = bootSetupOAuthRecorder(t, registry, data, witness.env())
	}, func(ctx context.Context) {
		checkSetupOAuthRequest(ctx, t, url, token, calls)
	})
}

const (
	setupOAuthSetupTimeout   = 90 * time.Second
	setupOAuthRequestTimeout = 30 * time.Second
	setupOAuthBearer         = "Bearer synthetic-setup-oauth"
	setupOAuthBeta           = "oauth-2025-04-20"
	setupOAuthPrompt         = "synthetic setup OAuth probe"
)

// Setup includes the real CLI's migration subprocess. Daemon boot and user
// creation have their own fixture waits; neither spends the HTTP request budget.
func runSetupOAuthSteps(parent context.Context, setup func(context.Context), boot func(), request func(context.Context)) {
	func() {
		ctx, cancel := context.WithTimeout(parent, setupOAuthSetupTimeout)
		defer cancel()
		setup(ctx)
	}()
	boot()
	ctx, cancel := context.WithTimeout(parent, setupOAuthRequestTimeout)
	defer cancel()
	request(ctx)
}

func TestSetupOAuthStepsHaveIndependentDeadlines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ck := assert.NewAborting(t)
		parent := t.Context()
		// Bound the scenario even if either step loses its deadline entirely.
		parent, cancel := context.WithTimeout(parent, 10*time.Minute)
		defer cancel()
		start := time.Now()
		var setupCtx context.Context
		runSetupOAuthSteps(parent, func(ctx context.Context) {
			setupCtx = ctx
			deadline, ok := ctx.Deadline()
			ck.True(ok)
			ck.Eq(start.Add(setupOAuthSetupTimeout), deadline)
		}, func() {
			ck.ErrorIs(setupCtx.Err(), context.Canceled, "setup scope must end before boot")
			// Model boot spanning both budgets using the virtual clock. The
			// request must not inherit an expired or already-running timer.
			<-time.After(setupOAuthSetupTimeout + setupOAuthRequestTimeout)
		}, func(ctx context.Context) {
			ck.NoError(ctx.Err())
			deadline, ok := ctx.Deadline()
			ck.True(ok)
			ck.Eq(time.Now().Add(setupOAuthRequestTimeout), deadline)
			<-ctx.Done()
			ck.ErrorIs(ctx.Err(), context.DeadlineExceeded)
			ck.NoError(parent.Err())
		})
	})
}

func setupOAuthRegistry(ctx context.Context, t *testing.T, witnessEnv []string) (string, []byte) {
	t.Helper()
	ck := assert.NewAborting(t)
	// Seed a legacy setup-owned registry with a different, keyless default.
	// Noninteractive setup keeps this entry without contacting its endpoint.
	home := t.TempDir()
	config := filepath.Join(home, "rafiki")
	registry := filepath.Join(config, "providers.toml")
	ck.NoError(os.MkdirAll(config, 0o700))
	seed := []byte(`default_provider = "local"
[providers.local]
kind = "openai"
base_url = "http://127.0.0.1:1/v1"
`)
	ck.NoError(os.WriteFile(registry, seed, 0o600))
	ck.NoError(os.WriteFile(filepath.Join(config, installstate.FileName), fmt.Appendf(nil,
		"version = %d\nchannel = \"source\"\n[providers]\nfile_sha256 = \"%x\"\n", installstate.SchemaVersion, sha256.Sum256(seed)), 0o600))
	ck.NoError(os.WriteFile(filepath.Join(config, "service.env"), []byte("RAFIKI_DB="+os.Getenv("RAFIKI_TEST_DSN")+"\n"), 0o600))

	// Run the real CLI through registry generation and migration, but stop at
	// the first systemd operation. PATH contains only our service stub and rg;
	// there is no Claude executable, shell profile or real service manager.
	bin := t.TempDir()
	rg, err := exec.LookPath("rg")
	ck.NoError(err)
	ck.NoError(os.Symlink(rg, filepath.Join(bin, "rg")))
	const stop = "scratch setup stops before installing the service"
	ck.NoError(os.WriteFile(filepath.Join(bin, "systemctl"), []byte("#!/bin/sh\nprintf '%s\\n' '"+stop+"' >&2\nexit 42\n"), 0o700))
	_ = daemonBinary() // setup execs its sibling rafikid for migration; track those build inputs too.

	setup := cliCmdContextIn(ctx, t, nil, home, "-P", "default", "setup", "--non-interactive")
	setup.Dir = home
	// setup can install software and persist shell config; give it an
	// allowlisted environment, not the ordinary CLI fixture inheritance.
	setup.Env = []string{"PATH=" + bin, "HOME=" + home, "XDG_CONFIG_HOME=" + home,
		"XDG_DATA_HOME=" + home, "XDG_STATE_HOME=" + home, "XDG_RUNTIME_DIR=" + home,
		"XDG_CACHE_HOME=" + home, "TMPDIR=" + home, "SHELL=/bin/false", "OTEL_SDK_DISABLED=true"}
	setup.Env = append(setup.Env, witnessEnv...)
	out, err := setup.CombinedOutput()
	ck.Error(err, "stub must prevent service installation")
	ck.StrContains(string(out), stop)
	data, err := os.ReadFile(registry)
	ck.NoError(err)
	set, err := providers.Parse(data)
	ck.NoError(err)
	native, ok := set.Get("anthropic")
	ck.True(ok, "setup must emit an explicit native Anthropic route")
	ck.Eq(providers.KindAnthropic, native.Kind)
	ck.Eq("", native.APIKeyEnv)
	ck.Eq("", native.BaseURL)
	ck.Empty(native.Fallback)
	ck.Eq("local", set.DefaultProvider)

	return registry, data
}

func bootSetupOAuthRecorder(t *testing.T, registry string, data []byte, witnessEnv []string) (string, string, *atomic.Int32) {
	t.Helper()
	ck := assert.NewAborting(t)
	var calls atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/messages" {
			http.NotFound(w, r)
			return
		}
		calls.Add(1)
		a := assert.NewCollecting(t)
		a.Eq(setupOAuthBearer, r.Header.Get("Authorization"))
		a.Eq(setupOAuthBeta, r.Header.Get("anthropic-beta"))
		a.Eq("", r.Header.Get("x-api-key"))
		a.Eq("", r.Header.Get("X-Rafiki-Token"))
		body, err := io.ReadAll(r.Body)
		a.NoError(err)
		a.StrContains(string(body), setupOAuthPrompt)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"msg_setup","type":"message","role":"assistant","content":[],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)
	}))
	t.Cleanup(up.Close)
	// Preserve the real setup bytes, changing only the native base URL from
	// its public default to the explicitly trusted loopback test endpoint.
	const section = "[providers.anthropic]\n"
	ck.Eq(1, strings.Count(string(data), section))
	local := strings.Replace(string(data), section, section+fmt.Sprintf("base_url = %q\n", up.URL), 1)
	ck.NoError(os.WriteFile(registry, []byte(local), 0o600))
	env := append(telemetryConfigEnv(t), "RAFIKI_PROVIDERS="+registry, "RAFIKI_PROXY_KINDS=claude",
		"ANTHROPIC_API_KEY=synthetic-ambient-daemon-key", "ANTHROPIC_AUTH_TOKEN=", "OPENAI_API_KEY=",
		"GEMINI_API_KEY=", "OTEL_SDK_DISABLED=true", "XDG_CACHE_HOME="+t.TempDir())
	d := bootDaemonDB(t, nextDaemonID(), append(env, witnessEnv...)...)
	t.Cleanup(func() { d.stopDaemonNoRemove(); _ = os.RemoveAll(d.homeDir) })
	return d.proxyURL, d.createMCPUser(t), &calls
}

func checkSetupOAuthRequest(ctx context.Context, t *testing.T, url, token string, calls *atomic.Int32) {
	t.Helper()
	ck := assert.NewAborting(t)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url+"/v1/messages",
		strings.NewReader(fmt.Sprintf(`{"model":%q,"max_tokens":8,"messages":[{"role":"user","content":%q}]}`, proxyRecordModelJSON, setupOAuthPrompt)))
	ck.NoError(err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("anthropic-version", "2023-06-01")
	req.Header.Set("anthropic-beta", setupOAuthBeta)
	req.Header.Set("Authorization", setupOAuthBearer)
	req.Header.Set("X-Rafiki-Token", token)
	resp, err := (&http.Client{Transport: &http.Transport{}}).Do(req)
	ck.NoError(err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	ck.NoError(err)
	ck.Eq(http.StatusOK, resp.StatusCode, "%s", body)
	ck.StrContains(string(body), `"id":"msg_setup"`)
	ck.Eq(int32(1), calls.Load(), "exactly one native upstream exchange")
}
