// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/proto"

	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/recalldb"
	"go.graveland.dev/rafiki/pkg/rpcreason"
	"go.graveland.dev/rafiki/pkg/store"
	"go.graveland.dev/rafiki/pkg/users"
	"go.graveland.dev/rafiki/pkg/usersdb"
)

const lifecyclePath = "user.auto-load"

type lifecycleHarness struct {
	d                          *daemon
	daemonID                   string
	env                        []string
	witness                    *lifecycleEgressWitness
	c                          rafikiv1connect.ControlClient
	pool                       *pgxpool.Pool
	ctx                        context.Context
	owner, token, other, dumps string
}

// Check before creating any listener, daemon, or scratch database.
func requireLifecycleScratch(t *testing.T) string {
	t.Helper()
	seed := os.Getenv("RAFIKI_TEST_DSN")
	if seed == "" {
		if os.Getenv("RAFIKI_REQUIRE_DB") == "1" || os.Getenv("RAFIKI_REQUIRE_PROTECTED_MEMORY") == "1" {
			t.Fatal("disposable RAFIKI_TEST_DSN is required")
		}
		t.Skip("RAFIKI_TEST_DSN not set")
	}
	requireLifecycleLoopback(t)
	return seed
}

// Serial: bootDaemonDB reads the test DSN from the environment. A fresh DB,
// rather than merely a fresh owner, also prevents a prior 0084 from masking
// amendments to that migration. No daemon touches the seed database.
func lifecycleScratch(t *testing.T) *pgxpool.Pool {
	t.Helper()
	seed := requireLifecycleScratch(t)
	admin := openPool(t, seed)
	t.Cleanup(admin.Close)
	_, dsn := scratchDatabase(t, admin, seed, "memory_lifecycle", "")
	t.Setenv("RAFIKI_TEST_DSN", dsn)
	pool := openPool(t, dsn)
	t.Cleanup(pool.Close)
	return pool
}

func newLifecycleHarness(t *testing.T, extra ...string) lifecycleHarness {
	t.Helper()
	return bootLifecycleHarness(t, false, extra...)
}

func bootLifecycleHarness(t *testing.T, expectFallback bool, extra ...string) lifecycleHarness {
	t.Helper()
	pool := lifecycleScratch(t)
	witness := newLifecycleEgressWitness(t, expectFallback)
	// A local sink rejects provider requests even when the test does not expect
	// inference. Model discovery may also query this endpoint.
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(local.Close)
	dumps := t.TempDir()
	env := append(telemetryConfigEnv(t), "XDG_CACHE_HOME="+t.TempDir(), "CLAUDE_BINARY="+fakeClaudeBin(t), "FAKE_CLAUDE_DIR="+dumps, "RAFIKI_PROXY_KINDS=claude", "RAFIKI_DISABLE_MEMORY_AUTOLOAD=0", "ANTHROPIC_AUTH_TOKEN=", "OPENAI_API_KEY=", "GEMINI_API_KEY=", "RAFIKI_SECRETS_KEY=", "OTEL_SDK_DISABLED=true", "RAFIKI_CONTROL_LISTEN=", "RAFIKI_PROVIDERS="+lifecycleRegistry(t, local.URL))
	env = append(append(noRealProviderEnv(), env...), "RAFIKI_EXECUTORS_ENABLED=0")
	env = append(append(env, extra...), witness.env()...)
	daemonID := nextDaemonID()
	d := bootDaemonDB(t, daemonID, env...)
	t.Cleanup(func() { d.stopDaemonNoRemove(); _ = os.RemoveAll(d.homeDir) })
	requireLifecycleRegistry(t, d)
	ctx, cancel := context.WithTimeout(t.Context(), 75*time.Second)
	t.Cleanup(cancel)
	owner, token := createRecallUser(t, pool, "review-owner", false)
	_, other := createRecallUser(t, pool, "review-other", true)
	return lifecycleHarness{d: d, daemonID: daemonID, env: env, witness: witness, c: d.connectClient(), pool: pool, ctx: ctx, owner: owner, token: token, other: other, dumps: dumps}
}

func (h *lifecycleHarness) restart(t *testing.T, extra ...string) {
	t.Helper()
	h.d.stopDaemonNoRemove()
	h.d = restartDaemon(t, h.d, h.daemonID, append(append(slices.Clone(h.env), extra...), h.witness.env()...)...)
	t.Cleanup(h.d.stopDaemonNoRemove)
	requireLifecycleRegistry(t, h.d)
	h.c = h.d.connectClient()
}

func lifecyclePrompt(t *testing.T, dump claudeDump) string {
	t.Helper()
	data, err := os.ReadFile(argvValue(dump.argv, "--append-system-prompt-file"))
	assert.NewAborting(t).NoError(err)
	return string(data)
}

func (h lifecycleHarness) spawn(t *testing.T, token, kind string, configure ...func(*pb.SpawnRequest)) string {
	t.Helper()
	req := &pb.SpawnRequest{Kind: kind, Cwd: t.TempDir(), Model: "anthropic/sonnet-latest", NoSession: true}
	if kind == "fundi" {
		// BuildRuntime requires rg even for scripted turns. Spawn can return an
		// ID before initialization fails, masking this as "child has exited".
		if _, err := exec.LookPath("rg"); err != nil {
			t.Fatal("lifecycle fundi fixtures require ripgrep (rg) on the isolated runner's PATH")
		}
		req.Model = "anthropic/claude-sonnet-4-5"
		req.ExtraArgs = []string{"--fake-turns", telemetryFakeTurns(t)}
	}
	for _, f := range configure {
		f(req)
	}
	res, err := h.c.Spawn(h.ctx, authorize(token, connect.NewRequest(req)))
	assert.NewAborting(t).NoError(err)
	return res.Msg.GetChildId()
}

// The existing shell fixture records only fake invocations. Unlike the generic
// dump waiter, don't log its environment on failure or require a tool token
// when deliberately testing a configuration without tools.
func (h lifecycleHarness) launch(t *testing.T, id string, previous ...string) claudeDump {
	t.Helper()
	for h.ctx.Err() == nil {
		matches, err := filepath.Glob(filepath.Join(h.dumps, "claude-*.dump"))
		assert.NewAborting(t).NoError(err)
		for _, p := range matches {
			if slices.Contains(previous, p) {
				continue
			}
			dump, ok := parseClaudeDump(t, p)
			if ok && dump.envValue(paths.ChildID) == id && slices.Contains(dump.env, "---STDIN---") {
				return dump
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatalf("no fake Claude launch for %s", id)
	return claudeDump{}
}

func (h lifecycleHarness) block(t *testing.T, id string) recall.MemoryBlock {
	t.Helper()
	b, found, err := recalldb.New(h.pool).MemoryBlock(h.ctx, id)
	ck := assert.NewAborting(t)
	ck.NoError(err)
	ck.True(found, "missing launch artifact for %s", id)
	hash := sha256.Sum256([]byte(b.Body))
	ck.EqDeep(hash[:], b.Digest)
	return b
}

func (h lifecycleHarness) pending(t *testing.T, token string) []*pb.PendingMemory {
	t.Helper()
	p, err := h.c.ListPendingMemories(h.ctx, authorize(token, connect.NewRequest(&pb.ListPendingMemoriesRequest{})))
	assert.NewAborting(t).NoError(err)
	return p.Msg.GetPending()
}

func (h lifecycleHarness) onePending(t *testing.T) *pb.PendingMemory {
	t.Helper()
	rows := h.pending(t, h.token)
	assert.NewAborting(t).Len(rows, 1)
	return rows[0]
}

func approveProof(p *pb.PendingMemory) *pb.ApproveMemoryRequest {
	return &pb.ApproveMemoryRequest{Id: p.GetId(), ExpectReviewGeneration: p.GetReviewGeneration(), ExpectPendingSha256: p.GetPendingSha256(), ExpectLiveSha256: p.GetLiveSha256()}
}

func (h lifecycleHarness) approve(token string, p *pb.PendingMemory) (*connect.Response[pb.ApproveMemoryResponse], error) {
	return h.c.ApproveMemory(h.ctx, authorize(token, connect.NewRequest(approveProof(p))))
}

func (h lifecycleHarness) reject(t *testing.T, p *pb.PendingMemory) {
	t.Helper()
	proof := approveProof(p)
	_, err := h.c.RejectMemory(h.ctx, authorize(h.token, connect.NewRequest(&pb.RejectMemoryRequest{Id: proof.Id, ExpectReviewGeneration: proof.ExpectReviewGeneration, ExpectPendingSha256: proof.ExpectPendingSha256, ExpectLiveSha256: proof.ExpectLiveSha256})))
	assert.NewAborting(t).NoError(err)
}

func memoryReason(t *testing.T, err error, reason string) {
	t.Helper()
	ck := assert.NewAborting(t)
	ck.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "%v", err)
	ck.Eq(reason, rpcreason.Reason(err))
}

func TestMemoryLifecycleAdmission(t *testing.T) {
	ck := assert.NewAborting(t)
	h := newLifecycleHarness(t)
	id := h.spawn(t, h.token, "claude")
	env := h.launch(t, id, "")
	child, boot := env.envValue("RAFIKI_MCP_TOKEN"), env.envValue("ANTHROPIC_AUTH_TOKEN")
	ck.True(child != "" && child != boot, "fake child lacks distinct MCP and boot credentials")
	_, notify, err := usersdb.NewPostgresStore(h.pool).MintToken(h.ctx, h.owner, users.NewToken{Name: "notify-only", Origin: users.OriginService, Capabilities: []string{"notify"}})
	ck.NoError(err)
	_, err = h.c.ListModels(h.ctx, authorize(boot, connect.NewRequest(&pb.ListModelsRequest{})))
	ck.NoError(err)
	putRecallMemory(t, h.c, h.ctx, h.token, lifecyclePath, "note", "human-live-body")
	putRecallMemory(t, h.c, h.ctx, h.other, lifecyclePath, "note", "other-live-body")
	_, err = h.c.PutMemory(h.ctx, authorize(child, connect.NewRequest(&pb.PutMemoryRequest{Path: "user.notes.ordinary", Body: "ordinary child write"})))
	ck.NoError(err)
	controlProposal := "protected-control-" + uniqueSuffix()
	putReq := &pb.PutMemoryRequest{Path: lifecyclePath + ".note", Body: controlProposal}
	delReq := &pb.DeleteMemoryRequest{Path: lifecyclePath + ".note"}
	_, err = h.c.PutMemory(h.ctx, connect.NewRequest(putReq))
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%v", err)
	_, err = h.c.DeleteMemory(h.ctx, connect.NewRequest(delReq))
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%v", err)
	_, err = h.c.MoveMemory(h.ctx, connect.NewRequest(&pb.MoveMemoryRequest{FromPath: lifecyclePath + ".note", ToPath: "user.notes.escaped"}))
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%v", err)
	ck.Len(h.pending(t, h.token), 0)
	checkChildPending := func(wantDelete bool) *pb.PendingMemory {
		p := h.onePending(t)
		ck.Eq(pb.MemoryActorKind_MEMORY_ACTOR_KIND_CHILD_AGENT, p.GetPendingByKind())
		ck.Eq(id, p.GetPendingByChild())
		ck.Eq(wantDelete, p.GetPendingDelete())
		ck.Eq("human-live-body", p.GetLiveBody())
		fresh := h.block(t, h.spawn(t, h.token, "claude"))
		ck.StrContains(fresh.Body, p.GetLiveBody())
		ck.NotStrContains(fresh.Body, controlProposal)
		return p
	}
	put, err := h.c.PutMemory(h.ctx, authorize(child, connect.NewRequest(putReq)))
	ck.NoError(err)
	ck.Eq(pb.MemoryReviewDisposition_MEMORY_REVIEW_DISPOSITION_PENDING, put.Msg.GetReviewDisposition())
	staged := checkChildPending(false)
	ck.Eq(controlProposal, staged.GetPendingBody())
	h.reject(t, staged)
	del, err := h.c.DeleteMemory(h.ctx, authorize(child, connect.NewRequest(delReq)))
	ck.NoError(err)
	ck.Eq(pb.MemoryReviewDisposition_MEMORY_REVIEW_DISPOSITION_PENDING, del.Msg.GetReviewDisposition())
	h.reject(t, checkChildPending(true))

	ordinary, err := h.c.GetMemory(h.ctx, authorize(h.token, connect.NewRequest(&pb.GetMemoryRequest{Path: "user.notes.ordinary"})))
	ck.NoError(err)
	ordinaryID := ordinary.Msg.GetMemory().GetId()
	for _, caller := range []string{"", child} {
		_, err := h.c.MoveMemoryTree(h.ctx, authorize(caller, connect.NewRequest(&pb.MoveMemoryTreeRequest{Source: "user.notes", Destination: "user.moved"})))
		ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%v", err)
		_, err = h.c.DeleteMemoryTree(h.ctx, authorize(caller, connect.NewRequest(&pb.DeleteMemoryTreeRequest{Path: "user.notes", ExpectCount: new(int32(1)), LiftCaps: new(true)})))
		ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%v", err)
		_, err = h.c.DeleteMemories(h.ctx, authorize(caller, connect.NewRequest(&pb.DeleteMemoriesRequest{Ids: []string{ordinaryID}, LiftCaps: new(true)})))
		ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%v", err)
	}
	_, err = h.c.GetMemory(h.ctx, authorize(h.token, connect.NewRequest(&pb.GetMemoryRequest{Path: "user.moved.ordinary"})))
	ck.Eq(connect.CodeNotFound, connect.CodeOf(err), "%v", err)
	// The owner-bound child must succeed lift-free on the same unchanged ID.
	deleted, err := h.c.DeleteMemories(h.ctx, authorize(child, connect.NewRequest(&pb.DeleteMemoriesRequest{Ids: []string{ordinaryID}, LiftCaps: new(false)})))
	ck.NoError(err)
	ck.Eq(int32(1), deleted.Msg.GetDeleted())
	// A user token identifies an agent on MCP, but a human on Control.
	mcpOK(t, mcpConnect(t, h.d.proxyURL, h.token), "memory_put", map[string]any{"path": lifecyclePath + ".note", "body": "top-level proposal"})
	p := h.onePending(t)
	ck.Eq(pb.MemoryActorKind_MEMORY_ACTOR_KIND_TOP_LEVEL_AGENT, p.GetPendingByKind())
	ck.Eq("human-live-body", p.GetLiveBody())
	ck.Len(h.pending(t, h.other), 0)
	for _, tc := range []struct{ name, token string }{{"anonymous-uds", ""}, {"real-child", child}, {"per-boot", boot}, {"notify-only", notify}} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			_, err := h.c.ListPendingMemories(h.ctx, authorize(tc.token, connect.NewRequest(&pb.ListPendingMemoriesRequest{})))
			ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%v", err)
			// This verb's ordinary owner-scoped route admits a child and UDS. The
			// lift flag has its own strict human predicate before the lifecycle port.
			_, err = h.c.DeleteMemories(h.ctx, authorize(tc.token, connect.NewRequest(&pb.DeleteMemoriesRequest{Ids: []string{p.GetId()}, LiftCaps: new(true)})))
			ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%v", err)
			_, err = h.approve(tc.token, p)
			ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%v", err)
		})
	}
	_, err = h.approve(h.other, p)
	memoryReason(t, err, protocol.ErrMemoryStaleReview)
	_, err = h.c.VerifyMemory(h.ctx, authorize(h.token, connect.NewRequest(&pb.VerifyMemoryRequest{Path: lifecyclePath + ".note"})))
	memoryReason(t, err, protocol.ErrMemoryPendingLocked)
	ids := make([]string, 26)
	for i := range ids {
		ids[i] = uuid.NewString()
	}
	_, err = h.c.DeleteMemories(h.ctx, authorize(h.token, connect.NewRequest(&pb.DeleteMemoriesRequest{Ids: ids})))
	memoryReason(t, err, protocol.ErrMemoryLifecycleConflict)
	_, err = h.approve(h.token, p)
	ck.NoError(err)
	_, err = h.approve(h.token, p)
	memoryReason(t, err, protocol.ErrMemoryStaleReview)
}

// Exercise the documented interactive route and the actual documented shell
// validator, using only synthetic bytes and loopback endpoints. The stand-in
// does not run native Claude hooks or generate a native Claude system prompt.
func TestMemoryLifecycleAdmissionRecorderRouting(t *testing.T) {
	lifecycleRecorderRouting(t, false)
}

func TestMemoryLifecycleAdmissionSenderFallbackDenied(t *testing.T) {
	lifecycleRecorderRouting(t, true)
}

func lifecycleRecorderRouting(t *testing.T, fallback bool) {
	t.Helper()
	requireLifecycleScratch(t)
	ck := assert.NewAborting(t)
	upstream := newProxyRecordUpstream(t)
	records := filepath.Join(t.TempDir(), "records")
	rec := startProxyRecordProcess(t, daemonBinary(), newRecorderEnv(t), records, upstream.URL)
	recorderURL := "http://" + rec.host
	doc, err := os.ReadFile(filepath.Join(repoRoot, "docs/guide/deployment.md"))
	ck.NoError(err)
	_, recipe, found := strings.Cut(string(doc), "### Claude request capture release gate")
	ck.True(found)
	_, config, found := strings.Cut(recipe, "\n```toml\n")
	ck.True(found)
	config, _, found = strings.Cut(config, "\n```")
	ck.True(found)
	ck.True(strings.Contains(config, "http://127.0.0.1:<recorder-port>"))
	if fallback {
		// Still valid after an explicit broken registry becomes a startup error.
		config = strings.Replace(config, `base_url = "http://127.0.0.1:<recorder-port>"`, "", 1)
	} else {
		config = strings.ReplaceAll(config, "http://127.0.0.1:<recorder-port>", recorderURL)
	}
	providers := filepath.Join(t.TempDir(), "providers.toml")
	ck.NoError(os.WriteFile(providers, []byte(config), 0600))
	h := bootLifecycleHarness(t, fallback, "RAFIKI_PROVIDERS="+providers, "ANTHROPIC_API_KEY=synthetic-recorder-key")
	_, validator, found := strings.Cut(recipe, "\n```sh\ncheck_memory_capture()")
	ck.True(found, "documented capture check must be executable")
	validator, _, found = strings.Cut(validator, "\n```")
	ck.True(found, "unterminated capture check fence")
	checkCapture := func(wantOK bool) {
		t.Helper()
		cmd := exec.CommandContext(h.ctx, "/bin/sh", "-c", "records=$1\ncheck_memory_capture()"+validator, "capture-check", records)
		out, err := cmd.CombinedOutput()
		if wantOK {
			ck.NoError(err, "%s", out)
			return
		}
		var status *exec.ExitError
		ck.True(errors.As(err, &status), "expected failed capture check: %v", err)
		ck.Eq(1, status.ExitCode())
		ck.StrContains(string(out), "Capture failed:")
	}
	checkCapture(false) // no exchange; /healthz is not recorded as an exchange
	marker := "synthetic-recorder-routing-" + uniqueSuffix()
	fakeBin := t.TempDir()
	ck.NoError(os.WriteFile(filepath.Join(fakeBin, "claude"), fmt.Appendf(nil, `#!/bin/sh
set -eu
[ "$ANTHROPIC_BASE_URL" = %q ]
printf 'Authorization: Bearer %%s\n' "$ANTHROPIC_AUTH_TOKEN" | \
/usr/bin/curl -q --silent --show-error --fail-with-body --max-time 5 --noproxy '*' \
  -H @- \
  -H 'Content-Type: application/json' -H 'anthropic-version: 2023-06-01' \
  --data-binary '{"model":"%s","max_tokens":8,"messages":[{"role":"user","content":"%s"}]}' \
  "$ANTHROPIC_BASE_URL/v1/messages"
`, h.d.proxyURL, proxyRecordModelJSON, marker), 0700))
	run := func(extra ...string) ([]byte, error) {
		t.Helper()
		dir := t.TempDir()
		cmd := cliCmdIn(t, h.d, dir, append([]string{"claude", "--passthrough-auth=off"}, extra...)...)
		profile := filepath.Join(dir, "rafiki", "profiles.toml")
		ck.NoError(os.WriteFile(profile, fmt.Appendf(nil, "[profile.it]\nsocket = %q\nproxy = %q\n", h.d.socketPath, h.d.proxyURL), 0600))
		writeProfileToken(t, dir, h.token)
		// Restrict PATH to the fake: even a failed fixture cannot exec live Claude.
		cmd.Env = append(cmd.Env, "PATH="+fakeBin, "HOME="+t.TempDir(), "ANTHROPIC_BASE_URL="+recorderURL,
			"ANTHROPIC_API_KEY=", "ANTHROPIC_AUTH_TOKEN=", "OPENAI_API_KEY=", "OPENROUTER_API_KEY=", "OTEL_SDK_DISABLED=true")
		cmd.Dir = t.TempDir()
		return cmd.CombinedOutput()
	}
	output, err := run("--url", recorderURL)
	ck.Error(err)
	ck.StrContains(string(output), "returned 404 Not Found from /healthz")
	checkCapture(false)
	if fallback {
		ck.Eq(0, h.witness.count(anthropicConnect))
		output, err = run()
		ck.Error(err)
		ck.StrContains(string(output), "returned error: 502")
		ck.StrContains(string(output), "upstream request failed")
		messagesDenials := h.witness.count(anthropicConnect)
		ck.True(messagesDenials > 0, "Messages sender must hit the deny witness")

		child := h.spawn(t, h.token, "fundi", func(r *pb.SpawnRequest) { r.ExtraArgs = nil })
		stream := openCompactionStream(t, h.d, child)
		_, err = h.c.Send(h.ctx, authorize(h.token, connect.NewRequest(&pb.SendRequest{
			ChildId: child, Mode: pb.SendMode_SEND_MODE_PROMPT,
			Blocks: []*pb.ContentBlock{{Block: &pb.ContentBlock_Text{Text: &pb.TextBlock{Text: "synthetic fundi fallback control"}}}},
		})))
		ck.NoError(err)
		stream.es.waitEvent(t, func(ev *pb.Event) bool { return ev.GetError() != nil }, 15*time.Second)
		ck.True(h.witness.count(anthropicConnect) > messagesDenials, "fundi sender must independently hit the deny witness")
		ck.Eq(0, upstream.count())
		requests, err := filepath.Glob(filepath.Join(records, "*-request.http"))
		ck.NoError(err)
		ck.Len(requests, 0)
		checkCapture(false)
		return
	}
	output, err = run() // profile daemon healthz, then daemon -> recorder -> fake upstream
	ck.NoError(err, "%s", output)
	ck.StrContains(string(output), proxyRecordJSONBody)
	ck.Eq(1, upstream.count())
	ck.StrContains(string(upstream.requests()[0].body), marker)
	ck.NoError(rec.stop(t))
	checkCapture(true)
	requests, err := filepath.Glob(filepath.Join(records, "*-request.http"))
	ck.NoError(err)
	ck.Len(requests, 1)
	raw, err := os.ReadFile(requests[0])
	ck.NoError(err)
	ck.StrContains(string(raw), marker)
	response := strings.TrimSuffix(requests[0], "-request.http") + "-response.http"
	ck.NoError(os.Truncate(response, 0))
	checkCapture(false)
	ck.NoError(os.Remove(response))
	checkCapture(false)
}

// Unlike the ordinary admission checks, this case deliberately fails when the
// lifecycle port is not mounted. A named-human lift must commit via that port.
func TestMemoryLifecycleAdmissionMountedBulk(t *testing.T) {
	h := newLifecycleHarness(t)
	ck := assert.NewAborting(t)
	putRecallMemory(t, h.c, h.ctx, h.token, "user.notes", "lift", "ordinary named lift positive")
	row, err := h.c.GetMemory(h.ctx, authorize(h.token, connect.NewRequest(&pb.GetMemoryRequest{Path: "user.notes.lift"})))
	ck.NoError(err)
	id := row.Msg.GetMemory().GetId()
	_, err = h.c.DeleteMemories(h.ctx, connect.NewRequest(&pb.DeleteMemoriesRequest{Ids: []string{id}, LiftCaps: new(false)}))
	var ce *connect.Error
	ck.True(errors.As(err, &ce), "the mounted adapter must refuse ownerless bulk delete: %v", err)
	ck.Eq(connect.CodeInvalidArgument, ce.Code())
	ck.Eq(recall.ErrNoOwner.Error(), ce.Message())
	_, err = h.c.DeleteMemories(h.ctx, connect.NewRequest(&pb.DeleteMemoriesRequest{Ids: []string{id}, LiftCaps: new(true)}))
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err), "%v", err)
	deleted, err := h.c.DeleteMemories(h.ctx, authorize(h.token, connect.NewRequest(&pb.DeleteMemoriesRequest{Ids: []string{id}, LiftCaps: new(true)})))
	ck.NoError(err)
	ck.Eq(int32(1), deleted.Msg.GetDeleted())
	batch := deleted.Msg.GetBatchId()
	ck.NotEq("", batch)
	trash, err := h.c.ListMemoryTrash(h.ctx, authorize(h.token, connect.NewRequest(&pb.ListMemoryTrashRequest{BatchId: &batch})))
	ck.NoError(err)
	ck.Len(trash.Msg.GetEntries(), 1)
	ck.Eq(id, trash.Msg.GetEntries()[0].GetId())
}

func TestMemoryLifecycleAdmissionHumanProtectedMoveDelete(t *testing.T) {
	h := newLifecycleHarness(t)
	ck := assert.NewAborting(t)
	const source, dest = "source", "destination"
	marker := "human-control-move-" + uniqueSuffix()
	putRecallMemory(t, h.c, h.ctx, h.token, lifecyclePath, source, marker)
	moved, err := h.c.MoveMemory(h.ctx, authorize(h.token, connect.NewRequest(&pb.MoveMemoryRequest{FromPath: lifecyclePath + "." + source, ToPath: lifecyclePath + "." + dest})))
	ck.NoError(err)
	ck.Eq(pb.MemoryReviewDisposition_MEMORY_REVIEW_DISPOSITION_UNSPECIFIED, moved.Msg.GetReviewDisposition())
	ck.Eq(marker, moved.Msg.GetMemory().GetBody())
	get := func(name string) (*connect.Response[pb.GetMemoryResponse], error) {
		return h.c.GetMemory(h.ctx, authorize(h.token, connect.NewRequest(&pb.GetMemoryRequest{Path: lifecyclePath + "." + name})))
	}
	_, err = get(source)
	ck.Eq(connect.CodeNotFound, connect.CodeOf(err))
	live, err := get(dest)
	ck.NoError(err)
	ck.Eq(marker, live.Msg.GetMemory().GetBody())
	ck.Len(h.pending(t, h.token), 0)
	ck.StrContains(h.block(t, h.spawn(t, h.token, "claude")).Body, marker)
	deleted, err := h.c.DeleteMemory(h.ctx, authorize(h.token, connect.NewRequest(&pb.DeleteMemoryRequest{Path: lifecyclePath + "." + dest})))
	ck.NoError(err)
	ck.Eq(pb.MemoryReviewDisposition_MEMORY_REVIEW_DISPOSITION_UNSPECIFIED, deleted.Msg.GetReviewDisposition())
	_, err = get(dest)
	ck.Eq(connect.CodeNotFound, connect.CodeOf(err))
	ck.Len(h.pending(t, h.token), 0)
	ck.NotStrContains(h.block(t, h.spawn(t, h.token, "claude")).Body, marker)
}

func TestMemoryLifecycleFreshResume(t *testing.T) {
	for _, disabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("kill-switch=%t", disabled), func(t *testing.T) {
			ck := assert.NewAborting(t)
			switchValue := "0"
			if disabled {
				switchValue = "1"
			}
			providers, systems := lifecycleFundiProvider(t)
			h := newLifecycleHarness(t, "RAFIKI_DISABLE_MEMORY_AUTOLOAD="+switchValue, "RAFIKI_PROVIDERS="+providers)
			beforeText, approved, project, foreign := "initial-"+uniqueSuffix(), "approved-"+uniqueSuffix(), "project-"+uniqueSuffix(), "foreign-"+uniqueSuffix()
			putRecallMemory(t, h.c, h.ctx, h.token, "user.notes", "ordinary", "background hook\nnot instruction text")
			putRecallMemory(t, h.c, h.ctx, h.token, lifecyclePath, "note", beforeText)
			putRecallMemory(t, h.c, h.ctx, h.token, "projects.demo.auto-load", "note", project)
			putRecallMemory(t, h.c, h.ctx, h.other, lifecyclePath, "note", foreign)
			cwd := t.TempDir()
			for _, args := range [][]string{{"init", "-q"}, {"config", "rafiki.project", "demo"}} {
				git := exec.CommandContext(h.ctx, "git", args...)
				git.Dir = cwd
				out, err := git.CombinedOutput()
				ck.NoError(err, "%s", out)
			}
			spawn := func(token, kind string) string {
				return h.spawn(t, token, kind, func(r *pb.SpawnRequest) { r.Cwd = cwd })
			}
			proposer := spawn(h.token, "claude")
			childToken := h.launch(t, proposer, "").envValue("RAFIKI_MCP_TOKEN")
			ck.NotEq("", childToken)
			child := mcpConnect(t, h.d.proxyURL, childToken)
			put := func(name, body string) {
				mcpOK(t, child, "memory_put", map[string]any{"path": lifecyclePath + "." + name, "body": body})
			}
			put("note", approved)
			p := h.onePending(t)
			ck.Eq(pb.MemoryActorKind_MEMORY_ACTOR_KIND_CHILD_AGENT, p.GetPendingByKind())
			ck.Eq(proposer, p.GetPendingByChild())
			snapshot := spawn(h.token, "claude")
			first := h.launch(t, snapshot, "")
			old := h.block(t, snapshot)
			ck.True(old.Eligible)
			ck.Eq(h.owner, old.OwnerUserID)
			ck.StrContains(old.Body, "background hook")
			ck.NotStrContains(old.Body, approved)
			ck.NotStrContains(old.Body, foreign)
			if disabled {
				ck.NotStrContains(old.Body, beforeText)
				ck.NotStrContains(old.Body, project)
			} else {
				ck.StrContains(old.Body, beforeText)
				ck.StrContains(old.Body, project)
			}
			fundiSource := h.spawn(t, h.token, "fundi", func(req *pb.SpawnRequest) {
				req.Cwd = cwd
				req.ExtraArgs = []string{"--fake-turns", memoryGetTurns(t)}
			})
			fundiBefore := h.block(t, fundiSource)
			ck.True(fundiBefore.Eligible)
			ck.NotStrContains(fundiBefore.Body, approved)
			_, err := h.c.Send(h.ctx, authorize(h.token, connect.NewRequest(&pb.SendRequest{ChildId: fundiSource, Mode: pb.SendMode_SEND_MODE_PROMPT, Blocks: []*pb.ContentBlock{{Block: &pb.ContentBlock_Text{Text: &pb.TextBlock{Text: "run scripted memory tool"}}}}})))
			ck.NoError(err)
			h.waitFundiMemoryTool(t, fundiSource, "background hook")

			_, err = h.approve(h.token, p)
			ck.NoError(err)
			check := func(id string) recall.MemoryBlock {
				b := h.block(t, id)
				ck.True(b.Eligible)
				ck.NotStrContains(b.Body, beforeText)
				ck.NotStrContains(b.Body, foreign)
				if disabled {
					ck.NotStrContains(b.Body, approved)
				} else {
					ck.StrContains(b.Body, approved)
				}
				return b
			}
			claude := spawn(h.token, "claude")
			fresh := check(claude)
			prompt := func(dump claudeDump) string { return lifecyclePrompt(t, dump) }
			ck.StrContains(prompt(h.launch(t, claude, "")), fresh.Body)
			sendRequest := func(child string) string {
				t.Helper()
				marker := "memory-lifecycle-request-" + child + "-" + uniqueSuffix()
				_, err := h.c.Send(h.ctx, authorize(h.token, connect.NewRequest(&pb.SendRequest{ChildId: child, Mode: pb.SendMode_SEND_MODE_PROMPT, Blocks: []*pb.ContentBlock{{Block: &pb.ContentBlock_Text{Text: &pb.TextBlock{Text: marker}}}}})))
				ck.NoError(err)
				return marker
			}
			freshFundi := h.spawn(t, h.token, "fundi", func(req *pb.SpawnRequest) {
				req.Cwd = cwd
				req.ExtraArgs = nil // exercise the HTTP sender instead of --fake-turns
			})
			check(freshFundi)
			fork := h.spawn(t, h.token, "fundi", func(req *pb.SpawnRequest) {
				req.Cwd = cwd
				req.ForkFrom = &pb.SpawnRequest_ForkFrom{ChildId: fundiSource}
				req.ExtraArgs = nil
			})
			ck.NotEq(fundiSource, fork)
			check(fork)
			wantRequests := map[string]bool{sendRequest(freshFundi): true, sendRequest(fork): true}
			deadline := time.NewTimer(8 * time.Second)
			defer deadline.Stop()
			for len(wantRequests) > 0 {
				select {
				case seen := <-systems:
					ck.True(wantRequests[seen.marker], "unexpected or duplicate fundi request marker %q", seen.marker)
					delete(wantRequests, seen.marker)
					ck.NotStrContains(seen.system, beforeText)
					ck.NotStrContains(seen.system, foreign)
					ck.StrContains(seen.system, "background hook")
					if disabled {
						ck.NotStrContains(seen.system, approved)
					} else {
						ck.Eq(1, strings.Count(seen.system, approved))
					}
				case <-deadline.C:
					t.Fatalf("missing loopback fundi requests for %v", wantRequests)
				}
			}
			ck.EqDeep(fundiBefore, h.block(t, fundiSource))
			other := h.block(t, spawn(h.other, "claude"))
			ck.NotStrContains(other.Body, approved)
			if !disabled {
				ck.StrContains(other.Body, foreign)
			}
			ownerless := h.block(t, spawn("", "claude"))
			ck.False(ownerless.Eligible)
			ck.Eq("", ownerless.Body)
			ck.StrContains(prompt(first), old.Body)
			_, err = h.c.Kill(h.ctx, authorize(h.token, connect.NewRequest(&pb.KillRequest{ChildId: snapshot})))
			ck.NoError(err)
			dir := t.TempDir()
			cmd := cliCmdIn(t, h.d, dir, "resume", snapshot)
			writeProfileToken(t, dir, h.token)
			out, err := cmd.CombinedOutput()
			ck.NoError(err, "%s", out)
			ck.StrContains(string(out), snapshot)
			resumed := prompt(h.launch(t, snapshot, first.path))
			ck.StrContains(resumed, old.Body)
			ck.NotStrContains(resumed, approved)
			ck.EqDeep(old, h.block(t, snapshot))
			mcpOK(t, child, "memory_delete", map[string]any{"path": lifecyclePath + ".note"})
			del := h.onePending(t)
			ck.True(del.GetPendingDelete())
			ck.Eq(approved, del.GetLiveBody())
			check(spawn(h.token, "claude"))
			_, err = h.approve(h.token, del)
			ck.NoError(err)
			_, err = h.c.GetMemory(h.ctx, authorize(h.token, connect.NewRequest(&pb.GetMemoryRequest{Path: lifecyclePath + ".note"})))
			ck.Eq(connect.CodeNotFound, connect.CodeOf(err))
			ck.NotStrContains(h.block(t, spawn(h.token, "claude")).Body, approved)
			put("placeholder", "unpublished proposal")
			h.reject(t, h.onePending(t))
			ck.Len(h.pending(t, h.token), 0)
			putRecallMemory(t, h.c, h.ctx, h.token, lifecyclePath, "placeholder", "human replacement")
		})
	}
}

// Observe only the system field in memory; no recording, real endpoint or key.
type lifecycleFundiRequest struct{ marker, system string }

func lifecycleFundiProvider(t *testing.T) (string, <-chan lifecycleFundiRequest) {
	t.Helper()
	systems := make(chan lifecycleFundiRequest, 8)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/messages" {
			http.NotFound(w, r)
			return
		}
		var request struct {
			System   json.RawMessage
			Stream   bool
			Messages []struct{ Content []struct{ Text string } }
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&request); err != nil {
			http.Error(w, "invalid synthetic request", http.StatusBadRequest)
			return
		}
		marker := ""
		if len(request.Messages) != 0 {
			for _, block := range request.Messages[len(request.Messages)-1].Content {
				if strings.HasPrefix(block.Text, "memory-lifecycle-request-") {
					marker = block.Text
				}
			}
		}
		select {
		case systems <- lifecycleFundiRequest{marker: marker, system: string(request.System)}:
		default:
			http.Error(w, "too many synthetic requests", http.StatusTooManyRequests)
			return
		}
		reply := &compactionSeat{}
		if request.Stream {
			reply.replySSE(w, "synthetic answer", 10)
		} else {
			reply.replyJSON(w, "synthetic answer", 10)
		}
	}))
	t.Cleanup(server.Close)
	return lifecycleRegistry(t, server.URL), systems
}

// Reconfigure the real daemon, not a frozen preset or an injected actor.
func TestMemoryLifecycleFreshResumeAfterRestart(t *testing.T) {
	for _, loseTools := range []bool{false, true} {
		name := "enable-kill-switch"
		if loseTools {
			name = "lose-and-recover-memory-tools"
		}
		t.Run(name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			h := newLifecycleHarness(t)
			marker := "restart-approved-" + uniqueSuffix()
			mcpOK(t, mcpConnect(t, h.d.proxyURL, h.token), "memory_put", map[string]any{"path": lifecyclePath + ".note", "body": marker})
			_, err := h.approve(h.token, h.onePending(t))
			ck.NoError(err)
			child := h.spawn(t, h.token, "claude", func(r *pb.SpawnRequest) { r.AppendSystemPrompt = "restart operator appendix" })
			first := h.launch(t, child)
			artifact := h.block(t, child)
			ck.StrContains(artifact.Body, marker)
			initialPrompt := lifecyclePrompt(t, first)
			ck.StrContains(initialPrompt, artifact.Body)
			kill := func() {
				t.Helper()
				_, err := h.c.Kill(h.ctx, authorize(h.token, connect.NewRequest(&pb.KillRequest{ChildId: child})))
				ck.NoError(err)
			}
			resume := func(previous ...string) (claudeDump, string) {
				t.Helper()
				dir := t.TempDir()
				cmd := cliCmdIn(t, h.d, dir, "resume", child)
				writeProfileToken(t, dir, h.token)
				output, err := cmd.CombinedOutput()
				ck.NoError(err, "%s", output)
				ck.StrContains(string(output), child)
				launch := h.launch(t, child, previous...)
				ck.EqDeep(artifact, h.block(t, child))
				return launch, string(output)
			}
			kill()
			if !loseTools {
				h.restart(t, "RAFIKI_DISABLE_MEMORY_AUTOLOAD=1")
				resumed, _ := resume(first.path)
				ck.Eq(initialPrompt, lifecyclePrompt(t, resumed))
				fresh := h.spawn(t, h.token, "claude")
				ck.True(h.block(t, fresh).Eligible)
				ck.NotStrContains(h.block(t, fresh).Body, marker)
				ck.NotStrContains(lifecyclePrompt(t, h.launch(t, fresh)), marker)
				return
			}
			h.restart(t, "RAFIKI_PROXY_KINDS=none")
			omitted, output := resume(first.path)
			ck.StrContains(output, "memory tools are not available")
			ck.NotStrContains(strings.Join(omitted.argv, "\n"), "--mcp-config=")
			ck.StrContains(lifecyclePrompt(t, omitted), "restart operator appendix")
			ck.NotStrContains(lifecyclePrompt(t, omitted), marker)
			kill()
			h.restart(t)
			recovered, output := resume(first.path, omitted.path)
			ck.NotStrContains(output, "memory block omitted")
			ck.Eq(initialPrompt, lifecyclePrompt(t, recovered))
		})
	}
}

func TestMemoryLifecyclePreview(t *testing.T) {
	ck := assert.NewAborting(t)
	h := newLifecycleHarness(t)
	live, proposed := "lively-"+uniqueSuffix(), "proposed-"+uniqueSuffix()
	putRecallMemory(t, h.c, h.ctx, h.token, lifecyclePath, "note", live)
	sess := mcpConnect(t, h.d.proxyURL, h.token)
	stage := func() {
		mcpOK(t, sess, "memory_put", map[string]any{"path": lifecyclePath + ".note", "body": proposed})
	}
	ctx, cancel := context.WithTimeout(h.ctx, 35*time.Second)
	defer cancel()
	watcher := h.spawn(t, h.token, "claude")
	childToken := h.launch(t, watcher).envValue("RAFIKI_MCP_TOKEN")
	ck.NotEq("", childToken)
	mcpOK(t, mcpConnect(t, h.d.proxyURL, childToken), "memory_watch", map[string]any{"prefix": lifecyclePath})
	subscribe := func(token string) *connect.ServerStreamForClient[pb.TreeChange] {
		t.Helper()
		stream, err := h.c.WatchTree(ctx, authorize(token, connect.NewRequest(&pb.WatchTreeRequest{Prefix: lifecyclePath})))
		ck.NoError(err)
		ck.Eq("1", stream.ResponseHeader().Get(protocol.WatchTreeReadyHeader), "subscription must be active before writes")
		return stream
	}
	humanStream, childStream := subscribe(h.token), subscribe(childToken)
	defer humanStream.Close()
	defer childStream.Close()
	// A proposal that is made, replaced or decided is announced on the owner's
	// stream alone, with the path and no text. The child stream never sees one.
	proposal := func(name string) {
		t.Helper()
		ck.True(humanStream.Receive(), "stream ended: %v", humanStream.Err())
		ck.Eq(recall.OpProposal, humanStream.Msg().GetOp())
		ck.Eq(name, recall.Leaf(humanStream.Msg().GetPath()))
		ck.Eq("", humanStream.Msg().GetFirstLine())
	}
	next := func(name, line string) {
		t.Helper()
		for _, stream := range []*connect.ServerStreamForClient[pb.TreeChange]{humanStream, childStream} {
			ck.True(stream.Receive(), "stream ended: %v", stream.Err())
			ck.Eq(name, recall.Leaf(stream.Msg().GetPath()))
			ck.Eq(line, stream.Msg().GetFirstLine())
		}
	}
	var err error
	render := func(pending bool, profile *pb.MemoryPreviewProfile) *pb.RenderMemoryResponse {
		r, err := h.c.RenderMemory(h.ctx, authorize(h.token, connect.NewRequest(&pb.RenderMemoryRequest{IncludePending: pending, PreviewProfile: profile})))
		ck.NoError(err)
		return r.Msg
	}
	byID := func(p *pb.PendingMemory) string {
		r, err := h.c.RecallContext(h.ctx, authorize(h.token, connect.NewRequest(&pb.RecallContextRequest{Id: "m:" + p.GetId()})))
		ck.NoError(err)
		return r.Msg.GetText()
	}
	search := func(n int) {
		result, err := h.c.Recall(h.ctx, authorize(h.token, connect.NewRequest(&pb.RecallRequest{Query: proposed, Sources: []string{"memory"}, Under: lifecyclePath})))
		ck.NoError(err)
		ck.Len(result.Msg.GetHits(), n)
	}
	stage()
	proposal("note")
	first := h.onePending(t)
	ck.StrContains(byID(first), live)
	ck.NotStrContains(byID(first), proposed)
	search(0)
	preview := render(true, nil)
	ck.StrContains(preview.GetText(), proposed)
	ck.Len(preview.GetPending(), 1)
	ck.NotStrContains(render(false, nil).GetText(), proposed)
	ck.True(proto.Equal(first, h.onePending(t)), "preview rewrote review proof")
	empty := &pb.MemoryPreviewProfile{Kind: pb.MemoryPreviewKind_MEMORY_PREVIEW_KIND_CHILD, ToolSubset: &pb.MemoryPreviewToolSubset{}}
	ck.Eq("", render(false, empty).GetText())
	notools := "without-memory-tools"
	_, err = h.c.PutPreset(h.ctx, authorize(h.token, connect.NewRequest(&pb.PutPresetRequest{Preset: &pb.PresetRow{Name: notools, Tools: &pb.StringList{}}})))
	ck.NoError(err)
	emptyBlock := h.block(t, h.spawn(t, h.token, "fundi", func(r *pb.SpawnRequest) { r.Preset = notools }))
	ck.False(emptyBlock.Eligible)
	ck.Eq("", emptyBlock.Body)
	ck.NotStrContains(h.block(t, h.spawn(t, h.token, "claude")).Body, proposed)
	h.reject(t, first)
	proposal("note")
	ck.Len(h.pending(t, h.token), 0)
	search(0)
	ck.StrContains(byID(first), live)
	ck.NotStrContains(byID(first), proposed)
	// Pending deletion keeps the live id and decides a proposal at that path.
	mcpOK(t, sess, "memory_delete", map[string]any{"path": lifecyclePath + ".note"})
	proposal("note")
	del := h.onePending(t)
	ck.True(del.GetPendingDelete())
	ck.Eq(first.GetId(), del.GetId())
	ck.StrContains(byID(del), live)
	search(0)
	h.reject(t, del)
	proposal("note")
	stage()
	proposal("note")
	second := h.onePending(t)
	ck.True(second.GetReviewGeneration() > first.GetReviewGeneration())
	_, err = h.approve(h.token, first)
	memoryReason(t, err, protocol.ErrMemoryStaleReview)
	ck.StrContains(byID(second), live)
	ck.NotStrContains(byID(second), proposed)
	search(0)
	idx := recalldb.New(h.pool)
	const model = "fake-lifecycle-vector"
	embeds := func(want string) []recall.EmbedItem {
		items, err := idx.PendingEmbeds(h.ctx, model, 8)
		ck.NoError(err)
		ck.Len(items, 1)
		ck.StrContains(items[0].Text, want)
		return items
	}
	// Delay the install of this fake result across the committed approval.
	old := embeds(live)
	ck.NotStrContains(old[0].Text, proposed)
	// A committed marker must be the first live event on both mounted streams
	// AND reach the separately registered child inbox. Query the persisted rows
	// before approving the note so there is no coalescing with a legitimate note
	// event.
	putRecallMemory(t, h.c, h.ctx, h.token, lifecyclePath, "watch-barrier", "watch ready")
	next("watch-barrier", "watch ready")
	inboxKeys := func(want string) []string {
		t.Helper()
		for ctx.Err() == nil {
			rows, err := h.pool.Query(ctx, `SELECT coalesce_key FROM conversations.agent_inbox WHERE child_id=$1 AND source='memory' ORDER BY accepted_at,id`, watcher)
			ck.NoError(err)
			var keys []string
			for rows.Next() {
				var key string
				ck.NoError(rows.Scan(&key))
				keys = append(keys, key)
			}
			ck.NoError(rows.Err())
			rows.Close()
			if slices.Contains(keys, want) {
				return keys
			}
			time.Sleep(25 * time.Millisecond)
		}
		t.Fatalf("no child inbox memory event for %s", want)
		return nil
	}
	barrierKey := lifecyclePath + ".watch-barrier"
	ck.EqDeep([]string{barrierKey}, inboxKeys(barrierKey))
	ack, err := h.approve(h.token, second)
	ck.NoError(err)
	ck.Eq(proposed, ack.Msg.GetMemory().GetBody())
	next("note", proposed)
	proposal("note")
	noteKey := lifecyclePath + ".note"
	ck.EqDeep([]string{barrierKey, noteKey}, inboxKeys(noteKey))
	ck.StrContains(byID(second), proposed)
	search(1)
	vec := [][]float32{{1, 0, 0}}
	ck.NoError(idx.SetEmbeddings(h.ctx, model, old, vec))
	var installed string
	embedding := func() string {
		ck.NoError(h.pool.QueryRow(h.ctx, "SELECT coalesce(embedding_model,'') FROM conversations.memory WHERE id=$1", second.GetId()).Scan(&installed))
		return installed
	}
	ck.Eq("", embedding())
	items, err := idx.PendingEmbeds(h.ctx, model, 8)
	ck.NoError(err)
	for _, item := range items {
		if item.ID == second.GetId() {
			ck.StrContains(item.Text, proposed)
			ck.NoError(idx.SetEmbeddings(h.ctx, model, []recall.EmbedItem{item}, vec))
		}
	}
	ck.Eq(model, embedding())
	// Approving a delete publishes the tombstone; staging it must retain
	// both live text and the installed vector until the review commits.
	mcpOK(t, sess, "memory_delete", map[string]any{"path": lifecyclePath + ".note"})
	proposal("note")
	approvedDelete := h.onePending(t)
	ck.True(approvedDelete.GetPendingDelete())
	ck.StrContains(byID(approvedDelete), proposed)
	ck.Eq(model, embedding())
	search(1)
	putRecallMemory(t, h.c, h.ctx, h.token, lifecyclePath, "before-delete", "deletion barrier")
	next("before-delete", "deletion barrier")
	deleteBarrierKey := lifecyclePath + ".before-delete"
	ck.EqDeep([]string{barrierKey, noteKey, deleteBarrierKey}, inboxKeys(deleteBarrierKey))
	_, err = h.approve(h.token, approvedDelete)
	ck.NoError(err)
	next("note", "")
	for _, stream := range []*connect.ServerStreamForClient[pb.TreeChange]{humanStream, childStream} {
		ck.Eq("delete", stream.Msg().GetOp())
	}
	proposal("note")
	search(0)
	gone, err := h.c.RecallContext(h.ctx, authorize(h.token, connect.NewRequest(&pb.RecallContextRequest{Id: "m:" + second.GetId()})))
	if err != nil {
		ck.Eq(connect.CodeNotFound, connect.CodeOf(err), "%v", err)
	} else {
		ck.NotStrContains(gone.Msg.GetText(), proposed)
	}
}

func TestMemoryLifecycleAdmissionMixedWriter(t *testing.T) {
	ck := assert.NewAborting(t)
	h := newLifecycleHarness(t, "RAFIKI_DISABLE_MEMORY_AUTOLOAD=1")
	const live, proposal, overwritten = "guarded synthetic text", "pending synthetic text", "preguard synthetic text"
	putRecallMemory(t, h.c, h.ctx, h.token, lifecyclePath, "note", live)
	mcpOK(t, mcpConnect(t, h.d.proxyURL, h.token), "memory_put", map[string]any{"path": lifecyclePath + ".note", "body": proposal})
	p := h.onePending(t)
	_, err := h.c.PutMemory(h.ctx, authorize(h.token, connect.NewRequest(&pb.PutMemoryRequest{Path: lifecyclePath + ".note", Body: overwritten})))
	memoryReason(t, err, protocol.ErrMemoryPendingLocked)
	before, err := h.c.RenderMemory(h.ctx, authorize(h.token, connect.NewRequest(&pb.RenderMemoryRequest{})))
	ck.NoError(err)
	ck.NotStrContains(before.Msg.GetText(), live)
	_, err = h.c.RenderMemory(h.ctx, authorize(h.token, connect.NewRequest(&pb.RenderMemoryRequest{IncludePending: true})))
	ck.Eq(connect.CodeUnavailable, connect.CodeOf(err))
	// Pre-guard pkg/recalldb/store.go (fa75c98a): memoryUpsert with
	// memoryInsert, memoryConflict and memoryChanged expanded. Execute only
	// these SQL statements, not an old daemon. Rendering stays disabled.
	const changed = `(m.body, m.meta, m.valid_until) IS DISTINCT FROM (excluded.body, excluded.meta, excluded.valid_until)`
	tag, err := h.pool.Exec(h.ctx, `INSERT INTO conversations.memory AS m
 (owner_user_id, path, body, meta, valid_until, verified_at, version,
  updated_by_child_id, updated_by_conversation_id)
 VALUES ($1::uuid, $2::ltree, $3, $4::jsonb, $5, now(), $6, nullif($7, ''), nullif($8, '')::uuid)
 ON CONFLICT (owner_user_id, path) WHERE deleted_at IS NULL DO UPDATE SET
 body = excluded.body, meta = excluded.meta, valid_until = excluded.valid_until,
 version = CASE WHEN `+changed+` THEN m.version + 1 ELSE m.version END,
 updated_at = CASE WHEN `+changed+` THEN now() ELSE m.updated_at END,
 verified_at = excluded.verified_at,
 updated_by_child_id = CASE WHEN `+changed+` THEN excluded.updated_by_child_id ELSE m.updated_by_child_id END,
 updated_by_conversation_id = CASE WHEN `+changed+` THEN excluded.updated_by_conversation_id ELSE m.updated_by_conversation_id END,
 embedding = CASE WHEN m.body IS DISTINCT FROM excluded.body THEN NULL ELSE m.embedding END,
 embedding_model = CASE WHEN m.body IS DISTINCT FROM excluded.body THEN NULL ELSE m.embedding_model END`,
		h.owner, lifecyclePath+".note", overwritten, "{}", nil, 1, "", "")
	ck.NoError(err)
	ck.Eq(int64(1), tag.RowsAffected())
	now := h.onePending(t)
	ck.Eq(overwritten, now.GetLiveBody())
	ck.Eq(proposal, now.GetPendingBody())
	_, err = h.approve(h.token, p)
	memoryReason(t, err, protocol.ErrMemoryStaleReview)
	// The same old store's verify and delete mutations (memoryKey expanded;
	// omit verify's RETURNING projection, which does not affect the write).
	const oldKey = `owner_user_id = $1::uuid AND path = $2::ltree AND deleted_at IS NULL`
	_, err = h.c.VerifyMemory(h.ctx, authorize(h.token, connect.NewRequest(&pb.VerifyMemoryRequest{Path: lifecyclePath + ".note"})))
	memoryReason(t, err, protocol.ErrMemoryPendingLocked)
	var priorVerify time.Time
	ck.NoError(h.pool.QueryRow(h.ctx, `SELECT verified_at FROM conversations.memory WHERE `+oldKey, h.owner, lifecyclePath+".note").Scan(&priorVerify))
	tag, err = h.pool.Exec(h.ctx, `UPDATE conversations.memory SET verified_at = now() WHERE `+oldKey, h.owner, lifecyclePath+".note")
	ck.NoError(err)
	ck.Eq(int64(1), tag.RowsAffected())
	var newVerify time.Time
	ck.NoError(h.pool.QueryRow(h.ctx, `SELECT verified_at FROM conversations.memory WHERE `+oldKey, h.owner, lifecyclePath+".note").Scan(&newVerify))
	ck.True(newVerify.After(priorVerify))
	_, err = h.pool.Exec(h.ctx, `UPDATE conversations.memory SET deleted_at = now() WHERE `+oldKey, h.owner, lifecyclePath+".note")
	// This old delete hits the new CHECK; the upsert and verify did not.
	var pgErr *pgconn.PgError
	ck.True(errors.As(err, &pgErr), "old delete should hit the pending metadata check: %v", err)
	ck.Eq("memory_pending_metadata", pgErr.ConstraintName)
	ck.True(proto.Equal(now, h.onePending(t)), "legacy verify/delete changed the pending receipt")
	_, err = h.approve(h.token, p)
	memoryReason(t, err, protocol.ErrMemoryStaleReview)
	after := h.block(t, h.spawn(t, h.token, "claude"))
	ck.True(after.Eligible)
	ck.NotStrContains(after.Body, overwritten)
	ck.NotStrContains(after.Body, proposal)
}

// These acceptance cases require the integrated lifecycle adapter. Unavailable
// is an outright failure, not a skip or an allowed result.
func TestMemoryLifecycleTaskRename(t *testing.T) {
	t.Run("rename-preserves-handles-and-resolutions", func(t *testing.T) {
		h := newLifecycleHarness(t)
		ck := assert.NewAborting(t)
		const from, to = "projects.before", "projects.after"
		added, err := h.c.AddTasks(h.ctx, authorize(h.token, connect.NewRequest(&pb.AddTasksRequest{Ledger: from, Items: []*pb.NewTaskItem{{Name: "plan", Content: "Make a decision"}}})))
		ck.NoError(err)
		ck.Len(added.Msg.GetTasks(), 1)
		original := added.Msg.GetTasks()[0]
		const decision = "committed task decision"
		mcpOK(t, mcpConnect(t, h.d.proxyURL, h.token), "task_update", map[string]any{"ledger": from, "changes": []map[string]any{{"handle": original.GetHandle(), "status": "completed", "resolution": decision}}})
		get := func(path string) (*connect.Response[pb.GetMemoryResponse], error) {
			return h.c.GetMemory(h.ctx, authorize(h.token, connect.NewRequest(&pb.GetMemoryRequest{Path: path + ".tasks." + original.GetHandle() + ".resolution"})))
		}
		old, err := get(from)
		ck.NoError(err)
		ck.Eq(decision, old.Msg.GetMemory().GetBody())
		const model = "fake-rename-vector"
		idx := recalldb.New(h.pool)
		oldItems, err := idx.PendingEmbeds(h.ctx, model, 2)
		ck.NoError(err)
		ck.Len(oldItems, 1)
		ck.Eq(old.Msg.GetMemory().GetId(), oldItems[0].ID)
		vec := [][]float32{{1, 0, 0}}
		ck.NoError(idx.SetEmbeddings(h.ctx, model, oldItems, vec))
		embeddingIs := func(want bool) {
			var vectorPresent bool
			var actual string
			ck.NoError(h.pool.QueryRow(h.ctx, `SELECT embedding IS NOT NULL, coalesce(embedding_model,'') FROM conversations.memory WHERE id=$1`, oldItems[0].ID).Scan(&vectorPresent, &actual))
			ck.Eq(want, vectorPresent)
			if want {
				ck.Eq(model, actual)
			} else {
				ck.Eq("", actual)
			}
		}
		embeddingIs(true)
		moved, err := h.c.MoveMemoryTree(h.ctx, authorize(h.token, connect.NewRequest(&pb.MoveMemoryTreeRequest{Source: from, Destination: to})))
		ck.NoError(err)
		ck.Eq(int64(1), moved.Msg.GetMovedMemories())
		ck.Eq(int64(1), moved.Msg.GetMovedTasks())
		ck.NotEq("", moved.Msg.GetBatchId())
		_, err = get(from)
		ck.Eq(connect.CodeNotFound, connect.CodeOf(err))
		after, err := get(to)
		ck.NoError(err)
		ck.Eq(old.Msg.GetMemory().GetId(), after.Msg.GetMemory().GetId())
		ck.Eq(decision, after.Msg.GetMemory().GetBody())
		embeddingIs(false)
		ck.NoError(idx.SetEmbeddings(h.ctx, model, oldItems, vec))
		embeddingIs(false)
		newItems, err := idx.PendingEmbeds(h.ctx, model, 2)
		ck.NoError(err)
		ck.Len(newItems, 1)
		ck.Eq(oldItems[0].ID, newItems[0].ID)
		ck.NotEq(oldItems[0].Text, newItems[0].Text)
		ck.NoError(idx.SetEmbeddings(h.ctx, model, newItems, vec))
		embeddingIs(true)
		list := func(scope string) []*pb.TaskRow {
			tasks, err := h.c.ListTasks(h.ctx, authorize(h.token, connect.NewRequest(&pb.ListTasksRequest{Ledger: scope})))
			ck.NoError(err)
			return tasks.Msg.GetTasks()
		}
		ck.Len(list(from), 0)
		tasks := list(to)
		ck.Len(tasks, 1)
		ck.Eq(original.GetHandle(), tasks[0].GetHandle())
		ck.Eq("completed", tasks[0].GetStatus())
	})
	t.Run("named-lift-and-restore", func(t *testing.T) {
		h := newLifecycleHarness(t)
		ck := assert.NewAborting(t)
		const path = "projects.cleanup.notes"
		for i := range 26 {
			putRecallMemory(t, h.c, h.ctx, h.token, path, fmt.Sprintf("row-%d", i), fmt.Sprintf("scratch note %d", i))
		}
		deleteTree := func(lift bool) (*connect.Response[pb.DeleteMemoryTreeResponse], error) {
			return h.c.DeleteMemoryTree(h.ctx, authorize(h.token, connect.NewRequest(&pb.DeleteMemoryTreeRequest{Path: path, ExpectCount: new(int32(26)), LiftCaps: &lift})))
		}
		_, err := deleteTree(false)
		memoryReason(t, err, protocol.ErrMemoryLifecycleConflict)
		result, err := deleteTree(true)
		ck.NoError(err)
		ck.Eq(int32(26), result.Msg.GetDeleted())
		ck.NotEq("", result.Msg.GetBatchId())
		batch := result.Msg.GetBatchId()
		trash, err := h.c.ListMemoryTrash(h.ctx, authorize(h.token, connect.NewRequest(&pb.ListMemoryTrashRequest{BatchId: &batch})))
		ck.NoError(err)
		ck.Len(trash.Msg.GetEntries(), 26)
		foreign, err := h.c.ListMemoryTrash(h.ctx, authorize(h.other, connect.NewRequest(&pb.ListMemoryTrashRequest{BatchId: &batch})))
		ck.NoError(err)
		ck.Len(foreign.Msg.GetEntries(), 0)
		restore := func(token, batch string) (*connect.Response[pb.RestoreMemoryResponse], error) {
			return h.c.RestoreMemory(h.ctx, authorize(token, connect.NewRequest(&pb.RestoreMemoryRequest{Target: &pb.RestoreMemoryRequest_BatchId{BatchId: batch}})))
		}
		_, err = restore(h.other, batch)
		ck.Error(err)
		ck.NotEq(connect.CodeUnavailable, connect.CodeOf(err), "%v", err)
		_, unknown := restore(h.other, uuid.NewString())
		ck.Error(unknown)
		ck.Eq(connect.CodeOf(unknown), connect.CodeOf(err))
		ck.Eq(rpcreason.Reason(unknown), rpcreason.Reason(err))
		restored, err := restore(h.token, batch)
		ck.NoError(err)
		ck.Eq(int64(26), restored.Msg.GetRestored())
		for i := range 26 {
			row, err := h.c.GetMemory(h.ctx, authorize(h.token, connect.NewRequest(&pb.GetMemoryRequest{Path: path + "." + fmt.Sprintf("row-%d", i)})))
			ck.NoError(err)
			ck.Eq(fmt.Sprintf("scratch note %d", i), row.Msg.GetMemory().GetBody())
		}
	})
}

func TestMemoryLifecycleTaskRenameRestoreAsConsumed(t *testing.T) {
	h := newLifecycleHarness(t)
	ck := assert.NewAborting(t)
	const srcPath, dstPath = "projects.cleanup.notes", "projects.recovered.notes"
	const srcName, dstName, controlName = "old-name", "new-name", "same-key"
	marker := "restore-as-" + uniqueSuffix()
	get := func(path, name string) (*connect.Response[pb.GetMemoryResponse], error) {
		t.Helper()
		return h.c.GetMemory(h.ctx, authorize(h.token, connect.NewRequest(&pb.GetMemoryRequest{Path: path + "." + name})))
	}
	putRecallMemory(t, h.c, h.ctx, h.token, srcPath, srcName, marker)
	putRecallMemory(t, h.c, h.ctx, h.token, srcPath, controlName, "same-key body")
	source, err := get(srcPath, srcName)
	ck.NoError(err)
	srcID := source.Msg.GetMemory().GetId()
	control, err := get(srcPath, controlName)
	ck.NoError(err)
	controlID := control.Msg.GetMemory().GetId()
	ck.NotEq("", srcID)
	ck.NotEq("", controlID)
	ck.NotEq(srcID, controlID)
	deleted, err := h.c.DeleteMemoryTree(h.ctx, authorize(h.token, connect.NewRequest(&pb.DeleteMemoryTreeRequest{Path: srcPath, ExpectCount: new(int32(2))})))
	ck.NoError(err)
	ck.Eq(int32(2), deleted.Msg.GetDeleted())
	batch := deleted.Msg.GetBatchId()
	ck.NotEq("", batch)
	checkTrash := func(want ...string) {
		t.Helper()
		for _, filter := range []*string{nil, &batch} {
			rows, err := h.c.ListMemoryTrash(h.ctx, authorize(h.token, connect.NewRequest(&pb.ListMemoryTrashRequest{BatchId: filter})))
			ck.NoError(err)
			ck.Eq("", rows.Msg.GetNextPageToken())
			ck.Len(rows.Msg.GetEntries(), len(want))
			got := make([]string, 0, len(want))
			for _, entry := range rows.Msg.GetEntries() {
				ck.Eq(batch, entry.GetBatchId())
				got = append(got, entry.GetId())
			}
			for _, id := range want {
				ck.True(slices.Contains(got, id), "actionable trash missing %s", id)
			}
		}
	}
	checkTrash(srcID, controlID)
	restore := func(req *pb.RestoreMemoryRequest) (*connect.Response[pb.RestoreMemoryResponse], error) {
		t.Helper()
		return h.c.RestoreMemory(h.ctx, authorize(h.token, connect.NewRequest(req)))
	}
	as := &pb.RestoreMemoryRequest{Target: &pb.RestoreMemoryRequest_BatchId{BatchId: batch}, SelectedIds: []string{srcID}, RestoreAsPath: new(dstPath + "." + dstName)}
	restored, err := restore(as)
	ck.NoError(err)
	ck.Eq(int64(1), restored.Msg.GetRestored())
	live, err := get(dstPath, dstName)
	ck.NoError(err)
	ck.Eq(marker, live.Msg.GetMemory().GetBody())
	dstID := live.Msg.GetMemory().GetId()
	ck.NotEq("", dstID)
	ck.NotEq(srcID, dstID)
	_, err = get(srcPath, srcName)
	ck.Eq(connect.CodeNotFound, connect.CodeOf(err), "%v", err)
	// The source is consumed, not erased. Its still-actionable sibling is
	// a positive control for both trash views.
	checkTrash(controlID)
	var linkedID, oldBody, oldBatch string
	var tombstone bool
	ck.NoError(h.pool.QueryRow(h.ctx, `SELECT restored_to_memory_id::text, body, delete_batch_id::text, deleted_at IS NOT NULL FROM conversations.memory WHERE id=$1`, srcID).Scan(&linkedID, &oldBody, &oldBatch, &tombstone))
	ck.Eq(dstID, linkedID)
	ck.Eq(marker, oldBody)
	ck.Eq(batch, oldBatch)
	ck.True(tombstone)
	_, err = restore(as)
	ck.Eq(connect.CodeNotFound, connect.CodeOf(err), "%v", err)
	_, err = restore(&pb.RestoreMemoryRequest{Target: &pb.RestoreMemoryRequest_Id{Id: srcID}})
	ck.Eq(connect.CodeNotFound, connect.CodeOf(err), "%v", err)
	restored, err = restore(&pb.RestoreMemoryRequest{Target: &pb.RestoreMemoryRequest_BatchId{BatchId: batch}})
	ck.NoError(err)
	ck.Eq(int64(1), restored.Msg.GetRestored())
	same, err := get(srcPath, controlName)
	ck.NoError(err)
	ck.Eq(controlID, same.Msg.GetMemory().GetId())
	ck.Eq("same-key body", same.Msg.GetMemory().GetBody())
	checkTrash()
	// Even without a live destination the original can never restore again.
	_, err = h.c.DeleteMemory(h.ctx, authorize(h.token, connect.NewRequest(&pb.DeleteMemoryRequest{Path: dstPath + "." + dstName})))
	ck.NoError(err)
	_, err = restore(as)
	ck.Eq(connect.CodeNotFound, connect.CodeOf(err), "%v", err)
	_, err = restore(&pb.RestoreMemoryRequest{Target: &pb.RestoreMemoryRequest_Id{Id: srcID}})
	ck.Eq(connect.CodeNotFound, connect.CodeOf(err), "%v", err)
	_, err = get(srcPath, srcName)
	ck.Eq(connect.CodeNotFound, connect.CodeOf(err), "%v", err)
	_, err = get(dstPath, dstName)
	ck.Eq(connect.CodeNotFound, connect.CodeOf(err), "%v", err)
}

type lifecycleDownMigration struct {
	version int
	file    string
}

// Use the up files as the source of truth, like store.Migrate. Starting with
// down files would silently omit the newest migration if its inverse is absent.
func lifecycleDownMigrations(dir fs.FS, target int) ([]lifecycleDownMigration, error) {
	entries, err := fs.ReadDir(dir, ".")
	if err != nil {
		return nil, err
	}
	files := make(map[string]fs.DirEntry, len(entries))
	for _, entry := range entries {
		files[entry.Name()] = entry
	}
	var chain []lifecycleDownMigration
	for _, entry := range entries {
		stem, up := strings.CutSuffix(entry.Name(), ".up.sql")
		if !up {
			continue
		}
		prefix, name, ok := strings.Cut(stem, "_")
		version, err := strconv.Atoi(prefix)
		if !entry.Type().IsRegular() || !ok || name == "" || err != nil {
			return nil, fmt.Errorf("invalid up migration %q", entry.Name())
		}
		chain = append(chain, lifecycleDownMigration{version, stem + ".down.sql"})
	}
	slices.SortFunc(chain, func(a, b lifecycleDownMigration) int { return cmp.Compare(a.version, b.version) })
	for i, m := range chain {
		if m.version != i+1 {
			return nil, fmt.Errorf("migration chain not contiguous: got version %d, want %d", m.version, i+1)
		}
	}
	if len(chain) <= target {
		return nil, fmt.Errorf("no migrations above rewind target %d", target)
	}
	tail := chain[target:]
	for _, m := range tail {
		if entry := files[m.file]; entry == nil || !entry.Type().IsRegular() {
			return nil, fmt.Errorf("missing regular down migration %q", m.file)
		}
	}
	slices.Reverse(tail)
	return tail, nil
}

func TestLifecycleDownMigrations(t *testing.T) {
	t.Run("numeric descending order from up chain", func(t *testing.T) {
		ck := assert.NewAborting(t)
		files := fstest.MapFS{
			"0001_base.up.sql": {}, "0002_old.up.sql": {},
			"3_recent.up.sql": {}, "3_recent.down.sql": {},
			"0004_new.up.sql": {}, "0004_new.down.sql": {},
			"0005_orphan.down.sql": {}, "README.md": {},
		}
		got, err := lifecycleDownMigrations(files, 2)
		ck.NoError(err)
		ck.Len(got, 2)
		ck.Eq(lifecycleDownMigration{4, "0004_new.down.sql"}, got[0])
		ck.Eq(lifecycleDownMigration{3, "3_recent.down.sql"}, got[1])
	})
	for _, tc := range []struct {
		name, extra, want string
	}{
		{"missing inverse for head", "0003_new.up.sql", `missing regular down migration "0003_new.down.sql"`},
		{"gap", "0004_new.up.sql", "got version 4, want 3"},
		{"duplicate", "0002_duplicate.up.sql", "got version 2, want 3"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			files := fstest.MapFS{"0001_base.up.sql": {}, "0002_recent.up.sql": {}, "0002_recent.down.sql": {}, tc.extra: {}}
			_, err := lifecycleDownMigrations(files, 1)
			ck := assert.NewAborting(t)
			ck.True(err != nil, "invalid migration chain was accepted")
			ck.StrContains(err.Error(), tc.want)
		})
	}
}

func TestMemoryLifecycleAdmissionPreflight(t *testing.T) {
	ck := assert.NewAborting(t)
	ctx := t.Context()
	const legacyVersion = 83
	migrationFiles := os.DirFS(filepath.Join(repoRoot, "pkg/store/migrations"))
	downMigrations, err := lifecycleDownMigrations(migrationFiles, legacyVersion)
	ck.NoError(err)
	pool := lifecycleScratch(t)
	ck.NoError(store.Migrate(ctx, pool))
	owner, _ := createRecallUser(t, pool, "legacy-fixtures", false)
	// Execute the operator-facing SELECT itself, not a second copy.
	doc, err := os.ReadFile(filepath.Join(repoRoot, "docs/guide/deployment.md"))
	ck.NoError(err)
	preflight, _, found := strings.Cut(string(doc), "### Claude request capture release gate")
	ck.True(found, "missing release gate heading")
	sql := strings.Split(preflight, "\n```sql\n")
	ck.True(len(sql) > 1, "missing documented preflight SQL fence")
	query, _, found := strings.Cut(sql[len(sql)-1], "\n```")
	ck.True(found, "unterminated documented preflight SQL fence")
	type migrationState struct {
		max                                    int
		v84, v85, pendingColumn, assigneeIndex bool
	}
	checkState := func(db interface {
		QueryRow(context.Context, string, ...any) pgx.Row
	}, want migrationState) error {
		var got migrationState
		err := db.QueryRow(ctx, `SELECT max(version),
    EXISTS(SELECT 1 FROM public.rafiki_schema_migrations WHERE version=84),
    EXISTS(SELECT 1 FROM public.rafiki_schema_migrations WHERE version=85),
    EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='conversations' AND table_name='memory' AND column_name='pending_body'),
    to_regclass('conversations.tasks_unfinished_assignee_idx') IS NOT NULL
  FROM public.rafiki_schema_migrations`).Scan(&got.max, &got.v84, &got.v85, &got.pendingColumn, &got.assigneeIndex)
		if err != nil {
			return err
		}
		if got != want {
			return fmt.Errorf("migration state (max, versions 84/85, pending column, task index): got %+v, want %+v", got, want)
		}
		return nil
	}
	assertState := func(t *testing.T, want migrationState) {
		t.Helper()
		assert.NewAborting(t).NoError(checkState(pool, want))
	}
	legacy := migrationState{max: legacyVersion}
	current := migrationState{max: downMigrations[0].version, v84: true, v85: true, pendingColumn: true, assigneeIndex: true}
	// Recreate the contiguous legacy schema in reverse migration order, with
	// no daemon/renderers ever started. Only this scratch fixture rewrites
	// migration bookkeeping; a down file alone does not update it.
	applyDown := func(t *testing.T, tx pgx.Tx, keepVersion int) {
		t.Helper()
		ck := assert.NewAborting(t)
		for _, m := range downMigrations {
			down, err := fs.ReadFile(migrationFiles, m.file)
			ck.NoError(err, m.file)
			_, err = tx.Exec(ctx, string(down))
			ck.NoError(err, m.file)
			if m.version == keepVersion {
				continue
			}
			tag, err := tx.Exec(ctx, `DELETE FROM public.rafiki_schema_migrations WHERE version=$1`, m.version)
			ck.NoError(err, m.file)
			ck.Eq(int64(1), tag.RowsAffected(), m.file)
		}
	}
	rewind := func(t *testing.T) {
		t.Helper()
		ck := assert.NewAborting(t)
		tx, err := pool.Begin(ctx)
		ck.NoError(err)
		defer func() { _ = tx.Rollback(ctx) }()
		applyDown(t, tx, 0)
		ck.NoError(checkState(tx, legacy))
		ck.NoError(tx.Commit(ctx))
	}
	assertState(t, current)
	t.Run("rejects leftover migration version", func(t *testing.T) {
		ck := assert.NewAborting(t)
		tx, err := pool.Begin(ctx)
		ck.NoError(err)
		defer func() { _ = tx.Rollback(ctx) }()
		applyDown(t, tx, current.max)
		// With 84/85 and their schema objects gone, only the max-version
		// check can detect the leftover bookkeeping row.
		ck.NoError(checkState(tx, migrationState{max: current.max}))
		err = checkState(tx, legacy)
		ck.True(err != nil, "legacy state accepted with migration %d still recorded", current.max)
	})
	rewind(t)
	for _, tc := range []struct {
		path, name          string
		tombstone, expiring bool
	}{
		{"user.auto-load", "note", false, false},
		{"user.auto-load.deep", "note", true, true},
		{"projects.demo.auto-load", "note", true, false},
		{"projects.demo.auto-load.deep", "note", false, true},
		{"projects.demo", "identity", true, false},
		{"projects.demo.notes", "identity", false, false},
		{"projects.demo", "Identity", false, false},
		{"projects.demo.auto-loader", "note", false, true},
		{"projects.auto-load", "note", true, false},
		{"user.notes.auto-load", "note", false, false},
	} {
		t.Run(tc.path+"/"+tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			assertState(t, legacy)
			id := uuid.NewString()
			_, err := pool.Exec(ctx, `INSERT INTO conversations.memory(id,owner_user_id,path,name,body,deleted_at,valid_until)
       VALUES($1,$2,$3::ltree,$4,'legacy synthetic body',CASE WHEN $5 THEN now() END,CASE WHEN $6 THEN now()+interval '1 day' END)`, id, owner, tc.path, tc.name, tc.tombstone, tc.expiring)
			ck.NoError(err)
			t.Cleanup(func() {
				_, err := pool.Exec(ctx, `DELETE FROM conversations.memory WHERE id=$1`, id)
				if err != nil {
					t.Error(err)
				}
			})
			class := recall.ClassifyKey(tc.path + "." + tc.name)
			var expiring, instructions, anchors int64
			ck.NoError(pool.QueryRow(ctx, query).Scan(&expiring, &instructions, &anchors))
			wantCount := func(match bool) int64 {
				if match {
					return 1
				}
				return 0
			}
			ck.Eq(wantCount(class == recall.KeyInstruction && tc.expiring), expiring)
			ck.Eq(wantCount(class == recall.KeyInstruction), instructions)
			ck.Eq(wantCount(class == recall.KeyAnchor), anchors)
			err = store.Migrate(ctx, pool)
			if class == recall.KeyOrdinary {
				ck.NoError(err)
				assertState(t, current)
				rewind(t)
				return
			}
			var pgErr *pgconn.PgError
			ck.True(errors.As(err, &pgErr), "migration must refuse protected fixture: %v", err)
			switch {
			case class == recall.KeyInstruction && tc.expiring:
				ck.Eq("memory_instruction_no_expiry", pgErr.ConstraintName)
				ck.StrContains(pgErr.Message, "1 incompatible legacy instruction row(s)")
			case class == recall.KeyInstruction:
				ck.StrContains(pgErr.Message, "1 legacy instruction row(s) and 0 legacy identity anchor row(s)")
			default:
				ck.StrContains(pgErr.Message, "0 legacy instruction row(s) and 1 legacy identity anchor row(s)")
			}
			assertState(t, legacy)
			var intact bool
			ck.NoError(pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM conversations.memory
       WHERE id=$1 AND body='legacy synthetic body' AND (deleted_at IS NOT NULL)=$2 AND (valid_until IS NOT NULL)=$3)`, id, tc.tombstone, tc.expiring).Scan(&intact))
			ck.True(intact)
		})
	}
	ck.NoError(store.Migrate(ctx, pool))
	assertState(t, current)
}

func TestMemoryLifecycleAdmissionTaskResolutionClass(t *testing.T) {
	ck := assert.NewAborting(t)
	h := newLifecycleHarness(t)
	const ledger = "projects"
	added, err := h.c.AddTasks(h.ctx, authorize(h.token, connect.NewRequest(&pb.AddTasksRequest{Ledger: ledger, Items: []*pb.NewTaskItem{{Name: "auto-load", Content: "Numeric handle, not a path label"}}})))
	ck.NoError(err)
	ck.Len(added.Msg.GetTasks(), 1)
	task := added.Msg.GetTasks()[0]
	// The dangerous key would be projects.tasks.auto-load.resolution. The
	// caller can name a task auto-load but cannot choose its path handle.
	ck.Eq("1", task.GetHandle())
	path := ledger + ".tasks." + task.GetHandle()
	ck.Eq(recall.KeyOrdinary, recall.ClassifyKey(path+".resolution"))
	sess := mcpConnect(t, h.d.proxyURL, h.token)
	update := func(handle string) map[string]any {
		return map[string]any{"ledger": ledger, "changes": []map[string]any{{"handle": handle, "status": "completed", "resolution": "synthetic ordinary resolution"}}}
	}
	mcpOK(t, sess, "task_update", update("auto-load"))
	mem, err := h.c.GetMemory(h.ctx, authorize(h.token, connect.NewRequest(&pb.GetMemoryRequest{Path: path + ".resolution"})))
	ck.NoError(err)
	ck.Eq("synthetic ordinary resolution", mem.Msg.GetMemory().GetBody())
	ck.Len(h.pending(t, h.token), 0)
	_, err = h.c.GetMemory(h.ctx, authorize(h.token, connect.NewRequest(&pb.GetMemoryRequest{Path: "projects.tasks.auto-load.resolution"})))
	ck.Eq(connect.CodeNotFound, connect.CodeOf(err))
	_, err = h.c.AddTasks(h.ctx, authorize(h.token, connect.NewRequest(&pb.AddTasksRequest{Ledger: "projects.demo.auto-load", Items: []*pb.NewTaskItem{{Content: "refused protected ledger"}}})))
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "%v", err)
}

func memoryGetTurns(t *testing.T) string {
	t.Helper()
	const tool = `{"id":"tool","type":"message","role":"assistant","model":"claude-x","stop_reason":"tool_use","content":[{"type":"tool_use","id":"memory-tool","name":"memory_get","input":{"path":"user.notes.ordinary"}}],"usage":{"input_tokens":10,"output_tokens":4}}`
	const done = `{"id":"done","type":"message","role":"assistant","model":"claude-x","stop_reason":"end_turn","content":[{"type":"text","text":"fundi memory done"}],"usage":{"input_tokens":10,"output_tokens":4}}`
	path := filepath.Join(t.TempDir(), "memory-turns.ndjson")
	assert.NewAborting(t).NoError(os.WriteFile(path, []byte(tool+"\n"+done+"\n"), 0600))
	return path
}

func (h lifecycleHarness) waitFundiMemoryTool(t *testing.T, id, body string) {
	t.Helper()
	ck := assert.NewAborting(t)
	deadline := time.Now().Add(15 * time.Second)
	for h.ctx.Err() == nil && time.Now().Before(deadline) {
		history, err := h.c.GetHistory(h.ctx, authorize(h.token, connect.NewRequest(&pb.GetHistoryRequest{ChildId: id})))
		ck.NoError(err)
		var toolSeen, done bool
		for _, ev := range history.Msg.GetEvents() {
			for _, block := range ev.GetUserMessage().GetContent() {
				if res := block.GetToolResult(); res != nil && res.GetToolUseId() == "memory-tool" {
					for _, out := range res.GetContent() {
						toolSeen = toolSeen || strings.Contains(out.GetText().GetText(), body)
					}
				}
			}
			if ev.GetAssistantMessage() != nil && strings.Contains(eventText(ev), "fundi memory done") {
				done = true
			}
		}
		if done {
			ck.True(toolSeen, "missing real memory tool result")
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatalf("scripted fundi memory tool turn did not finish for %s", id)
}

// Uses the Wave 2 CLI's advanced preview flags; run on the integrated head.
func TestMemoryLifecyclePreviewHook(t *testing.T) {
	ck := assert.NewAborting(t)
	h := newLifecycleHarness(t)
	putRecallMemory(t, h.c, h.ctx, h.token, lifecyclePath, "note", "approved hook marker")
	mcpOK(t, mcpConnect(t, h.d.proxyURL, h.token), "memory_put", map[string]any{"path": lifecyclePath + ".note", "body": "unapproved hook marker"})
	before := h.onePending(t)
	dir := t.TempDir()
	run := func(args ...string) ([]byte, error) {
		cmd := cliCmdIn(t, h.d, dir, append([]string{"memory", "render"}, args...)...)
		writeProfileToken(t, dir, h.token)
		return cmd.Output()
	}
	preview, err := run("--include-pending")
	ck.NoError(err)
	ck.StrContains(string(preview), before.GetPendingBody())
	live, err := run("--format", "prompt")
	ck.NoError(err)
	ck.StrContains(string(live), before.GetLiveBody())
	ck.NotStrContains(string(live), before.GetPendingBody())
	stdout, err := run("--format", "prompt", "--include-pending")
	var exit *exec.ExitError
	ck.True(errors.As(err, &exit), "expected CLI refusal")
	ck.NotStrContains(string(exit.Stderr), "unknown flag")
	ck.StrContains(string(exit.Stderr), "--include-pending")
	ck.Eq("", string(stdout))
	ck.True(proto.Equal(before, h.onePending(t)), "CLI preview changed the stored proof")
}

func TestMemoryLifecycleFreshResumeClaudeWithoutMemoryTools(t *testing.T) {
	ck := assert.NewAborting(t)
	h := newLifecycleHarness(t, "RAFIKI_PROXY_KINDS=none")
	const marker = "instructions must not reach a toolless launch"
	putRecallMemory(t, h.c, h.ctx, h.token, lifecyclePath, "note", marker)
	id := h.spawn(t, h.token, "claude", func(r *pb.SpawnRequest) { r.AppendSystemPrompt = "operator appendix remains" })
	block := h.block(t, id)
	ck.Eq(h.owner, block.OwnerUserID)
	ck.False(block.Eligible)
	ck.Eq("", block.Body)
	launch := h.launch(t, id, "")
	ck.False(strings.Contains(strings.Join(launch.argv, "\n"), "--mcp-config="), "no mounted Claude memory tools expected")
	prompt, err := os.ReadFile(argvValue(launch.argv, "--append-system-prompt-file"))
	ck.NoError(err)
	ck.StrContains(string(prompt), "operator appendix remains")
	ck.NotStrContains(string(prompt), marker)
	ck.NotStrContains(string(prompt), "# Memory")
}
