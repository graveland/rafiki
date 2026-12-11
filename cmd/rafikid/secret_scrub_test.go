// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/execpool"
	executorpb "go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/executorpb/executorpbconnect"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/secrets"

	"github.com/multigres/testkit/assert"
)

// scrubSecret is a value long enough to be worth hiding (pkg/secrets/scrub
// ignores anything shorter than 8 bytes).
const scrubSecret = "s3cr3t-value-123"

// fakeScrubSource is one registered secrets.ScrubSource whose values and error
// a test sets directly.
type fakeScrubSource struct {
	mu     sync.Mutex
	values []secrets.ScrubValue
	// onlyOwner, when set, makes the source answer for that owner alone.
	onlyOwner string
	err       error
	calls     int
}

func (f *fakeScrubSource) ScrubValues(_ context.Context, owner string) ([]secrets.ScrubValue, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.onlyOwner != "" && f.onlyOwner != owner {
		return nil, f.err
	}
	return f.values, f.err
}

func (f *fakeScrubSource) set(values ...secrets.ScrubValue) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.values = values
}

func (f *fakeScrubSource) fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

func (f *fakeScrubSource) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// fakeSecretManager is the Connect surface the invalidation wrapper wraps: it
// records the writes and changes nothing, so the wrapper's behaviour is what
// the test observes.
type fakeSecretManager struct {
	putValues int
}

func (m *fakeSecretManager) Put(context.Context, string, secrets.Definition) (connectapi.SecretDefinitionRow, error) {
	return connectapi.SecretDefinitionRow{}, nil
}

func (m *fakeSecretManager) Delete(context.Context, string, string) error { return nil }

func (m *fakeSecretManager) List(context.Context, string) ([]connectapi.SecretDefinitionRow, error) {
	return nil, nil
}

func (m *fakeSecretManager) PutValue(context.Context, string, string, string, []byte) (int64, error) {
	m.putValues++
	return 1, nil
}

// newScrubTestController is the smallest Controller the scrub cache needs: the
// child store (owner lookup) and a nil base context, which controlContext
// turns into Background.
func newScrubTestController() *Controller {
	return &Controller{st: childstore.New()}
}

func scrubValue() secrets.ScrubValue {
	return secrets.ScrubValue{Name: "github", Field: "token", Value: []byte(scrubSecret)}
}

// The invalidation rule, end to end: a value written through the Connect
// manager is hidden by the NEXT scrub call, with no TTL wait and no restart.
func TestSecretScrubRebuildsAfterAWrite(t *testing.T) {
	c := newScrubTestController()
	src := &fakeScrubSource{onlyOwner: "u1"}
	c.secrets.scrubSources = []secrets.ScrubSource{src}
	ck := assert.NewAborting(t)

	ck.Eq("x "+scrubSecret+" y", c.scrubOwner("u1")("x "+scrubSecret+" y"),
		"nothing to hide before any value is stored")
	ck.Eq(1, src.count(), "the empty set is cached, not rebuilt per call")

	src.set(scrubValue())
	mgr := scrubInvalidatingSecrets{next: &fakeSecretManager{}, invalidate: c.invalidateOwnerScrubber}
	if _, err := mgr.PutValue(t.Context(), "u1", "github", "token", []byte(scrubSecret)); err != nil {
		t.Fatalf("PutValue: %v", err)
	}

	ck.Eq("x [secret:github.token] y", c.scrubOwner("u1")("x "+scrubSecret+" y"),
		"a value write invalidates the owner's cached scrubber")
	ck.Eq("x "+scrubSecret+" y", c.scrubOwner("u2")("x "+scrubSecret+" y"),
		"another owner's scrubber is untouched")
}

// blockingScrubSource captures its values, announces that the read happened and
// waits for the test to release it, so a write can be interleaved between a
// build's read and its install deterministically.
type blockingScrubSource struct {
	mu      sync.Mutex
	values  []secrets.ScrubValue
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingScrubSource) ScrubValues(context.Context, string) ([]secrets.ScrubValue, error) {
	b.mu.Lock()
	got := b.values
	b.mu.Unlock()
	b.once.Do(func() { close(b.started) })
	<-b.release
	return got, nil
}

func (b *blockingScrubSource) set(values ...secrets.ScrubValue) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.values = values
}

// A write that commits while the owner's FIRST build is running must not be
// lost. There is no entry for invalidateOwnerScrubber to mark stale, so the
// invalidation moves the owner's generation; the build that started before the
// write is discarded instead of cached for the full TTL, and the next call
// rebuilds from the value the write stored.
func TestSecretScrubFirstBuildDiscardsAConcurrentWrite(t *testing.T) {
	c := newScrubTestController()
	src := &blockingScrubSource{started: make(chan struct{}), release: make(chan struct{})}
	c.secrets.scrubSources = []secrets.ScrubSource{src}
	ck := assert.NewAborting(t)

	done := make(chan struct{})
	go func() {
		c.scrubberForOwner("u1")
		close(done)
	}()
	<-src.started // the build has read the (empty) set and is about to install

	// The write commits and invalidates before any entry exists for this owner.
	src.set(scrubValue())
	c.invalidateOwnerScrubber("u1")
	close(src.release) // the build now returns the snapshot it started with
	<-done

	ck.Eq("x [secret:github.token] y", c.scrubOwner("u1")("x "+scrubSecret+" y"),
		"a write during the first build is not lost to a stale cached scrubber")
}

// A source that returns values WITH an error still contributes them: one
// undecryptable row must not switch scrubbing off for the whole owner. The error
// is logged, and the entry is stamped for the SHORT TTL so a later good build
// replaces it quickly.
func TestSecretScrubBuildsFromPartialValues(t *testing.T) {
	c := newScrubTestController()
	src := &fakeScrubSource{
		values: []secrets.ScrubValue{scrubValue()},
		err:    errors.New("1 sealed value(s) could not be decrypted"),
	}
	c.secrets.scrubSources = []secrets.ScrubSource{src}
	var logged bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	ck := assert.NewAborting(t)

	ck.Eq("x [secret:github.token] y", c.scrubOwner("u1")("x "+scrubSecret+" y"),
		"a source error must not discard the values it did return")
	ck.True(strings.Contains(logged.String(), "u1"), "the error log names the owner: %s", logged.String())
	ck.True(strings.Contains(logged.String(), "incomplete"), "the log says the set is incomplete: %s", logged.String())

	c.secrets.scrubMu.Lock()
	entry, ok := c.secrets.scrubbers["u1"]
	c.secrets.scrubMu.Unlock()
	ck.True(ok, "the partial build is cached, not rebuilt per call")
	remaining := time.Until(entry.builtAt.Add(secretScrubTTL))
	ck.True(remaining > 0 && remaining <= secretScrubDegradedTTL+time.Second,
		"a degraded entry expires after the short TTL (%v), got %v", secretScrubDegradedTTL, remaining)

	// A later good build replaces it: simulate the short TTL elapsing, then let
	// the source answer cleanly with one more value.
	src.set(scrubValue(), secrets.ScrubValue{Name: "staging", Field: "password", Value: []byte("other-secret-456")})
	src.fail(nil)
	c.secrets.scrubMu.Lock()
	entry.builtAt = entry.builtAt.Add(-secretScrubDegradedTTL)
	c.secrets.scrubbers["u1"] = entry
	c.secrets.scrubMu.Unlock()

	ck.Eq("x [secret:staging.password] y", c.scrubOwner("u1")("x other-secret-456 y"),
		"the next good build replaces the degraded one")
}

// A source that returns NOTHING with its error must keep the previous scrubber
// (never fail open) and log the owner; an owner with no previous scrubber gets
// identity, because there is nothing left to answer with.
func TestSecretScrubKeepsThePreviousScrubberOnSourceError(t *testing.T) {
	c := newScrubTestController()
	src := &fakeScrubSource{values: []secrets.ScrubValue{scrubValue()}}
	c.secrets.scrubSources = []secrets.ScrubSource{src}
	ck := assert.NewAborting(t)
	ck.Eq("x [secret:github.token] y", c.scrubOwner("u1")("x "+scrubSecret+" y"), "built from the source")

	var logged bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	// Every row fails: no values come back at all.
	src.set()
	src.fail(errors.New("sealed value cannot be decrypted"))
	c.invalidateOwnerScrubber("u1")
	ck.Eq("x [secret:github.token] y", c.scrubOwner("u1")("x "+scrubSecret+" y"),
		"a rebuild that read nothing keeps the previous scrubber")
	ck.True(strings.Contains(logged.String(), "u1"), "the error log names the owner: %s", logged.String())

	ck.Eq("x "+scrubSecret+" y", c.scrubOwner("u2")("x "+scrubSecret+" y"),
		"an owner with no previous scrubber gets identity, never a panic")
}

// A degraded build is cached for the short TTL, so a source that stays broken is
// logged once per retry window rather than once per tool result.
func TestSecretScrubStampsAFailedRebuild(t *testing.T) {
	c := newScrubTestController()
	src := &fakeScrubSource{values: []secrets.ScrubValue{scrubValue()}}
	c.secrets.scrubSources = []secrets.ScrubSource{src}
	ck := assert.NewAborting(t)
	ck.Eq("x [secret:github.token] y", c.scrubOwner("u1")("x "+scrubSecret+" y"), "built")

	src.fail(errors.New("database is down"))
	c.invalidateOwnerScrubber("u1")
	before := src.count()
	for range 3 {
		c.scrubOwner("u1")("x " + scrubSecret + " y")
	}
	ck.Eq(before+1, src.count(), "one rebuild attempt per retry window while the source fails")
}

// The TTL is the backstop for a write made by another daemon, which cannot
// reach this process's memory.
func TestSecretScrubExpiresAStaleEntry(t *testing.T) {
	c := newScrubTestController()
	src := &fakeScrubSource{}
	c.secrets.scrubSources = []secrets.ScrubSource{src}
	ck := assert.NewAborting(t)
	ck.Eq("x "+scrubSecret+" y", c.scrubOwner("u1")("x "+scrubSecret+" y"), "nothing to hide yet")

	src.set(scrubValue())
	c.secrets.scrubMu.Lock()
	entry := c.secrets.scrubbers["u1"]
	entry.builtAt = time.Now().Add(-secretScrubTTL - time.Second)
	c.secrets.scrubbers["u1"] = entry
	c.secrets.scrubMu.Unlock()

	ck.Eq("x [secret:github.token] y", c.scrubOwner("u1")("x "+scrubSecret+" y"),
		"an entry older than the TTL is rebuilt")
}

// A job exit's command reaches the owner's inbox row, so it is scrubbed with
// the owner's set on the way in.
func TestJobExitScrub(t *testing.T) {
	c, clk, delivered, _ := jobEventFixture(t)
	ck := assert.NewAborting(t)
	ck.NoError(c.st.Update("c_coord", func(s *childstore.Session) { s.OwnerUserID = "u_owner1" }))
	c.secrets.scrubSources = []secrets.ScrubSource{&fakeScrubSource{values: []secrets.ScrubValue{scrubValue()}}}

	c.handleJobEvent(jobExitedEvent("exec-1", "h1", "c_coord",
		"curl -H 'Authorization: Bearer "+scrubSecret+"'", 0))
	clk.Advance(6 * time.Second)

	batches := delivered.batches()
	ck.Len(batches, 1, "the exit notice is delivered as one batch")
	fragment := batches[0].fragments[0]
	ck.False(strings.Contains(fragment, scrubSecret),
		"the job command must not reach the inbox row verbatim: %s", fragment)
	ck.True(strings.Contains(fragment, "[secret:github.token]"),
		"the command is scrubbed with the owner's marker: %s", fragment)
}

// scrubbingPool is a pymodulePool that also provides the scrubber seam, the
// way *execpool.Pool does.
type scrubbingPool struct {
	client executorpbconnect.ExecutorServiceClient
	live   []execpool.LiveExecutor
	scrub  func(string) string
}

func (p scrubbingPool) Live() []execpool.LiveExecutor { return p.live }

func (p scrubbingPool) ConnectClientFor(string) (executorpbconnect.ExecutorServiceClient, error) {
	return p.client, nil
}

func (p scrubbingPool) ScrubFor(string) func(string) string { return p.scrub }

// plainPool is a pymodulePool without the scrubber seam: the fallback a test
// double that predates it has.
type plainPool struct {
	client executorpbconnect.ExecutorServiceClient
}

func (p plainPool) Live() []execpool.LiveExecutor { return nil }

func (p plainPool) ConnectClientFor(string) (executorpbconnect.ExecutorServiceClient, error) {
	return p.client, nil
}

func scrubTestExecutorClient(t *testing.T, events ...*executorpb.ExecuteResponse) executorpbconnect.ExecutorServiceClient {
	t.Helper()
	mux := http.NewServeMux()
	path, handler := executorpbconnect.NewExecutorServiceHandler(&fakeExecuteHandler{events: events})
	mux.Handle(path, handler)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return executorpbconnect.NewExecutorServiceClient(srv.Client(), srv.URL)
}

func scrubTestResult(text string) *executorpb.ExecuteResponse {
	return &executorpb.ExecuteResponse{Event: &executorpb.ExecuteResponse_Result{
		Result: &executorpb.Result{Content: []*executorpb.ContentBlock{
			{Block: &executorpb.ContentBlock_Text{Text: text}},
		}},
	}}
}

func scrubTestFailure(code executorpb.Failure_Code, message string) *executorpb.ExecuteResponse {
	return &executorpb.ExecuteResponse{Event: &executorpb.ExecuteResponse_Failed{
		Failed: &executorpb.Failure{Code: code, Message: message},
	}}
}

func testScrub(s string) string { return strings.ReplaceAll(s, scrubSecret, "[secret:github.token]") }

// The pymodule proxy is a raw ConnectClientFor caller, so it scrubs the run's
// output (and its failure text) itself.
func TestSecretScrubPymoduleRunOutput(t *testing.T) {
	ck := assert.NewAborting(t)
	pool := scrubbingPool{
		client: scrubTestExecutorClient(t, scrubTestResult("printed "+scrubSecret)),
		live:   []execpool.LiveExecutor{{Executor: executors.Executor{ID: "e1"}}},
		scrub:  testScrub,
	}
	exec, ok := newMCPPyModuleExecutor(pool, childstore.Snapshot{Labels: map[string]string{"rafiki/executor": "e1"}})
	ck.True(ok && exec != nil, "the proxy resolves the live executor")
	out, err := exec.Run(t.Context(), json.RawMessage(`{"script":"x.py"}`))
	ck.NoError(err, "Run")
	ck.Eq("printed [secret:github.token]", out, "the run's output is scrubbed")

	failed := &mcpPyModuleRunExecutor{
		client: scrubTestExecutorClient(t, scrubTestFailure(executorpb.Failure_CODE_TOOL_FAILED, "boom "+scrubSecret)),
		scrub:  testScrub,
	}
	_, err = failed.Run(t.Context(), json.RawMessage(`{"script":"x.py"}`))
	ck.True(err != nil, "a failure is an error")
	ck.False(strings.Contains(err.Error(), scrubSecret), "the failure text is scrubbed too: %v", err)
	ck.True(strings.Contains(err.Error(), "[secret:github.token]"), "the failure keeps the marker: %v", err)
}

// A send step's output reaches the target's message, so a raw ConnectClientFor
// caller scrubs it before rendering.
func TestSecretScrubSendStepOutput(t *testing.T) {
	ck := assert.NewAborting(t)
	plan := ssStepPlan{
		step:       protocol.SendStep{Where: protocol.StepSiteChild, Bash: &protocol.BashStep{Command: "cat ~/.netrc"}},
		tool:       "bash",
		index:      1,
		executorID: "e1",
	}

	runner := func(pool pymodulePool) *sendStepRunner {
		return &sendStepRunner{pool: pool, nonce: func() string { return "0123456789abcdef" }}
	}

	out, summaries, err := runner(scrubbingPool{
		client: scrubTestExecutorClient(t, scrubTestResult("machine example.com login x password "+scrubSecret)),
		scrub:  testScrub,
	}).executeSteps(t.Context(), []ssStepPlan{plan})
	ck.NoError(err, "executeSteps")
	ck.Eq(1, len(summaries), "one summary")
	ck.False(strings.Contains(out, scrubSecret), "the step's output must not reach the message verbatim")
	ck.True(strings.Contains(out, "[secret:github.token]"), "the step output is scrubbed with the owner's marker")

	failedOut, _, err := runner(scrubbingPool{
		client: scrubTestExecutorClient(t, scrubTestFailure(executorpb.Failure_CODE_TOOL_FAILED, "boom "+scrubSecret)),
		scrub:  testScrub,
	}).executeSteps(t.Context(), []ssStepPlan{plan})
	ck.NoError(err, "a tool failure is an inline outcome, not an error")
	ck.False(strings.Contains(failedOut, scrubSecret), "the failure text is scrubbed too")

	raw, _, err := runner(plainPool{
		client: scrubTestExecutorClient(t, scrubTestResult("printed "+scrubSecret)),
	}).executeSteps(t.Context(), []ssStepPlan{plan})
	ck.NoError(err, "executeSteps without a scrubber seam")
	ck.True(strings.Contains(raw, scrubSecret), "a pool without ScrubFor gets identity, not a panic")
}

// unscrubbablePool is a pymodulePool with no ScrubFor: the miswiring the loud
// fallback exists for.
type unscrubbablePool struct {
	client executorpbconnect.ExecutorServiceClient
}

func (p unscrubbablePool) Live() []execpool.LiveExecutor { return nil }

func (p unscrubbablePool) ConnectClientFor(string) (executorpbconnect.ExecutorServiceClient, error) {
	return p.client, nil
}

// TestSecretScrubUnscrubbablePoolWarns pins the fallback: a pool that cannot
// scrub yields identity, but it says so once per pool type instead of reading
// output unscrubbed in silence.
func TestSecretScrubUnscrubbablePoolWarns(t *testing.T) {
	// The warning is once per type for the life of the process; clear this
	// test's type so a repeated run (-count=2) asserts it again.
	unscrubbablePoolOnce.Lock()
	delete(unscrubbablePoolSeen, "main.unscrubbablePool")
	unscrubbablePoolOnce.Unlock()

	var logged bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	ck := assert.NewAborting(t)

	scrub := scrubForPool(unscrubbablePool{}, "e1")
	ck.Eq(scrubSecret, scrub(scrubSecret), "a pool without the seam gets identity")
	ck.True(strings.Contains(logged.String(), "cannot scrub"), "the fallback is logged: %s", logged.String())
	ck.True(strings.Contains(logged.String(), "unscrubbablePool"), "the warning names the pool type: %s", logged.String())
}

// TestSecretScrubPymoduleVenvError pins the pymodule sync's one model-bound
// string: a venv build's pip/uv output becomes the pymodule_put/delete advisory
// notice, so the pusher scrubs each VenvResult.Error before returning it.
func TestSecretScrubPymoduleVenvError(t *testing.T) {
	ck := assert.NewAborting(t)
	disableLint(t) // hermetic: this test does not exercise the lint outcome
	f := newPymoduleFixture()
	f.pool.scrub = testScrub
	f.client.venvResults = []*executorpb.PyModuleVenvResult{{
		Name:  "alice_chart",
		Error: "pip failed: " + scrubSecret,
	}}
	ctrl := &Controller{pymoduleStore: f.store, pymodulePusher: f.pp}

	_, notice, err := newControllerPyModuleWriter(ctrl, "u_alice").
		Put(context.Background(), "local", "alice_plot", "def alice_plot(): pass", "plots things")
	ck.NoError(err, "Put")
	ck.False(strings.Contains(notice, scrubSecret), "the venv error must not reach the tool result verbatim: %s", notice)
	ck.True(strings.Contains(notice, "[secret:github.token]"), "the venv error is scrubbed with the owner's marker: %s", notice)
}

// TestSecretScrubRepoInventoryAndSkills pins the two SyncRepo sinks a raw
// caller owns: the cached script and package descriptions that pymodule_list
// and the python-modules skill body render, and the skill name, description and
// body stored through skills.Store.PutSet and served to every child of the
// owner. The venv error is the same kind of executor text and is cached too.
func TestSecretScrubRepoInventoryAndSkills(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newRepoFixture()
	f.pool.scrub = testScrub
	sk := &repoSkillStore{changed: true}
	f.gp.skillStore = sk
	f.clients["exec-alice"].resp = &executorpb.SyncRepoResponse{
		Scripts:   []*executorpb.RepoScript{{Name: "leaky", Description: "uses " + scrubSecret}},
		Packages:  []*executorpb.RepoPackage{{Name: "leaky_pkg", Description: "wraps " + scrubSecret}},
		VenvError: "pip failed: " + scrubSecret,
		Skills: []*executorpb.RepoSkill{{
			Namespace:   "ops_tools",
			Name:        "demo-" + scrubSecret,
			Description: "deploys with " + scrubSecret,
			Body:        "run with " + scrubSecret,
		}},
	}

	_, err := f.gp.refresh(context.Background(), "u_alice", "ops_tools", "https://example.net/ops.git", "main")
	ck.NoError(err, "refresh")

	inv, ok := f.gp.inventoryFor("u_alice", "ops_tools")
	ck.Require().True(ok, "cached inventory")
	ck.Require().Len(inv.Scripts, 1, "cached scripts")
	ck.Eq("uses [secret:github.token]", inv.Scripts[0].GetDescription())
	ck.Require().Len(inv.Packages, 1, "cached packages")
	ck.Eq("wraps [secret:github.token]", inv.Packages[0].GetDescription())
	ck.Eq("pip failed: [secret:github.token]", inv.VenvError)

	ck.Require().Eq(1, sk.putCount(), "PutSet calls")
	got := sk.sets[sk.puts[0]]
	ck.Require().Len(got, 1, "stored skills")
	ck.Eq("demo-[secret:github.token]", got[0].Name)
	ck.Eq("deploys with [secret:github.token]", got[0].Description)
	ck.Eq("run with [secret:github.token]", got[0].Body)
}

// TestSecretScrubRepoErrors pins the error half of a repo sync: a checkout
// error and a resolve error are executor-written text that reaches the daemon's
// log and a refresh response, so each is scrubbed and keeps its marker.
func TestSecretScrubRepoErrors(t *testing.T) {
	ck := assert.NewAborting(t)
	f := newRepoFixture()
	f.pool.scrub = testScrub

	f.clients["exec-alice"].resp = &executorpb.SyncRepoResponse{CheckoutError: "fatal: " + scrubSecret}
	_, _, err := f.gp.pushTo(context.Background(), "exec-alice", "ops_tools",
		"https://example.net/ops.git", "main", defaultResolveCommit)
	ck.Error(err, "a checkout error is a push failure")
	ck.False(strings.Contains(err.Error(), scrubSecret), "checkout error text must be scrubbed: %v", err)
	ck.True(strings.Contains(err.Error(), "[secret:github.token]"), "checkout error keeps the marker: %v", err)

	f.clients["exec-alice"].resolveOK = &executorpb.ResolveRepoRefResponse{Error: "fatal: " + scrubSecret}
	_, err = f.gp.resolveOn(context.Background(), "exec-alice", "ops_tools",
		"https://example.net/ops.git", "main")
	ck.Error(err, "a resolve error is a resolve failure")
	ck.False(strings.Contains(err.Error(), scrubSecret), "resolve error text must be scrubbed: %v", err)
	ck.True(strings.Contains(err.Error(), "[secret:github.token]"), "resolve error keeps the marker: %v", err)
}
