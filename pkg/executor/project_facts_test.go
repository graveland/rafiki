package executor

import (
	"bytes"
	"context"
	"errors"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/proto"

	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/executorpb/executorpbconnect"
	"go.graveland.dev/rafiki/pkg/projectctx"
)

func TestProjectFactsReadsWorkdir(t *testing.T) {
	c := assert.NewCollecting(t)
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	root, err := filepath.EvalSymlinks(t.TempDir())
	c.Require().NoError(err)
	repo := filepath.Join(root, "repo")
	workdir := filepath.Join(repo, "sub")
	c.Require().NoError(os.MkdirAll(workdir, 0o700))
	for _, args := range [][]string{
		{"init"},
		{"config", "rafiki.project", "configured"},
		{"remote", "add", "origin", "https://token:secret@example.org/org/repo.git?key=secret#secret"},
		{"remote", "add", "broken", "https://private-user:private-password@broken.invalid:bad-port/private-path?key=private-token"},
		{"remote", "add", "local", "file://file-host.invalid/path@file-secret"},
	} {
		cmd := exec.CommandContext(t.Context(), "git", args...)
		cmd.Dir = repo
		out, err := cmd.CombinedOutput()
		c.Require().NoError(err, "git fixture: %s", out)
	}
	c.Require().NoError(os.WriteFile(filepath.Join(workdir, "CLAUDE.md"), []byte("rafiki-project: marked\n"), 0o600))

	s := NewServer(Options{Root: root, NoLSP: true})
	defer func() { _ = s.Close() }()
	prov, err := s.Provision(t.Context(), connect.NewRequest(&executorpb.ProvisionRequest{
		ChildId: "c_test", Workdir: workdir,
	}))
	c.Require().NoError(err)
	for _, tc := range []struct {
		name string
		req  *executorpb.ProjectFactsRequest
	}{
		{"workspace handle", &executorpb.ProjectFactsRequest{WorkspaceId: prov.Msg.GetWorkspaceId()}},
		{"validated path", &executorpb.ProjectFactsRequest{Workdir: workdir}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewCollecting(t)
			resp, err := s.ProjectFacts(t.Context(), connect.NewRequest(tc.req))
			c.Require().NoError(err)
			msg := resp.Msg
			c.Eq(workdir, msg.GetCwd())
			c.True(msg.GetInGit())
			c.Eq(repo, msg.GetGitToplevel())
			c.Eq(repo, msg.GetMainCheckout())
			c.Eq("configured", msg.GetGitConfigProject())
			c.Require().Eq(2, len(msg.GetRemotes()))
			c.Eq("", msg.Remotes[0].GetName())
			c.Eq("", msg.Remotes[0].GetUrl())
			c.Eq("origin", msg.Remotes[1].GetName())
			c.Eq("https://example.org/org/repo.git", msg.Remotes[1].GetUrl())
			wire, err := proto.Marshal(msg)
			c.Require().NoError(err)
			for _, marker := range []string{"secret", "file-host", "broken.invalid", "private-user", "private-password", "private-path", "private-token"} {
				c.NotStrContains(string(wire), marker)
			}
			c.Require().Eq(1, len(msg.GetMarkers()))
			c.Eq(workdir, msg.Markers[0].GetDir())
			c.Eq("CLAUDE.md", msg.Markers[0].GetFile())
			c.Eq("marked", msg.Markers[0].GetSlug())
		})
	}
}

func TestProjectFactsRedactsNonDirectoryWorkdirError(t *testing.T) {
	c := assert.NewCollecting(t)
	root := t.TempDir()
	workdir := filepath.Join(root, "private-workdir")
	c.Require().NoError(os.Mkdir(workdir, 0o700))
	s := NewServer(Options{Root: root, NoLSP: true})
	defer func() { _ = s.Close() }()
	prov, err := s.Provision(t.Context(), connect.NewRequest(&executorpb.ProvisionRequest{
		ChildId: "c_test", Workdir: workdir,
	}))
	c.Require().NoError(err)

	// Provision validates the workdir, but it can be replaced before the lookup.
	c.Require().NoError(os.Remove(workdir))
	c.Require().NoError(os.WriteFile(workdir, nil, 0o600))

	var logs bytes.Buffer
	captureSlog(t, &logs)
	_, handler := executorpbconnect.NewExecutorServiceHandler(s, connect.WithInterceptors(NewRPCInterceptor()))
	httpServer := httptest.NewServer(handler)
	defer httpServer.Close()
	client := executorpbconnect.NewExecutorServiceClient(httpServer.Client(), httpServer.URL)
	_, err = client.ProjectFacts(t.Context(), connect.NewRequest(&executorpb.ProjectFactsRequest{
		WorkspaceId: prov.Msg.GetWorkspaceId(),
	}))
	httpServer.Close()

	c.Require().Eq(connect.CodeInternal, connect.CodeOf(err))
	c.False(strings.Contains(err.Error(), filepath.Base(workdir)), "RPC error must not disclose the workdir")
	entry := parseLogLine(t, logs.String())
	c.Eq(executorpbconnect.ExecutorServiceProjectFactsProcedure, entry["rpc"])
	c.Eq("internal", entry["code"])
	c.False(strings.Contains(logs.String(), filepath.Base(workdir)), "RPC log must not disclose the workdir")
}

func TestProjectFactsRejectsInvalidFactsBeforeEncoding(t *testing.T) {
	for _, tc := range []struct {
		name       string
		facts      projectctx.Facts
		diagnostic string
	}{
		{"invalid UTF-8", projectctx.Facts{Cwd: "/private-workdir-\xff", GitConfigProject: "sample"}, "executor project facts contain invalid UTF-8"},
		{"remote count", projectctx.Facts{Cwd: "/private-workdir", Remotes: make([]projectctx.Remote, 1025)}, "executor project facts exceed render limits"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			dir := t.TempDir()
			s := NewServer(Options{Root: dir, NoLSP: true})
			defer func() { _ = s.Close() }()
			// Use the native lookup seam: not all supported filesystems accept a
			// non-UTF-8 directory name. The request itself must be valid protobuf.
			s.projectFactsLoad = func(context.Context, string) (projectctx.Facts, error) { return tc.facts, nil }
			resp, err := s.ProjectFacts(t.Context(), connect.NewRequest(&executorpb.ProjectFactsRequest{Workdir: dir}))
			ck.Eq(connect.CodeInternal, connect.CodeOf(err))
			ck.Nil(resp)
			ck.Eq("internal: "+tc.diagnostic, err.Error())
		})
	}
}

func TestProjectFactsMapsContextErrors(t *testing.T) {
	c := assert.NewCollecting(t)
	s := NewServer(Options{Root: t.TempDir(), NoLSP: true})
	defer func() { _ = s.Close() }()
	prov, err := s.Provision(t.Context(), connect.NewRequest(&executorpb.ProvisionRequest{ChildId: "c_test"}))
	c.Require().NoError(err)
	req := connect.NewRequest(&executorpb.ProjectFactsRequest{WorkspaceId: prov.Msg.GetWorkspaceId()})

	// Call the handler directly so a transport cannot return its own context
	// error before the lookup runs. A past deadline needs no sleeps or test seam.
	t.Run("deadline", func(t *testing.T) {
		ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer cancel()
		_, err := s.ProjectFacts(ctx, req)
		assert.NewCollecting(t).Eq(connect.CodeDeadlineExceeded, connect.CodeOf(err))
	})
	t.Run("canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := s.ProjectFacts(ctx, req)
		assert.NewCollecting(t).Eq(connect.CodeCanceled, connect.CodeOf(err))
	})
}

func TestProjectFactsRejectsUnknownWorkspace(t *testing.T) {
	s := NewServer(Options{Root: t.TempDir(), NoLSP: true})
	defer func() { _ = s.Close() }()
	_, err := s.ProjectFacts(t.Context(), connect.NewRequest(&executorpb.ProjectFactsRequest{WorkspaceId: "ws_nope"}))
	assert.NewCollecting(t).Eq(connect.CodeNotFound, connect.CodeOf(err))
}

func TestProjectFactsRejectsInvalidWorkdirRequests(t *testing.T) {
	c := assert.NewAborting(t)
	root := t.TempDir()
	file := filepath.Join(root, "private-test-file")
	c.NoError(os.WriteFile(file, nil, 0o600))
	s := NewServer(Options{Root: root, NoLSP: true})
	defer func() { _ = s.Close() }()
	var logs bytes.Buffer
	captureSlog(t, &logs)
	_, handler := executorpbconnect.NewExecutorServiceHandler(s, connect.WithInterceptors(NewRPCInterceptor()))
	server := httptest.NewServer(handler)
	defer server.Close()
	client := executorpbconnect.NewExecutorServiceClient(server.Client(), server.URL)
	for _, tc := range []struct {
		name, id, dir, private string
	}{
		{"relative existing directory", "", ".", ""},
		{"missing directory", "", filepath.Join(root, "private-missing-dir"), "private-missing-dir"},
		{"not a directory", "", file, "private-test-file"},
		{"both", "ws_nope", root, ""},
		{"neither", "", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			_, err := client.ProjectFacts(t.Context(), connect.NewRequest(&executorpb.ProjectFactsRequest{
				WorkspaceId: tc.id, Workdir: tc.dir,
			}))
			c.Eq(connect.CodeInvalidArgument, connect.CodeOf(err))
			if tc.private != "" {
				c.NotStrContains(err.Error(), tc.private)
			}
		})
	}
	server.Close()
	c.NotStrContains(logs.String(), "private-missing-dir")
	c.NotStrContains(logs.String(), "private-test-file")
}

// Canceling a handler stuck in filesystem work must return the RPC, but must
// not make that worker's slot available until its call really returns.
func TestProjectFactsHungWorkSaturatesBothRoutes(t *testing.T) {
	t.Run("validation", func(t *testing.T) { testHungProjectFacts(t, true) })
	t.Run("load", func(t *testing.T) { testHungProjectFacts(t, false) })
}

func testHungProjectFacts(t *testing.T, validation bool) {
	root := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		c := assert.NewAborting(t)
		s := NewServer(Options{Root: root, NoLSP: true})
		defer func() { _ = s.Close() }()
		prov, err := s.Provision(t.Context(), connect.NewRequest(&executorpb.ProvisionRequest{ChildId: "c_test"}))
		c.NoError(err)
		entered := 0
		release := make(chan struct{})
		defer close(release)
		hang := func() { entered++; <-release }
		directReq := &executorpb.ProjectFactsRequest{Workdir: root}
		workspaceReq := &executorpb.ProjectFactsRequest{WorkspaceId: prov.Msg.GetWorkspaceId()}
		blockedReq := workspaceReq
		if validation {
			blockedReq = directReq
			s.projectFactsResolve = func(requested, _ string) (string, error) { hang(); return requested, nil }
		} else {
			s.projectFactsLoad = func(_ context.Context, dir string) (projectctx.Facts, error) {
				hang()
				return projectctx.Facts{Cwd: dir}, nil
			}
		}
		start := func(ctx context.Context, req *executorpb.ProjectFactsRequest) <-chan error {
			done := make(chan error, 1)
			go func() {
				_, err := s.ProjectFacts(ctx, connect.NewRequest(req))
				done <- err
			}()
			return done
		}
		for i := range projectFactsConcurrency {
			ctx, cancel := context.WithCancel(t.Context())
			done := start(ctx, blockedReq)
			synctest.Wait()
			cancel()
			c.Eq(i+1, entered)
			c.Eq(connect.CodeCanceled, connect.CodeOf(<-done))
		}
		c.Eq(projectFactsConcurrency, len(s.projectFactsSlots), "canceled workers still hold their slots")
		// Run two waves to prove expiration releases waiter admissions, not
		// worker slots. Both selectors compete for the same waiting room.
		for range 2 {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			var waiting []<-chan error
			for i := range 64 {
				req := directReq
				if i%2 == 1 {
					req = workspaceReq
				}
				waiting = append(waiting, start(ctx, req))
			}
			synctest.Wait()
			c.Eq(64, len(s.projectFactsWaiters))
			for range 12 {
				for _, req := range []*executorpb.ProjectFactsRequest{directReq, workspaceReq} {
					err := <-start(ctx, req)
					c.Eq(connect.CodeResourceExhausted, connect.CodeOf(err))
					c.NotStrContains(err.Error(), root)
				}
			}
			for _, done := range waiting {
				c.Eq(connect.CodeDeadlineExceeded, connect.CodeOf(<-done))
			}
			c.Eq(0, len(s.projectFactsWaiters))
			c.Eq(projectFactsConcurrency, entered, "no waiter or refused call starts filesystem work")
			cancel()
		}
	})
}

func TestProjectFactsHealthyBurstWaitsForWorker(t *testing.T) {
	root := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		c := assert.NewAborting(t)
		s := NewServer(Options{Root: root, NoLSP: true})
		defer func() { _ = s.Close() }()
		const burst = 10 // the daemon default child cap
		release := make(chan struct{}, burst)
		defer close(release)
		s.projectFactsResolve = func(requested, _ string) (string, error) { return requested, nil }
		s.projectFactsLoad = func(_ context.Context, dir string) (projectctx.Facts, error) {
			<-release
			return projectctx.Facts{Cwd: dir, GitConfigProject: "demo"}, nil
		}
		start := func() <-chan error {
			done := make(chan error, 1)
			go func() {
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				resp, err := s.ProjectFacts(ctx, connect.NewRequest(&executorpb.ProjectFactsRequest{Workdir: s.opts.Root}))
				if err == nil && (resp.Msg.GetCwd() != s.opts.Root || resp.Msg.GetGitConfigProject() != "demo") {
					err = errors.New("missing project facts")
				}
				done <- err
			}()
			return done
		}
		var first []<-chan error
		for range projectFactsConcurrency {
			first = append(first, start())
		}
		synctest.Wait()
		c.Eq(projectFactsConcurrency, len(s.projectFactsSlots))
		for range burst - projectFactsConcurrency {
			first = append(first, start())
		}
		synctest.Wait()
		c.Eq(burst-projectFactsConcurrency, len(s.projectFactsWaiters))
		c.Eq(projectFactsConcurrency, len(s.projectFactsSlots))
		// Release the original work; the waiters can then start and finish.
		for range cap(release) {
			release <- struct{}{}
		}
		for _, done := range first {
			c.NoError(<-done)
		}
		synctest.Wait()
		c.Eq(0, len(s.projectFactsSlots))
		c.Eq(0, len(s.projectFactsWaiters))
	})
}
