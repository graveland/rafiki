// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/projectctx"
	"go.graveland.dev/rafiki/pkg/recall"
)

func TestMemoryCLIFlags(t *testing.T) {
	ck := assert.NewAborting(t)
	isolateProfiles(t)
	resetProfileCache()
	dir, err := os.MkdirTemp("", "rafiki-memory")
	ck.NoError(err)
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "controller.sock")
	stub := &memoryCLIStub{requests: make(chan any, 2)}
	route, handler := rafikiv1connect.NewControlHandler(stub)
	serveConnectOnUnixSocket(t, sock, route, handler)
	writeTokenedProfile(t, sock, "rfk_tok")
	run := func(args ...string) (string, error) {
		root := newRootCmd()
		root.SetArgs(append([]string{"memory"}, args...))
		var out bytes.Buffer
		root.SetOut(&out)
		root.SetErr(&out)
		err := root.Execute()
		return out.String(), err
	}
	out, err := run("put", "project.note", "--body", "body", "--meta", `{"x":1}`, "--expect-version", "1", "--expect-memory-id", "test-id", "--valid-until", "2027-01-02T03:04:05Z", "-J")
	ck.NoError(err, "%s", out)
	guard := (<-stub.requests).(memoryCLIWrite)
	ck.Eq("PutMemoryGuarded", guard.method)
	put := guard.req
	ck.NotNil(put.ExpectVersion)
	ck.Eq(int64(1), put.GetExpectVersion())
	ck.Eq("test-id", put.GetExpectMemoryId())
	ck.Eq(time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC), put.GetValidUntil().AsTime())
	ck.Eq(`{"x":1}`, put.GetMetaJson())
	var saved pb.PutMemoryResponse
	ck.NoError(protojson.Unmarshal([]byte(out), &saved))
	ck.Eq(int64(7), saved.GetMemory().GetVersion())
	_, err = run("put", "project.note", "--body", "body", "--expect-version", "0")
	ck.NoError(err)
	create := (<-stub.requests).(memoryCLIWrite)
	ck.Eq("PutMemoryGuarded", create.method)
	ck.NotNil(create.req.ExpectVersion)
	ck.Eq(int64(0), create.req.GetExpectVersion())
	_, err = run("put", "project.note", "--body", "body", "--expect-version", "7")
	ck.NoError(err)
	versionOnly, ok := (<-stub.requests).(memoryCLIWrite)
	ck.True(ok, "version-only writes must not use the legacy route")
	ck.Eq("PutMemoryGuarded", versionOnly.method)
	ck.Eq(int64(7), versionOnly.req.GetExpectVersion())
	ck.Nil(versionOnly.req.ExpectMemoryId)
	_, err = run("put", "project.note", "--body", "body")
	ck.NoError(err)
	put = (<-stub.requests).(*pb.PutMemoryRequest)
	ck.Eq((*int64)(nil), put.ExpectVersion)
	ck.Eq((*string)(nil), put.ExpectMemoryId)
	ck.Eq(false, put.GetValidUntil().IsValid())
	out, err = run("tree", "child", "--depth", "3", "--omit-body", "--page-size=1", "--expired-only", "--unverified-since=2026-01-01T00:00:00Z", "--unread-since=2026-01-02T00:00:00Z", "-j")
	ck.NoError(err)
	tree := (<-stub.requests).(*pb.MemoryTreeRequest)
	ck.Eq("child", tree.GetPath())
	ck.Eq(int32(3), tree.GetDepth())
	ck.Eq(true, tree.GetOmitBody())
	ck.Eq(int32(1), tree.GetLimit())
	ck.True(tree.GetExpiredOnly())
	ck.Eq(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), tree.GetUnverifiedSince().AsTime())
	ck.Eq(time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC), tree.GetUnreadSince().AsTime())
	next := (<-stub.requests).(*pb.MemoryTreeRequest)
	ck.Eq("opaque", next.GetPageToken())
	next.PageToken = ""
	ck.True(proto.Equal(tree, next), "all other selection fields remain the same")
	var envelope struct {
		Rows []json.RawMessage `json:"rows"`
	}
	ck.NoError(json.Unmarshal([]byte(out), &envelope))
	memoryList := envelope.Rows
	ck.Len(memoryList, 2)
	for i, name := range []string{"first", "second"} {
		var row pb.MemoryRow
		ck.NoError(protojson.Unmarshal(memoryList[i], &row))
		ck.Eq("child."+name, row.GetPath())
		if i == 0 {
			ck.True(row.GetTruncated())
			ck.Eq(int32(3200011), row.GetSize())
			ck.StrContains(row.GetTruncationHint(), "GetMemory")
		}
	}
	out, err = run("paths", "project", "--children", "--page-size=1", "--page-token=visible", "-J")
	ck.NoError(err)
	paths := (<-stub.requests).(*pb.MemoryPathsRequest)
	ck.True(paths.GetChildren())
	ck.Eq("project", paths.GetPrefix())
	ck.Eq(int32(1), paths.GetLimit())
	ck.Eq("visible", paths.GetPageToken())
	ck.Len(stub.requests, 0, "does not auto-drain")
	var pathPage pb.MemoryPathsResponse
	ck.NoError(protojson.Unmarshal([]byte(out), &pathPage))
	ck.Eq("next", pathPage.GetNextPageToken())
	out, err = run("paths", "project", "--depth=2", "-j")
	ck.NoError(err)
	ck.Len(stub.requests, 2)
	firstPaths := (<-stub.requests).(*pb.MemoryPathsRequest)
	nextPaths := (<-stub.requests).(*pb.MemoryPathsRequest)
	ck.Eq(int32(recall.TreePageLimit), firstPaths.GetLimit())
	ck.Eq(int32(2), firstPaths.GetDepth())
	ck.Eq("project", firstPaths.GetPrefix())
	ck.Eq("opaque", nextPaths.GetPageToken())
	nextPaths.PageToken = ""
	ck.True(proto.Equal(firstPaths, nextPaths))
	var pathListing struct {
		Rows []json.RawMessage `json:"rows"`
	}
	ck.NoError(json.Unmarshal([]byte(out), &pathListing))
	ck.Len(pathListing.Rows, 2)
	for i, path := range []string{"project.a", "project.b"} {
		var row pb.MemoryPath
		ck.NoError(protojson.Unmarshal(pathListing.Rows[i], &row))
		ck.Eq(path, row.GetPath())
	}
	_, err = run("edit", "child.legacy.note", "--old", "delete this", "--new=", "-j")
	ck.NoError(err)
	edit := (<-stub.requests).(*pb.EditMemoryRequest)
	ck.Eq("child.legacy.note", edit.GetPath())
	ck.Eq("delete this", edit.GetOldString())
	ck.Eq("", edit.GetNewString())
	_, err = run("rm", "child")
	ck.Error(err)
	ck.Len(stub.requests, 0)
	for _, args := range [][]string{{"rm", "-r", "child"}, {"rm", "-r", "child", "--expect-count=-1"}} {
		_, err = run(args...)
		ck.Error(err)
		ck.Len(stub.requests, 0)
	}
	out, err = run("rm", "-r", "child", "--expect-count=0", "-J")
	ck.NoError(err)
	deletion := (<-stub.requests).(*pb.DeleteMemoryTreeRequest)
	ck.Eq("child", deletion.GetPath())
	ck.NotNil(deletion.ExpectCount)
	ck.Eq(int32(0), deletion.GetExpectCount())
	var report pb.DeleteMemoryTreeResponse
	ck.NoError(protojson.Unmarshal([]byte(out), &report))
	ck.Nil(report.ActualCount)
	ck.Eq(int32(0), report.GetDeleted())
	for _, flag := range []string{"-j", "-J"} {
		out, err := run("rm", "-r", "child", "--expect-count=1", flag)
		ck.Error(err, "%s must exit nonzero on a mismatch", flag)
		<-stub.requests
		var mismatch pb.DeleteMemoryTreeResponse
		ck.NoError(protojson.Unmarshal([]byte(out), &mismatch))
		ck.NotNil(mismatch.ActualCount)
		ck.Eq(int64(0), mismatch.GetActualCount())
		ck.Eq(int32(0), mismatch.GetDeleted())
	}
	_, err = run("rm", "-r", "child", "--expect-count=1")
	ck.Error(err)
	<-stub.requests
	ck.StrContains(err.Error(), "actual 0 live memories; nothing deleted")

	for _, tc := range []struct {
		argv     []string
		expected proto.Message
	}{
		{[]string{"mv", "from.path.from-name", "to.path.to-name"}, &pb.MoveMemoryRequest{FromPath: "from.path.from-name", ToPath: "to.path.to-name"}},
		{[]string{"mv", "from.path.from-name", "to.path.to-name", "--expect-source-id=01234567-89ab-cdef-0123-456789abcdef"}, &pb.MoveMemoryRequest{FromPath: "from.path.from-name", ToPath: "to.path.to-name", ExpectSourceId: new("01234567-89ab-cdef-0123-456789abcdef")}},
		{[]string{"cp", "other.path.other-name", "copy.path.copy-name"}, &pb.CopyMemoryRequest{FromPath: "other.path.other-name", ToPath: "copy.path.copy-name"}},
		{[]string{"append", "path.name", "body"}, &pb.AppendMemoryRequest{Path: "path.name", Text: "body"}},
		{[]string{"verify", "verify.path.verify-name"}, &pb.VerifyMemoryRequest{Path: "verify.path.verify-name"}},
		{[]string{"paths", "my.prefix", "--depth=2"}, &pb.MemoryPathsRequest{Prefix: "my.prefix", Depth: 2, Limit: recall.TreePageLimit}},
	} {
		out, err := run(tc.argv...)
		ck.NoError(err, "%s", out)
		got := (<-stub.requests).(proto.Message)
		ck.True(proto.Equal(tc.expected, got), "want %v, got %v", tc.expected, got)
	}

}

type memoryCLIStub struct {
	rafikiv1connect.UnimplementedControlHandler
	requests chan any
}

type memoryCLIWrite struct {
	method string
	req    *pb.PutMemoryRequest
}

func (s *memoryCLIStub) PutMemoryGuarded(_ context.Context, req *connect.Request[pb.PutMemoryRequest]) (*connect.Response[pb.PutMemoryResponse], error) {
	s.requests <- memoryCLIWrite{"PutMemoryGuarded", req.Msg}
	return memoryCLIResponse(req.Msg), nil
}

func (s *memoryCLIStub) PutMemory(_ context.Context, req *connect.Request[pb.PutMemoryRequest]) (*connect.Response[pb.PutMemoryResponse], error) {
	s.requests <- req.Msg
	return memoryCLIResponse(req.Msg), nil
}

func memoryCLIResponse(req *pb.PutMemoryRequest) *connect.Response[pb.PutMemoryResponse] {
	return connect.NewResponse(&pb.PutMemoryResponse{Memory: &pb.MemoryRow{Path: req.GetPath(), Version: 7}})
}

func (s *memoryCLIStub) MemoryTree(_ context.Context, req *connect.Request[pb.MemoryTreeRequest]) (*connect.Response[pb.MemoryTreeResponse], error) {
	s.requests <- req.Msg
	if req.Msg.GetLimit() == 1 {
		name, next := "first", "opaque"
		if req.Msg.GetPageToken() != "" {
			name, next = "second", ""
		}
		row := &pb.MemoryRow{Path: "child." + name}
		if next != "" {
			row.Body, row.Truncated, row.Size, row.TruncationHint = "first line", true, 3200011, "Open with GetMemory"
		}
		return connect.NewResponse(&pb.MemoryTreeResponse{Memories: []*pb.MemoryRow{row}, NextPageToken: next}), nil
	}
	return connect.NewResponse(&pb.MemoryTreeResponse{}), nil
}

func (s *memoryCLIStub) EditMemory(_ context.Context, req *connect.Request[pb.EditMemoryRequest]) (*connect.Response[pb.EditMemoryResponse], error) {
	s.requests <- req.Msg
	return connect.NewResponse(&pb.EditMemoryResponse{Memory: &pb.MemoryRow{}}), nil
}

func (s *memoryCLIStub) DeleteMemoryTree(_ context.Context, req *connect.Request[pb.DeleteMemoryTreeRequest]) (*connect.Response[pb.DeleteMemoryTreeResponse], error) {
	s.requests <- req.Msg
	response := &pb.DeleteMemoryTreeResponse{}
	if req.Msg.GetExpectCount() != 0 {
		response.ActualCount = new(int64(0))
	}
	return connect.NewResponse(response), nil
}

func (s *memoryCLIStub) MoveMemory(_ context.Context, req *connect.Request[pb.MoveMemoryRequest]) (*connect.Response[pb.MoveMemoryResponse], error) {
	s.requests <- req.Msg
	return connect.NewResponse(&pb.MoveMemoryResponse{Memory: &pb.MemoryRow{}}), nil
}

func (s *memoryCLIStub) CopyMemory(_ context.Context, req *connect.Request[pb.CopyMemoryRequest]) (*connect.Response[pb.CopyMemoryResponse], error) {
	s.requests <- req.Msg
	return connect.NewResponse(&pb.CopyMemoryResponse{Memory: &pb.MemoryRow{}}), nil
}

func (s *memoryCLIStub) AppendMemory(_ context.Context, req *connect.Request[pb.AppendMemoryRequest]) (*connect.Response[pb.AppendMemoryResponse], error) {
	s.requests <- req.Msg
	return connect.NewResponse(&pb.AppendMemoryResponse{Memory: &pb.MemoryRow{}}), nil
}

func (s *memoryCLIStub) VerifyMemory(_ context.Context, req *connect.Request[pb.VerifyMemoryRequest]) (*connect.Response[pb.VerifyMemoryResponse], error) {
	s.requests <- req.Msg
	return connect.NewResponse(&pb.VerifyMemoryResponse{Memory: &pb.MemoryRow{}}), nil
}

func (s *memoryCLIStub) MemoryPaths(_ context.Context, req *connect.Request[pb.MemoryPathsRequest]) (*connect.Response[pb.MemoryPathsResponse], error) {
	s.requests <- req.Msg
	page := &pb.MemoryPathsResponse{}
	if req.Msg.GetChildren() && req.Msg.GetPageToken() == "visible" {
		page.NextPageToken = "next"
	}
	if !req.Msg.GetChildren() && req.Msg.GetPrefix() == "project" {
		switch req.Msg.GetPageToken() {
		case "":
			page.Paths = []*pb.MemoryPath{{Path: "project.a"}}
			page.NextPageToken = "opaque"
		case "opaque":
			page.Paths = []*pb.MemoryPath{{Path: "project.b"}}
		}
	}
	return connect.NewResponse(page), nil
}

type memoryRenderCLIStub struct {
	rafikiv1connect.UnimplementedControlHandler
	requests chan *pb.RenderMemoryRequest
	reply    func(*pb.RenderMemoryRequest) (*connect.Response[pb.RenderMemoryResponse], error)
}

func (s *memoryRenderCLIStub) RenderMemory(_ context.Context, r *connect.Request[pb.RenderMemoryRequest]) (*connect.Response[pb.RenderMemoryResponse], error) {
	s.requests <- r.Msg
	if s.reply != nil {
		return s.reply(r.Msg)
	}
	return connect.NewResponse(&pb.RenderMemoryResponse{
		Text: "rendered prompt", Project: "sample", Rule: "marker", Problems: []string{"example problem"},
		Stats: &pb.MemoryRenderStats{TotalBytes: 15, BudgetBytes: 49152, IndexBytes: 10, IndexBudgetBytes: 12288, IndexEntries: 1, EstimatedTokens: 3},
	}), nil
}

func TestMemoryRenderCLI(t *testing.T) {
	ck := assert.NewAborting(t)
	stub, dir := memoryRenderPromptFixture(t, 3)
	run := func(args ...string) (string, string, error) {
		root := newRootCmd()
		root.SetArgs(append([]string{"memory", "render"}, args...))
		var out, errOut bytes.Buffer
		root.SetOut(&out)
		root.SetErr(&errOut)
		err := root.Execute()
		return out.String(), errOut.String(), err
	}

	out, stderr, err := run("--format", "prompt", "--cwd", dir)
	ck.NoError(err)
	ck.Eq("rendered prompt", out, "hook stdout must match the RPC byte for byte")
	ck.Eq("", stderr)
	ck.Eq(dir, (<-stub.requests).GetFacts().GetCwd())

	missing := filepath.Join(dir, "absent")
	out, stderr, err = run("--section", "index", "--stats", "--cwd", missing)
	ck.NoError(err)
	ck.Eq("", stderr)
	req := <-stub.requests
	ck.Eq("index", req.GetSection())
	ck.Eq("could not gather workspace project facts", req.GetFactsError())
	ck.NotStrContains(req.GetFactsError(), missing)
	ck.StrContains(out, "Escaped display; rendered lines start with |. Byte counts and review proofs refer to the original bytes.\n| rendered prompt\n\nProject: \"sample\"\nRule: \"marker\"\nProblem: \"example problem\"\n")
	ck.StrContains(out, "Total bytes: 15 / 49152\nIndex bytes: 10 / 12288\n")
	ck.StrContains(out, "Tokens (estimate): 3\n")

	t.Setenv("RAFIKI_CHILD_ID", "c_child")
	out, stderr, err = run("--format", "prompt", "--cwd", dir)
	ck.NoError(err)
	ck.Eq("", out)
	ck.Eq("", stderr)
	ck.Len(stub.requests, 0)

	_, _, err = run("--format", "prompt", "--stats")
	ck.ErrorContains(err, "--stats cannot be used with --format prompt")
	ck.Len(stub.requests, 0)

	ck.NoError(os.Unsetenv("RAFIKI_CHILD_ID"))
	writeTokenedProfile(t, filepath.Join(dir, "absent.sock"), "rfk_tok")
	resetProfileCache()
	out, stderr, err = run("--format", "prompt", "--cwd", dir)
	ck.NoError(err)
	ck.Eq("", out)
	ck.StrContains(stderr, "memory render:")
	ck.Eq(1, strings.Count(stderr, "\n"))
}

func TestMemoryRenderPromptFallsBackOnLongLookupError(t *testing.T) {
	ck := assert.NewAborting(t)
	stub, dir := memoryRenderPromptFixtureWithReply(t, 1, func(req *pb.RenderMemoryRequest) (*connect.Response[pb.RenderMemoryResponse], error) {
		if req.GetFacts() != nil || len(req.GetFactsError()) > 1024 || req.GetFactsError() == "" {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("expected bounded lookup failure"))
		}
		return connect.NewResponse(&pb.RenderMemoryResponse{Text: "Project: none (user memories only).\n\nuser.note: user hook"}), nil
	})
	private := "/private/" + strings.Repeat("path-component/", 150) + "dummy-secret"
	out, stderr, err := runMemoryRenderPrompt(dir, func(context.Context, string) (*pb.MemoryProjectFacts, error) {
		return nil, &os.PathError{Op: "stat", Path: private, Err: os.ErrNotExist}
	})
	ck.NoError(err)
	ck.Eq("Project: none (user memories only).\n\nuser.note: user hook", out)
	ck.Eq("", stderr)
	ck.Eq("could not gather workspace project facts", (<-stub.requests).GetFactsError())
}

func TestMemoryRenderPromptFallsBackOnOversizedGit(t *testing.T) {
	ck := assert.NewAborting(t)
	stub, dir := memoryRenderPromptFixture(t, 2)
	bin := t.TempDir()
	payload := filepath.Join(bin, "payload")
	ck.NoError(os.WriteFile(payload, []byte(strings.Repeat("dummy-secret", 10_000)+"\n"), 0600))
	ck.NoError(os.WriteFile(filepath.Join(bin, "git"), []byte(`#!/bin/sh
case "$3:$4" in
    rev-parse:--show-toplevel) printf '%s\n' "$2" ;;
    rev-parse:--path-format=absolute) printf '%s/.git\n' "$2" ;;
    config:--get) exec /bin/cat "$FACTS_TEST_PAYLOAD" ;;
    config:--null) exit 1 ;;
esac
`), 0700))
	t.Setenv("FACTS_TEST_PAYLOAD", payload)
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	out, stderr, err := runMemoryRenderPrompt(dir, gatherMemoryProjectFacts)
	ck.NoError(err)
	ck.Eq("rendered prompt", out)
	ck.Eq("", stderr)
	req := <-stub.requests
	ck.True(req.GetFacts() == nil, "oversized config reached the RPC as project facts")
	ck.StrContains(req.GetFactsError(), "git output exceeds project facts limit")
	ck.NotStrContains(req.GetFactsError(), "dummy-secret")

	ck.NoError(os.WriteFile(payload, []byte("normal\n"), 0600))
	out, stderr, err = runMemoryRenderPrompt(dir, gatherMemoryProjectFacts)
	ck.NoError(err)
	ck.Eq("rendered prompt", out)
	ck.Eq("", stderr)
	req = <-stub.requests
	ck.Eq("normal", req.GetFacts().GetGitConfigProject())
	ck.Eq("", req.GetFactsError())
}

func TestMemoryRenderPromptFallsBackOnTooManyRemotes(t *testing.T) {
	ck := assert.NewAborting(t)
	const userBlock = "Project: none (user memories only).\n\nuser.note: user hook"
	const projectBlock = "Project: sample\n\nuser.note: user hook\nproject.note: project hook"
	const remoteURL = "https://example.test/sample.git"
	const maxRemotes = 1024
	stub, dir := memoryRenderPromptFixtureWithReply(t, 2, func(req *pb.RenderMemoryRequest) (*connect.Response[pb.RenderMemoryResponse], error) {
		if len(req.GetFacts().GetRemotes()) > maxRemotes {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("too many remotes"))
		}
		if req.GetFacts() == nil && req.GetFactsError() != "" {
			return connect.NewResponse(&pb.RenderMemoryResponse{Text: userBlock}), nil
		}
		return connect.NewResponse(&pb.RenderMemoryResponse{Text: projectBlock}), nil
	})
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	output, err := exec.CommandContext(t.Context(), "git", "init", "--quiet", dir).CombinedOutput()
	ck.NoError(err, "git init: %s", output)
	configPath := filepath.Join(dir, ".git", "config")
	base, err := os.ReadFile(configPath)
	ck.NoError(err)
	var config bytes.Buffer
	config.Write(base)
	config.WriteString("\n[rafiki]\n\tproject = sample\n")
	for i := range maxRemotes {
		fmt.Fprintf(&config, "[remote \"r%04d\"]\n\turl = %s\n", i, remoteURL)
	}
	validLen := config.Len()
	config.WriteString("[remote \"overflow\"]\n\turl = https://user:dummy-secret@example.test/private.git\n")
	ck.NoError(os.WriteFile(configPath, config.Bytes(), 0600))

	out, stderr, err := runMemoryRenderPrompt(dir, gatherMemoryProjectFacts)
	ck.NoError(err)
	ck.Eq(userBlock, out)
	ck.Eq("", stderr)
	req := <-stub.requests
	ck.True(req.GetFacts() == nil, "oversized facts must not send paths or remote URLs")
	ck.Eq("workspace project facts exceed render limits", req.GetFactsError())

	ck.NoError(os.WriteFile(configPath, config.Bytes()[:validLen], 0600))
	out, stderr, err = runMemoryRenderPrompt(dir, gatherMemoryProjectFacts)
	ck.NoError(err)
	ck.Eq(projectBlock, out)
	ck.Eq("", stderr)
	req = <-stub.requests
	ck.Eq("", req.GetFactsError())
	facts := req.GetFacts()
	ck.Eq(dir, facts.GetCwd())
	ck.True(facts.GetInGit())
	ck.Eq("sample", facts.GetGitConfigProject())
	ck.Len(facts.GetRemotes(), maxRemotes)
	for i, remote := range facts.GetRemotes() {
		ck.Eq(fmt.Sprintf("r%04d", i), remote.GetName())
		ck.Eq(remoteURL, remote.GetUrl())
	}
}

func TestMemoryRenderPromptFallsBackOnInvalidUTF8(t *testing.T) {
	const userBlock = "Project: none (user memories only).\n\nuser.note: user hook"
	const projectBlock = "Project: sample\n\nuser.note: user hook\nproject.note: project hook"
	const remoteURL = "https://example.test/sample.git"
	const diagnostic = "workspace project facts contain invalid UTF-8"
	reply := func(req *pb.RenderMemoryRequest) (*connect.Response[pb.RenderMemoryResponse], error) {
		if req.GetFacts() == nil && req.GetFactsError() == diagnostic {
			return connect.NewResponse(&pb.RenderMemoryResponse{Text: userBlock}), nil
		}
		f := req.GetFacts()
		facts := projectctx.Facts{Cwd: f.GetCwd(), GitConfigProject: f.GetGitConfigProject()}
		for _, r := range f.GetRemotes() {
			facts.Remotes = append(facts.Remotes, projectctx.Remote{Name: r.GetName(), URL: r.GetUrl()})
		}
		if req.GetFactsError() == "" && recall.ResolveProject(facts, map[string]bool{"sample": true}).Slug == "sample" {
			return connect.NewResponse(&pb.RenderMemoryResponse{Text: projectBlock}), nil
		}
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("unexpected project facts"))
	}
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	for _, tc := range []struct{ name, project, remote, want string }{
		{"git project", "private-project\xff", "origin", userBlock},
		{"remote name", "sample", "private-remote\xff", userBlock},
		{"valid Unicode", "", "référentiel", projectBlock},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			stub, dir := memoryRenderPromptFixtureWithReply(t, 1, reply)
			gitOut, err := exec.CommandContext(t.Context(), "git", "init", "--quiet", dir).CombinedOutput()
			ck.NoError(err, "git init: %s", gitOut)
			configPath := filepath.Join(dir, ".git", "config")
			base, err := os.ReadFile(configPath)
			ck.NoError(err)
			config := fmt.Sprintf("%s\n[rafiki]\n\tproject = %s\n[remote \"%s\"]\n\turl = https://user:dummy-secret@example.test/sample.git\n", base, tc.project, tc.remote)
			ck.NoError(os.WriteFile(configPath, []byte(config), 0600))
			// Prove Git returned the actual bytes rather than rejecting or escaping them.
			facts, err := projectctx.LoadFacts(t.Context(), dir)
			ck.NoError(err)
			ck.Eq(tc.project, facts.GitConfigProject)
			ck.Len(facts.Remotes, 1)
			ck.Eq(tc.remote, facts.Remotes[0].Name)
			out, stderr, err := runMemoryRenderPrompt(dir, gatherMemoryProjectFacts)
			ck.NoError(err)
			ck.Eq(tc.want, out, "prompt stderr: %q", stderr)
			ck.Eq("", stderr)
			select {
			case req := <-stub.requests:
				if tc.want == userBlock {
					ck.True(req.GetFacts() == nil)
					ck.Eq(diagnostic, req.GetFactsError())
				} else {
					ck.Eq("", req.GetFactsError())
					ck.Eq(dir, req.GetFacts().GetCwd())
					ck.Len(req.GetFacts().GetRemotes(), 1)
					ck.Eq(tc.remote, req.GetFacts().GetRemotes()[0].GetName())
					ck.Eq(remoteURL, req.GetFacts().GetRemotes()[0].GetUrl())
				}
			default:
				t.Fatal("prompt did not send a RenderMemory request")
			}
		})
	}
}

func TestMemoryRenderPromptFallsBackWhileProjectLookupBlocked(t *testing.T) {
	ck := assert.NewAborting(t)
	const repeats = 5
	stub, dir := memoryRenderPromptFixture(t, 2+repeats)
	started := make(chan struct{}, 1+repeats)
	release := make(chan struct{})
	lookup := func(context.Context, string) (*pb.MemoryProjectFacts, error) {
		started <- struct{}{}
		<-release // model a filesystem syscall that ignores cancellation
		return &pb.MemoryProjectFacts{Cwd: dir}, nil
	}
	type result struct {
		out, stderr string
		err         error
	}
	var calls sync.WaitGroup
	releaseLookup := sync.OnceFunc(func() { close(release) })
	defer func() {
		releaseLookup()
		calls.Wait()
	}()
	run := func() <-chan result {
		done := make(chan result, 1)
		calls.Go(func() {
			out, stderr, err := runMemoryRenderPrompt(dir, lookup)
			done <- result{out, stderr, err}
		})
		return done
	}
	assertFallback := func(done <-chan result, timeout time.Duration) *pb.RenderMemoryRequest {
		t.Helper()
		select {
		case got := <-done:
			ck.NoError(got.err)
			ck.Eq("rendered prompt", got.out, "hook must write only the RPC's text")
			ck.Eq("", got.stderr)
		case <-time.After(timeout):
			t.Fatal("prompt command still waiting for blocked project lookup")
		}
		select {
		case req := <-stub.requests:
			ck.True(req.GetFacts() == nil, "expected user-only fallback")
			ck.True(req.GetFactsError() != "")
			return req
		default:
			t.Fatal("prompt command completed without a RenderMemory RPC")
			return nil
		}
	}
	first := run()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("project lookup never started")
	}
	ck.Eq(context.DeadlineExceeded.Error(), assertFallback(first, 5*time.Second).GetFactsError())
	for range repeats {
		assertFallback(run(), 2*time.Second)
	}
	ck.Len(started, 0, "repeat calls must not start another blocked worker")

	releaseLookup()
	select {
	case memoryProjectLookupSlot <- struct{}{}:
		<-memoryProjectLookupSlot
	case <-time.After(2 * time.Second):
		t.Fatal("finished lookup did not release its slot")
	}
	out, stderr, err := runMemoryRenderPrompt(dir, lookup)
	ck.NoError(err)
	ck.Eq("rendered prompt", out)
	ck.Eq("", stderr)
	req := <-stub.requests
	ck.Eq(dir, req.GetFacts().GetCwd())
	ck.Eq("", req.GetFactsError())
}

func memoryRenderPromptFixture(t *testing.T, requestCount int) (*memoryRenderCLIStub, string) {
	t.Helper()
	return memoryRenderPromptFixtureWithReply(t, requestCount, nil)
}

func memoryRenderPromptFixtureWithReply(t *testing.T, requestCount int, reply func(*pb.RenderMemoryRequest) (*connect.Response[pb.RenderMemoryResponse], error)) (*memoryRenderCLIStub, string) {
	t.Helper()
	ck := assert.NewAborting(t)
	isolateProfiles(t)
	resetProfileCache()
	t.Setenv(paths.ExecutorName, "")
	t.Setenv("RAFIKI_CHILD_ID", "")
	ck.NoError(os.Unsetenv("RAFIKI_CHILD_ID"))
	dir, err := os.MkdirTemp("", "rafiki-render")
	ck.NoError(err)
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "control.sock")
	stub := &memoryRenderCLIStub{requests: make(chan *pb.RenderMemoryRequest, requestCount), reply: reply}
	route, handler := rafikiv1connect.NewControlHandler(stub)
	serveConnectOnUnixSocket(t, sock, route, handler)
	writeTokenedProfile(t, sock, "rfk_tok")
	return stub, dir
}

func runMemoryRenderPrompt(dir string, lookup memoryProjectLookup) (string, string, error) {
	cmd := newMemoryRenderCmdWithLookup(lookup)
	cmd.SetArgs([]string{"--format", "prompt", "--cwd", dir})
	var out, stderr bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&stderr)
	err := cmd.Execute()
	return out.String(), stderr.String(), err
}
