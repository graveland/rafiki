// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/proto"

	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/paths"
)

func TestMemoryRenderCLIPreviewProfiles(t *testing.T) {
	c := assert.NewAborting(t)
	stub, dir := memoryRenderPromptFixtureWithReply(t, 10, func(req *pb.RenderMemoryRequest) (*connect.Response[pb.RenderMemoryResponse], error) {
		if req.GetFacts() == nil {
			return connect.NewResponse(&pb.RenderMemoryResponse{Text: "never print probe text", Stats: &pb.MemoryRenderStats{AutoLoadBudgetBytes: 32768}}), nil
		}
		return connect.NewResponse(&pb.RenderMemoryResponse{
			Text: " byte-exact\n", Stats: &pb.MemoryRenderStats{AutoLoadBudgetBytes: 32768, OmittedCount: 5},
			Candidates: []*pb.MemoryProjectCandidate{{Slug: "project", Rule: "mapping", Detail: "fixture\x1b[2K"}},
			Entries:    []*pb.MemoryRenderEntry{{Path: "user.auto-load", Name: memoryCLIEscapedName, Section: "auto-load", Bytes: 15, Omitted: true}},
			Pending:    []*pb.PendingMemory{{Path: "user.auto-load", Name: "pending-only" + memoryCLIEscapedName, Id: "proposal", PendingBody: "pending-metadata"}},
		}), nil
	})
	t.Setenv(paths.ExecutorName, "real-executor")
	child := pb.MemoryPreviewKind_MEMORY_PREVIEW_KIND_CHILD
	interactive := pb.MemoryPreviewKind_MEMORY_PREVIEW_KIND_INTERACTIVE
	for _, tc := range []struct {
		flags   []string
		profile *pb.MemoryPreviewProfile
		pending bool
		section string
	}{
		{nil, nil, false, "all"},
		{[]string{"--preview-child"}, &pb.MemoryPreviewProfile{Kind: child}, false, "all"},
		{[]string{"--preview-child", "--preview-tool="}, &pb.MemoryPreviewProfile{Kind: child, ToolSubset: &pb.MemoryPreviewToolSubset{}}, false, "all"},
		{[]string{"--preview-tool", "memory_get", "--preview-tool", "memory_put", "--include-pending", "--section", "auto-load", "--stats"}, &pb.MemoryPreviewProfile{Kind: interactive, ToolSubset: &pb.MemoryPreviewToolSubset{Names: []string{"memory_get", "memory_put"}}}, true, "auto-load"},
		{[]string{"--format", "prompt"}, nil, false, "all"},
	} {
		out, stderr, err := execMemoryCLI(append([]string{"render", "--cwd", dir}, tc.flags...)...)
		c.NoError(err)
		c.Eq("", stderr)
		expectRenderProbe(t, stub.requests)
		req := nextRenderRequest(t, stub.requests)
		c.Eq(tc.section, req.GetSection())
		c.Eq(tc.pending, req.GetIncludePending())
		c.Eq(dir, req.GetFacts().GetCwd())
		c.Eq("real-executor", req.GetFacts().GetMachineName())
		c.True(proto.Equal(tc.profile, req.GetPreviewProfile()))
		if tc.pending {
			c.True(strings.HasPrefix(out, "Hypothetical approval preview; no changes saved."))
			c.StrContains(out, "\n|  byte-exact\n")
			c.StrContains(out, `user.auto-load/policy\x1b[2K\u202e spoof`)
			c.NotStrContains(out, "\x1b")
			c.NotStrContains(out, "\u202e")
			c.StrContains(out, "Total omissions counted: 5 (more may exist)")
			c.StrContains(out, `Candidate: "mapping" "project" ("fixture\x1b[2K")`)
			c.StrContains(out, "15 bytes (omitted)")
			c.StrContains(out, "pending-only")
		} else {
			c.Eq(" byte-exact\n", out)
		}
		c.NotStrContains(out, "pending-metadata")
	}
	t.Setenv("RAFIKI_CHILD_ID", "managed")
	out, stderr, err := execMemoryCLI("render", "--format", "prompt")
	c.NoError(err)
	c.Eq("", out)
	c.Eq("", stderr)
	for _, flag := range []string{"--stats=false", "--include-pending", "--preview-child=false", "--preview-tool="} {
		out, _, err := execMemoryCLI("render", "--format", "prompt", flag)
		c.ErrorContains(err, "cannot be used with --format prompt")
		c.Eq("", out)
	}
	c.Len(stub.requests, 0)
}

func nextRenderRequest(t *testing.T, requests <-chan *pb.RenderMemoryRequest) *pb.RenderMemoryRequest {
	t.Helper()
	select {
	case req := <-requests:
		return req
	default:
		t.Fatal("missing render request")
		return nil
	}
}

func expectRenderProbe(t *testing.T, requests <-chan *pb.RenderMemoryRequest) {
	t.Helper()
	if got := nextRenderRequest(t, requests); !proto.Equal(got, &pb.RenderMemoryRequest{Section: "auto-load"}) {
		t.Fatalf("preview probe carries more than its selector: %v", got)
	}
}

func TestMemoryRenderCLIAdvancedPreviewRefusesLegacyReceipt(t *testing.T) {
	for _, tc := range []struct {
		name   string
		budget int64
		code   connect.Code
	}{
		{"Phase1a", 0, connect.CodeInvalidArgument},
		{"Wave0", 32768, connect.CodeUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			stub, dir := memoryRenderPromptFixtureWithReply(t, 7, func(req *pb.RenderMemoryRequest) (*connect.Response[pb.RenderMemoryResponse], error) {
				// The existing route can return success even when it ignores
				// additive options. Wave 0 even reports the auto-load budget.
				if req.GetSection() == "auto-load" {
					return nil, connect.NewError(tc.code, errors.New("selector unavailable"))
				}
				return connect.NewResponse(&pb.RenderMemoryResponse{
					Text: "legacy interactive text", Project: "legacy project",
					Problems: []string{"legacy diagnostic"}, Stats: &pb.MemoryRenderStats{BudgetBytes: 49152, AutoLoadBudgetBytes: tc.budget},
				}), nil
			})
			for _, flag := range []string{"--include-pending", "--preview-child", "--preview-tool=", "--preview-tool=memory_get"} {
				out, stderr, err := execMemoryCLI("render", "--cwd", dir, "--stats", flag)
				c.ErrorContains(err, "could not verify advanced memory preview support")
				c.Eq("", out, "must not print legacy text or diagnostic metadata")
				c.Eq("", stderr)
				expectRenderProbe(t, stub.requests)
			}
			out, stderr, err := execMemoryCLI("render", "--cwd", dir)
			c.NoError(err)
			c.Eq("legacy interactive text", out)
			c.Eq("", stderr)
			c.Eq("all", nextRenderRequest(t, stub.requests).GetSection())

			// An otherwise-default render is no longer legacy-safe once the local
			// executor is known, including when called as a prompt hook.
			t.Setenv(paths.ExecutorName, "known-executor")
			out, stderr, err = execMemoryCLI("render", "--cwd", dir)
			c.ErrorContains(err, "could not verify advanced memory preview support")
			c.Eq("", out)
			c.Eq("", stderr)
			expectRenderProbe(t, stub.requests)
			out, stderr, err = execMemoryCLI("render", "--cwd", dir, "--format", "prompt")
			c.NoError(err)
			c.Eq("", out)
			c.StrContains(stderr, "could not verify advanced memory preview support")
			expectRenderProbe(t, stub.requests)
			c.Len(stub.requests, 0)
		})
	}
}

func TestMemoryRenderCLIPreviewProofAndAuthority(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		probeStats, renderStats *pb.MemoryRenderStats
		renderCode              connect.Code
		wantError               string
	}{
		{name: "missing probe marker", wantError: "did not acknowledge"},
		{name: "zero probe marker", probeStats: &pb.MemoryRenderStats{}, wantError: "did not acknowledge"},
		{name: "missing render marker", probeStats: &pb.MemoryRenderStats{AutoLoadBudgetBytes: 32768}, wantError: "did not acknowledge"},
		{name: "pending authority denied", probeStats: &pb.MemoryRenderStats{AutoLoadBudgetBytes: 32768}, renderCode: connect.CodePermissionDenied, wantError: "named user required"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := assert.NewAborting(t)
			stub, dir := memoryRenderPromptFixtureWithReply(t, 2, func(req *pb.RenderMemoryRequest) (*connect.Response[pb.RenderMemoryResponse], error) {
				stats := tc.probeStats
				if req.GetIncludePending() {
					if tc.renderCode != 0 {
						return nil, connect.NewError(tc.renderCode, errors.New("named user required"))
					}
					stats = tc.renderStats
				}
				return connect.NewResponse(&pb.RenderMemoryResponse{Text: "never print", Stats: stats, Problems: []string{"never print problems"}, Pending: []*pb.PendingMemory{{Id: "never show"}}}), nil
			})
			out, stderr, err := execMemoryCLI("render", "--cwd", dir, "--include-pending", "--stats")
			c.ErrorContains(err, tc.wantError)
			c.Eq("", out)
			c.Eq("", stderr)
			expectRenderProbe(t, stub.requests)
			if tc.probeStats.GetAutoLoadBudgetBytes() != 0 {
				c.True(nextRenderRequest(t, stub.requests).GetIncludePending())
			}
			c.Len(stub.requests, 0)
		})
	}
}

func TestMemoryRenderCLIEscapesDiagnosticsButNotRawRender(t *testing.T) {
	c := assert.NewAborting(t)
	const unsafe = "before\x1b[1A\x1b[2K\r\t\u009b\u202e\U000e0061\u200b\u034f\ufe0f\n after 世界\n\n" +
		`literal \x1b[2K` + "\n" + `Pending: "fake/path" ("fake-id", put)` + "\nTotal bytes: 1 / 49152\n"
	stub, dir := memoryRenderPromptFixtureWithReply(t, 5, func(req *pb.RenderMemoryRequest) (*connect.Response[pb.RenderMemoryResponse], error) {
		resp := &pb.RenderMemoryResponse{Text: unsafe, Stats: &pb.MemoryRenderStats{AutoLoadBudgetBytes: 32768, TotalBytes: int64(len(unsafe))}}
		if req.GetIncludePending() {
			resp.Pending = []*pb.PendingMemory{{Id: "proposal", Path: "user.auto-load", Name: `actual "quoted" \x1b`, PendingBody: unsafe}}
		}
		return connect.NewResponse(resp), nil
	})
	for _, tc := range []struct {
		flags   []string
		heading string
	}{
		{[]string{"--stats"}, "Escaped display;"},
		{[]string{"--include-pending"}, "Hypothetical approval preview;"},
	} {
		out, stderr, err := execMemoryCLI(append([]string{"render", "--cwd", dir}, tc.flags...)...)
		c.NoError(err)
		c.Eq("", stderr)
		c.True(strings.HasPrefix(out, tc.heading))
		c.StrContains(out, "Escaped display; rendered lines start with |. Byte counts and review proofs refer to the original bytes.\n"+
			`| before\x1b[1A\x1b[2K\r\t\u009b\u202e\U000e0061\u200b\u034f\ufe0f`+"\n|  after 世界\n| \n"+
			`| literal \\x1b[2K`+"\n"+`| Pending: "fake/path" ("fake-id", put)`+"\n| Total bytes: 1 / 49152\n| \n\n")
		for _, bad := range []string{"\x1b", "\r", "\t", "\u009b", "\u202e", "\U000e0061", "\u200b", "\u034f", "\ufe0f"} {
			c.NotStrContains(out, bad)
		}
		if tc.flags[0] == "--stats" {
			c.StrContains(out, fmt.Sprintf("\nTotal bytes: %d / 0\n", len(unsafe)))
			c.NotStrContains(out, "\nPending:")
		} else {
			c.True(strings.HasSuffix(out, "\n"+`Pending: "user.auto-load/actual \"quoted\" \\x1b" ("proposal", save)`+"\n"))
			c.NotStrContains(out, "\nTotal bytes:")
		}
		c.NotStrContains(out, "\nPending: \"fake/path\"")
		c.NotStrContains(out, "\nTotal bytes: 1 / 49152")
	}
	for _, flags := range [][]string{nil, {"--format", "prompt"}} {
		out, stderr, err := execMemoryCLI(append([]string{"render", "--cwd", dir}, flags...)...)
		c.NoError(err)
		c.Eq("", stderr)
		c.Eq(unsafe, out)
	}
	c.Len(stub.requests, 5)
}

func TestMemoryRenderCLIGathersSanitizedMalformedRemote(t *testing.T) {
	c := assert.NewAborting(t)
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	cwd := t.TempDir()
	for _, args := range [][]string{
		{"init", "-q"},
		{"remote", "add", "malformed", "https://private-user:private-password@broken.invalid/org/../repo?key=private-token"},
		{"remote", "add", "local", "relative/path:with-colon"},
		{"remote", "add", "alternate", "https://valid-user:valid-password@valid.invalid/org/repo?key=valid-token"},
	} {
		cmd := exec.CommandContext(t.Context(), "git", args...)
		cmd.Dir = cwd
		c.NoError(cmd.Run(), "prepare Git facts fixture")
	}
	facts, err := gatherMemoryProjectFacts(t.Context(), cwd)
	c.NoError(err)
	wire, err := proto.Marshal(facts)
	c.NoError(err)
	decoded := new(pb.MemoryProjectFacts)
	c.NoError(proto.Unmarshal(wire, decoded))
	c.Eq(2, len(decoded.GetRemotes()))
	c.Eq("", decoded.Remotes[0].GetName())
	c.Eq("", decoded.Remotes[0].GetUrl())
	c.Eq("alternate", decoded.Remotes[1].GetName())
	c.Eq("https://valid.invalid/org/repo", decoded.Remotes[1].GetUrl())
	for _, marker := range []string{"broken.invalid", "private-", "valid-user", "valid-password", "valid-token", "relative/path"} {
		c.NotStrContains(string(wire), marker)
	}
}
