// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/gen/rafiki/v1/rafikiv1connect"
)

func TestMemoryCLIFlags(t *testing.T) {
	ck := assert.NewAborting(t)
	isolateProfiles(t)
	resetProfileCache()
	dir, err := os.MkdirTemp("", "rafiki-memory")
	ck.NoError(err)
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "controller.sock")
	stub := &memoryCLIStub{requests: make(chan any, 1)}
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
	out, err := run("put", "project", "note", "--body", "body", "--meta", `{"x":1}`, "--expect-version", "0", "--valid-until", "2027-01-02T03:04:05Z", "-J")
	ck.NoError(err, "%s", out)
	put, ok := (<-stub.requests).(*pb.PutMemoryRequest)
	ck.Eq(true, ok)
	ck.NotNil(put.ExpectVersion)
	ck.Eq(int64(0), put.GetExpectVersion())
	ck.Eq(time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC), put.GetValidUntil().AsTime())
	ck.Eq(`{"x":1}`, put.GetMetaJson())
	var saved pb.PutMemoryResponse
	ck.NoError(protojson.Unmarshal([]byte(out), &saved))
	ck.Eq(int64(7), saved.GetMemory().GetVersion())
	_, err = run("put", "project", "note", "--body", "body")
	ck.NoError(err)
	put = (<-stub.requests).(*pb.PutMemoryRequest)
	ck.Eq((*int64)(nil), put.ExpectVersion)
	ck.Eq(false, put.GetValidUntil().IsValid())
	_, err = run("tree", "child", "--depth", "3", "--omit-body", "-j")
	ck.NoError(err)
	tree := (<-stub.requests).(*pb.MemoryTreeRequest)
	ck.Eq("child", tree.GetPath())
	ck.Eq(int32(3), tree.GetDepth())
	ck.Eq(true, tree.GetOmitBody())
	_, err = run("edit", "child.legacy", "note", "--old", "delete this", "--new=", "-j")
	ck.NoError(err)
	edit := (<-stub.requests).(*pb.EditMemoryRequest)
	ck.Eq("child.legacy", edit.GetPath())
	ck.Eq("note", edit.GetName())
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
		{[]string{"mv", "from.path", "from-name", "to.path", "to-name"}, &pb.MoveMemoryRequest{FromPath: "from.path", FromName: "from-name", ToPath: "to.path", ToName: "to-name"}},
		{[]string{"cp", "other.path", "other-name", "copy.path", "copy-name"}, &pb.CopyMemoryRequest{FromPath: "other.path", FromName: "other-name", ToPath: "copy.path", ToName: "copy-name"}},
		{[]string{"append", "path", "name", "body"}, &pb.AppendMemoryRequest{Path: "path", Name: "name", Text: "body"}},
		{[]string{"verify", "verify.path", "verify-name"}, &pb.VerifyMemoryRequest{Path: "verify.path", Name: "verify-name"}},
		{[]string{"paths", "my.prefix", "--depth=2"}, &pb.MemoryPathsRequest{Prefix: "my.prefix", Depth: 2}},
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

func (s *memoryCLIStub) PutMemory(_ context.Context, req *connect.Request[pb.PutMemoryRequest]) (*connect.Response[pb.PutMemoryResponse], error) {
	s.requests <- req.Msg
	return connect.NewResponse(&pb.PutMemoryResponse{Memory: &pb.MemoryRow{Path: req.Msg.GetPath(), Name: req.Msg.GetName(), Version: 7}}), nil
}

func (s *memoryCLIStub) MemoryTree(_ context.Context, req *connect.Request[pb.MemoryTreeRequest]) (*connect.Response[pb.MemoryTreeResponse], error) {
	s.requests <- req.Msg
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
	return connect.NewResponse(&pb.MemoryPathsResponse{}), nil
}
