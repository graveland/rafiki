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
	_, err = run("rm", "-r", "child", "-J")
	ck.NoError(err)
	ck.Eq("child", (<-stub.requests).(*pb.DeleteMemoryTreeRequest).GetPath())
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
	return connect.NewResponse(&pb.DeleteMemoryTreeResponse{Deleted: 1}), nil
}
