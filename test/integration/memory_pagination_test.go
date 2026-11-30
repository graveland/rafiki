// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"os"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

func TestMemoryRPCPagedInspectionAndAdmission(t *testing.T) {
	ck := assert.NewAborting(t)
	d, dumps := bootMCPChildDaemon(t)
	owner, foreign := d.createMCPUser(t), d.createMCPUser(t)
	user := mcpConnect(t, d.proxyURL, owner)
	child := mcpSpawnClaudeChild(t, user, "memory-paged-admission")
	env := waitClaudeDump(t, d, dumps, child)
	childToken, bootToken := env.envValue("RAFIKI_MCP_TOKEN"), env.envValue("ANTHROPIC_AUTH_TOKEN")
	ck.NotEq("", childToken)
	ck.NotEq("", bootToken)
	ctx := t.Context()
	pool := openPool(t, os.Getenv("RAFIKI_TEST_DSN"))
	defer pool.Close()
	client := d.connectClient()
	cutoff := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	stale := cutoff.Add(-time.Hour)
	put := func(token, path, name string, verifyAt time.Time) *pb.MemoryRow {
		res, err := client.PutMemory(ctx, authorize(token, connect.NewRequest(&pb.PutMemoryRequest{
			Path: path, Name: name, Body: "first\nsecond", ValidUntil: timestamppb.New(stale),
		})))
		ck.NoError(err)
		row := res.Msg.GetMemory()
		_, err = pool.Exec(ctx, `UPDATE conversations.memory SET verified_at=$1 WHERE id=$2::uuid`, verifyAt, row.GetId())
		ck.NoError(err)
		return row
	}
	first := put(owner, "paged", "first", stale)
	second := put(owner, "paged.branch.deep", "second", stale)
	put(owner, "paged", "excluded", cutoff)
	foreignRow := put(foreign, "paged.branch.deep", "second", stale)
	call := func(token string, req *pb.MemoryTreeRequest) (*pb.MemoryTreeResponse, error) {
		resp, err := client.MemoryTree(ctx, authorize(token, connect.NewRequest(req)))
		if err != nil {
			return nil, err
		}
		return resp.Msg, nil
	}
	req := &pb.MemoryTreeRequest{Path: "paged", Limit: 1, OmitBody: true, ExpiredOnly: true, UnverifiedSince: timestamppb.New(cutoff), UnreadSince: timestamppb.New(cutoff)}
	_, err := call(bootToken, req)
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
	page, err := call(childToken, req)
	ck.NoError(err)
	ck.Len(page.GetMemories(), 1)
	ck.Eq(first.GetId(), page.GetMemories()[0].GetId())
	ck.Eq("first", page.GetMemories()[0].GetBody())
	ck.NotEq("", page.GetNextPageToken())
	req.PageToken = page.GetNextPageToken()
	_, err = call(foreign, req)
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "other owner cannot continue this page")
	page, err = call(owner, req)
	ck.NoError(err, "child and user share the owner query")
	ck.Len(page.GetMemories(), 1)
	ck.Eq(second.GetId(), page.GetMemories()[0].GetId())
	ck.Eq("", page.GetNextPageToken())
	ck.Nil(page.GetMemories()[0].GetReadAt())
	for _, bad := range []*pb.MemoryTreeRequest{
		{Path: "paged", PageToken: "bad"}, {Path: "paged", Limit: 201},
		{Path: "paged", UnverifiedSince: &timestamppb.Timestamp{Seconds: 253402300800}},
		{Path: "paged", UnreadSince: &timestamppb.Timestamp{Nanos: -1}},
	} {
		_, err = call(owner, bad)
		ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err))
	}
	_, err = client.GetMemory(ctx, authorize(bootToken, connect.NewRequest(&pb.GetMemoryRequest{Path: "paged", Name: "first"})))
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
	get := func(token, path, name string) *pb.MemoryRow {
		res, err := client.GetMemory(ctx, authorize(token, connect.NewRequest(&pb.GetMemoryRequest{Path: path, Name: name})))
		ck.NoError(err)
		return res.Msg.GetMemory()
	}
	readAt := func(id string) *time.Time {
		var got *time.Time
		ck.NoError(pool.QueryRow(ctx, `SELECT read_at FROM conversations.memory WHERE id=$1::uuid`, id).Scan(&got))
		return got
	}
	ck.Nil(get(childToken, "paged", "first").GetReadAt(), "Control returns the unset timestamp")
	ck.Eq(foreignRow.GetId(), get(foreign, "paged.branch.deep", "second").GetId())
	ck.Nil(readAt(first.GetId()), "Control GetMemory wrote nothing")
	ck.Nil(readAt(second.GetId()), "Control MemoryTree wrote nothing")
	_, err = client.RecallContext(ctx, authorize(owner, connect.NewRequest(&pb.RecallContextRequest{Id: "m:" + first.GetId()})))
	ck.NoError(err)
	ck.Nil(readAt(first.GetId()), "Control RecallContext is also inspection")
	mcp := mcpConnect(t, d.proxyURL, childToken)
	for _, tool := range []string{"memory_get", "memory_read", "recall_context"} {
		_, err := pool.Exec(ctx, `UPDATE conversations.memory SET read_at=$1 WHERE id=$2::uuid`, stale, first.GetId())
		ck.NoError(err)
		ck.Eq(stale, get(owner, "paged", "first").GetReadAt().AsTime(), "Control leaves a stale timestamp untouched")
		args := map[string]any{"path": "paged", "name": "first"}
		if tool == "recall_context" {
			args = map[string]any{"id": "m:" + first.GetId()}
		}
		mcpOK(t, mcp, tool, args)
		bumped := readAt(first.GetId())
		ck.NotNil(bumped, tool)
		ck.True(bumped.After(stale), tool)
		mcpOK(t, mcp, tool, args)
		ck.EqDeep(bumped, readAt(first.GetId()), "agent bumps are throttled: %s", tool)
	}
}

func TestMemoryRPCMoveExpectSourceID(t *testing.T) {
	ck := assert.NewAborting(t)
	d, _ := bootMCPChildDaemon(t)
	owner, writer := d.createMCPUser(t), d.createMCPUser(t)
	ctx := t.Context()
	client := d.connectClient()
	put := func(token, body string) *pb.MemoryRow {
		res, err := client.PutMemory(ctx, authorize(token, connect.NewRequest(&pb.PutMemoryRequest{Path: "moves", Name: "src", Body: body})))
		ck.NoError(err)
		return res.Msg.GetMemory()
	}
	armed := put(owner, "old")
	foreign := put(writer, "foreign")
	_, err := client.DeleteMemory(ctx, authorize(owner, connect.NewRequest(&pb.DeleteMemoryRequest{Path: "moves", Name: "src"})))
	ck.NoError(err)
	replacement := put(owner, "replacement")
	ck.NotEq(armed.GetId(), replacement.GetId())
	move := func(id string) (*pb.MoveMemoryResponse, error) {
		res, err := client.MoveMemory(ctx, authorize(owner, connect.NewRequest(&pb.MoveMemoryRequest{FromPath: "moves", FromName: "src", ToPath: "moves", ToName: "dst", ExpectSourceId: &id})))
		if err != nil {
			return nil, err
		}
		return res.Msg, nil
	}
	for _, id := range []string{armed.GetId(), foreign.GetId()} {
		_, err := move(id)
		ck.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err))
	}
	_, err = move("")
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err))
	res, err := move(replacement.GetId())
	ck.NoError(err, "failed moves did not tombstone the replacement or occupy the destination")
	ck.Eq("replacement", res.GetMemory().GetBody())
	_, err = move(replacement.GetId())
	ck.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "a guarded missing source changed")
}

func TestMemoryPaginationProtoRoundTrip(t *testing.T) {
	ck := assert.NewAborting(t)
	req := &pb.MemoryTreeRequest{Path: "p", Depth: 2, OmitBody: true, Limit: 200, PageToken: "opaque", ExpiredOnly: true,
		UnverifiedSince: &timestamppb.Timestamp{}, UnreadSince: &timestamppb.Timestamp{Seconds: 42, Nanos: 1234}}
	resp := &pb.MemoryTreeResponse{Memories: []*pb.MemoryRow{{Id: "row"}}, NextPageToken: "next"}
	move := &pb.MoveMemoryRequest{FromPath: "p", FromName: "n", ToPath: "q", ToName: "n", ExpectSourceId: new("")}
	for _, m := range []proto.Message{req, resp, move, &pb.MoveMemoryRequest{}} {
		data, err := proto.Marshal(m)
		ck.NoError(err)
		got := m.ProtoReflect().New().Interface()
		ck.NoError(proto.Unmarshal(data, got))
		ck.True(proto.Equal(m, got), "binary: want %v, got %v", m, got)
		wireJSON, err := protojson.Marshal(m)
		ck.NoError(err)
		got = m.ProtoReflect().New().Interface()
		ck.NoError(protojson.Unmarshal(wireJSON, got))
		ck.True(proto.Equal(m, got), "JSON: want %v, got %v", m, got)
	}
}
