// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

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
	_, err = call(owner, req)
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "same owner, different visibility class")
	changed := proto.CloneOf(req)
	changed.UnreadSince = nil
	_, err = call(childToken, changed)
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "filter changed")
	req.Limit = 2
	page, err = call(childToken, req)
	ck.NoError(err, "same child may resize the page")
	ck.Len(page.GetMemories(), 1)
	ck.Eq(second.GetId(), page.GetMemories()[0].GetId())
	ck.Eq("", page.GetNextPageToken())
	ck.Nil(page.GetMemories()[0].GetReadAt())
	// A real identity anchor under the queried prefix is visible only on Control
	// as a named human. Use an ordinary first row as the cursor boundary.
	anchor := putPagingIdentity(t, d, owner, "demo")
	ordinary := put(owner, "projects.demo", "first", stale)
	visibility := &pb.MemoryTreeRequest{Path: "projects.demo", Limit: 1}
	visible, err := call(owner, visibility)
	ck.NoError(err)
	ck.Len(visible.GetMemories(), 1)
	ck.Eq(ordinary.GetId(), visible.GetMemories()[0].GetId())
	ck.NotEq("", visible.GetNextPageToken())
	visibility.PageToken = visible.GetNextPageToken()
	_, err = call(foreign, visibility)
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "different human owner")
	_, err = call(childToken, visibility)
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "human cursor refused to same-owner child")
	visible, err = call(owner, visibility)
	ck.NoError(err)
	ck.Len(visible.GetMemories(), 1)
	ck.Eq(anchor.GetId(), visible.GetMemories()[0].GetId())
	ck.Eq("", visible.GetNextPageToken())
	visibility.PageToken = ""
	visible, err = call(childToken, visibility)
	ck.NoError(err)
	ck.Len(visible.GetMemories(), 1)
	ck.Eq(ordinary.GetId(), visible.GetMemories()[0].GetId())
	ck.Eq("", visible.GetNextPageToken(), "anchor is absent from child results")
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
	ck.Nil(readAt(first.GetId()), "user RecallContext is inspection")
	_, err = client.GetMemory(ctx, connect.NewRequest(&pb.GetMemoryRequest{Path: "paged", Name: "first"}))
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "anonymous unix caller has no memory owner")
	_, err = client.RecallContext(ctx, connect.NewRequest(&pb.RecallContextRequest{Id: "m:" + first.GetId()}))
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err))
	ck.Nil(readAt(first.GetId()), "anonymous unix inspection never wrote")
	_, err = client.RecallContext(ctx, authorize(childToken, connect.NewRequest(&pb.RecallContextRequest{Id: "m:" + first.GetId()})))
	ck.NoError(err)
	childRead := readAt(first.GetId())
	ck.NotNil(childRead, "child credential over the mounted socket bumps")
	_, err = client.RecallContext(ctx, authorize(childToken, connect.NewRequest(&pb.RecallContextRequest{Id: "m:" + first.GetId()})))
	ck.NoError(err)
	ck.EqDeep(childRead, readAt(first.GetId()), "throttled on the mounted route")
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

// seedOversizedMemory installs a pre-cap fixture without leaving its trigger disabled.
func seedOversizedMemory(t *testing.T, exemplarID, path, name string) int {
	t.Helper()
	ck := assert.NewAborting(t)
	ctx := t.Context()
	pool := openPool(t, os.Getenv("RAFIKI_TEST_DSN"))
	defer pool.Close()
	tx, err := pool.Begin(ctx)
	ck.NoError(err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, `ALTER TABLE conversations.memory DISABLE TRIGGER memory_body_cap`)
	ck.NoError(err)
	body := "first line\n" + strings.Repeat("é", 1600000)
	tag, err := tx.Exec(ctx, `INSERT INTO conversations.memory (owner_user_id,path,name,body) SELECT owner_user_id,$2::ltree,$3,$4 FROM conversations.memory WHERE id=$1::uuid`, exemplarID, path, name, body)
	ck.NoError(err)
	ck.Eq(int64(1), tag.RowsAffected())
	_, err = tx.Exec(ctx, `ALTER TABLE conversations.memory ENABLE TRIGGER memory_body_cap`)
	ck.NoError(err)
	ck.NoError(tx.Commit(ctx))
	return len(body)
}

func TestMemoryRPCLegacyCallerAndOversizedPage(t *testing.T) {
	ck := assert.NewAborting(t)
	d, _ := bootMCPChildDaemon(t)
	token := d.createMCPUser(t)
	ctx := t.Context()
	c := d.connectClient()
	seed, err := c.PutMemory(ctx, authorize(token, connect.NewRequest(&pb.PutMemoryRequest{Path: "legacy_page", Name: "a", Body: "small"})))
	ck.NoError(err)
	size := seedOversizedMemory(t, seed.Msg.GetMemory().GetId(), "legacy_page", "b")
	pool := openPool(t, os.Getenv("RAFIKI_TEST_DSN"))
	defer pool.Close()
	_, err = pool.Exec(ctx, `INSERT INTO conversations.memory (owner_user_id,path,name,body) SELECT owner_user_id,'legacy_page',to_char(n,'FM000'),'tail' FROM conversations.memory CROSS JOIN generate_series(1,201) n WHERE id=$1::uuid`, seed.Msg.GetMemory().GetId())
	ck.NoError(err)
	call := func(req *pb.MemoryTreeRequest) *pb.MemoryTreeResponse {
		res, err := c.MemoryTree(ctx, authorize(token, connect.NewRequest(req)))
		ck.NoError(err)
		return res.Msg
	}
	old := call(&pb.MemoryTreeRequest{Path: "legacy_page"})
	ck.Len(old.GetMemories(), 203)
	ck.Eq("", old.GetNextPageToken())
	ck.Eq(size, len(old.GetMemories()[202].GetBody()))
	ck.False(old.GetMemories()[202].GetTruncated())
	// Move a tail row after the legacy row so the marked page has a continuation.
	_, err = c.PutMemory(ctx, authorize(token, connect.NewRequest(&pb.PutMemoryRequest{Path: "legacy_page", Name: "c", Body: "after"})))
	ck.NoError(err)
	req := &pb.MemoryTreeRequest{Path: "legacy_page", Limit: 200}
	page := call(req)
	ck.Len(page.GetMemories(), 200)
	req.PageToken = page.GetNextPageToken()
	req.Limit = 3
	page = call(req)
	ck.Len(page.GetMemories(), 3)
	big := page.GetMemories()[2]
	ck.Eq("b", big.GetName())
	ck.True(big.GetTruncated())
	ck.Eq(int32(size), big.GetSize())
	ck.Eq("first line", big.GetBody())
	ck.StrContains(big.GetTruncationHint(), "GetMemory")
	ck.NotEq("", page.GetNextPageToken())
	req.PageToken = page.GetNextPageToken()
	page = call(req)
	ck.Len(page.GetMemories(), 1)
	ck.Eq("c", page.GetMemories()[0].GetName())
	ck.Eq("", page.GetNextPageToken())
	full, err := c.GetMemory(ctx, authorize(token, connect.NewRequest(&pb.GetMemoryRequest{Path: "legacy_page", Name: "b"})))
	ck.NoError(err)
	ck.Eq(size, len(full.Msg.GetMemory().GetBody()))
	ck.False(full.Msg.GetMemory().GetTruncated())
}

func TestMemoryMCPOutlineSQLCountOwnerAndDepth(t *testing.T) {
	ck := assert.NewAborting(t)
	d, dumps := bootMCPChildDaemon(t)
	token, foreign := d.createMCPUser(t), d.createMCPUser(t)
	child := mcpSpawnClaudeChild(t, mcpConnect(t, d.proxyURL, token), "outline-sql")
	sess := mcpConnect(t, d.proxyURL, waitClaudeDump(t, d, dumps, child).envValue("RAFIKI_MCP_TOKEN"))
	ctx := t.Context()
	c := d.connectClient()
	pool := openPool(t, os.Getenv("RAFIKI_TEST_DSN"))
	defer pool.Close()
	for _, who := range []string{token, foreign} {
		seed, err := c.PutMemory(ctx, authorize(who, connect.NewRequest(&pb.PutMemoryRequest{Path: "outline", Name: "anchor", Body: "start"})))
		ck.NoError(err)
		path, n := "outline.child", 2100
		if who == foreign {
			n = 13
		}
		_, err = pool.Exec(ctx, `INSERT INTO conversations.memory (owner_user_id,path,name,body) SELECT owner_user_id,$2::ltree,to_char(n,'FM0000'),$3 FROM conversations.memory CROSS JOIN generate_series(1,$4) n WHERE id=$1::uuid`, seed.Msg.GetMemory().GetId(), path, strings.Repeat("界", 130)+"\nHIDDEN", n)
		ck.NoError(err)
	}
	putRecallMemory(t, c, ctx, token, "outline.child.deep", "excluded", "deep")
	text := mcpOK(t, sess, "memory_tree", map[string]any{"path": "outline", "depth": 1})
	kept := strings.Count(text, "\n")
	ck.True(utf8.RuneCountInString(text) <= 20000)
	ck.StrContains(text, "outline/anchor")
	ck.StrContains(text, "outline.child/0001 (397 bytes, v1): "+strings.Repeat("界", 120)+"\n")
	ck.True(strings.HasSuffix(text, fmt.Sprintf("(%d more memories under outline; call memory_tree on a narrower path or use memory_paths)", 2101-kept)))
}

func putPagingIdentity(t *testing.T, d *daemon, owner, slug string) *pb.MemoryRow {
	t.Helper()
	res, err := d.connectClient().PutProjectIdentity(t.Context(), authorize(owner, connect.NewRequest(&pb.PutProjectIdentityRequest{
		Slug: slug, Dirs: []string{"*:/fixture/demo"},
	})))
	assert.NewAborting(t).NoError(err)
	return res.Msg.GetMemory()
}

func TestMemoryRPCPagedChildrenAdmission(t *testing.T) {
	ck := assert.NewAborting(t)
	d, dumps := bootMCPChildDaemon(t)
	owner, foreign := d.createMCPUser(t), d.createMCPUser(t)
	child := mcpSpawnClaudeChild(t, mcpConnect(t, d.proxyURL, owner), "memory-paged-children")
	env := waitClaudeDump(t, d, dumps, child)
	client := d.connectClient()
	ctx := t.Context()
	put := func(token, path, name string) *pb.MemoryRow {
		res, err := client.PutMemory(ctx, authorize(token, connect.NewRequest(&pb.PutMemoryRequest{
			Path: path, Name: name, Body: "preview\nfull",
		})))
		ck.NoError(err)
		return res.Msg.GetMemory()
	}
	put(owner, "p.a.deep", "first")
	deep := put(owner, "p.a.deep.deeper", "second")
	put(owner, "p.b.only", "third")
	direct := put(owner, "p", "a")
	last := put(owner, "p", "b")
	put(foreign, "p.a.foreign", "private")
	put(foreign, "foreign.only", "private root")
	call := func(token string, req *pb.MemoryPathsRequest) (*pb.MemoryPathsResponse, error) {
		resp, err := client.MemoryPaths(ctx, authorize(token, connect.NewRequest(req)))
		if err != nil {
			return nil, err
		}
		return resp.Msg, nil
	}
	childToken, bootToken := env.envValue("RAFIKI_MCP_TOKEN"), env.envValue("ANTHROPIC_AUTH_TOKEN")
	ck.NotEq("", childToken)
	ck.NotEq("", bootToken)
	req := &pb.MemoryPathsRequest{Children: true, IncludeMemories: true, Limit: 1}
	_, err := call(bootToken, req)
	ck.Eq(connect.CodePermissionDenied, connect.CodeOf(err))
	_, err = client.MemoryPaths(ctx, connect.NewRequest(req))
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err))
	root, err := call(childToken, req)
	ck.NoError(err)
	ck.Len(root.GetPaths(), 1)
	ck.Eq("p", root.GetPaths()[0].GetPath())
	ck.Eq(int32(5), root.GetPaths()[0].GetMemories())
	ck.Eq("", root.GetNextPageToken())

	req.Prefix = "p"
	first, err := call(childToken, req)
	ck.NoError(err)
	ck.Len(first.GetPaths(), 1)
	ck.Empty(first.GetMemories())
	branch := first.GetPaths()[0]
	ck.Eq("p.a", branch.GetPath())
	ck.Eq(int32(2), branch.GetMemories())
	ck.Eq(int32(0), branch.GetTasks())
	ck.Eq(deep.GetUpdatedAt().AsTime(), branch.GetUpdatedAt().AsTime())
	ck.NotEq("", first.GetNextPageToken())
	req.PageToken = first.GetNextPageToken()
	_, err = call(owner, req)
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "same owner, different visibility class")
	for _, changed := range []*pb.MemoryPathsRequest{
		{Prefix: "p.a", Children: true, IncludeMemories: true},
		{Prefix: "p", Children: true},
		{Prefix: "p", Depth: 1},
	} {
		changed.PageToken = req.PageToken
		_, err = call(childToken, changed)
		ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "cursor cannot change query: %v", changed)
	}
	req.Limit = 2
	second, err := call(childToken, req)
	ck.NoError(err)
	ck.Len(second.GetPaths(), 1)
	ck.Eq("p.b", second.GetPaths()[0].GetPath())
	ck.Len(second.GetMemories(), 1)
	ck.Eq(direct.GetId(), second.GetMemories()[0].GetId())
	ck.Eq("preview", second.GetMemories()[0].GetBody())
	ck.NotEq("", second.GetNextPageToken())
	req.PageToken = second.GetNextPageToken()
	end, err := call(childToken, req)
	ck.NoError(err)
	ck.Empty(end.GetPaths())
	ck.Len(end.GetMemories(), 1)
	ck.Eq(last.GetId(), end.GetMemories()[0].GetId())
	ck.Eq("", end.GetNextPageToken())

	// One tokenless expansion can return paths and leaves together. The
	// token continues from the last leaf, not the last path in that page.
	req.Limit, req.PageToken = 3, ""
	mixed, err := call(owner, req)
	ck.NoError(err)
	ck.Len(mixed.GetPaths(), 2)
	ck.Len(mixed.GetMemories(), 1)
	ck.Eq(direct.GetId(), mixed.GetMemories()[0].GetId())
	ck.NotEq("", mixed.GetNextPageToken())
	req.PageToken = mixed.GetNextPageToken()
	_, err = call(foreign, req)
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "different human owner")
	_, err = call(childToken, req)
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "human cursor refused to same-owner child")
	leafPage, err := call(owner, req)
	ck.NoError(err)
	ck.Empty(leafPage.GetPaths())
	ck.Len(leafPage.GetMemories(), 1)
	ck.Eq(last.GetId(), leafPage.GetMemories()[0].GetId())
	ck.Eq("", leafPage.GetNextPageToken())

	anchor := putPagingIdentity(t, d, owner, "demo")
	note := put(owner, "projects.demo", "note")
	put(owner, "projects.demo.notes", "nested")
	for _, actor := range []struct {
		token string
		ids   []string
	}{{owner, []string{anchor.GetId(), note.GetId()}}, {childToken, []string{note.GetId()}}} {
		level, err := call(actor.token, &pb.MemoryPathsRequest{Prefix: "projects", Children: true})
		ck.NoError(err)
		ck.Len(level.GetPaths(), 1)
		ck.Eq("projects.demo", level.GetPaths()[0].GetPath())
		ck.Eq(int32(len(actor.ids)+1), level.GetPaths()[0].GetMemories(), "anchor affects the human aggregate only")
		leaves, err := call(actor.token, &pb.MemoryPathsRequest{Prefix: "projects.demo", Children: true, IncludeMemories: true})
		ck.NoError(err)
		ck.Len(leaves.GetMemories(), len(actor.ids))
		for i, id := range actor.ids {
			ck.Eq(id, leaves.GetMemories()[i].GetId())
		}
		ck.Eq("", leaves.GetNextPageToken())
	}

	legacy, err := call(owner, &pb.MemoryPathsRequest{Prefix: "p"})
	ck.NoError(err)
	ck.Len(legacy.GetPaths(), 4)
	ck.Eq("p", legacy.GetPaths()[0].GetPath())
	ck.Eq(int32(2), legacy.GetPaths()[0].GetMemories())
	ck.Eq("", legacy.GetNextPageToken())
	ck.Empty(legacy.GetMemories())
	remove := func(path string, confirmed int32) *pb.DeleteMemoryTreeResponse {
		res, err := client.DeleteMemoryTree(ctx, authorize(owner, connect.NewRequest(&pb.DeleteMemoryTreeRequest{
			Path: path, ExpectCount: &confirmed,
		})))
		ck.NoError(err)
		return res.Msg
	}
	get := func(token, path, name string) error {
		_, err := client.GetMemory(ctx, authorize(token, connect.NewRequest(&pb.GetMemoryRequest{Path: path, Name: name})))
		return err
	}

	// The selected child row gives a valid count even with no direct memories.
	deepOnly := second.GetPaths()[0]
	ck.Eq(int32(1), deepOnly.GetMemories())
	deleted := remove(deepOnly.GetPath(), deepOnly.GetMemories())
	ck.Nil(deleted.ActualCount)
	ck.Eq(deepOnly.GetMemories(), deleted.GetDeleted())
	ck.Eq(connect.CodeNotFound, connect.CodeOf(get(owner, "p.b.only", "third")))

	// The live count changed after the listing. A mismatch removes nothing.
	put(owner, "p.a.deep.new", "added after browsing")
	mismatch := remove(branch.GetPath(), branch.GetMemories())
	ck.NotNil(mismatch.ActualCount)
	ck.Eq(int64(3), mismatch.GetActualCount())
	ck.Eq(int32(0), mismatch.GetDeleted())
	ck.NoError(get(owner, "p.a.deep", "first"))
	ck.NoError(get(owner, "p.a.deep.deeper", "second"))
	ck.NoError(get(owner, "p.a.deep.new", "added after browsing"))

	// Only a new, explicitly confirmed request uses the returned count.
	deleted = remove(branch.GetPath(), int32(mismatch.GetActualCount()))
	ck.Nil(deleted.ActualCount)
	ck.Eq(int32(3), deleted.GetDeleted())
	ck.Eq(connect.CodeNotFound, connect.CodeOf(get(owner, "p.a.deep.new", "added after browsing")))
	ck.NoError(get(foreign, "p.a.foreign", "private"))
	ck.NoError(get(owner, "p", "a"))
}

func TestMemoryRPCPutExpectMemoryID(t *testing.T) {
	ck := assert.NewAborting(t)
	d, _ := bootMCPChildDaemon(t)
	owner := d.createMCPUser(t)
	ctx := t.Context()
	client := d.connectClient()
	put := func(body, meta string, id *string, version *int64, expiry *timestamppb.Timestamp) (*pb.PutMemoryResponse, error) {
		write := client.PutMemory
		if id != nil && version != nil {
			write = client.PutMemoryGuarded
		}
		res, err := write(ctx, authorize(owner, connect.NewRequest(&pb.PutMemoryRequest{
			Path: "draft", Name: "note", Body: body, MetaJson: meta,
			ExpectMemoryId: id, ExpectVersion: version, ValidUntil: expiry,
		})))
		if err != nil {
			return nil, err
		}
		return res.Msg, nil
	}
	base, err := put("original", `{"source":"old"}`, nil, nil, nil)
	ck.NoError(err)
	_, err = client.DeleteMemory(ctx, authorize(owner, connect.NewRequest(&pb.DeleteMemoryRequest{Path: "draft", Name: "note"})))
	ck.NoError(err)
	expiry := timestamppb.New(time.Unix(1800000000, 0))
	replacement, err := put("replacement", `{"source":"new"}`, nil, nil, expiry)
	ck.NoError(err)
	old, current := base.GetMemory(), replacement.GetMemory()
	ck.Eq(old.GetVersion(), current.GetVersion())
	ck.NotEq(old.GetId(), current.GetId())
	_, err = put("stale draft", old.GetMetaJson(), &old.Id, &old.Version, nil)
	ck.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "a same-version replacement must reject a stale draft")
	_, err = put("wrong version", "", &current.Id, new(current.Version+1), nil)
	ck.Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "a matching ID still requires the version to match")
	got, err := client.GetMemory(ctx, authorize(owner, connect.NewRequest(&pb.GetMemoryRequest{Path: "draft", Name: "note"})))
	ck.NoError(err)
	ck.True(proto.Equal(current, got.Msg.GetMemory()), "the replacement and its metadata must stay intact")
	_, err = put("stale draft", "", new(string), nil, nil)
	ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "an explicit empty ID is not omission")
}

func TestMemoryRPCMetaTreeFilter(t *testing.T) {
	ck := assert.NewAborting(t)
	d, _ := bootMCPChildDaemon(t)
	owner, foreign := d.createMCPUser(t), d.createMCPUser(t)
	ctx := t.Context()
	client := d.connectClient()
	put := func(token, path, meta string) {
		_, err := client.PutMemory(ctx, authorize(token, connect.NewRequest(&pb.PutMemoryRequest{Path: path, Name: "n", Body: "body", MetaJson: meta})))
		ck.NoError(err)
	}
	const filter = `{"tag":{"prune":true}}`
	put(owner, "branch.a", `{"tag":{"prune":true},"keep":"extra"}`)
	put(owner, "branch.b", `{"tag":{"prune":false}}`)
	put(owner, "branch.z.deep", filter)
	put(owner, "other", filter)
	put(foreign, "branch.foreign", filter)
	call := func(meta, token string, limit int32) (*pb.MemoryTreeResponse, error) {
		res, err := client.MemoryTree(ctx, authorize(owner, connect.NewRequest(&pb.MemoryTreeRequest{
			Path: "branch", MetaJson: meta, PageToken: token, Limit: limit,
		})))
		if err != nil {
			return nil, err
		}
		return res.Msg, nil
	}
	t.Run("subtree", func(t *testing.T) {
		ck := assert.NewAborting(t)
		page, err := call(filter, "", 1)
		ck.NoError(err)
		ck.Len(page.GetMemories(), 1)
		ck.Eq("branch.a", page.GetMemories()[0].GetPath())
		ck.NotEq("", page.GetNextPageToken())
		page, err = call(filter, page.GetNextPageToken(), 1)
		ck.NoError(err)
		ck.Len(page.GetMemories(), 1)
		ck.Eq("branch.z.deep", page.GetMemories()[0].GetPath())
		ck.Eq("", page.GetNextPageToken())
	})
	t.Run("invalid", func(t *testing.T) {
		ck := assert.NewAborting(t)
		for _, meta := range []string{`{"tag":`, `[]`, `null`} {
			_, err := call(meta, "", 0)
			ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "invalid meta_json: %s", meta)
		}
	})
	t.Run("cursor", func(t *testing.T) {
		ck := assert.NewAborting(t)
		first, err := call(filter, "", 1)
		ck.NoError(err)
		ck.NotEq("", first.GetNextPageToken())
		_, err = call(`{"tag":{"prune":false}}`, first.GetNextPageToken(), 1)
		ck.Eq(connect.CodeInvalidArgument, connect.CodeOf(err), "a different predicate must invalidate the token")
	})
}
