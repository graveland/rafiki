// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bufio"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/recalldb"
	"go.graveland.dev/rafiki/pkg/users"
)

func TestMemoryBlockSpawnCompensatesLostArtifactCommitAck(t *testing.T) {
	f := memoryBlockFixture(t)
	ck := assert.NewAborting(t)
	cfg := f.pool.Config()
	fault := &dropMemoryCommitAck{}
	cfg.ConnConfig.Tracer = fault
	cfg.ConnConfig.BuildFrontend = func(r io.Reader, w io.Writer) *pgproto3.Frontend {
		return pgproto3.NewFrontend(&dropCommitReader{Reader: bufio.NewReader(r), fault: fault}, w)
	}
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	ck.NoError(err)
	t.Cleanup(pool.Close)
	f.ctrl.recall.render = recalldb.New(pool)
	// Ownerless makes the artifact INSERT the first commit on the faulted pool
	// (no render snapshot), and the scratch database contains no other artifacts.
	_, err = f.ctrl.Spawn(t.Context(), protocol.SpawnRequest{
		Kind: protocol.KindClaude, Cwd: t.TempDir(), PiBinary: fakePiBin(t), NoSession: true,
	}, users.Identity{})
	ck.StrContains(controllerError(t, err).Message, "could not persist artifact")
	ck.True(fault.dropped, "must see Postgres acknowledge COMMIT, then return EOF instead")
	var count int
	ck.NoError(f.pool.QueryRow(t.Context(), `SELECT count(*) FROM conversations.child_memory_block`).Scan(&count))
	ck.Eq(0, count, "compensation must delete the committed artifact despite the lost acknowledgement")
}

// pgx invokes the query tracer before writing COMMIT. At that boundary look
// for CommandComplete(COMMIT) from the backend, then deny pgx both that frame
// and ReadyForQuery. No later connection is faulted; cleanup can dial afresh.
type dropMemoryCommitAck struct{ armed, dropped bool }

func (f *dropMemoryCommitAck) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if data.SQL == "commit" && !f.dropped {
		f.armed = true
	}
	return ctx
}
func (*dropMemoryCommitAck) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

type dropCommitReader struct {
	*bufio.Reader
	fault *dropMemoryCommitAck
}

func (r *dropCommitReader) Read(p []byte) (int, error) {
	if r.fault.armed {
		const ack = "C\x00\x00\x00\x0bCOMMIT\x00"
		b, err := r.Peek(len(ack))
		if err != nil {
			return 0, err
		}
		if string(b) != ack {
			return 0, errors.New("test expected COMMIT CommandComplete")
		}
		r.fault.armed, r.fault.dropped = false, true
		return 0, io.ErrUnexpectedEOF
	}
	return r.Reader.Read(p)
}

func TestMemoryBlockCleanupRetainsCompetingArtifact(t *testing.T) {
	f := memoryBlockFixture(t)
	ck := assert.NewAborting(t)
	store := f.ctrl.recall.render
	ctx := t.Context()
	const id = "c_competing_artifact"
	block := recall.MemoryBlock{ChildID: id, OwnerUserID: f.owner, RendererVersion: recall.RendererVersion, Rule: recall.RuleNone, Digest: make([]byte, 32), Body: "first"}
	first, err := store.InsertMemoryBlock(ctx, block)
	ck.NoError(err)
	ck.NoError(store.DiscardMemoryBlock(ctx, id, first))
	block.Body = "winner"
	winner, err := store.InsertMemoryBlock(ctx, block)
	ck.NoError(err)
	ck.NotEq(first, winner)
	var loser spawnMemoryAttempt
	_, err = f.ctrl.spawnMemoryBlock(ctx, protocol.SpawnRequest{}, id, "", false, false, false, nil, &loser)
	ck.StrContains(err.Error(), "could not persist artifact")
	ck.Eq("", loser.insertion, "a conflicting insert acquires no cleanup authority")
	loser.discard(ctx)
	// A delayed duplicate of the original compensation must not target the
	// new tuple either, even though the child record is still absent.
	ck.NoError(store.DiscardMemoryBlock(ctx, id, first))
	kept, found, err := store.MemoryBlock(ctx, id)
	ck.NoError(err)
	ck.True(found)
	ck.Eq("winner", kept.Body)
}
