// SPDX-License-Identifier: Apache-2.0

package main

import (
	"archive/tar"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"connectrpc.com/connect"

	"golang.org/x/sys/unix"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/protocol"
)

func (c *Controller) readCompactionFile(ctx context.Context, snap childstore.Snapshot, name string) (string, string, error) {
	if err := ctx.Err(); err != nil {
		return "", "", err
	}
	if !filepath.IsAbs(snap.Cwd) {
		return "", "", errors.New("compact: no workspace root")
	}
	path := name
	if !filepath.IsAbs(path) {
		path = filepath.Join(snap.Cwd, path)
	}
	rel, err := filepath.Rel(snap.Cwd, path)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", "", errors.New("compact: file is outside the workspace")
	}
	path = filepath.Clean(path)
	// Check the resolved reference (including Cwd) before sending it to an
	// executor or opening anything locally, even if the file does not exist.
	if err := c.refuseSecretInput(snap.OwnerUserID, path); err != nil {
		return "", "", err
	}
	if executorID := snap.Labels["rafiki/executor"]; executorID != "" {
		// The lexical workspace check is for usability, not confinement.
		// ReadTree and bash share the executor user; an ancestor symlink can
		// resolve outside Cwd. Confinement belongs to the executor environment.
		text, err := c.readExecutorCompactionFile(ctx, executorID, path)
		if err != nil {
			return "", "", err
		}
		return text, path, nil
	}
	if snap.Kind != protocol.KindClaude {
		return "", "", errors.New("compact: no bound executor for file read")
	}
	root, err := os.OpenRoot(snap.Cwd)
	if err != nil {
		return "", "", errors.New("compact: cannot open workspace")
	}
	defer root.Close()
	// O_NONBLOCK prevents an unexpected FIFO from blocking before f.Stat.
	f, err := root.OpenFile(rel, os.O_RDONLY|unix.O_NONBLOCK, 0)
	if err != nil {
		return "", "", errors.New("compact: cannot open workspace file")
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() {
		return "", "", errors.New("compact: hand-over file must be regular")
	}
	if st.Size() > maxHandover {
		return "", "", errors.New("compact: hand-over exceeds 32 KiB")
	}
	bytes, err := io.ReadAll(io.LimitReader(f, maxHandover+1))
	if err != nil || len(bytes) > maxHandover {
		return "", "", errors.New("compact: cannot read hand-over within 32 KiB")
	}
	return string(bytes), path, ctx.Err()
}

// ReadTree's regular-file archive has one entry plus tar framing (including
// optional long-name metadata). Bound the framing as well as the file body.
const maxCompactionArchive = maxHandover + 8*1024

func (c *Controller) readExecutorCompactionFile(ctx context.Context, executorID, path string) (string, error) {
	pool := c.execPoolConn
	unavailable := errors.New("compact: bound executor unavailable for file read")
	if pool == nil {
		return "", unavailable
	}
	client, err := pool.ConnectClientFor(executorID)
	if err != nil {
		return "", unavailable
	}
	scrub := pool.ScrubFor(executorID)
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	// Errors from ReadTree or its tar stream can contain executor paths and
	// other untrusted text. Return fixed diagnostics rather than echoing them.
	failed := errors.New("compact: cannot read executor hand-over file")
	stream, err := client.ReadTree(ctx, connect.NewRequest(&executorpb.ReadTreeRequest{Path: path}))
	if err != nil {
		return "", failed
	}
	defer stream.Close()
	if !stream.Receive() || stream.Msg().GetHeader() == nil {
		return "", failed
	}
	if stream.Msg().GetHeader().GetIsDir() {
		return "", errors.New("compact: hand-over file must be regular, not a directory")
	}

	r := &io.LimitedReader{R: &compactionTreeChunks{stream: stream}, N: maxCompactionArchive + 1}
	tr := tar.NewReader(r)
	h, err := tr.Next()
	if err != nil || h.Typeflag != tar.TypeReg || h.Name != filepath.Base(path) {
		return "", failed
	}
	if h.Size > maxHandover {
		return "", errors.New("compact: hand-over exceeds 32 KiB")
	}
	body, err := io.ReadAll(tr)
	if err != nil || int64(len(body)) != h.Size {
		return "", failed
	}
	if _, err := tr.Next(); err != io.EOF {
		return "", failed
	}
	// tar.Reader stops at the trailer, not necessarily at RPC completion.
	// Reject extra bytes and surface a late stream failure as a refusal.
	var trailing [1]byte
	if n, err := r.Read(trailing[:]); n != 0 || err != io.EOF || r.N == 0 || ctx.Err() != nil {
		return "", failed
	}
	text := string(body)
	// This is durable input: refuse, rather than store a redacted rewrite.
	// resolve also checks against the child's owner, which need not be the
	// executor owner (e.g. for an unowned executor).
	if scrub(text) != text {
		return "", errors.New("compact: hand-over file contains a secret value")
	}
	return text, nil
}

type compactionTreeChunks struct {
	stream *connect.ServerStreamForClient[executorpb.ReadTreeResponse]
	chunk  []byte
}

func (r *compactionTreeChunks) Read(p []byte) (int, error) {
	for len(r.chunk) == 0 {
		if !r.stream.Receive() {
			if err := r.stream.Err(); err != nil {
				return 0, err
			}
			return 0, io.EOF
		}
		chunk, ok := r.stream.Msg().Msg.(*executorpb.ReadTreeResponse_Chunk)
		if !ok || len(chunk.Chunk) == 0 {
			return 0, errors.New("unexpected ReadTree message")
		}
		r.chunk = chunk.Chunk
	}
	n := copy(p, r.chunk)
	r.chunk = r.chunk[n:]
	return n, nil
}
