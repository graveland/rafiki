// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"

	"go.graveland.dev/rafiki/pkg/childstore"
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
	if snap.Labels["rafiki/executor"] != "" || snap.Kind != protocol.KindClaude {
		// ReadTree does not fence intermediate symlinks against a workspace root.
		return "", "", errors.New("compact: confined executor file reads are unavailable")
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
	return string(bytes), filepath.Clean(path), ctx.Err()
}
