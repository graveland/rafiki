// SPDX-License-Identifier: Apache-2.0

// Package launchevidence holds the one private recovery record for a hosted
// Claude launch. A record identifies a process; it is not a stop receipt.
package launchevidence

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/uuid"
	"golang.org/x/sys/unix"
)

// Internal inputs from the executor, consumed by Daraja before spawning Claude.
const (
	IDEnv      = "RAFIKI_DARAJA_LAUNCH_ID"
	DirEnv     = "RAFIKI_DARAJA_LAUNCH_DIR"
	ControlEnv = "RAFIKI_DARAJA_CONTROL_FDS"
)

const maxRecord = 8192

type Key struct {
	ChildID  string `json:"child_id"`
	LaunchID string `json:"launch_id"`
}

func ValidID(s string) bool {
	u, err := uuid.Parse(s)
	return err == nil && u != uuid.Nil && u.String() == s
}

func (k Key) Valid() bool { return ValidID(k.LaunchID) && k.ChildID != "" && len(k.ChildID) <= 512 }

func (k Key) Path(dir string) string { return filepath.Join(dir, k.LaunchID+".json") }

type Record struct {
	Key
	SessionID string `json:"session_id"`
	PID       int    `json:"pid"`
	Start     uint64 `json:"start"`
	BootID    string `json:"boot_id"`
}

func PrivateDir(dir string) error {
	fi, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !fi.IsDir() || fi.Mode().Perm() != 0700 {
		return errors.New("launch record directory is not private")
	}
	return nil
}

// Write atomically publishes a complete snapshot. A crash before publication
// cannot turn a pending or absent record into positive evidence.
func (r Record) Write(dir string) error {
	if !r.Valid() || (r.SessionID != "" && !ValidID(r.SessionID)) {
		return errors.New("invalid launch record")
	}
	if err := os.Mkdir(dir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	if err := PrivateDir(dir); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".launch-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(r)
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), r.Path(dir))
}

func openRecord(dirFD int, path string, flags int) (*os.File, error) {
	fd, err := unix.Openat(dirFD, path, flags|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), path)
	fi, err := f.Stat()
	if err == nil && (!fi.Mode().IsRegular() || fi.Mode().Perm() != 0600) {
		err = errors.New("launch record is not a private regular file")
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

// Invalidate discards the old identity without creating a filename. A
// truncated or absent record is UNKNOWN. A successor sweep that sampled the
// previous identity first relies on the predecessor's closed lifeline to bar
// Start after this step (subject to crash-time descriptor close ordering).
func (k Key) Invalidate(dir string) error {
	return k.invalidate(dir, (*os.File).Truncate)
}

func (k Key) invalidate(dir string, truncate func(*os.File, int64) error) error {
	if !k.Valid() {
		return errors.New("invalid launch record key")
	}
	// Pin the private directory for both operations. Removal must never
	// follow a replacement symlink or remove a directory at the record name.
	dirFD, err := unix.Open(filepath.Clean(dir), unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer unix.Close(dirFD)
	var st unix.Stat_t
	if err := unix.Fstat(dirFD, &st); err != nil {
		return err
	}
	if st.Mode&0777 != 0700 {
		return errors.New("launch record directory is not private")
	}

	name := k.LaunchID + ".json"
	f, err := openRecord(dirFD, name, unix.O_WRONLY)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err == nil {
		err = truncate(f, 0)
		_ = f.Close()
		if err == nil {
			return nil
		}
	}
	if unlinkErr := unix.Unlinkat(dirFD, name, 0); unlinkErr != nil && !errors.Is(unlinkErr, os.ErrNotExist) {
		return errors.Join(err, &os.PathError{Op: "unlinkat", Path: k.Path(dir), Err: unlinkErr})
	}
	return nil
}

func Read(path string) (Record, error) {
	f, err := openRecord(unix.AT_FDCWD, path, unix.O_RDONLY)
	if err != nil {
		return Record{}, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, maxRecord+1))
	if err != nil {
		return Record{}, err
	}
	var r Record
	if len(b) <= maxRecord && json.Unmarshal(b, &r) == nil && r.Valid() &&
		filepath.Base(path) == r.LaunchID+".json" && r.PID > 1 && r.PID <= 1<<31-1 && r.Start > 0 && ValidID(r.BootID) &&
		(r.SessionID == "" || ValidID(r.SessionID)) {
		// Only the writer's unambiguous representation qualifies (e.g. no
		// repeated fields, aliases, or unknown members).
		canon, _ := json.Marshal(r)
		if bytes.Equal(bytes.TrimSpace(b), canon) {
			return r, nil
		}
	}
	return Record{}, errors.New("launch record has no verified process identity")
}

func bootUUID(raw string, err error) (string, error) {
	if err != nil {
		return "", err
	}
	id := strings.ToLower(strings.TrimSpace(raw))
	if !ValidID(id) {
		return "", errors.New("invalid boot UUID")
	}
	return id, nil
}

// Process samples native identity and liveness. If the identity probe failed,
// corroborate absence independently; parse/permission errors and uncertain
// liveness are never a positive result unless the PID definitely disappeared.
func Process(pid int) (start uint64, gone bool, err error) {
	if pid <= 1 || pid > 1<<31-1 {
		return 0, false, errors.New("invalid PID")
	}
	start, zombie, err := process(pid)
	if err != nil {
		if errors.Is(unix.Kill(pid, 0), unix.ESRCH) {
			return 0, true, nil
		}
		return 0, false, err
	}
	if start == 0 {
		return 0, false, errors.New("empty process start identity")
	}
	return start, zombie, nil
}
