// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"
	"golang.org/x/sys/unix"

	"go.graveland.dev/rafiki/internal/launchevidence"
	"go.graveland.dev/rafiki/pkg/adminpb"
)

type launchControlPipes struct{ lifeR, lifeW, proofR, proofW *os.File }

func (p *launchControlPipes) open() (err error) {
	p.lifeR, p.lifeW, err = os.Pipe()
	if err != nil {
		return err
	}
	p.proofR, p.proofW, err = os.Pipe()
	if err != nil {
		p.closeHostEnds()
		p.closeSupervisorEnds()
		*p = launchControlPipes{}
	}
	return err
}

func (p *launchControlPipes) closeHostEnds() {
	if p.lifeR != nil {
		p.lifeR.Close()
		p.lifeR = nil
	}
	if p.proofW != nil {
		p.proofW.Close()
		p.proofW = nil
	}
}
func (p *launchControlPipes) closeSupervisorEnds() {
	if p.lifeW != nil {
		p.lifeW.Close()
	}
	if p.proofR != nil {
		p.proofR.Close()
	}
}

// Called only after waiting for the exact Host. Only the private byte (and
// clean framing), not the Host's exit status or the pipe's EOF, is evidence.
func (l *launched) collectTerminalWitness() bool {
	if l.proof == nil {
		return false
	}
	defer l.proof.Close()
	defer l.lifeline.Close()
	if err := l.proof.SetReadDeadline(time.Now().Add(100 * time.Millisecond)); err != nil {
		return false
	}
	b, err := io.ReadAll(io.LimitReader(l.proof, 2))
	return err == nil && bytes.Equal(b, []byte{1})
}

func (a *AdminServer) QueryLaunch(_ context.Context, req *connect.Request[adminpb.QueryLaunchRequest]) (*connect.Response[adminpb.QueryLaunchResponse], error) {
	key := launchevidence.Key{ChildID: req.Msg.GetChildId(), LaunchID: req.Msg.GetLaunchId()}
	out := &adminpb.QueryLaunchResponse{ChildId: key.ChildID, LaunchId: key.LaunchID}
	if key.Valid() {
		a.mu.Lock()
		_, reaped := a.reapedLaunches[key]
		active := a.m[key.ChildID]
		if reaped && (active == nil || active.key != key) {
			out.Outcome = adminpb.LaunchOutcome_LAUNCH_OUTCOME_REAPED
		}
		a.mu.Unlock()
	}
	return connect.NewResponse(out), nil
}

func forgetRecord(dir string, key launchevidence.Key) {
	if dir == "" {
		return
	}
	if err := os.Remove(key.Path(dir)); err != nil && !errors.Is(err, os.ErrNotExist) {
		slog.Warn("admin: cannot remove verified-gone Claude launch record", "launchID", key.LaunchID, "error", err)
	}
}

const sweepGrace = 2 * time.Second

// Run once during supervisor startup, with the instance lock held and before
// serving Admin. Every worker shares one deadline. No reconnect or Host runs
// this sweep; an older Host cannot cross Start with a still-readable old PID.
func sweepLaunches(dir string) map[launchevidence.Key]struct{} {
	reaped := make(map[launchevidence.Key]struct{})
	if dir == "" {
		return reaped
	}
	if err := launchevidence.PrivateDir(dir); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			slog.Warn("admin: Claude launch recovery unavailable", "error", err)
		}
		return reaped
	}
	files, err := os.ReadDir(dir)
	if err != nil {
		slog.Warn("admin: cannot list Claude launch records", "error", err)
		return reaped
	}
	boot, err := launchevidence.BootID()
	if err != nil {
		slog.Warn("admin: cannot verify boot for Claude recovery", "error", err)
		return reaped
	}
	deadline := time.Now().Add(sweepGrace)
	var mu sync.Mutex
	var workers sync.WaitGroup
	for _, f := range files {
		if id, ok := strings.CutSuffix(f.Name(), ".json"); !ok || !launchevidence.ValidID(id) {
			continue
		}
		workers.Go(func() {
			rec, err := launchevidence.Read(filepath.Join(dir, f.Name()))
			if err != nil {
				slog.Warn("admin: Claude launch record unresolved", "file", f.Name(), "error", err)
				return
			}
			if rec.BootID == boot && !recoverProcess(rec, deadline) {
				return
			}
			mu.Lock()
			reaped[rec.Key] = struct{}{}
			mu.Unlock()
			forgetRecord(dir, rec.Key)
		})
	}
	workers.Wait()
	return reaped
}

func recoverProcess(rec launchevidence.Record, deadline time.Time) bool {
	start, gone, err := launchevidence.Process(rec.PID)
	if err == nil && (gone || start != rec.Start) {
		return true
	}
	if err == nil && time.Now().Before(deadline) {
		// This is not an OS Wait (we are not the parent). The operator accepts the
		// PID-reuse race between this identity probe and the signal.
		if err := unix.Kill(rec.PID, unix.SIGTERM); err != nil {
			slog.Warn("admin: recovery signal failed", "launchID", rec.LaunchID, "error", err)
		}
		for {
			start, gone, err = launchevidence.Process(rec.PID)
			if err == nil && (gone || start != rec.Start) {
				return true
			}
			remaining := time.Until(deadline)
			if err != nil || remaining <= 0 {
				break
			}
			time.Sleep(min(20*time.Millisecond, remaining))
		}
	}
	slog.Warn("admin: Claude recovery did not confirm process gone", "launchID", rec.LaunchID, "error", err)
	return false
}
