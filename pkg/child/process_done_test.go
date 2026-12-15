// SPDX-License-Identifier: Apache-2.0

package child

import (
	"errors"
	"os"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
)

func TestShutdownIgnoreProcessDoneOnlyAfterOwnedReap(t *testing.T) {
	ck := assert.NewAborting(t)
	ch, err := Spawn(t.Context(), SpawnSpec{ChildID: "c_owned", Cwd: t.TempDir(), PiBinary: "/usr/bin/true", InheritProcessGroup: true})
	ck.NoError(err)
	select {
	case <-ch.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("local process was not reaped")
	}
	ck.True(ch.WaitedForLocalProcess())
	ck.True(errors.Is(ch.runner.Kill(), os.ErrProcessDone), "real owned signal error")
	ck.NoError(ch.StopRunner(), "force-Kill must not fail for an already reaped local process")

	remote := &processDoneRunner{stopRunner: newStopRunner(false, -1, "")}
	peer, err := Spawn(t.Context(), SpawnSpec{ChildID: "c_remote", Cwd: t.TempDir(), Runner: remote})
	ck.NoError(err)
	res, err := peer.Shutdown(0, 0)
	ck.True(errors.Is(err, os.ErrProcessDone), "remote signal failure survives the ladder")
	ck.Eq(-1, res.ExitCode)
	ck.False(peer.WaitedForLocalProcess())
	ck.True(errors.Is(peer.StopRunner(), os.ErrProcessDone), "force-Kill must not mask remote failure")
}

type processDoneRunner struct{ *stopRunner }

func (*processDoneRunner) Terminate() error { return os.ErrProcessDone }
func (r *processDoneRunner) Kill() error    { r.releaseExit(); return os.ErrProcessDone }
