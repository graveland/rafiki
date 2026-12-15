// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"

	"github.com/spf13/cobra"
	"golang.org/x/sys/unix"

	"go.graveland.dev/rafiki/internal/launchevidence"
	"go.graveland.dev/rafiki/pkg/daraja"
)

const darajaControlEnv = launchevidence.ControlEnv

type darajaControlKey struct{}

type darajaControl struct {
	lifeFD  int
	proofFD int
	taken   bool
}

// Called by the CLI entry point before dispatch or any exec-ing hook. The
// trusted spawner must supply two anonymous pipes and keep the opposite ends;
// the env only identifies the slots, and is not itself a proof credential.
func captureDarajaControl() (*darajaControl, error) {
	raw, set := os.LookupEnv(darajaControlEnv)
	if !set {
		return nil, nil
	}
	_ = os.Unsetenv(darajaControlEnv)
	var r, w int
	switch raw {
	case "3,4":
		r, w = 3, 4
	case "4,5":
		r, w = 4, 5
	default:
		return nil, errors.New("daraja: invalid control FD layout")
	}
	c := &darajaControl{lifeFD: r, proofFD: w}
	for i, fd := range []int{r, w} {
		want := []int{unix.O_RDONLY, unix.O_WRONLY}[i]
		flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
		var st unix.Stat_t
		if err != nil || flags&unix.O_ACCMODE != want || unix.Fstat(fd, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFIFO {
			c.close()
			return nil, errors.New("daraja: invalid control pipe")
		}
		if _, err := unix.FcntlInt(uintptr(fd), unix.F_SETFD, unix.FD_CLOEXEC); err != nil {
			c.close()
			return nil, fmt.Errorf("daraja: protect control pipe: %w", err)
		}
		// Only readiness matters; never block on read or on a full proof pipe.
		if err := unix.SetNonblock(fd, true); err != nil {
			c.close()
			return nil, fmt.Errorf("daraja: configure control pipe: %w", err)
		}
	}
	return c, nil
}

func (c *darajaControl) close() {
	if c == nil {
		return
	}
	if c.lifeFD >= 0 {
		_ = unix.Close(c.lifeFD)
		c.lifeFD = -1
	}
	if c.proofFD >= 0 {
		_ = unix.Close(c.proofFD)
		c.proofFD = -1
	}
}

func executeDarajaAware(ctx context.Context, root *cobra.Command) error {
	c, err := captureDarajaControl()
	if err != nil {
		return err
	}
	if c == nil {
		return root.ExecuteContext(ctx)
	}
	defer c.close()
	selected, _, err := root.Find(os.Args[1:])
	if err != nil {
		return err
	}
	if selected.Annotations["daraja-control"] != "serve" {
		return errors.New("daraja: control pipes require daraja serve")
	}
	err = root.ExecuteContext(context.WithValue(ctx, darajaControlKey{}, c))
	if err == nil && !c.taken {
		return errors.New("daraja: unused control pipes")
	}
	return err
}

func validateDarajaControlKind(cmd *cobra.Command, _ []string) error {
	c, _ := cmd.Context().Value(darajaControlKey{}).(*darajaControl)
	if c != nil && c.lifeFD == 4 && mustGetString(cmd, "kind") != daraja.KindScript {
		return errors.New("daraja: control FD layout does not match serve kind")
	}
	return nil
}

func takeDarajaControl(cmd *cobra.Command, kind string) (*darajaControl, error) {
	c, _ := cmd.Context().Value(darajaControlKey{}).(*darajaControl)
	if c == nil {
		return nil, nil
	}
	if c.taken || (c.lifeFD == 4 && kind != daraja.KindScript) {
		return nil, errors.New("daraja: control FD layout does not match serve kind")
	}
	c.taken = true
	return c, nil
}

// hostStop preserves even a failed first managed stop; a later cleanup must
// not turn that failure into a proof. Standalone uses the same Host latch.
type darajaHostStop struct {
	once sync.Once
	host *daraja.Host
	err  error
}

func (s *darajaHostStop) stop() error {
	s.once.Do(func() { _, _, s.err = s.host.Shutdown(0) })
	return s.err
}

// watch takes an initial nonblocking readiness sample before Start, then polls
// with a bounded cancellation interval. Readability (unexpected input), HUP
// (EOF), or any failure is a stop. No goroutine reads a blocking inherited
// file or races descriptor close/reuse. This never waits for a launch grant.
func (c *darajaControl) watch(stop *darajaHostStop) (<-chan struct{}, func()) {
	if c == nil {
		return nil, func() {}
	}
	ended, cancel, joined := make(chan struct{}), make(chan struct{}), make(chan struct{})
	fds := []unix.PollFd{{Fd: int32(c.lifeFD), Events: unix.POLLIN}}
	ready := func(ms int) bool {
		n, err := unix.Poll(fds, ms)
		return n > 0 || (err != nil && !errors.Is(err, unix.EINTR))
	}
	fire := func() { close(ended); _ = stop.stop() }
	if ready(0) {
		fire()
		close(joined)
	} else {
		go func() {
			defer close(joined)
			for {
				select {
				case <-cancel:
					return
				default:
				}
				if ready(25) {
					fire()
					return
				}
			}
		}()
	}
	return ended, func() { close(cancel); <-joined }
}

// Check again at the actual start boundary; the watcher may not have run
// yet, or may be waiting on the Host's start/stop mutex.
func (c *darajaControl) canStart() bool {
	if c == nil {
		return true
	}
	fds := []unix.PollFd{{Fd: int32(c.lifeFD), Events: unix.POLLIN}}
	for {
		n, err := unix.Poll(fds, 0)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		return err == nil && n == 0
	}
}

func (c *darajaControl) finish(proven bool) {
	if c == nil {
		return
	}
	defer c.close()
	if proven {
		// A dead executor (EPIPE) or an unusable channel means no receipt,
		// not a Host shutdown failure. Never retry a possible partial write.
		_, _ = unix.Write(c.proofFD, []byte{0x01})
	}
}

func scrubDarajaControlEnv(env []string) []string {
	out := env[:0]
	for _, entry := range env {
		if !strings.HasPrefix(entry, darajaControlEnv+"=") &&
			!strings.HasPrefix(entry, launchevidence.IDEnv+"=") && !strings.HasPrefix(entry, launchevidence.DirEnv+"=") {
			out = append(out, entry)
		}
	}
	return out
}
