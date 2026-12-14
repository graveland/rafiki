//go:build darwin || linux

package child

import (
	"errors"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"syscall"
	"testing"
	"time"
)

func TestHostedProcess(t *testing.T) {
	for _, mode := range []string{"positive", "group", "bad-group", "echild", "paused-stop"} {
		t.Run(mode, func(t *testing.T) {
			body := "exit 23"
			if mode == "positive" || mode == "group" {
				body = "exec /bin/sleep 30"
			}
			cmd := exec.Command("/bin/sh", "-c", body)
			cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: mode == "group"}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			pid := cmd.Process.Pid
			r := NewOwnedProcessReaper(cmd.Process, mode == "group" || mode == "bad-group")
			if mode == "positive" && runtime.GOOS == "linux" {
				if err := cmd.Process.WithHandle(func(fd uintptr) {
					if target, err := os.Readlink("/proc/self/fd/" + strconv.FormatUint(uint64(fd), 10)); err != nil || target != "anon_inode:[pidfd]" {
						t.Errorf("pidfd=%s: %v", target, err)
					}
				}); err != nil {
					t.Fatal("native Linux fixture requires Go pidfd:", err)
				}
			}
			if mode == "echild" {
				// Deliberate ownership violation, with no racing signal or actual waiter.
				if _, err := syscall.Wait4(pid, nil, 0, nil); err != nil {
					t.Fatal(err)
				}
			}
			sent := 0
			r.send = func(p *os.Process, n int, group bool, sig syscall.Signal) error {
				sent++
				if n != pid || group != (mode == "group") {
					t.Errorf("wrong pinned target %d group=%v", n, group)
				}
				if mode != "positive" && mode != "group" {
					return errors.New("would send to recycled or unowned target")
				}
				return signalOwnedProcess(p, n, group, sig)
			}
			switch mode {
			case "positive", "group":
				if err := r.Signal(syscall.SIGKILL); err != nil {
					t.Error(err)
				}
			case "bad-group":
				if err := r.Signal(syscall.SIGKILL); err == nil {
					t.Error("accepted group without own PGID")
				}
			}
			lookedUp, resume, stopped := make(chan struct{}), make(chan struct{}), make(chan error, 1)
			go func() { target := r; close(lookedUp); <-resume; stopped <- target.Signal(syscall.SIGKILL) }()
			<-lookedUp
			// Do the actual syscall but deliberately do not let Wait/Host notify.
			for deadline := time.Now().Add(3 * time.Second); !r.poll(); {
				if time.Now().After(deadline) {
					t.Fatal("owned child did not reap")
				}
				time.Sleep(time.Millisecond)
			}
			close(resume)
			if err := <-stopped; err == nil {
				t.Error("late signal accepted")
			}
			first, err := r.Wait()
			second, again := r.Wait()
			if first != second || err != again {
				t.Fatalf("wait not cached: %v %v vs %v %v", first, err, second, again)
			}
			switch mode {
			case "positive", "group":
				if sent != 1 || err != nil || first.Signal() != syscall.SIGKILL {
					t.Fatalf("sent=%d status=%v err=%v", sent, first, err)
				}
			case "echild":
				if sent != 0 || !errors.Is(err, syscall.ECHILD) {
					t.Fatalf("sent=%d err=%v", sent, err)
				}
			default:
				if sent != 0 || err != nil || first.ExitStatus() != 23 {
					t.Fatalf("sent=%d status=%v err=%v", sent, first, err)
				}
			}
			if _, err := syscall.Wait4(pid, nil, syscall.WNOHANG, nil); !errors.Is(err, syscall.ECHILD) {
				t.Fatalf("not actually reaped: %v", err)
			}
		})
	}
}
