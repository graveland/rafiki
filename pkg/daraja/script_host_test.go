package daraja

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/darajapb"

	"github.com/multigres/testkit/assert"
)

// A script child's exit is its result: no respawn, one Exited event, and the
// host finishes (so the daraja process exits with it). The respawn loop
// exists for claude — a process whose value is its CONTINUING conversation —
// and must never fire for a script, whose replacement would silently restart
// work whose outcome the consumer is about to settle.
func TestScriptExitDoesNotRespawn(t *testing.T) {
	c := assert.NewAborting(t)
	// The executor resolves the script and hands daraja the interpreter (the
	// fake child here) plus the resolved argv (script path + args) positionally,
	// which arrive in ExtraArgs.
	bin := testChildBinary(t, `echo script-ran; echo boom >&2; exit 3`)
	h := NewHost(HostOptions{
		Binary: bin,
		Spec:   ChildSpec{Kind: KindScript, ExtraArgs: []string{bin}},
	})
	c.NoError(h.Start(), "Start")

	deadline := time.After(10 * time.Second)
	events, done := h.Events(), h.Done()
	const wantStdout, wantStderr = "script-ran\n", "boom\n"
	var stdout, stderr strings.Builder
	var exits int
	// Done means the host finished producing events, not that we consumed
	// them. Once it closes, disable that select case and drain the queue.
	for done != nil || len(events) > 0 {
		select {
		case ev, ok := <-events:
			c.True(ok, "event channel closed unexpectedly")
			if ev.Exited != nil {
				c.Eq(wantStdout, stdout.String(), "script stdout before Exited")
				c.Eq(wantStderr, stderr.String(), "script stderr before Exited")
				exits++
				c.Eq(3, ev.Exited.ExitCode, "script exit code")
				c.Empty(ev.Exited.Signal, "script exit signal")
			}
			stdout.Write(ev.Stdout)
			stderr.Write(ev.Stderr)
			c.Nil(ev.Restarted, "a script child was restarted")
		case <-done:
			done = nil
		case <-deadline:
			t.Fatalf("timeout: stdout=%q stderr=%q exits=%d done=%v",
				stdout.String(), stderr.String(), exits, done == nil)
		}
	}
	c.Eq(1, exits, "script exit events")
	c.Eq(wantStdout, stdout.String(), "script stdout")
	c.Eq(wantStderr, stderr.String(), "script stderr")
	c.False(h.Running(), "script host is still running")
}

// A claude child's stderr is relayed like a script's: it is the only diagnosis
// an executor-hosted launch failure has, since claude's stdout protocol never
// says why it stopped. Before this, the host drained it to Discard and the
// daemon reported nothing but child_exited.
func TestClaudeStderrIsRelayed(t *testing.T) {
	c := assert.NewAborting(t)
	h := NewHost(HostOptions{
		Binary: testChildBinary(t, `echo out-first; echo err-line >&2; sleep 30`),
		Spec:   ChildSpec{Kind: KindClaude},
	})
	c.NoError(h.Start(), "Start")
	defer func() { _, _, _ = h.Shutdown(time.Second) }()

	deadline := time.After(5 * time.Second)
	var sawStdout, sawStderr bool
	for {
		select {
		case ev, ok := <-h.Events():
			c.True(ok, "event channel closed unexpectedly")
			if len(ev.Stdout) > 0 && strings.Contains(string(ev.Stdout), "out-first") {
				sawStdout = true
			}
			if len(ev.Stderr) > 0 && strings.Contains(string(ev.Stderr), "err-line") {
				sawStderr = true
			}
			if sawStdout && sawStderr {
				return
			}
		case <-deadline:
			c.False(true, "timeout: stdout=%v stderr=%v (claude's stderr must reach the consumer)", sawStdout, sawStderr)
		}
	}
}

// SpecFromProto must map the script variant — kind only. The script's argv is
// resolved by the EXECUTOR before daraja starts; the wire spec carries names,
// not paths, and nothing that can call Restart ever calls it for a script.
func TestSpecFromProtoMapsScriptKindWithoutArgv(t *testing.T) {
	c := assert.NewAborting(t)
	got := SpecFromProto(&darajapb.ChildSpec{
		Kind: darajapb.Kind_KIND_SCRIPT,
		Script: &darajapb.ScriptParams{
			Repo:   "local",
			Script: "driver",
			Args:   []string{"--flag"},
		},
	})
	c.Eq(KindScript, got.Kind, "kind")
	c.Empty(got.ExtraArgs, "script spec mapped to argv")
	// Restarting INTO a kind-only script spec must fail rather than re-run the
	// script blind: a zero-spec Restart reuses the host's own resolved spec,
	// but an explicit script spec carries no resolved argv, and the empty
	// command line is startLocked's refusal.
	c.Empty(got.Argv("", nil), "kind-only script spec produced argv")
}

// The done-drain guarantee, over a REAL relay stream: a script that exits
// before (or while) a consumer attaches still delivers its Exited — the
// consumer's Wait is the settle input, and an exit stranded in the host's
// event queue (select picks randomly between the ready done case and the
// ready events case) leaves the daemon-side child streaming forever. This is
// the integration failure mode the drain-on-done change exists to close.
func TestRelayDeliversQueuedEventsWhenTheHostIsDone(t *testing.T) {
	ck := assert.NewCollecting(t)
	bin := testChildBinary(t, `echo final-line; exit 0`)
	h := NewHost(HostOptions{Binary: bin, Spec: ChildSpec{Kind: KindScript, ExtraArgs: []string{bin}}})
	ck.Require().NoError(h.Start(), "Start")
	// The script exits long before any relay attaches: everything it emitted
	// (and its exit) is queued in the host's channel, done is closed.
	select {
	case <-h.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("the host never finished after the script exited")
	}

	c, _ := newTestServer(t, h)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream := c.Relay(ctx)
	// Match the production relay holder: open with headers only. A request
	// envelope write can race the server closing this already-finished relay.
	ck.Require().NoError(stream.Send(nil), "open stream")

	var stdout strings.Builder
	var exits int
	for {
		resp, err := stream.Receive()
		if errors.Is(err, io.EOF) {
			break
		}
		ck.Require().NoError(err, "receive relay frame: stdout=%q exits=%d", stdout.String(), exits)
		stdout.Write(resp.GetStdout())
		if exited := resp.GetExited(); exited != nil {
			exits++
			ck.Eq(int32(0), exited.GetExitCode(), "exited code")
			ck.Empty(exited.GetSignal(), "exit signal")
		}
	}
	ck.Eq("final-line\n", stdout.String(), "relayed stdout")
	ck.Eq(1, exits, "relayed exit events")
}

// A Restart RPC on a script host is refused up front, whatever the request's
// spec says: a script's exit is its result. The nil-spec case is the one that
// matters structurally — "reuse the spec I hold" would otherwise re-run the
// executor-resolved script whose outcome the consumer is settling.
func TestRestartRefusesAScriptHost(t *testing.T) {
	c := assert.NewAborting(t)
	bin := testChildBinary(t, `sleep 30`)
	h := NewHost(HostOptions{Binary: bin, Spec: ChildSpec{Kind: KindScript, ExtraArgs: []string{bin}}})
	c.NoError(h.Start(), "Start")
	t.Cleanup(func() { _, _, _ = h.Shutdown(time.Second) })
	srv := NewServer(h)

	for _, tc := range []struct {
		name string
		spec *darajapb.ChildSpec
	}{
		{"nil spec (reuse what you hold)", nil},
		{"explicit script spec", &darajapb.ChildSpec{Kind: darajapb.Kind_KIND_SCRIPT, Script: &darajapb.ScriptParams{Repo: "local", Script: "driver"}}},
		{"claude spec", &darajapb.ChildSpec{Kind: darajapb.Kind_KIND_CLAUDE, Claude: &darajapb.ClaudeParams{Model: "m"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := srv.Restart(context.Background(), connect.NewRequest(&darajapb.RestartRequest{Spec: tc.spec}))
			assert.NewAborting(t).Eq(connect.CodeFailedPrecondition, connect.CodeOf(err), "Restart err = %v, want FailedPrecondition", err)
		})
	}
	// The hosted script was never signalled: it is still running.
	c.True(h.Running(), "the refused restart took the hosted script down")
}

// A hosted script's LAST output must reach the consumer BEFORE Exited: the
// host's watch drains both pumps (bounded by pumpDrainGrace) after the process
// is reaped and before emitting Exited. Without that wait, the pumps may still
// hold unread pipe data when Exited is emitted — and a relay consumer stops
// reading on Exited, so a failing script's traceback is lost from both the
// ScriptOutput events and the settle's stderr tail.
func TestScriptLastOutputArrivesBeforeExited(t *testing.T) {
	c := assert.NewAborting(t)
	// ~64 KiB on each stream, then exit — more than the OS pipe buffer, so the
	// pumps genuinely lag the reap.
	script := `head -c 65536 /dev/zero | tr '\0' 'o' >&2; head -c 65536 /dev/zero | tr '\0' 's'; exit 0`
	bin := testChildBinary(t, script)
	h := NewHost(HostOptions{Binary: bin, Spec: ChildSpec{Kind: KindScript, ExtraArgs: []string{bin}}})
	c.NoError(h.Start(), "Start")

	deadline := time.After(10 * time.Second)
	var out, errb []byte
	var outAtExit, errbAtExit int
	for {
		select {
		case ev, ok := <-h.Events():
			c.True(ok, "event channel closed unexpectedly")
			out = append(out, ev.Stdout...)
			errb = append(errb, ev.Stderr...)
			if ev.Exited != nil {
				// Record the byte counts AT the moment Exited is seen: this is
				// the ordering pin. Pre-fix, the pumps were still emitting
				// after Exited, so counting only after a further drain would
				// pass on the buggy host too.
				outAtExit, errbAtExit = len(out), len(errb)
				goto exited
			}
		case <-deadline:
			t.Fatalf("timeout: out=%d err=%d", len(out), len(errb))
		}
	}
exited:
	c.True(errbAtExit >= 65536, "stderr lost bytes before Exited: %d of 65536 had arrived", errbAtExit)
	c.True(outAtExit >= 65536, "stdout lost bytes before Exited: %d of 65536 had arrived", outAtExit)

	// The drain-before-Exited wait means nothing follows Exited: a further
	// drain must add ZERO bytes (it would mean a pump emitted after Exited —
	// invisible to a relay consumer, which stops reading at Exited).
	extra := 0
	for {
		select {
		case ev, ok := <-h.Events():
			if !ok {
				goto drained
			}
			extra += len(ev.Stdout) + len(ev.Stderr)
		case <-time.After(2 * time.Second):
			goto drained
		}
	}
drained:
	c.Eq(0, extra, "%d bytes arrived after Exited; the pump drain did not hold", extra)
	c.True(strings.Count(string(errb), "o") == len(errb), "stderr corrupted")
	c.True(strings.Count(string(out), "s") == len(out), "stdout corrupted")
}
