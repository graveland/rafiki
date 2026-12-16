// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	pb "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

func TestCompactionClaudeFaultLateInitFirstStdinLostAdoption(t *testing.T) {
	requireCutFaults(t)
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 85*time.Second)
	defer cancel()
	up := newCaptureUpstream(t)
	up.compactReply(0, "one quiet replacement hand-over")
	files := t.TempDir()
	adopt, witness := filepath.Join(files, "adopt"), filepath.Join(files, "witness")
	f := newManagedCutFixture(t, ctx, up, "C313_LATE_ADOPT="+adopt, "C313_WITNESS_BLOCK="+witness)
	id := f.spawn("quiet replacement pins")
	first := waitFakeEvent(t, f.events, "retiring launch", func(e fakeEvent) bool { return e.Event == "launch" })
	f.send(id, "retiring session")
	up.expectRequest(t, 0)
	f.awaitIdle(id)
	f.awaitCapturedPrompt(id, "retiring session")
	ck.NoError(os.WriteFile(witness, nil, 0600))
	const text = "one quiet replacement hand-over"
	f.compact(first.Pid, text)
	waitRecoveryFile(t, f, adopt+".lost")
	waitRecoveryFile(t, f, adopt+".bound")
	replacement := waitFakeEvent(t, f.events, "quiet replacement init", func(e fakeEvent) bool { return e.Event == "init" && e.Pid != first.Pid })
	seen := false
	for _, e := range fakeEvents(t, f.events) {
		if e.Event == "stdin" && e.Pid == replacement.Pid && strings.Contains(e.Text, text) {
			seen = true
		}
		if e.Event == "init" && e.Pid == replacement.Pid {
			ck.True(seen, "replacement must read stdin before init")
			break
		}
	}
	up.expectRequest(t, 1)
	ck.Eq(1, strings.Count(up.body(1), text))
	waitRecoveryFile(t, f, witness+".seen")
	// The exact witness is unavailable to the driver for longer than the old
	// resend interval. The replacement is idle; a timed resend would be read.
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-time.After(11 * time.Second):
	}
	ck.NoError(os.Remove(witness))
	f.awaitPhase(id, "done")
	f.awaitIdle(id)
	count := 0
	for _, e := range fakeEvents(t, f.events) {
		if e.Event == "stdin" && e.Pid == replacement.Pid && strings.Contains(e.Text, text) {
			count++
		}
	}
	ck.Eq(1, count, "no second stdin write to one replacement")
	var state, boundary string
	var rows int
	ck.NoError(f.pool.QueryRow(ctx, `SELECT count(*),min(i.state),min(o.boundary_node_id) FROM conversations.child_compaction o JOIN conversations.agent_inbox i ON i.child_id=o.child_id WHERE o.child_id=$1 AND i.source='handover'`, id).Scan(&rows, &state, &boundary))
	ck.Eq(1, rows)
	ck.Eq("consumed", state)
	ck.NotEq("", boundary)
	f.send(id, "operator after the cut")
	up.expectRequest(t, 2)
	ck.StrContains(up.body(2), "operator after the cut")
}

func waitRecoveryFile(t *testing.T, f *managedCutFixture, path string) {
	t.Helper()
	cutEventually(t, f.ctx, filepath.Base(path), func() bool { _, err := os.Stat(path); return err == nil }, f.d.stderr)
}

func TestCompactionClaudeFaultKillWitnessUnknownThenProof(t *testing.T) {
	requireCutFaults(t)
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	up := newCaptureUpstream(t)
	up.compactReply(0, "retain this witnessed cut after UNKNOWN")
	gate := up.gate(1)
	release := sync.OnceFunc(func() { close(gate) })
	defer release()
	dir := t.TempDir()
	block, probe := filepath.Join(dir, "done"), filepath.Join(dir, "rollback")
	ck.NoError(os.WriteFile(block, nil, 0600))
	f := newManagedCutFixture(t, ctx, up, "C31_TEST_DONE_BLOCK="+block, "C314_ROLLBACK_PROBE="+probe)
	id := f.spawn("pin for delayed exact stop")
	first := waitFakeEvent(t, f.events, "first launch", func(e fakeEvent) bool { return e.Event == "launch" })
	f.send(id, "original context")
	up.expectRequest(t, 0)
	f.awaitCapturedPrompt(id, "original context")
	f.awaitIdle(id)
	var old string
	ck.NoError(f.pool.QueryRow(ctx, `SELECT session_id FROM conversations.child WHERE child_id=$1`, id).Scan(&old))
	const text = "retain this witnessed cut after UNKNOWN"
	f.compact(first.Pid, text)
	newLaunch := waitFakeEvent(t, f.events, "replacement launch", func(e fakeEvent) bool { return e.Event == "launch" && e.Pid != first.Pid })
	up.expectRequest(t, 1)
	release()
	var replacement string
	cutEventually(t, ctx, "durable witnessed request and adopted UUID", func() bool {
		err := f.pool.QueryRow(ctx, `SELECT c.session_id FROM conversations.child c JOIN conversations.conversation k ON k.external_ref=c.child_id JOIN conversations.conversation_turn t ON t.conversation_id=k.id JOIN conversations.conversation_message m ON m.id=t.request_head_id WHERE c.child_id=$1 AND t.status='complete' AND strpos(m.content::text,$2)>0`, id, text).Scan(&replacement)
		return err == nil && replacement != "" && replacement != old
	}, f.d.stderr)
	ck.NoError(f.executorProc.Kill())
	f.stopExecutor()
	cutEventually(t, ctx, "pinned Admin disconnected", func() bool {
		rows, err := f.client.ListExecutors(ctx, authorize(f.token, connect.NewRequest(&pb.ListExecutorsRequest{Kind: "claude"})))
		return err == nil && !slices.ContainsFunc(rows.Msg.GetRows(), func(row *pb.ExecutorRow) bool { return row.GetId() == f.executor && row.GetConnected() })
	}, f.d.stderr)
	// First Kill has no connected Admin to query. Let the witness CAS
	// through only when Kill claims the cut (the fault-overlay seam).
	_, err := f.client.Kill(ctx, authorize(f.token, connect.NewRequest(&pb.KillRequest{ChildId: id})))
	ck.Error(err)
	ck.StrContains(err.Error(), "not confirmed")
	var phase, session, boundary, inboxState string
	read := func() error {
		return f.pool.QueryRow(ctx, `SELECT o.phase,c.session_id,o.boundary_node_id,i.state FROM conversations.child c JOIN conversations.child_compaction o USING(child_id) JOIN conversations.agent_inbox i ON i.id=o.id WHERE c.child_id=$1`, id).Scan(&phase, &session, &boundary, &inboxState)
	}
	ck.NoError(read())
	beforePhase, beforeState := phase, inboxState
	ck.NotEq("", boundary)
	f.startExecutor()
	// Exercise both rollback entries only in the killed driver, after a real
	// exact stop succeeds. The overlay probes one defensive entry directly and
	// forces the outer entry's association precondition to fail for one call.
	waitRecoveryFile(t, f, probe)
	data, err := os.ReadFile(probe)
	ck.NoError(err)
	ck.NoError(read())
	ck.Eq(replacement, session, "rollback after UNKNOWN must not restore the retired UUID")
	ck.Eq("pending", inboxState, "rollback guards must not reject the witnessed inbox")
	ck.StrContains(string(data), "abandoned=false")
	ck.StrContains(string(data), "cannot reconcile witnessed Claude Kill")
	ck.NoError(os.WriteFile(probe+".release", nil, 0600))
	cutEventually(t, ctx, "exact terminal proof settles witnessed inbox", func() bool {
		return read() == nil && (inboxState == "consumed" || session == old)
	}, f.d.stderr)
	ck.Eq(replacement, session, "terminal proof must not restore the retired UUID")
	ck.Eq("done", phase)
	ck.Eq("done", beforePhase)
	ck.Eq("pending", beforeState)
	cutEventually(t, ctx, "Resume after killed driver releases the lifecycle claim", func() bool {
		_, err := f.client.Resume(ctx, authorize(f.token, connect.NewRequest(&pb.ResumeRequest{ChildId: id})))
		if err != nil && strings.Contains(err.Error(), "lifecycle operation already in progress") {
			return false
		}
		ck.NoError(err, "%s", f.d.stderr.tail(6000))
		return true
	}, f.d.stderr)
	resumed := waitFakeEvent(t, f.events, "resume witnessed session", func(e fakeEvent) bool { return e.Event == "launch" && e.Pid != first.Pid && e.Pid != newLaunch.Pid })
	ck.Eq(replacement, argvValue(resumed.Argv, "--resume"))
}

func TestCompactionClaudeFaultNonAdoptableInitDeadline(t *testing.T) {
	requireCutFaults(t)
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 55*time.Second)
	defer cancel()
	up := newCaptureUpstream(t)
	up.compactReply(0, "init is not adoptable")
	marker := filepath.Join(t.TempDir(), "nonadoptable")
	f := newManagedCutFixture(t, ctx, up, "C313_DENY_ADOPTION="+marker)
	f.stopExecutor()
	f.executorEnv = append(f.executorEnv, "FAKE_CLAUDE_EARLY_INIT=1")
	f.startExecutor()
	id := f.spawn("pin for bounded adoption")
	first := waitFakeEvent(t, f.events, "first launch", func(e fakeEvent) bool { return e.Event == "launch" })
	f.send(id, "old context")
	up.expectRequest(t, 0)
	f.awaitIdle(id)
	f.awaitCapturedPrompt(id, "old context")
	f.compact(first.Pid, "init is not adoptable")
	waitRecoveryFile(t, f, marker)
	f.awaitPhase(id, "failed")
	var reason string
	ck.NoError(f.pool.QueryRow(ctx, `SELECT error FROM conversations.child_compaction WHERE child_id=$1`, id).Scan(&reason))
	ck.StrContains(reason, "not durably witnessed")
	// Failed is committed before the driver releases its lifecycle claim.
	cutEventually(t, ctx, "resume after the failed cut releases its claim", func() bool {
		_, err := f.client.Resume(ctx, authorize(f.token, connect.NewRequest(&pb.ResumeRequest{ChildId: id})))
		if err != nil && strings.Contains(err.Error(), "lifecycle operation already in progress") {
			return false
		}
		ck.NoError(err, "%s", f.d.stderr.tail(6000))
		return true
	}, f.d.stderr)
	f.awaitIdle(id)
	f.send(id, "hold released")
	up.expectRequest(t, 1)
	ck.StrContains(up.body(1), "hold released")
}

func TestCompactionClaudeFaultDegradedBootDrivesWitness(t *testing.T) {
	requireCutFaults(t)
	for _, tc := range []struct{ phase, fault string }{
		{"delivering", "scoped-read"}, {"done", "scoped-read"}, {"done", "seed"}, {"done", "dropped"},
	} {
		t.Run(tc.phase+"/"+tc.fault, func(t *testing.T) {
			ck := assert.NewAborting(t)
			ctx, cancel := context.WithTimeout(t.Context(), 95*time.Second)
			defer cancel()
			up := newCaptureUpstream(t)
			up.compactReply(0, "boot reconciles the durable cut")
			files := t.TempDir()
			block := filepath.Join(files, "block")
			mark := filepath.Join(files, "fault")
			ck.NoError(os.WriteFile(block, nil, 0600))
			knob := "C31_TEST_DONE_BLOCK"
			if tc.phase == "done" {
				knob = "C313_CONSUME_BLOCK"
			}
			f := newManagedCutFixture(t, ctx, up, knob+"="+block)
			id := f.spawn("pin survives degraded boot")
			first := waitFakeEvent(t, f.events, "retiring launch", func(e fakeEvent) bool { return e.Event == "launch" })
			f.send(id, "old context")
			up.expectRequest(t, 0)
			f.awaitCapturedPrompt(id, "old context")
			f.awaitIdle(id)
			const text = "boot reconciles the durable cut"
			f.compact(first.Pid, text)
			replacement := waitFakeEvent(t, f.events, "replacement launch", func(e fakeEvent) bool { return e.Event == "launch" && e.Pid != first.Pid })
			up.expectRequest(t, 1)
			var op, adopted string
			cutEventually(t, ctx, "durable witness", func() bool {
				return f.pool.QueryRow(ctx, `SELECT o.id,o.new_session_id FROM conversations.child_compaction o JOIN conversations.conversation k ON k.external_ref=o.child_id JOIN conversations.conversation_turn t ON t.conversation_id=k.id JOIN conversations.conversation_message m ON m.id=t.request_head_id WHERE o.child_id=$1 AND t.status='complete' AND strpos(m.content::text,$2)>0`, id, text).Scan(&op, &adopted) == nil && adopted != ""
			}, f.d.stderr)
			f.awaitPhase(id, tc.phase)
			ck.NoError(f.d.proc.Process.Kill())
			_ = f.d.proc.Wait()
			ck.NoError(f.executorProc.Kill())
			f.stopExecutor()
			ck.NoError(os.Remove(block))
			args := []string{knob + "="}
			proof := filepath.Join(files, "proved")
			if tc.fault == "dropped" {
				// Model an already retired row left by the old delivery path.
				// Do not change its ID, boundary, launch, or stop evidence.
				tag, err := f.pool.Exec(ctx, `UPDATE conversations.agent_inbox SET state='dropped',drop_reason='legacy retirement' WHERE id=$1 AND state='pending'`, op)
				ck.NoError(err)
				ck.Eq(int64(1), tag.RowsAffected())
				args = append(args, "C313_SEED_FAIL="+mark, "C314_DONE_PROOF="+proof)
			} else if tc.fault == "seed" {
				args = append(args, "C313_SEED_FAIL="+mark)
			} else if tc.phase == "done" {
				args = append(args, "C31_TEST_BOOT_GET_OP="+op, "C31_TEST_BOOT_GET_MARK="+mark)
			} else {
				args = append(args, "C313_BOOT_OPEN_ID="+id, "C313_BOOT_OPEN_MARK="+mark)
			}
			f.d = restartDaemon(t, f.d, f.daemonID, args...)
			f.client = f.d.control(t)
			if tc.fault == "seed" || tc.fault == "dropped" {
				waitRecoveryFile(t, f, mark)
			} else {
				waitRecoveryFile(t, f, mark+".2")
			}
			if tc.fault == "dropped" {
				_, err := f.client.Resume(ctx, authorize(f.token, connect.NewRequest(&pb.ResumeRequest{ChildId: id})))
				ck.Error(err)
				ck.StrContains(err.Error(), "compact", "do not attempt ordinary Resume before proof")
				assertCutCaptureFenced(t, f, id, adopted)
			}
			f.startExecutor()
			if tc.phase == "done" && tc.fault != "dropped" {
				// An otherwise valid boot observation cannot install a hold after the
				// row has changed daemon. Change only this fixture's durable owner.
				_, err := f.pool.Exec(ctx, `UPDATE conversations.child SET daemon_id=$2 WHERE child_id=$1`, id, "foreign-"+f.daemonID)
				ck.NoError(err)
				_, err = f.client.Resume(ctx, authorize(f.token, connect.NewRequest(&pb.ResumeRequest{ChildId: id})))
				ck.Error(err)
				ck.StrContains(err.Error(), "cannot verify current owned Claude launch binding")
				var state string
				ck.NoError(f.pool.QueryRow(ctx, `SELECT state FROM conversations.agent_inbox WHERE id=$1`, op).Scan(&state))
				ck.Eq("pending", state)
				_, err = f.pool.Exec(ctx, `UPDATE conversations.child SET daemon_id=$2 WHERE child_id=$1`, id, f.daemonID)
				ck.NoError(err)
				_, err = f.client.Resume(ctx, authorize(f.token, connect.NewRequest(&pb.ResumeRequest{ChildId: id})))
				ck.Error(err)
				ck.StrContains(err.Error(), "compact") // delegated to the claimed driver; no blind generic Resume
			}
			if tc.fault == "dropped" {
				waitRecoveryFile(t, f, proof)
				var count int
				var state, label, boundary string
				ck.NoError(f.pool.QueryRow(ctx, `SELECT count(*) OVER (),i.state,c.labels->>'rafiki/compaction-op',o.boundary_node_id
                  FROM conversations.child c JOIN conversations.child_compaction o USING(child_id)
                  JOIN conversations.agent_inbox i USING(child_id) WHERE c.child_id=$1 AND i.source='handover'`, id).Scan(&count, &state, &label, &boundary))
				ck.Eq(1, count)
				ck.Eq("dropped", state)
				ck.Eq(op, label)
				ck.NotEq("", boundary)
				assertCutCaptureFenced(t, f, id, adopted)
				for _, e := range fakeEvents(t, f.events) {
					if e.Event == "launch" {
						ck.True(e.Pid == first.Pid || e.Pid == replacement.Pid, "no launch before proof reaches the driver")
					}
				}
				ck.NoError(os.WriteFile(proof+".release", nil, 0600))
			}
			resumed := waitFakeEvent(t, f.events, "witnessed session recovered after degraded boot", func(e fakeEvent) bool { return e.Event == "launch" && e.Pid != first.Pid && e.Pid != replacement.Pid })
			ck.Eq(adopted, argvValue(resumed.Argv, "--resume"))
			f.awaitPhase(id, "done")
			f.awaitIdle(id)
			var state string
			ck.NoError(f.pool.QueryRow(ctx, `SELECT state FROM conversations.agent_inbox WHERE id=$1`, op).Scan(&state))
			ck.Eq("consumed", state)
			f.send(id, "operator after boot reconciliation")
			up.expectRequest(t, 2)
			ck.StrContains(up.body(2), "operator after boot reconciliation")
		})
	}
}

func assertCutCaptureFenced(t *testing.T, f *managedCutFixture, id, session string) {
	t.Helper()
	ck := assert.NewAborting(t)
	req, err := http.NewRequestWithContext(f.ctx, http.MethodPost, f.d.proxyURL+"/v1/messages", strings.NewReader(`{"model":"claude-haiku-4-5","max_tokens":8,"messages":[{"role":"user","content":"unconfirmed candidate must not capture"}]}`))
	ck.NoError(err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+f.token)
	req.Header.Set("X-Rafiki-Session", id)
	req.Header.Set("X-Claude-Code-Session-Id", session)
	resp, err := http.DefaultClient.Do(req)
	ck.NoError(err)
	defer resp.Body.Close()
	ck.Eq(http.StatusServiceUnavailable, resp.StatusCode)
}

func TestCompactionClaudeFaultKillAfterConsume(t *testing.T) {
	requireCutFaults(t)
	ck := assert.NewAborting(t)
	ctx, cancel := context.WithTimeout(t.Context(), 75*time.Second)
	defer cancel()
	up := newCaptureUpstream(t)
	up.compactReply(0, "complete before Kill takes claim")
	barrier := filepath.Join(t.TempDir(), "consumed")
	f := newManagedCutFixture(t, ctx, up, "C314_CONSUMED_KILL="+barrier)
	id := f.spawn("pins across settled Kill")
	first := waitFakeEvent(t, f.events, "retiring launch", func(e fakeEvent) bool { return e.Event == "launch" })
	f.send(id, "original session")
	up.expectRequest(t, 0)
	f.awaitIdle(id)
	f.awaitCapturedPrompt(id, "original session")
	f.compact(first.Pid, "complete before Kill takes claim")
	replacement := waitFakeEvent(t, f.events, "replacement", func(e fakeEvent) bool { return e.Event == "launch" && e.Pid != first.Pid })
	up.expectRequest(t, 1)
	waitRecoveryFile(t, f, barrier)
	var witnessed, state, label, boundary string
	ck.NoError(f.pool.QueryRow(ctx, `SELECT c.session_id,i.state,coalesce(c.labels->>'rafiki/compaction-op',''),o.boundary_node_id
  FROM conversations.child c JOIN conversations.child_compaction o USING(child_id) JOIN conversations.agent_inbox i ON i.id=o.id WHERE c.child_id=$1 AND o.phase='done'`, id).Scan(&witnessed, &state, &label, &boundary))
	ck.Eq("consumed", state)
	ck.Eq("", label)
	ck.NotEq("", boundary)
	// The driver holds the claim until Kill sets the real killRequested flag.
	_, err := f.client.Kill(ctx, authorize(f.token, connect.NewRequest(&pb.KillRequest{ChildId: id})))
	ck.NoError(err, "%s", f.d.stderr.tail(6000))
	row, err := f.client.GetChild(ctx, authorize(f.token, connect.NewRequest(&pb.GetChildRequest{ChildId: id})))
	ck.NoError(err)
	ck.Eq("exited", row.Msg.GetChild().GetStatus(), "hold must no longer mask exited as compacting")
	f.resumeAfterClaim(id)
	resumed := waitFakeEvent(t, f.events, "ordinary Resume after Kill", func(e fakeEvent) bool { return e.Event == "launch" && e.Pid != first.Pid && e.Pid != replacement.Pid })
	ck.Eq(witnessed, argvValue(resumed.Argv, "--resume"))
	f.awaitIdle(id)
	f.send(id, "operator after settled Kill")
	up.expectRequest(t, 2)
}
