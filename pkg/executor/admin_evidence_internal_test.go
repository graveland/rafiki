// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"errors"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"go.graveland.dev/rafiki/internal/launchevidence"
	"go.graveland.dev/rafiki/pkg/adminpb"
	"go.graveland.dev/rafiki/pkg/darajapb"
)

func TestAdminCloseClosesPendingLifeline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := NewAdminServer(AdminOptions{LaunchKinds: []string{"claude"}})
		lifeR, lifeW, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		defer lifeR.Close()
		defer lifeW.Close()
		key := launchevidence.Key{ChildID: "c_pending", LaunchID: uuid.NewString()}
		a.m[key.ChildID] = &launched{key: key, lifeline: lifeW}
		a.starting.Add(1)
		defer a.starting.Done()
		closed := make(chan struct{})
		go func() { a.closeWithStartGrace(time.Second); close(closed) }()
		synctest.Wait()
		select {
		case <-closed:
			t.Fatal("Close did not join the pending start")
		default:
		}
		_, err = a.Launch(t.Context(), connect.NewRequest(&adminpb.LaunchRequest{ChildId: "c_other", Spec: &darajapb.ChildSpec{Kind: darajapb.Kind_KIND_CLAUDE}}))
		if connect.CodeOf(err) != connect.CodeUnavailable {
			t.Fatalf("admission remained open: %v", err)
		}
		<-closed
		if _, err = lifeW.Stat(); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("pending Host could still see live writer: %v", err)
		}
	})
}

func TestQueryLaunchActiveClaimOverridesEvidence(t *testing.T) {
	a := NewAdminServer(AdminOptions{})
	key := launchevidence.Key{ChildID: "c_pending", LaunchID: uuid.NewString()}
	a.reapedLaunches[key] = struct{}{}
	a.m[key.ChildID] = &launched{key: key}
	req := connect.NewRequest(&adminpb.QueryLaunchRequest{ChildId: key.ChildID, LaunchId: key.LaunchID})
	resp, _ := a.QueryLaunch(t.Context(), req)
	if resp.Msg.GetOutcome() != adminpb.LaunchOutcome_LAUNCH_OUTCOME_UNKNOWN {
		t.Fatal("proof published before Host retirement")
	}
	delete(a.m, key.ChildID)
	resp, _ = a.QueryLaunch(t.Context(), req)
	if resp.Msg.GetOutcome() != adminpb.LaunchOutcome_LAUNCH_OUTCOME_REAPED {
		t.Fatal("exact proof lost on retirement")
	}
}
