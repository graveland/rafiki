// SPDX-License-Identifier: Apache-2.0

package darajapool

import (
	"testing"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/upgradeconn"
)

func TestTicketRedeemsOnce(t *testing.T) {
	c := assert.NewCollecting(t)
	r := NewRegistry()
	tk, err := r.MintTicket("c1")
	c.Require().NoError(err)
	identity, _, err := r.rotate(upgradeconn.SchemeTicket, tk, "")
	c.Require().NoError(err)
	c.Eq("c1", identity.childID)
	_, _, err = r.rotate(upgradeconn.SchemeTicket, tk, "")
	c.Error(err, "a spent ticket redeemed a second time")
}

func TestCredentialIsBoundToItsChild(t *testing.T) {
	c := assert.NewCollecting(t)
	r := NewRegistry()
	cred := newReplayGeneration(t, New(r), "c1").credential
	c.True(r.CheckCredential(cred, "c1"), "the issuing child was rejected")
	c.False(r.CheckCredential(cred, "c2"), "a credential issued for c1 authenticated c2")
	c.False(r.CheckCredential("not-a-credential", "c1"), "an unknown credential was accepted")
}

func TestEmptyCredentialIsRefused(t *testing.T) {
	r := NewRegistry()
	assert.NewCollecting(t).False(r.CheckCredential("", "c1"), "an empty credential authenticated a child")
	newReplayGeneration(t, New(r), "c1")
	if r.CheckCredential("", "c1") {
		t.Error("an empty credential authenticated a child that HAS one")
	}
}

func TestForgetRevokesEverything(t *testing.T) {
	c := assert.NewCollecting(t)
	r := NewRegistry()
	tk, err := r.MintTicket("c1")
	c.Require().NoError(err)
	cred := newReplayGeneration(t, New(r), "c1").credential
	r.Forget("c1")
	_, _, err = r.rotate(upgradeconn.SchemeTicket, tk, "")
	c.Error(err, "a forgotten child's ticket still redeems")
	c.False(r.CheckCredential(cred, "c1"), "a forgotten child's credential still authenticates")
}
