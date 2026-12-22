// SPDX-License-Identifier: Apache-2.0

package main

import (
	"log/slog"
	"sort"

	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/executors"
)

// relayServesOwner reports whether an executor may relay a shared (operator
// configured) MCP server or provider for a child of ownerUserID: the owner's
// own executor, or an unowned one.
//
// It is wider than executorAdmitsChild, under which an unowned executor serves
// only unowned children: a workspace is a grant of the machine, while a relay
// reaches only what that machine's operator declared by name, and an unowned
// executor is how one machine hosts a server for every user. An executor owned
// by anyone else never qualifies, because what it relays runs with that
// person's credentials. An ownerless child qualifies for unowned executors
// alone.
func relayServesOwner(e executors.Executor, ownerUserID string) bool {
	return e.OwnerUserID == "" || e.OwnerUserID == ownerUserID
}

// relayCandidates is the live executors that may relay for ownerUserID, in the
// order they are tried: the owner's own before unowned ones, then by id, so the
// same entry resolves to the same machine every time.
//
// A sandbox is never a candidate, whoever owns it. An agent can create one and
// chooses its image and labels, so it can advertise any name and match any
// selector; relaying through it would hand that agent the provider key and the
// prompts of every later spawn it captured.
//
// An executor's owner is fixed at enrollment, so a check here holds for as long
// as the caller keeps the id.
func relayCandidates(pool *execpool.Pool, ownerUserID string) []execpool.LiveExecutor {
	var out []execpool.LiveExecutor
	for _, le := range pool.Live() {
		if !isSandboxRow(le.Executor) && relayServesOwner(le.Executor, ownerUserID) {
			out = append(out, le)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i].Executor, out[j].Executor
		if (a.OwnerUserID == "") != (b.OwnerUserID == "") {
			return b.OwnerUserID == ""
		}
		return a.ID < b.ID
	})
	return out
}

// logForeignRelay runs when resolution found nothing usable. It tells the
// operator, in the daemon log only, that a live executor would have matched but belongs to another user. The spawn error says
// just that nothing is available: naming the machine there would disclose one
// user's executors to another.
func logForeignRelay(pool *execpool.Pool, ownerUserID string, sel executors.Selector, what, name string, advertises func(execpool.LiveExecutor) bool) {
	for _, le := range pool.Live() {
		if isSandboxRow(le.Executor) || relayServesOwner(le.Executor, ownerUserID) || !advertises(le) || !sel.Matches(le.Executor.Labels) {
			continue
		}
		slog.Warn("via_executor: matching executor belongs to another user and was not used; enroll it unowned to share it",
			"kind", what, "name", name, "executor", le.Executor.ID, "childOwner", ownerUserID)
	}
}
