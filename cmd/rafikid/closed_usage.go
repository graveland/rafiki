// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"strings"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/insights"
)

// usageForMembers returns the usage rows of every conversation the members
// reach, unpriced, from one UsageByConversation read. The selector names each
// member once; a conversation two members reach (a claude parent's thread
// branch and the native subagent row that claims it) is selected once by the
// SQL, so no dedupe is needed here.
//
// Closed members are read like open ones: a closed child's conversation can
// still change (a resumed parent re-enters a closed native thread, or a turn
// completes after the kill), so any caching belongs to the coster, keyed by
// conversation and invalidated by the writes, never to a per-child memo here.
func (c *Controller) usageForMembers(ctx context.Context, members []childstore.LineageMember) ([]insights.ConversationUsage, error) {
	if c.coster == nil {
		return nil, errors.New("no cost source configured")
	}
	var sel insights.SubtreeSelector
	asked := make(map[string]bool, len(members))
	for _, m := range members {
		if !asked[m.ChildID] {
			addLineageMember(&sel, m)
			asked[m.ChildID] = true
		}
	}
	return c.coster.UsageByConversation(ctx, sel)
}

// usageKey identifies one usage row: a conversation's tokens on one model. Two
// members reaching the same conversation produce this key twice.
type usageKey struct {
	conversationID string
	model          string
}

// memberOwnsUsage reports whether a usage row belongs to a member. The three
// arms are the three routes addLineageMember asks the query for, read back per
// member: the conversation is the member's own (its conversation_id, or the
// session id a fundi child runs its turns in), or the row's external ref names
// the child or one of its thread branches ("<child id>:<thread>") — the branch
// a Claude Code WebFetch/WebSearch helper forks, which is a tool call its parent
// made.
func memberOwnsUsage(m childstore.LineageMember, u insights.ConversationUsage) bool {
	if u.ConversationID != "" && (u.ConversationID == m.ConversationID || u.ConversationID == m.SessionID) {
		return true
	}
	if m.ChildID == "" || u.ExternalRef == "" {
		return false
	}
	return u.ExternalRef == m.ChildID || strings.HasPrefix(u.ExternalRef, m.ChildID+threadRefSep)
}

// usageOwnedBy selects the rows among usage that a member owns.
func usageOwnedBy(usage []insights.ConversationUsage, m childstore.LineageMember) []insights.ConversationUsage {
	var out []insights.ConversationUsage
	for _, u := range usage {
		if memberOwnsUsage(m, u) {
			out = append(out, u)
		}
	}
	return out
}

// usageOfMembers is usageOwnedBy over several members, deduplicated by
// (conversation, model), so pricing a subtree counts a shared conversation once.
func usageOfMembers(usage []insights.ConversationUsage, members []childstore.LineageMember) []insights.ConversationUsage {
	seen := make(map[usageKey]struct{}, len(usage))
	var out []insights.ConversationUsage
	for _, m := range members {
		for _, u := range usageOwnedBy(usage, m) {
			key := usageKey{conversationID: u.ConversationID, model: u.Model}
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			out = append(out, u)
		}
	}
	return out
}
