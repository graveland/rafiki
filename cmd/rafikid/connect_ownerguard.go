// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"

	"connectrpc.com/connect"

	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/server"
)

// This file is the non-admin user credential's owner isolation for the
// Connect Control plane — the handler-layer half of owner isolation, the way
// connect_childscope.go is the child credential's subtree half. The policy
// gate (connect_policy.go) admits every user credential to every procedure;
// the per-user boundary therefore lives where the request body is visible, in
// the handlers, behind connectapi's OwnerGuardSource.
//
// ownerGuardFor resolves ONE caller's guard from the request context:
//
//   - nil identity (unix-socket local trust): nil — full authority, as before.
//   - admin user credential: nil — full authority, the executor precedent
//     (connect_executoradmin.go's executorAuthority).
//   - non-admin user credential: a guard bound to id.UserID.
//   - ProvenanceChildToken: nil — the existing ChildScope governs; resolving
//     a guard here would double-check nothing and mis-scope everything.
//   - anything else (bare per-boot secret, attributed): nil — the policy gate
//     already refused it before a handler ran.
//
// ownerGuard reads ownership through Controller.OwnerUserIDForChild, the
// parent-chain attribution walk the proxy face uses (controller.go): a child
// stamped at spawn resolves on its own row; a legacy NULL-owner row under an
// owned ancestor resolves to that ancestor's owner; only a lineage with NO
// owner anywhere — the anonymous UDS spawn shape, and every pre-column
// top-level row — resolves to nothing, and is admin/UDS-only. Foreign,
// unknown, empty and unowned ids all get the ONE refusal text, so a caller
// cannot probe which children exist by asking.

// ownerGuard implements connectapi.OwnerGuard for one non-admin user
// credential.
type ownerGuard struct {
	c      *Controller
	userID string
}

var _ connectapi.OwnerGuard = ownerGuard{}

func (g ownerGuard) owns(childID string) bool {
	owner, ok := g.c.OwnerUserIDForChild(childID)
	return ok && owner == g.userID
}

func (g ownerGuard) Authorize(childID string) error {
	if childID == "" || !g.owns(childID) {
		return connect.NewError(connect.CodePermissionDenied, fmt.Errorf(
			"agent %s is not owned by you; you may only view, steer or kill agents you own", childID))
	}
	return nil
}

func (g ownerGuard) Owns(childID string) bool {
	return childID != "" && g.owns(childID)
}

// OwnsConversation is ChildScope.ConversationInScope with the ownership
// boundary swapped for the subtree one: resolve the conversation to the live
// child row that owns it (the same conversationIDForChild mapping), then
// answer owns on that child. Unresolvable is not owned — refuse, never guess.
//
// The cost is ConversationInScope's, deliberately: one pass over the LIVE
// childstore, and one indexed query per claude-kind row (a fundi row carries
// its conversation UUID on the snapshot). Both are bounded by the live fleet,
// and only ListTasks consults this. A single conversation→owner lookup would
// be cheaper AND would answer for a closed child, but it would also be a
// second resolution path that could disagree with the one ChildScope uses —
// the drift risk this seam exists to avoid. Revisit both together.
func (g ownerGuard) OwnsConversation(conversationID string) bool {
	if conversationID == "" {
		return false
	}
	for _, snap := range g.c.st.List() {
		if g.c.conversationIDForChild(snap) == conversationID {
			return g.owns(snap.ChildID)
		}
	}
	return false
}

func (c *Controller) ownerGuardFor(ctx context.Context) connectapi.OwnerGuard {
	id := server.IdentityFromContext(ctx)
	if id == nil || !id.IsUserCredential() || id.IsAdmin {
		return nil
	}
	return ownerGuard{c: c, userID: id.UserID}
}

// ownerIsolation classifies one Control procedure by how a non-admin user
// credential is bounded on it. The zero value is ownerExempt, which requires
// a reason string — an unreasoned exemption fails the completeness test.
type ownerIsolation uint8

const (
	ownerExempt   ownerIsolation = iota
	ownerGuarded                 // handler calls Authorize on the target before any side effect
	ownerFiltered                // handler narrows the answer to children the caller owns
)

// ownerIsolationTable names every Control procedure's owner isolation, the
// owner twin of controlPolicyTable. TestControlOwnerIsolationCoversEveryProcedure
// walks the Control service descriptor and fails on a gap, a stale name, or an
// exempt entry without a reason.
//
// It is NOT consulted at runtime — the guard runs in the handlers, not in an
// interceptor — so its only job is to make an isolation decision mandatory for
// every RPC that lands.
//
// Classification rule: does the verb act on a child id (or a child's
// conversation)? ownerGuarded. Does it list children or aggregate them?
// ownerFiltered. Otherwise ownerExempt with the reason the procedure's own
// owner boundary already exists (or is deliberately out of scope).
var ownerIsolationTable = map[string]ownerIsolation{
	// Guarded: the handler authorizes the named target through the caller's
	// OwnerGuard before any side effect.
	"Send":        ownerGuarded,
	"Kill":        ownerGuarded,
	"Close":       ownerGuarded,
	"GetChild":    ownerGuarded,
	"SetBudget":   ownerGuarded,
	"SetRouting":  ownerGuarded,
	"SetSettings": ownerGuarded,
	// Provider key writes act on the caller's own keys. The policy gate admits
	// only a named user credential, and the handler resolves the owner from
	// that credential; no request field names an owner.
	"Rename":       ownerGuarded,
	"Resume":       ownerGuarded,
	"SetLabels":    ownerGuarded,
	"SendFrame":    ownerGuarded,
	"GetStreams":   ownerGuarded,
	"ListTasks":    ownerGuarded,
	"StreamEvents": ownerGuarded, // child/subtree subject; the All subject is filtered below
	// GetHistory is guarded on its child_id. Its conversation_id form carries
	// no child to authorize: that read skips the guard and is owner-scoped by
	// childConversationScope to insights.ScopeOwner for a non-admin user (the
	// conversation verbs' boundary), with a scope miss reading exactly like an
	// unknown id.
	"GetHistory":          ownerGuarded,
	"GetContextBreakdown": ownerGuarded,
	"ListClaudeTools":     ownerGuarded,
	"ListAgentTools":      ownerGuarded,
	// Spawn guards parent_child_id, carry_schedules_from, and adopt_children_from.
	// fork_from.child_id may name a closed child, which the guard does not know:
	// Controller.resolveFork checks its owner on the stored row (mayRead).
	// No target check is needed when none are named: the owner stamp comes
	// from the credential.
	"Spawn": ownerGuarded,

	// Filtered: the handler narrows its answer to children the caller owns.
	// StreamEvents' All subject is filtered by a send-side wrapper; the rest
	// filter the rows they return.
	"ListChildren":   ownerFiltered,
	"Search":         ownerFiltered,
	"CloseAllExited": ownerFiltered,
	"Status":         ownerFiltered,

	// Task scopes are bound to the caller's owner.
	"AddTasks":         ownerExempt,
	"UpdateTasks":      ownerExempt,
	"DropTask":         ownerExempt,
	"ClaimTask":        ownerExempt,
	"ReleaseTask":      ownerExempt,
	"SetTaskBlockedBy": ownerExempt,
	"SetTaskName":      ownerExempt,
	"SetTaskContent":   ownerExempt,
	"TaskFrontier":     ownerExempt,
	"ListLedgers":      ownerExempt,

	// Exempt, with the reason recorded in ownerExemptReasons.
	"ConversationSearch":   ownerExempt,
	"ConversationExport":   ownerExempt,
	"ConversationQuery":    ownerExempt,
	"ListConversations":    ownerExempt,
	"ConversationStats":    ownerExempt,
	"ConversationReview":   ownerExempt,
	"ConversationFindings": ownerExempt,

	"Recall":              ownerExempt,
	"RecallContext":       ownerExempt,
	"GetMemory":           ownerExempt,
	"MemoryTree":          ownerExempt,
	"RenderMemory":        ownerExempt,
	"ListPendingMemories": ownerExempt,
	"ApproveMemory":       ownerExempt,
	"RejectMemory":        ownerExempt,
	"PutProjectIdentity":  ownerExempt,
	"ListMemoryTrash":     ownerExempt,
	"RestoreMemory":       ownerExempt,
	"MoveMemoryTree":      ownerExempt,
	"WatchTree":           ownerExempt,
	"PutMemory":           ownerExempt,
	"PutMemoryGuarded":    ownerExempt,
	"DeleteMemory":        ownerExempt,
	"DeleteMemories":      ownerExempt,
	"DeleteMemoryTree":    ownerExempt,
	"CopyMemory":          ownerExempt,
	"MoveMemory":          ownerExempt,
	"MemoryPaths":         ownerExempt,
	"VerifyMemory":        ownerExempt,
	"AppendMemory":        ownerExempt,
	"EditMemory":          ownerExempt,

	"ListSandboxes": ownerExempt,

	"CreateSandbox": ownerExempt,
	"RemoveSandbox": ownerExempt,
	"SyncPath":      ownerExempt,
	"SyncRepo":      ownerExempt,

	"ListPymodules":  ownerExempt,
	"GetPymodule":    ownerExempt,
	"PutPymodule":    ownerExempt,
	"DeletePymodule": ownerExempt,

	"PutPreset":    ownerExempt,
	"DeletePreset": ownerExempt,

	// Tag is guarded on child_id: the node a tag names lives in some child's
	// conversation, so the handler authorizes that child through the guard
	// before the store is touched.
	"Tag":      ownerGuarded,
	"Untag":    ownerExempt,
	"ListTags": ownerExempt,

	"ListModelAliases": ownerExempt,
	"PutModelAlias":    ownerExempt,
	"DeleteModelAlias": ownerExempt,

	"Report":    ownerExempt,
	"Receive":   ownerExempt,
	"SetResult": ownerExempt,

	"ListModels":         ownerExempt,
	"ListPresets":        ownerExempt,
	"GetPreset":          ownerExempt,
	"GetRateLimitStatus": ownerExempt,
	"ModelInfo":          ownerExempt,
	"ModelRoutes":        ownerExempt,
	"ListProviderBans":   ownerExempt,
	"ListBuiltinTools":   ownerExempt,
	"ListRoutes":         ownerExempt,

	"ListExecutors":   ownerExempt,
	"EnrollExecutor":  ownerExempt,
	"CreateExecutor":  ownerExempt,
	"LabelExecutor":   ownerExempt,
	"DisableExecutor": ownerExempt,
	"EnableExecutor":  ownerExempt,
	"DeleteExecutor":  ownerExempt,

	// Installing executors over ssh: the installer derives the owner from the
	// connection and checks the executor's owner itself.
	"InstallExecutor":   ownerExempt,
	"UninstallExecutor": ownerExempt,

	"ExecutorSession": ownerExempt,

	"CreateUser": ownerExempt,
	"ListUsers":  ownerExempt,
	"RemoveUser": ownerExempt,
	"UpdateUser": ownerExempt,

	"MintToken":   ownerExempt,
	"ListTokens":  ownerExempt,
	"RevokeToken": ownerExempt,

	"BeginProviderLogin":       ownerExempt,
	"CompleteProviderLogin":    ownerExempt,
	"DeleteProviderCredential": ownerExempt,

	"BeginMcpLogin":       ownerExempt,
	"CompleteMcpLogin":    ownerExempt,
	"DeleteMcpCredential": ownerExempt,

	"ListSkills":      ownerExempt,
	"GetSkill":        ownerExempt,
	"DeleteSkill":     ownerExempt,
	"SetSkillEnabled": ownerExempt,

	"AddRepo":     ownerExempt,
	"ListRepos":   ownerExempt,
	"RefreshRepo": ownerExempt,
	"SetRepo":     ownerExempt,
	"RemoveRepo":  ownerExempt,

	"RecallBackfill": ownerExempt,
	"RecallStatus":   ownerExempt,

	// Secret definitions: the owner is the caller's own user id, resolved from
	// the connection, and no request field names one. An import writes
	// definitions for that same owner, so it is exempt too.
	"PutSecretDefinition":     ownerExempt,
	"DeleteSecretDefinition":  ownerExempt,
	"ListSecretDefinitions":   ownerExempt,
	"PutSecretValue":          ownerExempt,
	"ImportSecretDefinitions": ownerExempt,

	// Provider keys: the owner is the caller's own user id, resolved from the
	// connection, and no request field names one. Delete's in_use_by lists
	// only that owner's live agents.
	"PutProviderKey":        ownerExempt,
	"ListProviderKeys":      ownerExempt,
	"SetDefaultProviderKey": ownerExempt,
	"DeleteProviderKey":     ownerExempt,
	"SetBackgroundSpend":    ownerExempt,

	// Push devices: the owner is the caller's own user id, and the store looks a
	// device id up under that owner.
	"GetPushSetup":     ownerExempt,
	"PutPushDevice":    ownerExempt,
	"ListPushDevices":  ownerExempt,
	"DeletePushDevice": ownerExempt,
	"TestPush":         ownerExempt,
	"ReportActivity":   ownerExempt,
	"WatchNotices":     ownerExempt,
	"SeeNotice":        ownerExempt,

	// MCP definitions: the owner is the caller's own user id, resolved from the
	// connection, and no request field names one.
	"PutMcpDefinition":    ownerExempt,
	"ListMcpDefinitions":  ownerExempt,
	"DeleteMcpDefinition": ownerExempt,
	"TestMcpDefinition":   ownerExempt,

	"Notify": ownerExempt,

	// Operator questions: the store scopes every read and write to the owner the
	// handler resolves from the credential, so a foreign id and a missing one
	// get the same NotFound before any row is touched.
	"ListQuestions":    ownerExempt,
	"GetQuestion":      ownerExempt,
	"CreateQuestion":   ownerExempt,
	"UpdateQuestion":   ownerExempt,
	"WithdrawQuestion": ownerExempt,
	"ReplyQuestion":    ownerExempt,
	"AnswerQuestion":   ownerExempt,
	"AnswerGroup":      ownerExempt,
	"WatchQuestions":   ownerExempt,

	"DarajaLaunch": ownerExempt,
	"DarajaSend":   ownerExempt,
	"DarajaWatch":  ownerExempt,

	"BanProvider":   ownerExempt,
	"UnbanProvider": ownerExempt,
	"SetRoute":      ownerExempt,
	"DeleteRoute":   ownerExempt,

	"ShutdownDaemon": ownerExempt,
}

// ownerExemptReasons is why each ownerExempt procedure needs no handler-layer
// owner guard. The completeness test requires one non-empty entry per exempt
// procedure: an exemption nobody justified is how a leak ships.
var ownerExemptReasons = map[string]string{
	"AddTasks":             "ledger key is the caller's own owner",
	"UpdateTasks":          "ledger key is the caller's own owner",
	"DropTask":             "ledger key is the caller's own owner",
	"ClaimTask":            "ledger key is the caller's own owner",
	"ReleaseTask":          "ledger key is the caller's own owner",
	"SetTaskBlockedBy":     "ledger key is the caller's own owner",
	"SetTaskName":          "ledger key is the caller's own owner",
	"SetTaskContent":       "ledger key is the caller's own owner",
	"TaskFrontier":         "ledger key is the caller's own owner",
	"ListLedgers":          "ledger key is the caller's own owner",
	"ConversationSearch":   "conversation verbs are owner-scoped by scopeFor to insights.ScopeOwner for a non-admin user",
	"ConversationExport":   "conversation verbs are owner-scoped by scopeFor to insights.ScopeOwner for a non-admin user",
	"ConversationQuery":    "conversation verbs are owner-scoped by scopeFor to insights.ScopeOwner for a non-admin user",
	"ListConversations":    "conversation verbs are owner-scoped by scopeFor to insights.ScopeOwner for a non-admin user",
	"ConversationStats":    "conversation verbs are owner-scoped by scopeFor to insights.ScopeOwner for a non-admin user",
	"ConversationReview":   "conversation verbs are owner-scoped by scopeFor to insights.ScopeOwner for a non-admin user",
	"ConversationFindings": "conversation verbs are owner-scoped by scopeFor to insights.ScopeOwner for a non-admin user",

	"Recall":              "recallOwner binds the caller's owner's non-admin identity",
	"RecallContext":       "recallOwner binds the caller's owner's non-admin identity",
	"GetMemory":           "recallOwner binds the caller's owner's non-admin identity",
	"WatchTree":           "streams only the caller's owner's own tree",
	"MemoryTree":          "recallOwner binds the caller's owner's non-admin identity",
	"RenderMemory":        "snapshot is scoped to the caller's own user ID",
	"ListPendingMemories": "strict handler binds the named credential to its own memory owner with no admin override",
	"ApproveMemory":       "strict handler binds the named credential to its own memory owner with no admin override",
	"RejectMemory":        "strict handler binds the named credential to its own memory owner with no admin override",
	"PutProjectIdentity":  "strict handler binds the named credential to its own memory owner with no admin override",
	"ListMemoryTrash":     "strict handler binds the named credential to its own memory owner with no admin override",
	"RestoreMemory":       "strict handler binds the named credential to its own memory owner with no admin override",
	"MoveMemoryTree":      "strict handler binds the named credential to its own memory owner with no admin override",
	"PutMemory":           "recallOwner binds the caller's owner's non-admin identity",
	"PutMemoryGuarded":    "recallOwner binds the caller's owner's non-admin identity",
	"DeleteMemory":        "recallOwner binds the caller's owner's non-admin identity",
	"DeleteMemories":      "recallOwner binds the caller's owner's non-admin identity",
	"DeleteMemoryTree":    "recallOwner binds the caller's owner's non-admin identity",
	"CopyMemory":          "recallOwner binds the caller's owner's non-admin identity",
	"MoveMemory":          "recallOwner binds the caller's owner's non-admin identity",
	"MemoryPaths":         "recallOwner binds the caller's owner's non-admin identity",
	"VerifyMemory":        "recallOwner binds the caller's owner's non-admin identity",
	"AppendMemory":        "recallOwner binds the caller's owner's non-admin identity",
	"EditMemory":          "recallOwner binds the caller's owner's non-admin identity",

	"ListSandboxes": "ownerScoped: answers the caller's owner's rows",

	"CreateSandbox": "sandboxCaller resolves the owner from the credential; the Controller enforces",
	"RemoveSandbox": "sandboxCaller resolves the owner from the credential; the Controller enforces",
	"SyncPath":      "sandboxCaller resolves the owner from the credential; the Controller enforces",
	"SyncRepo":      "sandboxCaller resolves the owner from the credential; the Controller enforces",

	"ListModelAliases": "model aliases resolve against the connection's owner",
	"PutModelAlias":    "model aliases resolve against the connection's owner",
	"DeleteModelAlias": "model aliases resolve against the connection's owner",

	"ListPymodules":  "the caller's owner's pymodule corpus",
	"GetPymodule":    "the caller's owner's pymodule corpus",
	"PutPymodule":    "the caller's owner's pymodule corpus",
	"DeletePymodule": "the caller's owner's pymodule corpus",

	"PutPreset":    "presets resolve against the connection's owner",
	"DeletePreset": "presets resolve against the connection's owner",

	"PutSecretDefinition":     "owner is the caller's own user id; no request field names an owner",
	"DeleteSecretDefinition":  "owner is the caller's own user id; no request field names an owner",
	"ListSecretDefinitions":   "owner is the caller's own user id; no request field names an owner",
	"PutSecretValue":          "owner is the caller's own user id; no request field names an owner",
	"ImportSecretDefinitions": "owner is the caller's own user id; no request field names an owner",

	"PutProviderKey":        "owner is the caller's own user id; no request field names an owner",
	"ListProviderKeys":      "owner is the caller's own user id; no request field names an owner",
	"SetDefaultProviderKey": "owner is the caller's own user id; no request field names an owner",
	"DeleteProviderKey":     "owner is the caller's own user id; no request field names an owner; in_use_by lists only that owner's agents",
	"SetBackgroundSpend":    "owner is the caller's own user id; no request field names an owner",

	"GetPushSetup":     "owner is the caller's own user id; no request field names an owner",
	"PutPushDevice":    "owner is the caller's own user id; no request field names an owner",
	"ListPushDevices":  "owner is the caller's own user id; no request field names an owner",
	"DeletePushDevice": "owner is the caller's own user id; no request field names an owner; a device id is looked up under that owner",
	"TestPush":         "owner is the caller's own user id; no request field names an owner; a device id is looked up under that owner",
	"ReportActivity":   "owner is the caller's own user id; no request field names an owner",
	"WatchNotices":     "owner is the caller's own user id; no request field names an owner",
	"SeeNotice":        "owner is the caller's own user id; no request field names an owner; a notice id is looked up under that owner",

	"PutMcpDefinition":    "owner is the caller's own user id; no request field names an owner",
	"ListMcpDefinitions":  "owner is the caller's own user id; no request field names an owner",
	"DeleteMcpDefinition": "owner is the caller's own user id; no request field names an owner",
	"TestMcpDefinition":   "owner is the caller's own user id; no request field names an owner",

	"Untag":    "tags are keyed by the connection's owner in pkg/tagsdb; a foreign tag id is not found",
	"ListTags": "tags are keyed by the connection's owner in pkg/tagsdb; a foreign tag id is not found",

	"Report":    "identity-position verbs: a user credential names no child and the handler refuses by construction",
	"Receive":   "identity-position verbs: a user credential names no child and the handler refuses by construction",
	"SetResult": "identity-position verbs: a user credential names no child and the handler refuses by construction",

	"ListModels":         "read-only, non-scoped facts; no owner dimension (anyCaller)",
	"ListPresets":        "read-only, non-scoped facts; no owner dimension (anyCaller)",
	"GetPreset":          "read-only, non-scoped facts; no owner dimension (anyCaller)",
	"GetRateLimitStatus": "read-only, non-scoped facts; no owner dimension (anyCaller)",
	"ModelInfo":          "read-only, non-scoped facts; no owner dimension (anyCaller)",
	"ModelRoutes":        "read-only, non-scoped facts; no owner dimension (anyCaller)",
	"ListBuiltinTools":   "the built-in tools of this build; no owner dimension",
	"ListProviderBans":   "read-only, non-scoped facts; no owner dimension (anyCaller)",
	"ListRoutes":         "read-only, non-scoped facts; no owner dimension (anyCaller)",

	"ListExecutors":     "executorAuthority scopes to the caller's rows; enroll/create stamp the owner from the connection",
	"EnrollExecutor":    "executorAuthority scopes to the caller's rows; enroll/create stamp the owner from the connection",
	"CreateExecutor":    "executorAuthority scopes to the caller's rows; enroll/create stamp the owner from the connection",
	"LabelExecutor":     "executorAuthority scopes to the caller's rows; enroll/create stamp the owner from the connection",
	"DisableExecutor":   "executorAuthority scopes to the caller's rows; enroll/create stamp the owner from the connection",
	"EnableExecutor":    "executorAuthority scopes to the caller's rows; enroll/create stamp the owner from the connection",
	"DeleteExecutor":    "executorAuthority scopes to the caller's rows; enroll/create stamp the owner from the connection",
	"InstallExecutor":   "the installer derives the owner from the connection and checks the executor's owner itself",
	"UninstallExecutor": "the installer derives the owner from the connection and checks the executor's owner itself",

	"ExecutorSession": "executor surface; owner checks are the executor admin seam's concern (out of scope)",

	"CreateUser": "admin check in the handler",
	"ListUsers":  "admin check in the handler",
	"RemoveUser": "admin check in the handler",
	"UpdateUser": "admin check in the handler",

	"MintToken":   "self-scoped: a user manages its own credentials",
	"ListTokens":  "self-scoped: a user manages its own credentials",
	"RevokeToken": "self-scoped: a user manages its own credentials",

	"BeginProviderLogin":       "self-scoped: a user manages its own provider logins",
	"CompleteProviderLogin":    "self-scoped: a user manages its own provider logins",
	"DeleteProviderCredential": "self-scoped: a user manages its own provider logins",

	"BeginMcpLogin":       "self-scoped: the handler binds the grant to the caller's OWN user id (mcpLoginOwner) — an admin gets only its own grants and cannot name another user's",
	"CompleteMcpLogin":    "self-scoped: the handler completes only a login the caller's own user id began (mcpLoginOwner + the engine's owner binding)",
	"DeleteMcpCredential": "self-scoped: the handler deletes only the caller's own grants (mcpLoginOwner); the store is owner-keyed",

	"ListSkills":      "owner-layered skill store",
	"GetSkill":        "owner-layered skill store",
	"DeleteSkill":     "owner-layered skill store",
	"SetSkillEnabled": "owner-layered skill store",

	"AddRepo":     "per-owner repos",
	"ListRepos":   "per-owner repos",
	"RefreshRepo": "per-owner repos",
	"SetRepo":     "per-owner repos",
	"RemoveRepo":  "per-owner repos",

	"RecallBackfill": "recall owner binding",
	"RecallStatus":   "recall owner binding",

	"Notify": "the owner is resolved from the connection identity; a user targets only its own top-level agents",

	"ListQuestions":    "question rows are owner-scoped in the store; the handler binds the caller's owner",
	"GetQuestion":      "question rows are owner-scoped in the store; the handler binds the caller's owner",
	"CreateQuestion":   "question rows are owner-scoped in the store; the handler binds the caller's owner",
	"UpdateQuestion":   "question rows are owner-scoped in the store; the handler binds the caller's owner",
	"WithdrawQuestion": "question rows are owner-scoped in the store; the handler binds the caller's owner",
	"ReplyQuestion":    "question rows are owner-scoped in the store; the handler binds the caller's owner",
	"AnswerQuestion":   "question rows are owner-scoped in the store; the handler binds the caller's owner",
	"AnswerGroup":      "question rows are owner-scoped in the store; the handler binds the caller's owner",
	"WatchQuestions":   "question rows are owner-scoped in the store; the handler binds the caller's owner",

	"DarajaLaunch": "daraja children carry no childstore row or owner; cross-user daraja isolation is a documented gap (out of scope)",
	"DarajaSend":   "daraja children carry no childstore row or owner; cross-user daraja isolation is a documented gap (out of scope)",
	"DarajaWatch":  "daraja children carry no childstore row or owner; cross-user daraja isolation is a documented gap (out of scope)",

	"BanProvider":   "daemon-wide operator settings; admin-gating management verbs is out of scope",
	"UnbanProvider": "daemon-wide operator settings; admin-gating management verbs is out of scope",
	"SetRoute":      "daemon-wide operator settings; admin-gating management verbs is out of scope",
	"DeleteRoute":   "daemon-wide operator settings; admin-gating management verbs is out of scope",

	"ShutdownDaemon": "unimplemented stub; no child data",
}
