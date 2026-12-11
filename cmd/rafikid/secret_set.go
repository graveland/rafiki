// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/secrets"
)

// secretSetPtr returns a pointer to a copy of set, or nil when set is nil, so
// the tri-state survives a snapshot to request round trip: nil means the field
// was absent, a non-nil empty slice means "none".
func secretSetPtr(set []string) *[]string {
	if set == nil {
		return nil
	}
	cp := append([]string{}, set...)
	return &cp
}

// secretSetNativeRefusal is the one refusal a claude child in native workspace
// mode gets for a non-empty set, at spawn and again on resume. It names the
// reason rather than the rule, because the fix is a different mode (or a
// different spawner), not a smaller set: Claude Code's own Bash and Read act on
// the launch host and no daemon scrubbing ever sees their output.
const secretSetNativeRefusal = "secrets need rafiki workspace tools; this claude child runs Claude Code's native tools"

// resolveSecretSet decides the child's OWN secret patterns at spawn. It runs
// once, after applyPreset and the workspace-tools resolution (both feed it) and
// before anything is written, so a refusal starts no process.
//
// The default when the request names nothing is a copy of the spawning parent's
// stored set: a setting too locked down to use gets bypassed by agents reaching
// for the credential directly, with no scrubbing and no record. A top-level
// spawn has no parent to inherit from, so the daemon's default there is the
// empty set (the client supplies the convenience).
func (c *Controller) resolveSecretSet(ctx context.Context, req protocol.SpawnRequest, kind, workspaceTools, ownerUserID string) ([]string, error) {
	own, err := c.requestedSecretSet(req)
	if err != nil {
		return nil, err
	}
	for _, pattern := range own {
		if err := secrets.ValidPattern(pattern); err != nil {
			return nil, &connectapi.ControllerError{
				Code:    protocol.ErrInvalidArgs,
				Message: err.Error(),
			}
		}
	}
	if len(own) == 0 {
		return own, nil
	}

	// An ownerless child has no namespace to resolve a definition from, and no
	// executor to send a value to: every owned-only path would refuse the call
	// later, one paid turn at a time.
	if ownerUserID == "" {
		return nil, &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: "secrets require an owned agent",
		}
	}
	// A native-mode claude child's tools run on the launch host and never pass
	// through the daemon, so a set there would grant nothing and scrub nothing.
	if kind == protocol.KindClaude && workspaceTools != protocol.WorkspaceToolsRafiki {
		return nil, &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: secretSetNativeRefusal,
		}
	}
	// The typo check is for a grant someone just wrote, so it runs only on a
	// set the caller DECLARED: the request's own, or a preset's, which
	// applyPreset fills into the request. A set inherited from the parent is
	// not retyped here, and a literal whose definition has since been deleted
	// must not stop that parent spawning workers; the use-time chain already
	// refuses a name with no live definition, which is where the deletion
	// belongs.
	if req.Secrets != nil {
		if err := c.checkSecretLiterals(ctx, req.ParentChildID, own, ownerUserID); err != nil {
			return nil, err
		}
	}
	return own, nil
}

// requestedSecretSet is the stored own set: the request's patterns when it
// named any (an explicit empty set IS "none"), else the parent's stored set,
// else none. The copies matter: the parent's slice belongs to a live Session
// and the request's to the caller, and the returned slice is stored on the new
// child.
func (c *Controller) requestedSecretSet(req protocol.SpawnRequest) ([]string, error) {
	if req.Secrets != nil {
		return append([]string{}, (*req.Secrets)...), nil
	}
	if req.ParentChildID == "" {
		return []string{}, nil
	}
	parent, ok := c.st.Get(req.ParentChildID)
	if !ok {
		// computeLineageLabels refuses an unknown parent later; refusing here
		// keeps this function's answer honest instead of silently returning
		// "none" for a parent that is not there.
		return nil, &connectapi.ControllerError{
			Code:    protocol.ErrChildNotFound,
			Message: "parentChildId: no such child: " + req.ParentChildID,
		}
	}
	return append([]string{}, parent.SecretSet...), nil
}

// checkSecretLiterals refuses a LITERAL pattern that matches no live definition
// the parent chain allows, which is how a typo (`gihtub`) is caught at spawn
// instead of at the first call. A glob and `all` are never refused: they may
// match a definition created later, which is why the set is stored as patterns.
//
// It reads the definitions through the store, so a daemon with no database
// refuses any non-empty literal set with "secrets need a database" rather than
// accepting a set nothing can ever resolve.
func (c *Controller) checkSecretLiterals(ctx context.Context, parentChildID string, own []string, ownerUserID string) error {
	literals := make([]string, 0, len(own))
	for _, pattern := range own {
		if secrets.IsLiteral(pattern) {
			literals = append(literals, pattern)
		}
	}
	if len(literals) == 0 {
		return nil
	}
	if c.secrets.store == nil {
		return &connectapi.ControllerError{
			Code:    protocol.ErrInvalidArgs,
			Message: "secrets need a database",
		}
	}

	defs, err := c.secrets.store.ListDefinitions(ctx, ownerUserID)
	if err != nil {
		return fmt.Errorf("spawn: list secret definitions: %w", err)
	}
	live := make(map[string]bool, len(defs))
	for _, d := range defs {
		live[d.Name] = true
	}

	ancestors, err := c.ancestorSecretSets(ctx, parentChildID)
	if err != nil {
		return err
	}
	chain := append([][]string{own}, ancestors...)
	for _, name := range literals {
		// Unknown and ungranted share one text, the same rule the call side
		// follows, so a refusal is not an oracle for names this agent cannot
		// use.
		if !live[name] || !secrets.ChainAllows(chain, name) {
			return &connectapi.ControllerError{
				Code:    protocol.ErrInvalidArgs,
				Message: fmt.Sprintf("unknown secret %q: no definition of yours with that name is allowed by this agent's ancestry", name),
			}
		}
	}
	return nil
}

// ancestorSecretSets returns the sets of parentChildID and each of ITS
// ancestors, nearest first, closed ancestors included. It is the chain the
// use-time check narrows against, so it must be the same read: the lineage
// source, never the live store (a closed ancestor is still an ancestor).
//
// An empty parentChildID is a top-level spawn: no ancestors, no chain.
func (c *Controller) ancestorSecretSets(ctx context.Context, parentChildID string) ([][]string, error) {
	if parentChildID == "" {
		return nil, nil
	}
	rows, err := c.secretLineageRows(ctx, parentChildID)
	if err != nil {
		return nil, err
	}
	return secretChainFrom(rows, parentChildID)
}

// secretLineageRows reads the lineage of childID's TREE, which is what a
// secret chain needs: Lineage returns the id's own line (its descendants), and
// every ancestor is ABOVE it, so the read is rooted at the tree's root and the
// walk goes up from the child. Reading the child's own line instead would
// return a chain of one and silently widen the child past its grandparents.
//
// A child with no live row has no readable root, and falling back to its own id
// would answer with a one-link chain that looks valid: an ERROR instead, so a
// caller reaching a closed child (a job-exit path, say) learns the chain is
// unavailable rather than silently losing every ancestor's narrowing.
func (c *Controller) secretLineageRows(ctx context.Context, childID string) ([]childstore.LineageRow, error) {
	root := c.st.RootOf(childID)
	if root == "" {
		return nil, fmt.Errorf("secret chain for %s: no live child row to read the tree's root from", childID)
	}
	return c.lineageRows(ctx, root)
}

// secretChain returns the owner and the secret chain of a child: the child's
// own set first, then each ancestor's, nearest first, closed ancestors
// included. It is what the call side narrows a name against.
//
// The chain is read from the lineage source (which is the database), so a nil
// source is an ERROR and never an empty chain: answering "no sets" would deny
// every name, and answering "no ancestors" would WIDEN a child past its
// parents' narrowing.
func (c *Controller) secretChain(ctx context.Context, childID string) (string, [][]string, error) {
	if childID == "" {
		return "", nil, fmt.Errorf("secret chain: no child id")
	}
	// An ownerless or unknown child has no namespace to resolve a definition
	// from, so it is refused here rather than handed an empty owner a caller
	// could pass on to the store as an owner-scoped read.
	owner, ok := c.OwnerUserIDForChild(childID)
	if !ok || owner == "" {
		return "", nil, fmt.Errorf("secret chain for %s: no owner", childID)
	}

	rows, err := c.secretLineageRows(ctx, childID)
	if err != nil {
		return "", nil, err
	}
	chain, err := secretChainFrom(rows, childID)
	if err != nil {
		return "", nil, fmt.Errorf("secret chain for %s: %w", childID, err)
	}
	if len(chain) == 0 {
		// The child has no row in the lineage read. That is not "no sets": it
		// is a lineage that cannot answer, and a call side must not treat it
		// as an empty chain.
		return "", nil, fmt.Errorf("secret chain for %s: no lineage row", childID)
	}
	return owner, chain, nil
}

// secretChainFrom walks from childID up the parent labels of one lineage read.
// It is the in-memory half shared by secretChain and the spawn-time ancestor
// check; both see the same rows, so the two can never disagree about a chain.
//
// A parent label that names a row the read does not contain is an ERROR, not
// the end of the walk: a lineage read can omit a row (a child written by a
// pre-lineage daemon has no lineage columns), and stopping there would drop
// every ancestor's narrowing ABOVE the gap, widening the child's set. A
// missing CHILD row is not this function's error; secretChain reports that as
// "no lineage row".
//
// The hop bound is a cycle guard, not a depth limit: parent labels only point
// at earlier children, and a corrupt cycle ends the walk rather than hanging.
func secretChainFrom(rows []childstore.LineageRow, childID string) ([][]string, error) {
	byID := make(map[string]childstore.LineageRow, len(rows))
	for _, r := range rows {
		if _, ok := byID[r.Member.ChildID]; !ok {
			byID[r.Member.ChildID] = r
		}
	}
	var chain [][]string
	cur := childID
	// named is the parent label the walk followed to reach cur, empty at the
	// start: only a row reached through a label can be a missing ancestor.
	named := ""
	for hops := 0; hops < 64; hops++ {
		r, ok := byID[cur]
		if !ok {
			if named != "" {
				return nil, fmt.Errorf("ancestor %s (named by %s) has no lineage row", cur, named)
			}
			break
		}
		chain = append(chain, append([]string{}, r.Member.SecretSet...))
		parent := r.Labels[childstore.LabelParent]
		if parent == "" {
			break
		}
		cur, named = parent, parent
	}
	return chain, nil
}

// secretSetResumeRefusal reports why a RESUMED child's stored set cannot be
// honoured by this daemon, or "" when it can.
//
// A resume rebuilds from the row and never re-resolves the mode, so nothing
// else on that path asks whether the child's tools still pass through the
// daemon. A claude child whose row says native keeps its set but can never use
// it: refusing keeps the row true, where launching it would leave a child that
// believes it has secrets and a model that cannot reach them.
func secretSetResumeRefusal(kind, workspaceTools string, set []string) string {
	if kind != protocol.KindClaude || len(set) == 0 {
		return ""
	}
	if workspaceTools == protocol.WorkspaceToolsRafiki {
		return ""
	}
	return secretSetNativeRefusal
}
