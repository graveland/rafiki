// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"
	"encoding/json"
	"errors"

	"go.graveland.dev/rafiki/pkg/recall"
)

const renderInstructionScope = `owner_user_id=$1 AND deleted_at IS NULL AND instruction_root IS NOT NULL`
const renderInstructionOrder = ` ORDER BY path::text COLLATE "C",name COLLATE "C",id`

// Each root uses an equality seek in its eligible partial index. Instruction
// expiry is prohibited by a validated constraint, not a runtime filter.
func instructionSamples(visible, limit string) string {
	return ` (SELECT id,path,name,true AS user_root FROM conversations.memory WHERE ` + renderInstructionScope + `
 AND instruction_root='user.auto-load'::ltree AND ` + visible + renderInstructionOrder + ` LIMIT ` + limit + `)
 UNION ALL
 (SELECT id,path,name,false AS user_root FROM conversations.memory WHERE ` + renderInstructionScope + `
 AND instruction_root=$2::text::ltree AND ` + visible + renderInstructionOrder + ` LIMIT ` + limit + `)`
}

func renderProjectInstructionRoot(project string) (*string, error) {
	if project == "" {
		return nil, nil
	}
	if err := recall.ValidSlug(project); err != nil {
		return nil, err
	}
	root := "projects." + project + ".auto-load"
	return &root, nil
}

func (r renderReader) allowPending(ctx context.Context) bool {
	a := recall.ActorFromContext(ctx)
	return a.NamedHuman() && a.OwnerUserID == r.owner
}

// Instructions keeps legacy oversize bodies out of the transfer but preserves
// their sizes for the whole-entry truncation decision. COUNT is over the
// bounded sample only; the notice reports a lower bound.
func (r renderReader) Instructions(ctx context.Context, project string, pending bool) ([]recall.InstructionEntry, recall.ScanRemainder, error) {
	if pending && !r.allowPending(ctx) {
		return nil, recall.ScanRemainder{}, recall.ErrNoOwner
	}
	root, err := renderProjectInstructionRoot(project)
	if err != nil {
		return nil, recall.ScanRemainder{}, err
	}
	ctx, done := r.queryContext(ctx)
	defer done()
	body, visible, columns := "body", "published", "body"
	if pending {
		columns = "body,pending_body"
		body = "coalesce(pending_body,body)"
		visible = body + " <> ''"
	}
	rows, err := r.tx.Query(ctx, renderInstructionsSQL(body, visible, columns), r.owner, root, recall.InstructionScanLimit+recall.InstructionNoticeKeys, recall.AutoLoadBudgetBytes, recall.InstructionScanLimit, renderSourceLimit+1)
	if err != nil {
		return nil, recall.ScanRemainder{}, err
	}
	defer rows.Close()
	var out []recall.InstructionEntry
	var total *int
	var capped bool
	for rows.Next() {
		var path, name, id *string
		var n *int
		var body string
		if err := rows.Scan(&path, &name, &id, &n, &body, &total, &capped); err != nil {
			return nil, recall.ScanRemainder{}, err
		}
		if id != nil {
			out = append(out, recall.InstructionEntry{Path: *path, Name: *name, ID: *id, BodyBytes: *n, Body: body})
		}
	}
	return out, renderSampleRemainder(total, len(out), capped), rows.Err()
}

// All fragments are internal constants chosen by the authorized preview branch.
func renderInstructionsSQL(body, visible, columns string) string {
	return `WITH sample AS MATERIALIZED (` + instructionSamples(visible, "$6") + `
), prefix AS MATERIALIZED (
 SELECT path,name,id,user_root,count(*) OVER() AS total FROM sample
 ORDER BY user_root DESC,path::text COLLATE "C",name COLLATE "C",id LIMIT $3
), sized AS (
 SELECT p.path::text AS p,p.name,p.id,p.total,p.user_root,octet_length(` + body + `) AS n
 FROM prefix p JOIN LATERAL (SELECT ` + columns + ` FROM conversations.memory WHERE id=p.id OFFSET 0) m ON true
), totals AS (
 SELECT *,sum(n+2) OVER ord AS payload_bytes,row_number() OVER ord AS row_n
 FROM sized WINDOW ord AS (ORDER BY user_root DESC,p COLLATE "C",name COLLATE "C",id)
), sampled AS (
 SELECT count(*) FILTER (WHERE user_root) >= $6 OR count(*) FILTER (WHERE NOT user_root) >= $6 AS capped FROM sample
)
 SELECT left(p,10240),left(t.name,10240),t.id::text,n,
 CASE WHEN row_n <= $5 AND payload_bytes <= $4 THEN ` + body + ` ELSE '' END,total,s.capped
 FROM sampled s LEFT JOIN totals t ON true LEFT JOIN LATERAL (SELECT ` + columns + ` FROM conversations.memory WHERE id=t.id OFFSET 0) m ON true
 ORDER BY row_n`
}

func (r renderReader) RenderPending(ctx context.Context, project string) ([]recall.PendingMemory, error) {
	if !r.allowPending(ctx) {
		return nil, recall.ErrNoOwner
	}
	root, err := renderProjectInstructionRoot(project)
	if err != nil {
		return nil, err
	}
	ctx, done := r.queryContext(ctx)
	defer done()
	rows, err := r.tx.Query(ctx, `WITH sample AS MATERIALIZED (`+instructionSamples("pending_body IS NOT NULL", "$3")+`), selected AS MATERIALIZED (
 SELECT id,path,name FROM sample `+renderInstructionOrder+` LIMIT $3
)
 SELECT s.id::text,s.path::text,s.name,CASE WHEN octet_length(m.body)<=$4 THEN m.body ELSE '' END,
 octet_length(m.body),m.pending_body,m.review_generation,m.pending_by_kind,
 coalesce(m.pending_by_child,''),coalesce(m.pending_in_conversation::text,''),m.pending_at
 FROM selected s JOIN LATERAL (SELECT body,pending_body,review_generation,pending_by_kind,pending_by_child,pending_in_conversation,pending_at
 FROM conversations.memory WHERE id=s.id OFFSET 0) m ON true
 ORDER BY s.path::text COLLATE "C",s.name COLLATE "C",s.id`, r.owner, root, recall.MaxMemoryLifecyclePage, recall.AutoLoadBudgetBytes)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []recall.PendingMemory
	for rows.Next() {
		var e recall.PendingMemory
		var kind string
		var liveBytes int
		if err := rows.Scan(&e.ID, &e.Path, &e.Name, &e.LiveBody, &liveBytes, &e.PendingBody, &e.ReviewGeneration, &kind, &e.Proposer.ChildID, &e.Proposer.ConversationID, &e.PendingAt); err != nil {
			return nil, err
		}
		if liveBytes != len(e.LiveBody) {
			return nil, errors.New("preview contains an oversized legacy live body; use ListPendingMemories")
		}
		e.Proposer.OwnerUserID = r.owner
		e.Proposer.Kind = recall.ActorTopLevelAgent
		if kind == "child_agent" {
			e.Proposer.Kind = recall.ActorChildAgent
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// Identities reads live mapping metadata, including anchors with no body.
// The published bit gates instruction bodies, not the identity namespace.
func (r renderReader) Identities(ctx context.Context) ([]recall.ProjectIdentity, error) {
	ctx, done := r.queryContext(ctx)
	defer done()
	const limit = 512
	const bytesLimit = 8 << 20
	rows, err := r.tx.Query(ctx, `SELECT subpath(path,1,1)::text AS slug,
 CASE WHEN jsonb_typeof(meta)='object' AND octet_length(meta::text)<=$3 THEN jsonb_build_object('dirs',meta->'dirs','remotes',meta->'remotes') END
 FROM conversations.memory WHERE owner_user_id=$1 AND deleted_at IS NULL
 AND (valid_until IS NULL OR valid_until > now()) AND path ~ 'projects.*{1}' AND name='identity'
 ORDER BY subpath(path,1,1)::text COLLATE "C",id LIMIT $2`, r.owner, limit+1, 1<<20)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []recall.ProjectIdentity
	used := 0
	for rows.Next() {
		var slug string
		var data []byte
		if err := rows.Scan(&slug, &data); err != nil {
			return nil, err
		}
		used += len(data)
		if len(out) == limit || used > bytesLimit {
			return nil, errors.New("project identity snapshot exceeds render limits (512 anchors or 8 MiB of mapping data); temporarily set RAFIKI_DISABLE_MEMORY_AUTOLOAD=1 and have the owner inspect and prune their identity anchors before re-enabling")
		}
		id := recall.ProjectIdentity{Slug: slug}
		if err := json.Unmarshal(data, &id); err != nil {
			// A deliberately invalid mapping shape reaches the resolver's
			// existing sanitized per-anchor diagnostic, never raw metadata.
			id = recall.ProjectIdentity{Dirs: []string{""}}
		}
		id.Slug = slug
		out = append(out, id)
	}
	return out, rows.Err()
}
