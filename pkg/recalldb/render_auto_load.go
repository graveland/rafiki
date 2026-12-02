// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"
	"encoding/json"
	"errors"

	"go.graveland.dev/rafiki/pkg/recall"
)

const renderInstructionsScope = `owner_user_id = $1 AND deleted_at IS NULL
 AND (valid_until IS NULL OR valid_until > now())
 AND (path <@ 'user.auto-load' OR path <@ $2::text::ltree)`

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
// their sizes for the whole-entry truncation decision. COUNT supplies the exact
// scan-cap remainder; the transaction statement deadline bounds its work.
func (r renderReader) Instructions(ctx context.Context, project string, pending bool) ([]recall.InstructionEntry, int, error) {
	if pending && !r.allowPending(ctx) {
		return nil, 0, recall.ErrNoOwner
	}
	root, err := renderProjectInstructionRoot(project)
	if err != nil {
		return nil, 0, err
	}
	ctx, done := r.queryContext(ctx)
	defer done()
	body, visible := "body", "published"
	if pending {
		body = "coalesce(pending_body,body)"
		visible = body + " <> ''"
	}
	rows, err := r.tx.Query(ctx, `WITH prefix AS (
 SELECT path::text AS p, name,id,octet_length(`+body+`) AS n,count(*) OVER() AS total,
 (path <@ 'user.auto-load') AS user_root
 FROM conversations.memory WHERE `+renderInstructionsScope+` AND `+visible+`
 ORDER BY user_root DESC,path::text COLLATE "C",name COLLATE "C",id LIMIT $3), totals AS (
 SELECT *,sum(n+2) OVER ord AS payload_bytes,row_number() OVER ord AS row_n
 FROM prefix WINDOW ord AS (ORDER BY user_root DESC,p COLLATE "C",name COLLATE "C",id))
 SELECT left(p,10240),left(t.name,10240),t.id::text,n,
 CASE WHEN row_n <= $5 AND payload_bytes <= $4 THEN `+body+` ELSE '' END,total
 FROM totals t JOIN conversations.memory m ON m.id=t.id
 ORDER BY row_n`, r.owner, root, recall.InstructionScanLimit+recall.InstructionNoticeKeys, recall.AutoLoadBudgetBytes, recall.InstructionScanLimit)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var out []recall.InstructionEntry
	var total int
	for rows.Next() {
		var e recall.InstructionEntry
		if err := rows.Scan(&e.Path, &e.Name, &e.ID, &e.BodyBytes, &e.Body, &total); err != nil {
			return nil, 0, err
		}
		out = append(out, e)
	}
	return out, total - len(out), rows.Err()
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
	rows, err := r.tx.Query(ctx, `SELECT id::text,path::text,name,
 CASE WHEN octet_length(body)<=$4 THEN body ELSE '' END, octet_length(body), pending_body, review_generation,
 pending_by_kind,coalesce(pending_by_child,''),coalesce(pending_in_conversation::text,''),pending_at
 FROM conversations.memory WHERE `+renderInstructionsScope+` AND pending_body IS NOT NULL
 ORDER BY path::text COLLATE "C",name COLLATE "C",id LIMIT $3`, r.owner, root, recall.MaxMemoryLifecyclePage, recall.AutoLoadBudgetBytes)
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
 CASE WHEN pg_column_size(meta)<=$3 THEN jsonb_build_object('dirs',meta->'dirs','remotes',meta->'remotes') END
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
		if len(out) == limit || len(data) == 0 || used > bytesLimit {
			return nil, errors.New("project identity snapshot exceeds render limits")
		}
		id := recall.ProjectIdentity{Slug: slug}
		if err := json.Unmarshal(data, &id); err != nil {
			return nil, errors.New("invalid project identity snapshot metadata")
		}
		id.Slug = slug
		out = append(out, id)
	}
	return out, rows.Err()
}
