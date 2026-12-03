// SPDX-License-Identifier: Apache-2.0

package recalldb

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"go.graveland.dev/rafiki/pkg/recall"
)

func projectAnchorSlug(path string) string {
	return strings.TrimSuffix(strings.TrimPrefix(path, "projects."), ".identity")
}

func identityMeta(slug string, raw json.RawMessage) (recall.ProjectIdentity, map[string]json.RawMessage, error) {
	var fields map[string]json.RawMessage
	if len(raw) == 0 {
		raw = []byte("{}")
	}
	if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
		return recall.ProjectIdentity{}, nil, recall.ErrInvalidProjectIdentity
	}
	id := recall.ProjectIdentity{Slug: slug}
	for field, target := range map[string]*[]string{"dirs": &id.Dirs, "remotes": &id.Remotes} {
		if value, ok := fields[field]; ok {
			if len(value) == 0 || value[0] != '[' || json.Unmarshal(value, target) != nil {
				return recall.ProjectIdentity{}, nil, recall.ErrInvalidProjectIdentity
			}
			// JSON null into a Go string becomes the empty string; both key
			// normalizers refuse it, so each member must effectively be a string.
		}
	}
	id, err := recall.NormalizeProjectIdentity(id)
	return id, fields, err
}

// ValidateIdentityMetaTx returns normalized metadata for an anchor destination.
// Hold LockMemoryNamespace first. Excluded IDs are rows being replaced or moved
// away in the same transaction; callers must check duplicates among their own
// proposed anchors when excluding more than one.
func ValidateIdentityMetaTx(ctx context.Context, tx pgx.Tx, owner string, key recall.MemoryKey, raw json.RawMessage, excludeIDs ...string) (json.RawMessage, error) {
	if err := recall.ValidWritePath(key.Path); err != nil {
		return nil, err
	}
	if recall.ClassifyKey(key.Path) != recall.KeyAnchor {
		return raw, nil
	}
	if err := guardKey(ctx, owner, key.Path, false); err != nil {
		return nil, err
	}
	id, fields, err := identityMeta(projectAnchorSlug(key.Path), raw)
	if err != nil {
		return nil, err
	}
	// Use an empty array, never SQL NULL, for fresh inserts.
	exclude := make([]string, 0, len(excludeIDs))
	for _, id := range excludeIDs {
		if id != "" {
			exclude = append(exclude, id)
		}
	}
	if len(id.Dirs) > 0 || len(id.Remotes) > 0 {
		rows, err := tx.Query(ctx, `SELECT path::text,meta FROM conversations.memory WHERE owner_user_id=$1::uuid AND deleted_at IS NULL
   AND path ~ 'projects.*{1}.identity' AND NOT (id = ANY($2::text[]::uuid[]))`, owner, exclude)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		dirs, remotes := make(map[string]bool), make(map[string]bool)
		for _, k := range id.Dirs {
			dirs[k] = true
		}
		for _, k := range id.Remotes {
			remotes[k] = true
		}
		for rows.Next() {
			var path string
			var meta json.RawMessage
			if err := rows.Scan(&path, &meta); err != nil {
				return nil, err
			}
			existing, _, err := identityMeta(projectAnchorSlug(path), meta)
			if err != nil {
				// Cannot prove global uniqueness while a legacy mapping is invalid.
				return nil, fmt.Errorf("%w: repair existing mapping at %s", recall.ErrInvalidProjectIdentity, path)
			}
			for _, k := range existing.Dirs {
				if dirs[k] {
					return nil, fmt.Errorf("%w: directory mapping already belongs to %s", recall.ErrInvalidProjectIdentity, path)
				}
			}
			for _, k := range existing.Remotes {
				if remotes[k] {
					return nil, fmt.Errorf("%w: remote key already belongs to %s", recall.ErrInvalidProjectIdentity, path)
				}
			}
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	fields["dirs"], _ = json.Marshal(id.Dirs)
	fields["remotes"], _ = json.Marshal(id.Remotes)
	return json.Marshal(fields)
}

// PutProjectIdentity replaces mapping fields while retaining unrelated live
// metadata and body on the anchor, including on repeat saves.
func (s *Store) PutProjectIdentity(ctx context.Context, id recall.ProjectIdentity) (recall.Memory, error) {
	a := recall.ActorFromContext(ctx)
	if !a.NamedHuman() {
		return recall.Memory{}, recall.ErrProtectedMemory
	}
	id, err := recall.NormalizeProjectIdentity(id)
	if err != nil {
		return recall.Memory{}, err
	}
	return s.mutateMemory(ctx, a.OwnerUserID, "projects."+id.Slug+".identity", recall.Writer{}, func(m *recall.Memory, _ bool) error {
		fields := make(map[string]json.RawMessage)
		if len(m.Meta) != 0 {
			// A named human can repair historically malformed metadata via replacement.
			if err := json.Unmarshal(m.Meta, &fields); err != nil || fields == nil {
				fields = make(map[string]json.RawMessage)
			}
		}
		fields["dirs"], _ = json.Marshal(id.Dirs)
		fields["remotes"], _ = json.Marshal(id.Remotes)
		m.Meta, err = json.Marshal(fields)
		return err
	})
}
