// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strconv"
	"strings"

	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/tasks"
)

var errTaskCursor = errors.New("invalid page_token for this owner-scoped task list")

type taskCursorScope [sha256.Size]byte

func taskListCursorScope(binding TaskLedgerBinding, scope, under string, f tasks.ListFilter) taskCursorScope {
	key, _ := json.Marshal([]any{"tasks/v1", binding.OwnerUserID, binding.OnlyScope, scope, under, f.Assignee, f.Status, f.IncludeDropped})
	return sha256.Sum256(key)
}

// The checksum binds the key to the query and catches corruption. It is not
// authorization: the store still uses the server-derived owner predicate.
func (s taskCursorScope) checksum(data []byte) []byte {
	mac := hmac.New(sha256.New, s[:])
	_, _ = mac.Write(data)
	return mac.Sum(nil)
}

func (s taskCursorScope) encode(key tasks.ListKey) string {
	data, _ := json.Marshal(key)
	return base64.RawURLEncoding.EncodeToString(append(s.checksum(data), data...))
}

func (s taskCursorScope) decode(token string) (tasks.ListKey, error) {
	var key tasks.ListKey
	if token == "" {
		return key, nil
	}
	// The scope and handle are ltree paths, each capped by the wire/storage path limits.
	if len(token) > 131072 {
		return key, errTaskCursor
	}
	data, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil || len(data) <= sha256.Size || !hmac.Equal(data[:sha256.Size], s.checksum(data[sha256.Size:])) ||
		json.Unmarshal(data[sha256.Size:], &key) != nil || recall.ValidPath(key.Scope) != nil {
		return tasks.ListKey{}, errTaskCursor
	}
	for ordinal := range strings.SplitSeq(key.Handle, ".") {
		n, err := strconv.ParseInt(ordinal, 10, 32)
		if err != nil || n <= 0 || ordinal != strconv.FormatInt(n, 10) {
			return tasks.ListKey{}, errTaskCursor
		}
	}
	return key, nil
}
