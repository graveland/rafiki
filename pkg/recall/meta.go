// SPDX-License-Identifier: Apache-2.0

package recall

import (
	"bytes"
	"encoding/json"
	"errors"
)

// OptionalMeta accepts a JSON object. Empty input and JSON null are absent.
func OptionalMeta(raw json.RawMessage) (json.RawMessage, error) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return nil, nil
	}
	if raw[0] != '{' || !json.Valid(raw) {
		return nil, errors.New("meta must be a JSON object or null")
	}
	return raw, nil
}
