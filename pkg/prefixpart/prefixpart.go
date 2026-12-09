// SPDX-License-Identifier: Apache-2.0

// Package prefixpart splits and reconstructs stored request envelopes and
// computes their comparison keys independently of the routing prefix hash.
package prefixpart

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
)

// MinPartBytes is the minimum canonical JSON size of an ordinary part.
const MinPartBytes = 1024

// RefKey marks a part reference at an envelope member or array element.
const RefKey = "$part"

// Part holds a content-addressed value and its canonical JSON.
type Part struct {
	Hash    [32]byte
	Content []byte
}

// Canonical sorts object keys and removes insignificant whitespace. Unlike
// convtree.Canon, it preserves cache_control and explicit nulls as content.
// It also preserves number spelling from its input. JSONB preserves numeric
// values, not wire spelling. Splitting the wire envelope and splitting the
// same envelope read from JSONB can therefore produce duplicate parts at
// different addresses, and their comparison keys can falsely indicate drift.
func Canonical(v json.RawMessage) ([]byte, error) {
	value, err := decode(v)
	if err != nil {
		return nil, err
	}
	return json.Marshal(value)
}

func decode(data []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		if err == nil {
			err = errors.New("prefixpart: trailing data after JSON value")
		}
		return nil, err
	}
	return v, nil
}

// Hash computes the SHA-256 address of canonical JSON.
func Hash(canonical []byte) [32]byte { return sha256.Sum256(canonical) }

// Split replaces large values and objects bearing RefKey with references. It
// returns each part once, in the order in which it is first referenced. Pass
// only unsplit envelopes: splitting again would store references as literals.
func Split(envelope []byte) (rewritten []byte, parts []Part, err error) {
	v, err := decode(envelope)
	if err != nil {
		return nil, nil, err
	}
	if _, ok := v.(map[string]any); !ok {
		return nil, nil, errors.New("prefixpart: envelope must be an object")
	}
	seen := make(map[[32]byte]bool)
	if err := walk(v, func(value any) (any, error) {
		content, err := json.Marshal(value)
		if err != nil {
			return nil, err
		}
		obj, _ := value.(map[string]any)
		if _, reserved := obj[RefKey]; !reserved && len(content) < MinPartBytes {
			return value, nil
		}
		hash := Hash(content)
		if !seen[hash] {
			seen[hash] = true
			parts = append(parts, Part{Hash: hash, Content: content})
		}
		return map[string]string{RefKey: hex.EncodeToString(hash[:])}, nil
	}); err != nil {
		return nil, nil, err
	}
	rewritten, err = json.Marshal(v)
	return rewritten, parts, err
}

// walk visits only members of the envelope and their array descendants. It
// never visits fields of an object at a reference position or a replacement.
func walk(envelope any, visit func(any) (any, error)) error {
	obj, ok := envelope.(map[string]any)
	if !ok {
		return nil
	}
	for _, key := range slices.Sorted(maps.Keys(obj)) {
		value, err := walkValue(obj[key], visit)
		if err != nil {
			return err
		}
		obj[key] = value
	}
	return nil
}

func walkValue(value any, visit func(any) (any, error)) (any, error) {
	array, ok := value.([]any)
	if !ok {
		return visit(value)
	}
	for i, elem := range array {
		replacement, err := walkValue(elem, visit)
		if err != nil {
			return nil, err
		}
		array[i] = replacement
	}
	return array, nil
}

var errMalformedReference = errors.New("prefixpart: malformed part reference")

func reference(value any) (hash [32]byte, found bool, err error) {
	obj, _ := value.(map[string]any)
	raw, found := obj[RefKey]
	if !found {
		return hash, false, nil
	}
	s, ok := raw.(string)
	if len(obj) != 1 || !ok || len(s) != hex.EncodedLen(len(hash)) || s != strings.ToLower(s) {
		return hash, false, errMalformedReference
	}
	if _, err := hex.Decode(hash[:], []byte(s)); err != nil {
		return hash, false, errMalformedReference
	}
	return hash, true, nil
}

// Refs returns the distinct hashes at reference positions in an envelope
// written by Split. A malformed marker returns an error. Valid non-object
// JSON has no reference positions.
func Refs(envelope []byte) ([][32]byte, error) {
	v, err := decode(envelope)
	if err != nil {
		return nil, err
	}
	var refs [][32]byte
	seen := make(map[[32]byte]bool)
	if err := walk(v, func(value any) (any, error) {
		hash, found, err := reference(value)
		if err != nil {
			return nil, err
		}
		if found && !seen[hash] {
			seen[hash] = true
			refs = append(refs, hash)
		}
		return value, nil
	}); err != nil {
		return nil, err
	}
	return refs, nil
}

// Expand substitutes part content at reference positions and returns canonical
// JSON. Only pass envelopes written by Split: a literal in a raw envelope
// could look like a part reference. A malformed marker returns an error.
func Expand(envelope []byte, lookup func([32]byte) ([]byte, bool)) ([]byte, error) {
	v, err := decode(envelope)
	if err != nil {
		return nil, err
	}
	if err := walk(v, func(value any) (any, error) {
		hash, found, err := reference(value)
		if err != nil {
			return nil, err
		}
		if !found {
			return value, nil
		}
		content, ok := lookup(hash)
		if !ok {
			return nil, fmt.Errorf("prefixpart: missing part %x", hash)
		}
		return decode(content)
	}); err != nil {
		return nil, err
	}
	return json.Marshal(v)
}

// Key hashes the canonical envelope after dropping per-request volatile fields.
// Empty and null envelopes have no key. Call Key before Split.
func Key(envelope []byte) (string, error) {
	if len(bytes.TrimSpace(envelope)) == 0 {
		return "", nil
	}
	v, err := decode(envelope)
	if err != nil || v == nil {
		return "", err
	}
	obj, ok := v.(map[string]any)
	if !ok {
		return "", errors.New("prefixpart: envelope must be an object")
	}
	for field, value := range obj {
		switch field {
		case "messages": // Messages API clients append to the transcript, which is not part of the envelope.
			delete(obj, field)
		case "diagnostics": // Claude Code sends previous_message_id to name the preceding response.
			delete(obj, field)
		case "system": // Claude Code's billing block carries cc_version, cch and cc_prev_req.
			if blocks, ok := value.([]any); ok {
				obj[field] = slices.DeleteFunc(blocks, func(block any) bool {
					fields, _ := block.(map[string]any)
					text, _ := fields["text"].(string)
					return fields["type"] == "text" && strings.HasPrefix(text, "x-anthropic-billing-header:")
				})
			}
		}
	}
	canonical, err := json.Marshal(obj)
	if err != nil {
		return "", err
	}
	hash := Hash(canonical)
	return hex.EncodeToString(hash[:]), nil
}
