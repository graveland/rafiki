// SPDX-License-Identifier: Apache-2.0

package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"go.graveland.dev/rafiki/pkg/providerkeys"
	"go.graveland.dev/rafiki/pkg/proxyenv"
)

// KeyCaller is who a proxy request may spend a provider key for. It is built
// from proof, never from a header alone: ChildID is a verified child, and
// OwnerUserID is that child's stored owner or a verified user token's user.
type KeyCaller struct {
	ChildID     string // verified child, or ""
	OwnerUserID string // verified child's stored owner, or the user token's user
	UserToken   bool   // true only for a real user credential, never per-boot attribution
	Requested   string // X-Rafiki-Provider-Key value; honoured for user tokens only
}

// ProviderKeyResolver resolves one provider's credential for a request and
// records the key name a conversation used. The value is the API key and the
// id names it for breakers and logs; neither is ever a metric label, and only
// the value is the secret.
type ProviderKeyResolver interface {
	ProxyKey(ctx context.Context, caller KeyCaller, provider string) (value, id string, err error)
	NoteConversation(ctx context.Context, ownerUserID, conversationID, provider, keyID string)
}

// VerifiedChild is the child a request proved it is, through the per-child
// secret in X-Rafiki-Child-Token. It grants key selection only, never Control
// or MCP authority: the request's Identity.Via stays whatever the bearer
// credential resolved to.
type VerifiedChild struct {
	ChildID     string
	OwnerUserID string
}

type verifiedChildKey struct{}

func withVerifiedChild(ctx context.Context, vc VerifiedChild) context.Context {
	return context.WithValue(ctx, verifiedChildKey{}, vc)
}

// VerifiedChildFrom returns the child the request proved it is, if any.
func VerifiedChildFrom(ctx context.Context) (VerifiedChild, bool) {
	vc, ok := ctx.Value(verifiedChildKey{}).(VerifiedChild)
	return vc, ok && vc.ChildID != ""
}

// ParseProviderKeyHeader parses the X-Rafiki-Provider-Key value: a
// comma-separated list of "<provider>/<name>" references. An empty value is no
// selection. Anything else unrecognised is a caller error, never a guess at
// which key was meant.
func ParseProviderKeyHeader(value string) (map[string]string, error) {
	if strings.TrimSpace(value) == "" {
		return nil, nil
	}
	out := make(map[string]string)
	for _, part := range strings.Split(value, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, fmt.Errorf("malformed %s header: empty entry", proxyenv.ProviderKeyHeader)
		}
		provider, name, err := providerkeys.ParseRef(part)
		if err != nil {
			return nil, fmt.Errorf("malformed %s header: %w", proxyenv.ProviderKeyHeader, err)
		}
		if _, dup := out[provider]; dup {
			return nil, fmt.Errorf("malformed %s header: provider %q appears more than once", proxyenv.ProviderKeyHeader, provider)
		}
		out[provider] = name
	}
	return out, nil
}

// userTokenOwner reports the owner when the request was authenticated by a
// real user token. A verified child proof is never a user token, and a per-boot
// token attributed to an owner is not one either.
func userTokenOwner(r *http.Request) (string, bool) {
	if _, verified := VerifiedChildFrom(r.Context()); verified {
		return "", false
	}
	id := IdentityFromContext(r.Context())
	if id != nil && id.IsUserCredential() && id.UserID != "" {
		return id.UserID, true
	}
	return "", false
}

// keyCallerForRequest builds the KeyCaller a proxy request may spend keys for.
// A verified child proof wins and ignores Requested; a user token honours
// Requested; anything else, including the per-boot token alone, resolves to
// central only. A malformed Requested value from a user token is a caller
// error answered 400.
func keyCallerForRequest(r *http.Request) (KeyCaller, error) {
	if vc, ok := VerifiedChildFrom(r.Context()); ok {
		return KeyCaller{ChildID: vc.ChildID, OwnerUserID: vc.OwnerUserID}, nil
	}
	if owner, ok := userTokenOwner(r); ok {
		requested := r.Header.Get(proxyenv.ProviderKeyHeader)
		if requested != "" {
			if _, err := ParseProviderKeyHeader(requested); err != nil {
				return KeyCaller{}, err
			}
		}
		return KeyCaller{OwnerUserID: owner, UserToken: true, Requested: requested}, nil
	}
	return KeyCaller{}, nil
}

// providerKeyFailure maps a resolver failure to the proxy's HTTP answer. A
// missing key names the provider and, when one was selected, the key name; any
// other failure is an outage and carries no store detail.
func providerKeyFailure(err error) (int, string) {
	var missing *providerkeys.MissingError
	if errors.As(err, &missing) {
		return http.StatusUnauthorized, missing.Error()
	}
	return http.StatusServiceUnavailable, "provider key lookup unavailable"
}

// usedKeyState records which provider key a request spent, so an upstream
// key rejection can name it without widening selectUpstream's return values.
type usedKeyState struct {
	provider string
	id       string
	// unkeyed: the resolver had no key, so the request carries no credential.
	unkeyed bool
}

func (u *usedKeyState) set(provider, id string) {
	if u == nil {
		return
	}
	u.provider, u.id, u.unkeyed = provider, id, false
}

func (u *usedKeyState) setUnkeyed(unkeyed bool) {
	if u != nil {
		u.unkeyed = unkeyed
	}
}

type usedKeyKey struct{}

func withUsedKeyHolder(r *http.Request) (*http.Request, *usedKeyState) {
	u := &usedKeyState{}
	return r.WithContext(context.WithValue(r.Context(), usedKeyKey{}, u)), u
}

func usedKeyFrom(r *http.Request) *usedKeyState {
	u, _ := r.Context().Value(usedKeyKey{}).(*usedKeyState)
	return u
}

// noKeyHint is what an upstream 401 gets appended when the request carried no
// key at all.
func noKeyHint(u *usedKeyState, status int) (string, bool) {
	if u == nil || !u.unkeyed || status != http.StatusUnauthorized {
		return "", false
	}
	return providerkeys.NoKeyHint(u.provider), true
}

// userKeyLabel extracts the provider and key name from a credential id
// ("<owner>/<provider>/<name>"). ok is false for the central key and any
// id that does not name a user key.
func userKeyLabel(id string) (provider, name string, ok bool) {
	if id == "" || id == providerkeys.Central {
		return "", "", false
	}
	parts := strings.SplitN(id, "/", 3)
	if len(parts) == 3 && parts[1] != "" && parts[2] != "" {
		return parts[1], parts[2], true
	}
	return "", "", false
}

// annotateProviderKeyError makes an upstream key rejection name the selected
// key. JSON error bodies keep their shape with the note appended to
// error.message; anything else gets the note appended as text.
func annotateProviderKeyError(body []byte, provider, name string) []byte {
	return appendErrorNote(body, fmt.Sprintf(" (provider key %q for %s)", name, provider))
}

// appendErrorNote appends note to a JSON body's error.message, or to the body.
func appendErrorNote(body []byte, note string) []byte {
	var generic map[string]any
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&generic); err == nil {
		if obj, ok := generic["error"].(map[string]any); ok {
			if msg, ok := obj["message"].(string); ok {
				obj["message"] = msg + note
				if out, err := json.Marshal(generic); err == nil {
					return out
				}
			}
		}
	}
	out := make([]byte, 0, len(body)+len(note))
	out = append(out, body...)
	return append(out, note...)
}
