// SPDX-License-Identifier: Apache-2.0

package llm

import (
	"context"
	"errors"
	"fmt"
)

// centralKeyID is the breaker and span identity of the daemon's own key, used
// when a client has no key source.
const centralKeyID = "central"

// Credential is one request's API key. ID identifies it for breakers and logs and
// is never the value.
type Credential struct{ Value, ID string }

// KeySource returns the key for one request to provider. A *KeyUnavailableError
// means the request must not be sent.
type KeySource func(ctx context.Context, provider string) (Credential, error)

// KeyUnavailableError reports that a provider has no usable key for a request.
// The request is not sent, and the error is neither retryable nor provider-health
// evidence.
type KeyUnavailableError struct {
	Provider string
	Err      error
}

// Error names the provider and the underlying reason, which carries the key name
// when a selected key is missing.
func (e *KeyUnavailableError) Error() string {
	if e.Err == nil {
		return fmt.Sprintf("llm: no key available for provider %q", e.Provider)
	}
	return fmt.Sprintf("llm: no key available for provider %q: %v", e.Provider, e.Err)
}

// Unwrap returns the underlying reason.
func (e *KeyUnavailableError) Unwrap() error { return e.Err }

// WithKeySource makes every request resolve its API key through ks at request
// time instead of reading it once when the sender is built. A nil ks is a no-op.
func WithKeySource(ks KeySource) ClientOption {
	return func(c *Client) {
		if ks != nil {
			c.keySource = ks
		}
	}
}

// resolvedCredentialValue is what withResolvedCredential stores in a request
// context: the credential the client resolved for one provider, so the sender
// spends the same key the breaker was consulted about.
type resolvedCredentialValue struct {
	provider string
	cred     Credential
}

type resolvedCredentialKey struct{}

// withResolvedCredential attaches provider's resolved credential to ctx.
func withResolvedCredential(ctx context.Context, provider string, cred Credential) context.Context {
	return context.WithValue(ctx, resolvedCredentialKey{}, resolvedCredentialValue{provider: provider, cred: cred})
}

// credentialFromContext reads the credential the client resolved for provider,
// if this context carries one.
func credentialFromContext(ctx context.Context, provider string) (Credential, bool) {
	v, ok := ctx.Value(resolvedCredentialKey{}).(resolvedCredentialValue)
	if !ok || v.provider != provider {
		return Credential{}, false
	}
	return v.cred, true
}

// resolveCredential returns provider's credential for one request, preferring the
// one the client already resolved and attached to ctx. A key source error is
// always a *KeyUnavailableError, so callers can recognise it through wraps.
func resolveCredential(ctx context.Context, provider string, ks KeySource) (Credential, error) {
	if cred, ok := credentialFromContext(ctx, provider); ok {
		return cred, nil
	}
	return callKeySource(ctx, provider, ks)
}

// callKeySource asks ks for provider's credential once. Any error becomes a
// *KeyUnavailableError, and a nil source yields an empty credential.
func callKeySource(ctx context.Context, provider string, ks KeySource) (Credential, error) {
	if ks == nil {
		return Credential{}, nil
	}
	cred, err := ks(ctx, provider)
	if err != nil {
		var keyErr *KeyUnavailableError
		if errors.As(err, &keyErr) {
			return Credential{}, err
		}
		return Credential{}, &KeyUnavailableError{Provider: provider, Err: err}
	}
	return cred, nil
}

// isKeyUnavailable reports whether err carries a *KeyUnavailableError.
func isKeyUnavailable(err error) bool {
	if err == nil {
		return false
	}
	var keyErr *KeyUnavailableError
	return errors.As(err, &keyErr)
}

// keySourceBacked is implemented by a sender that resolves its credential from a
// KeySource per request. The client consults its key source for such a sender
// (including one installed with WithProviderSender) so the breaker and span
// identify the key the request spends.
type keySourceBacked interface {
	usesKeySource() bool
}

// credentialess is the optional sender method reporting a static sender that
// was built with no key.
type credentialess interface {
	sendsNoCredential() bool
}

// senderSendsNoCredential reports whether s is known to send no key at all.
func senderSendsNoCredential(s Sender) bool {
	c, ok := s.(credentialess)
	return ok && c.sendsNoCredential()
}

// senderUsesKeySource reports whether s resolves its credential from a
// KeySource per request.
func senderUsesKeySource(s Sender) bool {
	b, ok := s.(keySourceBacked)
	return ok && b.usesKeySource()
}
