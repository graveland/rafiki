// SPDX-License-Identifier: Apache-2.0

package push

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"
)

// RequestKind is what a push does on the phone.
type RequestKind string

const (
	// RequestAlert shows a notification.
	RequestAlert RequestKind = "alert"
	// RequestCount changes the number on the icon and nothing else.
	RequestCount RequestKind = "count"
	// RequestBackground wakes the app, if iOS allows it.
	RequestBackground RequestKind = "background"
)

// Request is one push. The relay and Apple can read all of it except Sealed.
type Request struct {
	Permit string
	Kind   RequestKind
	Sealed []byte
	// Count is how many things wait on this server; nil leaves the number alone.
	Count *int
	// Collapse makes a push replace an earlier one with the same value.
	Collapse string
	// ExpiresIn is how long Apple keeps trying to reach the phone.
	ExpiresIn time.Duration
}

// ErrGone means that the relay no longer has the permit. It does not come back:
// the phone brings a new one when its app is opened.
var ErrGone = errors.New("push: the phone no longer accepts notifications from this server")

// RetryError means that the same push can work later.
type RetryError struct {
	After time.Duration // zero when the relay did not say
	Err   error
}

func (e *RetryError) Error() string { return e.Err.Error() }
func (e *RetryError) Unwrap() error { return e.Err }

const (
	relaySignatureHeader = "Rafiki-Relay-Signature"
	relaySignaturePrefix = "rafiki-relay push v1\n"
	relayTimeout         = 15 * time.Second
	maxRetryAfter        = time.Hour
)

// Relay sends pushes to relays, signed with the key of this server.
type Relay struct {
	key    ed25519.PrivateKey
	agent  string
	client *http.Client
}

// NewRelay returns a client that signs with key. version is the release of the
// daemon, which the relay counts.
func NewRelay(key ed25519.PrivateKey, version string) *Relay {
	return &Relay{key: key, agent: "rafikid/" + version, client: &http.Client{
		Timeout: relayTimeout,
		// The address is one the operator allowed. A redirect would leave it.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

// Push sends r to the relay at address. It returns ErrGone, a *RetryError, or
// another error when repeating the push is pointless.
func (c *Relay) Push(ctx context.Context, address string, r Request) error {
	nonce := make([]byte, 16)
	_, _ = rand.Read(nonce)
	body, err := json.Marshal(struct {
		Permit    string      `json:"permit"`
		Time      int64       `json:"time"`
		Nonce     string      `json:"nonce"`
		Kind      RequestKind `json:"kind"`
		Sealed    []byte      `json:"sealed,omitempty"`
		Count     *int        `json:"count,omitempty"`
		Collapse  string      `json:"collapse,omitempty"`
		ExpiresIn int64       `json:"expires_in"`
	}{r.Permit, time.Now().Unix(), hex.EncodeToString(nonce), r.Kind, r.Sealed, r.Count, r.Collapse, int64(r.ExpiresIn / time.Second)})
	if err != nil {
		return fmt.Errorf("push: encode request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, address+"/v1/push", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("push: relay address: %w", err)
	}
	signature := ed25519.Sign(c.key, append([]byte(relaySignaturePrefix), body...))
	req.Header.Set(relaySignatureHeader, base64.StdEncoding.EncodeToString(signature))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", c.agent)
	resp, err := c.client.Do(req)
	if err != nil {
		return &RetryError{Err: fmt.Errorf("the push relay cannot be reached: %w", err)}
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusOK {
		return nil
	}
	var answer struct {
		Error   string `json:"error"`
		Message string `json:"message"`
	}
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if json.Unmarshal(data, &answer) != nil || answer.Error == "" {
		answer.Error, answer.Message = "http_"+strconv.Itoa(resp.StatusCode), ""
	}
	refusal := fmt.Errorf("the push relay answered %s: %s", cut(answer.Error, 40), cut(answer.Message, 200))
	switch {
	// Only the relay's own 410 ends a permit. A 410 of something in front of it
	// says nothing about the phone.
	case resp.StatusCode == http.StatusGone && (answer.Error == "permit_gone" || answer.Error == "phone_gone"):
		return ErrGone
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
		var after time.Duration
		if s, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && s > 0 {
			after = min(time.Duration(s)*time.Second, maxRetryAfter)
		}
		return &RetryError{After: after, Err: refusal}
	}
	return refusal
}
