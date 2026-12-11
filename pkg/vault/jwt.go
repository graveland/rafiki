// SPDX-License-Identifier: Apache-2.0

// Package vault is the standard-library-only client for the Vault server that
// serves the secret source. It holds the HTTP client, the Ed25519 JWT signer
// rafikid logs in with, and the response types every caller needs.
//
// The package is deliberately stdlib-only: the CLI imports it for key
// generation, and it must never pull a database driver or a daemon package
// into a client that only mints a JWT. The durable store of Vault tokens and
// resolutions lives in pkg/vaultdb.
package vault

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"strings"
	"time"
)

// jwtLifetime is the exp claim's distance from iat. A Vault login exchanges a
// token within seconds, so a minute is generous and bounds how long a signed
// JWT can be replayed if it leaks in transit.
const jwtLifetime = 60 * time.Second

// kidLength is how many hex characters of the public key hash name the key.
// Vault matches a JWT's kid against the configured validation keys by this
// fingerprint, so the truncation is what a caller's Vault config must expect.
const kidLength = 16

// Signer signs the JWTs rafikid presents to Vault's JWT auth method. The key
// is Ed25519 and its public half is what an operator installs in Vault's
// jwt_validation_pubkeys.
type Signer struct {
	key ed25519.PrivateKey
	kid string
}

// SignerFromSeed builds a Signer from a base64 (standard, padded) encoding of
// a 32-byte Ed25519 seed. The error never echoes the seed.
func SignerFromSeed(seed string) (*Signer, error) {
	raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(seed))
	if err != nil {
		return nil, fmt.Errorf("vault: decode JWT signing seed: %w", err)
	}
	if len(raw) != ed25519.SeedSize {
		return nil, fmt.Errorf("vault: JWT signing seed is %d bytes, want %d", len(raw), ed25519.SeedSize)
	}
	key := ed25519.NewKeyFromSeed(raw)
	pub, ok := key.Public().(ed25519.PublicKey)
	if !ok {
		return nil, errors.New("vault: Ed25519 key has no public half")
	}
	return &Signer{key: key, kid: keyID(pub)}, nil
}

// GenerateSeed returns a fresh base64 (standard, padded) Ed25519 seed.
func GenerateSeed() (string, error) {
	seed := make([]byte, ed25519.SeedSize)
	if _, err := rand.Read(seed); err != nil {
		return "", fmt.Errorf("vault: generate JWT signing seed: %w", err)
	}
	return base64.StdEncoding.EncodeToString(seed), nil
}

// PublicKeyPEM renders the public half as a PKIX "PUBLIC KEY" PEM block, the
// form Vault's jwt_validation_pubkeys accepts.
func (s *Signer) PublicKeyPEM() string {
	if s == nil || len(s.key) == 0 {
		return ""
	}
	der, err := x509.MarshalPKIXPublicKey(s.key.Public())
	if err != nil {
		// MarshalPKIXPublicKey cannot fail for an Ed25519 key this package
		// built, so there is no useful error to return from a signature with
		// no error result.
		return ""
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}))
}

// Claims are the JWT payload fields rafikid asserts. Issuer and Audience are
// the daemon's configured values; Owner is the child's stored owner; ChildID,
// RootID and Preset are empty for an import login made by a user.
type Claims struct {
	Issuer   string
	Audience string
	Owner    string
	ChildID  string
	RootID   string
	Preset   string
}

type jwtHeader struct {
	Alg string `json:"alg"`
	Typ string `json:"typ"`
	Kid string `json:"kid"`
}

type jwtPayload struct {
	Iss     string `json:"iss"`
	Aud     string `json:"aud"`
	Sub     string `json:"sub"`
	Owner   string `json:"owner"`
	ChildID string `json:"child_id"`
	RootID  string `json:"root_id"`
	Preset  string `json:"preset"`
	Iat     int64  `json:"iat"`
	Nbf     int64  `json:"nbf"`
	Exp     int64  `json:"exp"`
	Jti     string `json:"jti"`
}

// Sign returns a compact JWS with an EdDSA header and the exact claim set the
// Vault configuration expects. An ownerless claim set is refused: a JWT that
// names no owner would let a login resolve against the wrong identity.
func (s *Signer) Sign(c Claims, now time.Time) (string, error) {
	if s == nil || len(s.key) == 0 {
		return "", errors.New("vault: signer has no key")
	}
	if c.Owner == "" {
		return "", errors.New("vault: JWT claims have no owner")
	}
	iat := now.UTC().Unix()
	jti := make([]byte, 16)
	if _, err := rand.Read(jti); err != nil {
		return "", fmt.Errorf("vault: generate JWT id: %w", err)
	}
	header, err := json.Marshal(jwtHeader{Alg: "EdDSA", Typ: "JWT", Kid: s.kid})
	if err != nil {
		return "", fmt.Errorf("vault: encode JWT header: %w", err)
	}
	payload, err := json.Marshal(jwtPayload{
		Iss:     c.Issuer,
		Aud:     c.Audience,
		Sub:     c.Owner,
		Owner:   c.Owner,
		ChildID: c.ChildID,
		RootID:  c.RootID,
		Preset:  c.Preset,
		Iat:     iat,
		Nbf:     iat,
		Exp:     iat + int64(jwtLifetime/time.Second),
		Jti:     hex.EncodeToString(jti),
	})
	if err != nil {
		return "", fmt.Errorf("vault: encode JWT payload: %w", err)
	}
	signingInput := base64.RawURLEncoding.EncodeToString(header) + "." + base64.RawURLEncoding.EncodeToString(payload)
	sig := ed25519.Sign(s.key, []byte(signingInput))
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

// keyID is the first kidLength hex characters of sha256 over the raw public
// key bytes.
func keyID(pub ed25519.PublicKey) string {
	sum := sha256.Sum256(pub)
	return hex.EncodeToString(sum[:])[:kidLength]
}
