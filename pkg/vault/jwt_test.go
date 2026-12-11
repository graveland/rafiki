// SPDX-License-Identifier: Apache-2.0

package vault_test

import (
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"strings"
	"testing"
	"time"

	"go.graveland.dev/rafiki/pkg/vault"

	"github.com/multigres/testkit/assert"
)

// TestSignerRoundTrip signs a claim set and verifies the compact JWS with the
// seed's public key, so the algorithm and the signing input are pinned.
func TestSignerRoundTrip(t *testing.T) {
	c := assert.NewAborting(t)
	seed, err := vault.GenerateSeed()
	c.NoError(err, "GenerateSeed")
	signer, err := vault.SignerFromSeed(seed)
	c.NoError(err, "SignerFromSeed")

	now := time.Date(2026, 12, 11, 9, 30, 0, 0, time.UTC)
	tok, err := signer.Sign(vault.Claims{
		Issuer:   "rafiki",
		Audience: "rafiki",
		Owner:    "user-1",
		ChildID:  "child-1",
		RootID:   "root-1",
		Preset:   "implementer",
	}, now)
	c.NoError(err, "Sign")

	parts := strings.Split(tok, ".")
	c.Len(parts, 3, "compact JWS segments")

	rawSeed, err := base64.StdEncoding.DecodeString(seed)
	c.NoError(err, "decode seed")
	pub := ed25519.NewKeyFromSeed(rawSeed).Public().(ed25519.PublicKey)

	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	c.NoError(err, "decode signature")
	c.True(ed25519.Verify(pub, []byte(parts[0]+"."+parts[1]), sig), "signature verifies")

	headerJSON, err := base64.RawURLEncoding.DecodeString(parts[0])
	c.NoError(err, "decode header")
	var header map[string]any
	c.NoError(json.Unmarshal(headerJSON, &header), "decode header JSON")
	c.EqDeep(map[string]any{
		"alg": "EdDSA",
		"typ": "JWT",
		"kid": kidOf(pub),
	}, header, "JWT header")
}

// TestSignerClaimsExactKeys pins the payload's key set: Vault's role reads
// user_claim and bound_audiences from these exact names, and an added or
// renamed key is a login-breaking change.
func TestSignerClaimsExactKeys(t *testing.T) {
	c := assert.NewAborting(t)
	seed, err := vault.GenerateSeed()
	c.NoError(err, "GenerateSeed")
	signer, err := vault.SignerFromSeed(seed)
	c.NoError(err, "SignerFromSeed")

	now := time.Date(2026, 12, 11, 9, 30, 0, 0, time.UTC)
	tok, err := signer.Sign(vault.Claims{
		Issuer:   "iss-1",
		Audience: "aud-1",
		Owner:    "owner-1",
		ChildID:  "child-1",
		RootID:   "root-1",
		Preset:   "preset-1",
	}, now)
	c.NoError(err, "Sign")
	parts := strings.Split(tok, ".")
	c.Len(parts, 3)

	payloadJSON, err := base64.RawURLEncoding.DecodeString(parts[1])
	c.NoError(err, "decode payload")
	var payload map[string]any
	c.NoError(json.Unmarshal(payloadJSON, &payload), "decode payload JSON")

	wantKeys := []string{"aud", "child_id", "exp", "iat", "iss", "jti", "nbf", "owner", "preset", "root_id", "sub"}
	gotKeys := make([]string, 0, len(payload))
	for k := range payload {
		gotKeys = append(gotKeys, k)
	}
	c.ElementsMatch(wantKeys, gotKeys, "payload keys")

	c.Eq("iss-1", payload["iss"], "iss")
	c.Eq("aud-1", payload["aud"], "aud")
	c.Eq("owner-1", payload["sub"], "sub")
	c.Eq("owner-1", payload["owner"], "owner")
	c.Eq("child-1", payload["child_id"], "child_id")
	c.Eq("root-1", payload["root_id"], "root_id")
	c.Eq("preset-1", payload["preset"], "preset")

	iat, ok := payload["iat"].(float64)
	c.True(ok, "iat is a number")
	nbf, ok := payload["nbf"].(float64)
	c.True(ok, "nbf is a number")
	exp, ok := payload["exp"].(float64)
	c.True(ok, "exp is a number")
	c.Eq(float64(now.Unix()), iat, "iat")
	c.Eq(iat, nbf, "nbf equals iat")
	c.Eq(iat+60, exp, "exp is iat plus 60 seconds")

	jti, ok := payload["jti"].(string)
	c.True(ok, "jti is a string")
	c.Len(jti, 32, "jti is 16 bytes hex")
	if _, err := hex.DecodeString(jti); err != nil {
		c.Fatalf("jti %q is not hex: %v", jti, err)
	}
}

// TestSignerKidDerivation pins the kid as the first 16 hex characters of
// sha256 over the raw public key bytes, which is the fingerprint an operator
// configures in Vault.
func TestSignerKidDerivation(t *testing.T) {
	c := assert.NewAborting(t)
	seed, err := vault.GenerateSeed()
	c.NoError(err, "GenerateSeed")
	signer, err := vault.SignerFromSeed(seed)
	c.NoError(err, "SignerFromSeed")
	rawSeed, err := base64.StdEncoding.DecodeString(seed)
	c.NoError(err, "decode seed")
	pub := ed25519.NewKeyFromSeed(rawSeed).Public().(ed25519.PublicKey)

	tok, err := signer.Sign(vault.Claims{Owner: "owner-1"}, time.Now())
	c.NoError(err, "Sign")
	parts := strings.Split(tok, ".")
	headerJSON, err := base64.RawURLEncoding.DecodeString(parts[0])
	c.NoError(err, "decode header")
	var header map[string]any
	c.NoError(json.Unmarshal(headerJSON, &header), "decode header JSON")
	c.Eq(kidOf(pub), header["kid"].(string), "kid")
	c.Len(header["kid"].(string), 16, "kid length")
}

// TestSignerRefusesEmptyOwner pins the refusal: a JWT with no owner would
// resolve a login against no identity.
func TestSignerRefusesEmptyOwner(t *testing.T) {
	c := assert.NewAborting(t)
	seed, err := vault.GenerateSeed()
	c.NoError(err, "GenerateSeed")
	signer, err := vault.SignerFromSeed(seed)
	c.NoError(err, "SignerFromSeed")
	tok, err := signer.Sign(vault.Claims{Issuer: "rafiki", Audience: "rafiki"}, time.Now())
	c.Error(err, "Sign with an empty owner")
	c.Eq("", tok, "no token on refusal")
	c.StrContains(err.Error(), "owner")
}

// TestSignerSeedValidation pins the seed shape and the fact that the error
// never echoes the seed.
func TestSignerSeedValidation(t *testing.T) {
	c := assert.NewAborting(t)
	_, err := vault.SignerFromSeed(base64.StdEncoding.EncodeToString([]byte("too short")))
	c.Error(err, "a short seed")
	c.StrContains(err.Error(), "want 32")
	c.NotStrContains(err.Error(), base64.StdEncoding.EncodeToString([]byte("too short")))

	_, err = vault.SignerFromSeed("not base64 at all !!!")
	c.Error(err, "invalid base64")
}

// TestSignerPublicKeyPEM pins that the PEM is a PKIX PUBLIC KEY holding the
// seed's public half.
func TestSignerPublicKeyPEM(t *testing.T) {
	c := assert.NewAborting(t)
	seed, err := vault.GenerateSeed()
	c.NoError(err, "GenerateSeed")
	signer, err := vault.SignerFromSeed(seed)
	c.NoError(err, "SignerFromSeed")
	blk, _ := pem.Decode([]byte(signer.PublicKeyPEM()))
	c.True(blk != nil, "PEM block")
	c.Eq("PUBLIC KEY", blk.Type, "PEM type")
	pubAny, err := x509.ParsePKIXPublicKey(blk.Bytes)
	c.NoError(err, "parse PKIX public key")
	pub, ok := pubAny.(ed25519.PublicKey)
	c.True(ok, "Ed25519 public key")
	rawSeed, err := base64.StdEncoding.DecodeString(seed)
	c.NoError(err, "decode seed")
	want := ed25519.NewKeyFromSeed(rawSeed).Public().(ed25519.PublicKey)
	c.EqDeep([]byte(want), []byte(pub), "PEM holds the seed's public key")
}

// TestGenerateSeed pins that two seeds are distinct and 32 bytes long.
func TestGenerateSeed(t *testing.T) {
	c := assert.NewAborting(t)
	a, err := vault.GenerateSeed()
	c.NoError(err, "GenerateSeed a")
	b, err := vault.GenerateSeed()
	c.NoError(err, "GenerateSeed b")
	c.NotEq(a, b, "two seeds")
	raw, err := base64.StdEncoding.DecodeString(a)
	c.NoError(err, "decode")
	c.Len(raw, ed25519.SeedSize, "seed length")
}

// kidOf mirrors the package's derivation from the public key.
func kidOf(pub ed25519.PublicKey) string {
	sum := sha256.Sum256(pub)
	return hex.EncodeToString(sum[:])[:16]
}
