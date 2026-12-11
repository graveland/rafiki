// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/pem"
	"strings"
	"testing"

	"go.graveland.dev/rafiki/pkg/vault"

	"github.com/multigres/testkit/assert"
)

// runVaultCmd executes `rafikid vault <args...>` and returns its stdout. The
// error goes to stderr, as the root command's SilenceErrors makes it do in
// production; this helper keeps the two apart so a refusal can be asserted to
// print nothing.
func runVaultCmd(args ...string) (string, error) {
	cmd := newVaultCmd()
	// The production root sets both, so a refusal prints neither usage nor the
	// error; executing the subcommand directly makes it its own root.
	cmd.SilenceUsage, cmd.SilenceErrors = true, true
	var out, errOut bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	cmd.SetArgs(args)
	err := cmd.Execute()
	return out.String(), err
}

// TestVaultPubkeyMatchesSeed: the printed PEM is a PKIX Ed25519 public key
// whose half of the seed rafikid signs with, which is what an operator installs
// in Vault's jwt_validation_pubkeys.
func TestVaultPubkeyMatchesSeed(t *testing.T) {
	c := assert.NewAborting(t)
	seed, err := vault.GenerateSeed()
	c.NoError(err, "GenerateSeed")
	t.Setenv(vaultJWTKeyEnv, seed)

	out, err := runVaultCmd("pubkey")
	c.NoError(err, "vault pubkey")

	block, rest := pem.Decode([]byte(out))
	c.Require().NotNil(block, "output is not a PEM block: %q", out)
	c.Eq("PUBLIC KEY", block.Type, "PEM block type")
	c.Eq("", strings.TrimSpace(string(rest)), "trailing bytes after the PEM block")

	pub, err := x509.ParsePKIXPublicKey(block.Bytes)
	c.NoError(err, "ParsePKIXPublicKey")
	key, ok := pub.(ed25519.PublicKey)
	c.Require().True(ok, "the PEM holds %T, want an Ed25519 public key", pub)
	c.Eq(ed25519.PublicKeySize, len(key), "public key length")

	signer, err := vault.SignerFromSeed(seed)
	c.NoError(err, "SignerFromSeed")
	c.Eq(signer.PublicKeyPEM(), out, "the PEM must be exactly the signer's public key")
}

// TestVaultPubkeyMissingKey: a daemon whose service.env has no seed tells the
// operator which command writes one, and prints nothing.
func TestVaultPubkeyMissingKey(t *testing.T) {
	c := assert.NewAborting(t)
	t.Setenv(vaultJWTKeyEnv, "")

	out, err := runVaultCmd("pubkey")
	c.Require().Error(err, "vault pubkey without a key")
	c.Eq("RAFIKI_VAULT_JWT_KEY is not set; run rafiki setup", err.Error(), "missing-key message")
	c.Eq("", out, "nothing is printed without a key")
}

// TestVaultPubkeyBadSeed: a seed that is not 32 base64 bytes is refused by the
// signer's own validation rather than producing a key from part of it.
func TestVaultPubkeyBadSeed(t *testing.T) {
	c := assert.NewAborting(t)
	t.Setenv(vaultJWTKeyEnv, "not-a-seed")

	out, err := runVaultCmd("pubkey")
	c.Require().Error(err, "vault pubkey with a malformed seed")
	c.Eq("", out, "nothing is printed for a malformed seed")
	c.StrContains(err.Error(), "seed", "malformed-seed error names the seed")
}
