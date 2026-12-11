// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"go.graveland.dev/rafiki/pkg/vault"
)

// vaultJWTKeyEnv is the environment variable holding the Ed25519 seed rafikid
// signs Vault login JWTs with. It is a secret and never a rafikid.toml key:
// rafiki setup generates it into service.env, and operator Vault holds the
// matching public key.
const vaultJWTKeyEnv = "RAFIKI_VAULT_JWT_KEY"

// newVaultCmd groups the Vault-source helpers. It is registered by main.go
// alongside the other subcommands; the daemon's [vault] runtime is wired
// separately.
func newVaultCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "vault",
		Short: "Vault secret-source helpers",
		Long: `Helpers for the Vault secret source.

  rafikid vault pubkey

The daemon reads Vault values with a JWT it signs under RAFIKI_VAULT_JWT_KEY.
Install the public key printed here in Vault's jwt_validation_pubkeys (or
point jwt_auth's key set at it), so Vault can verify the login.`,
		RunE: func(cmd *cobra.Command, _ []string) error { return cmd.Help() },
	}
	cmd.AddCommand(newVaultPubkeyCmd())
	return cmd
}

// newVaultPubkeyCmd prints the PKIX public key matching the signing seed, the
// form Vault's jwt_validation_pubkeys accepts.
//
// service.env is loaded into the environment before Cobra runs, so an operator
// who installed through `rafiki setup` needs no flag: the seed is already
// there.
func newVaultPubkeyCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "pubkey",
		Short: "Print the Ed25519 public key Vault validates rafikid's login JWTs with",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			seed := os.Getenv(vaultJWTKeyEnv)
			if seed == "" {
				return errors.New(vaultJWTKeyEnv + " is not set; run rafiki setup")
			}
			signer, err := vault.SignerFromSeed(seed)
			if err != nil {
				return err
			}
			fmt.Fprint(cmd.OutOrStdout(), signer.PublicKeyPEM())
			return nil
		},
	}
}
