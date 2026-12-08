// SPDX-License-Identifier: Apache-2.0

package rafikidconfig

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"go.graveland.dev/rafiki/pkg/paths"
)

// PasswordUpdate is a validated service.env update. Its zero value is a no-op.
type PasswordUpdate struct {
	value string
}

// PasswordOverride records an inherited password without retaining its raw value.
// The zero value means there was no inherited override.
type PasswordOverride struct {
	sum [sha256.Size]byte
	set bool
}

// InheritedPasswordOverride snapshots the process environment's password.
// Call before loading service.env or use only when it did not supply the key.
func InheritedPasswordOverride() PasswordOverride {
	pw, set := os.LookupEnv("PGPASSWORD")
	return PasswordOverride{sum: sha256.Sum256([]byte(pw)), set: set}
}

// PlanPasswordUpdate validates a password explicitly supplied in a DSN.
func PlanPasswordUpdate(password string, inherited PasswordOverride) (PasswordUpdate, error) {
	if password == "" {
		return PasswordUpdate{}, errors.New("cannot save an explicit empty DSN password to PGPASSWORD")
	}
	if strings.ContainsRune(password, 0) {
		return PasswordUpdate{}, errors.New("cannot save a DSN password containing a NUL byte to PGPASSWORD")
	}
	if inherited.set && inherited.sum != sha256.Sum256([]byte(password)) {
		return PasswordUpdate{}, errors.New("the process environment supplies a different PGPASSWORD; unset it before moving the DSN password to service.env")
	}
	return PasswordUpdate{value: password}, nil
}

// Save warns before replacing a different active password, without printing
// either value. Read the current file so the warning reflects what we replace.
func (p PasswordUpdate) Save(out io.Writer, path, comment string) (bool, error) {
	if p.value == "" {
		return false, nil
	}
	vars, err := paths.ReadEnvFile(path)
	if err != nil {
		return false, err
	}
	if old, exists := vars["PGPASSWORD"]; exists && old != p.value {
		if _, err := fmt.Fprintln(out, "Warning: replacing a different PGPASSWORD in service.env with the password supplied in RAFIKI_DB or the database DSN."); err != nil {
			return false, err
		}
	}
	res, err := paths.SetEnvFile(path, map[string]string{"PGPASSWORD": p.value}, comment)
	if err != nil {
		return false, fmt.Errorf("save PGPASSWORD in %s: %w", path, err)
	}
	return len(res.Added)+len(res.Replaced) > 0, nil
}
