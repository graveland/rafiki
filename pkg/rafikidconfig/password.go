// SPDX-License-Identifier: Apache-2.0

package rafikidconfig

import (
	"errors"
	"fmt"
	"io"
	"strings"

	"go.graveland.dev/rafiki/pkg/paths"
)

// PasswordUpdate is a validated service.env update. Its zero value is a no-op.
type PasswordUpdate struct {
	value string
}

// PlanPasswordUpdate validates a password explicitly supplied in a DSN.
func PlanPasswordUpdate(password string) (PasswordUpdate, error) {
	if password == "" {
		return PasswordUpdate{}, errors.New("cannot save an explicit empty DSN password to PGPASSWORD")
	}
	if strings.ContainsRune(password, 0) {
		return PasswordUpdate{}, errors.New("cannot save a DSN password containing a NUL byte to PGPASSWORD")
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
