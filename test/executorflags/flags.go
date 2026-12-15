// SPDX-License-Identifier: Apache-2.0

// Package executorflags shares the executor fixture's flag grammar between
// test/integration and cmd/rafiki tests. Do not import it from production code.
package executorflags

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"io"

	"github.com/spf13/pflag"
)

// Embed the inventory so it works from any test binary's cwd (including with
// -trimpath), and changes invalidate both packages' Go build/test caches.
//
//go:embed testdata/executor-serve-flags.json
var inventory string

// Flag describes one flag in the effective executor serve parser, including
// inherited and implicit flags. NoOptDefVal is empty for required-value flags.
type Flag struct {
	Name        string `json:"name"`
	Shorthand   string `json:"shorthand"`
	Type        string `json:"type"`
	NoOptDefVal string `json:"noOptDefVal"`
}

func Inventory() ([]Flag, error) {
	var flags []Flag
	if err := json.Unmarshal([]byte(inventory), &flags); err != nil {
		return nil, err
	}
	return flags, nil
}

// NewFlagSet builds a fresh pflag parser for the fixture. Ordinary defaults
// do not matter: the guard cares only about how argv is parsed.
func NewFlagSet() (*pflag.FlagSet, error) {
	grammar, err := Inventory()
	if err != nil {
		return nil, err
	}
	flags := pflag.NewFlagSet("test executor", pflag.ContinueOnError)
	flags.SetOutput(io.Discard)
	for _, f := range grammar {
		switch f.Type {
		case "string":
			flags.StringP(f.Name, f.Shorthand, "", "")
		case "stringArray":
			flags.StringArrayP(f.Name, f.Shorthand, nil, "")
		case "bool":
			flags.BoolP(f.Name, f.Shorthand, false, "")
		case "int":
			flags.IntP(f.Name, f.Shorthand, 0, "")
		case "int64":
			flags.Int64P(f.Name, f.Shorthand, 0, "")
		case "duration":
			flags.DurationP(f.Name, f.Shorthand, 0, "")
		default:
			return nil, fmt.Errorf("unsupported type %q for --%s", f.Type, f.Name)
		}
		flags.Lookup(f.Name).NoOptDefVal = f.NoOptDefVal
	}
	return flags, nil
}
