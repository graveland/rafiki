// SPDX-License-Identifier: Apache-2.0

package providers

import (
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"syscall"

	"github.com/BurntSushi/toml"

	"go.graveland.dev/rafiki/pkg/paths"
)

// LoadConfigured reads the registry selected by the environment. A nonempty
// RAFIKI_PROVIDERS names a required file, not a hint to try before defaults.
func LoadConfigured() (*Set, error) {
	if path := paths.Get(paths.Providers); path != "" {
		return LoadExplicit(path)
	}
	return Load(paths.ProvidersFile())
}

// LoadExplicit reads a required provider registry without falling back. It
// returns safe diagnostics rather than exposing TOML keys/values or parser
// errors (provider credentials can be inline).
func LoadExplicit(path string) (*Set, error) {
	// Open once, then inspect that descriptor. Nonblocking open matters if a
	// typo or file replacement points at a FIFO rather than a readable file.
	fail := func(reason string) (*Set, error) {
		return nil, fmt.Errorf("provider registry (%s=%q): %s", paths.Providers, path, reason)
	}
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if errors.Is(err, os.ErrNotExist) {
		return fail("file not found")
	}
	if err != nil {
		return fail("cannot open file for reading")
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return fail("cannot inspect file")
	}
	if !info.Mode().IsRegular() {
		return fail("not a regular file")
	}
	b, err := io.ReadAll(f)
	if err != nil {
		return fail("cannot read file")
	}
	set, err := Parse(b)
	if err != nil {
		var pe toml.ParseError
		if errors.As(err, &pe) {
			return fail(fmt.Sprintf("invalid TOML at line %d", pe.Position.Line))
		}
		return fail("invalid provider configuration")
	}
	// Check statically unusable endpoints too, without contacting providers or
	// requiring credentials that may only be supplied at request time.
	for _, name := range set.Names() {
		p := set.Providers[name]
		if p.BaseURL == "" {
			if p.Kind == KindOpenAI {
				return fail("an openai provider requires base_url")
			}
			continue
		}
		u, err := url.Parse(p.BaseURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
			return fail("base_url must be an absolute HTTP(S) URL")
		}
	}
	return set, nil
}
