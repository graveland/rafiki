// SPDX-License-Identifier: Apache-2.0

package providers

import (
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"syscall"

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

// LoadExplicit reads a required provider registry without falling back.
func LoadExplicit(path string) (*Set, error) {
	b, err := ReadExplicit(path)
	if err != nil {
		return nil, err
	}
	return ParseExplicit(path, b)
}

// ReadExplicit reads only regular files. Setup also uses these bytes to
// establish ownership; a missing file is an error matching os.ErrNotExist.
func ReadExplicit(path string) ([]byte, error) {
	// Open once, then inspect that descriptor. Nonblocking open matters if a
	// typo or file replacement points at a FIFO rather than a readable file.
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil, explicitError(path, "file not found", err)
	}
	if err != nil {
		return nil, explicitError(path, "cannot open file for reading", err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, explicitError(path, "cannot inspect file", err)
	}
	if !info.Mode().IsRegular() {
		return nil, explicitError(path, "not a regular file", nil)
	}
	b, err := io.ReadAll(f)
	if err != nil {
		return nil, explicitError(path, "cannot read file", err)
	}
	return b, nil
}

// ParseExplicit applies the same rules to bytes read from disk and to the
// complete TOML setup plans to write. Diagnostics omit registry contents.
func ParseExplicit(path string, b []byte) (*Set, error) {
	set, err := Parse(b)
	if err != nil {
		var decode registryDecodeError
		if errors.As(err, &decode) {
			return nil, fmt.Errorf("provider registry (%s=%q): %w", paths.Providers, path, err)
		}
		return nil, fmt.Errorf("provider registry (%s=%q): invalid provider configuration: %w", paths.Providers, path, err)
	}
	// Check statically unusable endpoints without contacting providers or
	// requiring credentials that may only be supplied at request time.
	for _, name := range set.Names() {
		p := set.Providers[name]
		if p.BaseURL == "" {
			if p.Kind == KindOpenAI {
				return nil, explicitError(path, "an openai provider requires base_url", nil)
			}
			continue
		}
		u, err := url.Parse(p.BaseURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
			return nil, explicitError(path, "base_url must be an absolute HTTP(S) URL", nil)
		}
	}
	return set, nil
}

func explicitError(path, reason string, ioErr error) error {
	// Expose the fixed OS reason (permissions, symlink loop, etc.), not a
	// second, unquoted copy of the path from *os.PathError.
	var errno syscall.Errno
	if errors.As(ioErr, &errno) {
		return fmt.Errorf("provider registry (%s=%q): %s: %w", paths.Providers, path, reason, errno)
	}
	return fmt.Errorf("provider registry (%s=%q): %s", paths.Providers, path, reason)
}
