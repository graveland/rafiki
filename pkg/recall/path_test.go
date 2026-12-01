package recall

import (
	"errors"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"
)

func TestValidPath(t *testing.T) {
	c := assert.NewAborting(t)
	for _, p := range []string{"a", "a.b-c.d_1", "sub.notes"} {
		err := ValidPath(p)
		c.NoError(err, "ValidPath(%q) = %v, want nil", p, err)
	}
	for _, p := range []string{"", "a..b", "a.b c", ".a", "a.", strings.Repeat("a", 257), "a/"} {
		err := ValidPath(p)
		c.Error(err, "ValidPath(%q) accepted", p)
		c.ErrorIs(err, ErrInvalidPath, "ValidPath(%q) = %v, want ErrInvalidPath", p, err)
	}
}

func TestValidName(t *testing.T) {
	c := assert.NewAborting(t)
	for _, n := range []string{"n", "my note", strings.Repeat("n", 256)} {
		err := ValidName(n)
		c.NoError(err, "ValidName(%q) = %v, want nil", n, err)
	}
	for _, n := range []string{"", strings.Repeat("n", 257), "two\nlines"} {
		c.Error(ValidName(n), "ValidName(%q) accepted", n)
	}
}

func TestValidPathConversationRoot(t *testing.T) {
	c := assert.NewAborting(t)
	for _, path := range []string{"child.c_01ABC", "child.c_1.notes", "project.child.notes"} {
		c.NoError(ValidWritePath(path), "valid write path %q", path)
	}
	for _, path := range []string{"child", "child.notes", "child.c_", "child.c_not-valid", "child.c_with_underscore"} {
		c.NoError(ValidPath(path), "legacy path %q", path)
		err := ValidWritePath(path)
		c.True(errors.Is(err, ErrInvalidPath) && strings.Contains(err.Error(), "under child the second label must be a child id (c_...)"), "invalid child root %q: %v", path, err)
	}
}

func TestValidPathRefusesShared(t *testing.T) {
	c := assert.NewAborting(t)
	for _, path := range []string{"shared", "shared.x"} {
		c.ErrorIs(ValidPath(path), ErrReservedPath, "path %q", path)
	}
	for _, path := range []string{"sharedx", "Shared", "a.shared"} {
		c.NoError(ValidPath(path), "path %q", path)
	}
}

func TestValidLedgerScopeRefusesAutoLoad(t *testing.T) {
	c := assert.NewAborting(t)
	for _, scope := range []string{"projects.x.auto-load", "user.auto-load.y", "auto-load"} {
		c.ErrorIs(ValidLedgerScope(scope), ErrInvalidPath, "ledger %q", scope)
		c.NoError(ValidPath(scope), "legacy ledger %q remains addressable", scope)
	}
	for _, scope := range []string{"projects.x", "projects.auto-loader", "projects.Auto-load"} {
		c.NoError(ValidLedgerScope(scope), "ledger %q", scope)
	}
	c.ErrorIs(ValidLedgerScope("shared.x"), ErrReservedPath)
	c.ErrorIs(ValidLedgerScope("child.legacy"), ErrInvalidPath)
}
