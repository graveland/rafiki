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

func TestLeaf(t *testing.T) {
	c := assert.NewAborting(t)
	c.Eq("a", Leaf("a"))
	c.Eq("c", Leaf("a.b.c"))
}

func TestValidWritePathRefusesNamespaces(t *testing.T) {
	c := assert.NewAborting(t)
	for _, path := range []string{"user", "projects", "child", "notes", "projects.rafiki", "child.c_abc", "user.auto-load", "projects.rafiki.auto-load", "notes.auto-load", "projects.rafiki.gotchas.auto-load"} {
		err := ValidWritePath(path)
		c.ErrorIs(err, ErrInvalidPath, "namespace %q", path)
		c.StrContains(err.Error(), "is a namespace, not a memory key", "namespace %q", path)
	}
	for _, path := range []string{"user.commit-style", "projects.rafiki.identity", "projects.rafiki.gotchas.dial-timeout", "child.c_abc.note", "user.auto-load.commit-style", "projects.shared.about"} {
		c.NoError(ValidWritePath(path), "memory key %q", path)
	}
}

func TestValidLedgerScopeAllowsProjectFolder(t *testing.T) {
	c := assert.NewAborting(t)
	c.NoError(ValidLedgerScope("projects.rafiki"))
	c.NoError(ValidLedgerScope("projects.rafiki.tasks"))
	c.ErrorIs(ValidLedgerScope("projects.rafiki.auto-load"), ErrInvalidPath)
}

func TestValidPathConversationRoot(t *testing.T) {
	c := assert.NewAborting(t)
	for _, path := range []string{"child.c_01ABC.notes", "child.c_1.notes", "project.child.notes"} {
		c.NoError(ValidWritePath(path), "valid write path %q", path)
	}
	for _, path := range []string{"child.notes.key", "child.c_.key", "child.c_not-valid.key", "child.c_with_underscore.key"} {
		c.NoError(ValidPath(path), "legacy path %q", path)
		err := ValidWritePath(path)
		c.True(errors.Is(err, ErrInvalidPath) && strings.Contains(err.Error(), "under child the second label must be a child id (c_...)"), "invalid child root %q: %v", path, err)
	}
}

func TestClassifyKeyStrictDescendants(t *testing.T) {
	c := assert.NewCollecting(t)
	for _, tc := range []struct {
		path string
		want KeyClass
	}{
		{"shared.x", KeyReserved},
		{"notes", KeyReserved},
		{"projects.x", KeyReserved},
		{"child.c_abc", KeyReserved},
		{"notes.auto-load", KeyReserved},
		{"user.auto-load", KeyReserved},
		{"projects.x.auto-load", KeyReserved},
		{"user.auto-load.a.auto-load", KeyReserved},
		{"user.auto-load.a", KeyInstruction},
		{"projects.x.auto-load.a.b", KeyInstruction},
		{"projects.x.identity", KeyAnchor},
		{"projects.x.y.identity", KeyOrdinary},
		{"projects.shared.about", KeyOrdinary},
		{"child.c_abc.note", KeyOrdinary},
		{"notes.auto-load.a", KeyOrdinary},
	} {
		c.Eq(tc.want, ClassifyKey(tc.path), "class of %q", tc.path)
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
