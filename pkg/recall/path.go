package recall

import (
	"fmt"
	"regexp"
	"strings"
)

var childPathID = regexp.MustCompile(`^c_[A-Za-z0-9]+$`)

// ValidPath checks a memory path: one or more dot-separated labels, each
// 1..256 characters of [A-Za-z0-9_-], outside the reserved shared prefix.
func ValidPath(p string) error {
	labels := strings.Split(p, ".")
	if labels[0] == "shared" {
		return fmt.Errorf("%w: %q", ErrReservedPath, p)
	}
	for _, label := range labels {
		if !validLabel(label) {
			return fmt.Errorf("%w: label %q", ErrInvalidPath, label)
		}
	}
	return nil
}

// ValidWritePath checks that p is a valid key outside reserved namespaces.
func ValidWritePath(p string) error {
	if err := ValidPath(p); err != nil {
		return err
	}
	labels := strings.Split(p, ".")
	if isMemoryNamespace(labels) {
		return fmt.Errorf("%w: %q is a namespace, not a memory key", ErrInvalidPath, p)
	}
	return validChildPath(labels)
}

func isMemoryNamespace(labels []string) bool {
	return len(labels) == 1 ||
		(len(labels) == 2 && (labels[0] == "projects" || labels[0] == "child")) ||
		labels[len(labels)-1] == "auto-load"
}

func validChildPath(labels []string) error {
	if labels[0] == "child" && (len(labels) < 2 || !childPathID.MatchString(labels[1])) {
		return fmt.Errorf("%w: under child the second label must be a child id (c_...)", ErrInvalidPath)
	}
	return nil
}

// ValidLedgerScope checks a new task destination. Auto-load paths are for memories only.
func ValidLedgerScope(scope string) error {
	if err := ValidPath(scope); err != nil {
		return err
	}
	labels := strings.Split(scope, ".")
	if err := validChildPath(labels); err != nil {
		return err
	}
	for _, label := range labels {
		if label == "auto-load" {
			return fmt.Errorf("%w: a ledger scope may not contain an auto-load label", ErrInvalidPath)
		}
	}
	return nil
}

// Leaf returns the final label of path.
func Leaf(path string) string {
	return path[strings.LastIndexByte(path, '.')+1:]
}

func validLabel(s string) bool {
	if len(s) == 0 || len(s) > 256 {
		return false
	}
	for _, r := range s {
		switch {
		case r >= 'A' && r <= 'Z',
			r >= 'a' && r <= 'z',
			r >= '0' && r <= '9',
			r == '_', r == '-':
		default:
			return false
		}
	}
	return true
}
