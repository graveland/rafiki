// SPDX-License-Identifier: Apache-2.0

package questions

import (
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"
)

// The field caps. Every one is refused, never truncated: a client that shows a
// shortened title or body would be showing something the operator never wrote.
const (
	// MaxTitleRunes bounds Title, which must also be one line.
	MaxTitleRunes = 200
	// MaxBodyBytes bounds Body, which is markdown and must be answerable on its
	// own.
	MaxBodyBytes = 16384
	// MaxOptions bounds how many options a question may offer.
	MaxOptions = 10
	// MaxLabelRunes bounds an option's Label.
	MaxLabelRunes = 200
	// MaxDetailBytes bounds an option's Detail.
	MaxDetailBytes = 4096
	// MaxReasonBytes bounds the recommendation's Reason.
	MaxReasonBytes = 4096
	// MaxTextBytes bounds a reply and an answer's text.
	MaxTextBytes = 8192
)

// optionKeyPattern is the option key alphabet: short, lowercase and stable, so
// a key can be typed, quoted in a frame and compared without normalisation.
var optionKeyPattern = regexp.MustCompile(`^[a-z0-9]{1,8}$`)

// ValidationError refuses a field. It never carries the refused value, so a
// caller can return its message to the asker without echoing a secret.
type ValidationError struct {
	// Field is the offending field's name, e.g. "title" or "options[2].key".
	Field string
	// Msg says what the field must be.
	Msg string
}

func (e *ValidationError) Error() string {
	return "questions: invalid " + e.Field + ": " + e.Msg
}

func invalid(field, msg string) error { return &ValidationError{Field: field, Msg: msg} }

// Validate checks a new question against the caps.
func Validate(in CreateInput) error {
	if in.NewGroup && in.GroupID != "" {
		return invalid("group_id", "give group_id or new_group, not both")
	}
	return validateContent(in.Title, in.Body, in.Options, in.Recommended, in.Reason)
}

// ValidateUpdate checks a question update against the caps. It applies the same
// caps as Validate: an update rewrites the question, so its content must stand
// on its own.
func ValidateUpdate(in UpdateInput) error {
	return validateContent(in.Title, in.Body, in.Options, in.Recommended, in.Reason)
}

// ValidateReply checks a thread entry's text.
func ValidateReply(text string) error {
	if len(text) == 0 || len(text) > MaxTextBytes {
		return invalid("text", fmt.Sprintf("1..%d bytes", MaxTextBytes))
	}
	return nil
}

// ValidateAnswer checks the operator's decision against the question's options.
// An answer needs a key or words, and a key must name an option the question
// actually offers.
func ValidateAnswer(key, text string, options []Option) error {
	if len(text) > MaxTextBytes {
		return invalid("text", fmt.Sprintf("at most %d bytes", MaxTextBytes))
	}
	if key == "" && text == "" {
		return invalid("answer", "a key or text is required")
	}
	if key != "" {
		if _, ok := findOption(options, key); !ok {
			return invalid("key", "must name one of the question's options")
		}
	}
	return nil
}

func validateContent(title, body string, options []Option, recommended, reason string) error {
	if strings.ContainsAny(title, "\r\n") {
		return invalid("title", "must be one line")
	}
	if n := utf8.RuneCountInString(title); n == 0 || n > MaxTitleRunes {
		return invalid("title", fmt.Sprintf("1..%d characters", MaxTitleRunes))
	}
	if len(body) == 0 || len(body) > MaxBodyBytes {
		return invalid("body", fmt.Sprintf("1..%d bytes", MaxBodyBytes))
	}
	if err := validateOptions(options); err != nil {
		return err
	}
	if len(reason) > MaxReasonBytes {
		return invalid("reason", fmt.Sprintf("at most %d bytes", MaxReasonBytes))
	}
	if recommended != "" {
		if _, ok := findOption(options, recommended); !ok {
			return invalid("recommended", "must name one of the options")
		}
	}
	return nil
}

func validateOptions(options []Option) error {
	if len(options) > MaxOptions {
		return invalid("options", fmt.Sprintf("at most %d", MaxOptions))
	}
	seen := make(map[string]bool, len(options))
	for i, o := range options {
		field := fmt.Sprintf("options[%d]", i)
		if !optionKeyPattern.MatchString(o.Key) {
			return invalid(field+".key", "1..8 lowercase letters or digits")
		}
		if seen[o.Key] {
			return invalid(field+".key", "duplicate key")
		}
		seen[o.Key] = true
		if n := utf8.RuneCountInString(o.Label); n == 0 || n > MaxLabelRunes {
			return invalid(field+".label", fmt.Sprintf("1..%d characters", MaxLabelRunes))
		}
		if len(o.Detail) > MaxDetailBytes {
			return invalid(field+".detail", fmt.Sprintf("at most %d bytes", MaxDetailBytes))
		}
	}
	return nil
}

func findOption(options []Option, key string) (Option, bool) {
	for _, o := range options {
		if o.Key == key {
			return o, true
		}
	}
	return Option{}, false
}
