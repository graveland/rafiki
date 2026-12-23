// SPDX-License-Identifier: Apache-2.0

// Package mcpdefs holds the per-user MCP server definition types and the rules
// for validating, rendering and digesting them.
//
// The package is deliberately pgx-free and imports nothing from pkg/fundi: it
// rides into the pgx-free executor plane and the client. The Postgres store
// lives in pkg/mcpdefsdb.
package mcpdefs

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"go.graveland.dev/rafiki/pkg/secrets"
)

// Method is how the daemon reaches an MCP server.
type Method string

const (
	// MethodHTTP reaches the server over HTTP. With no executor the daemon
	// connects directly; with an executor the executor relays the connection.
	MethodHTTP Method = "http"
	// MethodStdio starts the server's command on an executor and relays its
	// stdin and stdout.
	MethodStdio Method = "stdio"
)

const (
	secretPrefix = "{secret:"

	reservedNormalizedName = "rafiki"

	maxArgvEntries = 64
	maxArgvBytes   = 8 * 1024
	maxURLBytes    = 2 * 1024
	maxHeaders     = 32
	maxEnvEntries  = 64
	maxValueBytes  = 8 * 1024
)

// The refusal messages the design spells out. Each is wrapped with the
// definition name; none ever quotes a header or env value.
const (
	msgSecretNotAllowed = "secrets are not allowed in the command or URL, which other processes and logs can see; use a header or an environment variable"
	msgAuthorization    = "put the token in a secret and write: Authorization=Bearer {secret:<name>.<field>}"
	msgStdioExecutor    = "a stdio server needs an executor: without one it would run on the daemon host"
)

// nonTokenChars matches every rune outside [a-zA-Z0-9_]. pkg/fundi/tools folds
// MCP server and tool names with the same rule; that package is not imported
// here so this package stays free of pkg/fundi.
var nonTokenChars = regexp.MustCompile(`[^a-zA-Z0-9_]`)

// Definition is one user's stored MCP server definition. It holds no secret:
// header and env values may carry {secret:<name>.<field>} references, resolved
// by the daemon when it connects.
type Definition struct {
	ID         string
	Owner      string
	Name       string
	Version    int64
	Method     Method
	URL        string
	Argv       []string
	ExecutorID string            // "" = the daemon connects directly
	Headers    map[string]string // values may hold {secret:name.field}
	Env        map[string]string // values may hold {secret:name.field}
	UpdatedAt  time.Time
}

// SecretRef is one reference to a secret field.
type SecretRef struct {
	Name  string
	Field string
}

// NormalizeName folds every character outside [a-zA-Z0-9_] to an underscore.
// It is the form layering, tool names and Claude Code's MCP config use.
func NormalizeName(name string) string {
	return nonTokenChars.ReplaceAllString(name, "_")
}

// Validate applies every definition rule. Each error names the definition and
// never quotes a header or env value.
func (d Definition) Validate() error {
	if err := secrets.ValidName(d.Name); err != nil {
		if !utf8.ValidString(d.Name) {
			return fmt.Errorf("mcp definition %q: the name is not valid UTF-8", d.Name)
		}
		return fmt.Errorf("mcp definition %q: the name must match ^[a-z0-9][a-z0-9._-]{0,63}$ and must not be a settings literal", d.Name)
	}
	if NormalizeName(d.Name) == reservedNormalizedName {
		return fmt.Errorf("mcp definition %q: the normalized name %q is reserved", d.Name, reservedNormalizedName)
	}
	switch d.Method {
	case MethodHTTP, MethodStdio:
	default:
		return fmt.Errorf("mcp definition %q: method must be %q or %q", d.Name, MethodHTTP, MethodStdio)
	}
	for _, arg := range d.Argv {
		if strings.Contains(arg, secretPrefix) {
			return fmt.Errorf("mcp definition %q: %s", d.Name, msgSecretNotAllowed)
		}
	}
	if strings.Contains(d.URL, secretPrefix) {
		return fmt.Errorf("mcp definition %q: %s", d.Name, msgSecretNotAllowed)
	}
	switch d.Method {
	case MethodHTTP:
		return d.validateHTTP()
	default:
		return d.validateStdio()
	}
}

// validateHTTP applies the http method's rules: a url and headers only.
func (d Definition) validateHTTP() error {
	if len(d.Argv) > 0 {
		return fmt.Errorf("mcp definition %q: an http server takes no command", d.Name)
	}
	if len(d.Env) > 0 {
		return fmt.Errorf("mcp definition %q: an http server takes no environment variables", d.Name)
	}
	if err := d.validateHeaders(); err != nil {
		return err
	}
	return d.validateURL()
}

// validateURL applies the url rules. The scheme rule is checked only when an
// executor is named: with no executor the daemon's destination policy decides
// which schemes and hosts are reachable.
func (d Definition) validateURL() error {
	if d.URL == "" {
		return fmt.Errorf("mcp definition %q: an http server needs a url", d.Name)
	}
	if !utf8.ValidString(d.URL) {
		return fmt.Errorf("mcp definition %q: url is not valid UTF-8", d.Name)
	}
	if len(d.URL) > maxURLBytes {
		return fmt.Errorf("mcp definition %q: url is %d bytes; the limit is %d", d.Name, len(d.URL), maxURLBytes)
	}
	if strings.ContainsAny(d.URL, "\r\n\x00") {
		return fmt.Errorf("mcp definition %q: url contains a CR, LF or NUL character", d.Name)
	}
	if strings.ContainsRune(d.URL, '#') {
		return fmt.Errorf("mcp definition %q: url must not have a fragment", d.Name)
	}
	u, err := url.Parse(d.URL)
	if err != nil {
		return fmt.Errorf("mcp definition %q: url is not a valid url", d.Name)
	}
	if !u.IsAbs() {
		return fmt.Errorf("mcp definition %q: url must be absolute", d.Name)
	}
	if u.Hostname() == "" {
		return fmt.Errorf("mcp definition %q: url must have a host", d.Name)
	}
	if u.User != nil {
		return fmt.Errorf("mcp definition %q: url must not carry user information", d.Name)
	}
	if u.Fragment != "" {
		return fmt.Errorf("mcp definition %q: url must not have a fragment", d.Name)
	}
	if d.ExecutorID != "" {
		switch strings.ToLower(u.Scheme) {
		case "http", "https":
		default:
			return fmt.Errorf("mcp definition %q: url scheme must be http or https", d.Name)
		}
	}
	return nil
}

// validateStdio applies the stdio method's rules: a command, an environment
// and an executor, and no url or headers.
func (d Definition) validateStdio() error {
	if d.URL != "" {
		return fmt.Errorf("mcp definition %q: a stdio server takes no url", d.Name)
	}
	if len(d.Headers) > 0 {
		return fmt.Errorf("mcp definition %q: a stdio server takes no headers", d.Name)
	}
	if d.ExecutorID == "" {
		return fmt.Errorf("mcp definition %q: %s", d.Name, msgStdioExecutor)
	}
	if len(d.Argv) == 0 {
		return fmt.Errorf("mcp definition %q: a stdio server needs a command", d.Name)
	}
	if len(d.Argv) > maxArgvEntries {
		return fmt.Errorf("mcp definition %q: command has %d arguments; the limit is %d", d.Name, len(d.Argv), maxArgvEntries)
	}
	if d.Argv[0] == "" {
		return fmt.Errorf("mcp definition %q: the command name must not be empty", d.Name)
	}
	total := 0
	for i, arg := range d.Argv {
		if !utf8.ValidString(arg) {
			return fmt.Errorf("mcp definition %q: argument %d is not valid UTF-8", d.Name, i)
		}
		if strings.ContainsRune(arg, '\x00') {
			return fmt.Errorf("mcp definition %q: argument %d contains a NUL character", d.Name, i)
		}
		total += len(arg)
	}
	if total > maxArgvBytes {
		return fmt.Errorf("mcp definition %q: command is %d bytes; the limit is %d", d.Name, total, maxArgvBytes)
	}
	return d.validateEnv()
}

// validateHeaders applies the header rules: token names, case-insensitive
// uniqueness, the reserved names, and the value rules.
func (d Definition) validateHeaders() error {
	if len(d.Headers) > maxHeaders {
		return fmt.Errorf("mcp definition %q: %d headers; the limit is %d", d.Name, len(d.Headers), maxHeaders)
	}
	names := make([]string, 0, len(d.Headers))
	for name := range d.Headers {
		names = append(names, name)
	}
	sort.Strings(names)
	seen := make(map[string]string, len(names))
	for _, name := range names {
		if !isHeaderToken(name) {
			if tokenNameSafe(name) {
				return fmt.Errorf("mcp definition %q: header name %q is not a valid HTTP token", d.Name, name)
			}
			return fmt.Errorf("mcp definition %q: header name is not a valid HTTP token", d.Name)
		}
		lower := strings.ToLower(name)
		if prev, ok := seen[lower]; ok {
			return fmt.Errorf("mcp definition %q: headers %q and %q differ only in case", d.Name, prev, name)
		}
		seen[lower] = name
		if isReservedHeader(lower) {
			return fmt.Errorf("mcp definition %q: header %q is reserved", d.Name, name)
		}
		if err := d.validateValue("header", name, d.Headers[name]); err != nil {
			return err
		}
	}
	return nil
}

// validateEnv applies the environment rules: valid env names and the value
// rules.
func (d Definition) validateEnv() error {
	if len(d.Env) > maxEnvEntries {
		return fmt.Errorf("mcp definition %q: %d environment variables; the limit is %d", d.Name, len(d.Env), maxEnvEntries)
	}
	names := make([]string, 0, len(d.Env))
	for name := range d.Env {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if !envNameCharset(name) {
			return fmt.Errorf("mcp definition %q: invalid env name: must match ^[A-Z_][A-Z0-9_]*$", d.Name)
		}
		if err := secrets.ValidEnvName(name); err != nil {
			return fmt.Errorf("mcp definition %q: %w", d.Name, err)
		}
		if err := d.validateValue("env", name, d.Env[name]); err != nil {
			return err
		}
	}
	return nil
}

// validateValue applies the value rules shared by headers and env: size, no
// CR, LF or NUL, parseable secret references, and the Authorization advice.
// Errors name the header or env but never quote its value.
func (d Definition) validateValue(kind, name, value string) error {
	if !utf8.ValidString(value) {
		return fmt.Errorf("mcp definition %q: %s %q is not valid UTF-8", d.Name, kind, name)
	}
	if len(value) > maxValueBytes {
		return fmt.Errorf("mcp definition %q: %s %q is %d bytes; the limit is %d", d.Name, kind, name, len(value), maxValueBytes)
	}
	if strings.ContainsAny(value, "\r\n\x00") {
		return fmt.Errorf("mcp definition %q: %s %q contains a CR, LF or NUL character", d.Name, kind, name)
	}
	refs, err := parseSecretValue(value)
	if err != nil {
		return fmt.Errorf("mcp definition %q: %s %q: %w", d.Name, kind, name, err)
	}
	if kind == "header" && strings.EqualFold(name, "authorization") && len(refs) == 0 {
		return fmt.Errorf("mcp definition %q: %s", d.Name, msgAuthorization)
	}
	return nil
}

// headerTokenChars is the RFC 7230 tchar set beyond letters and digits.
const headerTokenChars = "!#$%&'*+-.^_`|~"

// isHeaderToken reports whether s is a non-empty RFC 7230 token.
func isHeaderToken(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') {
			continue
		}
		if strings.IndexByte(headerTokenChars, c) >= 0 {
			continue
		}
		return false
	}
	return true
}

// tokenNameSafe reports whether every byte of s is in the RFC 7230 token set,
// the empty string included. A name outside the set is refused without quoting
// it, because the text could be a pasted credential.
func tokenNameSafe(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') {
			continue
		}
		if strings.IndexByte(headerTokenChars, c) >= 0 {
			continue
		}
		return false
	}
	return true
}

// envNameCharset reports whether every byte of s is in [A-Z0-9_], the
// characters a valid env name may hold. A name outside it is refused without
// quoting it, because the text could be a pasted token.
func envNameCharset(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' {
			continue
		}
		return false
	}
	return true
}

// reservedHeaders are refused in lower case. Anything starting mcp- is refused
// too, because those are the daemon's own protocol headers.
var reservedHeaders = map[string]bool{
	"host":              true,
	"connection":        true,
	"content-length":    true,
	"content-type":      true,
	"transfer-encoding": true,
	"upgrade":           true,
	"accept":            true,
}

// isReservedHeader reports whether a lower-cased header name is refused.
func isReservedHeader(lower string) bool {
	return reservedHeaders[lower] || strings.HasPrefix(lower, "mcp-")
}

// SecretRefs returns every secret reference in the definition's header and
// environment values, sorted by name then field and without duplicates. It
// returns an error for a reference that does not parse, without quoting the
// value that held it.
func (d Definition) SecretRefs() ([]SecretRef, error) {
	seen := make(map[SecretRef]struct{})
	refs := make([]SecretRef, 0)
	collect := func(kind, name, value string) error {
		parsed, err := parseSecretValue(value)
		if err != nil {
			return fmt.Errorf("mcp definition %q: %s %q: %w", d.Name, kind, name, err)
		}
		for _, r := range parsed {
			if _, ok := seen[r]; ok {
				continue
			}
			seen[r] = struct{}{}
			refs = append(refs, r)
		}
		return nil
	}
	headerNames := sortedKeys(d.Headers)
	for _, name := range headerNames {
		if err := collect("header", name, d.Headers[name]); err != nil {
			return nil, err
		}
	}
	envNames := sortedKeys(d.Env)
	for _, name := range envNames {
		if err := collect("env", name, d.Env[name]); err != nil {
			return nil, err
		}
	}
	sort.Slice(refs, func(i, j int) bool {
		if refs[i].Name != refs[j].Name {
			return refs[i].Name < refs[j].Name
		}
		return refs[i].Field < refs[j].Field
	})
	return refs, nil
}

// sortedKeys returns a map's keys in sorted order, so error reporting and
// reference collection do not depend on map iteration order.
func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// Render replaces every {secret:<name>.<field>} in value in one pass, calling
// lookup for each reference. A looked-up value that itself contains a
// reference is inserted literally and never expanded. A rendered value holding
// CR, LF or NUL is refused, without quoting it.
func Render(value string, lookup func(SecretRef) (string, error)) (string, error) {
	if strings.ContainsAny(value, "\r\n\x00") {
		return "", errors.New("mcpdefs: rendered value contains CR, LF or NUL")
	}
	var b strings.Builder
	rest := value
	for {
		i := strings.Index(rest, secretPrefix)
		if i < 0 {
			b.WriteString(rest)
			break
		}
		b.WriteString(rest[:i])
		after := rest[i+len(secretPrefix):]
		end := strings.IndexByte(after, '}')
		if end < 0 {
			return "", errors.New("mcpdefs: unterminated secret reference; write {secret:<name>.<field>}")
		}
		ref, ok := splitRef(after[:end])
		if !ok {
			return "", errors.New("mcpdefs: invalid secret reference; write {secret:<name>.<field>}")
		}
		if lookup == nil {
			return "", errors.New("mcpdefs: Render requires a lookup for secret references")
		}
		resolved, err := lookup(ref)
		if err != nil {
			return "", fmt.Errorf("mcpdefs: resolve secret %q field %q: %w", ref.Name, ref.Field, err)
		}
		b.WriteString(resolved)
		rest = after[end+1:]
	}
	out := b.String()
	if strings.ContainsAny(out, "\r\n\x00") {
		return "", errors.New("mcpdefs: rendered value contains CR, LF or NUL")
	}
	return out, nil
}

// parseSecretValue returns every {secret:<name>.<field>} reference in value, in
// order of appearance. Any other brace is literal.
func parseSecretValue(value string) ([]SecretRef, error) {
	refs := make([]SecretRef, 0)
	rest := value
	for {
		i := strings.Index(rest, secretPrefix)
		if i < 0 {
			return refs, nil
		}
		after := rest[i+len(secretPrefix):]
		end := strings.IndexByte(after, '}')
		if end < 0 {
			return nil, errors.New("unterminated secret reference; write {secret:<name>.<field>}")
		}
		ref, ok := splitRef(after[:end])
		if !ok {
			return nil, errors.New("invalid secret reference; write {secret:<name>.<field>}")
		}
		refs = append(refs, ref)
		rest = after[end+1:]
	}
}

// splitRef splits the text between {secret: and } at the LAST dot. A secret
// name may contain dots; a field may not.
func splitRef(body string) (SecretRef, bool) {
	if body == "" || strings.ContainsAny(body, "{}") {
		return SecretRef{}, false
	}
	last := strings.LastIndexByte(body, '.')
	if last <= 0 || last == len(body)-1 {
		return SecretRef{}, false
	}
	name, field := body[:last], body[last+1:]
	if !validRefPart(field) {
		return SecretRef{}, false
	}
	// A secret name is validated by the same rule secret definitions use; an
	// invalid name is refused without quoting it, since it sits inside a value.
	if err := secrets.ValidName(name); err != nil {
		return SecretRef{}, false
	}
	return SecretRef{Name: name, Field: field}, true
}

// validRefPart refuses an empty part and one carrying whitespace or a control
// character. It validates a reference's field part; the name part uses
// secrets.ValidName.
func validRefPart(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return false
		}
	}
	return true
}

// Digest returns the hex SHA-256 of the canonical JSON of the fields that
// decide what the daemon connects to: method, url, argv, executor id, headers
// and env as stored (references, not resolved values). Name, owner, id,
// version and times are left out. Nil and empty collections encode alike.
func (d Definition) Digest() string {
	type canonical struct {
		Method     Method            `json:"method"`
		URL        string            `json:"url"`
		Argv       []string          `json:"argv"`
		ExecutorID string            `json:"executor_id"`
		Headers    map[string]string `json:"headers"`
		Env        map[string]string `json:"env"`
	}
	argv := d.Argv
	if argv == nil {
		argv = []string{}
	}
	headers := d.Headers
	if headers == nil {
		headers = map[string]string{}
	}
	env := d.Env
	if env == nil {
		env = map[string]string{}
	}
	raw, err := json.Marshal(canonical{
		Method:     d.Method,
		URL:        d.URL,
		Argv:       argv,
		ExecutorID: d.ExecutorID,
		Headers:    headers,
		Env:        env,
	})
	if err != nil {
		// Every field is a string, a string slice or a map of strings, all of
		// which encoding/json always encodes.
		panic(fmt.Sprintf("mcpdefs: encode digest: %v", err))
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// ValidPattern reports whether p is a usable server set pattern: any non-empty
// string without a comma, a control character or **. It is looser than
// secrets.ValidPattern so central entry names may hold upper case. Matching
// itself uses secrets.Match.
func ValidPattern(p string) error {
	if p == "" {
		return errors.New("empty MCP server pattern")
	}
	if strings.Contains(p, "**") {
		return fmt.Errorf("invalid MCP server pattern %q: ** matches nothing names can nest under", p)
	}
	for _, r := range p {
		if r == ',' {
			return fmt.Errorf("invalid MCP server pattern %q: a comma separates patterns", p)
		}
		if unicode.Is(unicode.Cc, r) {
			return fmt.Errorf("invalid MCP server pattern %q: control characters are not allowed", p)
		}
	}
	return nil
}
