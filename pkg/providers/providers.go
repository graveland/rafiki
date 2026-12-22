// SPDX-License-Identifier: Apache-2.0

// Package providers is the provider registry: the providers.toml config type,
// its validation, and provider/model addressing.
//
// It is deliberately free of any database dependency. cmd/rafiki (the socket
// client) must resolve a provider/model id to validate --model and to drive
// completion, and it links zero pgx packages — an invariant pinned by
// TestClientDoesNotLinkPostgres. Sender construction, which needs the Anthropic
// SDK and the model catalog, lives in pkg/llm instead.
package providers

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strings"

	"github.com/BurntSushi/toml"
)

// Kind selects the code path that constructs a sender, mutates the request and
// translates model ids. It is <protocol>[-<variant>]: the variant exists
// because OpenRouter's behaviour (headers, routing preferences, the cache
// guard, catalog translation) differs from plain Anthropic while the protocol
// does not.
type Kind string

const (
	KindAnthropic           Kind = "anthropic"
	KindAnthropicOpenRouter Kind = "anthropic-openrouter"
	// KindOpenAI is a generic OpenAI-compatible Chat Completions provider,
	// translated to/from the Anthropic shape at the sender boundary
	// (pkg/llm/openai_sender.go). base_url is required — there is no
	// canonical default, so SenderForKey rejects an empty one.
	KindOpenAI Kind = "openai"
	// KindOpenAIResponses is an OpenAI Responses API provider authenticated by
	// api_key_env (pkg/llm/responses_sender.go). base_url defaults to
	// https://api.openai.com/v1.
	KindOpenAIResponses Kind = "openai-responses"
	// KindOpenAIResponsesChatGPT is the ChatGPT-subscription dialect of the
	// Responses API at https://chatgpt.com/backend-api/codex, authenticated by
	// the owning user's stored login, never an env key.
	KindOpenAIResponsesChatGPT Kind = "openai-responses-chatgpt"
)

// CatalogModelID maps a provider-local model id to the id the OpenRouter
// catalog indexes. Responses-kind providers serve OpenAI models under bare ids
// ("gpt-6.1-sol"), while the catalog indexes them as "openai/gpt-6.1-sol";
// every other kind's ids are already catalog-shaped and pass through
// unchanged.
//
// This is the ONE implementation. pkg/fundi's context-window and per-turn
// price lookups and pkg/llm's cost rollups all go through it, because pricing
// or measuring a model by its provider-local id silently resolves to nothing:
// a cost of 0 is indistinguishable from a free model, and a missing context
// window turns proactive compaction off.
func CatalogModelID(kind Kind, modelID string) string {
	if kind != KindOpenAIResponses && kind != KindOpenAIResponsesChatGPT {
		return modelID
	}
	// A slashed id is already qualified (an operator's full catalog id, or an
	// OpenRouter id), so prefixing it again would guarantee a miss.
	if strings.Contains(modelID, "/") {
		return modelID
	}
	return "openai/" + modelID
}

// CatalogIDs returns the catalog ids a provider-local model id may be indexed
// under, in the order they should be tried: the id itself first, then whatever
// each configured provider KIND rewrites it to, then the same rewrite applied
// to a provider-QUALIFIED id with its prefix stripped. Only the Responses
// kinds rewrite anything, so a set of catalog-shaped kinds yields the id alone.
//
// It exists because a stored model id does not always name its provider: a
// conversation_turn row records the provider-local id (pkg/llm's prepareSend
// rewrites the request's model before capture), and a lookup keyed on that row
// has no provider name to consult. Offering every shape this configuration
// could have produced, id first, keeps a catalog-shaped id priced exactly as
// before while a Responses kind's bare id still finds its catalog entry.
//
// The qualified arm covers the row that DOES name its provider: the messages
// proxy records the id it resolved, so a spawn that named "oa" stores
// "oa/gpt-6.1-sol". CatalogModelID leaves a slashed id alone (a catalog-shaped
// id must not be prefixed twice), so without stripping the name that row never
// reaches "openai/gpt-6.1-sol" and the child's spend prices at 0. The stripped
// candidate is offered only when the first segment names a configured provider
// AND that provider's kind actually rewrites the remainder: stripping an id
// whose provider is catalog-shaped ("openrouter/deepseek/deepseek-chat") would
// offer a different, wrong id, and pricing an unpriced model at another
// provider's rate is worse than leaving it unpriced.
func (s *Set) CatalogIDs(modelID string) []string {
	ids := []string{modelID}
	seen := map[string]bool{modelID: true}
	add := func(id string) {
		if seen[id] {
			return
		}
		seen[id] = true
		ids = append(ids, id)
	}
	for _, name := range s.Names() {
		add(CatalogModelID(s.Providers[name].Kind, modelID))
	}
	if name, rest := SplitRaw(modelID); rest != modelID {
		if prov, ok := s.Get(name); ok {
			if id := CatalogModelID(prov.Kind, rest); id != rest {
				add(id)
			}
		}
	}
	return ids
}

// nameRE is the legal shape of a provider name. Slash-free is load-bearing:
// model addressing splits on the FIRST slash, so a name containing one would
// make the split ambiguous.
var nameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*$`)

// ViaExecutor routes a provider's HTTP traffic through an executor rather than
// dialing base_url from the daemon. Phase B implements the transport; Phase A
// parses and validates the table.
type ViaExecutor struct {
	Selector string `toml:"selector"`
	Proxy    string `toml:"proxy"`
}

// Provider is one named endpoint.
type Provider struct {
	// Name is the map key, stamped in by Parse. It is not read from the file.
	Name        string               `toml:"-"`
	Kind        Kind                 `toml:"kind"`
	BaseURL     string               `toml:"base_url"`
	APIKeyEnv   string               `toml:"api_key_env"`
	Fallback    []string             `toml:"fallback"`
	Extras      map[string]any       `toml:"extras"`
	ViaExecutor *ViaExecutor         `toml:"via_executor"`
	Models      map[string]ModelDecl `toml:"models"`
	// SessionHeader, when non-empty, is the HTTP header name a stable
	// per-conversation identifier is sent on for backend-sticky routing (see
	// llm.WithSessionID) — the header name is provider-specific (OpenRouter's
	// is "x-session-id"; Fireworks' Anthropic-compatible endpoint wants
	// "x-session-affinity"). Empty defers to Kind's own default where one
	// exists: KindAnthropicOpenRouter always sends "x-session-id" even when
	// this is empty, preserving pre-session_header behavior for any Provider
	// value that doesn't set it — including one built as a struct literal
	// rather than through Default() or providers.toml. KindAnthropic and
	// KindOpenAI have no implicit default and stay silent unless this is set.
	// "x-session-affinity"), so this is opt-in per entry, not tied to Kind.
	SessionHeader string `toml:"session_header"`
}

// ModelDecl is one providers.toml [providers.<p>.models.<key>] declaration: a
// short local key for a provider's real model id, optionally declaring what
// the catalog can't know about a model this provider isn't in — its context
// window, how much of the prompt budget context files may occupy, and which
// skills/MCP servers are even relevant for it. Split substitutes ID for the
// declaration key before a request is sent, so "vmlx/qwen" and
// "vmlx/models/Qwen3.8-27B-Abliterated-MLX-4bit" address the same model; only
// the declaration key carries the declared metadata, since that's what makes
// the short name worth using rather than typing the real id.
//
// Skills and MCPServers are *string, not string, because "key absent" (nil:
// no override, today's unrestricted default applies) must be distinguishable
// from "key present but empty" ("": none) — a plain string can't represent
// that. Both share the same tri-state convention: nil=no override, ""=none,
// "*"=explicitly all, "a,b,c"=allowlist.
type ModelDecl struct {
	ID                  string  `toml:"id"`
	ContextWindow       int     `toml:"context_window"`
	MaxCompletionTokens int     `toml:"max_completion_tokens"`
	ContextFilesTokens  int     `toml:"context_files_tokens"`
	Skills              *string `toml:"skills"`
	MCPServers          *string `toml:"mcp_servers"`
	// Only lists the OpenRouter provider slugs allowed to serve requests made
	// through this declaration, sent as the request body's "provider".only. It
	// is what lets two declarations name the SAME real id while routing it to
	// DIFFERENT providers (an A/B eval: "glm-flash@together" vs
	// "glm-flash@fireworks"), so the pin is per-declaration and travels with
	// the declaration through Set.Resolve — never looked up by id. A non-empty
	// value IS the pin for that request; the ProviderGuard's ignore list still
	// merges in. nil/empty = no declaration pin: only the guard applies. Only
	// meaningful for kind "anthropic-openrouter"; Validate refuses it on any
	// other kind.
	Only []string `toml:"only"`
}

// Keyless reports whether this provider sends no credential at all.
func (p Provider) Keyless() bool { return p.APIKeyEnv == "" }

// APIKey resolves the provider's credential from the environment. Empty for a
// keyless provider, and empty (not an error) when the named variable is unset —
// an unset key surfaces as an upstream 401, which is a clearer diagnosis than a
// startup error for a provider the process may never use.
func (p Provider) APIKey() string {
	if p.APIKeyEnv == "" {
		return ""
	}
	return os.Getenv(p.APIKeyEnv)
}

// EmbeddingsConfig is the [embeddings] table: a self-contained,
// OpenAI-shaped /embeddings endpoint. Absent = BM25-only recall.
//
// Provider, when set, names a configured provider whose user keys background
// embedding work uses. When empty the endpoint authenticates only from
// APIKeyEnv, and no user key is ever sent to it.
type EmbeddingsConfig struct {
	URL        string `toml:"url"`
	APIKeyEnv  string `toml:"api_key_env"`
	Model      string `toml:"model"`
	Dimensions int    `toml:"dimensions"`
	Provider   string `toml:"provider"`
}

// APIKey resolves the embeddings credential from the environment, mirroring
// Provider.APIKey: empty for a keyless endpoint, and empty (not an error) when
// the named variable is unset — an unset key surfaces as an upstream 401.
func (e EmbeddingsConfig) APIKey() string {
	if e.APIKeyEnv == "" {
		return ""
	}
	return os.Getenv(e.APIKeyEnv)
}

func (e EmbeddingsConfig) validate() error {
	u, err := url.Parse(e.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return errors.New("providers: [embeddings] url must be an absolute http(s) URL")
	}
	if e.Model == "" {
		return errors.New("providers: [embeddings] model is required")
	}
	if e.Dimensions < 1 || e.Dimensions > 16000 {
		return errors.New("providers: [embeddings] dimensions must be 1..16000")
	}
	return nil
}

// SummariesConfig is the [summaries] table. Model uses the same
// provider/model addressing as everything else. Absent = no summaries.
type SummariesConfig struct {
	Model            string `toml:"model"`
	MaxSegmentTokens int    `toml:"max_segment_tokens"`
}

func (s SummariesConfig) validate() error {
	if s.Model == "" {
		return errors.New("providers: [summaries] model is required")
	}
	if s.MaxSegmentTokens < 0 {
		return errors.New("providers: [summaries] max_segment_tokens must be >= 0")
	}
	return nil
}

// Set is the whole registry: the contents of providers.toml, which is by
// definition the contents of the future rafikid.toml [llm] section.
type Set struct {
	DefaultProvider string              `toml:"default_provider"`
	Providers       map[string]Provider `toml:"providers"`
	// Embeddings is the [embeddings] table; nil means BM25-only recall.
	Embeddings *EmbeddingsConfig `toml:"embeddings"`
	// Summaries is the [summaries] table; nil means no summaries.
	Summaries *SummariesConfig `toml:"summaries"`
}

// Get returns a provider by name.
func (s *Set) Get(name string) (Provider, bool) {
	p, ok := s.Providers[name]
	return p, ok
}

// Names returns every provider name, sorted, so error messages and completion
// output are stable.
func (s *Set) Names() []string {
	out := make([]string, 0, len(s.Providers))
	for name := range s.Providers {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// registryDecodeError keeps the parse category distinct without exposing the
// decoder's error, which can contain registry text even in its key path.
type registryDecodeError struct{ line int }

func (e registryDecodeError) Error() string {
	if e.line > 0 {
		return fmt.Sprintf("providers: parse: invalid TOML at line %d", e.line)
	}
	return "providers: parse: invalid TOML or field type"
}

// Parse decodes and validates providers.toml content. Diagnostics must not
// include any text from the file, including user-controlled TOML key names.
func Parse(b []byte) (*Set, error) {
	var set Set
	md, err := toml.Decode(string(b), &set)
	if err != nil {
		var pe toml.ParseError
		if errors.As(err, &pe) {
			return nil, registryDecodeError{line: pe.Position.Line}
		}
		return nil, registryDecodeError{}
	}
	// A typo'd key is silently ignored by every TOML decoder, which for a
	// routing config means a provider that quietly behaves as its zero value.
	// Only struct-level keys are errors: keys nested inside an Extras map value
	// (e.g. extras.<name>.<knob>) are correctly consumed by map[string]any but
	// still surface in Undecoded, so deeper paths are filtered out here and
	// checked by Validate instead.
	for _, k := range md.Undecoded() {
		if strings.Count(k.String(), ".") <= 2 {
			return nil, errors.New("providers: unknown key(s); check field names against the provider registry schema")
		}
	}
	for name, p := range set.Providers {
		p.Name = name
		set.Providers[name] = p
	}
	if err := set.Validate(); err != nil {
		return nil, err
	}
	return &set, nil
}

// Load reads providers.toml. A missing file is not an error — it returns the
// shipped default, so a fresh install with no config behaves as it always did.
func Load(path string) (*Set, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return Default(), nil
	}
	if err != nil {
		return nil, fmt.Errorf("providers: read %s: %w", path, err)
	}
	set, err := Parse(b)
	if err != nil {
		return nil, fmt.Errorf("providers: %s: %w", path, err)
	}
	return set, nil
}

// Default is the shipped configuration used when no providers.toml exists. The
// two names match the values already stored in conversation_turn.upstream, so
// historical rows stay meaningful.
func Default() *Set {
	return &Set{
		DefaultProvider: "anthropic",
		Providers: map[string]Provider{
			"anthropic": {
				Name:      "anthropic",
				Kind:      KindAnthropic,
				APIKeyEnv: "ANTHROPIC_API_KEY",
				Fallback:  []string{"openrouter"},
			},
			"openrouter": {
				Name:      "openrouter",
				Kind:      KindAnthropicOpenRouter,
				APIKeyEnv: "OPENROUTER_API_KEY",
			},
		},
	}
}

// Validate checks the shared registry schema, without the extra endpoint
// requirements for explicit registries. Its errors must not quote input.
func (s *Set) Validate() error {
	if len(s.Providers) == 0 {
		return errors.New("providers: no providers defined")
	}
	if s.DefaultProvider == "" {
		return errors.New("providers: default_provider is required")
	}
	for _, name := range s.Names() {
		p := s.Providers[name]
		if !nameRE.MatchString(name) {
			return errors.New("providers: invalid provider name (want [a-z0-9][a-z0-9_-]*, no slashes)")
		}
		switch p.Kind {
		case KindAnthropic, KindAnthropicOpenRouter, KindOpenAI, KindOpenAIResponses, KindOpenAIResponsesChatGPT:
		case "":
			return errors.New("providers: providers entry: kind is required")
		default:
			return errors.New("providers: providers entry: unknown kind; use a supported provider kind")
		}
		// The ChatGPT-subscription kind owns its endpoint and its credential:
		// the endpoint is fixed (chatgpt.com/backend-api/codex) and the
		// credential is the owning user's stored login, resolved per request by
		// the daemon. Each of the three fields below would silently change one
		// of those facts, so each is refused rather than ignored.
		if p.Kind == KindOpenAIResponsesChatGPT {
			if p.APIKeyEnv != "" {
				return errors.New("providers: openai-responses-chatgpt uses the owner's ChatGPT login; remove api_key_env")
			}
			if p.ViaExecutor != nil {
				return errors.New("providers: openai-responses-chatgpt does not support via_executor (the credential never leaves the daemon)")
			}
			if p.BaseURL != "" {
				return errors.New("providers: openai-responses-chatgpt has a fixed base_url; remove it")
			}
		}
		// SetExtraFields replaces the whole map, so a user-supplied "provider"
		// key would delete the cache guard's provider.ignore silently. Refusing
		// it here is the only version of this that fails loudly.
		if _, bad := p.Extras["provider"]; bad {
			return errors.New("providers: providers entry: extras.provider is reserved (it would overwrite routing preferences and the cache guard's ejections)")
		}
		for _, fb := range p.Fallback {
			if _, ok := s.Providers[fb]; !ok {
				return errors.New("providers: providers entry: fallback target is not a defined provider")
			}
		}
		if p.ViaExecutor != nil {
			if p.ViaExecutor.Proxy == "" {
				return errors.New("providers: providers entry: via_executor.proxy is required")
			}
			if p.ViaExecutor.Selector == "" {
				return errors.New("providers: providers entry: via_executor.selector is required")
			}
			if p.BaseURL == "" {
				return errors.New("providers: providers entry: via_executor requires base_url (it is the request's target URL either way)")
			}
		}
		decls := make([]string, 0, len(p.Models))
		for decl := range p.Models {
			decls = append(decls, decl)
		}
		sort.Strings(decls)
		for _, decl := range decls {
			m := p.Models[decl]
			if m.ID == "" {
				return errors.New("providers: providers entry: models declaration id is required")
			}
			// A provider pin is an OpenRouter routing instruction (the request
			// body's "provider".only); on any other kind it would be silently
			// meaningless, so refuse it rather than let a config look like it
			// constrains routing when nothing reads it.
			if len(m.Only) > 0 && p.Kind != KindAnthropicOpenRouter {
				return errors.New("providers: providers entry: models declaration only requires kind anthropic-openrouter")
			}
			for _, slug := range m.Only {
				if strings.TrimSpace(slug) == "" {
					return errors.New("providers: providers entry: models declaration only must not contain an empty provider slug")
				}
			}
		}
	}
	if _, ok := s.Providers[s.DefaultProvider]; !ok {
		return errors.New("providers: default_provider is not a defined provider")
	}
	if s.Embeddings != nil {
		if err := s.Embeddings.validate(); err != nil {
			return err
		}
		if s.Embeddings.Provider != "" {
			if _, ok := s.Providers[s.Embeddings.Provider]; !ok {
				return errors.New("providers: [embeddings] provider must name a configured provider")
			}
		}
	}
	if s.Summaries != nil {
		if err := s.Summaries.validate(); err != nil {
			return err
		}
	}
	return nil
}
