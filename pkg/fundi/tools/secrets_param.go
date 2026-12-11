// SPDX-License-Identifier: Apache-2.0

package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
)

// SecretsArgDescription is the schema description of the `secrets` argument.
// One constant for every spelling of bash, because the tool schemas are part
// of the prompt prefix the provider caches.
const SecretsArgDescription = "Names from secret_list. Each sets the environment " +
	"variables secret_list shows for it, for this call only."

// secretsArgName is the argument name the bash spellings own. The tool layer
// removes it before the call reaches an executor: the executor's bash has no
// such argument, and a value it did receive would be a secret NAME on the wire
// with no meaning on that side.
const secretsArgName = "secrets"

// secretsArgProperty is the `secrets` property, shared by both spellings so
// their schemas cannot drift.
func secretsArgProperty() SchemaProperty {
	return SchemaProperty{
		Name:        secretsArgName,
		Type:        "array",
		Description: SecretsArgDescription,
		Items:       &Schema{Type: "string"},
	}
}

// SecretInfo is one entry secret_list shows: the definition's name, what it is
// for, and the environment variables it sets. It carries no value.
type SecretInfo struct {
	Name        string
	Description string
	Env         []string
	// Vault marks a definition whose values come from Vault. Such a name is
	// always listed (the model is told it exists) and is marked unusable only
	// when the daemon has no Vault runtime, because there is then nothing that
	// could resolve it.
	Vault bool
}

// SecretResolver turns the names one bash call asked for into that call's
// environment. The daemon implements it: the tools layer has no store, no
// owner and no executor pool, and must not grow one.
//
// Both methods refuse rather than degrade. A name this child may not use, an
// executor that would silently drop the values, and a Vault definition on a
// daemon with no Vault runtime are all errors before the command runs, because
// a command that runs with an empty credential fails in a way the model reads
// as "the tool is broken" rather than "you may not use that secret".
type SecretResolver interface {
	// Resolve returns env for names, for the child in ctx, the header line
	// naming what was set, and the owner those values belong to. It refuses
	// before anything runs.
	//
	// owner is what makes the values verifiable at the moment they leave the
	// daemon: the executor that finally sends them must serve that same user,
	// and only the resolver knows whose namespace the names resolved in.
	Resolve(ctx context.Context, executorID string, names []string) (env map[string]string, header string, owner string, err error)
	// List returns what secret_list shows: name, description, env names.
	List(ctx context.Context) ([]SecretInfo, error)
}

// WithSecrets decorates a bash-shaped tool with the `secrets` argument: the
// schema gains the property, and Execute resolves the names into the call's
// environment and prefixes the result with the header.
//
// It exists for a bash tool that does not go through executorProxy (the MCP
// face's Bash, which translates to the executor's bash itself). A routed bash
// gets the same treatment in the proxy, from the same helpers, so the two
// spellings cannot disagree about what a secret does.
func WithSecrets(t Tool, resolver SecretResolver) Tool {
	return &secretsTool{tool: t, resolver: resolver}
}

type secretsTool struct {
	tool     Tool
	resolver SecretResolver
}

func (s *secretsTool) Name() string        { return s.tool.Name() }
func (s *secretsTool) Description() string { return s.tool.Description() }

// InputSchema is the inner tool's: every bash spelling declares the `secrets`
// property itself, from secretsArgProperty, so the decorator must not append a
// second copy.
func (s *secretsTool) InputSchema() Schema { return s.tool.InputSchema() }

func (s *secretsTool) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	ctx, input, header, err := resolveCallSecrets(ctx, s.resolver, input)
	if err != nil {
		return ToolResult{}, err
	}
	res, err := s.tool.Execute(ctx, input)
	if err != nil {
		return ToolResult{}, err
	}
	return prependCallEnvHeader(res, header), nil
}

// resolveCallSecrets strips the secrets argument from one bash call, resolves
// the names for the executor the call targets, and returns the context the
// command must run under, the input the executor may see, and the header line
// for the result.
//
// The input is stripped even when no resolver is configured, so a refused call
// never hands a secret name to an executor that would ignore it.
func resolveCallSecrets(ctx context.Context, resolver SecretResolver, input ToolInput) (context.Context, ToolInput, string, error) {
	names, stripped, err := splitSecretsArg(input)
	if err != nil {
		return ctx, input, "", fmt.Errorf("bash: invalid input: %w", err)
	}
	if len(names) == 0 {
		return ctx, ToolInput(stripped), "", nil
	}
	if resolver == nil {
		return ctx, input, "", errors.New("bash: secrets are not available to this agent: " +
			"its tools are not running through the daemon's secret resolver")
	}
	env, header, owner, err := resolver.Resolve(ctx, requestedExecutor(ctx), names)
	if err != nil {
		return ctx, input, "", err
	}
	ctx = WithCallEnvOwner(WithCallEnv(ctx, env), owner)
	return ctx, ToolInput(stripped), header, nil
}

// callEnvOwnerKey carries the user id the values in CallEnvFrom belong to.
type callEnvOwnerKey struct{}

// WithCallEnvOwner records whose secret values a call's environment holds. The
// resolver knows it and the tools layer does not, so it travels beside the
// environment and is checked at the moment of sending: the executor that
// carries the values must serve that user, whatever selection decided earlier.
//
// It is a no-op for an empty owner, which is a call that resolved no secret.
func WithCallEnvOwner(ctx context.Context, owner string) context.Context {
	if owner == "" {
		return ctx
	}
	return context.WithValue(ctx, callEnvOwnerKey{}, owner)
}

// CallEnvOwnerFrom returns the owner WithCallEnvOwner recorded, or "" when the
// call carries none.
func CallEnvOwnerFrom(ctx context.Context) string {
	owner, _ := ctx.Value(callEnvOwnerKey{}).(string)
	return owner
}

// requestedExecutor is the executor the call names, as the model wrote it: an
// id or a display name, or "" when the call named none. The resolver resolves
// it the same way the call itself will.
func requestedExecutor(ctx context.Context) string {
	if t := ExecutorTargetFrom(ctx); t != nil {
		return t.Requested
	}
	return ""
}

// prependCallEnvHeader puts the `env: ...` header in front of a result, so the
// model can see which names were set without any value being in the text. A
// result with blocks gets a leading text block; bash returns text, but the
// proxy is shared with tools that can return images.
func prependCallEnvHeader(res ToolResult, header string) ToolResult {
	if header == "" {
		return res
	}
	line := header + "\n"
	if len(res.Blocks) == 0 {
		res.Text = line + res.Text
		return res
	}
	blocks := make([]ContentBlock, 0, len(res.Blocks)+1)
	blocks = append(blocks, TextBlock{Text: line})
	blocks = append(blocks, res.Blocks...)
	res.Blocks = blocks
	return res
}

// splitSecretsArg removes the bash-owned `secrets` key from a call's input. It
// returns the names and the input the executor should see.
//
// Input that is empty, not a JSON object, or carries no `secrets` key is
// returned byte-identical, so the wrapper is invisible to every call that does
// not use the argument. A value that is present but is not an array of strings
// (null included) is REFUSED: null would otherwise read as "no secrets" and run
// a command the model asked to grant.
func splitSecretsArg(input ToolInput) (names []string, rest json.RawMessage, err error) {
	if len(input) == 0 {
		return nil, json.RawMessage(input), nil
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(input, &obj); err != nil || obj == nil {
		return nil, json.RawMessage(input), nil
	}
	raw, ok := obj[secretsArgName]
	if !ok {
		return nil, json.RawMessage(input), nil
	}
	if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return nil, nil, errors.New("secrets must be an array of names")
	}
	if err := json.Unmarshal(raw, &names); err != nil {
		return nil, nil, errors.New("secrets must be an array of names")
	}
	delete(obj, secretsArgName)
	stripped, err := json.Marshal(obj)
	if err != nil {
		return nil, nil, err
	}
	return names, stripped, nil
}
