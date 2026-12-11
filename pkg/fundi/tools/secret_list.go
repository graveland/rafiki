// SPDX-License-Identifier: Apache-2.0

package tools

import (
	"context"
	"fmt"
	"strings"
)

// secretListDescription is the tool description. It deliberately does not list
// the names: tool descriptions are part of the cached prompt prefix, and a list
// that changes when a definition is added would bust that cache for every agent
// of the owner.
const secretListDescription = "List the secrets this agent may use. One line per " +
	"secret: its name, what it is for, and the environment variables it sets for " +
	"a bash call that names it. Values are never shown. A definition marked " +
	"\"vault (not configured)\" cannot be resolved on this daemon."

func init() { DefaultBlueprint.Register(&SecretListBlueprint{}) }

// SecretListBlueprint is the secret_list tool. It declines when no resolver is
// configured, which is the case for a child with no executor: there is no call
// that could use a name, so a list would advertise an operation that can only
// fail.
type SecretListBlueprint struct{}

func (SecretListBlueprint) Name() string        { return "secret_list" }
func (SecretListBlueprint) Description() string { return secretListDescription }
func (SecretListBlueprint) InputSchema() Schema { return Schema{Type: "object"} }
func (SecretListBlueprint) Execute(context.Context, ToolInput) (ToolResult, error) {
	panic("blueprint: call Materialize first")
}

func (SecretListBlueprint) Materialize(opts ToolOpts) (Tool, error) {
	if opts.Secrets == nil {
		return nil, nil
	}
	return &secretListTool{resolver: opts.Secrets}, nil
}

type secretListTool struct {
	SecretListBlueprint
	resolver SecretResolver
}

func (t *secretListTool) Execute(ctx context.Context, _ ToolInput) (ToolResult, error) {
	infos, err := t.resolver.List(ctx)
	if err != nil {
		return ToolResult{}, fmt.Errorf("secret_list: %w", err)
	}
	return NewTextResult(renderSecretList(infos)), nil
}

// renderSecretList renders one line per secret, in the form
// "<name>: <description> [ENV1, ENV2]". A description that is empty leaves no
// gap, and a Vault definition is marked because Plan A cannot resolve it.
func renderSecretList(infos []SecretInfo) string {
	if len(infos) == 0 {
		return "no secrets are available to this agent; the operator grants them with a preset or a spawn"
	}
	var b strings.Builder
	for i, info := range infos {
		if i > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(info.Name)
		b.WriteString(": ")
		if info.Description != "" {
			b.WriteString(info.Description)
			b.WriteByte(' ')
		}
		b.WriteByte('[')
		b.WriteString(strings.Join(info.Env, ", "))
		b.WriteByte(']')
		if info.Vault {
			b.WriteString(" vault (not configured)")
		}
	}
	return b.String()
}
