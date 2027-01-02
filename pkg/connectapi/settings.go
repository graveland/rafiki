// SPDX-License-Identifier: Apache-2.0

package connectapi

import (
	"context"
	"errors"
	"log/slog"

	"connectrpc.com/connect"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// SetSettings applies an operator's partial update to a child's executor set,
// secret set, notify policy, context warning level, claude tool selection and
// fundi tool, MCP server and skill selection. It is operator
// authority only: the policy gate admits only a user credential or the
// socket's nil identity, so a child credential never reaches this handler. See
// SetSettingsRequest's comment in control.proto.
//
// Errors go through ConnectErr: the code the daemon attached at the source IS
// the classification. An error that is NOT a ControllerError is infrastructure
// text and is redacted by ConnectErr; its cause is logged here so it is not
// lost.
func (s *Server) SetSettings(
	ctx context.Context,
	req *connect.Request[rafikiv1.SetSettingsRequest],
) (*connect.Response[rafikiv1.SetSettingsResponse], error) {
	childID := req.Msg.GetChildId()
	if childID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			errors.New("child_id is required"))
	}
	var change protocol.SettingsChange
	if req.Msg.Executors != nil {
		executors := append([]string{}, req.Msg.Executors.GetItems()...)
		change.Executors = &executors
	}
	if req.Msg.Secrets != nil {
		secrets := append([]string{}, req.Msg.Secrets.GetItems()...)
		change.Secrets = &secrets
	}
	if req.Msg.Notify != nil {
		notify := *req.Msg.Notify
		change.Notify = &notify
	}
	if req.Msg.ContextWarning != nil {
		warning := *req.Msg.ContextWarning
		change.ContextWarning = &warning
	}
	if req.Msg.ProviderKeys != nil {
		keys := providerKeysFromProto(req.Msg.ProviderKeys)
		change.ProviderKeys = &keys
	}
	if req.Msg.ClaudeMcpServers != nil {
		servers := append([]string{}, req.Msg.ClaudeMcpServers.GetItems()...)
		change.ClaudeMCPServers = &servers
	}
	if req.Msg.ClaudeTools != nil {
		tools := append([]string{}, req.Msg.ClaudeTools.GetItems()...)
		change.ClaudeTools = &tools
	}
	if req.Msg.Tools != nil {
		tools := append([]string{}, req.Msg.Tools.GetItems()...)
		change.ToolSet = &tools
	}
	if req.Msg.McpServers != nil {
		servers := append([]string{}, req.Msg.McpServers.GetItems()...)
		change.MCPServerSet = &servers
	}
	if req.Msg.Skills != nil {
		skills := append([]string{}, req.Msg.Skills.GetItems()...)
		change.SkillSet = &skills
	}
	if change.Executors == nil && change.Secrets == nil && change.Notify == nil &&
		change.ContextWarning == nil && change.ProviderKeys == nil &&
		change.ClaudeMCPServers == nil && change.ClaudeTools == nil &&
		change.ToolSet == nil && change.MCPServerSet == nil && change.SkillSet == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument,
			errors.New("set at least one of executors, secrets, notify, context_warning, provider_keys, claude_mcp_servers, claude_tools, tools, mcp_servers, skills"))
	}
	// ownerGuard: a non-admin user credential acts only on children it owns;
	// foreign, unknown and unowned ids refuse identically, before any side
	// effect.
	if g := s.ownerGuard(ctx); g != nil {
		if err := g.Authorize(childID); err != nil {
			return nil, err
		}
	}
	p := s.lifecycle.Load()
	if p == nil {
		return nil, connect.NewError(connect.CodeUnavailable,
			errors.New("child lifecycle not yet wired"))
	}
	result, err := (*p).SetSettings(ctx, childID, change)
	if err != nil {
		var ce *ControllerError
		if !errors.As(err, &ce) {
			// ConnectErr redacts this below; log the cause here or lose it.
			slog.Error("connect: set_settings failed", "child_id", childID, "error", err)
		}
		return nil, ConnectErr(err)
	}
	// The response echoes only the fields the request carried, holding the
	// value now stored.
	resp := &rafikiv1.SetSettingsResponse{ChildId: childID}
	if result.Executors != nil {
		resp.Executors = &rafikiv1.StringList{Items: append([]string{}, (*result.Executors)...)}
	}
	if result.Secrets != nil {
		resp.Secrets = &rafikiv1.StringList{Items: append([]string{}, (*result.Secrets)...)}
	}
	if result.Notify != nil {
		notify := *result.Notify
		resp.Notify = &notify
	}
	if result.ContextWarning != nil {
		warning := *result.ContextWarning
		resp.ContextWarning = &warning
	}
	if result.ProviderKeys != nil {
		resp.ProviderKeys = providerKeysToProto(*result.ProviderKeys)
	}
	if result.ClaudeMCPServers != nil {
		resp.ClaudeMcpServers = &rafikiv1.StringList{Items: append([]string{}, (*result.ClaudeMCPServers)...)}
	}
	if result.ClaudeTools != nil {
		resp.ClaudeTools = &rafikiv1.StringList{Items: append([]string{}, (*result.ClaudeTools)...)}
	}
	if result.ToolSet != nil {
		resp.Tools = &rafikiv1.StringList{Items: append([]string{}, (*result.ToolSet)...)}
	}
	if result.MCPServerSet != nil {
		resp.McpServers = &rafikiv1.StringList{Items: append([]string{}, (*result.MCPServerSet)...)}
	}
	if result.SkillSet != nil {
		resp.Skills = &rafikiv1.StringList{Items: append([]string{}, (*result.SkillSet)...)}
	}
	if len(result.Warnings) > 0 {
		resp.Warnings = append([]string{}, result.Warnings...)
	}
	return connect.NewResponse(resp), nil
}
