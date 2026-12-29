// SPDX-License-Identifier: Apache-2.0

package presets

import (
	"google.golang.org/protobuf/types/known/timestamppb"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// ToProto converts a Record to its wire form. A nil slice becomes a nil
// *StringList; a non-nil slice (even empty, meaning "none") becomes a
// non-nil *StringList — collapsing the two would turn "all tools" into
// "no tools". A nil DeletedAt stays unset.
func ToProto(r Record) *rafikiv1.PresetRow {
	p := &rafikiv1.PresetRow{
		Version:            r.ID,
		Name:               r.Name,
		Description:        r.Description,
		Kind:               r.Kind,
		Provider:           r.Provider,
		Model:              r.Model,
		Thinking:           r.Thinking,
		Executor:           r.Executor,
		Labels:             r.Labels,
		Tools:              stringList(r.Tools),
		Skills:             stringList(r.Skills),
		McpServers:         stringList(r.MCPServers),
		ClaudeMcpServers:   stringList(r.ClaudeMCPServers),
		ClaudeTools:        stringList(r.ClaudeTools),
		Pins:               PinsToProto(r.Pins),
		Secrets:            stringList(r.Secrets),
		ContextFiles:       copyPtr(r.ContextFiles),
		SystemPrompt:       r.SystemPrompt,
		AppendSystemPrompt: r.AppendSystemPrompt,
		MaxCost:            copyPtr(r.MaxCost),
		MaxDepth:           int32Ptr(r.MaxDepth),
		MaxChildren:        int32Ptr(r.MaxChildren),
		WorkspaceTools:     stringOrEmpty(r.WorkspaceTools),
		ProviderKeys:       providerKeysToProto(r.ProviderKeys),
		WrittenByChild:     r.WrittenByChild,
		CreatedAt:          timestamppb.New(r.CreatedAt),
	}
	if r.DeletedAt != nil {
		p.DeletedAt = timestamppb.New(*r.DeletedAt)
	}
	return p
}

// FromProto is the inverse of ToProto. A nil *StringList becomes a nil slice
// (the kind's default); a non-nil one becomes a NON-NIL slice, even when its
// Items are empty ("none" survives the wire). version maps to ID. An unset
// created_at/deleted_at leaves the Record field zero/nil.
func FromProto(p *rafikiv1.PresetRow) Record {
	if p == nil {
		return Record{}
	}
	r := Record{
		ID:                 p.GetVersion(),
		Name:               p.GetName(),
		Description:        p.GetDescription(),
		Kind:               p.GetKind(),
		Provider:           p.GetProvider(),
		Model:              p.GetModel(),
		Thinking:           p.GetThinking(),
		Executor:           p.GetExecutor(),
		Labels:             p.GetLabels(),
		Tools:              items(p.GetTools()),
		Skills:             items(p.GetSkills()),
		MCPServers:         items(p.GetMcpServers()),
		ClaudeMCPServers:   items(p.GetClaudeMcpServers()),
		ClaudeTools:        items(p.GetClaudeTools()),
		Pins:               PinsFromProto(p.GetPins()),
		Secrets:            items(p.GetSecrets()),
		ContextFiles:       copyPtr(p.ContextFiles),
		SystemPrompt:       p.GetSystemPrompt(),
		AppendSystemPrompt: p.GetAppendSystemPrompt(),
		MaxCost:            copyPtr(p.MaxCost),
		MaxDepth:           intPtr(p.MaxDepth),
		MaxChildren:        intPtr(p.MaxChildren),
		WorkspaceTools:     optionalString(p.GetWorkspaceTools()),
		ProviderKeys:       providerKeysFromProto(p.GetProviderKeys()),
		WrittenByChild:     p.GetWrittenByChild(),
	}
	if t := p.GetCreatedAt(); t != nil {
		r.CreatedAt = t.AsTime()
	}
	if t := p.GetDeletedAt(); t != nil {
		v := t.AsTime()
		r.DeletedAt = &v
	}
	return r
}

// PinsToProto converts unresolved specs shared by SpawnRequest and PresetRow.
func PinsToProto(specs []protocol.PinSpec) []*rafikiv1.PinSpec {
	var out []*rafikiv1.PinSpec
	for _, spec := range specs {
		out = append(out, &rafikiv1.PinSpec{Text: spec.Text, MemoryPath: spec.MemoryPath, Why: spec.Why})
	}
	return out
}

// PinsFromProto preserves order and even empty entries, so validation can
// report the original index. No origin is carried in a PinSpec.
func PinsFromProto(specs []*rafikiv1.PinSpec) []protocol.PinSpec {
	var out []protocol.PinSpec
	for _, spec := range specs {
		out = append(out, protocol.PinSpec{Text: spec.GetText(), MemoryPath: spec.GetMemoryPath(), Why: spec.GetWhy()})
	}
	return out
}

// stringList wraps a tri-state slice for the wire: nil stays nil (absent =
// the kind's default), a non-nil slice — even empty ("none") — becomes a
// non-nil StringList.
func stringList(xs []string) *rafikiv1.StringList {
	if xs == nil {
		return nil
	}
	return &rafikiv1.StringList{Items: xs}
}

// items unwraps a wire StringList back into a tri-state slice: nil stays nil;
// a non-nil StringList becomes a NON-NIL slice even when Items is empty.
func items(l *rafikiv1.StringList) []string {
	if l == nil {
		return nil
	}
	out := make([]string, 0, len(l.Items))
	out = append(out, l.Items...)
	return out
}

// copyPtr returns a fresh pointer to *p so a Record and its wire form never
// alias, or nil when p is nil — a *bool/*float64 pointing at the zero value
// must survive as "set, zero", never collapse to unset.
func copyPtr[T any](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// stringOrEmpty renders an optional record string for the plain proto3 string
// it maps to: nil is the wire's "" (unset). The preset wire field carries no
// presence of its own, so "empty = unset" is the one meaning that survives.
func stringOrEmpty(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// optionalString is stringOrEmpty's inverse: the wire's "" becomes nil (unset)
// rather than a pointer to an empty value the preset CHECK would refuse.
func optionalString(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func int32Ptr(p *int) *int32 {
	if p == nil {
		return nil
	}
	v := int32(*p)
	return &v
}

func intPtr(p *int32) *int {
	if p == nil {
		return nil
	}
	v := int(*p)
	return &v
}

// providerKeysToProto maps the tri-state selection onto the wire: nil stays an
// absent message, a non-nil map (empty included) becomes a present message,
// so "no choice" stays distinct from an explicit empty selection.
func providerKeysToProto(keys map[string]string) *rafikiv1.ProviderKeys {
	if keys == nil {
		return nil
	}
	out := make(map[string]string, len(keys))
	for k, v := range keys {
		out[k] = v
	}
	return &rafikiv1.ProviderKeys{Keys: out}
}

// providerKeysFromProto is providerKeysToProto's inverse.
func providerKeysFromProto(m *rafikiv1.ProviderKeys) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m.GetKeys()))
	for k, v := range m.GetKeys() {
		out[k] = v
	}
	return out
}
