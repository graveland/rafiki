// SPDX-License-Identifier: Apache-2.0

// Package protocompat compares the client-facing protobuf descriptors against
// the committed baseline taken from the last release. It fails on a change a
// client at MinClientLevel could notice; additions pass.
package protocompat

import (
	"fmt"
	"sort"
	"strings"

	"google.golang.org/protobuf/types/descriptorpb"
)

// Remedy is what a failed comparison tells the author to do.
const Remedy = "add a new field or RPC instead, or raise protocol.MinClientLevel and refresh proto/client-baseline.binpb with `make proto-baseline`"

// CompareClientDescriptors returns one finding per client-breaking difference
// between baseline and current. Additions (new services, RPCs, messages,
// fields, enums and enum values) pass, and so does a field newly marked
// deprecated. A file present only in current passes; a file present only in
// baseline is reported as removed.
func CompareClientDescriptors(baseline, current *descriptorpb.FileDescriptorSet) []string {
	var findings []string
	cur := make(map[string]*descriptorpb.FileDescriptorProto, len(current.GetFile()))
	for _, f := range current.GetFile() {
		cur[f.GetName()] = f
	}
	baseFiles := append([]*descriptorpb.FileDescriptorProto(nil), baseline.GetFile()...)
	sort.Slice(baseFiles, func(i, j int) bool { return baseFiles[i].GetName() < baseFiles[j].GetName() })
	for _, bf := range baseFiles {
		cf, ok := cur[bf.GetName()]
		if !ok {
			findings = append(findings, fmt.Sprintf("file %s removed", bf.GetName()))
			continue
		}
		findings = append(findings, compareFile(bf, cf)...)
	}
	return findings
}

func compareFile(base, cur *descriptorpb.FileDescriptorProto) []string {
	var findings []string
	file := base.GetName()
	baseMsgs := messageIndex(base)
	curMsgs := messageIndex(cur)
	baseEnums := enumIndex(base)
	curEnums := enumIndex(cur)

	// Services and their RPCs.
	curServices := serviceIndex(cur)
	for _, name := range sortedKeys(serviceIndex(base)) {
		bs := serviceIndex(base)[name]
		cs, ok := curServices[name]
		if !ok {
			findings = append(findings, fmt.Sprintf("%s: service %s removed", file, name))
			continue
		}
		curMethods := methodIndex(cs)
		for _, mname := range sortedKeys(methodIndex(bs)) {
			bm := methodIndex(bs)[mname]
			cm, ok := curMethods[mname]
			if !ok {
				findings = append(findings, fmt.Sprintf("%s: service %s: RPC %s removed", file, name, mname))
				continue
			}
			findings = append(findings, compareMethod(file, name, mname, bm, cm)...)
		}
	}

	// Messages and their fields, including nested messages.
	for _, name := range sortedKeys(baseMsgs) {
		bm := baseMsgs[name]
		cm, ok := curMsgs[name]
		if !ok {
			findings = append(findings, fmt.Sprintf("%s: message %s removed", file, name))
			continue
		}
		curFields := fieldIndex(cm)
		for _, fname := range sortedKeys(fieldIndex(bm)) {
			bf := fieldIndex(bm)[fname]
			cf, ok := curFields[fname]
			if !ok {
				findings = append(findings, fmt.Sprintf("%s: message %s: field %s removed", file, name, fname))
				continue
			}
			findings = append(findings, compareField(file, name, bm, cm, bf, cf, baseMsgs, curMsgs)...)
		}
	}

	// Enums and their values, including nested enums.
	for _, name := range sortedKeys(baseEnums) {
		be := baseEnums[name]
		ce, ok := curEnums[name]
		if !ok {
			findings = append(findings, fmt.Sprintf("%s: enum %s removed", file, name))
			continue
		}
		curValues := enumValueIndex(ce)
		for _, vname := range sortedKeys(enumValueIndex(be)) {
			bv := enumValueIndex(be)[vname]
			cv, ok := curValues[vname]
			if !ok {
				findings = append(findings, fmt.Sprintf("%s: enum %s: value %s removed", file, name, vname))
				continue
			}
			if bv.GetNumber() != cv.GetNumber() {
				findings = append(findings, fmt.Sprintf("%s: enum %s: value %s number changed from %d to %d",
					file, name, vname, bv.GetNumber(), cv.GetNumber()))
			}
		}
	}

	return findings
}

func compareMethod(file, service, method string, base, cur *descriptorpb.MethodDescriptorProto) []string {
	var findings []string
	prefix := fmt.Sprintf("%s: service %s: RPC %s", file, service, method)
	if base.GetInputType() != cur.GetInputType() {
		findings = append(findings, fmt.Sprintf("%s request type changed from %s to %s",
			prefix, base.GetInputType(), cur.GetInputType()))
	}
	if base.GetOutputType() != cur.GetOutputType() {
		findings = append(findings, fmt.Sprintf("%s response type changed from %s to %s",
			prefix, base.GetOutputType(), cur.GetOutputType()))
	}
	if base.GetClientStreaming() != cur.GetClientStreaming() {
		findings = append(findings, fmt.Sprintf("%s client streaming changed from %t to %t",
			prefix, base.GetClientStreaming(), cur.GetClientStreaming()))
	}
	if base.GetServerStreaming() != cur.GetServerStreaming() {
		findings = append(findings, fmt.Sprintf("%s server streaming changed from %t to %t",
			prefix, base.GetServerStreaming(), cur.GetServerStreaming()))
	}
	return findings
}

func compareField(
	file, message string,
	baseMsg, curMsg *descriptorpb.DescriptorProto,
	base, cur *descriptorpb.FieldDescriptorProto,
	baseMsgs, curMsgs map[string]*descriptorpb.DescriptorProto,
) []string {
	var findings []string
	prefix := fmt.Sprintf("%s: message %s: field %s", file, message, base.GetName())
	if base.GetNumber() != cur.GetNumber() {
		findings = append(findings, fmt.Sprintf("%s number changed from %d to %d",
			prefix, base.GetNumber(), cur.GetNumber()))
	}
	if base.GetType() != cur.GetType() {
		findings = append(findings, fmt.Sprintf("%s type changed from %s to %s",
			prefix, base.GetType().String(), cur.GetType().String()))
	}
	if base.GetTypeName() != cur.GetTypeName() {
		findings = append(findings, fmt.Sprintf("%s message or enum type changed from %s to %s",
			prefix, base.GetTypeName(), cur.GetTypeName()))
	}
	if base.GetLabel() != cur.GetLabel() {
		findings = append(findings, fmt.Sprintf("%s cardinality changed from %s to %s",
			prefix, base.GetLabel().String(), cur.GetLabel().String()))
	}
	if base.GetProto3Optional() != cur.GetProto3Optional() {
		findings = append(findings, fmt.Sprintf("%s presence changed from optional=%t to optional=%t",
			prefix, base.GetProto3Optional(), cur.GetProto3Optional()))
	}
	if bo, co := oneofName(baseMsg, base), oneofName(curMsg, cur); bo != co {
		findings = append(findings, fmt.Sprintf("%s oneof membership changed from %q to %q", prefix, bo, co))
	}
	if bm, cm := isMapField(base, baseMsgs), isMapField(cur, curMsgs); bm != cm {
		findings = append(findings, fmt.Sprintf("%s map-ness changed from map=%t to map=%t", prefix, bm, cm))
	}
	if base.GetJsonName() != cur.GetJsonName() {
		findings = append(findings, fmt.Sprintf("%s JSON name changed from %q to %q",
			prefix, base.GetJsonName(), cur.GetJsonName()))
	}
	return findings
}

// oneofName is the field's real oneof membership, or "" when it is in no
// oneof. A proto3 optional field's synthetic oneof does not count: presence is
// compared separately.
func oneofName(msg *descriptorpb.DescriptorProto, f *descriptorpb.FieldDescriptorProto) string {
	idx := f.GetOneofIndex()
	if idx < 0 || f.GetProto3Optional() || int(idx) >= len(msg.GetOneofDecl()) {
		return ""
	}
	return msg.GetOneofDecl()[idx].GetName()
}

// isMapField reports whether f is a proto map field: a repeated message field
// whose referenced message is a map entry.
func isMapField(f *descriptorpb.FieldDescriptorProto, msgs map[string]*descriptorpb.DescriptorProto) bool {
	if f.GetType() != descriptorpb.FieldDescriptorProto_TYPE_MESSAGE ||
		f.GetLabel() != descriptorpb.FieldDescriptorProto_LABEL_REPEATED {
		return false
	}
	m, ok := msgs[strings.TrimPrefix(f.GetTypeName(), ".")]
	return ok && m.GetOptions().GetMapEntry()
}

func messageIndex(f *descriptorpb.FileDescriptorProto) map[string]*descriptorpb.DescriptorProto {
	out := map[string]*descriptorpb.DescriptorProto{}
	indexMessages(qualifiedPrefix(f), f.GetMessageType(), out)
	return out
}

func indexMessages(prefix string, msgs []*descriptorpb.DescriptorProto, out map[string]*descriptorpb.DescriptorProto) {
	for _, m := range msgs {
		name := joinName(prefix, m.GetName())
		out[name] = m
		indexMessages(name, m.GetNestedType(), out)
	}
}

func enumIndex(f *descriptorpb.FileDescriptorProto) map[string]*descriptorpb.EnumDescriptorProto {
	out := map[string]*descriptorpb.EnumDescriptorProto{}
	indexEnums(qualifiedPrefix(f), f.GetEnumType(), out)
	var walk func(prefix string, msgs []*descriptorpb.DescriptorProto)
	walk = func(prefix string, msgs []*descriptorpb.DescriptorProto) {
		for _, m := range msgs {
			name := joinName(prefix, m.GetName())
			indexEnums(name, m.GetEnumType(), out)
			walk(name, m.GetNestedType())
		}
	}
	walk(qualifiedPrefix(f), f.GetMessageType())
	return out
}

func indexEnums(prefix string, enums []*descriptorpb.EnumDescriptorProto, out map[string]*descriptorpb.EnumDescriptorProto) {
	for _, e := range enums {
		out[joinName(prefix, e.GetName())] = e
	}
}

func serviceIndex(f *descriptorpb.FileDescriptorProto) map[string]*descriptorpb.ServiceDescriptorProto {
	out := map[string]*descriptorpb.ServiceDescriptorProto{}
	for _, s := range f.GetService() {
		out[joinName(qualifiedPrefix(f), s.GetName())] = s
	}
	return out
}

func methodIndex(s *descriptorpb.ServiceDescriptorProto) map[string]*descriptorpb.MethodDescriptorProto {
	out := map[string]*descriptorpb.MethodDescriptorProto{}
	for _, m := range s.GetMethod() {
		out[m.GetName()] = m
	}
	return out
}

func fieldIndex(m *descriptorpb.DescriptorProto) map[string]*descriptorpb.FieldDescriptorProto {
	out := map[string]*descriptorpb.FieldDescriptorProto{}
	for _, f := range m.GetField() {
		out[f.GetName()] = f
	}
	return out
}

func enumValueIndex(e *descriptorpb.EnumDescriptorProto) map[string]*descriptorpb.EnumValueDescriptorProto {
	out := map[string]*descriptorpb.EnumValueDescriptorProto{}
	for _, v := range e.GetValue() {
		out[v.GetName()] = v
	}
	return out
}

func qualifiedPrefix(f *descriptorpb.FileDescriptorProto) string {
	return f.GetPackage()
}

func joinName(prefix, name string) string {
	if prefix == "" {
		return name
	}
	return prefix + "." + name
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
