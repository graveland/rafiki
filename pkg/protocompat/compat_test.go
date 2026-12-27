// SPDX-License-Identifier: Apache-2.0

package protocompat

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
)

func strField(name string, number int32, typ descriptorpb.FieldDescriptorProto_Type, label descriptorpb.FieldDescriptorProto_Label, jsonName string) *descriptorpb.FieldDescriptorProto {
	return &descriptorpb.FieldDescriptorProto{
		Name:     proto.String(name),
		Number:   proto.Int32(number),
		Type:     typ.Enum(),
		Label:    label.Enum(),
		JsonName: proto.String(jsonName),
	}
}

func baseFileSet() *descriptorpb.FileDescriptorSet {
	opt := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL
	rep := descriptorpb.FieldDescriptorProto_LABEL_REPEATED
	a := strField("a", 1, descriptorpb.FieldDescriptorProto_TYPE_STRING, opt, "a")
	b := strField("b", 2, descriptorpb.FieldDescriptorProto_TYPE_INT64, rep, "b")
	c := strField("c", 3, descriptorpb.FieldDescriptorProto_TYPE_STRING, opt, "c")
	c.Proto3Optional = proto.Bool(true)
	c.OneofIndex = proto.Int32(1)
	d := strField("d", 4, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, opt, "d")
	d.TypeName = proto.String(".rafiki.v1.Sub")
	e := strField("e", 5, descriptorpb.FieldDescriptorProto_TYPE_ENUM, opt, "e")
	e.TypeName = proto.String(".rafiki.v1.E")
	f := strField("f", 6, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, rep, "f")
	f.TypeName = proto.String(".rafiki.v1.M.FEntry")
	g := strField("g", 7, descriptorpb.FieldDescriptorProto_TYPE_STRING, opt, "g")
	g.OneofIndex = proto.Int32(0)

	mapEntry := &descriptorpb.DescriptorProto{
		Name:    proto.String("FEntry"),
		Options: &descriptorpb.MessageOptions{MapEntry: proto.Bool(true)},
		Field: []*descriptorpb.FieldDescriptorProto{
			strField("key", 1, descriptorpb.FieldDescriptorProto_TYPE_STRING, opt, "key"),
			strField("value", 2, descriptorpb.FieldDescriptorProto_TYPE_STRING, opt, "value"),
		},
	}
	m := &descriptorpb.DescriptorProto{
		Name: proto.String("M"),
		Field: []*descriptorpb.FieldDescriptorProto{
			a, b, c, d, e, f, g,
		},
		NestedType: []*descriptorpb.DescriptorProto{mapEntry},
		OneofDecl: []*descriptorpb.OneofDescriptorProto{
			{Name: proto.String("choice")},
			{Name: proto.String("_c")},
		},
	}
	sub := &descriptorpb.DescriptorProto{
		Name:  proto.String("Sub"),
		Field: []*descriptorpb.FieldDescriptorProto{strField("x", 1, descriptorpb.FieldDescriptorProto_TYPE_STRING, opt, "x")},
	}
	other := &descriptorpb.DescriptorProto{
		Name:  proto.String("Other"),
		Field: []*descriptorpb.FieldDescriptorProto{strField("y", 1, descriptorpb.FieldDescriptorProto_TYPE_STRING, opt, "y")},
	}
	enumE := &descriptorpb.EnumDescriptorProto{
		Name: proto.String("E"),
		Value: []*descriptorpb.EnumValueDescriptorProto{
			{Name: proto.String("E_UNSPECIFIED"), Number: proto.Int32(0)},
			{Name: proto.String("V1"), Number: proto.Int32(1)},
			{Name: proto.String("V2"), Number: proto.Int32(2)},
		},
	}
	enumE2 := &descriptorpb.EnumDescriptorProto{
		Name:  proto.String("E2"),
		Value: []*descriptorpb.EnumValueDescriptorProto{{Name: proto.String("E2_UNSPECIFIED"), Number: proto.Int32(0)}},
	}
	svc := &descriptorpb.ServiceDescriptorProto{
		Name: proto.String("S"),
		Method: []*descriptorpb.MethodDescriptorProto{
			{Name: proto.String("A"), InputType: proto.String(".rafiki.v1.M"), OutputType: proto.String(".rafiki.v1.M")},
			{Name: proto.String("B"), InputType: proto.String(".rafiki.v1.M"), OutputType: proto.String(".rafiki.v1.Sub")},
		},
	}
	return &descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{{
		Name:        proto.String("rafiki/v1/test.proto"),
		Package:     proto.String("rafiki.v1"),
		Syntax:      proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{m, sub, other},
		EnumType:    []*descriptorpb.EnumDescriptorProto{enumE, enumE2},
		Service:     []*descriptorpb.ServiceDescriptorProto{svc},
	}}}
}

func cloneSet(t *testing.T, set *descriptorpb.FileDescriptorSet) *descriptorpb.FileDescriptorSet {
	t.Helper()
	return proto.Clone(set).(*descriptorpb.FileDescriptorSet)
}

func findMessage(f *descriptorpb.FileDescriptorProto, name string) *descriptorpb.DescriptorProto {
	for _, m := range f.GetMessageType() {
		if m.GetName() == name {
			return m
		}
	}
	return nil
}

func findField(m *descriptorpb.DescriptorProto, name string) *descriptorpb.FieldDescriptorProto {
	for _, f := range m.GetField() {
		if f.GetName() == name {
			return f
		}
	}
	return nil
}

func findEnum(f *descriptorpb.FileDescriptorProto, name string) *descriptorpb.EnumDescriptorProto {
	for _, e := range f.GetEnumType() {
		if e.GetName() == name {
			return e
		}
	}
	return nil
}

func TestCompareClientDescriptors(t *testing.T) {
	baseline := baseFileSet()
	file := func(set *descriptorpb.FileDescriptorSet) *descriptorpb.FileDescriptorProto {
		return set.GetFile()[0]
	}
	mutate := func(fn func(f *descriptorpb.FileDescriptorProto)) *descriptorpb.FileDescriptorSet {
		cur := cloneSet(t, baseline)
		fn(file(cur))
		return cur
	}

	cases := []struct {
		name string
		cur  *descriptorpb.FileDescriptorSet
		want string
	}{
		{"removed service", mutate(func(f *descriptorpb.FileDescriptorProto) { f.Service = nil }), "service rafiki.v1.S removed"},
		{"removed RPC", mutate(func(f *descriptorpb.FileDescriptorProto) {
			f.Service[0].Method = f.Service[0].Method[1:]
		}), "RPC A removed"},
		{"RPC request type changed", mutate(func(f *descriptorpb.FileDescriptorProto) {
			f.Service[0].Method[0].InputType = proto.String(".rafiki.v1.Sub")
		}), "request type changed"},
		{"RPC response type changed", mutate(func(f *descriptorpb.FileDescriptorProto) {
			f.Service[0].Method[0].OutputType = proto.String(".rafiki.v1.Sub")
		}), "response type changed"},
		{"RPC client streaming changed", mutate(func(f *descriptorpb.FileDescriptorProto) {
			f.Service[0].Method[0].ClientStreaming = proto.Bool(true)
		}), "client streaming changed"},
		{"RPC server streaming changed", mutate(func(f *descriptorpb.FileDescriptorProto) {
			f.Service[0].Method[0].ServerStreaming = proto.Bool(true)
		}), "server streaming changed"},
		{"removed message", mutate(func(f *descriptorpb.FileDescriptorProto) {
			f.MessageType = []*descriptorpb.DescriptorProto{findMessage(f, "M"), findMessage(f, "Other")}
		}), "message rafiki.v1.Sub removed"},
		{"removed field", mutate(func(f *descriptorpb.FileDescriptorProto) {
			m := findMessage(f, "M")
			m.Field = []*descriptorpb.FieldDescriptorProto{findField(m, "b")}
		}), "field a removed"},
		{"field number changed", mutate(func(f *descriptorpb.FileDescriptorProto) {
			findField(findMessage(f, "M"), "a").Number = proto.Int32(99)
		}), "number changed from 1 to 99"},
		{"field type changed", mutate(func(f *descriptorpb.FileDescriptorProto) {
			findField(findMessage(f, "M"), "a").Type = descriptorpb.FieldDescriptorProto_TYPE_INT64.Enum()
		}), "type changed from TYPE_STRING to TYPE_INT64"},
		{"field message type changed", mutate(func(f *descriptorpb.FileDescriptorProto) {
			findField(findMessage(f, "M"), "d").TypeName = proto.String(".rafiki.v1.Other")
		}), "message or enum type changed"},
		{"field enum type changed", mutate(func(f *descriptorpb.FileDescriptorProto) {
			findField(findMessage(f, "M"), "e").TypeName = proto.String(".rafiki.v1.E2")
		}), "message or enum type changed"},
		{"field cardinality changed", mutate(func(f *descriptorpb.FileDescriptorProto) {
			findField(findMessage(f, "M"), "b").Label = descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum()
		}), "cardinality changed"},
		{"field presence changed", mutate(func(f *descriptorpb.FileDescriptorProto) {
			findField(findMessage(f, "M"), "c").Proto3Optional = proto.Bool(false)
		}), "presence changed"},
		{"field oneof membership changed", mutate(func(f *descriptorpb.FileDescriptorProto) {
			findField(findMessage(f, "M"), "g").OneofIndex = proto.Int32(-1)
		}), `oneof membership changed from "choice" to ""`},
		{"field map-ness changed", mutate(func(f *descriptorpb.FileDescriptorProto) {
			findMessage(f, "M").NestedType[0].Options.MapEntry = proto.Bool(false)
		}), "map-ness changed"},
		{"field JSON name changed", mutate(func(f *descriptorpb.FileDescriptorProto) {
			findField(findMessage(f, "M"), "a").JsonName = proto.String("renamed")
		}), "JSON name changed"},
		{"removed enum", mutate(func(f *descriptorpb.FileDescriptorProto) {
			f.EnumType = []*descriptorpb.EnumDescriptorProto{findEnum(f, "E2")}
		}), "enum rafiki.v1.E removed"},
		{"removed enum value", mutate(func(f *descriptorpb.FileDescriptorProto) {
			e := findEnum(f, "E")
			e.Value = e.Value[:2]
		}), "value V2 removed"},
		{"enum value number changed", mutate(func(f *descriptorpb.FileDescriptorProto) {
			findEnum(f, "E").Value[1].Number = proto.Int32(10)
		}), "value V1 number changed from 1 to 10"},
		{"enum value renamed", mutate(func(f *descriptorpb.FileDescriptorProto) {
			findEnum(f, "E").Value[2].Name = proto.String("V2_RENAMED")
		}), "value V2 removed"},
		{"file removed", &descriptorpb.FileDescriptorSet{}, "file rafiki/v1/test.proto removed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			findings := CompareClientDescriptors(baseline, tc.cur)
			if len(findings) == 0 {
				t.Fatalf("no finding; want one containing %q", tc.want)
			}
			found := false
			for _, f := range findings {
				if strings.Contains(f, tc.want) {
					found = true
				}
			}
			if !found {
				t.Fatalf("findings %q do not contain %q", findings, tc.want)
			}
		})
	}

	addition := func(name string, fn func(f *descriptorpb.FileDescriptorProto)) {
		t.Run(name, func(t *testing.T) {
			cur := mutate(fn)
			if findings := CompareClientDescriptors(baseline, cur); len(findings) != 0 {
				t.Fatalf("an addition must pass, got %q", findings)
			}
		})
	}
	addition("new field", func(f *descriptorpb.FileDescriptorProto) {
		m := findMessage(f, "M")
		m.Field = append(m.Field, strField("h", 8, descriptorpb.FieldDescriptorProto_TYPE_STRING, descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, "h"))
	})
	addition("new message", func(f *descriptorpb.FileDescriptorProto) {
		f.MessageType = append(f.MessageType, &descriptorpb.DescriptorProto{Name: proto.String("NewMessage")})
	})
	addition("new enum", func(f *descriptorpb.FileDescriptorProto) {
		f.EnumType = append(f.EnumType, &descriptorpb.EnumDescriptorProto{
			Name:  proto.String("NewEnum"),
			Value: []*descriptorpb.EnumValueDescriptorProto{{Name: proto.String("NEW_ENUM_UNSPECIFIED"), Number: proto.Int32(0)}},
		})
	})
	addition("new enum value", func(f *descriptorpb.FileDescriptorProto) {
		e := findEnum(f, "E")
		e.Value = append(e.Value, &descriptorpb.EnumValueDescriptorProto{Name: proto.String("V3"), Number: proto.Int32(3)})
	})
	addition("new RPC", func(f *descriptorpb.FileDescriptorProto) {
		f.Service[0].Method = append(f.Service[0].Method, &descriptorpb.MethodDescriptorProto{
			Name: proto.String("C"), InputType: proto.String(".rafiki.v1.M"), OutputType: proto.String(".rafiki.v1.M"),
		})
	})
	addition("new service", func(f *descriptorpb.FileDescriptorProto) {
		f.Service = append(f.Service, &descriptorpb.ServiceDescriptorProto{Name: proto.String("S2")})
	})
	addition("newly deprecated field", func(f *descriptorpb.FileDescriptorProto) {
		findField(findMessage(f, "M"), "a").Options = &descriptorpb.FieldOptions{Deprecated: proto.Bool(true)}
	})

	t.Run("identical passes", func(t *testing.T) {
		if findings := CompareClientDescriptors(baseline, cloneSet(t, baseline)); len(findings) != 0 {
			t.Fatalf("identical descriptors must pass, got %q", findings)
		}
	})
}
