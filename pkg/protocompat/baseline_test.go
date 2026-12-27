// SPDX-License-Identifier: Apache-2.0

package protocompat

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/types/descriptorpb"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

// baselinePath is the committed descriptor set taken from the last release.
const baselinePath = "../../proto/client-baseline.binpb"

func loadBaseline(path string) (*descriptorpb.FileDescriptorSet, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var set descriptorpb.FileDescriptorSet
	if err := proto.Unmarshal(data, &set); err != nil {
		return nil, err
	}
	return &set, nil
}

// TestClientProtosMatchTheBaseline fails, never skips, on a missing baseline
// and on any client-breaking change to control.proto or event.proto. Additions
// pass; a removal or a changed number, type, cardinality, presence, oneof
// membership, map-ness or JSON name does not.
func TestClientProtosMatchTheBaseline(t *testing.T) {
	baseline, err := loadBaseline(baselinePath)
	if err != nil {
		t.Fatalf("cannot read the client proto baseline %s: %v; run `make proto-baseline`", baselinePath, err)
	}
	current := &descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{
		protodesc.ToFileDescriptorProto(rafikiv1.File_rafiki_v1_control_proto),
		protodesc.ToFileDescriptorProto(rafikiv1.File_rafiki_v1_event_proto),
	}}
	if len(baseline.GetFile()) != len(current.GetFile()) {
		t.Fatalf("baseline has %d files, current has %d; the baseline must cover exactly control.proto and event.proto",
			len(baseline.GetFile()), len(current.GetFile()))
	}
	if findings := CompareClientDescriptors(baseline, current); len(findings) > 0 {
		t.Errorf("client proto compatibility with proto/client-baseline.binpb failed:\n%s\n%s",
			strings.Join(findings, "\n"), Remedy)
	}
}

// TestLoadBaselineMissingFileFails pins that a missing baseline is an error,
// not a silent pass or skip.
func TestLoadBaselineMissingFileFails(t *testing.T) {
	if _, err := loadBaseline(filepath.Join(t.TempDir(), "missing.binpb")); err == nil {
		t.Fatal("a missing baseline must be an error")
	}
}
