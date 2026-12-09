// SPDX-License-Identifier: Apache-2.0

package connectapi_test

import (
	"testing"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
)

func TestControlHasNoNoteMethod(t *testing.T) {
	if rafikiv1.File_rafiki_v1_control_proto.Services().ByName("Control").Methods().ByName("Note") != nil {
		t.Fatal("the legacy peer-message RPC must not be exposed")
	}
}
