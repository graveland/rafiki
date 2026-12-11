// SPDX-License-Identifier: Apache-2.0

package executorpb

import (
	"log/slog"
	"slices"
)

// LogValue redacts env values: slog prints the field names only.
//
// ExecuteRequest.env carries granted secret values, so a log line that renders
// a request must not carry them. The generated String() and %v CANNOT be
// overridden on generated code, so this method is the contract: slog.Any and
// slog.Debug both go through LogValue, and rafiki must not format a request
// with %v. The gap is deliberate and narrow rather than closed by a wrapper
// type every call site has to remember to use.
//
// input_json is omitted for the same reason as the env values: a model can
// write a secret into the command it is running, so a debug log of the request
// is not the place that shows up.
func (x *ExecuteRequest) LogValue() slog.Value {
	if x == nil {
		return slog.GroupValue()
	}
	names := make([]string, 0, len(x.Env))
	for name := range x.Env {
		names = append(names, name)
	}
	slices.Sort(names)

	attrs := make([]slog.Attr, 0, 7)
	attrs = append(attrs,
		slog.String("call_id", x.CallId),
		slog.String("tool", x.Tool),
		slog.String("workspace_id", x.WorkspaceId),
		slog.String("owner", x.Owner),
		slog.Bool("background", x.Background),
		slog.Bool("auto_background", x.AutoBackground),
	)
	if len(names) > 0 {
		// The NAMES only, sorted so the line is stable across calls. A count
		// would lose which grants a call carried, which is the fact an
		// operator debugging a refusal needs.
		attrs = append(attrs, slog.Any("env", names))
	}
	return slog.GroupValue(attrs...)
}
