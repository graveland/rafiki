// SPDX-License-Identifier: Apache-2.0

package tools

import (
	"context"
	"slices"
)

// callEnvKey carries one call's extra environment: the values granted to the
// calling child for this call only.
type callEnvKey struct{}

// WithCallEnv attaches the extra environment ONE call runs under. It is not a
// tool's environment: the tool's pinned env (ToolOpts.Env, already filtered by
// AgentEnv) stays the base, and these values are merged over it last, per call.
//
// The merge happens after AgentEnv's filter on purpose. That filter exists to
// keep the DAEMON's own database credentials out of tool shells; a granted
// PGPASSWORD is exactly what a secret may supply, so it has to be applied where
// the filter cannot take it away again.
//
// The map is copied, so a caller that reuses its map for the next call cannot
// change the environment of a background job that started under this one.
func WithCallEnv(ctx context.Context, env map[string]string) context.Context {
	if len(env) == 0 {
		return ctx
	}
	cp := make(map[string]string, len(env))
	for name, value := range env {
		cp[name] = value
	}
	return context.WithValue(ctx, callEnvKey{}, cp)
}

// CallEnvFrom returns the extra environment WithCallEnv attached to ctx, or nil
// when the call carries none. The returned map is read-only: it belongs to the
// call, and a caller that mutates it changes what a running subprocess of that
// call sees.
func CallEnvFrom(ctx context.Context) map[string]string {
	env, _ := ctx.Value(callEnvKey{}).(map[string]string)
	return env
}

// CallEnvEntries renders CallEnvFrom as environ entries ("KEY=VALUE", the
// exec.Cmd.Env shape), sorted by name so a subprocess's environment does not
// depend on map iteration order. nil when the call carries no extra env.
func CallEnvEntries(ctx context.Context) []string {
	return envEntries(CallEnvFrom(ctx))
}

// envEntries renders a name/value map as sorted environ entries.
func envEntries(env map[string]string) []string {
	if len(env) == 0 {
		return nil
	}
	names := make([]string, 0, len(env))
	for name := range env {
		names = append(names, name)
	}
	slices.Sort(names)
	out := make([]string, 0, len(names))
	for _, name := range names {
		out = append(out, name+"="+env[name])
	}
	return out
}
