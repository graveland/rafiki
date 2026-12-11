// SPDX-License-Identifier: Apache-2.0

package tools

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/toolmeta"
)

// secretProbeExecutor is an ExecutorClient that records the tool and input it was
// called with and the environment the call carried, so a test can assert what
// actually crossed the boundary.
type secretProbeExecutor struct {
	tool     string
	input    string
	env      map[string]string
	envOwner string
	calls    int
	result   string
	err      error
}

func (r *secretProbeExecutor) Execute(ctx context.Context, tool string, input json.RawMessage) (toolmeta.Result, error) {
	r.calls++
	r.tool = tool
	r.input = string(input)
	r.env = CallEnvFrom(ctx)
	r.envOwner = CallEnvOwnerFrom(ctx)
	if r.err != nil {
		return toolmeta.Result{}, r.err
	}
	return toolmeta.Result{Text: r.result}, nil
}

func (r *secretProbeExecutor) StartJob(context.Context, string) (string, error) { return "", nil }
func (r *secretProbeExecutor) JobOutput(context.Context, string, int64) (JobSnapshot, error) {
	return JobSnapshot{}, nil
}
func (r *secretProbeExecutor) KillJob(context.Context, string) error { return nil }
func (r *secretProbeExecutor) Ping(context.Context) error            { return nil }

// fakeSecretResolver answers with fixed values and records what it was asked.
type fakeSecretResolver struct {
	env      map[string]string
	header   string
	owner    string
	err      error
	names    []string
	executor string
	infos    []SecretInfo
	listErr  error
	calls    int
}

func (f *fakeSecretResolver) Resolve(_ context.Context, executorID string, names []string) (map[string]string, string, string, error) {
	f.calls++
	f.executor = executorID
	f.names = names
	if f.err != nil {
		return nil, "", "", f.err
	}
	return f.env, f.header, f.owner, nil
}

func (f *fakeSecretResolver) List(context.Context) ([]SecretInfo, error) {
	return f.infos, f.listErr
}

// proxiedBash builds the bash tool the registry serves for these opts: the
// materialized tool behind BindToExecutor's executor wrapper and proxy.
func proxiedBash(t *testing.T, opts ToolOpts) Tool {
	t.Helper()
	inner := materializeOne(t, opts, "bash")
	bound, keep := BindToExecutor(inner, opts)
	if !keep {
		t.Fatal("bash was not served for these opts")
	}
	return bound
}

// TestSecretsParamStripsTheArgumentAndSetsTheEnv pins the boundary rule: the
// executor never sees the secrets argument, and the values reach it as the
// call's environment.
func TestSecretsParamStripsTheArgumentAndSetsTheEnv(t *testing.T) {
	c := assert.NewAborting(t)
	exec := &secretProbeExecutor{result: "ok"}
	resolver := &fakeSecretResolver{
		env:    map[string]string{"GH_TOKEN": "ghp_secret_value"},
		header: "env: GH_TOKEN (github)",
		owner:  "u-owner",
	}
	opts := ToolOpts{Cwd: t.TempDir(), Executor: exec, Secrets: resolver}
	bash := proxiedBash(t, opts)

	res, err := bash.Execute(context.Background(), ToolInput(`{"command":"echo $GH_TOKEN","secrets":["github"]}`))
	c.NoError(err)

	c.Eq("bash", exec.tool, "the call reaches the executor's bash")
	c.NotStrContains(exec.input, "secrets", "the executor must never receive the secrets argument")
	c.StrContains(exec.input, `"command":"echo $GH_TOKEN"`, "the rest of the input is forwarded")
	c.EqDiff(map[string]string{"GH_TOKEN": "ghp_secret_value"}, exec.env, "the values ride the call's environment")
	c.Eq("u-owner", exec.envOwner, "the owner the resolver reported travels with the values, so the sender can verify them")
	c.EqDiff([]string{"github"}, resolver.names, "the resolver is asked for the names the call named")
	c.Eq("env: GH_TOKEN (github)\nok", res.Text, "the result starts with the header and a newline")
}

// TestSecretsParamResolverComesFromTheOpts pins the fundi path: the daemon
// installs the resolver on RuntimeOptions, which becomes ToolOpts.Secrets, and
// the proxy uses it for the bash it wraps.
func TestSecretsParamResolverComesFromTheOpts(t *testing.T) {
	c := assert.NewAborting(t)
	resolver := &fakeSecretResolver{env: map[string]string{"TOKEN": "value_12345678"}}
	exec := &secretProbeExecutor{result: "ok"}
	opts := ToolOpts{Cwd: t.TempDir(), Executor: exec, Secrets: resolver}
	bash := proxiedBash(t, opts)

	_, err := bash.Execute(context.Background(), ToolInput(`{"command":"true","secrets":["github"]}`))
	c.NoError(err)
	c.Eq(1, resolver.calls, "ToolOpts.Secrets is what the proxy resolves with")
	c.EqDiff(map[string]string{"TOKEN": "value_12345678"}, exec.env)
}

// TestSecretsParamRefusedWithoutAResolver pins the fail-closed rule: a call
// that names secrets on a surface with no resolver runs nothing at all.
func TestSecretsParamRefusedWithoutAResolver(t *testing.T) {
	c := assert.NewAborting(t)
	exec := &secretProbeExecutor{result: "ok"}
	opts := ToolOpts{Cwd: t.TempDir(), Executor: exec}
	bash := proxiedBash(t, opts)

	_, err := bash.Execute(context.Background(), ToolInput(`{"command":"true","secrets":["github"]}`))
	c.Error(err, "a call naming secrets with no resolver must fail")
	c.StrContains(err.Error(), "secrets are not available", "the refusal says the surface cannot resolve")
	c.Eq(0, exec.calls, "nothing may run when the secrets cannot be resolved")
}

// TestSecretsParamPassesThroughWithoutSecrets pins that the wrapper is
// invisible to an ordinary call: byte-identical input, no environment, no
// header.
func TestSecretsParamPassesThroughWithoutSecrets(t *testing.T) {
	c := assert.NewAborting(t)
	exec := &secretProbeExecutor{result: "out"}
	resolver := &fakeSecretResolver{}
	opts := ToolOpts{Cwd: t.TempDir(), Executor: exec, Secrets: resolver}
	bash := proxiedBash(t, opts)

	in := `{"command":"ls"}`
	res, err := bash.Execute(context.Background(), ToolInput(in))
	c.NoError(err)
	c.Eq(in, exec.input, "input without the argument is forwarded byte-identically")
	c.Empty(exec.env, "no environment is attached")
	c.Eq("out", res.Text, "no header is prepended")
	c.Eq(0, resolver.calls, "nothing is resolved")
}

// TestSecretsParamRefusesANonArray pins that a malformed argument is refused
// rather than read as "no secrets": null would otherwise run an ungranted
// command.
func TestSecretsParamRefusesANonArray(t *testing.T) {
	c := assert.NewAborting(t)
	exec := &secretProbeExecutor{result: "ok"}
	opts := ToolOpts{Cwd: t.TempDir(), Executor: exec, Secrets: &fakeSecretResolver{}}
	bash := proxiedBash(t, opts)

	for _, in := range []string{
		`{"command":"true","secrets":null}`,
		`{"command":"true","secrets":"github"}`,
		`{"command":"true","secrets":[1]}`,
	} {
		_, err := bash.Execute(context.Background(), ToolInput(in))
		c.Error(err, "input %s must be refused", in)
		c.StrContains(err.Error(), "array of names", "input %s: the refusal says the shape", in)
	}
	c.Eq(0, exec.calls, "nothing runs")
}

// TestSecretsParamResolveFailureRunsNothing pins that a refusal from the
// resolver stops the call before the executor sees it.
func TestSecretsParamResolveFailureRunsNothing(t *testing.T) {
	c := assert.NewAborting(t)
	exec := &secretProbeExecutor{result: "ok"}
	resolver := &fakeSecretResolver{err: errors.New(`unknown secret "nope"; available: github`)}
	opts := ToolOpts{Cwd: t.TempDir(), Executor: exec, Secrets: resolver}
	bash := proxiedBash(t, opts)

	_, err := bash.Execute(context.Background(), ToolInput(`{"command":"true","secrets":["nope"]}`))
	c.Error(err)
	c.StrContains(err.Error(), "unknown secret", "the resolver's refusal is what the model sees")
	c.Eq(0, exec.calls, "nothing runs")
}

// TestSecretsParamRequestedExecutorReachesTheResolver pins that the resolver
// sees the executor the call named, so it can check that machine's owner and
// capability before the values travel.
func TestSecretsParamRequestedExecutorReachesTheResolver(t *testing.T) {
	c := assert.NewAborting(t)
	resolver := &fakeSecretResolver{env: map[string]string{"TOKEN": "value_12345678"}}
	exec := &secretProbeExecutor{result: "ok"}
	opts := ToolOpts{Cwd: t.TempDir(), Executor: exec, Secrets: resolver}
	bash := proxiedBash(t, opts)

	_, err := bash.Execute(context.Background(), ToolInput(`{"command":"true","executor":"laptop","secrets":["github"]}`))
	c.NoError(err)
	c.Eq("laptop", resolver.executor, "the resolver resolves for the executor the call named")
	c.NotStrContains(exec.input, "executor", "the executor argument is stripped too")
}

// TestSecretsParamSchemasDeclareSecrets pins the argument on both spellings:
// the model has to be told it exists, and one description keeps the cached
// prompt prefix identical between them.
func TestSecretsParamSchemasDeclareSecrets(t *testing.T) {
	c := assert.NewAborting(t)
	for name, schema := range map[string]Schema{
		"bash": BashBlueprint{}.InputSchema(),
		"Bash": ClaudeBashBlueprint{}.InputSchema(),
	} {
		var prop *SchemaProperty
		for i := range schema.Properties {
			if schema.Properties[i].Name == "secrets" {
				prop = &schema.Properties[i]
			}
		}
		if prop == nil {
			c.Fail("%s does not declare a secrets property", name)
			continue
		}
		c.Eq("array", prop.Type, "%s: secrets is an array", name)
		c.Eq(SecretsArgDescription, prop.Description, "%s: the description is shared", name)
		c.Require().NotNil(prop.Items, "%s: secrets has an item type", name)
		c.Eq("string", prop.Items.Type, "%s: the items are names", name)
		for _, required := range schema.Required {
			c.NotEq("secrets", required, "%s: secrets must not be required", name)
		}
	}
}

// TestSecretsParamWithSecretsDecorator pins the decorator the MCP face uses for
// its Bash: same schema addition, same resolve-before-run, same header.
func TestSecretsParamWithSecretsDecorator(t *testing.T) {
	c := assert.NewAborting(t)
	inner := &secretProbeTool{result: "out"}
	resolver := &fakeSecretResolver{env: map[string]string{"TOKEN": "value_12345678"}, header: "env: TOKEN (github)"}
	tool := WithSecrets(inner, resolver)

	var has bool
	for _, p := range tool.InputSchema().Properties {
		if p.Name == "secrets" {
			has = true
		}
	}
	c.True(has, "the decorated schema keeps the inner tool's secrets property")

	res, err := tool.Execute(context.Background(), ToolInput(`{"command":"true","secrets":["github"]}`))
	c.NoError(err)
	c.Eq("env: TOKEN (github)\nout", res.Text)
	c.NotStrContains(inner.input, "secrets")
	c.EqDiff(map[string]string{"TOKEN": "value_12345678"}, inner.env)
}

// secretProbeTool is a Tool that records the call it received, for the
// decorator test: it stands in for the face's Claude-shaped Bash.
type secretProbeTool struct {
	input  string
	env    map[string]string
	result string
}

func (p *secretProbeTool) Name() string        { return "Bash" }
func (p *secretProbeTool) Description() string { return "probe" }
func (p *secretProbeTool) InputSchema() Schema {
	return Schema{Type: "object", Properties: []SchemaProperty{{Name: "command", Type: "string"}, secretsArgProperty()}}
}

func (p *secretProbeTool) Execute(ctx context.Context, input ToolInput) (ToolResult, error) {
	p.input = string(input)
	p.env = CallEnvFrom(ctx)
	return NewTextResult(p.result), nil
}

// TestSecretsParamHeaderGoesFirstOnABlockResult pins the image case: the header
// becomes a leading text block rather than being dropped.
func TestSecretsParamHeaderGoesFirstOnABlockResult(t *testing.T) {
	c := assert.NewAborting(t)
	res := prependCallEnvHeader(ToolResult{
		Blocks: []ContentBlock{ImageBlock{MediaType: "image/png", Data: []byte{1}}},
	}, "env: TOKEN (github)")
	c.Require().Len(res.Blocks, 2)
	c.Eq("env: TOKEN (github)\n", res.Blocks[0].(TextBlock).Text)
	if _, ok := res.Blocks[1].(ImageBlock); !ok {
		t.Fatalf("the image block must stay second, got %T", res.Blocks[1])
	}
}

// TestSecretsParamSplitIsByteIdentical pins the splitter: only a call that
// carries the key is rewritten, so no ordinary bash call changes shape on the
// wire.
func TestSecretsParamSplitIsByteIdentical(t *testing.T) {
	c := assert.NewAborting(t)
	in := `{"command":"echo hi","timeout":5}`
	names, rest, err := splitSecretsArg(ToolInput(in))
	c.NoError(err)
	c.Empty(names)
	c.Eq(in, string(rest))

	names, rest, err = splitSecretsArg(ToolInput(`{"command":"x","secrets":["a","b"]}`))
	c.NoError(err)
	c.EqDiff([]string{"a", "b"}, names)
	c.False(strings.Contains(string(rest), "secrets"), "the key is removed")
}
