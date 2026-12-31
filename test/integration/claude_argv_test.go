// SPDX-License-Identifier: Apache-2.0

package integration_test

// Proves the two claude argv pipelines cannot drift: one SpawnRequest, driven
// through the local-subprocess path and the daraja path, must produce
// byte-identical argv. This is the test whose absence let the two Params
// literals drift in the first place — AppendSystemPrompt and ExtraArgs were
// both dropped from the daraja path's wire type at birth, and nothing failed
// until a child spawned through an executor pool silently lost its system
// prompt appendix and operator flags.
//
// Both builders live in cmd/rafikid (a main package, unimportable from here),
// so each has been reduced to a delegation over an exported mapping, and THIS
// test drives the real mappings rather than copies:
//
//	local-subprocess path:  claudeargv.ParamsFromSpawnRequest → claudeargv.Build
//	                        (cmd/rafikid's buildClaudeArgv is exactly this
//	                        composition — see its doc comment, which requires
//	                        it to stay one)
//	daraja path:            daraja.ClaudeParamsForRequest → the wire ChildSpec
//	                        → daraja.SpecFromProto → daraja.ChildSpec.Argv
//	                        (cmd/rafikid's darajaClaudeParams delegates the
//	                        req→wire mapping to ClaudeParamsForRequest and
//	                        layers Controller-derived proxy fields on top)
//
// The Controller-layered fields (ProxyUrl/ProxyToken/PassthroughAuth/
// AutoCompactWindow) are deliberately absent from this comparison: they shape
// the daraja host's ENVIRONMENT (which proxyenv.ClaudeEnv builds from them —
// pinned in pkg/proxyenv and by the cmd_daraja wiring), never the child's
// argv, and SpecFromProto does not read them. RecordRequests IS set on the
// request to pin that it, too, stays out of argv on both paths.
//
// The proxy's argv decisions ride as proxyenv.Values, the same Values fed to
// both paths: MCPConfig is the bare inline JSON and ModelArgs the --model
// pair that must REPLACE the plain pair, so a proxied child carries exactly
// one of each.

import (
	"os"
	"slices"
	"strings"
	"testing"

	"go.graveland.dev/rafiki/pkg/claudeargv"
	"go.graveland.dev/rafiki/pkg/daraja"
	"go.graveland.dev/rafiki/pkg/darajapb"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/proxyenv"

	"github.com/multigres/testkit/assert"
)

func TestClaudeArgvIdenticalAcrossPaths(t *testing.T) {
	t.Parallel()

	// Every argv-shaping field set to a distinct non-zero value. A non-empty
	// Model is what forces the ModelArgs pair (the gate is o.Model != "", not
	// model shape); the slash id exercises the custom-model-option spelling.
	baseReq := protocol.SpawnRequest{
		Kind:               "claude",
		Model:              "anthropic/sonnet-latest",
		AppendSystemPrompt: "be terse",
		ExtraArgs:          []string{"--foo", "bar"},
		RecordRequests:     true,
	}

	cases := []struct {
		name string
		vals proxyenv.Values
	}{
		{
			name: "proxied",
			vals: func() proxyenv.Values {
				// The same ClaudeEnv call the local path's proxyChildEnv and the
				// daraja host's own env build make; only its Values matter here.
				_, v := proxyenv.ClaudeEnv(nil, proxyenv.ClaudeOptions{
					URL:   "https://proxy.example.test:8443",
					Token: "proxy-bearer",
					Model: baseReq.Model,
				})
				assert.NewAborting(t).False(v.MCPConfig == "" || len(v.ModelArgs) == 0, "proxied values = %+v, want MCPConfig and ModelArgs set", v)
				return v
			}(),
		},
		{
			name: "unproxied",
			vals: proxyenv.Values{},
		},
	}

	// Both workspace-tools modes, driven through BOTH pipelines. The mode is
	// argv on the executor host too (the disallow list and the workspace
	// paragraph are rebuilt from ClaudeParams on every Restart), so a mapping
	// that carried it on one path only would launch a native child on the other
	// — the exact drift this test exists to make impossible.
	workspaceModes := []struct {
		name  string
		value string
	}{
		{name: "native", value: ""},
		{name: "rafiki", value: protocol.WorkspaceToolsRafiki},
	}

	// Each tool-selection shape, driven through BOTH pipelines. The selection
	// is argv on the executor host too (--tools=, --strict-mcp-config and the
	// disallowed names are rebuilt from ClaudeParams on every Restart), so a
	// mapping that carried it on one path only would launch a child with every
	// server and built-in on the other.
	emptyTools := []string{}
	toolSelections := []struct {
		name  string
		value *protocol.ClaudeLaunchTools
	}{
		{name: "no-selection", value: nil},
		{name: "empty-tools", value: &protocol.ClaudeLaunchTools{Tools: &emptyTools}},
		{name: "single-tool", value: &protocol.ClaudeLaunchTools{Tools: &[]string{"Skill"}}},
		{name: "strict", value: &protocol.ClaudeLaunchTools{StrictMCP: true}},
		{name: "deny-and-tools", value: &protocol.ClaudeLaunchTools{
			Tools: &[]string{"Skill", "WebSearch"}, Deny: []string{"mcp__claude_ai_Linear", "mcp__notion__search"},
		}},
	}

	for _, tc := range cases {
		for _, wm := range workspaceModes {
			for _, ts := range toolSelections {
				t.Run(tc.name+"/"+wm.name+"/"+ts.name, func(t *testing.T) {
					// Model the same original appendix and stored artifact on a
					// fresh launch and a resume. Unproxied children are ineligible.
					const artifact = "# Memory\nProject: demo.\n\nchild memory hook\n"
					var spawnAppendix string
					for _, phase := range []struct{ name, session string }{
						{"spawn", ""}, {"resume", "sess-abc"},
					} {
						t.Run(phase.name, func(t *testing.T) {
							req := baseReq
							req.WorkspaceTools = wm.value
							req.ClaudeLaunch = ts.value
							req.ResumeSession = phase.session
							req.MemoryBlock = artifact
							c := assert.NewCollecting(t)
							// One shared stage dir: promptfile names a file by the SHA-256 of its
							// content, so both paths staging the SAME bytes land on the SAME path —
							// a shared dir lets the elided comparison below prove byte equality as
							// well as flag equality.
							dir := t.TempDir()

							// Local-subprocess path: buildClaudeArgv's body, verbatim, plus the
							// Stage the exec path runs immediately before Build.
							stagedLocal, err := claudeargv.Stage(claudeargv.ParamsFromSpawnRequest(req, tc.vals), dir)
							c.Require().NoError(err, "stage local launch files")
							local := claudeargv.Build(stagedLocal)

							// Daraja path: the wire spec production composes, the host maps and
							// rebuilds — the chain a Restart (and every launch through an executor
							// pool) actually runs. StagedArgv is the daraja host's own
							// stage-then-build, exactly what startLocked calls.
							wire := &darajapb.ChildSpec{
								Kind:   darajapb.Kind_KIND_CLAUDE,
								Claude: daraja.ClaudeParamsForRequest(req, tc.vals.MCPConfig != ""),
							}
							darajaArgv, err := daraja.SpecFromProto(wire).StagedArgv(tc.vals.MCPConfig, tc.vals.ModelArgs, dir)
							c.Require().NoError(err, "stage daraja launch files")
							c.Require().NotEmpty(darajaArgv, "daraja path produced no argv; Kind must be %q for SpecFromProto to map the spec", req.Kind)

							// Compare with the stage directory elided (the paths differ only in
							// the random temp root): outside it the two argvs must be identical,
							// and because file names are content hashes, equality here also
							// proves both paths staged identical bytes.
							c.Require().EqDiff(elideDir(dir, darajaArgv), elideDir(dir, local), "argv paths diverged:\n local")

							// The two staged files must hold identical bytes on both paths.
							localApp, localMCP := stagedPaths(t, local)
							darajaApp, darajaMCP := stagedPaths(t, darajaArgv)
							if tc.vals.MCPConfig != "" {
								c.Eq(readStagedFile(t, localMCP), readStagedFile(t, darajaMCP), "staged MCP config differs across paths")
							} else {
								c.Eq("", localMCP, "unproxied local argv carries an --mcp-config element: %q", local)
								c.Eq("", darajaMCP, "unproxied daraja argv carries an --mcp-config element: %q", darajaArgv)
							}
							c.Eq(readStagedFile(t, localApp), readStagedFile(t, darajaApp), "staged appendix differs across paths")

							// The properties the identity exists to protect, asserted on the
							// shared argv so a vacuous-equal pair cannot hide a lost flag.
							for _, want := range []string{
								"--append-system-prompt-file",
								"--dangerously-skip-permissions",
							} {
								c.True(argvCarries(local, want), "argv %q missing %q", local, want)
							}
							c.NotContains(local, "--append-system-prompt", "argv %q still carries the inline append element", local)
							if phase.session == "" {
								c.NotContains(local, "--resume", "fresh launch must not resume a session")
							} else {
								c.Eq(phase.session, argvValue(local, "--resume"), "resumed session")
							}
							c.NotContains(local, artifact, "the memory artifact must never travel in argv")

							// The coordination prompt rides a proxied child exactly once, inside
							// the single staged appendix file, and never reaches an unproxied one
							// (there it would name tools that do not exist). Both halves of the
							// gate are the identity above; this is the property the gate protects.
							appendix := readStagedFile(t, localApp)
							if phase.session == "" {
								spawnAppendix = appendix
							} else {
								c.Eq(spawnAppendix, appendix, "resume stages exactly the bytes used at spawn")
							}
							c.Eq(1, strings.Count(appendix, baseReq.AppendSystemPrompt), "caller appendix must appear exactly once")
							if tc.vals.MCPConfig != "" {
								c.Eq(1, strings.Count(appendix, artifact), "memory artifact must appear exactly once")
								c.True(strings.HasSuffix(appendix, baseReq.AppendSystemPrompt+"\n\n"+artifact), "artifact follows the caller appendix byte for byte")
							} else {
								c.Eq(0, strings.Count(appendix, artifact), "unproxied child has no memory block")
							}
							if tc.vals.MCPConfig != "" {
								c.StrContains(appendix, "mcp__rafiki__agent_spawn", "proxied staged appendix carries coordination")
								c.NotStrContains(appendix, "If recall tools", "artifact replaces the legacy nudge")
							} else {
								c.NotStrContains(appendix, claudeargv.CoordinationPrompt, "unproxied staged appendix carries the coordination prompt")
							}

							// The workspace paragraph rides the same MCP gate: it names the MCP
							// tools that replaced the built-ins, so only a proxied rafiki child
							// may be told they exist. Both paths must agree on that too, which the
							// identity above has already compared — this is the property.
							if wm.value == protocol.WorkspaceToolsRafiki && tc.vals.MCPConfig != "" {
								c.StrContains(appendix, claudeargv.RafikiWorkspacePrompt, "rafiki-mode staged appendix carries no workspace paragraph")
							} else {
								c.NotStrContains(appendix, claudeargv.RafikiWorkspacePrompt, "staged appendix carries the workspace paragraph for a child with no MCP surface")
							}

							// The disallow list is the same element on both paths (proved above);
							// assert its CONTENT here so an equal-but-empty pair cannot pass.
							names := strings.Split(argvValue(local, "--disallowedTools"), ",")
							if wm.value == protocol.WorkspaceToolsRafiki {
								for _, want := range append([]string{"AskUserQuestion"}, claudeargv.RafikiWorkspaceDisallowed...) {
									c.Contains(names, want, "--disallowedTools values %q: rafiki mode must disallow", names)
								}
							} else {
								for _, unwanted := range claudeargv.RafikiWorkspaceDisallowed {
									c.NotContains(names, unwanted, "--disallowedTools values %q: a native child keeps its built-ins", names)
								}
							}

							// The resolved tool selection's flags are present exactly where it
							// asks for them; both paths already agreed byte for byte above.
							// A rafiki-mode child's built-ins are disallowed and replaced by
							// MCP tools, so the tool search loader rides the same element.
							if ts.value != nil && ts.value.Tools != nil {
								wantTools := *ts.value.Tools
								if wm.value == protocol.WorkspaceToolsRafiki && !slices.Contains(wantTools, "ToolSearch") {
									wantTools = append(slices.Clone(wantTools), "ToolSearch")
								}
								c.Contains(local, "--tools="+strings.Join(wantTools, ","),
									"argv %q missing the --tools allowlist %q", local, strings.Join(wantTools, ","))
								// One element, in the = form: a second --tools would be
								// last-wins.
								toolsElems := 0
								for _, a := range local {
									if a == "--tools" || strings.HasPrefix(a, "--tools=") {
										toolsElems++
									}
								}
								c.Eq(1, toolsElems, "argv %q: want exactly one --tools element, got", local)
							} else {
								c.NotStrContains(strings.Join(local, " "), "--tools=", "argv %q carries --tools with no allowlist", local)
							}
							if ts.value != nil && ts.value.StrictMCP {
								c.Contains(local, "--strict-mcp-config", "argv %q missing --strict-mcp-config", local)
							} else {
								c.NotContains(local, "--strict-mcp-config", "argv %q carries --strict-mcp-config", local)
							}
							if ts.value != nil {
								for _, deny := range ts.value.Deny {
									c.Contains(names, deny, "--disallowedTools values %q missing the denied %q", names, deny)
								}
							}

							appendCount := 0
							for _, a := range local {
								if a == "--append-system-prompt-file" {
									appendCount++
								}
							}
							c.Eq(1, appendCount, "argv %q: want exactly one --append-system-prompt-file element, got", local)
						})
					}
				})
			}
		}
	}
}

// argvCarries reports whether argv contains want as a whole element. Pairs
// ("--resume", "sess-abc") are checked via their flag element; value elements
// are covered by the paired assertions below.
func argvCarries(argv []string, want string) bool {
	for _, a := range argv {
		if a == want {
			return true
		}
	}
	return false
}

// stagedPaths returns the file paths argv's launch-file flags point at: the
// system-prompt appendix, and the MCP config (empty when the child is
// unproxied and carries none).
func stagedPaths(t *testing.T, argv []string) (appendix, mcp string) {
	t.Helper()
	for i, a := range argv {
		switch {
		case a == "--append-system-prompt-file" && i+1 < len(argv):
			appendix = argv[i+1]
		case strings.HasPrefix(a, "--mcp-config="):
			mcp = strings.TrimPrefix(a, "--mcp-config=")
		}
	}
	return appendix, mcp
}

// elideDir replaces the stage directory in every argv element with a
// placeholder, so two argvs differing only in their random temp root compare
// equal — while the content-hash file names they carry still must match.
func elideDir(dir string, argv []string) []string {
	out := make([]string, len(argv))
	for i, a := range argv {
		out[i] = strings.ReplaceAll(a, dir, "<stage>")
	}
	return out
}

// readStagedFile reads a staged launch file, failing the test if it is missing.
func readStagedFile(t *testing.T, path string) string {
	t.Helper()
	c := assert.NewCollecting(t)
	b, err := os.ReadFile(path)
	c.Require().NoError(err, "read staged file %s", path)
	return string(b)
}

// argvValue returns the element following flag in argv, or "" when the flag is
// absent or valueless — for asserting on the VALUE of a pair-flag such as
// --append-system-prompt, whose value is a merged text rather than a whole
// element worth finding with argvCarries.
func argvValue(argv []string, flag string) string {
	for i, a := range argv {
		if a == flag && i+1 < len(argv) {
			return argv[i+1]
		}
	}
	return ""
}
