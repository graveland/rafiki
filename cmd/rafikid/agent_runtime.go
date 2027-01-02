package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	"go.graveland.dev/rafiki/pkg/child"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/claudeargv"
	"go.graveland.dev/rafiki/pkg/conv"
	"go.graveland.dev/rafiki/pkg/daraja"
	"go.graveland.dev/rafiki/pkg/darajapb"
	"go.graveland.dev/rafiki/pkg/darajapool"
	"go.graveland.dev/rafiki/pkg/eventlog"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/fundi"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/inproc"
	"go.graveland.dev/rafiki/pkg/llm"
	"go.graveland.dev/rafiki/pkg/mcpdefs"
	"go.graveland.dev/rafiki/pkg/paths"
	"go.graveland.dev/rafiki/pkg/pins"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/proxyenv"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/routing"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/skills"
	"go.graveland.dev/rafiki/pkg/store"
	"go.graveland.dev/rafiki/pkg/users"
)

// projectContextFetcher is the one method the daemon needs from an executor
// client beyond tools.ExecutorClient: the project instruction files for the
// workspace that client is scoped to. Declared here, at the consumer, rather
// than widening tools.ExecutorClient — only the workspace-scoped client can
// answer it (it carries its own workspace id), and the tool layer has no use
// for it.
type projectContextFetcher interface {
	ProjectContext(ctx context.Context) (string, error)
}

// fetchProjectContext asks an executor client for its workspace's project tier.
// A client that cannot answer — nil, or one without a workspace (the legacy
// socket path) — yields an empty string and no error: the empty string is still
// a real answer, and the caller passes it down as a non-nil pointer so an
// executor-backed child never falls back to reading the daemon's own cwd.
func fetchProjectContext(ctx context.Context, exec any) (string, error) {
	if pf, ok := exec.(projectContextFetcher); ok {
		return pf.ProjectContext(ctx)
	}
	return "", nil
}

// projectSkillsFetcher is the second optional capability the daemon wants from
// a workspace-scoped executor client. Declared at the consumer, like
// projectContextFetcher, rather than widening tools.ExecutorClient — only a
// client carrying a workspace id can answer it.
type projectSkillsFetcher interface {
	ProjectSkills(ctx context.Context) ([]skills.SkillMeta, error)
	SkillBody(ctx context.Context, name string) (body, dir string, err error)
}

// fetchProjectSkills asks an executor client for its workspace's project-tier
// skills. A client that cannot answer yields nil.
func fetchProjectSkills(ctx context.Context, exec any) ([]skills.SkillMeta, error) {
	if pf, ok := exec.(projectSkillsFetcher); ok {
		return pf.ProjectSkills(ctx)
	}
	return nil, nil
}

// appendDaemonRef appends the authoritative --ref last so it wins over
// req.ExtraArgs under buildAgentArgv's last-flag-wins convention. A subprocess
// child receives its id through the injected RAFIKI_CHILD_ID env var; an
// in-process child inherits no env, so the id must travel in argv. It must not
// be caller-overridable: --ref selects which stored conversation the child
// reattaches, so a spoofed value points one child at another's history.
func appendDaemonRef(argv []string, childID string) []string {
	return append(argv, "--ref", childID)
}

// agentSpawnHasExplicitDB reports whether req.ExtraArgs itself carries an
// explicit --db/-db token (one or two leading dashes: flag.FlagSet accepts
// both, so detection must too, or a single-dash spelling evades it and the
// caller's DSN is silently discarded - exactly the failure mode this check
// exists to eliminate). This is deliberately NOT the same question as "is
// agentFlags.db non-empty": newAgentFlagSet defaults f.db from
// $RAFIKI_DB, read in the daemon's OWN process environment — the exact
// env var main.go already read to open the shared pool passed into
// toRuntimeOptions. So an ordinary daemon deployment with a configured
// database has a non-empty f.db on every single parse, override or not, and
// that default names the very database the shared pool already points at —
// harmless to disregard. Only a caller-supplied override in ExtraArgs asks
// for something the in-process path cannot honor (a second, independent
// pool), so only that case must be rejected. Mirrors agentSpawnHasModel's
// explicit-vs-default detection for --model (which has the identical
// single-dash gap - left alone there, see agentSpawnHasModel's doc comment).
//
// Detection matches the flag TOKEN itself (trimmed of leading dashes),
// deliberately not "and the next token doesn't look like a flag": flag.FlagSet
// happily consumes a dash-prefixed value for a non-bool flag (--db -x sets
// f.db="-x"), so gating on the next token's shape would let that case slip
// past undetected.
func agentSpawnHasExplicitDB(extraArgs []string) bool {
	for _, a := range extraArgs {
		bare := strings.TrimLeft(a, "-")
		if bare == "db" || strings.HasPrefix(bare, "db=") {
			return true
		}
	}
	return false
}

// compactionFileReadAllowed mirrors the effective fundi read capability for
// compact's raw file read, which does not go through the tool registry.
func compactionFileReadAllowed(ro fundi.RuntimeOptions) bool {
	return ro.Executor != nil && ro.AllowsBuiltin("read") && (ro.ExecutorTools == nil || slices.Contains(ro.ExecutorTools, "read"))
}

// agentRunner builds the in-process runner for a fundi child, or a
// daraja-backed one for a claude child with an executor pool configured (see
// claudeRunner). Returns a nil Runner (and nil error) for every other case,
// which leaves SpawnSpec on the local-subprocess path unchanged. autoResume
// asks the engine to call agentloop.Resume before accepting inbound prompts.
func (c *Controller) agentRunner(req protocol.SpawnRequest, childID string, autoResume bool, ownerName, ownerUserID string, snap *childstore.Snapshot, warnOut ...*[]string) (child.Runner, error) {
	forkFromNodeID := ""
	if snap != nil {
		forkFromNodeID = snap.ForkFromNodeID
	}
	return c.agentRunnerFor(c.controlContext(), req, childID, autoResume, ownerName, ownerUserID, snap, forkFromNodeID, nil, warnOut...)
}

// Resume and recovery rebuild the request from the saved child; take lineage
// from the snapshot, not from fields that need not be replayed in that request.
func topLevelAgentLaunch(req protocol.SpawnRequest, snap *childstore.Snapshot) bool {
	if snap != nil {
		_, parented := childstore.ParentLabel(snap.Labels)
		return !parented
	}
	return req.ParentChildID == ""
}

// mcpLaunchWarn routes one fundi launch's MCP warnings: the ones BuildRuntime
// produces at launch belong in the spawn or resume response, and every one
// after the launch belongs on the relaunch-warning path because that response
// is already sent. A count of MCP source passes cannot tell the second apart
// from the first for a tools or skills edit, which warns without calling the
// source. Each launch owns its own window, so two launches of one child cannot
// close each other's and a launch that fails before its build leaks nothing.
type mcpLaunchWarn struct{ finished atomic.Bool }

// A fresh spawn has no snapshot and supplies its resolved fork node. A
// relaunch supplies its snapshot and the artifact read before launch; nil
// artifact on a relaunch means there is no known saved row.
func (c *Controller) agentRunnerFor(ctx context.Context, req protocol.SpawnRequest, childID string, autoResume bool, ownerName, ownerUserID string, snap *childstore.Snapshot, forkFromNodeID string, artifact *recall.MemoryBlock, warnOut ...*[]string) (child.Runner, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	switch req.Kind {
	case protocol.KindFundi:
		ro, launchWarn, err := c.agentRuntimeOptionsForLaunch(req, childID, autoResume, ownerName, ownerUserID, credentialOwnerUserID(ownerUserID, snap), forkFromNodeID, warnOut...)
		if err != nil {
			return nil, err
		}
		ro.LongPromptCache = topLevelAgentLaunch(req, snap)
		ro.SuppressRecallNudge = c.suppressRecallNudge(ownerUserID)
		if snap == nil {
			ro.MemoryBlock, err = c.fundiSpawnMemoryBlock(ctx, req, childID, ownerUserID, ro)
			if err != nil {
				return nil, err
			}
		} else {
			var suppress bool
			ro.MemoryBlock, suppress = c.relaunchMemory(childID, artifact, ownerUserID, fundiMemoryTools(ro), warnOut...)
			ro.SuppressRecallNudge = suppress
		}
		if c.compactions != nil {
			if _, held := c.compactionHeld(childID); held {
				ro.AutoResume = false
			}
			ro.Compact = compactService{
				c:       c,
				childID: childID,
				// Both capabilities follow the operator's current selection, so an
				// edit never leaves guidance naming a tool the agent no longer has.
				memoryRead: func() bool { return ro.Recall != nil && currentOptions(ro).AllowsBuiltin("memory_get") },
				fileRead:   func() bool { return compactionFileReadAllowed(currentOptions(ro)) },
			}
			ro.CommitCompaction = func(ctx context.Context, x conv.TxExec, op, boundary string) error {
				return c.commitCompaction(ctx, x, op, boundary, childID)
			}
		}
		opts := inproc.Options{ChildID: childID, Parent: c.baseCtx, Runtime: ro}
		if c.pins != nil {
			ro := &opts.Runtime
			memoryRead := func() bool { return ro.Recall != nil && currentOptions(*ro).AllowsBuiltin("memory_get") }
			ro.Pins = pinService{c, childID, ownerUserID, memoryRead}
			launch, err := c.preparePinLaunch(ctx, childID, ownerUserID, memoryRead())
			if err != nil {
				return nil, err
			}
			runnerToken := newPinGeneration()
			initial, err := c.stageCheckedPinLaunch(ctx, childID, runnerToken, launch, snap != nil)
			if err != nil {
				c.retireUnsentPinLaunch(childID, runnerToken)
				return nil, err
			}
			s := launch.Snapshot()
			ro.PinsOperatorBlock, ro.PinsAgentBlock = s.Operator, s.Agent
			ro.RenderPins = func(refresh context.Context) (string, string, string, error) {
				if token, _ := c.pinRunners.Load(childID); token != runnerToken {
					return "", "", "", errPinClaim
				}
				launch, err := c.preparePinLaunch(refresh, childID, ownerUserID, memoryRead())
				if err != nil {
					return "", "", "", err
				}
				gen, err := c.stageCheckedPinLaunch(refresh, childID, newPinGeneration(), launch, true)
				if err != nil {
					return "", "", "", err
				}
				if gen == "" {
					// No install witness will follow. Invalidate the old one before
					// returning a prompt that might replace it without a record.
					// If the prompt is discarded, unknown is still conservative.
					if token, _ := c.pinRunners.Load(childID); token != runnerToken {
						return "", "", "", errPinClaim
					}
					c.pinWitnesses.Delete(childID)
				}
				s := launch.Snapshot()
				return s.Operator, s.Agent, gen, nil
			}
			ro.OnSystemInstalled = func(gen string) {
				if token, _ := c.pinRunners.Load(childID); token == runnerToken {
					c.confirmPinLaunch(childID, gen, true)
				}
			}
			opts.Build = func(buildCtx context.Context, fe *fundi.Frontend, ro fundi.RuntimeOptions) (*fundi.Engine, func(), error) {
				c.pinRunners.Store(childID, runnerToken)
				c.pinWitnesses.Delete(childID)
				engine, shutdown, err := fundi.BuildRuntime(buildCtx, fe, ro)
				if err != nil {
					c.pinRunners.CompareAndDelete(childID, runnerToken)
					c.retireUnsentPinLaunch(childID, initial)
					return nil, nil, err
				}
				if initial != "" {
					c.confirmPinLaunch(childID, initial, false)
				}
				return engine, func() { shutdown(); c.pinRunners.CompareAndDelete(childID, runnerToken) }, nil
			}
		}
		// The build returns once the launch is done: from then on every MCP
		// warning belongs on the relaunch-warning path, because the response
		// that carries launch warnings has already been read. The window is
		// this launch's own, captured here; a failed build closes nothing
		// another launch owns.
		build := opts.Build
		opts.Build = func(buildCtx context.Context, fe *fundi.Frontend, ro fundi.RuntimeOptions) (*fundi.Engine, func(), error) {
			if build == nil {
				build = fundi.BuildRuntime
			}
			engine, shutdown, err := build(buildCtx, fe, ro)
			launchWarn.finished.Store(true)
			return engine, shutdown, err
		}
		return inproc.New(opts), nil
	case protocol.KindClaude:
		return c.claudeRunnerWithContext(ctx, req, childID, ownerName, ownerUserID, snap, artifact, warnOut...)
	case protocol.KindScript:
		if snap == nil {
			if _, err := c.spawnMemoryBlock(ctx, req, childID, ownerUserID, false, false, false, nil); err != nil {
				return nil, err
			}
		}
		return c.scriptRunner(req, childID, ownerName, ownerUserID)
	default:
		return nil, nil
	}
}

// claudeExecutorRouted reports whether a claude child would be hosted on the
// executor pool rather than falling back to a local subprocess on the
// daemon's own host. This is the same predicate claudeRunner's fallback
// branch tests, and checkKindNarrowing (limits.go) refuses a claude spawn
// under an executor-granted parent exactly when it is false — one definition,
// so the guard and the fallback can never drift apart.
func (c *Controller) claudeExecutorRouted() bool {
	return c.execPoolConn != nil && c.darajaPool != nil
}

// claudeRunner returns a daraja-backed Runner for a claude child, or (nil,
// nil) to fall back to the local-subprocess path when this daemon has no
// executor pool configured at all (the common case for a lone developer's
// laptop with no RAFIKI_EXECUTORS_ENABLED). Once an executor pool exists,
// every claude spawn goes through daraja, proxied and passthrough-billed per
// darajaClaudeParams (Phase 2).
//
// A child confined to the executor plane may NOT take the local-subprocess
// fallback: forking the claude binary on the daemon's own host with the
// daemon's filesystem is the same escape checkKindNarrowing refuses at Spawn
// for kind claude. The refusal is made HERE, at the fork, so a resume or a
// future caller is covered too.
func (c *Controller) claudeRunner(req protocol.SpawnRequest, childID, ownerName, ownerUserID string, snap *childstore.Snapshot) (child.Runner, error) {
	return c.claudeRunnerWithContext(c.controlContext(), req, childID, ownerName, ownerUserID, snap, nil)
}

func (c *Controller) claudeRunnerWithContext(ctx context.Context, req protocol.SpawnRequest, childID, ownerName, ownerUserID string, snap *childstore.Snapshot, artifact *recall.MemoryBlock, warnOut ...*[]string) (child.Runner, error) {
	c.warnClaudeMCPNoGateway(ctx, childID, credentialOwnerUserID(ownerUserID, snap), warnOut...)
	if !c.claudeExecutorRouted() {
		if err := c.localForkRefused(c.baseCtx, protocol.KindClaude, childID, req.ParentChildID, ownerUserID, req.Executors); err != nil {
			return nil, err
		}
		return nil, nil
	}
	execP, err := c.claudeLaunchExecutor(req, executorOwner{Name: ownerName, UserID: ownerUserID}, snap)
	if err != nil {
		return nil, err
	}
	exec := *execP
	// Resolve the claude tool selection against the executor this launch lands
	// on, before the request is mapped onto ClaudeParams: the derived flags are
	// argv, so a Restart must carry them (the abort path reads this record).
	c.resolveClaudeLaunch(ctx, &req, childID, credentialOwnerUserID(ownerUserID, snap), &exec, warnOut...)
	params := c.darajaClaudeParamsWithWarnings(req, childID, credentialOwnerUserID(ownerUserID, snap), warnOut...)
	c.applyClaudeMCPSupport(exec, params, childID, warnOut...)
	mcp := params.ProxyUrl != ""
	if snap == nil {
		req.MemoryBlock, err = c.spawnMemoryBlock(ctx, req, childID, ownerUserID, mcp, mcp, exec.Isolation == "container", c.darajaProjectFacts(req, exec.ID))
		if err != nil {
			return nil, err
		}
	} else {
		req.MemoryBlock, req.SuppressRecallNudge = c.relaunchMemory(childID, artifact, ownerUserID, mcp, warnOut...)
	}
	launchID := uuid.NewString()
	before := c.commitDarajaLaunch(req, childID, ownerUserID, exec.ID, snap, launchID)
	predecessor, guarded := ctx.Value(exactClaudePredecessorKey{}).(claudeLaunchBinding)
	launchCtx := c.controlContext()
	if guarded {
		launchCtx = ctx
		commit := before
		before = func(ctx context.Context, digest [sha256.Size]byte) error {
			if snap == nil || bindingOf(*snap) != predecessor || exec.ID != predecessor.executor {
				return fmt.Errorf("guarded relaunch: Claude launch binding changed")
			}
			if err := c.checkDarajaBinding(ctx, *snap); err != nil {
				return err
			}
			return commit(ctx, digest)
		}
	}
	var pinGeneration string
	if c.pins != nil {
		var launch pins.Launch
		if cut, ok := ctx.Value(claudeCutLaunchKey{}).(claudeCutLaunch); ok {
			launch = cut.run.claude.pins
		} else {
			var prepareErr error
			launch, prepareErr = c.preparePinLaunch(ctx, childID, ownerUserID, mcp)
			if prepareErr != nil {
				return nil, prepareErr
			}
		}
		setLaunchPinBlocks(&req, launch)
		commit := before
		before = func(ctx context.Context, digest [sha256.Size]byte) error {
			if err := commit(ctx, digest); err != nil {
				return err
			}
			value, ok := c.darajaNoticeBindings.Load(childID)
			if !ok || value.(darajaNoticeBinding).digest != digest {
				return errPinClaim
			}
			candidate := value.(darajaNoticeBinding).launch
			gen, err := c.stageCheckedPinLaunch(ctx, childID, candidate, launch, snap != nil)
			if err != nil {
				c.retireUnsentPinLaunch(childID, candidate)
				return err
			}
			pinGeneration = gen
			c.pinWitnesses.Delete(childID)
			return nil
		}
	}
	// The scoped intent must be durable *before* the clear marker. Otherwise
	// a crash between MarkClearPending and CommitDarajaIntent strands a clear
	// that neither an ordinary Resume nor boot recovery can attribute. The
	// callback is still before the executor RPC and therefore before capture.
	if cut, ok := ctx.Value(claudeCutLaunchKey{}).(claudeCutLaunch); ok {
		commit := before
		before = func(ctx context.Context, digest [sha256.Size]byte) error {
			if err := commit(ctx, digest); err != nil {
				return err
			}
			if ctx.Err() != nil || !c.drivingClaudeCompaction(childID, cut.run) {
				return context.Canceled
			}
			if err := c.captureStore.MarkClearPending(ctx, childID); err != nil {
				return err
			}
			return ctx.Err()
		}
	}
	req.CompactGuidance = c.compactions != nil
	params.AppendSystemPrompt = claudeargv.LaunchAppendix(req, mcp)
	spec := &darajapb.ChildSpec{Kind: darajapb.Kind_KIND_CLAUDE, Claude: params}
	result, err := darajapool.Launch(launchCtx, darajapool.LaunchParams{
		LaunchID:                   launchID,
		RequireTerminalPredecessor: guarded,
		ManagedRelaunch:            snap != nil,
		BeforeLaunch:               before,
		ExecPool:                   c.execPoolConn,
		Pool:                       c.darajaPool,
		Registry:                   c.darajaReg,
		DialAddr:                   c.darajaDialAddr,
		ExecutorID:                 exec.ID,
		ChildID:                    childID,
		Cwd:                        req.Cwd,
		Spec:                       spec,
	})
	if err != nil {
		if snap != nil && errors.Is(err, darajapool.ErrLaunchMayHaveStarted) {
			c.darajaNoticeBindings.Delete(childID)
			c.noticeDarajaUncertain(*snap, "remote launch intent remains unverified after launch failed")
		}
		return nil, fmt.Errorf("launch daraja on executor %s: %w", exec.ID, err)
	}
	// The launch succeeded: remember the selection it actually ran with. An
	// abort restart rebuilds argv from a fresh ChildSpec and must carry the
	// same flags without running another listing, and a stored edit is compared
	// with what really runs.
	c.noteClaudeLaunch(childID, &req)
	if pinGeneration != "" {
		// Launch succeeds only after the matching authenticated digest connects;
		// cmdDaraja calls Host.Start with that spec before opening its relay.
		c.confirmPinLaunch(childID, pinGeneration, false)
	}
	// A rafiki-mode child's workspace tools are served by the MCP face, which
	// needs THIS child's executor client to run them on. The binding is
	// registered exactly as a fundi child's is, so exit release, loss handling
	// and job notices apply unchanged: the same map, the same teardown. It is
	// registered only AFTER a successful launch. A failed RPC can leave a
	// durable intent, but must not hold a workspace tool binding.
	runner := &darajaClaudeRunner{Runner: result.NewRunner(c.darajaPool), mcpConfigured: mcp}
	bind := func() {
		if _, cutLaunch := ctx.Value(claudeCutLaunchKey{}).(claudeCutLaunch); cutLaunch && c.boundExecutorFor(childID) != nil {
			return
		}
		c.bindClaudeWorkspaceTools(req, childID, exec, executorOwner{Name: ownerName, UserID: ownerUserID})
	}
	if snap == nil {
		bind()
		c.stashDarajaBinding(childID, exec.ID, result.Pgid)
	} else {
		runner.abortUnwrapped = func() {
			result.Abort()
			c.darajaNoticeBindings.Delete(childID)
			c.noticeDarajaUncertain(*snap, "remote launch did not finish installing its local wrapper")
		}
		runner.bindWrapped = bind
	}
	return runner, nil
}

// The relay rebuilds argv on restart but retains the MCP config from its host launch.
type darajaClaudeRunner struct {
	*darajapool.Runner
	mcpConfigured               bool
	abortUnwrapped, bindWrapped func()
}

func (r *darajaClaudeRunner) RelaunchMCPConfigured() bool { return r.mcpConfigured }

// bindClaudeWorkspaceTools gives a rafiki-mode claude child the boundExecutor
// its MCP workspace tools run on, homed on the executor its daraja was launched
// on (workspace tools must land on the machine the child itself runs on). A
// native child gets none: its built-in tools already run there.
//
// Split out of claudeRunner because darajapool.Launch is not injectable, so the
// registration is what a unit test can drive directly; see
// TestWorkspaceToolsClaudeChildGetsBoundExecutorHomedOnLaunchHost.
func (c *Controller) bindClaudeWorkspaceTools(req protocol.SpawnRequest, childID string, exec executors.Executor, owner executorOwner) {
	if req.WorkspaceTools != protocol.WorkspaceToolsRafiki {
		return
	}
	be := newBoundExecutor(childID, c.binderFor(req, owner))
	be.setHome(exec.ID)
	be.projectLoaded, be.projectPublished, be.projectRestored = true, true, true // Claude Code loads project context on the launch host.
	c.noteBoundExecutor(childID, be)
}

// applyClaudeMCPSupport drops the server names when the launch executor
// predates mcp_child_servers and warns once with the operator-facing text.
func (c *Controller) applyClaudeMCPSupport(exec executors.Executor, params *darajapb.ClaudeParams, childID string, warnOut ...*[]string) {
	if len(params.McpServers) == 0 || c.execPoolConn == nil || c.execPoolConn.SupportsMCPChildServers(exec.ID) {
		return
	}
	name := exec.Labels["machine"]
	if name == "" {
		name = exec.ID
	}
	msg := fmt.Sprintf("executor %s is too old to give claude agents MCP servers; upgrade it", name)
	slog.Warn(msg, "child", childID, "executor", exec.ID)
	if len(warnOut) > 0 {
		c.warnAppend(warnOut[0], msg)
	}
	params.McpServers = nil
}

// darajaClaudeParams builds the ClaudeParams a daraja-hosted claude child
// launches with, including Phase 2's passthrough-billing fields. The
// req→wire mapping itself lives in daraja.ClaudeParamsForRequest — reachable
// from test/integration, whose TestClaudeArgvIdenticalAcrossPaths drives this
// path and the local-subprocess path (claudeargv.ParamsFromSpawnRequest)
// against each other — so this method only layers the Controller-derived
// fields on top. Keep it that way: an argv-shaped field mapped here instead
// of there is mapping the cross-path test cannot see.
//
// Unlike the local-subprocess path's proxyChildEnv (which only ever APPENDS
// to the daemon's own inherited env and so can never unset
// ANTHROPIC_API_KEY), daraja builds a COMPLETE environment on the executor's
// own machine — see proxyenv.ClaudeEnv's doc comment — which is what makes
// passthrough actually achievable here.
func (c *Controller) darajaClaudeParams(req protocol.SpawnRequest, childID string, credentialOwner ...string) *darajapb.ClaudeParams {
	return c.darajaClaudeParamsWithWarnings(req, childID, launchOwner(c, childID, credentialOwner), nil)
}

func (c *Controller) darajaClaudeParamsWithWarnings(req protocol.SpawnRequest, childID, credentialOwner string, warnOut ...*[]string) *darajapb.ClaudeParams {
	url, token := c.proxyEndpoint()
	// The same gate the local-subprocess path derives from vals.MCPConfig !=
	// "" (proxyChildEnv returns empty Values under exactly this condition):
	// whether the executor-side env build will inject the MCP agent-control
	// surface, which is what decides whether the coordination prompt joins
	// the system prompt. Both paths must answer it identically — that is what
	// TestClaudeArgvIdenticalAcrossPaths drives.
	mcpAgentControl := c.claudeMCPEnabled(req.Kind)
	p := daraja.ClaudeParamsForRequest(req, mcpAgentControl)

	if !mcpAgentControl {
		// No proxy configured (or claude not in RAFIKI_PROXY_KINDS): daraja
		// leaves the environment alone and this child talks to Anthropic (or
		// whatever base URL is already ambient on the executor) directly,
		// same as before these fields existed.
		return p
	}
	p.ProxyUrl = url
	p.ProxyToken = token
	// The per-child MCP secret rides the same authenticated RPC proxy_token
	// takes (see daraja.proto's proxy_token comment): over the launch, then
	// into the daraja process's environment by AdminService.Launch — never
	// argv, which ps renders world-readable. Minted per child and reused
	// across resume/respawn (mintMCPToken).
	p.McpToken = c.mintMCPToken(childID)
	// Same bound as proxyChildEnv's mint: the credential map grows one entry
	// per mint, and a spawn that fails after the mint leaks it (forget only
	// runs from handleChildExit).
	c.sweepMCPTokensIfDue()
	// Normalized server names the injected config points at, or none when the
	// child has no proxy URL (no gateway to reach).
	names, warnings := c.claudeMCPServerNames(req, childID, credentialOwner)
	p.McpServers = names
	if len(warnOut) > 0 {
		c.warnAppend(warnOut[0], warnings...)
	}

	mode, err := proxyenv.ParsePassthroughMode(req.PassthroughAuth)
	if err != nil {
		// Already validated client-side by `rafiki create`; an invalid value
		// reaching here (a hand-built request, an older client) degrades to
		// auto rather than failing a spawn over a billing preference.
		mode = proxyenv.PassthroughAuto
	}
	p.PassthroughAuth = proxyenv.PassthroughAuthFor(mode, req.Model)

	if info := c.ModelInfo(req.Model); info.Known {
		p.AutoCompactWindow = int32(info.AutoCompactWindow)
	}
	return p
}

// darajaLaunchExecutor picks the executor to launch a claude child's daraja
// on. A resumed child (snap != nil) MUST return to the executor recorded at
// its original launch — claude's --resume depends on the session transcript
// living on that machine's filesystem, which a fresh selector match cannot
// guarantee lands on the same one twice, since two live executors can
// satisfy the same selector. A fresh spawn (snap == nil) selects normally.
func (c *Controller) darajaLaunchExecutor(req protocol.SpawnRequest, owner executorOwner, snap *childstore.Snapshot) (executors.Executor, error) {
	if snap == nil {
		return c.chooseLaunchExecutor(req, owner, "claude")
	}
	pinnedID := snap.Labels["rafiki/executor"]
	if pinnedID == "" {
		return executors.Executor{}, fmt.Errorf(
			"cannot resume claude child %s: no rafiki/executor label was recorded at its original launch", snap.ChildID)
	}
	for _, le := range c.execPool.Live() {
		if le.Executor.ID != pinnedID {
			continue
		}
		if le.Describe == nil || !slices.Contains(le.Describe.LaunchKinds, "claude") {
			return executors.Executor{}, fmt.Errorf(
				"executor %s (pinned for this child's session) no longer advertises claude launch support", pinnedID)
		}
		// The pin is a place to resume, never a grant: the executor must still be
		// reachable by this child under the rules Reachable applies (enabled,
		// owner, Admits against the child's own labels, member of its stored
		// set). A pinned executor the child can no longer reach fails closed.
		all, ids, selector := childstore.ResolveSetSpec(snap.ExecutorSet, snap.ExecutorSelector)
		if len(admittedBySet([]executors.Executor{le.Executor}, snap.Labels, owner.UserID, all, ids, selector)) == 0 ||
			(all && isSandboxRow(le.Executor)) || isChildOwnedSandboxRow(le.Executor) {
			return executors.Executor{}, fmt.Errorf(
				"cannot resume claude child %s: executor %s (pinned for its session) is no longer in its executor set, "+
					"is disabled, or no longer admits it", snap.ChildID, pinnedID)
		}
		return le.Executor, nil
	}
	return executors.Executor{}, fmt.Errorf(
		"claude child %s is pinned to executor %s, which is not currently connected — its session cannot resume elsewhere",
		snap.ChildID, pinnedID)
}

// stashDarajaBinding records which executor a claude child's daraja landed
// on, through the same pre-spawn label stash markUnbound uses (the child's
// childstore row does not exist yet at this point in Spawn) — so Spawn's
// existing takeWorkspaceLabels consumption picks it up with no further
// change. mode is "pinned": a daraja-hosted claude can never migrate, per the
// design doc's "Claude is inherently pinned" note. Only relevant for a fresh
// spawn (snap == nil in claudeRunner) — a resume/respawn reuses the label
// already on the row and never calls this.
func (c *Controller) stashDarajaBinding(childID, executorID string, pgid int32) {
	c.wsLabelsMu.Lock()
	defer c.wsLabelsMu.Unlock()
	if c.wsLabels == nil {
		c.wsLabels = make(map[string]workspaceLabels)
	}
	wl := c.wsLabels[childID]
	wl.executorID = executorID
	wl.mode = "pinned"
	wl.pgid = pgid
	c.wsLabels[childID] = wl
}

// credentialOwnerUserID is the ONLY owner a per-user provider credential may be
// bound to, and it is deliberately narrower than the child's attribution owner.
//
// A fresh spawn (snap == nil) already has an authenticated identity, so
// ownerUserID came from the connection and is exactly what may be spent. On
// resume and recovery there is no connection: ownerUserID came from
// resumeOwnerUserID, which falls back to Labels["owner"] for rows older than the
// owner_user_id column, and that label is an OS USERNAME written at spawn time.
// Binding a ChatGPT sender to a rafiki user merely because they share that
// username would spend one person's subscription on another person's child, so
// the label is never consulted here: only the stored column counts. An empty
// column means no credential-bound provider works for this child, which is the
// documented degradation (the turn fails with the token source's error) rather
// than a silent borrow.
func credentialOwnerUserID(ownerUserID string, snap *childstore.Snapshot) string {
	if snap != nil {
		return snap.OwnerUserID
	}
	return ownerUserID
}

// warnAppend appends to an optional warning collector under the controller's
// warning mutex, so a runtime build still appending after a startup-probe
// timeout cannot race the spawn's read.
func (c *Controller) warnAppend(out *[]string, ws ...string) {
	if out == nil || len(ws) == 0 {
		return
	}
	c.warningsMu.Lock()
	*out = append(*out, ws...)
	c.warningsMu.Unlock()
}

// warningsCopy returns a snapshot of a warning slice under the same mutex.
func (c *Controller) warningsCopy(out *[]string) []string {
	if out == nil {
		return nil
	}
	c.warningsMu.Lock()
	defer c.warningsMu.Unlock()
	return append([]string(nil), (*out)...)
}

// mcpChainWithModelDefault appends a model declaration's mcp_servers default
// as one more narrowing set when the chain's last set is exactly {"all"}. A
// default that does not parse is ignored: nothing about MCP refuses a spawn.
func mcpChainWithModelDefault(chain [][]string, modelDefault *string) [][]string {
	if len(chain) == 0 || modelDefault == nil {
		return chain
	}
	last := chain[len(chain)-1]
	if len(last) != 1 || last[0] != secrets.LiteralPattern {
		return chain
	}
	raw := strings.TrimSpace(*modelDefault)
	var narrowing []string
	switch raw {
	case "", "none":
		narrowing = []string{}
	case "*", secrets.LiteralPattern:
		return chain
	default:
		for _, part := range strings.Split(raw, ",") {
			p := strings.TrimSpace(part)
			if p == "" || mcpdefs.ValidPattern(p) != nil {
				return chain
			}
			narrowing = append(narrowing, p)
		}
	}
	out := make([][]string, 0, len(chain)+1)
	for _, set := range chain {
		out = append(out, append([]string{}, set...))
	}
	return append(out, narrowing)
}

// spawnAgentRuntimeOptions builds the RuntimeOptions for an agent-kind req on
// the SPAWN path, where there is no stored snapshot yet and the child's owner IS
// the authenticated identity, so it is also the only user whose per-user provider
// credential may be spent.
//
// The name carries the constraint on purpose, because this is the shape that
// already shipped an owner-isolation bug once: an entry point whose safety lives
// only in a comment gets reused from a path the comment did not reach. A resume
// or a recovery has no authenticated identity to work from, so it must NOT call
// this: those paths go Controller.Resume -> resumeClaimed -> agentRunner and
// Controller.RespawnChild -> agentRunner, and agentRunner is the one place that
// calls agentRuntimeOptionsFor with credentialOwnerUserID(ownerUserID, snap),
// which takes the owner from the STORED snapshot column and never from the owner
// label. Start there, not here, or the child's ATTRIBUTION owner (which can come
// from that label) silently becomes the BILLING owner.
func (c *Controller) spawnAgentRuntimeOptions(req protocol.SpawnRequest, childID string, autoResume bool, ownerName, ownerUserID string) (fundi.RuntimeOptions, error) {
	return c.agentRuntimeOptionsFor(req, childID, autoResume, ownerName, ownerUserID, ownerUserID, "")
}

// agentRuntimeOptionsFor builds the RuntimeOptions for an agent-kind req, and is
// split out of agentRunner so a test can assert on the options directly
// (e.g. that Ref/APIKey ended up right) rather than only on whether a Runner
// came back non-nil, which cannot observe either.
//
// ownerUserID and credentialOwner differ on purpose. ownerUserID is the child's
// ATTRIBUTION (conversations, quota, pymodules, presets, the recall identity),
// and on resume/recovery it is best-effort, so a legacy row with no owner column
// resolves it from the owner label. credentialOwner is the user a PER-USER
// PROVIDER CREDENTIAL is spent as, and only a stored, authenticated identity may
// ever fill it: see credentialOwnerUserID. The same id bounds which executors may
// relay an MCP server or a provider (relayServesOwner), because a relay runs with
// its machine's credentials.
//
// argv is built the same way for every spawn path (buildAgentArgv, the single
// source of per-child agent config) and then parsed back with parseAgentFlags
// — see toRuntimeOptions' doc comment for why this is not a hand-written
// SpawnRequest-to-RuntimeOptions mapping.
//
// warnOut is an optional collector for the NON-FATAL diagnostics home
// resolution produced (see home_executor.go). It is variadic so a caller with
// nowhere to surface them (recovery) can leave it out, and so no package-level
// or Controller-level map has to hold them. Controller.Spawn passes a slice and
// publishes it in SpawnResponseData.Warnings; Resume and RespawnChild pass one
// too and log each entry at WARN, the only place a resumed child's warnings can
// surface (it has no live spawn caller to answer).
func (c *Controller) agentRuntimeOptionsFor(req protocol.SpawnRequest, childID string, autoResume bool, ownerName, ownerUserID, credentialOwner, forkFromNodeID string, warnOut ...*[]string) (fundi.RuntimeOptions, error) {
	ro, _, err := c.agentRuntimeOptionsForLaunch(req, childID, autoResume, ownerName, ownerUserID, credentialOwner, forkFromNodeID, warnOut...)
	return ro, err
}

// agentRuntimeOptionsForLaunch is agentRuntimeOptionsFor returning the launch's
// MCP warning window, which the runner's Build closes once BuildRuntime returns.
// A launch that fails before the build drops its window with the returned
// options.
func (c *Controller) agentRuntimeOptionsForLaunch(req protocol.SpawnRequest, childID string, autoResume bool, ownerName, ownerUserID, credentialOwner, forkFromNodeID string, warnOut ...*[]string) (fundi.RuntimeOptions, *mcpLaunchWarn, error) {
	if agentSpawnHasExplicitDB(req.ExtraArgs) {
		return fundi.RuntimeOptions{}, nil, errors.New("--db is not supported for an in-process agent child: the daemon's shared database pool is always used instead; drop --db from ExtraArgs")
	}

	argv := appendDaemonRef(buildAgentArgv(req, childID, c.stateDir), childID)
	f, err := parseAgentFlags(argv[1:]) // argv[0] is the "fundi" subcommand
	if err != nil {
		return fundi.RuntimeOptions{}, nil, fmt.Errorf("agent flags: %w", err)
	}
	// The daemon resolves MCP through MCPSource below, so toRuntimeOptions must
	// not stat <cwd>/.mcp.json on the daemon host for a non-admin user's agent.
	// A non-empty unrelated value skips that default lookup; the resulting
	// RuntimeOptions.MCPConfig is cleared once the source is installed.
	f.mcpConfig = paths.GlobalMCPConfig()
	ro, err := f.toRuntimeOptions(req.Cwd, c.pool, c.execPool != nil, c.providers)
	if err != nil {
		return fundi.RuntimeOptions{}, nil, fmt.Errorf("agent runtime options: %w", err)
	}
	ro.MaxCost = grantedCost(req)
	// This child's own task ledger: every task_* mutation publishes
	// tasks_changed on the child's bus, so a subscriber sees the work as it is
	// recorded. nil on a daemon with no task store keeps BuildRuntime's built-in
	// ledger — the degradation it documents for a pool-less agent. childID is the
	// daemon-stamped id, never a value a tool can name.
	ro.Tasks = c.tasksFor(childID)
	// CurrentMaxCost lets Controller.SetChildBudget's persisted change reach
	// this engine's own live cost guardrail without a restart — see
	// pkg/fundi/engine.go's Engine.effectiveMaxCost. childID is closed over
	// here, not read from any argument, matching every other per-child
	// closure this function builds (ro.OnTurnEnded above, ro.Agents below).
	ro.CurrentMaxCost = func() float64 {
		if snap, ok := c.st.Get(childID); ok {
			return snap.MaxCost
		}
		return ro.MaxCost
	}
	// Halted consults the budget-tree predicate on every ShouldStop check, so
	// a child breached only through an ANCESTOR's subtree budget — or a claude
	// child with no own guardrail call at all — stops working too. childID is
	// closed over here, like CurrentMaxCost above.
	ro.Halted = func() (bool, string) {
		root, halted := c.budgetHalted(childID)
		if !halted {
			return false, ""
		}
		return true, "agent tree budget exhausted on " + root
	}
	// liveRoutingSource makes this child's llm.Client resolve its routing spec on
	// every request: the DECLARED spec (steerable via Controller.SetChildRouting)
	// merged over the routing policy's CURRENT row, so both a steer AND a
	// `rafiki providers route set` edit reach the next request instead of being
	// frozen at spawn. childID is closed over here, like CurrentMaxCost above.
	// This is the single builder for spawn, resume AND startup recovery (see
	// loadChildren), so all three get the live reader.
	ro.RoutingSource = c.liveRoutingSource(childID, f.model, f.routing)

	// The fork node was resolved ONCE, before this call: at spawn from the
	// request, on a resume from the stored record. It is never re-resolved
	// here, and llm.ForkFrom is ignored when the conversation already exists.
	ro.ForkFromNodeID = forkFromNodeID

	// The owner's ChatGPT model directory feeds TWO things from ONE parse: the
	// per-model facts the sender gates its request on (ModelFactsFor reads the
	// entry warmed here) and this child's context window. Reading it BEFORE the
	// senders are built is what makes it one parse: the sender's first Send finds
	// the parse already in memory. Every other provider pays nothing here.
	if dir, modelID := c.ownerChatGPTModels(credentialOwner, ro.Providers, ro.Model); dir != nil {
		// RuntimeOptions.ContextWindow outranks the catalog; its plumbing down to
		// the engine is pinned by pkg/fundi's own end-to-end test, and 0 means
		// "ask the catalog".
		ro.ContextWindow = dir.contextWindow(modelID)
	}

	// A nil *providerCreds must not become a non-nil interface here, or
	// providerSenders would call Available on a nil receiver through it and a
	// typed nil would look like a wired credential store.
	var senderCreds providerSenderCreds
	if c.providerCreds != nil {
		senderCreds = c.providerCreds
	}
	// The child's key source is its own current selection, read on every
	// request, bound to the STORED owner id (credentialOwner) rather than the
	// attribution owner. A controller with no provider-key resolver keeps the
	// legacy nil source.
	var keySource llm.KeySource
	if c.keys != nil {
		keySource = c.keys.SourceForChild(childID, credentialOwner)
	}
	senders, err := providerSenders(ro.Providers, c.execPoolConn, ro.Model, credentialOwner, senderCreds, keySource)
	if err != nil {
		return fundi.RuntimeOptions{}, nil, fmt.Errorf("agent runtime options: %w", err)
	}
	ro.ProviderSenders = senders
	ro.KeySource = keySource

	// The operator's stored tool choice is read live: the child's row when one
	// exists, the spawn request before the first row is written. Applying it
	// here makes every AllowsBuiltin check below and in the caller see it.
	ro.Selection = func() fundi.Selection { return c.currentSelection(childID, &req) }
	ro = ro.WithSelection(ro.Selection())

	// MCP servers resolve through one scope, rebuilt at every source call (the
	// launch, every prompt rebuild and every operator edit). The scope's owner
	// is always the credential owner, never the attribution owner, because a
	// relay or a definition runs with that user's credentials.
	// The source is the only MCP input on this path: clear the config-path
	// fields toRuntimeOptions also fills for the standalone CLI, so a stored
	// --no-mcp cannot skip the source (the chain's empty set already means
	// none, and the source's warnings still surface).
	ro.MCPConfig = ""
	ro.MCPServers = ""
	ro.NoMCP = false
	launchWarn := &mcpLaunchWarn{}
	ro.MCPSource = func(ctx context.Context, env []string, sel fundi.Selection) ([]tools.MCPServer, []string) {
		scope := c.mcpScopeForLaunch(childID, req, credentialOwner, f.model, sel)
		return c.mcpServersFor(ctx, scope, env)
	}
	ro.MCPWarn = func(ws []string) {
		if len(ws) == 0 {
			return
		}
		// The launch build's warnings belong in the spawn or resume response.
		// Every warning after that build has no response to carry it, so it
		// becomes a relaunch warning on the bus: an operator's edit warns
		// without calling MCPSource at all, so a count of source passes cannot
		// tell the two apart.
		if !launchWarn.finished.Load() {
			if len(warnOut) > 0 {
				c.warnAppend(warnOut[0], ws...)
			}
			return
		}
		c.publishRelaunchWarnings(childID, ws)
	}

	// The daemon's ONE shared model catalog, so this child's llm.Client never
	// builds (and OpenRouter-fetches) its own — N in-process children used to
	// mean N model-list fetches and N copies of the same ~MB of models. This
	// is the same instance the proxy face passes via llm.WithCatalog; nil
	// (catalog-less daemon) keeps the client building its own.
	ro.Catalog = c.catalog

	// The daemon's ONE conversation store, so this child's llm.Client opens
	// conversations through the same node cache the proxy face captures into
	// instead of a private one. This is the same instance the face passes via
	// llm.WithConvStore; nil (a Controller built without a pool) keeps the
	// client's own.
	ro.ConvStore = c.convs
	ro.UsageWrite = c.usageWriteHook()

	// Failed upstream calls of this child's llm.Client, counted by class.
	ro.LLMErrors = c.llmErrors

	// The daemon's one provider guard, so an operator ban or a cache ejection
	// reaches this child's OpenRouter requests exactly as it reaches the proxy
	// face's — and the child's turns feed the guard's ejection evidence.
	ro.ProviderGuard = c.providerGuard

	// Tracing, only when this daemon actually runs an observer: main calls
	// EnableTracing once at startup, before any child spawns or recovers, so
	// c.trace is either set for a child's whole life or never.
	// SpanParent reads the observer LIVE rather than capturing a span context,
	// because a child makes many LLM calls per turn and the turn span does not
	// exist yet when this runs. childID is closed over here for the same reason
	// CurrentMaxCost's closure is: it is the daemon-stamped id, never a value
	// the model can influence.
	if c.trace != nil {
		ro.TracerProvider = c.tracerProvider
		ro.SpanParent = func() trace.SpanContext { return c.trace.TurnSpanContext(childID) }
	}

	// Same nil-means-decline guard as Quota above, and for the same reason:
	// c.batcher is a *batch.Batcher, and ro.Batcher an llm.Batcher — a typed
	// nil c.batcher would widen into a NON-nil interface here. SetBatcher
	// refuses a nil pointer at write time, so this assignment can never see
	// one; the explicit nil check keeps the guard true even if a test or a
	// future caller sets the field directly.
	if c.batcher != nil {
		if c.keys != nil {
			ro.Batcher = childBatcher{batcher: c.batcher, keys: c.keys, childID: childID, owner: credentialOwner}
		} else {
			ro.Batcher = c.batcher
		}
	}

	// The single lease-acquisition site. Every agent path — spawn, resume,
	// startup recovery — reaches BuildEngine, so hooking here is what makes the
	// guard cover all of them. Acquiring in loadChildren alone left every
	// spawned and resumed child unfenced.
	ro.OnConversationResolved = func(lctx context.Context, conversationID string) (store.Lease, error) {
		if c.leases == nil || c.daemonID == "" || conversationID == "" {
			return store.Lease{}, nil
		}
		lease, ok, err := c.leases.Acquire(lctx, conversationID, c.daemonID, leaseTTL)
		if err != nil {
			return store.Lease{}, fmt.Errorf("acquire lease for conversation %s: %w", conversationID, err)
		}
		if !ok {
			return store.Lease{}, fmt.Errorf(
				"conversation %s is driven by another daemon; refusing to start a second engine",
				conversationID)
		}
		c.trackLease(childID, lease)
		c.noteConversationID(childID, conversationID)
		// Ownership is established and nothing downstream can yet have
		// marked a row 'sent' for this engine — see
		// resetUnconfirmedOnOwnership's doc comment for why this exact
		// moment, and not recoverOne's later post-resume call, is what
		// avoids a duplicate delivery.
		c.resetUnconfirmedOnOwnership(childID)
		return lease, nil
	}

	// Coordinator-notification seam: the settle path (handleStatusChange)
	// reads this back via settleReason at the moment the child goes idle. An
	// unclean outcome is also written onto the row (LastTurnError) so the
	// operator display state can show it; a clean one writes nothing. No
	// refresh call here: the settle's handleStatusChange runs next and does it.
	ro.OnTurnEnded = func(outcome fundi.TurnOutcome) {
		c.recordTurnOutcome(childID, outcome)
	}

	// req.Env is forwarded-caller-environment, default-on via
	// `rafiki create --forward-env` (cmd/rafiki/cmd_create.go). An in-process
	// child cannot receive a per-goroutine environment (Go has none), so
	// BuildRuntime overlays it onto the daemon's environment into the child's
	// ToolOpts.Env — the environment its tools' subprocesses (bash, MCP) run
	// under. The overlay is per-Command, not os.Setenv: the daemon hosts many
	// children, and a process global would make the last spawner win on
	// duplicated variables and leak one child's forwarded values into
	// another's subprocesses.
	//
	// API keys are deliberately NOT forwarded — the per-spawn key is carried
	// as APIKeyOverride and applied only to the provider the child's model
	// names. Daemon env < forwarded env < explicit key.
	ro.Env = make(map[string]string, len(req.Env))
	for k, v := range req.Env {
		switch k {
		case "ANTHROPIC_API_KEY", "OPENROUTER_API_KEY":
			// Provider keys are NOT forwarded to the child's environment.
			// They are resolved through the provider registry by the daemon,
			// and a per-spawn override travels as req.APIKey below.
		default:
			ro.Env[k] = v
		}
	}

	// An in-process child inherits no environment at all, so req.APIKey - the
	// channel the subprocess path uses via buildEnv's
	// ANTHROPIC_API_KEY/OPENROUTER_API_KEY injection - must be overlaid onto
	// RuntimeOptions directly here, or it is silently dropped and the child
	// either fails (no daemon-env key) or runs on the daemon's own key instead
	// of the caller's. The key lands on the provider the child's MODEL names
	// (Config.APIKeyOverride is keyed off Model), so a forwarded credential
	// can never reach a provider the caller did not address.
	if req.APIKey != "" {
		ro.APIKeyOverride = req.APIKey
	}
	ro.AutoResume = autoResume
	ro.RawTrace = c.rawTrace
	if !req.RecordRequests && !c.rawTraceAll {
		ro.RawTrace = nil
	}
	// Bound to THIS child. Constructed here rather than stored on Controller
	// because the binding is what makes a self id unspoofable — a shared
	// spawner would have to take one as an argument.
	ro.Agents = newControllerSpawner(c, childID)
	// Sandboxes: the same per-child binding rule as the spawner above — the
	// daemon-stamped child id and the owner's NON-admin identity are closed over
	// at construction, never taken as a tool argument. Guarded on the store like
	// the MCP face (newMCPSandboxes): the sandbox verbs need only the sandbox
	// table, so a DB-less daemon declines and the three tools do not materialize
	// rather than advertising verbs that can only error. newControllerSandboxes
	// itself refuses an empty child id, so even a mis-built binding cannot act
	// as an operator.
	if c.sandboxStore != nil {
		ro.Sandboxes = newControllerSandboxes(c, childID, ownerUserID)
	}
	// executor_install/executor_uninstall: the same per-child binding rule again
	// — this child's daemon-stamped id, its owner and the owner's display name
	// are closed over at construction, so a launcher named as a tool argument can
	// only narrow which of THIS lineage's machines runs the ssh. Guarded on the
	// install recipe table for the same reason as Sandboxes: without it the verbs
	// can only answer Unavailable, so they decline instead of materializing.
	if c.installStoreReady() {
		ro.ExecutorInstaller = newExecutorInstallBinding(c, installCaller{
			OwnerUserID: ownerUserID,
			OwnerName:   ownerName,
			ChildID:     childID,
		})
	}
	// executor_list: the same per-child binding rule once more, but guarded on
	// the executor STORE rather than the install recipe table — a listing is a
	// read of the rows plus the pool's health and needs no recipe to answer. The
	// caller is the same one the install binding closes over, so the two can
	// never disagree about whose machines this child may see.
	if c.execStore != nil {
		ro.Executors = newExecutorStatusBinding(c, installCaller{
			OwnerUserID: ownerUserID,
			OwnerName:   ownerName,
			ChildID:     childID,
		})
	}
	// Same binding rule for the child→parent verbs: agent_report and
	// agent_result report from THIS child's position in the tree, through the
	// same hub the Connect verbs run. TopLevel records whether there IS a parent
	// to report to: the tool stays for a top-level agent (as an optional verdict
	// clients surface), but its description, its result text and the
	// Reporting-back prompt section all assume a parent, so those are gated on
	// this. A fresh spawn has no row yet and takes the REQUEST's parent; a
	// resume/recovery reads the stored label — the same split Presets below uses.
	ro.Parent = newParentReporter(c, childID)
	_, parentedInStore := c.st.ParentOf(childID)
	ro.TopLevel = req.ParentChildID == "" && !parentedInStore
	// The schedule tools are bound to THIS child, the same per-child rule as
	// Parent above: the tool methods take no child id. A DB-less daemon has no
	// schedule store, so the four tools decline.
	if c.schedules != nil {
		ro.Schedules = newScheduleBinding(c, childID)
	}
	// The owner's user id, resolved by the caller: owner.UserID at a fresh
	// spawn (from the authenticated caller's users.Identity), and on resume
	// snap.OwnerUserID — or, for rows predating that column, the owner's
	// USERNAME from snap.Labels["owner"] resolved through the users store
	// (resumeOwnerUserID). It drives two things downstream, both per-child:
	// the conversation row's owner_user_id (ro.OwnerUserID -> fundi.Config ->
	// llm.NewConversation) and quota_status's rate-limit snapshot
	// (newControllerQuotaReader below). Both degrade to empty/unattributed
	// rather than guessing when the id is unknown — no evidence beats false
	// evidence, same rule ProviderGuard follows.
	ro.OwnerUserID = ownerUserID
	// The same owner zone cron resolves, so the system prompt's time zone line
	// agrees with the zone a schedule is created in. A failed or unset lookup
	// leaves the line out rather than guessing UTC.
	zoneCtx, cancelZone := context.WithTimeout(c.controlContext(), 5*time.Second)
	ro.TimeZone, _ = c.ownerZoneName(zoneCtx, ownerUserID)
	cancelZone()
	// Bound to the resolved owner, same reasoning: the reader takes no caller
	// id in its methods, so the constructor is the binding — see
	// ro.OwnerUserID above for where the id comes from on each path.
	// Guarded on c.pool != nil, and NOT folded into newControllerQuotaReader
	// itself: that constructor returning a typed-nil *quotaReader
	// would still produce a non-nil tools.QuotaReader interface value here
	// (the classic nil-pointer-in-non-nil-interface trap), which is exactly
	// what would make quota_status materialize on a DB-less daemon and
	// permanently answer "no data captured" — the useless-tool anti-pattern
	// Materialize's nil-decline contract exists to prevent. Only an actual
	// nil assignment to ro.Quota (skipping this line) leaves opts.Quota nil.
	if c.pool != nil {
		ro.Quota = newControllerQuotaReader(c, ownerUserID)
	}
	// Same binding and same guard as Quota above: bound to the resolved owner,
	// refused (left nil) on a DB-less daemon. Kept as a separate `if` block so
	// a future removal of one never touches the other.
	if c.pool != nil {
		ro.Conversations = newControllerConversationReader(c, ownerUserID)
	}
	// Same nil-means-decline family, one more condition: the pymodule store
	// exists independently of c.pool? No -- c.pymoduleStore is built from the
	// same pool, so pool != nil implies store-or-not is decided in main.go;
	// checking both keeps the guard honest on a controller whose fields are
	// set independently in tests. The writer and the inventory are bound to
	// the resolved owner, exactly like Conversations above.
	if c.pool != nil && c.pymoduleStore != nil {
		ro.PyModules = newControllerPyModuleWriter(c, ownerUserID)
		ro.PyModulesInventory = pymoduleInventory(c, ownerUserID)
	}
	// Presets: same nil-means-decline family, in its own `if` block (NOT
	// nested in the pymodule condition) so either store can be removed without
	// touching the other. The binding is per-owner like the adapters above,
	// with the daemon-stamped child id as write attribution: a child that
	// saves a preset stamps written_by_child with its own id, the operator's
	// empty. Only a top-level child authors; a parented one reads
	// (childPresetBinding). The row may not be in the store yet on a fresh
	// spawn, so the request's parent decides there and the stored label on a
	// resume.
	if c.pool != nil && c.presetStore != nil {
		b := newPresetBinding(c, ownerUserID, childID)
		if req.ParentChildID != "" || parentedInStore {
			ro.Presets = childPresetBinding{b}
		} else {
			ro.Presets = b
		}
	}
	// Questions: the same nil-means-decline family and the same fresh-spawn
	// problem as Presets above (the row may not be stored yet), so the REQUEST
	// decides on a spawn and the stored row decides on a resume or a recovery.
	// A parented child is never asking-capable (it asks its coordinator with
	// agent_report), which is what questionServiceForSpawn encodes; this is also
	// the fundi half of "a child credential on Connect gets exactly what the MCP
	// face gives it", whose other half is mcp_face.go.
	ro.Questions = c.questionServiceForSpawn(req, childID, ownerUserID)
	ro.Operator = c.notifierForSpawn(req, childID, ownerUserID)
	// Recall: same nil-means-decline family. The decline is daemon-wide
	// (c.recall == nil), but newRecallBinding itself returns a nil INTERFACE on
	// it, so the guard lives HERE: assigning that typed-nil to ro.Recall would
	// make the interface non-nil and defeat the blueprints' nil-decline — the
	// exact trap the Quota block above documents. The identity is owner-only:
	// a fundi child reads conversations under its owner's scope (agentRuntime
	// has no admin bit to grant more), and memories are always its owner's
	// own.
	if rb := newRecallBinding(c, users.Identity{UserID: ownerUserID}, childID); rb != nil {
		ro.Recall = rb
	}
	ro.Watches = c.memoryWatchesFor(ownerUserID, childID)
	// A child on a daemon with an executor pool gets a boundExecutor, ALWAYS
	// non-nil — selector or not. The selector (possibly empty) narrows where
	// the child may bind, never WHETHER it binds: an empty selector is the
	// caller's effective set (every live executor that admits it — for a
	// top-level MCP spawn that is the whole attested fleet; for a parented
	// spawn the inherited grant has already been copied onto the request), and
	// it must not degrade into "no executor", which is how an MCP-spawned
	// agent ended up running with the entire workspace tier missing and no
	// error anywhere. A daemon with NO pool keeps the toolless in-process
	// posture for lone-developer setups — the pool-nil case below.
	//
	// This bypasses MaterializeAll's `opts.Executor == nil` check, which is a
	// security guard and not a capability check: it is what stops workspace
	// tools running in the daemon process. That is safe only because
	// boundExecutor errors when it cannot resolve and NEVER falls back to
	// in-process execution — see TestBoundExecutorNeverRunsInProcess.
	//
	// Non-nil also means tools[] is identical whether or not an executor is
	// live right now, so a child that starts unbound and acquires an executor
	// later needs no tools[] change and no prompt-cache break.
	var (
		exec     tools.ExecutorClient
		serviceW []string // spawn-time warnings, handed back when the caller wants them
	)
	if c.execPool != nil {
		owner := executorOwner{Name: ownerName, UserID: ownerUserID}
		// binder is the production binder unless a test installed an override:
		// the override is how a test scripts a home bind's refusal or its cause
		// through the controller binder without standing up an executor that
		// provisions — and those two outcomes are what this block decides.
		binder := c.binderFor(req, owner)
		if c.binderForOverride != nil {
			binder = c.binderForOverride(req, owner)
		}
		be := newBoundExecutor(childID, binder)
		snap, rowExists := c.st.Get(childID)
		if rowExists {
			be.homeTools = snap.HomeTools
		}
		if rowExists && snap.WorkspaceProject != nil {
			be.projectExecutor = snap.WorkspaceProject.Executor
			be.projectText = snap.WorkspaceProject.Text
			be.projectLoaded, be.projectPublished, be.projectRestored = true, true, true
		}
		be.onProjectContext = func(project *childstore.WorkspaceProjectContext, switched bool) {
			if err := c.st.Update(childID, func(s *childstore.Session) { s.WorkspaceProject = project }); err == nil {
				if writer, ok := c.children.(childstore.WorkspaceProjectWriter); ok {
					ctx, cancel := context.WithTimeout(c.controlContext(), homeProbeTimeout)
					defer cancel()
					if err := writer.SetWorkspaceProject(ctx, childID, project); err != nil {
						slog.Warn("could not save workspace project snapshot", "child", childID, "error", err)
					}
				}
			}
			if switched && project.Text != "" {
				c.sendSteer(childID, "Project instructions from "+be.binder.DisplayName(project.Executor)+":\n"+project.Text)
			}
		}
		if rowExists {
			be.enableProjectPublication()
		}
		exec = be
		// Retain the binding so a per-call consumer (and the teardown that
		// drops it) has a handle on the child's current binding. Job exits do
		// NOT need it: they are PUSHED over the executor's WatchJobs stream and
		// routed to the child by owner, never polled through this binding.
		c.noteBoundExecutor(childID, be)

		spawnCtx := context.Background()
		reach, reachErr := be.binder.Reachable(childID)
		if reachErr != nil {
			// An unreadable reach is no reach. The diagnostic rides the unbound
			// warning below, so the spawn still starts and says why.
			reach = nil
		}

		// Validate the spawn directory across the admitted set, then select
		// the home and the project context source independently.
		homeID, homeWarnings, homeErr := c.resolveHomeExecutor(spawnCtx, req, be, reach)
		if homeErr != nil {
			// No child row will exist, so nothing would ever release what this
			// binding might still make or report it gone: drop the retained entry
			// (noteBoundExecutor keeps one per executor id) before refusing.
			c.forgetBoundExecutor(childID)
			return fundi.RuntimeOptions{}, nil, homeErr
		}
		serviceW = append(serviceW, homeWarnings...)

		// Eagerly bind the home if the scan has not already bound it.
		// A missing home cwd can fall back because a probe verified the path
		// on another executor. Malformed paths are still refused.
		var (
			homeBound   bool
			homeBindErr error
		)
		if homeID != "" {
			be.setHome(homeID)
			bound, cause, refusal := c.bindHome(spawnCtx, be, homeID)
			if refusal != nil {
				// The home cannot see the child's cwd. No child row exists yet,
				// so nothing would ever release the binding retained above or
				// report the problem to an operator: drop it and refuse.
				c.forgetBoundExecutor(childID)
				return fundi.RuntimeOptions{}, nil, refusal
			}
			homeBound, homeBindErr = bound, cause
			if homeBindErr != nil {
				slog.Warn("home executor could not be bound at spawn; project instructions were not loaded",
					"child", childID, "executor", shortID(homeID), "error", homeBindErr)
			}
			// Recorded AFTER the bind on purpose: a successful provision calls
			// NoteBinding, which REPLACES this child's pre-spawn stash struct
			// (controllerBinder.NoteBinding), so a home recorded before it would
			// be dropped and Spawn would write no rafiki/home-executor label.
			c.noteHomeExecutor(childID, homeID)
		}
		if !homeBound {
			c.markUnbound(childID)
			if len(homeWarnings) == 0 {
				serviceW = append(serviceW, c.unboundWarnings(be, reach, reachErr)...)
			}
		}

		info := c.homeInfo(spawnCtx, req, owner, be, homeID, homeBound, homeBindErr, reach)
		serviceW = append(serviceW, info.Warnings...)

		// A non-nil pointer suppresses reading project context from the
		// daemon's filesystem, even when no executor supplied context.
		project := info.Project
		ro.ProjectContext = &project
		ro.RemoteSkills = info.ProjectSkills
		// The same machine answers a /clear's rebuild, so an instruction edit
		// made since spawn reaches the running agent instead of its next one.
		ro.RefreshProjectContext = be.RefreshProjectContext
		ro.ExecutorTools = info.ExecutorTools
		ro.Workspace = info.Workspace

		ro.RemoteSkillBody = func(ctx context.Context, name string) (string, string, error) {
			return be.SkillBody(ctx, name)
		}
	}

	// The database skills tier, at the OUTER level: it must run whether or
	// not the child has an executor, because an executor-less child is
	// exactly the case this tier exists for.
	if c.skillStore != nil {
		// A slow or unavailable store must not fail a spawn: the child simply
		// gets its on-disk tiers, the same as a daemon with no store at all.
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		rows, err := c.skillStore.List(sctx, false)
		cancel()
		if err != nil {
			slog.Warn("database skills unavailable; child gets on-disk tiers only",
				"child", childID, "error", err)
		} else {
			// List answers with every owner's rows; Resolve keeps the layers
			// THIS child's owner can see and folds them, so an operator's
			// override of a core skill reaches their children AS the override
			// and nobody else's rows are in the inventory at all. Filtering on
			// enabled rows before resolving would break exactly that: a
			// disabled override has to shadow the core row it disables.
			recs := skills.Resolve(rows, ownerUserID)
			metas := make([]skills.SkillMeta, 0, len(recs))
			for _, r := range recs {
				metas = append(metas, r.Meta())
			}
			ro.InlineSkills = metas
		}
		// The closure resolves the row by the ID carried in the meta the model
		// named, never by (namespace, name): a name is unique only within a
		// layer, and the inventory the model was given IS the resolved set, so
		// an id it holds names a row this child was actually offered.
		//
		// A skill with supporting files gets them materialized onto the child's
		// executor — the same machine its workspace tools read — so the body's
		// "Base directory" line points at real files. With no executor, or one
		// not bound yet, the body says so instead: a directory nobody can read
		// is worse than an honest note.
		var materialize skillFileMaterializer
		if be, ok := exec.(*boundExecutor); ok && be != nil {
			materialize = func(ctx context.Context, treeHash string, files []skills.File) (string, bool, error) {
				if _, _, bound := be.Current(); !bound {
					return "", false, nil
				}
				dir, mErr := be.MaterializeSkill(ctx, treeHash, files)
				return dir, mErr == nil, mErr
			}
		}
		ro.InlineSkillBody = inlineSkillBody(c.skillStore, materialize)
	}

	// The dynamic python-modules skill, OUTSIDE the skillStore block: it comes
	// from the pymodule store, not the skills store, and must be advertised
	// whenever a pymodule store exists regardless of what the skills tier did.
	// The body is generated fresh on every skill call (Dynamic), rendered by
	// the same owner-bound inventory wired above.
	if c.pymoduleStore != nil {
		ro.InlineSkills = append(ro.InlineSkills, skills.SkillMeta{
			Namespace:   skills.DefaultNamespace,
			Name:        "python-modules",
			Description: "List your saved reusable Python modules (see pymodule_put, pymodule_get, pymodule_run, pymodule_delete).",
			Dynamic:     true,
		})
	}

	ro.Executor = exec
	// The child's secret resolver, bound to its daemon-stamped id. A nil
	// resolver (a daemon with no executor pool, so no workspace tier and no
	// bash to use a name) leaves every call that names a secret refused rather
	// than run with no environment.
	if exec != nil {
		ro.Secrets = newSecretResolver(c, childID)
	}
	// The owner's scrub set for the daemon-side sources that do not come from an
	// executor response: an MCP server's result, a tool panic, a bash run
	// error. Bound to the child's ATTRIBUTION owner (the same user its secrets
	// resolve for) and NOT gated on exec: a child with no workspace tier still
	// runs the daemon's MCP servers and can still panic a tool.
	//
	// scrubOwnerFunc resolves per call, so a write's invalidation and the TTL
	// reach a child that was spawned before the value existed.
	ro.Scrub = c.scrubOwnerFunc(ownerUserID)
	ro.Notices = c.toolNoticesFor(childID)
	ro.Context = contextService{c, childID}
	// Publish this child's native events onto its own bus. childID is the
	// daemon-stamped id, captured here rather than passed as a parameter to
	// anything the model can influence.
	ro.NativeSink = controllerNativeSink{c: c, childID: childID}
	// Retire the inbox rows behind each frame this child takes into a turn.
	// childID is captured here for the same reason NativeSink captures it: it
	// is the daemon-stamped id, never something the model can influence.
	ro.OnConsumed = func(frameIDs []string) { c.consumeFrames(frameIDs) }

	// Hand the spawn-time warnings to the caller that asked for them. Only a
	// successful build returns them: a refusal carries its own error text, and
	// a warning about a child that never started is noise.
	if len(warnOut) > 0 {
		c.warnAppend(warnOut[0], serviceW...)
	}
	return ro, launchWarn, nil
}

// noSkillFilesNote replaces a skill's supporting files on an agent with nowhere
// to put them. The body still arrives — the instructions are the point — but
// the model is told not to go looking for the files rather than being handed a
// directory that does not exist.
const noSkillFilesNote = "(This skill has supporting files, but this agent has no executor to read them from.)"

// ownerChatGPTModels returns the owner's parsed ChatGPT model directory, and the
// provider-local model id the directory is keyed by, when model names an
// openai-responses-chatgpt provider. Every other case answers (nil, ""): the
// directory is a per-OWNER, per-provider artifact, so a child with no owner, a
// provider of another kind, or a daemon whose credential store is unavailable
// has none, and none of them is an error.
//
// It reads through providerCreds' in-memory parse, so the spawn path pays a
// store read only for the first spawn after a fetch. The daemon's own context is
// deliberate: the answer is a cached directory shared by every spawn of that
// owner, so it must not die with one caller's spawn (a client that disconnects
// mid-spawn would otherwise leave the entry unparsed for the next one).
func (c *Controller) ownerChatGPTModels(owner string, set *providers.Set, model string) (*ownerModels, string) {
	if c == nil || c.providerCreds == nil || owner == "" || model == "" {
		return nil, ""
	}
	set = providersOrDefault(set)
	if set == nil {
		return nil, ""
	}
	p, modelID, err := set.Split(model)
	if err != nil || p.Kind != providers.KindOpenAIResponsesChatGPT {
		return nil, ""
	}
	if ok, _ := c.providerCreds.Available(); !ok {
		return nil, ""
	}
	dir, err := c.providerCreds.ownerModels(c.baseCtx, owner, p.Name)
	if err != nil {
		// A store that cannot answer leaves the child on the catalog's window:
		// degraded, and the turn itself will report the store.
		slog.Warn("provider models: read the owner's model directory failed",
			"owner", owner, "provider", p.Name, "error", err)
		return nil, ""
	}
	return dir, modelID
}

// skillFileMaterializer writes a skill's supporting files onto the machine that
// will read them and returns the directory holding them. ok is false when there
// is nowhere to write them — no executor, or one not bound yet — which is not
// an error: the skill's body says so instead.
type skillFileMaterializer func(ctx context.Context, treeHash string, files []skills.File) (dir string, ok bool, err error)

// inlineSkillBody builds the closure pkg/fundi's skill tool calls when a model
// asks for a database-backed skill.
//
// It resolves the row by the meta's ID rather than by name, because a name is
// unique only within a layer and the inventory the model was given is already
// the resolved set. A skill whose files were materialized comes back with the
// directory holding them; a skill with files and no executor to write them to
// says so in the body. A materialize failure is the tool's error, never a
// silent downgrade to a body whose files are missing.
func inlineSkillBody(store skills.Store, materialize skillFileMaterializer) func(ctx context.Context, s skills.SkillMeta) (body, dir string, err error) {
	return func(ctx context.Context, s skills.SkillMeta) (string, string, error) {
		rec, err := store.Get(ctx, s.ID)
		if err != nil {
			return "", "", err
		}
		if len(rec.Files) == 0 {
			return rec.Body, "", nil
		}
		if materialize != nil {
			dir, ok, err := materialize(ctx, skills.TreeHash(rec.Files), rec.Files)
			if err != nil {
				return "", "", err
			}
			if ok {
				return rec.Body, dir, nil
			}
		}
		return rec.Body + "\n\n" + noSkillFilesNote, "", nil
	}
}

// liveRoutingSource returns the closure a fundi child's llm.Client reads on
// every request (fundi.Config.RoutingSource → llm.WithRoutingSource): the
// child's DECLARED routing spec merged over the routing policy's CURRENT row
// for its model line.
//
// The declared spec is the one stored on the session — the spawn's, its
// preset's and every steer's, which Controller.SetChildRouting rewrites — so a
// steer lands on the NEXT request. The policy is resolved again here on EVERY
// call, never frozen at spawn: `rafiki providers route set` is an operator's
// live fix for a broken provider or setting, and it must reach a child that is
// already running (a changed sort, a new exclude). Declarations win per key;
// the policy fills the gaps and its data flags/exclusions are monotone
// (routing.Spec.Merge).
//
// model is the applied, provider-qualified model id the child was launched
// with ("openrouter/~z-ai/glm-flash-latest"), translated once through the same
// helper the spawn used so both resolve the same policy line. The fallback
// spawnRouting is used when the row is gone, the stored spec is empty, or it
// no longer parses.
//
// The string→Spec parse is cached, so an unchanged value is not re-parsed on
// every request, and the fallback warnings are emitted once per failure mode,
// never per request. The mutex makes concurrent reads (a retrying/streaming
// client) and a racing steer safe.
func (c *Controller) liveRoutingSource(childID, model, spawnRouting string) func() routing.Spec {
	spawnSpec, spawnErr := routing.ParseSpec(spawnRouting)
	if spawnErr != nil {
		// spawnRouting is empty or unparseable: fall back to the zero spec. This
		// is the same shape the once-parsed Routing would have had, and it is
		// logged once here rather than on every request.
		slog.Warn("child has no parseable spawn-time routing spec; using the default",
			"child", childID, "spec", spawnRouting, "error", spawnErr)
		spawnSpec = routing.Spec{}
	}

	var (
		mu        sync.Mutex
		lastStr   string
		lastSpec  routing.Spec
		warnedRow bool
		warnedBad bool
	)
	return func() routing.Spec {
		mu.Lock()
		defer mu.Unlock()

		declared := spawnSpec
		if snap, ok := c.st.Get(childID); ok {
			switch snap.Routing {
			case "":
				// The row declares nothing: the spawn-time spec (normally empty
				// too — this is the fallback slot) stands, and the policy fills
				// everything it leaves unset.
			case lastStr:
				declared = lastSpec
			default:
				spec, err := routing.ParseSpec(snap.Routing)
				if err != nil {
					// Corruption only: keep the last GOOD stored spec rather
					// than the original spawn spec, so a steer that parsed
					// succeeds is not discarded by a later bad write.
					if lastStr != "" {
						declared = lastSpec
					}
					if !warnedBad {
						warnedBad = true
						slog.Warn("child's stored routing spec does not parse; keeping the last good spec",
							"child", childID, "spec", snap.Routing, "error", err)
					}
				} else {
					lastStr = snap.Routing
					lastSpec = spec
					declared = spec
				}
			}
		} else if !warnedRow {
			warnedRow = true
			slog.Warn("child row missing while resolving live routing; using the spawn-time spec",
				"child", childID)
		}
		return declared.Merge(c.routingPolicySpec(model))
	}
}

type controllerNativeSink struct {
	c       *Controller
	childID string
}

func (s controllerNativeSink) Publish(ev *rafikiv1.Event) {
	s.PublishMessageRef(ev, eventlog.MessageRef{})
}

func (s controllerNativeSink) PublishMessageRef(ev *rafikiv1.Event, ref eventlog.MessageRef) {
	ev.ChildId = s.childID
	if s.c.canReferenceEvent(s.childID, ev, ref) {
		// The fundi emitter renders the callback content, not a DB decode.
		// A matched existing node or a codec normalization can differ.
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		replayed, err := s.c.Resolve(ctx, s.childID, ref, ev.Ts.AsTime(), eventlog.TypeName(ev))
		cancel()
		if err != nil || !proto.Equal(ev, replayed) {
			ref = eventlog.MessageRef{}
		}
	}
	s.c.publishEventWithRef(s.childID, ev, ref)
	if b := ev.GetCompactionBoundary(); b != nil {
		s.c.observeCompactBoundary(s.childID, b)
	}
}

// toRuntimeOptions converts parsed agent flags into the options an in-process
// engine needs. cwd is explicit because the daemon's working directory is never
// the child's. pool is the daemon's shared pool; a nil pool means an in-memory
// conversation.
//
// This is the only flags-to-options mapping. The daemon builds argv with
// buildAgentArgv and parses it back rather than populating RuntimeOptions
// directly, so ExtraArgs and last-flag-wins behave identically for both
// execution models and no field can be dropped on one path only.
//
// f.db (--db / $RAFIKI_DB) is deliberately NOT read here: the daemon
// owns one shared pool for every in-process child, passed in as pool, and
// f.db's own default is sourced from the same env var the daemon used to open
// that pool in the first place - so silently ignoring it is correct, not lossy.
// agentRuntimeOptionsFor rejects an explicit --db in req.ExtraArgs before this is
// ever reached, so a caller who deliberately asked for a different database
// learns it was refused rather than discovering later their DSN was ignored.
func (f agentFlags) toRuntimeOptions(cwd string, pool *pgxpool.Pool, hasExecutor bool, prov *providers.Set) (fundi.RuntimeOptions, error) {
	thinkingBudget, err := fundi.ThinkingBudgetFor(f.thinking)
	if err != nil {
		return fundi.RuntimeOptions{}, err
	}

	// Mirror runAgent's MCP asymmetry: an explicit --mcp-config that does not
	// exist is an error (BuildRuntime raises it), while an absent defaulted
	// <cwd>/.mcp.json is skipped by passing an empty path.
	mcpPath := resolveMCPConfig(f.mcpConfig, cwd)
	if f.mcpConfig == "" {
		if _, statErr := os.Stat(mcpPath); statErr != nil {
			mcpPath = ""
		}
	}

	lspPath := effectiveLSPConfig(f.lspConfig, cwd)

	effectiveProv := providersOrDefault(prov)
	defaults, _ := resolveModelDefaults(effectiveProv, f.model)
	skillsVal, noSkills := resolveAllowlistOption(f.skills, f.noSkills, defaults.Skills)
	mcpServersVal, noMCP := resolveAllowlistOption(f.mcpServers, f.noMCP, defaults.MCPServers)
	prefillEntries, err := prefillFromFlag(f.prefill)
	if err != nil {
		return fundi.RuntimeOptions{}, err
	}

	return fundi.RuntimeOptions{
		Model:                f.model,
		ThinkingBudget:       thinkingBudget,
		MaxOutputTokens:      f.maxOutputTokens,
		SystemPromptOverride: f.systemPrompt,
		AppendSystemPrompt:   f.appendSystemPrompt,
		Prefill:              prefillEntries,
		Cwd:                  cwd,
		Ref:                  f.ref,
		Name:                 f.name,
		SpillDir:             f.spillDir,
		SkillsDirs:           assembleSkillDirs(cwd, f.skillsDir, hasExecutor),
		Skills:               skillsVal,
		NoSkills:             noSkills,
		Tools:                f.tools,
		NoBuiltinTools:       f.noBuiltinTools,
		// The child's declared routing spec, carried verbatim into
		// RuntimeOptions.Routing (→ Config.Routing → llm.WithRouting).
		// agentRuntimeOptionsFor adds RuntimeOptions.RoutingSource, which overrides
		// this static value with the declared spec merged over the LIVE routing
		// policy (so a policy edit reaches a running child).
		Routing:            f.routing,
		NoContextFiles:     f.noContextFiles,
		ContextFilesBudget: defaults.ContextFilesTokens,
		MCPConfig:          mcpPath,
		MCPServers:         mcpServersVal,
		NoMCP:              noMCP,
		LSPConfig:          lspPath,
		FakeTurns:          f.fakeTurns,
		Providers:          effectiveProv,
		Pool:               pool,
		RTK:                bashRTKValue(f.bashRTK),
		ToolsWeb:           toolsWebValue(f.toolsWeb, f.toolsWebSet),
		NoLSP:              f.noLSP || paths.Get(paths.LSPDisable) == "1",
	}, nil
}

// recordTurnOutcome stores a turn's outcome for the settle-reason seam and,
// when the turn did not end cleanly, records why on the child's row so the
// operator display state can surface it (computeDisplayState reads
// LastTurnError as "failed"). A clean outcome writes nothing to the row: there
// is no error to show, and the next turn's start (handleStatusChange) clears
// any stale value. The row write is best-effort, warned and not returned, the
// same contract SetResult uses — the in-memory store still holds the value.
func (c *Controller) recordTurnOutcome(childID string, outcome fundi.TurnOutcome) {
	c.turnOutcomes.set(childID, outcome)
	if outcome.Clean {
		return
	}
	if err := c.st.Update(childID, func(s *childstore.Session) {
		s.LastTurnError = turnErrorText(outcome)
	}); err != nil {
		slog.Warn("record turn error", "childId", childID, "error", err)
		return
	}
	if err := c.writeRecord(childID); err != nil {
		// The session holds the value; the row write is the durability half.
		// Warn, don't fail: the next ordinary writeRecord carries it.
		slog.Warn("persist turn error", "childId", childID, "error", err)
	}
}

// turnErrorText is the one-line reason an unclean turn stopped: the concrete
// error when there is one, otherwise the guardrail's limit reason.
func turnErrorText(o fundi.TurnOutcome) string {
	if o.Err != nil {
		return o.Err.Error()
	}
	return o.LimitReason
}
