// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/connectapi"
	"go.graveland.dev/rafiki/pkg/fundi"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/inject"
	"go.graveland.dev/rafiki/pkg/pins"
	"go.graveland.dev/rafiki/pkg/presets"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/server"
)

// LOST is the operator-directed safe default: credentials were unavailable
// and no Claude Code compaction session was run.
const reinjectActivePins = true

var errPinClaim = errors.New("pins: caller's open child claim is unavailable")

func (c *Controller) pinPolicy(childID, owner string, memoryRead bool) pins.Policy {
	return pins.Policy{
		Check: func(ctx context.Context, text string) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if c.refuseSecretInput(owner, text) != nil {
				return pins.ErrSecret
			}
			return nil
		},
		CheckMemoryAccess: func(context.Context) error {
			if !memoryRead || owner == "" || c.recall == nil || c.recall.st == nil {
				return fmt.Errorf("pins: memory read capability required")
			}
			return nil
		},
		ResolveMemory: func(ctx context.Context, pin pins.Pin) (string, string, error) {
			read := newRecallBinding(c, recallOwner(&server.Identity{UserID: owner, Via: server.ProvenanceChildToken}), childID)
			m, err := read.MemoryGet(ctx, pin.Path)
			if errors.Is(err, recall.ErrNotFound) || errors.Is(err, recall.ErrProtectedMemory) {
				return "", "memory unavailable", nil
			}
			if err != nil {
				return "", "", err
			}
			// Metadata is not rendered, but a new pin must not admit a currently
			// secret memory body, path or pin reason (policy checks all three).
			return m.Body, "", nil
		},
	}
}

func pinFailure(err error) error {
	switch {
	case errors.Is(err, pins.ErrLaunchLimit):
		return fmt.Errorf("pins: launch history is full; reconcile uncertain launches before retrying: %w", pins.ErrLaunchLimit)
	case errors.Is(err, pins.ErrSecret):
		return pins.ErrSecret
	case errors.Is(err, pins.ErrInvalid):
		return pins.ErrInvalid
	case errors.Is(err, pins.ErrNotFound):
		return pins.ErrNotFound
	case errors.Is(err, pins.ErrLimit):
		return fmt.Errorf("pins: pin budget exceeded; remove pins or shorten pinned text or memories: %w", pins.ErrLimit)
	default:
		return errors.New("pins: could not safely read, write or render pins (check memory access and availability)")
	}
}

func (c *Controller) spawnPinBatch(ctx context.Context, req protocol.SpawnRequest, preset *presets.Record, childID, owner, fork string) (bool, error) {
	var batch []pins.AdmissionPin
	add := func(specs []protocol.PinSpec, origin pins.AdmissionOrigin) {
		for _, spec := range specs {
			p := pins.Pin{Kind: pins.KindText, Body: spec.Text, Path: spec.MemoryPath, Why: spec.Why}
			if spec.MemoryPath != "" {
				p.Kind = pins.KindMemory
			}
			batch = append(batch, pins.AdmissionPin{Pin: p, Origin: origin})
		}
	}
	add(req.Pins, pins.OriginSpawn)
	if preset != nil {
		add(preset.Pins, pins.OriginPreset)
	}
	if fork != "" && c.pins == nil && c.pool != nil {
		var hasPins bool
		if err := c.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM conversations.child_pin WHERE child_id=$1 AND deleted_at IS NULL)`, fork).Scan(&hasPins); err != nil || hasPins {
			return false, errors.New("pins: fork requires the durable pin store")
		}
	}
	if fork != "" && c.pins != nil {
		rows, err := c.pins.List(ctx, fork)
		if err != nil {
			return false, pinFailure(err)
		}
		for _, row := range rows {
			batch = append(batch, pins.AdmissionPin{Pin: row, Origin: pins.OriginFork})
		}
	}
	if len(batch) == 0 {
		return false, nil
	}
	if c.pins == nil {
		return false, errors.New("pins: spawn requires the durable pin store")
	}
	if req.Kind != protocol.KindFundi && req.Kind != protocol.KindClaude {
		return false, errors.New("pins: only fundi and claude children can receive pins")
	}
	_, err := c.pins.AddAll(ctx, childID, owner, batch, c.pinPolicy(childID, owner, c.spawnPinMemoryRead(req, childID)))
	if err != nil {
		return true, pinFailure(err)
	}
	return true, nil
}

func (c *Controller) spawnPinMemoryRead(req protocol.SpawnRequest, childID string) bool {
	switch req.Kind {
	case protocol.KindClaude:
		return c.claudeMCPEnabled(req.Kind)
	case protocol.KindFundi:
		argv := appendDaemonRef(buildAgentArgv(req, childID, c.stateDir), childID)
		flags, err := parseAgentFlags(argv[1:])
		if err != nil {
			return false
		}
		// A fork carries its source's edited selection on the request, so apply
		// it before the memory_get check.
		ro := fundi.RuntimeOptions{Tools: flags.tools, NoBuiltinTools: flags.noBuiltinTools}
		ro = ro.WithSelection(fundi.Selection{Tools: setPtr(req.ToolSet)})
		return ro.AllowsBuiltin("memory_get")
	default:
		return false
	}
}

// pinMemoryReadNow reports whether snap's agent may read the owner's memory
// now. A claude child may when recall is wired; a fundi child may when its
// current tool selection allows memory_get, which an operator's edit changes,
// with the row's extra_args flags (--tools, --no-builtin-tools) applied beneath
// that selection, exactly as the launch reads them.
func (c *Controller) pinMemoryReadNow(snap childstore.Snapshot) bool {
	if c.recall == nil {
		return false
	}
	if snap.Kind == protocol.KindClaude {
		return true
	}
	req := resumeRequestFromSnapshot(snap, "")
	req.ToolSet = snap.ToolSet
	return c.spawnPinMemoryRead(req, snap.ChildID)
}

// pinMemoryReadFunc is pinMemoryReadNow read live from the child's row, so a
// mounted MCP face follows an edit without being rebuilt.
func (c *Controller) pinMemoryReadFunc(childID string) func() bool {
	return func() bool {
		snap, ok := c.st.Get(childID)
		if !ok {
			return false
		}
		return c.pinMemoryReadNow(snap)
	}
}

func (c *Controller) discardFreshPins(childID string) {
	if c.pool == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(c.controlContext()), 3*time.Second)
	defer cancel()
	if _, err := c.pool.Exec(ctx, `DELETE FROM conversations.child_pin WHERE child_id=$1`, childID); err != nil {
		warnDBFailure("discard refused spawn's pending pins", err, "childId", childID)
	}
}

type pinService struct {
	c              *Controller
	childID, owner string
	// memoryRead is asked at each use: it follows the agent's current tool
	// selection, so an operator's edit applies without a relaunch.
	memoryRead func() bool
}

var _ tools.PinService = pinService{}

// canMemoryRead reports whether the agent may read the owner's memory now.
func (s pinService) canMemoryRead() bool {
	return s.memoryRead != nil && s.memoryRead()
}

func (s pinService) open(ctx context.Context) error {
	if s.c.pool == nil || s.c.daemonID == "" || s.c.pins == nil {
		return errPinClaim
	}
	var owned bool
	err := s.c.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM conversations.child WHERE child_id=$1 AND daemon_id=$2 AND coalesce(owner_user_id::text,'')=$3 AND closed_at IS NULL)`, s.childID, s.c.daemonID, s.owner).Scan(&owned)
	if err != nil || !owned {
		return errPinClaim
	}
	return nil
}

func (s pinService) checked(ctx context.Context, text string) (string, error) {
	if s.c.refuseSecretInput(s.owner, text) != nil {
		return "", pins.ErrSecret
	}
	if err := s.open(ctx); err != nil {
		return "", err
	}
	return text, nil
}

func (s pinService) Pin(ctx context.Context, text, path, why string) (tools.PinResult, error) {
	if (text == "") == (path == "") || strings.TrimSpace(why) == "" {
		return tools.PinResult{}, pins.ErrInvalid
	}
	if err := s.open(ctx); err != nil {
		return tools.PinResult{}, err
	}
	p := pins.Pin{ChildID: s.childID, OwnerUserID: s.owner, Source: pins.SourceAgent, Kind: pins.KindText, Body: text, Path: path, Why: why}
	if path != "" {
		p.Kind = pins.KindMemory
	}
	p, err := s.c.pins.Add(ctx, p, s.c.pinPolicy(s.childID, s.owner, s.canMemoryRead()))
	if err != nil {
		if errors.Is(err, pins.ErrLimit) {
			return tools.PinResult{}, fmt.Errorf("pins: prospective pin budget exceeded; inherited or grown memory can exceed the undemoted budget even when the displayed projection fits. Remove pins or shorten the memory: %w", pins.ErrLimit)
		}
		return tools.PinResult{}, pinFailure(err)
	}
	out, err := s.checked(ctx, fmt.Sprintf("Pin %s saved as pending. It takes effect when the system prompt is refreshed or relaunched.", p.ID))
	if err != nil {
		return tools.PinResult{}, err
	}
	return tools.PinResult{ID: p.ID, Text: out}, nil
}

func (s pinService) Unpin(ctx context.Context, id string) (string, error) {
	if err := s.open(ctx); err != nil {
		return "", err
	}
	if err := s.c.pins.Delete(ctx, s.childID, id); err != nil {
		return "", pinFailure(err)
	}
	return s.checked(ctx, "Pin removed from the pending set. This does not change the running system prompt until refresh or relaunch. After Claude's own compaction, any redelivery uses only the remaining live pins.")
}

func (s pinService) List(ctx context.Context) (string, error) {
	if err := s.open(ctx); err != nil {
		return "", err
	}
	policy := s.c.pinPolicy(s.childID, s.owner, s.canMemoryRead())
	rows, err := s.c.pins.List(ctx, s.childID)
	if err != nil {
		return s.checked(ctx, "Pins withheld: pending content could not be checked.")
	}
	var b strings.Builder
	ids := make(map[string]bool)
	membershipKnown := false
	gen, hist, err := s.c.pins.LoadActive(ctx, s.childID)
	witness, _ := s.c.pinWitnesses.Load(s.childID)
	switch {
	case err != nil || gen == "" || witness != gen:
		b.WriteString("Active pins: unknown (no verified running generation).\n")
	default:
		checked, err := policy.Recheck(ctx, hist)
		if c := s.c; c.refuseSecretInput(s.owner, gen) != nil {
			err = pins.ErrSecret
		}
		switch {
		case err != nil || checked.Withheld || hist.Withheld:
			if hist.Withheld {
				b.WriteString("Active pins: withheld at launch; membership unknown.\n")
			} else {
				b.WriteString("Active pins: withheld from display; historical membership not shown.\n")
			}
		default:
			membershipKnown = true
			if len(checked.Entries) == 0 {
				b.WriteString("Active pins: confirmed empty.\n")
			} else {
				fmt.Fprintf(&b, "Active pins: confirmed; %d historical bytes (display may be redacted).\n%s\n", len(hist.Section()), checked.Section())
			}
			for _, e := range checked.Entries {
				if e.Pin.ID != "" {
					ids[e.Pin.ID] = true
				} else {
					membershipKnown = false
				}
			}
		}
	}
	launch, err := policy.BuildLaunch(ctx, rows)
	if err != nil || launch.Snapshot().Withheld {
		b.WriteString("Pending pins: withheld; membership and budget not shown.")
	} else {
		live := launch.Snapshot()
		fmt.Fprintf(&b, "Live set: %d/%d pins, %d rendered bytes used, %d rendered bytes remaining.\n", len(live.Entries), pins.MaxPins, len(live.Section()), pins.MaxRenderedBytes-len(live.Section()))
		if !membershipKnown {
			b.WriteString("Pending membership: unknown.\n")
			b.WriteString(live.Section())
		} else {
			var pending []pins.RenderedPin
			for _, e := range live.Entries {
				if !ids[e.Pin.ID] {
					pending = append(pending, e)
				}
			}
			// Use the full checked live projection only for comparison/display, never
			// as a replacement for the confirmed historical prompt above.
			for _, e := range pending {
				if e.Pin.ID != "" {
					fmt.Fprintf(&b, "Pending pin %s\n%s\n", e.Pin.ID, e.Text)
				} else {
					b.WriteString("Pending membership: unknown (redacted pin identifier).\n")
				}
			}
		}
	}
	out, err := s.checked(ctx, b.String())
	if errors.Is(err, pins.ErrSecret) {
		return s.checked(ctx, "Pins withheld: the presentation could not be safely displayed.")
	}
	return out, err
}

func (c *Controller) preparePinLaunch(ctx context.Context, id, owner string, memoryRead bool) (pins.Launch, error) {
	rows, err := c.pins.List(ctx, id)
	if err != nil {
		return pins.Launch{}, pinFailure(err)
	}
	launch, err := c.pinPolicy(id, owner, memoryRead).BuildLaunch(ctx, rows)
	if err != nil {
		return pins.Launch{}, pinFailure(err)
	}
	return launch, nil
}

func (c *Controller) stagePinLaunch(ctx context.Context, id, generation string, launch pins.Launch) error {
	if err := c.pins.SaveLaunch(ctx, id, c.daemonID, generation, launch); err != nil {
		return pinFailure(err)
	}
	return nil
}

// stageCheckedPinLaunch returns no witness candidate when there is nothing to
// record, or when a checked replacement cannot be recorded at the history cap.
// Even an empty projection must be staged if history exists: a positively
// installed empty snapshot supersedes the previous active set after unpin.
func (c *Controller) stageCheckedPinLaunch(ctx context.Context, id, generation string, launch pins.Launch, replacement bool) (string, error) {
	if launch.Snapshot().Section() == "" {
		ids, err := c.pins.ListLaunchIDs(ctx, id, "")
		if err != nil {
			return "", pinFailure(err)
		}
		if len(ids) == 0 {
			return "", nil
		}
	}
	if err := c.stagePinLaunch(ctx, id, generation, launch); err != nil {
		// SaveLaunch checked the open daemon claim before testing the cap. The
		// rejected ID cannot have been saved; do not evict or activate anything.
		if replacement && errors.Is(err, pins.ErrLaunchLimit) {
			return "", nil
		}
		return "", err
	}
	return generation, nil
}

func newPinGeneration() string { return uuid.NewString() }

// Do not delete a durable pointer on an ambiguous replacement. Display only
// a generation this daemon positively witnessed, never merely LoadActive.
func (c *Controller) confirmPinLaunch(id, generation string, retirePrior bool) {
	// Installation is known, but a failed activation must not leave the old
	// snapshot looking current. Durable history remains for reconciliation.
	previousWitness, _ := c.pinWitnesses.LoadAndDelete(id)
	ctx, cancel := context.WithTimeout(context.WithoutCancel(c.controlContext()), 3*time.Second)
	defer cancel()
	var prior string
	if err := c.pool.QueryRow(ctx, `SELECT coalesce(active_pin_launch_id,'') FROM conversations.child WHERE child_id=$1 AND daemon_id=$2 AND closed_at IS NULL`, id, c.daemonID).Scan(&prior); err != nil {
		return
	}
	if err := c.pins.ActivateLaunch(ctx, id, c.daemonID, prior, generation); err != nil {
		return
	}
	c.pinWitnesses.Store(id, generation)
	if stopped, ok := c.pinStopped.Load(id); ok && stopped != generation {
		if _, err := c.pins.RetireLaunches(ctx, id, c.daemonID, time.Time{}, []string{stopped.(string)}); err == nil {
			c.pinStopped.CompareAndDelete(id, stopped)
		}
	}
	if retirePrior && prior != "" && prior != generation && previousWitness == prior {
		if _, err := c.pins.RetireLaunches(ctx, id, c.daemonID, time.Time{}, []string{prior}); err != nil {
			warnDBFailure("retire superseded pin launch", err, "childId", id)
		}
	}
}

func (c *Controller) queueClaudePins(id string) {
	if c.pins == nil {
		return
	}
	c.queueToolNoticeRender(id, inject.KindPins, func(ctx context.Context) (string, error) {
		snap, ok := c.st.Get(id)
		if !ok {
			return "", errPinClaim
		}
		service := pinService{c, id, snap.OwnerUserID, fixedCapability(c.claudeMCPEnabled(snap.Kind))}
		if err := service.open(ctx); err != nil {
			return "", err
		}
		// LOST deliberately uses all live pins. Never infer empty membership from
		// an unknown or withheld historical generation.
		launch, err := c.preparePinLaunch(ctx, id, snap.OwnerUserID, service.canMemoryRead())
		if err != nil {
			return "", err
		}
		projection := launch.Snapshot()
		text := projection.Section()
		if !reinjectActivePins && !projection.Withheld {
			historicID, historic, err := c.pins.LoadActive(ctx, id)
			witness, _ := c.pinWitnesses.Load(id)
			// An uncertain/withheld membership cannot prove that any pin is
			// already in context. Retain all checked live entries in that case.
			if err == nil && historicID != "" && witness == historicID && !historic.Withheld {
				checked, err := c.pinPolicy(id, snap.OwnerUserID, service.canMemoryRead()).Recheck(ctx, historic)
				known := err == nil && !checked.Withheld
				active := make(map[string]bool, len(checked.Entries))
				for _, e := range checked.Entries {
					if e.Pin.ID == "" {
						known = false
					}
					active[e.Pin.ID] = true
				}
				if known {
					var pending []string
					for _, e := range projection.Entries {
						if e.Pin.ID != "" && !active[e.Pin.ID] {
							pending = append(pending, e.Text)
						}
					}
					text = strings.Join(pending, "\n\n")
				}
			}
		}
		if text != "" {
			envelope, err := inject.Render(inject.KindPins, text)
			if err != nil {
				return "", err
			}
			if err := c.refuseSecretInput(snap.OwnerUserID, envelope); err != nil {
				return "", err
			}
		}
		if err := service.open(ctx); err != nil {
			return "", err
		}
		return text, nil
	})
}

func spawnPinsError(err error) error {
	return &connectapi.ControllerError{Code: protocol.ErrInvalidArgs, Message: err.Error(), Err: err}
}

func setLaunchPinBlocks(req *protocol.SpawnRequest, launch pins.Launch) {
	s := launch.Snapshot()
	req.PinsOperatorBlock, req.PinsAgentBlock = s.Operator, s.Agent
}

func isPinAgent(s childstore.Snapshot) bool {
	return !s.Native && (s.Kind == protocol.KindFundi || s.Kind == protocol.KindClaude)
}

func (c *Controller) claudeExecutorRoutedFor(kind string) bool {
	return kind == protocol.KindClaude && c.claudeExecutorRouted()
}

func (c *Controller) stageLocalClaudePins(ctx context.Context, req *protocol.SpawnRequest, id, owner string, mcp, replacement bool) (string, error) {
	if c.pins == nil {
		return "", nil
	}
	launch, err := c.preparePinLaunch(ctx, id, owner, mcp)
	if err != nil {
		return "", err
	}
	candidate := newPinGeneration()
	generation, err := c.stageCheckedPinLaunch(ctx, id, candidate, launch, replacement)
	if err != nil {
		c.retireUnsentPinLaunch(id, candidate)
		return "", err
	}
	setLaunchPinBlocks(req, launch)
	c.pinWitnesses.Delete(id)
	return generation, nil
}

func (c *Controller) retireUnsentPinLaunch(id, generation string) {
	if generation == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(c.controlContext()), 3*time.Second)
	defer cancel()
	if _, err := c.pins.RetireLaunches(ctx, id, c.daemonID, time.Time{}, []string{generation}); err != nil {
		warnDBFailure("retire unsent pin launch", err, "childId", id)
	}
}

func (c *Controller) notePinExit(id string, abandoned bool) {
	if c.pins == nil {
		return
	}
	gen, ok := c.pinWitnesses.LoadAndDelete(id)
	snap, present := c.st.Get(id)
	if ok && present && !abandoned && !childstore.IsDaraja(snap.Labels) {
		c.pinStopped.Store(id, gen)
	}
}

func (c *Controller) retireClosedPinLaunch(id string) {
	if c.pins == nil {
		return
	}
	gen, ok := c.pinStopped.Load(id)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(c.controlContext()), 3*time.Second)
	defer cancel()
	var closedAt time.Time
	if err := c.pool.QueryRow(ctx, `SELECT closed_at FROM conversations.child WHERE child_id=$1 AND daemon_id=$2 AND closed_at IS NOT NULL`, id, c.daemonID).Scan(&closedAt); err != nil {
		return
	}
	if _, err := c.pins.RetireLaunches(ctx, id, c.daemonID, closedAt, []string{gen.(string)}); err != nil {
		warnDBFailure("retire stopped pin launch", err, "childId", id)
		return
	}
	c.pinStopped.CompareAndDelete(id, gen)
}
