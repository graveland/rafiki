// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/pins"
	"go.graveland.dev/rafiki/pkg/pinsdb"
	"go.graveland.dev/rafiki/pkg/presets"
	"go.graveland.dev/rafiki/pkg/presetsdb"
	"go.graveland.dev/rafiki/pkg/providers"
	"go.graveland.dev/rafiki/pkg/users"

	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/secrets"
	"go.graveland.dev/rafiki/pkg/server"
)

func mountedPinTools(t *testing.T, c *Controller, id, owner string) func(string, string) (string, bool) {
	t.Helper()
	face := newMCPFace(discardLogger(), nil, "test")
	face.SetController(c)
	const token = "pin-test-secret-child"
	auth := server.NewUserTokenAuth(&mcpStubUsers{}, "pin-test-secret", 0)
	auth.SetChildTokenLookup(func(got string) (string, string, bool) { return id, owner, got == token })
	mux := http.NewServeMux()
	h := &server.Handler{}
	h.MCPPath, h.MCP = face.Routes()
	h.Mount(mux, auth.Middleware)
	sid := mcpHandshake(t, mux, token)
	return func(name, args string) (string, bool) {
		t.Helper()
		_, _, msgs := mcpPost(t, mux, sid, token, fmt.Sprintf(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":%q,"arguments":%s}}`, name, args))
		return mcpResultText(t, msgs, 3)
	}
}

func TestPinServiceMountedClaimsAndHistory(t *testing.T) {
	a := assert.NewAborting(t)
	f, id := usageFixture(t)
	c := f.ctrl
	c.pins = pinsdb.New(f.pool)
	call := mountedPinTools(t, c, id, f.owner)
	successful := func(name, args string) string {
		t.Helper()
		text, err := call(name, args)
		a.False(err, text)
		return text
	}
	a.StrContains(successful("pins", `{}`), "Active pins: unknown")
	empty, err := c.preparePinLaunch(t.Context(), id, f.owner, false)
	a.NoError(err)
	gen := newPinGeneration()
	a.NoError(c.stagePinLaunch(t.Context(), id, gen, empty))
	c.confirmPinLaunch(id, gen, false)
	a.StrContains(successful("pins", `{}`), "Active pins: confirmed empty")
	for _, args := range []string{`{"text":"x","memory":"a","why":"test"}`, `{"text":"x"}`, `{"memory":"private","why":"test"}`} {
		_, isErr := call("pin", args)
		a.True(isErr)
	}
	src := &fakeScrubSource{values: []secrets.ScrubValue{scrubValue()}}
	c.secrets.scrubSources = []secrets.ScrubSource{src}
	c.invalidateOwnerScrubber(f.owner)
	text, isErr := call("pin", fmt.Sprintf(`{"text":%q,"why":"test"}`, scrubSecret))
	a.True(isErr)
	a.NotStrContains(text, scrubSecret)
	a.StrContains(successful("pin", `{"text":"safe persisted note","why":"test"}`), "pending")
	rows, err := c.pins.List(t.Context(), id)
	a.NoError(err)
	a.Len(rows, 1)
	a.StrContains(successful("pins", `{}`), "rendered bytes remaining")
	launch, err := c.preparePinLaunch(t.Context(), id, f.owner, false)
	a.NoError(err)
	gen = newPinGeneration()
	a.NoError(c.stagePinLaunch(t.Context(), id, gen, launch))
	c.confirmPinLaunch(id, gen, true)
	successful("unpin", fmt.Sprintf(`{"id":%q}`, rows[0].ID))
	a.StrContains(successful("pins", `{}`), "safe persisted note", "unpin removed historical bytes")
	a.NoError(f.store.AdoptOwnership(t.Context(), id, "different-daemon"))
	for _, tool := range []struct{ name, args string }{{"pin", `{"text":"stale insertion","why":"test"}`}, {"unpin", fmt.Sprintf(`{"id":%q}`, rows[0].ID)}, {"pins", `{}`}} {
		text, isErr := call(tool.name, tool.args)
		a.True(isErr)
		a.NotStrContains(text, "safe persisted note")
	}
	rows, err = c.pins.List(t.Context(), id)
	a.NoError(err)
	a.Len(rows, 0)
}

func TestLaunchPinsOrderAndNewSecret(t *testing.T) {
	t.Parallel()
	a := assert.NewAborting(t)
	c := &Controller{}
	rows := []pins.Pin{
		{ID: "note", Kind: pins.KindText, Source: pins.SourceAgent, Body: "notes"},
		{ID: "rule", Kind: pins.KindText, Source: pins.SourceOperator, Body: scrubSecret},
	}
	policy := c.pinPolicy("child", "owner", false)
	launch, err := policy.BuildLaunch(context.Background(), rows)
	a.NoError(err)
	text := launch.Snapshot().Section()
	a.True(strings.Index(text, "## Pinned instructions") < strings.Index(text, "## Your pinned notes"))
	c.secrets.scrubSources = []secrets.ScrubSource{&fakeScrubSource{values: []secrets.ScrubValue{scrubValue()}}}
	c.invalidateOwnerScrubber("owner")
	launch, err = policy.BuildLaunch(context.Background(), rows)
	a.NoError(err)
	a.NotStrContains(launch.Snapshot().Section(), scrubSecret)
	a.NotEq(text, launch.Snapshot().Section())
}

func TestClaudePinsReinjectedAfterCompaction(t *testing.T) {
	a := assert.NewAborting(t)
	f, id := usageFixture(t)
	c := f.ctrl
	c.pins = pinsdb.New(f.pool)
	svc := pinService{c, id, f.owner, fixedCapability(false)}
	_, err := svc.Pin(t.Context(), "first witnessed pin", "", "test")
	a.NoError(err)
	launch, err := c.preparePinLaunch(t.Context(), id, f.owner, false)
	a.NoError(err)
	gen := newPinGeneration()
	a.NoError(c.stagePinLaunch(t.Context(), id, gen, launch))
	c.confirmPinLaunch(id, gen, false)
	c.handleStatusChange(id, protocol.StatusIdle, protocol.StatusCompacting)
	_, err = svc.Pin(t.Context(), "added after notice queued", "", "test")
	a.NoError(err)
	text, finish := c.toolNoticesFor(id)(t.Context(), pins.MaxRenderedBytes+512)
	a.StrContains(text, "added after notice queued")
	if reinjectActivePins {
		a.StrContains(text, "first witnessed pin")
	} else {
		a.NotStrContains(text, "first witnessed pin")
	}
	finish(true)
}

func TestLaunchPinsCloseRetiresOnlyProven(t *testing.T) {
	a := assert.NewAborting(t)
	f, id := usageFixture(t)
	c := f.ctrl
	c.pins = pinsdb.New(f.pool)
	launch, err := c.preparePinLaunch(t.Context(), id, f.owner, false)
	a.NoError(err)
	known, uncertain := newPinGeneration(), newPinGeneration()
	a.NoError(c.stagePinLaunch(t.Context(), id, known, launch))
	c.confirmPinLaunch(id, known, false)
	a.NoError(c.stagePinLaunch(t.Context(), id, uncertain, launch))
	c.notePinExit(id, false)
	a.NoError(c.st.Update(id, func(s *childstore.Session) { s.Status = protocol.StatusExited }))
	a.NoError(c.Close(id))
	closed, err := f.store.IsClosed(t.Context(), id)
	a.NoError(err)
	a.True(closed)
	rows, err := c.pins.ListLaunchIDs(t.Context(), id, "")
	a.NoError(err)
	a.EqDiff([]string{uncertain}, rows)
}

func TestPinServiceMountedWithholding(t *testing.T) {
	a := assert.NewAborting(t)
	f, id := usageFixture(t)
	c := f.ctrl
	c.pins = pinsdb.New(f.pool)
	call := mountedPinTools(t, c, id, f.owner)
	display := func() string { t.Helper(); text, isErr := call("pins", `{}`); a.False(isErr, text); return text }
	row := func(id0, text string) pins.Pin {
		return pins.Pin{ID: id0, ChildID: id, OwnerUserID: f.owner, Source: pins.SourceOperator, Kind: pins.KindText, Body: text, Why: "test"}
	}
	set := func(rows ...pins.Pin) string {
		t.Helper()
		l, err := c.pinPolicy(id, f.owner, false).BuildLaunch(t.Context(), rows)
		a.NoError(err)
		gen := newPinGeneration()
		a.NoError(c.stagePinLaunch(t.Context(), id, gen, l))
		c.confirmPinLaunch(id, gen, true)
		return gen
	}
	set(row("one", "leftside"), row("two", "rightside"))
	secret := func(v string) {
		c.secrets.scrubSources = []secrets.ScrubSource{&fakeScrubSource{values: []secrets.ScrubValue{{Name: "fixture", Field: "value", Value: []byte(v)}}}}
		c.invalidateOwnerScrubber(f.owner)
	}
	secret("leftside\n\nrightside")
	text := display()
	a.StrContains(text, "Active pins: withheld")
	a.NotStrContains(text, "leftside")
	a.NotStrContains(text, "confirmed empty")
	secret("")
	const short = "secret88"
	probe, err := c.pinPolicy(id, f.owner, false).BuildLaunch(t.Context(), []pins.Pin{row("first", "x"), row("second", short)})
	a.NoError(err)
	gen := set(row("first", strings.Repeat("g", 1+pins.MaxRenderedBytes-len(probe.Snapshot().Section()))), row("second", short))
	hist, err := c.pins.LoadLaunch(t.Context(), id, gen)
	a.NoError(err)
	a.Eq(pins.MaxRenderedBytes, len(hist.Section()))
	secret(short)
	text = display()
	a.StrContains(text, "Active pins: withheld")
	a.NotStrContains(text, "confirmed empty")
	a.NotStrContains(text, short)
	secret("")
	gen = set(row("original-sensitive-id", "safe note"))
	secret("original-sensitive-id")
	text = display()
	a.NotStrContains(text, "original-sensitive-id")
	a.StrContains(text, "Pending membership: unknown")
	secret(id)
	text = display()
	a.NotStrContains(text, id)
	_, err = f.pool.Exec(t.Context(), `UPDATE conversations.child_pin_launch SET snapshot='{}' WHERE child_id=$1 AND launch_id=$2`, id, gen)
	a.NoError(err)
	a.StrContains(display(), "Active pins: unknown")
}

func TestPinSpawnOrigins(t *testing.T) {
	a := assert.NewAborting(t)
	f := memoryBlockFixture(t)
	c := f.ctrl
	c.daemonID = uniqueForkName("daemon")
	c.pins = pinsdb.New(f.pool)
	c.presetStore = presetsdb.NewPostgresStore(f.pool)
	owner := users.Identity{UserID: f.owner}
	rec, err := c.putPreset(t.Context(), f.owner, "", presets.Spec{Name: uniqueForkName("preset"), Kind: protocol.KindFundi, Model: forkTestModel, Pins: []protocol.PinSpec{{MemoryPath: "projects.absent.about", Why: "retain the path"}}})
	a.NoError(err)
	req := protocol.SpawnRequest{Kind: protocol.KindFundi, Cwd: memoryBlockRepo(t), Model: forkTestModel, Preset: rec.Name}
	out, err := c.Spawn(t.Context(), req, owner)
	a.NoError(err)
	rows, err := c.pins.List(t.Context(), out.ChildID)
	a.NoError(err)
	a.Len(rows, 1)
	a.Eq("projects.absent.about", rows[0].Path)
	a.Eq(pins.SourceOperator, rows[0].Source)
	_, hist, err := c.pins.LoadActive(t.Context(), out.ChildID)
	a.NoError(err)
	a.StrContains(hist.Section(), "memory unavailable")
	req.Pins = []protocol.PinSpec{{MemoryPath: "projects.absent.about", Why: "cannot use preset to waive resolution"}}
	_, err = c.Spawn(t.Context(), req, owner)
	a.True(err != nil)
	req.Pins = []protocol.PinSpec{{Text: "bad", MemoryPath: "projects.absent.about", Why: "cannot bypass validation"}}
	_, err = c.Spawn(t.Context(), req, owner)
	a.True(err != nil)
	c.pins = nil
	_, err = c.Spawn(t.Context(), protocol.SpawnRequest{Kind: protocol.KindFundi, Cwd: req.Cwd, Model: forkTestModel, Preset: rec.Name}, owner)
	a.True(err != nil)
}

func TestPinPresetReadWithholdsNewSecret(t *testing.T) {
	a := assert.NewAborting(t)
	f := newForkFixture(t)
	c := f.ctrl
	c.presetStore = presetsdb.NewPostgresStore(f.pool)
	rec, err := c.putPreset(t.Context(), f.owner, "", presets.Spec{Name: uniqueForkName("preset"), Kind: protocol.KindFundi, Pins: []protocol.PinSpec{{Text: scrubSecret, Why: "safe at time of write"}}})
	a.NoError(err)
	b := newPresetBinding(c, f.owner, "")
	shown, err := b.Get(t.Context(), rec.Name)
	a.NoError(err)
	a.Len(shown.Pins, 1)
	c.secrets.scrubSources = []secrets.ScrubSource{&fakeScrubSource{values: []secrets.ScrubValue{scrubValue()}}}
	c.invalidateOwnerScrubber(f.owner)
	shown, err = b.Get(t.Context(), rec.Name)
	a.NoError(err)
	a.Len(shown.Pins, 0)
	raw, err := c.presetStore.Get(t.Context(), f.owner, rec.Name)
	a.NoError(err)
	a.Len(raw.Pins, 1)
}

func TestLaunchPinsRepeatedFundiRelaunch(t *testing.T) {
	for _, pinned := range []bool{false, true} {
		t.Run(fmt.Sprintf("pinned=%t", pinned), func(t *testing.T) {
			a := assert.NewAborting(t)
			f := memoryBlockFixture(t)
			c := f.ctrl
			c.daemonID = uniqueForkName("daemon")
			c.pins = pinsdb.New(f.pool)
			ctx := t.Context()
			req := protocol.SpawnRequest{Kind: protocol.KindFundi, Model: forkTestModel, Cwd: t.TempDir()}
			const body = "keep this rule across engine replacements"
			if pinned {
				req.Pins = []protocol.PinSpec{{Text: body, Why: "test rule"}}
			}
			res, err := c.Spawn(ctx, req, users.Identity{UserID: f.owner})
			a.NoError(err)
			id := res.ChildID
			svc := pinService{c, id, f.owner, fixedCapability(true)}
			for cycle := 0; cycle <= pins.MaxLaunches+1; cycle++ {
				ids, err := c.pins.ListLaunchIDs(ctx, id, "")
				a.NoError(err)
				want := 0
				if pinned {
					want = min(cycle+1, pins.MaxLaunches)
				}
				a.Len(ids, want)
				text, err := svc.List(ctx)
				a.NoError(err)
				witnessed := pinned && cycle < pins.MaxLaunches
				a.Eq(witnessed, strings.Contains(text, "Active pins: confirmed;"))
				if !witnessed {
					a.StrContains(text, "Active pins: unknown")
				}
				if pinned {
					a.StrContains(text, body)
				}
				_, err = c.Kill(ctx, id, 2*time.Second, time.Second)
				a.NoError(err)
				if cycle == pins.MaxLaunches+1 {
					break
				}
				// A daemon restart loses the local witness and stop proof. Keep the
				// actual DB history and exercise production RespawnChild/BuildRuntime.
				c.pinWitnesses.Delete(id)
				c.pinStopped.Delete(id)
				_, err = c.RespawnChild(ctx, id, "")
				a.NoError(err, "cycle %d", cycle)
			}
		})
	}
}

func TestLaunchPinsFundiRefreshAtHistoryCap(t *testing.T) {
	a := assert.NewAborting(t)
	f := memoryBlockFixture(t)
	c := f.ctrl
	c.daemonID = uniqueForkName("daemon")
	c.pins = pinsdb.New(f.pool)
	scrub := &fakeScrubSource{}
	c.secrets.scrubSources = []secrets.ScrubSource{scrub}

	requests := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ System []struct{ Text string } }
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var system strings.Builder
		for _, block := range req.System {
			system.WriteString(block.Text)
		}
		select {
		case requests <- system.String():
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_pins\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":0}}}\n\n"+
			"event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":1}}\n\n"+
			"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
	}))
	t.Cleanup(srv.Close)
	c.providers = providers.Default()
	p := c.providers.Providers["anthropic"]
	p.BaseURL, p.APIKeyEnv, p.Fallback = srv.URL, "", nil
	c.providers.Providers["anthropic"] = p

	ctx := t.Context()
	const rule, note = "keep this checked operator rule", "new checked note from the agent"
	out, err := c.Spawn(ctx, protocol.SpawnRequest{Kind: protocol.KindFundi, Model: forkTestModel, Cwd: t.TempDir(), Pins: []protocol.PinSpec{
		{Text: rule, Why: "safe rule"}, {Text: scrubSecret, Why: "safe at spawn"},
	}}, users.Identity{UserID: f.owner})
	a.NoError(err)
	id := out.ChildID
	svc := pinService{c, id, f.owner, fixedCapability(true)}
	active, _, err := c.pins.LoadActive(ctx, id)
	a.NoError(err)
	a.True(active != "")
	launch, err := c.preparePinLaunch(ctx, id, f.owner, true)
	a.NoError(err)
	// Keep the witnessed live engine; seed the retained history left by restarts.
	for range pins.MaxLaunches - 1 {
		a.NoError(c.stagePinLaunch(ctx, id, newPinGeneration(), launch))
	}
	before, err := c.pins.ListLaunchIDs(ctx, id, "")
	a.NoError(err)
	a.Len(before, pins.MaxLaunches)
	text, err := svc.List(ctx)
	a.NoError(err)
	a.StrContains(text, "Active pins: confirmed;")
	_, err = svc.Pin(ctx, note, "", "new pending note")
	a.NoError(err)
	scrub.set(scrubValue())
	c.invalidateOwnerScrubber(f.owner)

	// /clear and the following turn are handled in order by the live worker.
	a.NoError(c.Send(id, json.RawMessage(`{"type":"prompt","message":"/clear"}`)))
	a.NoError(c.Send(id, json.RawMessage(`{"type":"prompt","message":"inspect refreshed prompt"}`)))
	select {
	case system := <-requests:
		a.StrContains(system, "## Pinned instructions\n\n"+rule)
		a.StrContains(system, "contains a secret value")
		a.NotStrContains(system, scrubSecret)
		a.StrContains(system, "## Your pinned notes")
		a.StrContains(system, note)
	case <-time.After(5 * time.Second):
		t.Fatal("no model request after /clear")
	}
	text, err = svc.List(ctx)
	a.NoError(err)
	a.StrContains(text, "Active pins: unknown")
	stillActive, _, err := c.pins.LoadActive(ctx, id)
	a.NoError(err)
	a.Eq(active, stillActive)
	after, err := c.pins.ListLaunchIDs(ctx, id, "")
	a.NoError(err)
	a.EqDeep(before, after)
}

func TestLaunchPinsRelaunchInstallsEmptyAfterUnpin(t *testing.T) {
	a := assert.NewAborting(t)
	f := memoryBlockFixture(t)
	c := f.ctrl
	c.daemonID = uniqueForkName("daemon")
	c.pins = pinsdb.New(f.pool)
	ctx := t.Context()
	res, err := c.Spawn(ctx, protocol.SpawnRequest{Kind: protocol.KindFundi, Model: forkTestModel, Cwd: t.TempDir(), Pins: []protocol.PinSpec{{Text: "removed rule", Why: "test"}}}, users.Identity{UserID: f.owner})
	a.NoError(err)
	id := res.ChildID
	svc := pinService{c, id, f.owner, fixedCapability(true)}
	rows, err := c.pins.List(ctx, id)
	a.NoError(err)
	a.Len(rows, 1)
	_, err = svc.Unpin(ctx, rows[0].ID)
	a.NoError(err)
	text, err := svc.List(ctx)
	a.NoError(err)
	a.StrContains(text, "removed rule")
	_, err = c.Kill(ctx, id, 2*time.Second, time.Second)
	a.NoError(err)
	_, err = c.RespawnChild(ctx, id, "")
	a.NoError(err)
	text, err = svc.List(ctx)
	a.NoError(err)
	a.StrContains(text, "Active pins: confirmed empty")
	a.NotStrContains(text, "removed rule")
}

func TestPinSpawnForkInheritsAndDeduplicatesBeforeLimit(t *testing.T) {
	a := assert.NewAborting(t)
	f := memoryBlockFixture(t)
	c := f.ctrl
	c.daemonID = uniqueForkName("daemon")
	c.pins = pinsdb.New(f.pool)
	c.presetStore = presetsdb.NewPostgresStore(f.pool)
	ctx := t.Context()
	source := uniqueForkName("source")
	f.forkableChild(t, source, "", "", f.owner, 1)
	const dup = "shared rule"
	sourcePins := []pins.AdmissionPin{{Pin: pins.Pin{Kind: pins.KindText, Body: dup, Why: "source reason"}, Origin: pins.OriginSpawn}}
	for i := range pins.MaxPins - 3 {
		sourcePins = append(sourcePins, pins.AdmissionPin{Pin: pins.Pin{Kind: pins.KindText, Body: fmt.Sprintf("inherited rule %d", i), Why: "source reason"}, Origin: pins.OriginSpawn})
	}
	_, err := c.pins.AddAll(ctx, source, f.owner, sourcePins, c.pinPolicy(source, f.owner, true))
	a.NoError(err)
	_, err = c.pins.Add(ctx, pins.Pin{ChildID: source, OwnerUserID: f.owner, Kind: pins.KindText, Source: pins.SourceAgent, Body: "inherited agent note", Why: "source agent reason"}, c.pinPolicy(source, f.owner, true))
	a.NoError(err)
	before, err := c.pins.List(ctx, source)
	a.NoError(err)
	rec, err := c.putPreset(ctx, f.owner, "", presets.Spec{Name: uniqueForkName("preset"), Kind: protocol.KindFundi, Model: forkTestModel, Pins: []protocol.PinSpec{{Text: dup, Why: "preset duplicate"}, {Text: "preset rule", Why: "preset reason"}}})
	a.NoError(err)
	out, err := c.Spawn(ctx, protocol.SpawnRequest{Kind: protocol.KindFundi, Model: forkTestModel, Cwd: t.TempDir(), Preset: rec.Name, ForkFrom: &protocol.ForkFrom{ChildID: source}, Pins: []protocol.PinSpec{{Text: dup, Why: "spawn wins"}}}, users.Identity{UserID: f.owner})
	a.NoError(err)
	rows, err := c.pins.List(ctx, out.ChildID)
	a.NoError(err)
	a.Len(rows, pins.MaxPins)
	a.Eq(dup, rows[0].Body)
	a.Eq("spawn wins", rows[0].Why)
	a.Eq("preset rule", rows[1].Body)
	for i, row := range rows[2:] {
		a.Eq(before[i+1].Body, row.Body)
		a.Eq(pins.SourceOperator, row.Source)
	}
	_, snap, err := c.pins.LoadActive(ctx, out.ChildID)
	a.NoError(err)
	a.StrContains(snap.Operator, "inherited agent note")
	a.Eq("", snap.Agent)
	after, err := c.pins.List(ctx, source)
	a.NoError(err)
	a.EqDeep(before, after)
}

func TestPinSpawnRequiresMemoryReadEvenForExistingMemory(t *testing.T) {
	a := assert.NewAborting(t)
	f := memoryBlockFixture(t)
	c := f.ctrl
	c.daemonID = uniqueForkName("daemon")
	c.pins = pinsdb.New(f.pool)
	const key = "projects.demo.about"
	const body = "resolved protected-by-capability fixture"
	putSpawnMemory(t, f, "projects.demo", body)
	ctx := t.Context()
	req := protocol.SpawnRequest{Kind: protocol.KindFundi, Model: forkTestModel, Cwd: memoryBlockRepo(t), Tools: "task_list", Pins: []protocol.PinSpec{{MemoryPath: key, Why: "retain exact memory"}}}
	owner := users.Identity{UserID: f.owner}
	_, err := c.Spawn(ctx, req, owner)
	a.True(err != nil, "memory pin admitted without memory_get")
	a.StrContains(err.Error(), "check memory access")
	req.Tools = "memory_get,task_list"
	out, err := c.Spawn(ctx, req, owner)
	a.NoError(err)
	rows, err := c.pins.List(ctx, out.ChildID)
	a.NoError(err)
	a.Len(rows, 1)
	a.Eq(key, rows[0].Path)
	_, snap, err := c.pins.LoadActive(ctx, out.ChildID)
	a.NoError(err)
	a.StrContains(snap.Section(), body)
}

func TestClaudePinsReinjectionRetriesWhenFramingCheckFails(t *testing.T) {
	a := assert.NewAborting(t)
	f, id := usageFixture(t)
	c := f.ctrl
	c.pins = pinsdb.New(f.pool)
	svc := pinService{c, id, f.owner, fixedCapability(false)}
	_, err := svc.Pin(t.Context(), "checked pin body", "", "test")
	a.NoError(err)
	c.handleStatusChange(id, protocol.StatusIdle, protocol.StatusCompacting)
	// This value matches only the full notice envelope, not the pin section.
	src := &fakeScrubSource{values: []secrets.ScrubValue{{Name: "fixture", Field: "value", Value: []byte(`<rafiki-event source="pins">`)}}}
	c.secrets.scrubSources = []secrets.ScrubSource{src}
	c.invalidateOwnerScrubber(f.owner)
	next := c.toolNoticesFor(id)
	text, finish := next(t.Context(), pins.MaxRenderedBytes+512)
	a.Eq("", text)
	a.True(finish == nil)
	src.values = nil
	c.invalidateOwnerScrubber(f.owner)
	text, finish = next(t.Context(), pins.MaxRenderedBytes+512)
	a.StrContains(text, "checked pin body")
	finish(true)
	text, _ = next(t.Context(), pins.MaxRenderedBytes+512)
	a.Eq("", text)
}

// TestPinMemoryReadNowHonoursExtraArgsTools pins that the mounted MCP face's
// memory-read check applies the row's agent flags (--tools, --no-builtin-tools)
// beneath the operator's stored selection, exactly as the launch parses them.
func TestPinMemoryReadNowHonoursExtraArgsTools(t *testing.T) {
	ck := assert.NewAborting(t)
	c := &Controller{recall: &recallRuntime{}}
	base := childstore.Snapshot{ChildID: "c_kid", Kind: protocol.KindFundi, Model: "anthropic/claude-sonnet-4-5"}
	ck.True(c.pinMemoryReadNow(base), "the default allows memory_get")
	for _, tc := range []struct {
		extra []string
		want  bool
	}{
		{[]string{"--no-builtin-tools"}, false},
		{[]string{"--tools", "bash"}, false},
		{[]string{"--tools", "bash,memory_get"}, true},
	} {
		snap := base
		snap.ExtraArgs = tc.extra
		ck.Eq(tc.want, c.pinMemoryReadNow(snap), "extra_args %v", tc.extra)
	}
	// The operator's stored selection outranks the flags it replaces.
	edited := base
	edited.ExtraArgs = []string{"--tools", "bash"}
	edited.ToolSet = []string{"all"}
	ck.True(c.pinMemoryReadNow(edited), "the stored selection all outranks --tools")
	edited.ToolSet = []string{"read"}
	ck.False(c.pinMemoryReadNow(edited), "a stored tools list without memory_get denies it")
	// Without recall wired the read is never granted.
	ck.False((&Controller{}).pinMemoryReadNow(base), "no recall means no memory read")
}
