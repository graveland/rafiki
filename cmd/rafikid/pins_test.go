// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/pins"
	"go.graveland.dev/rafiki/pkg/pinsdb"
	"go.graveland.dev/rafiki/pkg/presets"
	"go.graveland.dev/rafiki/pkg/presetsdb"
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
	svc := pinService{c, id, f.owner, false}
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
