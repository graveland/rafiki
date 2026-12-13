// SPDX-License-Identifier: Apache-2.0

package tui

import (
	"slices"

	"charm.land/bubbles/v2/viewport"

	"go.graveland.dev/rafiki/pkg/tui/session"
)

// paneState is the per-child view state of the conversation pane.
//
// One renderer PER CHILD, not one shared. The shared renderer is why hop had
// to call reset(), and it is what C1b's review caught painting one child's
// half-finished paragraph into another child's pane for a whole turn. Per-child
// renderers make that unrepresentable and let a hop back reuse cached work
// instead of re-rendering the transcript.
//
// This is view state, deliberately not on session.Session, which is a pure
// event state machine.
type paneState struct {
	renderer   *renderer
	vp         viewport.Model
	scrollback *scrollback
	topOnFill  bool
	// atBottom drives the follow-mode decision and the position readout.
	atBottom bool
	// contentLines is the transcript's REAL length, before the blank rows
	// syncViewport prepends to bottom-anchor a short one. The viewport counts
	// the padding, so asking it would report "12/12 100%" for a one-line
	// conversation and move the number around as the window resized.
	contentLines int

	// sig is what the viewport was last filled from. Rebuilding it is the
	// expensive part of a frame — SetContentLines over a couple of thousand
	// lines — and View runs on EVERY message, so a held arrow key rebuilt the
	// whole transcript per keystroke and the scroll ran on after the key came
	// up. Scrolling changes the offset, not the content, so nothing needs
	// rebuilding for it.
	sig     paneSig
	sigInit bool
}

// renderOpts are the display switches that change what the transcript looks
// like without changing the session it is drawn from. Bundled rather than
// passed as four positional bools, which read as a wall of false at every call
// site and silently swap when a fifth arrives.
type renderOpts struct {
	expandArgs     bool
	drawImages     bool
	smallIDs       bool
	expandInjected bool
	timeMode       timeMode
}

// paneSig identifies the rendered content. Two of the fields are geometry
// because a resize genuinely does change every wrapped line, and the last is
// the live tail's fingerprint, which is what moves during streaming.
type paneSig struct {
	blocks         int
	finalized      int
	width          int
	height         int
	expandArgs     bool
	drawImages     bool
	smallIDs       bool
	expandInjected bool
	timeMode       timeMode
	liveFP         string
	// overlay is the optimistic sends drawn after the transcript. It is a
	// signature, not the rows themselves: a row moving from pending to sent
	// changes what is drawn without changing a single block, and joining the
	// rendered rows would carry a thumbnail's escape sequences into a
	// comparison made on every frame.
	overlay string
}

// overlay is the optimistic rows drawn after the transcript: their cache
// signature, and a builder for the rows themselves.
//
// The rows are LAZY because they are rendered through the same per-child
// renderer as the transcript, and that renderer's display flags (drawImages,
// smallIDs, expandArgs, expandInjected) are applied by linesFor on the rebuild
// frame. Building the rows eagerly, at the call site, renders them with the
// PREVIOUS frame's flags while the transcript beside them uses the new ones —
// and because the signature then records the new flags, the next frame is a
// cache hit and the wrong rows stay on screen.
type overlay struct {
	sig  string
	rows func(width int) []string
}

// linesFor returns the rendered transcript, or NIL when the pane is already
// showing it. A nil result means "nothing to do" and is distinct from an empty
// one, which means "this transcript has no lines".
func (p *paneState) linesFor(s *session.Session, width, height int, opts renderOpts, ov overlay) []string {
	sig := paneSig{
		blocks:    len(s.Blocks),
		finalized: s.Finalized,
		width:     width,
		height:    height,
		// Every unfinalized block, not just the last one: an assistant block
		// stays live until its tool calls resolve, so the one that changes is
		// routinely not the tail.
		liveFP: session.LiveFingerprint(s.Blocks, s.Finalized),
		// expandArgs changes every argument line the renderer draws, so it is
		// part of the signature: without it the toggle flips a flag nothing reads.
		// Same for drawImages — a mode change redraws every image row — and
		// smallIDs, which changes the id colour a ready image renders with.
		// expandInjected likewise: it decides how many rows an injected block
		// renders, so a prefix cached in the other mode is wrong, not stale.
		expandArgs:     opts.expandArgs,
		drawImages:     opts.drawImages,
		smallIDs:       opts.smallIDs,
		expandInjected: opts.expandInjected,
		// timeMode adds divider rows and footers to blocks already cached, so
		// like expandInjected it is wrong, not stale, in the other mode.
		timeMode: opts.timeMode,
		overlay:  ov.sig,
	}
	if p.sigInit && sig == p.sig {
		return nil
	}
	// An injected block renders a different number of rows in each mode, so a
	// cached prefix built in the other one is wrong, not stale. paneSig alone
	// only forces a rebuild through linesFor; the renderer's own cache has to go
	// with it.
	if p.renderer.expandInjected != opts.expandInjected || p.renderer.timeMode != opts.timeMode {
		p.invalidate()
	}
	p.sig, p.sigInit = sig, true
	p.renderer.expandArgs = opts.expandArgs
	p.renderer.drawImages = opts.drawImages
	p.renderer.smallIDs = opts.smallIDs
	p.renderer.expandInjected = opts.expandInjected
	p.renderer.timeMode = opts.timeMode
	lines := p.renderer.Lines(s.Blocks, s.Finalized, width)
	// The renderer answers "nothing to draw" with nil, which is also this
	// function's "nothing to do". Past the signature check this is a FRESH
	// render, so an empty result means the transcript has no lines -- say so
	// with an empty slice, or a pane whose every block is filtered out keeps
	// the rows it drew last frame.
	if lines == nil {
		lines = []string{}
	}
	if ov.rows == nil {
		return lines
	}
	// Rendered HERE, after the flags above: see the type's doc.
	ghost := ov.rows(width)
	if len(ghost) == 0 {
		return lines
	}
	// A copy: lines may be the renderer's cached slice.
	return append(slices.Clone(lines), ghost...)
}

// invalidate forces the next linesFor to rebuild, discarding the renderer's
// cached blocks as well as the viewport signature.
//
// ^L exists for output that never went through slog and landed on the alt
// screen anyway -- an executor subprocess, a library writing to stderr
// directly. Clearing the terminal without this leaves the pane blank until
// the next event happens to change the signature.
func (p *paneState) invalidate() {
	p.sigInit = false
	p.renderer.cached = nil
	p.renderer.cachedUpTo = 0
	p.renderer.lastFP = ""
	p.renderer.liveOut = nil
	if p.scrollback != nil && p.scrollback.reader != nil {
		p.scrollback.reader.invalidate()
	}
}

// pane returns childID's pane state, creating it on first use.
func (c *Cockpit) pane(childID string) *paneState {
	if c.panes == nil {
		c.panes = map[string]*paneState{}
	}
	p := c.panes[childID]
	if p == nil {
		p = c.newPane()
		c.panes[childID] = p
	}
	return p
}

func (c *Cockpit) newPane() *paneState {
	vp := viewport.New()
	// SoftWrap stays OFF and the RENDERER wraps instead. The viewport
	// re-wraps every line on every Update and every View — 10.9ms and
	// 10.6ms on a 6933-line transcript, against 2.4µs and 167µs without —
	// so a held arrow key outran the screen. Wrapping in the renderer is
	// cached with the rest of the block and repeats the gutter on
	// continuation rows, which soft wrap left bare.
	p := &paneState{renderer: newRenderer(), vp: vp, atBottom: true}
	// The renderer shares the cockpit's ONE image store, so the same bytes
	// seen from two panes are thumbnailed once and share one Kitty id.
	p.renderer.images = c.images
	return p
}

// evictPane drops childID's pane state. Called wherever its session is evicted:
// pane state must never outlive the session it describes.
func (c *Cockpit) evictPane(childID string) {
	delete(c.panes, childID)
}
