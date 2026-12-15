// SPDX-License-Identifier: Apache-2.0

package daraja

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"

	"go.graveland.dev/rafiki/internal/launchevidence"
)

// HasLaunchIdentity distinguishes executor-bound Claude from other Hosts.
func (h *Host) HasLaunchIdentity() bool { return h.opts.LaunchKey.Valid() }

func (h *Host) TerminalLaunchID() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.HasLaunchIdentity() && h.exitCh != nil && h.terminalStopProvenLocked() {
		return h.opts.LaunchKey.LaunchID
	}
	return ""
}

func (h *Host) admitStartLocked() error {
	if h.HasLaunchIdentity() && h.opts.LaunchDir != "" {
		if h.exitCh == nil {
			h.writeEvidenceLocked(launchevidence.Record{Key: h.opts.LaunchKey})
		} else if err := h.opts.LaunchKey.Invalidate(h.opts.LaunchDir); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("daraja: cannot invalidate preceding Claude PID record: %w", err)
		}
	}
	if h.opts.BeforeStart != nil && !h.opts.BeforeStart() {
		h.sealLocked()
		return errHostTerminal
	}
	return nil
}

func (h *Host) publishPIDLocked(pid int) {
	if !h.HasLaunchIdentity() || h.opts.LaunchDir == "" {
		return
	}
	r := launchevidence.Record{Key: h.opts.LaunchKey, PID: pid}
	var bootErr, processErr error
	r.BootID, bootErr = launchevidence.BootID()
	r.Start, _, processErr = launchevidence.Process(pid)
	if err := errors.Join(bootErr, processErr); err != nil {
		slog.Warn("daraja: cannot identify Claude process", "launchID", r.LaunchID, "error", err)
	}
	h.writeEvidenceLocked(r)
}

func (h *Host) writeEvidenceLocked(r launchevidence.Record) {
	h.evidence = r
	if err := r.Write(h.opts.LaunchDir); err != nil {
		slog.Warn("daraja: cannot publish Claude launch record", "launchID", r.LaunchID, "error", err)
	}
}

func (h *Host) recordSession(generation chan struct{}, session string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stdoutGeneration == generation && h.evidence.PID != 0 && !h.sealedLocked() &&
		(h.opts.BeforeStart == nil || h.opts.BeforeStart()) {
		r := h.evidence
		r.SessionID = session
		h.writeEvidenceLocked(r)
	}
}

// initObserver observes only complete bounded JSON lines. A too-large line
// is ignored all the way through its newline; the relay still sends it whole.
const initFrameMax = 256 << 10

type initObserver struct {
	line     []byte
	dropping bool
}

func (o *initObserver) feed(chunk []byte) string {
	for len(chunk) != 0 {
		part, rest, complete := bytes.Cut(chunk, []byte{'\n'})
		if !o.dropping {
			if len(o.line)+len(part) > initFrameMax {
				o.line, o.dropping = nil, true
			} else {
				o.line = append(o.line, part...)
			}
		}
		if complete {
			var v struct {
				Type      string `json:"type"`
				Subtype   string `json:"subtype"`
				SessionID string `json:"session_id"`
			}
			if !o.dropping && json.Unmarshal(o.line, &v) == nil && v.Type == "system" && v.Subtype == "init" && launchevidence.ValidID(v.SessionID) {
				return v.SessionID
			}
			o.line, o.dropping = o.line[:0], false
		}
		chunk = rest
	}
	return ""
}
