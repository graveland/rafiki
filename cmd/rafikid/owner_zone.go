// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"time"

	"go.graveland.dev/rafiki/pkg/inject"
)

// ownerZoneName resolves the zone for ownerUserID: the user's users.timezone
// when set, otherwise the daemon's own zone. ok is false when neither exists.
// It is the same resolution cron uses.
func (c *Controller) ownerZoneName(ctx context.Context, ownerUserID string) (string, bool) {
	if c.schedules != nil && ownerUserID != "" {
		if tz, ok, err := c.schedules.OwnerTimezone(ctx, ownerUserID); err == nil && ok {
			return tz, true
		}
	}
	if c.daemonZone != "" {
		return c.daemonZone, true
	}
	return "", false
}

// ownerLocation is ownerZoneName loaded as a time.Location, falling back to
// fallbackZone and then UTC so rendering never fails a delivery.
func (c *Controller) ownerLocation(ctx context.Context, ownerUserID, fallbackZone string) (string, *time.Location) {
	name, ok := c.ownerZoneName(ctx, ownerUserID)
	if !ok {
		name = fallbackZone
	}
	if name != "" {
		if loc, err := time.LoadLocation(name); err == nil {
			return name, loc
		}
	}
	return "UTC", time.UTC
}

// childLocation resolves the clock zone for childID from its owner's zone,
// falling back to the daemon's zone and then UTC.
func (c *Controller) childLocation(ctx context.Context, childID string) (string, *time.Location) {
	owner := ""
	if snap, ok := c.st.Get(childID); ok {
		owner = snap.OwnerUserID
	}
	return c.ownerLocation(ctx, owner, "")
}

// handoverClockLine renders the compaction hand-over clock line, which names
// the zone the fresh context starts in.
func (c *Controller) handoverClockLine(ctx context.Context, ownerUserID string, when time.Time) string {
	zone, loc := c.ownerLocation(ctx, ownerUserID, "")
	return inject.ClockLineZone(when, loc, zone)
}
