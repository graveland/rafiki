// SPDX-License-Identifier: Apache-2.0

package main

import (
	"go.graveland.dev/rafiki/pkg/capture"
	"go.graveland.dev/rafiki/pkg/insights"
)

// enableUsageCache is startup-only: the capture stores and coster must share
// the same cache for their entire serving lifetime. A DSN-less daemon has
// neither a durable usage reader nor a writer.
func (c *Controller) enableUsageCache() {
	if c.pool == nil {
		return
	}
	c.usageCache = insights.NewUsageCache()
	c.captureStore = c.captureStore.WithUsageWriteHook(c.usageWriteHook())
	c.clearMarker = c.captureStore
	c.coster = c.newCoster()
}

func (c *Controller) usageWriteHook() capture.UsageWriteHook {
	if c.usageCache == nil {
		return nil
	}
	return c.usageCache.BeginWrite
}

// Display (costsFor) and budget (usageForMembers) both read through coster.
// SetCatalog reprices usage but must never discard the writer's cache.
func (c *Controller) newCoster() *insights.Insights {
	i := insights.New(c.pool)
	if c.catalog != nil {
		i = i.WithPricer(catalogPricer(c.catalog, c.providers))
	}
	if c.usageCache != nil {
		i = i.WithUsageCache(c.usageCache)
	}
	return i
}
