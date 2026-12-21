// SPDX-License-Identifier: Apache-2.0

package routing

import (
	"go.graveland.dev/rafiki/pkg/msg"
)

// CostBreakdown is the per-component USD cost of one request's token usage.
// Total is always the sum of the four components; callers that only want a
// single number read Total, and those rendering a cost split (e.g. showing what
// cache reads saved) read the components.
type CostBreakdown struct {
	Input      float64
	Output     float64
	CacheRead  float64
	CacheWrite float64
	Total      float64
}

// CostOf prices raw token counts at this model's list rates. This is the
// primitive: it takes counts rather than a usage struct so a SQL rollup
// (per-model BIGINT sums out of conversation_turn) prices through the same
// formula as a live response, without a DB-facing package importing a provider
// codec.
//
// A zero-value ModelPricing (an unpriced model) yields a zero CostBreakdown, so
// callers can treat 0 as "unpriced" without a separate ok check.

func (p ModelPricing) CostOf(input, output, cacheRead, cacheWrite int64) CostBreakdown {
	return p.CostOfCacheTTL(input, output, cacheRead, cacheWrite, 0)
}

// CostOfCacheTTL prices the known one-hour subset at the one-hour rate.
// Unclassified writes retain the old rate. When the catalog has no 1h
// quote, use the Anthropic 2x input rate for the provider-reported subset.
func (p ModelPricing) CostOfCacheTTL(input, output, cacheRead, cacheWrite, cacheWrite1h int64) CostBreakdown {
	oneHour := min(max(0, cacheWrite1h), max(0, cacheWrite))
	hourRate := p.CacheWrite1hUSD
	if hourRate == 0 {
		hourRate = max(p.CacheWriteUSD, 2*p.PromptUSD)
	}

	c := CostBreakdown{
		Input:      float64(input) * p.PromptUSD,
		Output:     float64(output) * p.CompletionUSD,
		CacheRead:  float64(cacheRead) * p.CacheReadUSD,
		CacheWrite: float64(cacheWrite-oneHour)*p.CacheWriteUSD + float64(oneHour)*hourRate,
	}
	c.Total = c.Input + c.Output + c.CacheRead + c.CacheWrite
	return c
}

// Cost prices one response's usage. It is a thin adapter over CostOf — the
// arithmetic has exactly one home. A count the provider did not report prices
// as zero — "unreported" contributes nothing to the bill.
func (p ModelPricing) Cost(u msg.Usage) CostBreakdown {
	return p.CostOfCacheTTL(
		msg.Val(u.Input),
		msg.Val(u.Output),
		msg.Val(u.CacheRead),
		msg.Val(u.CacheWrite),
		msg.Val(u.CacheWrite1h),
	)
}
