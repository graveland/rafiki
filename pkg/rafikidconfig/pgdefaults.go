// SPDX-License-Identifier: Apache-2.0

package rafikidconfig

import "strconv"

// PGSetting is a PostgreSQL tuning parameter and its value.
type PGSetting struct{ Name, Value string }

// EmbeddedPGSettings returns embedded PostgreSQL tuning in config order.
// Nonempty environment overrides win; totalRAM of zero uses server defaults
// for the two memory-dependent settings.
func EmbeddedPGSettings(lookup func(string) (string, bool), totalRAM uint64) []PGSetting {
	shared, cache := "128MB", "4GB"
	if totalRAM != 0 {
		const mib = 1 << 20
		// Divide first to avoid overflow, retaining the remainder for the
		// same rounding as totalRAM*15/100 before conversion to MB.
		sharedRAM := totalRAM/100*15 + totalRAM%100*15/100
		shared = strconv.FormatUint(min(sharedRAM/mib, 2048), 10) + "MB"
		cache = strconv.FormatUint(totalRAM/2/mib, 10) + "MB"
	}
	rows := [...]struct{ name, env, fallback string }{
		{"shared_buffers", "RAFIKI_PG_SHARED_BUFFERS", shared},
		{"effective_cache_size", "RAFIKI_PG_EFFECTIVE_CACHE_SIZE", cache},
		{"work_mem", "RAFIKI_PG_WORK_MEM", "16MB"},
		{"maintenance_work_mem", "RAFIKI_PG_MAINTENANCE_WORK_MEM", "256MB"},
		{"random_page_cost", "RAFIKI_PG_RANDOM_PAGE_COST", "1.1"},
	}
	out := make([]PGSetting, 0, len(rows))
	for _, row := range rows {
		v, ok := lookup(row.env)
		if !ok || v == "" {
			v = row.fallback
		}
		out = append(out, PGSetting{row.name, v})
	}
	return out
}
