// SPDX-License-Identifier: Apache-2.0

package rafikidconfig_test

import (
	"testing"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/rafikidconfig"
)

func TestEmbeddedPGSettingsDefaults(t *testing.T) {
	for _, tc := range []struct {
		name, shared, cache string
		ram                 uint64
	}{
		{"8GiB", "1228MB", "4096MB", 8 << 30},
		{"64GiB", "2048MB", "32768MB", 64 << 30},
		{"unknown", "128MB", "4GB", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := []rafikidconfig.PGSetting{
				{Name: "shared_buffers", Value: tc.shared},
				{Name: "effective_cache_size", Value: tc.cache},
				{Name: "work_mem", Value: "16MB"},
				{Name: "maintenance_work_mem", Value: "256MB"},
				{Name: "random_page_cost", Value: "1.1"},
			}
			assert.NewCollecting(t).EqDeep(want, rafikidconfig.EmbeddedPGSettings(unsetEnv, tc.ram))
			assert.NewCollecting(t).EqDeep(want, rafikidconfig.EmbeddedPGSettings(func(string) (string, bool) { return "", true }, tc.ram))
		})
	}
}

func TestEmbeddedPGSettingsOverrides(t *testing.T) {
	env := map[string]string{
		"RAFIKI_PG_SHARED_BUFFERS":       "100MB",
		"RAFIKI_PG_EFFECTIVE_CACHE_SIZE": "8MB",
		"RAFIKI_PG_WORK_MEM":             "12MB",
		"RAFIKI_PG_MAINTENANCE_WORK_MEM": "36MB",
		"RAFIKI_PG_RANDOM_PAGE_COST":     "1.4",
	}
	got := rafikidconfig.EmbeddedPGSettings(func(k string) (string, bool) { v, ok := env[k]; return v, ok }, 8<<30)
	assert.NewCollecting(t).EqDeep([]rafikidconfig.PGSetting{
		{Name: "shared_buffers", Value: "100MB"}, {Name: "effective_cache_size", Value: "8MB"},
		{Name: "work_mem", Value: "12MB"}, {Name: "maintenance_work_mem", Value: "36MB"},
		{Name: "random_page_cost", Value: "1.4"},
	}, got)
}
