// SPDX-License-Identifier: Apache-2.0

package inject

import "fmt"

// CompactionGuidance is shared by the launch prompts for agents that can act
// on a context warning. Thresholds belong to the daemon, not the prompt.
func CompactionGuidance(tool string) string {
	return fmt.Sprintf("When Rafiki warns that context is getting full, use %s at the next safe checkpoint if substantial work remains. In the handover, preserve key decisions, outstanding work, running jobs, and the exact next step. If you are about to finish, finish instead. Do not poll context usage routinely.", tool)
}
