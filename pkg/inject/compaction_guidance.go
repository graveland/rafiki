// SPDX-License-Identifier: Apache-2.0

package inject

import "fmt"

// CompactionCheckpoint is the action shared by the context warning and the
// launch prompts. Thresholds belong to the daemon, not this instruction.
func CompactionCheckpoint(tool string) string {
	return fmt.Sprintf("Use %s with a handover at the first safe checkpoint after the warning. "+
		"Finish any step already in progress, but do not start another step or wait for a higher threshold. "+
		"Record pending workers, jobs, and questions in the handover instead of waiting for them. "+
		"If you are about to finish the assignment, finish instead. Long-lived coordinators should assume work remains.", tool)
}

// CompactionGuidance is shared by the launch prompts for agents that can act
// on a context warning.
func CompactionGuidance(tool string) string {
	return "When Rafiki warns that context is getting full: " + CompactionCheckpoint(tool) +
		" In the handover, preserve key decisions, outstanding work, and the exact next step. Do not poll context usage routinely."
}
