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
		" Your hand-over replaces your context, so carry only what exists nowhere else: decisions and their reasons, rejected options, open questions, and the exact next step. " +
		"Do not copy what a ledger, agent_list, the plan document or git will tell you in one call; name the source and re-sync once when you wake. " +
		"If you are mid-design, write the decisions into the design document first and point to it. " +
		"Finished work is a line each, or nothing. Start the new context by acting on the next step, not by re-reading. " +
		"Do not poll context usage routinely."
}
