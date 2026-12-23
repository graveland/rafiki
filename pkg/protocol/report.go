// SPDX-License-Identifier: Apache-2.0

package protocol

// ResultKind is the ScriptReport kind under which a TOP-LEVEL agent's
// agent_result verdict is published.
//
// A parented child's result rides the settle fragment its parent reads, so it
// never needs an event of its own. A child with no parent has nobody to settle
// to: SetResult would store the verdict on the child row and nothing would
// read it. Publishing it to the child's own durable event log as a
// ScriptReport of this kind reuses the one event every client already decodes,
// so the TUI and API consumers can surface the verdict — live and again on a
// replay from their cursor. The payload rides data_json verbatim: a JSON
// string for the agent_result tool, any JSON value for a script caller's
// SetResult.
const ResultKind = "result"
