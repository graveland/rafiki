// SPDX-License-Identifier: Apache-2.0

package childstore

// ForkSource is what forking or tagging a child needs to know about it, read
// from its durable row so a closed child answers too.
type ForkSource struct {
	ChildID     string
	OwnerUserID string
	Kind        string
	// ConversationID is the conversation the child's history lives in: for a
	// fundi child its own conversation, for a claude child the root thread's
	// conversation (child.conversation_id stays NULL for those).
	ConversationID string
	// ParentID and RootID come from the child's lineage labels; both are ""
	// at the top level.
	ParentID string
	RootID   string
	Closed   bool
	// AppendSystemPrompt is the source's appended system prompt, which a fork
	// inherits when its own request sets none.
	AppendSystemPrompt string
	// ToolSet, MCPServerSet and SkillSet are what an operator chose after the
	// source spawned. Each is tri-state: nil was never edited, a non-nil empty
	// list is none, and a list is that choice. A person's fork copies them onto
	// the new child.
	ToolSet      []string
	MCPServerSet []string
	SkillSet     []string
	// MCPChain is the source's stored server-pattern chain (its ancestor,
	// preset and own sets). nil is a row from before the chain existed. A
	// person's fork of a never-edited source prepends it as further links, so
	// the fork keeps the source's MCP restrictions.
	MCPChain [][]string
	// MCPConfig, MCPServers, NoMCP and ExtraArgs are the legacy MCP fields of a
	// row written before the chain existed. A fork derives such a row's chain
	// from them, exactly as reading the row elsewhere does.
	MCPConfig  string
	MCPServers []string
	NoMCP      bool
	ExtraArgs  []string
}
