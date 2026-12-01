package recall

// ProjectRule names the matching rule that chose a project.
type ProjectRule string

const (
	RuleNone         ProjectRule = "none"
	RuleGitConfig    ProjectRule = "git-config"
	RuleDirMapping   ProjectRule = "dir-mapping"
	RuleMarker       ProjectRule = "marker"
	RuleLinkedRemote ProjectRule = "linked-remote"
	RuleRepoName     ProjectRule = "repo-name"
	RuleBasename     ProjectRule = "basename"
	RuleInherited    ProjectRule = "inherited"
)

// ProjectMatch is the result of matching a working directory to a project.
// Slug is "" exactly when Rule is RuleNone.
type ProjectMatch struct {
	Slug     string
	Rule     ProjectRule
	Detail   string   // what the rule read, for the rendered line: a canonical key, a marker file
	Problems []string // bounded, deterministic order
}

// MemoryBlock is the persisted artifact of one child's rendered memory block.
type MemoryBlock struct {
	ChildID         string
	OwnerUserID     string // "" when the child resolved to no owner
	RendererVersion int
	Project         string
	Rule            ProjectRule
	Eligible        bool
	Digest          []byte // sha256 of Body
	Body            string // "" when not eligible
}
