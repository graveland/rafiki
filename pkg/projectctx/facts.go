package projectctx

// Facts is what project matching reads from a working directory. It is gathered
// where the directory lives (an executor, or the CLI's own host) and carries no
// credentials: remote URLs have their userinfo removed before they are stored here.
type Facts struct {
	Cwd              string
	InGit            bool
	GitToplevel      string
	MainCheckout     string // parent of `git rev-parse --git-common-dir`; equal for every worktree
	GitConfigProject string // `git config rafiki.project`, "" when unset
	Remotes          []Remote
	Markers          []Marker
}

// Remote is one git remote, sorted by Name in Facts.Remotes.
type Remote struct {
	Name string
	URL  string
}

// Marker is one `rafiki-project: <slug>` line found in an instruction file.
// Facts.Markers is ordered deepest directory first, and within one directory
// CLAUDE.md before AGENTS.md.
type Marker struct {
	Dir  string // absolute directory holding the file
	File string // "CLAUDE.md" or "AGENTS.md"
	Slug string // the raw value after "rafiki-project:", trimmed
}
