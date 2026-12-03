package main

import (
	"context"
	"errors"
	"testing"

	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/skills"

	"github.com/multigres/testkit/assert"
)

// fakeProjectContextFetcher implements the narrow projectContextFetcher
// interface the daemon's fetch consults.
type fakeProjectContextFetcher struct {
	content string
	err     error
}

func (f fakeProjectContextFetcher) ProjectContext(context.Context) (string, error) {
	return f.content, f.err
}

func TestFetchProjectContext(t *testing.T) {
	c := assert.NewCollecting(t)
	got, err := fetchProjectContext(context.Background(), fakeProjectContextFetcher{content: "EXECUTOR_MARKER"})
	c.Require().NoError(err, "fetchProjectContext")
	c.Eq("EXECUTOR_MARKER", got, "got")

	if _, err := fetchProjectContext(context.Background(), fakeProjectContextFetcher{err: errors.New("boom")}); err == nil {
		t.Error("a fetch error was swallowed")
	}

	// A client that is not a projectContextFetcher is not an error: the empty
	// string is still passed down as a non-nil pointer, which is what keeps the
	// daemon from falling back to its own cwd.
	got, err = fetchProjectContext(context.Background(), struct{}{})
	c.False(err != nil || got != "", "non-fetcher: got (%q, %v), want (\"\", nil)", got, err)
	got, err = fetchProjectContext(context.Background(), nil)
	c.False(err != nil || got != "", "nil: got (%q, %v), want (\"\", nil)", got, err)
}

// TestAgentRuntimeOptionsNoExecutorLeavesProjectContextNil pins the negative
// path: a child with no executor must load context files exactly as it does
// today. That is the path every existing user is on, and the one this refactor
// is most likely to break silently — a child that quietly loses its CLAUDE.md
// looks like a model getting worse, not like a bug.
func TestAgentRuntimeOptionsNoExecutorLeavesProjectContextNil(t *testing.T) {
	ck := assert.NewCollecting(t)
	c := newTestController(t)
	req := protocol.SpawnRequest{
		Kind:  protocol.KindFundi,
		Cwd:   t.TempDir(),
		Model: "anthropic/claude-sonnet-4-5",
	}
	ro, err := c.spawnAgentRuntimeOptions(req, "c_noexec", false, "", "")
	ck.Require().NoError(err, "spawnAgentRuntimeOptions")
	ck.Nil(ro.Executor, "Executor should be nil for a child with no executor")
	if ro.ProjectContext != nil {
		t.Errorf("ProjectContext = %v, want nil for a child with no executor", *ro.ProjectContext)
	}
}

// RefreshProjectContext is what lets a /clear pick up an edited CLAUDE.md: it
// must re-read from the executor rather than answer from the spawn-time cache,
// and publish the result so a resume does not fall back to the old text.
func TestBoundExecutorRefreshProjectContextReplacesTheStaleSnapshot(t *testing.T) {
	ck := assert.NewAborting(t)
	_, _, be, _ := homeFixture(t, "a", "b")
	be.setHome("b")

	// Seed the stale snapshot a real spawn would have loaded.
	be.projectMu.Lock()
	be.projectExecutor, be.projectText, be.projectLoaded = "b", "SPAWN_TIME_INSTRUCTIONS", true
	be.projectReady = true
	be.projectMu.Unlock()
	var published []string
	be.onProjectContext = func(p *childstore.WorkspaceProjectContext, switched bool) {
		ck.False(switched, "a refresh is not a workspace move")
		published = append(published, p.Text)
	}

	got, _, err := be.RefreshProjectContext(context.Background())
	ck.Require().NoError(err, "RefreshProjectContext")
	ck.Eq("b:ctx", got, "the refresh must re-read from the executor, not replay the cache")
	ck.Eq("b:ctx", be.projectText, "the cached snapshot must be updated")
	ck.EqDeep([]string{"b:ctx"}, published, "the refreshed snapshot must be published")
}

// A bootstrap read that started before a /clear refresh must not apply its
// (older) result over the refreshed snapshot, and must report the winner. This
// is the generation guard's whole job: without it a late read can clobber the
// prompt's source and, on the late path, steer the child with stale text.
func TestSupersededProjectReadCannotClobberARefresh(t *testing.T) {
	ck := assert.NewAborting(t)
	_, _, be, _ := homeFixture(t, "a")
	be.setHome("a")

	started := make(chan struct{})
	release := make(chan struct{})
	result := make(chan string, 1)
	go func() {
		text, _ := be.loadWorkspaceProject(context.Background(), "a", true,
			func(context.Context) (string, []skills.SkillMeta, error) {
				close(started)
				<-release
				return "STALE_BOOTSTRAP", nil, nil
			})
		result <- text
	}()
	<-started

	// What RefreshProjectContext does: bump the generation before its read, then
	// install the newer snapshot.
	be.projectMu.Lock()
	be.projectGen++
	be.projectText, be.projectLoaded = "FRESH_REFRESH", true
	be.projectMu.Unlock()
	close(release)

	ck.Eq("FRESH_REFRESH", <-result, "a superseded read must report the winner")
	ck.Eq("FRESH_REFRESH", be.projectText, "a superseded read must not clobber the refreshed snapshot")
}
