package tasktest

import (
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/tasks"
)

func runLedgerCases(t *testing.T, mk func(*testing.T) (tasks.Store, tasks.Ledger), foreignOwner func(*testing.T) string) {
	// Both implementations execute exactly the same named cases.
	t.Run("TestConformance", func(t *testing.T) {
		t.Run("HandlesMatchAssignHandles", func(t *testing.T) {
			a := assert.NewAborting(t)
			s, l := mk(t)
			ctx := t.Context()
			root, err := s.Add(ctx, l, "", []tasks.NewTask{{Name: "root"}, {Name: "tail"}})
			a.NoError(err)
			nested, err := s.Add(ctx, l, "root", []tasks.NewTask{{Name: "branch"}, {Name: "leaf"}})
			a.NoError(err)
			tip, err := s.Add(ctx, l, "branch", []tasks.NewTask{{Content: "tip"}})
			a.NoError(err)
			rows, err := s.List(ctx, tasks.ListFilter{Ledger: &l})
			a.NoError(err)
			want := tasks.AssignHandles(append(append(root, nested...), tip...))
			a.EqDeep(want, rows)
			a.Eq("1.1.1", tip[0].Handle)
		})
		t.Run("RefByName", func(t *testing.T) {
			a := assert.NewAborting(t)
			s, l := mk(t)
			ctx := t.Context()
			_, err := s.Add(ctx, l, "", []tasks.NewTask{{Name: "2a"}, {Name: "bees"}})
			a.NoError(err)
			_, err = s.Add(ctx, l, "", []tasks.NewTask{{Name: "valid"}, {Name: "2a"}})
			a.ErrorIs(err, tasks.ErrNameTaken)
			_, err = s.SetName(ctx, l, "2a", "123-4")
			a.ErrorIs(err, tasks.ErrBadName)
			_, err = s.SetName(ctx, l, "2a", "bees")
			a.ErrorIs(err, tasks.ErrNameTaken)
			r, err := s.SetName(ctx, l, "2a", "ants")
			a.NoError(err)
			a.Eq("1", r.Handle)
			_, err = s.Assign(ctx, l, "2a", "gone")
			a.ErrorIs(err, tasks.ErrNotFound)
			r, err = s.Assign(ctx, l, "ants", "worker")
			a.NoError(err)
			a.Eq("1", r.Handle)
			changed, err := s.Update(ctx, l, []tasks.Change{{Handle: "bees", Status: tasks.StatusBlocked}})
			a.NoError(err)
			a.Eq("2", changed[0].Handle)
			dropped, err := s.Drop(ctx, l, "bees", "not needed")
			a.NoError(err)
			a.Eq("2", dropped[0].Handle)
			rows, err := s.List(ctx, tasks.ListFilter{Ledger: &l, ScopeUnder: "does.not.match", IncludeDropped: true})
			a.NoError(err)
			a.Len(rows, 2)
		})
		t.Run("BlockedByReplaces", func(t *testing.T) {
			a := assert.NewAborting(t)
			s, l := mk(t)
			ctx := t.Context()
			_, err := s.Add(ctx, l, "", []tasks.NewTask{{Name: "a"}, {Name: "b"}, {Name: "c"}})
			a.NoError(err)
			row, err := s.SetBlockedBy(ctx, l, "a", []string{"b", "2"})
			a.NoError(err)
			a.EqDeep([]string{"2"}, row.BlockedBy)
			row, err = s.SetBlockedBy(ctx, l, "a", []string{"c"})
			a.NoError(err)
			a.EqDeep([]string{"3"}, row.BlockedBy)
			other := l
			other.Scope += ".project"
			foreign, err := s.Add(ctx, other, "", []tasks.NewTask{{Name: "other"}})
			a.NoError(err)
			_, err = s.SetBlockedBy(ctx, l, "a", []string{foreign[0].ID})
			a.ErrorIs(err, tasks.ErrCrossLedger)
			row, err = s.SetBlockedBy(ctx, l, "a", nil)
			a.NoError(err)
			a.Len(row.BlockedBy, 0)
		})
		t.Run("ForeignBlockerIsMissing", func(t *testing.T) {
			a := assert.NewAborting(t)
			s, l := mk(t)
			ctx := t.Context()
			_, err := s.Add(ctx, l, "", []tasks.NewTask{{Name: "target"}})
			a.NoError(err)
			other := tasks.Ledger{OwnerUserID: foreignOwner(t), Scope: l.Scope}
			a.NotEq(l.OwnerUserID, other.OwnerUserID)
			rows, err := s.Add(ctx, other, "", []tasks.NewTask{{Name: "foreign"}})
			a.NoError(err)
			for _, ref := range []string{rows[0].ID, uuid.NewString()} {
				_, err = s.SetBlockedBy(ctx, l, "target", []string{ref})
				a.ErrorIs(err, tasks.ErrNotFound)
			}
		})
		t.Run("BlockedByRefusesCycle", func(t *testing.T) {
			a := assert.NewAborting(t)
			s, l := mk(t)
			ctx := t.Context()
			_, err := s.Add(ctx, l, "", []tasks.NewTask{{Name: "a"}, {Name: "b"}, {Name: "c"}})
			a.NoError(err)
			_, err = s.SetBlockedBy(ctx, l, "a", []string{"a"})
			a.ErrorIs(err, tasks.ErrCycle)
			_, err = s.SetBlockedBy(ctx, l, "a", []string{"b"})
			a.NoError(err)
			_, err = s.SetBlockedBy(ctx, l, "b", []string{"c"})
			a.NoError(err)
			_, err = s.SetBlockedBy(ctx, l, "c", []string{"a"})
			a.ErrorIs(err, tasks.ErrCycle)
			rows, err := s.List(ctx, tasks.ListFilter{Ledger: &l})
			a.NoError(err)
			a.Len(rows[2].BlockedBy, 0)
		})
		t.Run("FrontierRules", func(t *testing.T) {
			a := assert.NewAborting(t)
			s, l := mk(t)
			ctx := t.Context()
			md := map[string]string{"want": ""}
			_, err := s.Add(ctx, l, "", []tasks.NewTask{{Name: "done"}, {Name: "dropped"}, {Name: "failed"}, {Name: "ready", Metadata: md}, {Name: "blocked", Metadata: md}, {Name: "held", Metadata: md}, {Name: "missing"}, {Name: "mismatch", Metadata: map[string]string{"want": "no"}}, {Name: "also-ready", Metadata: md}, {Name: "tenth", Metadata: md}})
			a.NoError(err)
			_, err = s.Add(ctx, l, "also-ready", []tasks.NewTask{{Metadata: md}})
			a.NoError(err)
			_, err = s.Update(ctx, l, []tasks.Change{{Handle: "done", Status: tasks.StatusCompleted}, {Handle: "failed", Status: tasks.StatusFailed}})
			a.NoError(err)
			_, err = s.Drop(ctx, l, "dropped", "gone")
			a.NoError(err)
			_, err = s.SetBlockedBy(ctx, l, "ready", []string{"done", "dropped"})
			a.NoError(err)
			_, err = s.SetBlockedBy(ctx, l, "blocked", []string{"failed"})
			a.NoError(err)
			_, err = s.Assign(ctx, l, "held", "worker")
			a.NoError(err)
			rows, err := s.Frontier(ctx, l, md, 0)
			a.NoError(err)
			a.Len(rows, 4)
			a.Eq("4", rows[0].Handle)
			a.Eq("9", rows[1].Handle)
			a.Eq("9.1", rows[2].Handle)
			a.Eq("10", rows[3].Handle)
			rows, err = s.Frontier(ctx, l, md, 1)
			a.NoError(err)
			a.Len(rows, 1)
			a.Eq("ready", rows[0].Name)
		})
		t.Run("ClaimIsExclusive", func(t *testing.T) {
			a := assert.NewAborting(t)
			s, l := mk(t)
			ctx := t.Context()
			_, err := s.Add(ctx, l, "", []tasks.NewTask{{Name: "target"}})
			a.NoError(err)
			start := make(chan struct{})
			results := make(chan error, 2)
			for _, assignee := range []string{"first", "second"} {
				go func() { <-start; _, e := s.Claim(ctx, l, "target", assignee); results <- e }()
			}
			close(start)
			one, two := <-results, <-results
			if one != nil {
				one, two = two, one
			}
			a.NoError(one)
			a.ErrorIs(two, tasks.ErrClaimed)
			rows, err := s.List(ctx, tasks.ListFilter{Ledger: &l})
			a.NoError(err)
			a.Eq(tasks.StatusInProgress, rows[0].Status)
			a.NotEq("", rows[0].Assignee)
		})
		t.Run("ClaimRefusesNonPending", func(t *testing.T) {
			a := assert.NewAborting(t)
			s, l := mk(t)
			ctx := t.Context()
			_, err := s.Add(ctx, l, "", []tasks.NewTask{{Name: "target"}})
			a.NoError(err)
			_, err = s.Update(ctx, l, []tasks.Change{{Handle: "target", Status: tasks.StatusBlocked}})
			a.NoError(err)
			_, err = s.Claim(ctx, l, "target", "worker")
			a.ErrorIs(err, tasks.ErrNotClaimable)
		})
		t.Run("ReleaseReturnsToFrontier", func(t *testing.T) {
			a := assert.NewAborting(t)
			s, l := mk(t)
			ctx := t.Context()
			_, err := s.Add(ctx, l, "", []tasks.NewTask{{Metadata: map[string]string{"keep": "yes"}}})
			a.NoError(err)
			_, err = s.Claim(ctx, l, "1", "worker")
			a.NoError(err)
			r, err := s.Release(ctx, l, "1")
			a.NoError(err)
			a.Eq("", r.Assignee)
			a.Eq(tasks.StatusPending, r.Status)
			a.Eq("worker", r.Metadata["released_from"])
			a.Eq("yes", r.Metadata["keep"])
			rows, err := s.Frontier(ctx, l, nil, 0)
			a.NoError(err)
			a.Len(rows, 1)
			a.Eq(r.ID, rows[0].ID)
		})
		t.Run("ReleaseRefusesTerminalTasks", func(t *testing.T) {
			for _, status := range []tasks.Status{tasks.StatusCompleted, tasks.StatusFailed, tasks.StatusDropped} {
				t.Run(string(status), func(t *testing.T) {
					a := assert.NewAborting(t)
					s, l := mk(t)
					ctx := t.Context()
					_, err := s.Add(ctx, l, "", []tasks.NewTask{{}})
					a.NoError(err)
					var before []tasks.Task
					if status == tasks.StatusDropped {
						before, err = s.Drop(ctx, l, "1", "obsolete")
					} else {
						before, err = s.Update(ctx, l, []tasks.Change{{Handle: "1", Status: status}})
					}
					a.NoError(err)
					_, err = s.Release(ctx, l, "1")
					a.ErrorIs(err, tasks.ErrNotClaimable)
					after, err := s.List(ctx, tasks.ListFilter{Ledger: &l, IncludeDropped: true})
					a.NoError(err)
					a.EqDeep(before, after)
				})
			}
		})
		t.Run("OrphanReleasesProjectLedgerRows", func(t *testing.T) {
			a := assert.NewAborting(t)
			s, child := mk(t)
			ctx := t.Context()
			project := child
			project.Scope = strings.TrimPrefix(child.Scope, "child.")
			// The Postgres fixture cleans the project's subtree separately.
			dead := "worker-" + uuid.NewString()
			for _, l := range []tasks.Ledger{project, child} {
				_, err := s.Add(ctx, l, "", []tasks.NewTask{{}})
				a.NoError(err)
				_, err = s.Claim(ctx, l, "1", dead)
				a.NoError(err)
			}
			rows, err := s.OrphanAssigned(ctx, dead)
			a.NoError(err)
			a.Len(rows, 2)
			for _, r := range rows {
				if r.Ledger() == child {
					a.Eq(tasks.StatusOrphaned, r.Status)
					a.Eq(dead, r.Assignee)
				} else {
					a.Eq(tasks.StatusPending, r.Status)
					a.Eq("", r.Assignee)
					a.Eq(dead, r.Metadata["released_from"])
				}
			}
		})
		t.Run("LedgersCounts", func(t *testing.T) {
			a := assert.NewAborting(t)
			s, l := mk(t)
			ctx := t.Context()
			nested := l
			nested.Scope += ".nested"
			_, err := s.Add(ctx, l, "", []tasks.NewTask{{}, {}})
			a.NoError(err)
			_, err = s.Update(ctx, l, []tasks.Change{{Handle: "1", Status: tasks.StatusCompleted}})
			a.NoError(err)
			_, err = s.Add(ctx, nested, "", []tasks.NewTask{{}})
			a.NoError(err)
			ledgers, err := s.Ledgers(ctx, l.OwnerUserID, l.Scope)
			a.NoError(err)
			a.Len(ledgers, 2)
			a.Eq(l, ledgers[0].Ledger)
			a.Eq(1, ledgers[0].Counts[tasks.StatusPending])
			a.Eq(1, ledgers[0].Counts[tasks.StatusCompleted])
			a.Eq(nested, ledgers[1].Ledger)
			rows, err := s.List(ctx, tasks.ListFilter{ScopeUnder: l.Scope})
			a.NoError(err)
			a.Len(rows, 3)
		})
	})
}
