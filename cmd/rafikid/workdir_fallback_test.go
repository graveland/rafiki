package main

import (
	"context"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/multigres/testkit/assert"
	"go.graveland.dev/rafiki/pkg/childstore"
	"go.graveland.dev/rafiki/pkg/childstoredb"
	"go.graveland.dev/rafiki/pkg/clock"
	"go.graveland.dev/rafiki/pkg/eventbuf"
	"go.graveland.dev/rafiki/pkg/execpool"
	"go.graveland.dev/rafiki/pkg/executor"
	"go.graveland.dev/rafiki/pkg/executorpb"
	"go.graveland.dev/rafiki/pkg/executorpb/executorpbconnect"
	"go.graveland.dev/rafiki/pkg/executors"
	"go.graveland.dev/rafiki/pkg/fundi/tools"
	"go.graveland.dev/rafiki/pkg/inbox"
	"go.graveland.dev/rafiki/pkg/protocol"
	"go.graveland.dev/rafiki/pkg/recall"
	"go.graveland.dev/rafiki/pkg/skills"
	"go.graveland.dev/rafiki/pkg/users"
)

// homeView simulates the home executor's separate filesystem on the same host
// as the test. All workspace creation and calls still run a real server.
type homeView struct {
	*executor.Server
	path       string
	reads      atomic.Int32
	skillReads atomic.Int32
	factsReads atomic.Int32
	factsErr   error
	legacy     bool
	loseSwitch bool
}

func (h *homeView) Provision(ctx context.Context, req *connect.Request[executorpb.ProvisionRequest]) (*connect.Response[executorpb.ProvisionResponse], error) {
	path := req.Msg.GetWorkdir()
	if path != "" {
		path = h.path
	}
	return h.Server.Provision(ctx, connect.NewRequest(&executorpb.ProvisionRequest{Workdir: path, AllowMissingWorkdir: !h.legacy && req.Msg.GetAllowMissingWorkdir()}))
}

func (h *homeView) ProjectContext(ctx context.Context, req *connect.Request[executorpb.ProjectContextRequest]) (*connect.Response[executorpb.ProjectContextResponse], error) {
	h.reads.Add(1)
	return h.Server.ProjectContext(ctx, req)
}

func (h *homeView) ProjectFacts(ctx context.Context, req *connect.Request[executorpb.ProjectFactsRequest]) (*connect.Response[executorpb.ProjectFactsResponse], error) {
	h.factsReads.Add(1)
	if h.factsErr != nil {
		return nil, h.factsErr
	}
	return h.Server.ProjectFacts(ctx, req)
}

func (h *homeView) ProjectSkills(ctx context.Context, req *connect.Request[executorpb.ProjectSkillsRequest]) (*connect.Response[executorpb.ProjectSkillsResponse], error) {
	h.skillReads.Add(1)
	return h.Server.ProjectSkills(ctx, req)
}

// Fail the first switch frame after the executor has committed the change.
type lostSwitchInterceptor struct{ connect.Interceptor }

func (lostSwitchInterceptor) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc { return next }
func (lostSwitchInterceptor) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return func(ctx context.Context, conn connect.StreamingHandlerConn) error {
		return next(ctx, lostSwitchConn{conn})
	}
}

type lostSwitchConn struct{ connect.StreamingHandlerConn }

func (c lostSwitchConn) Send(msg any) error {
	if r, ok := msg.(*executorpb.ExecuteResponse); ok && r.GetWorkdir().GetState() == executorpb.WorkdirNotice_SWITCHED {
		return connect.NewError(connect.CodeCanceled, errors.New("switch reply lost"))
	}
	return c.StreamingHandlerConn.Send(msg)
}

func workdirTestPool(t *testing.T, servers map[string]*homeView) (*execpool.Pool, context.Context) {
	return workdirTestPoolWithRows(t, servers, nil)
}

func workdirTestPoolWithRows(t *testing.T, servers map[string]*homeView, rows map[string]executors.Executor) (*execpool.Pool, context.Context) {
	t.Helper()
	ck := assert.NewAborting(t)
	parent, err := os.MkdirTemp("/tmp", "wd-")
	ck.Require().NoError(err)
	t.Cleanup(func() { _ = os.RemoveAll(parent) })
	sock := filepath.Join(parent, "s")
	ln, err := net.Listen("unix", sock)
	ck.Require().NoError(err)
	t.Cleanup(func() { _ = ln.Close() })
	if rows == nil {
		rows = make(map[string]executors.Executor)
		for id := range servers {
			rows[id] = row(id, id)
		}
	}
	pool := execpool.New(pushEnrollingStore{byToken: rows})
	go func() { _ = pool.Serve(ln) }()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	for id, srv := range servers {
		t.Cleanup(func() { _ = srv.Close() })
		var opts []connect.HandlerOption
		if srv.loseSwitch {
			opts = append(opts, connect.WithInterceptors(lostSwitchInterceptor{}))
		}
		_, h := executorpbconnect.NewExecutorServiceHandler(srv, opts...)
		go func() {
			_ = execpool.Connect(ctx, execpool.ConnectOptions{SocketPath: sock, EnrollToken: id, Handler: h})
		}()
	}
	for len(pool.Live()) != len(servers) {
		select {
		case <-ctx.Done():
			t.Fatal("executors must join")
		case <-time.After(5 * time.Millisecond):
		}
	}
	return pool, ctx
}

func TestWorkdirFallbackHomeUsesOtherProjectAndReprovisionsPending(t *testing.T) {
	ck := assert.NewAborting(t)
	root, err := filepath.EvalSymlinks(t.TempDir())
	ck.Require().NoError(err)
	missing := filepath.Join(root, "arriving-project")
	sourcePath := t.TempDir()
	ck.NoError(os.WriteFile(filepath.Join(sourcePath, "CLAUDE.md"), []byte("UNIQUE_OTHER_PROJECT"), 0o600))
	home := &homeView{Server: executor.NewServer(executor.Options{Root: root}), path: missing}
	source := &homeView{Server: executor.NewServer(executor.Options{Root: t.TempDir()}), path: sourcePath}
	pool, ctx := workdirTestPool(t, map[string]*homeView{"home": home, "source": source})
	c := newTestController(t)
	c.execPool = pool
	req := baseRequest()
	req.HomeExecutor = "home"
	req.Executors = []string{"home", "source"}
	req.Cwd = sourcePath
	ro, err := c.agentRuntimeOptionsFor(req, "c_workdir", false, "", "", "", "")
	ck.Require().NoError(err, "non-home hit admits the spawn")
	ck.StrContains(*ro.ProjectContext, "UNIQUE_OTHER_PROJECT")
	ck.Eq(int32(1), source.reads.Load())
	ck.Eq(int32(0), home.reads.Load())
	be := c.boundExecutorFor("c_workdir")
	execID, ws, ok := be.Current()
	ck.True(ok, "home remains bound during fallback")
	ck.Eq("home", execID)
	call := func() (string, string) {
		t.Helper()
		target := &tools.ExecutorTarget{Requested: "home"}
		res, err := be.Execute(tools.WithExecutorTarget(ctx, target), "bash", []byte(`{"command":"pwd"}`))
		ck.Require().NoError(err)
		return target.Note, strings.TrimSpace(res.Text)
	}
	fallback := "[home: " + missing + " not found, running in " + root + "]"
	note, pwd := call()
	ck.Eq(fallback, note)
	ck.Eq(root, pwd)
	// Lose the remote workspace while the connection stays healthy. The next
	// call must re-provision from the requested path, not pin the fallback root.
	ck.NoError(pool.Release(ctx, "home", ws))
	note, pwd = call()
	ck.Eq(fallback, note)
	ck.Eq(root, pwd)
	_, replacement, _ := be.Current()
	ck.NotEq(ws, replacement)
	ck.NoError(os.Mkdir(missing, 0o700))
	note, pwd = call()
	ck.Eq("[home: now running in "+missing+"]", note)
	ck.Eq(missing, pwd)
	note, pwd = call()
	ck.Eq("", note)
	ck.Eq(missing, pwd)
	ck.Eq(int32(1), source.reads.Load(), "source is read only once")
	ck.Eq(int32(0), home.reads.Load(), "later switch must not load context again")
	t.Run("resume restores the durable project without another read", func(t *testing.T) {
		ck := assert.NewAborting(t)
		sess := &childstore.Session{
			ChildID: "c_workdir", Kind: protocol.KindFundi, Cwd: req.Cwd, Model: req.Model,
			ExecutorSet: req.Executors, Labels: map[string]string{homeExecutorLabel: "home"},
			WorkspaceProject: be.workspaceProject(),
		}
		c.children = childstoredb.New(scratchPool(t))
		c.st.Insert(sess)
		ck.NoError(c.writeRecord(sess.ChildID))
		be.enableProjectPublication() // same targeted write as a fresh spawn
		records, err := c.children.List(t.Context())
		ck.NoError(err)
		ck.Require().Len(records, 1)

		resumeController := newTestController(t)
		resumeController.execPool = pool
		restored := childstore.SessionFromRecord(records[0])
		resumeController.st.Insert(restored)
		ck.NoError(os.WriteFile(filepath.Join(sourcePath, "CLAUDE.md"), []byte("CHANGED_PROJECT"), 0o600))
		req := resumeRequestFromSnapshot(restored.Snapshot(), "")
		ro, err := resumeController.agentRuntimeOptionsFor(req, sess.ChildID, true, "", "", "", "")
		ck.Require().NoError(err)
		ck.StrContains(*ro.ProjectContext, "UNIQUE_OTHER_PROJECT")
		ck.Eq(int32(1), source.reads.Load())
		ck.Eq(int32(0), home.reads.Load())
	})
}

func TestWorkdirProjectSourceUsesSetOrderAtSpawnAndResume(t *testing.T) {
	for _, resume := range []bool{false, true} {
		name := "spawn"
		if resume {
			name = "resume with no saved context"
		}
		t.Run(name, func(t *testing.T) {
			ck := assert.NewAborting(t)
			c, fb, be, reach := homeFixture(t, "a", "z")
			req := baseRequest()
			req.Executors = []string{"z", "a"}
			if resume {
				c.st.Insert(&childstore.Session{ChildID: be.childID, Kind: protocol.KindFundi, Cwd: req.Cwd, ExecutorSet: req.Executors})
			}
			second := make(chan struct{})
			fb.onProvisionCtx = func(ctx context.Context, id string) {
				if id == "a" {
					close(second)
					return
				}
				select {
				case <-second:
				case <-ctx.Done():
				}
			}
			home, _, err := c.resolveHomeExecutor(t.Context(), req, be, reach)
			ck.Require().NoError(err)
			ck.Eq("", home, "ambiguous placement must not choose a home")
			info := c.homeInfo(t.Context(), req, executorOwner{}, be, home, false, nil, reach)
			ck.Eq("z:ctx", info.Project, "use declared set order rather than reply or lexical order")
		})
	}
}

type workspaceProjectSink struct {
	stubChildStore
	writes chan childstore.WorkspaceProjectContext
}

func (s workspaceProjectSink) SetWorkspaceProject(_ context.Context, _ string, project *childstore.WorkspaceProjectContext) error {
	s.writes <- *project
	return nil
}

func TestWorkdirLateProjectAtSwitchOrReprovision(t *testing.T) {
	for _, mode := range []string{"switch", "reprovision", "legacy", "lost-switch", "durable-row"} {
		t.Run(mode, func(t *testing.T) {
			ck := assert.NewAborting(t)
			root, err := filepath.EvalSymlinks(t.TempDir())
			ck.Require().NoError(err)
			wanted := filepath.Join(root, "arriving")
			srv := &homeView{Server: executor.NewServer(executor.Options{Root: root}), path: wanted, legacy: mode == "legacy", loseSwitch: mode == "lost-switch"}
			pool, ctx := workdirTestPool(t, map[string]*homeView{"machine": srv})
			c := newTestController(t)
			const id = "c_workdir_late"
			writes := make(chan childstore.WorkspaceProjectContext, 5)
			c.children = workspaceProjectSink{writes: writes}
			if mode == "durable-row" {
				c.children = childstoredb.New(scratchPool(t))
			}
			steers := make(chan inbox.Inbound, 5)
			c.evbuf = eventbuf.New(eventbuf.Config{}, clock.NewFakeClock(time.Now()))
			c.evbuf.SetFlush(func(_, _ string, orphans []inbox.Inbound) {
				for _, m := range orphans {
					steers <- m
				}
			})
			// Spawn while no executor answers, then let the first named call bind.
			c.execPool = &fakePool{}
			req := baseRequest()
			req.Executors, req.Cwd = []string{"machine"}, wanted
			var warnings []string
			ro, err := c.agentRuntimeOptionsFor(req, id, false, "", "", "", "", &warnings)
			ck.Require().NoError(err)
			ck.Eq("", *ro.ProjectContext)
			ck.Require().Len(warnings, 1)
			ck.StrContains(warnings[0], unboundWarningPrefix)
			c.execPool = pool
			c.st.Insert(&childstore.Session{ChildID: id, Kind: protocol.KindFundi, Cwd: wanted, ExecutorSet: req.Executors})
			be := c.boundExecutorFor(id)
			ck.Require().NoError(c.writeRecord(id))
			be.enableProjectPublication()
			call := func(tool, args string) (string, string, error) {
				target := &tools.ExecutorTarget{Requested: "machine"}
				res, err := be.Execute(tools.WithExecutorTarget(ctx, target), tool, []byte(args))
				return target.Note, strings.TrimSpace(res.Text), err
			}
			note, pwd, err := call("bash", `{"command":"pwd"}`)
			ck.Require().NoError(err)
			ck.Eq(root, pwd)
			ck.Eq("[machine: "+wanted+" not found, running in "+root+"]", note)
			ck.Eq(int32(0), srv.reads.Load())
			dir := filepath.Join(wanted, ".claude", "skills", "late-skill")
			ck.Require().NoError(os.MkdirAll(dir, 0o700))
			ck.Require().NoError(os.WriteFile(filepath.Join(dir, "SKILL.md"), []byte("---\nname: late-skill\ndescription: a late skill\n---\n\nSkill body"), 0o600))
			ck.Require().NoError(os.WriteFile(filepath.Join(wanted, "CLAUDE.md"), []byte("LATE_INSTRUCTIONS"), 0o600))
			if mode == "reprovision" {
				ck.Require().NoError(pool.Release(ctx, "machine", be.Bindings()["machine"]))
				// A read can be safely retried after a lost workspace.
				note, _, err = call("read", `{"path":"CLAUDE.md"}`)
			} else {
				if mode == "lost-switch" {
					_, _, lost := call("bash", `{"command":"pwd"}`)
					ck.Require().Error(lost)
				}
				note, pwd, err = call("bash", `{"command":"pwd"}`)
				ck.Eq(wanted, pwd)
			}
			ck.Require().NoError(err)
			ck.Eq("[machine: now running in "+wanted+"]", note)
			select {
			case m := <-steers:
				ck.Eq(inbox.ModeSteer, m.Mode)
				ck.StrContains(m.Text, "Project instructions from machine:")
				ck.StrContains(m.Text, "LATE_INSTRUCTIONS")
			case <-ctx.Done():
				t.Fatal("no project steer delivered")
			}
			if mode == "durable-row" {
				records, err := c.children.List(ctx)
				ck.Require().NoError(err)
				ck.Require().Len(records, 1)
				project := childstore.SessionFromRecord(records[0]).WorkspaceProject
				ck.Require().NotNil(project)
				ck.StrContains(project.Text, "LATE_INSTRUCTIONS")
				ck.Eq("machine", project.Executor)
			} else {
				select {
				case project := <-writes:
					ck.StrContains(project.Text, "LATE_INSTRUCTIONS")
					ck.Eq("machine", project.Executor)
				default:
					t.Fatal("snapshot was not written before the steer")
				}
			}

			snap, ok := c.st.Get(id)
			ck.True(ok)
			ck.Require().NotNil(snap.WorkspaceProject)
			ck.StrContains(snap.WorkspaceProject.Text, "LATE_INSTRUCTIONS")
			remote, err := be.ProjectSkills(ctx)
			ck.Require().NoError(err)
			ck.Require().Len(remote, 1)
			ck.Eq("late-skill", remote[0].Name)
			note, pwd, err = call("bash", `{"command":"pwd"}`)
			ck.Require().NoError(err)
			ck.Eq("", note)
			ck.Eq(wanted, pwd)
			ck.Eq(int32(1), srv.reads.Load())
			ck.Eq(int32(1), srv.skillReads.Load())
			ck.Len(writes, 0)
		})
	}
}

// A switch that overlaps the spawn read waits for that read, even before the
// child row exists. Publishing later must save the winner exactly once.
func TestWorkdirProjectLoadOverlapsSpawnAndPublication(t *testing.T) {
	ck := assert.NewAborting(t)
	_, _, be, _ := homeFixture(t, "spawn", "switch")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	entered, unblock := make(chan struct{}), make(chan struct{})
	spawned, switched := make(chan string, 1), make(chan string, 1)
	writes := make(chan string, 2)
	be.onProjectContext = func(project *childstore.WorkspaceProjectContext, _ bool) { writes <- project.Text }
	go func() {
		text, _ := be.loadWorkspaceProject(ctx, "spawn", false, func(ctx context.Context) (string, []skills.SkillMeta, error) {
			close(entered)
			select {
			case <-unblock:
				return "spawn project", nil, nil
			case <-ctx.Done():
				return "", nil, ctx.Err()
			}
		})
		spawned <- text
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("spawn read did not begin")
	}
	// Cancellation inside a concurrent waiter distinguishes actual waiting from
	// a second fetch, without using a scheduling delay for the assertion.
	canceled, stop := context.WithCancel(ctx)
	stop()
	unexpectedRead := func(context.Context) (string, []skills.SkillMeta, error) { return "second read", nil, nil }
	_, err := be.loadWorkspaceProject(canceled, "switch", true, unexpectedRead)
	ck.Require().ErrorIs(err, context.Canceled)
	go func() { text, _ := be.loadWorkspaceProject(ctx, "switch", true, unexpectedRead); switched <- text }()
	close(unblock)
	ck.Eq("spawn project", <-spawned)
	ck.Eq("spawn project", <-switched)
	ck.Len(writes, 0, "no write before row creation")
	be.enableProjectPublication()
	be.enableProjectPublication()
	ck.Require().Len(writes, 1)
	ck.Eq("spawn project", <-writes)
}

func TestWorkdirProjectOrderPlacesUndeclaredExecutorsLast(t *testing.T) {
	candidates := []executors.Executor{row("a", "a"), row("z", "z"), row("y", "y")}
	got := workspaceProjectOrder(candidates, []string{"z", "y"})
	assert.NewAborting(t).EqDeep([]string{"z", "y", "a"}, []string{got[0].ID, got[1].ID, got[2].ID})
}

func TestMemoryBlockUsesVerifiedWorkdirSource(t *testing.T) {
	for _, tc := range []struct {
		name, home, wantProject        string
		homeHasCwd, sourceUnavailable  bool
		homeContainer, sourceContainer bool
		legacyHome                     bool
		parentArtifact, parentProject  bool
		foreignArtifact                bool
		wantInherited                  bool
	}{
		{name: "pending home", home: "home", wantProject: "source-project"},
		{name: "legacy pending home", home: "home", wantProject: "source-project", legacyHome: true},
		{name: "ambiguous home", homeHasCwd: true, wantProject: "source-project"},
		{name: "home only", home: "home", homeHasCwd: true, wantProject: "home-project"},
		{name: "selected source unavailable", homeHasCwd: true, sourceUnavailable: true},
		{name: "container source and native home", home: "home", sourceContainer: true, parentArtifact: true, parentProject: true, wantInherited: true, wantProject: "demo"},
		{name: "native source and container home", home: "home", homeContainer: true, parentArtifact: true, parentProject: true, wantProject: "source-project"},
		{name: "container source without parent artifact", home: "home", sourceContainer: true, wantProject: "source-project"},
		{name: "container source without parent project", home: "home", sourceContainer: true, parentArtifact: true, wantProject: "source-project"},
		{name: "container source with foreign parent artifact", home: "home", sourceContainer: true, parentArtifact: true, parentProject: true, foreignArtifact: true, wantProject: "source-project"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := memoryBlockFixture(t)
			ck := assert.NewAborting(t)
			repo := func(slug string) string {
				dir := memoryBlockRepo(t)
				cmd := exec.CommandContext(t.Context(), "git", "config", "rafiki.project", slug)
				cmd.Dir = dir
				out, err := cmd.CombinedOutput()
				ck.Require().NoError(err, "git config: %s", out)
				ck.NoError(os.WriteFile(filepath.Join(dir, "CLAUDE.md"), []byte("Instructions for "+slug), 0o600))
				return dir
			}
			homeRoot, homePath, sourcePath := repo("wrong-root"), repo("home-project"), repo("source-project")
			if !tc.homeHasCwd {
				homePath = filepath.Join(homeRoot, "missing-project")
			}
			home := &homeView{Server: executor.NewServer(executor.Options{Root: homeRoot, NoLSP: true}), path: homePath, legacy: tc.legacyHome}
			source := &homeView{Server: executor.NewServer(executor.Options{Root: t.TempDir(), NoLSP: true}), path: sourcePath}
			if tc.sourceUnavailable {
				source.factsErr = connect.NewError(connect.CodeUnavailable, errors.New("private peer detail"))
			}
			if tc.wantProject == "home-project" {
				t.Cleanup(func() { _ = source.Close() })
			}
			views := map[string]*homeView{"home": home}
			req := baseRequest()
			req.Cwd, req.HomeExecutor = sourcePath, tc.home
			req.Executors = []string{"home"}
			if tc.wantProject != "home-project" {
				views["source"] = source
				req.Executors = []string{"source", "home"} // source wins if both find the cwd
			}
			rows := make(map[string]executors.Executor)
			for id := range views {
				entry := row(id, id)
				entry.OwnerUserID = f.owner
				if (id == "home" && tc.homeContainer) || (id == "source" && tc.sourceContainer) {
					entry.Isolation = "container"
				}
				rows[id] = entry
			}
			pool, _ := workdirTestPoolWithRows(t, views, rows)
			f.ctrl.execPool = pool
			for _, slug := range []string{"home-project", "source-project", "wrong-root", "demo"} {
				putSpawnMemory(t, f, "projects."+slug, "hook for "+slug)
			}
			putSpawnMemory(t, f, "user", "user hook")
			if tc.homeContainer || tc.sourceContainer {
				parent := uniqueForkName("workdir-parent")
				f.ctrl.st.Insert(&childstore.Session{
					ChildID: parent, OwnerUserID: f.owner, Kind: protocol.KindFundi,
					Status: protocol.StatusIdle, MaxDepth: 1, MaxChildren: 2, ExecutorSet: req.Executors,
				})
				t.Cleanup(func() { f.ctrl.st.Delete(parent) })
				req.ParentChildID = parent
				if tc.parentArtifact {
					parentReq := protocol.SpawnRequest{Kind: protocol.KindFundi}
					if tc.parentProject {
						parentReq.Cwd = memoryBlockRepo(t)
					}
					artifactOwner := f.owner
					if tc.foreignArtifact {
						// Keep the session owner valid for spawn admission; only the saved artifact is foreign.
						artifactOwner = insertOwnerUser(t, f.pool, uniqueForkName("foreign-parent-artifact"), false)
					}
					_, err := f.ctrl.spawnMemoryBlock(t.Context(), parentReq, parent, artifactOwner, true, false, false, localProjectFacts(parentReq.Cwd))
					ck.Require().NoError(err)
					if tc.foreignArtifact {
						artifact := readSpawnMemoryBlock(t, f, parent)
						ck.Eq(artifactOwner, artifact.OwnerUserID)
						ck.Eq("demo", artifact.Project)
					}
				}
			}
			res, err := f.ctrl.Spawn(t.Context(), req, users.Identity{UserID: f.owner})
			ck.Require().NoError(err)
			block := readSpawnMemoryBlock(t, f, res.ChildID)
			ck.Eq(tc.wantProject, block.Project)
			ck.Eq(tc.wantInherited, block.Rule == recall.RuleInherited)
			ck.StrContains(block.Body, "user hook")
			ck.NotStrContains(block.Body, "wrong-root")
			snap, ok := f.ctrl.st.Get(res.ChildID)
			ck.Require().True(ok)
			ck.Eq(tc.home, snap.Labels[homeExecutorLabel])
			ck.Require().True(snap.WorkspaceProject != nil)
			if tc.wantProject == "home-project" {
				ck.StrContains(snap.WorkspaceProject.Text, "Instructions for home-project")
				ck.Eq(int32(1), home.factsReads.Load())
			} else {
				ck.StrContains(snap.WorkspaceProject.Text, "Instructions for source-project")
				wantReads := int32(1)
				if tc.wantInherited {
					wantReads = 0
				}
				ck.Eq(wantReads, source.factsReads.Load(), "inherit without facts; otherwise do not retry or reprovision")
				ck.Eq(int32(0), home.factsReads.Load())
				ck.NotStrContains(block.Body, "hook for home-project")
			}
			if tc.sourceUnavailable {
				ck.StrContains(block.Body, "Project: none (user memories only).")
				ck.StrContains(block.Body, "no executor could read the working directory")
				ck.NotStrContains(block.Body, "hook for source-project")
				ck.NotStrContains(block.Body, "private peer detail")
			} else {
				ck.StrContains(block.Body, "hook for "+tc.wantProject)
			}
			if tc.legacyHome {
				// The legacy home handle really points at a ready root; the
				// executor cannot distinguish it from a requested cwd.
				be := f.ctrl.boundExecutorFor(res.ChildID)
				_, err := be.projectFactsOn(t.Context(), "home", "")
				ck.ErrorIs(err, errNoProjectExecutor)
				ck.Eq(int32(0), home.factsReads.Load())
			}
			if tc.name == "pending home" {
				// A later named tool call can leave a root-scoped binding on
				// the same executor. The executor ID alone is insufficient.
				be := f.ctrl.boundExecutorFor(res.ChildID)
				sourceID, verifiedWorkspace := be.projectSourceWorkspace()
				ws, ok := be.forget("source")
				ck.Require().True(ok)
				_, err = be.projectFactsOn(t.Context(), sourceID, verifiedWorkspace)
				ck.True(errors.Is(err, errNoProjectExecutor))
				_, rebound := be.forget("source")
				ck.False(rebound, "facts must not create a replacement binding")
				ck.NoError(pool.Release(t.Context(), "source", ws))
				_, err = be.clientFor(t.Context(), "source")
				ck.Require().NoError(err)
				_, err = be.projectFactsOn(t.Context(), sourceID, verifiedWorkspace)
				ck.True(errors.Is(err, errNoProjectExecutor))
				ck.Eq(int32(1), source.factsReads.Load())
				ck.Eq(int32(0), home.factsReads.Load())
			}
		})
	}
}

func TestWorkdirLateProjectClearsOldProbeHandle(t *testing.T) {
	ck := assert.NewAborting(t)
	_, _, be, _ := homeFixture(t, "spawn", "switch")
	be.preferProjectSource("spawn", "verified-on-spawn")
	_, err := be.loadWorkspaceProject(t.Context(), "switch", true, func(context.Context) (string, []skills.SkillMeta, error) {
		return "late instructions", nil, nil
	})
	ck.Require().NoError(err)
	id, ws := be.projectSourceWorkspace()
	ck.Eq("switch", id)
	ck.Eq("", ws)
}

func TestMemoryBlockNoProjectSource(t *testing.T) {
	f := memoryBlockFixture(t)
	f.ctrl.execPool = &fakePool{}
	ck := assert.NewAborting(t)
	req := baseRequest()
	req.Cwd = memoryBlockRepo(t) // Local facts would incorrectly match demo.
	putSpawnMemory(t, f, "user", "user hook")
	putSpawnMemory(t, f, "projects.demo", "project hook")
	res, err := f.ctrl.Spawn(t.Context(), req, users.Identity{UserID: f.owner})
	ck.Require().NoError(err)
	block := readSpawnMemoryBlock(t, f, res.ChildID)
	ck.Eq("", block.Project)
	ck.StrContains(block.Body, "user hook")
	ck.StrContains(block.Body, "no executor could read the working directory")
	ck.NotStrContains(block.Body, "project hook")
}
