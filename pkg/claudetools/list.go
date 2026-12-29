// SPDX-License-Identifier: Apache-2.0

package claudetools

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"
)

// ListOptions configures one listing run of what Claude Code would load.
type ListOptions struct {
	// Binary is the Claude Code executable to run.
	Binary string
	// Cwd is the directory it runs in: project MCP configuration and plugin
	// discovery are read from there.
	Cwd string
	// Env returns the complete child environment, given the URL to point
	// Claude Code's API base at. It is required: without it the child has no
	// base URL and would reach the real API with whatever credentials the
	// process holds. It is the caller's job to keep credentials out.
	Env func(baseURL string) []string
	// Model is the model the run asks for, when one is known.
	Model string
}

const (
	// listTimeout bounds the whole List call, retries included, on top of the
	// caller's context.
	listTimeout = 45 * time.Second
	// listReruns is how many times a listing that came back incomplete is run
	// again before its last result is returned as it is: one run plus up to
	// three re-runs.
	listReruns = 3
	// exitDrainTimeout is how long the reader gets to consume what the child
	// wrote before it exited. A descendant that left the child's process group
	// can hold stdout open forever, so the wait cannot be unbounded.
	exitDrainTimeout = 1 * time.Second
	// maxListBody is the largest request body read from the child. A full tool
	// list runs to several megabytes; nothing bigger than a real one is read.
	maxListBody = 32 << 20
	// maxListLine is the largest stdout line parsed from the child.
	maxListLine = 16 << 20
	// listingErrorBody is what the stand-in API answers every request with:
	// a valid Anthropic error, so Claude Code stops rather than calling a
	// model.
	listingErrorBody = `{"type":"error","error":{"type":"invalid_request_error","message":"tool listing"}}`
)

// List runs Claude Code against a stand-in API that refuses every request, and
// reports the MCP servers and built-in tools it was about to send.
//
// Nothing from the request reaches the caller but tool names and sizes: the
// body is read only to decode tools, the headers are never touched, and a
// failed run reports its exit status alone. A run that sent no tools request,
// or printed no init line, is an error rather than an empty inventory: an
// empty inventory would deny nothing and hand the child every server.
func List(ctx context.Context, o ListOptions) (*Inventory, error) {
	if o.Env == nil {
		return nil, errors.New("claude tool listing: ListOptions.Env is required")
	}
	ctx, cancel := context.WithTimeout(ctx, listTimeout)
	defer cancel()

	var last *Inventory
	for attempt := 0; ; attempt++ {
		inv, incomplete, err := listOnce(ctx, o)
		if err != nil {
			// A re-run that fails still leaves the earlier listing: an
			// incomplete one is closer to the truth than none at all.
			if last != nil {
				return last, nil
			}
			return nil, err
		}
		last = inv
		if !incomplete || attempt >= listReruns || ctx.Err() != nil {
			break
		}
	}
	return last, nil
}

// listOnce is one run of the child against a fresh stand-in API. It reports
// whether the listing looks incomplete: a server still pending, or the
// WaitForMcpServers built-in, which Claude Code sends while connectors are
// still connecting.
func listOnce(ctx context.Context, o ListOptions) (*Inventory, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, fmt.Errorf("claude tool listing: %w", err)
	}
	collector := newCollector()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, false, fmt.Errorf("claude tool listing: %w", err)
	}
	srv := &http.Server{
		Handler:  collector,
		ErrorLog: log.New(io.Discard, "", 0),
	}
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = srv.Serve(ln)
	}()
	defer func() {
		_ = srv.Close()
		<-served
	}()

	env := o.Env("http://" + ln.Addr().String())

	args := []string{
		"-p",
		"--output-format", "stream-json",
		"--verbose",
		"--no-session-persistence",
		"--settings", `{"disableAllHooks":true}`,
	}
	if o.Model != "" {
		args = append(args, "--model", o.Model)
	}
	args = append(args, "hi")

	// An explicit pipe rather than StdoutPipe: cmd.Wait closes a StdoutPipe's
	// read end the moment the process exits, which can drop a buffered line
	// the reader has not taken yet.
	stdout, stdoutW, err := os.Pipe()
	if err != nil {
		return nil, false, fmt.Errorf("claude tool listing: %w", err)
	}
	cmd := exec.Command(o.Binary, args...)
	cmd.Dir = o.Cwd
	cmd.Env = env
	cmd.Stdout = stdoutW
	cmd.Stderr = nil
	// Its own process group, so the kill below reaches every process the
	// listing started and no one else.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		_ = stdout.Close()
		_ = stdoutW.Close()
		return nil, false, fmt.Errorf("claude tool listing: %w", err)
	}
	_ = stdoutW.Close()

	// The init line is parsed here, as lines arrive, so the run does not
	// depend on the main loop reading stdout before the child exits.
	var (
		initMu   sync.Mutex
		gotInit  bool
		initList []initServer
	)
	stdoutDone := make(chan struct{})
	go func() {
		defer close(stdoutDone)
		sc := bufio.NewScanner(stdout)
		sc.Buffer(make([]byte, 0, 64*1024), maxListLine)
		for sc.Scan() {
			servers, ok := parseInitLine(sc.Text())
			if !ok {
				continue
			}
			initMu.Lock()
			if !gotInit {
				initList = servers
				gotInit = true
			}
			initMu.Unlock()
		}
		// Whatever the scanner stopped on, drain so the child never blocks
		// writing to a full pipe while we are shutting it down.
		_, _ = io.Copy(io.Discard, stdout)
	}()

	var (
		waitMu  sync.Mutex
		waitErr error
	)
	exited := make(chan struct{}, 1)
	go func() {
		err := cmd.Wait()
		waitMu.Lock()
		waitErr = err
		waitMu.Unlock()
		exited <- struct{}{}
	}()

	killGroup := func() {
		if cmd.Process != nil {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
	}
	// Every return path leaves the group dead and the read end closed: a
	// stdio server the child started must not outlive the listing, and a
	// descendant that left the group must not hold the reader blocked.
	defer func() {
		killGroup()
		_ = stdout.Close()
	}()

	toolsCh := collector.ready
	var exitErr error

readLoop:
	for {
		select {
		case <-toolsCh:
			// The first request carrying tools is the whole answer: stop the
			// child now; the exit path below finishes the run.
			toolsCh = nil
			killGroup()
		case <-exited:
			waitMu.Lock()
			exitErr = waitErr
			waitMu.Unlock()
			// The child is gone. Take the rest of its process group with it,
			// so a descendant still holding stdout closes it.
			killGroup()
			// Give the reader what the child wrote before it exited, bounded:
			// a descendant that left the group can hold the write end open.
			select {
			case <-stdoutDone:
			case <-time.After(exitDrainTimeout):
			case <-ctx.Done():
			}
			break readLoop
		case <-ctx.Done():
			killGroup()
			<-exited
			return nil, false, fmt.Errorf("claude tool listing: %w", ctx.Err())
		}
	}

	recorded, gotTools := collector.recorded()
	initMu.Lock()
	gotLine := gotInit
	servers := initList
	initMu.Unlock()

	switch {
	case !gotTools && exitErr != nil:
		return nil, false, fmt.Errorf("claude tool listing: %w", exitErr)
	case !gotTools:
		return nil, false, errors.New("claude tool listing: the run sent no tools request")
	case !gotLine:
		return nil, false, errors.New("claude tool listing: the run printed no init line")
	}

	inv, incomplete := buildInventory(servers, recorded)
	return inv, incomplete, nil
}

// listedTool is one tool from a request body: its name and the size of its
// compact JSON.
type listedTool struct {
	name  string
	bytes int64
}

// toolCollector is the stand-in API. It reads a request body only to find the
// first tool list, never reads a header, and refuses every request so Claude
// Code makes no model call.
type toolCollector struct {
	once  sync.Once
	ready chan struct{}

	mu    sync.Mutex
	got   bool
	tools []listedTool
}

func newCollector() *toolCollector {
	return &toolCollector{ready: make(chan struct{})}
}

func (c *toolCollector) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost && strings.Contains(r.URL.Path, "/messages") {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxListBody))
		if err == nil && len(body) > 0 {
			c.record(toolsFromBody(body))
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, listingErrorBody)
		return
	}
	w.WriteHeader(http.StatusNotFound)
}

// toolsFromBody decodes the tools array of a request body. A body that does
// not decode yields nothing, which leaves the listing waiting rather than
// failing it.
func toolsFromBody(body []byte) ([]listedTool, bool) {
	var payload struct {
		Tools []json.RawMessage `json:"tools"`
	}
	if err := json.Unmarshal(body, &payload); err != nil || len(payload.Tools) == 0 {
		return nil, false
	}
	out := make([]listedTool, 0, len(payload.Tools))
	for _, raw := range payload.Tools {
		var head struct {
			Name string `json:"name"`
		}
		if err := json.Unmarshal(raw, &head); err != nil || head.Name == "" {
			continue
		}
		var compact bytes.Buffer
		if err := json.Compact(&compact, raw); err != nil {
			continue
		}
		out = append(out, listedTool{name: head.Name, bytes: int64(compact.Len())})
	}
	return out, true
}

func (c *toolCollector) record(tools []listedTool, ok bool) {
	if !ok {
		return
	}
	c.mu.Lock()
	if !c.got {
		c.got = true
		c.tools = tools
		c.once.Do(func() { close(c.ready) })
	}
	c.mu.Unlock()
}

func (c *toolCollector) recorded() ([]listedTool, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.got {
		return nil, false
	}
	return c.tools, true
}

// initServer is one entry of the mcp_servers array on the init line.
type initServer struct {
	name   string
	status string
}

// parseInitLine reads a system/init line. Any other line is not one.
func parseInitLine(line string) ([]initServer, bool) {
	var msg struct {
		Type       string `json:"type"`
		Subtype    string `json:"subtype"`
		MCPServers []struct {
			Name   string `json:"name"`
			Status string `json:"status"`
		} `json:"mcp_servers"`
	}
	if err := json.Unmarshal([]byte(line), &msg); err != nil {
		return nil, false
	}
	if msg.Type != "system" || msg.Subtype != "init" {
		return nil, false
	}
	out := make([]initServer, 0, len(msg.MCPServers))
	for _, s := range msg.MCPServers {
		out = append(out, initServer{name: s.Name, status: s.Status})
	}
	return out, true
}

// buildInventory joins the init line's servers with the tools of the first
// request. A server the init line named and no tool referenced keeps an empty
// tool list; a server seen only in a tool name is added as connected.
func buildInventory(initList []initServer, tools []listedTool) (*Inventory, bool) {
	inv := &Inventory{Servers: []Server{}, Builtins: []Tool{}}
	index := map[string]int{}
	addServer := func(name, status string) int {
		if i, ok := index[name]; ok {
			return i
		}
		index[name] = len(inv.Servers)
		inv.Servers = append(inv.Servers, Server{Name: name, Status: status, Tools: []Tool{}})
		return index[name]
	}

	for _, s := range initList {
		name := toolNameForm(s.name)
		if name == "" {
			continue
		}
		addServer(name, s.status)
	}

	incomplete := false
	for i := range inv.Servers {
		if inv.Servers[i].Status == "pending" {
			incomplete = true
		}
	}

	for _, t := range tools {
		if t.name == waitForMCP {
			incomplete = true
			continue
		}
		if !strings.HasPrefix(t.name, "mcp__") {
			inv.Builtins = append(inv.Builtins, Tool{Name: t.name, Bytes: t.bytes})
			continue
		}
		server, tool := splitMCPToolName(strings.TrimPrefix(t.name, "mcp__"), inv.Servers)
		i := addServer(server, "connected")
		inv.Servers[i].Tools = append(inv.Servers[i].Tools, Tool{Name: tool, Bytes: t.bytes})
	}
	return inv, incomplete
}

// splitMCPToolName splits what follows mcp__ into server and tool. A server
// the init line already named is preferred, longest first, because its name
// may itself contain the separator; otherwise the first __ ends the server.
func splitMCPToolName(rest string, known []Server) (string, string) {
	best := ""
	for _, s := range known {
		if !strings.HasPrefix(rest, s.Name+"__") {
			continue
		}
		if len(s.Name) > len(best) {
			best = s.Name
		}
	}
	if best != "" {
		return best, strings.TrimPrefix(rest, best+"__")
	}
	server, tool, ok := strings.Cut(rest, "__")
	if !ok {
		return rest, ""
	}
	return server, tool
}

// toolNameForm is how a Claude Code MCP server name appears inside a tool
// name: every character outside [A-Za-z0-9_-] becomes an underscore.
func toolNameForm(name string) string {
	var b strings.Builder
	b.Grow(len(name))
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z',
			r >= 'A' && r <= 'Z',
			r >= '0' && r <= '9',
			r == '_', r == '-':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	return b.String()
}
