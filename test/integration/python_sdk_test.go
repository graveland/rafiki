// SPDX-License-Identifier: Apache-2.0

package integration_test

// The Python SDK (sdk/python), end to end on the real daemon — wave 6.
//
// Three tests live here, all of them driving the REAL SDK package from Go:
//
//   - TestPythonSDK_TransportRetry needs no daemon: a fake Connect server in
//     the driver exercises the wire plumbing (enveloped streams, the
//     end-of-stream error envelope, error mapping, and the bounded-backoff
//     retry that fires on the proxy's 503-unavailable body only).
//
//   - TestPythonSDK_StandaloneLifecycle runs Client.from_profile() against a
//     scratch daemon's control socket: spawn (with the fake-LLM seat), send,
//     list with a label filter, wait for the settle, export the transcript,
//     routing-policy rows (set, list, delete), model aliases (put, list,
//     delete, and the invalid_argument/not_found refusals), stop. export is
//     the test that pins the Connect-plane spawn's owner attribution:
//     ConversationExport is owner-scoped, so it answers not-found when the
//     child's conversation row lands unattributed — which is exactly what an
//     un-defaulted empty spawn kind used to do (controller.Spawn now resolves
//     the fundi default itself).
//
//   - TestPythonSDK_ScriptChild runs a script child whose pymodule IS the
//     SDK: Client.inside() over the per-child socket, report/receive/result
//     and the work-first/stop-last Receive contract, watched to its settle
//     by the profile-side driver.
//
// The drivers and the daemon's script children use the same Python with
// httpx. The unit suite also needs pytest. Without an override, uv prepares
// the interpreter; unavailable setup is a named skip, but a broken ready
// link fails the test. `make test` warns when neither uv nor an override is
// configured.

import (
	"context"
	"encoding/xml"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/multigres/testkit/assert"

	rafikiv1 "go.graveland.dev/rafiki/pkg/gen/rafiki/v1"
	"go.graveland.dev/rafiki/pkg/protocol"
)

// sdkPython uses an explicit interpreter or a shared, uv-synced test venv.
// The venv holds runtime and test dependencies but not an installed SDK:
// each driver and pytest import the working tree instead.
func sdkPython(t *testing.T) string {
	t.Helper()
	if py := os.Getenv("RAFIKI_TEST_SDK_PYTHON"); py != "" {
		path, err := exec.LookPath(py)
		if err != nil {
			t.Fatalf("RAFIKI_TEST_SDK_PYTHON must name an executable Python with httpx and pytest: %v", err)
		}
		abs, err := filepath.Abs(path)
		assert.NewAborting(t).NoError(err, "resolve RAFIKI_TEST_SDK_PYTHON before changing directory")
		return abs
	}
	sdkVenvOnce.Do(func() { sdkVenvPython, sdkVenvSkip, sdkVenvErr = buildSDKVenv() })
	if sdkVenvErr != nil {
		t.Fatalf("could not prepare the SDK Python environment: %v", sdkVenvErr)
	}
	if sdkVenvSkip != "" {
		t.Skip(sdkVenvSkip)
	}
	return sdkVenvPython
}

var (
	sdkVenvOnce   sync.Once
	sdkVenvPython string
	sdkVenvSkip   string
	sdkVenvErr    error
	// Read by TestMain after all tests have settled.
	pythonSDKUnitChecked bool
)

// Read test and SDK inputs during m.Run, so edits invalidate a cached Go pass.
func TestPythonSDKUnitTests(t *testing.T) {
	trackInputsOnce.Do(openBuildInputs)
	defer func() {
		if t.Skipped() {
			pythonSDKUnitChecked = true
		}
	}()
	py := sdkPython(t)
	sdk := filepath.Join(repoRoot, "sdk", "python")
	home := t.TempDir()
	receipt := filepath.Join(home, "pytest.xml")
	cmd := exec.CommandContext(t.Context(), py, "-B", "-s", "-m", "pytest", "-q",
		"-c", "pyproject.toml", "-p", "no:cacheprovider", "--junitxml", receipt, "tests")
	cmd.Dir = sdk
	// Do not inherit profiles, credentials, proxy settings, pytest overrides,
	// or third-party plugins from the shell or the selected interpreter.
	cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + home,
		"XDG_CONFIG_HOME=" + filepath.Join(home, "config"),
		"XDG_CACHE_HOME=" + filepath.Join(home, "cache"),
		"XDG_DATA_HOME=" + filepath.Join(home, "data"),
		"XDG_STATE_HOME=" + filepath.Join(home, "state"),
		"PYTHONPATH=" + sdk,
		"PYTEST_DISABLE_PLUGIN_AUTOLOAD=1",
	}
	out, err := cmd.CombinedOutput()
	ck := assert.NewAborting(t)
	ck.NoError(err, "SDK unit pytest failed (the selected Python needs httpx and pytest):\n%s", out)
	passed, err := passedPythonSDKTests(receipt)
	ck.NoError(err, "pytest did not report its execution: %s", out)
	ck.True(passed > 0, "pytest must run at least one SDK unit test: %s", out)
	pythonSDKUnitChecked = true
	t.Logf("SDK unit pytest executed %d passing tests\n%s", passed, out)
}

func passedPythonSDKTests(path string) (int, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	var report struct {
		XMLName xml.Name `xml:"testsuites"`
		Suites  []struct {
			Tests    int `xml:"tests,attr"`
			Skipped  int `xml:"skipped,attr"`
			Failures int `xml:"failures,attr"`
			Errors   int `xml:"errors,attr"`
		} `xml:"testsuite"`
	}
	if err := xml.Unmarshal(data, &report); err != nil {
		return 0, err
	}
	passed := 0
	for _, s := range report.Suites {
		passed += s.Tests - s.Skipped - s.Failures - s.Errors
	}
	return passed, nil
}

// bootSDKDaemon boots a script-capable DB-backed daemon (the fake-LLM seat
// and fast event buffer of bootScriptDaemon) whose script children run under
// the SAME interpreter the drivers use, so a pymodule can import the SDK.
func bootSDKDaemon(t *testing.T, python string, extraEnv ...string) *scriptDaemon {
	t.Helper()
	fake := fakeAnthropicServer(t)
	providers := writeFakeProviders(t, fake.URL)
	id := nextDaemonID()
	extra := append(noRealProviderEnv(),
		"RAFIKI_EXECUTORS_ENABLED=0",
		"RAFIKI_PROVIDERS="+providers,
		"RAFIKI_EVENTBUF_DEBOUNCE_MS=250",
		"RAFIKI_EVENTBUF_MAX_WAIT_MS=1500",
		// The local script runner resolves its interpreter from the daemon's
		// own environment at spawn time; pinning it here keeps a pymodule's
		// `import rafiki` on the interpreter that has httpx.
		"RAFIKI_PYMODULE_PYTHON="+python,
	)
	extra = append(extra, extraEnv...)
	d := bootDaemonDB(t, id, extra...)
	t.Cleanup(func() {
		d.stopDaemonNoRemove()
		os.RemoveAll(d.homeDir)
	})
	return &scriptDaemon{daemon: d, id: id, providersPath: providers}
}

// sdkBinDir creates a directory holding a `rafiki` symlink to the test-built
// CLI, so a Python driver's shutil.which("rafiki") finds the binary that
// speaks `profile show -o json` — a developer's installed rafiki may predate
// it, and the SDK's from_profile error would then say so instead of running.
func sdkBinDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	assert.NewAborting(t).NoError(os.Symlink(cliBinary(), filepath.Join(dir, "rafiki")), "symlink rafiki")
	return dir
}

// sdkDriverEnv builds the environment one driver runs under: the scratch
// profile dir (XDG_CONFIG_HOME), the sdk bin dir first on PATH, and every
// ambient rafiki variable blanked — the same isolation cliCmd applies, for a
// driver that resolves its daemon through the profile like a real user.
func sdkDriverEnv(t *testing.T, configDir, binDir string) []string {
	t.Helper()
	path := os.Getenv("PATH")
	if binDir != "" {
		path = binDir + string(os.PathListSeparator) + path
	}
	env := append(os.Environ(),
		"RAFIKI_URL=", "RAFIKI_TOKEN=", "RAFIKI_SOCKET=",
		"RAFIKI_DEFAULT_MODEL=", "RAFIKI_DEFAULT_PRESET=", "RAFIKI_DEFAULT_LABELS=",
		"RAFIKI_PROFILE=",
		"RAFIKI_CHILD_CONNECT=",
		"XDG_STATE_HOME="+cliStateDir(),
		"XDG_CONFIG_HOME="+configDir,
		"PATH="+path,
	)
	return env
}

// runSDKScript writes one driver script and runs it, failing with the
// script's probe file (its stdout, and its stderr) on a nonzero exit — the
// script_child_test pattern, because a driver's traceback is the diagnosis.
func runSDKScript(t *testing.T, py, source string, env []string, args ...string) string {
	t.Helper()
	dir := t.TempDir()
	script := filepath.Join(dir, "driver.py")
	assert.NewAborting(t).NoError(os.WriteFile(script, []byte(source), 0o600), "write driver")
	probe := filepath.Join(dir, "probe.log")
	argv := append([]string{script, "--probe-out", probe}, args...)
	cmd := exec.Command(py, argv...)
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if err != nil {
		probeBody := ""
		if b, readErr := os.ReadFile(probe); readErr == nil {
			probeBody = string(b)
		}
		t.Fatalf("driver failed: %v\nstdout+stderr:\n%s\nprobe:\n%s", err, out, probeBody)
	}
	return string(out)
}

// ─── 1. transport, without a daemon ──────────────────────────────────────────

func renderPythonSDKFixture(source string) string {
	return strings.NewReplacer(
		"%SDKDIR%", filepath.Join(repoRoot, "sdk", "python"),
		"%PROTOCOL_EPOCH%", strconv.Itoa(protocol.Epoch),
	).Replace(source)
}

// sdkTransportDriver is a fake Connect server plus assertions: unary retry on
// the 503-unavailable body (twice, then success), no retry on
// permission_denied, the enveloped Receive stream (work first, stop last,
// end-of-stream envelope closing cleanly), settled() over a server stream of
// agent_status events, and the generated codec's contract (oneof guards,
// 64-bit ints as strings on the wire, presence fields).
const sdkTransportDriver = `
import datetime, json, struct, sys, threading, time, traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, "%SDKDIR%")
from rafiki import Client, ConnectError
from rafiki._gen import control_pb, event_pb

probe = sys.argv[sys.argv.index("--probe-out") + 1]
def note(s):
    with open(probe, "a") as f:
        f.write(s + "\n")

STATE = {"unary_503s": 2, "stream_503s": 0, "requests": [], "c2_cursors": [], "c3_cursors": [],
         "c4_cursors": [], "c5_types": None, "routes": [], "history_req": None}

class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def send_response(self, *a, **k):
        # Every response carries the protocol epoch, as the real daemon's
        # RequireEpoch gate does; the SDK now refuses a response without it.
        super().send_response(*a, **k)
        self.send_header("Rafiki-Protocol", "%PROTOCOL_EPOCH%")

    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length)
        ct = self.headers.get("Content-Type")
        proto = self.headers.get("Connect-Protocol-Version")
        auth = self.headers.get("Authorization")
        STATE["requests"].append((self.path, ct, proto, auth))
        if self.path.endswith("/Spawn"):
            if ct != "application/json" or proto != "1":
                self._err(400, "invalid_argument", "content-type")
                return
            if STATE["unary_503s"] > 0:
                STATE["unary_503s"] -= 1
                self._err(503, "unavailable", "daemon restarting")
                return
            self._json({"childId": "c_" + json.loads(body)["kind"]})
            return
        if self.path.endswith("/Receive"):
            if ct != "application/connect+json":
                self._err(400, "invalid_argument", "stream content type")
                return
            flags = body[0]
            n = struct.unpack(">I", body[1:5])[0]
            payload = json.loads(body[5:5 + n])
            assert payload == {}, payload
            self.send_response(200)
            self.send_header("Content-Type", "application/connect+json")
            self.end_headers()
            env(self.wfile, {"text": {"text": "work one", "mode": "SEND_MODE_PROMPT", "messageIds": ["r1"]}})
            if STATE.get("truncate"):
                # Close WITHOUT the end-of-stream envelope: a truncated
                # stream. The client must translate the internal StreamEnded,
                # not leak it.
                return
            env(self.wfile, {"stop": {"reason": "stopping"}})
            env(self.wfile, {"error": None}, end=True)
            return
        if self.path.endswith("/Send"):
            self._json({"messageId": "m_1"})
            return
        if self.path.endswith("/StreamEvents"):
            n = struct.unpack(">I", body[1:5])[0]
            sreq = json.loads(body[5:5 + n])
            if sreq["subject"]["child"] == "c_3":
                # A child with no events yet: its settle is ordinal 0, which
                # only a cursor of -1 replays. Any other cursor gets silence,
                # so a watch that skipped it times out instead of settling.
                cursor = int(sreq["cursor"]["ordinals"]["c_3"])
                STATE["c3_cursors"].append(cursor)
                self.send_response(200)
                self.send_header("Content-Type", "application/connect+json")
                self.end_headers()
                if cursor < 0:
                    env(self.wfile, {"childId": "c_3", "ordinal": 0, "ts": "2026-09-26T15:04:05Z", "agentStatus": {"state": "exited"}})
                    env(self.wfile, {"error": None}, end=True)
                else:
                    self.wfile.flush()
                    time.sleep(4)
                return
            if sreq["subject"]["child"] == "c_5":
                # A child CLOSED mid-watch: it leaves the daemon's store and
                # publishes nothing more, so child_closed is the only terminal
                # signal a settle watch can see.
                STATE["c5_types"] = sreq.get("types")
                self.send_response(200)
                self.send_header("Content-Type", "application/connect+json")
                self.end_headers()
                env(self.wfile, {"childId": "c_5", "ordinal": 7, "ts": "2026-09-26T15:04:05Z", "agentStatus": {"state": "streaming"}})
                env(self.wfile, {"childId": "c_5", "ordinal": 8, "ts": "2026-09-26T15:04:06Z", "childClosed": {"ancestors": ["c_root"]}})
                env(self.wfile, {"error": None}, end=True)
                return
            if sreq["subject"]["child"] == "c_4":
                # A daemon restarting mid-watch: the first stream delivers
                # ordinal 7, then the connection dies short of its declared
                # length (a transport error, not a clean truncation). The
                # re-open must resume from 7.
                cursor = int(sreq["cursor"]["ordinals"]["c_4"])
                STATE["c4_cursors"].append(cursor)
                self.send_response(200)
                self.send_header("Content-Type", "application/connect+json")
                if cursor < 7:
                    self.send_header("Content-Length", "100000")
                    self.end_headers()
                    env(self.wfile, {"childId": "c_4", "ordinal": 7, "ts": "2026-09-26T15:04:05Z", "agentStatus": {"state": "streaming"}})
                    self.wfile.flush()
                    self.close_connection = True
                    return
                self.end_headers()
                env(self.wfile, {"childId": "c_4", "ordinal": 8, "ts": "2026-09-26T15:04:06Z", "agentStatus": {"state": "exited"}})
                env(self.wfile, {"error": None}, end=True)
                return
            if sreq["subject"]["child"] == "c_2":
                # The prompted-child race: the first stream carries only the
                # idle the child reports before its prompt is picked up, then
                # closes; the turn itself (busy, then idle) is on the re-open.
                cursor = int(sreq["cursor"]["ordinals"]["c_2"])
                STATE["c2_cursors"].append(cursor)
                self.send_response(200)
                self.send_header("Content-Type", "application/connect+json")
                self.end_headers()
                if cursor < 7:
                    env(self.wfile, {"childId": "c_2", "ordinal": 7, "ts": "2026-09-26T15:04:05Z", "agentStatus": {"state": "idle"}})
                else:
                    env(self.wfile, {"childId": "c_2", "ordinal": 8, "ts": "2026-09-26T15:04:06Z", "agentStatus": {"state": "streaming"}})
                    env(self.wfile, {"childId": "c_2", "ordinal": 9, "ts": "2026-09-26T15:04:07Z", "agentStatus": {"state": "idle"}})
                env(self.wfile, {"error": None}, end=True)
                return
            if STATE["stream_503s"] > 0:
                STATE["stream_503s"] -= 1
                self._err(503, "unavailable", "gap")
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/connect+json")
            self.end_headers()
            env(self.wfile, {"childId": "c_1", "ordinal": 7, "ts": "2026-09-26T15:04:05Z", "agentStatus": {"state": "streaming"}})
            env(self.wfile, {"childId": "c_1", "ordinal": 8, "ts": "2026-09-26T15:04:06Z", "agentStatus": {"state": "exited"}})
            env(self.wfile, {"error": None}, end=True)
            return
        if self.path.endswith("/GetChild"):
            req = json.loads(body)
            if req.get("childId") == "c_1":
                self._json({"child": {"childId": "c_1", "status": "streaming", "latestOrdinal": 6, "labels": {}}})
            elif req.get("childId") == "c_2":
                self._json({"child": {"childId": "c_2", "status": "idle", "latestOrdinal": 6, "labels": {}}})
            elif req.get("childId") == "c_3":
                # No latestOrdinal: the child has no events yet.
                self._json({"child": {"childId": "c_3", "status": "streaming", "labels": {}}})
            elif req.get("childId") == "c_4":
                self._json({"child": {"childId": "c_4", "status": "streaming", "latestOrdinal": 6, "labels": {}}})
            elif req.get("childId") == "c_5":
                self._json({"child": {"childId": "c_5", "status": "streaming", "latestOrdinal": 6, "labels": {}}})
            else:
                self._err(403, "permission_denied", "not yours")
            return
        if self.path.endswith("/GetHistory"):
            STATE["history_req"] = json.loads(body)
            self._json({"events": [
                {"childId": "c_1", "ordinal": 3, "ts": "2026-09-26T15:04:03Z", "userMessage": {}},
                {"childId": "c_1", "ordinal": 4, "ts": "2026-09-26T15:04:04Z", "assistantMessage": {}},
            ]})
            return
        if self.path.endswith("/SetRoute"):
            req = json.loads(body)
            STATE["routes"].append(["set", req.get("modelLine"), req.get("spec")])
            self._json({"row": {"modelLine": req.get("modelLine"), "spec": req.get("spec"),
                                "createdAt": "2026-09-28T10:00:00Z"}})
            return
        if self.path.endswith("/ListRoutes"):
            self._json({"rows": [{"modelLine": "z-ai/glm-5.3", "spec": "sort=price,quant=fp8+",
                                   "createdAt": "2026-09-28T10:00:00Z"}]})
            return
        if self.path.endswith("/DeleteRoute"):
            req = json.loads(body)
            STATE["routes"].append(["delete", req.get("modelLine")])
            self._json({})
            return
        if self.path.endswith("/Kill"):
            req = json.loads(body)
            self._json({"childId": req.get("childId", ""), "exitCode": 0, "duration": "0.012s"})
            return
        self._err(404, None, None)

    def _json(self, obj):
        raw = json.dumps(obj).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _err(self, status, code, message):
        raw = json.dumps({"code": code, "message": message}).encode() if code else b"<html>404</html>"
        self.send_response(status)
        self.send_header("Content-Type", "application/json" if code else "text/html")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

def env(w, obj, end=False):
    raw = json.dumps(obj).encode()
    w.write(bytes([2 if end else 0]) + struct.pack(">I", len(raw)) + raw)

def run():
    try:
        srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
        port = srv.server_address[1]
        threading.Thread(target=srv.serve_forever, daemon=True).start()

        c = Client("http://127.0.0.1:%d" % port, token="tok-test", max_attempts=6)

        # 1. unary with two injected 503s: the bounded-backoff retry lands.
        cid = c.spawn(kind="script")
        assert cid == "c_script", cid
        assert STATE["requests"][-1][3] == "Bearer tok-test", STATE["requests"][-1]
        assert STATE["requests"][-1][1] == "application/json"
        note("1 unary+retry OK")

        # 2. permission_denied must NOT retry: one request, then the raise.
        before = len(STATE["requests"])
        try:
            c.get("c_nobody")
            raise AssertionError("expected ConnectError")
        except ConnectError as e:
            assert e.code == "permission_denied" and not e.unavailable, e
            assert len(STATE["requests"]) == before + 1, "permission_denied retried"
        note("2 error map OK")

        # 3. receive: work first, stop last; the stop ends the generator.
        msgs = list(c.receive())
        assert len(msgs) == 2, msgs
        assert msgs[0].text.text == "work one" and msgs[0].text.message_ids == ["r1"]
        assert msgs[1].stop.reason == "stopping"
        note("3 receive OK")

        # 4. settled over a server stream (one 503 on the open, then events).
        settles = list(c.settled(["c_1"]))
        assert [s.state for s in settles] == ["exited"], settles
        note("4 settled OK")

        # 4b. a prompted child that still reports idle has NOT settled: the
        # settle is the busy -> idle transition after the send, so the watch
        # skips the pre-prompt idle at 7 and re-opens from it.
        c.send("c_2", "go")
        assert c.wait(["c_2"], timeout=10) == {"c_2": "idle"}
        assert STATE["c2_cursors"] == [6, 7], STATE["c2_cursors"]
        note("4b prompted settle OK")

        # 5. generated codec: presence, oneof guard, int64 as wire strings.
        req = control_pb.SpawnRequest(kind="fundi", max_cost=0.0)
        assert req.to_dict() == {"kind": "fundi", "maxCost": 0.0}, req.to_dict()
        back = control_pb.SpawnRequest.from_dict({"kind": "script", "maxCost": 0})
        assert back.max_cost == 0.0 and back.kind == "script"
        ev = event_pb.Event.from_dict({"childId": "c_1", "ordinal": 3, "ts": "2026-09-26T15:04:05Z", "agentStatus": {"state": "idle"}})
        assert ev.ts == datetime.datetime(2026, 9, 26, 15, 4, 5, tzinfo=datetime.timezone.utc) and ev.to_dict()["ts"] == "2026-09-26T15:04:05Z"
        try:
            control_pb.ScriptMessage(text=control_pb.ScriptMessage.Text(text="x"),
                                     stop=control_pb.ScriptMessage.Stop()).to_dict()
            raise AssertionError("oneof guard did not fire")
        except ValueError:
            pass
        note("5 codec OK")

        # 6. a stream truncated without its end-of-stream envelope: the
        # internal StreamEnded is translated (the generator ends), not
        # raised raw to callers.
        STATE["truncate"] = True
        msgs2 = list(c.receive())
        STATE["truncate"] = False
        assert len(msgs2) == 1 and msgs2[0].text.text == "work one", msgs2
        note("6 truncated-stream OK")

        # 7. an untimed settled() on a REMOTE (TCP) endpoint must carry the
        # finite idle ceiling (0.0 would mean an infinite read timeout — a
        # silently-dropped connection would hang the watch forever); a unix
        # socket client keeps the unbounded wait.
        import rafiki.client as rc
        from rafiki.connect import ConnectClient
        assert c._conn.is_unix is False, c._conn.is_unix
        assert rc.REMOTE_IDLE_CEILING == 60.0, rc.REMOTE_IDLE_CEILING
        captured = {}
        orig_stream = c._conn.stream
        def spy(method, payload, **kw):
            captured["read_timeout"] = kw.get("read_timeout")
            return orig_stream(method, payload, **kw)
        c._conn.stream = spy
        settles = list(c.settled(["c_1"]))
        assert [s.state for s in settles] == ["exited"], settles
        assert captured["read_timeout"] == 60.0, captured
        uds = ConnectClient("/tmp/rafiki-sdk-test-does-not-exist.sock")
        assert uds.is_unix is True, uds.is_unix
        uds.close()
        note("7 remote-idle-ceiling OK")

        # 8. routing-policy rows: the three wrappers' wire shapes — the
        # request carries the line and spec camelCased on the wire
        # (modelLine), the response row parses into RouteRow's snake_case
        # fields, and each verb rides its own RPC path.
        row = c.set_route("z-ai/glm-5.3", "sort=price,quant=fp8+")
        assert row.model_line == "z-ai/glm-5.3" and row.spec == "sort=price,quant=fp8+" and row.created_at, row
        rows = c.list_routes()
        assert len(rows) == 1 and rows[0].spec == "sort=price,quant=fp8+", rows
        assert c.delete_route("z-ai/glm-5.3") is None
        assert STATE["routes"] == [
            ["set", "z-ai/glm-5.3", "sort=price,quant=fp8+"],
            ["delete", "z-ai/glm-5.3"],
        ], STATE["routes"]
        assert STATE["requests"][-1][0].endswith("/DeleteRoute"), STATE["requests"][-1]
        note("8 routes OK")

        # 9. stop(): the per-call read timeout covers the daemon's two kill
        # windows plus slack — defaults included (2 s + 30 s + 30 s, the
        # cmd/rafikid Kill-handler defaults) — and explicit budgets shrink it.
        # The timeout is not on the wire, so it is spied on the transport.
        captured_kill = {}
        orig_unary = c._conn._unary_once
        def spy_unary(method, payload, timeout=None):
            captured_kill[method] = timeout
            return orig_unary(method, payload, timeout)
        c._conn._unary_once = spy_unary
        kid = c.stop("c_stop")
        assert kid.child_id == "c_stop" and kid.exit_code == 0 and kid.duration == datetime.timedelta(milliseconds=12), kid
        assert captured_kill["Kill"] == 62.0, captured_kill
        kid = c.stop("c_stop", shutdown_timeout=datetime.timedelta(seconds=5), kill_timeout=3)
        assert captured_kill["Kill"] == 38.0, captured_kill
        note("9 stop-timeout OK")

        # 10. the per-call timeout widens ONLY the read timeout on the wire:
        # connect/write/pool keep the client's default, so a black-holed
        # daemon fails fast on the dial instead of waiting out the whole call
        # budget (× retries) to connect.
        import httpx
        captured_to = {}
        inner_http = c._conn._http
        class SpyHTTP:
            def post(self, url, **kw):
                captured_to["timeout"] = kw.get("timeout")
                return inner_http.post(url, **kw)
            def __getattr__(self, name):
                return getattr(inner_http, name)
        c._conn._http = SpyHTTP()
        try:
            c.stop("c_stop")
        finally:
            c._conn._http = inner_http
        t = captured_to["timeout"]
        assert isinstance(t, httpx.Timeout), t
        assert t.connect == c._conn._timeout == 30.0, (t.connect, c._conn._timeout)
        assert t.read == 62.0, t.read
        note("10 connect-timeout-unchanged OK")

        # 11. a child with no events yet has an UNSET latest_ordinal, which
        # is not ordinal 0: the settle cursor and a prompt's floor are -1, so
        # the child's first event (its settle, at ordinal 0) is replayed
        # rather than skipped.
        assert c.wait(["c_3"], timeout=2) == {"c_3": "exited"}, STATE["c3_cursors"]
        assert STATE["c3_cursors"] == [-1], STATE["c3_cursors"]
        c.send("c_3", "go")
        assert c._prompt_floor["c_3"] == -1, c._prompt_floor
        c._prompt_floor.pop("c_3")
        note("11 unset-latest-ordinal OK")

        # 12. a child CLOSED mid-watch settles as "closed" instead of blocking
        # until the timeout: closing removes it from the daemon's store, so
        # nothing else will ever be published for it. The watch must also ASK
        # for child_closed -- without it in the type filter the event never
        # arrives and the wait hangs.
        assert c.wait(["c_5"], timeout=10) == {"c_5": "closed"}
        assert "child_closed" in STATE["c5_types"], STATE["c5_types"]
        note("12 closed-settles OK")

        # 13. a settle watch that has delivered events survives a transport
        # error mid-stream (a daemon restarting): it re-opens from the last
        # ordinal it saw instead of raising out of settled().
        settles = list(c.settled(["c_4"]))
        assert [s.state for s in settles] == ["exited"], settles
        assert STATE["c4_cursors"] == [6, 7], STATE["c4_cursors"]
        note("13 settle-survives-reset OK")

        # 14. get_history: limit and before ride the wire, events come back
        # with their ts.
        before = datetime.datetime(2026, 9, 26, 15, 4, 5, tzinfo=datetime.timezone.utc)
        evs = c.get_history("c_1", limit=2, before=before)
        assert STATE["history_req"] == {"childId": "c_1", "limit": 2, "before": "2026-09-26T15:04:05Z"}, STATE["history_req"]
        assert [e.ordinal for e in evs] == [3, 4], evs
        assert evs[0].ts == datetime.datetime(2026, 9, 26, 15, 4, 3, tzinfo=datetime.timezone.utc), evs[0].ts
        assert STATE["requests"][-1][0].endswith("/GetHistory"), STATE["requests"][-1]
        note("14 get-history OK")
        srv.shutdown()
        note("TRANSPORT PASS")
    except Exception:
        note(traceback.format_exc())
        sys.exit(1)

run()
`

func TestPythonSDK_TransportRetry(t *testing.T) {
	t.Parallel()
	py := sdkPython(t)
	runSDKScript(t, py, renderPythonSDKFixture(sdkTransportDriver), sdkDriverEnv(t, "", ""))
}

// ─── 1b. MCP OAuth verbs, without a daemon ────────────────────────────────

// sdkMcpOAuthDriver drives the three MCP OAuth verbs against a fake Connect
// server: the EXACT requests the SDK sends, the continuation outcome, the two
// refusals a caller branches on (permission_denied, not_found), and the
// token-free shape of the generated responses. It needs no daemon and no vendor
// account, so it runs everywhere the SDK's dependencies do.
const sdkMcpOAuthDriver = `
import json, sys, traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, "%SDKDIR%")
from rafiki import Client, ConnectError
from rafiki._gen import control_pb

probe = sys.argv[sys.argv.index("--probe-out") + 1]
def note(s):
    with open(probe, "a") as f:
        f.write(s + "\n")

STATE = {"requests": [], "rounds": 0}

class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def send_response(self, *a, **k):
        super().send_response(*a, **k)
        self.send_header("Rafiki-Protocol", "%PROTOCOL_EPOCH%")

    def _json(self, obj, status=200):
        body = json.dumps(obj).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _err(self, code, message):
        self._json({"code": code, "message": message}, 400)

    def do_POST(self):
        n = int(self.headers.get("Content-Length", 0))
        body = json.loads(self.rfile.read(n) or b"{}")
        STATE["requests"].append((self.path, dict(self.headers), body))
        if self.path.endswith("/BeginMcpLogin"):
            if body.get("server") == "forbidden":
                self._err("permission_denied", "MCP login is a user-credential surface")
                return
            self._json({
                "loginId": "ml-1",
                "authorizeUrl": "https://auth.example.net/authorize?client_id=rafiki",
                "redirectPort": 1456,
                "callbackPath": "/mcp/oauth/callback",
                "redirectHosts": ["127.0.0.1"],
            })
            return
        if self.path.endswith("/CompleteMcpLogin"):
            STATE["rounds"] += 1
            if body.get("loginId") != "ml-1":
                self._err("not_found", "unknown or expired MCP login; start the login again")
                return
            if STATE["rounds"] == 1:
                # A step-up: a continuation and NOTHING else.
                self._json({"continuation": {
                    "loginId": "ml-1",
                    "authorizeUrl": "https://auth.example.net/authorize?scope=more",
                    "redirectPort": 1456,
                    "callbackPath": "/mcp/oauth/callback",
                    "redirectHosts": ["127.0.0.1"],
                }})
                return
            self._json({
                "server": "linear",
                "resource": "https://mcp.example.net/mcp",
                "tools": ["create_issue", "list_issues"],
            })
            return
        if self.path.endswith("/DeleteMcpCredential"):
            if body.get("resource") == "https://nowhere.example/mcp":
                self._err("not_found", "no MCP credential is stored for resource")
                return
            self._json({})
            return
        self._err("unimplemented", self.path)

def run():
    try:
        srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
        import threading
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        url = "http://127.0.0.1:%d" % srv.server_address[1]
        c = Client(url)

        # 1. Begin: the exact body and path the wire expects.
        begin = c.begin_mcp_login("/srv/app/.mcp.json", "linear", scopes=["tools:read", "tools:write"])
        assert begin.login_id == "ml-1", begin
        assert begin.authorize_url.startswith("https://auth.example.net/"), begin
        assert begin.redirect_port == 1456 and begin.callback_path == "/mcp/oauth/callback", begin
        assert begin.redirect_hosts == ["127.0.0.1"], begin
        path, headers, body = STATE["requests"][-1]
        assert path == "/rafiki.v1.Control/BeginMcpLogin", path
        assert headers.get("Connect-Protocol-Version") == "1", headers
        assert headers.get("Rafiki-Protocol") == "%PROTOCOL_EPOCH%", headers
        assert body == {
            "configPath": "/srv/app/.mcp.json",
            "server": "linear",
            "scopes": ["tools:read", "tools:write"],
        }, body
        note("begin OK")

        # 2. Complete: a continuation is not success, and the loop finishes.
        first = c.complete_mcp_login(begin.login_id, "code=abc&state=xyz")
        assert first.continuation is not None, first
        assert first.continuation.login_id == "ml-1", first.continuation
        assert first.server == "" and first.resource == "" and first.tools == [], first
        path, _, body = STATE["requests"][-1]
        assert path == "/rafiki.v1.Control/CompleteMcpLogin", path
        assert body == {"loginId": "ml-1", "callbackQuery": "code=abc&state=xyz"}, body

        done = c.complete_mcp_login(first.continuation.login_id, "code=def&state=xyz")
        assert done.continuation is None, done
        assert done.server == "linear", done
        assert done.resource == "https://mcp.example.net/mcp", done
        assert done.tools == ["create_issue", "list_issues"], done
        note("complete OK")

        # 3. The token-free shape: no generated response field can hold a
        #    credential or a code.
        forbidden = ("token", "secret", "code", "password", "authorization")
        for cls in (control_pb.BeginMcpLoginResponse, control_pb.CompleteMcpLoginResponse):
            for name in cls.__dataclass_fields__:
                for bad in forbidden:
                    assert bad not in name.lower(), (cls.__name__, name)
        note("no credential fields OK")

        # 4. Refusals keep their codes.
        try:
            c.begin_mcp_login("/srv/app/.mcp.json", "forbidden")
            raise AssertionError("a permission_denied begin was accepted")
        except ConnectError as e:
            assert e.code == "permission_denied", e
        try:
            c.complete_mcp_login("ml-elsewhere", "code=abc")
            raise AssertionError("an unknown login id was accepted")
        except ConnectError as e:
            assert e.code == "not_found", e
        note("refusals OK")

        # 5. Delete: both selector forms, and not_found for an absent grant.
        c.delete_mcp_credential(config_path="/srv/app/.mcp.json", server="linear")
        path, _, body = STATE["requests"][-1]
        assert path == "/rafiki.v1.Control/DeleteMcpCredential", path
        assert body == {"configPath": "/srv/app/.mcp.json", "server": "linear"}, body
        c.delete_mcp_credential(resource="https://mcp.example.net/mcp")
        _, _, body = STATE["requests"][-1]
        assert body == {"resource": "https://mcp.example.net/mcp"}, body
        try:
            c.delete_mcp_credential(resource="https://nowhere.example/mcp")
            raise AssertionError("an absent grant was accepted")
        except ConnectError as e:
            assert e.code == "not_found", e
        note("delete OK")
        note("MCP OAUTH PASS")
    except Exception:
        note(traceback.format_exc())
        sys.exit(1)

run()
`

// TestPythonSDKMcpOAuthVerbs pins the SDK half of the MCP OAuth contract: the
// exact requests, the continuation outcome, the two refusals, and the fact that
// no generated response field can carry a credential. It needs no daemon, so it
// runs whenever the SDK's own dependencies do — and it SKIPS loudly when uv is
// missing, which `make test` prints too.
func TestPythonSDKMcpOAuthVerbs(t *testing.T) {
	t.Parallel()
	py := sdkPython(t)
	runSDKScript(t, py,
		renderPythonSDKFixture(sdkMcpOAuthDriver),
		sdkDriverEnv(t, "", ""))
}

// ─── 2. the standalone profile lifecycle, on the real daemon ─────────────────

// sdkProfileDriver shells out to from_profile against the scratch daemon and
// walks the lifecycle: spawn a fundi child on the fake-LLM seat with a
// prompt, wait for its settle, export its transcript, exercise the label
// filter, stop a second child. export is the owner-attribution pin: a
// conversation whose row landed unattributed answers not-found here.
const sdkProfileDriver = `
import sys, time, traceback

sys.path.insert(0, "%SDKDIR%")
from rafiki import Client, ConnectError

probe = sys.argv[sys.argv.index("--probe-out") + 1]
def note(s):
    with open(probe, "a") as f:
        f.write(s + "\n")

def run():
    try:
        c = Client.from_profile()
        note("from_profile OK")

        model = sys.argv[sys.argv.index("--model") + 1]

        # spawn with a prompt: the child turns on the fake seat and settles.
        cid = c.spawn("one turn, please", name="sdk-life", model=model, labels={"team": "sdk", "wave": "6"})
        assert cid.startswith("c_"), cid
        states = c.wait([cid], timeout=60)
        assert states[cid] in ("idle", "exited"), states
        child = c.get(cid)
        note("waited: %s kind=%s" % (states, child.kind))
        assert child.kind == "fundi", child.kind

        # the transcript: owner-scoped, so this is the attribution pin.
        tr = c.export(cid)
        note("export OK: %d turn(s), driven_by=%s, owner=%s" % (len(tr.turns), tr.driven_by, tr.owner))
        assert tr.owner != "", "export returned an unattributed transcript"

        # label filter: the spawned child matches its own two labels, and a
        # sibling with other labels does not leak into the answer.
        other = c.spawn(name="sdk-life-other", model=model, labels={"team": "other"})
        found = [x.child_id for x in c.list(labels={"team": "sdk", "wave": "6"})]
        assert cid in found, found
        assert other not in found, found
        note("list+labels OK")

        # presets: the dict shape round-trips through the daemon with the
        # tri-state lists intact (absent = all, [] = none), read-only fields
        # of a "preset get -j" document are dropped, and a typo is refused
        # before the wire.
        # A nonnumeric version would be rejected as an int64 if forwarded.
        put = c.put_preset({"name": "sdk:seat", "kind": "fundi", "model": model, "skills": [],
                            "max_cost": 0.25, "version": "not-a-version", "created_at": "ignored"})
        assert put.name == "sdk:seat" and put.version > 0, put
        got = c.get_preset("sdk:seat")
        assert got.version == put.version, (got, put)
        assert got.tools is None, got.tools
        assert got.skills is not None and got.skills.items == [], got.skills
        assert got.max_cost == 0.25 and got.model == model, got
        assert [p.name for p in c.list_presets("sdk:")] == ["sdk:seat"]
        try:
            c.put_preset({"name": "sdk:seat", "tool": ["read"]})
            raise AssertionError("an unknown preset field was accepted")
        except ValueError:
            pass
        note("presets OK")

        # routing-policy rows: set, list, delete — the operator surface the
        # CLI's providers route verbs ride, and the daemon is the table's one
        # writer. A row's line is a "-" prefix family, so this row would also
        # govern z-ai/glm-5.3-flash; it does not touch the children above.
        c.set_route("z-ai/glm-5.3", "sort=price,quant=fp8+")
        row = [r for r in c.list_routes() if r.model_line == "z-ai/glm-5.3"]
        assert row and row[0].spec == "sort=price,quant=fp8+", row
        c.delete_route("z-ai/glm-5.3")
        assert not [r for r in c.list_routes() if r.model_line == "z-ai/glm-5.3"], c.list_routes()
        note("routes OK")

        # model aliases: the connection owner's own name -> model map. A
        # target names a provider, so an alias can never chain to another
        # alias, and the daemon validates both halves before storing.
        alias = "sdkds"
        row = c.put_model_alias(alias, "openrouter/~deepseek/deepseek-flash-latest")
        assert row.name == alias and row.target == "openrouter/~deepseek/deepseek-flash-latest", row
        assert row.created_at is not None, row
        listed = [r for r in c.list_model_aliases() if r.name == alias]
        assert listed and listed[0].target == row.target, listed
        replaced = c.put_model_alias(alias, "openrouter/~deepseek/deepseek-chat-latest")
        assert replaced.target == "openrouter/~deepseek/deepseek-chat-latest", replaced
        assert replaced.created_at == row.created_at, (replaced.created_at, row.created_at)
        for bad_name, bad_target in (("Ds", "openrouter/x"), ("a/b", "openrouter/x"), (alias, alias)):
            try:
                c.put_model_alias(bad_name, bad_target)
                raise AssertionError("invalid alias %r -> %r was accepted" % (bad_name, bad_target))
            except ConnectError as e:
                assert e.code == "invalid_argument", (bad_name, bad_target, e)
        c.delete_model_alias(alias)
        assert not [r for r in c.list_model_aliases() if r.name == alias], c.list_model_aliases()
        try:
            c.delete_model_alias(alias)
            raise AssertionError("deleting an absent alias succeeded")
        except ConnectError as e:
            assert e.code == "not_found", e
        note("aliases OK")

        # send lands an inbox row with a durable id.
        mid = c.send(cid, "a steer, unsteerable but durable")
        assert mid != "", mid
        note("send OK")

        # stop a child; the KillResponse carries its exit.
        kid = c.stop(other)
        assert kid.child_id == other
        note("stop OK")

        # settled() on an already-settled child answers at once.
        c.stop(cid)
        settle = list(c.settled([cid]))
        assert settle and settle[0].state in ("idle", "exited"), settle
        note("PROFILE PASS")
    except Exception:
        note(traceback.format_exc())
        sys.exit(1)

run()
`

func TestPythonSDK_StandaloneLifecycle(t *testing.T) {
	t.Parallel()
	py := sdkPython(t)
	d := bootSDKDaemon(t, py)
	_, configDir := scriptUser(t, d.daemon)
	binDir := sdkBinDir(t)
	runSDKScript(t, py,
		strings.ReplaceAll(sdkProfileDriver, "%SDKDIR%", filepath.Join(repoRoot, "sdk", "python")),
		sdkDriverEnv(t, configDir, binDir),
		"--model", "fakellm/mini")
}

// ─── 3. the script child, SDK both sides ─────────────────────────────────────

// sdkScriptWorkerPymodule is the CHILD side: a saved pymodule that is the
// script child's whole process. It talks through Client.inside() — the
// per-child socket in RAFIKI_CHILD_CONNECT — reporting progress, receiving
// its inbox (work first), storing a result with the delivered row ids, and
// stopping cleanly when the stream hands it a Stop. %SDKDIR% is substituted
// before `py put` so the run finds the SDK package.
// The worker's mode rides its argv (ScriptSpec.args): "once" exits after the
// first text — its exit IS its result, the settle path — and "stop" keeps
// waiting until the daemon's stop arrives, which is what the stop path needs
// a worker to still be alive for.
const sdkScriptWorkerPymodule = `
import sys, traceback

sys.path.insert(0, "%SDKDIR%")

argv = sys.argv[1:]
probe = argv[argv.index("--probe-out") + 1] if "--probe-out" in argv else "/dev/null"
mode = argv[argv.index("--mode") + 1] if "--mode" in argv else "once"
def note(s):
    with open(probe, "a") as f:
        f.write(s + "\n")

def run():
    try:
        from rafiki import Client
        c = Client.inside()
        c.report("progress", {"stage": "started", "mode": mode})
        for msg in c.receive():
            if msg.stop is not None:
                note("STOP: " + msg.stop.reason)
                c.result({"stopped_by": msg.stop.reason})
                break
            if msg.text is not None:
                note("TEXT: " + msg.text.text)
                c.report("progress", {"stage": "worked", "got": msg.text.text})
                c.result({"worked": msg.text.text, "ids": list(msg.text.message_ids)})
                if mode == "once":
                    break
        sys.exit(0)
    except Exception:
        note(traceback.format_exc())
        sys.exit(1)

run()
`

// sdkSupervisorDriver is the PARENT side: from_profile, spawn the script
// child, watch it settle (a script's settle is its child_exited event), read
// its stored result back, and then drive the stop path against a second
// worker: work first, stop last.
const sdkSupervisorDriver = `
import sys, time, traceback

sys.path.insert(0, "%SDKDIR%")
from rafiki import Client, ConnectError

probe = sys.argv[sys.argv.index("--probe-out") + 1]
def note(s):
    with open(probe, "a") as f:
        f.write(s + "\n")

def run():
    try:
        c = Client.from_profile()
        note("supervisor up")

        # 1. live settle: spawn the worker, hand it work, watch child_exited.
        wid = c.spawn(kind="script", name="sdk-worker",
                      script={"repo": "local", "script": "sdkworker",
                              "args": ["--probe-out", probe, "--mode", "once"]})
        assert wid.startswith("c_"), wid
        time.sleep(1.5)                       # the worker opens its stream
        c.send(wid, "hello from the SDK")
        t0 = time.time()
        settle = None
        for s in c.settled([wid]):
            settle = s
            break
        assert settle is not None, "worker never settled"
        assert time.time() - t0 < 60, "settle took too long"
        child = c.get(wid)
        note("worker settled: %s exit=%s result=%s" % (settle.state, settle.exit_code, child.result))
        assert child.result, "worker stored no result"

        # 2. stop path: a second worker gets its work, then the stop. This
        # one runs in "stop" mode so it is still alive to receive it.
        wid2 = c.spawn(kind="script", name="sdk-stopper",
                       script={"repo": "local", "script": "sdkworker",
                               "args": ["--probe-out", probe, "--mode", "stop"]})
        time.sleep(1.5)
        c.send(wid2, "any work arrives first")
        time.sleep(0.5)                       # work-first: deliver the text
        # stop() of a RUNNING script child: the per-call read timeout (the
        # daemon's shutdown+kill windows plus slack) must cover the daemon's
        # whole ladder, so the call RETURNS rather than timing out under the
        # client's default 30 s budget. Assert both that it returned and that
        # it returned promptly for a child that answers the shutdown.
        t0 = time.time()
        kid = c.stop(wid2)
        dt = time.time() - t0
        assert kid.child_id == wid2, kid
        assert dt < 30, "stop() of a cooperative child took %.1fs" % dt
        assert kid.duration is not None, kid
        note("stopped: exit=%s duration=%s wall=%.3fs" % (kid.exit_code, kid.duration, dt))
        states = c.wait([wid2], timeout=30)
        note("stopped: %s" % (states,))
        child2 = c.get(wid2)
        assert child2.exit_code == 0, child2.exit_code
        assert "stopped_by" in (child2.result or ""), child2.result
        note("SCRIPT PASS")
    except Exception:
        note(traceback.format_exc())
        sys.exit(1)

run()
`

func TestPythonSDK_ScriptChild(t *testing.T) {
	t.Parallel()
	py := sdkPython(t)
	d := bootSDKDaemon(t, py)
	_, configDir := scriptUser(t, d.daemon)
	binDir := sdkBinDir(t)

	// The pymodule the child runs: the SDK itself, with the repo's sdk/python
	// path baked in — a script child's PYTHONPATH is the daemon's own
	// environment, not the test's.
	worker := strings.ReplaceAll(sdkScriptWorkerPymodule, "%SDKDIR%", filepath.Join(repoRoot, "sdk", "python"))
	putPymodule(t, d.daemon, configDir, "sdkworker", worker)

	runSDKScript(t, py,
		strings.ReplaceAll(sdkSupervisorDriver, "%SDKDIR%", filepath.Join(repoRoot, "sdk", "python")),
		sdkDriverEnv(t, configDir, binDir))
}

// ─── 4. claude-child transcripts, the model catalog, the capacity reason ─────

const sdkClaudeExportDriver = `
import sys, traceback

sys.path.insert(0, "%SDKDIR%")
from rafiki import Client, ConnectError

probe = sys.argv[sys.argv.index("--probe-out") + 1]
def note(s):
    with open(probe, "a") as f:
        f.write(s + "\n")

def run():
    try:
        c = Client.from_profile()
        claude = sys.argv[sys.argv.index("--claude-child") + 1]
        model = sys.argv[sys.argv.index("--model") + 1]

        # A claude child's transcript is read by child id, though its session
        # id names no conversation row; the last assistant turn is the answer.
        tr = c.export(claude)
        last = tr.turns[-1]
        assert last.role == "assistant", last.role
        assert b"forty-two" in last.content, last.content
        note("export by claude child id OK")

        # A child with no captured request yet is not_found and says to retry.
        fresh = c.spawn(kind="claude", model="anthropic/sonnet-latest", cwd="/tmp")
        try:
            c.export(fresh)
            raise AssertionError("export of an uncaptured claude child succeeded")
        except ConnectError as e:
            assert e.code == "not_found" and "retry" in e.message, e
        note("export before capture OK")

        # The catalog: context windows are visible before a spawn.
        rows = c.list_models()
        assert rows, "empty model catalog"
        assert all(r.id for r in rows)
        note("list_models OK: %d row(s)" % len(rows))

        # The live-children cap carries a reason, not just text.
        parent = c.spawn(name="cap-parent", model=model, max_children=1)
        c.spawn(name="cap-1", model=model, parent_child_id=parent)
        try:
            c.spawn(name="cap-2", model=model, parent_child_id=parent)
            raise AssertionError("spawn past the cap succeeded")
        except ConnectError as e:
            assert e.code == "resource_exhausted" and e.reason == "at_capacity", (e.code, e.reason, e)
        note("SDK EXPORT PASS")
    except Exception:
        note(traceback.format_exc())
        sys.exit(1)

run()
`

func TestPythonSDK_ClaudeChildExportModelsAndCapacity(t *testing.T) {
	t.Parallel()
	dsn := os.Getenv("RAFIKI_TEST_DSN")
	py := sdkPython(t)
	dumps := t.TempDir()
	d := bootSDKDaemon(t, py, "CLAUDE_BINARY="+fakeClaudeBin(t), "FAKE_CLAUDE_DIR="+dumps)
	token, configDir := scriptUser(t, d.daemon)
	ck := assert.NewAborting(t)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	resp, err := d.control(t).Spawn(ctx, connect.NewRequest(&rafikiv1.SpawnRequest{
		Cwd: "/tmp", Kind: protocol.KindClaude, Model: "anthropic/sonnet-latest",
	}))
	ck.NoError(err, "spawn claude child")
	claude := resp.Msg.GetChildId()
	waitClaudeDump(t, d.daemon, dumps, claude)
	seedCapturedClaudeTurns(t, dsn, claude, "forty-two", token)

	runSDKScript(t, py,
		strings.ReplaceAll(sdkClaudeExportDriver, "%SDKDIR%", filepath.Join(repoRoot, "sdk", "python")),
		sdkDriverEnv(t, configDir, sdkBinDir(t)),
		"--claude-child", claude, "--model", "fakellm/mini")
}

func TestPythonSDKMemoryRoundTrip(t *testing.T) {
	py := sdkPython(t)
	d, _ := bootMCPChildDaemon(t)
	token := d.createMCPUser(t)
	seed, err := d.connectClient().PutMemory(t.Context(), authorize(token, connect.NewRequest(&rafikiv1.PutMemoryRequest{Path: "sdk_legacy.after", Body: "small"})))
	assert.NewAborting(t).NoError(err)
	size := seedOversizedMemory(t, seed.Msg.GetMemory().GetId(), "sdk_legacy", "aaa")
	env := append(sdkDriverEnv(t, "", ""), "MEMORY_TEST_URL="+d.proxyURL, "MEMORY_TEST_TOKEN="+token, fmt.Sprintf("MEMORY_TEST_SIZE=%d", size))
	runSDKScript(t, py, strings.ReplaceAll(`
import os, sys
sys.path.insert(0, "%SDKDIR%")
from rafiki import Client, ConnectError
from rafiki._gen.control_pb import DeleteMemoryTreeRequest, DeleteMemoryTreeResponse, NewTaskItem
from datetime import datetime, timezone

c = Client(os.environ["MEMORY_TEST_URL"], token=os.environ["MEMORY_TEST_TOKEN"])
task = c.add_tasks("sdk_project.tasks", [NewTaskItem(name="initial", content="before")])[0]
changed = c.set_task_content("sdk_project.tasks", task.handle, "after\nsecond line")
assert changed.content == "after\nsecond line" and changed.name == task.name, changed
row = c.memory_put("sdk.note", "sdkmemoryfixture", meta={"test": True}, expect_version=0)
assert row.version == 1, row
assert c.memory_put("sdk.note", "sdkmemoryfixture", meta={"test": True},
                    expect_memory_id=row.id, expect_version=row.version).id == row.id
from unittest.mock import patch
with patch.object(c._conn, "call", wraps=c._conn.call) as call:
    assert c.memory_put("sdk.note", "sdkmemoryfixture", meta={"test": True},
                        expect_version=row.version).id == row.id
    call.assert_called_once()
    method, payload, _ = call.call_args.args
    assert method == "PutMemoryGuarded", method
    assert payload["expectVersion"] == str(row.version) and "expectMemoryId" not in payload, payload
    assert call.call_args.kwargs["retry_unavailable"] is False, call.call_args
try:
    c.memory_put("sdk.note", "stale update", expect_version=row.version + 1)
except ConnectError as exc:
    assert exc.code == "failed_precondition", exc
else:
    raise AssertionError("version-only put accepted a stale version")
unchanged = c.memory_get("sdk.note")
assert (unchanged.id, unchanged.version, unchanged.body) == (row.id, row.version, row.body), unchanged
try:
    c.memory_put("sdk.note", "duplicate", expect_version=0)
except ConnectError as exc:
    assert exc.code == "already_exists", exc
else:
    raise AssertionError("explicit expect_version=0 was not enforced")
assert c.memory_get("sdk.note").id == row.id
try:
    c.memory_put("sdk.note", "unconditional?", expect_memory_id="")
except ConnectError as exc:
    assert exc.code == "invalid_argument", exc
else:
    raise AssertionError("explicit empty expect_memory_id was treated as omission")
assert c.memory_get("sdk.note").read_at is None
assert c.memory_edit("sdk.note", "fixture", "revised").version == 2
assert c.memory_append("sdk.note", "tail").version == 3
assert c.memory_verify("sdk.note").version == 3
assert c.memory_paths("sdk")[0].memories == 1
assert c.memory_tree("sdk", omit_body=True)[0].body == "sdkmemoryrevised"
copy = c.memory_copy("sdk.note", "sdk.archive.copy")
paths = c.memory_paths_page("sdk", children=True, limit=1)
assert [(p.path, p.memories) for p in paths.paths] == [("sdk.archive", 1)], paths
assert not paths.paths[0].memory and paths.next_page_token, paths
last_paths = c.memory_paths_page("sdk", children=True, page_token=paths.next_page_token)
assert [(p.path, p.memory) for p in last_paths.paths] == [(row.path, True)], last_paths
assert not last_paths.next_page_token, last_paths
cutoff = datetime(2099, 1, 1, tzinfo=timezone.utc)
page = c.memory_tree_page("sdk", limit=1, unverified_since=cutoff, unread_since=cutoff)
assert [m.id for m in page.memories] == [copy.id] and page.next_page_token, page
last = c.memory_tree_page("sdk", limit=1, page_token=page.next_page_token, unverified_since=cutoff, unread_since=cutoff)
assert [m.id for m in last.memories] == [row.id] and not last.next_page_token, last
assert [m.id for m in c.memory_tree("sdk", limit=1, unverified_since=cutoff, unread_since=cutoff, meta={"test": True})] == [copy.id, row.id]
assert not c.memory_tree("sdk", meta={"test": False})
assert not c.memory_tree("sdk", expired_only=True)
try:
    c.memory_move("sdk.note", "sdk.archive.moved", expect_source_id=copy.id)
except ConnectError as exc:
    assert exc.code == "failed_precondition", exc
else:
    raise AssertionError("SDK dropped the source guard")
moved = c.memory_move("sdk.note", "sdk.archive.moved", expect_source_id=row.id)
assert moved.body == "sdkmemoryrevised\ntail", moved
moved = c.memory_move("sdk.archive.moved", "sdk.archive.renamed")
assert moved.path == "sdk.archive.renamed", moved
legacy = c.memory_tree("sdk_legacy", limit=1)
assert [m.path for m in legacy] == ["sdk_legacy.aaa", "sdk_legacy.after"], legacy
assert legacy[0].truncated and legacy[0].size == int(os.environ["MEMORY_TEST_SIZE"]), legacy
assert legacy[0].body == "first line" and "GetMemory" in legacy[0].truncation_hint
assert not legacy[1].truncated
assert len(c.memory_get("sdk_legacy.aaa").body.encode()) == legacy[0].size
assert c.memory_delete_ids([copy.id]) == 1
try:
    c.memory_delete_tree("sdk")
except TypeError:
    pass
else:
    raise AssertionError("SDK accepted omitted count")
try:
    c._call("DeleteMemoryTree", DeleteMemoryTreeRequest(path="sdk"), DeleteMemoryTreeResponse)
except ConnectError as exc:
    assert exc.code == "invalid_argument", exc
else:
    raise AssertionError("RPC accepted omitted count")
status = c.memory_delete_tree("sdk", expect_count=0)
assert status.deleted == 0 and status.actual_count == 1, status
status = c.memory_delete_tree("sdk", expect_count=1)
assert status.deleted == 1 and status.actual_count is None, status
status = c.memory_delete_tree("sdk", expect_count=1)
assert status.deleted == 0 and status.actual_count == 0, status
status = c.memory_delete_tree("sdk", expect_count=0)
assert status.deleted == 0 and status.actual_count is None, status
`, "%SDKDIR%", filepath.Join(repoRoot, "sdk", "python")), env)
}

func TestPythonSDKWatchTree(t *testing.T) {
	py := sdkPython(t)
	d, _ := bootMCPChildDaemon(t)
	env := append(sdkDriverEnv(t, "", ""), "MEMORY_TEST_URL="+d.proxyURL, "MEMORY_TEST_TOKEN="+d.createMCPUser(t))
	runSDKScript(t, py, strings.ReplaceAll(`
import os, signal, sys
from contextlib import closing
sys.path.insert(0, "%SDKDIR%")
from rafiki import Client
from rafiki._gen.control_pb import TreeChange

url, token = os.environ["MEMORY_TEST_URL"], os.environ["MEMORY_TEST_TOKEN"]
reader, writer = Client(url, token=token), Client(url, token=token)
root = "sdk.watch"
leaf = root + ".notes"
writer.memory_put(leaf + ".first", "before", expect_version=0)
writer.memory_put(leaf + ".second", "before", expect_version=0)

# WatchTree flushes headers after registering the subscription. Use that
# readiness boundary rather than sleeping or racing the first write.
send = reader._conn._http.send
def after_headers(request, **kwargs):
    response = send(request, **kwargs)
    try:
        assert request.url.path.endswith("/WatchTree"), request.url.path
        assert response.status_code == 200, response.status_code
        mismatch = writer.memory_delete_tree(root, expect_count=1)
        assert mismatch.deleted == 0 and mismatch.actual_count == 2, mismatch
        deleted = writer.memory_delete_tree(root, expect_count=2)
        assert deleted.deleted == 2, deleted
        writer.memory_put(leaf + ".after", "first line\nsecond line", expect_version=0)
    except BaseException:
        response.close()
        raise
    return response

reader._conn._http.send = after_headers
# The SDK watch has no idle read timeout; bound this fixture if delivery fails.
signal.alarm(15)
with closing(reader.watch_tree(leaf)) as changes:
    removed = next(changes)
    assert isinstance(removed, TreeChange), removed
    assert (removed.kind, removed.op, removed.path, removed.first_line) == (
        "memory", "delete_tree", root, ""
    ), removed
    restored = next(changes)
    assert (restored.op, restored.path, restored.first_line) == (
        "put", leaf + ".after", "first line"
    ), restored
    assert removed.at is not None and restored.at is not None
`, "%SDKDIR%", filepath.Join(repoRoot, "sdk", "python")), env)
}
