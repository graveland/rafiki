# SPDX-License-Identifier: Apache-2.0
"""Build current-tree replacements for the opt-in managed compaction tests."""

import difflib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile


ASSETS = Path(__file__).resolve().parent
ROOT = ASSETS.parents[2]
PATCH = ASSETS / "claude-compaction.patch"
TEST = "test/integration/compaction_claude_test.go"


def run_tests(args, env):
    skipped = []
    passed_fault = 0
    malformed = False
    with subprocess.Popen(args, cwd=ROOT, env=env, text=True, stdout=subprocess.PIPE) as proc:
        for line in proc.stdout:
            print(line, end="", flush=True)
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                malformed = True
                continue
            if not isinstance(event, dict):
                malformed = True
                continue
            name = event.get("Test", "")
            action = event.get("Action")
            if name.startswith(("TestCompactionClaudeFault", "TestCompactionClaudeManaged")) and action == "skip":
                skipped.append(name)
            if name.startswith("TestCompactionClaudeFault") and action == "pass":
                passed_fault += 1
        rc = proc.wait()
    if rc:
        return rc
    if malformed or skipped or not passed_fault:
        print(f"fault matrix incomplete: {passed_fault} fault passes, skipped={skipped}, malformed output={malformed}",
              file=sys.stderr)
        return 1
    return 0


def run():
    if not os.environ.get("RAFIKI_TEST_DSN"):
        raise SystemExit("test-claude-compaction-faults requires a private RAFIKI_TEST_DSN")
    patch = PATCH.read_text()
    files = set(re.findall(r"^--- a/([^\n]+)$", patch, re.MULTILINE))
    if not files or files != set(re.findall(r"^\+\+\+ b/([^\n]+)$", patch, re.MULTILINE)):
        raise SystemExit("overlay patch must replace existing files only")
    source = (ROOT / TEST).read_text()
    anchor = "const claudeCompactionFaultOverlay = false"
    if source.count(anchor) != 1 or TEST in files:
        raise SystemExit("fault-overlay marker is missing or ambiguous")
    patch += "".join(difflib.unified_diff(
        source.splitlines(keepends=True),
        source.replace(anchor, "const claudeCompactionFaultOverlay = true").splitlines(keepends=True),
        "a/" + TEST, "b/" + TEST,
    ))
    files.add(TEST)
    with tempfile.TemporaryDirectory(prefix="rafiki-claude-fault-", dir="/tmp") as temp:
        scratch = Path(temp)
        replace = {}
        for name in sorted(files):
            src = ROOT / name
            if not src.resolve().is_relative_to(ROOT) or not src.is_file():
                raise SystemExit(f"unexpected overlay source: {name}")
            dst = scratch / name
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(src, dst)
            replace[str(src)] = str(dst)
        subprocess.run(["git", "apply", "--check", "-"], input=patch, text=True, cwd=scratch, check=True)
        subprocess.run(["git", "apply", "-"], input=patch, text=True, cwd=scratch, check=True)
        manifest = scratch / "overlay.json"
        manifest.write_text(json.dumps({"Replace": replace}) + "\n")
        env = os.environ.copy()
        env["RAFIKI_C31_LAUNCH_TEST"] = "1"
        flag = f"-overlay={manifest}"
        # TestMain builds the actual daemon and executor via child go commands.
        # The explicit test flag alone does not propagate into those builds.
        env["GOFLAGS"] = " ".join(filter(None, [env.get("GOFLAGS"), flag]))
        return run_tests([
            env.get("GO", "go"), "test", "-race", "-count=1", "-json", "-timeout=20m", flag,
            "./test/integration", "-run", "TestCompactionClaude(Fault|Managed)",
        ], env)


if __name__ == "__main__":
    raise SystemExit(run())
