#!/bin/sh
# Minimal stand-in for the claude CLI used by test/integration's MCP
# child-token tests (mcp_child_test.go).
#
# It records the argv and environment it was ACTUALLY launched with — the
# observation those tests assert on: the per-child RAFIKI_MCP_TOKEN delivered
# by environment only, the per-boot proxy bearer beside it, the
# X-Rafiki-Session attribution header, and the flags that must survive the
# spawn path into real argv. It then stays alive reading stdin and exits on
# EOF, the way an un-prompted `claude -p --input-format stream-json` sits
# silent (pkg/child/provider_claude.go: readiness is process-up, so a claude
# child that emits nothing is live, not stalled).
#
# FAKE_CLAUDE_DIR names the dump directory. The test daemon is booted with it
# set, and every child inherits it through buildEnv, so each daemon's children
# dump into that test's own directory. One file per process, named by PID.
#
# Each argv element is recorded base64-encoded, one per line: a value may
# legitimately contain newlines (the daemon merges its coordination prompt
# into --append-system-prompt, and a caller may pass "$(cat file)"), and a
# raw one-element-per-line dump cannot represent that — the value would split
# into several phantom elements.
#
# Every stdin line is ALSO recorded, appended to the same dump after a
# ---STDIN--- marker, one line per read. The restart auto-resume's
# continuation prompt (cmd/rafikid/pending_resume.go) rides stdin, so the
# tests that pin it need to see what arrived.

set -u
# A tool listing (claudetools.List: -p with no stream-json input format) is
# not a child launch: answer it with an empty run and no dump, so a listing
# never shows up as a claude child dump.
case "${1:-}" in
  -p)
    case " $* " in
      *" --input-format "*) ;;
      *) exit 0 ;;
    esac
    ;;
esac
dir="${FAKE_CLAUDE_DIR:-/tmp/fake-claude-it}"
mkdir -p "$dir" || exit 1
{
  for a in "$@"; do
    printf '%s' "$a" | base64 | tr -d '\n'
    printf '\n'
  done
  printf '%s\n' '---ENV---'
  env
  printf '%s\n' '---STDIN---'
} > "$dir/claude-$$.dump"

while IFS= read -r line; do
  printf '%s\n' "$line" >> "$dir/claude-$$.dump"
done
exit 0
