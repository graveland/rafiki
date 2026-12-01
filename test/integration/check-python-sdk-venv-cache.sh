#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Run from the repo root with uv and a supported system Python on PATH.
set -euo pipefail

go_bin=$(command -v "${GO:-go}")
export GOCACHE GOMODCACHE
GOCACHE=$("$go_bin" env GOCACHE)
GOMODCACHE=$("$go_bin" env GOMODCACHE)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
export UV_CACHE_DIR="$scratch/uv"
# Resolve before isolating HOME, which may hide a uv-managed interpreter.
find_args=(python find --system --resolve-links --no-config)
if [[ -n ${UV_PYTHON:-} ]]; then
    find_args+=(-- "$UV_PYTHON")
fi
UV_PYTHON=$(uv "${find_args[@]}")
export UV_PYTHON

export HOME="$scratch/home" XDG_CACHE_HOME="$scratch/cache" TMPDIR="$scratch/tmp"
mkdir -p "$HOME" "$XDG_CACHE_HOME" "$TMPDIR"
unset RAFIKI_TEST_SDK_PYTHON

# Seed a real successful package result, then prove that it is cacheable.
# Start with a new cache directory and explicitly reject a replayed receipt.
"$go_bin" test -race -v -run '^TestPythonSDKUnitTests$' ./test/integration >"$scratch/first" 2>&1 || { cat "$scratch/first"; exit 1; }
cat "$scratch/first"
if grep -Fq '(cached)' "$scratch/first"; then
    echo 'initial SDK run reused a cached test result' >&2
    exit 1
fi
grep -Eq 'SDK unit pytest executed [1-9][0-9]* passing tests' "$scratch/first"
"$go_bin" test -race -v -run '^TestPythonSDKUnitTests$' ./test/integration >"$scratch/cached" 2>&1
if ! grep -F '(cached)' "$scratch/cached"; then
    cat "$scratch/cached"
    echo 'expected an unchanged cache hit before damaging the venv' >&2
    exit 1
fi

"$go_bin" test -race -count=1 -v -run '^TestPythonSDK(Venv.*|_TransportRetry)$' ./test/integration

shopt -s nullglob
ready=("$HOME"/Library/Caches/rafiki/test-sdk-venvs/*/ready "$XDG_CACHE_HOME"/rafiki/test-sdk-venvs/*/ready)
[[ ${#ready[@]} -eq 1 && -L ${ready[0]} && -x ${ready[0]}/bin/python ]]
# Only this invocation owns the temporary cache. Move just the venv symlink,
# never the real system interpreter, and discard the fixture on exit.
mv "${ready[0]}/bin/python" "$scratch/python-link"
if make --no-print-directory test-sdk-python GO="$go_bin" >"$scratch/damaged" 2>&1; then
    cat "$scratch/damaged"
    echo 'the SDK gate passed with a dangling interpreter' >&2
    exit 1
fi
cat "$scratch/damaged"
if grep -F '(cached)' "$scratch/damaged"; then
    echo 'the SDK gate reused a cached test result' >&2
    exit 1
fi
grep -F -- '--- FAIL: TestPythonSDKUnitTests' "$scratch/damaged"
grep -F 'unusable SDK venv ready link' "$scratch/damaged"
