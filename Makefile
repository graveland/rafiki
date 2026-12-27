SHELL := bash

.DEFAULT_GOAL := help

GO      ?= go
BIN_DIR := bin

# Where `make install` puts the binaries. ~/.local/bin is the XDG counterpart to
# the paths package's locations, and sidesteps a ~/bin that may already hold a
# pi-controller install.
DESTDIR ?= $(HOME)/.local/bin

DAEMON_BIN := rafikid
CLI_BIN    := rafiki

##@ General

# The help target prints out all targets with their descriptions organized
# beneath their categories. The categories are represented by '##@' and the
# target descriptions by '##'. (Standard kubebuilder recipe, as used by
# other kubebuilder-based projects.)

.PHONY: help
help: ## Display this help.
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)

##@ Sandbox

SANDBOX_DEV_IMAGE ?= rafiki-sandbox-dev:latest

# --pull refreshes the published base (toolchains, rafiki binary). The file goes
# in on stdin so the build context is empty: nothing from the repo can end up in
# the image. Built into the docker engine the sandbox launcher uses.
.PHONY: sandbox-dev-image
sandbox-dev-image: ## Build the development sandbox image (protoc, golangci-lint, cache env) on the local docker engine.
	docker build --pull -t $(SANDBOX_DEV_IMAGE) - < docker/sandbox-dev.Dockerfile

##@ Development

# Run rafikid in the foreground. rafikid serves the proxy face itself on :8035 —
# the port the old standalone `rafiki serve` used to hold — so anything already
# pointed at a local rafiki keeps working, and pi/claude children get capture,
# failover and model resolution without a second process to start.
#
# RAFIKI_SERVE_TOKEN is retired: the face authenticates against the `users`
# table now, not a shared secret in the environment. Without RAFIKI_DB, only
# the daemon's per-boot child token authenticates — which `make claude`, a
# separate human-invoked process, cannot know. So a fresh dev daemon needs
# RAFIKI_DB set (see below) and, once, a real user:
#
#   go run ./cmd/rafiki user create dev
#
# That mints a token and writes it to ~/.config/rafiki/token (0600), which
# `make claude` picks up automatically (RAFIKI_TOKEN unset falls back to that
# file) — no export needed. Re-run it any time the token file is missing or
# stale; `rafiki user list` shows what already exists.
#
# RAFIKI_DB is what makes turns land in the conversations schema, for
# proxied children and in-process agent children alike — the server's own DSN
# and the agent runtime's are the same variable, sourced straight from .env.
#
# Note this does NOT migrate, where the old standalone `rafiki serve --dev` did:
# run `go run ./cmd/rafikid migrate` once against a fresh database.
.PHONY: run
run: ## Run rafikid in the foreground, serving the proxy face on :8035.
	@set -a; [ -f .env ] && . ./.env; set +a; \
	go run ./cmd/rafikid

# NOTE (merge): fundi's `build` also depended on build-attach. It no longer
# does — the TUI is in-process Go (pkg/tui), built into `rafiki` itself, so
# there is no separate attach artifact to build. The two Go binaries build from
# a bare `git clone` with nothing but a Go toolchain.
.PHONY: build
build: build-daemon build-cli ## Build both Go binaries into bin/.

.PHONY: build-daemon
build-daemon: ## Build the rafiki daemon (bin/rafikid).
	mkdir -p $(BIN_DIR)
	$(eval GO_VERSION := $(shell git describe --tags --always --dirty))
	$(GO) build -ldflags "-s -w -X go.graveland.dev/rafiki/pkg/version.Version=$(GO_VERSION)" -o $(BIN_DIR)/$(DAEMON_BIN) ./cmd/rafikid

.PHONY: build-cli
build-cli: ## Build the rafiki CLI client (bin/rafiki).
	mkdir -p $(BIN_DIR)
	$(eval GO_VERSION := $(shell git describe --tags --always --dirty))
	$(GO) build -ldflags "-s -w -X go.graveland.dev/rafiki/pkg/version.Version=$(GO_VERSION)" -o $(BIN_DIR)/$(CLI_BIN) ./cmd/rafiki

# There is no CI on this repo, so nothing else exercises GOOS=linux — the
# daemon and CLI silently bitrotted on Linux for an entire phase until this
# target's absence was flagged in review.
.PHONY: build-linux
build-linux: ## Cross-compile for linux/amd64 (catches Linux-only breaks; no CI runs this).
	mkdir -p $(BIN_DIR)/linux
	GOOS=linux GOARCH=amd64 $(GO) vet ./...
	$(eval GO_VERSION := $(shell git describe --tags --always --dirty))
	GOOS=linux GOARCH=amd64 $(GO) build -ldflags "-s -w -X go.graveland.dev/rafiki/pkg/version.Version=$(GO_VERSION)" -o $(BIN_DIR)/linux/$(DAEMON_BIN) ./cmd/rafikid
	GOOS=linux GOARCH=amd64 $(GO) build -ldflags "-s -w -X go.graveland.dev/rafiki/pkg/version.Version=$(GO_VERSION)" -o $(BIN_DIR)/linux/$(CLI_BIN) ./cmd/rafiki

# The paths package (via rafikid -h) is the one authority for resolved config
# paths — this used to hand-roll its own shell guesses and got all four of
# these wrong: it hardcoded ~/.config/rafiki ignoring $XDG_CONFIG_HOME, printed
# the literal unexpanded "~" instead of an actual path, read the invoking
# shell's $RAFIKI_* values rather than what the daemon itself resolves, and
# never mentioned presets.json at all. Shelling out to the built binary's own
# -h output means this can never drift from the code again. Depends on
# build-daemon (not build-cli): `rafikid`, not `rafiki`, is the process that
# actually reads these paths at runtime.
.PHONY: print-config
print-config: build-daemon ## Show the resolved rafiki config paths (shells out to rafikid -h).
	@$(BIN_DIR)/$(DAEMON_BIN) -h | awk '/^  socket /,/^  mcp /'
	@printf "  %-12s %s\n" "agent db" "$${RAFIKI_DB:-<unset — rafikid will not start>}"

# Interactive by default; pass extra flags via ARGS, e.g.:
#   make claude ARGS='-p "what changed today"'
# RAFIKI_URL / RAFIKI_TOKEN override the target server (environment wins over
# .env, which wins over the make-run defaults).
#
# The launch itself lives in `rafiki claude`, not here. It was inline shell
# until it needed three things a Makefile recipe should not be doing: stripping
# inherited ANTHROPIC_* vars so a nested session does not adopt its parent's
# conversation, registering the model as a custom /model option so Claude Code
# does not reject non-Anthropic ids against its client-side allowlist before a
# request ever leaves, and pinning the auto-compact threshold to the model's
# real context window from the OpenRouter catalog. See cmd/rafiki/claude.go —
# and note that sourcing .env here is now safe precisely because the command
# strips the provider keys itself.
.PHONY: claude
claude: ## Launch Claude Code against the local rafiki server (ARGS= for flags).
	@set -a; [ -f .env ] && . ./.env; set +a; \
	go run ./cmd/rafiki claude $(ARGS)

##@ Capture

# Records a real, scripted multi-turn Claude session through the isolated
# recorder: no daemon, no database, no profile. The recorder runs the session
# with ANTHROPIC_BASE_URL pointed at itself and writes every exchange to OUT as
# NNNNNN-{request,response}.http.
#
# The claude session is kept minimal on purpose (--safe-mode, no session files,
# no MCP servers, one built-in tool, a one-line system prompt) so a request
# carries the conversation and little else. It runs from an empty temp directory,
# so no CLAUDE.md is discovered either.
#
# Authentication is whatever this shell has: an API key (ANTHROPIC_API_KEY or
# ANTHROPIC_AUTH_TOKEN) or your own Claude Code login. Both variables are removed
# from the child's environment so the session falls back to the login;
# CLAUDE_CONFIG_DIR is left alone, because on a machine with more than one Claude
# Code config that variable names the one that actually holds the credential.
#
# The capture lands in testdata/claude-capture and REPLACES whatever is there,
# so committing it after a run turns `git diff` into "what changed in Claude
# Code's requests?" — which is the point: the client changes constantly and a
# capture is a snapshot of one day's protocol, not an archive.
#
# Credentials and the account/device ids are digests, so the capture is safe to
# commit; prompts and completions are not, so keep the script boring.
#
# The default is testdata/claude-capture.toml, a multi-run script (a tool call
# killed mid-flight and resumed, /compact, /clear, parallel calls); TURNS=file
# records a plain one-prompt-per-line session instead.
.PHONY: capture-claude
capture-claude: build ## Record the scripted claude session (SCRIPT= or TURNS=, MODEL=, OUT=, SYSPROMPT=).
	@OUT="$${OUT:-$(CURDIR)/testdata/claude-capture}" \
	 TURNS="$${TURNS:-}" \
	 MODEL="$${MODEL:-haiku}" \
	 SYSPROMPT="$${SYSPROMPT:-}" \
	 RAFIKID="$(CURDIR)/$(BIN_DIR)/$(DAEMON_BIN)" \
	 RAFIKI="$(CURDIR)/$(BIN_DIR)/$(CLI_BIN)" \
	 SCRIPT="$${SCRIPT:-}" \
	 $(CURDIR)/scripts/capture-claude.sh

##@ Install

# Copies the built binaries to $(DESTDIR) (default ~/.local/bin), then checks
# whether that is actually the copy $PATH will find.
#
# The shadowing check is not paranoia: rafiki began as a fork of pi-controller,
# whose own install may already have put a `pi-controller` (and historically a
# `pic`) on $PATH ahead of ~/.local/bin. Installing successfully and then
# running a different binary than the one you just built is a genuinely
# confusing failure, so say so at install time.
.PHONY: install
install: build ## Install rafikid + rafiki to $(DESTDIR).
	@mkdir -p "$(DESTDIR)"
	@for b in $(DAEMON_BIN) $(CLI_BIN); do \
	    rm -f "$(DESTDIR)/$$b"; \
	    cp "$(BIN_DIR)/$$b" "$(DESTDIR)/$$b" || exit 1; \
	    echo "installed $(DESTDIR)/$$b"; \
	done
	@for b in $(DAEMON_BIN) $(CLI_BIN); do \
	    found=$$(command -v "$$b" 2>/dev/null || true); \
	    if [ -z "$$found" ]; then \
	        echo "warning: $$b is not on \$$PATH at all — add $(DESTDIR) to it"; \
	    elif [ "$$found" != "$(DESTDIR)/$$b" ]; then \
	        echo "warning: \$$PATH finds a different $$b first:"; \
	        echo "           $$found"; \
	        echo "         shadowing the one just installed at $(DESTDIR)/$$b"; \
	    fi; \
	done

# The edit loop for daemon code: build, install, and bounce the running daemon
# so it is actually executing what you just built. Without the restart, `make
# install` leaves the old rafikid resident and the change appears not to have
# landed — the daemon answers RPCs (ctrl_list_models among them) from whatever
# binary launchd started, not from $(DESTDIR).
#
# `service restart`, deliberately NOT `service install`. Install rewrites the
# plist from a template carrying only HOME and PATH (cmd/rafiki/service_darwin.go),
# so it silently drops any hand-added environment. RAFIKI_DB is the one
# that matters: lose it and agent conversations go back to in-memory with no
# per-turn cost recorded anywhere, and the only symptom is a "mem-" session id
# where a UUIDv7 should be.
#
# The restart runs the just-installed binary by explicit path rather than
# whatever `rafiki` resolves to, so a shadowing install elsewhere on $PATH
# cannot bounce the service with a different client's idea of where things
# live — the same failure the warnings above exist to catch.
#
# build-attach ran before install (prerequisite order, not just listed for
# documentation). With the TUI in-process there is nothing extra to rebuild, so
# redeploy is just install + restart.
.PHONY: redeploy
redeploy: install ## Rebuild + install, then restart the rafiki daemon.
	@"$(DESTDIR)/$(CLI_BIN)" service restart
	@"$(DESTDIR)/$(CLI_BIN)" service status

##@ Quality

PROTOC ?= protoc

bin/protoc-gen-go: go.mod
	go build -o bin/protoc-gen-go google.golang.org/protobuf/cmd/protoc-gen-go

bin/protoc-gen-connect-go:
	go build -o bin/protoc-gen-connect-go connectrpc.com/connect/cmd/protoc-gen-connect-go

# The SDK's Python dataclass generator (cmd/protoc-gen-rafikipy) builds from
# this repo's own module, like bin/protoc-gen-go.
bin/protoc-gen-rafikipy: $(wildcard cmd/protoc-gen-rafikipy/*.go)
	go build -o bin/protoc-gen-rafikipy ./cmd/protoc-gen-rafikipy

.PHONY: proto
proto: bin/protoc-gen-go bin/protoc-gen-connect-go bin/protoc-gen-rafikipy ## Regenerate Go code from proto/ definitions (executorpb + darajapb + adminpb + pkg/gen) and the SDK's Python types (sdk/python).
	$(PROTOC) \
		--proto_path=proto/rafiki/executor/v1 \
		--go_out=pkg/executorpb \
		--go_opt=paths=source_relative \
		--connect-go_out=pkg/executorpb \
		--connect-go_opt=paths=source_relative \
		proto/rafiki/executor/v1/executor.proto
	gofmt -w pkg/executorpb
	mkdir -p pkg/darajapb
	$(PROTOC) \
		--plugin=protoc-gen-go=bin/protoc-gen-go \
		--plugin=protoc-gen-connect-go=bin/protoc-gen-connect-go \
		--proto_path=proto \
		--go_out=pkg/darajapb --go_opt=module=go.graveland.dev/rafiki/pkg/darajapb \
		--connect-go_out=pkg/darajapb --connect-go_opt=module=go.graveland.dev/rafiki/pkg/darajapb \
		proto/rafiki/daraja/v1/daraja.proto
	gofmt -w pkg/darajapb
	mkdir -p pkg/adminpb
	$(PROTOC) \
		--plugin=protoc-gen-go=bin/protoc-gen-go \
		--plugin=protoc-gen-connect-go=bin/protoc-gen-connect-go \
		--proto_path=proto \
		--go_out=pkg/adminpb --go_opt=module=go.graveland.dev/rafiki/pkg/adminpb \
		--connect-go_out=pkg/adminpb --connect-go_opt=module=go.graveland.dev/rafiki/pkg/adminpb \
		proto/rafiki/admin/v1/admin.proto
	gofmt -w pkg/adminpb
	rm -rf pkg/gen
	mkdir -p pkg/gen
	$(PROTOC) \
		--plugin=protoc-gen-go=bin/protoc-gen-go \
		--plugin=protoc-gen-connect-go=bin/protoc-gen-connect-go \
		--proto_path=proto \
		--go_out=pkg/gen --go_opt=module=go.graveland.dev/rafiki/pkg/gen \
		--connect-go_out=pkg/gen --connect-go_opt=module=go.graveland.dev/rafiki/pkg/gen \
		proto/rafiki/v1/*.proto
	# The SDK's message types regenerate in the same run, so sdk/python can
	# never lag control.proto. Three files: the two rafiki.v1 protos plus
	# daraja (its messages appear in Control's Daraja* RPCs). The generator
	# also rewrites the package __init__.py.
	mkdir -p sdk/python/rafiki/_gen
	$(PROTOC) \
		--plugin=protoc-gen-rafikipy=bin/protoc-gen-rafikipy \
		--rafikipy_out=sdk/python/rafiki/_gen \
		--proto_path=proto \
		proto/rafiki/v1/control.proto proto/rafiki/v1/event.proto proto/rafiki/daraja/v1/daraja.proto
	# The Rust SDK's message types regenerate in the same run (sdk/rust).
	cargo run --quiet --locked --manifest-path sdk/rust/Cargo.toml -p rafiki-gen -- $(CURDIR)
	$(MAKE) fmt

.PHONY: proto-baseline
proto-baseline: ## Refresh proto/client-baseline.binpb from the current client-facing protos.
	$(PROTOC) --proto_path=proto --descriptor_set_out=proto/client-baseline.binpb \
		rafiki/v1/control.proto rafiki/v1/event.proto

##@ Web

.PHONY: web
web: ## Build the web UI into pkg/webui/dist (needs node + pnpm + protoc).
	cd web && pnpm install --frozen-lockfile && pnpm run gen && pnpm run build
	touch pkg/webui/dist/.gitkeep

.PHONY: check-web
check-web: ## Typecheck, lint and test the web UI (needs node + pnpm + protoc).
	cd web && pnpm install --frozen-lockfile && pnpm run gen && pnpm run check && pnpm run lint && pnpm run test

.PHONY: check-sdk-rust
check-sdk-rust: ## Test, lint and format-check the Rust SDK (needs cargo).
	cd sdk/rust && cargo fmt --check && cargo test --locked --all-features && cargo clippy --locked --all-targets --all-features -- -D warnings

SWIFT_SDK := sdk/swift
SWIFT_GEN_OUT ?= $(SWIFT_SDK)/Sources/RafikiSDK/Generated
SWIFT_HAND_WRITTEN = $(filter-out $(SWIFT_SDK)/Sources/RafikiSDK/Generated,$(wildcard $(SWIFT_SDK)/Sources/RafikiSDK/*)) $(SWIFT_SDK)/Tests Package.swift

.PHONY: proto-swift
proto-swift: ## Regenerate the Swift SDK's message types and Connect stubs (macOS, needs Swift and protoc).
	@# Separate from `proto` because that target also runs in Linux sandboxes,
	@# which have no Swift toolchain. The plugins are products of the SDK's own
	@# dependencies, so Package.resolved pins them.
	swift build --force-resolved-versions -c release --product protoc-gen-swift
	swift build --force-resolved-versions -c release --product protoc-gen-connect-swift
	rm -rf $(SWIFT_GEN_OUT)
	mkdir -p $(SWIFT_GEN_OUT)
	@set -e; bin=$$(swift build -c release --show-bin-path); set -x; \
	$(PROTOC) --plugin=protoc-gen-swift=$$bin/protoc-gen-swift --proto_path=proto \
		--swift_out=$(SWIFT_GEN_OUT) --swift_opt=Visibility=Public --swift_opt=FileNaming=PathToUnderscores \
		rafiki/v1/control.proto rafiki/v1/event.proto rafiki/daraja/v1/daraja.proto; \
	$(PROTOC) --plugin=protoc-gen-swift=$$bin/protoc-gen-swift --proto_path=$(SWIFT_SDK)/protos \
		--swift_out=$(SWIFT_GEN_OUT) --swift_opt=FileNaming=PathToUnderscores \
		google/rpc/error_details.proto; \
	$(PROTOC) --plugin=protoc-gen-connect-swift=$$bin/protoc-gen-connect-swift --proto_path=proto \
		--connect-swift_out=$(SWIFT_GEN_OUT) \
		--connect-swift_opt=Visibility=Public,FileNaming=PathToUnderscores,GenerateAsyncMethods=true,GenerateCallbackMethods=false \
		rafiki/v1/control.proto

.PHONY: check-sdk-swift
check-sdk-swift: ## Check the Swift SDK: generated code is current, formatting, tests, and an iOS build (macOS, needs Xcode and protoc).
	@set -e; d=$$(mktemp -d); trap 'rm -rf "$$d"' EXIT; \
	$(MAKE) --no-print-directory proto-swift SWIFT_GEN_OUT="$$d/gen"; \
	diff -r "$$d/gen" $(SWIFT_SDK)/Sources/RafikiSDK/Generated || { \
		echo "the Swift SDK's generated code is stale: run make proto-swift" >&2; exit 1; }
	swift format lint --strict --configuration $(SWIFT_SDK)/.swift-format --recursive $(SWIFT_HAND_WRITTEN)
	swift test --force-resolved-versions
	xcodebuild -quiet -scheme RafikiSDK -destination 'generic/platform=iOS' -derivedDataPath .build/xcode build

# Opt-in, like check-sdk-rust-live: it starts a real daemon and needs a database.
.PHONY: check-sdk-swift-live
check-sdk-swift-live: ## Run the Swift SDK's live tests against a scratch daemon (macOS, needs Go and RAFIKI_TEST_DSN).
	bash test/livefixture/run.sh --swift

CHART_DIR := chart
CHART_CI_VALUES := $(sort $(wildcard $(CHART_DIR)/ci/*-values.yaml))

.PHONY: check-chart
check-chart: ## Lint the Helm chart and render it with every chart/ci/*-values.yaml (needs helm).
	@set -e; for v in $(CHART_CI_VALUES); do \
	  echo "helm lint $$v"; helm lint $(CHART_DIR) -f $$v; \
	  helm template rafiki $(CHART_DIR) -n rafiki -f $$v >/dev/null; \
	done

.PHONY: chart-template
chart-template: ## Render the Helm chart to stdout (VALUES=path/to/values.yaml, default chart/ci/full-values.yaml; needs helm).
	@helm template rafiki $(CHART_DIR) -n rafiki -f $(or $(VALUES),$(CHART_DIR)/ci/full-values.yaml)

.PHONY: chart-package
chart-package: check-chart ## Package the Helm chart into dist/ (needs helm).
	helm package $(CHART_DIR) --destination dist

# Opt-in, and deliberately NOT part of `check` or `check-sdk-rust`: it needs
# cargo, Go and a migrated database, and it starts a real daemon. One command
# reproduces the live-daemon suite from a clean checkout — see
# test/livefixture/run.sh for what it starts and sdk/rust/README.md for which
# live tests pass and which four need a daemon holding child history.
.PHONY: check-sdk-rust-live
check-sdk-rust-live: ## Run the Rust SDK's live-daemon tests against a scratch daemon and the loopback MCP OAuth fixture (needs cargo, Go and RAFIKI_TEST_DSN).
	bash test/livefixture/run.sh

# vet, lint and test run concurrently: lint's serial analysis chain and the
# test suite each take minutes and use different resources. Each target's
# output is held back and printed in order, so a failure reads the same as a
# serial run. Plain shell rather than `make -j -O`, which needs GNU make 4.
.PHONY: check
check: ## Run vet + lint + tests concurrently (the full local gate).
	@d=$$(mktemp -d); trap 'rm -rf "$$d"' EXIT; \
	for t in vet lint test; do \
		( $(MAKE) --no-print-directory $$t >"$$d/$$t.log" 2>&1; echo $$? >"$$d/$$t.rc" ) & \
	done; \
	wait; rc=0; \
	for t in vet lint test; do \
		echo "=== $$t (exit $$(cat "$$d/$$t.rc")) ==="; cat "$$d/$$t.log"; \
		[ "$$(cat "$$d/$$t.rc")" = 0 ] || rc=1; \
	done; \
	exit $$rc

.PHONY: vet
vet: ## Run go vet.
	go vet ./...

.PHONY: lint
lint: ## Run golangci-lint.
	golangci-lint run --concurrency 4 ./...

# Sources .env the same way `run` does, so the DB-backed tests actually run
# outside a direnv-hooked shell. Without this they skip on a missing
# RAFIKI_TEST_DSN and the run still reports success — ~94 tests silently not
# run, which is indistinguishable from a clean pass. The guard below makes that
# state loud instead: an unset DSN is announced, not inferred from a test count
# nobody checks. Use test-nodb when you deliberately want the short run.
# Keep result caching for the full Go suite. Go cannot recheck the SDK's
# external user-cache venv, so validate it in a separate uncached SDK gate.
# Run both even on failure for complete diagnostics. Keep the full suite
# unfiltered so TestMain can enforce the SDK entry point.
.PHONY: test
test: ## Run tests with -race, sourcing .env so DB-backed tests run.
	@set -a; [ -f .env ] && . ./.env; set +a; \
	if [ -z "$${RAFIKI_TEST_DSN}" ]; then \
		echo "WARNING: RAFIKI_TEST_DSN unset (no .env?) — every DB-backed test will SKIP."; \
		echo "         A green result here does NOT mean the store/insights code was exercised."; \
	fi; \
	if ! command -v uv >/dev/null 2>&1 && [ -z "$${RAFIKI_TEST_SDK_PYTHON:-}" ]; then \
		echo "WARNING: no uv on PATH and no RAFIKI_TEST_SDK_PYTHON: Python SDK tests will SKIP."; \
		echo "         Install uv to sync the test environment from sdk/python/uv.lock"; \
		echo "         or set RAFIKI_TEST_SDK_PYTHON to an interpreter with httpx and pytest."; \
	fi; \
	rc=0; \
	$(MAKE) --no-print-directory test-sdk-python || { echo "Python SDK gate failed (exit $$?)" >&2; rc=1; }; \
	$(GO) test -race -timeout 20m ./... || { echo "Go suite failed (exit $$?)" >&2; rc=1; }; \
	exit $$rc

.PHONY: test-sdk-python
test-sdk-python: ## Run the Python SDK unit gate by itself.
	$(GO) test -race -count=1 -v -run '^TestPythonSDKUnitTests$$' ./test/integration

.PHONY: check-sdk-python-cache
check-sdk-python-cache: ## Verify the Python SDK gate end to end with a scratch venv cache (needs uv and system Python).
	GO="$(GO)" bash test/integration/check-python-sdk-venv-cache.sh

.PHONY: test-claude-compaction-faults
test-claude-compaction-faults: ## Run managed Claude compaction with the fault overlay and private test DSN.
	@set -a; [ -f .env ] && . ./.env; set +a; \
	GO="$(GO)" python3 test/integration/faultoverlay/run.py

.PHONY: test-nodb
test-nodb: ## Run only the DSN-free tests (explicitly skips DB-backed ones).
	RAFIKI_TEST_DSN= go test -race -timeout 20m ./...

.PHONY: fmt
fmt: ## gofmt all Go sources.
	$(GO) fmt ./...

.PHONY: clean
clean: ## Remove built binaries.
	rm -rf $(BIN_DIR)
