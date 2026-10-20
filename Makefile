# Build, test and lint entry points for Cairn. `make help` lists the targets.

SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := help

GO     ?= go
PYTHON ?= python3

# Number of seeds for the deterministic simulation tests.
SEEDS ?= 200
# Time budget per fuzz target for `make fuzz`.
FUZZTIME ?= 30s

# Development tools are installed into .tools/bin at pinned versions, so a
# build never depends on whatever happens to be installed system-wide. The
# stamp file names include the Go version because golangci-lint must be built
# with a Go release at least as new as the code it analyses.
TOOLS      := $(CURDIR)/.tools/bin
GO_VERSION := $(shell $(GO) env GOVERSION)

GOLANGCI_LINT_VERSION := v2.14.0
GOVULNCHECK_VERSION   := v1.8.0

GOLANGCI_LINT := $(TOOLS)/golangci-lint
GOVULNCHECK   := $(TOOLS)/govulncheck

GOLANGCI_LINT_STAMP := $(TOOLS)/.golangci-lint-$(GOLANGCI_LINT_VERSION)-$(GO_VERSION)
GOVULNCHECK_STAMP   := $(TOOLS)/.govulncheck-$(GOVULNCHECK_VERSION)-$(GO_VERSION)

.PHONY: help
help: ## Show this help
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z_-]+:.*## / {printf "  %-14s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

.PHONY: build
build: ## Build all binaries into bin/
	@mkdir -p bin
	$(GO) build ./...
	$(if $(wildcard cmd/*/main.go),$(GO) build -o bin/ ./cmd/...)

.PHONY: test
test: ## Unit and property tests with the race detector, plus fixture cross-checks
	$(GO) test -race -skip '^TestSim' ./...
	$(PYTHON) scripts/keys_reference.py --check testdata/synthetic_key_vectors.json

.PHONY: simtest
simtest: ## Deterministic simulation tests over SEEDS seeds (default 200)
	CAIRN_SIM_SEEDS=$(SEEDS) $(GO) test -run '^TestSim' -timeout 120m ./...

.PHONY: lint
lint: fmt-check vet golangci-lint tidy-check ## Formatting, vet, golangci-lint and module tidiness

.PHONY: fmt-check
fmt-check:
	@files=$$(git ls-files --cached --others --exclude-standard '*.go'); \
	unformatted=$$(gofmt -l $$files); \
	if [ -n "$$unformatted" ]; then echo "gofmt needed on:"; echo "$$unformatted"; exit 1; fi

.PHONY: vet
vet:
	$(GO) vet ./...

.PHONY: golangci-lint
golangci-lint: $(GOLANGCI_LINT_STAMP)
	$(GOLANGCI_LINT) run ./...

.PHONY: tidy-check
tidy-check:
	$(GO) mod tidy -diff

.PHONY: ci
ci: lint test simtest ## Everything that must pass before a commit

.PHONY: bench
bench: ## Microbenchmarks
	$(GO) test -run '^$$' -bench . -benchmem ./...

.PHONY: fuzz
fuzz: ## Run every fuzz target for FUZZTIME each
	GO=$(GO) ./scripts/fuzz_all.sh $(FUZZTIME)

.PHONY: vulncheck
vulncheck: $(GOVULNCHECK_STAMP) ## Report known vulnerabilities reachable from the code
	$(GOVULNCHECK) ./...

.PHONY: compose-up compose-down
compose-up compose-down:
	@if [ ! -d deploy/compose ]; then echo "$@: deploy/compose does not exist yet; there is no local cluster to start" >&2; exit 1; fi
	docker compose -f deploy/compose/compose.yaml $(if $(filter compose-up,$@),up -d --build,down)

.PHONY: tools
tools: $(GOLANGCI_LINT_STAMP) $(GOVULNCHECK_STAMP) ## Install pinned development tools into .tools/bin

$(GOLANGCI_LINT_STAMP):
	@mkdir -p $(TOOLS)
	GOBIN=$(TOOLS) $(GO) install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)
	@touch $@

$(GOVULNCHECK_STAMP):
	@mkdir -p $(TOOLS)
	GOBIN=$(TOOLS) $(GO) install golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION)
	@touch $@

.PHONY: clean
clean: ## Remove build output
	rm -rf bin
