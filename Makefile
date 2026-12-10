# Build, test and lint entry points for Cairn. `make help` lists the targets.

SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := help

GO     ?= go
PYTHON ?= python3

# Number of seeds for the deterministic simulation tests.
SEEDS ?= 200
# 10,000 seeds take about 75 minutes on one fast core; slower machines need more.
SIMTEST_TIMEOUT ?= 120m
# Time budget per fuzz target for `make fuzz`.
FUZZTIME ?= 30s

# Development tools are installed into .tools/bin at pinned versions, so a
# build never depends on whatever happens to be installed system-wide. The
# stamp file names include the Go version because golangci-lint must be built
# with a Go release at least as new as the code it analyses.
TOOLS      := $(CURDIR)/.tools/bin
GO_VERSION := $(shell $(GO) env GOVERSION)

GOLANGCI_LINT_VERSION      := v2.14.0
GOVULNCHECK_VERSION        := v1.8.0
BUF_VERSION                := v1.73.0
PROTOC_GEN_GO_VERSION      := v1.36.12
PROTOC_GEN_GO_GRPC_VERSION := v1.6.2

GOLANGCI_LINT := $(TOOLS)/golangci-lint
GOVULNCHECK   := $(TOOLS)/govulncheck
BUF           := $(TOOLS)/buf

GOLANGCI_LINT_STAMP := $(TOOLS)/.golangci-lint-$(GOLANGCI_LINT_VERSION)-$(GO_VERSION)
GOVULNCHECK_STAMP   := $(TOOLS)/.govulncheck-$(GOVULNCHECK_VERSION)-$(GO_VERSION)
BUF_STAMP           := $(TOOLS)/.buf-$(BUF_VERSION)-$(GO_VERSION)
PROTOC_GEN_STAMP    := $(TOOLS)/.protoc-gen-$(PROTOC_GEN_GO_VERSION)-$(PROTOC_GEN_GO_GRPC_VERSION)-$(GO_VERSION)

# Git ref that `buf breaking` compares the protos against. Locally this is the
# last commit on main; CI passes the pull request's base or the previous push.
BREAKING_REF ?= main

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

# Tests that start real dependencies in-process (an embedded etcd) and use
# loopback networking. Tests that need Docker get their own target.
.PHONY: integration
integration: ## Integration tests against in-process dependencies (embedded etcd)
	$(GO) test -race -tags integration -run '^TestIntegration' ./...

# Tests against real services in containers (Redis for the shared-store
# baseline). Needs a running Docker daemon.
REDIS_IMAGE := redis:8.10.2-alpine@sha256:3811787313eba226a2ef38658c6ccb91cd5e110edc89c37767de373120a0e5a0

.PHONY: integration-docker
integration-docker: ## Integration tests against services in Docker (needs a Docker daemon)
	@id=$$(docker run -d --rm -p 127.0.0.1::6379 $(REDIS_IMAGE)); \
	trap 'docker stop $$id >/dev/null' EXIT; \
	port=$$(docker port $$id 6379/tcp | head -1 | sed 's/.*://'); \
	for i in $$(seq 30); do docker exec $$id redis-cli ping >/dev/null 2>&1 && break; sleep 0.5; done; \
	CAIRN_TEST_REDIS=127.0.0.1:$$port $(GO) test -race -tags docker -run '^TestDocker' ./...

.PHONY: simtest
simtest: ## Deterministic simulation tests over SEEDS seeds (default 200)
	CAIRN_SIM_SEEDS=$(SEEDS) $(GO) test -run '^TestSim' -timeout $(SIMTEST_TIMEOUT) ./...

.PHONY: lint
lint: fmt-check vet golangci-lint tidy-check buf-lint buf-breaking generate-check compose-check ## Formatting, vet, linters, proto checks, generated code

.PHONY: fmt-check
fmt-check:
	@files=$$(git ls-files --cached --others --exclude-standard '*.go'); \
	unformatted=$$(gofmt -l $$files); \
	if [ -n "$$unformatted" ]; then echo "gofmt needed on:"; echo "$$unformatted"; exit 1; fi

.PHONY: vet
vet:
	$(GO) vet ./...
	$(GO) vet -tags integration ./...
	$(GO) vet -tags docker ./...

.PHONY: golangci-lint
golangci-lint: $(GOLANGCI_LINT_STAMP)
	$(GOLANGCI_LINT) run ./...

.PHONY: tidy-check
tidy-check:
	$(GO) mod tidy -diff

.PHONY: buf-lint
buf-lint: $(BUF_STAMP)
	$(BUF) lint
	$(BUF) format --diff --exit-code

.PHONY: buf-breaking
# Skips only when there is genuinely nothing to compare against: the first
# push of a branch (an all-zero SHA) or a baseline without protos. A ref that
# does not resolve is an error, never a silent pass.
buf-breaking: $(BUF_STAMP)
	@ref="$(BREAKING_REF)"; \
	if [ "$$ref" = "0000000000000000000000000000000000000000" ]; then \
		echo "buf breaking: no earlier commit to compare against; skipped"; \
	elif ! git rev-parse --verify --quiet "$$ref^{commit}" >/dev/null; then \
		echo "buf breaking: BREAKING_REF=$$ref is not a commit in this clone" >&2; exit 1; \
	elif ! git cat-file -e "$$ref:api/proto" 2>/dev/null; then \
		echo "buf breaking: $$ref has no api/proto to compare against; skipped"; \
	else \
		echo "$(BUF) breaking --against .git#ref=$$ref"; \
		$(BUF) breaking --against ".git#ref=$$ref"; \
	fi

.PHONY: generate
generate: $(BUF_STAMP) $(PROTOC_GEN_STAMP) ## Regenerate Go code from the protos into gen/
	PATH="$(TOOLS):$$PATH" $(BUF) generate

# Fails when gen/ differs from what the protos produce. Compares against the
# index, so freshly regenerated and staged code passes before it is committed.
.PHONY: generate-check
generate-check: generate
	@if ! git diff --quiet -- gen || [ -n "$$(git ls-files --others --exclude-standard -- gen)" ]; then \
		echo "gen/ is out of date with api/proto: run 'make generate' and commit the result"; \
		git status --short -- gen; exit 1; \
	fi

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

# The image is built from the committed tree only (git archive HEAD), so it
# always corresponds to exactly one commit; uncommitted changes are not in it.
IMAGE_TAG := $(shell git rev-parse --short=12 HEAD 2>/dev/null)

.PHONY: image
image: ## Build the cairn container image from HEAD (cairn:<commit> and cairn:local)
	@git diff --quiet HEAD -- || echo "image: warning: uncommitted changes are not in the image; it is built from HEAD" >&2
	git archive --format=tar HEAD | docker build -f deploy/docker/Dockerfile \
		--build-arg GIT_COMMIT=$$(git rev-parse HEAD) -t cairn:$(IMAGE_TAG) -t cairn:local -

# MONITORING=1 also starts Prometheus (127.0.0.1:9090) and Grafana with the
# cluster dashboard (127.0.0.1:3000).
COMPOSE_PROFILE_FLAGS := $(if $(MONITORING),--profile monitoring)

.PHONY: compose-up
compose-up: image ## Start the local cluster (deploy/compose) and wait until it is healthy; MONITORING=1 adds Prometheus and Grafana
	docker compose -f deploy/compose/compose.yaml $(COMPOSE_PROFILE_FLAGS) up -d
	@for i in $$(seq 60); do \
		if docker compose -f deploy/compose/compose.yaml run --rm ctl >/dev/null 2>&1; then \
			docker compose -f deploy/compose/compose.yaml run --rm ctl; exit 0; fi; sleep 2; done; \
	docker compose -f deploy/compose/compose.yaml run --rm ctl; exit 1

.PHONY: compose-down
compose-down: ## Stop the local cluster and delete its containers (monitoring included)
	docker compose -f deploy/compose/compose.yaml --profile monitoring down

.PHONY: compose-check
compose-check:
	$(PYTHON) scripts/compose_cluster.py --out deploy/compose --check

.PHONY: tools
tools: $(GOLANGCI_LINT_STAMP) $(GOVULNCHECK_STAMP) $(BUF_STAMP) $(PROTOC_GEN_STAMP) ## Install pinned development tools into .tools/bin

$(GOLANGCI_LINT_STAMP):
	@mkdir -p $(TOOLS)
	GOBIN=$(TOOLS) $(GO) install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)
	@touch $@

$(GOVULNCHECK_STAMP):
	@mkdir -p $(TOOLS)
	GOBIN=$(TOOLS) $(GO) install golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION)
	@touch $@

$(BUF_STAMP):
	@mkdir -p $(TOOLS)
	GOBIN=$(TOOLS) $(GO) install github.com/bufbuild/buf/cmd/buf@$(BUF_VERSION)
	@touch $@

$(PROTOC_GEN_STAMP):
	@mkdir -p $(TOOLS)
	GOBIN=$(TOOLS) $(GO) install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION)
	GOBIN=$(TOOLS) $(GO) install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GO_GRPC_VERSION)
	@touch $@

.PHONY: venv
venv: ## Create .venv with the pinned analysis dependencies
	$(PYTHON) -m venv .venv
	.venv/bin/pip install --quiet -r analysis/requirements.txt

.PHONY: clean
clean: ## Remove build output
	rm -rf bin
