# Cairn

Cairn is a sharded, replicated index of where KV-cache prefixes live across an
LLM serving fleet, together with a cache-aware request router and a fleet
simulator used to evaluate it. LLM engines cache the attention state of prompt
prefixes per worker; in a fleet, that cache only helps if a request is routed
to a worker that already holds its prefix. Cairn keeps the fleet-wide
"which worker has which prefix" view as a distributed system of its own and
measures how partitioning, replication, staleness and recovery choices affect
routing quality. Cairn never stores or moves KV tensors; it only tracks where
they are.

> **Work in progress.** The code is at an early stage and interfaces change
> often. Nothing here is ready for production use.

## Building and testing

Requirements: Go 1.27.3 (any Go 1.21+ downloads it automatically from the
version in `go.mod`), GNU Make, Git, and Python 3.10+ for the helper scripts.
Development tools (golangci-lint and friends) are installed
automatically into `.tools/bin` at pinned versions the first time a target
needs them.

```sh
make build    # build all binaries into bin/
make test     # unit and property tests with the race detector
make lint     # formatting, go vet, golangci-lint, module tidiness
make ci       # lint + test + deterministic simulation tests (200 seeds)
```

`make help` lists every target.

## Checking a run configuration

Runs are described by one YAML file. `cairn-sim validate` checks it and
reports every problem with the field's dotted path and line:

```sh
make build
bin/cairn-sim validate testdata/synthetic_config_full.yaml
```
