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

## Running a simulation

Experiments run in a discrete-event simulation of the whole system: a fleet
of simulated workers with paged prefix caches, their agents, the index and
the routers, on virtual time. A seed reproduces a run exactly. Each run
writes `results/<experiment>/<run-id>/` with its provenance, resolved
configuration, per-request records and a summary computed from them.

```sh
make build
bin/cairn-sim run bench/configs/smoke/smoke.yaml   # six routing policies, 256 workers
bin/cairn-sim check results/smoke/2*/                # validate the run directories
make venv                                            # pinned plotting dependencies
.venv/bin/python analysis/plot.py smoke              # results/smoke/figures/
```

Times in simulation runs are virtual and the service-time model is a
placeholder, so the figures compare policies with each other, not with real
hardware.

To replay the public Mooncake traces, download them first; they are fetched
from the Mooncake project at a pinned commit and checked against recorded
SHA-256 hashes, not stored in this repository:

```sh
scripts/fetch_traces.sh   # into traces/mooncake/
```

