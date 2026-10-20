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
make integration         # tests against an in-process etcd (no Docker needed)
make integration-docker  # tests against services in Docker (Redis)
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
bin/cairn-sim run bench/configs/smoke/smoke.yaml   # every routing policy, 256 workers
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

## Running on a local cluster

The same components also run as separate processes over gRPC, with etcd
holding the shard map, worker leases and which components are serving:
`cairn-index` serves one index replica, `cairn-router` serves routing
decisions, and `cairnctl` publishes the shard map and reports health. In
a live run, `cairn-sim` keeps the simulated workers and their agents in
one process and sends every request through the deployed routers in real
time, so the network and the index are real while request service times
still come from the simulated cost model.

With Docker, `make compose-up` builds an image from the current commit and
starts etcd, three shards of three replicas (each behind a toxiproxy for
fault injection) and two routers, then waits until the cluster is healthy:

```sh
make compose-up
docker compose -f deploy/compose/compose.yaml run --rm ctl            # cairnctl status
scripts/compose_smoke.sh   # a live run that kills one replica midway; report in results/compose-smoke/
make compose-down
```

`scripts/live_local.sh <config>` runs each point of a live configuration
against a fresh local cluster shaped for that point, for example the index
load generator, which feeds every agent cache events at a fixed rate to
measure what the index ingests:

```sh
make build image
scripts/live_local.sh bench/configs/index-scaling/live-small.yaml
.venv/bin/python analysis/plot.py index-scaling
```

Live runs on one machine share its cores between every component, so they
show how the index behaves, not what separate machines would sustain.
`deploy/slurm/live-point.sbatch` is a template for spreading one point over
the nodes of a Slurm job; it has not yet been run on a cluster.
