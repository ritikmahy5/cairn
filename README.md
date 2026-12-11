# Cairn

Cairn is an index of which workers in an LLM serving fleet hold which
cached prompt prefixes, with a router that uses it to send each request to
a worker that can reuse its prefix.

Engines such as vLLM keep the attention state (the KV cache) of the prompts
they have processed, so a request that starts like an earlier one can skip
recomputing the shared part. In a fleet, that only helps if the request
reaches a worker that already holds the prefix. Cairn keeps that
fleet-wide view as a distributed system of its own: sharded, replicated,
eventually consistent, and able to recover from lost updates and failed
parts. A fleet simulator measures how those design choices affect routing
quality and cost; Cairn never stores or moves KV tensors itself.

> **Work in progress.** The code is at an early stage and interfaces change
> often. Nothing here is ready for production use.

## How it fits together

```mermaid
flowchart LR
    subgraph workers["Serving fleet"]
        engine1["vLLM engine"] -->|"KV-cache events"| A1["cairn-agent"]
        engine2["vLLM engine"] -->|"KV-cache events"| A2["cairn-agent"]
    end
    subgraph index["cairn-index"]
        S1[("shard 1<br/>replicas")]
        S2[("shard n<br/>replicas")]
    end
    A1 -->|"ordered batches of puts and deletes,<br/>one stream per shard"| index
    A2 --> index
    A1 -.->|"digests; snapshots of what differs"| index
    Q["request"] --> R["cairn-router"]
    R -->|"longest-prefix lookups,<br/>one per segment of the prompt<br/>(or one per shard, batched)"| index
    R -->|"pick a worker<br/>by reuse and load"| workers
    etcd[("etcd: shard map,<br/>worker leases, who is serving")] --- R
    etcd --- index
    etcd --- A1
```

- **Agents** (`cairn-agent`, one per worker) turn an engine's KV-cache events
  into puts and deletes of block keys, and stream them, in order, to the
  shard that owns each key. Every update has one writer, so the index needs
  no consensus: the newest version from each worker wins, and deletes leave
  tombstones so a delayed older put cannot bring an entry back.
- **Index replicas** (`cairn-index`) apply those streams, ask agents to
  resend what they missed, and compare digests with them to repair what
  resending cannot (anti-entropy). A replica answers which workers hold how
  many leading blocks of a prompt.
- **Routers** (`cairn-router`) split a prompt's blocks into segments, ask
  the shard of each segment (one call per segment, or, with
  `router.lookup.batch_by_shard`, one call per shard for all its segments),
  and pick a worker by how much of the prompt it would have to compute and
  how many requests and tokens it already has queued.
- **etcd** holds only control data: the shard map, worker leases and which
  components are serving. It is never on the path of an update or a lookup.
- **The simulator** (`cairn-sim`) runs the same agent, replica and router
  logic, written as deterministic state machines, on virtual time with a
  simulated fleet and network, so a seed reproduces a run exactly; it also
  drives live runs against real processes.

## What the measurements show

Each finding below rests on rows of the headline table that follows, of
the full table in [docs/results.md](docs/results.md), or of the pages it
links; no number in this README is typed by hand.

- **A full copy of the index did as well as the sharded index, or
  better.** On routing quality, routing with a full copy of the index in
  every router reused as much cache as routing with Cairn's sharded index
  at every fleet size tried. On ingest, at the scales tested, sharding
  never pulled ahead. With the whole index on one machine, two full copies
  kept up with the highest load, while sixteen shards were at their limit
  there and kept up or not depending on how the load was generated.
  Spread over CPU-limited machines, a second machine about doubled what
  both designs applied (the shards then kept up, the full copies fell
  slightly behind), and per machine one full copy applied about as much as
  all sixteen shards. On EC2, with every machine held to 4 CPUs, one full
  copy per machine applied about 3.6 times what sixteen shards on one
  machine did when each first fell behind (single runs; why the shards
  were slower was not measured), and paid in memory: every router machine
  held the whole index, about 46 GiB at that load. So sharding has not
  yet shown an advantage that one full copy per machine lacks
  ([routing](docs/results.md#does-routing-with-the-index-help),
  [ingest](docs/results.md#how-much-can-the-index-ingest)). The routing
  result held when workers were ranked by reuse alone, on both of the
  Mooncake team's traces
  ([index designs](docs/results.md#index-designs-with-reuse-alone-in-the-score)).
- **On agent traffic, routing by cache gains little with the default
  score.** The public Mooncake trace used here is agent traffic: it holds
  the same requests as the Mooncake team's later tool-and-agent trace. In
  the simulated replays, cache-aware routing reused little more than
  random routing, and on the largest fleets no more. Almost every request
  starts with one of three system prompts, which every worker soon holds
  whatever the routing. Follow-up sweeps found the router's weight on
  queued work to be a larger limit than the cache: ranking workers by
  reuse alone, within the load cap, raised Cairn's reuse at every fleet
  size tried (16 to 256 workers) and took it above random routing's on
  256, while a cache too large ever to evict added little beyond 16
  workers. Loosening the load cap made things worse (tried on 16
  workers). Even with neither limit, routers reached only part of the
  trace's reusable tokens; whether
  the compressed replay explains the rest is not yet measured.
  Conversation traffic is different: in the team's conversation trace most
  reuse is a conversation's own history, and on 16 simulated workers with
  large caches and reuse alone in the score, routing by cache reused about
  twice what random routing did, an upper bound for a real fleet
  ([details](docs/results.md#what-limits-routing-by-cache-on-the-mooncake-traces)).
- **On four real engines, ranking by reuse alone beat random routing; the
  simulator got the gain but not the level (exploratory).** Four vLLM
  engines sharing one GPU, behind Cairn, replayed part of the agent trace.
  Ranking workers by reuse alone served clearly more of the prompt tokens
  from cache than random routing, far more than a repeat run varied, while
  Cairn's default score gained nothing measurable and had the slowest
  first token. Replayed in the simulator, the same requests showed the gain
  from reuse-only routing but every level too low: the simulated caches
  kept less of what could be reused than vLLM's caches of the same size,
  for reasons not yet found, which bounds how much the simulated results
  elsewhere might understate reuse. With engines crowding one GPU and one
  run per policy, this is a first check, not a measurement of a fleet
  ([details](docs/results.md#a-small-fleet-of-real-engines-exploratory)).
- **When a conversation's reuse is its own, routing by cache pays.** On a
  generated workload built to favour routing by cache (long conversations
  over private contexts, with lengths and timings chosen rather than
  measured from real traffic), Cairn, the full copy and the oracle (exact
  knowledge of every cache, ranked by the same score, so not an upper
  bound) reused
  several times what random routing did, with a lower median simulated
  time to first token, at every fleet size tried, and Cairn again matched
  the full copy. This shows what cache-aware routing can gain when reuse
  is private, not how often real traffic looks like that. Both fall
  further short of the oracle as the fleet grows although the index stays
  accurate; why is not yet measured
  ([details](docs/results.md#a-workload-whose-reuse-belongs-to-single-conversations)).
- **Routing by cache made the first token slower, with the default
  score.** On the compressed
  Mooncake replay, Cairn, the full copy of the index and the oracle each had
  a higher median simulated time to first token than random routing at every
  fleet size (the oracle only just, on the largest fleet). Ranking workers by
  reuse alone brought Cairn's median near random routing's on 16 workers
  and much closer on 64, but raised its 99th percentile on 64 and 256
  ([details](docs/results.md#what-limits-routing-by-cache-on-the-mooncake-traces)). The means, which
  unlike medians split exactly, show where the time goes: the mean prefill
  takes about as long under every policy, since reuse barely differed on
  this trace (previous bullet), and the extra is waiting before prefill. For
  the full copy and the oracle, that extra wait is all queueing, because
  requests queue at the workers that hold their prefixes; their routers
  decide the moment a request arrives. Cairn's wait also includes routing,
  the simulated round trips to the index shards: most of its extra wait is
  still queueing on fleets of up to 256 workers, while on 1,024 workers,
  where every policy but cells queues briefly, its routing time is nearly as
  large as its extra queueing. Least-loaded routing, which ignores the
  cache, had the lowest wait at every fleet size. Cells (independent groups
  of workers) overloaded its workers: at every fleet size some of its
  requests waited longer than the whole compressed replay lasts, so its
  backlog kept growing while requests arrived, and its waits measure
  overload, not a latency to compare with the others
  ([rows](docs/results.md#does-routing-with-the-index-help)).
- **Staleness costs missed reuse, not wrong claims.** As ingest lag grows,
  the index misses blocks workers already hold, but almost never claims one
  they do not. Retransmission repairs lost batches; anti-entropy is needed
  once an agent is cut off for longer than its replay buffer lasts, and
  without it the index stays short of entries for good. Ranking workers by
  reuse alone did not make routing more sensitive to lag
  ([details](docs/results.md#how-stale-may-the-index-be)).
- **Most failures heal within seconds of the fault healing**; workers that
  crash for good, and re-sharding announced to routers late, take longer
  ([details](docs/results.md#how-fast-does-it-recover-from-failures)).
- **Longer segments mean fewer lookups per request**, at the risk of load
  concentrating on fewer shards. In live runs on the Mooncake trace, at one
  request rate, what dominated lookup time was how many lookups a request
  made, not contention on hot shards: a small router cache of segment
  answers removed most lookups at little cost in routing quality, while
  extra replicas for hot shards helped little. From the longer segment
  lengths up, the router's lookup timeout caps the tail, so those lengths
  cannot be told apart there; at length 256, the fix to lookups on shared
  prefixes (below) lowered that tail
  ([details](docs/segment-length-and-hot-segments.md),
  [rerun](docs/segment-length-and-hot-segments.md#length-256-rerun-before-and-after-the-per-key-change)).
- **Batching a request's lookups by shard pays only at moderate segment
  lengths.** In live runs on the same trace, sending one call per shard
  instead of one per segment roughly halved the calls per request and the
  lookup tail at segment length 16. At length 1 it made lookups worse: a
  batched request asks about every segment of its prompt instead of
  stopping at the first one no worker holds, so the replicas looked up many
  times as many segments and nearly every request had a lookup time out. At
  length 256 there are too few segments per request for it to matter
  ([details](docs/segment-length-and-hot-segments.md#batched-lookups-one-call-per-shard)).
- **Lookups on prefixes many workers share cost roughly the square of the
  fleet size; a fix made them linear and cut live lookup latency.** A
  benchmark of one replica in which every worker holds the same 16-block
  chain, each to a random depth from 1 to 16
  (`BenchmarkLongestPrefixSharedChain`), or the same single key
  (`BenchmarkApplySharedKey`, in `internal/index/bench_test.go`), measured
  how the cost of a lookup and of an update grows with the number of
  workers. Before the change, a lookup grew roughly with the square of the
  number of workers; keeping each key's entries sorted by worker and merging
  them along the chain made it grow roughly in proportion, and reading each
  entry's epoch from a slot per worker instead of a map cut it further. An
  update grows roughly in proportion to the workers holding the key
  throughout, and the slot made it cheaper too. The growth exponents in the
  table are the measured values. These are microbenchmarks of one replica in
  one process, on one CPU type (Intel Xeon E5-2680 v4), with every commit
  run in the same job on the same machine.

  <!-- results:shared-key-live:begin -->
  Over 3 seeds per build, in a live rerun of the hot-segments point at segment length 256 with both builds interleaved in one launch ([details](docs/segment-length-and-hot-segments.md#length-256-rerun-before-and-after-the-per-key-change)), the median lookup p50 fell about threefold, from 3.92 ms to 1.29 ms; the lookup p99 fell below 9 ms in two of three seeds, while one still reached the 50 ms lookup timeout; the median share of requests cut short by a timeout fell from 2.3% to 0.0%; and the median reuse was unchanged (0.373 before, 0.374 after, the ranges overlapping). Runs `20261111T051529Z-52f875b-1-1-d82d71`, `20261111T051705Z-52f875b-2-2-fc0369`, `20261111T051850Z-52f875b-3-3-c39229`, `20261111T051616Z-3e9afb3-1-1-d82d71`, `20261111T051758Z-3e9afb3-2-2-fc0369`, `20261111T051939Z-3e9afb3-3-3-c39229`.
  <!-- results:shared-key-live:end -->

  <!-- results:shared-key-benchmark:begin -->
  | benchmark | workers | before (`52f875b`) | sorted and merged (`316cbc4`) | + epoch by slot (`3e9afb3`) |
  |---|--:|--:|--:|--:|
  | lookup of a 16-block chain shared by every worker, each to a random depth | 256 | 200 µs | 48.4 µs | 16.8 µs |
  | lookup of a 16-block chain shared by every worker, each to a random depth | 1,024 | 2.38 ms | 220 µs | 68.6 µs |
  | lookup of a 16-block chain shared by every worker, each to a random depth | 4,096 | 34.3 ms | 902 µs | 265 µs |
  | lookup of a 16-block chain shared by every worker, each to a random depth: growth exponent | 256→1,024, 1,024→4,096 | 1.78, 1.93 | 1.09, 1.02 | 1.01, 0.97 |
  | update (a delete and a put) of one key every worker holds | 256 | 9.00 µs | 8.98 µs | 4.03 µs |
  | update (a delete and a put) of one key every worker holds | 1,024 | 40.2 µs | 39.4 µs | 14.5 µs |
  | update (a delete and a put) of one key every worker holds | 4,096 | 168 µs | 164 µs | 56.4 µs |
  | update (a delete and a put) of one key every worker holds: growth exponent | 256→1,024, 1,024→4,096 | 1.08, 1.03 | 1.07, 1.03 | 0.93, 0.98 |

  Median time per call over 6 repetitions; a growth exponent k means the time grows as workers^k between the two sizes. Runs `20261111T033147Z-52f875b-1`, `20261111T033147Z-316cbc4-1`, `20261111T033147Z-3e9afb3-1`.
  <!-- results:shared-key-benchmark:end -->

### Headline numbers

A few rows of the full results table, chosen to back the findings above.
The [full table](docs/results.md#every-result) and how each experiment was
run are in [docs/results.md](docs/results.md). Both are written by
`analysis/render_results.py` from the run directories under `results/`; each
value is the median over the seeds of the runs listed beside it, and only
runs that pass `cairn-sim check`, come from a clean source tree and passed
every invariant are used. Simulation rows use virtual time, so they compare
designs with each other, not with real hardware; the Mode column says which
rows are simulated and which are live.

<!-- results:headline:begin -->
| Experiment | Setting | Metric | Value | Mode | Source |
|---|---|---|---|---|---|
| routing-quality | 1,024 workers, full replica of the index | reuse ratio | 0.317 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-3-12-f4d8b3`, `20261021T133054Z-8e80db5-1-10-779f1a`, `20261021T133054Z-8e80db5-2-11-049c55` |
| routing-quality | 1,024 workers, cairn | reuse ratio | 0.316 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-16-20da5b`, `20261021T133052Z-8e80db5-2-17-ba9b2a`, `20261021T133052Z-8e80db5-3-18-88947c` |
| routing-quality | 1,024 workers, random | reuse ratio | 0.334 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-1-4d7003`, `20261021T133052Z-8e80db5-2-2-2f2652`, `20261021T133052Z-8e80db5-3-3-5c9fc4` |
| routing-quality-sensitivity | 16 workers, random | simulated time to first token, median | 39 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212003Z-c70cf7a-1-1-8c37af`, `20261021T212003Z-c70cf7a-3-3-54b6df`, `20261021T212004Z-c70cf7a-2-2-972606` |
| routing-quality-sensitivity | 16 workers, cairn | simulated time to first token, median | 122 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-16-b104c5`, `20261021T212006Z-c70cf7a-2-17-70bde5`, `20261021T212007Z-c70cf7a-3-18-af5a59` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 1,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 5,952,507/s of 6,142,125/s offered, medians of 3 runs (falls behind in 3); applied 5,931,246-6,195,986/s; load samples taken in the window (one is due each second): 60/60 | live, index spread over 2 machines, its processes held to 8 CPUs on each, load from 4 processes on 4 other machines, 24 connections per replica each | `20261104T160205Z-d27f065-1-3-80c1a3`, `20261104T174219Z-d27f065-2-6-e0636f`, `20261104T191323Z-d27f065-3-9-466542` |
| index-scaling | 16 shards, 1 replica each, 4,096 workers x 1,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by all shards together | 6,153,237/s of 6,155,717/s offered, medians of 3 runs (keeps up in 3); applied 6,147,651-6,167,349/s; load samples taken in the window (one is due each second): 46/60, 58/60, 60/60 | live, index spread over 2 machines, its processes held to 8 CPUs on each, load from 4 processes on 4 other machines, 24 connections per replica each | `20261104T163303Z-d27f065-1-3-c1dbc0`, `20261104T173654Z-d27f065-2-6-afed02`, `20261104T190707Z-d27f065-3-9-c13729` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 750 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 3,003,599/s of 3,070,956/s offered (falls behind); load samples taken in the window (one is due each second): 60/60; peak resident memory of the larger copy: 46.5 GiB | live on AWS EC2, index spread over 2 machines, its processes held to 4 CPUs on each, load from 1 process on 1 other machine, 96 connections per replica | `20261210T104524Z-d40cc45-1-26-f9dd15` |
| index-scaling | 16 shards, 1 replica each, 4,096 workers x 250 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by all shards together | 830,582/s of 1,026,450/s offered (falls behind); load samples taken in the window (one is due each second): 60/60; peak resident memory of all shards together: 31.8 GiB | live on AWS EC2, index spread over 1 machine, its processes held to 4 CPUs on each, load from 1 process on 1 other machine, 96 connections per replica | `20261210T101906Z-d40cc45-1-6-e08da0` |
| trace | requests starting with one of the 3 most common first blocks | share of requests | 99.9% | computed from the trace | trace `traces/mooncake/mooncake_trace.jsonl` (SHA-256 `b434f1816a70…`) |
| routing-quality-conversations | 256 workers, random | reuse ratio | 0.036 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T135903Z-e20a02f-1-1-54e120`, `20261209T135903Z-e20a02f-2-2-a65c91`, `20261209T135903Z-e20a02f-3-3-cc4b28` |
| routing-quality-conversations | 256 workers, cairn | reuse ratio | 0.255 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T145403Z-e20a02f-1-16-dfc1f4`, `20261209T145805Z-e20a02f-2-17-53389a`, `20261209T145913Z-e20a02f-3-18-f0b7fe` |
<!-- results:headline:end -->

## Building and testing

Requirements: Go 1.27.5 (any Go 1.21+ downloads it automatically from the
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

`cairn-sim workload` describes the requests a configuration issues (how
many, how long their prompts and answers are, and the share of the fleet
they would keep busy with nothing cached), which is how experiment loads
are sized:

```sh
bin/cairn-sim workload testdata/synthetic_config_conversations.yaml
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

Two generators make workloads from the run's seed instead. `synthetic`
mixes a few shared system prompts and documents with short multi-turn
conversations. `conversations` is many long conversations, each over a
private context of its own, so most reusable tokens belong to one
conversation and routing that does not know where a conversation's history
lives loses most of its reuse; every policy run with one seed sees the same
conversations. `testdata/synthetic_config_conversations.yaml` sets every
field of the latter.

## Connecting a vLLM engine

`cairn-agent` is the agent of one vLLM worker. It reads the engine's
KV-cache event stream (tested against the event format of vLLM 0.32.0),
keys every cached block by its token IDs in the namespace of its LoRA
adapter and cache salt, and keeps the index in step with what the engine
holds. Only blocks of full-attention cache groups held in GPU memory and
keyed by tokens alone are indexed; blocks of multimodal or prompt-embedding
inputs are left out, since a router keys requests by their tokens. Missed
events are fetched again from the engine's replay buffer; a loss it cannot
fill, or an engine restart, makes the agent start over as a new
incarnation of the worker, so the index never claims blocks the worker
dropped.

```sh
vllm serve <model> --kv-events-config '{"enable_kv_cache_events": true,
  "publisher": "zmq", "endpoint": "tcp://*:5557", "replay_endpoint": "tcp://*:5558"}'
bin/cairn-agent -config <run.yaml> -worker 1 -etcd <etcd> \
  -vllm-events tcp://<engine>:5557 -vllm-replay tcp://<engine>:5558 \
  -vllm-metrics http://<engine>:8000/metrics
```

`scripts/record_vllm_events.py` records an engine's event stream for tests,
and `scripts/calibrate_vllm.py` with `analysis/fit_cost_model.py` fits the
simulator's service-time model to an engine's measured prefill and decode
times; `deploy/slurm/vllm-reality-check.sbatch` runs both on one GPU node
of a Slurm cluster, and produced the recording and calibration used here.
Sequences stored for a LoRA adapter or a cache salt are keyed in that
tenant's namespace, but the router does not yet derive tenant namespaces
from requests, so they are indexed without being matched.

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

### Watching a local cluster

`make compose-up MONITORING=1` also starts Prometheus and Grafana, both
listening on this machine only. Open <http://127.0.0.1:3000>: the *Cairn
cluster* dashboard is the home page, and no login is needed to view it.
Prometheus (<http://127.0.0.1:9090>) scrapes every replica and router
every 5 s. The dashboard's rows show routing (requests per second,
lookups per request, lookup time per request, timeouts and hedges, the
segment cache's hit ratio), the index (updates applied and lookups
answered per replica, keys and entries held, resends), health (which
processes answer scrapes, so a killed replica shows as down, plus errors
and anti-entropy repairs) and each process's CPU, memory and goroutines.
Lookup time per request is the same quantity runs record per request as
`lookup_ns`. A busy router answers a scrape from its event loop and gives
up after 2 s, so router panels can have gaps under heavy load.
`scripts/compose_cluster.py` writes the scrape list and the dashboard with
the compose file, so they follow the cluster's shape; edit the script, not
the generated files.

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
On a Slurm cluster, `deploy/slurm/live-two-node.sbatch` and
`deploy/slurm/live-multi-node.sbatch` run every point of a live
configuration with etcd, the index replicas and any routers on one node
and the load generator on the other node or split over all the others;
the index-scaling rows above that generate load from several processes
were made with `deploy/live-two-host.sh`, which both scripts wrap.
`deploy/slurm/live-point.sbatch`, a template that spreads one point's
replicas over the nodes of a job, has not yet been run on a cluster.
On EC2, `deploy/aws/launch.sh` starts the hosts (one index and one load
host by default, or several of each, with a hard stop on every instance)
and `deploy/aws/remote.sh` runs the same script on them; with several
hosts of a role it reaches them over ssh instead of through Slurm, which
has been run on EC2 with the index on two hosts and the load split over
two.

## More

- [docs/results.md](docs/results.md): every experiment, how it was run, and
  what it does and does not show.
- [docs/segment-length-and-hot-segments.md](docs/segment-length-and-hot-segments.md):
  the live segment-length and hot-segment runs.
- `bench/configs/<experiment>/`: the configuration of every run reported.
- `analysis/`: the scripts that check runs, draw the figures and write the
  tables above.
- `deploy/`: local Docker cluster, Slurm job scripts, EC2 scripts and the
  driver used for the live runs.
