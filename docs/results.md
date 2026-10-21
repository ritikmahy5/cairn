# Results

Cairn is a research instrument for one question: how should a fleet-wide index
of where KV-cache prefixes live be partitioned, replicated, kept consistent and
recovered, and what does each choice cost in routing quality? This page reports
what has been measured so far, how, and what it does and does not show.

Every number below sits in a table written by `analysis/render_results.py` from
the run directories under `results/`; none is typed by hand, and each row names
the runs (or the trace file) it came from. A run is used only if it passes
`cairn-sim check` (which recomputes its summary from its raw per-request
records), was built from a clean source tree and passed every invariant check.

## How the measurements were made

- **Simulation.** Every result here except the trace facts comes from the
  discrete-event simulation: simulated workers with paged prefix caches, their
  agents, the sharded index and the routers, on virtual time with a seeded
  network model. A seed reproduces a run bit for bit, on every architecture
  tried (arm64 and x86-64 runs of one configuration produce the same event log).
  Times are virtual: they compare designs with each other, not with real
  hardware.
- **Service times.** The staleness, fault-recovery and segment-length runs use
  a placeholder cost model. The routing-quality runs use one fitted to vLLM
  0.32.0 serving Qwen3-8B on one NVIDIA H200 (`scripts/calibrate_vllm.py`,
  `analysis/fit_cost_model.py`): prefill time grows with the uncached tokens,
  with their product with the context, and with the context alone; decode is a
  fixed time per output token.
- **Seeds.** Each setting runs with three or five seeds; tables show the median.
- **Reproducing.** Each experiment's configurations are in `bench/configs/<experiment>/`;
  `bin/cairn-sim run <config>` writes the runs and `analysis/plot.py <experiment>`
  draws the figures. The sweeps here ran as Slurm job arrays
  (`deploy/slurm/des-sweep.sbatch`).

## How stale may the index be?

The index is eventually consistent: a block a worker caches reaches the index
after some delay, and is matched by routers only then. Ingest lag was injected
from none to thirty seconds, and batch loss and complete cut-offs of every
agent from the index with anti-entropy off and on.

<!-- results:staleness:begin -->
| Experiment | Setting | Metric | Value | Mode | Source |
|---|---|---|---|---|---|
| staleness | no injected ingest lag | reuse ratio | 0.623 (median of 3) | simulation, synthetic cost model | `20261021T064258Z-d097494-1-1-8333a7`, `20261021T064258Z-d097494-2-2-1fdd71`, `20261021T064258Z-d097494-3-3-4d4889` |
| staleness | 1 s ingest lag | reuse ratio | 0.615 (median of 3) | simulation, synthetic cost model | `20261021T064356Z-d097494-1-10-5f2423`, `20261021T064457Z-d097494-3-12-76658f`, `20261021T064458Z-d097494-2-11-1739e0` |
| staleness | 30 s ingest lag | reuse ratio | 0.533 (median of 3) | simulation, synthetic cost model | `20261021T064706Z-d097494-1-16-115dc8`, `20261021T064706Z-d097494-2-17-bfba14`, `20261021T064706Z-d097494-3-18-166985` |
| staleness | 30 s ingest lag | false-positive reuse | 0.0015 (median of 3) | simulation, synthetic cost model | `20261021T064706Z-d097494-1-16-115dc8`, `20261021T064706Z-d097494-2-17-bfba14`, `20261021T064706Z-d097494-3-18-166985` |
| staleness | 30 s ingest lag | index false negatives | 0.215 (median of 3) | simulation, synthetic cost model | `20261021T064706Z-d097494-1-16-115dc8`, `20261021T064706Z-d097494-2-17-bfba14`, `20261021T064706Z-d097494-3-18-166985` |
| staleness | every agent cut off from every replica for 30 s, anti-entropy every 5 s | index false negatives | 0.015 (median of 3) | simulation, synthetic cost model | `20261021T065728Z-d097494-1-22-494f9c`, `20261021T065828Z-d097494-2-23-f88519`, `20261021T065914Z-d097494-3-24-df8dbc` |
<!-- results:staleness:end -->

Reuse holds up under lag of a second or more and degrades clearly only at the
longest lag tried. What lag costs is false negatives (cached blocks the index
does not know yet), not false positives: the index almost never claims a block
a worker does not hold. Independent batch loss never reached anti-entropy:
agents retransmit lost batches long before their replay buffers fill. A cut-off
longer than the replay buffer lasts is different: without anti-entropy the
index stayed permanently short of entries (those runs fail the convergence
check and so are not in the table); with it, the index recovered.

## How fast does it recover from failures?

A 1,024-worker fleet with an eight-shard, two-replica index ran for five
minutes; one fault was injected after the fleet's load had levelled off, and
healed thirty seconds later where it heals. Recovery time is when the median
reuse over seeds is back within 5% of the fault-free median and stays there for
thirty seconds.

<!-- results:fault-recovery:begin -->
| Experiment | Setting | Metric | Value | Mode | Source |
|---|---|---|---|---|---|
| fault-recovery | no fault, cairn | reuse ratio | 0.605 (median of 5) | simulation, synthetic cost model | `20261021T064257Z-d097494-1-6-10bf3d`, `20261021T064257Z-d097494-2-7-98c01a`, `20261021T064257Z-d097494-3-8-ad9c82`, `20261021T064257Z-d097494-4-9-d1a807`, `20261021T064257Z-d097494-5-10-3e3073` |
| fault-recovery | no fault, least-loaded | reuse ratio | 0.146 (median of 5) | simulation, synthetic cost model | `20261021T064257Z-d097494-1-1-f94a36`, `20261021T064257Z-d097494-2-2-a50c55`, `20261021T064257Z-d097494-3-3-12c12e`, `20261021T064257Z-d097494-4-4-28f1f8`, `20261021T064257Z-d097494-5-5-508452` |
| fault-recovery | routers cut off from one shard for 30 s | reuse ratio | 0.597 (median of 5) | simulation, synthetic cost model | `20261021T064257Z-d097494-1-1-556d93`, `20261021T064257Z-d097494-2-2-e3e482`, `20261021T064257Z-d097494-3-3-06da37`, `20261021T064257Z-d097494-4-4-c059f2`, `20261021T064257Z-d097494-5-5-b33cc4` |
| fault-recovery | re-sharding 8 to 10 shards, routers told 15 s late | reuse ratio | 0.598 (median of 5) | simulation, synthetic cost model | `20261021T064257Z-d097494-3-3-2cdfec`, `20261021T064257Z-d097494-4-4-dbd501`, `20261021T064257Z-d097494-5-5-6e25eb`, `20261021T064258Z-d097494-1-1-582e73`, `20261021T064258Z-d097494-2-2-3c1d1f` |
| fault-recovery | an index replica restarts empty | recovery time (reuse back within 5% of fault-free for 30 s) | no measurable drop (median curve of 5 seeds) | simulation, synthetic cost model | `20261021T064257Z-d097494-1-1-53c0fe`, `20261021T064258Z-d097494-2-2-4530ce`, `20261021T064258Z-d097494-3-3-ff67ce`, `20261021T064258Z-d097494-4-4-6d5dd3`, `20261021T064258Z-d097494-5-5-77d8b4` |
| fault-recovery | half of the batches to one shard lost for 30 s | recovery time (reuse back within 5% of fault-free for 30 s) | no measurable drop (median curve of 5 seeds) | simulation, synthetic cost model | `20261021T064257Z-d097494-1-1-af7f47`, `20261021T064257Z-d097494-2-2-26e615`, `20261021T064257Z-d097494-3-3-9285dd`, `20261021T064257Z-d097494-4-4-9fe37f`, `20261021T064257Z-d097494-5-5-bc2a76` |
| fault-recovery | agents cut off from one shard for 30 s | recovery time (reuse back within 5% of fault-free for 30 s) | no measurable drop (median curve of 5 seeds) | simulation, synthetic cost model | `20261021T064257Z-d097494-1-1-7ec591`, `20261021T064257Z-d097494-2-2-ed4cb6`, `20261021T064257Z-d097494-3-3-f02087`, `20261021T064257Z-d097494-4-4-33f3a8`, `20261021T064257Z-d097494-5-5-86210d` |
| fault-recovery | routers cut off from one shard for 30 s | recovery time (reuse back within 5% of fault-free for 30 s) | 3 s after the heal (median curve of 5 seeds) | simulation, synthetic cost model | `20261021T064257Z-d097494-1-1-556d93`, `20261021T064257Z-d097494-2-2-e3e482`, `20261021T064257Z-d097494-3-3-06da37`, `20261021T064257Z-d097494-4-4-c059f2`, `20261021T064257Z-d097494-5-5-b33cc4` |
| fault-recovery | 32 of 1,024 workers restart empty | recovery time (reuse back within 5% of fault-free for 30 s) | 2 s after the heal (median curve of 5 seeds) | simulation, synthetic cost model | `20261021T064258Z-d097494-1-1-55a265`, `20261021T064258Z-d097494-2-2-df8476`, `20261021T064258Z-d097494-3-3-40103d`, `20261021T064258Z-d097494-4-4-e425fc`, `20261021T064258Z-d097494-5-5-5fc530` |
| fault-recovery | 32 of 1,024 workers crash for good | recovery time (reuse back within 5% of fault-free for 30 s) | 30 s after the fault (median curve of 5 seeds) | simulation, synthetic cost model | `20261021T064257Z-d097494-1-1-0565fe`, `20261021T064257Z-d097494-2-2-36047d`, `20261021T064257Z-d097494-3-3-d8c5a3`, `20261021T064257Z-d097494-4-4-0e62e4`, `20261021T064257Z-d097494-5-5-5f4e2b` |
| fault-recovery | re-sharding 8 to 10 shards, routers told 15 s late | recovery time (reuse back within 5% of fault-free for 30 s) | 19 s after the fault (median curve of 5 seeds) | simulation, synthetic cost model | `20261021T064257Z-d097494-3-3-2cdfec`, `20261021T064257Z-d097494-4-4-dbd501`, `20261021T064257Z-d097494-5-5-6e25eb`, `20261021T064258Z-d097494-1-1-582e73`, `20261021T064258Z-d097494-2-2-3c1d1f` |
<!-- results:fault-recovery:end -->

Every invariant held in every run, and reuse never dropped to the least-loaded
baseline's level. Faults that heal (a replica restarting empty, lost batches,
partitions between agents or routers and one shard, workers restarting empty)
recover within seconds of the heal. Two take longer: workers that crash for
good take the fleet the time to re-cache what they held, and re-sharding with
routers told late takes until the routers switch maps.

## How should the index be partitioned?

Keys are grouped into segments of consecutive blocks, each stored on one shard:
longer segments mean fewer shards to ask per request, at the cost of hot
shards.

<!-- results:segment-length:begin -->
| Experiment | Setting | Metric | Value | Mode | Source |
|---|---|---|---|---|---|
| segment-length | segments of 1 block | index lookups per request | 140.2 (median of 5) | simulation, synthetic cost model | `20261020T092850Z-a5c7843-1-1`, `20261020T092903Z-a5c7843-2-2`, `20261020T092915Z-a5c7843-3-3`, `20261020T092928Z-a5c7843-4-4`, `20261020T092941Z-a5c7843-5-5` |
| segment-length | segments of 16 blocks | index lookups per request | 10.4 (median of 5) | simulation, synthetic cost model | `20261020T093032Z-a5c7843-1-11`, `20261020T093038Z-a5c7843-2-12`, `20261020T093044Z-a5c7843-3-13`, `20261020T093050Z-a5c7843-4-14`, `20261020T093056Z-a5c7843-5-15` |
| segment-length | segments of 256 blocks | index lookups per request | 1.1 (median of 5) | simulation, synthetic cost model | `20261020T093127Z-a5c7843-1-21`, `20261020T093133Z-a5c7843-2-22`, `20261020T093138Z-a5c7843-3-23`, `20261020T093143Z-a5c7843-4-24`, `20261020T093148Z-a5c7843-5-25` |
<!-- results:segment-length:end -->

## Does routing with the index help?

Every routing policy ran on the public Mooncake trace with the calibrated cost
model, the trace replayed at 70% of the fleet's capacity with nothing cached:
random, least-loaded, an approximate per-router view, a full copy of the index
on every router, independent cells of workers, Cairn's sharded index, and an
oracle that knows every cache exactly.

<!-- results:routing-quality-sensitivity:begin -->
| Experiment | Setting | Metric | Value | Mode | Source |
|---|---|---|---|---|---|
| routing-quality-sensitivity | 16 workers, random | reuse ratio | 0.363 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212003Z-c70cf7a-1-1-8c37af`, `20261021T212003Z-c70cf7a-3-3-54b6df`, `20261021T212004Z-c70cf7a-2-2-972606` |
| routing-quality-sensitivity | 16 workers, full replica of the index | reuse ratio | 0.384 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-10-dbd2cf`, `20261021T212006Z-c70cf7a-2-11-275463`, `20261021T212006Z-c70cf7a-3-12-2dfc9c` |
| routing-quality-sensitivity | 16 workers, cairn | reuse ratio | 0.383 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-16-b104c5`, `20261021T212006Z-c70cf7a-2-17-70bde5`, `20261021T212007Z-c70cf7a-3-18-af5a59` |
| routing-quality-sensitivity | 16 workers, oracle | reuse ratio | 0.380 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-2-20-6b096b`, `20261021T212007Z-c70cf7a-1-19-d3182f`, `20261021T212007Z-c70cf7a-3-21-1cb9ca` |
| routing-quality-sensitivity | 64 workers, random | reuse ratio | 0.359 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212325Z-c70cf7a-1-1-41080a`, `20261021T212428Z-c70cf7a-2-2-7e23d9`, `20261021T212428Z-c70cf7a-3-3-28c756` |
| routing-quality-sensitivity | 64 workers, cairn | reuse ratio | 0.385 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212633Z-c70cf7a-1-16-1b37af`, `20261021T212634Z-c70cf7a-2-17-8aced3`, `20261021T212634Z-c70cf7a-3-18-d4ee08` |
| routing-quality-sensitivity | 16 workers, random | simulated time to first token, median | 39 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212003Z-c70cf7a-1-1-8c37af`, `20261021T212003Z-c70cf7a-3-3-54b6df`, `20261021T212004Z-c70cf7a-2-2-972606` |
| routing-quality-sensitivity | 16 workers, cairn | simulated time to first token, median | 122 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-16-b104c5`, `20261021T212006Z-c70cf7a-2-17-70bde5`, `20261021T212007Z-c70cf7a-3-18-af5a59` |
<!-- results:routing-quality-sensitivity:end -->

<!-- results:routing-quality:begin -->
| Experiment | Setting | Metric | Value | Mode | Source |
|---|---|---|---|---|---|
| routing-quality | 256 workers, random | reuse ratio | 0.356 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-3-3-0ad5b7`, `20261021T133052Z-8e80db5-1-1-75dd70`, `20261021T133052Z-8e80db5-2-2-6a74bc` |
| routing-quality | 256 workers, cairn | reuse ratio | 0.352 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-16-b43557`, `20261021T133052Z-8e80db5-2-17-235045`, `20261021T133052Z-8e80db5-3-18-cd0ba0` |
| routing-quality | 256 workers, oracle | reuse ratio | 0.335 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-19-dbfbdb`, `20261021T133052Z-8e80db5-2-20-5c1d76`, `20261021T133052Z-8e80db5-3-21-4d5046` |
| routing-quality | 1,024 workers, random | reuse ratio | 0.334 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-1-4d7003`, `20261021T133052Z-8e80db5-2-2-2f2652`, `20261021T133052Z-8e80db5-3-3-5c9fc4` |
| routing-quality | 1,024 workers, cairn | reuse ratio | 0.316 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-16-20da5b`, `20261021T133052Z-8e80db5-2-17-ba9b2a`, `20261021T133052Z-8e80db5-3-18-88947c` |
<!-- results:routing-quality:end -->

What the trace itself allows:

<!-- results:trace:begin -->
| Experiment | Setting | Metric | Value | Mode | Source |
|---|---|---|---|---|---|
| trace | every block ever computed cached on every worker at once | reuse ceiling | 0.570 | computed from the trace | trace `traces/mooncake/mooncake_trace.jsonl` (SHA-256 `b434f1816a70…`) |
| trace | requests starting with one of the 3 most common first blocks | share of requests | 99.9% | computed from the trace | trace `traces/mooncake/mooncake_trace.jsonl` (SHA-256 `b434f1816a70…`) |
<!-- results:trace:end -->

Two results stand out. First, the sharded index loses nothing: on every fleet
size, Cairn's routing quality matches that of a full copy of the index on every
router, and of the oracle. Second, on this trace any cache-aware routing gains
little over random, and nothing on the largest fleets, while its time to first
token is higher (requests queue at the workers that hold their prefixes). The
reasons are in the trace, not in the index. Almost every request begins with one
of three system prompts, which every worker soon holds whatever the routing.
And most of the rest of the trace's reuse comes from conversations continuing
earlier requests, which a replay fast enough to load the fleet compresses so
much that a continuation usually arrives before the request it continues has
finished, so there is nothing cached to route to yet
(`analysis/turn_timing.py` measures this per configuration). Smaller fleets
replay the trace more slowly and show a small gain for cache-aware routing;
none keeps the trace's own timing. Larger claims about routing quality need a
workload with more per-conversation reuse and its timing intact.

## Real-engine checks

- **vLLM's event stream.** A recording of vLLM 0.32.0's KV-event stream
  (`testdata/real_vllm_20261021_qwen-qwen3-0.6b.msgpack`, made with
  `scripts/record_vllm_events.py`) decodes completely, with no field the
  decoder does not know, and the agent follows it without losing a block.
- **Service times.** The calibrated cost model comes from measurements of a
  real vLLM server; the model form used is the one that met an accuracy bar
  fixed before measuring.

## Not yet measured

- Index throughput at scale: the live load generator on one laptop never
  saturated the index, so no capacity is claimed.
- A real fleet of vLLM engines routed through Cairn, to check that the
  simulator ranks policies as reality does.
