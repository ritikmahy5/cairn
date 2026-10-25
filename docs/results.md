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

- **Simulation.** Every result here except the trace facts and the index
  throughput runs comes from the discrete-event simulation: simulated workers with paged prefix caches, their
  agents, the sharded index and the routers, on virtual time with a seeded
  network model. A seed reproduces a run bit for bit, on every architecture
  tried (arm64 and x86-64 runs of one configuration produce the same event log).
  Times are virtual: they compare designs with each other, not with real
  hardware.
- **Service times.** The staleness, fault-recovery and segment-length runs use
  a placeholder cost model. The routing-quality runs use one fitted to vLLM
  0.32.0 serving Qwen3-8B on one GPU (an H200, as the calibration run's job log
  records; `scripts/calibrate_vllm.py`, `analysis/fit_cost_model.py`): prefill
  time grows with the uncached tokens, with their product with the context,
  and with the context alone; decode is a fixed time per output token.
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
| staleness | no injected ingest lag | reuse ratio | 0.623 (median of 3) | simulation, synthetic cost model | `20261023T221007Z-cd1c555-1-1-8333a7`, `20261023T221007Z-cd1c555-3-3-4d4889`, `20261023T221008Z-cd1c555-2-2-1fdd71` |
| staleness | 1 s ingest lag | reuse ratio | 0.610 (median of 3) | simulation, synthetic cost model | `20261023T221233Z-cd1c555-1-10-5f2423`, `20261023T221233Z-cd1c555-3-12-76658f`, `20261023T221234Z-cd1c555-2-11-1739e0` |
| staleness | 30 s ingest lag | reuse ratio | 0.537 (median of 3) | simulation, synthetic cost model | `20261023T221347Z-cd1c555-1-16-115dc8`, `20261023T221500Z-cd1c555-2-17-bfba14`, `20261023T221501Z-cd1c555-3-18-166985` |
| staleness | 30 s ingest lag | false-positive reuse | 0.0025 (median of 3) | simulation, synthetic cost model | `20261023T221347Z-cd1c555-1-16-115dc8`, `20261023T221500Z-cd1c555-2-17-bfba14`, `20261023T221501Z-cd1c555-3-18-166985` |
| staleness | 30 s ingest lag | index false negatives | 0.213 (median of 3) | simulation, synthetic cost model | `20261023T221347Z-cd1c555-1-16-115dc8`, `20261023T221500Z-cd1c555-2-17-bfba14`, `20261023T221501Z-cd1c555-3-18-166985` |
| staleness | every agent cut off from every replica for 30 s, anti-entropy every 5 s | index false negatives | 0.015 (median of 3) | simulation, synthetic cost model | `20261023T220858Z-cd1c555-1-22-494f9c`, `20261023T220858Z-cd1c555-2-23-f88519`, `20261023T220858Z-cd1c555-3-24-df8dbc` |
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
| fault-recovery | no fault, cairn | reuse ratio | 0.605 (median of 5) | simulation, synthetic cost model | `20261023T222656Z-cd1c555-1-6-10bf3d`, `20261023T222656Z-cd1c555-2-7-98c01a`, `20261023T222657Z-cd1c555-3-8-ad9c82`, `20261023T222810Z-cd1c555-4-9-d1a807`, `20261023T222811Z-cd1c555-5-10-3e3073` |
| fault-recovery | no fault, least-loaded | reuse ratio | 0.146 (median of 5) | simulation, synthetic cost model | `20261023T222549Z-cd1c555-1-1-f94a36`, `20261023T222549Z-cd1c555-3-3-12c12e`, `20261023T222549Z-cd1c555-4-4-28f1f8`, `20261023T222550Z-cd1c555-2-2-a50c55`, `20261023T222657Z-cd1c555-5-5-508452` |
| fault-recovery | routers cut off from one shard for 30 s | reuse ratio | 0.597 (median of 5) | simulation, synthetic cost model | `20261023T223342Z-cd1c555-1-1-556d93`, `20261023T223343Z-cd1c555-2-2-e3e482`, `20261023T223343Z-cd1c555-3-3-06da37`, `20261023T223343Z-cd1c555-4-4-c059f2`, `20261023T223452Z-cd1c555-5-5-b33cc4` |
| fault-recovery | re-sharding 8 to 10 shards, routers told 15 s late | reuse ratio | 0.598 (median of 5) | simulation, synthetic cost model | `20261023T222921Z-cd1c555-1-1-582e73`, `20261023T223231Z-cd1c555-3-3-2cdfec`, `20261023T223231Z-cd1c555-4-4-dbd501`, `20261023T223231Z-cd1c555-5-5-6e25eb`, `20261023T223232Z-cd1c555-2-2-3c1d1f` |
| fault-recovery | an index replica restarts empty | recovery time (reuse back within 5% of fault-free for 30 s) | no measurable drop (median curve of 5 seeds) | simulation, synthetic cost model | `20261023T222810Z-cd1c555-2-2-4530ce`, `20261023T222811Z-cd1c555-1-1-53c0fe`, `20261023T222920Z-cd1c555-3-3-ff67ce`, `20261023T222921Z-cd1c555-4-4-6d5dd3`, `20261023T222921Z-cd1c555-5-5-77d8b4` |
| fault-recovery | half of the batches to one shard lost for 30 s | recovery time (reuse back within 5% of fault-free for 30 s) | no measurable drop (median curve of 5 seeds) | simulation, synthetic cost model | `20261023T222320Z-cd1c555-1-1-af7f47`, `20261023T222433Z-cd1c555-2-2-26e615`, `20261023T222433Z-cd1c555-3-3-9285dd`, `20261023T222434Z-cd1c555-4-4-9fe37f`, `20261023T222434Z-cd1c555-5-5-bc2a76` |
| fault-recovery | agents cut off from one shard for 30 s | recovery time (reuse back within 5% of fault-free for 30 s) | 0 s after the heal (median curve of 5 seeds) | simulation, synthetic cost model | `20261023T222201Z-cd1c555-1-1-7ec591`, `20261023T222201Z-cd1c555-2-2-ed4cb6`, `20261023T222314Z-cd1c555-4-4-33f3a8`, `20261023T222314Z-cd1c555-5-5-86210d`, `20261023T222315Z-cd1c555-3-3-f02087` |
| fault-recovery | routers cut off from one shard for 30 s | recovery time (reuse back within 5% of fault-free for 30 s) | 3 s after the heal (median curve of 5 seeds) | simulation, synthetic cost model | `20261023T223342Z-cd1c555-1-1-556d93`, `20261023T223343Z-cd1c555-2-2-e3e482`, `20261023T223343Z-cd1c555-3-3-06da37`, `20261023T223343Z-cd1c555-4-4-c059f2`, `20261023T223452Z-cd1c555-5-5-b33cc4` |
| fault-recovery | 32 of 1,024 workers restart empty | recovery time (reuse back within 5% of fault-free for 30 s) | 2 s after the heal (median curve of 5 seeds) | simulation, synthetic cost model | `20261023T223606Z-cd1c555-1-1-55a265`, `20261023T223606Z-cd1c555-2-2-df8476`, `20261023T223713Z-cd1c555-3-3-40103d`, `20261023T223713Z-cd1c555-4-4-e425fc`, `20261023T223713Z-cd1c555-5-5-5fc530` |
| fault-recovery | 32 of 1,024 workers crash for good | recovery time (reuse back within 5% of fault-free for 30 s) | 30 s after the fault (median curve of 5 seeds) | simulation, synthetic cost model | `20261023T223451Z-cd1c555-1-1-0565fe`, `20261023T223451Z-cd1c555-3-3-d8c5a3`, `20261023T223452Z-cd1c555-2-2-36047d`, `20261023T223607Z-cd1c555-4-4-0e62e4`, `20261023T223612Z-cd1c555-5-5-5f4e2b` |
| fault-recovery | re-sharding 8 to 10 shards, routers told 15 s late | recovery time (reuse back within 5% of fault-free for 30 s) | 19 s after the fault (median curve of 5 seeds) | simulation, synthetic cost model | `20261023T222921Z-cd1c555-1-1-582e73`, `20261023T223231Z-cd1c555-3-3-2cdfec`, `20261023T223231Z-cd1c555-4-4-dbd501`, `20261023T223231Z-cd1c555-5-5-6e25eb`, `20261023T223232Z-cd1c555-2-2-3c1d1f` |
<!-- results:fault-recovery:end -->

Every invariant held in every run, and reuse never dropped to the least-loaded
baseline's level. Two faults caused no measurable drop in reuse at all: a
replica restarting empty (its peer answers while it is rebuilt) and lost
batches (replay catches up). Agents cut off from one shard dent reuse while
the cut lasts, since that shard misses their new blocks, and recover as soon as
it heals. Routers cut off from a shard and workers restarting empty recover
within seconds of the heal. Two take longer: workers that crash for good take the fleet the time to
re-cache what they held, and re-sharding with routers told late takes until
the routers switch maps.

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

Smaller fleets (the trace replayed more slowly):

<!-- results:routing-quality-sensitivity:all:begin -->
| Experiment | Setting | Metric | Value | Mode | Source |
|---|---|---|---|---|---|
| routing-quality-sensitivity | 8 workers, random | reuse ratio | 0.363 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-1-e74688`, `20261021T212114Z-c70cf7a-2-2-200708`, `20261021T212115Z-c70cf7a-3-3-68d004` |
| routing-quality-sensitivity | 8 workers, least-loaded | reuse ratio | 0.366 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212115Z-c70cf7a-1-4-e21e5f`, `20261021T212115Z-c70cf7a-2-5-3dbae0`, `20261021T212218Z-c70cf7a-3-6-632106` |
| routing-quality-sensitivity | 8 workers, full replica of the index | reuse ratio | 0.374 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212219Z-c70cf7a-1-10-31d0dc`, `20261021T212220Z-c70cf7a-2-11-5d11ec`, `20261021T212314Z-c70cf7a-3-12-6fe0e2` |
| routing-quality-sensitivity | 8 workers, cells | reuse ratio | 0.357 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212314Z-c70cf7a-1-13-66bced`, `20261021T212315Z-c70cf7a-2-14-26af26`, `20261021T212315Z-c70cf7a-3-15-f28450` |
| routing-quality-sensitivity | 8 workers, cairn | reuse ratio | 0.376 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212319Z-c70cf7a-1-16-8062fc`, `20261021T212319Z-c70cf7a-2-17-8cc766`, `20261021T212319Z-c70cf7a-3-18-a5f3ab` |
| routing-quality-sensitivity | 8 workers, oracle | reuse ratio | 0.370 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212319Z-c70cf7a-1-19-249be7`, `20261021T212323Z-c70cf7a-2-20-a87795`, `20261021T212325Z-c70cf7a-3-21-8c7a7e` |
| routing-quality-sensitivity | 16 workers, random | reuse ratio | 0.363 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212003Z-c70cf7a-1-1-8c37af`, `20261021T212003Z-c70cf7a-3-3-54b6df`, `20261021T212004Z-c70cf7a-2-2-972606` |
| routing-quality-sensitivity | 16 workers, least-loaded | reuse ratio | 0.366 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212004Z-c70cf7a-1-4-62d7eb`, `20261021T212004Z-c70cf7a-2-5-ba45c9`, `20261021T212006Z-c70cf7a-3-6-2a3e6b` |
| routing-quality-sensitivity | 16 workers, full replica of the index | reuse ratio | 0.384 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-10-dbd2cf`, `20261021T212006Z-c70cf7a-2-11-275463`, `20261021T212006Z-c70cf7a-3-12-2dfc9c` |
| routing-quality-sensitivity | 16 workers, cells | reuse ratio | 0.360 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-13-b460c1`, `20261021T212006Z-c70cf7a-3-15-913a81`, `20261021T212007Z-c70cf7a-2-14-0ba929` |
| routing-quality-sensitivity | 16 workers, cairn | reuse ratio | 0.383 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-16-b104c5`, `20261021T212006Z-c70cf7a-2-17-70bde5`, `20261021T212007Z-c70cf7a-3-18-af5a59` |
| routing-quality-sensitivity | 16 workers, oracle | reuse ratio | 0.380 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-2-20-6b096b`, `20261021T212007Z-c70cf7a-1-19-d3182f`, `20261021T212007Z-c70cf7a-3-21-1cb9ca` |
| routing-quality-sensitivity | 32 workers, random | reuse ratio | 0.362 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212111Z-c70cf7a-1-1-17ca72`, `20261021T212112Z-c70cf7a-3-3-2a23f8`, `20261021T212115Z-c70cf7a-2-2-26a620` |
| routing-quality-sensitivity | 32 workers, least-loaded | reuse ratio | 0.362 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212111Z-c70cf7a-2-5-528848`, `20261021T212112Z-c70cf7a-1-4-cc87c2`, `20261021T212115Z-c70cf7a-3-6-acb5cd` |
| routing-quality-sensitivity | 32 workers, full replica of the index | reuse ratio | 0.384 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-10-b40c34`, `20261021T212114Z-c70cf7a-2-11-3dcdbe`, `20261021T212115Z-c70cf7a-3-12-2feaa7` |
| routing-quality-sensitivity | 32 workers, cells | reuse ratio | 0.362 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-13-e7d1ee`, `20261021T212114Z-c70cf7a-2-14-795e84`, `20261021T212114Z-c70cf7a-3-15-a04f4f` |
| routing-quality-sensitivity | 32 workers, cairn | reuse ratio | 0.383 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-16-82766e`, `20261021T212114Z-c70cf7a-2-17-d55938`, `20261021T212114Z-c70cf7a-3-18-bd3fe3` |
| routing-quality-sensitivity | 32 workers, oracle | reuse ratio | 0.383 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-19-9ac92b`, `20261021T212114Z-c70cf7a-2-20-4da145`, `20261021T212114Z-c70cf7a-3-21-2ee118` |
| routing-quality-sensitivity | 64 workers, random | reuse ratio | 0.359 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212325Z-c70cf7a-1-1-41080a`, `20261021T212428Z-c70cf7a-2-2-7e23d9`, `20261021T212428Z-c70cf7a-3-3-28c756` |
| routing-quality-sensitivity | 64 workers, least-loaded | reuse ratio | 0.361 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212428Z-c70cf7a-1-4-d28f04`, `20261021T212428Z-c70cf7a-3-6-a3c7d9`, `20261021T212430Z-c70cf7a-2-5-59c5f2` |
| routing-quality-sensitivity | 64 workers, full replica of the index | reuse ratio | 0.384 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212534Z-c70cf7a-1-10-36c837`, `20261021T212534Z-c70cf7a-2-11-7b5d8b`, `20261021T212633Z-c70cf7a-3-12-e36f7c` |
| routing-quality-sensitivity | 64 workers, cells | reuse ratio | 0.364 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212633Z-c70cf7a-1-13-17ee03`, `20261021T212633Z-c70cf7a-2-14-b8eaf3`, `20261021T212634Z-c70cf7a-3-15-3bf8de` |
| routing-quality-sensitivity | 64 workers, cairn | reuse ratio | 0.385 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212633Z-c70cf7a-1-16-1b37af`, `20261021T212634Z-c70cf7a-2-17-8aced3`, `20261021T212634Z-c70cf7a-3-18-d4ee08` |
| routing-quality-sensitivity | 64 workers, oracle | reuse ratio | 0.381 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212634Z-c70cf7a-1-19-38d297`, `20261021T212634Z-c70cf7a-2-20-73e14d`, `20261021T212634Z-c70cf7a-3-21-f6d9ec` |
| routing-quality-sensitivity | 8 workers, random | simulated time to first token, median | 43 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-1-e74688`, `20261021T212114Z-c70cf7a-2-2-200708`, `20261021T212115Z-c70cf7a-3-3-68d004` |
| routing-quality-sensitivity | 8 workers, least-loaded | simulated time to first token, median | 39 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212115Z-c70cf7a-1-4-e21e5f`, `20261021T212115Z-c70cf7a-2-5-3dbae0`, `20261021T212218Z-c70cf7a-3-6-632106` |
| routing-quality-sensitivity | 8 workers, full replica of the index | simulated time to first token, median | 109 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212219Z-c70cf7a-1-10-31d0dc`, `20261021T212220Z-c70cf7a-2-11-5d11ec`, `20261021T212314Z-c70cf7a-3-12-6fe0e2` |
| routing-quality-sensitivity | 8 workers, cells | simulated time to first token, median | 198,395 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212314Z-c70cf7a-1-13-66bced`, `20261021T212315Z-c70cf7a-2-14-26af26`, `20261021T212315Z-c70cf7a-3-15-f28450` |
| routing-quality-sensitivity | 8 workers, cairn | simulated time to first token, median | 150 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212319Z-c70cf7a-1-16-8062fc`, `20261021T212319Z-c70cf7a-2-17-8cc766`, `20261021T212319Z-c70cf7a-3-18-a5f3ab` |
| routing-quality-sensitivity | 8 workers, oracle | simulated time to first token, median | 321 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212319Z-c70cf7a-1-19-249be7`, `20261021T212323Z-c70cf7a-2-20-a87795`, `20261021T212325Z-c70cf7a-3-21-8c7a7e` |
| routing-quality-sensitivity | 16 workers, random | simulated time to first token, median | 39 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212003Z-c70cf7a-1-1-8c37af`, `20261021T212003Z-c70cf7a-3-3-54b6df`, `20261021T212004Z-c70cf7a-2-2-972606` |
| routing-quality-sensitivity | 16 workers, least-loaded | simulated time to first token, median | 36 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212004Z-c70cf7a-1-4-62d7eb`, `20261021T212004Z-c70cf7a-2-5-ba45c9`, `20261021T212006Z-c70cf7a-3-6-2a3e6b` |
| routing-quality-sensitivity | 16 workers, full replica of the index | simulated time to first token, median | 91 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-10-dbd2cf`, `20261021T212006Z-c70cf7a-2-11-275463`, `20261021T212006Z-c70cf7a-3-12-2dfc9c` |
| routing-quality-sensitivity | 16 workers, cells | simulated time to first token, median | 97,778 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-13-b460c1`, `20261021T212006Z-c70cf7a-3-15-913a81`, `20261021T212007Z-c70cf7a-2-14-0ba929` |
| routing-quality-sensitivity | 16 workers, cairn | simulated time to first token, median | 122 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-16-b104c5`, `20261021T212006Z-c70cf7a-2-17-70bde5`, `20261021T212007Z-c70cf7a-3-18-af5a59` |
| routing-quality-sensitivity | 16 workers, oracle | simulated time to first token, median | 439 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-2-20-6b096b`, `20261021T212007Z-c70cf7a-1-19-d3182f`, `20261021T212007Z-c70cf7a-3-21-1cb9ca` |
| routing-quality-sensitivity | 32 workers, random | simulated time to first token, median | 39 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212111Z-c70cf7a-1-1-17ca72`, `20261021T212112Z-c70cf7a-3-3-2a23f8`, `20261021T212115Z-c70cf7a-2-2-26a620` |
| routing-quality-sensitivity | 32 workers, least-loaded | simulated time to first token, median | 35 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212111Z-c70cf7a-2-5-528848`, `20261021T212112Z-c70cf7a-1-4-cc87c2`, `20261021T212115Z-c70cf7a-3-6-acb5cd` |
| routing-quality-sensitivity | 32 workers, full replica of the index | simulated time to first token, median | 83 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-10-b40c34`, `20261021T212114Z-c70cf7a-2-11-3dcdbe`, `20261021T212115Z-c70cf7a-3-12-2feaa7` |
| routing-quality-sensitivity | 32 workers, cells | simulated time to first token, median | 47,989 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-13-e7d1ee`, `20261021T212114Z-c70cf7a-2-14-795e84`, `20261021T212114Z-c70cf7a-3-15-a04f4f` |
| routing-quality-sensitivity | 32 workers, cairn | simulated time to first token, median | 114 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-16-82766e`, `20261021T212114Z-c70cf7a-2-17-d55938`, `20261021T212114Z-c70cf7a-3-18-bd3fe3` |
| routing-quality-sensitivity | 32 workers, oracle | simulated time to first token, median | 557 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-19-9ac92b`, `20261021T212114Z-c70cf7a-2-20-4da145`, `20261021T212114Z-c70cf7a-3-21-2ee118` |
| routing-quality-sensitivity | 64 workers, random | simulated time to first token, median | 40 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212325Z-c70cf7a-1-1-41080a`, `20261021T212428Z-c70cf7a-2-2-7e23d9`, `20261021T212428Z-c70cf7a-3-3-28c756` |
| routing-quality-sensitivity | 64 workers, least-loaded | simulated time to first token, median | 35 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212428Z-c70cf7a-1-4-d28f04`, `20261021T212428Z-c70cf7a-3-6-a3c7d9`, `20261021T212430Z-c70cf7a-2-5-59c5f2` |
| routing-quality-sensitivity | 64 workers, full replica of the index | simulated time to first token, median | 113 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212534Z-c70cf7a-1-10-36c837`, `20261021T212534Z-c70cf7a-2-11-7b5d8b`, `20261021T212633Z-c70cf7a-3-12-e36f7c` |
| routing-quality-sensitivity | 64 workers, cells | simulated time to first token, median | 23,598 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212633Z-c70cf7a-1-13-17ee03`, `20261021T212633Z-c70cf7a-2-14-b8eaf3`, `20261021T212634Z-c70cf7a-3-15-3bf8de` |
| routing-quality-sensitivity | 64 workers, cairn | simulated time to first token, median | 149 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212633Z-c70cf7a-1-16-1b37af`, `20261021T212634Z-c70cf7a-2-17-8aced3`, `20261021T212634Z-c70cf7a-3-18-d4ee08` |
| routing-quality-sensitivity | 64 workers, oracle | simulated time to first token, median | 620 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212634Z-c70cf7a-1-19-38d297`, `20261021T212634Z-c70cf7a-2-20-73e14d`, `20261021T212634Z-c70cf7a-3-21-f6d9ec` |
<!-- results:routing-quality-sensitivity:all:end -->

The fleet sizes first planned:

<!-- results:routing-quality:all:begin -->
| Experiment | Setting | Metric | Value | Mode | Source |
|---|---|---|---|---|---|
| routing-quality | 256 workers, random | reuse ratio | 0.356 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-3-3-0ad5b7`, `20261021T133052Z-8e80db5-1-1-75dd70`, `20261021T133052Z-8e80db5-2-2-6a74bc` |
| routing-quality | 256 workers, least-loaded | reuse ratio | 0.356 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-4-3ae2fa`, `20261021T133052Z-8e80db5-2-5-9cc77a`, `20261021T133055Z-8e80db5-3-6-bd971f` |
| routing-quality | 256 workers, full replica of the index | reuse ratio | 0.353 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-10-5cc257`, `20261021T133052Z-8e80db5-2-11-0598a1`, `20261021T133053Z-8e80db5-3-12-5bf378` |
| routing-quality | 256 workers, cells | reuse ratio | 0.365 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-2-14-1e33aa`, `20261021T133052Z-8e80db5-3-15-a59f43`, `20261021T204902Z-8e80db5-1-13-60d58d` |
| routing-quality | 256 workers, cairn | reuse ratio | 0.352 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-16-b43557`, `20261021T133052Z-8e80db5-2-17-235045`, `20261021T133052Z-8e80db5-3-18-cd0ba0` |
| routing-quality | 256 workers, oracle | reuse ratio | 0.335 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-19-dbfbdb`, `20261021T133052Z-8e80db5-2-20-5c1d76`, `20261021T133052Z-8e80db5-3-21-4d5046` |
| routing-quality | 1,024 workers, random | reuse ratio | 0.334 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-1-4d7003`, `20261021T133052Z-8e80db5-2-2-2f2652`, `20261021T133052Z-8e80db5-3-3-5c9fc4` |
| routing-quality | 1,024 workers, least-loaded | reuse ratio | 0.326 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133054Z-8e80db5-1-4-d2570d`, `20261021T133054Z-8e80db5-2-5-3ad84a`, `20261021T133054Z-8e80db5-3-6-31152b` |
| routing-quality | 1,024 workers, full replica of the index | reuse ratio | 0.317 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-3-12-f4d8b3`, `20261021T133054Z-8e80db5-1-10-779f1a`, `20261021T133054Z-8e80db5-2-11-049c55` |
| routing-quality | 1,024 workers, cells | reuse ratio | 0.364 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-1-13-b829e2`, `20261021T133052Z-8e80db5-2-14-7cfdc6`, `20261021T133052Z-8e80db5-3-15-c3e895` |
| routing-quality | 1,024 workers, cairn | reuse ratio | 0.316 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-16-20da5b`, `20261021T133052Z-8e80db5-2-17-ba9b2a`, `20261021T133052Z-8e80db5-3-18-88947c` |
| routing-quality | 1,024 workers, oracle | reuse ratio | 0.343 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-19-4a3dd2`, `20261021T133052Z-8e80db5-3-21-b7442d`, `20261021T133054Z-8e80db5-2-20-d6fcb0` |
| routing-quality | 256 workers, random | simulated time to first token, median | 37 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-3-3-0ad5b7`, `20261021T133052Z-8e80db5-1-1-75dd70`, `20261021T133052Z-8e80db5-2-2-6a74bc` |
| routing-quality | 256 workers, least-loaded | simulated time to first token, median | 35 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-4-3ae2fa`, `20261021T133052Z-8e80db5-2-5-9cc77a`, `20261021T133055Z-8e80db5-3-6-bd971f` |
| routing-quality | 256 workers, full replica of the index | simulated time to first token, median | 85 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-10-5cc257`, `20261021T133052Z-8e80db5-2-11-0598a1`, `20261021T133053Z-8e80db5-3-12-5bf378` |
| routing-quality | 256 workers, cells | simulated time to first token, median | 4,498 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-2-14-1e33aa`, `20261021T133052Z-8e80db5-3-15-a59f43`, `20261021T204902Z-8e80db5-1-13-60d58d` |
| routing-quality | 256 workers, cairn | simulated time to first token, median | 92 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-16-b43557`, `20261021T133052Z-8e80db5-2-17-235045`, `20261021T133052Z-8e80db5-3-18-cd0ba0` |
| routing-quality | 256 workers, oracle | simulated time to first token, median | 295 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-19-dbfbdb`, `20261021T133052Z-8e80db5-2-20-5c1d76`, `20261021T133052Z-8e80db5-3-21-4d5046` |
| routing-quality | 1,024 workers, random | simulated time to first token, median | 38 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-1-4d7003`, `20261021T133052Z-8e80db5-2-2-2f2652`, `20261021T133052Z-8e80db5-3-3-5c9fc4` |
| routing-quality | 1,024 workers, least-loaded | simulated time to first token, median | 39 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133054Z-8e80db5-1-4-d2570d`, `20261021T133054Z-8e80db5-2-5-3ad84a`, `20261021T133054Z-8e80db5-3-6-31152b` |
| routing-quality | 1,024 workers, full replica of the index | simulated time to first token, median | 48 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-3-12-f4d8b3`, `20261021T133054Z-8e80db5-1-10-779f1a`, `20261021T133054Z-8e80db5-2-11-049c55` |
| routing-quality | 1,024 workers, cells | simulated time to first token, median | 220 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-1-13-b829e2`, `20261021T133052Z-8e80db5-2-14-7cfdc6`, `20261021T133052Z-8e80db5-3-15-c3e895` |
| routing-quality | 1,024 workers, cairn | simulated time to first token, median | 56 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-16-20da5b`, `20261021T133052Z-8e80db5-2-17-ba9b2a`, `20261021T133052Z-8e80db5-3-18-88947c` |
| routing-quality | 1,024 workers, oracle | simulated time to first token, median | 39 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-19-4a3dd2`, `20261021T133052Z-8e80db5-3-21-b7442d`, `20261021T133054Z-8e80db5-2-20-d6fcb0` |
<!-- results:routing-quality:all:end -->

What the trace itself allows:

<!-- results:trace:begin -->
| Experiment | Setting | Metric | Value | Mode | Source |
|---|---|---|---|---|---|
| trace | every block ever computed cached on every worker at once | reuse ceiling | 0.570 | computed from the trace | trace `traces/mooncake/mooncake_trace.jsonl` (SHA-256 `b434f1816a70…`) |
| trace | requests starting with one of the 3 most common first blocks | share of requests | 99.9% | computed from the trace | trace `traces/mooncake/mooncake_trace.jsonl` (SHA-256 `b434f1816a70…`) |
<!-- results:trace:end -->

Three results stand out. First, the sharded index loses nothing: on every
fleet size, Cairn's routing quality is that of a full copy of the index on
every router. Second, on this trace the gain from routing by cache is small:
on the smaller fleets Cairn, the full replica and the oracle reuse a little
more than random routing, and on the two largest fleets no index-based policy
reuses more than random, and some reuse less, while time to first token is
higher for all of them (requests queue at the workers that hold their
prefixes). On the 256-worker fleet even the oracle reuses less than random;
these runs do not explain why (one candidate is evictions on the workers it
concentrates requests on, which was not measured). Third, cells (independent
groups of workers) reach the highest reuse on the largest fleets, by sending
each prefix to few workers, at a time to first token far above every other
policy. The reasons for the small gains are in the trace, not in the index. Almost every request begins with one
of three system prompts, which every worker soon holds whatever the routing.
And most of the rest of the trace's reuse comes from conversations continuing
earlier requests, which a replay fast enough to load the fleet compresses so
much that a continuation usually arrives before the request it continues has
finished, so there is nothing cached to route to yet
(`analysis/turn_timing.py` measures this per configuration). Smaller fleets
replay the trace more slowly and show a small gain for cache-aware routing;
none keeps the trace's own timing. Larger claims about routing quality need a
workload with more per-conversation reuse and its timing intact.

## How much can the index ingest?

The throughput runs are live: real processes and gRPC, an etcd for the shard
map, and the load generator standing in for a fleet's agents, each simulated
worker caching and evicting blocks and its agent streaming the mutations to
the index. All of it ran on one 128-core machine over loopback
(`deploy/slurm/live-node.sbatch`), with a fresh cluster for every point: 1 to
16 shards with one replica each, against 256, 1,024 or 4,096 workers each
producing 500 or 2,500 mutations per second, 4,096 cached blocks per worker,
and one 60-second run per point measured after a 20-second warm-up. A run
"keeps up" if the replicas applied at least 95% of what was offered and ended
the window with at most 5% of it still queued; it "falls behind" otherwise.
Both rules were fixed before the runs. A run whose load generator fell more
than 5% short of its configured rate would be generator-bound and say nothing
about the index; none of the usable runs was.

<!-- results:index-scaling:begin -->
| Experiment | Setting | Metric | Value | Mode | Source |
|---|---|---|---|---|---|
| index-scaling | 1 shard, 256 workers x 2,500 mutations/s each | mutations applied by the index | 640,126/s of 640,168/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261024T090609Z-cd1c555-1-2-83d917` |
| index-scaling | 1 shard, 1,024 workers x 500 mutations/s each | mutations applied by the index | 379,825/s of 513,227/s offered (falls behind) | live, every process on one 128-core machine, loopback | `20261024T090720Z-cd1c555-1-3-62bf92` |
| index-scaling | 4 shards, 1,024 workers x 2,500 mutations/s each | mutations applied by the index | 1,899,472/s of 2,560,976/s offered (falls behind) | live, every process on one 128-core machine, loopback | `20261024T093526Z-cd1c555-1-16-dc068f` |
| index-scaling | 16 shards, 1,024 workers x 2,500 mutations/s each | mutations applied by the index | 2,558,970/s of 2,444,075/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261024T100106Z-cd1c555-1-28-53e689` |
| index-scaling | 4 shards, 4,096 workers x 500 mutations/s each | mutations applied by the index | 663,559/s of 2,043,380/s offered (falls behind) | live, every process on one 128-core machine, loopback | `20261024T093735Z-cd1c555-1-17-43682c` |
<!-- results:index-scaling:end -->

Every usable run:

<!-- results:index-scaling:all:begin -->
| Experiment | Setting | Metric | Value | Mode | Source |
|---|---|---|---|---|---|
| index-scaling | 1 shard, 256 workers x 500 mutations/s each | mutations applied by the index | 128,432/s of 128,250/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261024T090459Z-cd1c555-1-1-b552fb` |
| index-scaling | 1 shard, 256 workers x 2,500 mutations/s each | mutations applied by the index | 640,126/s of 640,168/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261024T090609Z-cd1c555-1-2-83d917` |
| index-scaling | 1 shard, 1,024 workers x 500 mutations/s each | mutations applied by the index | 379,825/s of 513,227/s offered (falls behind) | live, every process on one 128-core machine, loopback | `20261024T090720Z-cd1c555-1-3-62bf92` |
| index-scaling | 1 shard, 1,024 workers x 2,500 mutations/s each | mutations applied by the index | 852,775/s of 2,560,802/s offered (falls behind) | live, every process on one 128-core machine, loopback | `20261024T090854Z-cd1c555-1-4-0691be` |
| index-scaling | 1 shard, 4,096 workers x 500 mutations/s each | mutations applied by the index | 468,669/s of 2,043,379/s offered (falls behind) | live, every process on one 128-core machine, loopback | `20261024T091203Z-cd1c555-1-5-e2b5cf` |
| index-scaling | 1 shard, 4,096 workers x 2,500 mutations/s each | mutations applied by the index | 452,466/s of 10,238,202/s offered (falls behind) | live, every process on one 128-core machine, loopback | `20261024T091514Z-cd1c555-1-6-34ba28` |
| index-scaling | 2 shards, 256 workers x 500 mutations/s each | mutations applied by the index | 128,227/s of 128,269/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261024T091826Z-cd1c555-1-7-3bfd7d` |
| index-scaling | 2 shards, 256 workers x 2,500 mutations/s each | mutations applied by the index | 640,108/s of 639,759/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261024T091935Z-cd1c555-1-8-f7805d` |
| index-scaling | 2 shards, 1,024 workers x 500 mutations/s each | mutations applied by the index | 501,284/s of 513,163/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261024T092044Z-cd1c555-1-9-1a7767` |
| index-scaling | 2 shards, 1,024 workers x 2,500 mutations/s each | mutations applied by the index | 1,339,986/s of 2,563,047/s offered (falls behind) | live, every process on one 128-core machine, loopback | `20261024T092201Z-cd1c555-1-10-cb7337` |
| index-scaling | 2 shards, 4,096 workers x 500 mutations/s each | mutations applied by the index | 671,353/s of 2,045,108/s offered (falls behind) | live, every process on one 128-core machine, loopback | `20261024T092508Z-cd1c555-1-11-f50230` |
| index-scaling | 2 shards, 4,096 workers x 2,500 mutations/s each | mutations applied by the index | 629,883/s of 10,073,319/s offered (falls behind) | live, every process on one 128-core machine, loopback | `20261024T092822Z-cd1c555-1-12-79273b` |
| index-scaling | 4 shards, 256 workers x 500 mutations/s each | mutations applied by the index | 128,162/s of 128,252/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261024T093138Z-cd1c555-1-13-ecda9c` |
| index-scaling | 4 shards, 256 workers x 2,500 mutations/s each | mutations applied by the index | 641,149/s of 640,171/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261024T093251Z-cd1c555-1-14-5e5424` |
| index-scaling | 4 shards, 1,024 workers x 500 mutations/s each | mutations applied by the index | 512,069/s of 513,198/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261024T093413Z-cd1c555-1-15-f0a95d` |
| index-scaling | 4 shards, 1,024 workers x 2,500 mutations/s each | mutations applied by the index | 1,899,472/s of 2,560,976/s offered (falls behind) | live, every process on one 128-core machine, loopback | `20261024T093526Z-cd1c555-1-16-dc068f` |
| index-scaling | 4 shards, 4,096 workers x 500 mutations/s each | mutations applied by the index | 663,559/s of 2,043,380/s offered (falls behind) | live, every process on one 128-core machine, loopback | `20261024T093735Z-cd1c555-1-17-43682c` |
| index-scaling | 4 shards, 4,096 workers x 2,500 mutations/s each | mutations applied by the index | 846,976/s of 10,181,422/s offered (falls behind) | live, every process on one 128-core machine, loopback | `20261024T094058Z-cd1c555-1-18-5d728f` |
| index-scaling | 8 shards, 256 workers x 500 mutations/s each | mutations applied by the index | 128,151/s of 128,289/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261024T094427Z-cd1c555-1-19-75663a` |
| index-scaling | 8 shards, 256 workers x 2,500 mutations/s each | mutations applied by the index | 640,380/s of 640,101/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261024T094547Z-cd1c555-1-20-c2e2de` |
| index-scaling | 8 shards, 1,024 workers x 500 mutations/s each | mutations applied by the index | 512,117/s of 513,395/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261024T094706Z-cd1c555-1-21-817230` |
| index-scaling | 8 shards, 1,024 workers x 2,500 mutations/s each | mutations applied by the index | 2,410,250/s of 2,560,920/s offered (falls behind) | live, every process on one 128-core machine, loopback | `20261024T094822Z-cd1c555-1-22-d7395f` |
| index-scaling | 16 shards, 256 workers x 500 mutations/s each | mutations applied by the index | 128,238/s of 128,301/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261024T095657Z-cd1c555-1-25-05daca` |
| index-scaling | 16 shards, 256 workers x 2,500 mutations/s each | mutations applied by the index | 640,107/s of 640,194/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261024T095815Z-cd1c555-1-26-7588d0` |
| index-scaling | 16 shards, 1,024 workers x 500 mutations/s each | mutations applied by the index | 512,214/s of 508,956/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261024T095940Z-cd1c555-1-27-744188` |
| index-scaling | 16 shards, 1,024 workers x 2,500 mutations/s each | mutations applied by the index | 2,558,970/s of 2,444,075/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261024T100106Z-cd1c555-1-28-53e689` |
<!-- results:index-scaling:all:end -->

What a replica can take depends on how many workers feed it, not only on the
mutation rate: one shard keeps up with 256 workers at the higher rate but
falls behind 1,024 workers at a lower total rate. Adding shards raises what the
index applies, until it keeps up with 1,024 workers at the higher rate on 16
shards. With 4,096 workers the index fell behind at 1, 2 and 4 shards. At 8 and
16 shards the load generator, which shares the machine with every replica,
recorded too few load samples in the window to measure a rate, so those
points have no result (their runs fail `cairn-sim check` and are listed as
excluded beside the figure). Each replica applies its batches on a single
thread, as the deterministic core requires, so what one shard can apply is
bounded by what that one loop can do, however many cores the machine has.

What these runs do not show: rates across a real network (everything is on
one machine, with no network latency), the index on its own (the load
generator shares the machine's cores and memory bandwidth with every replica,
and needs most of them at 4,096 workers), memory at a realistic cache size
(4,096 blocks per worker keeps every replica on one machine), and run-to-run
spread (one run per point).

## Real-engine checks

- **vLLM's event stream.** A recording of vLLM 0.32.0's KV-event stream
  (`testdata/real_vllm_20261021_qwen-qwen3-0.6b.msgpack`, made with
  `scripts/record_vllm_events.py`) decodes completely, with no field the
  decoder does not know, and the agent follows it without losing a block.
- **Service times.** The calibrated cost model comes from measurements of a
  real vLLM server; the model form used is the one that met an accuracy bar
  fixed before measuring.
- **Tenants.** The agent keys a sequence stored with a LoRA adapter or a cache
  salt in that tenant's namespace, but the router does not yet derive tenant
  namespaces from requests, so such blocks are indexed and never matched.

## Not yet measured

- Index throughput across machines: every throughput run put the index and the
  load generator on one machine, and the largest fleet tried starved the load
  generator before it saturated 8 or 16 shards.
- A real fleet of vLLM engines routed through Cairn, to check that the
  simulator ranks policies as reality does.
