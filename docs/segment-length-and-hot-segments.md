# Segment length and hot segments, measured live

Two experiments on the same question: how long should the segments be in
which the index stores chains of block keys, and what can be done about the
shards that popular segments overload? Both ran live (real index replicas,
routers and gRPC, real time) on two AWS `c7i.16xlarge` hosts (64 vCPUs,
123 GB each) in one availability zone of us-east-2: etcd, the 16 replicas and
both routers on one host, the simulator (256 simulated workers and their
agents) on the other. Every number below comes from run directories under
`results/`, each checked by `cairn-sim check`, and names the runs it comes
from.

## Setup common to both

- **Workload**: the Mooncake trace (23,608 requests, `traces/mooncake/`,
  SHA-256 `b434f181…`), replayed at 70% of the 256-worker fleet's capacity
  (time scale 0.00305245, about 2,150 requests a second, the whole trace in
  11 s, measured from 2.2 s to 11 s). Fleet: 256 workers, 30,000 blocks
  each, 16 requests at once, the cost model fitted to vLLM on an H200.
- **Index**: 8 shards × 2 replicas, 64 virtual nodes per shard; 2 routers,
  policy `cairn`, lookup timeout 50 ms, hedging after the 95th percentile.
- **Measured**: lookup time per request (from the router's submit to its
  decision; requests that were routed), lookups per request, how lookups
  spread over replicas (each replica's lookups/s from its metrics, scraped
  every second), requests lost (the simulator's route call gave up after
  three 10 s attempts, or never finished), and whether the simulator issued
  requests on time.
- **Rules fixed before the runs**: a run is set aside as *generator-bound*
  if the simulator issued fewer than 95% of the requests due in its window
  (it then measured less load than configured). Requests lost to an index
  that cannot keep up are a result, not a reason to set a run aside; a point
  losing more than 1% of its requests is marked *overloaded*, because its
  lookup times cover only the requests that got through.
- **Seeds**: 3 per point. Medians are over the seeds that were not
  generator-bound.

Calibration: one point (segment length 16, 4 lookups in flight) passed every
check before the sweep: 99.9% of the requests due were issued
(`20261029T035031Z-1c4eb66-1-22-51f871`).

## Segment length

**Purpose and trade-off.** Short segments spread a chain over many shards,
so no shard is hot, but a request needs one lookup per segment. Long segments
need few lookups, but every request opening with a popular prompt asks the
one shard owning its first segment. The prediction, written before any run:
lookup p99 is U-shaped in segment length, lowest at 16–64 blocks, with fan-out
dominating at 1 and hot-shard queueing at 256 and beyond.

**Runs.** `bench/configs/segment-length-live/mooncake.yaml`: segment length
{1, 4, 16, 64, 256} × lookups in flight per request {1, 4, all} × 3 seeds, 45
runs (`20261029T035637Z-1c4eb66-*` to `20261029T043451Z-1c4eb66-*`). All pass
`cairn-sim check`. Six are generator-bound: at segment length 1 with 1 and 4
lookups in flight (four runs), at 4 with 4 in flight (one), and at 16 with all
in flight (one).

**Results** at 4 lookups in flight (figure:
`results/segment-length-live/figures/segment-length-live_by_segment_len.png`):

| Segment length (blocks) | 1 | 4 | 16 | 64 | 256 |
|---|---|---|---|---|---|
| Lookup time p99 (ms) | 1,601 | 968 | 79 | 50 | 50 |
| Lookup time p50 (ms) | 253 | 198 | 6.3 | 5.4 | 3.8 |
| Lookups per request | 32.3 | 44.6 | 17.1 | 7.0 | 2.4 |
| Replica imbalance (busiest / mean lookups per second) | 1.74 | 1.85 | 1.87 | 1.94 | 2.28 |
| Runs used | 1 | 2 | 3 | 3 | 3 |

Runs: length 1 `20261029T035857Z-1c4eb66-1-4-b48032`; 4
`…T040952Z-1c4eb66-2-14-03b831`, `…T041039Z-1c4eb66-3-15-c72ca5`; 16
`…T041616Z-1c4eb66-1-22-51f871`, `…T041701Z-1c4eb66-2-23-df6253`,
`…T041750Z-1c4eb66-3-24-04579a`; 64 `…T042324Z-1c4eb66-1-31-447e09`,
`…T042412Z-1c4eb66-2-32-b2f6f6`, `…T042500Z-1c4eb66-3-33-1ccd89`; 256
`…T043040Z-1c4eb66-1-40-382f4d`, `…T043132Z-1c4eb66-2-41-0cdf77`,
`…T043221Z-1c4eb66-3-42-dd2d29` (all 20261029).

With every lookup of a request sent at once, segment length 1 lost 88% of
its requests (median of `20261029T040123Z-1c4eb66-1-7-d7f598`,
`…T040340Z-1c4eb66-2-8-d8063c`, `…T040557Z-1c4eb66-3-9-cf65ea`): the index
host ran at up to 88% of its CPUs (vmstat, 5 s samples) while the simulator's
host stayed under 11%.

**Analysis.** Lookup time falls steeply from segment length 1 to 16 and then
stays flat: there is no U. Fan-out costs what was predicted, and more: at
segment length 1 a request takes over 1.6 s at p99, and sending all lookups
at once overloads the index. The hot-shard side did not appear. Lookups do
concentrate as segments grow (imbalance 1.74 to 2.28), but at this load even
the busiest replica answers without queueing long enough to show. The
prediction is **refuted at this load**: the shortest lookup times are at the
longest segments, not in the middle.

**Limitations.** One trace and one request rate: hot-shard queueing needs
more load than 2,150 requests a second, which was not tried. From segment
length 64 up, p99 equals the 50 ms lookup timeout in most runs, so a slower
tail is cut off there and the longest lengths cannot be told apart at p99.
Four of the six generator-bound runs are at segment length 1, where the
median rests on one run. One hardware type.

## Hot segments

**Purpose and trade-off.** Two ways to relieve the lookups that pile onto
popular segments: extra replicas for hot shards (more copies to read, but
each copy receives all of its shard's writes), and a router cache of segment
answers (no index lookup at all for a repeated segment, but answers up to one
time-to-live stale). The prediction, written before any run: at the segment
length chosen by a rule fixed before the segment-length runs, each of (a)
four replicas for hot shards asked by two random choices and (b) a 1 s cache
cuts lookup p99 by at least 30%, and (c) the 1 s cache costs under 2% of the
reuse ratio.

**Choice of segment length.** The rule (the largest median p99 among
segment lengths whose median imbalance exceeds 1.5, at 4 lookups in flight,
excluding overloaded lengths) chose segment length **1**, because every
length had an imbalance above 1.5. Length 1 is the fan-out regime rather than
the hot-shard one, so the mitigations were also run at **256**, the most
unevenly loaded length. That second length was chosen after seeing the
segment-length results and is reported as exploratory; the prediction is
judged at length 1 only. Hot shards (over 1.5 times the mean shard's lookups):
shard 3 at length 1, shards 1, 3 and 6 at length 256.

**Runs.** `bench/configs/hot-segments/`: six setups per segment length × 3
seeds, 36 runs at commit `69cf467`, all passing `cairn-sim check`; four are
generator-bound (all at length 1). Setups: no mitigation (rerun on the same
hosts and build), hot shards with 4 replicas asked by the fastest-looking one
or by two random choices, a router cache for 100 ms or 1 s, and both (4
replicas, two choices, 1 s cache). Run IDs per setup are listed at the end.

**Results** (figure: `results/hot-segments/figures/hot-segments_by_setup.png`).
Lookup time p99, median over seeds; each run's value in parentheses; `x`
marks a generator-bound run, left out:

| Setup | Length 1 p99 (ms) | vs none | Length 256 p99 (ms) | vs none |
|---|---|---|---|---|
| No mitigation | 1,871 (1,714; 1,871; 2,186) | — | 50 (50; 50; 50) | — |
| 4 replicas, fastest | 1,963 (2,012; x; 1,913) | +5% | 27 (50; 27; 20) | −46% |
| 4 replicas, two choices | 1,489 (1,657; 1,321; x) | **−20%** | 50 (7; 50; 50) | −1% |
| Cache 100 ms | 1,102 (1,080; 1,124; x) | −41% | 25 (13; 25; 46) | −51% |
| Cache 1 s | 626 (626; 440; 640) | **−67%** | 31 (24; 50; 31) | −39% |
| Both | 567 (595; 539; x) | −70% | 14 (7; 14; 37) | −72% |

At length 1, the 1 s cache answered 78% of segment lookups from the cache
and cut lookups per request from 37 to 14. Two choices spread the lookups
(imbalance 1.87 to 1.45) where "fastest" concentrated them (2.01). At length
256, two choices halved the median lookup time (4.2 to 2.0 ms) although its
p99 stayed at the timeout.

**What the cache costs** (simulation, which reproduces routing exactly from
the seed; `bench/configs/hot-segments-cache-cost/`): the reuse ratio with a
1 s cache against no cache, at segment length 1:

| Workload | No cache | 1 s cache | Change |
|---|---|---|---|
| Mooncake (256 workers, as the live runs) | 0.3556 | 0.3546 | −0.28% |
| Synthetic (the simulated segment-length workload) | 0.6176 | 0.6230 | +0.88% |

Medians of 3 seeds: Mooncake `20261029T051624Z-69cf467-{1-1-1da7c2,
2-2-33811b, 3-3-5b73a4}` (no cache) and `20261029T051624Z-69cf467-{1-1-b46e82,
2-2-f64be5, 3-3-61fca8}` (1 s); synthetic `20261029T052248Z-69cf467-1-1-ef296a`,
`…T052250Z-…-2-2-21a376`, `…T052252Z-…-3-3-07b843` (no cache) and
`…T052325Z-…-1-1-e12ff8`, `…T052325Z-…-2-2-254860`, `…T052328Z-…-3-3-1b119a`
(1 s). Per seed, the Mooncake change ranges from −1.57% to +0.73%.

**Analysis.** Against the prediction at segment length 1: (a) extra replicas
with two choices cut p99 by 20%, a real effect (its runs lie below every
no-mitigation run) but short of 30%, so **not supported**; (b) the 1 s cache
cut p99 by 67%, **supported**; (c) the cache changed the reuse ratio by under
1% on both workloads, **supported**. The reason replicas help little at length
1 is that the tail comes from the number of lookups per request, not from one
busy shard: more copies of a shard do not shorten a chain of 37 lookups,
while a cache removes most of them. "Fastest" replica choice did not help at
all; its +5% is within the spread of the no-mitigation runs.

**Limitations.** Several length-1 setups rest on two runs. At length 256
the no-mitigation p99 equals the 50 ms timeout in every run, and the spread
between seeds is large (two choices: 7, 50, 50 ms), so the exploratory
results there show direction only. The cache's effect on staleness is
measured in simulation, not live. One trace, one load, one hardware type.

## What these results suggest

The cost that dominates is the number of lookups a request makes, not
contention on hot shards. A router now sends one call per segment, although
there are only 8 shards: grouping a request's segments by shard into one call
each, or storing at a chain's first segment how deep each worker's copy goes
(so one lookup finds the match length), would remove most of that cost. The
router segment cache already removes most of it in practice, at almost no
cost in routing quality.

## Run IDs (hot segments)

| Setup | Length 1 | Length 256 |
|---|---|---|
| No mitigation | 20261029T044820Z-69cf467-1-1-0d1f00, T044908Z-…-2-2-ad6992, T044952Z-…-3-3-aec8ea | T050228Z-…-1-1-c963b0, T050318Z-…-2-2-4f0c7d, T050400Z-…-3-3-c1141f |
| 4 replicas, fastest | T045744Z-…-1-1-6ffb8a, T045828Z-…-2-2-ed296a, T045920Z-…-3-3-048ff9 | T051140Z-…-1-1-e16860, T051230Z-…-2-2-fb8391, T051317Z-…-3-3-e6904d |
| 4 replicas, two choices | T050005Z-…-1-1-ab594f, T050054Z-…-2-2-b290b5, T050142Z-…-3-3-5dd814 | T051407Z-…-1-1-ee9c8d, T051451Z-…-2-2-335976, T051542Z-…-3-3-baf132 |
| Cache 100 ms | T045259Z-…-1-1-117109, T045347Z-…-2-2-700bf1, T045431Z-…-3-3-d737fd | T050704Z-…-1-1-2f8c3d, T050750Z-…-2-2-77e928, T050834Z-…-3-3-89c295 |
| Cache 1 s | T045518Z-…-1-1-56a8ee, T045602Z-…-2-2-9b83cf, T045656Z-…-3-3-e0daca | T050916Z-…-1-1-2ad5e8, T051006Z-…-2-2-68f301, T051051Z-…-3-3-ed4995 |
| Both | T045038Z-…-1-1-e8ed5d, T045123Z-…-2-2-c748c4, T045206Z-…-3-3-771f6c | T050444Z-…-1-1-94b806, T050526Z-…-2-2-51377e, T050618Z-…-3-3-a90aa7 |

All IDs begin `20261029` and use build `69cf467`.
