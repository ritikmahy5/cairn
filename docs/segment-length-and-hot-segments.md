# Segment length and hot segments, measured live

Two experiments on one question: how long should the segments be in which
the index stores chains of block keys, and what helps with the shards that
popular segments overload? Both ran live (real index replicas, routers and
gRPC, real time) on two AWS `c7i.16xlarge` hosts (64 vCPUs, 123 GB each) in
one availability zone of us-east-2: etcd, the 16 replicas and both routers on
one host, the simulator (256 simulated workers and their agents) on the
other. Two later sections, run the same way, rerun one point on two builds
of the index and test sending a request's lookups one call per shard.

The tables below are written by `analysis/render_results.py` from the run
directories under `results/`, every one of which passes `cairn-sim check`;
numbers in the text are quoted from them. In the first two experiments each
cell is the median over the runs used, followed by every run's value; a 95%
bootstrap interval appears only where a point has five or more runs, which
none of them has, so the spread of the runs is the uncertainty shown. The
two later sections give the median and the range.

**What these runs support, and what they do not.** At one load (about 2,150
requests a second) on one real trace, the cost that dominates is the number
of lookups each request makes, not contention on hot shards; a router segment
cache removes most of those lookups for under 1% of routing quality, and extra
replicas for hot shards do not shorten lookups much where lookups are many.
They do not show how the index behaves at higher load, where hot-shard
queueing would be expected, nor how large the cache's gain is at segment
length 1, where most requests end at a lookup timeout (see below).

## Setup common to both

- **Workload**: the Mooncake trace (23,608 requests, `traces/mooncake/`,
  SHA-256 `b434f181…`), replayed at 70% of the 256-worker fleet's capacity
  (time scale 0.00305245; the whole trace in 11 s, measured from 2.2 s to
  11 s). Fleet: 256 workers, 30,000 blocks each, 16 requests at once, the cost
  model fitted to vLLM on an H200.
- **Index**: 8 shards × 2 replicas, 64 virtual nodes per shard; 2 routers,
  policy `cairn`, hedging after the 95th percentile.
- **Lookup timeout: 50 ms.** A segment whose lookup is not answered in time
  counts as unmatched, which ends the request's walk along its chain. Lookup
  time (from the router's submit to its decision) therefore cannot show a tail
  much beyond the timeout, and where many lookups time out it measures when
  walks were cut short rather than what lookups cost.
- **Measured**: lookup time per routed request; lookups per request; how
  lookups spread over replicas (each replica's lookups per second, scraped
  every second); mutations every replica applied (the write load); requests
  cut short by a timeout; requests lost (the route call gave up, or never
  finished); and whether the simulator issued requests on time.
- **Rules fixed before the runs**: a run is set aside as generator-bound if
  the simulator issued fewer than 95% of the requests due in its window. Lost
  requests are a result, not a reason to set a run aside; a point losing more
  than 1% of its requests is marked *overloaded*. Added after the runs, when it
  was found that most requests at segment length 1 end at a timeout: a point
  where over 10% of requests are cut short by a timeout is marked
  *timeout-bound*.
- **Seeds**: 3 per point, short of the five the project's own method asks
  for.

## Segment length

**Purpose and trade-off.** Short segments spread a chain over many shards,
so no shard is hot, but a request needs one lookup per segment. Long segments
need few lookups, but every request opening with a popular prompt asks the
one shard owning its first segment. The prediction, written before any run:
lookup p99 is U-shaped in segment length, lowest at 16–64 blocks, with fan-out
dominating at 1 and hot-shard queueing at 256 and beyond.

**Runs.** `bench/configs/segment-length-live/mooncake.yaml`, 45 runs at build
`1c4eb66`. Figure:
`results/segment-length-live/figures/segment-length-live_by_segment_len.png`.

<!-- table:segment-length-live:begin -->
| Segment length | Lookups in flight | Lookup p99 (ms) | Lookup p50 (ms) | Lookups per request | Replica imbalance | Requests cut short by a timeout | Requests lost | Runs used (set aside) | Source |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 1 | 8,564 (8,564) (timeout-bound) | 652.6 (652.6) | 43.0 (43.0) | 1.60 (1.60) | 78% | 0.0% | 1 (2) | `20261029T035721Z-1c4eb66-2-2-b22bfc` |
| 1 | 4 | 1,601 (1,601) (timeout-bound) | 252.7 (252.7) | 32.3 (32.3) | 1.74 (1.74) | 84% | 0.0% | 1 (2) | `20261029T035857Z-1c4eb66-1-4-b48032` |
| 1 | all | 57 (58; 57; 53) (overloaded) | 50.3 (50.6; 50.3; 50.3) | 169.7 (191.1; 143.5; 169.7) | 2.57 (2.59; 2.57; 2.55) | 100% | 88.4% | 3 (0) | `20261029T040123Z-1c4eb66-1-7-d7f598`, `20261029T040340Z-1c4eb66-2-8-d8063c`, `20261029T040557Z-1c4eb66-3-9-cf65ea` |
| 4 | 1 | 2,813 (2,693; 2,813; 2,927) (timeout-bound) | 337.4 (410.9; 317.5; 337.4) | 44.1 (44.2; 44.1; 43.2) | 1.74 (1.73; 1.74; 1.84) | 18% | 0.0% | 3 (0) | `20261029T040647Z-1c4eb66-1-10-7c5c6f`, `20261029T040733Z-1c4eb66-2-11-09d931`, `20261029T040820Z-1c4eb66-3-12-c9ddf5` |
| 4 | 4 | 968 (960; 976) (timeout-bound) | 198.3 (190.3; 206.4) | 44.6 (46.9; 42.3) | 1.85 (1.72; 1.98) | 23% | 0.0% | 2 (1) | `20261029T040952Z-1c4eb66-2-14-03b831`, `20261029T041039Z-1c4eb66-3-15-c72ca5` |
| 4 | all | 124 (119; 124; 175) (timeout-bound) | 50.4 (50.5; 50.4; 50.4) | 131.9 (131.9; 131.9; 131.9) | 2.30 (2.30) | 100% | 0.0% | 3 (0) | `20261029T041128Z-1c4eb66-1-16-177c3a`, `20261029T041212Z-1c4eb66-2-17-7c9d07`, `20261029T041257Z-1c4eb66-3-18-fb5016` |
| 16 | 1 | 185 (52; 205; 185) | 12.2 (8.8; 12.2; 12.3) | 13.8 (13.9; 13.6; 13.8) | 1.92 (1.92; 1.99; 1.92) | 0% | 0.0% | 3 (0) | `20261029T041348Z-1c4eb66-1-19-350cad`, `20261029T041433Z-1c4eb66-2-20-e79c8c`, `20261029T041524Z-1c4eb66-3-21-10e60c` |
| 16 | 4 | 79 (79; 140; 63) | 6.3 (6.0; 6.3; 7.3) | 17.1 (17.1; 15.6; 17.3) | 1.87 (1.86; 1.87; 1.90) | 0% | 0.0% | 3 (0) | `20261029T041616Z-1c4eb66-1-22-51f871`, `20261029T041701Z-1c4eb66-2-23-df6253`, `20261029T041750Z-1c4eb66-3-24-04579a` |
| 16 | all | 54 (52; 55) (timeout-bound) | 11.6 (11.3; 12.0) | 33.5 (33.5; 33.6) | 1.57 (1.56; 1.58) | 13% | 0.0% | 2 (1) | `20261029T041923Z-1c4eb66-2-26-3a458d`, `20261029T042016Z-1c4eb66-3-27-d0548f` |
| 64 | 1 | 74 (74; 41; 93) (timeout-bound) | 6.7 (6.7; 5.7; 7.5) | 3.6 (3.6; 3.9; 3.5) | 2.31 (2.19; 2.31; 2.39) | 15% | 0.0% | 3 (0) | `20261029T042100Z-1c4eb66-1-28-0b5463`, `20261029T042149Z-1c4eb66-2-29-764015`, `20261029T042235Z-1c4eb66-3-30-861278` |
| 64 | 4 | 50 (36; 50; 50) | 5.4 (5.2; 5.4; 5.5) | 7.0 (7.0; 7.0; 7.0) | 1.94 (1.86; 1.94; 2.03) | 6% | 0.0% | 3 (0) | `20261029T042324Z-1c4eb66-1-31-447e09`, `20261029T042412Z-1c4eb66-2-32-b2f6f6`, `20261029T042500Z-1c4eb66-3-33-1ccd89` |
| 64 | all | 50 (45; 50; 50) | 5.2 (5.2; 5.2; 5.7) | 8.8 (8.8; 8.8; 8.8) | 1.80 (1.80; 1.77; 1.86) | 2% | 0.0% | 3 (0) | `20261029T042546Z-1c4eb66-1-34-102dde`, `20261029T042635Z-1c4eb66-2-35-650f29`, `20261029T042721Z-1c4eb66-3-36-ab92af` |
| 256 | 1 | 45 (28; 45; 50) | 3.7 (3.7; 4.0; 3.5) | 1.4 (1.5; 1.4; 1.4) | 2.92 (2.88; 2.92; 3.04) | 1% | 0.0% | 3 (0) | `20261029T042812Z-1c4eb66-1-37-d814a7`, `20261029T042903Z-1c4eb66-2-38-719ed5`, `20261029T042950Z-1c4eb66-3-39-2767e7` |
| 256 | 4 | 50 (50; 45; 50) | 3.8 (3.1; 3.8; 4.4) | 2.4 (2.4; 2.4; 2.4) | 2.28 (2.28; 2.22; 2.50) | 2% | 0.0% | 3 (0) | `20261029T043040Z-1c4eb66-1-40-382f4d`, `20261029T043132Z-1c4eb66-2-41-0cdf77`, `20261029T043221Z-1c4eb66-3-42-dd2d29` |
| 256 | all | 50 (44; 50; 50) | 3.9 (3.9; 3.9; 3.3) | 2.5 (2.5; 2.5; 2.5) | 2.22 (2.29; 2.18; 2.22) | 3% | 0.0% | 3 (0) | `20261029T043306Z-1c4eb66-1-43-384513`, `20261029T043401Z-1c4eb66-2-44-0958b4`, `20261029T043451Z-1c4eb66-3-45-f458b3` |
<!-- table:segment-length-live:end -->

**Analysis.** Lookup time falls steeply from segment length 1 to 16 and then
stays flat: there is no U at this load. Fan-out costs at least what was
predicted: at segment length 1 most requests end at a lookup timeout, so the
times shown understate what a full walk costs, and sending every lookup at
once loses most requests outright (the index host ran at up to 88% of its
CPUs, by vmstat, while the simulator's host stayed under 11%). Lookups do
concentrate on fewer replicas as segments grow; whether that queues cannot be
told at p99, which the timeout caps from segment length 64 up, and some
requests do hit the timeout there (see the hot-segment table at length 256).
What the runs show is that the middle lengths are not faster than the
longest ones. The prediction is **refuted at this load**, with the tail at
long segments left unmeasured.

**Limitations.** One trace and one request rate: the hot-shard side needs
more load than was offered, and was not tested. From segment length 64 up,
p99 sits at the 50 ms timeout in most runs, so the longest lengths cannot be
told apart at p99. At segment length 1, most requests end at a timeout and
several points rest on one or two runs. One hardware type.

## Hot segments

**Purpose and trade-off.** Two ways to relieve lookups that pile onto
popular segments: extra replicas for hot shards (more copies to read, but
every copy receives all of its shard's writes), and a router cache of segment
answers (no lookup at all for a repeated segment, but answers up to one
time-to-live stale). The prediction, written before any run: at the segment
length chosen by a rule fixed before the segment-length runs, (a) four
replicas for hot shards asked by two random choices and (b) a 1 s cache each
cut lookup p99 by at least 30%, and (c) the 1 s cache costs under 2% of the
reuse ratio.

**Choice of segment length.** The rule (the largest median p99 among
segment lengths whose median replica imbalance exceeds 1.5, at 4 lookups in
flight, excluding overloaded lengths) chose segment length **1**, because
every length's imbalance exceeded 1.5: the rule did not separate the
fan-out regime from the hot-shard one, and picked the former. The mitigations
were therefore also run at **256**, the most unevenly loaded length; that
choice was made after seeing the segment-length results, and those runs are
exploratory. The prediction is judged at length 1. Hot shards (over 1.5 times
the mean shard's lookups): shard 3 at length 1, shards 1, 3 and 6 at 256.

**Runs.** `bench/configs/hot-segments/`, six setups per segment length × 3
seeds, 36 runs at build `69cf467`. Figure:
`results/hot-segments/figures/hot-segments_by_setup.png`.

<!-- table:hot-segments:begin -->
| Segment length | Setup | Lookup p99 (ms) | Change in median p99 | Lookup p50 (ms) | Requests cut short by a timeout | Replica imbalance | Segments from cache | Mutations applied by all replicas (per s) | Reuse ratio (live) | Reusable blocks not claimed | Runs used (set aside) | Source |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | no mitigation | 1,871 (1,714; 1,871; 2,186) (timeout-bound) | — | 247.0 (224.1; 290.1; 247.0) | 83% | 1.87 (1.79; 1.87; 1.89) | 0% | 635,728 (637,492; 635,728; 627,908) | 0.356 (0.356; 0.356; 0.358) | 87% | 3 (0) | `20261029T044820Z-69cf467-1-1-0d1f00`, `20261029T044908Z-69cf467-2-2-ad6992`, `20261029T044952Z-69cf467-3-3-aec8ea` |
| 1 | 4 replicas for hot shards, fastest | 1,963 (2,012; 1,913) (timeout-bound) | +5% | 256.0 (235.0; 277.0) | 82% | 2.01 (2.27; 1.74) | 0% | 696,602 (703,564; 689,639) | 0.359 (0.359; 0.359) | 86% | 2 (1) | `20261029T045744Z-69cf467-1-1-6ffb8a`, `20261029T045920Z-69cf467-3-3-048ff9` |
| 1 | 4 replicas for hot shards, two choices | 1,489 (1,657; 1,321) (timeout-bound) | -20% | 261.7 (272.0; 251.3) | 84% | 1.45 (1.46; 1.44) | 0% | 661,135 (643,046; 679,224) | 0.358 (0.360; 0.356) | 87% | 2 (1) | `20261029T050005Z-69cf467-1-1-ab594f`, `20261029T050054Z-69cf467-2-2-b290b5` |
| 1 | cache 100 ms | 1,102 (1,080; 1,124) (timeout-bound) | -41% | 175.0 (176.4; 173.6) | 80% | 1.76 (1.81; 1.70) | 35% | 634,522 (648,823; 620,221) | 0.356 (0.358; 0.355) | 86% | 2 (1) | `20261029T045259Z-69cf467-1-1-117109`, `20261029T045347Z-69cf467-2-2-700bf1` |
| 1 | cache 1 s | 626 (626; 440; 640) (timeout-bound) | -67% | 50.7 (50.9; 50.6; 50.7) | 76% | 1.90 (1.96; 1.90; 1.85) | 78% | 637,420 (637,420; 730,766; 632,961) | 0.352 (0.350; 0.353; 0.352) | 80% | 3 (0) | `20261029T045518Z-69cf467-1-1-56a8ee`, `20261029T045602Z-69cf467-2-2-9b83cf`, `20261029T045656Z-69cf467-3-3-e0daca` |
| 1 | 4 replicas (two choices) and cache 1 s | 567 (595; 539) (timeout-bound) | -70% | 50.6 (50.7; 50.6) | 73% | 1.65 (1.67; 1.63) | 80% | 725,649 (751,154; 700,144) | 0.353 (0.352; 0.353) | 77% | 2 (1) | `20261029T045038Z-69cf467-1-1-e8ed5d`, `20261029T045123Z-69cf467-2-2-c748c4` |
| 256 | no mitigation | 50 (50; 50; 50) | — | 4.2 (5.2; 4.2; 3.8) | 9% | 2.49 (2.49; 2.44; 2.52) | 0% | 701,032 (743,889; 692,571; 701,032) | 0.367 (0.372; 0.367; 0.366) | 25% | 3 (0) | `20261029T050228Z-69cf467-1-1-c963b0`, `20261029T050318Z-69cf467-2-2-4f0c7d`, `20261029T050400Z-69cf467-3-3-c1141f` |
| 256 | 4 replicas for hot shards, fastest | 27 (50; 27; 20) | -46% | 3.4 (3.3; 3.4; 3.4) | 0% | 1.96 (1.96; 2.35; 1.87) | 0% | 1,067,009 (1,035,012; 1,067,009; 1,187,991) | 0.378 (0.372; 0.380; 0.378) | 15% | 3 (0) | `20261029T051140Z-69cf467-1-1-e16860`, `20261029T051230Z-69cf467-2-2-fb8391`, `20261029T051317Z-69cf467-3-3-e6904d` |
| 256 | 4 replicas for hot shards, two choices | 50 (7; 50; 50) | -1% | 2.0 (2.0; 1.7; 2.1) | 1% | 1.48 (1.51; 1.48; 1.47) | 0% | 1,056,630 (1,010,802; 1,056,630; 1,107,821) | 0.373 (0.375; 0.373; 0.369) | 17% | 3 (0) | `20261029T051407Z-69cf467-1-1-ee9c8d`, `20261029T051451Z-69cf467-2-2-335976`, `20261029T051542Z-69cf467-3-3-baf132` |
| 256 | cache 100 ms | 25 (13; 25; 46) | -51% | 2.6 (2.3; 2.6; 2.6) | 0% | 2.62 (2.62; 2.61; 2.65) | 15% | 718,548 (689,115; 720,667; 718,548) | 0.377 (0.378; 0.377; 0.373) | 15% | 3 (0) | `20261029T050704Z-69cf467-1-1-2f8c3d`, `20261029T050750Z-69cf467-2-2-77e928`, `20261029T050834Z-69cf467-3-3-89c295` |
| 256 | cache 1 s | 31 (24; 50; 31) | -39% | 2.8 (2.8; 2.8; 2.8) | 0% | 2.74 (2.74; 3.01; 2.58) | 23% | 704,461 (755,486; 687,924; 704,461) | 0.375 (0.375; 0.373; 0.375) | 15% | 3 (0) | `20261029T050916Z-69cf467-1-1-2ad5e8`, `20261029T051006Z-69cf467-2-2-68f301`, `20261029T051051Z-69cf467-3-3-ed4995` |
| 256 | 4 replicas (two choices) and cache 1 s | 14 (7; 14; 37) | -72% | 1.4 (1.4; 1.6; 1.4) | 0% | 1.74 (1.71; 1.74; 1.76) | 23% | 1,105,013 (1,105,013; 1,118,107; 1,093,982) | 0.373 (0.373; 0.374; 0.371) | 15% | 3 (0) | `20261029T050444Z-69cf467-1-1-94b806`, `20261029T050526Z-69cf467-2-2-51377e`, `20261029T050618Z-69cf467-3-3-a90aa7` |
<!-- table:hot-segments:end -->

**What the cache costs** in routing quality, in simulation (which reproduces
routing exactly from the seed; `bench/configs/hot-segments-cache-cost/`):

<!-- table:hot-segments-cache-cost:begin -->
| Workload | Segment length | Cache | Reuse ratio | Change in median | Change per seed | Source |
|---|---|---|---|---|---|---|
| mooncake | 1 | none | 0.3556 (0.3556; 0.3588; 0.3539) | — | — | `20261029T051624Z-69cf467-1-1-1da7c2`, `20261029T051624Z-69cf467-2-2-33811b`, `20261029T051624Z-69cf467-3-3-5b73a4` |
| mooncake | 1 | 100 ms | 0.3557 (0.3576; 0.3557; 0.3541) | +0.04% | +0.57%; -0.85%; +0.05% | `20261029T051624Z-69cf467-1-1-4d1644`, `20261029T051624Z-69cf467-2-2-4f56ec`, `20261029T051624Z-69cf467-3-3-ebca43` |
| mooncake | 1 | 1000 ms | 0.3546 (0.3546; 0.3531; 0.3565) | -0.28% | -0.28%; -1.57%; +0.73% | `20261029T051624Z-69cf467-1-1-b46e82`, `20261029T051624Z-69cf467-2-2-f64be5`, `20261029T051624Z-69cf467-3-3-61fca8` |
| mooncake | 256 | none | 0.3585 (0.3568; 0.3593; 0.3585) | — | — | `20261029T051624Z-69cf467-1-4-b04d14`, `20261029T051624Z-69cf467-2-5-695a24`, `20261029T051624Z-69cf467-3-6-2c61b7` |
| mooncake | 256 | 100 ms | 0.3590 (0.3619; 0.3552; 0.3590) | +0.12% | +1.43%; -1.15%; +0.12% | `20261029T051624Z-69cf467-1-4-cad1aa`, `20261029T051624Z-69cf467-2-5-c9160b`, `20261029T051624Z-69cf467-3-6-4b7b49` |
| mooncake | 256 | 1000 ms | 0.3556 (0.3538; 0.3556; 0.3570) | -0.83% | -0.83%; -1.05%; -0.43% | `20261029T051624Z-69cf467-1-4-3d1f31`, `20261029T051624Z-69cf467-2-5-587c57`, `20261029T051624Z-69cf467-3-6-fbbc7c` |
| synthetic | 1 | none | 0.6176 (0.6176; 0.6089; 0.6185) | — | — | `20261029T052248Z-69cf467-1-1-ef296a`, `20261029T052250Z-69cf467-2-2-21a376`, `20261029T052252Z-69cf467-3-3-07b843` |
| synthetic | 1 | 100 ms | 0.6135 (0.6186; 0.6124; 0.6135) | -0.65% | +0.17%; +0.57%; -0.80% | `20261029T052315Z-69cf467-1-1-d3d8c6`, `20261029T052315Z-69cf467-2-2-e5cbd8`, `20261029T052316Z-69cf467-3-3-a64e8b` |
| synthetic | 1 | 1000 ms | 0.6230 (0.6230; 0.6132; 0.6238) | +0.88% | +0.88%; +0.70%; +0.86% | `20261029T052325Z-69cf467-1-1-e12ff8`, `20261029T052325Z-69cf467-2-2-254860`, `20261029T052328Z-69cf467-3-3-1b119a` |
| synthetic | 256 | none | 0.6128 (0.6121; 0.6202; 0.6128) | — | — | `20261029T052254Z-69cf467-1-4-0c1727`, `20261029T052255Z-69cf467-2-5-9db629`, `20261029T052255Z-69cf467-3-6-436b87` |
| synthetic | 256 | 100 ms | 0.6128 (0.6121; 0.6202; 0.6128) | +0.00% | +0.00%; +0.00%; +0.00% | `20261029T052318Z-69cf467-1-4-0ab67d`, `20261029T052320Z-69cf467-2-5-9ff56f`, `20261029T052322Z-69cf467-3-6-7a9f84` |
| synthetic | 256 | 1000 ms | 0.6128 (0.6121; 0.6202; 0.6128) | +0.00% | +0.00%; +0.00%; +0.00% | `20261029T052339Z-69cf467-1-4-28ecd2`, `20261029T052341Z-69cf467-2-5-9221dc`, `20261029T052343Z-69cf467-3-6-6452dc` |
<!-- table:hot-segments-cache-cost:end -->

**Analysis.** Judged as written: (a) extra replicas with two choices did not
cut p99 by 30% at segment length 1, so **not supported**; (b) the 1 s cache
did, so **supported as measured**; (c) the cache changed the reuse ratio by
under 1% on both workloads, **supported**.

All of segment length 1 is timeout-bound, in every setup, so (b) needs care.
The cache does not gain by giving up more: with it, fewer requests are cut
short by a timeout, and walks go deeper (the router claims more cached blocks
per request), while reuse stays within about 1%, measured live in the same
runs as the lookup times as well as in simulation. At length 1, though, the
timeouts leave most reusable blocks unclaimed in every setup, so routing
quality there is poor whatever the mitigation. Counting only the requests
that no timeout cut short, which is a check made after the fact on groups of
requests that differ between setups, the cache still lowers p99 by a large
factor. What the timeout hides is the size of the gain, which needs runs with
a timeout well above the tail.

Extra replicas help little at length 1 because there the tail comes from the
number of lookups per request rather than from one busy shard: two choices
spread lookups more evenly, but more copies of a shard do not shorten a chain
of about 35 lookups, while a cache removes most of them. Asking the
fastest-looking replica did not help at all. The extra replicas also have a
write cost the latency does not show: each receives all of its shard's
mutations, so the whole index applies more mutations per second (last numeric
column).

At length 256 (exploratory), p99 without mitigation equals the timeout in
every run and the runs disagree widely, so those results show direction only.

**Limitations.** Three seeds, two after exclusions at several length-1
setups; the timeout confounds every lookup time at length 1; lookup times
cover routed requests only, with timeouts counted at the time the walk ended
rather than as failures; the workers are simulated, so the cache's effect on
real engines' batching is not measured; one trace, one load, one hardware
type.

## Length 256 rerun: before and after the per-key change

**What was run.** The hot-segments point at segment length 256 with no
mitigation, rerun with two builds of the index: `52f875b`, before the
per-key change, and `3e9afb3`, after it (each key's entries kept sorted by
worker and merged along the chain, and each entry's epoch read by worker
slot; the shared-key benchmarks in the README measure the change alone). The
two builds ran interleaved in one launch, seed by seed (`52f875b` seed 1,
`3e9afb3` seed 1, `52f875b` seed 2, and so on), on the same two hosts, of
the same instance type as the runs above. The only non-test code that
differs between the two builds is the per-key change, in
`internal/index/replica.go`. Config:
`bench/configs/hot-segments-rerun/g256-baseline.yaml`, the length-256
baseline above under its own experiment name, so these runs stay out of the
tables above.

<!-- table:hot-segments-rerun:begin -->
| Build | Lookup p50 (ms) | Lookup p99 (ms) | Requests cut short by a timeout | Reuse ratio (live) | Runs used (set aside) | Source |
|---|---|---|---|---|---|---|
| `52f875b` (before the per-key change) | 3.92 [3.82–4.06] | 50.1 [26.3–50.2] | 2.3% [0.0%–4.1%] | 0.373 [0.371–0.375] | 3 (0) | `20261111T051529Z-52f875b-1-1-d82d71`, `20261111T051705Z-52f875b-2-2-fc0369`, `20261111T051850Z-52f875b-3-3-c39229` |
| `3e9afb3` (after it: entries sorted, epoch by slot) | 1.29 [1.18–1.34] | 8.5 [8.2–49.8] | 0.0% [0.0%–0.9%] | 0.374 [0.372–0.378] | 3 (0) | `20261111T051616Z-3e9afb3-1-1-d82d71`, `20261111T051758Z-3e9afb3-2-2-fc0369`, `20261111T051939Z-3e9afb3-3-3-c39229` |
<!-- table:hot-segments-rerun:end -->

Each cell is the median over the runs used, then the range [min–max]. The
lookup timeout in these runs is 50 ms, so a p99 at about 50 ms is the
timeout, not a measured tail. **Limitations.** Three seeds per build, one
launch, one load, one hardware type; the workers are simulated.

## Batched lookups: one call per shard

**What was run.** The hot-segments point with no mitigation (256 workers, 8
shards of 2 replicas, 2 routers, 4 lookups in flight, the same trace and
load) at segment lengths 1, 16 and 256, with the router's lookups sent
either one call per segment, as in every run above, or one call per owning
shard (`router.lookup.batch_by_shard`). A batched router sends every
segment its cache cannot answer at once, grouped by shard; it folds the
answers in segment order, so a request gets the same match it would get one
segment at a time, but it can no longer stop asking at the first segment no
worker holds. Five seeds per point. The two settings alternate within each
seed, all in one launch on two new hosts of the same type and layout as the
runs above. The lookup timeout is 250 ms, five times the 50 ms above, so
that it sits above most of the tail. It was expected that the slowest
unbatched request (about 11 rounds of 4 calls at length 1) would finish
well inside the load generator's 10 s limit on a route call; it did not
(below). Configs: `bench/configs/batched-lookups/g{1,16,256}.yaml`, under
their own experiment name, so these runs stay out of the tables above,
whose timeout differs.

<!-- table:batched-lookups:begin -->
| Segment length | Lookups sent | Calls per request | Segments per request | Lookup p50 (ms) | Lookup p99 (ms) | Requests cut short by a timeout | Route calls retried | Requests lost | Reuse ratio (live) | Replica calls per s | Replica segments per s | Runs used (set aside) | Source |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | one call per segment | 40.9 [37.4–43.9] | 44.4 [33.1–47.7] | 1,210.22 [1,082.66–1,277.07] | 8,810.4 [5,577.5–9,403.2] (timeout-bound; a lower bound) | 81.1% [78.0%–84.7%] | 2.9% [0.0%–11.1%] | 0.0% [0.0%–1.2%] | 0.355 [0.350–0.357] | 85,677 [83,056–89,564] | 85,677 [83,056–89,564] | 5 (0) | `20261210T000925Z-af9cf06-1-1-837f29`, `20261210T001405Z-af9cf06-2-3-6df3d8`, `20261210T001900Z-af9cf06-3-5-f476dc`, `20261210T002343Z-af9cf06-4-7-ccda42`, `20261210T002832Z-af9cf06-5-9-1cf3b4` |
| 1 | one call per shard | 8.0 [8.0–8.1] | 526.7 [526.4–528.3] | 250.82 [250.72–251.23] | 287.3 [278.6–289.1] (timeout-bound) | 95.8% [94.3%–97.1%] | 0.0% [0.0%–0.0%] | 0.0% [0.0%–0.0%] | 0.352 [0.350–0.355] | 16,247 [15,898–16,317] | 1,054,624 [1,034,016–1,070,680] | 5 (0) | `20261210T001142Z-af9cf06-1-2-aa3faa`, `20261210T001638Z-af9cf06-2-4-2fa1cb`, `20261210T002125Z-af9cf06-3-6-e84f4b`, `20261210T002601Z-af9cf06-4-8-b2d397`, `20261210T003108Z-af9cf06-5-10-2f6f1e` |
| 16 | one call per segment | 19.8 [19.6–20.0] | 16.3 [16.3–16.3] | 5.13 [4.93–5.61] | 267.4 [177.3–402.1] | 0.0% [0.0%–0.0%] | 0.0% [0.0%–0.0%] | 0.0% [0.0%–0.0%] | 0.372 [0.371–0.375] | 41,293 [41,081–42,973] | 41,293 [41,081–42,973] | 4 (1) | `20261210T001317Z-af9cf06-2-3-aaf05d`, `20261210T001812Z-af9cf06-3-5-a97616`, `20261210T002257Z-af9cf06-4-7-d2f6e7`, `20261210T002741Z-af9cf06-5-9-b6f4a6` |
| 16 | one call per shard | 9.3 [9.1–9.4] | 33.5 [33.5–33.6] | 3.74 [3.44–4.33] | 133.7 [14.9–250.4] | 2.5% [0.0%–5.5%] | 0.0% [0.0%–0.0%] | 0.0% [0.0%–0.0%] | 0.369 [0.367–0.372] | 18,405 [17,518–18,915] | 81,796 [80,899–84,081] | 4 (1) | `20261210T001554Z-af9cf06-2-4-6082f2`, `20261210T002037Z-af9cf06-3-6-c2eb45`, `20261210T002516Z-af9cf06-4-8-259f6e`, `20261210T003027Z-af9cf06-5-10-68c03f` |
| 256 | one call per segment | 2.6 [2.6–2.7] | 2.3 [2.3–2.3] | 1.16 [1.05–1.25] | 11.0 [7.1–33.7] | 0.0% [0.0%–0.0%] | 0.0% [0.0%–0.0%] | 0.0% [0.0%–0.0%] | 0.374 [0.372–0.377] | 5,572 [5,379–5,740] | 5,572 [5,379–5,740] | 5 (0) | `20261210T001013Z-af9cf06-1-1-dea1a0`, `20261210T001507Z-af9cf06-2-3-fd4f24`, `20261210T001947Z-af9cf06-3-5-c1d26a`, `20261210T002429Z-af9cf06-4-7-6351d4`, `20261210T002935Z-af9cf06-5-9-5a89bd` |
| 256 | one call per shard | 2.4 [2.4–2.5] | 2.5 [2.5–2.5] | 1.21 [1.03–1.40] | 6.9 [6.0–15.6] | 0.0% [0.0%–0.0%] | 0.0% [0.0%–0.0%] | 0.0% [0.0%–0.0%] | 0.373 [0.370–0.376] | 5,024 [4,833–5,152] | 5,998 [5,743–6,191] | 4 (1) | `20261210T001233Z-af9cf06-1-2-09a0a6`, `20261210T002207Z-af9cf06-3-6-fdb720`, `20261210T002647Z-af9cf06-4-8-76b052`, `20261210T003157Z-af9cf06-5-10-712ba9` |
<!-- table:batched-lookups:end -->

Each cell is the median over the runs used, then the range [min–max].
Three runs were set aside because the simulator issued under 95% of the
requests due: the launch's first two (length 16, one of each setting) and
one at length 256 with batching. A point is *timeout-bound* where over 10%
of its requests were cut short by a timeout. A request's lookup time spans
several rounds of calls, so its p99 can pass the timeout without any call
reaching it, as at length 16 without batching. The load generator retries a
route call that fails or passes 10 s, and a retried call's slow attempt
leaves no lookup time, so a p99 is marked *a lower bound* where over 1% of
route calls were retried.

**At segment length 16, batching helped.** A request's calls to the index
fell from about 20 to about 9, and the replicas answered fewer than half as
many calls per second. The median lookup time fell by about a quarter and
the p99 by about half. The cost: 2.5% of requests were cut short by a
timeout (none without batching), and reuse was within 0.003. A batched
request asks about twice as many segments, because it no longer stops at
the first segment no worker holds.

**At segment length 1, batching made lookups worse.** A request there has
hundreds of one-block segments. Asking about all of them at once, rather
than stopping after about 44, multiplied the segments the replicas looked up
per second about twelvefold. Nearly every request (96%, against 81% without
batching) had some segment unanswered within the 250 ms timeout, so the
median lookup time is the timeout itself. That the replicas queued
under the extra work is the likely cause, but their CPU use was not
recorded, so it is not shown. Without batching the point is no better
measured: the walks ran so long that some route calls failed or passed the
10 s limit and were retried, and one seed lost 1.2% of its requests, so its
p99 is a lower bound. Reuse was within 0.003 between the two settings.

**At segment length 256, batching changed little.** A request has two or
three segments; calls per request and the median lookup time moved by under
10%. The p99 was lower with batching, but the two settings' ranges overlap
widely.

**Limitations.** One trace, one load, one hardware type, one launch;
simulated workers; four or five seeds per point after exclusions; replica
CPU not recorded. The lookup timeout differs from the tables above, so
their lookup times cannot be compared with these.

## What these results suggest

The cost that dominates is the number of lookups a request makes. Grouping
a request's segments by shard into one call each, measured above, removes
calls but adds work: it pays at segment length 16, and at length 1, where a
request has hundreds of segments, asking about all of them swamps the
replicas. Storing at a chain's first segment how deep each worker's copy
goes, so that one lookup finds the match length, would keep the early stop
as well as cut calls; it is not built. Before more hot-shard mitigations
are judged, those runs need a timeout above the tail, five or more seeds,
and a sweep over load, so that the hot-shard regime is actually reached.
