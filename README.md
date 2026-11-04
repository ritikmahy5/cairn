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

## Results so far

[docs/results.md](docs/results.md) explains what each experiment measured
and what it does and does not show; the live segment-length and hot-segment
runs (real replicas and routers on two hosts) are reported in
[docs/segment-length-and-hot-segments.md](docs/segment-length-and-hot-segments.md). The table below is written by
`analysis/render_results.py` from the run directories under `results/`; no
number in it is typed by hand. Each value
is the median over the seeds of the runs listed beside it, and only runs
that pass `cairn-sim check`, come from a clean source tree and passed every
invariant are used. Simulation results use virtual time, with either a
placeholder service-time model or one fitted to a real vLLM engine, as the
Mode column says, so they compare designs with each other, not with real
hardware.
Runs whose index never converged are results too, but they fail an
invariant and so are never cited here: with anti-entropy off, cutting
every agent off from the index for 5 s or more (longer than the agents'
replay buffers last) left the index permanently missing entries.

The index-scaling rows come from three setups. Rows whose mode says "every
process on one 128-core machine" are a sweep with everything on one
machine over loopback, made with an earlier build, before a fix to how
replicas schedule their timer work; they have not been rerun since. Rows
whose mode says "index on one machine, load from N processes" were made
with the current build and compare, at the same loads and with the load
generated the same way, a full copy of the index kept in each of two
routers against 16 shards: etcd and every index process (the 16 shard
replicas, or the two routers holding full copies) share one machine, and
the simulated workers' agents run in N load generator processes on other
machines. At 4,096 workers x 2,500 mutations/s each, the two full copies
keep up with every way of generating the load shown. The 16 shards fall
behind when the load comes from three machines, keep up when it is spread
over four, and fall behind again in two of three runs when it is spread
over five, runs in which the load generator took every one of its
once-a-second samples (the table shows how many each took; missing samples
are a sign its processes were strained). At that load, 16 shards on one
machine are at their limit and whether they keep up depends on how the
load arrives.

Rows whose mode says "index spread over N machines" test what sharding is
for, spreading the index over machines. The index processes on each index
machine are held to a few CPUs, so that one machine runs out at a load the
load machines can offer, and the same index runs on one such machine or on
two: the 16 shards are dealt out half to each machine, and each of the two
full copies gets a machine of its own. At the highest load, a second
machine about doubled what both designs applied: the 16 shards then kept
up (so they may take more), and the full copies fell only slightly behind.
Held to the same CPUs on one machine, each full copy applied about as much
as all 16 shards together, so at these loads sharding has not shown an
ingest advantage that one full copy per machine does not also get; that
would take a load beyond what one copy on one machine can apply. Three
planned runs, all of 16 shards at 4,096 x 1,000, never ran because some of
their load processes did not start in time, so those rows rest on fewer
runs.

<!-- results:begin -->
| Experiment | Setting | Metric | Value | Mode | Source |
|---|---|---|---|---|---|
| staleness | no injected ingest lag | reuse ratio | 0.623 (median of 3) | simulation, synthetic cost model | `20261023T221007Z-cd1c555-1-1-8333a7`, `20261023T221007Z-cd1c555-3-3-4d4889`, `20261023T221008Z-cd1c555-2-2-1fdd71` |
| staleness | 1 s ingest lag | reuse ratio | 0.610 (median of 3) | simulation, synthetic cost model | `20261023T221233Z-cd1c555-1-10-5f2423`, `20261023T221233Z-cd1c555-3-12-76658f`, `20261023T221234Z-cd1c555-2-11-1739e0` |
| staleness | 30 s ingest lag | reuse ratio | 0.537 (median of 3) | simulation, synthetic cost model | `20261023T221347Z-cd1c555-1-16-115dc8`, `20261023T221500Z-cd1c555-2-17-bfba14`, `20261023T221501Z-cd1c555-3-18-166985` |
| staleness | 30 s ingest lag | false-positive reuse | 0.0025 (median of 3) | simulation, synthetic cost model | `20261023T221347Z-cd1c555-1-16-115dc8`, `20261023T221500Z-cd1c555-2-17-bfba14`, `20261023T221501Z-cd1c555-3-18-166985` |
| staleness | 30 s ingest lag | index false negatives | 0.213 (median of 3) | simulation, synthetic cost model | `20261023T221347Z-cd1c555-1-16-115dc8`, `20261023T221500Z-cd1c555-2-17-bfba14`, `20261023T221501Z-cd1c555-3-18-166985` |
| fault-recovery | no fault, cairn | reuse ratio | 0.605 (median of 5) | simulation, synthetic cost model | `20261023T222656Z-cd1c555-1-6-10bf3d`, `20261023T222656Z-cd1c555-2-7-98c01a`, `20261023T222657Z-cd1c555-3-8-ad9c82`, `20261023T222810Z-cd1c555-4-9-d1a807`, `20261023T222811Z-cd1c555-5-10-3e3073` |
| fault-recovery | no fault, least-loaded | reuse ratio | 0.146 (median of 5) | simulation, synthetic cost model | `20261023T222549Z-cd1c555-1-1-f94a36`, `20261023T222549Z-cd1c555-3-3-12c12e`, `20261023T222549Z-cd1c555-4-4-28f1f8`, `20261023T222550Z-cd1c555-2-2-a50c55`, `20261023T222657Z-cd1c555-5-5-508452` |
| fault-recovery | routers cut off from one shard for 30 s | reuse ratio | 0.597 (median of 5) | simulation, synthetic cost model | `20261023T223342Z-cd1c555-1-1-556d93`, `20261023T223343Z-cd1c555-2-2-e3e482`, `20261023T223343Z-cd1c555-3-3-06da37`, `20261023T223343Z-cd1c555-4-4-c059f2`, `20261023T223452Z-cd1c555-5-5-b33cc4` |
| fault-recovery | re-sharding 8 to 10 shards, routers told 15 s late | reuse ratio | 0.598 (median of 5) | simulation, synthetic cost model | `20261023T222921Z-cd1c555-1-1-582e73`, `20261023T223231Z-cd1c555-3-3-2cdfec`, `20261023T223231Z-cd1c555-4-4-dbd501`, `20261023T223231Z-cd1c555-5-5-6e25eb`, `20261023T223232Z-cd1c555-2-2-3c1d1f` |
| staleness | every agent cut off from every replica for 30 s, anti-entropy every 5 s | index false negatives | 0.015 (median of 3) | simulation, synthetic cost model | `20261023T220858Z-cd1c555-1-22-494f9c`, `20261023T220858Z-cd1c555-2-23-f88519`, `20261023T220858Z-cd1c555-3-24-df8dbc` |
| routing-quality-sensitivity | 16 workers, random | reuse ratio | 0.363 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212003Z-c70cf7a-1-1-8c37af`, `20261021T212003Z-c70cf7a-3-3-54b6df`, `20261021T212004Z-c70cf7a-2-2-972606` |
| routing-quality-sensitivity | 16 workers, full replica of the index | reuse ratio | 0.384 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-10-dbd2cf`, `20261021T212006Z-c70cf7a-2-11-275463`, `20261021T212006Z-c70cf7a-3-12-2dfc9c` |
| routing-quality-sensitivity | 16 workers, cairn | reuse ratio | 0.383 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-16-b104c5`, `20261021T212006Z-c70cf7a-2-17-70bde5`, `20261021T212007Z-c70cf7a-3-18-af5a59` |
| routing-quality-sensitivity | 16 workers, oracle | reuse ratio | 0.380 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-2-20-6b096b`, `20261021T212007Z-c70cf7a-1-19-d3182f`, `20261021T212007Z-c70cf7a-3-21-1cb9ca` |
| routing-quality-sensitivity | 64 workers, random | reuse ratio | 0.359 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212325Z-c70cf7a-1-1-41080a`, `20261021T212428Z-c70cf7a-2-2-7e23d9`, `20261021T212428Z-c70cf7a-3-3-28c756` |
| routing-quality-sensitivity | 64 workers, cairn | reuse ratio | 0.385 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212633Z-c70cf7a-1-16-1b37af`, `20261021T212634Z-c70cf7a-2-17-8aced3`, `20261021T212634Z-c70cf7a-3-18-d4ee08` |
| routing-quality-sensitivity | 16 workers, random | simulated time to first token, median | 39 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212003Z-c70cf7a-1-1-8c37af`, `20261021T212003Z-c70cf7a-3-3-54b6df`, `20261021T212004Z-c70cf7a-2-2-972606` |
| routing-quality-sensitivity | 16 workers, cairn | simulated time to first token, median | 122 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-16-b104c5`, `20261021T212006Z-c70cf7a-2-17-70bde5`, `20261021T212007Z-c70cf7a-3-18-af5a59` |
| routing-quality | 256 workers, random | reuse ratio | 0.356 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-3-3-0ad5b7`, `20261021T133052Z-8e80db5-1-1-75dd70`, `20261021T133052Z-8e80db5-2-2-6a74bc` |
| routing-quality | 256 workers, cairn | reuse ratio | 0.352 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-16-b43557`, `20261021T133052Z-8e80db5-2-17-235045`, `20261021T133052Z-8e80db5-3-18-cd0ba0` |
| routing-quality | 256 workers, oracle | reuse ratio | 0.335 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-19-dbfbdb`, `20261021T133052Z-8e80db5-2-20-5c1d76`, `20261021T133052Z-8e80db5-3-21-4d5046` |
| routing-quality | 1,024 workers, random | reuse ratio | 0.334 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-1-4d7003`, `20261021T133052Z-8e80db5-2-2-2f2652`, `20261021T133052Z-8e80db5-3-3-5c9fc4` |
| routing-quality | 1,024 workers, cairn | reuse ratio | 0.316 (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-16-20da5b`, `20261021T133052Z-8e80db5-2-17-ba9b2a`, `20261021T133052Z-8e80db5-3-18-88947c` |
| segment-length | segments of 1 block | index lookups per request | 140.2 (median of 5) | simulation, synthetic cost model | `20261020T092850Z-a5c7843-1-1`, `20261020T092903Z-a5c7843-2-2`, `20261020T092915Z-a5c7843-3-3`, `20261020T092928Z-a5c7843-4-4`, `20261020T092941Z-a5c7843-5-5` |
| segment-length | segments of 16 blocks | index lookups per request | 10.4 (median of 5) | simulation, synthetic cost model | `20261020T093032Z-a5c7843-1-11`, `20261020T093038Z-a5c7843-2-12`, `20261020T093044Z-a5c7843-3-13`, `20261020T093050Z-a5c7843-4-14`, `20261020T093056Z-a5c7843-5-15` |
| segment-length | segments of 256 blocks | index lookups per request | 1.1 (median of 5) | simulation, synthetic cost model | `20261020T093127Z-a5c7843-1-21`, `20261020T093133Z-a5c7843-2-22`, `20261020T093138Z-a5c7843-3-23`, `20261020T093143Z-a5c7843-4-24`, `20261020T093148Z-a5c7843-5-25` |
| index-scaling | 1 shard, 1,024 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 512,261/s of 513,162/s offered, medians of 3 runs (keeps up in 3); applied 511,644-513,023/s | live, every process on one 128-core machine, loopback | `20261026T005816Z-531dc50-1-3-62bf92`, `20261026T015734Z-531dc50-2-5-856a5a`, `20261026T015839Z-531dc50-3-6-8c7cda` |
| index-scaling | 1 shard, 1,024 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 835,554/s of 2,560,388/s offered, medians of 3 runs (falls behind in 3); applied 773,993-839,491/s | live, every process on one 128-core machine, loopback | `20261026T005920Z-531dc50-1-4-0691be`, `20261026T015944Z-531dc50-2-7-d2101f`, `20261026T020248Z-531dc50-3-8-3bab49` |
| index-scaling | 4 shards, 1,024 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 1,930,662/s of 2,560,946/s offered, medians of 3 runs (falls behind in 3); applied 1,927,678-1,935,425/s | live, every process on one 128-core machine, loopback | `20261026T012353Z-531dc50-1-16-dc068f`, `20261026T020552Z-531dc50-2-31-aeb5c9`, `20261026T020722Z-531dc50-3-32-c7ad2a` |
| index-scaling | 8 shards, 1,024 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 2,515,519/s of 2,578,256/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261026T013531Z-531dc50-1-22-d7395f` |
| index-scaling | 4 shards, 1,024 workers x 2,500 mutations/s each, batches of up to 4,096 mutations or 200 ms | mutations applied by the index | 2,563,119/s of 2,561,789/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261026T023015Z-531dc50-1-6-eaf60c` |
| index-scaling | 4 shards, 4,096 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 624,369/s of 2,043,379/s offered, medians of 3 runs (falls behind in 3); applied 598,934-636,565/s | live, every process on one 128-core machine, loopback | `20261026T012528Z-531dc50-1-17-43682c`, `20261026T020851Z-531dc50-2-33-9da5e7`, `20261026T021215Z-531dc50-3-34-c63d5a` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 1,024 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 2,559,777/s of 2,560,049/s offered (keeps up); load samples taken in the window (one is due each second): 60/60 | live, index on one machine, load from 3 processes on 3 other machines, 16 connections per replica each | `20261102T025620Z-577dfab-1-2-9c343e` |
| index-scaling | 16 shards, 1 replica each, 1,024 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by all shards together | 2,560,081/s of 2,559,465/s offered (keeps up); load samples taken in the window (one is due each second): 60/60 | live, index on one machine, load from 3 processes on 3 other machines, 16 connections per replica each | `20261102T025252Z-577dfab-1-2-13638f` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 2,047,052/s of 2,047,400/s offered (keeps up); load samples taken in the window (one is due each second): 60/60 | live, index on one machine, load from 3 processes on 3 other machines, 16 connections per replica each | `20261102T025929Z-577dfab-1-3-899134` |
| index-scaling | 16 shards, 1 replica each, 4,096 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by all shards together | 2,048,731/s of 2,044,711/s offered (keeps up); load samples taken in the window (one is due each second): 60/60 | live, index on one machine, load from 3 processes on 3 other machines, 16 connections per replica each | `20261102T030240Z-577dfab-1-3-874749` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 10,323,824/s of 10,237,990/s offered, medians of 3 runs (keeps up in 3); applied 10,264,001-10,411,988/s; load samples taken in the window (one is due each second): 60/60 | live, index on one machine, load from 3 processes on 3 other machines, 16 connections per replica each | `20261102T030939Z-577dfab-1-4-8d4a88`, `20261102T031248Z-577dfab-2-8-afc002`, `20261102T032303Z-577dfab-3-12-393400` |
| index-scaling | 16 shards, 1 replica each, 4,096 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by all shards together | 9,554,136/s of 10,414,028/s offered, medians of 3 runs (falls behind in 3); applied 9,293,393-9,745,299/s; load samples taken in the window (one is due each second): 54/60, 60/60 | live, index on one machine, load from 3 processes on 3 other machines, 16 connections per replica each | `20261102T030556Z-577dfab-1-4-3848cf`, `20261102T031556Z-577dfab-2-8-37fe7b`, `20261102T031939Z-577dfab-3-12-c3bd38` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 10,399,227/s of 10,238,271/s offered, medians of 3 runs (keeps up in 3); applied 10,241,552-10,401,694/s; load samples taken in the window (one is due each second): 60/60 | live, index on one machine, load from 4 processes on 4 other machines, 24 connections per replica each | `20261102T082941Z-577dfab-1-4-8d4a88`, `20261102T083321Z-577dfab-2-8-afc002`, `20261102T084432Z-577dfab-3-12-393400` |
| index-scaling | 16 shards, 1 replica each, 4,096 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by all shards together | 10,233,886/s of 10,199,476/s offered, medians of 3 runs (keeps up in 3); applied 10,178,303-10,389,411/s; load samples taken in the window (one is due each second): 43/60, 56/60, 60/60 | live, index on one machine, load from 4 processes on 4 other machines, 24 connections per replica each | `20261102T082557Z-577dfab-1-4-3848cf`, `20261102T083658Z-577dfab-2-8-37fe7b`, `20261102T084048Z-577dfab-3-12-c3bd38` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 10,372,645/s of 10,238,959/s offered, medians of 3 runs (keeps up in 3); applied 10,347,229-10,480,881/s; load samples taken in the window (one is due each second): 60/60 | live, index on one machine, load from 5 processes on 5 other machines, 19 connections per replica each | `20261104T144242Z-577dfab-1-4-8d4a88`, `20261104T144740Z-577dfab-2-8-afc002`, `20261104T150529Z-577dfab-3-12-393400` |
| index-scaling | 16 shards, 1 replica each, 4,096 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by all shards together | 10,156,908/s of 10,236,261/s offered, medians of 3 runs (keeps up in 1, falls behind in 2); applied 9,744,316-10,225,237/s; load samples taken in the window (one is due each second): 57/60, 60/60 | live, index on one machine, load from 5 processes on 5 other machines, 19 connections per replica each | `20261104T143604Z-577dfab-1-4-3848cf`, `20261104T145241Z-577dfab-2-8-37fe7b`, `20261104T145807Z-577dfab-3-12-c3bd38` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 10,344,915/s of 10,237,851/s offered, medians of 3 runs (keeps up in 3); applied 10,279,373-10,439,045/s; load samples taken in the window (one is due each second): 60/60 | live, index on one machine, load from 6 processes on 3 other machines, 16 connections per replica each | `20261102T044349Z-577dfab-1-4-8d4a88`, `20261102T044747Z-577dfab-2-8-afc002`, `20261102T050101Z-577dfab-3-12-393400` |
| index-scaling | 16 shards, 1 replica each, 4,096 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by all shards together | 8,622,288/s of 10,238,389/s offered, medians of 3 runs (falls behind in 3); applied 8,496,845-8,663,056/s; load samples taken in the window (one is due each second): 60/60 | live, index on one machine, load from 6 processes on 3 other machines, 16 connections per replica each | `20261102T043843Z-577dfab-1-4-3848cf`, `20261102T045134Z-577dfab-2-8-37fe7b`, `20261102T045621Z-577dfab-3-12-c3bd38` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 2,046,764/s of 2,045,414/s offered, medians of 3 runs (keeps up in 3); applied 2,031,662-2,058,614/s; load samples taken in the window (one is due each second): 60/60 | live, index spread over 1 machine, its processes held to 8 CPUs on each, load from 4 processes on 4 other machines, 24 connections per replica each | `20261104T152902Z-d27f065-1-1-2954b8`, `20261104T164607Z-d27f065-2-4-61f311`, `20261104T180716Z-d27f065-3-7-2f5363` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 2,046,052/s of 2,044,973/s offered, medians of 3 runs (keeps up in 3); applied 2,045,664-2,049,085/s; load samples taken in the window (one is due each second): 60/60 | live, index spread over 2 machines, its processes held to 8 CPUs on each, load from 4 processes on 4 other machines, 24 connections per replica each | `20261104T152330Z-d27f065-1-1-2954b8`, `20261104T170840Z-d27f065-2-4-61f311`, `20261104T180220Z-d27f065-3-7-2f5363` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 1,000 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 3,174,944/s of 4,095,914/s offered, medians of 3 runs (falls behind in 3); applied 2,870,316-3,205,119/s; load samples taken in the window (one is due each second): 60/60 | live, index spread over 1 machine, its processes held to 8 CPUs on each, load from 4 processes on 4 other machines, 24 connections per replica each | `20261104T154928Z-d27f065-1-2-eecda8`, `20261104T173136Z-d27f065-2-5-186a63`, `20261104T183043Z-d27f065-3-8-be10a5` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 1,000 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 4,092,806/s of 4,096,264/s offered, medians of 3 runs (keeps up in 3); applied 4,079,290-4,100,898/s; load samples taken in the window (one is due each second): 60/60 | live, index spread over 2 machines, its processes held to 8 CPUs on each, load from 4 processes on 4 other machines, 24 connections per replica each | `20261104T154436Z-d27f065-1-2-eecda8`, `20261104T172729Z-d27f065-2-5-186a63`, `20261104T185532Z-d27f065-3-8-be10a5` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 1,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 2,910,540/s of 6,142,242/s offered, medians of 3 runs (falls behind in 3); applied 2,877,462-2,983,400/s; load samples taken in the window (one is due each second): 60/60 | live, index spread over 1 machine, its processes held to 8 CPUs on each, load from 4 processes on 4 other machines, 24 connections per replica each | `20261104T161252Z-d27f065-1-3-80c1a3`, `20261104T174702Z-d27f065-2-6-e0636f`, `20261104T191754Z-d27f065-3-9-466542` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 1,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 5,952,507/s of 6,142,125/s offered, medians of 3 runs (falls behind in 3); applied 5,931,246-6,195,986/s; load samples taken in the window (one is due each second): 60/60 | live, index spread over 2 machines, its processes held to 8 CPUs on each, load from 4 processes on 4 other machines, 24 connections per replica each | `20261104T160205Z-d27f065-1-3-80c1a3`, `20261104T174219Z-d27f065-2-6-e0636f`, `20261104T191323Z-d27f065-3-9-466542` |
| index-scaling | 16 shards, 1 replica each, 4,096 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by all shards together | 2,058,425/s of 2,045,147/s offered, medians of 3 runs (keeps up in 3); applied 2,058,324-2,080,570/s; load samples taken in the window (one is due each second): 60/60 | live, index spread over 1 machine, its processes held to 8 CPUs on each, load from 4 processes on 4 other machines, 24 connections per replica each | `20261104T151047Z-d27f065-1-1-972999`, `20261104T165827Z-d27f065-2-4-e20612`, `20261104T181213Z-d27f065-3-7-b875a4` |
| index-scaling | 16 shards, 1 replica each, 4,096 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by all shards together | 2,048,082/s of 2,046,418/s offered, medians of 3 runs (keeps up in 3); applied 2,047,960-2,048,165/s; load samples taken in the window (one is due each second): 60/60 | live, index spread over 2 machines, its processes held to 8 CPUs on each, load from 4 processes on 4 other machines, 24 connections per replica each | `20261104T151732Z-d27f065-1-1-972999`, `20261104T170320Z-d27f065-2-4-e20612`, `20261104T181721Z-d27f065-3-7-b875a4` |
| index-scaling | 16 shards, 1 replica each, 4,096 workers x 1,000 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by all shards together | 2,599,608/s of 4,096,201/s offered, medians of 2 runs (falls behind in 2); applied 2,571,089-2,628,126/s; load samples taken in the window (one is due each second): 60/60 | live, index spread over 1 machine, its processes held to 8 CPUs on each, load from 4 processes on 4 other machines, 24 connections per replica each | `20261104T155520Z-d27f065-1-2-0af599`, `20261104T183906Z-d27f065-3-8-361b97` |
| index-scaling | 16 shards, 1 replica each, 4,096 workers x 1,000 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by all shards together | 4,096,878/s of 4,094,578/s offered (keeps up); load samples taken in the window (one is due each second): 59/60 | live, index spread over 2 machines, its processes held to 8 CPUs on each, load from 4 processes on 4 other machines, 24 connections per replica each | `20261104T184526Z-d27f065-3-8-361b97` |
| index-scaling | 16 shards, 1 replica each, 4,096 workers x 1,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by all shards together | 3,109,215/s of 6,143,106/s offered, medians of 3 runs (falls behind in 3); applied 3,101,522-3,161,839/s; load samples taken in the window (one is due each second): 60/60 | live, index spread over 1 machine, its processes held to 8 CPUs on each, load from 4 processes on 4 other machines, 24 connections per replica each | `20261104T161915Z-d27f065-1-3-c1dbc0`, `20261104T175404Z-d27f065-2-6-afed02`, `20261104T190002Z-d27f065-3-9-c13729` |
| index-scaling | 16 shards, 1 replica each, 4,096 workers x 1,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by all shards together | 6,153,237/s of 6,155,717/s offered, medians of 3 runs (keeps up in 3); applied 6,147,651-6,167,349/s; load samples taken in the window (one is due each second): 46/60, 58/60, 60/60 | live, index spread over 2 machines, its processes held to 8 CPUs on each, load from 4 processes on 4 other machines, 24 connections per replica each | `20261104T163303Z-d27f065-1-3-c1dbc0`, `20261104T173654Z-d27f065-2-6-afed02`, `20261104T190707Z-d27f065-3-9-c13729` |
| fault-recovery | an index replica restarts empty | recovery time (reuse back within 5% of fault-free for 30 s) | no measurable drop (median curve of 5 seeds) | simulation, synthetic cost model | `20261023T222810Z-cd1c555-2-2-4530ce`, `20261023T222811Z-cd1c555-1-1-53c0fe`, `20261023T222920Z-cd1c555-3-3-ff67ce`, `20261023T222921Z-cd1c555-4-4-6d5dd3`, `20261023T222921Z-cd1c555-5-5-77d8b4` |
| fault-recovery | half of the batches to one shard lost for 30 s | recovery time (reuse back within 5% of fault-free for 30 s) | no measurable drop (median curve of 5 seeds) | simulation, synthetic cost model | `20261023T222320Z-cd1c555-1-1-af7f47`, `20261023T222433Z-cd1c555-2-2-26e615`, `20261023T222433Z-cd1c555-3-3-9285dd`, `20261023T222434Z-cd1c555-4-4-9fe37f`, `20261023T222434Z-cd1c555-5-5-bc2a76` |
| fault-recovery | agents cut off from one shard for 30 s | recovery time (reuse back within 5% of fault-free for 30 s) | 0 s after the heal (median curve of 5 seeds) | simulation, synthetic cost model | `20261023T222201Z-cd1c555-1-1-7ec591`, `20261023T222201Z-cd1c555-2-2-ed4cb6`, `20261023T222314Z-cd1c555-4-4-33f3a8`, `20261023T222314Z-cd1c555-5-5-86210d`, `20261023T222315Z-cd1c555-3-3-f02087` |
| fault-recovery | routers cut off from one shard for 30 s | recovery time (reuse back within 5% of fault-free for 30 s) | 3 s after the heal (median curve of 5 seeds) | simulation, synthetic cost model | `20261023T223342Z-cd1c555-1-1-556d93`, `20261023T223343Z-cd1c555-2-2-e3e482`, `20261023T223343Z-cd1c555-3-3-06da37`, `20261023T223343Z-cd1c555-4-4-c059f2`, `20261023T223452Z-cd1c555-5-5-b33cc4` |
| fault-recovery | 32 of 1,024 workers restart empty | recovery time (reuse back within 5% of fault-free for 30 s) | 2 s after the heal (median curve of 5 seeds) | simulation, synthetic cost model | `20261023T223606Z-cd1c555-1-1-55a265`, `20261023T223606Z-cd1c555-2-2-df8476`, `20261023T223713Z-cd1c555-3-3-40103d`, `20261023T223713Z-cd1c555-4-4-e425fc`, `20261023T223713Z-cd1c555-5-5-5fc530` |
| fault-recovery | 32 of 1,024 workers crash for good | recovery time (reuse back within 5% of fault-free for 30 s) | 30 s after the fault (median curve of 5 seeds) | simulation, synthetic cost model | `20261023T223451Z-cd1c555-1-1-0565fe`, `20261023T223451Z-cd1c555-3-3-d8c5a3`, `20261023T223452Z-cd1c555-2-2-36047d`, `20261023T223607Z-cd1c555-4-4-0e62e4`, `20261023T223612Z-cd1c555-5-5-5f4e2b` |
| fault-recovery | re-sharding 8 to 10 shards, routers told 15 s late | recovery time (reuse back within 5% of fault-free for 30 s) | 19 s after the fault (median curve of 5 seeds) | simulation, synthetic cost model | `20261023T222921Z-cd1c555-1-1-582e73`, `20261023T223231Z-cd1c555-3-3-2cdfec`, `20261023T223231Z-cd1c555-4-4-dbd501`, `20261023T223231Z-cd1c555-5-5-6e25eb`, `20261023T223232Z-cd1c555-2-2-3c1d1f` |
| trace | every block ever computed cached on every worker at once | reuse ceiling | 0.570 | computed from the trace | trace `traces/mooncake/mooncake_trace.jsonl` (SHA-256 `b434f1816a70…`) |
| trace | requests starting with one of the 3 most common first blocks | share of requests | 99.9% | computed from the trace | trace `traces/mooncake/mooncake_trace.jsonl` (SHA-256 `b434f1816a70…`) |
<!-- results:end -->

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
