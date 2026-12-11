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

The live segment-length and hot-segment experiments, with real replicas and
routers on two hosts, have their own page:
[segment-length-and-hot-segments.md](segment-length-and-hot-segments.md).

## Every result

Every row the experiments below produce, in one table; the README shows a
few of them. The sections that follow explain each experiment and repeat
its rows.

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
| routing-quality-conversations | 16 workers, random | reuse ratio | 0.094 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-1-021811`, `20261209T155101Z-e20a02f-2-2-935639`, `20261209T155101Z-e20a02f-3-3-1c133b` |
| routing-quality-conversations | 16 workers, cairn | reuse ratio | 0.594 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155131Z-e20a02f-1-16-547014`, `20261209T155131Z-e20a02f-2-17-ebc8a0`, `20261209T155131Z-e20a02f-3-18-14fa51` |
| routing-quality-conversations | 16 workers, oracle | reuse ratio | 0.655 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155137Z-e20a02f-1-19-52bcb4`, `20261209T155138Z-e20a02f-2-20-4c8eb9`, `20261209T155139Z-e20a02f-3-21-9a7c36` |
| routing-quality-conversations | 256 workers, random | reuse ratio | 0.036 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T135903Z-e20a02f-1-1-54e120`, `20261209T135903Z-e20a02f-2-2-a65c91`, `20261209T135903Z-e20a02f-3-3-cc4b28` |
| routing-quality-conversations | 256 workers, full replica of the index | reuse ratio | 0.256 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T140912Z-e20a02f-1-10-514488`, `20261209T140913Z-e20a02f-2-11-14b4a8`, `20261209T140913Z-e20a02f-3-12-3133b2` |
| routing-quality-conversations | 256 workers, cairn | reuse ratio | 0.255 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T145403Z-e20a02f-1-16-dfc1f4`, `20261209T145805Z-e20a02f-2-17-53389a`, `20261209T145913Z-e20a02f-3-18-f0b7fe` |
| routing-quality-conversations | 256 workers, oracle | reuse ratio | 0.463 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T145959Z-e20a02f-1-19-6bfcdf`, `20261209T150036Z-e20a02f-2-20-1f884e`, `20261209T150457Z-e20a02f-3-21-592732` |
| routing-quality-conversations | 16 workers, random | simulated time to first token, median | 209 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-1-021811`, `20261209T155101Z-e20a02f-2-2-935639`, `20261209T155101Z-e20a02f-3-3-1c133b` |
| routing-quality-conversations | 16 workers, cairn | simulated time to first token, median | 40 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155131Z-e20a02f-1-16-547014`, `20261209T155131Z-e20a02f-2-17-ebc8a0`, `20261209T155131Z-e20a02f-3-18-14fa51` |
| routing-quality-conversations | 256 workers, random | simulated time to first token, median | 217 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T135903Z-e20a02f-1-1-54e120`, `20261209T135903Z-e20a02f-2-2-a65c91`, `20261209T135903Z-e20a02f-3-3-cc4b28` |
| routing-quality-conversations | 256 workers, cairn | simulated time to first token, median | 174 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T145403Z-e20a02f-1-16-dfc1f4`, `20261209T145805Z-e20a02f-2-17-53389a`, `20261209T145913Z-e20a02f-3-18-f0b7fe` |
| routing-quality-conversations | 256 workers, cairn | index false negatives | 0.0000 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T145403Z-e20a02f-1-16-dfc1f4`, `20261209T145805Z-e20a02f-2-17-53389a`, `20261209T145913Z-e20a02f-3-18-f0b7fe` |
| routing-quality-conversations | 256 workers, cairn | false-positive reuse | 0.0012 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T145403Z-e20a02f-1-16-dfc1f4`, `20261209T145805Z-e20a02f-2-17-53389a`, `20261209T145913Z-e20a02f-3-18-f0b7fe` |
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
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 125 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 512,494/s of 512,419/s offered (keeps up); load samples taken in the window (one is due each second): 60/60; peak resident memory of the larger copy: 11.8 GiB | live on AWS EC2, index spread over 2 machines, its processes held to 4 CPUs on each, load from 1 process on 1 other machine, 96 connections per replica | `20261210T102612Z-d40cc45-1-1-cc9a3a` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 250 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 1,025,254/s of 1,024,411/s offered (keeps up); load samples taken in the window (one is due each second): 60/60; peak resident memory of the larger copy: 25.9 GiB | live on AWS EC2, index spread over 2 machines, its processes held to 4 CPUs on each, load from 1 process on 1 other machine, 96 connections per replica | `20261210T102859Z-d40cc45-1-6-bf64cc` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 375 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 1,534,748/s of 1,537,329/s offered (keeps up); load samples taken in the window (one is due each second): 60/60; peak resident memory of the larger copy: 34.6 GiB | live on AWS EC2, index spread over 2 machines, its processes held to 4 CPUs on each, load from 1 process on 1 other machine, 96 connections per replica | `20261210T103147Z-d40cc45-1-11-5a2779` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 2,048,831/s of 2,046,684/s offered (keeps up); load samples taken in the window (one is due each second): 60/60; peak resident memory of the larger copy: 45.3 GiB | live on AWS EC2, index spread over 2 machines, its processes held to 4 CPUs on each, load from 1 process on 1 other machine, 96 connections per replica | `20261210T103435Z-d40cc45-1-16-761a37` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 625 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 2,557,878/s of 2,560,358/s offered (keeps up); load samples taken in the window (one is due each second): 60/60; peak resident memory of the larger copy: 45.7 GiB | live on AWS EC2, index spread over 2 machines, its processes held to 4 CPUs on each, load from 1 process on 1 other machine, 96 connections per replica | `20261210T104235Z-d40cc45-1-21-01db38` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 750 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 3,003,599/s of 3,070,956/s offered (falls behind); load samples taken in the window (one is due each second): 60/60; peak resident memory of the larger copy: 46.5 GiB | live on AWS EC2, index spread over 2 machines, its processes held to 4 CPUs on each, load from 1 process on 1 other machine, 96 connections per replica | `20261210T104524Z-d40cc45-1-26-f9dd15` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 875 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 3,041,641/s of 3,586,499/s offered (falls behind); load samples taken in the window (one is due each second): 60/60; peak resident memory of the larger copy: 45.6 GiB | live on AWS EC2, index spread over 2 machines, its processes held to 4 CPUs on each, load from 1 process on 1 other machine, 96 connections per replica | `20261210T104818Z-d40cc45-1-31-c15bf9` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 1,000 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 3,019,586/s of 4,095,767/s offered (falls behind); load samples taken in the window (one is due each second): 60/60; peak resident memory of the larger copy: 47.2 GiB | live on AWS EC2, index spread over 2 machines, its processes held to 4 CPUs on each, load from 1 process on 1 other machine, 96 connections per replica | `20261210T105133Z-d40cc45-1-36-696624` |
| index-scaling | 16 shards, 1 replica each, 4,096 workers x 125 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by all shards together | 512,336/s of 512,058/s offered (keeps up); load samples taken in the window (one is due each second): 60/60; peak resident memory of all shards together: 14.8 GiB | live on AWS EC2, index spread over 1 machine, its processes held to 4 CPUs on each, load from 1 process on 1 other machine, 96 connections per replica | `20261210T101624Z-d40cc45-1-1-19130f` |
| index-scaling | 16 shards, 1 replica each, 4,096 workers x 250 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by all shards together | 830,582/s of 1,026,450/s offered (falls behind); load samples taken in the window (one is due each second): 60/60; peak resident memory of all shards together: 31.8 GiB | live on AWS EC2, index spread over 1 machine, its processes held to 4 CPUs on each, load from 1 process on 1 other machine, 96 connections per replica | `20261210T101906Z-d40cc45-1-6-e08da0` |
| index-scaling | 16 shards, 1 replica each, 4,096 workers x 375 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by all shards together | 929,452/s of 1,536,160/s offered (falls behind); load samples taken in the window (one is due each second): 60/60; peak resident memory of all shards together: 46.7 GiB | live on AWS EC2, index spread over 1 machine, its processes held to 4 CPUs on each, load from 1 process on 1 other machine, 96 connections per replica | `20261210T102202Z-d40cc45-1-11-eaa137` |
| index-scaling | 16 shards, 1 replica each, 4,096 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by all shards together | 2,051,089/s of 2,047,224/s offered (keeps up); load samples taken in the window (one is due each second): 60/60; peak resident memory of all shards together: 34.6 GiB | live on AWS EC2, index spread over 3 machines, its processes held to 4 CPUs on each, load from 1 process on 1 other machine, 96 connections per replica | `20261210T103922Z-d40cc45-1-16-e932f3` |
| fault-recovery | an index replica restarts empty | recovery time (reuse back within 5% of fault-free for 30 s) | no measurable drop (median curve of 5 seeds) | simulation, synthetic cost model | `20261023T222810Z-cd1c555-2-2-4530ce`, `20261023T222811Z-cd1c555-1-1-53c0fe`, `20261023T222920Z-cd1c555-3-3-ff67ce`, `20261023T222921Z-cd1c555-4-4-6d5dd3`, `20261023T222921Z-cd1c555-5-5-77d8b4` |
| fault-recovery | half of the batches to one shard lost for 30 s | recovery time (reuse back within 5% of fault-free for 30 s) | no measurable drop (median curve of 5 seeds) | simulation, synthetic cost model | `20261023T222320Z-cd1c555-1-1-af7f47`, `20261023T222433Z-cd1c555-2-2-26e615`, `20261023T222433Z-cd1c555-3-3-9285dd`, `20261023T222434Z-cd1c555-4-4-9fe37f`, `20261023T222434Z-cd1c555-5-5-bc2a76` |
| fault-recovery | agents cut off from one shard for 30 s | recovery time (reuse back within 5% of fault-free for 30 s) | 0 s after the heal (median curve of 5 seeds) | simulation, synthetic cost model | `20261023T222201Z-cd1c555-1-1-7ec591`, `20261023T222201Z-cd1c555-2-2-ed4cb6`, `20261023T222314Z-cd1c555-4-4-33f3a8`, `20261023T222314Z-cd1c555-5-5-86210d`, `20261023T222315Z-cd1c555-3-3-f02087` |
| fault-recovery | routers cut off from one shard for 30 s | recovery time (reuse back within 5% of fault-free for 30 s) | 3 s after the heal (median curve of 5 seeds) | simulation, synthetic cost model | `20261023T223342Z-cd1c555-1-1-556d93`, `20261023T223343Z-cd1c555-2-2-e3e482`, `20261023T223343Z-cd1c555-3-3-06da37`, `20261023T223343Z-cd1c555-4-4-c059f2`, `20261023T223452Z-cd1c555-5-5-b33cc4` |
| fault-recovery | 32 of 1,024 workers restart empty | recovery time (reuse back within 5% of fault-free for 30 s) | 2 s after the heal (median curve of 5 seeds) | simulation, synthetic cost model | `20261023T223606Z-cd1c555-1-1-55a265`, `20261023T223606Z-cd1c555-2-2-df8476`, `20261023T223713Z-cd1c555-3-3-40103d`, `20261023T223713Z-cd1c555-4-4-e425fc`, `20261023T223713Z-cd1c555-5-5-5fc530` |
| fault-recovery | 32 of 1,024 workers crash for good | recovery time (reuse back within 5% of fault-free for 30 s) | 30 s after the fault (median curve of 5 seeds) | simulation, synthetic cost model | `20261023T223451Z-cd1c555-1-1-0565fe`, `20261023T223451Z-cd1c555-3-3-d8c5a3`, `20261023T223452Z-cd1c555-2-2-36047d`, `20261023T223607Z-cd1c555-4-4-0e62e4`, `20261023T223612Z-cd1c555-5-5-5f4e2b` |
| fault-recovery | re-sharding 8 to 10 shards, routers told 15 s late | recovery time (reuse back within 5% of fault-free for 30 s) | 19 s after the fault (median curve of 5 seeds) | simulation, synthetic cost model | `20261023T222921Z-cd1c555-1-1-582e73`, `20261023T223231Z-cd1c555-3-3-2cdfec`, `20261023T223231Z-cd1c555-4-4-dbd501`, `20261023T223231Z-cd1c555-5-5-6e25eb`, `20261023T223232Z-cd1c555-2-2-3c1d1f` |
| trace | every block ever computed cached on every worker at once | reuse ceiling | 0.570 | computed from the trace | trace `traces/mooncake/mooncake_trace.jsonl` (SHA-256 `b434f1816a70…`) |
| trace | requests starting with one of the 3 most common first blocks | share of requests | 99.9% | computed from the trace | trace `traces/mooncake/mooncake_trace.jsonl` (SHA-256 `b434f1816a70…`) |
| trace | the same requests as the tool-and-agent trace of the Mooncake team's later release | requests whose output length matches, in order | 23,608 of 23,608 | computed from the traces | trace `traces/mooncake/mooncake_trace.jsonl` (SHA-256 `b434f1816a70…`), trace `traces/mooncake/toolagent_trace.jsonl` (SHA-256 `48a2db1a13d3…`) |
| trace | reuse from blocks that at least 1% of requests contain | share of input tokens | 0.350 | computed from the trace | trace `traces/mooncake/mooncake_trace.jsonl` (SHA-256 `b434f1816a70…`) |
| trace | conversation trace of the same release: every block ever computed cached on every worker at once | reuse ceiling | 0.373 | computed from the trace | trace `traces/mooncake/conversation_trace.jsonl` (SHA-256 `b8cbb061a852…`) |
| trace | conversation trace of the same release: reuse from blocks that at least 1% of requests contain | share of input tokens | 0.043 | computed from the trace | trace `traces/mooncake/conversation_trace.jsonl` (SHA-256 `b8cbb061a852…`) |
<!-- results:end -->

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
- **From summaries alone.** `results/reference/` keeps the small files of
  every run these tables cite (manifest, resolved configuration, summary,
  invariants, time series), written by `analysis/export_reference.py`, and
  `analysis/render_results.py --results results/reference --from-summaries`
  rebuilds every table from them. That mode trusts each run's summary as
  written: the raw request records and metrics scrapes that `cairn-sim
  check` recomputes it from are not in the set, so the few values the tables
  take from raw records, and each run's check result, are stored beside the
  summary when the set is exported.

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

**Under each routing score.** A router that ranks workers by reuse alone
leans harder on the index than the default score, which also weighs queued
work, so it might lose more when the index lags. The same injected lag, on
the same generated workload (256 workers of 4,000 blocks, the synthetic cost
model), ran under both scores in one sweep
(`bench/configs/staleness-score/lag.yaml`, three seeds; queue weight 0 is
reuse alone).

<!-- results:staleness-score:begin -->
| Ingest lag | Queue weight | Reuse ratio | Index false negatives | Source |
|---|---|---|---|---|
| none | 1 | 0.622 (0.613; 0.626; 0.622) | 0.000 (0.000; 0.000; 0.000) | `20261211T031449Z-079fa12-1-1-282fcb`, `20261211T031452Z-079fa12-2-2-b14bb4`, `20261211T031455Z-079fa12-3-3-6e0843` |
| none | 0 | 0.618 (0.620; 0.618; 0.612) | 0.000 (0.000; 0.000; 0.000) | `20261211T031543Z-079fa12-1-19-7a03dc`, `20261211T031546Z-079fa12-2-20-6eb136`, `20261211T031549Z-079fa12-3-21-16ed9d` |
| 10 ms | 1 | 0.611 (0.618; 0.611; 0.603) | 0.000 (0.000; 0.000; 0.000) | `20261211T031458Z-079fa12-1-4-28c3d1`, `20261211T031501Z-079fa12-2-5-90c254`, `20261211T031504Z-079fa12-3-6-5c319a` |
| 10 ms | 0 | 0.615 (0.615; 0.608; 0.616) | 0.000 (0.000; 0.000; 0.000) | `20261211T031552Z-079fa12-1-22-6f895e`, `20261211T031555Z-079fa12-2-23-a784dd`, `20261211T031558Z-079fa12-3-24-65354a` |
| 100 ms | 1 | 0.620 (0.610; 0.626; 0.620) | 0.001 (0.001; 0.001; 0.001) | `20261211T031507Z-079fa12-1-7-74c05e`, `20261211T031510Z-079fa12-2-8-98d5a1`, `20261211T031513Z-079fa12-3-9-3182ab` |
| 100 ms | 0 | 0.620 (0.616; 0.625; 0.620) | 0.001 (0.001; 0.001; 0.001) | `20261211T031601Z-079fa12-1-25-ef1c72`, `20261211T031604Z-079fa12-2-26-7e0373`, `20261211T031607Z-079fa12-3-27-04f971` |
| 1 s | 1 | 0.619 (0.619; 0.610; 0.620) | 0.008 (0.008; 0.008; 0.009) | `20261211T031516Z-079fa12-1-10-b1d6e5`, `20261211T031519Z-079fa12-2-11-c3bce7`, `20261211T031522Z-079fa12-3-12-dab97b` |
| 1 s | 0 | 0.617 (0.620; 0.614; 0.617) | 0.008 (0.009; 0.007; 0.008) | `20261211T031610Z-079fa12-1-28-abc078`, `20261211T031613Z-079fa12-2-29-91a067`, `20261211T031616Z-079fa12-3-30-4c9332` |
| 5 s | 1 | 0.604 (0.604; 0.604; 0.611) | 0.030 (0.027; 0.030; 0.031) | `20261211T031525Z-079fa12-1-13-1ba46f`, `20261211T031528Z-079fa12-2-14-70e9f3`, `20261211T031531Z-079fa12-3-15-9277bb` |
| 5 s | 0 | 0.607 (0.604; 0.608; 0.607) | 0.029 (0.029; 0.030; 0.029) | `20261211T031619Z-079fa12-1-31-eb1d9e`, `20261211T031622Z-079fa12-2-32-bf1fc5`, `20261211T031625Z-079fa12-3-33-139680` |
| 30 s | 1 | 0.535 (0.535; 0.529; 0.537) | 0.212 (0.212; 0.206; 0.213) | `20261211T031534Z-079fa12-1-16-3048c7`, `20261211T031537Z-079fa12-2-17-79af9e`, `20261211T031540Z-079fa12-3-18-ad4718` |
| 30 s | 0 | 0.537 (0.537; 0.529; 0.541) | 0.214 (0.218; 0.206; 0.214) | `20261211T031628Z-079fa12-1-34-958565`, `20261211T031631Z-079fa12-2-35-94fd1f`, `20261211T031634Z-079fa12-3-36-6606ae` |
<!-- results:staleness-score:end -->

Ranking by reuse alone was no more sensitive to lag. With it, a lag of one
second kept reuse at 0.617 against 0.618 with none; at thirty seconds both
scores lost about the same (0.618 to 0.537 with reuse alone, 0.622 to
0.535 with the default score), and the cost again took the form of index
false negatives, alike under both.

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
model, the trace replayed at 70% of the fleet's capacity with nothing cached.
The trace is one hour of requests to Kimi, and it is agent traffic: it holds
the same requests as the trace the Mooncake team later published as its
tool-and-agent workload (the trace rows below). Each simulated worker caches
up to 30,000 blocks of 16 tokens: 480,000 tokens, which for Qwen3-8B (the
model the cost model was calibrated on, 144 KiB of cache per token) is about
66 GiB, roughly what an 80 GB GPU has left after the model's weights. The
policies:
random, least-loaded, an approximate per-router view, a full copy of the index
on every router, independent cells of workers, Cairn's sharded index, and an
oracle that knows every cache exactly. The oracle ranks workers with the same
score as the other index-backed routers, so it is perfect knowledge under the
same rule, not an upper bound on reuse: on 256 workers it reused less than
Cairn (the 256-worker rows above).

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
| routing-quality-sensitivity | 8 workers, random | simulated time to first token, mean over seeds of each run's mean | 331.4 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-1-e74688`, `20261021T212114Z-c70cf7a-2-2-200708`, `20261021T212115Z-c70cf7a-3-3-68d004` |
| routing-quality-sensitivity | 8 workers, least-loaded | simulated time to first token, mean over seeds of each run's mean | 273.7 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212115Z-c70cf7a-1-4-e21e5f`, `20261021T212115Z-c70cf7a-2-5-3dbae0`, `20261021T212218Z-c70cf7a-3-6-632106` |
| routing-quality-sensitivity | 8 workers, full replica of the index | simulated time to first token, mean over seeds of each run's mean | 369.9 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212219Z-c70cf7a-1-10-31d0dc`, `20261021T212220Z-c70cf7a-2-11-5d11ec`, `20261021T212314Z-c70cf7a-3-12-6fe0e2` |
| routing-quality-sensitivity | 8 workers, cells | simulated time to first token, mean over seeds of each run's mean | 208,738.7 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212314Z-c70cf7a-1-13-66bced`, `20261021T212315Z-c70cf7a-2-14-26af26`, `20261021T212315Z-c70cf7a-3-15-f28450` |
| routing-quality-sensitivity | 8 workers, cairn | simulated time to first token, mean over seeds of each run's mean | 456.9 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212319Z-c70cf7a-1-16-8062fc`, `20261021T212319Z-c70cf7a-2-17-8cc766`, `20261021T212319Z-c70cf7a-3-18-a5f3ab` |
| routing-quality-sensitivity | 8 workers, oracle | simulated time to first token, mean over seeds of each run's mean | 657.4 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212319Z-c70cf7a-1-19-249be7`, `20261021T212323Z-c70cf7a-2-20-a87795`, `20261021T212325Z-c70cf7a-3-21-8c7a7e` |
| routing-quality-sensitivity | 16 workers, random | simulated time to first token, mean over seeds of each run's mean | 315.4 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212003Z-c70cf7a-1-1-8c37af`, `20261021T212003Z-c70cf7a-3-3-54b6df`, `20261021T212004Z-c70cf7a-2-2-972606` |
| routing-quality-sensitivity | 16 workers, least-loaded | simulated time to first token, mean over seeds of each run's mean | 267.4 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212004Z-c70cf7a-1-4-62d7eb`, `20261021T212004Z-c70cf7a-2-5-ba45c9`, `20261021T212006Z-c70cf7a-3-6-2a3e6b` |
| routing-quality-sensitivity | 16 workers, full replica of the index | simulated time to first token, mean over seeds of each run's mean | 337.7 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-10-dbd2cf`, `20261021T212006Z-c70cf7a-2-11-275463`, `20261021T212006Z-c70cf7a-3-12-2dfc9c` |
| routing-quality-sensitivity | 16 workers, cells | simulated time to first token, mean over seeds of each run's mean | 104,099.1 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-13-b460c1`, `20261021T212006Z-c70cf7a-3-15-913a81`, `20261021T212007Z-c70cf7a-2-14-0ba929` |
| routing-quality-sensitivity | 16 workers, cairn | simulated time to first token, mean over seeds of each run's mean | 388.7 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-16-b104c5`, `20261021T212006Z-c70cf7a-2-17-70bde5`, `20261021T212007Z-c70cf7a-3-18-af5a59` |
| routing-quality-sensitivity | 16 workers, oracle | simulated time to first token, mean over seeds of each run's mean | 748.2 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-2-20-6b096b`, `20261021T212007Z-c70cf7a-1-19-d3182f`, `20261021T212007Z-c70cf7a-3-21-1cb9ca` |
| routing-quality-sensitivity | 32 workers, random | simulated time to first token, mean over seeds of each run's mean | 309.5 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212111Z-c70cf7a-1-1-17ca72`, `20261021T212112Z-c70cf7a-3-3-2a23f8`, `20261021T212115Z-c70cf7a-2-2-26a620` |
| routing-quality-sensitivity | 32 workers, least-loaded | simulated time to first token, mean over seeds of each run's mean | 267.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212111Z-c70cf7a-2-5-528848`, `20261021T212112Z-c70cf7a-1-4-cc87c2`, `20261021T212115Z-c70cf7a-3-6-acb5cd` |
| routing-quality-sensitivity | 32 workers, full replica of the index | simulated time to first token, mean over seeds of each run's mean | 322.8 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-10-b40c34`, `20261021T212114Z-c70cf7a-2-11-3dcdbe`, `20261021T212115Z-c70cf7a-3-12-2feaa7` |
| routing-quality-sensitivity | 32 workers, cells | simulated time to first token, mean over seeds of each run's mean | 51,540.6 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-13-e7d1ee`, `20261021T212114Z-c70cf7a-2-14-795e84`, `20261021T212114Z-c70cf7a-3-15-a04f4f` |
| routing-quality-sensitivity | 32 workers, cairn | simulated time to first token, mean over seeds of each run's mean | 370.6 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-16-82766e`, `20261021T212114Z-c70cf7a-2-17-d55938`, `20261021T212114Z-c70cf7a-3-18-bd3fe3` |
| routing-quality-sensitivity | 32 workers, oracle | simulated time to first token, mean over seeds of each run's mean | 830.2 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-19-9ac92b`, `20261021T212114Z-c70cf7a-2-20-4da145`, `20261021T212114Z-c70cf7a-3-21-2ee118` |
| routing-quality-sensitivity | 64 workers, random | simulated time to first token, mean over seeds of each run's mean | 353.4 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212325Z-c70cf7a-1-1-41080a`, `20261021T212428Z-c70cf7a-2-2-7e23d9`, `20261021T212428Z-c70cf7a-3-3-28c756` |
| routing-quality-sensitivity | 64 workers, least-loaded | simulated time to first token, mean over seeds of each run's mean | 267.7 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212428Z-c70cf7a-1-4-d28f04`, `20261021T212428Z-c70cf7a-3-6-a3c7d9`, `20261021T212430Z-c70cf7a-2-5-59c5f2` |
| routing-quality-sensitivity | 64 workers, full replica of the index | simulated time to first token, mean over seeds of each run's mean | 361.6 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212534Z-c70cf7a-1-10-36c837`, `20261021T212534Z-c70cf7a-2-11-7b5d8b`, `20261021T212633Z-c70cf7a-3-12-e36f7c` |
| routing-quality-sensitivity | 64 workers, cells | simulated time to first token, mean over seeds of each run's mean | 25,533.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212633Z-c70cf7a-1-13-17ee03`, `20261021T212633Z-c70cf7a-2-14-b8eaf3`, `20261021T212634Z-c70cf7a-3-15-3bf8de` |
| routing-quality-sensitivity | 64 workers, cairn | simulated time to first token, mean over seeds of each run's mean | 414.1 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212633Z-c70cf7a-1-16-1b37af`, `20261021T212634Z-c70cf7a-2-17-8aced3`, `20261021T212634Z-c70cf7a-3-18-d4ee08` |
| routing-quality-sensitivity | 64 workers, oracle | simulated time to first token, mean over seeds of each run's mean | 880.2 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212634Z-c70cf7a-1-19-38d297`, `20261021T212634Z-c70cf7a-2-20-73e14d`, `20261021T212634Z-c70cf7a-3-21-f6d9ec` |
| routing-quality-sensitivity | 8 workers, random | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 67.5 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-1-e74688`, `20261021T212114Z-c70cf7a-2-2-200708`, `20261021T212115Z-c70cf7a-3-3-68d004` |
| routing-quality-sensitivity | 8 workers, least-loaded | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 10.1 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212115Z-c70cf7a-1-4-e21e5f`, `20261021T212115Z-c70cf7a-2-5-3dbae0`, `20261021T212218Z-c70cf7a-3-6-632106` |
| routing-quality-sensitivity | 8 workers, full replica of the index | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 109.9 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212219Z-c70cf7a-1-10-31d0dc`, `20261021T212220Z-c70cf7a-2-11-5d11ec`, `20261021T212314Z-c70cf7a-3-12-6fe0e2` |
| routing-quality-sensitivity | 8 workers, cells | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 208,472.2 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212314Z-c70cf7a-1-13-66bced`, `20261021T212315Z-c70cf7a-2-14-26af26`, `20261021T212315Z-c70cf7a-3-15-f28450` |
| routing-quality-sensitivity | 8 workers, cairn | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 198.4 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212319Z-c70cf7a-1-16-8062fc`, `20261021T212319Z-c70cf7a-2-17-8cc766`, `20261021T212319Z-c70cf7a-3-18-a5f3ab` |
| routing-quality-sensitivity | 8 workers, oracle | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 396.6 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212319Z-c70cf7a-1-19-249be7`, `20261021T212323Z-c70cf7a-2-20-a87795`, `20261021T212325Z-c70cf7a-3-21-8c7a7e` |
| routing-quality-sensitivity | 16 workers, random | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 51.1 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212003Z-c70cf7a-1-1-8c37af`, `20261021T212003Z-c70cf7a-3-3-54b6df`, `20261021T212004Z-c70cf7a-2-2-972606` |
| routing-quality-sensitivity | 16 workers, least-loaded | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 4.1 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212004Z-c70cf7a-1-4-62d7eb`, `20261021T212004Z-c70cf7a-2-5-ba45c9`, `20261021T212006Z-c70cf7a-3-6-2a3e6b` |
| routing-quality-sensitivity | 16 workers, full replica of the index | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 82.9 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-10-dbd2cf`, `20261021T212006Z-c70cf7a-2-11-275463`, `20261021T212006Z-c70cf7a-3-12-2dfc9c` |
| routing-quality-sensitivity | 16 workers, cells | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 103,833.7 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-13-b460c1`, `20261021T212006Z-c70cf7a-3-15-913a81`, `20261021T212007Z-c70cf7a-2-14-0ba929` |
| routing-quality-sensitivity | 16 workers, cairn | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 134.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-16-b104c5`, `20261021T212006Z-c70cf7a-2-17-70bde5`, `20261021T212007Z-c70cf7a-3-18-af5a59` |
| routing-quality-sensitivity | 16 workers, oracle | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 492.4 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-2-20-6b096b`, `20261021T212007Z-c70cf7a-1-19-d3182f`, `20261021T212007Z-c70cf7a-3-21-1cb9ca` |
| routing-quality-sensitivity | 32 workers, random | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 44.8 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212111Z-c70cf7a-1-1-17ca72`, `20261021T212112Z-c70cf7a-3-3-2a23f8`, `20261021T212115Z-c70cf7a-2-2-26a620` |
| routing-quality-sensitivity | 32 workers, least-loaded | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 2.3 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212111Z-c70cf7a-2-5-528848`, `20261021T212112Z-c70cf7a-1-4-cc87c2`, `20261021T212115Z-c70cf7a-3-6-acb5cd` |
| routing-quality-sensitivity | 32 workers, full replica of the index | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 68.3 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-10-b40c34`, `20261021T212114Z-c70cf7a-2-11-3dcdbe`, `20261021T212115Z-c70cf7a-3-12-2feaa7` |
| routing-quality-sensitivity | 32 workers, cells | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 51,276.2 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-13-e7d1ee`, `20261021T212114Z-c70cf7a-2-14-795e84`, `20261021T212114Z-c70cf7a-3-15-a04f4f` |
| routing-quality-sensitivity | 32 workers, cairn | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 115.5 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-16-82766e`, `20261021T212114Z-c70cf7a-2-17-d55938`, `20261021T212114Z-c70cf7a-3-18-bd3fe3` |
| routing-quality-sensitivity | 32 workers, oracle | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 576.6 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-19-9ac92b`, `20261021T212114Z-c70cf7a-2-20-4da145`, `20261021T212114Z-c70cf7a-3-21-2ee118` |
| routing-quality-sensitivity | 64 workers, random | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 87.5 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212325Z-c70cf7a-1-1-41080a`, `20261021T212428Z-c70cf7a-2-2-7e23d9`, `20261021T212428Z-c70cf7a-3-3-28c756` |
| routing-quality-sensitivity | 64 workers, least-loaded | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 2.8 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212428Z-c70cf7a-1-4-d28f04`, `20261021T212428Z-c70cf7a-3-6-a3c7d9`, `20261021T212430Z-c70cf7a-2-5-59c5f2` |
| routing-quality-sensitivity | 64 workers, full replica of the index | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 108.4 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212534Z-c70cf7a-1-10-36c837`, `20261021T212534Z-c70cf7a-2-11-7b5d8b`, `20261021T212633Z-c70cf7a-3-12-e36f7c` |
| routing-quality-sensitivity | 64 workers, cells | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 25,269.2 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212633Z-c70cf7a-1-13-17ee03`, `20261021T212633Z-c70cf7a-2-14-b8eaf3`, `20261021T212634Z-c70cf7a-3-15-3bf8de` |
| routing-quality-sensitivity | 64 workers, cairn | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 160.6 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212633Z-c70cf7a-1-16-1b37af`, `20261021T212634Z-c70cf7a-2-17-8aced3`, `20261021T212634Z-c70cf7a-3-18-d4ee08` |
| routing-quality-sensitivity | 64 workers, oracle | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 627.6 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212634Z-c70cf7a-1-19-38d297`, `20261021T212634Z-c70cf7a-2-20-73e14d`, `20261021T212634Z-c70cf7a-3-21-f6d9ec` |
| routing-quality-sensitivity | 8 workers, random | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-1-e74688`, `20261021T212114Z-c70cf7a-2-2-200708`, `20261021T212115Z-c70cf7a-3-3-68d004` |
| routing-quality-sensitivity | 8 workers, least-loaded | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212115Z-c70cf7a-1-4-e21e5f`, `20261021T212115Z-c70cf7a-2-5-3dbae0`, `20261021T212218Z-c70cf7a-3-6-632106` |
| routing-quality-sensitivity | 8 workers, full replica of the index | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212219Z-c70cf7a-1-10-31d0dc`, `20261021T212220Z-c70cf7a-2-11-5d11ec`, `20261021T212314Z-c70cf7a-3-12-6fe0e2` |
| routing-quality-sensitivity | 8 workers, cells | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212314Z-c70cf7a-1-13-66bced`, `20261021T212315Z-c70cf7a-2-14-26af26`, `20261021T212315Z-c70cf7a-3-15-f28450` |
| routing-quality-sensitivity | 8 workers, cairn | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 4.5 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212319Z-c70cf7a-1-16-8062fc`, `20261021T212319Z-c70cf7a-2-17-8cc766`, `20261021T212319Z-c70cf7a-3-18-a5f3ab` |
| routing-quality-sensitivity | 8 workers, oracle | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212319Z-c70cf7a-1-19-249be7`, `20261021T212323Z-c70cf7a-2-20-a87795`, `20261021T212325Z-c70cf7a-3-21-8c7a7e` |
| routing-quality-sensitivity | 16 workers, random | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212003Z-c70cf7a-1-1-8c37af`, `20261021T212003Z-c70cf7a-3-3-54b6df`, `20261021T212004Z-c70cf7a-2-2-972606` |
| routing-quality-sensitivity | 16 workers, least-loaded | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212004Z-c70cf7a-1-4-62d7eb`, `20261021T212004Z-c70cf7a-2-5-ba45c9`, `20261021T212006Z-c70cf7a-3-6-2a3e6b` |
| routing-quality-sensitivity | 16 workers, full replica of the index | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-10-dbd2cf`, `20261021T212006Z-c70cf7a-2-11-275463`, `20261021T212006Z-c70cf7a-3-12-2dfc9c` |
| routing-quality-sensitivity | 16 workers, cells | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-13-b460c1`, `20261021T212006Z-c70cf7a-3-15-913a81`, `20261021T212007Z-c70cf7a-2-14-0ba929` |
| routing-quality-sensitivity | 16 workers, cairn | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 4.9 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-16-b104c5`, `20261021T212006Z-c70cf7a-2-17-70bde5`, `20261021T212007Z-c70cf7a-3-18-af5a59` |
| routing-quality-sensitivity | 16 workers, oracle | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-2-20-6b096b`, `20261021T212007Z-c70cf7a-1-19-d3182f`, `20261021T212007Z-c70cf7a-3-21-1cb9ca` |
| routing-quality-sensitivity | 32 workers, random | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212111Z-c70cf7a-1-1-17ca72`, `20261021T212112Z-c70cf7a-3-3-2a23f8`, `20261021T212115Z-c70cf7a-2-2-26a620` |
| routing-quality-sensitivity | 32 workers, least-loaded | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212111Z-c70cf7a-2-5-528848`, `20261021T212112Z-c70cf7a-1-4-cc87c2`, `20261021T212115Z-c70cf7a-3-6-acb5cd` |
| routing-quality-sensitivity | 32 workers, full replica of the index | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-10-b40c34`, `20261021T212114Z-c70cf7a-2-11-3dcdbe`, `20261021T212115Z-c70cf7a-3-12-2feaa7` |
| routing-quality-sensitivity | 32 workers, cells | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-13-e7d1ee`, `20261021T212114Z-c70cf7a-2-14-795e84`, `20261021T212114Z-c70cf7a-3-15-a04f4f` |
| routing-quality-sensitivity | 32 workers, cairn | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 5.2 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-16-82766e`, `20261021T212114Z-c70cf7a-2-17-d55938`, `20261021T212114Z-c70cf7a-3-18-bd3fe3` |
| routing-quality-sensitivity | 32 workers, oracle | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-19-9ac92b`, `20261021T212114Z-c70cf7a-2-20-4da145`, `20261021T212114Z-c70cf7a-3-21-2ee118` |
| routing-quality-sensitivity | 64 workers, random | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212325Z-c70cf7a-1-1-41080a`, `20261021T212428Z-c70cf7a-2-2-7e23d9`, `20261021T212428Z-c70cf7a-3-3-28c756` |
| routing-quality-sensitivity | 64 workers, least-loaded | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212428Z-c70cf7a-1-4-d28f04`, `20261021T212428Z-c70cf7a-3-6-a3c7d9`, `20261021T212430Z-c70cf7a-2-5-59c5f2` |
| routing-quality-sensitivity | 64 workers, full replica of the index | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212534Z-c70cf7a-1-10-36c837`, `20261021T212534Z-c70cf7a-2-11-7b5d8b`, `20261021T212633Z-c70cf7a-3-12-e36f7c` |
| routing-quality-sensitivity | 64 workers, cells | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212633Z-c70cf7a-1-13-17ee03`, `20261021T212633Z-c70cf7a-2-14-b8eaf3`, `20261021T212634Z-c70cf7a-3-15-3bf8de` |
| routing-quality-sensitivity | 64 workers, cairn | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 5.3 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212633Z-c70cf7a-1-16-1b37af`, `20261021T212634Z-c70cf7a-2-17-8aced3`, `20261021T212634Z-c70cf7a-3-18-d4ee08` |
| routing-quality-sensitivity | 64 workers, oracle | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212634Z-c70cf7a-1-19-38d297`, `20261021T212634Z-c70cf7a-2-20-73e14d`, `20261021T212634Z-c70cf7a-3-21-f6d9ec` |
| routing-quality-sensitivity | 8 workers, random | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 67.5 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-1-e74688`, `20261021T212114Z-c70cf7a-2-2-200708`, `20261021T212115Z-c70cf7a-3-3-68d004` |
| routing-quality-sensitivity | 8 workers, least-loaded | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 10.1 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212115Z-c70cf7a-1-4-e21e5f`, `20261021T212115Z-c70cf7a-2-5-3dbae0`, `20261021T212218Z-c70cf7a-3-6-632106` |
| routing-quality-sensitivity | 8 workers, full replica of the index | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 109.9 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212219Z-c70cf7a-1-10-31d0dc`, `20261021T212220Z-c70cf7a-2-11-5d11ec`, `20261021T212314Z-c70cf7a-3-12-6fe0e2` |
| routing-quality-sensitivity | 8 workers, cells | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 208,472.2 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212314Z-c70cf7a-1-13-66bced`, `20261021T212315Z-c70cf7a-2-14-26af26`, `20261021T212315Z-c70cf7a-3-15-f28450` |
| routing-quality-sensitivity | 8 workers, cairn | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 193.9 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212319Z-c70cf7a-1-16-8062fc`, `20261021T212319Z-c70cf7a-2-17-8cc766`, `20261021T212319Z-c70cf7a-3-18-a5f3ab` |
| routing-quality-sensitivity | 8 workers, oracle | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 396.6 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212319Z-c70cf7a-1-19-249be7`, `20261021T212323Z-c70cf7a-2-20-a87795`, `20261021T212325Z-c70cf7a-3-21-8c7a7e` |
| routing-quality-sensitivity | 16 workers, random | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 51.1 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212003Z-c70cf7a-1-1-8c37af`, `20261021T212003Z-c70cf7a-3-3-54b6df`, `20261021T212004Z-c70cf7a-2-2-972606` |
| routing-quality-sensitivity | 16 workers, least-loaded | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 4.1 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212004Z-c70cf7a-1-4-62d7eb`, `20261021T212004Z-c70cf7a-2-5-ba45c9`, `20261021T212006Z-c70cf7a-3-6-2a3e6b` |
| routing-quality-sensitivity | 16 workers, full replica of the index | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 82.9 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-10-dbd2cf`, `20261021T212006Z-c70cf7a-2-11-275463`, `20261021T212006Z-c70cf7a-3-12-2dfc9c` |
| routing-quality-sensitivity | 16 workers, cells | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 103,833.7 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-13-b460c1`, `20261021T212006Z-c70cf7a-3-15-913a81`, `20261021T212007Z-c70cf7a-2-14-0ba929` |
| routing-quality-sensitivity | 16 workers, cairn | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 129.1 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-16-b104c5`, `20261021T212006Z-c70cf7a-2-17-70bde5`, `20261021T212007Z-c70cf7a-3-18-af5a59` |
| routing-quality-sensitivity | 16 workers, oracle | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 492.4 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-2-20-6b096b`, `20261021T212007Z-c70cf7a-1-19-d3182f`, `20261021T212007Z-c70cf7a-3-21-1cb9ca` |
| routing-quality-sensitivity | 32 workers, random | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 44.8 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212111Z-c70cf7a-1-1-17ca72`, `20261021T212112Z-c70cf7a-3-3-2a23f8`, `20261021T212115Z-c70cf7a-2-2-26a620` |
| routing-quality-sensitivity | 32 workers, least-loaded | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 2.3 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212111Z-c70cf7a-2-5-528848`, `20261021T212112Z-c70cf7a-1-4-cc87c2`, `20261021T212115Z-c70cf7a-3-6-acb5cd` |
| routing-quality-sensitivity | 32 workers, full replica of the index | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 68.3 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-10-b40c34`, `20261021T212114Z-c70cf7a-2-11-3dcdbe`, `20261021T212115Z-c70cf7a-3-12-2feaa7` |
| routing-quality-sensitivity | 32 workers, cells | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 51,276.2 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-13-e7d1ee`, `20261021T212114Z-c70cf7a-2-14-795e84`, `20261021T212114Z-c70cf7a-3-15-a04f4f` |
| routing-quality-sensitivity | 32 workers, cairn | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 110.3 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-16-82766e`, `20261021T212114Z-c70cf7a-2-17-d55938`, `20261021T212114Z-c70cf7a-3-18-bd3fe3` |
| routing-quality-sensitivity | 32 workers, oracle | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 576.6 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-19-9ac92b`, `20261021T212114Z-c70cf7a-2-20-4da145`, `20261021T212114Z-c70cf7a-3-21-2ee118` |
| routing-quality-sensitivity | 64 workers, random | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 87.5 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212325Z-c70cf7a-1-1-41080a`, `20261021T212428Z-c70cf7a-2-2-7e23d9`, `20261021T212428Z-c70cf7a-3-3-28c756` |
| routing-quality-sensitivity | 64 workers, least-loaded | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 2.8 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212428Z-c70cf7a-1-4-d28f04`, `20261021T212428Z-c70cf7a-3-6-a3c7d9`, `20261021T212430Z-c70cf7a-2-5-59c5f2` |
| routing-quality-sensitivity | 64 workers, full replica of the index | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 108.4 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212534Z-c70cf7a-1-10-36c837`, `20261021T212534Z-c70cf7a-2-11-7b5d8b`, `20261021T212633Z-c70cf7a-3-12-e36f7c` |
| routing-quality-sensitivity | 64 workers, cells | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 25,269.2 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212633Z-c70cf7a-1-13-17ee03`, `20261021T212633Z-c70cf7a-2-14-b8eaf3`, `20261021T212634Z-c70cf7a-3-15-3bf8de` |
| routing-quality-sensitivity | 64 workers, cairn | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 155.4 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212633Z-c70cf7a-1-16-1b37af`, `20261021T212634Z-c70cf7a-2-17-8aced3`, `20261021T212634Z-c70cf7a-3-18-d4ee08` |
| routing-quality-sensitivity | 64 workers, oracle | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 627.6 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T212634Z-c70cf7a-1-19-38d297`, `20261021T212634Z-c70cf7a-2-20-73e14d`, `20261021T212634Z-c70cf7a-3-21-f6d9ec` |
| routing-quality-sensitivity | 8 workers, random | simulated wait from arrival to the start of prefill, longest | 3.8 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-1-e74688`, `20261021T212114Z-c70cf7a-2-2-200708`, `20261021T212115Z-c70cf7a-3-3-68d004` |
| routing-quality-sensitivity | 8 workers, least-loaded | simulated wait from arrival to the start of prefill, longest | 1.8 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212115Z-c70cf7a-1-4-e21e5f`, `20261021T212115Z-c70cf7a-2-5-3dbae0`, `20261021T212218Z-c70cf7a-3-6-632106` |
| routing-quality-sensitivity | 8 workers, full replica of the index | simulated wait from arrival to the start of prefill, longest | 2.2 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212219Z-c70cf7a-1-10-31d0dc`, `20261021T212220Z-c70cf7a-2-11-5d11ec`, `20261021T212314Z-c70cf7a-3-12-6fe0e2` |
| routing-quality-sensitivity | 8 workers, cells | simulated wait from arrival to the start of prefill, longest | 574.6 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212314Z-c70cf7a-1-13-66bced`, `20261021T212315Z-c70cf7a-2-14-26af26`, `20261021T212315Z-c70cf7a-3-15-f28450` |
| routing-quality-sensitivity | 8 workers, cairn | simulated wait from arrival to the start of prefill, longest | 2.6 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212319Z-c70cf7a-1-16-8062fc`, `20261021T212319Z-c70cf7a-2-17-8cc766`, `20261021T212319Z-c70cf7a-3-18-a5f3ab` |
| routing-quality-sensitivity | 8 workers, oracle | simulated wait from arrival to the start of prefill, longest | 3.9 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212319Z-c70cf7a-1-19-249be7`, `20261021T212323Z-c70cf7a-2-20-a87795`, `20261021T212325Z-c70cf7a-3-21-8c7a7e` |
| routing-quality-sensitivity | 16 workers, random | simulated wait from arrival to the start of prefill, longest | 3.1 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212003Z-c70cf7a-1-1-8c37af`, `20261021T212003Z-c70cf7a-3-3-54b6df`, `20261021T212004Z-c70cf7a-2-2-972606` |
| routing-quality-sensitivity | 16 workers, least-loaded | simulated wait from arrival to the start of prefill, longest | 2.8 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212004Z-c70cf7a-1-4-62d7eb`, `20261021T212004Z-c70cf7a-2-5-ba45c9`, `20261021T212006Z-c70cf7a-3-6-2a3e6b` |
| routing-quality-sensitivity | 16 workers, full replica of the index | simulated wait from arrival to the start of prefill, longest | 2.1 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-10-dbd2cf`, `20261021T212006Z-c70cf7a-2-11-275463`, `20261021T212006Z-c70cf7a-3-12-2dfc9c` |
| routing-quality-sensitivity | 16 workers, cells | simulated wait from arrival to the start of prefill, longest | 289.7 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-13-b460c1`, `20261021T212006Z-c70cf7a-3-15-913a81`, `20261021T212007Z-c70cf7a-2-14-0ba929` |
| routing-quality-sensitivity | 16 workers, cairn | simulated wait from arrival to the start of prefill, longest | 2.4 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-16-b104c5`, `20261021T212006Z-c70cf7a-2-17-70bde5`, `20261021T212007Z-c70cf7a-3-18-af5a59` |
| routing-quality-sensitivity | 16 workers, oracle | simulated wait from arrival to the start of prefill, longest | 4.4 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-2-20-6b096b`, `20261021T212007Z-c70cf7a-1-19-d3182f`, `20261021T212007Z-c70cf7a-3-21-1cb9ca` |
| routing-quality-sensitivity | 32 workers, random | simulated wait from arrival to the start of prefill, longest | 3.5 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212111Z-c70cf7a-1-1-17ca72`, `20261021T212112Z-c70cf7a-3-3-2a23f8`, `20261021T212115Z-c70cf7a-2-2-26a620` |
| routing-quality-sensitivity | 32 workers, least-loaded | simulated wait from arrival to the start of prefill, longest | 1.9 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212111Z-c70cf7a-2-5-528848`, `20261021T212112Z-c70cf7a-1-4-cc87c2`, `20261021T212115Z-c70cf7a-3-6-acb5cd` |
| routing-quality-sensitivity | 32 workers, full replica of the index | simulated wait from arrival to the start of prefill, longest | 2.3 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-10-b40c34`, `20261021T212114Z-c70cf7a-2-11-3dcdbe`, `20261021T212115Z-c70cf7a-3-12-2feaa7` |
| routing-quality-sensitivity | 32 workers, cells | simulated wait from arrival to the start of prefill, longest | 146.5 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-13-e7d1ee`, `20261021T212114Z-c70cf7a-2-14-795e84`, `20261021T212114Z-c70cf7a-3-15-a04f4f` |
| routing-quality-sensitivity | 32 workers, cairn | simulated wait from arrival to the start of prefill, longest | 2.6 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-16-82766e`, `20261021T212114Z-c70cf7a-2-17-d55938`, `20261021T212114Z-c70cf7a-3-18-bd3fe3` |
| routing-quality-sensitivity | 32 workers, oracle | simulated wait from arrival to the start of prefill, longest | 3.8 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-19-9ac92b`, `20261021T212114Z-c70cf7a-2-20-4da145`, `20261021T212114Z-c70cf7a-3-21-2ee118` |
| routing-quality-sensitivity | 64 workers, random | simulated wait from arrival to the start of prefill, longest | 8.6 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212325Z-c70cf7a-1-1-41080a`, `20261021T212428Z-c70cf7a-2-2-7e23d9`, `20261021T212428Z-c70cf7a-3-3-28c756` |
| routing-quality-sensitivity | 64 workers, least-loaded | simulated wait from arrival to the start of prefill, longest | 1.5 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212428Z-c70cf7a-1-4-d28f04`, `20261021T212428Z-c70cf7a-3-6-a3c7d9`, `20261021T212430Z-c70cf7a-2-5-59c5f2` |
| routing-quality-sensitivity | 64 workers, full replica of the index | simulated wait from arrival to the start of prefill, longest | 3.0 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212534Z-c70cf7a-1-10-36c837`, `20261021T212534Z-c70cf7a-2-11-7b5d8b`, `20261021T212633Z-c70cf7a-3-12-e36f7c` |
| routing-quality-sensitivity | 64 workers, cells | simulated wait from arrival to the start of prefill, longest | 75.6 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212633Z-c70cf7a-1-13-17ee03`, `20261021T212633Z-c70cf7a-2-14-b8eaf3`, `20261021T212634Z-c70cf7a-3-15-3bf8de` |
| routing-quality-sensitivity | 64 workers, cairn | simulated wait from arrival to the start of prefill, longest | 3.2 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212633Z-c70cf7a-1-16-1b37af`, `20261021T212634Z-c70cf7a-2-17-8aced3`, `20261021T212634Z-c70cf7a-3-18-d4ee08` |
| routing-quality-sensitivity | 64 workers, oracle | simulated wait from arrival to the start of prefill, longest | 4.2 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212634Z-c70cf7a-1-19-38d297`, `20261021T212634Z-c70cf7a-2-20-73e14d`, `20261021T212634Z-c70cf7a-3-21-f6d9ec` |
| routing-quality-sensitivity | 8 workers | length of the compressed replay, the same for every policy (requests arrive until then) | 351.6 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-1-e74688`, `20261021T212114Z-c70cf7a-2-2-200708`, `20261021T212115Z-c70cf7a-3-3-68d004` |
| routing-quality-sensitivity | 16 workers | length of the compressed replay, the same for every policy (requests arrive until then) | 175.8 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212003Z-c70cf7a-1-1-8c37af`, `20261021T212003Z-c70cf7a-3-3-54b6df`, `20261021T212004Z-c70cf7a-2-2-972606` |
| routing-quality-sensitivity | 32 workers | length of the compressed replay, the same for every policy (requests arrive until then) | 87.9 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212111Z-c70cf7a-1-1-17ca72`, `20261021T212112Z-c70cf7a-3-3-2a23f8`, `20261021T212115Z-c70cf7a-2-2-26a620` |
| routing-quality-sensitivity | 64 workers | length of the compressed replay, the same for every policy (requests arrive until then) | 44.0 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212325Z-c70cf7a-1-1-41080a`, `20261021T212428Z-c70cf7a-2-2-7e23d9`, `20261021T212428Z-c70cf7a-3-3-28c756` |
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
| routing-quality | 256 workers, random | simulated time to first token, mean over seeds of each run's mean | 289.2 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-3-3-0ad5b7`, `20261021T133052Z-8e80db5-1-1-75dd70`, `20261021T133052Z-8e80db5-2-2-6a74bc` |
| routing-quality | 256 workers, least-loaded | simulated time to first token, mean over seeds of each run's mean | 268.4 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-4-3ae2fa`, `20261021T133052Z-8e80db5-2-5-9cc77a`, `20261021T133055Z-8e80db5-3-6-bd971f` |
| routing-quality | 256 workers, full replica of the index | simulated time to first token, mean over seeds of each run's mean | 329.9 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-10-5cc257`, `20261021T133052Z-8e80db5-2-11-0598a1`, `20261021T133053Z-8e80db5-3-12-5bf378` |
| routing-quality | 256 workers, cells | simulated time to first token, mean over seeds of each run's mean | 5,765.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-2-14-1e33aa`, `20261021T133052Z-8e80db5-3-15-a59f43`, `20261021T204902Z-8e80db5-1-13-60d58d` |
| routing-quality | 256 workers, cairn | simulated time to first token, mean over seeds of each run's mean | 338.9 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-16-b43557`, `20261021T133052Z-8e80db5-2-17-235045`, `20261021T133052Z-8e80db5-3-18-cd0ba0` |
| routing-quality | 256 workers, oracle | simulated time to first token, mean over seeds of each run's mean | 667.2 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-19-dbfbdb`, `20261021T133052Z-8e80db5-2-20-5c1d76`, `20261021T133052Z-8e80db5-3-21-4d5046` |
| routing-quality | 1,024 workers, random | simulated time to first token, mean over seeds of each run's mean | 272.8 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-1-4d7003`, `20261021T133052Z-8e80db5-2-2-2f2652`, `20261021T133052Z-8e80db5-3-3-5c9fc4` |
| routing-quality | 1,024 workers, least-loaded | simulated time to first token, mean over seeds of each run's mean | 273.5 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133054Z-8e80db5-1-4-d2570d`, `20261021T133054Z-8e80db5-2-5-3ad84a`, `20261021T133054Z-8e80db5-3-6-31152b` |
| routing-quality | 1,024 workers, full replica of the index | simulated time to first token, mean over seeds of each run's mean | 283.4 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-3-12-f4d8b3`, `20261021T133054Z-8e80db5-1-10-779f1a`, `20261021T133054Z-8e80db5-2-11-049c55` |
| routing-quality | 1,024 workers, cells | simulated time to first token, mean over seeds of each run's mean | 1,167.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-1-13-b829e2`, `20261021T133052Z-8e80db5-2-14-7cfdc6`, `20261021T133052Z-8e80db5-3-15-c3e895` |
| routing-quality | 1,024 workers, cairn | simulated time to first token, mean over seeds of each run's mean | 289.6 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-16-20da5b`, `20261021T133052Z-8e80db5-2-17-ba9b2a`, `20261021T133052Z-8e80db5-3-18-88947c` |
| routing-quality | 1,024 workers, oracle | simulated time to first token, mean over seeds of each run's mean | 304.2 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-19-4a3dd2`, `20261021T133052Z-8e80db5-3-21-b7442d`, `20261021T133054Z-8e80db5-2-20-d6fcb0` |
| routing-quality | 256 workers, random | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 21.9 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-3-3-0ad5b7`, `20261021T133052Z-8e80db5-1-1-75dd70`, `20261021T133052Z-8e80db5-2-2-6a74bc` |
| routing-quality | 256 workers, least-loaded | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 1.1 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-4-3ae2fa`, `20261021T133052Z-8e80db5-2-5-9cc77a`, `20261021T133055Z-8e80db5-3-6-bd971f` |
| routing-quality | 256 workers, full replica of the index | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 65.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-10-5cc257`, `20261021T133052Z-8e80db5-2-11-0598a1`, `20261021T133053Z-8e80db5-3-12-5bf378` |
| routing-quality | 256 workers, cells | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 5,501.6 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-2-14-1e33aa`, `20261021T133052Z-8e80db5-3-15-a59f43`, `20261021T204902Z-8e80db5-1-13-60d58d` |
| routing-quality | 256 workers, cairn | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 74.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-16-b43557`, `20261021T133052Z-8e80db5-2-17-235045`, `20261021T133052Z-8e80db5-3-18-cd0ba0` |
| routing-quality | 256 workers, oracle | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 398.7 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-19-dbfbdb`, `20261021T133052Z-8e80db5-2-20-5c1d76`, `20261021T133052Z-8e80db5-3-21-4d5046` |
| routing-quality | 1,024 workers, random | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 1.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-1-4d7003`, `20261021T133052Z-8e80db5-2-2-2f2652`, `20261021T133052Z-8e80db5-3-3-5c9fc4` |
| routing-quality | 1,024 workers, least-loaded | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 0.3 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133054Z-8e80db5-1-4-d2570d`, `20261021T133054Z-8e80db5-2-5-3ad84a`, `20261021T133054Z-8e80db5-3-6-31152b` |
| routing-quality | 1,024 workers, full replica of the index | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 9.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-3-12-f4d8b3`, `20261021T133054Z-8e80db5-1-10-779f1a`, `20261021T133054Z-8e80db5-2-11-049c55` |
| routing-quality | 1,024 workers, cells | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 902.3 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-1-13-b829e2`, `20261021T133052Z-8e80db5-2-14-7cfdc6`, `20261021T133052Z-8e80db5-3-15-c3e895` |
| routing-quality | 1,024 workers, cairn | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 15.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-16-20da5b`, `20261021T133052Z-8e80db5-2-17-ba9b2a`, `20261021T133052Z-8e80db5-3-18-88947c` |
| routing-quality | 1,024 workers, oracle | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 33.7 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-19-4a3dd2`, `20261021T133052Z-8e80db5-3-21-b7442d`, `20261021T133054Z-8e80db5-2-20-d6fcb0` |
| routing-quality | 256 workers, random | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-3-3-0ad5b7`, `20261021T133052Z-8e80db5-1-1-75dd70`, `20261021T133052Z-8e80db5-2-2-6a74bc` |
| routing-quality | 256 workers, least-loaded | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-4-3ae2fa`, `20261021T133052Z-8e80db5-2-5-9cc77a`, `20261021T133055Z-8e80db5-3-6-bd971f` |
| routing-quality | 256 workers, full replica of the index | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-10-5cc257`, `20261021T133052Z-8e80db5-2-11-0598a1`, `20261021T133053Z-8e80db5-3-12-5bf378` |
| routing-quality | 256 workers, cells | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-2-14-1e33aa`, `20261021T133052Z-8e80db5-3-15-a59f43`, `20261021T204902Z-8e80db5-1-13-60d58d` |
| routing-quality | 256 workers, cairn | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 5.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-16-b43557`, `20261021T133052Z-8e80db5-2-17-235045`, `20261021T133052Z-8e80db5-3-18-cd0ba0` |
| routing-quality | 256 workers, oracle | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-19-dbfbdb`, `20261021T133052Z-8e80db5-2-20-5c1d76`, `20261021T133052Z-8e80db5-3-21-4d5046` |
| routing-quality | 1,024 workers, random | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-1-4d7003`, `20261021T133052Z-8e80db5-2-2-2f2652`, `20261021T133052Z-8e80db5-3-3-5c9fc4` |
| routing-quality | 1,024 workers, least-loaded | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133054Z-8e80db5-1-4-d2570d`, `20261021T133054Z-8e80db5-2-5-3ad84a`, `20261021T133054Z-8e80db5-3-6-31152b` |
| routing-quality | 1,024 workers, full replica of the index | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-3-12-f4d8b3`, `20261021T133054Z-8e80db5-1-10-779f1a`, `20261021T133054Z-8e80db5-2-11-049c55` |
| routing-quality | 1,024 workers, cells | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-1-13-b829e2`, `20261021T133052Z-8e80db5-2-14-7cfdc6`, `20261021T133052Z-8e80db5-3-15-c3e895` |
| routing-quality | 1,024 workers, cairn | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 6.3 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-16-20da5b`, `20261021T133052Z-8e80db5-2-17-ba9b2a`, `20261021T133052Z-8e80db5-3-18-88947c` |
| routing-quality | 1,024 workers, oracle | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-19-4a3dd2`, `20261021T133052Z-8e80db5-3-21-b7442d`, `20261021T133054Z-8e80db5-2-20-d6fcb0` |
| routing-quality | 256 workers, random | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 21.9 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-3-3-0ad5b7`, `20261021T133052Z-8e80db5-1-1-75dd70`, `20261021T133052Z-8e80db5-2-2-6a74bc` |
| routing-quality | 256 workers, least-loaded | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 1.1 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-4-3ae2fa`, `20261021T133052Z-8e80db5-2-5-9cc77a`, `20261021T133055Z-8e80db5-3-6-bd971f` |
| routing-quality | 256 workers, full replica of the index | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 65.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-10-5cc257`, `20261021T133052Z-8e80db5-2-11-0598a1`, `20261021T133053Z-8e80db5-3-12-5bf378` |
| routing-quality | 256 workers, cells | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 5,501.6 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-2-14-1e33aa`, `20261021T133052Z-8e80db5-3-15-a59f43`, `20261021T204902Z-8e80db5-1-13-60d58d` |
| routing-quality | 256 workers, cairn | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 68.9 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-16-b43557`, `20261021T133052Z-8e80db5-2-17-235045`, `20261021T133052Z-8e80db5-3-18-cd0ba0` |
| routing-quality | 256 workers, oracle | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 398.7 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-19-dbfbdb`, `20261021T133052Z-8e80db5-2-20-5c1d76`, `20261021T133052Z-8e80db5-3-21-4d5046` |
| routing-quality | 1,024 workers, random | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 1.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-1-4d7003`, `20261021T133052Z-8e80db5-2-2-2f2652`, `20261021T133052Z-8e80db5-3-3-5c9fc4` |
| routing-quality | 1,024 workers, least-loaded | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 0.3 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133054Z-8e80db5-1-4-d2570d`, `20261021T133054Z-8e80db5-2-5-3ad84a`, `20261021T133054Z-8e80db5-3-6-31152b` |
| routing-quality | 1,024 workers, full replica of the index | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 9.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-3-12-f4d8b3`, `20261021T133054Z-8e80db5-1-10-779f1a`, `20261021T133054Z-8e80db5-2-11-049c55` |
| routing-quality | 1,024 workers, cells | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 902.3 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-1-13-b829e2`, `20261021T133052Z-8e80db5-2-14-7cfdc6`, `20261021T133052Z-8e80db5-3-15-c3e895` |
| routing-quality | 1,024 workers, cairn | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 8.6 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-16-20da5b`, `20261021T133052Z-8e80db5-2-17-ba9b2a`, `20261021T133052Z-8e80db5-3-18-88947c` |
| routing-quality | 1,024 workers, oracle | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 33.7 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-19-4a3dd2`, `20261021T133052Z-8e80db5-3-21-b7442d`, `20261021T133054Z-8e80db5-2-20-d6fcb0` |
| routing-quality | 256 workers, random | simulated wait from arrival to the start of prefill, longest | 1.8 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-3-3-0ad5b7`, `20261021T133052Z-8e80db5-1-1-75dd70`, `20261021T133052Z-8e80db5-2-2-6a74bc` |
| routing-quality | 256 workers, least-loaded | simulated wait from arrival to the start of prefill, longest | 0.7 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-4-3ae2fa`, `20261021T133052Z-8e80db5-2-5-9cc77a`, `20261021T133055Z-8e80db5-3-6-bd971f` |
| routing-quality | 256 workers, full replica of the index | simulated wait from arrival to the start of prefill, longest | 2.5 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-10-5cc257`, `20261021T133052Z-8e80db5-2-11-0598a1`, `20261021T133053Z-8e80db5-3-12-5bf378` |
| routing-quality | 256 workers, cells | simulated wait from arrival to the start of prefill, longest | 21.0 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-2-14-1e33aa`, `20261021T133052Z-8e80db5-3-15-a59f43`, `20261021T204902Z-8e80db5-1-13-60d58d` |
| routing-quality | 256 workers, cairn | simulated wait from arrival to the start of prefill, longest | 2.2 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-16-b43557`, `20261021T133052Z-8e80db5-2-17-235045`, `20261021T133052Z-8e80db5-3-18-cd0ba0` |
| routing-quality | 256 workers, oracle | simulated wait from arrival to the start of prefill, longest | 4.5 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-19-dbfbdb`, `20261021T133052Z-8e80db5-2-20-5c1d76`, `20261021T133052Z-8e80db5-3-21-4d5046` |
| routing-quality | 1,024 workers, random | simulated wait from arrival to the start of prefill, longest | 0.8 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-1-4d7003`, `20261021T133052Z-8e80db5-2-2-2f2652`, `20261021T133052Z-8e80db5-3-3-5c9fc4` |
| routing-quality | 1,024 workers, least-loaded | simulated wait from arrival to the start of prefill, longest | 0.0 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133054Z-8e80db5-1-4-d2570d`, `20261021T133054Z-8e80db5-2-5-3ad84a`, `20261021T133054Z-8e80db5-3-6-31152b` |
| routing-quality | 1,024 workers, full replica of the index | simulated wait from arrival to the start of prefill, longest | 1.2 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-3-12-f4d8b3`, `20261021T133054Z-8e80db5-1-10-779f1a`, `20261021T133054Z-8e80db5-2-11-049c55` |
| routing-quality | 1,024 workers, cells | simulated wait from arrival to the start of prefill, longest | 8.1 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-1-13-b829e2`, `20261021T133052Z-8e80db5-2-14-7cfdc6`, `20261021T133052Z-8e80db5-3-15-c3e895` |
| routing-quality | 1,024 workers, cairn | simulated wait from arrival to the start of prefill, longest | 1.5 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-16-20da5b`, `20261021T133052Z-8e80db5-2-17-ba9b2a`, `20261021T133052Z-8e80db5-3-18-88947c` |
| routing-quality | 1,024 workers, oracle | simulated wait from arrival to the start of prefill, longest | 2.5 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-19-4a3dd2`, `20261021T133052Z-8e80db5-3-21-b7442d`, `20261021T133054Z-8e80db5-2-20-d6fcb0` |
| routing-quality | 256 workers | length of the compressed replay, the same for every policy (requests arrive until then) | 11.0 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-3-3-0ad5b7`, `20261021T133052Z-8e80db5-1-1-75dd70`, `20261021T133052Z-8e80db5-2-2-6a74bc` |
| routing-quality | 1,024 workers | length of the compressed replay, the same for every policy (requests arrive until then) | 2.7 s (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-1-4d7003`, `20261021T133052Z-8e80db5-2-2-2f2652`, `20261021T133052Z-8e80db5-3-3-5c9fc4` |
<!-- results:routing-quality:all:end -->

What the trace itself allows:

<!-- results:trace:begin -->
| Experiment | Setting | Metric | Value | Mode | Source |
|---|---|---|---|---|---|
| trace | every block ever computed cached on every worker at once | reuse ceiling | 0.570 | computed from the trace | trace `traces/mooncake/mooncake_trace.jsonl` (SHA-256 `b434f1816a70…`) |
| trace | requests starting with one of the 3 most common first blocks | share of requests | 99.9% | computed from the trace | trace `traces/mooncake/mooncake_trace.jsonl` (SHA-256 `b434f1816a70…`) |
| trace | the same requests as the tool-and-agent trace of the Mooncake team's later release | requests whose output length matches, in order | 23,608 of 23,608 | computed from the traces | trace `traces/mooncake/mooncake_trace.jsonl` (SHA-256 `b434f1816a70…`), trace `traces/mooncake/toolagent_trace.jsonl` (SHA-256 `48a2db1a13d3…`) |
| trace | reuse from blocks that at least 1% of requests contain | share of input tokens | 0.350 | computed from the trace | trace `traces/mooncake/mooncake_trace.jsonl` (SHA-256 `b434f1816a70…`) |
| trace | conversation trace of the same release: every block ever computed cached on every worker at once | reuse ceiling | 0.373 | computed from the trace | trace `traces/mooncake/conversation_trace.jsonl` (SHA-256 `b8cbb061a852…`) |
| trace | conversation trace of the same release: reuse from blocks that at least 1% of requests contain | share of input tokens | 0.043 | computed from the trace | trace `traces/mooncake/conversation_trace.jsonl` (SHA-256 `b8cbb061a852…`) |
<!-- results:trace:end -->

Three results stand out. First, the sharded index loses nothing: on every
fleet size, Cairn's routing quality is that of a full copy of the index on
every router. Second, on this agent traffic and with the default routing
score the gain from routing by cache is small:
on the smaller fleets Cairn, the full replica and the oracle reuse a little
more than random routing, and on the two largest fleets no index-based policy
reuses more than random, and some reuse less, while median time to first
token is higher for all of them (requests queue at the workers that hold
their prefixes, and Cairn's also wait for its index lookups). On the
256-worker fleet even the oracle reuses less than random. Evictions do not
explain it: with caches that never evict it still does, and with reuse
alone in the score it reuses more than random routing
([below](#what-limits-routing-by-cache-on-the-mooncake-traces)). Third, cells (independent
groups of workers) reach the highest reuse on the largest fleets, by sending
each prefix to few workers, but they overload those workers: at every fleet
size some requests waited longer than the whole compressed replay lasts (the
rows of the longest wait and of the replay's length), so their backlog kept
growing while requests arrived, and cells' waits and times to first token
measure that overload, not a latency to compare with the other policies.

The index does not explain the small gains, since the full copy and the
oracle gain about as little as Cairn. The trace is
agent traffic: almost every request begins with one of three system
prompts, which every worker soon holds whatever the routing, and 0.350 of
its input tokens are reusable from blocks that at least 1% of requests
contain, against a ceiling of 0.570 (the trace rows above). The rest of its
reuse is shared more narrowly, mostly by requests extending earlier ones,
and a router gets it only by sending such a request to the worker that
served the earlier one. Three things can keep a router from it. First, the replay: one fast enough to load the
fleet compresses the trace, and on the largest fleets most requests
extending an earlier one arrive before it has finished, so there is
nothing cached to route to yet; on fleets of 16 workers or fewer few do
(`analysis/turn_timing.py` estimates this per configuration from the trace
and the cost model). Second, the cache size: even the oracle stays well
below the ceiling on the smaller fleets, where compression is mild, which
evictions from GPU-sized caches would explain. The Mooncake paper's own
analysis of this trace, with one cache shared by every request, finds a
hit ratio of 34% for 1,000 of its 512-token blocks (512,000 tokens, close
to one worker's cache here) and 55% for 50,000 (Qin et al., "Mooncake",
arXiv:2407.00079, section 4.2). Third, the load: Cairn, the full copy and
the oracle weigh a worker's queued tokens against the prefill it would
save, so at 70% load they send some requests away from the worker holding
their prefix. Two later sweeps varied the cache and the score: the weight
on queued tokens turned out to limit Cairn more than the cache does
([below](#what-limits-routing-by-cache-on-the-mooncake-traces)).

The slower first token is waiting, not computing, which the means show
where the medians cannot: a request's time to first token is its wait from
arrival to the start of its prefill plus the prefill itself, so the means
of the two parts add up exactly to the mean time to first token (medians do
not add up), and the tables show the means beside the medians.
These rows are the mean over the seeds of each run's mean, so they add up in
the table too (each value is rounded on its own, so a shown wait can differ
from the sum of its shown parts by 0.1 ms). Cairn, the full copy and the
oracle have a higher mean wait than random routing at every fleet size, and
least-loaded routing, which ignores the cache, the lowest of all, while the
mean prefill time (the mean time to first token less the mean wait) is about
the same for every policy. The tables also split each run's mean wait at the
routing decision, into routing time (arrival to the decision) and queueing
(the decision to the start of prefill, which includes the simulated hop to
the chosen worker). Every
policy but Cairn decides the moment a request arrives, so its routing time
is zero and its whole wait is queueing. Cairn's routing time is the
simulated round trips to the index shards, a few milliseconds at every
fleet size. On fleets of up to 256 workers most of Cairn's extra wait over
random routing is queueing; on 1,024 workers, where every policy but cells queues
briefly, its routing time is nearly as large as its extra queueing, and
its queueing is no higher than the full copy's, so there its extra wait over
the full copy is routing time. Smaller fleets
replay the trace more slowly and show a small gain for cache-aware routing;
none keeps the trace's own timing. Larger claims about routing quality need a
workload with more per-conversation reuse and its timing intact.

### A workload whose reuse belongs to single conversations

The `conversations` workload is that test. Many long conversations each open
with one of a few short shared system prompts and then a long private
context, so most reusable tokens belong to a single conversation; turns
follow each other a think time after the previous answer, so a later turn
always finds its history computed. It is a case built to favour routing by
cache, and its parameters (contexts of 2,048 to 8,192 tokens, a mean of 8
turns, a 5 s think time) were chosen, not measured from real traffic: it
shows what routing by cache can gain when reuse is private, not how common
such traffic is. Nor was it expected to separate the sharded index from a
full copy of it, which hold the same entries. Everything about a conversation is drawn
when it starts, so every policy run with one seed sees the same
conversations. The rules are those of the trace runs: every policy, the
calibrated cost model, the index, routers and network of the runs above,
three seeds, and the start rate chosen so the offered load with nothing
cached is 70% of the fleet's slots, measured with `cairn-sim workload` on
each configuration (`scripts/routing_quality_configs.py --workload
conversations`; the measured workload is in each configuration's comments).

<!-- results:routing-quality-conversations:begin -->
| Experiment | Setting | Metric | Value | Mode | Source |
|---|---|---|---|---|---|
| routing-quality-conversations | 16 workers, random | reuse ratio | 0.094 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-1-021811`, `20261209T155101Z-e20a02f-2-2-935639`, `20261209T155101Z-e20a02f-3-3-1c133b` |
| routing-quality-conversations | 16 workers, cairn | reuse ratio | 0.594 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155131Z-e20a02f-1-16-547014`, `20261209T155131Z-e20a02f-2-17-ebc8a0`, `20261209T155131Z-e20a02f-3-18-14fa51` |
| routing-quality-conversations | 16 workers, oracle | reuse ratio | 0.655 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155137Z-e20a02f-1-19-52bcb4`, `20261209T155138Z-e20a02f-2-20-4c8eb9`, `20261209T155139Z-e20a02f-3-21-9a7c36` |
| routing-quality-conversations | 256 workers, random | reuse ratio | 0.036 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T135903Z-e20a02f-1-1-54e120`, `20261209T135903Z-e20a02f-2-2-a65c91`, `20261209T135903Z-e20a02f-3-3-cc4b28` |
| routing-quality-conversations | 256 workers, full replica of the index | reuse ratio | 0.256 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T140912Z-e20a02f-1-10-514488`, `20261209T140913Z-e20a02f-2-11-14b4a8`, `20261209T140913Z-e20a02f-3-12-3133b2` |
| routing-quality-conversations | 256 workers, cairn | reuse ratio | 0.255 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T145403Z-e20a02f-1-16-dfc1f4`, `20261209T145805Z-e20a02f-2-17-53389a`, `20261209T145913Z-e20a02f-3-18-f0b7fe` |
| routing-quality-conversations | 256 workers, oracle | reuse ratio | 0.463 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T145959Z-e20a02f-1-19-6bfcdf`, `20261209T150036Z-e20a02f-2-20-1f884e`, `20261209T150457Z-e20a02f-3-21-592732` |
| routing-quality-conversations | 16 workers, random | simulated time to first token, median | 209 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-1-021811`, `20261209T155101Z-e20a02f-2-2-935639`, `20261209T155101Z-e20a02f-3-3-1c133b` |
| routing-quality-conversations | 16 workers, cairn | simulated time to first token, median | 40 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155131Z-e20a02f-1-16-547014`, `20261209T155131Z-e20a02f-2-17-ebc8a0`, `20261209T155131Z-e20a02f-3-18-14fa51` |
| routing-quality-conversations | 256 workers, random | simulated time to first token, median | 217 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T135903Z-e20a02f-1-1-54e120`, `20261209T135903Z-e20a02f-2-2-a65c91`, `20261209T135903Z-e20a02f-3-3-cc4b28` |
| routing-quality-conversations | 256 workers, cairn | simulated time to first token, median | 174 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T145403Z-e20a02f-1-16-dfc1f4`, `20261209T145805Z-e20a02f-2-17-53389a`, `20261209T145913Z-e20a02f-3-18-f0b7fe` |
| routing-quality-conversations | 256 workers, cairn | index false negatives | 0.0000 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T145403Z-e20a02f-1-16-dfc1f4`, `20261209T145805Z-e20a02f-2-17-53389a`, `20261209T145913Z-e20a02f-3-18-f0b7fe` |
| routing-quality-conversations | 256 workers, cairn | false-positive reuse | 0.0012 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T145403Z-e20a02f-1-16-dfc1f4`, `20261209T145805Z-e20a02f-2-17-53389a`, `20261209T145913Z-e20a02f-3-18-f0b7fe` |
<!-- results:routing-quality-conversations:end -->

Every policy, fleet size and measure:

<!-- results:routing-quality-conversations:all:begin -->
| Experiment | Setting | Metric | Value | Mode | Source |
|---|---|---|---|---|---|
| routing-quality-conversations | 16 workers, random | reuse ratio | 0.094 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-1-021811`, `20261209T155101Z-e20a02f-2-2-935639`, `20261209T155101Z-e20a02f-3-3-1c133b` |
| routing-quality-conversations | 16 workers, least-loaded | reuse ratio | 0.090 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-4-016c16`, `20261209T155101Z-e20a02f-2-5-b0c4dd`, `20261209T155101Z-e20a02f-3-6-7d7996` |
| routing-quality-conversations | 16 workers, approximate per-router view | reuse ratio | 0.187 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-7-d69cfb`, `20261209T155101Z-e20a02f-2-8-0424a3`, `20261209T155101Z-e20a02f-3-9-c02a33` |
| routing-quality-conversations | 16 workers, full replica of the index | reuse ratio | 0.599 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-10-600edf`, `20261209T155101Z-e20a02f-2-11-2d3db3`, `20261209T155101Z-e20a02f-3-12-3dd02a` |
| routing-quality-conversations | 16 workers, cells | reuse ratio | 0.309 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155130Z-e20a02f-1-13-c8335b`, `20261209T155131Z-e20a02f-2-14-1a84d3`, `20261209T155131Z-e20a02f-3-15-d6b274` |
| routing-quality-conversations | 16 workers, cairn | reuse ratio | 0.594 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155131Z-e20a02f-1-16-547014`, `20261209T155131Z-e20a02f-2-17-ebc8a0`, `20261209T155131Z-e20a02f-3-18-14fa51` |
| routing-quality-conversations | 16 workers, oracle | reuse ratio | 0.655 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155137Z-e20a02f-1-19-52bcb4`, `20261209T155138Z-e20a02f-2-20-4c8eb9`, `20261209T155139Z-e20a02f-3-21-9a7c36` |
| routing-quality-conversations | 64 workers, random | reuse ratio | 0.047 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-1-969c12`, `20261209T154142Z-e20a02f-2-2-910763`, `20261209T154142Z-e20a02f-3-3-6ae169` |
| routing-quality-conversations | 64 workers, least-loaded | reuse ratio | 0.047 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-4-4c5ef3`, `20261209T154142Z-e20a02f-2-5-d274c2`, `20261209T154142Z-e20a02f-3-6-b41c5a` |
| routing-quality-conversations | 64 workers, approximate per-router view | reuse ratio | 0.136 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-7-1ede65`, `20261209T154142Z-e20a02f-2-8-ed64ab`, `20261209T154142Z-e20a02f-3-9-3f57bb` |
| routing-quality-conversations | 64 workers, full replica of the index | reuse ratio | 0.394 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-10-fdaec7`, `20261209T154142Z-e20a02f-2-11-8cd50f`, `20261209T154142Z-e20a02f-3-12-e68b90` |
| routing-quality-conversations | 64 workers, cells | reuse ratio | 0.255 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154349Z-e20a02f-1-13-23dbb0`, `20261209T154350Z-e20a02f-2-14-97927a`, `20261209T154352Z-e20a02f-3-15-e7c109` |
| routing-quality-conversations | 64 workers, cairn | reuse ratio | 0.396 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154352Z-e20a02f-1-16-007b13`, `20261209T154354Z-e20a02f-2-17-427a05`, `20261209T154355Z-e20a02f-3-18-51d539` |
| routing-quality-conversations | 64 workers, oracle | reuse ratio | 0.559 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154425Z-e20a02f-1-19-b96e88`, `20261209T154426Z-e20a02f-2-20-210cc6`, `20261209T154433Z-e20a02f-3-21-f9da27` |
| routing-quality-conversations | 256 workers, random | reuse ratio | 0.036 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T135903Z-e20a02f-1-1-54e120`, `20261209T135903Z-e20a02f-2-2-a65c91`, `20261209T135903Z-e20a02f-3-3-cc4b28` |
| routing-quality-conversations | 256 workers, least-loaded | reuse ratio | 0.036 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T135903Z-e20a02f-1-4-90dd9a`, `20261209T135903Z-e20a02f-2-5-bd6a93`, `20261209T135903Z-e20a02f-3-6-f4fb34` |
| routing-quality-conversations | 256 workers, approximate per-router view | reuse ratio | 0.091 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T140846Z-e20a02f-1-7-94b188`, `20261209T140847Z-e20a02f-2-8-46e0c2`, `20261209T140905Z-e20a02f-3-9-f03b9a` |
| routing-quality-conversations | 256 workers, full replica of the index | reuse ratio | 0.256 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T140912Z-e20a02f-1-10-514488`, `20261209T140913Z-e20a02f-2-11-14b4a8`, `20261209T140913Z-e20a02f-3-12-3133b2` |
| routing-quality-conversations | 256 workers, cells | reuse ratio | 0.189 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T142133Z-e20a02f-1-13-64600e`, `20261209T142152Z-e20a02f-2-14-cbc77d`, `20261209T142217Z-e20a02f-3-15-ccc05b` |
| routing-quality-conversations | 256 workers, cairn | reuse ratio | 0.255 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T145403Z-e20a02f-1-16-dfc1f4`, `20261209T145805Z-e20a02f-2-17-53389a`, `20261209T145913Z-e20a02f-3-18-f0b7fe` |
| routing-quality-conversations | 256 workers, oracle | reuse ratio | 0.463 (median of 3) | simulation, cost model calibrated on vLLM | `20261209T145959Z-e20a02f-1-19-6bfcdf`, `20261209T150036Z-e20a02f-2-20-1f884e`, `20261209T150457Z-e20a02f-3-21-592732` |
| routing-quality-conversations | 16 workers, random | simulated time to first token, median | 209 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-1-021811`, `20261209T155101Z-e20a02f-2-2-935639`, `20261209T155101Z-e20a02f-3-3-1c133b` |
| routing-quality-conversations | 16 workers, least-loaded | simulated time to first token, median | 196 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-4-016c16`, `20261209T155101Z-e20a02f-2-5-b0c4dd`, `20261209T155101Z-e20a02f-3-6-7d7996` |
| routing-quality-conversations | 16 workers, approximate per-router view | simulated time to first token, median | 181 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-7-d69cfb`, `20261209T155101Z-e20a02f-2-8-0424a3`, `20261209T155101Z-e20a02f-3-9-c02a33` |
| routing-quality-conversations | 16 workers, full replica of the index | simulated time to first token, median | 30 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-10-600edf`, `20261209T155101Z-e20a02f-2-11-2d3db3`, `20261209T155101Z-e20a02f-3-12-3dd02a` |
| routing-quality-conversations | 16 workers, cells | simulated time to first token, median | 8,454 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155130Z-e20a02f-1-13-c8335b`, `20261209T155131Z-e20a02f-2-14-1a84d3`, `20261209T155131Z-e20a02f-3-15-d6b274` |
| routing-quality-conversations | 16 workers, cairn | simulated time to first token, median | 40 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155131Z-e20a02f-1-16-547014`, `20261209T155131Z-e20a02f-2-17-ebc8a0`, `20261209T155131Z-e20a02f-3-18-14fa51` |
| routing-quality-conversations | 16 workers, oracle | simulated time to first token, median | 26 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155137Z-e20a02f-1-19-52bcb4`, `20261209T155138Z-e20a02f-2-20-4c8eb9`, `20261209T155139Z-e20a02f-3-21-9a7c36` |
| routing-quality-conversations | 64 workers, random | simulated time to first token, median | 216 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-1-969c12`, `20261209T154142Z-e20a02f-2-2-910763`, `20261209T154142Z-e20a02f-3-3-6ae169` |
| routing-quality-conversations | 64 workers, least-loaded | simulated time to first token, median | 205 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-4-4c5ef3`, `20261209T154142Z-e20a02f-2-5-d274c2`, `20261209T154142Z-e20a02f-3-6-b41c5a` |
| routing-quality-conversations | 64 workers, approximate per-router view | simulated time to first token, median | 193 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-7-1ede65`, `20261209T154142Z-e20a02f-2-8-ed64ab`, `20261209T154142Z-e20a02f-3-9-3f57bb` |
| routing-quality-conversations | 64 workers, full replica of the index | simulated time to first token, median | 132 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-10-fdaec7`, `20261209T154142Z-e20a02f-2-11-8cd50f`, `20261209T154142Z-e20a02f-3-12-e68b90` |
| routing-quality-conversations | 64 workers, cells | simulated time to first token, median | 9,186 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154349Z-e20a02f-1-13-23dbb0`, `20261209T154350Z-e20a02f-2-14-97927a`, `20261209T154352Z-e20a02f-3-15-e7c109` |
| routing-quality-conversations | 64 workers, cairn | simulated time to first token, median | 135 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154352Z-e20a02f-1-16-007b13`, `20261209T154354Z-e20a02f-2-17-427a05`, `20261209T154355Z-e20a02f-3-18-51d539` |
| routing-quality-conversations | 64 workers, oracle | simulated time to first token, median | 67 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154425Z-e20a02f-1-19-b96e88`, `20261209T154426Z-e20a02f-2-20-210cc6`, `20261209T154433Z-e20a02f-3-21-f9da27` |
| routing-quality-conversations | 256 workers, random | simulated time to first token, median | 217 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T135903Z-e20a02f-1-1-54e120`, `20261209T135903Z-e20a02f-2-2-a65c91`, `20261209T135903Z-e20a02f-3-3-cc4b28` |
| routing-quality-conversations | 256 workers, least-loaded | simulated time to first token, median | 205 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T135903Z-e20a02f-1-4-90dd9a`, `20261209T135903Z-e20a02f-2-5-bd6a93`, `20261209T135903Z-e20a02f-3-6-f4fb34` |
| routing-quality-conversations | 256 workers, approximate per-router view | simulated time to first token, median | 203 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T140846Z-e20a02f-1-7-94b188`, `20261209T140847Z-e20a02f-2-8-46e0c2`, `20261209T140905Z-e20a02f-3-9-f03b9a` |
| routing-quality-conversations | 256 workers, full replica of the index | simulated time to first token, median | 170 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T140912Z-e20a02f-1-10-514488`, `20261209T140913Z-e20a02f-2-11-14b4a8`, `20261209T140913Z-e20a02f-3-12-3133b2` |
| routing-quality-conversations | 256 workers, cells | simulated time to first token, median | 9,358 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T142133Z-e20a02f-1-13-64600e`, `20261209T142152Z-e20a02f-2-14-cbc77d`, `20261209T142217Z-e20a02f-3-15-ccc05b` |
| routing-quality-conversations | 256 workers, cairn | simulated time to first token, median | 174 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T145403Z-e20a02f-1-16-dfc1f4`, `20261209T145805Z-e20a02f-2-17-53389a`, `20261209T145913Z-e20a02f-3-18-f0b7fe` |
| routing-quality-conversations | 256 workers, oracle | simulated time to first token, median | 110 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T145959Z-e20a02f-1-19-6bfcdf`, `20261209T150036Z-e20a02f-2-20-1f884e`, `20261209T150457Z-e20a02f-3-21-592732` |
| routing-quality-conversations | 16 workers, random | simulated time to first token, 99th percentile | 851 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-1-021811`, `20261209T155101Z-e20a02f-2-2-935639`, `20261209T155101Z-e20a02f-3-3-1c133b` |
| routing-quality-conversations | 16 workers, least-loaded | simulated time to first token, 99th percentile | 509 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-4-016c16`, `20261209T155101Z-e20a02f-2-5-b0c4dd`, `20261209T155101Z-e20a02f-3-6-7d7996` |
| routing-quality-conversations | 16 workers, approximate per-router view | simulated time to first token, 99th percentile | 508 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-7-d69cfb`, `20261209T155101Z-e20a02f-2-8-0424a3`, `20261209T155101Z-e20a02f-3-9-c02a33` |
| routing-quality-conversations | 16 workers, full replica of the index | simulated time to first token, 99th percentile | 425 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-10-600edf`, `20261209T155101Z-e20a02f-2-11-2d3db3`, `20261209T155101Z-e20a02f-3-12-3dd02a` |
| routing-quality-conversations | 16 workers, cells | simulated time to first token, 99th percentile | 17,394 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155130Z-e20a02f-1-13-c8335b`, `20261209T155131Z-e20a02f-2-14-1a84d3`, `20261209T155131Z-e20a02f-3-15-d6b274` |
| routing-quality-conversations | 16 workers, cairn | simulated time to first token, 99th percentile | 431 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155131Z-e20a02f-1-16-547014`, `20261209T155131Z-e20a02f-2-17-ebc8a0`, `20261209T155131Z-e20a02f-3-18-14fa51` |
| routing-quality-conversations | 16 workers, oracle | simulated time to first token, 99th percentile | 397 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155137Z-e20a02f-1-19-52bcb4`, `20261209T155138Z-e20a02f-2-20-4c8eb9`, `20261209T155139Z-e20a02f-3-21-9a7c36` |
| routing-quality-conversations | 64 workers, random | simulated time to first token, 99th percentile | 813 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-1-969c12`, `20261209T154142Z-e20a02f-2-2-910763`, `20261209T154142Z-e20a02f-3-3-6ae169` |
| routing-quality-conversations | 64 workers, least-loaded | simulated time to first token, 99th percentile | 516 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-4-4c5ef3`, `20261209T154142Z-e20a02f-2-5-d274c2`, `20261209T154142Z-e20a02f-3-6-b41c5a` |
| routing-quality-conversations | 64 workers, approximate per-router view | simulated time to first token, 99th percentile | 522 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-7-1ede65`, `20261209T154142Z-e20a02f-2-8-ed64ab`, `20261209T154142Z-e20a02f-3-9-3f57bb` |
| routing-quality-conversations | 64 workers, full replica of the index | simulated time to first token, 99th percentile | 484 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-10-fdaec7`, `20261209T154142Z-e20a02f-2-11-8cd50f`, `20261209T154142Z-e20a02f-3-12-e68b90` |
| routing-quality-conversations | 64 workers, cells | simulated time to first token, 99th percentile | 19,065 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154349Z-e20a02f-1-13-23dbb0`, `20261209T154350Z-e20a02f-2-14-97927a`, `20261209T154352Z-e20a02f-3-15-e7c109` |
| routing-quality-conversations | 64 workers, cairn | simulated time to first token, 99th percentile | 493 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154352Z-e20a02f-1-16-007b13`, `20261209T154354Z-e20a02f-2-17-427a05`, `20261209T154355Z-e20a02f-3-18-51d539` |
| routing-quality-conversations | 64 workers, oracle | simulated time to first token, 99th percentile | 430 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154425Z-e20a02f-1-19-b96e88`, `20261209T154426Z-e20a02f-2-20-210cc6`, `20261209T154433Z-e20a02f-3-21-f9da27` |
| routing-quality-conversations | 256 workers, random | simulated time to first token, 99th percentile | 847 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T135903Z-e20a02f-1-1-54e120`, `20261209T135903Z-e20a02f-2-2-a65c91`, `20261209T135903Z-e20a02f-3-3-cc4b28` |
| routing-quality-conversations | 256 workers, least-loaded | simulated time to first token, 99th percentile | 517 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T135903Z-e20a02f-1-4-90dd9a`, `20261209T135903Z-e20a02f-2-5-bd6a93`, `20261209T135903Z-e20a02f-3-6-f4fb34` |
| routing-quality-conversations | 256 workers, approximate per-router view | simulated time to first token, 99th percentile | 539 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T140846Z-e20a02f-1-7-94b188`, `20261209T140847Z-e20a02f-2-8-46e0c2`, `20261209T140905Z-e20a02f-3-9-f03b9a` |
| routing-quality-conversations | 256 workers, full replica of the index | simulated time to first token, 99th percentile | 515 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T140912Z-e20a02f-1-10-514488`, `20261209T140913Z-e20a02f-2-11-14b4a8`, `20261209T140913Z-e20a02f-3-12-3133b2` |
| routing-quality-conversations | 256 workers, cells | simulated time to first token, 99th percentile | 18,115 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T142133Z-e20a02f-1-13-64600e`, `20261209T142152Z-e20a02f-2-14-cbc77d`, `20261209T142217Z-e20a02f-3-15-ccc05b` |
| routing-quality-conversations | 256 workers, cairn | simulated time to first token, 99th percentile | 523 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T145403Z-e20a02f-1-16-dfc1f4`, `20261209T145805Z-e20a02f-2-17-53389a`, `20261209T145913Z-e20a02f-3-18-f0b7fe` |
| routing-quality-conversations | 256 workers, oracle | simulated time to first token, 99th percentile | 449 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261209T145959Z-e20a02f-1-19-6bfcdf`, `20261209T150036Z-e20a02f-2-20-1f884e`, `20261209T150457Z-e20a02f-3-21-592732` |
| routing-quality-conversations | 16 workers, random | simulated time to first token, mean over seeds of each run's mean | 236.4 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-1-021811`, `20261209T155101Z-e20a02f-2-2-935639`, `20261209T155101Z-e20a02f-3-3-1c133b` |
| routing-quality-conversations | 16 workers, least-loaded | simulated time to first token, mean over seeds of each run's mean | 208.2 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-4-016c16`, `20261209T155101Z-e20a02f-2-5-b0c4dd`, `20261209T155101Z-e20a02f-3-6-7d7996` |
| routing-quality-conversations | 16 workers, approximate per-router view | simulated time to first token, mean over seeds of each run's mean | 188.9 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-7-d69cfb`, `20261209T155101Z-e20a02f-2-8-0424a3`, `20261209T155101Z-e20a02f-3-9-c02a33` |
| routing-quality-conversations | 16 workers, full replica of the index | simulated time to first token, mean over seeds of each run's mean | 97.8 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-10-600edf`, `20261209T155101Z-e20a02f-2-11-2d3db3`, `20261209T155101Z-e20a02f-3-12-3dd02a` |
| routing-quality-conversations | 16 workers, cells | simulated time to first token, mean over seeds of each run's mean | 9,788.6 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155130Z-e20a02f-1-13-c8335b`, `20261209T155131Z-e20a02f-2-14-1a84d3`, `20261209T155131Z-e20a02f-3-15-d6b274` |
| routing-quality-conversations | 16 workers, cairn | simulated time to first token, mean over seeds of each run's mean | 104.4 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155131Z-e20a02f-1-16-547014`, `20261209T155131Z-e20a02f-2-17-ebc8a0`, `20261209T155131Z-e20a02f-3-18-14fa51` |
| routing-quality-conversations | 16 workers, oracle | simulated time to first token, mean over seeds of each run's mean | 85.2 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155137Z-e20a02f-1-19-52bcb4`, `20261209T155138Z-e20a02f-2-20-4c8eb9`, `20261209T155139Z-e20a02f-3-21-9a7c36` |
| routing-quality-conversations | 64 workers, random | simulated time to first token, mean over seeds of each run's mean | 248.2 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-1-969c12`, `20261209T154142Z-e20a02f-2-2-910763`, `20261209T154142Z-e20a02f-3-3-6ae169` |
| routing-quality-conversations | 64 workers, least-loaded | simulated time to first token, mean over seeds of each run's mean | 219.7 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-4-4c5ef3`, `20261209T154142Z-e20a02f-2-5-d274c2`, `20261209T154142Z-e20a02f-3-6-b41c5a` |
| routing-quality-conversations | 64 workers, approximate per-router view | simulated time to first token, mean over seeds of each run's mean | 204.3 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-7-1ede65`, `20261209T154142Z-e20a02f-2-8-ed64ab`, `20261209T154142Z-e20a02f-3-9-3f57bb` |
| routing-quality-conversations | 64 workers, full replica of the index | simulated time to first token, mean over seeds of each run's mean | 145.3 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-10-fdaec7`, `20261209T154142Z-e20a02f-2-11-8cd50f`, `20261209T154142Z-e20a02f-3-12-e68b90` |
| routing-quality-conversations | 64 workers, cells | simulated time to first token, mean over seeds of each run's mean | 10,149.7 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154349Z-e20a02f-1-13-23dbb0`, `20261209T154350Z-e20a02f-2-14-97927a`, `20261209T154352Z-e20a02f-3-15-e7c109` |
| routing-quality-conversations | 64 workers, cairn | simulated time to first token, mean over seeds of each run's mean | 150.6 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154352Z-e20a02f-1-16-007b13`, `20261209T154354Z-e20a02f-2-17-427a05`, `20261209T154355Z-e20a02f-3-18-51d539` |
| routing-quality-conversations | 64 workers, oracle | simulated time to first token, mean over seeds of each run's mean | 105.6 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154425Z-e20a02f-1-19-b96e88`, `20261209T154426Z-e20a02f-2-20-210cc6`, `20261209T154433Z-e20a02f-3-21-f9da27` |
| routing-quality-conversations | 256 workers, random | simulated time to first token, mean over seeds of each run's mean | 249.9 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T135903Z-e20a02f-1-1-54e120`, `20261209T135903Z-e20a02f-2-2-a65c91`, `20261209T135903Z-e20a02f-3-3-cc4b28` |
| routing-quality-conversations | 256 workers, least-loaded | simulated time to first token, mean over seeds of each run's mean | 221.6 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T135903Z-e20a02f-1-4-90dd9a`, `20261209T135903Z-e20a02f-2-5-bd6a93`, `20261209T135903Z-e20a02f-3-6-f4fb34` |
| routing-quality-conversations | 256 workers, approximate per-router view | simulated time to first token, mean over seeds of each run's mean | 218.4 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T140846Z-e20a02f-1-7-94b188`, `20261209T140847Z-e20a02f-2-8-46e0c2`, `20261209T140905Z-e20a02f-3-9-f03b9a` |
| routing-quality-conversations | 256 workers, full replica of the index | simulated time to first token, mean over seeds of each run's mean | 177.9 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T140912Z-e20a02f-1-10-514488`, `20261209T140913Z-e20a02f-2-11-14b4a8`, `20261209T140913Z-e20a02f-3-12-3133b2` |
| routing-quality-conversations | 256 workers, cells | simulated time to first token, mean over seeds of each run's mean | 9,872.5 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T142133Z-e20a02f-1-13-64600e`, `20261209T142152Z-e20a02f-2-14-cbc77d`, `20261209T142217Z-e20a02f-3-15-ccc05b` |
| routing-quality-conversations | 256 workers, cairn | simulated time to first token, mean over seeds of each run's mean | 184.1 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T145403Z-e20a02f-1-16-dfc1f4`, `20261209T145805Z-e20a02f-2-17-53389a`, `20261209T145913Z-e20a02f-3-18-f0b7fe` |
| routing-quality-conversations | 256 workers, oracle | simulated time to first token, mean over seeds of each run's mean | 125.3 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T145959Z-e20a02f-1-19-6bfcdf`, `20261209T150036Z-e20a02f-2-20-1f884e`, `20261209T150457Z-e20a02f-3-21-592732` |
| routing-quality-conversations | 16 workers, random | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 29.3 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-1-021811`, `20261209T155101Z-e20a02f-2-2-935639`, `20261209T155101Z-e20a02f-3-3-1c133b` |
| routing-quality-conversations | 16 workers, least-loaded | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 0.7 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-4-016c16`, `20261209T155101Z-e20a02f-2-5-b0c4dd`, `20261209T155101Z-e20a02f-3-6-7d7996` |
| routing-quality-conversations | 16 workers, approximate per-router view | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 2.7 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-7-d69cfb`, `20261209T155101Z-e20a02f-2-8-0424a3`, `20261209T155101Z-e20a02f-3-9-c02a33` |
| routing-quality-conversations | 16 workers, full replica of the index | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 0.7 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-10-600edf`, `20261209T155101Z-e20a02f-2-11-2d3db3`, `20261209T155101Z-e20a02f-3-12-3dd02a` |
| routing-quality-conversations | 16 workers, cells | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 9,632.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155130Z-e20a02f-1-13-c8335b`, `20261209T155131Z-e20a02f-2-14-1a84d3`, `20261209T155131Z-e20a02f-3-15-d6b274` |
| routing-quality-conversations | 16 workers, cairn | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 6.1 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155131Z-e20a02f-1-16-547014`, `20261209T155131Z-e20a02f-2-17-ebc8a0`, `20261209T155131Z-e20a02f-3-18-14fa51` |
| routing-quality-conversations | 16 workers, oracle | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 0.3 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155137Z-e20a02f-1-19-52bcb4`, `20261209T155138Z-e20a02f-2-20-4c8eb9`, `20261209T155139Z-e20a02f-3-21-9a7c36` |
| routing-quality-conversations | 64 workers, random | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 30.4 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-1-969c12`, `20261209T154142Z-e20a02f-2-2-910763`, `20261209T154142Z-e20a02f-3-3-6ae169` |
| routing-quality-conversations | 64 workers, least-loaded | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 1.9 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-4-4c5ef3`, `20261209T154142Z-e20a02f-2-5-d274c2`, `20261209T154142Z-e20a02f-3-6-b41c5a` |
| routing-quality-conversations | 64 workers, approximate per-router view | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 6.3 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-7-1ede65`, `20261209T154142Z-e20a02f-2-8-ed64ab`, `20261209T154142Z-e20a02f-3-9-3f57bb` |
| routing-quality-conversations | 64 workers, full replica of the index | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 3.2 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-10-fdaec7`, `20261209T154142Z-e20a02f-2-11-8cd50f`, `20261209T154142Z-e20a02f-3-12-e68b90` |
| routing-quality-conversations | 64 workers, cells | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 9,982.1 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154349Z-e20a02f-1-13-23dbb0`, `20261209T154350Z-e20a02f-2-14-97927a`, `20261209T154352Z-e20a02f-3-15-e7c109` |
| routing-quality-conversations | 64 workers, cairn | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 8.4 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154352Z-e20a02f-1-16-007b13`, `20261209T154354Z-e20a02f-2-17-427a05`, `20261209T154355Z-e20a02f-3-18-51d539` |
| routing-quality-conversations | 64 workers, oracle | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 0.3 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154425Z-e20a02f-1-19-b96e88`, `20261209T154426Z-e20a02f-2-20-210cc6`, `20261209T154433Z-e20a02f-3-21-f9da27` |
| routing-quality-conversations | 256 workers, random | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 30.4 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T135903Z-e20a02f-1-1-54e120`, `20261209T135903Z-e20a02f-2-2-a65c91`, `20261209T135903Z-e20a02f-3-3-cc4b28` |
| routing-quality-conversations | 256 workers, least-loaded | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 2.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T135903Z-e20a02f-1-4-90dd9a`, `20261209T135903Z-e20a02f-2-5-bd6a93`, `20261209T135903Z-e20a02f-3-6-f4fb34` |
| routing-quality-conversations | 256 workers, approximate per-router view | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 11.2 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T140846Z-e20a02f-1-7-94b188`, `20261209T140847Z-e20a02f-2-8-46e0c2`, `20261209T140905Z-e20a02f-3-9-f03b9a` |
| routing-quality-conversations | 256 workers, full replica of the index | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 7.4 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T140912Z-e20a02f-1-10-514488`, `20261209T140913Z-e20a02f-2-11-14b4a8`, `20261209T140913Z-e20a02f-3-12-3133b2` |
| routing-quality-conversations | 256 workers, cells | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 9,693.2 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T142133Z-e20a02f-1-13-64600e`, `20261209T142152Z-e20a02f-2-14-cbc77d`, `20261209T142217Z-e20a02f-3-15-ccc05b` |
| routing-quality-conversations | 256 workers, cairn | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 13.1 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T145403Z-e20a02f-1-16-dfc1f4`, `20261209T145805Z-e20a02f-2-17-53389a`, `20261209T145913Z-e20a02f-3-18-f0b7fe` |
| routing-quality-conversations | 256 workers, oracle | simulated wait from arrival to the start of prefill, mean over seeds of each run's mean | 0.3 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T145959Z-e20a02f-1-19-6bfcdf`, `20261209T150036Z-e20a02f-2-20-1f884e`, `20261209T150457Z-e20a02f-3-21-592732` |
| routing-quality-conversations | 16 workers, random | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-1-021811`, `20261209T155101Z-e20a02f-2-2-935639`, `20261209T155101Z-e20a02f-3-3-1c133b` |
| routing-quality-conversations | 16 workers, least-loaded | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-4-016c16`, `20261209T155101Z-e20a02f-2-5-b0c4dd`, `20261209T155101Z-e20a02f-3-6-7d7996` |
| routing-quality-conversations | 16 workers, approximate per-router view | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-7-d69cfb`, `20261209T155101Z-e20a02f-2-8-0424a3`, `20261209T155101Z-e20a02f-3-9-c02a33` |
| routing-quality-conversations | 16 workers, full replica of the index | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-10-600edf`, `20261209T155101Z-e20a02f-2-11-2d3db3`, `20261209T155101Z-e20a02f-3-12-3dd02a` |
| routing-quality-conversations | 16 workers, cells | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155130Z-e20a02f-1-13-c8335b`, `20261209T155131Z-e20a02f-2-14-1a84d3`, `20261209T155131Z-e20a02f-3-15-d6b274` |
| routing-quality-conversations | 16 workers, cairn | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 5.3 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155131Z-e20a02f-1-16-547014`, `20261209T155131Z-e20a02f-2-17-ebc8a0`, `20261209T155131Z-e20a02f-3-18-14fa51` |
| routing-quality-conversations | 16 workers, oracle | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155137Z-e20a02f-1-19-52bcb4`, `20261209T155138Z-e20a02f-2-20-4c8eb9`, `20261209T155139Z-e20a02f-3-21-9a7c36` |
| routing-quality-conversations | 64 workers, random | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-1-969c12`, `20261209T154142Z-e20a02f-2-2-910763`, `20261209T154142Z-e20a02f-3-3-6ae169` |
| routing-quality-conversations | 64 workers, least-loaded | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-4-4c5ef3`, `20261209T154142Z-e20a02f-2-5-d274c2`, `20261209T154142Z-e20a02f-3-6-b41c5a` |
| routing-quality-conversations | 64 workers, approximate per-router view | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-7-1ede65`, `20261209T154142Z-e20a02f-2-8-ed64ab`, `20261209T154142Z-e20a02f-3-9-3f57bb` |
| routing-quality-conversations | 64 workers, full replica of the index | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-10-fdaec7`, `20261209T154142Z-e20a02f-2-11-8cd50f`, `20261209T154142Z-e20a02f-3-12-e68b90` |
| routing-quality-conversations | 64 workers, cells | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154349Z-e20a02f-1-13-23dbb0`, `20261209T154350Z-e20a02f-2-14-97927a`, `20261209T154352Z-e20a02f-3-15-e7c109` |
| routing-quality-conversations | 64 workers, cairn | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 5.1 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154352Z-e20a02f-1-16-007b13`, `20261209T154354Z-e20a02f-2-17-427a05`, `20261209T154355Z-e20a02f-3-18-51d539` |
| routing-quality-conversations | 64 workers, oracle | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154425Z-e20a02f-1-19-b96e88`, `20261209T154426Z-e20a02f-2-20-210cc6`, `20261209T154433Z-e20a02f-3-21-f9da27` |
| routing-quality-conversations | 256 workers, random | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T135903Z-e20a02f-1-1-54e120`, `20261209T135903Z-e20a02f-2-2-a65c91`, `20261209T135903Z-e20a02f-3-3-cc4b28` |
| routing-quality-conversations | 256 workers, least-loaded | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T135903Z-e20a02f-1-4-90dd9a`, `20261209T135903Z-e20a02f-2-5-bd6a93`, `20261209T135903Z-e20a02f-3-6-f4fb34` |
| routing-quality-conversations | 256 workers, approximate per-router view | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T140846Z-e20a02f-1-7-94b188`, `20261209T140847Z-e20a02f-2-8-46e0c2`, `20261209T140905Z-e20a02f-3-9-f03b9a` |
| routing-quality-conversations | 256 workers, full replica of the index | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T140912Z-e20a02f-1-10-514488`, `20261209T140913Z-e20a02f-2-11-14b4a8`, `20261209T140913Z-e20a02f-3-12-3133b2` |
| routing-quality-conversations | 256 workers, cells | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T142133Z-e20a02f-1-13-64600e`, `20261209T142152Z-e20a02f-2-14-cbc77d`, `20261209T142217Z-e20a02f-3-15-ccc05b` |
| routing-quality-conversations | 256 workers, cairn | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 5.6 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T145403Z-e20a02f-1-16-dfc1f4`, `20261209T145805Z-e20a02f-2-17-53389a`, `20261209T145913Z-e20a02f-3-18-f0b7fe` |
| routing-quality-conversations | 256 workers, oracle | simulated routing time, arrival to the routing decision, mean over seeds of each run's mean | 0.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T145959Z-e20a02f-1-19-6bfcdf`, `20261209T150036Z-e20a02f-2-20-1f884e`, `20261209T150457Z-e20a02f-3-21-592732` |
| routing-quality-conversations | 16 workers, random | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 29.3 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-1-021811`, `20261209T155101Z-e20a02f-2-2-935639`, `20261209T155101Z-e20a02f-3-3-1c133b` |
| routing-quality-conversations | 16 workers, least-loaded | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 0.7 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-4-016c16`, `20261209T155101Z-e20a02f-2-5-b0c4dd`, `20261209T155101Z-e20a02f-3-6-7d7996` |
| routing-quality-conversations | 16 workers, approximate per-router view | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 2.7 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-7-d69cfb`, `20261209T155101Z-e20a02f-2-8-0424a3`, `20261209T155101Z-e20a02f-3-9-c02a33` |
| routing-quality-conversations | 16 workers, full replica of the index | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 0.7 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-10-600edf`, `20261209T155101Z-e20a02f-2-11-2d3db3`, `20261209T155101Z-e20a02f-3-12-3dd02a` |
| routing-quality-conversations | 16 workers, cells | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 9,632.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155130Z-e20a02f-1-13-c8335b`, `20261209T155131Z-e20a02f-2-14-1a84d3`, `20261209T155131Z-e20a02f-3-15-d6b274` |
| routing-quality-conversations | 16 workers, cairn | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 0.8 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155131Z-e20a02f-1-16-547014`, `20261209T155131Z-e20a02f-2-17-ebc8a0`, `20261209T155131Z-e20a02f-3-18-14fa51` |
| routing-quality-conversations | 16 workers, oracle | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 0.3 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T155137Z-e20a02f-1-19-52bcb4`, `20261209T155138Z-e20a02f-2-20-4c8eb9`, `20261209T155139Z-e20a02f-3-21-9a7c36` |
| routing-quality-conversations | 64 workers, random | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 30.4 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-1-969c12`, `20261209T154142Z-e20a02f-2-2-910763`, `20261209T154142Z-e20a02f-3-3-6ae169` |
| routing-quality-conversations | 64 workers, least-loaded | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 1.9 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-4-4c5ef3`, `20261209T154142Z-e20a02f-2-5-d274c2`, `20261209T154142Z-e20a02f-3-6-b41c5a` |
| routing-quality-conversations | 64 workers, approximate per-router view | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 6.3 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-7-1ede65`, `20261209T154142Z-e20a02f-2-8-ed64ab`, `20261209T154142Z-e20a02f-3-9-3f57bb` |
| routing-quality-conversations | 64 workers, full replica of the index | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 3.2 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-10-fdaec7`, `20261209T154142Z-e20a02f-2-11-8cd50f`, `20261209T154142Z-e20a02f-3-12-e68b90` |
| routing-quality-conversations | 64 workers, cells | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 9,982.1 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154349Z-e20a02f-1-13-23dbb0`, `20261209T154350Z-e20a02f-2-14-97927a`, `20261209T154352Z-e20a02f-3-15-e7c109` |
| routing-quality-conversations | 64 workers, cairn | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 3.3 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154352Z-e20a02f-1-16-007b13`, `20261209T154354Z-e20a02f-2-17-427a05`, `20261209T154355Z-e20a02f-3-18-51d539` |
| routing-quality-conversations | 64 workers, oracle | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 0.3 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T154425Z-e20a02f-1-19-b96e88`, `20261209T154426Z-e20a02f-2-20-210cc6`, `20261209T154433Z-e20a02f-3-21-f9da27` |
| routing-quality-conversations | 256 workers, random | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 30.4 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T135903Z-e20a02f-1-1-54e120`, `20261209T135903Z-e20a02f-2-2-a65c91`, `20261209T135903Z-e20a02f-3-3-cc4b28` |
| routing-quality-conversations | 256 workers, least-loaded | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 2.0 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T135903Z-e20a02f-1-4-90dd9a`, `20261209T135903Z-e20a02f-2-5-bd6a93`, `20261209T135903Z-e20a02f-3-6-f4fb34` |
| routing-quality-conversations | 256 workers, approximate per-router view | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 11.2 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T140846Z-e20a02f-1-7-94b188`, `20261209T140847Z-e20a02f-2-8-46e0c2`, `20261209T140905Z-e20a02f-3-9-f03b9a` |
| routing-quality-conversations | 256 workers, full replica of the index | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 7.4 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T140912Z-e20a02f-1-10-514488`, `20261209T140913Z-e20a02f-2-11-14b4a8`, `20261209T140913Z-e20a02f-3-12-3133b2` |
| routing-quality-conversations | 256 workers, cells | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 9,693.2 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T142133Z-e20a02f-1-13-64600e`, `20261209T142152Z-e20a02f-2-14-cbc77d`, `20261209T142217Z-e20a02f-3-15-ccc05b` |
| routing-quality-conversations | 256 workers, cairn | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 7.5 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T145403Z-e20a02f-1-16-dfc1f4`, `20261209T145805Z-e20a02f-2-17-53389a`, `20261209T145913Z-e20a02f-3-18-f0b7fe` |
| routing-quality-conversations | 256 workers, oracle | simulated queueing, routing decision to the start of prefill (includes the hop to the worker), mean over seeds of each run's mean | 0.3 ms (mean of 3) | simulation, cost model calibrated on vLLM | `20261209T145959Z-e20a02f-1-19-6bfcdf`, `20261209T150036Z-e20a02f-2-20-1f884e`, `20261209T150457Z-e20a02f-3-21-592732` |
| routing-quality-conversations | 16 workers, random | simulated wait from arrival to the start of prefill, longest | 1.3 s (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-1-021811`, `20261209T155101Z-e20a02f-2-2-935639`, `20261209T155101Z-e20a02f-3-3-1c133b` |
| routing-quality-conversations | 16 workers, least-loaded | simulated wait from arrival to the start of prefill, longest | 0.8 s (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-4-016c16`, `20261209T155101Z-e20a02f-2-5-b0c4dd`, `20261209T155101Z-e20a02f-3-6-7d7996` |
| routing-quality-conversations | 16 workers, approximate per-router view | simulated wait from arrival to the start of prefill, longest | 0.6 s (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-7-d69cfb`, `20261209T155101Z-e20a02f-2-8-0424a3`, `20261209T155101Z-e20a02f-3-9-c02a33` |
| routing-quality-conversations | 16 workers, full replica of the index | simulated wait from arrival to the start of prefill, longest | 0.5 s (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155101Z-e20a02f-1-10-600edf`, `20261209T155101Z-e20a02f-2-11-2d3db3`, `20261209T155101Z-e20a02f-3-12-3dd02a` |
| routing-quality-conversations | 16 workers, cells | simulated wait from arrival to the start of prefill, longest | 18.7 s (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155130Z-e20a02f-1-13-c8335b`, `20261209T155131Z-e20a02f-2-14-1a84d3`, `20261209T155131Z-e20a02f-3-15-d6b274` |
| routing-quality-conversations | 16 workers, cairn | simulated wait from arrival to the start of prefill, longest | 0.5 s (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155131Z-e20a02f-1-16-547014`, `20261209T155131Z-e20a02f-2-17-ebc8a0`, `20261209T155131Z-e20a02f-3-18-14fa51` |
| routing-quality-conversations | 16 workers, oracle | simulated wait from arrival to the start of prefill, longest | 0.2 s (median of 3) | simulation, cost model calibrated on vLLM | `20261209T155137Z-e20a02f-1-19-52bcb4`, `20261209T155138Z-e20a02f-2-20-4c8eb9`, `20261209T155139Z-e20a02f-3-21-9a7c36` |
| routing-quality-conversations | 64 workers, random | simulated wait from arrival to the start of prefill, longest | 1.7 s (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-1-969c12`, `20261209T154142Z-e20a02f-2-2-910763`, `20261209T154142Z-e20a02f-3-3-6ae169` |
| routing-quality-conversations | 64 workers, least-loaded | simulated wait from arrival to the start of prefill, longest | 1.2 s (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-4-4c5ef3`, `20261209T154142Z-e20a02f-2-5-d274c2`, `20261209T154142Z-e20a02f-3-6-b41c5a` |
| routing-quality-conversations | 64 workers, approximate per-router view | simulated wait from arrival to the start of prefill, longest | 0.9 s (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-7-1ede65`, `20261209T154142Z-e20a02f-2-8-ed64ab`, `20261209T154142Z-e20a02f-3-9-3f57bb` |
| routing-quality-conversations | 64 workers, full replica of the index | simulated wait from arrival to the start of prefill, longest | 0.7 s (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154142Z-e20a02f-1-10-fdaec7`, `20261209T154142Z-e20a02f-2-11-8cd50f`, `20261209T154142Z-e20a02f-3-12-e68b90` |
| routing-quality-conversations | 64 workers, cells | simulated wait from arrival to the start of prefill, longest | 20.7 s (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154349Z-e20a02f-1-13-23dbb0`, `20261209T154350Z-e20a02f-2-14-97927a`, `20261209T154352Z-e20a02f-3-15-e7c109` |
| routing-quality-conversations | 64 workers, cairn | simulated wait from arrival to the start of prefill, longest | 0.7 s (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154352Z-e20a02f-1-16-007b13`, `20261209T154354Z-e20a02f-2-17-427a05`, `20261209T154355Z-e20a02f-3-18-51d539` |
| routing-quality-conversations | 64 workers, oracle | simulated wait from arrival to the start of prefill, longest | 0.0 s (median of 3) | simulation, cost model calibrated on vLLM | `20261209T154425Z-e20a02f-1-19-b96e88`, `20261209T154426Z-e20a02f-2-20-210cc6`, `20261209T154433Z-e20a02f-3-21-f9da27` |
| routing-quality-conversations | 256 workers, random | simulated wait from arrival to the start of prefill, longest | 2.0 s (median of 3) | simulation, cost model calibrated on vLLM | `20261209T135903Z-e20a02f-1-1-54e120`, `20261209T135903Z-e20a02f-2-2-a65c91`, `20261209T135903Z-e20a02f-3-3-cc4b28` |
| routing-quality-conversations | 256 workers, least-loaded | simulated wait from arrival to the start of prefill, longest | 1.7 s (median of 3) | simulation, cost model calibrated on vLLM | `20261209T135903Z-e20a02f-1-4-90dd9a`, `20261209T135903Z-e20a02f-2-5-bd6a93`, `20261209T135903Z-e20a02f-3-6-f4fb34` |
| routing-quality-conversations | 256 workers, approximate per-router view | simulated wait from arrival to the start of prefill, longest | 0.9 s (median of 3) | simulation, cost model calibrated on vLLM | `20261209T140846Z-e20a02f-1-7-94b188`, `20261209T140847Z-e20a02f-2-8-46e0c2`, `20261209T140905Z-e20a02f-3-9-f03b9a` |
| routing-quality-conversations | 256 workers, full replica of the index | simulated wait from arrival to the start of prefill, longest | 1.0 s (median of 3) | simulation, cost model calibrated on vLLM | `20261209T140912Z-e20a02f-1-10-514488`, `20261209T140913Z-e20a02f-2-11-14b4a8`, `20261209T140913Z-e20a02f-3-12-3133b2` |
| routing-quality-conversations | 256 workers, cells | simulated wait from arrival to the start of prefill, longest | 20.6 s (median of 3) | simulation, cost model calibrated on vLLM | `20261209T142133Z-e20a02f-1-13-64600e`, `20261209T142152Z-e20a02f-2-14-cbc77d`, `20261209T142217Z-e20a02f-3-15-ccc05b` |
| routing-quality-conversations | 256 workers, cairn | simulated wait from arrival to the start of prefill, longest | 0.8 s (median of 3) | simulation, cost model calibrated on vLLM | `20261209T145403Z-e20a02f-1-16-dfc1f4`, `20261209T145805Z-e20a02f-2-17-53389a`, `20261209T145913Z-e20a02f-3-18-f0b7fe` |
| routing-quality-conversations | 256 workers, oracle | simulated wait from arrival to the start of prefill, longest | 0.3 s (median of 3) | simulation, cost model calibrated on vLLM | `20261209T145959Z-e20a02f-1-19-6bfcdf`, `20261209T150036Z-e20a02f-2-20-1f884e`, `20261209T150457Z-e20a02f-3-21-592732` |
<!-- results:routing-quality-conversations:all:end -->

Here routing by cache pays. At every fleet size, Cairn, the full copy and
the oracle reuse several times what random and least-loaded routing do, and
their median time to first token is lower than random routing's, the
opposite of the trace. The sharded index again loses nothing: Cairn's reuse
is the full copy's, and its median time to first token is close to the
full copy's, its index lookups included. The approximate per-router
view sits between random routing and the index: a conversation's turns are
spread over the routers, so each router has seen only part of it. Cells
reuse less than the index and overload the cell that the most common
system prompt maps to, so their tail times measure that overload.

Cairn and the full copy fall further short of the oracle as the fleet
grows, and the oracle's own reuse falls too. The index is not the cause:
its false negatives and false positives stay near zero (rows above). The
oracle differs from the other policies in a second way, which these runs do
not separate from the first: it reads every worker's true load, while the
routers estimate load from periodic samples and the requests they sent
themselves. Whether the gap is load estimation is not yet measured.

### What limits routing by cache on the Mooncake traces

Two of the three candidates above can be varied without changing the
replay: the cache each worker holds and the router's score. Every
cache-aware policy picks a worker with one score (`router.score`): among
the workers that would stay
within a load cap, it takes the one that minimizes the prefill tokens the
request would not reuse there plus a weight times the prefill tokens
already queued there. The cap lets no worker hold more than
⌈(1 + ε) × an even share⌉ of the outstanding requests (consistent hashing
with bounded loads). Every run above used a queue weight of 1 and
ε = 0.25; a queue weight of 0 ranks workers by reuse alone, within the cap.
Two simulated sweeps varied the cache per worker (30,000 blocks, the
GPU-sized default; 300,000; and 6,000,000, more than either trace's
distinct blocks, so that nothing is ever evicted), the queue weight (1 or
0) and the load cap (ε of 0.25 or 1) on both of the Mooncake team's
traces, under the rules of the runs above: three seeds, 70% offered load,
the calibrated cost model, and the index, routers and network of the trace
runs (`scripts/routing_quality_configs.py`; the configurations are under
`bench/configs/routing-quality-cache-size/`,
`bench/configs/routing-quality-queue-weight/` and
`bench/configs/routing-quality-conversation-trace/`). They ran on two
builds between which nothing in the simulator changed: every setting and
seed run on both gave an identical summary, and the table cites the
earlier run. Random routing ignores the score, so its rows repeat across
queue weights. Times to first token are simulated.

<!-- results:routing-score:begin -->
| Trace | Workers | Cache per worker (blocks) | Queue weight | Load cap | Policy | Reuse ratio | Time to first token, median (simulated) | Time to first token, p99 (simulated) | Source |
|---|---|---|---|---|---|---|---|---|---|
| agent | 16 | 30,000 | 1 | 0.25 | random | 0.363 (0.364; 0.362; 0.363) | 39.4 ms | 4,442.7 ms | `20261210T140201Z-dae19cf-1-1-309c2c`, `20261210T140204Z-dae19cf-2-2-6652c6`, `20261210T140207Z-dae19cf-3-3-460af1` |
| agent | 16 | 30,000 | 1 | 0.25 | cairn | 0.382 (0.381; 0.386; 0.382) | 122.9 ms | 4,274.2 ms | `20261210T140210Z-dae19cf-1-4-b68140`, `20261210T140213Z-dae19cf-2-5-ea6f2f`, `20261210T140216Z-dae19cf-3-6-a13eba` |
| agent | 16 | 30,000 | 1 | 0.25 | oracle | 0.380 (0.380; 0.377; 0.383) | 439.4 ms | 4,536.5 ms | `20261210T140219Z-dae19cf-1-7-50432c`, `20261210T140222Z-dae19cf-2-8-20dedf`, `20261210T140225Z-dae19cf-3-9-5bb3e1` |
| agent | 16 | 30,000 | 0 | 0.25 | random | 0.363 (0.364; 0.362; 0.363) | 39.4 ms | 4,442.7 ms | `20261210T140228Z-dae19cf-1-10-60d133`, `20261210T140231Z-dae19cf-2-11-6b9a2d`, `20261210T140234Z-dae19cf-3-12-5d238b` |
| agent | 16 | 30,000 | 0 | 0.25 | cairn | 0.407 (0.407; 0.409; 0.407) | 41.8 ms | 4,415.7 ms | `20261210T140237Z-dae19cf-1-13-390acf`, `20261210T140240Z-dae19cf-2-14-1dcf19`, `20261210T140243Z-dae19cf-3-15-e3777f` |
| agent | 16 | 30,000 | 0 | 0.25 | oracle | 0.394 (0.394; 0.393; 0.397) | 41.7 ms | 5,046.5 ms | `20261210T140246Z-dae19cf-1-16-466132`, `20261210T140249Z-dae19cf-2-17-ce1fbf`, `20261210T140252Z-dae19cf-3-18-7a62fe` |
| agent | 16 | 300,000 | 1 | 0.25 | random | 0.395 (0.396; 0.392; 0.395) | 38.0 ms | 4,156.6 ms | `20261210T140255Z-dae19cf-1-19-d89c89`, `20261210T140258Z-dae19cf-2-20-98bcd9`, `20261210T140301Z-dae19cf-3-21-8e54a6` |
| agent | 16 | 300,000 | 1 | 0.25 | cairn | 0.431 (0.435; 0.431; 0.430) | 101.5 ms | 3,530.5 ms | `20261210T140304Z-dae19cf-1-22-9d7389`, `20261210T140307Z-dae19cf-2-23-c6bc2a`, `20261210T140310Z-dae19cf-3-24-64b01f` |
| agent | 16 | 300,000 | 1 | 0.25 | oracle | 0.424 (0.418; 0.424; 0.427) | 415.4 ms | 4,236.1 ms | `20261210T140313Z-dae19cf-1-25-297de3`, `20261210T140316Z-dae19cf-2-26-2ee65d`, `20261210T140319Z-dae19cf-3-27-3d214e` |
| agent | 16 | 300,000 | 0 | 0.25 | random | 0.395 (0.396; 0.392; 0.395) | 38.0 ms | 4,156.6 ms | `20261210T140322Z-dae19cf-1-28-a35997`, `20261210T140325Z-dae19cf-2-29-1614e7`, `20261210T140328Z-dae19cf-3-30-6e9c3a` |
| agent | 16 | 300,000 | 0 | 0.25 | cairn | 0.464 (0.464; 0.468; 0.461) | 41.5 ms | 3,575.6 ms | `20261210T140331Z-dae19cf-1-31-6e9f02`, `20261210T140334Z-dae19cf-2-32-e70adb`, `20261210T140337Z-dae19cf-3-33-ba54de` |
| agent | 16 | 300,000 | 0 | 0.25 | oracle | 0.460 (0.460; 0.454; 0.461) | 45.3 ms | 3,954.7 ms | `20261210T140340Z-dae19cf-1-34-77e48f`, `20261210T140343Z-dae19cf-2-35-d17fb7`, `20261210T140346Z-dae19cf-3-36-460c65` |
| agent | 16 | 6,000,000 | 1 | 0.25 | random | 0.396 (0.396; 0.393; 0.396) | 37.9 ms | 4,155.2 ms | `20261210T140349Z-dae19cf-1-37-4196cc`, `20261210T140352Z-dae19cf-2-38-4dc346`, `20261210T140355Z-dae19cf-3-39-a7781d` |
| agent | 16 | 6,000,000 | 1 | 0.25 | cairn | 0.431 (0.431; 0.434; 0.431) | 102.0 ms | 3,569.1 ms | `20261210T140358Z-dae19cf-1-40-54d93c`, `20261210T140401Z-dae19cf-2-41-738004`, `20261210T140404Z-dae19cf-3-42-5307bc` |
| agent | 16 | 6,000,000 | 1 | 0.25 | oracle | 0.426 (0.419; 0.426; 0.428) | 423.1 ms | 4,236.1 ms | `20261210T140407Z-dae19cf-1-43-dd431f`, `20261210T140410Z-dae19cf-2-44-1c85d6`, `20261210T140413Z-dae19cf-3-45-e87c34` |
| agent | 16 | 6,000,000 | 0 | 0.25 | random | 0.396 (0.396; 0.393; 0.396) | 37.9 ms | 4,155.2 ms | `20261210T140416Z-dae19cf-1-46-7131d8`, `20261210T140419Z-dae19cf-2-47-25bc45`, `20261210T140422Z-dae19cf-3-48-dea980` |
| agent | 16 | 6,000,000 | 0 | 0.25 | cairn | 0.466 (0.465; 0.467; 0.466) | 41.5 ms | 3,584.6 ms | `20261210T140425Z-dae19cf-1-49-36553b`, `20261210T140428Z-dae19cf-2-50-0f97a3`, `20261210T140431Z-dae19cf-3-51-2b8fbb` |
| agent | 16 | 6,000,000 | 0 | 0.25 | oracle | 0.460 (0.460; 0.456; 0.462) | 46.2 ms | 4,012.7 ms | `20261210T140434Z-dae19cf-1-52-e0ab47`, `20261210T140437Z-dae19cf-2-53-253184`, `20261210T140440Z-dae19cf-3-54-a27a92` |
| agent | 16 | 6,000,000 | 0 | 1 | cairn | 0.457 (0.457; 0.456; 0.460) | 8,952.0 ms | 49,402.0 ms | `20261210T192034Z-cbff0c7-1-7-cf4d52`, `20261210T192037Z-cbff0c7-2-8-3ad46d`, `20261210T192040Z-cbff0c7-3-9-839a07` |
| agent | 16 | 6,000,000 | 0 | 1 | oracle | 0.452 (0.451; 0.452; 0.453) | 9,700.7 ms | 49,455.7 ms | `20261210T192043Z-cbff0c7-1-10-f7af50`, `20261210T192046Z-cbff0c7-2-11-6a5fc0`, `20261210T192049Z-cbff0c7-3-12-924a10` |
| agent | 64 | 30,000 | 1 | 0.25 | random | 0.359 (0.359; 0.357; 0.359) | 40.1 ms | 6,600.3 ms | `20261210T191545Z-cbff0c7-1-1-7f807e`, `20261210T191548Z-cbff0c7-2-2-898b9b`, `20261210T191551Z-cbff0c7-3-3-a0d949` |
| agent | 64 | 30,000 | 1 | 0.25 | cairn | 0.385 (0.385; 0.385; 0.386) | 150.5 ms | 4,076.8 ms | `20261210T191554Z-cbff0c7-1-4-d78627`, `20261210T191557Z-cbff0c7-2-5-ac6de9`, `20261210T191600Z-cbff0c7-3-6-10ae72` |
| agent | 64 | 30,000 | 1 | 0.25 | oracle | 0.381 (0.380; 0.382; 0.381) | 620.4 ms | 4,627.6 ms | `20261210T191603Z-cbff0c7-1-7-13db89`, `20261210T191606Z-cbff0c7-2-8-34a7a6`, `20261210T191609Z-cbff0c7-3-9-e8b9bc` |
| agent | 64 | 30,000 | 0 | 0.25 | random | 0.359 (0.359; 0.357; 0.359) | 40.1 ms | 6,600.3 ms | `20261210T191612Z-cbff0c7-1-10-d252fd`, `20261210T191615Z-cbff0c7-2-11-c60e83`, `20261210T191618Z-cbff0c7-3-12-4056ec` |
| agent | 64 | 30,000 | 0 | 0.25 | cairn | 0.402 (0.401; 0.402; 0.406) | 52.1 ms | 4,537.9 ms | `20261210T191621Z-cbff0c7-1-13-12f188`, `20261210T191624Z-cbff0c7-2-14-2d0936`, `20261210T191627Z-cbff0c7-3-15-e5c70d` |
| agent | 64 | 30,000 | 0 | 0.25 | oracle | 0.386 (0.386; 0.386; 0.385) | 122.3 ms | 6,072.8 ms | `20261210T191630Z-cbff0c7-1-16-223a55`, `20261210T191633Z-cbff0c7-2-17-3ccf49`, `20261210T191636Z-cbff0c7-3-18-da0815` |
| agent | 64 | 6,000,000 | 1 | 0.25 | random | 0.366 (0.366; 0.365; 0.367) | 38.7 ms | 4,373.2 ms | `20261210T191639Z-cbff0c7-1-19-2953d5`, `20261210T191642Z-cbff0c7-2-20-030607`, `20261210T191645Z-cbff0c7-3-21-efc864` |
| agent | 64 | 6,000,000 | 1 | 0.25 | cairn | 0.394 (0.395; 0.393; 0.394) | 145.9 ms | 3,980.0 ms | `20261210T191648Z-cbff0c7-1-22-4fcf1b`, `20261210T191651Z-cbff0c7-2-23-c365a2`, `20261210T191654Z-cbff0c7-3-24-1c5f68` |
| agent | 64 | 6,000,000 | 1 | 0.25 | oracle | 0.389 (0.392; 0.389; 0.385) | 620.7 ms | 4,568.8 ms | `20261210T191657Z-cbff0c7-1-25-8758c8`, `20261210T191700Z-cbff0c7-2-26-dc6394`, `20261210T191703Z-cbff0c7-3-27-63f05f` |
| agent | 64 | 6,000,000 | 0 | 0.25 | random | 0.366 (0.366; 0.365; 0.367) | 38.7 ms | 4,373.2 ms | `20261210T191706Z-cbff0c7-1-28-ed5b7b`, `20261210T191709Z-cbff0c7-2-29-75bc46`, `20261210T191712Z-cbff0c7-3-30-9c71be` |
| agent | 64 | 6,000,000 | 0 | 0.25 | cairn | 0.416 (0.424; 0.416; 0.416) | 50.4 ms | 3,986.9 ms | `20261210T191715Z-cbff0c7-1-31-b19ac6`, `20261210T191718Z-cbff0c7-2-32-43e627`, `20261210T191721Z-cbff0c7-3-33-96cc71` |
| agent | 64 | 6,000,000 | 0 | 0.25 | oracle | 0.404 (0.404; 0.402; 0.404) | 141.4 ms | 5,092.0 ms | `20261210T191724Z-cbff0c7-1-34-bd5efb`, `20261210T191727Z-cbff0c7-2-35-0eb004`, `20261210T191730Z-cbff0c7-3-36-235eed` |
| agent | 256 | 30,000 | 1 | 0.25 | random | 0.356 (0.356; 0.356; 0.356) | 37.4 ms | 4,403.2 ms | `20261210T140107Z-dae19cf-1-1-b37574`, `20261210T140110Z-dae19cf-2-2-06da02`, `20261210T140113Z-dae19cf-3-3-2cfc03` |
| agent | 256 | 30,000 | 1 | 0.25 | cairn | 0.352 (0.350; 0.355; 0.352) | 91.8 ms | 4,359.6 ms | `20261210T140116Z-dae19cf-1-4-1c675d`, `20261210T140119Z-dae19cf-2-5-e71988`, `20261210T140122Z-dae19cf-3-6-a23d26` |
| agent | 256 | 30,000 | 1 | 0.25 | oracle | 0.335 (0.335; 0.336; 0.333) | 295.0 ms | 4,786.6 ms | `20261210T140125Z-dae19cf-1-7-5d94c6`, `20261210T140128Z-dae19cf-2-8-7f8422`, `20261210T140131Z-dae19cf-3-9-ecd33b` |
| agent | 256 | 30,000 | 0 | 0.25 | random | 0.356 (0.356; 0.356; 0.356) | 37.4 ms | 4,403.2 ms | `20261210T191518Z-cbff0c7-1-10-d79f98`, `20261210T191521Z-cbff0c7-2-11-ea15b0`, `20261210T191524Z-cbff0c7-3-12-e987f8` |
| agent | 256 | 30,000 | 0 | 0.25 | cairn | 0.375 (0.376; 0.375; 0.372) | 78.2 ms | 4,772.5 ms | `20261210T191527Z-cbff0c7-1-13-030d91`, `20261210T191530Z-cbff0c7-2-14-f818ab`, `20261210T191533Z-cbff0c7-3-15-19ff39` |
| agent | 256 | 30,000 | 0 | 0.25 | oracle | 0.373 (0.369; 0.374; 0.373) | 68.8 ms | 5,421.5 ms | `20261210T191536Z-cbff0c7-1-16-b2fac2`, `20261210T191539Z-cbff0c7-2-17-2dfb61`, `20261210T191542Z-cbff0c7-3-18-05ebcf` |
| agent | 256 | 6,000,000 | 1 | 0.25 | random | 0.358 (0.358; 0.358; 0.357) | 37.1 ms | 4,403.2 ms | `20261210T140134Z-dae19cf-1-10-2cbd6c`, `20261210T140137Z-dae19cf-2-11-94fab4`, `20261210T140140Z-dae19cf-3-12-59e9e3` |
| agent | 256 | 6,000,000 | 1 | 0.25 | cairn | 0.353 (0.350; 0.355; 0.353) | 89.0 ms | 4,330.2 ms | `20261210T140143Z-dae19cf-1-13-a0c76f`, `20261210T140146Z-dae19cf-2-14-6a7dbe`, `20261210T140149Z-dae19cf-3-15-34b9ec` |
| agent | 256 | 6,000,000 | 1 | 0.25 | oracle | 0.335 (0.335; 0.336; 0.333) | 295.0 ms | 4,786.6 ms | `20261210T140152Z-dae19cf-1-16-cb41ff`, `20261210T140155Z-dae19cf-2-17-e3d690`, `20261210T140158Z-dae19cf-3-18-70cf3a` |
| conversation | 16 | 30,000 | 1 | 0.25 | random | 0.055 (0.058; 0.055; 0.055) | 223.3 ms | 7,734.5 ms | `20261210T140443Z-dae19cf-1-1-6b1e91`, `20261210T140446Z-dae19cf-2-2-0d1ef1`, `20261210T140449Z-dae19cf-3-3-a3c314` |
| conversation | 16 | 30,000 | 1 | 0.25 | least loaded | 0.056 (0.056; 0.058; 0.054) | 166.1 ms | 7,517.3 ms | `20261210T140452Z-dae19cf-1-4-7280cc`, `20261210T140455Z-dae19cf-2-5-63e182`, `20261210T140458Z-dae19cf-3-6-435f64` |
| conversation | 16 | 30,000 | 1 | 0.25 | approximate | 0.061 (0.061; 0.060; 0.062) | 295.7 ms | 7,925.7 ms | `20261210T140501Z-dae19cf-1-7-6a3b86`, `20261210T140504Z-dae19cf-2-8-d5731f`, `20261210T140507Z-dae19cf-3-9-d0e0f0` |
| conversation | 16 | 30,000 | 1 | 0.25 | cells | 0.051 (0.051; 0.050; 0.054) | 189,229.4 ms | 309,818.7 ms | `20261210T140519Z-dae19cf-1-13-6807ae`, `20261210T140522Z-dae19cf-2-14-b9bb28`, `20261210T140525Z-dae19cf-3-15-92f255` |
| conversation | 16 | 30,000 | 1 | 0.25 | full replica | 0.074 (0.073; 0.074; 0.075) | 283.0 ms | 7,516.8 ms | `20261210T140510Z-dae19cf-1-10-be2595`, `20261210T140513Z-dae19cf-2-11-86758f`, `20261210T140516Z-dae19cf-3-12-29f8ee` |
| conversation | 16 | 30,000 | 1 | 0.25 | cairn | 0.077 (0.077; 0.077; 0.084) | 269.1 ms | 7,520.9 ms | `20261210T140528Z-dae19cf-1-16-c100d0`, `20261210T140531Z-dae19cf-2-17-0ea32d`, `20261210T140534Z-dae19cf-3-18-cccc99` |
| conversation | 16 | 30,000 | 1 | 0.25 | oracle | 0.073 (0.074; 0.072; 0.073) | 575.0 ms | 7,904.5 ms | `20261210T140537Z-dae19cf-1-19-f9e769`, `20261210T140540Z-dae19cf-2-20-f08915`, `20261210T140543Z-dae19cf-3-21-ff1f9b` |
| conversation | 16 | 30,000 | 0 | 0.25 | random | 0.055 (0.058; 0.055; 0.055) | 223.3 ms | 7,734.5 ms | `20261210T191800Z-cbff0c7-1-10-e0246c`, `20261210T191803Z-cbff0c7-2-11-dac8b7`, `20261210T191806Z-cbff0c7-3-12-d33341` |
| conversation | 16 | 30,000 | 0 | 0.25 | cairn | 0.090 (0.090; 0.087; 0.092) | 554.6 ms | 8,070.4 ms | `20261210T191809Z-cbff0c7-1-13-edd335`, `20261210T191812Z-cbff0c7-2-14-fa621d`, `20261210T191815Z-cbff0c7-3-15-f1ae0a` |
| conversation | 16 | 30,000 | 0 | 0.25 | oracle | 0.086 (0.086; 0.085; 0.087) | 1,967.3 ms | 9,979.1 ms | `20261210T191818Z-cbff0c7-1-16-2f62e5`, `20261210T191821Z-cbff0c7-2-17-b957cb`, `20261210T191824Z-cbff0c7-3-18-116d6b` |
| conversation | 16 | 300,000 | 1 | 0.25 | random | 0.098 (0.098; 0.095; 0.100) | 185.7 ms | 7,407.0 ms | `20261210T140546Z-dae19cf-1-1-1b0dcb`, `20261210T140549Z-dae19cf-2-2-b092ca`, `20261210T140552Z-dae19cf-3-3-601e65` |
| conversation | 16 | 300,000 | 1 | 0.25 | cairn | 0.150 (0.150; 0.148; 0.151) | 223.6 ms | 6,794.0 ms | `20261210T140555Z-dae19cf-1-4-15399c`, `20261210T140558Z-dae19cf-2-5-724896`, `20261210T140601Z-dae19cf-3-6-c83d6d` |
| conversation | 16 | 300,000 | 1 | 0.25 | oracle | 0.143 (0.140; 0.143; 0.143) | 548.9 ms | 7,122.4 ms | `20261210T140604Z-dae19cf-1-7-e611e1`, `20261210T140608Z-dae19cf-2-8-3c8dd2`, `20261210T140611Z-dae19cf-3-9-a195be` |
| conversation | 16 | 300,000 | 0 | 0.25 | random | 0.098 (0.098; 0.095; 0.100) | 185.7 ms | 7,407.0 ms | `20261210T191854Z-cbff0c7-1-28-83d4aa`, `20261210T191857Z-cbff0c7-2-29-f95e73`, `20261210T191900Z-cbff0c7-3-30-89f425` |
| conversation | 16 | 300,000 | 0 | 0.25 | cairn | 0.191 (0.186; 0.193; 0.191) | 232.6 ms | 7,143.9 ms | `20261210T191903Z-cbff0c7-1-31-8e4cc3`, `20261210T191906Z-cbff0c7-2-32-a2f41d`, `20261210T191909Z-cbff0c7-3-33-2fb324` |
| conversation | 16 | 300,000 | 0 | 0.25 | oracle | 0.185 (0.188; 0.185; 0.181) | 991.1 ms | 7,819.1 ms | `20261210T191912Z-cbff0c7-1-34-898b7e`, `20261210T191915Z-cbff0c7-2-35-8f4bab`, `20261210T191918Z-cbff0c7-3-36-b95a87` |
| conversation | 16 | 6,000,000 | 1 | 0.25 | random | 0.101 (0.101; 0.097; 0.101) | 185.0 ms | 7,407.0 ms | `20261210T140614Z-dae19cf-1-10-529c18`, `20261210T140617Z-dae19cf-2-11-56ada4`, `20261210T140620Z-dae19cf-3-12-1c87cb` |
| conversation | 16 | 6,000,000 | 1 | 0.25 | cairn | 0.152 (0.152; 0.152; 0.150) | 219.0 ms | 6,782.1 ms | `20261210T140623Z-dae19cf-1-13-9ce62e`, `20261210T140626Z-dae19cf-2-14-78aec0`, `20261210T140629Z-dae19cf-3-15-c23c58` |
| conversation | 16 | 6,000,000 | 1 | 0.25 | oracle | 0.142 (0.145; 0.142; 0.142) | 535.8 ms | 7,288.8 ms | `20261210T140632Z-dae19cf-1-16-d7dc1b`, `20261210T140635Z-dae19cf-2-17-b6c345`, `20261210T140638Z-dae19cf-3-18-5a18d8` |
| conversation | 16 | 6,000,000 | 0 | 0.25 | random | 0.101 (0.101; 0.097; 0.101) | 185.0 ms | 7,407.0 ms | `20261210T191949Z-cbff0c7-1-46-074d32`, `20261210T191952Z-cbff0c7-2-47-13b195`, `20261210T191955Z-cbff0c7-3-48-e61ad1` |
| conversation | 16 | 6,000,000 | 0 | 0.25 | cairn | 0.197 (0.197; 0.192; 0.202) | 224.1 ms | 6,839.9 ms | `20261210T191958Z-cbff0c7-1-49-92121b`, `20261210T192001Z-cbff0c7-2-50-3765ef`, `20261210T192004Z-cbff0c7-3-51-1e8b1a` |
| conversation | 16 | 6,000,000 | 0 | 0.25 | oracle | 0.187 (0.195; 0.186; 0.187) | 933.9 ms | 7,632.7 ms | `20261210T192007Z-cbff0c7-1-52-a5183c`, `20261210T192010Z-cbff0c7-2-53-4249ac`, `20261210T192013Z-cbff0c7-3-54-306e30` |
| conversation | 16 | 6,000,000 | 0 | 1 | cairn | 0.178 (0.178; 0.178; 0.177) | 32,580.9 ms | 58,453.5 ms | `20261210T192110Z-cbff0c7-1-7-0be246`, `20261210T192113Z-cbff0c7-2-8-cebbad`, `20261210T192116Z-cbff0c7-3-9-b445ef` |
| conversation | 16 | 6,000,000 | 0 | 1 | oracle | 0.180 (0.175; 0.180; 0.180) | 32,870.9 ms | 59,550.6 ms | `20261210T192119Z-cbff0c7-1-10-5b938a`, `20261210T192122Z-cbff0c7-2-11-0f6d0d`, `20261210T192125Z-cbff0c7-3-12-cc8a0e` |
<!-- results:routing-score:end -->

On the agent trace the queue weight limits Cairn more than the cache does.
Ranking by reuse alone raised Cairn's reuse ratio on 16 workers from 0.382
to 0.407 with GPU-sized caches (0.431 to 0.466 with no eviction), on 64
workers from 0.385 to 0.402, and on 256 workers from 0.352, below random
routing's 0.356, to 0.375, above it. So the finding above that on the
largest fleets no index-based policy reuses more than random routing holds
for the default weight, not for routing by cache as such; these runs
repeat it at the default weight on 256 workers. A larger cache helped less.
On 16 workers it raised every policy's reuse, random routing's too (0.363
to 0.396), and Cairn's lead over random routing from 0.019 to 0.036 at
300,000 blocks, and no further with no eviction (0.035); on 64 workers it
moved that lead by less than 0.002 (0.026 to 0.028), and on 256 workers
Cairn stayed just below random routing at both sizes. Even with neither limit Cairn reached 0.466 of the
trace's 0.570 ceiling. Whether the compressed replay accounts for the rest
was not tested.

The queue weight also moves the time to first token, and not only one
way. These runs repeat the slower median first token reported above at
the default weight (Cairn's 122.9 ms against random routing's 39.4 ms on 16
workers). Ranking by reuse alone brought Cairn's median to within 3 ms of
random routing's on 16 workers (41.8 ms against 39.4 ms) and within 12 ms
on 64 (52.1 ms against 40.1 ms, from 150.5 ms), and lowered it less on 256
(91.8 ms to 78.2 ms, against 37.4 ms). But it raised Cairn's 99th percentile on 64 workers (4,076.8 ms to 4,537.9
ms, still below random routing's 6,600.3 ms) and on 256 (4,359.6 ms to
4,772.5 ms, above random routing's 4,403.2 ms), and on the conversation
trace with GPU-sized caches it doubled Cairn's median (269.1 ms to 554.6
ms). A lower queue weight buys reuse with tail latency, not for free.

Loosening the load cap did not help. With a queue weight of 0, no eviction
and 16 workers, ε = 1 lowered Cairn's reuse on both traces (0.466 to 0.457
on the agent trace, 0.197 to 0.178 on the conversation trace) and raised
its median time to first token from milliseconds to seconds (41.5 ms to
8,952.0 ms; 224.1 ms to 32,580.9 ms): the cap is what keeps routing by
cache from overloading workers. Why reuse fell as well was not measured.

On the conversation trace both limits matter. These runs cover 16 workers
only (replayed fast enough to load larger fleets, most of its next turns
would arrive before the turn they continue had finished; see "Not yet
measured"). With GPU-sized caches and the default score, Cairn reused 0.077
and random routing 0.055, and Cairn again matched the full copy (0.074).
A cache of 300,000 blocks raised them to 0.150 and 0.098, and ranking by
reuse alone raised Cairn's further, to 0.191 (0.197 with no eviction),
about twice random routing's 0.101; even so, that is about half of the
trace's 0.373 ceiling. The replay compresses the gaps between a
conversation's turns, so a next turn finds its history evicted less often
than it would in a real fleet at this load: with GPU-sized caches these
numbers are upper bounds for real traffic.

### Index designs with reuse alone in the score

The index designs above were compared with the default score, whose weight
on queued work turned out to limit routing more than the cache did. One
simulated sweep compared them again with reuse alone in the score (queue
weight 0) and with the default (1): random routing, the approximate
per-router view, a full copy of the index in every router, Cairn's sharded
index and the oracle, on the agent trace at 16, 64 and 256 workers and on
the conversation trace at 16 workers with 30,000 and 300,000 blocks per
worker. Everything else is as in the sweeps above: three seeds, 70%
offered load, the calibrated cost model, a load cap of 0.25
(`bench/configs/routing-quality-index-designs/`,
`bench/configs/routing-quality-conversation-trace/n16-index-designs.yaml`).
Times to first token are simulated.

<!-- results:index-designs:begin -->
| Trace | Workers | Cache per worker (blocks) | Queue weight | Policy | Reuse ratio | Time to first token, median (simulated) | Source |
|---|---|---|---|---|---|---|---|
| agent | 16 | 30,000 | 0 | random | 0.363 (0.364; 0.362; 0.363) | 39.4 ms | `20261211T031722Z-079fa12-1-16-808f3d`, `20261211T031726Z-079fa12-2-17-a7fd04`, `20261211T031729Z-079fa12-3-18-a3b34d` |
| agent | 16 | 30,000 | 0 | approximate | 0.373 (0.371; 0.375; 0.373) | 40.7 ms | `20261211T031732Z-079fa12-1-19-44af50`, `20261211T031735Z-079fa12-2-20-01ab4a`, `20261211T031738Z-079fa12-3-21-e39523` |
| agent | 16 | 30,000 | 0 | full replica | 0.402 (0.399; 0.403; 0.402) | 35.7 ms | `20261211T031741Z-079fa12-1-22-f4daea`, `20261211T031744Z-079fa12-2-23-803702`, `20261211T031747Z-079fa12-3-24-118e9f` |
| agent | 16 | 30,000 | 0 | cairn | 0.407 (0.407; 0.409; 0.407) | 41.8 ms | `20261211T031750Z-079fa12-1-25-8f3fa3`, `20261211T031753Z-079fa12-2-26-68c967`, `20261211T031756Z-079fa12-3-27-e36905` |
| agent | 16 | 30,000 | 0 | oracle | 0.394 (0.394; 0.393; 0.397) | 41.7 ms | `20261211T031759Z-079fa12-1-28-a47183`, `20261211T031802Z-079fa12-2-29-c8c4dd`, `20261211T031805Z-079fa12-3-30-2ae795` |
| agent | 16 | 30,000 | 1 | random | 0.363 (0.364; 0.362; 0.363) | 39.4 ms | `20261211T031637Z-079fa12-1-1-4572c6`, `20261211T031640Z-079fa12-2-2-559916`, `20261211T031643Z-079fa12-3-3-a0e2e8` |
| agent | 16 | 30,000 | 1 | approximate | 0.372 (0.373; 0.368; 0.372) | 94.4 ms | `20261211T031646Z-079fa12-1-4-f81956`, `20261211T031649Z-079fa12-2-5-d5544e`, `20261211T031652Z-079fa12-3-6-f11536` |
| agent | 16 | 30,000 | 1 | full replica | 0.378 (0.382; 0.377; 0.378) | 93.7 ms | `20261211T031655Z-079fa12-1-7-f3795a`, `20261211T031658Z-079fa12-2-8-18ee19`, `20261211T031701Z-079fa12-3-9-025666` |
| agent | 16 | 30,000 | 1 | cairn | 0.382 (0.381; 0.386; 0.382) | 122.9 ms | `20261211T031704Z-079fa12-1-10-4b4b00`, `20261211T031707Z-079fa12-2-11-4c8598`, `20261211T031710Z-079fa12-3-12-ea36f5` |
| agent | 16 | 30,000 | 1 | oracle | 0.380 (0.380; 0.377; 0.383) | 439.4 ms | `20261211T031713Z-079fa12-1-13-acf2ed`, `20261211T031716Z-079fa12-2-14-274aa3`, `20261211T031719Z-079fa12-3-15-3acde5` |
| agent | 64 | 30,000 | 0 | random | 0.359 (0.359; 0.357; 0.359) | 40.1 ms | `20261211T031104Z-079fa12-1-16-abd8ec`, `20261211T031107Z-079fa12-2-17-4d6b74`, `20261211T031110Z-079fa12-3-18-3ef661` |
| agent | 64 | 30,000 | 0 | approximate | 0.372 (0.369; 0.372; 0.372) | 54.1 ms | `20261211T031113Z-079fa12-1-19-259a25`, `20261211T031116Z-079fa12-2-20-124b60`, `20261211T031119Z-079fa12-3-21-9025d2` |
| agent | 64 | 30,000 | 0 | full replica | 0.404 (0.404; 0.406; 0.402) | 49.3 ms | `20261211T031122Z-079fa12-1-22-b559be`, `20261211T031125Z-079fa12-2-23-0b34b9`, `20261211T031128Z-079fa12-3-24-bbdd07` |
| agent | 64 | 30,000 | 0 | cairn | 0.402 (0.401; 0.402; 0.406) | 52.1 ms | `20261211T031131Z-079fa12-1-25-f98121`, `20261211T031134Z-079fa12-2-26-5acb86`, `20261211T031137Z-079fa12-3-27-9a1511` |
| agent | 64 | 30,000 | 0 | oracle | 0.386 (0.386; 0.386; 0.385) | 122.3 ms | `20261211T031140Z-079fa12-1-28-ae74d6`, `20261211T031143Z-079fa12-2-29-e3ad11`, `20261211T031146Z-079fa12-3-30-67993d` |
| agent | 64 | 30,000 | 1 | random | 0.359 (0.359; 0.357; 0.359) | 40.1 ms | `20261211T031019Z-079fa12-1-1-5c5737`, `20261211T031022Z-079fa12-2-2-daf59e`, `20261211T031025Z-079fa12-3-3-668014` |
| agent | 64 | 30,000 | 1 | approximate | 0.368 (0.368; 0.367; 0.373) | 121.6 ms | `20261211T031028Z-079fa12-1-4-f91c77`, `20261211T031031Z-079fa12-2-5-6acad1`, `20261211T031034Z-079fa12-3-6-923a93` |
| agent | 64 | 30,000 | 1 | full replica | 0.383 (0.382; 0.384; 0.383) | 109.8 ms | `20261211T031037Z-079fa12-1-7-990527`, `20261211T031040Z-079fa12-2-8-8f1218`, `20261211T031043Z-079fa12-3-9-5d08c6` |
| agent | 64 | 30,000 | 1 | cairn | 0.385 (0.385; 0.385; 0.386) | 150.5 ms | `20261211T031046Z-079fa12-1-10-e0173b`, `20261211T031049Z-079fa12-2-11-b10e2a`, `20261211T031052Z-079fa12-3-12-be1ca6` |
| agent | 64 | 30,000 | 1 | oracle | 0.381 (0.380; 0.382; 0.381) | 620.4 ms | `20261211T031055Z-079fa12-1-13-8ebc97`, `20261211T031058Z-079fa12-2-14-41e3fa`, `20261211T031101Z-079fa12-3-15-2cc98b` |
| agent | 256 | 30,000 | 0 | random | 0.356 (0.356; 0.356; 0.356) | 37.4 ms | `20261211T030933Z-079fa12-1-16-f63eba`, `20261211T030936Z-079fa12-2-17-5be409`, `20261211T030939Z-079fa12-3-18-9ef104` |
| agent | 256 | 30,000 | 0 | approximate | 0.361 (0.360; 0.361; 0.362) | 75.1 ms | `20261211T030942Z-079fa12-1-19-4549b4`, `20261211T030945Z-079fa12-2-20-4beccc`, `20261211T030948Z-079fa12-3-21-ced792` |
| agent | 256 | 30,000 | 0 | full replica | 0.374 (0.373; 0.374; 0.374) | 73.0 ms | `20261211T030951Z-079fa12-1-22-abd8a3`, `20261211T030954Z-079fa12-2-23-2398b1`, `20261211T030957Z-079fa12-3-24-bcdf13` |
| agent | 256 | 30,000 | 0 | cairn | 0.375 (0.376; 0.375; 0.372) | 78.2 ms | `20261211T031000Z-079fa12-1-25-97f5fe`, `20261211T031003Z-079fa12-2-26-5f42a5`, `20261211T031006Z-079fa12-3-27-369a85` |
| agent | 256 | 30,000 | 0 | oracle | 0.373 (0.369; 0.374; 0.373) | 68.8 ms | `20261211T031010Z-079fa12-1-28-a9ce7e`, `20261211T031013Z-079fa12-2-29-16e71d`, `20261211T031016Z-079fa12-3-30-60fb1f` |
| agent | 256 | 30,000 | 1 | random | 0.356 (0.356; 0.356; 0.356) | 37.4 ms | `20261211T030848Z-079fa12-1-1-b837b1`, `20261211T030851Z-079fa12-2-2-0a5ca4`, `20261211T030854Z-079fa12-3-3-b69ade` |
| agent | 256 | 30,000 | 1 | approximate | 0.339 (0.339; 0.341; 0.338) | 95.0 ms | `20261211T030857Z-079fa12-1-4-f778e8`, `20261211T030900Z-079fa12-2-5-cbf0f6`, `20261211T030903Z-079fa12-3-6-bbff09` |
| agent | 256 | 30,000 | 1 | full replica | 0.353 (0.353; 0.352; 0.354) | 84.6 ms | `20261211T030906Z-079fa12-1-7-6b3e73`, `20261211T030909Z-079fa12-2-8-21ab26`, `20261211T030912Z-079fa12-3-9-f34db0` |
| agent | 256 | 30,000 | 1 | cairn | 0.352 (0.350; 0.355; 0.352) | 91.8 ms | `20261211T030915Z-079fa12-1-10-9d03c0`, `20261211T030918Z-079fa12-2-11-9df414`, `20261211T030921Z-079fa12-3-12-582dcc` |
| agent | 256 | 30,000 | 1 | oracle | 0.335 (0.335; 0.336; 0.333) | 295.0 ms | `20261211T030924Z-079fa12-1-13-453d19`, `20261211T030927Z-079fa12-2-14-c49e3a`, `20261211T030930Z-079fa12-3-15-7407e7` |
| conversation | 16 | 30,000 | 0 | random | 0.055 (0.058; 0.055; 0.055) | 223.3 ms | `20261211T031234Z-079fa12-1-16-e0246c`, `20261211T031237Z-079fa12-2-17-dac8b7`, `20261211T031240Z-079fa12-3-18-d33341` |
| conversation | 16 | 30,000 | 0 | approximate | 0.065 (0.066; 0.063; 0.065) | 621.5 ms | `20261211T031243Z-079fa12-1-19-7a6e9a`, `20261211T031246Z-079fa12-2-20-5829aa`, `20261211T031249Z-079fa12-3-21-307f69` |
| conversation | 16 | 30,000 | 0 | full replica | 0.093 (0.091; 0.093; 0.093) | 599.5 ms | `20261211T031252Z-079fa12-1-22-7ce894`, `20261211T031255Z-079fa12-2-23-d7822b`, `20261211T031258Z-079fa12-3-24-803ba7` |
| conversation | 16 | 30,000 | 0 | cairn | 0.090 (0.090; 0.087; 0.092) | 554.6 ms | `20261211T031301Z-079fa12-1-25-edd335`, `20261211T031304Z-079fa12-2-26-fa621d`, `20261211T031307Z-079fa12-3-27-f1ae0a` |
| conversation | 16 | 30,000 | 0 | oracle | 0.086 (0.086; 0.085; 0.087) | 1,967.3 ms | `20261211T031310Z-079fa12-1-28-2f62e5`, `20261211T031313Z-079fa12-2-29-b957cb`, `20261211T031316Z-079fa12-3-30-116d6b` |
| conversation | 16 | 30,000 | 1 | random | 0.055 (0.058; 0.055; 0.055) | 223.3 ms | `20261211T031149Z-079fa12-1-1-6b1e91`, `20261211T031152Z-079fa12-2-2-0d1ef1`, `20261211T031155Z-079fa12-3-3-a3c314` |
| conversation | 16 | 30,000 | 1 | approximate | 0.061 (0.061; 0.060; 0.062) | 295.7 ms | `20261211T031158Z-079fa12-1-4-6a3b86`, `20261211T031201Z-079fa12-2-5-d5731f`, `20261211T031204Z-079fa12-3-6-d0e0f0` |
| conversation | 16 | 30,000 | 1 | full replica | 0.074 (0.073; 0.074; 0.075) | 283.0 ms | `20261211T031207Z-079fa12-1-7-be2595`, `20261211T031210Z-079fa12-2-8-86758f`, `20261211T031213Z-079fa12-3-9-29f8ee` |
| conversation | 16 | 30,000 | 1 | cairn | 0.077 (0.077; 0.077; 0.084) | 269.1 ms | `20261211T031216Z-079fa12-1-10-c100d0`, `20261211T031219Z-079fa12-2-11-0ea32d`, `20261211T031222Z-079fa12-3-12-cccc99` |
| conversation | 16 | 30,000 | 1 | oracle | 0.073 (0.074; 0.072; 0.073) | 575.0 ms | `20261211T031225Z-079fa12-1-13-f9e769`, `20261211T031228Z-079fa12-2-14-f08915`, `20261211T031231Z-079fa12-3-15-ff1f9b` |
| conversation | 16 | 300,000 | 0 | random | 0.098 (0.098; 0.095; 0.100) | 185.7 ms | `20261211T031404Z-079fa12-1-46-83d4aa`, `20261211T031407Z-079fa12-2-47-f95e73`, `20261211T031410Z-079fa12-3-48-89f425` |
| conversation | 16 | 300,000 | 0 | approximate | 0.134 (0.140; 0.134; 0.131) | 361.3 ms | `20261211T031413Z-079fa12-1-49-242a4b`, `20261211T031416Z-079fa12-2-50-e29e11`, `20261211T031419Z-079fa12-3-51-e062e8` |
| conversation | 16 | 300,000 | 0 | full replica | 0.199 (0.205; 0.196; 0.199) | 239.3 ms | `20261211T031422Z-079fa12-1-52-00bf61`, `20261211T031425Z-079fa12-2-53-a69c32`, `20261211T031428Z-079fa12-3-54-ac20b4` |
| conversation | 16 | 300,000 | 0 | cairn | 0.191 (0.186; 0.193; 0.191) | 232.6 ms | `20261211T031431Z-079fa12-1-55-8e4cc3`, `20261211T031434Z-079fa12-2-56-a2f41d`, `20261211T031437Z-079fa12-3-57-2fb324` |
| conversation | 16 | 300,000 | 0 | oracle | 0.185 (0.188; 0.185; 0.181) | 991.1 ms | `20261211T031440Z-079fa12-1-58-898b7e`, `20261211T031443Z-079fa12-2-59-8f4bab`, `20261211T031446Z-079fa12-3-60-b95a87` |
| conversation | 16 | 300,000 | 1 | random | 0.098 (0.098; 0.095; 0.100) | 185.7 ms | `20261211T031319Z-079fa12-1-31-1b0dcb`, `20261211T031322Z-079fa12-2-32-b092ca`, `20261211T031325Z-079fa12-3-33-601e65` |
| conversation | 16 | 300,000 | 1 | approximate | 0.116 (0.116; 0.112; 0.119) | 259.8 ms | `20261211T031328Z-079fa12-1-34-88ba99`, `20261211T031331Z-079fa12-2-35-1439fa`, `20261211T031334Z-079fa12-3-36-65b7f0` |
| conversation | 16 | 300,000 | 1 | full replica | 0.147 (0.145; 0.148; 0.147) | 242.3 ms | `20261211T031337Z-079fa12-1-37-d2e3f8`, `20261211T031340Z-079fa12-2-38-368039`, `20261211T031343Z-079fa12-3-39-b737a9` |
| conversation | 16 | 300,000 | 1 | cairn | 0.150 (0.150; 0.148; 0.151) | 223.6 ms | `20261211T031346Z-079fa12-1-40-15399c`, `20261211T031349Z-079fa12-2-41-724896`, `20261211T031352Z-079fa12-3-42-c83d6d` |
| conversation | 16 | 300,000 | 1 | oracle | 0.143 (0.140; 0.143; 0.143) | 548.9 ms | `20261211T031355Z-079fa12-1-43-e611e1`, `20261211T031358Z-079fa12-2-44-3c8dd2`, `20261211T031401Z-079fa12-3-45-a195be` |

96 of these runs repeat a setting and seed of the routing-score sweeps above, each with an identical summary.
<!-- results:index-designs:end -->

With reuse alone, the sharded index routed as well as the full copy in
every setting: their reuse ratios are within 0.01 of each other (16
workers on the agent trace 0.407 and 0.402, 256 workers 0.375 and 0.374,
the conversation trace with 300,000 blocks 0.191 and 0.199). So the
finding that a full copy of the index routes no better than Cairn does not
depend on the score. Dropping the queue weight helped the full copy as it
helped Cairn (on 16 workers 0.378 to 0.402; on the conversation trace with
300,000 blocks 0.147 to 0.199). On conversation traffic, whose reuse is
mostly a conversation's own history, both clearly beat the approximate
per-router view with reuse alone (0.134 with 300,000 blocks); on the agent
trace, where almost every request starts with one of three system prompts,
the approximate view gained little over random routing. The oracle, which
ranks workers by the same score with exact knowledge of every cache, again
reused no more than Cairn: it is perfect knowledge under the same rule, not
an upper bound.

## How much can the index ingest?

The throughput runs are live: real processes and gRPC, an etcd for the shard
map, and the load generator standing in for a fleet's agents, each simulated
worker caching and evicting blocks and its agent streaming the mutations to
the index. They come from four setups, each with its own table below. The
first sweep ran all of it on one 128-core machine over loopback
(`deploy/slurm/live-node.sbatch`), with a fresh cluster for every point: 1 to
16 shards with one replica each, against 256, 1,024 or 4,096 workers each
producing 500 or 2,500 mutations per second, 4,096 cached blocks per worker,
and 60-second runs measured after a 20-second warm-up. Agents send a shard's
batch once it holds 256 mutations or 5 ms after its first (the defaults);
for 1,024 workers at 2,500 mutations/s each, further runs let batches grow to
4,096 mutations or wait 50 or 200 ms. Most points were run once; rows showing
medians and a range were run with three seeds. A run "keeps up" if the
replicas applied at least 95% of what was offered and ended the window with
at most 5% of it still queued; it "falls behind" otherwise. Both rules were
fixed before the runs. A run whose load generator fell more than 5% short of
its configured rate is generator-bound and says nothing about the index.

<!-- results:index-scaling:begin -->
| Experiment | Setting | Metric | Value | Mode | Source |
|---|---|---|---|---|---|
| index-scaling | 1 shard, 1,024 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 512,261/s of 513,162/s offered, medians of 3 runs (keeps up in 3); applied 511,644-513,023/s | live, every process on one 128-core machine, loopback | `20261026T005816Z-531dc50-1-3-62bf92`, `20261026T015734Z-531dc50-2-5-856a5a`, `20261026T015839Z-531dc50-3-6-8c7cda` |
| index-scaling | 1 shard, 1,024 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 835,554/s of 2,560,388/s offered, medians of 3 runs (falls behind in 3); applied 773,993-839,491/s | live, every process on one 128-core machine, loopback | `20261026T005920Z-531dc50-1-4-0691be`, `20261026T015944Z-531dc50-2-7-d2101f`, `20261026T020248Z-531dc50-3-8-3bab49` |
| index-scaling | 4 shards, 1,024 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 1,930,662/s of 2,560,946/s offered, medians of 3 runs (falls behind in 3); applied 1,927,678-1,935,425/s | live, every process on one 128-core machine, loopback | `20261026T012353Z-531dc50-1-16-dc068f`, `20261026T020552Z-531dc50-2-31-aeb5c9`, `20261026T020722Z-531dc50-3-32-c7ad2a` |
| index-scaling | 8 shards, 1,024 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 2,515,519/s of 2,578,256/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261026T013531Z-531dc50-1-22-d7395f` |
| index-scaling | 4 shards, 1,024 workers x 2,500 mutations/s each, batches of up to 4,096 mutations or 200 ms | mutations applied by the index | 2,563,119/s of 2,561,789/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261026T023015Z-531dc50-1-6-eaf60c` |
| index-scaling | 4 shards, 4,096 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 624,369/s of 2,043,379/s offered, medians of 3 runs (falls behind in 3); applied 598,934-636,565/s | live, every process on one 128-core machine, loopback | `20261026T012528Z-531dc50-1-17-43682c`, `20261026T020851Z-531dc50-2-33-9da5e7`, `20261026T021215Z-531dc50-3-34-c63d5a` |
<!-- results:index-scaling:end -->

Every usable run:

<!-- results:index-scaling:all:begin -->
| Experiment | Setting | Metric | Value | Mode | Source |
|---|---|---|---|---|---|
| index-scaling | 1 shard, 256 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 128,106/s of 128,303/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261026T005610Z-531dc50-1-1-b552fb` |
| index-scaling | 1 shard, 256 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 639,869/s of 640,000/s offered, medians of 3 runs (keeps up in 3); applied 639,710-640,316/s | live, every process on one 128-core machine, loopback | `20261026T005712Z-531dc50-1-2-83d917`, `20261026T015528Z-531dc50-2-3-f6a66d`, `20261026T015630Z-531dc50-3-4-211ea8` |
| index-scaling | 1 shard, 1,024 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 512,261/s of 513,162/s offered, medians of 3 runs (keeps up in 3); applied 511,644-513,023/s | live, every process on one 128-core machine, loopback | `20261026T005816Z-531dc50-1-3-62bf92`, `20261026T015734Z-531dc50-2-5-856a5a`, `20261026T015839Z-531dc50-3-6-8c7cda` |
| index-scaling | 1 shard, 1,024 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 835,554/s of 2,560,388/s offered, medians of 3 runs (falls behind in 3); applied 773,993-839,491/s | live, every process on one 128-core machine, loopback | `20261026T005920Z-531dc50-1-4-0691be`, `20261026T015944Z-531dc50-2-7-d2101f`, `20261026T020248Z-531dc50-3-8-3bab49` |
| index-scaling | 1 shard, 1,024 workers x 2,500 mutations/s each, batches of up to 4,096 mutations or 50 ms | mutations applied by the index | 887,177/s of 2,560,491/s offered (falls behind) | live, every process on one 128-core machine, loopback | `20261026T021837Z-531dc50-1-1-9f63ae` |
| index-scaling | 1 shard, 1,024 workers x 2,500 mutations/s each, batches of up to 4,096 mutations or 200 ms | mutations applied by the index | 797,483/s of 2,560,694/s offered (falls behind) | live, every process on one 128-core machine, loopback | `20261026T022143Z-531dc50-1-2-ede27d` |
| index-scaling | 1 shard, 4,096 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 464,623/s of 2,053,190/s offered (falls behind) | live, every process on one 128-core machine, loopback | `20261026T010228Z-531dc50-1-5-e2b5cf` |
| index-scaling | 1 shard, 4,096 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 413,078/s of 10,242,167/s offered (falls behind) | live, every process on one 128-core machine, loopback | `20261026T010536Z-531dc50-1-6-34ba28` |
| index-scaling | 2 shards, 256 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 127,941/s of 128,235/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261026T010844Z-531dc50-1-7-3bfd7d` |
| index-scaling | 2 shards, 256 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 640,330/s of 640,033/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261026T010951Z-531dc50-1-8-f7805d` |
| index-scaling | 2 shards, 1,024 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 512,732/s of 513,175/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261026T011055Z-531dc50-1-9-1a7767` |
| index-scaling | 2 shards, 1,024 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 1,314,963/s of 2,560,481/s offered (falls behind) | live, every process on one 128-core machine, loopback | `20261026T011159Z-531dc50-1-10-cb7337` |
| index-scaling | 2 shards, 1,024 workers x 2,500 mutations/s each, batches of up to 4,096 mutations or 50 ms | mutations applied by the index | 1,407,074/s of 2,560,920/s offered (falls behind) | live, every process on one 128-core machine, loopback | `20261026T022449Z-531dc50-1-3-fd4480` |
| index-scaling | 2 shards, 1,024 workers x 2,500 mutations/s each, batches of up to 4,096 mutations or 200 ms | mutations applied by the index | 1,906,215/s of 2,560,802/s offered (falls behind) | live, every process on one 128-core machine, loopback | `20261026T022703Z-531dc50-1-4-ce7b7b` |
| index-scaling | 2 shards, 4,096 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 659,030/s of 2,051,122/s offered (falls behind) | live, every process on one 128-core machine, loopback | `20261026T011416Z-531dc50-1-11-f50230` |
| index-scaling | 2 shards, 4,096 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 518,616/s of 10,152,782/s offered (falls behind) | live, every process on one 128-core machine, loopback | `20261026T011723Z-531dc50-1-12-79273b` |
| index-scaling | 4 shards, 256 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 127,880/s of 128,066/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261026T012037Z-531dc50-1-13-ecda9c` |
| index-scaling | 4 shards, 256 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 639,968/s of 640,219/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261026T012141Z-531dc50-1-14-5e5424` |
| index-scaling | 4 shards, 1,024 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 512,086/s of 513,254/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261026T012244Z-531dc50-1-15-f0a95d` |
| index-scaling | 4 shards, 1,024 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 1,930,662/s of 2,560,946/s offered, medians of 3 runs (falls behind in 3); applied 1,927,678-1,935,425/s | live, every process on one 128-core machine, loopback | `20261026T012353Z-531dc50-1-16-dc068f`, `20261026T020552Z-531dc50-2-31-aeb5c9`, `20261026T020722Z-531dc50-3-32-c7ad2a` |
| index-scaling | 4 shards, 1,024 workers x 2,500 mutations/s each, batches of up to 4,096 mutations or 50 ms | mutations applied by the index | 2,064,969/s of 2,551,466/s offered (falls behind) | live, every process on one 128-core machine, loopback | `20261026T022844Z-531dc50-1-5-65f00f` |
| index-scaling | 4 shards, 1,024 workers x 2,500 mutations/s each, batches of up to 4,096 mutations or 200 ms | mutations applied by the index | 2,563,119/s of 2,561,789/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261026T023015Z-531dc50-1-6-eaf60c` |
| index-scaling | 4 shards, 4,096 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 624,369/s of 2,043,379/s offered, medians of 3 runs (falls behind in 3); applied 598,934-636,565/s | live, every process on one 128-core machine, loopback | `20261026T012528Z-531dc50-1-17-43682c`, `20261026T020851Z-531dc50-2-33-9da5e7`, `20261026T021215Z-531dc50-3-34-c63d5a` |
| index-scaling | 4 shards, 4,096 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 777,383/s of 10,100,579/s offered (falls behind) | live, every process on one 128-core machine, loopback | `20261026T012842Z-531dc50-1-18-5d728f` |
| index-scaling | 8 shards, 256 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 128,003/s of 128,241/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261026T013219Z-531dc50-1-19-75663a` |
| index-scaling | 8 shards, 256 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 640,098/s of 639,444/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261026T013323Z-531dc50-1-20-c2e2de` |
| index-scaling | 8 shards, 1,024 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 512,343/s of 513,270/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261026T013427Z-531dc50-1-21-817230` |
| index-scaling | 8 shards, 1,024 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 2,515,519/s of 2,578,256/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261026T013531Z-531dc50-1-22-d7395f` |
| index-scaling | 8 shards, 1,024 workers x 2,500 mutations/s each, batches of up to 4,096 mutations or 50 ms | mutations applied by the index | 2,561,042/s of 2,566,133/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261026T023119Z-531dc50-1-7-64c07a` |
| index-scaling | 8 shards, 1,024 workers x 2,500 mutations/s each, batches of up to 4,096 mutations or 200 ms | mutations applied by the index | 2,565,001/s of 2,560,787/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261026T023224Z-531dc50-1-8-a3c92b` |
| index-scaling | 8 shards, 4,096 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 771,743/s of 2,040,590/s offered (falls behind) | live, every process on one 128-core machine, loopback | `20261026T013640Z-531dc50-1-23-c09d2c` |
| index-scaling | 16 shards, 256 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 127,916/s of 128,281/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261026T014309Z-531dc50-1-25-05daca` |
| index-scaling | 16 shards, 256 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 640,000/s of 640,884/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261026T014412Z-531dc50-1-26-7588d0` |
| index-scaling | 16 shards, 1,024 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 511,825/s of 511,173/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261026T014517Z-531dc50-1-27-744188` |
| index-scaling | 16 shards, 1,024 workers x 2,500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the index | 2,571,556/s of 2,971,906/s offered in the one run not generator-bound of 2 (falls behind in 1, generator-bound in 1) | live, every process on one 128-core machine, loopback | `20261026T014621Z-531dc50-1-28-53e689`, `20261026T021642Z-531dc50-3-56-789f38` |
| index-scaling | 16 shards, 1,024 workers x 2,500 mutations/s each, batches of up to 4,096 mutations or 50 ms | mutations applied by the index | 2,544,407/s of 2,560,245/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261026T023329Z-531dc50-1-9-f4602b` |
| index-scaling | 16 shards, 1,024 workers x 2,500 mutations/s each, batches of up to 4,096 mutations or 200 ms | mutations applied by the index | 2,568,262/s of 2,560,944/s offered (keeps up) | live, every process on one 128-core machine, loopback | `20261026T023435Z-531dc50-1-10-9b97fe` |
<!-- results:index-scaling:all:end -->

One shard keeps up with 1,024 workers at 500 mutations/s each and with 256
workers at 2,500/s each in every run. Against 1,024 workers at 2,500/s each it
falls behind, and adding shards raises what the index applies until eight
shards keep up. Where a point was run three times, the applied rate varied by
under 1% when the index kept up, and by up to 8% when it fell behind.
Each replica applies its batches on a single thread, as the deterministic core
requires, so what one shard can apply is bounded by what that one loop can do,
however many cores the machine has.

Every agent streams to every shard, so at a fixed rate per worker more shards
mean smaller batches, and a replica pays for each batch as well as for each
mutation. Letting agents batch for longer helps where shards are many but
batches small: with batches of up to 4,096 mutations or 200 ms, four shards
keep up with the load that needs eight with the default batches, and two
apply clearly more. One shard shows no clear gain, so there the cost per
mutation is the limit. The price is staleness: the index learns of a block up
to that delay later. The longer-batching settings were run once each.

With 4,096 workers the index fell behind at 1, 2, 4 and (at 500 mutations/s
each) 8 shards. The load generator shares the machine with every replica, and
at the largest loads it could not keep its own books: for 4,096 workers on 16
shards, and at 2,500/s each on 8, it recorded too few load samples in the
window to measure a rate, so those points have no result (their runs fail
`cairn-sim check` and are listed as excluded beside the figure). For 1,024
workers at 2,500/s each on 16 shards with the default batches it recorded 3, 2
and 1 samples in a window that normally holds 40
(`20261026T014621Z-531dc50-1-28-53e689`, `20261026T021642Z-531dc50-3-56-789f38`,
and `20261026T021537Z-531dc50-2-55-511de1`, which fails the check), so that
row measures the load generator, not the index. The rule fixed before the runs
calls the first of these "falls behind", but from 3 samples it measured an
offered rate 16% above the configured one, the generator catching up after
falling behind, so it is not taken as a measure of the index either. With longer batches the same
load was measured on 16 shards, and kept up.

What this first sweep does not show: rates across a real network (everything
is on one machine, with no network latency), the index on its own (the load
generator shares the machine's cores and memory bandwidth with every replica,
and needs most of them at the largest fleets), memory at a realistic cache
size (the cache per worker is small enough to keep every replica on one
machine), and run-to-run spread at the points run once. It was also made
with an earlier build, before a fix to how replicas schedule their timer
work, and has not been rerun since. The two setups below answer the first
two points.

### The index on one machine, the load from others

The index runs on one machine with etcd (16 shards with one replica each,
or two routers each holding a full copy of the index and applying every
update with several goroutines), and the load generator is split over
processes on other machines, so the index has its machine to itself and
updates arrive over the network. Each row's Mode column says how many
processes generated the load, on how many machines, and over how many
connections per replica; only runs made the same way share a row. The table
also shows how many of its once-a-second load samples the generator took in
each run's window: missing samples mean its processes were strained, and
such a run says less about the index. A full copy must apply every update,
so its rate is that of its slowest copy; the shards' rates add up.

<!-- results:index-scaling-crossover:begin -->
| Experiment | Setting | Metric | Value | Mode | Source |
|---|---|---|---|---|---|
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
<!-- results:index-scaling-crossover:end -->

The two full copies keep up at every load tried, however the load is
generated. The 16 shards keep up at the lower loads; at the highest load
they fall behind when the load comes from three machines, keep up when it
is spread over four, and fall behind again in two of three runs when it is
spread over five, runs in which the generator took every one of its
samples. At that load, 16 shards on one machine are at their limit, and
whether they keep up depends on how the load arrives.

### The index spread over machines

Sharding is meant to let the index use more than one machine. To test that
at a load the load machines can offer, the index processes on each index
machine are held to a few CPUs, and the same index runs on one such machine
or on two: the 16 shards are dealt out half to each machine, and each of
the two full copies gets a machine of its own. The CPUs each index process
could use are read from what the processes report, not from the
configuration.

<!-- results:index-scaling-hosts:begin -->
| Experiment | Setting | Metric | Value | Mode | Source |
|---|---|---|---|---|---|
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
<!-- results:index-scaling-hosts:end -->

At the highest load, a second machine about doubled what both designs
applied: the 16 shards then kept up (so they may take more), and the full
copies fell only slightly behind. Held to the same CPUs on one machine,
each full copy applied about as much as all 16 shards together, so at these
loads sharding has not shown an ingest advantage that one full copy per
machine does not also get; that would take a load beyond what one copy on
one machine can apply. Some planned runs of 16 shards never ran because
some of their load processes did not start in time, so those rows rest on
fewer runs.

### The index spread over machines on EC2

The same comparison on AWS EC2, in us-east-2, with each full copy on a
machine of its own. The index ran on up to three r7i.4xlarge instances
(16 vCPUs and 128 GiB each; a full copy at this load takes tens of GiB),
with every index process held to 4 CPUs and etcd on 4 other CPUs of the
first, and the load came from one process on a c7i.16xlarge. Each run's
manifest names the instances. Every row is one run, seed 1, with 150-second
runs measured after a 90-second warm-up and each worker caching up to
30,000 blocks
(`bench/configs/index-scaling-ec2/`).

The rates fixed before the runs were 16 shards on one machine at 512,000,
1,024,000 and 1,536,000 mutations/s, and a full copy in each of two routers,
one per machine, at 512,000 to 2,048,000. A deciding set of runs (the 16
shards on two and on three machines against the full copies, three seeds)
was to follow at a load set by a rule written beforehand, if three times
what the shards applied on one machine came to at least 1.25 times what the
full copies applied. It did not (3 x 830,582/s is below 1.25 x 2,048,000/s,
and the full copies had not yet fallen behind), so those runs were not
made. Two exploratory sets ran instead, chosen after the first results:
the 16 shards on all three machines at 2,048,000/s, the highest load the
full copies had then kept up with, and the full copies at four higher loads
to find their limit. Peak resident memory is the largest of each index
process's scrapes, for the larger copy or for all shards together.

<!-- results:index-scaling-ec2:begin -->
| Experiment | Setting | Metric | Value | Mode | Source |
|---|---|---|---|---|---|
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 125 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 512,494/s of 512,419/s offered (keeps up); load samples taken in the window (one is due each second): 60/60; peak resident memory of the larger copy: 11.8 GiB | live on AWS EC2, index spread over 2 machines, its processes held to 4 CPUs on each, load from 1 process on 1 other machine, 96 connections per replica | `20261210T102612Z-d40cc45-1-1-cc9a3a` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 250 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 1,025,254/s of 1,024,411/s offered (keeps up); load samples taken in the window (one is due each second): 60/60; peak resident memory of the larger copy: 25.9 GiB | live on AWS EC2, index spread over 2 machines, its processes held to 4 CPUs on each, load from 1 process on 1 other machine, 96 connections per replica | `20261210T102859Z-d40cc45-1-6-bf64cc` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 375 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 1,534,748/s of 1,537,329/s offered (keeps up); load samples taken in the window (one is due each second): 60/60; peak resident memory of the larger copy: 34.6 GiB | live on AWS EC2, index spread over 2 machines, its processes held to 4 CPUs on each, load from 1 process on 1 other machine, 96 connections per replica | `20261210T103147Z-d40cc45-1-11-5a2779` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 2,048,831/s of 2,046,684/s offered (keeps up); load samples taken in the window (one is due each second): 60/60; peak resident memory of the larger copy: 45.3 GiB | live on AWS EC2, index spread over 2 machines, its processes held to 4 CPUs on each, load from 1 process on 1 other machine, 96 connections per replica | `20261210T103435Z-d40cc45-1-16-761a37` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 625 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 2,557,878/s of 2,560,358/s offered (keeps up); load samples taken in the window (one is due each second): 60/60; peak resident memory of the larger copy: 45.7 GiB | live on AWS EC2, index spread over 2 machines, its processes held to 4 CPUs on each, load from 1 process on 1 other machine, 96 connections per replica | `20261210T104235Z-d40cc45-1-21-01db38` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 750 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 3,003,599/s of 3,070,956/s offered (falls behind); load samples taken in the window (one is due each second): 60/60; peak resident memory of the larger copy: 46.5 GiB | live on AWS EC2, index spread over 2 machines, its processes held to 4 CPUs on each, load from 1 process on 1 other machine, 96 connections per replica | `20261210T104524Z-d40cc45-1-26-f9dd15` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 875 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 3,041,641/s of 3,586,499/s offered (falls behind); load samples taken in the window (one is due each second): 60/60; peak resident memory of the larger copy: 45.6 GiB | live on AWS EC2, index spread over 2 machines, its processes held to 4 CPUs on each, load from 1 process on 1 other machine, 96 connections per replica | `20261210T104818Z-d40cc45-1-31-c15bf9` |
| index-scaling | full copy of the index in each of 2 routers, 16 apply goroutines each, 4,096 workers x 1,000 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by the slowest copy | 3,019,586/s of 4,095,767/s offered (falls behind); load samples taken in the window (one is due each second): 60/60; peak resident memory of the larger copy: 47.2 GiB | live on AWS EC2, index spread over 2 machines, its processes held to 4 CPUs on each, load from 1 process on 1 other machine, 96 connections per replica | `20261210T105133Z-d40cc45-1-36-696624` |
| index-scaling | 16 shards, 1 replica each, 4,096 workers x 125 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by all shards together | 512,336/s of 512,058/s offered (keeps up); load samples taken in the window (one is due each second): 60/60; peak resident memory of all shards together: 14.8 GiB | live on AWS EC2, index spread over 1 machine, its processes held to 4 CPUs on each, load from 1 process on 1 other machine, 96 connections per replica | `20261210T101624Z-d40cc45-1-1-19130f` |
| index-scaling | 16 shards, 1 replica each, 4,096 workers x 250 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by all shards together | 830,582/s of 1,026,450/s offered (falls behind); load samples taken in the window (one is due each second): 60/60; peak resident memory of all shards together: 31.8 GiB | live on AWS EC2, index spread over 1 machine, its processes held to 4 CPUs on each, load from 1 process on 1 other machine, 96 connections per replica | `20261210T101906Z-d40cc45-1-6-e08da0` |
| index-scaling | 16 shards, 1 replica each, 4,096 workers x 375 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by all shards together | 929,452/s of 1,536,160/s offered (falls behind); load samples taken in the window (one is due each second): 60/60; peak resident memory of all shards together: 46.7 GiB | live on AWS EC2, index spread over 1 machine, its processes held to 4 CPUs on each, load from 1 process on 1 other machine, 96 connections per replica | `20261210T102202Z-d40cc45-1-11-eaa137` |
| index-scaling | 16 shards, 1 replica each, 4,096 workers x 500 mutations/s each, batches of up to 256 mutations or 5 ms | mutations applied by all shards together | 2,051,089/s of 2,047,224/s offered (keeps up); load samples taken in the window (one is due each second): 60/60; peak resident memory of all shards together: 34.6 GiB | live on AWS EC2, index spread over 3 machines, its processes held to 4 CPUs on each, load from 1 process on 1 other machine, 96 connections per replica | `20261210T103922Z-d40cc45-1-16-e932f3` |
<!-- results:index-scaling-ec2:end -->

On the same 4 CPUs per machine, the 16 shards on one machine kept up at
512,000/s and fell behind from 1,024,000/s; one full copy per machine kept
up to 2,560,000/s and fell behind from 3,070,000/s, its slower copy then
applying about 3.0 million/s at every higher load. At the first load each
fell behind at, the slower copy applied 3.6 times what the 16 shards
applied together (3,003,599/s against 830,582/s), and 3.2 times the most
the shards applied at any load (929,452/s). This agrees with the runs
above: there two copies shared one machine's 8 CPUs and each still applied
about 3 million/s, while the 16 shards applied 2.6 to 3.1 million/s on 8
CPUs there but only about a third of that on 4 CPUs here (the two sets ran
on different processors). Each shard is its own process, so here
16 processes, each with its own gRPC server and Go runtime, shared 4 CPUs
where a copy had them to itself; where that CPU time went was not measured.
On three machines the 16 shards kept up at 2,048,000/s, the one load tried.
That is below three times what they applied on one machine (about 2.49
million/s), so it does not show whether they scale that far, and their
limit there was not measured.

What one full copy per machine pays is memory: every router machine holds
the whole index. Each copy's peak levelled off at 45 to 47 GiB from
2,048,000/s up, while the 16 shards on three machines held 34.6 GiB
together at that load, about 11.5 GiB per machine on average. A machine too small for
a whole copy, or an index larger than any one machine, rules the full copy
out; neither was measured.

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

### A small fleet of real engines (exploratory)

Four vLLM 0.32.0 engines serving Qwen3-0.6B, all on one NVIDIA L4 GPU on
AWS, each with a 2 GiB KV cache, ran behind Cairn's agents, index and
router (`deploy/vllm-fleet.sh`, configurations in `bench/configs/vllm-fleet/`).
Each policy got fresh engines and a 60-second warm-up from the agent trace
that is not scored, then the 150 seconds of the trace that follow it
(`cairnctl replay`, eight times slower than recorded, one output token per
request, prompts cut to fit 16,384 tokens). Three policies ran: random,
Cairn ranking workers by reuse alone (`cairn-reuse-only`) and Cairn with its
default score; the reuse-only policy ran twice to show how much a repeat
varies.

This is exploratory, and the conditions are far from a fleet's. The four
engines crowd one GPU: their first tokens took about three times as long as
the simulator, calibrated on one engine with a GPU to itself, predicts for
the same requests (below), for reasons not yet found. The script stops a run
whose warm-up median time to first token exceeds a limit (2 seconds by
default); that limit stopped two earlier attempts, and these runs raised it
to 10 seconds, so nothing here tests a prediction made in advance. The
times are real, but they describe this crowded GPU.

<!-- results:vllm-fleet:begin -->
| Replay | Policy | Requests | Cached share of prompt tokens | Unlimited-cache ceiling | Share of the ceiling reached | Time to first token, mean | Time to first token, median | Requests per engine | KV cache per engine (tokens) |
|---|---|---|---|---|---|---|---|---|---|
| `20261211T041828Z-a523357` | random | 1,023 (0 failed) | 0.329 | 0.485 | 0.68 | 2,370 ms | 1,723 ms | 265 / 264 / 251 / 243 | 18,720 |
| `20261211T041828Z-a523357` | cairn-reuse-only | 1,023 (0 failed) | 0.405 | 0.502 | 0.81 | 2,159 ms | 1,533 ms | 324 / 280 / 246 / 173 | 18,720 |
| `20261211T041828Z-a523357` | cairn | 1,023 (0 failed) | 0.333 | 0.474 | 0.70 | 3,178 ms | 2,881 ms | 267 / 262 / 252 / 242 | 18,720 |
| `20261211T055118Z-a523357` | cairn-reuse-only | 1,023 (0 failed) | 0.397 | 0.492 | 0.81 | 2,198 ms | 1,395 ms | 327 / 279 / 232 / 185 | 18,720 |
<!-- results:vllm-fleet:end -->

Ranking by reuse alone served 0.405 of the prompt tokens from cache against
random routing's 0.329; its repeat gave 0.397, so the gap is many times
what a repeat varies. Cairn's default score, which also weighs queued
work, reached 0.333, no measurable gain over random, and had the slowest
first token.

Each replay was also replayed in the simulator: the same requests at the
same times, on four simulated workers with the engines' cache size
(`scripts/vllm_fleet_twin.py` writes the trace and configuration from the
replay's own records), and again with every cost of the simulator
multiplied by 2, 3 and 4 (Cost ×).

<!-- results:vllm-fleet-twin:begin -->
| Replay | Policy | Cost × | Reuse ratio | Unlimited-cache ceiling | Share of the ceiling reached | Time to first token, mean (simulated) | Wait before prefill, mean (simulated) | Source |
|---|---|---|---|---|---|---|---|---|
| `20261211T041828Z-a523357` | random | 1 | 0.263 (0.264; 0.261; 0.263) | 0.492 | 0.54 | 871 ms | 561 ms | `20261211T055113Z-a523357-1-1-4f031e`, `20261211T055114Z-a523357-2-2-ab0ebb`, `20261211T055114Z-a523357-3-3-1529a9` |
| `20261211T041828Z-a523357` | random | 2 | 0.263 (0.264; 0.261; 0.263) | 0.492 | 0.54 | 1,743 ms | 1,121 ms | `20261211T064215Z-a523357-1-1-ad20cc`, `20261211T064218Z-a523357-2-2-e243fd`, `20261211T064221Z-a523357-3-3-f335a2` |
| `20261211T041828Z-a523357` | random | 3 | 0.263 (0.264; 0.261; 0.263) | 0.492 | 0.54 | 2,614 ms | 1,681 ms | `20261211T064224Z-a523357-1-1-da03fa`, `20261211T064227Z-a523357-2-2-14538a`, `20261211T064230Z-a523357-3-3-1e1c82` |
| `20261211T041828Z-a523357` | random | 4 | 0.263 (0.264; 0.261; 0.263) | 0.492 | 0.54 | 3,485 ms | 2,241 ms | `20261211T064233Z-a523357-1-1-8a78f8`, `20261211T064236Z-a523357-2-2-c37a8a`, `20261211T064239Z-a523357-3-3-cd0408` |
| `20261211T041828Z-a523357` | cairn-reuse-only | 1 | 0.346 (0.349; 0.346; 0.346) | 0.492 | 0.70 | 844 ms | 554 ms | `20261211T055108Z-a523357-1-1-6b464a`, `20261211T055109Z-a523357-2-2-b423d4`, `20261211T055109Z-a523357-3-3-d5b44d` |
| `20261211T041828Z-a523357` | cairn-reuse-only | 2 | 0.349 (0.340; 0.352; 0.349) | 0.495 | 0.71 | 1,679 ms | 1,102 ms | `20261211T064103Z-a523357-1-1-d31efc`, `20261211T064106Z-a523357-2-2-a82f75`, `20261211T064109Z-a523357-3-3-cefd84` |
| `20261211T041828Z-a523357` | cairn-reuse-only | 3 | 0.349 (0.349; 0.351; 0.349) | 0.497 | 0.70 | 2,505 ms | 1,637 ms | `20261211T064112Z-a523357-1-1-f1413a`, `20261211T064115Z-a523357-2-2-555fd3`, `20261211T064118Z-a523357-3-3-b38247` |
| `20261211T041828Z-a523357` | cairn-reuse-only | 4 | 0.348 (0.344; 0.348; 0.348) | 0.498 | 0.70 | 3,311 ms | 2,152 ms | `20261211T064121Z-a523357-1-1-681b7c`, `20261211T064124Z-a523357-2-2-a92412`, `20261211T064127Z-a523357-3-3-578b07` |
| `20261211T041828Z-a523357` | cairn | 1 | 0.225 (0.225; 0.217; 0.226) | 0.480 | 0.47 | 877 ms | 556 ms | `20261211T055110Z-a523357-1-1-30bd2d`, `20261211T055111Z-a523357-2-2-cd5b06`, `20261211T055112Z-a523357-3-3-bc55eb` |
| `20261211T041828Z-a523357` | cairn | 2 | 0.217 (0.215; 0.217; 0.219) | 0.483 | 0.45 | 1,713 ms | 1,064 ms | `20261211T064139Z-a523357-1-1-4f808f`, `20261211T064142Z-a523357-2-2-3852bd`, `20261211T064145Z-a523357-3-3-289603` |
| `20261211T041828Z-a523357` | cairn | 3 | 0.215 (0.221; 0.204; 0.215) | 0.490 | 0.44 | 2,620 ms | 1,648 ms | `20261211T064148Z-a523357-1-1-ecfc72`, `20261211T064151Z-a523357-2-2-3ad83e`, `20261211T064154Z-a523357-3-3-a54e4c` |
| `20261211T041828Z-a523357` | cairn | 4 | 0.220 (0.219; 0.225; 0.220) | 0.487 | 0.45 | 3,488 ms | 2,202 ms | `20261211T064157Z-a523357-1-1-d570f3`, `20261211T064200Z-a523357-2-2-415749`, `20261211T064203Z-a523357-3-3-f6bc28` |
| `20261211T055118Z-a523357` | cairn-reuse-only | 1 | 0.347 (0.355; 0.347; 0.347) | 0.492 | 0.71 | 839 ms | 550 ms | `20261211T062151Z-a523357-1-1-6e68f4`, `20261211T062152Z-a523357-2-2-e90a76`, `20261211T062153Z-a523357-3-3-11a80a` |
| `20261211T055118Z-a523357` | cairn-reuse-only | 2 | 0.345 (0.344; 0.345; 0.348) | 0.499 | 0.69 | 1,661 ms | 1,079 ms | `20261211T064251Z-a523357-1-1-85f653`, `20261211T064254Z-a523357-2-2-c28c7c`, `20261211T064257Z-a523357-3-3-1c2644` |
| `20261211T055118Z-a523357` | cairn-reuse-only | 3 | 0.345 (0.345; 0.351; 0.342) | 0.491 | 0.70 | 2,526 ms | 1,659 ms | `20261211T064300Z-a523357-1-1-ab54b7`, `20261211T064303Z-a523357-2-2-eff87f`, `20261211T064306Z-a523357-3-3-1094a7` |
| `20261211T055118Z-a523357` | cairn-reuse-only | 4 | 0.347 (0.350; 0.344; 0.347) | 0.492 | 0.70 | 3,383 ms | 2,224 ms | `20261211T064309Z-a523357-1-1-62a578`, `20261211T064312Z-a523357-2-2-4474af`, `20261211T064315Z-a523357-3-3-4e799b` |
<!-- results:vllm-fleet-twin:end -->

The simulator predicted the gain from ranking by reuse alone well: 0.346
against random's 0.263. But it put every level 0.05 to 0.11 too low, and it
placed the default score below random routing, where the real engines found
no difference. The ceiling columns say why. Given where each run sent its
requests, an unlimited cache would have served about the same share on both
sides (0.474 to 0.502 real, 0.480 to 0.499 simulated); the real engines
reached 0.68 to 0.81 of it, the simulator 0.44 to 0.71. So the simulated
caches kept less of what could be reused than vLLM's caches of the same
size; routing was not the difference. Nor was the time requests spent
waiting: the real engines took 2.2 to 3.2 seconds to a first token on
average and the simulator under 0.9 seconds, yet slowing the simulator until
its first tokens took 1.7 to 3.5 seconds moved its reuse by 0.01 at most,
and with random routing not at all. Why the simulated cache keeps less is
not yet known.

What this means for the simulated results on this page: the gap showed up
with caches that hold only a few of the trace's long prompts, while the
simulations above give each worker 30,000 blocks. If the simulated cache
keeps too little, the most that could understate a simulated reuse ratio is
what removing eviction altogether adds, which the cache-size sweep measured
(the 6,000,000-block rows of the
[routing-score table](#what-limits-routing-by-cache-on-the-mooncake-traces)):
Cairn's reuse with reuse alone in the score rose from 0.407 to 0.466 on 16
workers of the agent trace and from 0.402 to 0.416 on 64, with the default
score hardly at all on 256 (0.352 to 0.353), and on the conversation trace,
where the cache is the limit, from 0.090 to 0.197. That bound assumes the
rest of the simulator is right; no run has compared a large simulated cache
with real engines.

## Not yet measured

- The sharded index's limit on more than two index machines (on three it
  kept up at the one load tried), runs of it with more seeds, or a full copy
  too large for one machine: the loads where sharding's ingest advantage
  over full copies should show.
- Why 16 shard processes on one CPU-limited machine apply so much less than
  one full copy on the same CPUs, and whether fewer processes per machine
  would close the gap.
- A real fleet with a GPU per engine, caches the size the simulations
  assume and several runs per policy, to check that the simulator ranks
  policies as reality does: the small fleet above shared one GPU, held a
  few long prompts per engine and ran each policy once (one policy twice).
- Why the simulated cache keeps less of the reusable prompt than vLLM's
  cache of the same size
  ([above](#a-small-fleet-of-real-engines-exploratory)).
- Routing on conversation traffic beyond 16 workers. In the Mooncake
  team's conversation trace only 0.043 of the input tokens are reusable
  from blocks that at least 1% of requests contain (the trace rows): most
  of its reuse is a conversation's own history, which only a router that
  knows where it lives can use. It was replayed on 16 workers only
  ([above](#what-limits-routing-by-cache-on-the-mooncake-traces)).
  Replayed fast enough to load the largest simulated fleets, most of its
  next turns would arrive before the turn they continue had finished
  (`analysis/turn_timing.py`), so such a replay would measure the
  speed-up, not the traffic; large fleets need its own timing preserved.
- What keeps routing by cache from the rest of the agent trace's narrowly
  shared reuse: with no eviction and reuse alone in the score, Cairn
  reached 0.466 of a 0.570 ceiling on 16 workers. The compressed replay is
  the untested candidate.
- Why loosening the load cap lowered reuse as well as raising the wait.
