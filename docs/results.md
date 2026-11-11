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
| routing-quality-sensitivity | 8 workers, random | simulated time to first token, mean | 336 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-1-e74688`, `20261021T212114Z-c70cf7a-2-2-200708`, `20261021T212115Z-c70cf7a-3-3-68d004` |
| routing-quality-sensitivity | 8 workers, least-loaded | simulated time to first token, mean | 274 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212115Z-c70cf7a-1-4-e21e5f`, `20261021T212115Z-c70cf7a-2-5-3dbae0`, `20261021T212218Z-c70cf7a-3-6-632106` |
| routing-quality-sensitivity | 8 workers, full replica of the index | simulated time to first token, mean | 372 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212219Z-c70cf7a-1-10-31d0dc`, `20261021T212220Z-c70cf7a-2-11-5d11ec`, `20261021T212314Z-c70cf7a-3-12-6fe0e2` |
| routing-quality-sensitivity | 8 workers, cells | simulated time to first token, mean | 209,717 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212314Z-c70cf7a-1-13-66bced`, `20261021T212315Z-c70cf7a-2-14-26af26`, `20261021T212315Z-c70cf7a-3-15-f28450` |
| routing-quality-sensitivity | 8 workers, cairn | simulated time to first token, mean | 457 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212319Z-c70cf7a-1-16-8062fc`, `20261021T212319Z-c70cf7a-2-17-8cc766`, `20261021T212319Z-c70cf7a-3-18-a5f3ab` |
| routing-quality-sensitivity | 8 workers, oracle | simulated time to first token, mean | 652 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212319Z-c70cf7a-1-19-249be7`, `20261021T212323Z-c70cf7a-2-20-a87795`, `20261021T212325Z-c70cf7a-3-21-8c7a7e` |
| routing-quality-sensitivity | 16 workers, random | simulated time to first token, mean | 308 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212003Z-c70cf7a-1-1-8c37af`, `20261021T212003Z-c70cf7a-3-3-54b6df`, `20261021T212004Z-c70cf7a-2-2-972606` |
| routing-quality-sensitivity | 16 workers, least-loaded | simulated time to first token, mean | 267 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212004Z-c70cf7a-1-4-62d7eb`, `20261021T212004Z-c70cf7a-2-5-ba45c9`, `20261021T212006Z-c70cf7a-3-6-2a3e6b` |
| routing-quality-sensitivity | 16 workers, full replica of the index | simulated time to first token, mean | 337 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-10-dbd2cf`, `20261021T212006Z-c70cf7a-2-11-275463`, `20261021T212006Z-c70cf7a-3-12-2dfc9c` |
| routing-quality-sensitivity | 16 workers, cells | simulated time to first token, mean | 104,045 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-13-b460c1`, `20261021T212006Z-c70cf7a-3-15-913a81`, `20261021T212007Z-c70cf7a-2-14-0ba929` |
| routing-quality-sensitivity | 16 workers, cairn | simulated time to first token, mean | 391 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-16-b104c5`, `20261021T212006Z-c70cf7a-2-17-70bde5`, `20261021T212007Z-c70cf7a-3-18-af5a59` |
| routing-quality-sensitivity | 16 workers, oracle | simulated time to first token, mean | 749 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-2-20-6b096b`, `20261021T212007Z-c70cf7a-1-19-d3182f`, `20261021T212007Z-c70cf7a-3-21-1cb9ca` |
| routing-quality-sensitivity | 32 workers, random | simulated time to first token, mean | 308 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212111Z-c70cf7a-1-1-17ca72`, `20261021T212112Z-c70cf7a-3-3-2a23f8`, `20261021T212115Z-c70cf7a-2-2-26a620` |
| routing-quality-sensitivity | 32 workers, least-loaded | simulated time to first token, mean | 267 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212111Z-c70cf7a-2-5-528848`, `20261021T212112Z-c70cf7a-1-4-cc87c2`, `20261021T212115Z-c70cf7a-3-6-acb5cd` |
| routing-quality-sensitivity | 32 workers, full replica of the index | simulated time to first token, mean | 323 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-10-b40c34`, `20261021T212114Z-c70cf7a-2-11-3dcdbe`, `20261021T212115Z-c70cf7a-3-12-2feaa7` |
| routing-quality-sensitivity | 32 workers, cells | simulated time to first token, mean | 51,705 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-13-e7d1ee`, `20261021T212114Z-c70cf7a-2-14-795e84`, `20261021T212114Z-c70cf7a-3-15-a04f4f` |
| routing-quality-sensitivity | 32 workers, cairn | simulated time to first token, mean | 370 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-16-82766e`, `20261021T212114Z-c70cf7a-2-17-d55938`, `20261021T212114Z-c70cf7a-3-18-bd3fe3` |
| routing-quality-sensitivity | 32 workers, oracle | simulated time to first token, mean | 830 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-19-9ac92b`, `20261021T212114Z-c70cf7a-2-20-4da145`, `20261021T212114Z-c70cf7a-3-21-2ee118` |
| routing-quality-sensitivity | 64 workers, random | simulated time to first token, mean | 363 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212325Z-c70cf7a-1-1-41080a`, `20261021T212428Z-c70cf7a-2-2-7e23d9`, `20261021T212428Z-c70cf7a-3-3-28c756` |
| routing-quality-sensitivity | 64 workers, least-loaded | simulated time to first token, mean | 267 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212428Z-c70cf7a-1-4-d28f04`, `20261021T212428Z-c70cf7a-3-6-a3c7d9`, `20261021T212430Z-c70cf7a-2-5-59c5f2` |
| routing-quality-sensitivity | 64 workers, full replica of the index | simulated time to first token, mean | 354 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212534Z-c70cf7a-1-10-36c837`, `20261021T212534Z-c70cf7a-2-11-7b5d8b`, `20261021T212633Z-c70cf7a-3-12-e36f7c` |
| routing-quality-sensitivity | 64 workers, cells | simulated time to first token, mean | 25,522 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212633Z-c70cf7a-1-13-17ee03`, `20261021T212633Z-c70cf7a-2-14-b8eaf3`, `20261021T212634Z-c70cf7a-3-15-3bf8de` |
| routing-quality-sensitivity | 64 workers, cairn | simulated time to first token, mean | 414 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212633Z-c70cf7a-1-16-1b37af`, `20261021T212634Z-c70cf7a-2-17-8aced3`, `20261021T212634Z-c70cf7a-3-18-d4ee08` |
| routing-quality-sensitivity | 64 workers, oracle | simulated time to first token, mean | 883 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212634Z-c70cf7a-1-19-38d297`, `20261021T212634Z-c70cf7a-2-20-73e14d`, `20261021T212634Z-c70cf7a-3-21-f6d9ec` |
| routing-quality-sensitivity | 8 workers, random | simulated wait from arrival to the start of prefill, mean | 72 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-1-e74688`, `20261021T212114Z-c70cf7a-2-2-200708`, `20261021T212115Z-c70cf7a-3-3-68d004` |
| routing-quality-sensitivity | 8 workers, least-loaded | simulated wait from arrival to the start of prefill, mean | 10 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212115Z-c70cf7a-1-4-e21e5f`, `20261021T212115Z-c70cf7a-2-5-3dbae0`, `20261021T212218Z-c70cf7a-3-6-632106` |
| routing-quality-sensitivity | 8 workers, full replica of the index | simulated wait from arrival to the start of prefill, mean | 110 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212219Z-c70cf7a-1-10-31d0dc`, `20261021T212220Z-c70cf7a-2-11-5d11ec`, `20261021T212314Z-c70cf7a-3-12-6fe0e2` |
| routing-quality-sensitivity | 8 workers, cells | simulated wait from arrival to the start of prefill, mean | 209,450 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212314Z-c70cf7a-1-13-66bced`, `20261021T212315Z-c70cf7a-2-14-26af26`, `20261021T212315Z-c70cf7a-3-15-f28450` |
| routing-quality-sensitivity | 8 workers, cairn | simulated wait from arrival to the start of prefill, mean | 198 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212319Z-c70cf7a-1-16-8062fc`, `20261021T212319Z-c70cf7a-2-17-8cc766`, `20261021T212319Z-c70cf7a-3-18-a5f3ab` |
| routing-quality-sensitivity | 8 workers, oracle | simulated wait from arrival to the start of prefill, mean | 392 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212319Z-c70cf7a-1-19-249be7`, `20261021T212323Z-c70cf7a-2-20-a87795`, `20261021T212325Z-c70cf7a-3-21-8c7a7e` |
| routing-quality-sensitivity | 16 workers, random | simulated wait from arrival to the start of prefill, mean | 44 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212003Z-c70cf7a-1-1-8c37af`, `20261021T212003Z-c70cf7a-3-3-54b6df`, `20261021T212004Z-c70cf7a-2-2-972606` |
| routing-quality-sensitivity | 16 workers, least-loaded | simulated wait from arrival to the start of prefill, mean | 4 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212004Z-c70cf7a-1-4-62d7eb`, `20261021T212004Z-c70cf7a-2-5-ba45c9`, `20261021T212006Z-c70cf7a-3-6-2a3e6b` |
| routing-quality-sensitivity | 16 workers, full replica of the index | simulated wait from arrival to the start of prefill, mean | 81 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-10-dbd2cf`, `20261021T212006Z-c70cf7a-2-11-275463`, `20261021T212006Z-c70cf7a-3-12-2dfc9c` |
| routing-quality-sensitivity | 16 workers, cells | simulated wait from arrival to the start of prefill, mean | 103,780 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-13-b460c1`, `20261021T212006Z-c70cf7a-3-15-913a81`, `20261021T212007Z-c70cf7a-2-14-0ba929` |
| routing-quality-sensitivity | 16 workers, cairn | simulated wait from arrival to the start of prefill, mean | 137 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-1-16-b104c5`, `20261021T212006Z-c70cf7a-2-17-70bde5`, `20261021T212007Z-c70cf7a-3-18-af5a59` |
| routing-quality-sensitivity | 16 workers, oracle | simulated wait from arrival to the start of prefill, mean | 492 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212006Z-c70cf7a-2-20-6b096b`, `20261021T212007Z-c70cf7a-1-19-d3182f`, `20261021T212007Z-c70cf7a-3-21-1cb9ca` |
| routing-quality-sensitivity | 32 workers, random | simulated wait from arrival to the start of prefill, mean | 44 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212111Z-c70cf7a-1-1-17ca72`, `20261021T212112Z-c70cf7a-3-3-2a23f8`, `20261021T212115Z-c70cf7a-2-2-26a620` |
| routing-quality-sensitivity | 32 workers, least-loaded | simulated wait from arrival to the start of prefill, mean | 2 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212111Z-c70cf7a-2-5-528848`, `20261021T212112Z-c70cf7a-1-4-cc87c2`, `20261021T212115Z-c70cf7a-3-6-acb5cd` |
| routing-quality-sensitivity | 32 workers, full replica of the index | simulated wait from arrival to the start of prefill, mean | 66 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-10-b40c34`, `20261021T212114Z-c70cf7a-2-11-3dcdbe`, `20261021T212115Z-c70cf7a-3-12-2feaa7` |
| routing-quality-sensitivity | 32 workers, cells | simulated wait from arrival to the start of prefill, mean | 51,440 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-13-e7d1ee`, `20261021T212114Z-c70cf7a-2-14-795e84`, `20261021T212114Z-c70cf7a-3-15-a04f4f` |
| routing-quality-sensitivity | 32 workers, cairn | simulated wait from arrival to the start of prefill, mean | 115 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-16-82766e`, `20261021T212114Z-c70cf7a-2-17-d55938`, `20261021T212114Z-c70cf7a-3-18-bd3fe3` |
| routing-quality-sensitivity | 32 workers, oracle | simulated wait from arrival to the start of prefill, mean | 577 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212114Z-c70cf7a-1-19-9ac92b`, `20261021T212114Z-c70cf7a-2-20-4da145`, `20261021T212114Z-c70cf7a-3-21-2ee118` |
| routing-quality-sensitivity | 64 workers, random | simulated wait from arrival to the start of prefill, mean | 97 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212325Z-c70cf7a-1-1-41080a`, `20261021T212428Z-c70cf7a-2-2-7e23d9`, `20261021T212428Z-c70cf7a-3-3-28c756` |
| routing-quality-sensitivity | 64 workers, least-loaded | simulated wait from arrival to the start of prefill, mean | 3 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212428Z-c70cf7a-1-4-d28f04`, `20261021T212428Z-c70cf7a-3-6-a3c7d9`, `20261021T212430Z-c70cf7a-2-5-59c5f2` |
| routing-quality-sensitivity | 64 workers, full replica of the index | simulated wait from arrival to the start of prefill, mean | 103 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212534Z-c70cf7a-1-10-36c837`, `20261021T212534Z-c70cf7a-2-11-7b5d8b`, `20261021T212633Z-c70cf7a-3-12-e36f7c` |
| routing-quality-sensitivity | 64 workers, cells | simulated wait from arrival to the start of prefill, mean | 25,258 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212633Z-c70cf7a-1-13-17ee03`, `20261021T212633Z-c70cf7a-2-14-b8eaf3`, `20261021T212634Z-c70cf7a-3-15-3bf8de` |
| routing-quality-sensitivity | 64 workers, cairn | simulated wait from arrival to the start of prefill, mean | 161 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212633Z-c70cf7a-1-16-1b37af`, `20261021T212634Z-c70cf7a-2-17-8aced3`, `20261021T212634Z-c70cf7a-3-18-d4ee08` |
| routing-quality-sensitivity | 64 workers, oracle | simulated wait from arrival to the start of prefill, mean | 631 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T212634Z-c70cf7a-1-19-38d297`, `20261021T212634Z-c70cf7a-2-20-73e14d`, `20261021T212634Z-c70cf7a-3-21-f6d9ec` |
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
| routing-quality | 256 workers, random | simulated time to first token, mean | 288 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-3-3-0ad5b7`, `20261021T133052Z-8e80db5-1-1-75dd70`, `20261021T133052Z-8e80db5-2-2-6a74bc` |
| routing-quality | 256 workers, least-loaded | simulated time to first token, mean | 268 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-4-3ae2fa`, `20261021T133052Z-8e80db5-2-5-9cc77a`, `20261021T133055Z-8e80db5-3-6-bd971f` |
| routing-quality | 256 workers, full replica of the index | simulated time to first token, mean | 330 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-10-5cc257`, `20261021T133052Z-8e80db5-2-11-0598a1`, `20261021T133053Z-8e80db5-3-12-5bf378` |
| routing-quality | 256 workers, cells | simulated time to first token, mean | 5,759 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-2-14-1e33aa`, `20261021T133052Z-8e80db5-3-15-a59f43`, `20261021T204902Z-8e80db5-1-13-60d58d` |
| routing-quality | 256 workers, cairn | simulated time to first token, mean | 339 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-16-b43557`, `20261021T133052Z-8e80db5-2-17-235045`, `20261021T133052Z-8e80db5-3-18-cd0ba0` |
| routing-quality | 256 workers, oracle | simulated time to first token, mean | 667 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-19-dbfbdb`, `20261021T133052Z-8e80db5-2-20-5c1d76`, `20261021T133052Z-8e80db5-3-21-4d5046` |
| routing-quality | 1,024 workers, random | simulated time to first token, mean | 273 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-1-4d7003`, `20261021T133052Z-8e80db5-2-2-2f2652`, `20261021T133052Z-8e80db5-3-3-5c9fc4` |
| routing-quality | 1,024 workers, least-loaded | simulated time to first token, mean | 274 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133054Z-8e80db5-1-4-d2570d`, `20261021T133054Z-8e80db5-2-5-3ad84a`, `20261021T133054Z-8e80db5-3-6-31152b` |
| routing-quality | 1,024 workers, full replica of the index | simulated time to first token, mean | 284 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-3-12-f4d8b3`, `20261021T133054Z-8e80db5-1-10-779f1a`, `20261021T133054Z-8e80db5-2-11-049c55` |
| routing-quality | 1,024 workers, cells | simulated time to first token, mean | 1,169 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-1-13-b829e2`, `20261021T133052Z-8e80db5-2-14-7cfdc6`, `20261021T133052Z-8e80db5-3-15-c3e895` |
| routing-quality | 1,024 workers, cairn | simulated time to first token, mean | 290 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-16-20da5b`, `20261021T133052Z-8e80db5-2-17-ba9b2a`, `20261021T133052Z-8e80db5-3-18-88947c` |
| routing-quality | 1,024 workers, oracle | simulated time to first token, mean | 304 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-19-4a3dd2`, `20261021T133052Z-8e80db5-3-21-b7442d`, `20261021T133054Z-8e80db5-2-20-d6fcb0` |
| routing-quality | 256 workers, random | simulated wait from arrival to the start of prefill, mean | 21 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-3-3-0ad5b7`, `20261021T133052Z-8e80db5-1-1-75dd70`, `20261021T133052Z-8e80db5-2-2-6a74bc` |
| routing-quality | 256 workers, least-loaded | simulated wait from arrival to the start of prefill, mean | 1 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-4-3ae2fa`, `20261021T133052Z-8e80db5-2-5-9cc77a`, `20261021T133055Z-8e80db5-3-6-bd971f` |
| routing-quality | 256 workers, full replica of the index | simulated wait from arrival to the start of prefill, mean | 65 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-10-5cc257`, `20261021T133052Z-8e80db5-2-11-0598a1`, `20261021T133053Z-8e80db5-3-12-5bf378` |
| routing-quality | 256 workers, cells | simulated wait from arrival to the start of prefill, mean | 5,495 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-2-14-1e33aa`, `20261021T133052Z-8e80db5-3-15-a59f43`, `20261021T204902Z-8e80db5-1-13-60d58d` |
| routing-quality | 256 workers, cairn | simulated wait from arrival to the start of prefill, mean | 75 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-16-b43557`, `20261021T133052Z-8e80db5-2-17-235045`, `20261021T133052Z-8e80db5-3-18-cd0ba0` |
| routing-quality | 256 workers, oracle | simulated wait from arrival to the start of prefill, mean | 399 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-19-dbfbdb`, `20261021T133052Z-8e80db5-2-20-5c1d76`, `20261021T133052Z-8e80db5-3-21-4d5046` |
| routing-quality | 1,024 workers, random | simulated wait from arrival to the start of prefill, mean | 1 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-1-4d7003`, `20261021T133052Z-8e80db5-2-2-2f2652`, `20261021T133052Z-8e80db5-3-3-5c9fc4` |
| routing-quality | 1,024 workers, least-loaded | simulated wait from arrival to the start of prefill, mean | 0 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133054Z-8e80db5-1-4-d2570d`, `20261021T133054Z-8e80db5-2-5-3ad84a`, `20261021T133054Z-8e80db5-3-6-31152b` |
| routing-quality | 1,024 workers, full replica of the index | simulated wait from arrival to the start of prefill, mean | 9 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-3-12-f4d8b3`, `20261021T133054Z-8e80db5-1-10-779f1a`, `20261021T133054Z-8e80db5-2-11-049c55` |
| routing-quality | 1,024 workers, cells | simulated wait from arrival to the start of prefill, mean | 904 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133051Z-8e80db5-1-13-b829e2`, `20261021T133052Z-8e80db5-2-14-7cfdc6`, `20261021T133052Z-8e80db5-3-15-c3e895` |
| routing-quality | 1,024 workers, cairn | simulated wait from arrival to the start of prefill, mean | 15 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-16-20da5b`, `20261021T133052Z-8e80db5-2-17-ba9b2a`, `20261021T133052Z-8e80db5-3-18-88947c` |
| routing-quality | 1,024 workers, oracle | simulated wait from arrival to the start of prefill, mean | 33 ms (median of 3) | simulation, cost model calibrated on vLLM | `20261021T133052Z-8e80db5-1-19-4a3dd2`, `20261021T133052Z-8e80db5-3-21-b7442d`, `20261021T133054Z-8e80db5-2-20-d6fcb0` |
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
reuses more than random, and some reuse less, while median time to first
token is higher for all of them (requests queue at the workers that hold
their prefixes). On the 256-worker fleet even the oracle reuses less than random;
these runs do not explain why (one candidate is evictions on the workers it
concentrates requests on, which was not measured). Third, cells (independent
groups of workers) reach the highest reuse on the largest fleets, by sending
each prefix to few workers, at a median time to first token far above every
other policy. The reasons for the small gains are in the trace, not in the index. Almost every request begins with one
of three system prompts, which every worker soon holds whatever the routing.
And most of the rest of the trace's reuse comes from conversations continuing
earlier requests, which a replay fast enough to load the fleet compresses so
much that a continuation usually arrives before the request it continues has
finished, so there is nothing cached to route to yet
(`analysis/turn_timing.py` measures this per configuration). The slower first token is waiting, not computing, which the means show
where the medians cannot: a request's time to first token is its wait from
arrival to the start of its prefill plus the prefill itself, so the means
of the two parts add up exactly to the mean time to first token (medians do
not add up), and the tables show the means beside the medians.
Every cache-aware policy has a higher mean wait than random routing at
every fleet size, while the mean prefill time (the mean time to first token
less the mean wait) is about the same for every policy. The median wait
stays small for all but the oracle: the extra waiting falls on the requests
that queue behind others at the workers holding their prefixes. Smaller fleets
replay the trace more slowly and show a small gain for cache-aware routing;
none keeps the trace's own timing. Larger claims about routing quality need a
workload with more per-conversation reuse and its timing intact.

## How much can the index ingest?

The throughput runs are live: real processes and gRPC, an etcd for the shard
map, and the load generator standing in for a fleet's agents, each simulated
worker caching and evicting blocks and its agent streaming the mutations to
the index. They come from three setups, each with its own table below. The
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

- Index throughput on more than two index machines, or with a full copy too
  large for one machine: the loads where sharding's ingest advantage over
  full copies should show.
- A real fleet of vLLM engines routed through Cairn, to check that the
  simulator ranks policies as reality does.
