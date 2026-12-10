#!/usr/bin/env python3
"""Packs the live runs the results docs rely on into one archive.

    python analysis/pack_live_runs.py --out DIR

Live runs cannot be rerun to the same numbers, so their full directories
(request records, metrics scrapes and all) are kept outside the repository
in one archive: every live run cited in README.md, docs/results.md and the
live segment-length page, and every run of the experiments whose tables
count the runs they set aside. Files are redacted as analysis/redact.py
describes, in the archive only. The archive is reproducible: members are
sorted, with fixed times and owners, so the same runs give the same bytes.

Writes DIR/cairn-live-runs.tar.gz, whose top directory holds README.md,
SHA256SUMS (of every file in it, after redaction) and <experiment>/<run>/,
and DIR/cairn-live-runs.tar.gz.sha256.
"""

import argparse
import gzip
import hashlib
import io
import sys
import tarfile
from pathlib import Path

from export_reference import COUNTED, cited
from redact import RULE, redact
from render_results import ROOT

LIVE = ["batched-lookups", "hot-segments", "hot-segments-rerun", "index-scaling", "index-scaling-crossover", "index-scaling-ec2",
        "index-scaling-hosts", "segment-length-live"]
TOP = "cairn-live-runs"

README = """# Cairn live runs

The live runs that Cairn's results tables (README.md, docs/results.md and
docs/segment-length-and-hot-segments.md in the repository) are computed
from, with every file each run wrote: per-request records, metrics scrapes,
load-generator time series, summaries and provenance.

- Runs: {runs}, in {experiments}.
- Layout: <experiment>/<run id>/, as under results/ in the repository; put
  the experiment directories under results/ and `cairn-sim check` and
  `analysis/render_results.py` read them as they are.
- Checksums: SHA256SUMS lists the SHA-256 of every file here, taken after
  the redaction below.
- Redaction: in uncompressed files, `{rule}` (the account name in the
  scratch paths where load-generator parts were written). Nothing else was
  changed: machine names, cluster-internal addresses and batch job numbers
  are as the runs recorded them.
"""


def member(name: str, data: bytes) -> tuple:
    info = tarfile.TarInfo(name)
    info.size, info.mtime, info.mode = len(data), 0, 0o644
    info.uid = info.gid = 0
    info.uname = info.gname = ""
    return info, io.BytesIO(data)


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--results", default=str(ROOT / "results"))
    p.add_argument("--out", required=True)
    args = p.parse_args()
    results, out = Path(args.results), Path(args.out)
    ids = cited()
    runs = sorted(d for e in LIVE for d in (results / e).iterdir()
                  if d.is_dir() and d.name != "figures" and (d.name in ids or e in COUNTED))
    files = [(f"{d.parent.name}/{d.name}/{f.relative_to(d).as_posix()}", f)
             for d in runs for f in sorted(d.rglob("*")) if f.is_file()]
    out.mkdir(parents=True, exist_ok=True)
    archive = out / f"{TOP}.tar.gz"
    sums = []
    readme = README.format(runs=len(runs), experiments=", ".join(sorted({d.parent.name for d in runs})), rule=RULE)
    with open(archive, "wb") as raw, gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as gz, \
            tarfile.open(fileobj=gz, mode="w", format=tarfile.PAX_FORMAT) as tar:
        tar.addfile(*member(f"{TOP}/README.md", readme.encode()))
        sums.append(f"{hashlib.sha256(readme.encode()).hexdigest()}  README.md")
        for name, f in files:
            data = redact(name, f.read_bytes())
            tar.addfile(*member(f"{TOP}/{name}", data))
            sums.append(f"{hashlib.sha256(data).hexdigest()}  {name}")
        text = ("\n".join(sums) + "\n").encode()
        tar.addfile(*member(f"{TOP}/SHA256SUMS", text))
    digest = hashlib.sha256(archive.read_bytes()).hexdigest()
    (out / f"{TOP}.tar.gz.sha256").write_text(f"{digest}  {TOP}.tar.gz\n")
    print(f"wrote {archive} ({archive.stat().st_size:,} bytes, {len(runs)} runs, {len(files)} files), sha256 {digest}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
