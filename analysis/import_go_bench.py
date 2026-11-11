#!/usr/bin/env python3
"""Writes a results/microbench/ run directory from `go test -bench` output.

    python analysis/import_go_bench.py --commit SHA --started TIME --finished TIME \\
        --node NAME --cores N --go-version VERSION --notes TEXT \\
        [--setting key=value ...] OUTPUT [OUTPUT ...]

For benchmarks run as test binaries (`go test -c`, then the binary with
-test.bench and -test.benchmem) rather than by `cairn-sim microbench`. The
outputs, in the order given, become bench.txt byte for byte; summary.json
lists every result line of it, in order (format "go test -bench"), which
`cairn-sim check` recomputes from bench.txt; config.resolved.yaml holds the
settings given. The run id is <started>-<commit>-1, as for the suite's runs.
The commit is the one the binaries were built from, clean: a test binary
carries no version-control stamp, so the caller vouches for it. The CPU,
OS and architecture are taken from the outputs' cpu:, goos: and goarch:
lines, which must each agree; memory is not in the output and is recorded
as 0.
"""

import argparse
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FORMAT = "go test -bench"


def parse(text: str):
    """The result lines of go test -bench -benchmem output, as
    internal/results ParseGoBench reads them, and the values of its cpu:,
    goos: and goarch: lines."""
    out, seen, pkg = [], {"cpu": [], "goos": [], "goarch": []}, ""
    for n, line in enumerate(text.splitlines(), 1):
        if line in ("", "PASS") or line.startswith("ok "):
            continue
        if line.startswith(("goos: ", "goarch: ")):
            k, _, v = line.partition(": ")
            seen[k].append(v)
        elif line.startswith("pkg: "):
            pkg = line[len("pkg: "):]
        elif line.startswith("cpu: "):
            seen["cpu"].append(line[len("cpu: "):])
        elif line.startswith("Benchmark"):
            f = line.split()
            if len(f) < 4 or len(f) % 2 or not pkg:
                raise SystemExit(f"import_go_bench: line {n}: malformed result or no pkg: line before it: {line!r}")
            name, procs = f[0][len("Benchmark"):], 1
            if m := re.fullmatch(r"(.*)-(\d+)", name):
                name, procs = m.group(1), int(m.group(2))
            b = {"package": pkg, "name": name, "procs": procs, "n": int(f[1]), "metrics": {}}
            for value, unit in zip(f[2::2], f[3::2]):
                v = float(value)
                if unit == "ns/op":
                    b["ns_per_op"] = v
                elif unit in ("B/op", "allocs/op"):
                    b["bytes_per_op" if unit == "B/op" else "allocs_per_op"] = int(v)
                else:
                    b["metrics"][unit] = v
            if not {"ns_per_op", "bytes_per_op", "allocs_per_op"} <= b.keys():
                raise SystemExit(f"import_go_bench: line {n}: no ns/op, B/op or allocs/op (run with -benchmem): {line!r}")
            out.append(b)
        else:
            raise SystemExit(f"import_go_bench: line {n}: not go test -bench output: {line!r}")
    return out, seen


def utc(text: str) -> datetime:
    t = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if t.tzinfo is None:
        raise SystemExit(f"import_go_bench: {text}: give a time zone")
    return t.astimezone(timezone.utc)


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out", default=str(ROOT / "results" / "microbench"))
    p.add_argument("--commit", required=True, help="full 40-character commit the binaries were built from")
    p.add_argument("--started", required=True)
    p.add_argument("--finished", required=True)
    p.add_argument("--node", required=True)
    p.add_argument("--cores", type=int, required=True)
    p.add_argument("--go-version", required=True)
    p.add_argument("--notes", required=True)
    p.add_argument("--setting", action="append", default=[], help="key=value for config.resolved.yaml")
    p.add_argument("outputs", nargs="+")
    args = p.parse_args()
    if not re.fullmatch(r"[0-9a-f]{40}", args.commit):
        raise SystemExit("import_go_bench: --commit must be a full 40-character commit")
    raw = b"".join(Path(f).read_bytes() for f in args.outputs)
    benches, seen = parse(raw.decode())
    if not benches or any(len(set(v)) != 1 for v in seen.values()):
        raise SystemExit(f"import_go_bench: want results and one CPU, OS and architecture, got {len(benches)} results, "
                         f"{ {k: sorted(set(v)) for k, v in seen.items()} }")
    settings = {}
    for s in args.setting:
        k, sep, v = s.partition("=")
        if not sep or not re.fullmatch(r"[a-z0-9_]+", k) or k in settings:
            raise SystemExit(f"import_go_bench: bad or repeated --setting {s!r}")
        settings[k] = v
    started, finished = utc(args.started), utc(args.finished)
    run_id = f"{started:%Y%m%dT%H%M%SZ}-{args.commit[:7]}-1"
    d = Path(args.out) / run_id
    d.mkdir(parents=True, exist_ok=False)
    manifest = {
        "schema_version": 1, "run_id": run_id, "experiment": "microbench", "mode": "live", "seed": 1,
        "git_commit": args.commit, "git_dirty": False, "go_version": args.go_version,
        "host": {"os": seen["goos"][0], "arch": seen["goarch"][0], "cpu_model": seen["cpu"][0], "cores": args.cores,
                 "memory_gb": 0,
                 "node_names": [args.node]},
        "started_at": f"{started:%Y-%m-%dT%H:%M:%SZ}", "finished_at": f"{finished:%Y-%m-%dT%H:%M:%SZ}",
        "workload": {"kind": "none", "path": "", "sha256": ""}, "cost_model_provenance": "none", "notes": args.notes,
    }
    (d / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    (d / "config.resolved.yaml").write_text("".join(f"{k}: {json.dumps(v)}\n" for k, v in settings.items()))
    (d / "bench.txt").write_bytes(raw)
    summary = {"format": FORMAT, "params": settings, "benchmarks": benches}
    (d / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(d)
    return 0


if __name__ == "__main__":
    sys.exit(main())
