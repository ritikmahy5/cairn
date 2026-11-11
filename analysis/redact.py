"""The one redaction applied to run files before they are published.

Load-generator runs on a cluster record where their parts were written, a
scratch path that starts with the account name of whoever ran them. Copies
made for publication (results/reference/ and the live-run archive) replace
that account name with <user>; the run directories under results/ are never
changed. Machine names, cluster-internal addresses and batch job numbers are
kept: they say where a run ran and identify no one.
"""

import gzip
import re

SCRATCH = re.compile(rb"/scratch/[^/\"\s]+/")
REPLACEMENT = b"/scratch/<user>/"
RULE = "/scratch/<account>/ -> /scratch/<user>/"


def redact(name: str, data: bytes) -> bytes:
    """data with the redaction applied. A compressed file is not rewritten
    (that would change bytes the run's checks may compare), so one that would
    need redacting is an error."""
    if name.endswith(".gz"):
        if SCRATCH.search(gzip.decompress(data)):
            raise SystemExit(f"redact: {name} holds a scratch path inside compressed data; not handled")
        return data
    return SCRATCH.sub(REPLACEMENT, data)
