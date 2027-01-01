"""Select legacy runtime suites from the complete checked-out Git delta."""
from __future__ import annotations

import os
import re
import subprocess


DOCS = re.compile(
    rb"(?:README|CONTRIBUTING|SECURITY|docs/README|docs/ahadb-v1/[a-z0-9-]+|docs/ahadb-v1/README)\.md"
    rb"|docs/evidence/ahadb-[a-z0-9-]+\.json"
)
# --raw --no-abbrev -z uses pairs of NUL-delimited header and path.
# Refuse executable bits, symlinks, gitlinks, type changes and unknown status.
PLAIN = re.compile(
    rb":(000000|100644) (000000|100644) [a-f0-9]{40} [a-f0-9]{40} ([AMD])"
)
CHANGES = {(b"000000", b"100644", b"A"), (b"100644", b"000000", b"D"),
           (b"100644", b"100644", b"M")}


def docs_only(base: str) -> bool:
    """Only known editorial inputs qualify. Missing history always runs full."""
    if not re.fullmatch("[0-9a-f]{40}", base) or base == "0" * 40:
        return False
    result = subprocess.run(
        ["git", "diff", "--no-ext-diff", "--no-renames", "--ignore-submodules=none",
         "--raw", "--no-abbrev", "-z", base, "HEAD", "--"],
        stdout=subprocess.PIPE, check=False,
    )
    raw = result.stdout
    if result.returncode or not raw.endswith(b"\0"):
        return False
    fields = raw[:-1].split(b"\0")
    if len(fields) % 2:
        return False
    for header, path in zip(fields[::2], fields[1::2], strict=True):
        match = PLAIN.fullmatch(header)
        if not match or match.groups() not in CHANGES or not DOCS.fullmatch(path):
            return False
    return True


if __name__ == "__main__":
    print("runtime=" + ("false" if docs_only(os.environ.get("BASE_SHA", "")) else "true"))
