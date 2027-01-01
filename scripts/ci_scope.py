"""Select independently exercised suites from the complete checked-out Git delta."""
from __future__ import annotations

import os
import re
import subprocess
from typing import NamedTuple


DOCS = re.compile(
    rb"(?:README|CONTRIBUTING|SECURITY|docs/README|docs/ahadb-v1/[a-z0-9-]+|docs/ahadb-v1/README)\.md"
    rb"|docs/evidence/ahadb-[a-z0-9-]+\.json"
)
# No legacy Cargo member, build script, or application uses these files.
# Restrict to source inputs and manifests of the separate cloud workspace.
CLOUD = re.compile(
    rb"crates/cloud/(?:Cargo\.(?:lock|toml)|rust-toolchain\.toml|coverage-policy\.json"
    rb"|[a-z][a-z0-9-]*/(?:Cargo\.toml|src/(?:[a-z0-9_]+/)*[a-z0-9_]+\.rs))"
)
INDEPENDENT = re.compile(
    rb"experiments/(?:mesh-acceptance|mesh-pg-reference)/(?:[a-z0-9.-]+\.mjs|package(?:-lock)?\.json|schema\.sql|README\.md)"
    rb"|experiments/(?:raft-durability|rocks-durability|turso-boundary|slate-readiness)"
    rb"/(?:Cargo\.(?:toml|lock)|README\.md|tests/(?:[a-z0-9_]+/)*[a-z0-9_]+\.rs)"
)
# --raw --no-abbrev -z uses pairs of NUL-delimited header and path.
# Refuse executable bits, symlinks, gitlinks, type changes and unknown status.
PLAIN = re.compile(
    rb":(000000|100644) (000000|100644) [a-f0-9]{40} [a-f0-9]{40} ([AMD])"
)
CHANGES = {(b"000000", b"100644", b"A"), (b"100644", b"000000", b"D"),
           (b"100644", b"100644", b"M")}


class Runs(NamedTuple):
    runtime: bool
    legacy: bool
    native: bool


FULL = Runs(True, True, True)


def select(base: str) -> Runs:
    """No selection failure may turn off any suite."""

    if not re.fullmatch("[0-9a-f]{40}", base) or base == "0" * 40:
        return FULL
    result = subprocess.run(
        ["git", "diff", "--no-ext-diff", "--no-renames", "--ignore-submodules=none",
         "--raw", "--no-abbrev", "-z", base, "HEAD", "--"],
        stdout=subprocess.PIPE, check=False,
    )
    raw = result.stdout
    if result.returncode or not raw.endswith(b"\0"):
        return FULL
    fields = raw[:-1].split(b"\0")
    if len(fields) % 2:
        return FULL
    runtime = native = False
    for header, path in zip(fields[::2], fields[1::2], strict=True):
        match = PLAIN.fullmatch(header)
        if not match or match.groups() not in CHANGES:
            return FULL
        if DOCS.fullmatch(path):
            continue
        runtime = True
        if CLOUD.fullmatch(path):
            native |= path.endswith((b".toml", b".lock"))
            continue
        if INDEPENDENT.fullmatch(path):
            native = True
            continue
        return FULL
    return Runs(runtime, False, native)


if __name__ == "__main__":
    for key, value in select(os.environ.get("BASE_SHA", ""))._asdict().items():
        print(f"{key}={str(value).lower()}")
