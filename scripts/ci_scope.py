"""Select legacy runtime suites from the complete checked-out Git delta."""
from __future__ import annotations

import os
import re
import subprocess


DOCS = re.compile(
    rb"(?:README|AGENTS|CONTRIBUTING|SECURITY|docs/README|docs/ahadb-v1/[a-z0-9-]+|docs/ahadb-v1/README)\.md"
    rb"|docs/evidence/ahadb-[a-z0-9-]+\.json"
)


def docs_only(base: str) -> bool:
    """Only known editorial inputs qualify. Missing history always runs full."""
    if not re.fullmatch("[0-9a-f]{40}", base) or base == "0" * 40:
        return False
    result = subprocess.run(
        ["git", "diff", "--no-ext-diff", "--no-renames", "--name-only", "-z", base, "HEAD", "--"],
        stdout=subprocess.PIPE, check=False,
    )
    paths = result.stdout
    if result.returncode or not paths.endswith(b"\0"):
        return False
    return all(DOCS.fullmatch(path) for path in paths[:-1].split(b"\0"))


if __name__ == "__main__":
    print("runtime=" + ("false" if docs_only(os.environ.get("BASE_SHA", "")) else "true"))
