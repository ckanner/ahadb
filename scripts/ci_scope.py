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
# These SDK inputs always have their own SDK and service jobs, even for docs-only changes.
# Do not include the legacy V8 checker shared with sdk/node.
SDK = re.compile(
    rb"clients/(?:README\.md|vectors\.json"
    rb"|interop/(?:cluster(?:_fixture)?\.py|cluster\.mjs|(?:attested|events)\.(?:py|mjs)|rolling\.py|observe\.mjs|run\.py|worker\.(?:py|mjs))"
    rb"|node/(?:README\.md|package\.json|src/(?:client|wire|events)\.js|test/(?:coverage|unit\.test)\.js)"
    rb"|python/(?:README\.md|pyproject\.toml|requirements-(?:test|ci)\.txt"
    rb"|src/(?:ahadb_cloud|_ahadb_events)\.py|tests/(?:check|test_client|test_events)\.py))"
)
# Checked against PostgreSQL and the real client and node on every PR.
SERVICE = re.compile(
    rb"experiments/mesh-stop/(?:(?:control|isolation|legacy|observe|online|return_path|run)\.py|README\.md)|"
    rb"experiments/mesh-workspace/(?:(?:handoff|journal|rights|run|voters)\.py|(?:facts|fence|permissions)\.sql|README\.md)|"
    rb"experiments/mesh-session-live/(?:(?:local|run|scenario|service|session|source|worker)\.py|README\.md)|"
    rb"experiments/mesh-events/(?:(?:facts|postgres|rehearsal|run)\.py|schema\.sql|README\.md)"
)
# No legacy Cargo member, build script, or application uses these files.
# Restrict to source inputs and manifests of the separate cloud workspace.
CLOUD = re.compile(
    rb"crates/cloud/(?:Cargo\.(?:lock|toml)|rust-toolchain\.toml|coverage-policy\.json"
    rb"|[a-z][a-z0-9-]*/(?:Cargo\.toml|README\.md|src/(?:[a-z0-9_]+/)*[a-z0-9_]+\.rs))"
)
INDEPENDENT = re.compile(
    rb"experiments/(?:mesh-acceptance|mesh-pg-reference)/(?:[a-z0-9.-]+\.mjs|package(?:-lock)?\.json|schema\.sql|README\.md)"
    rb"|experiments/mesh-migration/(?:crash|fixture|frames|migration\.test|oracle|schedule|sink)\.mjs"
    rb"|experiments/mesh-migration/(?:\.npmrc|package(?:-lock)?\.json|README\.md)"
    rb"|experiments/(?:raft-durability|rocks-durability|turso-boundary|slate-readiness)"
    rb"/(?:Cargo\.(?:toml|lock)|README\.md|tests/(?:[a-z0-9_]+/)*[a-z0-9_]+\.rs)"
)
# These exact inputs are consumed by the cloud integration, joint unit or
# development suites. No object A job builds or executes them.
ATTACHED = re.compile(
    rb"experiments/(?:owner-cost|owner-restart|log-comparison|raft-io-restart|checkpoint-restart"
    rb"|consensus-network|transaction-restart|gateway-network|catalog-fairness|streams-network"
    rb"|peer-network|transfer-network|event-outbox|events-restart|archive-recovery|branch-restore"
    rb"|rolling-recovery|bucket-contract|service-cluster|archive-catchup|hot-outage|rotation-restart|archive-spool|checkpoint-pages|event-service|rejoin-network)/(?:Cargo\.(?:toml|lock)|README\.md"
    rb"|tests/(?:[a-z0-9_]+/)*[a-z0-9_]+\.rs)"
)
REGISTRATION = re.compile(
    rb'    "experiments/(?:raft-io-restart|checkpoint-restart|consensus-network|transaction-restart'
    rb'|gateway-network|catalog-fairness|streams-network|peer-network|transfer-network|event-outbox|events-restart|archive-recovery|branch-restore'
    rb'|rolling-recovery|bucket-contract|service-cluster|archive-catchup|hot-outage|rotation-restart|archive-spool|checkpoint-pages|event-service|rejoin-network)/tests",\n'
)
ANCHOR = b'    "experiments/turso-boundary/tests"\n'
ISOLATED = {b"dev/environment/Dockerfile", b"dev/environment/bootstrap.py", b"dev/environment/README.md",
            b".github/workflows/cloud-execution.yml"}


def registered_only(base: str) -> bool:
    """Permit only insertions of known independent test roots at one fixed point."""
    contents = []
    for ref in (base, "HEAD"):
        blob = subprocess.run(
            ["git", "cat-file", "blob", ref + ":contracts/coverage-policy.json"],
            stdout=subprocess.PIPE, check=False,
        )
        if blob.returncode or blob.stdout.count(ANCHOR) != 1:
            return False
        contents.append(blob.stdout.partition(ANCHOR))
    (old, _, tail), (new, _, end) = contents
    if tail != end or not new.startswith(old):
        return False
    additions = new[len(old):].splitlines(keepends=True)
    return bool(additions) and len(set(additions)) == len(additions) and all(
        REGISTRATION.fullmatch(line) and line not in old for line in additions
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
        if DOCS.fullmatch(path) or SDK.fullmatch(path) or SERVICE.fullmatch(path):
            continue
        runtime = True
        if path in ISOLATED or ATTACHED.fullmatch(path):
            continue
        if path == b"contracts/coverage-policy.json" and registered_only(base):
            continue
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
