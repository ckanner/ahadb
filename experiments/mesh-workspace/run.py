"""A small source-side cutover check and optional private three-voter comparison."""

import argparse
import asyncio
from contextlib import closing
import os
from pathlib import Path
import signal
import sqlite3
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "experiments/mesh-events"), str(ROOT / "clients/interop"),
                str(ROOT / "clients/python/src")]

from postgres import private_pg  # noqa: E402
import handoff  # noqa: E402
import journal  # noqa: E402
import rights  # noqa: E402


def terminate(signum, _frame):
    raise SystemExit(128 + signum)


def main():
    if not __debug__:
        raise SystemExit("assertions required")
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("pg", "private"))
    parser.add_argument("postgres", type=Path)
    parser.add_argument("binary", type=Path, nargs="?")
    args = parser.parse_args()
    if (args.binary is not None) != (args.mode == "private") or not args.postgres.is_absolute():
        parser.error("absolute PG bin directory and an ahadb-node binary in private mode only")
    os.umask(0o077)
    signal.signal(signal.SIGTERM, terminate)
    binary = args.postgres.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="ahadb-workspace-") as temporary:
        directory = Path(temporary).resolve()
        with private_pg(binary) as pg, closing(sqlite3.connect(directory / "policy")) as db:
            baseline = rights.install(pg, db)
            prefix = handoff.freeze(pg, binary)
            print("PG counterexample_late=1 guarded_source=3")
            pairs = journal.replay(directory / "candidate", prefix + handoff.messages(4)[2:])
            if args.mode == "private":
                import voters
                suffix, proofs = asyncio.run(asyncio.wait_for(
                    voters.run(directory, args.binary, prefix, baseline), timeout=120))
                assert suffix == [(content,) for _, content in pairs[2:]]
            else:
                suffix, proofs = [(content,) for _, content in pairs[2:]], pairs
                print("NOT_RUN ahadb voters and SDK")
            handoff.restore(pg, binary, directory, prefix, suffix, proofs)
            revoked = rights.revoke(pg, db, baseline)
            total = len(baseline) + len(revoked)
    print(f"WORKSPACE GUARDED PASS mode={args.mode} guards=4 returned_epoch=4 "
          f"revisions=5 pairs=4 role_checks={total}")
    print("NOT_RUN Mesh runtime, live ACL mutation, online freeze, production cutover or clouds")


if __name__ == "__main__":
    main()
